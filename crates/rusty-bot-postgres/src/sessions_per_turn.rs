//! Per-turn PostgreSQL layout. The root lock serializes every transition with
//! its turn, deduplication indexes, policy pins and durable progress journal.
use crate::session_history::{index_initial, index_settled};
use crate::sessions::{backend, invalid_session_data};
use rusty_bot_session::{
    ChatHistory, ContextCutEnd, ContextSettings, HistoryEntry, InteractionId, InteractionRecord,
    LatestSession, ModelTranscript, RequestTurn, SessionBranch, SessionChange, SessionMutationFacts,
    StorageError, StorageResult,
    StoredSession, StoredTurn,
};
use serde::{Deserialize, Serialize};
use sqlx::{types::Json, PgConnection};
use std::collections::BTreeSet;

#[derive(Deserialize)]
#[serde(untagged)]
pub(super) enum SessionRow {
    PerTurn(Box<PerTurnHead>),
    Whole(Box<StoredSession>),
}

/// The directory's generated columns keep working for both representations.
/// A legacy binary cannot mistake this envelope for a complete StoredSession.
#[derive(Serialize, Deserialize)]
pub(super) struct PerTurnHead {
    layout: Layout,
    config: DirectoryConfig,
    closed: bool,
    owner_run: Option<String>,
    branch: Option<SessionBranch>,
    turns: Vec<TurnPointer>,
    retired_count: i64,
    pub(super) head: StoredSession,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Layout {
    PerTurnV1,
}

#[derive(Serialize, Deserialize)]
struct DirectoryConfig {
    namespace: String,
    task_queue: String,
    model: String,
}

#[derive(Serialize, Deserialize)]
struct TurnPointer {
    id: i64,
}

impl PerTurnHead {
    fn new(mut head: StoredSession, last: Option<i64>, retired_count: i64) -> Self {
        head.turns.clear();
        head.retired_runs.clear();
        debug_assert!(head.config.initial_history.entries.is_empty());
        Self {
            layout: Layout::PerTurnV1,
            config: DirectoryConfig {
                namespace: head.config.namespace.clone(),
                task_queue: head.config.task_queue.clone(),
                model: head.config.model.clone(),
            },
            closed: head.closed,
            owner_run: head.owner_run.clone(),
            branch: head.branch.clone(),
            turns: last.map(|id| TurnPointer { id }).into_iter().collect(),
            retired_count,
            head,
        }
    }

    pub(super) fn last(&self) -> Option<i64> {
        self.turns.last().map(|p| p.id)
    }

    pub(super) async fn hydrate(mut self, conn: &mut PgConnection) -> StorageResult<StoredSession> {
        let id = &self.head.config.id;
        self.head.config.initial_history = read_initial(conn, id).await?;
        self.head.retired_runs = sqlx::query_scalar(
            "SELECT run_id FROM rusty_bot_session_retired_v1 WHERE session_id = $1 ORDER BY ordinal",
        )
        .bind(id)
        .fetch_all(&mut *conn)
        .await
        .map_err(backend)?;
        self.head.turns = sqlx::query_scalar::<_, Json<StoredTurn>>(
            "SELECT document FROM rusty_bot_session_turns_v1 WHERE session_id = $1 ORDER BY turn_id",
        )
        .bind(id)
        .fetch_all(conn)
        .await
        .map_err(backend)?
        .into_iter()
        .map(|v| v.0)
        .collect();
        if self.head.turns.last().map(|t| t.id) != self.last().map(|id| id as u64)
            || self.head.retired_runs.len() as i64 != self.retired_count
        {
            return Err(corrupt());
        }
        Ok(self.head)
    }

    pub(super) async fn model_transcript(
        mut self,
        conn: &mut PgConnection,
    ) -> StorageResult<ModelTranscript> {
        let id = &self.head.config.id;
        self.head.config.initial_history = read_initial(conn, id).await?;
        let mut cut_id = 0;
        if let Some(last) = self.last() {
            let active = fetch_turn(conn, id, last).await?.ok_or_else(corrupt)?;
            let mut predecessor = false;
            match self.head.context.as_ref() {
                Some(ContextSettings::Adaptive { .. }) => {
                    if let Some(checkpoint) = active
                        .adaptive_checkpoint
                        .as_ref()
                        .filter(|_| active.result.is_none())
                        .or(self.head.adaptive_checkpoint.as_ref())
                    {
                        cut_id = db_id(checkpoint.cut.turn_id)?;
                        // Partial summaries expose the previous fully covered turn
                        // to the compactor, even when it was separated by failures.
                        predecessor = matches!(checkpoint.cut.end, ContextCutEnd::ToolBatch(_));
                    }
                }
                Some(ContextSettings::AutoCompact { .. }) => {
                    if let Some(checkpoint) = &self.head.context_checkpoint {
                        cut_id = db_id(checkpoint.through_turn_id)?;
                    }
                }
                _ => {}
            }
            self.head.turns = sqlx::query_scalar::<_, Json<StoredTurn>>(
                "SELECT document FROM rusty_bot_session_turns_v1 WHERE session_id = $1
                 AND successful AND turn_id < $2 AND turn_id >= CASE WHEN $4 THEN COALESCE((
                    SELECT turn_id FROM rusty_bot_session_turns_v1 WHERE session_id = $1 AND successful
                    AND turn_id < $3 ORDER BY turn_id DESC LIMIT 1
                 ), $3) ELSE $3 END ORDER BY turn_id",
            ).bind(id).bind(last).bind(cut_id).bind(predecessor).fetch_all(conn).await.map_err(backend)?
                .into_iter().map(|row| row.0).collect();
            self.head.turns.push(active);
        }
        Ok(ModelTranscript {
            session: self.head,
            earlier_calls_indexed: cut_id != 0,
        })
    }

    pub(super) async fn latest(mut self, conn: &mut PgConnection) -> StorageResult<LatestSession> {
        if let Some(last) = self.last() {
            self.head.turns.push(
                fetch_turn(conn, &self.head.config.id, last)
                    .await?
                    .ok_or_else(corrupt)?,
            );
        }
        Ok(self.head.into())
    }

    pub(super) async fn interaction(
        &self,
        conn: &mut PgConnection,
        interaction: &InteractionId,
    ) -> StorageResult<Option<InteractionRecord>> {
        if !interaction.matches_workflow(&self.head.workflow_id)
            || self.last().is_none_or(|last| interaction.turn_id() > last as u64)
        {
            return Ok(None);
        }
        Ok(fetch_turn(conn, &self.head.config.id, db_id(interaction.turn_id())?).await?
            .and_then(|turn| turn.durable.interactions.get(interaction).cloned()))
    }

    pub(super) async fn request(
        &self,
        conn: &mut PgConnection,
        request_id: &str,
    ) -> StorageResult<RequestTurn> {
        let turn = match request_turn_id(conn, &self.head.config.id, request_id).await? {
            None => None,
            Some(turn_id) => Some(
                fetch_turn(conn, &self.head.config.id, turn_id).await?.ok_or_else(corrupt)?,
            ),
        };
        Ok(RequestTurn::from_parts(&self.head, request_id, turn))
    }
}

pub(super) fn encode_json(value: &impl Serialize) -> StorageResult<String> {
    serde_json::to_string(value).map_err(|_| invalid_session_data())
}

pub(super) fn corrupt() -> StorageError {
    invalid_session_data()
}

fn db_id(turn_id: u64) -> StorageResult<i64> {
    i64::try_from(turn_id)
        .map_err(|_| StorageError::Conflict("turn ID exceeds PostgreSQL range".into()))
}

pub(super) async fn create(
    conn: &mut PgConnection,
    mut stored: StoredSession,
) -> StorageResult<()> {
    if stored.turns.iter().any(|t| t.id == 0)
        || stored
            .turns
            .windows(2)
            .any(|pair| pair[0].id >= pair[1].id || pair[0].result.is_none())
        || (stored.closed
            && stored
                .turns
                .last()
                .is_some_and(|turn| turn.result.is_none()))
    {
        return Err(StorageError::Conflict(
            "invalid initial per-turn session state".into(),
        ));
    }
    let mut requests = BTreeSet::new();
    if stored
        .turns
        .iter()
        .filter(|turn| {
            stored
                .branch
                .as_ref()
                .is_none_or(|branch| turn.id > branch.through_turn_id)
        })
        .any(|turn| !requests.insert(&turn.request_id))
    {
        return Err(StorageError::Conflict(
            "duplicate initial request ID".into(),
        ));
    }
    stored
        .generation_history()
        .map_err(|e| StorageError::Conflict(e.to_string()))?;
    // Only canonical prefixes maintained by apply() may be treated as already
    // validated later. A prepopulated pending turn must satisfy the same rules.
    if let Some(active) = stored.turns.last().filter(|turn| turn.result.is_none()) {
        stored
            .turn_prefix(active.id)?
            .validate()
            .map_err(|e| StorageError::Conflict(e.to_string()))?;
    }
    let last = stored.turns.last().map(|t| db_id(t.id)).transpose()?;
    let id = stored.config.id.clone();
    let turns = std::mem::take(&mut stored.turns);
    let retired = std::mem::take(&mut stored.retired_runs);
    let history = std::mem::take(&mut stored.config.initial_history);
    let head = PerTurnHead::new(stored, last, retired.len() as i64);
    let inserted = sqlx::query(
        "INSERT INTO rusty_bot_sessions(id, document) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING",
    )
    .bind(&id)
    .bind(Json(&head))
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    if inserted.rows_affected() == 0 {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO rusty_bot_session_initial_v1(session_id, history) VALUES ($1, $2::text::json)",
    )
    .bind(&id)
    .bind(encode_json(&history)?)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    insert_calls(conn, &id, 0, &history.entries).await?;
    index_initial(conn, &id, &history.entries).await?;
    for (index, run) in retired.iter().enumerate() {
        retire(conn, &id, run, index as i64 + 1).await?;
    }
    for turn in &turns {
        write_turn(conn, &id, head.head.branch.as_ref(), turn, None).await?;
    }
    Ok(())
}

fn claimed(change: &SessionChange) -> bool {
    if let SessionChange::Runtime {
        op: rusty_bot_session::DurableChange::Claim { .. },
        ..
    } = change
    {
        return true;
    }
    matches!(
        change,
        SessionChange::Claim { .. }
            | SessionChange::ClaimWithToolAuthorization { .. }
            | SessionChange::ClaimWithSkillCatalog { .. }
            | SessionChange::ClaimWithMultimodalInput { .. }
    )
}

async fn read_initial(conn: &mut PgConnection, id: &str) -> StorageResult<ChatHistory> {
    Ok(sqlx::query_scalar::<_, Json<ChatHistory>>(
        "SELECT history FROM rusty_bot_session_initial_v1 WHERE session_id = $1",
    )
    .bind(id)
    .fetch_one(conn)
    .await
    .map_err(backend)?
    .0)
}

async fn fetch_turn(
    conn: &mut PgConnection,
    id: &str,
    turn: i64,
) -> StorageResult<Option<StoredTurn>> {
    Ok(sqlx::query_scalar::<_, Json<StoredTurn>>(
        "SELECT document FROM rusty_bot_session_turns_v1 WHERE session_id = $1 AND turn_id = $2",
    )
    .bind(id)
    .bind(turn)
    .fetch_optional(conn)
    .await
    .map_err(backend)?
    .map(|v| v.0))
}

async fn request_turn_id(
    conn: &mut PgConnection,
    id: &str,
    request: &str,
) -> StorageResult<Option<i64>> {
    sqlx::query_scalar(
        "SELECT turn_id FROM rusty_bot_session_turns_v1
         WHERE session_id = $1 AND request_key = sha256($2::bytea)
           AND convert_to(document ->> 'request_id', 'UTF8') = $2 LIMIT 1",
    )
    .bind(id)
    .bind(request.as_bytes())
    .fetch_optional(conn)
    .await
    .map_err(backend)
}

async fn retire(
    conn: &mut PgConnection,
    id: &str,
    run_id: &str,
    ordinal: i64,
) -> StorageResult<()> {
    sqlx::query(
        "INSERT INTO rusty_bot_session_retired_v1(session_id, ordinal, run_id) VALUES ($1, $2, $3)",
    )
    .bind(id)
    .bind(ordinal)
    .bind(run_id)
    .execute(conn)
    .await
    .map_err(backend)?;
    Ok(())
}

async fn insert_calls(
    conn: &mut PgConnection,
    id: &str,
    turn_id: i64,
    entries: &[HistoryEntry],
) -> StorageResult<()> {
    let calls: Vec<_> = entries
        .iter()
        .flat_map(|e| e.message.tool_calls().map(|c| c.id.as_bytes().to_vec()))
        .collect();
    if !calls.is_empty() {
        sqlx::query(
            "INSERT INTO rusty_bot_session_call_ids_v1(session_id, turn_id, ordinal, call_id)
             SELECT $1, $2, n, call_id FROM unnest($3::bytea[]) WITH ORDINALITY AS c(call_id, n)",
        )
        .bind(id)
        .bind(turn_id)
        .bind(calls)
        .execute(conn)
        .await
        .map_err(backend)?;
    }
    Ok(())
}

pub(super) async fn repeated_call(
    conn: &mut PgConnection,
    id: &str,
    turn: u64,
    entry: &HistoryEntry,
) -> StorageResult<bool> {
    let proposed: Vec<_> = entry
        .message
        .tool_calls()
        .map(|c| c.id.as_bytes().to_vec())
        .collect();
    if proposed.is_empty() {
        return Ok(false);
    }
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM unnest($3::bytea[]) AS new(id)
         JOIN rusty_bot_session_call_ids_v1 AS c ON c.call_hash = sha256(new.id)
         WHERE c.session_id = $1 AND c.turn_id < $2 AND c.call_id = new.id)",
    )
    .bind(id)
    .bind(db_id(turn)?)
    .bind(proposed)
    .fetch_one(conn)
    .await
    .map_err(backend)
}

async fn write_turn(
    conn: &mut PgConnection,
    id: &str,
    branch: Option<&SessionBranch>,
    turn: &StoredTurn,
    before: Option<&StoredTurn>,
) -> StorageResult<()> {
    let turn_id = db_id(turn.id)?;
    let request = branch
        .is_none_or(|branch| turn.id > branch.through_turn_id)
        .then_some(turn.request_id.as_bytes());
    let success = matches!(turn.result, Some(Ok(_)));
    sqlx::query(
        "INSERT INTO rusty_bot_session_turns_v1(session_id, turn_id, request_key, successful, settled, document)
         VALUES ($1, $2, sha256($3::bytea), $4, $5, $6::text::json)
         ON CONFLICT (session_id, turn_id) DO UPDATE
         SET successful = EXCLUDED.successful, settled = EXCLUDED.settled, document = EXCLUDED.document",
    ).bind(id).bind(turn_id).bind(request).bind(success).bind(turn.result.is_some()).bind(encode_json(turn)?)
        .execute(&mut *conn).await.map_err(backend)?;
    if turn.result.is_some() && before.is_none_or(|old| old.result.is_none()) {
        if success {
            // Only turns in future model context reserve prior invocation IDs.
            insert_calls(conn, id, turn_id, &turn.steps).await?;
        }
        index_settled(conn, id, turn_id, turn).await?;
    }
    Ok(())
}

async fn working_set(
    conn: &mut PgConnection,
    header: &PerTurnHead,
    change: &SessionChange,
) -> StorageResult<(Vec<StoredTurn>, SessionMutationFacts)> {
    let id = &header.head.config.id;
    let mut ids = BTreeSet::from_iter(header.last());
    let mut facts = SessionMutationFacts::default();
    let target = match change {
        SessionChange::Runtime { op, .. } => {
            use rusty_bot_session::DurableChange as D;
            if let D::Stage { request, .. }
            | D::Begin { request }
            | D::StageBounded { request, .. }
            | D::BeginBounded { request, .. } = op
            {
                ids.extend(request_turn_id(conn, id, request).await?);
            }
            None // All other runtime transitions fence on the latest turn.
        }
        SessionChange::Begin { request_id, .. }
        | SessionChange::BeginContent { request_id, .. } => {
            ids.extend(request_turn_id(conn, id, request_id).await?);
            None
        }
        SessionChange::AppendStep { turn_id, entry, .. } => {
            facts.reuses_earlier_call_id = repeated_call(conn, id, *turn_id, entry).await?;
            Some(*turn_id)
        }
        SessionChange::SaveContextCheckpoint {
            turn_id,
            checkpoint,
            ..
        } => {
            ids.insert(db_id(checkpoint.through_turn_id)?);
            if let Some(ContextSettings::AutoCompact {
                keep_recent_turns, ..
            }) = &header.head.context
            {
                facts.compaction_boundary = sqlx::query_scalar::<_, i64>(
                    "SELECT turn_id FROM rusty_bot_session_turns_v1 WHERE session_id = $1
                     AND successful AND turn_id < $2 ORDER BY turn_id DESC OFFSET $3 LIMIT 1",
                )
                .bind(id)
                .bind(db_id(*turn_id)?)
                .bind(i64::from(*keep_recent_turns))
                .fetch_optional(&mut *conn)
                .await
                .map_err(backend)?
                .map(|id| id as u64);
            }
            Some(*turn_id)
        }
        SessionChange::SaveAdaptiveCheckpoint {
            turn_id,
            checkpoint,
            ..
        } => {
            ids.insert(db_id(checkpoint.cut.turn_id)?);
            Some(*turn_id)
        }
        SessionChange::Draft { turn_id, .. }
        | SessionChange::BeginDraft { turn_id, .. }
        | SessionChange::DraftResponse { turn_id, .. }
        | SessionChange::Finish { turn_id, .. }
        | SessionChange::FinishResponse { turn_id, .. }
        | SessionChange::FinishStopped { turn_id, .. }
        | SessionChange::FinishStoppedWithToolReceipt { turn_id, .. }
        | SessionChange::RecordContextRecovery { turn_id, .. } => Some(*turn_id),
        SessionChange::Close { .. }
        | SessionChange::Claim { .. }
        | SessionChange::ClaimWithToolAuthorization { .. }
        | SessionChange::ClaimWithSkillCatalog { .. }
        | SessionChange::ClaimWithMultimodalInput { .. } => None,
    };
    ids.extend(target.map(db_id).transpose()?);
    let turns: Vec<_> = sqlx::query_scalar::<_, Json<StoredTurn>>(
        "SELECT document FROM rusty_bot_session_turns_v1 WHERE session_id = $1
         AND turn_id = ANY($2) ORDER BY turn_id",
    )
    .bind(id)
    .bind(Vec::from_iter(ids))
    .fetch_all(conn)
    .await
    .map_err(backend)?
    .into_iter()
    .map(|row| row.0)
    .collect();
    if let Some(last) = header.last() {
        if turns.last().is_none_or(|turn| turn.id != last as u64) {
            return Err(corrupt());
        }
    }
    Ok((turns, facts))
}

/// The caller holds the root row lock. No other turn can start, be sealed, or
/// change ownership until the header, indexes and changed turn all commit.
pub(super) async fn apply(
    conn: &mut PgConnection,
    header: PerTurnHead,
    change: &SessionChange,
    full: bool,
) -> StorageResult<StoredSession> {
    let (turns, facts) = working_set(conn, &header, change).await?;
    let mut retired_count = header.retired_count;
    let mut stored = header.head.clone();
    let id = &header.head.config.id;
    if claimed(change) {
        let retired: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM rusty_bot_session_retired_v1 WHERE session_id = $1 AND run_id = $2)",
        ).bind(id).bind(change.run_id()).fetch_one(&mut *conn).await.map_err(backend)?;
        if retired {
            stored.retired_runs.push(change.run_id().into());
        }
    }
    stored.turns = turns.clone();
    stored.apply_partitioned(change, facts)?;
    if stored.owner_run != header.head.owner_run {
        if let Some(old) = &header.head.owner_run {
            retired_count = retired_count.checked_add(1).ok_or_else(corrupt)?;
            retire(conn, id, old, retired_count).await?;
        }
    }
    for turn in &stored.turns {
        let before = turns.iter().find(|old| old.id == turn.id);
        if before != Some(turn) {
            write_turn(conn, id, stored.branch.as_ref(), turn, before).await?;
        }
    }
    let last = stored.turns.last().map(|turn| db_id(turn.id)).transpose()?;
    let changed_turns = std::mem::take(&mut stored.turns);
    stored.retired_runs.clear();
    let changed_head =
        stored != header.head || last != header.last() || retired_count != header.retired_count;
    let new = PerTurnHead::new(stored, last, retired_count);
    if changed_head {
        sqlx::query(
            "UPDATE rusty_bot_sessions SET document = $2, updated_at = now() WHERE id = $1",
        )
        .bind(id)
        .bind(Json(&new))
        .execute(&mut *conn)
        .await
        .map_err(backend)?;
    }
    if full {
        new.hydrate(conn).await
    } else {
        let mut head = new.head;
        head.turns = changed_turns;
        Ok(head)
    }
}
