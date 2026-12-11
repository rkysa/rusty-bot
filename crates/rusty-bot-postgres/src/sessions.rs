//! Shared session adapter implementing the Temporal engine's storage contract.
use crate::sessions_per_turn::{self as per_turn, SessionRow};
use async_trait::async_trait;
use rusty_bot_session::{
    ContextSettings, HistoryEntry, InteractionId, InteractionRecord, LatestSession, ModelTranscript,
    RequestTurn, SessionBranch,
    SessionChange, SessionChangeSummary, SessionEventCursor, SessionEvents, SessionHistoryOptions,
    SessionHistoryPage, SessionHistoryPageError, SessionListEntry, SessionListError,
    SessionListPage, SessionListRequest, SessionListState, SessionStorage, StorageError,
    StorageCapabilities, StorageFailureKind, StorageResult, StoredSession,
};
use sqlx::{types::Json, PgConnection, PgPool, Postgres, QueryBuilder, Transaction};

#[derive(Clone)]
pub struct PgSessionStorage {
    pool: PgPool,
    incremental_turns: bool,
}
impl PgSessionStorage {
    /// Caller owns pool construction, authentication, TLS policy and migrations.
    /// Reads either format; new sessions use the legacy document by default.
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            incremental_turns: false,
        }
    }

    /// Use per-turn writes for newly created sessions only. Call `migrate`
    /// before use and upgrade all readers/writers before opting into new rows.
    pub fn with_incremental_turns(mut self) -> Self {
        self.incremental_turns = true;
        self
    }
    /// Explicit, additive schema initialization. Never creates a database automatically.
    /// Adding the indexed session directory to an existing table rewrites that table;
    /// schedule its first migration in an application maintenance window.
    pub async fn migrate(&self) -> StorageResult<()> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        // Serialize this adapter's schema migrations, including concurrent first use.
        sqlx::query("SELECT pg_advisory_xact_lock(765028395437113408)")
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        sqlx::query("CREATE TABLE IF NOT EXISTS rusty_bot_sessions (id TEXT PRIMARY KEY, document JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())")
            .execute(&mut *tx).await.map_err(backend)?;
        // The index and columns are created in the same transaction. Do not take
        // an ALTER TABLE lock on each startup once the migration is installed.
        let migrated: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM pg_catalog.pg_index AS i
                JOIN pg_catalog.pg_class AS c ON c.oid = i.indexrelid
                WHERE i.indrelid = 'rusty_bot_sessions'::regclass
                  AND c.relname = 'rusty_bot_session_list_idx' AND i.indisvalid
            )",
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        if !migrated {
            sqlx::raw_sql(include_str!("session_directory.sql"))
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
        }
        if self.incremental_turns {
            sqlx::raw_sql(include_str!("per_turn.sql"))
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
        }
        tx.commit().await.map_err(backend)?;
        Ok(())
    }

    // A reader sees the same journal, head and turns, even if a writer
    // changes or seals a turn between SELECTs.
    pub(super) async fn read_tx(&self) -> StorageResult<Transaction<'_, Postgres>> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        Ok(tx)
    }

    async fn mutate(
        &self,
        id: &str,
        change: &SessionChange,
        full: bool,
        expected_context: Option<Option<&ContextSettings>>,
    ) -> StorageResult<StoredSession> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let row = session_row(&mut tx, id, true).await?;
        let context = match &row {
            SessionRow::PerTurn(header) => &header.head.context,
            SessionRow::Whole(stored) => &stored.context,
        };
        if expected_context.is_some_and(|expected| context.as_ref() != expected) {
            return Err(StorageError::Conflict(
                "session context policy mismatch".into(),
            ));
        }
        let stored = match row {
            SessionRow::Whole(mut session) => {
                session.apply(change)?;
                sqlx::query(
                    "UPDATE rusty_bot_sessions SET document = $2, updated_at = now() WHERE id = $1",
                )
                .bind(id)
                .bind(Json(&*session))
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
                *session
            }
            SessionRow::PerTurn(header) => per_turn::apply(&mut tx, *header, change, full).await?,
        };
        tx.commit().await.map_err(write_backend)?;
        Ok(stored)
    }
}

pub(super) async fn session_row(
    conn: &mut PgConnection,
    id: &str,
    lock: bool,
) -> StorageResult<SessionRow> {
    let query = if lock {
        "SELECT document FROM rusty_bot_sessions WHERE id = $1 FOR UPDATE"
    } else {
        "SELECT document FROM rusty_bot_sessions WHERE id = $1"
    };
    sqlx::query_scalar::<_, Json<SessionRow>>(query)
        .bind(id)
        .fetch_optional(conn)
        .await
        .map_err(backend)?
        .map(|row| row.0)
        .ok_or(StorageError::NotFound)
}

pub(super) fn backend(error: sqlx::Error) -> StorageError {
    postgres_failure(error, false)
}

fn write_backend(error: sqlx::Error) -> StorageError {
    postgres_failure(error, true)
}

fn directory_only() -> StorageCapabilities {
    StorageCapabilities { session_directory: true, ..Default::default() }
}

pub(super) fn invalid_session_data() -> StorageError {
    StorageError::BackendFailure {
        kind: StorageFailureKind::Permanent,
        message: "invalid PostgreSQL session data",
    }
}

fn sqlstate_kind(code: &str, may_have_committed: bool) -> StorageFailureKind {
    use StorageFailureKind::*;
    match code {
        "40003" | "08007" if may_have_committed => UnknownCommit,
        "40001" | "40P01" | "55P03" | "57014" | "53300" | "57P03" => Transient,
        "57P01" | "57P02" if may_have_committed => UnknownCommit,
        "57P01" | "57P02" => Transient,
        "08P01" | "08004" => Permanent,
        code if code.starts_with("08") && may_have_committed => UnknownCommit,
        code if code.starts_with("08") => Transient,
        _ => Permanent,
    }
}

fn postgres_failure(error: sqlx::Error, may_have_committed: bool) -> StorageError {
    use StorageFailureKind::*;
    let kind = match error {
        sqlx::Error::PoolTimedOut => Transient,
        sqlx::Error::Io(_) | sqlx::Error::WorkerCrashed | sqlx::Error::Protocol(_)
            if may_have_committed => UnknownCommit,
        sqlx::Error::Io(_) | sqlx::Error::WorkerCrashed => Transient,
        sqlx::Error::Database(error) => error.code().map_or(Permanent, |code| {
            sqlstate_kind(code.as_ref(), may_have_committed)
        }),
        _ => Permanent,
    };
    // Driver strings can contain SQL, credentials, or conversation data.
    StorageError::BackendFailure { kind, message: "PostgreSQL session operation failed" }
}

#[async_trait]
impl SessionStorage for PgSessionStorage {
    fn capabilities(&self) -> StorageCapabilities {
        if self.incremental_turns { StorageCapabilities::INDEXED } else { directory_only() }
    }

    async fn capabilities_for(&self, id: &str) -> StorageResult<StorageCapabilities> {
        let mut conn = self.pool.acquire().await.map_err(backend)?;
        let per_turn: Option<bool> = sqlx::query_scalar(
            "SELECT COALESCE(document->>'layout' = 'per_turn_v1', FALSE) FROM rusty_bot_sessions WHERE id = $1",
        ).bind(id).fetch_optional(&mut *conn).await.map_err(backend)?;
        match per_turn {
            Some(true) => Ok(StorageCapabilities::INDEXED),
            Some(false) => Ok(directory_only()),
            None => Err(StorageError::NotFound),
        }
    }

    async fn create(&self, session: StoredSession) -> StorageResult<StoredSession> {
        session.validate_config()?;
        if self.incremental_turns {
            let mut tx = self.pool.begin().await.map_err(backend)?;
            per_turn::create(&mut tx, session.clone()).await?;
            tx.commit().await.map_err(write_backend)?;
        } else {
            sqlx::query("INSERT INTO rusty_bot_sessions(id, document) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING")
                .bind(&session.config.id).bind(Json(&session)).execute(&self.pool).await.map_err(write_backend)?;
        }
        let old = self.read(&session.config.id).await?;
        if !old.same_config(&session) {
            return Err(StorageError::Conflict(
                "session configuration mismatch".into(),
            ));
        }
        Ok(old)
    }
    async fn read(&self, id: &str) -> StorageResult<StoredSession> {
        let mut tx = self.read_tx().await?;
        let stored = match session_row(&mut tx, id, false).await? {
            SessionRow::Whole(stored) => *stored,
            SessionRow::PerTurn(header) => header.hydrate(&mut tx).await?,
        };
        tx.commit().await.map_err(backend)?;
        Ok(stored)
    }
    async fn change(&self, id: &str, change: SessionChange) -> StorageResult<StoredSession> {
        self.mutate(id, &change, true, None).await
    }
    async fn change_summary(
        &self,
        id: &str,
        change: SessionChange,
    ) -> StorageResult<SessionChangeSummary> {
        let state = self.mutate(id, &change, false, None).await?;
        SessionChangeSummary::from_session(&state, &change)
    }
    async fn claim_model(
        &self,
        id: &str,
        context: Option<&ContextSettings>,
        claim: SessionChange,
    ) -> StorageResult<String> {
        Ok(self
            .mutate(id, &claim, false, Some(context))
            .await?
            .config
            .model)
    }
    async fn read_latest(&self, id: &str) -> StorageResult<LatestSession> {
        let mut tx = self.read_tx().await?;
        let latest = match session_row(&mut tx, id, false).await? {
            SessionRow::Whole(stored) => (*stored).into(),
            SessionRow::PerTurn(header) => header.latest(&mut tx).await?,
        };
        tx.commit().await.map_err(backend)?;
        Ok(latest)
    }
    async fn read_request(&self, id: &str, request_id: &str) -> StorageResult<RequestTurn> {
        let mut tx = self.read_tx().await?;
        let request = match session_row(&mut tx, id, false).await? {
            SessionRow::Whole(stored) => RequestTurn::from_session(*stored, request_id),
            SessionRow::PerTurn(header) => header.request(&mut tx, request_id).await?,
        };
        tx.commit().await.map_err(backend)?;
        Ok(request)
    }
    async fn read_interaction(&self, id: &str, interaction: &InteractionId) -> StorageResult<Option<InteractionRecord>> {
        let mut tx = self.read_tx().await?;
        let record = match session_row(&mut tx, id, false).await? {
            SessionRow::Whole(stored) => stored.interaction_record(interaction).cloned(),
            SessionRow::PerTurn(header) => header.interaction(&mut tx, interaction).await?,
        };
        tx.commit().await.map_err(backend)?;
        Ok(record)
    }
    async fn read_model_transcript(&self, id: &str) -> StorageResult<ModelTranscript> {
        let mut tx = self.read_tx().await?;
        let transcript = match session_row(&mut tx, id, false).await? {
            SessionRow::Whole(stored) => ModelTranscript {
                session: *stored,
                earlier_calls_indexed: false,
            },
            SessionRow::PerTurn(header) => header.model_transcript(&mut tx).await?,
        };
        tx.commit().await.map_err(backend)?;
        Ok(transcript)
    }
    async fn has_prior_tool_call(
        &self,
        id: &str,
        turn_id: u64,
        candidate: &HistoryEntry,
    ) -> StorageResult<bool> {
        let mut conn = self.pool.acquire().await.map_err(backend)?;
        per_turn::repeated_call(&mut conn, id, turn_id, candidate).await
    }
    async fn poll_events(
        &self,
        id: &str,
        workflow_id: &str,
        after: Option<&SessionEventCursor>,
        limit: usize,
    ) -> StorageResult<SessionEvents> {
        let mut conn = self.pool.acquire().await.map_err(backend)?;
        match session_row(&mut conn, id, false).await? {
            SessionRow::Whole(stored) => stored.scoped_events(workflow_id, after, limit),
            SessionRow::PerTurn(header) => header.head.scoped_events(workflow_id, after, limit),
        }
    }
    async fn history_page(
        &self,
        id: &str,
        workflow_id: &str,
        options: SessionHistoryOptions,
    ) -> Result<SessionHistoryPage, SessionHistoryPageError> {
        crate::session_history::page(self, id, workflow_id, options).await
    }
    async fn list(&self, request: SessionListRequest) -> Result<SessionListPage, SessionListError> {
        type Row = (
            String,
            String,
            bool,
            bool,
            Option<String>,
            Option<Json<SessionBranch>>,
        );
        let mut query = QueryBuilder::new(
            "SELECT id, list_model, list_closed, list_has_owner, list_last_turn, list_branch \
             FROM rusty_bot_sessions WHERE list_namespace = ",
        );
        query
            .push_bind(request.namespace())
            .push(" AND list_task_queue = ")
            .push_bind(request.task_queue());
        if let Some(after) = request.after_id() {
            query.push(" AND id COLLATE \"C\" > ").push_bind(after);
        }
        query
            .push(" ORDER BY id COLLATE \"C\" LIMIT ")
            .push_bind(request.fetch_limit() as i64);
        let rows = query
            .build_query_as::<Row>()
            .fetch_all(&self.pool)
            .await
            .map_err(backend)?;
        let entries = rows
            .into_iter()
            .map(|(id, model, closed, has_owner, turn, branch)| {
                Ok(SessionListEntry {
                    id,
                    model,
                    state: SessionListState::from_storage(closed, has_owner),
                    last_turn_id: turn
                        .map(|id| id.parse().map_err(|_| SessionListError::InvalidPage))
                        .transpose()?,
                    branch: branch.map(|value| value.0),
                })
            })
            .collect::<Result<_, SessionListError>>()?;
        request.finish(entries)
    }
}
