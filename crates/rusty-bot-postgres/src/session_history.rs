//! PostgreSQL keyset scans: select only small index rows, then the selected
//! canonical bodies. Both queries run in the same read-only snapshot.
use crate::sessions::{backend, invalid_session_data, session_row, PgSessionStorage};
use crate::sessions_per_turn::{encode_json, SessionRow};
use rusty_bot_session::{
    history_entry_bytes, HistoryEntry, SessionHistoryIndex, SessionHistoryOptions,
    SessionHistoryPage, SessionHistoryPageError, SessionHistoryScan, StorageError, StorageResult,
    StoredTurn, SESSION_HISTORY_ID_PREVIEW_CHARS,
};
use sqlx::{types::Json, PgConnection};

pub(super) async fn page(
    storage: &PgSessionStorage,
    id: &str,
    workflow_id: &str,
    options: SessionHistoryOptions,
) -> Result<SessionHistoryPage, SessionHistoryPageError> {
    if !(1..=rusty_bot_session::MAX_SESSION_HISTORY_PAGE_SIZE).contains(&options.limit) {
        return Err(SessionHistoryPageError::InvalidRequest(
            "limit out of range",
        ));
    }
    let mut tx = storage.read_tx().await?;
    let result = match session_row(&mut tx, id, false).await? {
        SessionRow::Whole(stored) => stored.history_page(workflow_id, options)?,
        SessionRow::PerTurn(header) => {
            if header.head.workflow_id != workflow_id {
                return Err(SessionHistoryPageError::InvalidRequest(
                    "stored logical session identity changed",
                ));
            }
            page_indexed(&mut tx, id, workflow_id, options).await?
        }
    };
    tx.commit().await.map_err(backend)?;
    Ok(result)
}

async fn page_indexed(
    conn: &mut PgConnection,
    id: &str,
    workflow_id: &str,
    options: SessionHistoryOptions,
) -> Result<SessionHistoryPage, SessionHistoryPageError> {
    let latest = sqlx::query_scalar::<_, i64>(
        "SELECT turn_id FROM rusty_bot_session_history_v1 WHERE session_id = $1
         ORDER BY turn_id DESC, entry_index DESC LIMIT 1",
    )
    .bind(id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?
    .unwrap_or(0);
    let mut scan = SessionHistoryScan::new(workflow_id, latest as u64, options)?;
    let (after_turn, after_entry) = scan
        .after()
        .map_or((0, -1), |(turn, entry)| (turn as i64, i64::from(entry)));
    // The cursor is public input; a position outside PostgreSQL's key range is
    // not a valid continuation of one of these sessions.
    let after_entry = i32::try_from(after_entry)
        .map_err(|_| SessionHistoryPageError::InvalidRequest("invalid cursor position"))?;
    let rows: Vec<(i64, i32, String, i64)> = sqlx::query_as(
        "SELECT turn_id, entry_index, left(entry_id, $6), byte_len FROM rusty_bot_session_history_v1
         WHERE session_id = $1 AND (turn_id, entry_index) > ($2, $3) AND turn_id <= $4
         ORDER BY turn_id, entry_index LIMIT $5",
    )
    .bind(id)
    .bind(after_turn)
    .bind(after_entry)
    .bind(scan.through_turn_id() as i64)
    .bind(scan.fetch_limit() as i64)
    .bind(SESSION_HISTORY_ID_PREVIEW_CHARS as i32)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend)?;
    for (turn, entry, entry_id, bytes) in rows {
        if !scan.consider(SessionHistoryIndex {
            position: (turn as u64, entry as u32),
            entry_id,
            bytes: usize::try_from(bytes).map_err(|_| SessionHistoryPageError::InvalidPage)?,
        })? {
            break;
        }
    }
    let (turns, positions): (Vec<i64>, Vec<i32>) = scan
        .positions()
        .map(|(turn, entry)| (turn as i64, entry as i32))
        .unzip();
    let entries = if turns.is_empty() {
        vec![]
    } else {
        sqlx::query_scalar::<_, Json<HistoryEntry>>(
            "SELECT CASE
                WHEN idx.inline_entry IS NOT NULL THEN idx.inline_entry
                WHEN idx.turn_id = 0 THEN initial.history -> 'entries' -> idx.entry_index
                WHEN idx.entry_index <= json_array_length(turn.document -> 'steps')
                    THEN turn.document -> 'steps' -> (idx.entry_index - 1)
                ELSE turn.document -> 'response' END
             FROM unnest($2::bigint[], $3::integer[]) WITH ORDINALITY AS wanted(turn_id, entry_index, n)
             JOIN rusty_bot_session_history_v1 AS idx ON idx.session_id = $1
                AND idx.turn_id = wanted.turn_id AND idx.entry_index = wanted.entry_index
             LEFT JOIN rusty_bot_session_initial_v1 AS initial ON idx.turn_id = 0 AND initial.session_id = $1
             LEFT JOIN rusty_bot_session_turns_v1 AS turn ON idx.turn_id <> 0
                AND idx.inline_entry IS NULL AND turn.session_id = $1 AND turn.turn_id = idx.turn_id
             ORDER BY wanted.n",
        ).bind(id).bind(turns).bind(positions).fetch_all(conn).await.map_err(backend)?
            .into_iter().map(|row| row.0).collect()
    };
    scan.finish(entries)
}

pub(super) async fn index_initial(
    conn: &mut PgConnection,
    id: &str,
    entries: &[HistoryEntry],
) -> StorageResult<()> {
    let positions = entries
        .iter()
        .enumerate()
        .map(|(i, entry)| (i, entry, false))
        .collect();
    index_entries(conn, id, 0, positions).await
}

pub(super) async fn index_settled(
    conn: &mut PgConnection,
    id: &str,
    turn_id: i64,
    turn: &StoredTurn,
) -> StorageResult<()> {
    let user = turn.user_entry();
    let tail = turn.history_tail();
    let positions = std::iter::once((0, &user, true))
        .chain(
            turn.confirmed_steps()
                .enumerate()
                // A sparse receipt on an interrupted batch isn't addressable as steps[i].
                .map(|(i, entry)| (i + 1, entry, i >= turn.steps.len())),
        )
        .chain(
            tail.as_ref()
                .map(|entry| (turn.steps.len() + 1, entry, turn.response.is_none())),
        )
        .collect();
    index_entries(conn, id, turn_id, positions).await
}

async fn index_entries(
    conn: &mut PgConnection,
    id: &str,
    turn_id: i64,
    positions: Vec<(usize, &HistoryEntry, bool)>,
) -> StorageResult<()> {
    use sqlx::QueryBuilder;
    // Keep the statement well below the PostgreSQL bind-parameter limit.
    for positions in positions.chunks(100) {
        let mut query = QueryBuilder::new(
            "INSERT INTO rusty_bot_session_history_v1(session_id, turn_id, entry_index, entry_id, byte_len, inline_entry) ",
        );
        let batch = positions
            .iter()
            .copied()
            .map(|(i, entry, inline)| {
                Ok((
                    i32::try_from(i).map_err(|_| {
                        StorageError::Conflict("too many history entries in one turn".into())
                    })?,
                    entry,
                    i64::try_from(
                        history_entry_bytes(entry)
                            .map_err(|_| invalid_session_data())?,
                    )
                    .map_err(|_| {
                        StorageError::Conflict("history entry too large to index".into())
                    })?,
                    inline.then(|| encode_json(entry)).transpose()?,
                ))
            })
            .collect::<StorageResult<Vec<_>>>()?;
        query.push_values(batch, |mut b, (i, entry, size, inline)| {
            b.push_bind(id)
                .push_bind(turn_id)
                .push_bind(i)
                .push_bind(&entry.id)
                .push_bind(size)
                .push_bind(inline)
                .push_unseparated("::text::json");
        });
        query.build().execute(&mut *conn).await.map_err(backend)?;
    }
    Ok(())
}
