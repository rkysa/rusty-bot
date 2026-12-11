//! Keyset pages of settled canonical history. No mutable draft can enter a
//! scan, and a page never trims or silently omits a large entry.
use crate::{HistoryEntry, StorageError, StoredSession};
use serde::{Deserialize, Serialize};
use std::io::{self, Write};

pub const MAX_SESSION_HISTORY_PAGE_SIZE: usize = 100;
/// Aggregate compact JSON size of returned entries, excluding the page envelope.
pub const MAX_SESSION_HISTORY_PAGE_BYTES: usize = 8 * 1024 * 1024;
const VERSION: u8 = 1;
/// Bounded lookahead label; even an oversized entry may have a huge ID.
#[doc(hidden)]
pub const SESSION_HISTORY_ID_PREVIEW_CHARS: usize = 256;

/// Opaque keyset within a single logical session and fixed settled prefix.
/// This is a position, not authorization or a signed token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionHistoryCursor {
    version: u8,
    workflow_id: String,
    through_turn_id: u64,
    after: (u64, u32),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionHistoryOptions {
    pub limit: usize,
    pub cursor: Option<SessionHistoryCursor>,
}

impl Default for SessionHistoryOptions {
    fn default() -> Self {
        Self {
            limit: 50,
            cursor: None,
        }
    }
}

impl SessionHistoryOptions {
    pub(crate) fn validate(&self) -> Result<(), SessionHistoryPageError> {
        if !(1..=MAX_SESSION_HISTORY_PAGE_SIZE).contains(&self.limit) {
            return Err(SessionHistoryPageError::InvalidRequest(
                "limit out of range",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionHistoryPage {
    pub entries: Vec<HistoryEntry>,
    /// Settled high-water captured on the first page. Zero means initial
    /// instructions/history only. Later turns require a new scan.
    pub through_turn_id: u64,
    pub next_cursor: Option<SessionHistoryCursor>,
}

#[derive(Debug, thiserror::Error)]
pub enum SessionHistoryPageError {
    #[error("invalid session history request: {0}")]
    InvalidRequest(&'static str),
    #[error("session storage returned an invalid history page")]
    InvalidPage,
    /// `entry_id` is a display prefix, at most 256 Unicode characters.
    #[error("history entry {entry_id:?} needs {bytes} bytes and cannot fit in a page")]
    EntryTooLarge { entry_id: String, bytes: usize },
    #[error(transparent)]
    Storage(#[from] StorageError),
}

#[doc(hidden)]
pub struct SessionHistoryIndex {
    pub position: (u64, u32),
    pub entry_id: String,
    pub bytes: usize,
}

/// Size an entry without creating a second payload buffer.
#[doc(hidden)]
pub fn history_entry_bytes(entry: &HistoryEntry) -> Result<usize, SessionHistoryPageError> {
    struct Count(usize);
    impl Write for Count {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 = self
                .0
                .checked_add(bytes.len())
                .ok_or_else(|| io::Error::other("entry too large"))?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, entry).map_err(|_| SessionHistoryPageError::InvalidPage)?;
    Ok(count.0)
}

/// Shared cursor and budget logic. Backends can read index metadata first and
/// fetch bodies only for the accepted positions, within the same revision.
#[doc(hidden)]
pub struct SessionHistoryScan {
    cursor: SessionHistoryCursor,
    after: Option<(u64, u32)>,
    limit: usize,
    remaining: usize,
    accepted: Vec<SessionHistoryIndex>,
    has_more: bool,
}

impl SessionHistoryScan {
    pub fn new(
        workflow_id: &str,
        latest_settled: u64,
        options: SessionHistoryOptions,
    ) -> Result<Self, SessionHistoryPageError> {
        options.validate()?;
        let after = options.cursor.as_ref().map(|cursor| cursor.after);
        let cursor = options.cursor.unwrap_or_else(|| SessionHistoryCursor {
            version: VERSION,
            workflow_id: workflow_id.into(),
            through_turn_id: latest_settled,
            after: (0, 0),
        });
        if cursor.version != VERSION
            || cursor.workflow_id != workflow_id
            || cursor.through_turn_id > latest_settled
            || cursor.after.0 > cursor.through_turn_id
        {
            return Err(SessionHistoryPageError::InvalidRequest(
                "invalid cursor for this session",
            ));
        }
        Ok(Self {
            cursor,
            after,
            limit: options.limit,
            remaining: MAX_SESSION_HISTORY_PAGE_BYTES,
            accepted: Vec::with_capacity(options.limit),
            has_more: false,
        })
    }

    pub fn after(&self) -> Option<(u64, u32)> {
        self.after
    }

    pub fn through_turn_id(&self) -> u64 {
        self.cursor.through_turn_id
    }

    pub fn fetch_limit(&self) -> usize {
        self.limit + 1
    }

    pub fn positions(&self) -> impl Iterator<Item = (u64, u32)> + '_ {
        self.accepted.iter().map(|row| row.position)
    }

    /// Feed strictly ordered metadata. False means stop; the next page begins
    /// after the last accepted entry, not after this lookahead.
    pub fn consider(&mut self, row: SessionHistoryIndex) -> Result<bool, SessionHistoryPageError> {
        let previous = self.accepted.last().map(|row| row.position).or(self.after);
        if self.has_more
            || previous.is_some_and(|p| row.position <= p)
            || row.position.0 > self.cursor.through_turn_id
            || row.bytes == 0
            || row.entry_id.chars().count() > SESSION_HISTORY_ID_PREVIEW_CHARS
        {
            return Err(SessionHistoryPageError::InvalidPage);
        }
        if self.accepted.is_empty() && row.bytes > self.remaining {
            return Err(SessionHistoryPageError::EntryTooLarge {
                entry_id: row.entry_id,
                bytes: row.bytes,
            });
        }
        if self.accepted.len() == self.limit || row.bytes > self.remaining {
            self.has_more = true;
            return Ok(false);
        }
        self.remaining -= row.bytes;
        self.accepted.push(row);
        Ok(true)
    }

    pub fn finish(
        mut self,
        entries: Vec<HistoryEntry>,
    ) -> Result<SessionHistoryPage, SessionHistoryPageError> {
        if entries.len() != self.accepted.len() {
            return Err(SessionHistoryPageError::InvalidPage);
        }
        for (entry, row) in entries.iter().zip(&self.accepted) {
            if !entry
                .id
                .chars()
                .take(SESSION_HISTORY_ID_PREVIEW_CHARS)
                .eq(row.entry_id.chars())
                || history_entry_bytes(entry)? != row.bytes
            {
                return Err(SessionHistoryPageError::InvalidPage);
            }
        }
        let through_turn_id = self.cursor.through_turn_id;
        let next_cursor = if self.has_more {
            self.cursor.after = self
                .accepted
                .last()
                .ok_or(SessionHistoryPageError::InvalidPage)?
                .position;
            Some(self.cursor)
        } else {
            None
        };
        Ok(SessionHistoryPage {
            entries,
            through_turn_id,
            next_cursor,
        })
    }
}

impl StoredSession {
    pub fn history_page(
        &self,
        workflow_id: &str,
        options: SessionHistoryOptions,
    ) -> Result<SessionHistoryPage, SessionHistoryPageError> {
        if self.workflow_id != workflow_id {
            return Err(SessionHistoryPageError::InvalidRequest(
                "stored logical session identity changed",
            ));
        }
        let last = self
            .turns
            .iter()
            .rev()
            .find(|turn| turn.result.is_some())
            .map_or(0, |turn| turn.id);
        let mut scan = SessionHistoryScan::new(workflow_id, last, options)?;
        let mut entries = vec![];
        let after = scan.after();
        let through = scan.through_turn_id();
        let mut consider = |turn_id, index: usize, entry: &HistoryEntry| {
            let position = (
                turn_id,
                u32::try_from(index).map_err(|_| SessionHistoryPageError::InvalidPage)?,
            );
            if after.is_some_and(|after| position <= after) {
                return Ok(true);
            }
            if !scan.consider(SessionHistoryIndex {
                position,
                entry_id: entry
                    .id
                    .chars()
                    .take(SESSION_HISTORY_ID_PREVIEW_CHARS)
                    .collect(),
                bytes: history_entry_bytes(entry)?,
            })? {
                return Ok(false);
            }
            entries.push(entry.clone());
            Ok::<_, SessionHistoryPageError>(true)
        };
        for (i, entry) in self.config.initial_history.entries.iter().enumerate() {
            if !consider(0, i, entry)? {
                return scan.finish(entries);
            }
        }
        let start = self
            .turns
            .partition_point(|turn| after.is_some_and(|after| turn.id < after.0));
        for turn in self
            .turns
            .iter()
            .skip(start)
            .take_while(|turn| turn.id <= through)
        {
            if turn.result.is_none() {
                continue;
            }
            if !consider(turn.id, 0, &turn.user_entry())? {
                return scan.finish(entries);
            }
            for (i, entry) in turn.confirmed_steps().enumerate() {
                if !consider(turn.id, i + 1, entry)? {
                    return scan.finish(entries);
                }
            }
            if let Some(tail) = turn.history_tail() {
                if !consider(turn.id, turn.steps.len() + 1, &tail)? {
                    return scan.finish(entries);
                }
            }
        }
        scan.finish(entries)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ChatHistory, ConversationMessage, SessionChange, SessionConfig};

    fn session() -> StoredSession {
        let mut stored = StoredSession::new(
            SessionConfig {
                id: "session".into(),
                model: "fake".into(),
                namespace: "test".into(),
                task_queue: "queue".into(),
                idle_timeout_ms: 1000,
                workspace: None,
                initial_history: ChatHistory {
                    entries: vec![HistoryEntry::completed(
                        "system",
                        ConversationMessage::system("instructions"),
                    )],
                    ..ChatHistory::default()
                },
            },
            "workflow".into(),
        );
        stored
            .apply(&SessionChange::Claim {
                run_id: "run".into(),
            })
            .unwrap();
        stored
    }

    fn begin(stored: &mut StoredSession, id: u64) {
        stored
            .apply(&SessionChange::Begin {
                run_id: "run".into(),
                request_id: format!("r{id}"),
                text: format!("ask {id}"),
            })
            .unwrap();
    }
    fn settle(stored: &mut StoredSession, id: u64, result: Result<String, String>) {
        stored
            .apply(&SessionChange::Finish {
                run_id: "run".into(),
                turn_id: id,
                result,
            })
            .unwrap();
    }

    #[test]
    fn pages_pin_settled_boundary_and_keep_exact_failed_entries() {
        let mut stored = session();
        begin(&mut stored, 1);
        settle(&mut stored, 1, Err("known failure".into()));
        begin(&mut stored, 2);
        let mut expected = stored.history().entries;
        expected.truncate(3);
        let page = |stored: &StoredSession, cursor| {
            stored.history_page("workflow", SessionHistoryOptions { limit: 2, cursor })
        };
        let first = page(&stored, None).unwrap();
        assert_eq!(first.through_turn_id, 1);
        assert_eq!(first.entries, expected[..2]);
        settle(&mut stored, 2, Ok("later".into()));
        let last = page(&stored, first.next_cursor.clone()).unwrap();
        assert_eq!(last.through_turn_id, 1);
        assert_eq!(last.entries, expected[2..]);
        assert!(last.next_cursor.is_none());
        assert_eq!(page(&stored, None).unwrap().through_turn_id, 2);
        assert!(matches!(
            stored.history_page("foreign", SessionHistoryOptions::default()),
            Err(SessionHistoryPageError::InvalidRequest(_))
        ));
        stored.workflow_id = "new-scope".into();
        assert!(matches!(
            stored.history_page(
                "new-scope",
                SessionHistoryOptions {
                    cursor: first.next_cursor,
                    ..SessionHistoryOptions::default()
                }
            ),
            Err(SessionHistoryPageError::InvalidRequest(_))
        ));
    }

    #[test]
    fn byte_budget_returns_continuation_or_explicit_oversize_never_truncation() {
        let mut stored = session();
        begin(&mut stored, 1);
        settle(
            &mut stored,
            1,
            Ok("x".repeat(MAX_SESSION_HISTORY_PAGE_BYTES / 2)),
        );
        begin(&mut stored, 2);
        settle(
            &mut stored,
            2,
            Ok("y".repeat(MAX_SESSION_HISTORY_PAGE_BYTES / 2)),
        );
        let first = stored
            .history_page("workflow", SessionHistoryOptions::default())
            .unwrap();
        assert_eq!(first.entries.len(), 4);
        let last = stored
            .history_page(
                "workflow",
                SessionHistoryOptions {
                    cursor: first.next_cursor,
                    ..SessionHistoryOptions::default()
                },
            )
            .unwrap();
        assert_eq!(last.entries.len(), 1);
        assert_eq!(
            last.entries[0].message.text_only().unwrap().len(),
            MAX_SESSION_HISTORY_PAGE_BYTES / 2
        );
        assert!(last.next_cursor.is_none());
        begin(&mut stored, 3);
        settle(
            &mut stored,
            3,
            Ok("z".repeat(MAX_SESSION_HISTORY_PAGE_BYTES)),
        );
        let mut cursor = None;
        let mut oversize = false;
        for _ in 0..4 {
            match stored.history_page(
                "workflow",
                SessionHistoryOptions {
                    cursor,
                    ..SessionHistoryOptions::default()
                },
            ) {
                Ok(page) => cursor = Some(page.next_cursor.expect("a later oversized entry")),
                Err(SessionHistoryPageError::EntryTooLarge { entry_id, bytes }) => {
                    assert_eq!(entry_id, "turn:3:assistant");
                    assert!(bytes > MAX_SESSION_HISTORY_PAGE_BYTES);
                    oversize = true;
                    break;
                }
                other => panic!("unexpected page: {other:?}"),
            }
        }
        assert!(oversize);
    }
}
