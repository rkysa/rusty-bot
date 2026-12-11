//! Small storage-side views of sessions. A listing never needs the transcript.
use crate::{SessionBranch, StorageError, StoredSession};
use serde::{Deserialize, Serialize};

pub const MAX_SESSION_LIST_PAGE_SIZE: usize = 100;
const CURSOR_VERSION: u8 = 1;

/// Opaque, serializable keyset position. Keep it unchanged between requests.
/// A cursor does not grant access to a session or to a storage keyspace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionListCursor {
    version: u8,
    namespace: String,
    task_queue: String,
    after_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionListOptions {
    pub limit: usize,
    pub cursor: Option<SessionListCursor>,
}

impl Default for SessionListOptions {
    fn default() -> Self {
        Self {
            limit: 50,
            cursor: None,
        }
    }
}

/// Stored lifecycle, not a live Temporal execution status.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionListState {
    NotStarted,
    Open,
    Closed,
}

impl SessionListState {
    pub fn from_storage(closed: bool, has_owner: bool) -> Self {
        if closed {
            Self::Closed
        } else if has_owner {
            Self::Open
        } else {
            Self::NotStarted
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionListEntry {
    pub id: String,
    pub model: String,
    pub state: SessionListState,
    pub last_turn_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<SessionBranch>,
}

impl From<&StoredSession> for SessionListEntry {
    fn from(session: &StoredSession) -> Self {
        Self {
            id: session.config.id.clone(),
            model: session.config.model.clone(),
            state: SessionListState::from_storage(session.closed, session.owner_run.is_some()),
            last_turn_id: session.turns.last().map(|turn| turn.id),
            branch: session.branch.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionListPage {
    pub sessions: Vec<SessionListEntry>,
    pub next_cursor: Option<SessionListCursor>,
}

#[derive(Debug, thiserror::Error)]
pub enum SessionListError {
    #[error("this session storage does not support listing")]
    Unsupported,
    #[error("invalid session listing: {0}")]
    InvalidRequest(&'static str),
    #[error("session storage returned an invalid listing page")]
    InvalidPage,
    #[error(transparent)]
    Storage(#[from] StorageError),
}

/// Validated, scope-bound storage request. Order IDs by UTF-8 bytes, ascending.
/// Use only this namespace and task queue in the application's storage keyspace.
#[derive(Clone, Debug)]
pub struct SessionListRequest {
    namespace: String,
    task_queue: String,
    options: SessionListOptions,
}

impl SessionListRequest {
    pub fn new(
        namespace: String,
        task_queue: String,
        options: SessionListOptions,
    ) -> Result<Self, SessionListError> {
        if namespace.trim().is_empty() || task_queue.trim().is_empty() {
            return Err(SessionListError::InvalidRequest(
                "blank namespace or task queue",
            ));
        }
        if !(1..=MAX_SESSION_LIST_PAGE_SIZE).contains(&options.limit) {
            return Err(SessionListError::InvalidRequest("limit out of range"));
        }
        if options.cursor.as_ref().is_some_and(|cursor| {
            cursor.version != CURSOR_VERSION
                || cursor.namespace != namespace
                || cursor.task_queue != task_queue
                || cursor.after_id.trim().is_empty()
        }) {
            return Err(SessionListError::InvalidRequest(
                "invalid cursor for this scope",
            ));
        }
        Ok(Self {
            namespace,
            task_queue,
            options,
        })
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    pub fn task_queue(&self) -> &str {
        &self.task_queue
    }

    pub fn after_id(&self) -> Option<&str> {
        self.options
            .cursor
            .as_ref()
            .map(|cursor| cursor.after_id.as_str())
    }

    /// Fetch one extra entry to distinguish the final page from a full page.
    pub fn fetch_limit(&self) -> usize {
        self.options.limit + 1
    }

    /// Finish an adapter page using at most `fetch_limit()` sorted entries.
    pub fn finish(
        &self,
        mut rows: Vec<SessionListEntry>,
    ) -> Result<SessionListPage, SessionListError> {
        if rows.len() > self.fetch_limit()
            || rows.first().is_some_and(|row| {
                self.after_id()
                    .is_some_and(|after| row.id.as_str() <= after)
            })
            || rows.windows(2).any(|pair| pair[0].id >= pair[1].id)
        {
            return Err(SessionListError::InvalidPage);
        }
        let next_cursor = if rows.len() == self.fetch_limit() {
            rows.pop();
            Some(SessionListCursor {
                version: CURSOR_VERSION,
                namespace: self.namespace.clone(),
                task_queue: self.task_queue.clone(),
                after_id: rows.last().expect("positive page size").id.clone(),
            })
        } else {
            None
        };
        Ok(SessionListPage {
            sessions: rows,
            next_cursor,
        })
    }
}
