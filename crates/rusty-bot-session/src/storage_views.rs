//! Small projections for storage adapters. Full reads and changes remain the
//! compatibility contract; an adapter can implement these without loading old turns.
use crate::{
    QueuedRequest, SessionChange, StorageError, StorageResult, StoredSession, StoredTurn,
    ToolAuthorizationRevision, TurnStop,
};

#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default)]
pub struct SessionMutationFacts {
    pub reuses_earlier_call_id: bool,
    pub compaction_boundary: Option<u64>,
}

#[doc(hidden)]
#[derive(Debug)]
pub struct LatestSession {
    pub session_id: String,
    pub namespace: String,
    pub workspace: Option<rusty_bot_workspace::WorkspaceRef>,
    pub workflow_id: String,
    pub owner_run: Option<String>,
    pub closed: bool,
    pub runtime_revision: Option<String>,
    pub discovered_tools: std::collections::BTreeMap<String, u64>,
    pub model: String,
    pub context: Option<crate::ContextSettings>,
    pub tool_authorization: Option<ToolAuthorizationRevision>,
    pub turn: Option<StoredTurn>,
}

impl From<StoredSession> for LatestSession {
    fn from(mut stored: StoredSession) -> Self {
        Self {
            session_id: stored.config.id,
            namespace: stored.config.namespace,
            workspace: stored.config.workspace,
            workflow_id: stored.workflow_id,
            owner_run: stored.owner_run,
            closed: stored.closed,
            runtime_revision: stored.runtime_revision,
            discovered_tools: stored.discovered_tools,
            model: stored.config.model,
            context: stored.context,
            tool_authorization: stored.tool_authorization,
            turn: stored.turns.pop(),
        }
    }
}

/// Model-only working set, never an authoritative transcript. If an adapter
/// elides previous successful turns it must support exact indexed call checks.
#[doc(hidden)]
pub struct ModelTranscript {
    pub session: StoredSession,
    pub earlier_calls_indexed: bool,
}

#[doc(hidden)]
#[derive(Debug)]
pub struct RequestTurn {
    pub multimodal_input: bool,
    pub workflow_id: String,
    pub namespace: String,
    pub task_queue: String,
    pub queued: Option<QueuedRequest>,
    /// Present for a bounded request that is still waiting to start.
    pub queued_since_ms: Option<u64>,
    pub turn: Option<StoredTurn>,
}

impl RequestTurn {
    /// The head and turn must be read at the same revision. Pass only a turn
    /// with this request ID from the session's own (not inherited) history.
    pub fn from_parts(head: &StoredSession, id: &str, turn: Option<StoredTurn>) -> Self {
        let queued = head.queued_request(id);
        let queued_since_ms = match (queued, head.admission_limits()) {
            (Some(QueuedRequest::Waiting { expires_at_ms: Some(expiry) }), Some(limits)) => {
                expiry.checked_sub(limits.queue_timeout_ms)
            }
            _ => None,
        };
        Self {
            multimodal_input: head.multimodal_input,
            workflow_id: head.workflow_id.clone(),
            namespace: head.config.namespace.clone(),
            task_queue: head.config.task_queue.clone(),
            queued,
            queued_since_ms,
            turn,
        }
    }

    pub fn from_session(mut stored: StoredSession, id: &str) -> Self {
        let turn_id = stored.request_turn(id).map(|turn| turn.id);
        let turn = turn_id.and_then(|id| stored.turns.drain(..).find(|turn| turn.id == id));
        Self::from_parts(&stored, id, turn)
    }
}

#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionChangeSummary {
    pub model: String,
    /// For Begin, the exact request's turn (including a deduplicated older turn).
    /// For other transitions, the latest turn, or zero if there are no turns.
    pub last_turn_id: u64,
    pub settled: Option<Result<String, String>>,
    pub stop: Option<TurnStop>,
}

impl SessionChangeSummary {
    pub fn from_session(stored: &StoredSession, change: &SessionChange) -> StorageResult<Self> {
        let (turn, include_result) = match change {
            SessionChange::Begin { request_id, .. }
            | SessionChange::BeginContent { request_id, .. } => (
                Some(
                    stored
                        .request_turn(request_id)
                        .ok_or(StorageError::NotFound)?,
                ),
                true,
            ),
            SessionChange::FinishStoppedWithToolReceipt { turn_id, .. } => (
                Some(
                    stored
                        .turns
                        .last()
                        .filter(|turn| turn.id == *turn_id)
                        .ok_or(StorageError::NotFound)?,
                ),
                true,
            ),
            _ => (stored.turns.last(), false),
        };
        let terminal = turn.filter(|_| include_result);
        Ok(Self {
            model: stored.config.model.clone(),
            last_turn_id: turn.map_or(0, |turn| turn.id),
            settled: terminal.and_then(|turn| turn.result.clone()),
            stop: terminal.and_then(|turn| turn.stop.clone()),
        })
    }
}
