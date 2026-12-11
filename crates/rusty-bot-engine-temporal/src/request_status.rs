//! Storage-only request tickets. Looking up a ticket never reopens a workflow.
use crate::{
    EngineResult, NeverStartedReason, PendingSettlement, SessionStorage, TurnResult, UncertainTool,
};
use rusty_bot_session::{QueuedRequest, RequestTurn, StorageError, StoredTurn};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};

/// Last committed evidence for one stable request ID. It does not guess whether
/// an unacknowledged remote effect took place.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RequestStatus {
    Unknown,
    Waiting {
        expires_at_ms: Option<u64>,
    },
    Active {
        turn_id: u64,
    },
    NeverStarted(NeverStartedReason),
    Settled {
        turn_id: u64,
        result: TurnResult,
        uncertain_tools: Vec<UncertainTool>,
    },
}

/// Redacted diagnostics, not proof of tool execution or the request outcome.
/// See [`RequestStatus`] for the last committed outcome and receipt references.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct RequestHealth {
    /// Approximate age while waiting, when the storage record has a queue deadline.
    pub queue_age: Option<Duration>,
    /// Durable provider dispatch reservations. A lost acknowledgment can leave a
    /// reservation even when the provider was never contacted. `None` means untracked.
    pub provider_dispatches_reserved: Option<usize>,
    /// Upper bound on wire attempts reserved, not a measured request count.
    pub provider_attempts_reserved: Option<u64>,
    /// Started calls without a durable acknowledgment. They may still be running.
    pub unresolved_effects: usize,
    /// Best-effort annotations from Temporal, scoped to this request's turn.
    /// `None` means not queried or unavailable, not that settlement has finished.
    pub pending_settlements: Option<Vec<PendingSettlement>>,
}

/// A status reader for a single namespace and task queue. The host must still
/// authenticate callers and check that they own the requested session.
#[derive(Clone)]
pub struct RequestReader {
    storage: Arc<dyn SessionStorage>,
    namespace: String,
    task_queue: String,
}

impl RequestReader {
    pub fn new(
        storage: Arc<dyn SessionStorage>,
        namespace: impl Into<String>,
        task_queue: impl Into<String>,
    ) -> Self {
        Self {
            storage,
            namespace: namespace.into(),
            task_queue: task_queue.into(),
        }
    }

    pub async fn request_status(
        &self,
        session_id: &str,
        request_id: &str,
    ) -> EngineResult<RequestStatus> {
        Ok(status(self.read_scoped(session_id, request_id).await?))
    }

    /// Read committed health evidence without connecting to Temporal.
    pub async fn request_health(
        &self,
        session_id: &str,
        request_id: &str,
    ) -> EngineResult<RequestHealth> {
        Ok(health(
            &self.read_scoped(session_id, request_id).await?,
            now_ms(),
        ))
    }

    async fn read_scoped(
        &self,
        session_id: &str,
        request_id: &str,
    ) -> Result<RequestTurn, StorageError> {
        let view = read(self.storage.as_ref(), session_id, request_id).await?;
        if view.namespace != self.namespace || view.task_queue != self.task_queue {
            return Err(StorageError::NotFound);
        }
        Ok(view)
    }
}

pub(crate) async fn read(
    storage: &dyn SessionStorage,
    session_id: &str,
    request_id: &str,
) -> Result<RequestTurn, StorageError> {
    if request_id.trim().is_empty() {
        return Err(StorageError::Conflict(
            "request ID must not be blank".into(),
        ));
    }
    storage.read_request(session_id, request_id).await
}

pub(crate) fn status(view: RequestTurn) -> RequestStatus {
    if let Some(turn) = view.turn {
        return match crate::persistence::settled_turn(&turn) {
            Some(result) => RequestStatus::Settled {
                turn_id: turn.id,
                result,
                uncertain_tools: unresolved(&turn),
            },
            None => RequestStatus::Active { turn_id: turn.id },
        };
    }
    match view.queued {
        Some(QueuedRequest::Waiting { expires_at_ms }) => RequestStatus::Waiting { expires_at_ms },
        Some(QueuedRequest::NeverStarted(reason)) => RequestStatus::NeverStarted(reason),
        None => RequestStatus::Unknown,
    }
}

pub(crate) fn health(view: &RequestTurn, now_ms: u64) -> RequestHealth {
    let turn = view.turn.as_ref();
    let reserved = turn.and_then(|t| t.durable.reliability.as_deref());
    RequestHealth {
        queue_age: view
            .queued_since_ms
            .map(|since| Duration::from_millis(now_ms.saturating_sub(since))),
        provider_dispatches_reserved: reserved.map(|r| r.reservations.len()),
        provider_attempts_reserved: reserved.map(|r| r.reserved()),
        unresolved_effects: turn.map_or(0, |t| {
            let count = t.unacknowledged_tools().count();
            count.max(usize::from(
                t.stop.as_ref().is_some_and(|s| s.uncertain_tool.is_some()) && t.result.is_some(),
            ))
        }),
        pending_settlements: None,
    }
}

fn unresolved(turn: &StoredTurn) -> Vec<UncertainTool> {
    let mut calls: Vec<_> = turn
        .unacknowledged_tools()
        .map(|call| UncertainTool {
            call_id: call.id.clone(),
            name: call.name.clone(),
        })
        .collect();
    if calls.is_empty()
        && let Some(tool) = turn
            .stop
            .as_ref()
            .and_then(|stop| stop.uncertain_tool.clone())
    {
        calls.push(tool);
    }
    calls
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
