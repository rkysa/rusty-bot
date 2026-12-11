//! Offline compatibility checks against the exact session Workflow on this build.

use crate::ChatSessionWorkflow;
use futures::FutureExt;
use std::{fmt, panic::AssertUnwindSafe, time::Duration};
use temporalio_common::{
    WorkflowDefinition,
    protos::temporal::api::{
        enums::v1::EventType,
        history::v1::{History, history_event::Attributes},
    },
};
use temporalio_sdk::workflow_replayer::{
    WorkflowReplayError, WorkflowReplayFailure, WorkflowReplayer, WorkflowReplayerOptions,
};

/// Maximum size of a single run in the Rust SDK's history JSON format.
pub const MAX_SESSION_REPLAY_BYTES: usize = 64 * 1024 * 1024;
const MAX_EVENTS: usize = 51_200;
const REPLAY_TIMEOUT: Duration = Duration::from_secs(60);

/// Replay failures never include event bodies, provider data or session IDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SessionReplayError {
    LimitExceeded,
    InvalidHistory,
    WrongWorkflowType,
    Nondeterministic,
    WorkflowTaskFailed,
    ReplayFailed,
    TimedOut,
}

impl fmt::Display for SessionReplayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::LimitExceeded => "session replay history exceeds its byte or event limit",
            Self::InvalidHistory => "invalid session replay history; use the Rust SDK history JSON for one run starting at event 1",
            Self::WrongWorkflowType => "history is not from the session Workflow",
            Self::Nondeterministic => "recorded session commands are incompatible with this build",
            Self::WorkflowTaskFailed => "session Workflow task failed during replay",
            Self::ReplayFailed => "session replay could not be verified",
            Self::TimedOut => "session replay timed out",
        })
    }
}
impl std::error::Error for SessionReplayError {}

/// Replays one trusted run taken from `temporalio_client::WorkflowHistory::to_json()`.
///
/// Call on a Tokio runtime. No Temporal service, Activities, provider, session storage, or
/// workspace is used. The check covers only the supplied history, which may be an open run.
/// Check each Continue-As-New run separately. Keep history exports private.
pub async fn replay_session_history(history_json: &[u8]) -> Result<(), SessionReplayError> {
    let (history, task_queue) = decode_history(history_json)?;
    let options = WorkflowReplayerOptions::new()
        .task_queue(task_queue)
        .register_workflow::<ChatSessionWorkflow>()
        .map_err(|_| SessionReplayError::ReplayFailed)?
        .build();
    let replayer = WorkflowReplayer::new(options).map_err(|_| SessionReplayError::ReplayFailed)?;
    let replay = AssertUnwindSafe(replayer.replay_workflow(history.into())).catch_unwind();
    tokio::time::timeout(REPLAY_TIMEOUT, replay)
        .await
        .map_err(|_| SessionReplayError::TimedOut)?
        .map_err(|_| SessionReplayError::ReplayFailed)?
        .map_err(replay_error)
}

fn replay_error(error: WorkflowReplayError) -> SessionReplayError {
    match error {
        WorkflowReplayError::Replay(WorkflowReplayFailure::InvalidHistory { .. }) => {
            SessionReplayError::InvalidHistory
        }
        WorkflowReplayError::Replay(WorkflowReplayFailure::Nondeterminism { .. }) => {
            SessionReplayError::Nondeterministic
        }
        WorkflowReplayError::Replay(WorkflowReplayFailure::WorkflowTaskFailure { .. }) => {
            SessionReplayError::WorkflowTaskFailed
        }
        _ => SessionReplayError::ReplayFailed,
    }
}

fn decode_history(bytes: &[u8]) -> Result<(History, String), SessionReplayError> {
    use SessionReplayError as E;
    if bytes.len() > MAX_SESSION_REPLAY_BYTES {
        return Err(E::LimitExceeded);
    }
    let history: History = serde_json::from_slice(bytes).map_err(|_| E::InvalidHistory)?;
    if history.events.len() > MAX_EVENTS {
        return Err(E::LimitExceeded);
    }
    let Some(start) = history.events.first() else {
        return Err(E::InvalidHistory);
    };
    let Some(Attributes::WorkflowExecutionStartedEventAttributes(attrs)) = &start.attributes else {
        return Err(E::InvalidHistory);
    };
    if start.event_type() != EventType::WorkflowExecutionStarted
        || attrs.original_execution_run_id.is_empty()
    {
        return Err(E::InvalidHistory);
    }
    let Some(wf_type) = &attrs.workflow_type else {
        return Err(E::InvalidHistory);
    };
    if wf_type.name != ChatSessionWorkflow::run.name() {
        return Err(E::WrongWorkflowType);
    }
    let queue = attrs
        .task_queue
        .as_ref()
        .map(|queue| queue.name.clone())
        .filter(|name| !name.is_empty())
        .ok_or(E::InvalidHistory)?;
    let mut completed_task = false;
    for (index, event) in history.events.iter().enumerate() {
        let kind = event.event_type();
        if event.event_id != index as i64 + 1
            || kind == EventType::Unspecified
            || event.attributes.is_none()
            || (index > 0 && kind == EventType::WorkflowExecutionStarted)
            || (index + 1 < history.events.len() && event.is_final_wf_execution_event())
        {
            return Err(E::InvalidHistory);
        }
        // Core expects a started task to be followed immediately by its outcome (if any).
        if kind == EventType::WorkflowTaskStarted {
            if !matches!(
                event.attributes,
                Some(Attributes::WorkflowTaskStartedEventAttributes(_))
            ) {
                return Err(E::InvalidHistory);
            }
            if let Some(next) = history.events.get(index + 1) {
                match next.event_type() {
                    EventType::WorkflowTaskCompleted
                        if matches!(
                            next.attributes,
                            Some(Attributes::WorkflowTaskCompletedEventAttributes(_))
                        ) =>
                    {
                        completed_task = true;
                    }
                    EventType::WorkflowTaskFailed
                    | EventType::WorkflowTaskTimedOut
                    | EventType::WorkflowExecutionTerminated
                    | EventType::WorkflowExecutionTimedOut => {}
                    _ => return Err(E::InvalidHistory),
                }
            }
        }
    }
    if !completed_task {
        return Err(E::InvalidHistory);
    }
    Ok((history, queue))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_limit_is_checked_before_decoding() {
        let oversized = vec![b' '; MAX_SESSION_REPLAY_BYTES + 1];
        assert_eq!(
            decode_history(&oversized),
            Err(SessionReplayError::LimitExceeded)
        );
    }
}
