//! Claim check for tool results: the Activity commits the canonical step, and
//! Temporal records only its acknowledgement. No second blob store is needed.
use super::*;
use rusty_bot_session::LatestSession;
use std::io;

/// Historical tool-step limit. New receipts are limited by their storage backend.
pub const MAX_STORED_TOOL_RESULT_BYTES: usize = 8 * 1024 * 1024;

#[doc(hidden)]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RecordedToolInput {
    pub(crate) tool: ToolActivityInput,
    pub(crate) step: usize,
    pub(crate) authorization: Option<ToolAuthorizationRevision>,
}

#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedToolOutcome {
    Committed,
    // Kept to decode Activity completions already recorded in Temporal.
    OutputTooLarge,
    PermissionUnavailable,
}

pub(super) fn tool_entry(
    turn_id: u64,
    step: usize,
    call: ToolInvocation,
    output: ToolOutput,
) -> HistoryEntry {
    let mut entry = HistoryEntry::completed(
        format!("turn:{turn_id}:step:{step}"),
        ConversationMessage::Tool {
            call_id: call.id,
            name: call.name,
            content: output.content,
            is_error: output.is_error,
        },
    );
    entry.turn_id = Some(turn_id);
    if let Some(details) = output.details {
        entry.metadata.insert("tool_details".into(), details);
    }
    entry
}

fn uncertain() -> ActivityError {
    io::Error::other("tool outcome could not be acknowledged").into()
}

pub(super) async fn execute(
    activities: &ToolActivities,
    ctx: &ActivityContext,
    input: RecordedToolInput,
) -> Result<RecordedToolOutcome, ActivityError> {
    // Only the trusted Workflow schedules this after an Allow when required.
    if activities.registry.authorizer_revision() != input.authorization.as_ref()
        || input.authorization.is_some()
            && activities
                .registry
                .validate_registration(&input.tool.validation())
                .is_err()
    {
        return Ok(RecordedToolOutcome::PermissionUnavailable);
    }
    let info = ctx.info();
    let run_id = info.workflow_run_id.as_deref().ok_or_else(uncertain)?;
    let workflow_id = info.workflow_id.as_deref().ok_or_else(uncertain)?;
    let cancel = CancellationToken::new();
    activity_work::run(
        ctx,
        cancel.clone(),
        async {
            let tool = &input.tool;
            let stored = activities
                .storage
                .read_latest(&tool.session_id)
                .await
                .map_err(|_| uncertain())?;
            if stored.tool_authorization != input.authorization {
                return Ok(RecordedToolOutcome::PermissionUnavailable);
            }
            let state = check_step(&stored, &input, run_id, workflow_id, &info.namespace)?;
            drop(stored);
            if state == StepState::Committed {
                return Ok(RecordedToolOutcome::Committed);
            }
            let output = activities
                .registry
                .execute_output(tool, cancel, activities.resolver.as_deref())
                .await
                .map_err(|_| uncertain())?;
            let ToolActivityInput {
                session_id,
                turn_id,
                call,
                ..
            } = input.tool;
            let entry = tool_entry(turn_id, input.step, call, output);
            commit(&*activities.storage, &session_id, run_id, turn_id, entry).await?;
            Ok(RecordedToolOutcome::Committed)
        },
        activity_work::OnCancel::KeepAcknowledged,
    )
    .await
}

/// After a failed Activity completion, only an exact durable step is proof of
/// success. This is a read, never a retry of the tool or of its side effects.
pub(super) async fn recover(
    storage: &dyn SessionStorage,
    ctx: &ActivityContext,
    input: &RecordedToolInput,
) -> Result<bool, ActivityError> {
    let info = ctx.info();
    let run_id = info.workflow_run_id.as_deref().ok_or_else(uncertain)?;
    let workflow_id = info.workflow_id.as_deref().ok_or_else(uncertain)?;
    let stored = storage
        .read_latest(&input.tool.session_id)
        .await
        .map_err(|_| uncertain())?;
    Ok(stored.tool_authorization == input.authorization
        && check_step(&stored, input, run_id, workflow_id, &info.namespace)?
            == StepState::Committed)
}

#[derive(Debug, PartialEq, Eq)]
enum StepState {
    Pending,
    Committed,
}

fn check_step(
    stored: &LatestSession,
    input: &RecordedToolInput,
    run_id: &str,
    workflow_id: &str,
    namespace: &str,
) -> Result<StepState, ActivityError> {
    let tool = &input.tool;
    if stored.closed
        || stored.owner_run.as_deref() != Some(run_id)
        || stored.workflow_id != workflow_id
        || stored.session_id != tool.session_id
        || stored.namespace != namespace
        || stored.workspace != tool.workspace
    {
        return Err(uncertain());
    }
    let turn = stored
        .turn
        .as_ref()
        .filter(|turn| turn.id == tool.turn_id && turn.result.is_none())
        .ok_or_else(uncertain)?;
    if let Some(step) = turn.steps.get(input.step) {
        // An already durable result is never followed by re-execution, even if
        // an acknowledgement was lost. Match the original arguments as well.
        let same_result = matches!(&step.message, ConversationMessage::Tool { call_id, name, .. }
            if call_id == &tool.call.id && name == &tool.call.name);
        return if same_result
            && turn.steps[..input.step]
                .iter()
                .rev()
                .find(|entry| matches!(entry.message, ConversationMessage::Assistant { .. }))
                .is_some_and(|entry| entry.message.tool_calls().any(|call| call == &tool.call))
        {
            Ok(StepState::Committed)
        } else {
            Err(uncertain())
        };
    }
    if turn.steps.len() != input.step || turn.next_unresolved_tool() != Some(&tool.call) {
        return Err(uncertain());
    }
    Ok(StepState::Pending)
}

async fn commit(
    storage: &dyn SessionStorage,
    session_id: &str,
    run_id: &str,
    turn_id: u64,
    entry: HistoryEntry,
) -> Result<(), ActivityError> {
    use rusty_bot_session::StorageError;
    let change = SessionChange::AppendStep {
        run_id: run_id.into(),
        turn_id,
        entry: Box::new(entry),
    };
    // Retry just the idempotent write, with its exact original bytes. The
    // Activity timeout/heartbeat still bounds this entire single tool attempt.
    for attempt in 0..3 {
        match storage.change_summary(session_id, change.clone()).await {
            Ok(_) => return Ok(()),
            Err(StorageError::Backend(_)) if attempt < 2 => {
                tokio::time::sleep(Duration::from_millis(50 << attempt)).await;
            }
            Err(_) => return Err(uncertain()),
        }
    }
    unreachable!()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusty_bot_session::SessionConfig;
    use serde_json::json;

    fn invocation() -> ToolInvocation {
        ToolInvocation {
            id: "call:1".into(),
            name: "test".into(),
            arguments: json!({"value":1}),
        }
    }

    fn output(text: String) -> ToolOutput {
        ToolOutput {
            content: vec![ContentBlock::text(text)],
            details: Some(json!({"encoding":"utf8"})),
            is_error: false,
        }
    }

    #[test]
    fn recognizes_the_historical_result_limit_outcome() {
        assert_eq!(
            serde_json::from_str::<RecordedToolOutcome>(r#""OutputTooLarge""#).unwrap(),
            RecordedToolOutcome::OutputTooLarge,
        );
    }

    #[test]
    fn receipt_requires_exact_scope_step_and_invocation() {
        let call = invocation();
        let mut stored = StoredSession::new(
            SessionConfig {
                id: "app-session".into(),
                model: "model".into(),
                namespace: "test-namespace".into(),
                task_queue: "queue".into(),
                workspace: None,
                idle_timeout_ms: 1,
                initial_history: Default::default(),
            },
            "workflow".into(),
        );
        let run_id = "owner".to_owned();
        for change in [
            SessionChange::Claim {
                run_id: run_id.clone(),
            },
            SessionChange::Begin {
                run_id: run_id.clone(),
                request_id: "request".into(),
                text: "go".into(),
            },
        ] {
            stored.apply(&change).unwrap();
        }
        let append = |entry| SessionChange::AppendStep {
            run_id: run_id.clone(),
            turn_id: 1,
            entry: Box::new(entry),
        };
        let mut plan = HistoryEntry::completed(
            "turn:1:step:0",
            ConversationMessage::Assistant {
                content: vec![ContentBlock::ToolCall { call: call.clone() }],
            },
        );
        plan.turn_id = Some(1);
        stored.apply(&append(plan)).unwrap();
        let input = RecordedToolInput {
            tool: ToolActivityInput {
                workspace: None,
                session_id: "app-session".into(),
                turn_id: 1,
                call: call.clone(),
                specs: vec![],
                versions: Default::default(),
                requirements: Default::default(),
            },
            step: 1,
            authorization: None,
        };
        let check = |stored: &StoredSession, input: &RecordedToolInput| {
            check_step(
                &stored.clone().into(),
                input,
                &run_id,
                "workflow",
                "test-namespace",
            )
        };
        assert_eq!(check(&stored, &input).unwrap(), StepState::Pending);
        assert!(
            check_step(
                &stored.clone().into(),
                &input,
                "retired-owner",
                "workflow",
                "test-namespace"
            )
            .is_err()
        );
        assert!(
            check_step(
                &stored.clone().into(),
                &input,
                &run_id,
                "other-workflow",
                "test-namespace"
            )
            .is_err()
        );
        let mut wrong = input.clone();
        wrong.step = 2;
        assert!(check(&stored, &wrong).is_err());
        wrong.step = input.step;
        wrong.tool.call.arguments = json!({"value":2});
        assert!(check(&stored, &wrong).is_err());
        stored
            .apply(&append(tool_entry(1, 1, call, output("done".into()))))
            .unwrap();
        assert!(check(&stored, &wrong).is_err());
        assert_eq!(check(&stored, &input).unwrap(), StepState::Committed);
    }
}
