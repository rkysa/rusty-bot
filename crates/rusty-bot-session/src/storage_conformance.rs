//! Reusable black-box checks for custom session adapters. Run only on a test backend.
use crate::*;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConformanceError {
    #[error("session storage contract failed: {0}")]
    Contract(&'static str),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    History(#[from] SessionHistoryPageError),
}

/// Verify two adapters pointing at the same disposable test keyspace. Use an
/// unused `id`; this creates real records and leaves the closed fixture for
/// the caller to clean up even on failure. No tools or providers are called.
/// This verifies observable behavior, not I/O complexity or crash durability.
/// Run backend-specific restart and query-plan tests before claiming those.
pub async fn verify(
    first: &dyn SessionStorage,
    second: &dyn SessionStorage,
    id: &str,
) -> Result<(), ConformanceError> {
    const PIN: &str = "agent-v3-conformance";
    const RUN: &str = "first-run";
    const NEXT: &str = "next-run";
    const REQUEST: &str = "test-request";
    let mut fixture = StoredSession::new(
        SessionConfig {
            id: id.into(),
            model: "fixture".into(),
            namespace: "adapter-test".into(),
            task_queue: "adapter-test".into(),
            workspace: None,
            initial_history: ChatHistory::default(),
            idle_timeout_ms: 1_000,
        },
        format!("{id}-workflow-1"),
    );
    fixture.runtime_revision = Some(PIN.into());
    fixture.configure_admission(AdmissionLimits {
        max_input_bytes: 256,
        max_pending_bytes: 256,
        max_pending: 1,
        queue_timeout_ms: 100,
        max_never_started: 4,
    })?;
    let mut competing = fixture.clone();
    competing.workflow_id = format!("{id}-workflow-2");
    ensure(
        matches!(first.read(id).await, Err(StorageError::NotFound)),
        "fixture is not new",
    )?;
    let (a, b) = tokio::join!(
        first.create(fixture.clone()),
        second.create(competing.clone())
    );
    let mut expected = a?;
    ensure(
        expected == b? && (expected == fixture || expected == competing),
        "racing create returned different identities or changed config",
    )?;
    let mut incompatible = fixture;
    incompatible.config.model = "other".into();
    ensure(
        matches!(
            second.create(incompatible).await,
            Err(StorageError::Conflict(_))
        ),
        "create accepted incompatible config",
    )?;
    let workflow = expected.workflow_id.clone();
    let capabilities = second.capabilities_for(id).await?;
    ensure(
        capabilities.require(first.capabilities()).is_ok(),
        "created record lacks advertised capabilities",
    )?;

    let op = |run: &str, op| SessionChange::Runtime {
        run_id: run.into(),
        op,
    };
    let claim = |run: &str| {
        op(
            run,
            DurableChange::Claim {
                revision: PIN.into(),
                claim: Box::new(SessionChange::Claim { run_id: run.into() }),
            },
        )
    };
    change(first, &mut expected, claim(RUN)).await?;
    let stage = |request: &str| {
        op(
            RUN,
            DurableChange::StageBounded {
                request: request.into(),
                input: StagedInput::Text("order 50 boxes".into()),
                now_ms: 20,
                timeout_ms: 500,
            },
        )
    };
    change(second, &mut expected, stage(REQUEST)).await?;
    ensure(
        matches!(
            first.change_summary(id, stage("overflow")).await,
            Err(StorageError::Admission(AdmissionError::QueueFull))
        ),
        "adapter admitted beyond the waiting limit",
    )?;
    let waiting = first.read_request(id, REQUEST).await?;
    ensure(
        waiting.queued
            == Some(QueuedRequest::Waiting {
                expires_at_ms: Some(120),
            })
            && waiting.queued_since_ms == Some(20)
            && waiting.turn.is_none(),
        "waiting projection disagrees with committed staging",
    )?;
    let begin = op(
        RUN,
        DurableChange::BeginBounded {
            request: REQUEST.into(),
            now_ms: 70,
            timeout_ms: 500,
        },
    );
    let (a, b) = tokio::join!(
        first.change_summary(id, begin.clone()),
        second.change_summary(id, begin.clone())
    );
    expected.apply(&begin)?;
    let summary = SessionChangeSummary::from_session(&expected, &begin)?;
    ensure(
        a? == summary && b? == summary,
        "repeat admission did not resolve the original turn",
    )?;

    let plan = entry(
        0,
        ConversationMessage::Assistant {
            content: vec![ContentBlock::ToolCall {
                call: ToolInvocation {
                    id: "order".into(),
                    name: "fixture".into(),
                    arguments: serde_json::json!({"quantity":50}),
                },
            }],
        },
    );
    change(
        first,
        &mut expected,
        SessionChange::AppendStep {
            run_id: RUN.into(),
            turn_id: 1,
            entry: Box::new(plan.clone()),
        },
    )
    .await?;
    change(
        second,
        &mut expected,
        op(
            RUN,
            DurableChange::Allow {
                turn: 1,
                plan: 0,
                ordinal: 0,
            },
        ),
    )
    .await?;
    let start = op(
        RUN,
        DurableChange::Start {
            turn: 1,
            plan: 0,
            ordinal: 0,
        },
    );
    let (a, b) = tokio::join!(
        first.change_summary(id, start.clone()),
        second.change_summary(id, start.clone())
    );
    ensure(
        matches!(
            (a, b),
            (Ok(_), Err(StorageError::Conflict(_))) | (Err(StorageError::Conflict(_)), Ok(_))
        ),
        "effect start was not insert-only under contention",
    )?;
    expected.apply(&start)?;
    let receipt = entry(
        1,
        ConversationMessage::Tool {
            call_id: "order".into(),
            name: "fixture".into(),
            is_error: false,
            content: vec![ContentBlock::text("receipt")],
        },
    );
    let save = |entry| {
        op(
            RUN,
            DurableChange::Receipt {
                turn: 1,
                plan: 0,
                ordinal: 0,
                entry: Box::new(entry),
            },
        )
    };
    change(first, &mut expected, save(receipt.clone())).await?;
    change(second, &mut expected, save(receipt.clone())).await?;
    let mut conflicting = receipt;
    conflicting.metadata.insert("changed".into(), true.into());
    ensure(
        matches!(
            first.change_summary(id, save(conflicting)).await,
            Err(StorageError::Conflict(_))
        ),
        "a different receipt replaced a confirmed result",
    )?;
    let mut response = HistoryEntry::completed(
        "turn:1:assistant",
        ConversationMessage::assistant("confirmed"),
    );
    response.turn_id = Some(1);
    let finish = SessionChange::FinishResponse {
        run_id: RUN.into(),
        turn_id: 1,
        response: Box::new(response),
    };
    change(second, &mut expected, finish.clone()).await?;
    change(first, &mut expected, finish).await?;
    change(
        second,
        &mut expected,
        SessionChange::Close { run_id: RUN.into() },
    )
    .await?;
    change(first, &mut expected, claim(NEXT)).await?;
    ensure(
        matches!(
            second.change_summary(id, claim(RUN)).await,
            Err(StorageError::Conflict(_))
        ),
        "retired run reclaimed the record",
    )?;
    if capabilities.compacted_model_projection {
        let mut candidate = plan;
        candidate.turn_id = Some(2);
        ensure(
            second.has_prior_tool_call(id, 2, &candidate).await?,
            "prior tool-call index lost a committed invocation",
        )?;
    }
    change(
        second,
        &mut expected,
        SessionChange::Close {
            run_id: NEXT.into(),
        },
    )
    .await?;

    let actual = second.read(id).await?;
    ensure(
        actual == expected,
        "accepted or rejected changes altered canonical state or journal incorrectly",
    )?;
    let request = first.read_request(id, REQUEST).await?;
    ensure(
        request.workflow_id == workflow && request.turn.as_ref() == expected.request_turn(REQUEST),
        "exact request projection disagrees with canonical state",
    )?;
    let latest = second.read_latest(id).await?;
    ensure(
        latest.turn.as_ref() == expected.turns.last() && latest.closed,
        "latest projection disagrees with canonical state",
    )?;
    ensure(
        first.poll_events(id, &workflow, None, 32).await? == expected.events(None, 32)?,
        "polling disagrees with canonical journal",
    )?;
    ensure(
        matches!(
            second.poll_events(id, "unrelated", None, 32).await,
            Err(StorageError::NotFound | StorageError::Conflict(_))
        ),
        "polling exposed another logical session",
    )?;
    let options = SessionHistoryOptions {
        limit: 2,
        cursor: None,
    };
    let page = second.history_page(id, &workflow, options.clone()).await?;
    ensure(
        page == expected.history_page(&workflow, options)?,
        "indexed history page disagrees with canonical transcript",
    )?;
    let cursor = page
        .next_cursor
        .ok_or(ConformanceError::Contract("history scan lost its cursor"))?;
    let options = SessionHistoryOptions {
        limit: 2,
        cursor: Some(cursor),
    };
    ensure(
        first.history_page(id, &workflow, options.clone()).await?
            == expected.history_page(&workflow, options)?,
        "history cursor changed the pinned transcript",
    )
}

fn entry(step: u64, message: ConversationMessage) -> HistoryEntry {
    let mut entry = HistoryEntry::completed(format!("turn:1:step:{step}"), message);
    entry.turn_id = Some(1);
    entry
}

fn ensure(condition: bool, contract: &'static str) -> Result<(), ConformanceError> {
    if condition {
        Ok(())
    } else {
        Err(ConformanceError::Contract(contract))
    }
}

async fn change(
    storage: &dyn SessionStorage,
    expected: &mut StoredSession,
    change: SessionChange,
) -> Result<(), ConformanceError> {
    expected.apply(&change)?;
    let summary = SessionChangeSummary::from_session(expected, &change)?;
    ensure(
        storage.change_summary(&expected.config.id, change).await? == summary,
        "atomic change summary differs from committed state",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn memory_satisfies_the_public_adapter_contract() {
        let memory = MemorySessionStorage::default();
        verify(&memory, &memory.clone(), "storage-conformance")
            .await
            .unwrap();
        assert_eq!(
            memory
                .capabilities()
                .require(StorageCapabilities::INDEXED)
                .unwrap_err()
                .missing,
            StorageCapabilities {
                session_directory: false,
                ..StorageCapabilities::INDEXED
            }
        );
    }
}
