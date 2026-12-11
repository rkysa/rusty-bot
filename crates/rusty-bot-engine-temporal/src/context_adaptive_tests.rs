use super::*;
use crate::adaptive_generation::{AdaptiveStepInput, AdaptiveStepResult, Attempt};
use rusty_bot_session::{ContextCut, ContextCutEnd};

async fn initial_step(
    activities: &LlmActivities,
    reference: GenerateReference,
    run_id: &str,
) -> HistoryEntry {
    match activities
        .attempt_adaptive_step(
            AdaptiveStepInput {
                reference,
                attempt: Attempt::Initial,
            },
            run_id,
            CancellationToken::new(),
            None,
        )
        .await
        .unwrap()
    {
        AdaptiveStepResult::Completed(response) => *response,
        other => panic!("unexpected disposition: {other:?}"),
    }
}

pub(super) fn adaptive(compactor: Arc<dyn Compactor>, cap: u64, recent: u64) -> ContextPolicy {
    ContextPolicy::Adaptive {
        budget: ContextBudget::new(cap),
        keep_recent_tokens: recent,
        compactor,
    }
}

#[tokio::test]
async fn compacts_an_active_tool_batch_and_keeps_original_user_on_the_next_turn() {
    let provider = Arc::new(SizingProvider::default());
    let compactor = Arc::new(RecordingCompactor::new("The tool confirmed cedar."));
    let ctx =
        ContextManager::new(adaptive(compactor.clone(), 900, 350), provider.as_ref()).unwrap();
    let mut original = new_session(ctx.settings().unwrap().clone());
    begin(&mut original, 1, "active question must stay verbatim");
    append_tool_pair(&mut original, 1, "active-1", &"tool output ".repeat(2_000));
    let tools = vec![PingTool.spec()];
    let reference = begin_draft(&mut original, 1, tools.clone());
    let storage = Arc::new(MemorySessionStorage::default());
    storage.create(original.clone()).await.unwrap();
    let activities =
        LlmActivities::with_storage(provider.clone(), storage.clone()).with_context(ctx);
    let mut response = initial_step(&activities, reference, "run").await;
    let stored = storage.read("session").await.unwrap();
    assert_eq!(stored.history(), original.history());
    assert!(stored.adaptive_checkpoint.is_none());
    let checkpoint = stored.adaptive_checkpoint_for(1).unwrap().clone();
    assert_eq!(
        checkpoint.cut,
        ContextCut {
            turn_id: 1,
            end: ContextCutEnd::ToolBatch(2)
        }
    );
    {
        let calls = compactor.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0.len(), 1);
        assert_eq!(calls[0].0[0].entries, original.turns[0].steps);
        assert!(calls[0].1.is_none());
        let requests = provider.requests.lock().unwrap();
        let entries = &requests[0].history.entries;
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0], original.config.initial_history.entries[0]);
        assert!(
            entries[1]
                .message
                .text_only()
                .unwrap()
                .contains(&checkpoint.summary)
        );
        assert_eq!(entries[2], original.turns[0].user_entry());
    }
    response.turn_id = Some(1);
    response.id = "turn:1:assistant".into();
    let stored = storage
        .change(
            "session",
            SessionChange::FinishResponse {
                run_id: "run".into(),
                turn_id: 1,
                response: Box::new(response.clone()),
            },
        )
        .await
        .unwrap();
    assert_eq!(stored.adaptive_checkpoint, Some(checkpoint));
    assert!(stored.turns[0].adaptive_checkpoint.is_none());
    assert_eq!(
        stored.generation_history().unwrap().entries[2..4],
        original.turns[0].steps
    );

    let mut stored = storage
        .change(
            "session",
            SessionChange::Begin {
                run_id: "run".into(),
                request_id: "next".into(),
                text: "next question".into(),
            },
        )
        .await
        .unwrap();
    let reference = begin_draft(&mut stored, 2, tools);
    storage
        .change(
            "session",
            SessionChange::BeginDraft {
                run_id: "run".into(),
                turn_id: 2,
                message_id: reference.message_id.clone(),
            },
        )
        .await
        .unwrap();
    initial_step(&activities, reference, "run").await;
    let requests = provider.requests.lock().unwrap();
    assert_eq!(
        requests[1].history.entries[2],
        original.turns[0].user_entry()
    );
    assert_eq!(requests[1].history.entries[3], response);
    assert_eq!(requests[1].history.entries[4], stored.turns[1].user_entry());
    assert_eq!(compactor.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn lossy_compaction_keeps_exact_receipt_reference_and_verbatim_task() {
    use rusty_bot_session::{StepPolicy, WorkingSet};

    let provider = Arc::new(SizingProvider::default());
    let compactor = Arc::new(RecordingCompactor::new("An artifact was inspected."));
    let ctx =
        ContextManager::new(adaptive(compactor.clone(), 1_100, 100), provider.as_ref()).unwrap();
    let mut original = new_session(ctx.settings().unwrap().clone());
    original.runtime_revision = Some("agent-v3-evidence-test".into());
    begin(
        &mut original,
        1,
        "Verify the exact revision; keep this requirement verbatim.",
    );
    let revision = "revision-after-the-preview-23ef";
    let large_result = format!("{}\n{revision}", "output line\n".repeat(2_000));
    append_tool_pair(&mut original, 1, "inspect", &large_result);
    let receipt_id = original.turns[0].steps[1].id.clone();
    let state: WorkingSet = [(
        "verifier".into(),
        json!({"revision":revision, "receipt":[1,receipt_id]}),
    )]
    .into();
    let reference = begin_draft(&mut original, 1, vec![PingTool.spec()]);
    let policy = StepPolicy {
        tools: ["ping".into()].into(),
        context: String::new(),
        state: state.clone(),
        reports: vec![],
        progress: None,
    };
    original
        .apply(&SessionChange::Runtime {
            run_id: "run".into(),
            op: rusty_bot_session::DurableChange::Reliability {
                turn: 1,
                change: Box::new(rusty_bot_session::ReliabilityChange::Request {
                    message: reference.message_id.clone(),
                    policy,
                }),
            },
        })
        .unwrap();
    let storage = Arc::new(MemorySessionStorage::default());
    storage.create(original.clone()).await.unwrap();
    let activities =
        LlmActivities::with_storage(provider.clone(), storage.clone()).with_context(ctx);
    initial_step(&activities, reference.clone(), "run").await;
    // Reload through the same model boundary: checkpoint reuse must not lose the reference.
    initial_step(&activities, reference, "run").await;
    let stored = storage.read("session").await.unwrap();
    assert_eq!(
        stored.adaptive_checkpoint_for(1).unwrap().cut.end,
        ContextCutEnd::ToolBatch(2)
    );
    assert_eq!(stored.history(), original.history());
    assert_eq!(stored.turns[0].working_set(), Some(&state));
    assert_eq!(compactor.calls.lock().unwrap().len(), 1);
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for req in requests.iter() {
        req.history.validate_complete().unwrap();
        assert!(
            req.history
                .entries
                .contains(&original.turns[0].user_entry())
        );
        let evidence = req
            .history
            .entries
            .iter()
            .find(|e| e.id.ends_with(":evidence"))
            .unwrap();
        let text = evidence.message.text_only().unwrap();
        assert!(text.contains(revision) && text.contains(&receipt_id));
        assert!(
            !req.history
                .entries
                .iter()
                .any(|e| matches!(&e.message, ConversationMessage::Tool { .. }))
        );
    }
}

#[tokio::test]
async fn compaction_retains_exact_instruction_pages_but_not_other_skill_results() {
    use crate::{
        bundle_tools::{BundleTool, retain_active_reads},
        tool_receipt::tool_entry,
    };
    use rusty_bot_skills::MemorySkillSource;

    let provider = Arc::new(SizingProvider::default());
    let compactor = Arc::new(RecordingCompactor::new("Report evidence was inspected."));
    let ctx = ContextManager::new(adaptive(compactor, 1_200, 100), provider.as_ref()).unwrap();
    let first = "Verify the totals before finalizing.\r\n";
    let second = "Cite the report revision.\n";
    let source = MemorySkillSource::new(
        [(
            "cedar".into(),
            [
                (
                    "SKILL.md".into(),
                    format!(
                        "---\nname: cedar\ndescription: Review the report\n---\n{first}{second}"
                    )
                    .into(),
                ),
                (
                    "references/example.md".into(),
                    "Reference content not pinned".into(),
                ),
            ]
            .into(),
        )]
        .into(),
    )
    .unwrap();
    let tool = BundleTool::new(Arc::new(source.into_catalog().unwrap()), None, None).unwrap();
    let mut original = new_session(ctx.settings().unwrap().clone());
    original.skill_catalog = Some(tool.catalog_revision());
    begin(&mut original, 1, "Review the report verbatim");
    let page = |offset| json!({"action":"read", "skill":"cedar", "offset":offset, "limit":1});
    let calls = [
        ("page-1", SKILLS_TOOL, page(5)),
        ("repeat-page-1", SKILLS_TOOL, page(5)),
        ("page-2", SKILLS_TOOL, page(5)),
        (
            "reference",
            SKILLS_TOOL,
            json!({"action":"read", "skill":"cedar", "path":"references/example.md"}),
        ),
        ("denied", SKILLS_TOOL, page(5)),
        ("long", "ping", json!({})),
    ]
    .map(|(id, name, arguments)| ToolInvocation {
        id: id.into(),
        name: name.into(),
        arguments,
    });
    let append = |session: &mut StoredSession, entry: HistoryEntry| {
        session
            .apply(&SessionChange::AppendStep {
                run_id: "run".into(),
                turn_id: 1,
                entry: Box::new(entry),
            })
            .unwrap();
    };
    let mut plan = HistoryEntry::completed(
        "turn:1:step:0",
        ConversationMessage::Assistant {
            content: calls
                .iter()
                .cloned()
                .map(|call| ContentBlock::ToolCall { call })
                .collect(),
        },
    );
    plan.turn_id = Some(1);
    append(&mut original, plan);
    for (index, call) in calls.into_iter().enumerate() {
        let context = ToolContext {
            session_id: "session".into(),
            turn_id: 1,
            call_id: call.id.clone(),
            idempotency_key: call.id.clone(),
            cancellation: CancellationToken::new(),
            workspace: None,
            progress: None,
        };
        let output = match call.id.as_str() {
            "long" => ToolOutput {
                content: vec![ContentBlock::text("tool result ".repeat(2_000))],
                details: None,
                is_error: false,
            },
            "denied" => ToolOutput::safe_error("Denied content"),
            // Simulate a policy rewrite; the stored result is authoritative.
            "page-2" => tool
                .execute(
                    json!({"action":"read", "skill":"cedar", "path":"SKILL.md", "offset":6}),
                    &context,
                )
                .await
                .unwrap(),
            _ => tool
                .execute(call.arguments.clone(), &context)
                .await
                .unwrap(),
        };
        append(&mut original, tool_entry(1, index + 1, call, output));
    }
    assert!(retain_active_reads(&original.turns[0], 1).is_empty());
    assert!(retain_active_reads(&original.turns[0], 2).is_empty()); // repeated in suffix
    let reference = begin_draft(&mut original, 1, vec![tool.spec(), PingTool.spec()]);
    let storage = Arc::new(MemorySessionStorage::default());
    storage.create(original.clone()).await.unwrap();
    let activities =
        LlmActivities::with_storage(provider.clone(), storage.clone()).with_context(ctx);
    initial_step(&activities, reference, "run").await;
    let stored = storage.read("session").await.unwrap();
    assert_eq!(stored.history(), original.history());
    assert_eq!(
        stored.adaptive_checkpoint_for(1).unwrap().cut.end,
        ContextCutEnd::ToolBatch(7)
    );
    let requests = provider.requests.lock().unwrap();
    let history = &requests[0].history;
    history.validate_complete().unwrap();
    assert_eq!(history.entries.len(), 5);
    assert_eq!(history.entries[2], original.turns[0].user_entry());
    for (entry, (line, exact)) in history.entries[3..].iter().zip([(5, first), (6, second)]) {
        let text = entry.message.text_only().unwrap();
        assert!(text.contains(&format!("SKILL.md from line {line}")));
        assert!(text.ends_with(exact));
    }
    let wire = serde_json::to_string(history).unwrap();
    assert!(!wire.contains("Denied content"));
    assert!(!wire.contains("Reference content not pinned"));
}

#[tokio::test]
async fn selects_a_token_sized_recent_suffix_not_a_fixed_number_of_turns() {
    let provider = Arc::new(SizingProvider::default());
    let compactor = Arc::new(RecordingCompactor::new("old project constraints"));
    let ctx =
        ContextManager::new(adaptive(compactor.clone(), 950, 350), provider.as_ref()).unwrap();
    let mut session = new_session(ctx.settings().unwrap().clone());
    for (id, question) in [
        (1, "very old conversation ".repeat(1_000)),
        (2, "short recent question".into()),
        (3, "another recent question".into()),
    ] {
        begin(&mut session, id, &question);
        finish(&mut session, id, "short answer");
    }
    begin(&mut session, 4, "current");
    let reference = begin_draft(&mut session, 4, vec![]);
    let original_prefix = session.turn_prefix(4).unwrap();
    let storage = Arc::new(MemorySessionStorage::default());
    storage.create(session).await.unwrap();
    let activities =
        LlmActivities::with_storage(provider.clone(), storage.clone()).with_context(ctx);
    initial_step(&activities, reference, "run").await;
    let stored = storage.read("session").await.unwrap();
    assert_eq!(stored.turn_prefix(4).unwrap(), original_prefix);
    assert_eq!(
        stored.adaptive_checkpoint.unwrap().cut,
        ContextCut {
            turn_id: 1,
            end: ContextCutEnd::CompletedTurn
        }
    );
    let requests = provider.requests.lock().unwrap();
    assert_eq!(
        requests[0].history.entries[2..],
        original_prefix.entries[3..]
    );
    assert_eq!(
        compactor.calls.lock().unwrap()[0].0[0].entries,
        original_prefix.entries[1..3]
    );
}

#[tokio::test]
async fn an_active_checkpoint_is_not_inherited_by_a_new_owner_after_failure() {
    let provider = Arc::new(SizingProvider::default());
    let compactor = Arc::new(RecordingCompactor::new(
        "This active-turn detail must not leak",
    ));
    let ctx = ContextManager::new(adaptive(compactor, 900, 400), provider.as_ref()).unwrap();
    let mut session = new_session(ctx.settings().unwrap().clone());
    begin(&mut session, 1, "abandoned user message");
    append_tool_pair(&mut session, 1, "before-crash", &"output ".repeat(2_000));
    let tools = vec![PingTool.spec()];
    let reference = begin_draft(&mut session, 1, tools.clone());
    let storage = Arc::new(MemorySessionStorage::default());
    storage.create(session).await.unwrap();
    let activities =
        LlmActivities::with_storage(provider.clone(), storage.clone()).with_context(ctx);
    initial_step(&activities, reference, "run").await;
    assert!(
        storage
            .read("session")
            .await
            .unwrap()
            .adaptive_checkpoint_for(1)
            .is_some()
    );
    storage
        .change(
            "session",
            SessionChange::Claim {
                run_id: "new-run".into(),
            },
        )
        .await
        .unwrap();
    let stored = storage
        .change(
            "session",
            SessionChange::Begin {
                run_id: "new-run".into(),
                request_id: "new".into(),
                text: "new prompt".into(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(stored.turns[0].result, Some(Err(_))));
    assert!(stored.turns[0].adaptive_checkpoint.is_some());
    assert!(stored.adaptive_checkpoint_for(2).is_none());
    let message_id = "turn:2:step:0".to_owned();
    storage
        .change(
            "session",
            SessionChange::BeginDraft {
                run_id: "new-run".into(),
                turn_id: 2,
                message_id: message_id.clone(),
            },
        )
        .await
        .unwrap();
    initial_step(
        &activities,
        GenerateReference {
            session_id: "session".into(),
            turn_id: 2,
            model: "model".into(),
            message_id,
            settings: stored.context.unwrap(),
            tools,
        },
        "new-run",
    )
    .await;
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests[1].history.entries.len(), 2);
    assert_eq!(
        requests[1].history.entries[1].message.text_only().unwrap(),
        "new prompt"
    );
}
