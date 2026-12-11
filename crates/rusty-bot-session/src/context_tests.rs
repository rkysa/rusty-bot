use super::*;

fn session() -> StoredSession {
    StoredSession::new(
        SessionConfig {
            id: "session".into(),
            model: "model".into(),
            namespace: "default".into(),
            task_queue: "queue".into(),
            idle_timeout_ms: 10_000,
            workspace: None,
            initial_history: ChatHistory::default(),
        },
        "workflow".into(),
    )
}

fn change(stored: &mut StoredSession, change: SessionChange) {
    stored.apply(&change).unwrap();
}

#[test]
fn checkpoint_respects_policy_cutoff_step_owner_and_compare_and_set() {
    let mut stored = session();
    stored.context = Some(ContextSettings::AutoCompact {
        budget: ContextBudget::new(1_000),
        keep_recent_turns: 1,
        compactor_revision: "v1".into(),
    });
    change(
        &mut stored,
        SessionChange::Claim {
            run_id: "run".into(),
        },
    );
    for id in 1..=5 {
        change(
            &mut stored,
            SessionChange::Begin {
                run_id: "run".into(),
                request_id: format!("req-{id}"),
                text: format!("turn {id}"),
            },
        );
        if id < 5 {
            change(
                &mut stored,
                SessionChange::Finish {
                    run_id: "run".into(),
                    turn_id: id,
                    result: if id == 2 {
                        Err("failed".into())
                    } else {
                        Ok("done".into())
                    },
                },
            );
        }
    }
    let message_id = "turn:5:assistant";
    change(
        &mut stored,
        SessionChange::BeginDraft {
            run_id: "run".into(),
            turn_id: 5,
            message_id: message_id.into(),
        },
    );
    assert_eq!(stored.compaction_boundary(5), Some(3));
    let original_turns = stored.turns.clone();
    let save = |owner: &str, step: &str, expected, cut, summary: &str| {
        SessionChange::SaveContextCheckpoint {
            run_id: owner.into(),
            turn_id: 5,
            message_id: step.into(),
            expected_through_turn_id: expected,
            checkpoint: ContextCheckpoint {
                through_turn_id: cut,
                summary: summary.into(),
            },
        }
    };
    let first = save("run", message_id, None, 1, "older context");
    change(&mut stored, first.clone());
    change(&mut stored, first);
    let previous = stored.clone();
    for invalid in [
        save("other-run", message_id, Some(1), 3, "old owner"),
        save("run", "turn:5:step:0", Some(1), 3, "stale step"),
        save("run", message_id, Some(1), 1, "replace same boundary"),
        save("run", message_id, Some(1), 2, "failed turn"),
        save("run", message_id, Some(1), 4, "recent turn"),
        save("run", message_id, Some(1), 5, "active turn"),
        save("run", message_id, None, 3, "lost comparison"),
        save("run", message_id, Some(1), 3, "  "),
        save(
            "run",
            message_id,
            Some(1),
            3,
            &"x".repeat(MAX_CONTEXT_SUMMARY_BYTES + 1),
        ),
    ] {
        assert!(matches!(
            stored.apply(&invalid),
            Err(StorageError::Conflict(_))
        ));
        assert_eq!(stored, previous);
    }
    let second = save("run", message_id, Some(1), 3, "advanced context");
    change(&mut stored, second.clone());
    assert_eq!(
        stored.context_checkpoint.as_ref().unwrap().through_turn_id,
        3
    );
    assert_eq!(stored.turns, original_turns);
    assert_eq!(stored.history(), previous.history());
    let old: StoredSession = serde_json::from_slice(&serde_json::to_vec(&stored).unwrap()).unwrap();
    assert_eq!(old, stored);
    change(
        &mut stored,
        SessionChange::Claim {
            run_id: "successor".into(),
        },
    );
    assert_eq!(stored.context_checkpoint, old.context_checkpoint);
    assert!(matches!(
        stored.apply(&second),
        Err(StorageError::Conflict(_))
    ));
}

#[tokio::test]
async fn legacy_documents_remain_off_and_policy_is_immutable() {
    let adapter = MemorySessionStorage::default();
    let legacy = session();
    let document = serde_json::to_value(&legacy).unwrap();
    assert!(document.get("context").is_none());
    assert!(document.get("context_checkpoint").is_none());
    let read: StoredSession = serde_json::from_value(document).unwrap();
    assert_eq!(read, legacy);
    adapter.create(read).await.unwrap();
    let mut enabled = legacy.clone();
    enabled.context = Some(ContextSettings::BudgetOnly {
        budget: ContextBudget::new(500),
    });
    assert!(matches!(
        adapter.create(enabled).await,
        Err(StorageError::Conflict(_))
    ));
    assert_eq!(adapter.read("session").await.unwrap(), legacy);
}

#[test]
fn recovery_marker_preserves_abandoned_draft_and_fences_retry_epochs() {
    let mut stored = session();
    stored.context = Some(ContextSettings::Adaptive {
        budget: ContextBudget::new(4_096),
        keep_recent_tokens: 512,
        compactor_revision: "v1".into(),
    });
    change(
        &mut stored,
        SessionChange::Claim {
            run_id: "run".into(),
        },
    );
    change(
        &mut stored,
        SessionChange::Begin {
            run_id: "run".into(),
            request_id: "once".into(),
            text: "current question".into(),
        },
    );
    let message_id = "turn:1:assistant";
    let draft = |sequence, text: &str| {
        let mut response =
            HistoryEntry::completed(message_id, ConversationMessage::assistant(text));
        response.turn_id = Some(1);
        response.status = MessageStatus::Generating;
        SessionChange::DraftResponse {
            run_id: "run".into(),
            turn_id: 1,
            sequence,
            response: Box::new(response),
        }
    };
    let marker = |run: &str, step: &str, reason, tokens| SessionChange::RecordContextRecovery {
        run_id: run.into(),
        turn_id: 1,
        message_id: step.into(),
        reason,
        rejected_input_tokens: tokens,
        response: None,
    };
    let save = marker(
        "run",
        message_id,
        ContextRetryReason::ProviderOverflow,
        2_000,
    );
    assert!(stored.apply(&draft(1, "no active step")).is_err());
    assert!(stored.apply(&save).is_err());
    change(
        &mut stored,
        SessionChange::BeginDraft {
            run_id: "run".into(),
            turn_id: 1,
            message_id: message_id.into(),
        },
    );
    change(&mut stored, draft(4, "abandoned draft"));
    let before = stored.clone();
    for invalid in [
        marker(
            "stale",
            message_id,
            ContextRetryReason::ProviderOverflow,
            2_000,
        ),
        marker(
            "run",
            "turn:1:step:0",
            ContextRetryReason::ProviderOverflow,
            2_000,
        ),
        marker("run", message_id, ContextRetryReason::ProviderOverflow, 0),
        marker("run", message_id, ContextRetryReason::EarlyLength, 2_000),
        draft(RECOVERY_DRAFT_SEQUENCE_START + 1, "retry before marker"),
    ] {
        assert!(matches!(
            stored.apply(&invalid),
            Err(StorageError::Conflict(_))
        ));
        assert_eq!(stored, before);
    }
    change(&mut stored, save.clone());
    assert_eq!(stored.turns[0].sequence, RECOVERY_DRAFT_SEQUENCE_START);
    assert!(stored.turns[0].draft.is_empty());
    assert!(stored.turns[0].draft_response.is_none());
    assert_eq!(
        stored.turns[0].context_recoveries[0].response,
        before.turns[0].draft_response
    );
    change(
        &mut stored,
        draft(RECOVERY_DRAFT_SEQUENCE_START + 1, "new draft"),
    );
    let during = stored.clone();
    change(&mut stored, save.clone());
    assert_eq!(
        stored, during,
        "retrying the marker must not clear new progress"
    );
    for invalid in [
        draft(99, "late first attempt"),
        marker(
            "run",
            message_id,
            ContextRetryReason::ProviderOverflow,
            1_999,
        ),
        SessionChange::Draft {
            run_id: "run".into(),
            turn_id: 1,
            sequence: u64::MAX,
            text: "legacy draft".into(),
        },
    ] {
        assert!(matches!(
            stored.apply(&invalid),
            Err(StorageError::Conflict(_))
        ));
        assert_eq!(stored, during);
    }
    let document = serde_json::to_vec(&stored).unwrap();
    assert_eq!(
        serde_json::from_slice::<StoredSession>(&document).unwrap(),
        stored
    );
    let mut response =
        HistoryEntry::completed(message_id, ConversationMessage::assistant("final answer"));
    response.turn_id = Some(1);
    change(
        &mut stored,
        SessionChange::FinishResponse {
            run_id: "run".into(),
            turn_id: 1,
            response: Box::new(response),
        },
    );
    assert!(stored.apply(&save).is_err());
    assert_eq!(
        stored.turns[0].context_recoveries,
        during.turns[0].context_recoveries
    );
    let history = stored.generation_history().unwrap();
    assert_eq!(history.entries.len(), 2);
    assert_eq!(
        history.entries[1].message.text_only().unwrap(),
        "final answer"
    );
}

#[test]
fn adaptive_cut_cannot_bisect_a_multi_call_batch() {
    let mut stored = session();
    stored.context = Some(ContextSettings::Adaptive {
        budget: ContextBudget::new(4_096),
        keep_recent_tokens: 512,
        compactor_revision: "v1".into(),
    });
    change(
        &mut stored,
        SessionChange::Claim {
            run_id: "run".into(),
        },
    );
    change(
        &mut stored,
        SessionChange::Begin {
            run_id: "run".into(),
            request_id: "request".into(),
            text: "use both tools".into(),
        },
    );
    let plan = ConversationMessage::Assistant {
        content: ["first", "second"]
            .into_iter()
            .map(|id| ContentBlock::ToolCall {
                call: ToolInvocation {
                    id: id.into(),
                    name: "ping".into(),
                    arguments: serde_json::json!({}),
                },
            })
            .collect(),
    };
    let tool = |id: &str| ConversationMessage::Tool {
        call_id: id.into(),
        name: "ping".into(),
        content: vec![ContentBlock::text("pong")],
        is_error: false,
    };
    for (index, message) in [plan, tool("first"), tool("second")]
        .into_iter()
        .enumerate()
    {
        let mut entry = HistoryEntry::completed(format!("turn:1:step:{index}"), message);
        entry.turn_id = Some(1);
        change(
            &mut stored,
            SessionChange::AppendStep {
                run_id: "run".into(),
                turn_id: 1,
                entry: Box::new(entry),
            },
        );
        if index < 2 {
            assert_eq!(stored.turns[0].completed_tool_batch_ends().count(), 0);
        }
    }
    change(
        &mut stored,
        SessionChange::BeginDraft {
            run_id: "run".into(),
            turn_id: 1,
            message_id: "turn:1:step:3".into(),
        },
    );
    assert_eq!(
        stored.turns[0]
            .completed_tool_batch_ends()
            .collect::<Vec<_>>(),
        [3]
    );
    let save = |end| SessionChange::SaveAdaptiveCheckpoint {
        run_id: "run".into(),
        turn_id: 1,
        message_id: "turn:1:step:3".into(),
        expected: None,
        checkpoint: AdaptiveCheckpoint {
            cut: ContextCut { turn_id: 1, end },
            summary: "both results".into(),
        },
    };
    let before = stored.clone();
    for end in [
        ContextCutEnd::ToolBatch(1),
        ContextCutEnd::ToolBatch(2),
        ContextCutEnd::CompletedTurn,
    ] {
        assert!(matches!(
            stored.apply(&save(end)),
            Err(StorageError::Conflict(_))
        ));
        assert_eq!(stored, before);
    }
    change(&mut stored, save(ContextCutEnd::ToolBatch(3)));
    assert!(stored.adaptive_checkpoint.is_none());
    assert!(stored.turns[0].adaptive_checkpoint.is_some());
    assert_eq!(stored.turns[0].steps, before.turns[0].steps);
}
