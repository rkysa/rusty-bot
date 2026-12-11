use super::*;
use serde_json::json;

fn session(workflow: &str) -> StoredSession {
    StoredSession::new(
        SessionConfig {
            id: "session".into(),
            model: "model".into(),
            namespace: "default".into(),
            task_queue: "queue".into(),
            idle_timeout_ms: 30_000,
            workspace: None,
            initial_history: ChatHistory::default(),
        },
        workflow.into(),
    )
}

fn claim(run: &str) -> SessionChange {
    SessionChange::Claim { run_id: run.into() }
}

fn begin(run: &str, request: &str, text: &str) -> SessionChange {
    SessionChange::Begin {
        run_id: run.into(),
        request_id: request.into(),
        text: text.into(),
    }
}

fn step(turn_id: u64, message_id: &str) -> SessionChange {
    SessionChange::BeginDraft {
        run_id: "run".into(),
        turn_id,
        message_id: message_id.into(),
    }
}

fn draft(message_id: &str, sequence: u64, text: &str) -> SessionChange {
    let mut response = HistoryEntry::completed(message_id, ConversationMessage::assistant(text));
    response.turn_id = Some(1);
    response.status = MessageStatus::Generating;
    SessionChange::DraftResponse {
        run_id: "run".into(),
        turn_id: 1,
        sequence,
        response: Box::new(response),
    }
}

fn append(id: &str, message: ConversationMessage) -> SessionChange {
    let mut entry = HistoryEntry::completed(id, message);
    entry.turn_id = Some(1);
    entry
        .metadata
        .insert("private".into(), json!("metadata-only"));
    SessionChange::AppendStep {
        run_id: "run".into(),
        turn_id: 1,
        entry: Box::new(entry),
    }
}

fn page(
    stored: &StoredSession,
    after: Option<&SessionEventCursor>,
    limit: usize,
) -> SessionEventPage {
    let SessionEvents::Page(page) = stored.events(after, limit).unwrap() else {
        panic!("expected an event page")
    };
    page
}

#[test]
fn progress_records_display_changes_in_commit_order_and_keeps_history_separate() {
    use SessionEventKind as E;
    let mut stored = session("workflow");
    let first = step(1, "turn:1:step:0");
    let plan = append(
        "turn:1:step:0",
        ConversationMessage::Assistant {
            content: vec![
                ContentBlock::Reasoning {
                    text: "reasoning-only".into(),
                },
                ContentBlock::text("checking"),
                ContentBlock::ToolCall {
                    call: ToolInvocation {
                        id: "call".into(),
                        name: "ping".into(),
                        arguments: json!({"test": "argument-only"}),
                    },
                },
            ],
        },
    );
    let result = append(
        "turn:1:step:1",
        ConversationMessage::Tool {
            call_id: "call".into(),
            name: "ping".into(),
            content: vec![
                ContentBlock::text("not available"),
                ContentBlock::Json {
                    value: json!("json-only"),
                },
            ],
            is_error: true,
        },
    );
    let mut response =
        HistoryEntry::completed("turn:1:assistant", ConversationMessage::assistant("done"));
    response.turn_id = Some(1);
    let final_response = SessionChange::FinishResponse {
        run_id: "run".into(),
        turn_id: 1,
        response: Box::new(response),
    };
    let close = SessionChange::Close {
        run_id: "run".into(),
    };
    let opening = claim("run");
    let request = begin("run", "request", "hello");
    for change in [
        &opening,
        &request,
        &first,
        &draft("turn:1:step:0", 3, "chec"),
        &plan,
        &result,
        &step(1, "turn:1:step:2"),
        &draft("turn:1:step:2", 4, "partial"),
        &final_response,
        &close,
    ] {
        stored.apply(change).unwrap();
    }
    let settled = stored.clone();
    for replay in [
        &opening,
        &request,
        &first,
        &plan,
        &result,
        &final_response,
        &close,
    ] {
        stored.apply(replay).unwrap();
    }
    assert!(stored.apply(&draft("turn:1:step:2", 5, "late")).is_err());
    assert_eq!(stored, settled);
    let events = page(&stored, None, 64).events;
    assert_eq!(
        events
            .iter()
            .map(|event| event.kind.clone())
            .collect::<Vec<_>>(),
        [
            E::ExecutionOpened,
            E::TurnStarted {
                turn_id: 1,
                request_id: Some("request".into()),
                input: EventPreview::text("hello")
            },
            E::ModelStepStarted {
                turn_id: 1,
                message_id: "turn:1:step:0".into(),
                recovery: false
            },
            E::AssistantPreview {
                turn_id: 1,
                message_id: Some("turn:1:step:0".into()),
                preview: EventPreview::text("chec")
            },
            E::AssistantStepCommitted {
                turn_id: 1,
                entry_id: "turn:1:step:0".into(),
                preview: EventPreview::text("checking")
            },
            E::ToolFinished {
                turn_id: 1,
                entry_id: "turn:1:step:1".into(),
                tool: EventToolReference {
                    call_id: Some("call".into()),
                    name: Some("ping".into())
                },
                is_error: true,
                preview: EventPreview::text("not available"),
            },
            E::ModelStepStarted {
                turn_id: 1,
                message_id: "turn:1:step:2".into(),
                recovery: false
            },
            E::AssistantPreview {
                turn_id: 1,
                message_id: Some("turn:1:step:2".into()),
                preview: EventPreview::text("partial")
            },
            E::TurnFinished {
                turn_id: 1,
                outcome: SessionEventOutcome::Completed,
                preview: EventPreview::text("done")
            },
            E::ExecutionClosed,
        ]
    );
    let wire = serde_json::to_string(&events).unwrap();
    let history = stored.history_with_cursor();
    assert_eq!(history.cursor, events.last().unwrap().cursor);
    let raw = serde_json::to_string(&history.history).unwrap();
    for omitted in [
        "reasoning-only",
        "argument-only",
        "metadata-only",
        "json-only",
    ] {
        assert!(!wire.contains(omitted));
        assert!(raw.contains(omitted));
    }
    assert_eq!(
        serde_json::from_str::<Vec<SessionEvent>>(&wire).unwrap(),
        events
    );
}

#[test]
fn progress_retains_a_bounded_contiguous_suffix_and_validates_cursors() {
    let mut stored = session("workflow:with:colons");
    stored.apply(&claim("run")).unwrap();
    stored.apply(&begin("run", "request", "question")).unwrap();
    let expired = stored.snapshot_with_cursor().cursor;
    let update = |sequence| SessionChange::Draft {
        run_id: "run".into(),
        turn_id: 1,
        sequence,
        text: format!("preview-{sequence}"),
    };
    stored.apply(&update(1)).unwrap();
    let oldest_predecessor = stored.snapshot_with_cursor().cursor;
    for i in 2..=SESSION_EVENT_RETENTION as u64 + 1 {
        stored.apply(&update(i)).unwrap();
    }
    let mut stored: StoredSession =
        serde_json::from_value(serde_json::to_value(&stored).unwrap()).unwrap();
    let latest = stored.snapshot_with_cursor().cursor;
    stored.apply(&update(3)).unwrap(); // Stale legacy preview is an idempotent no-op.
    assert_eq!(stored.snapshot_with_cursor().cursor, latest);
    for after in [None, Some(&expired)] {
        assert_eq!(
            stored.events(after, 1).unwrap(),
            SessionEvents::ResyncRequired {
                reason: SessionResyncReason::CursorExpired
            }
        );
    }
    assert_eq!(
        session("workflow:with:colons")
            .events(Some(&latest), 1)
            .unwrap(),
        SessionEvents::ResyncRequired {
            reason: SessionResyncReason::CursorAhead
        }
    );
    assert!(session("elsewhere").events(Some(&latest), 1).is_err());
    assert!("rb-events-v1:workflow:01"
        .parse::<SessionEventCursor>()
        .is_err());
    let invalid: SessionEventCursor = serde_json::from_value(json!("invalid")).unwrap();
    assert!(stored.events(Some(&invalid), 1).is_err());
    assert!(stored.events(None, 0).is_err());
    assert!(stored
        .events(None, MAX_SESSION_EVENT_PAGE_SIZE + 1)
        .is_err());

    let first = page(
        &stored,
        Some(&oldest_predecessor),
        MAX_SESSION_EVENT_PAGE_SIZE,
    );
    assert!(first.has_more);
    assert_eq!(first.events.len(), MAX_SESSION_EVENT_PAGE_SIZE);
    assert_eq!(first.next_cursor, first.events.last().unwrap().cursor);
    let mid = &first.events[2].cursor;
    assert_eq!(page(&stored, Some(mid), 1).events, first.events[3..4]);
    let mut position = first.next_cursor;
    let mut count = first.events.len();
    loop {
        let next = page(&stored, Some(&position), MAX_SESSION_EVENT_PAGE_SIZE);
        count += next.events.len();
        position = next.next_cursor;
        if !next.has_more {
            break;
        }
    }
    assert_eq!(count, SESSION_EVENT_RETENTION);
    assert_eq!(position, latest);
    assert_eq!(
        page(&stored, Some(&position), 1),
        SessionEventPage {
            events: vec![],
            next_cursor: latest,
            has_more: false
        }
    );
}

#[test]
fn progress_represents_recovery_reset_once_and_rejects_old_attempts() {
    let mut stored = session("workflow");
    stored.context = Some(ContextSettings::Adaptive {
        budget: ContextBudget::new(1_000),
        keep_recent_tokens: 100,
        compactor_revision: "test-v1".into(),
    });
    let id = "turn:1:step:0";
    for change in [
        claim("run"),
        begin("run", "request", "question"),
        step(1, id),
        draft(id, 9, "abandoned preview"),
    ] {
        stored.apply(&change).unwrap();
    }
    let before = stored.snapshot_with_cursor();
    let recover = SessionChange::RecordContextRecovery {
        run_id: "run".into(),
        turn_id: 1,
        message_id: id.into(),
        reason: ContextRetryReason::ProviderOverflow,
        rejected_input_tokens: 1_200,
        response: None,
    };
    stored.apply(&recover).unwrap();
    assert!(stored.apply(&draft(id, 10, "old attempt")).is_err());
    stored
        .apply(&draft(id, RECOVERY_DRAFT_SEQUENCE_START + 1, "corrected"))
        .unwrap();
    stored.apply(&recover).unwrap();
    let after = page(&stored, Some(&before.cursor), 64);
    assert_eq!(
        after
            .events
            .into_iter()
            .map(|event| event.kind)
            .collect::<Vec<_>>(),
        [
            SessionEventKind::ModelStepStarted {
                turn_id: 1,
                message_id: id.into(),
                recovery: true
            },
            SessionEventKind::AssistantPreview {
                turn_id: 1,
                message_id: Some(id.into()),
                preview: EventPreview::text("corrected")
            },
        ]
    );
}

#[test]
fn progress_records_abandonment_and_stopped_turns_without_fabricating_outcomes() {
    let mut stored = session("workflow");
    stored.apply(&claim("run")).unwrap();
    stored.apply(&begin("run", "request", "question")).unwrap();
    let before = stored.snapshot_with_cursor().cursor;
    stored.apply(&claim("successor")).unwrap();
    assert!(stored.apply(&claim("run")).is_err());
    stored
        .apply(&begin("successor", "stop-request", "another question"))
        .unwrap();
    let stop = SessionChange::FinishStopped {
        run_id: "successor".into(),
        turn_id: 2,
        stop: TurnStop {
            reason: TurnStopReason::Cancelled,
            uncertain_tool: None,
        },
    };
    stored.apply(&stop).unwrap();
    stored.apply(&stop).unwrap();
    let close = SessionChange::Close {
        run_id: "successor".into(),
    };
    stored.apply(&close).unwrap();
    stored.apply(&close).unwrap();
    stored.apply(&claim("resumed")).unwrap();
    let events = page(&stored, Some(&before), 64).events;
    assert!(matches!(events.as_slice(), [
        SessionEvent { kind: SessionEventKind::TurnFinished { turn_id: 1, outcome: SessionEventOutcome::Failed { error }, .. }, .. },
        SessionEvent { kind: SessionEventKind::TurnStarted { turn_id: 2, .. }, .. },
        SessionEvent { kind: SessionEventKind::TurnFinished { turn_id: 2, outcome: SessionEventOutcome::Stopped { reason: TurnStopReason::Cancelled, uncertain_tool: None }, .. }, .. },
        SessionEvent { kind: SessionEventKind::ExecutionClosed, .. },
        SessionEvent { kind: SessionEventKind::ExecutionOpened, .. },
    ] if error.text == "previous execution ended before turn committed"));
}

#[test]
fn reliability_decisions_survive_reload_without_double_charging_or_publishing_candidates() {
    let mut stored = session("workflow");
    stored.apply(&claim("run")).unwrap();
    stored.runtime_revision = Some("agent-v3-test".into());
    stored.apply(&begin("run", "id", "verify")).unwrap();
    let message = stored.turns[0].next_draft_id();
    stored.apply(&step(1, &message)).unwrap();
    let change = |c| SessionChange::Runtime {
        run_id: "run".into(),
        op: DurableChange::Reliability {
            turn: 1,
            change: Box::new(c),
        },
    };
    let policy = StepPolicy {
        context: String::new(),
        tools: BTreeSet::new(),
        state: [("verification".into(), json!({"revision":"one"}))].into(),
        progress: None,
        reports: vec!["hint:before_model:ignored".into()],
    };
    let request = change(ReliabilityChange::Request {
        message: message.clone(),
        policy,
    });
    stored.apply(&request).unwrap();
    stored.apply(&request).unwrap();
    let reserve = change(ReliabilityChange::Reserve {
        message: message.clone(),
        attempt: "first:generation".into(),
        units: 2,
        limit: 2,
        tokens: 30,
        token_limit: 31,
    });
    stored.apply(&reserve).unwrap();
    // Lost acknowledgment is not a second physical dispatch, even on a fresh worker.
    let mut stored: StoredSession =
        serde_json::from_value(serde_json::to_value(stored).unwrap()).unwrap();
    let before = stored.clone();
    assert!(stored.apply(&reserve).is_err());
    assert_eq!(stored, before);
    let candidate = HistoryEntry::completed(
        &message,
        ConversationMessage::assistant("unsupported claim"),
    );
    let revision = change(ReliabilityChange::Continue {
        message: message.clone(),
        request: Box::new(RevisionRequest {
            candidate,
            feedback: "verify revision one".into(),
            repair: false,
            plan: 0,
        }),
        max: 1,
    });
    stored.apply(&revision).unwrap();
    stored.apply(&revision).unwrap();
    assert_ne!(stored.turns[0].next_draft_id(), message);
    assert!(stored.turns[0].response.is_none());
    assert!(stored.turns[0].steps.is_empty());
    let failure = ModelError::new(
        ModelErrorKind::InvalidRequest,
        "missing verification",
        false,
    )
    .with_cause(ModelErrorCause::Incomplete);
    stored
        .apply(&change(ReliabilityChange::Fail {
            error: failure.clone(),
        }))
        .unwrap();
    let t = stored.request_turn("id").unwrap();
    let r = t.durable.reliability.as_ref().unwrap();
    assert_eq!(r.failure.as_ref(), Some(&failure));
    assert_eq!(
        (r.reserved(), r.reserved_tokens(), r.revisions.len()),
        (2, 30, 1)
    );
    let events = page(&stored, None, 64).events;
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e.kind, SessionEventKind::ModelPolicyCommitted { .. }))
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e.kind, SessionEventKind::CandidateContinued { .. }))
            .count(),
        1
    );
    assert!(
        matches!(&events.last().unwrap().kind, SessionEventKind::TurnFinished { outcome: SessionEventOutcome::ModelFailed { error }, .. } if error == &failure)
    );
    assert!(!serde_json::to_string(&events)
        .unwrap()
        .contains("unsupported claim"));
}

#[tokio::test]
async fn progress_reads_the_same_revision_as_history_and_bounds_display_values() {
    let storage = MemorySessionStorage::default();
    let mut legacy = session("workflow");
    legacy
        .config
        .initial_history
        .entries
        .push(HistoryEntry::completed(
            "initial",
            ConversationMessage::system("existing instructions"),
        ));
    let document = serde_json::to_value(&legacy).unwrap();
    assert!(document.get("event_journal").is_none());
    storage
        .create(serde_json::from_value(document).unwrap())
        .await
        .unwrap();
    let initial = storage.read("session").await.unwrap().history_with_cursor();
    assert_eq!(initial.history, legacy.history());
    assert!(page(&legacy, None, 1).events.is_empty());

    let text = format!("{}🦀tail", "x".repeat(MAX_SESSION_EVENT_PREVIEW_BYTES - 1));
    storage.change("session", claim("run")).await.unwrap();
    storage
        .change("session", begin("run", &"id".repeat(129), &text))
        .await
        .unwrap();
    let committed = storage.read("session").await.unwrap();
    let snapshot = committed.snapshot_with_cursor();
    let entries = page(&committed, Some(&initial.cursor), 2);
    assert_eq!(entries.next_cursor, snapshot.cursor);
    assert_eq!(committed.history_with_cursor().cursor, snapshot.cursor);
    assert_eq!(committed.turns[0].text, text);
    assert!(
        matches!(&entries.events[1].kind, SessionEventKind::TurnStarted { request_id: None, input, .. }
        if input.truncated && input.text.len() == MAX_SESSION_EVENT_PREVIEW_BYTES - 1)
    );
    let wire = committed.clone().without_event_journal();
    assert_eq!(wire.snapshot(), snapshot.snapshot);
    assert_eq!(wire.history(), committed.history());
    assert!(serde_json::to_value(wire)
        .unwrap()
        .get("event_journal")
        .is_none());
    assert_eq!(storage.read("session").await.unwrap(), committed);
}
