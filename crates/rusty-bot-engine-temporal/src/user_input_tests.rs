use super::*;
use crate::{tests::FakeModel, tool_tests::PingModel};
use rusty_bot_session::{MemorySessionStorage, SessionConfig};
use temporalio_client::{WorkflowExecutionInfo, WorkflowFetchHistoryOptions, WorkflowHandle};
use temporalio_common::protos::temporal::api::history::v1::history_event::Attributes;

const MEDIA: &str = "dGVtcG9yYWwtaW1hZ2UtZml4dHVyZQ==";

fn attachment() -> UserContent {
    UserContent::new(vec![
        ContentBlock::text("check "),
        ContentBlock::Image {
            source: MediaSource::Inline {
                mime_type: "image/png".into(),
                base64: MEDIA.into(),
            },
        },
        ContentBlock::text("this"),
    ])
    .unwrap()
}

#[tokio::test]
async fn stored_model_step_requires_matching_worker_and_active_reference() {
    let storage = Arc::new(MemorySessionStorage::default());
    let mut stored = StoredSession::new(
        SessionConfig {
            workspace: None,
            id: "session".into(),
            model: "model".into(),
            namespace: "default".into(),
            task_queue: "queue".into(),
            idle_timeout_ms: 10_000,
            initial_history: ChatHistory::default(),
        },
        "workflow".into(),
    );
    let content = attachment();
    let reference = GenerateStoredInput {
        session_id: "session".into(),
        turn_id: 1,
        model: "model".into(),
        message_id: "turn:1:step:0".into(),
        tools: vec![PingTool.spec()],
    };
    stored.multimodal_input = true;
    stored
        .apply(&SessionChange::ClaimWithMultimodalInput {
            run_id: "run".into(),
            tool_authorization: None,
            skill_catalog: None,
        })
        .unwrap();
    stored
        .apply(&SessionChange::BeginContent {
            run_id: "run".into(),
            request_id: "picture".into(),
            content: content.clone(),
        })
        .unwrap();
    stored
        .apply(&SessionChange::BeginDraft {
            run_id: "run".into(),
            turn_id: 1,
            message_id: reference.message_id.clone(),
        })
        .unwrap();
    storage.create(stored).await.unwrap();
    let model = Arc::new(PingModel::default());
    let worker = LlmActivities::with_storage(model.clone(), storage.clone());
    let cancel = CancellationToken::new();
    assert!(
        worker
            .generate_stored_step(reference.clone(), "run", cancel.clone(), None)
            .await
            .is_err()
    );
    let worker = worker.with_multimodal_input(true);
    assert!(
        worker
            .generate_stored_step(reference.clone(), "retired", cancel.clone(), None)
            .await
            .is_err()
    );
    for wrong in [
        GenerateStoredInput {
            message_id: "turn:1:step:2".into(),
            ..reference.clone()
        },
        GenerateStoredInput {
            turn_id: 2,
            ..reference.clone()
        },
        GenerateStoredInput {
            model: "other".into(),
            ..reference.clone()
        },
    ] {
        assert!(
            worker
                .generate_stored_step(wrong, "run", cancel.clone(), None)
                .await
                .is_err()
        );
    }
    let stopped = CancellationToken::new();
    stopped.cancel();
    assert_eq!(
        worker
            .generate_stored_step(reference.clone(), "run", stopped, None)
            .await
            .unwrap_err()
            .kind,
        ModelErrorKind::Cancelled
    );
    assert!(model.requests.lock().unwrap().is_empty());
    let response = worker
        .generate_stored_step(reference.clone(), "run", cancel, None)
        .await
        .unwrap();
    assert_eq!(response.message.tool_calls().count(), 1);
    let requests = model.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].message_id, reference.message_id);
    assert_eq!(
        requests[0].history.entries[0].message.content(),
        content.blocks()
    );
}

#[test]
fn old_wire_inputs_stay_text_only_and_rich_debug_omits_payload() {
    let legacy = serde_json::json!({ "session_id": "session", "idle_timeout_ms": 1000 });
    let old: SessionInput = serde_json::from_value(legacy).unwrap();
    assert!(!old.multimodal_input);
    assert!(
        serde_json::to_value(&old)
            .unwrap()
            .get("multimodal_input")
            .is_none()
    );
    let legacy_turn = TurnInput {
        request_id: "text-id".into(),
        text: "original".into(),
    };
    assert_eq!(
        serde_json::to_value(&legacy_turn).unwrap(),
        serde_json::json!({"request_id":"text-id","text":"original"})
    );
    let rich = ContentTurnInput {
        request_id: "image-id".into(),
        content: attachment(),
        timeout_ms: Some(1250),
    };
    assert!(!format!("{rich:?}").contains(MEDIA));
    let roundtrip: ContentTurnInput =
        serde_json::from_value(serde_json::to_value(&rich).unwrap()).unwrap();
    assert_eq!(roundtrip.content, rich.content);
    assert_eq!(roundtrip.timeout_ms, Some(1250));
}

fn options(task_queue: String) -> EngineOptions {
    EngineOptions {
        address: std::env::var("TEMPORAL_ADDRESS").unwrap(),
        namespace: std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()),
        task_queue,
        idle_timeout: Duration::from_secs(30),
    }
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; scripted provider and memory storage only"]
async fn multimodal_tool_rounds_use_references_and_preserve_input_after_rollover() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_support::TestServer::connect("multimodal-rollover").await;
        let options = options(server.task_queue);
        let storage = Arc::new(MemorySessionStorage::default());
        let model = Arc::new(PingModel::default());
        let host = Engine::connect(options.clone(), model.clone(), storage.clone())
            .await.unwrap()
            .with_multimodal_input()
            .with_tools(vec![Arc::new(PingTool)]).unwrap()
            .with_rollover_policy(RolloverPolicy { max_turns: 2, max_history_events: 8_000 }).unwrap();
        let session = host.start_session(server.workflow_id, "model".into()).await.unwrap();
        let input = attachment();
        host.run_until(async {
            let request = session.send_content_request_with_options("picture".into(), input.clone(), TurnOptions { timeout: Some(Duration::from_secs(15)) });
            assert_eq!(request.await.unwrap(), TurnResult::Completed("done".into()));
            let snapshot = session.snapshot_with_cursor().await.unwrap();
            assert_eq!(snapshot.snapshot.messages[0].message, ChatMessage::User("check this".into()));
            assert_eq!(session.send_content_request("picture".into(), input.clone()).await.unwrap(), TurnResult::Completed("done".into()));
            let events = session.events(Some(&snapshot.cursor), 64).await.unwrap();
            assert!(matches!(events, SessionEvents::Page(page) if page.events.is_empty()));
            while session.current_run_id().await.unwrap() == session.run_id() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.unwrap();
        drop(host);
        let durable = session.history().await.unwrap();
        assert_eq!(durable.entries.len(), 4);
        assert_eq!(durable.entries[0].message.content(), input.blocks());
        assert!(matches!(&durable.entries[2].message, ConversationMessage::Tool { content, is_error: false, .. } if content == &vec![ContentBlock::text("pong")]));
        {
            let requests = model.requests.lock().unwrap();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[0].history.entries, durable.entries[..1]);
            assert_eq!(requests[1].history.entries, durable.entries[..3]);
        }
        let origin = WorkflowHandle::<_, chat_session_workflow::Run>::new(
            server.client,
            WorkflowExecutionInfo::builder().namespace(options.namespace.clone())
                .workflow_id(session.workflow_id().to_string()).run_id(session.run_id().to_string()).build(),
        );
        let history = origin.fetch_history(WorkflowFetchHistoryOptions::default()).into_events().await.unwrap();
        let (mut generated, mut admitted, mut looked_up, mut rolled) = (0, 0, 0, false);
        for event in history {
            match event.attributes {
                Some(Attributes::ActivityTaskScheduledEventAttributes(scheduled)) => {
                    let activity = scheduled.activity_type.as_ref().unwrap().name.as_str();
                    assert_ne!(activity, LlmActivities::generate.name());
                    assert_ne!(activity, SessionActivities::load.name());
                    assert_ne!(activity, SessionActivities::change.name());
                    let data = &scheduled.input.as_ref().unwrap().payloads[0].data;
                    let has_media = String::from_utf8_lossy(data).contains(MEDIA);
                    if activity == LlmActivities::generate_stored.name() {
                        let reference: GenerateStoredInput = serde_json::from_slice(data).unwrap();
                        assert_eq!(reference.session_id, session.id());
                        assert_eq!(reference.turn_id, 1);
                        assert!(data.len() < 1024);
                        generated += 1;
                    }
                    if activity == SessionActivities::lookup_completed_content.name() {
                        assert!(has_media);
                        looked_up += 1;
                    } else if activity == SessionActivities::change_reference.name()
                        && matches!(serde_json::from_slice::<ChangeInput>(data).unwrap().change, SessionChange::BeginContent { .. }) {
                        assert!(has_media);
                        admitted += 1;
                    } else {
                        assert!(!has_media, "attachment copied to {activity}");
                    }
                }
                Some(Attributes::ActivityTaskCompletedEventAttributes(completed)) => {
                    if let Some(result) = completed.result {
                        for payload in result.payloads {
                            assert!(!String::from_utf8_lossy(&payload.data).contains(MEDIA));
                        }
                    }
                }
                Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(successor)) => {
                    let bytes = &successor.input.unwrap().payloads[0].data;
                    assert!(!String::from_utf8_lossy(bytes).contains(MEDIA));
                    assert!(serde_json::from_slice::<SessionInput>(bytes).unwrap().multimodal_input);
                    rolled = true;
                }
                _ => {}
            }
        }
        assert_eq!((generated, admitted, looked_up, rolled), (2, 1, 2, true));

        let next_model = Arc::new(FakeModel::default());
        let next = Engine::connect(options, next_model.clone(), storage.clone()).await.unwrap().with_tools(vec![Arc::new(PingTool)]).unwrap();
        assert!(next.resume_session(session.id()).await.err().unwrap().to_string().contains("multimodal input"));
        let next = next.with_multimodal_input();
        next.run_until(async {
            let resumed = next.resume_session(session.id()).await.unwrap();
            assert_ne!(resumed.run_id(), session.run_id());
            assert!(resumed.send_request("picture".into(), "check this".into()).await.is_err());
            assert_eq!(resumed.send_request("text".into(), "follow up".into()).await.unwrap(), TurnResult::Completed("reply to follow up; 4 prior messages".into()));
            let snapshot = resumed.close().await.unwrap();
            assert_eq!(snapshot.messages.len(), 4);
            assert_eq!(snapshot.messages[0].message, ChatMessage::User("check this".into()));
        }).await.unwrap();
        let requests = next_model.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].history.entries[..4], durable.entries);
    }).await.unwrap();
}
