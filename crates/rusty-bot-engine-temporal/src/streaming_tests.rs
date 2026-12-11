use super::*;
use rusty_bot_providers::{DiscoveryRequest, GenerationRequest, ModelPage, Provider};
use temporalio_client::{
    WorkflowExecuteUpdateOptions, WorkflowGetResultOptions, WorkflowQueryOptions,
    WorkflowSignalOptions, WorkflowStartOptions,
};
use temporalio_sdk::{Runtime, Worker, WorkerOptions};
const STORAGE_SECRET: &str = "injected-storage-secret-4fe9";

struct SecretDraftFailure(rusty_bot_session::MemorySessionStorage);
#[async_trait::async_trait]
impl SessionStorage for SecretDraftFailure {
    async fn create(
        &self,
        session: rusty_bot_session::StoredSession,
    ) -> rusty_bot_session::StorageResult<rusty_bot_session::StoredSession> {
        self.0.create(session).await
    }
    async fn read(
        &self,
        id: &str,
    ) -> rusty_bot_session::StorageResult<rusty_bot_session::StoredSession> {
        self.0.read(id).await
    }
    async fn change(
        &self,
        id: &str,
        change: SessionChange,
    ) -> rusty_bot_session::StorageResult<rusty_bot_session::StoredSession> {
        if matches!(change, SessionChange::DraftResponse { .. }) {
            return Err(rusty_bot_session::StorageError::Backend(
                STORAGE_SECRET.into(),
            ));
        }
        self.0.change(id, change).await
    }
}

#[tokio::test]
async fn draft_storage_failure_is_sanitized_before_persisting_turn_failure() {
    let storage = SecretDraftFailure(Default::default());
    let session = rusty_bot_session::StoredSession::new(
        rusty_bot_session::SessionConfig {
            workspace: None,
            id: "s".into(),
            model: "model".into(),
            namespace: "n".into(),
            task_queue: "q".into(),
            idle_timeout_ms: 1,
            initial_history: Default::default(),
        },
        "w".into(),
    );
    storage.create(session).await.unwrap();
    storage
        .change("s", SessionChange::Claim { run_id: "r".into() })
        .await
        .unwrap();
    storage
        .change(
            "s",
            SessionChange::Begin {
                run_id: "r".into(),
                request_id: "x".into(),
                text: "hi".into(),
            },
        )
        .await
        .unwrap();
    let mut draft =
        HistoryEntry::completed("turn:1:assistant", ConversationMessage::assistant("draft"));
    draft.turn_id = Some(1);
    draft.status = MessageStatus::Generating;
    let error = streaming::persist_draft(
        &storage,
        "s",
        SessionChange::DraftResponse {
            run_id: "r".into(),
            turn_id: 1,
            sequence: 1,
            response: Box::new(draft),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error.message, "draft persistence failed");
    assert_eq!(error.kind, ModelErrorKind::Network);
    assert!(!error.retryable);
    assert_eq!(
        error.cause,
        Some(rusty_bot_providers::ModelErrorCause::MissingAcknowledgment)
    );
    assert!(!error.is_interrupted_stream());
    assert!(!format!("{error:?}").contains(STORAGE_SECRET));
    storage
        .change(
            "s",
            SessionChange::Finish {
                run_id: "r".into(),
                turn_id: 1,
                result: Err(error.message.clone()),
            },
        )
        .await
        .unwrap();
    let stored = storage.read("s").await.unwrap();
    assert_eq!(
        stored.turns[0].result,
        Some(Err("draft persistence failed".into()))
    );
    assert!(
        !serde_json::to_string(&stored)
            .unwrap()
            .contains(STORAGE_SECRET)
    );
    assert_eq!(
        streaming::signal_error().message,
        "partial reply signal failed"
    );
    assert!(!streaming::signal_error().retryable);
}

pub(super) struct PausedModel {
    pub(super) advance: tokio::sync::Semaphore,
}
#[async_trait::async_trait]
impl Provider for PausedModel {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(45))
    }
    fn build_request(&self, _: &GenerationRequest) -> Result<serde_json::Value, ModelError> {
        Err(ModelError::unsupported("fake has no wire request"))
    }
    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        Err(ModelError::unsupported("fake has no discovery"))
    }
    async fn stream(
        &self,
        request: &GenerationRequest,
        events: tokio::sync::mpsc::Sender<MessageStreamEvent>,
        cancel: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        use MessageStreamPayload as P;
        let id = &request.message_id;
        let operation = async {
            test_support::send_event(&events, id, 1, P::Start).await;
            test_support::send_event(
                &events,
                id,
                2,
                P::BlockStart {
                    index: 0,
                    block: BlockStart::Text,
                },
            )
            .await;
            test_support::send_event(
                &events,
                id,
                3,
                P::BlockDelta {
                    index: 0,
                    delta: "Hello".into(),
                },
            )
            .await;
            self.advance.acquire().await.unwrap().forget();
            test_support::send_event(
                &events,
                id,
                4,
                P::BlockDelta {
                    index: 0,
                    delta: ", world".into(),
                },
            )
            .await;
            self.advance.acquire().await.unwrap().forget();
            test_support::send_event(&events, id, 5, P::BlockEnd { index: 0 }).await;
            let response =
                HistoryEntry::completed(id, ConversationMessage::assistant("Hello, world!"));
            test_support::send_event(
                &events,
                id,
                6,
                P::Completed {
                    response: Box::new(response.clone()),
                },
            )
            .await;
            Ok(response)
        };
        tokio::select! {
            result = tokio::time::timeout(Duration::from_secs(45), operation) => result.unwrap_or_else(|_| Err(ModelError::new(rusty_bot_core::ModelErrorKind::Network, "fake timeout", false))),
            _ = cancel.cancelled() => Err(ModelError::new(rusty_bot_core::ModelErrorKind::Network, "fake cancelled", false)),
        }
    }
}

/// Only the interrupted-worker test needs a short, genuinely enforced budget.
pub(super) struct ShortPausedModel(pub(super) PausedModel);
#[async_trait::async_trait]
impl Provider for ShortPausedModel {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(2))
    }
    fn build_request(&self, request: &GenerationRequest) -> Result<serde_json::Value, ModelError> {
        self.0.build_request(request)
    }
    async fn list_models(
        &self,
        request: DiscoveryRequest,
        cancel: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        self.0.list_models(request, cancel).await
    }
    async fn stream(
        &self,
        request: &GenerationRequest,
        events: tokio::sync::mpsc::Sender<MessageStreamEvent>,
        cancel: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        tokio::time::timeout(
            Duration::from_secs(2),
            self.0.stream(request, events, cancel),
        )
        .await
        .unwrap_or_else(|_| {
            Err(ModelError::new(
                rusty_bot_core::ModelErrorKind::Network,
                "fake timeout",
                false,
            ))
        })
    }
}

#[tokio::test]
#[ignore = "uses an existing Temporal service; set TEMPORAL_ADDRESS"]
async fn temporal_streaming_is_visible_before_completion_and_final_reply_wins() {
    tokio::time::timeout(Duration::from_secs(90), streaming_roundtrip())
        .await
        .unwrap();
}

async fn streaming_roundtrip() {
    let server = super::test_support::TestServer::connect("stream").await;
    let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
    let model = Arc::new(PausedModel {
        advance: tokio::sync::Semaphore::new(0),
    });
    let worker = Worker::new(
        &runtime,
        server.client.clone(),
        WorkerOptions::new(server.task_queue.clone())
            .register_activities(LlmActivities::with_storage(
                model.clone(),
                server.storage.clone(),
            ))
            .register_activities(SessionActivities::new(server.storage.clone()))
            .register_activities(ToolActivities {
                resolver: None,
                storage: server.storage.clone(),
                registry: Arc::new(crate::tools::Registry::default()),
            })
            .register_workflow::<ChatSessionWorkflow>()
            .unwrap()
            .build(),
    )
    .unwrap();
    let handle = server
        .client
        .start_workflow(
            ChatSessionWorkflow::run,
            SessionInput {
                workspace: None,
                session_id: server.workflow_id.clone(),
                idle_timeout_ms: 60_000,
                rollover: RolloverPolicy::default(),
                idle_deadline_ms: None,
                activity_timeout_ms: 105_000,
                tools: vec![],
                max_tool_rounds: 8,
                tool_versions: Default::default(),
                tool_requirements: Default::default(),
                tool_policy: ToolPolicy::default(),
                context: None,
                tool_authorization: None,
                skill_catalog: None,
                multimodal_input: false,
                turn_controls: false,
                recorded_tool_results: false,
                runtime_pin: None,
                bounded_admission: false,
                interactions: false,
            },
            WorkflowStartOptions::new(server.task_queue.clone(), server.workflow_id.clone())
                .execution_timeout(Duration::from_secs(120))
                .build(),
        )
        .await
        .unwrap();
    worker.run_until(async {
        let update = handle.execute_update(ChatSessionWorkflow::send_message, "hello".into(), WorkflowExecuteUpdateOptions::default());
        tokio::pin!(update);
        for expected in ["Hello", "Hello, world"] {
            let read_partial = async {
                loop {
                    let snapshot = handle.query(ChatSessionWorkflow::snapshot, (), WorkflowQueryOptions::default()).await.unwrap();
                    if let Some(last) = snapshot.messages.last()
                        && last.message == ChatMessage::Assistant(expected.into())
                    {
                        assert_eq!(snapshot.messages.len(), 2);
                        assert!(snapshot.generating);
                        assert_eq!(last.status, MessageStatus::Generating);
                        return last.turn_id;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            let turn_id = tokio::select! {
                value = read_partial => value,
                result = &mut update => panic!("generation completed before partial could be read: {result:?}"),
            };
            assert_eq!(turn_id, 1);
            assert_eq!(server.storage.read(&server.workflow_id).await.unwrap().snapshot().messages.last().unwrap().message, ChatMessage::Assistant(expected.into()));
            println!("Observed before completion: {expected}");
            // A wrong turn and stale sequence must not replace the visible draft.
            handle.signal(ChatSessionWorkflow::partial_reply, PartialReply { turn_id: 999, message_id: "turn:999:assistant".into(), sequence: 999, text: "wrong turn".into() }, WorkflowSignalOptions::default()).await.unwrap();
            handle.signal(ChatSessionWorkflow::partial_reply, PartialReply { turn_id, message_id: format!("turn:{turn_id}:assistant"), sequence: 1, text: "stale".into() }, WorkflowSignalOptions::default()).await.unwrap();
            let snapshot = handle.query(ChatSessionWorkflow::snapshot, (), WorkflowQueryOptions::default()).await.unwrap();
            assert_eq!(snapshot.messages.last().unwrap().message, ChatMessage::Assistant(expected.into()));
            model.advance.add_permits(1);
        }
        assert_eq!(update.await.unwrap(), TurnResult::Completed("Hello, world!".into()));
        let completed = handle.query(ChatSessionWorkflow::snapshot, (), WorkflowQueryOptions::default()).await.unwrap();
        assert!(!completed.generating);
        assert_eq!(completed.messages.last().unwrap().status, MessageStatus::Completed);
        assert_eq!(completed.messages.last().unwrap().message, ChatMessage::Assistant("Hello, world!".into()));
        handle.signal(ChatSessionWorkflow::partial_reply, PartialReply { turn_id: 1, message_id: "turn:1:assistant".into(), sequence: 1000, text: "late".into() }, WorkflowSignalOptions::default()).await.unwrap();
        assert_eq!(handle.query(ChatSessionWorkflow::snapshot, (), WorkflowQueryOptions::default()).await.unwrap(), completed);
        handle.signal(ChatSessionWorkflow::close, (), WorkflowSignalOptions::default()).await.unwrap();
        assert_eq!(handle.get_result(WorkflowGetResultOptions::default()).await.unwrap().messages, completed.messages);
    }).await.unwrap();
}

struct ToolStreamingModel {
    advance: tokio::sync::Semaphore,
    multi: bool,
    requests: std::sync::Mutex<Vec<GenerationRequest>>,
}
#[async_trait::async_trait]
impl Provider for ToolStreamingModel {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(45))
    }
    fn build_request(&self, _: &GenerationRequest) -> Result<serde_json::Value, ModelError> {
        Err(ModelError::unsupported("fixture"))
    }
    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        Err(ModelError::unsupported("fixture"))
    }
    async fn stream(
        &self,
        request: &GenerationRequest,
        events: tokio::sync::mpsc::Sender<MessageStreamEvent>,
        cancel: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        self.requests.lock().unwrap().push(request.clone());
        let second = request
            .history
            .entries
            .last()
            .is_some_and(|e| matches!(e.message, ConversationMessage::Tool { .. }));
        let text = if second { "after" } else { "before" };
        let id = &request.message_id;
        use MessageStreamPayload as P;
        test_support::send_event(&events, id, 1, P::Start).await;
        test_support::send_event(
            &events,
            id,
            2,
            P::BlockStart {
                index: 0,
                block: BlockStart::Text,
            },
        )
        .await;
        test_support::send_event(
            &events,
            id,
            3,
            P::BlockDelta {
                index: 0,
                delta: text.into(),
            },
        )
        .await;
        tokio::select! {
            permit = self.advance.acquire() => permit.unwrap().forget(),
            _ = cancel.cancelled() => return Err(ModelError::new(ModelErrorKind::Network, "cancelled", false)),
        }
        test_support::send_event(&events, id, 4, P::BlockEnd { index: 0 }).await;
        let response = if self.multi && !second {
            let call = ContentBlock::ToolCall {
                call: ToolInvocation {
                    id: "call-1".into(),
                    name: "ping".into(),
                    arguments: serde_json::json!({}),
                },
            };
            test_support::send_event(
                &events,
                id,
                5,
                P::BlockStart {
                    index: 1,
                    block: BlockStart::Complete {
                        block: call.clone(),
                    },
                },
            )
            .await;
            test_support::send_event(&events, id, 6, P::BlockEnd { index: 1 }).await;
            let response = HistoryEntry::completed(
                id,
                ConversationMessage::Assistant {
                    content: vec![ContentBlock::text(text), call],
                },
            );
            test_support::send_event(
                &events,
                id,
                7,
                P::Completed {
                    response: Box::new(response.clone()),
                },
            )
            .await;
            response
        } else {
            let response =
                HistoryEntry::completed(id, ConversationMessage::assistant("authoritative"));
            test_support::send_event(
                &events,
                id,
                5,
                P::Completed {
                    response: Box::new(response.clone()),
                },
            )
            .await;
            response
        };
        Ok(response)
    }
}

#[tokio::test]
#[ignore = "requires existing TEMPORAL_ADDRESS; fake provider and memory storage"]
async fn registered_tool_text_only_streams_before_completion() {
    tool_stream_roundtrip(false).await;
}

#[tokio::test]
#[ignore = "requires existing TEMPORAL_ADDRESS; fake provider and memory storage"]
async fn registered_tool_streams_across_steps_and_rejects_late_signal() {
    tool_stream_roundtrip(true).await;
}

async fn tool_stream_roundtrip(multi: bool) {
    tokio::time::timeout(Duration::from_secs(90), async {
        let server = test_support::TestServer::connect("tool-stream").await;
        let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
        let model = Arc::new(ToolStreamingModel { advance: tokio::sync::Semaphore::new(0), multi, requests: Default::default() });
        let worker = Worker::new(&runtime, server.client.clone(), WorkerOptions::new(server.task_queue.clone())
            .register_activities(LlmActivities::with_storage(model.clone(), server.storage.clone()))
            .register_activities(SessionActivities::new(server.storage.clone()))
            .register_activities(ToolActivities { resolver: None, storage: server.storage.clone(), registry: Arc::new(crate::tools::Registry::new(vec![Arc::new(PingTool)]).unwrap()) })
            .register_workflow::<ChatSessionWorkflow>().unwrap().build()).unwrap();
        let mut versions = std::collections::BTreeMap::new();
        versions.insert("ping".into(), PingTool.version().into());
        let handle = server.client.start_workflow(ChatSessionWorkflow::run, SessionInput {
                workspace: None,
            session_id: server.workflow_id.clone(), idle_timeout_ms: 60_000, rollover: Default::default(), idle_deadline_ms: None,
            activity_timeout_ms: 60_000, tools: vec![PingTool.spec()], max_tool_rounds: 8, tool_versions: versions, tool_requirements: Default::default(), tool_policy: Default::default(), context: None, tool_authorization: None, skill_catalog: None, multimodal_input: false, turn_controls: false, recorded_tool_results: false, runtime_pin:None, bounded_admission: false, interactions: false,
        }, WorkflowStartOptions::new(server.task_queue.clone(), server.workflow_id.clone()).execution_timeout(Duration::from_secs(120)).build()).await.unwrap();
        worker.run_until(async {
            let update = handle.execute_update(ChatSessionWorkflow::send_message, "go".into(), WorkflowExecuteUpdateOptions::default());
            tokio::pin!(update);
            for (index, expected) in (if multi { vec!["before", "after"] } else { vec!["before"] }).into_iter().enumerate() {
                loop {
                    let snapshot = handle.query(ChatSessionWorkflow::snapshot, (), WorkflowQueryOptions::default()).await.unwrap();
                    if snapshot.messages.last().is_some_and(|m| m.message == ChatMessage::Assistant(expected.into())) { break; }
                    tokio::select! { r = &mut update => panic!("completed early: {r:?}"), _ = tokio::time::sleep(Duration::from_millis(20)) => {} }
                }
                let stored = server.storage.read(&server.workflow_id).await.unwrap();
                assert_eq!(stored.snapshot().messages.last().unwrap().message, ChatMessage::Assistant(expected.into()));
                assert_eq!(stored.history().entries.last().unwrap().status, MessageStatus::Generating);
                if index == 1 {
                    assert_eq!(stored.turns[0].steps.len(), 2);
                    assert!(matches!(&stored.turns[0].steps[1].message, ConversationMessage::Tool { content, .. } if content == &vec![ContentBlock::text("pong")]));
                    handle.signal(ChatSessionWorkflow::partial_reply, PartialReply { turn_id: 1, message_id: "turn:1:step:0".into(), sequence: 1000, text: "late".into() }, WorkflowSignalOptions::default()).await.unwrap();
                    let snapshot = handle.query(ChatSessionWorkflow::snapshot, (), WorkflowQueryOptions::default()).await.unwrap();
                    assert_eq!(snapshot.messages.last().unwrap().message, ChatMessage::Assistant("after".into()));
                }
                model.advance.add_permits(1);
            }
            assert_eq!(update.await.unwrap(), TurnResult::Completed("authoritative".into()));
            let stored = server.storage.read(&server.workflow_id).await.unwrap();
            assert_eq!(stored.snapshot().messages.last().unwrap().message, ChatMessage::Assistant("authoritative".into()));
            stored.generation_history().unwrap().validate_complete().unwrap();
            for request in model.requests.lock().unwrap().iter() { request.history.validate_complete().unwrap(); assert!(request.history.entries.iter().all(|e| e.status == MessageStatus::Completed)); }
            handle.signal(ChatSessionWorkflow::close, (), WorkflowSignalOptions::default()).await.unwrap();
            handle.get_result(WorkflowGetResultOptions::default()).await.unwrap();
        }).await.unwrap();
    }).await.unwrap();
}
