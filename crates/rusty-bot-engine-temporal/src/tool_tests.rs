use super::*;
use rusty_bot_providers::{DiscoveryRequest, ModelPage};
use std::sync::Mutex;

#[derive(Default)]
pub(super) struct PingModel {
    pub(super) requests: Mutex<Vec<GenerationRequest>>,
}
#[async_trait::async_trait]
impl Provider for PingModel {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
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
        _: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        self.requests.lock().unwrap().push(request.clone());
        let has_result = request
            .history
            .entries
            .last()
            .is_some_and(|e| matches!(e.message, ConversationMessage::Tool { .. }));
        let message = if has_result {
            ConversationMessage::assistant("done")
        } else {
            ConversationMessage::Assistant {
                content: vec![
                    ContentBlock::text("before"),
                    ContentBlock::ToolCall {
                        call: ToolInvocation {
                            id: "call-1".into(),
                            name: "ping".into(),
                            arguments: serde_json::json!({}),
                        },
                    },
                ],
            }
        };
        let response = HistoryEntry::completed(&request.message_id, message);
        use MessageStreamPayload as P;
        test_support::send_event(&events, &request.message_id, 1, P::Start).await;
        for (i, block) in response.message.content().iter().enumerate() {
            test_support::send_event(
                &events,
                &request.message_id,
                2 + (i as u64) * 2,
                P::BlockStart {
                    index: i,
                    block: BlockStart::Complete {
                        block: block.clone(),
                    },
                },
            )
            .await;
            test_support::send_event(
                &events,
                &request.message_id,
                3 + (i as u64) * 2,
                P::BlockEnd { index: i },
            )
            .await;
        }
        test_support::send_event(
            &events,
            &request.message_id,
            2 + (response.message.content().len() as u64) * 2,
            P::Completed {
                response: Box::new(response.clone()),
            },
        )
        .await;
        Ok(response)
    }
}
#[tokio::test]
#[ignore = "requires existing TEMPORAL_ADDRESS and uses fake provider only"]
async fn workflow_persists_ping_call_and_result_before_final_model() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let server = test_support::TestServer::connect("ping-tool").await;
        let provider = Arc::new(PingModel::default());
        let storage = Arc::new(rusty_bot_session::MemorySessionStorage::default());
        let engine = Engine::connect(EngineOptions { address: std::env::var("TEMPORAL_ADDRESS").unwrap(), namespace: std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()), task_queue: server.task_queue, idle_timeout: Duration::from_secs(30) }, provider.clone(), storage.clone()).await.unwrap().with_tools(vec![Arc::new(PingTool)]).unwrap();
        let session = engine.start_session(server.workflow_id, "fake".into()).await.unwrap();
        engine.run_until(async {
            assert_eq!(session.send_message("go".into()).await.unwrap(), TurnResult::Completed("done".into()));
            let stored = storage.read(session.id()).await.unwrap();
            assert_eq!(stored.turns[0].steps.len(), 2);
            assert!(matches!(&stored.turns[0].steps[1].message, ConversationMessage::Tool { is_error: false, content, .. } if content == &vec![ContentBlock::text("pong")]));
            stored.generation_history().unwrap().validate_complete().unwrap();
            {
                let requests = provider.requests.lock().unwrap();
                assert_eq!(requests.len(), 2);
                assert_eq!(requests[1].history.entries[1..], stored.turns[0].steps);
            }
            session.close().await.unwrap();
        }).await.unwrap();
    }).await.unwrap();
}

#[tokio::test]
async fn fake_provider_emits_ping_then_final_with_canonical_history() {
    let model = Arc::new(PingModel::default());
    let activity = LlmActivities::new(model);
    let mut history = ChatHistory {
        entries: vec![HistoryEntry::completed(
            "user",
            ConversationMessage::user("go"),
        )],
        ..Default::default()
    };
    let spec = PingTool.spec();
    let response = activity
        .generate_with_progress(
            GenerateInput {
                model: "fake".into(),
                history: history.clone(),
                message_id: "one".into(),
                tools: vec![spec.clone()],
            },
            CancellationToken::new(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(response.message.tool_calls().next().unwrap().name, "ping");
    history.entries.push(response);
    history.entries.push(HistoryEntry::completed(
        "result",
        ConversationMessage::Tool {
            call_id: "call-1".into(),
            name: "ping".into(),
            content: vec![ContentBlock::text("pong")],
            is_error: false,
        },
    ));
    let response = activity
        .generate_with_progress(
            GenerateInput {
                model: "fake".into(),
                history,
                message_id: "two".into(),
                tools: vec![spec],
            },
            CancellationToken::new(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(rusty_bot_session::visible_text(&response.message), "done");
}

use std::sync::atomic::{AtomicUsize, Ordering};

struct CountPing {
    count: AtomicUsize,
    hang: bool,
}
#[async_trait::async_trait]
impl Tool for CountPing {
    fn spec(&self) -> rusty_bot_providers::ToolSpec {
        PingTool.spec()
    }
    async fn execute(
        &self,
        _: serde_json::Value,
        _: &ToolContext,
    ) -> Result<ToolOutput, ToolError> {
        self.count.fetch_add(1, Ordering::SeqCst);
        if self.hang {
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
        Ok(ToolOutput {
            content: vec![ContentBlock::text("pong")],
            details: None,
            is_error: false,
        })
    }
}

#[derive(Clone, Copy)]
enum FixtureMode {
    Long,
    BadArgs,
    Unknown,
    Many,
    Replay,
}
struct FixtureModel {
    mode: FixtureMode,
    requests: Mutex<Vec<GenerationRequest>>,
    paused: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}
impl FixtureModel {
    fn new(mode: FixtureMode) -> Self {
        Self {
            mode,
            requests: Mutex::new(vec![]),
            paused: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}
#[async_trait::async_trait]
impl Provider for FixtureModel {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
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
        let has_result = request
            .history
            .entries
            .last()
            .is_some_and(|e| matches!(e.message, ConversationMessage::Tool { .. }));
        let prior_final = request
            .history
            .entries
            .iter()
            .any(|e| e.id == "turn:1:assistant");
        if matches!(self.mode, FixtureMode::Replay) && has_result {
            self.paused.add_permits(1);
            tokio::select! {
                _ = self.release.acquire() => {},
                _ = cancel.cancelled() => return Err(ModelError::new(ModelErrorKind::Protocol, "fixture cancelled", false)),
            }
        }
        let rounds = request
            .history
            .entries
            .iter()
            .filter(|entry| entry.message.tool_calls().next().is_some())
            .count();
        let done = if matches!(self.mode, FixtureMode::Long) {
            rounds >= 12
        } else {
            has_result
        };
        let message = if done || prior_final {
            ConversationMessage::assistant("done")
        } else {
            let count = match self.mode {
                FixtureMode::Many => 17,
                FixtureMode::Long if rounds == 0 => 20,
                _ => 1,
            };
            ConversationMessage::Assistant {
                content: (0..count)
                    .map(|i| ContentBlock::ToolCall {
                        call: ToolInvocation {
                            id: format!("call-{}-{i}", request.history.entries.len()),
                            name: if matches!(self.mode, FixtureMode::Unknown) {
                                "unknown"
                            } else {
                                "ping"
                            }
                            .into(),
                            arguments: if matches!(self.mode, FixtureMode::BadArgs) {
                                serde_json::json!({"bad": true})
                            } else {
                                serde_json::json!({})
                            },
                        },
                    })
                    .collect(),
            }
        };
        let response = HistoryEntry::completed(&request.message_id, message);
        use MessageStreamPayload as P;
        test_support::send_event(&events, &request.message_id, 1, P::Start).await;
        for (i, block) in response.message.content().iter().enumerate() {
            test_support::send_event(
                &events,
                &request.message_id,
                2 + i as u64 * 2,
                P::BlockStart {
                    index: i,
                    block: BlockStart::Complete {
                        block: block.clone(),
                    },
                },
            )
            .await;
            test_support::send_event(
                &events,
                &request.message_id,
                3 + i as u64 * 2,
                P::BlockEnd { index: i },
            )
            .await;
        }
        test_support::send_event(
            &events,
            &request.message_id,
            2 + response.message.content().len() as u64 * 2,
            P::Completed {
                response: Box::new(response.clone()),
            },
        )
        .await;
        Ok(response)
    }
}

async fn fixture_engine(
    label: &str,
    mode: FixtureMode,
    hang: bool,
) -> (
    Engine,
    Arc<FixtureModel>,
    Arc<CountPing>,
    Arc<rusty_bot_session::MemorySessionStorage>,
    String,
    EngineOptions,
) {
    let server = test_support::TestServer::connect(label).await;
    let model = Arc::new(FixtureModel::new(mode));
    let tool = Arc::new(CountPing {
        count: AtomicUsize::new(0),
        hang,
    });
    let storage = Arc::new(rusty_bot_session::MemorySessionStorage::default());
    let options = EngineOptions {
        address: std::env::var("TEMPORAL_ADDRESS").unwrap(),
        namespace: std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()),
        task_queue: server.task_queue,
        idle_timeout: Duration::from_secs(120),
    };
    let engine = Engine::connect(options.clone(), model.clone(), storage.clone())
        .await
        .unwrap()
        .with_tools(vec![tool.clone()])
        .unwrap();
    let engine = if matches!(mode, FixtureMode::Long) {
        engine
    } else {
        engine
            .with_tool_policy(ToolPolicy {
                timeout_ms: 1_000,
                max_calls_per_response: 16,
            })
            .unwrap()
    };
    (engine, model, tool, storage, server.workflow_id, options)
}

#[tokio::test]
#[ignore = "requires existing TEMPORAL_ADDRESS and fake provider only"]
async fn workflow_tool_timeout_is_uncertain_and_does_not_call_model_again() {
    tokio::time::timeout(Duration::from_secs(45), async {
        let (engine, model, tool, storage, id, _) = fixture_engine("tool-timeout", FixtureMode::Replay, true).await;
        let session = engine.start_session(id, "fake".into()).await.unwrap();
        engine.run_until(async {
            let result = session.send_message("go".into()).await.unwrap();
            assert!(matches!(result, TurnResult::ModelFailed(ref e) if e.message == "tool Activity failed; outcome uncertain"));
            let stored = storage.read(session.id()).await.unwrap();
            assert_eq!(stored.turns[0].steps.len(), 1);
            assert_eq!(stored.turns[0].result, Some(Err("tool Activity failed; outcome uncertain".into())));
            assert_eq!(tool.count.load(Ordering::SeqCst), 1);
            assert_eq!(model.requests.lock().unwrap().len(), 1);
            session.close().await.unwrap();
        }).await.unwrap();
    }).await.unwrap();
}

#[tokio::test]
#[ignore = "requires existing TEMPORAL_ADDRESS and fake provider only"]
async fn workflow_honors_an_explicit_call_limit() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (engine, model, tool, storage, id, _) = fixture_engine("tool-many", FixtureMode::Many, false).await;
        let session = engine.start_session(id, "fake".into()).await.unwrap();
        engine.run_until(async {
            assert!(matches!(session.send_message("go".into()).await.unwrap(), TurnResult::ModelFailed(ref e) if e.message == "tool call limit exceeded"));
            assert_eq!(tool.count.load(Ordering::SeqCst), 0);
            assert_eq!(model.requests.lock().unwrap().len(), 1);
            assert!(storage.read(session.id()).await.unwrap().turns[0].steps.is_empty());
            session.close().await.unwrap();
        }).await.unwrap();
    }).await.unwrap();
}

#[tokio::test]
#[ignore = "requires existing TEMPORAL_ADDRESS and fake provider only"]
async fn workflow_finishes_twelve_tool_rounds_with_twenty_calls_in_the_first() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (engine, model, tool, storage, id, _) =
            fixture_engine("tool-long", FixtureMode::Long, false).await;
        let session = engine.start_session(id, "fake".into()).await.unwrap();
        engine
            .run_until(async {
                assert_eq!(
                    session.send_message("go".into()).await.unwrap(),
                    TurnResult::Completed("done".into())
                );
                assert_eq!(tool.count.load(Ordering::SeqCst), 31);
                assert_eq!(model.requests.lock().unwrap().len(), 13);
                let stored = storage.read(session.id()).await.unwrap();
                assert_eq!(stored.turns[0].steps.len(), 12 + 31);
                stored
                    .generation_history()
                    .unwrap()
                    .validate_complete()
                    .unwrap();
                session.close().await.unwrap();
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}

#[test]
fn missing_workflow_policy_keeps_the_historical_defaults() {
    let input: SessionInput = serde_json::from_value(serde_json::json!({
        "session_id":"legacy", "idle_timeout_ms":1000
    }))
    .unwrap();
    assert_eq!(input.max_tool_rounds, 8);
    assert_eq!(input.tool_policy.max_calls_per_response, 16);
    assert_eq!(input.tool_policy.timeout_ms, 30_000);
}

#[tokio::test]
#[ignore = "requires existing TEMPORAL_ADDRESS and fake provider only"]
async fn workflow_rejects_unknown_tool_and_bad_arguments_without_invocation() {
    tokio::time::timeout(Duration::from_secs(45), async {
        for (label, mode) in [("tool-unknown", FixtureMode::Unknown), ("tool-args", FixtureMode::BadArgs)] {
            let (engine, model, tool, storage, id, _) = fixture_engine(label, mode, false).await;
            let session = engine.start_session(id, "fake".into()).await.unwrap();
            engine.run_until(async {
                assert_eq!(session.send_message("go".into()).await.unwrap(), TurnResult::Completed("done".into()));
                assert_eq!(tool.count.load(Ordering::SeqCst), 0);
                let stored = storage.read(session.id()).await.unwrap();
                assert!(matches!(&stored.turns[0].steps[1].message, ConversationMessage::Tool { is_error: true, content, .. } if content == &vec![ContentBlock::text("Tool execution failed")]));
                assert_eq!(model.requests.lock().unwrap().len(), 2);
                session.close().await.unwrap();
            }).await.unwrap();
        }
    }).await.unwrap();
}

#[tokio::test]
#[ignore = "requires existing TEMPORAL_ADDRESS and fake provider only"]
async fn workflow_replays_completed_tool_on_fresh_worker_before_next_turn() {
    use temporalio_sdk::{Runtime, Worker, WorkerOptions};
    tokio::time::timeout(Duration::from_secs(90), async {
        let server = test_support::TestServer::connect("tool-replay").await;
        let model = Arc::new(FixtureModel::new(FixtureMode::Replay));
        let tool = Arc::new(CountPing {
            count: AtomicUsize::new(0),
            hang: false,
        });
        let storage = Arc::new(rusty_bot_session::MemorySessionStorage::default());
        let options = EngineOptions {
            address: std::env::var("TEMPORAL_ADDRESS").unwrap(),
            namespace: std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()),
            task_queue: server.task_queue.clone(),
            idle_timeout: Duration::from_secs(120),
        };
        let engine = Engine::connect(options, model.clone(), storage.clone())
            .await
            .unwrap()
            .with_tools(vec![tool.clone()])
            .unwrap();
        let session = engine
            .start_session(server.workflow_id, "fake".into())
            .await
            .unwrap();
        let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
        let model_worker = Worker::new(
            &runtime,
            server.client.clone(),
            WorkerOptions::new(server.task_queue.clone())
                .register_activities(LlmActivities::with_storage(model.clone(), storage.clone()))
                .register_activities(SessionActivities::new(storage.clone()))
                .register_activities(ToolActivities {
                    resolver: None,
                    storage: storage.clone(),
                    registry: Arc::new(tools::Registry::new(vec![tool.clone()]).unwrap()),
                })
                .build(),
        )
        .unwrap();
        let make_workflow_worker = || {
            Worker::new(
                &runtime,
                server.client.clone(),
                WorkerOptions::new(server.task_queue.clone())
                    .register_workflow::<ChatSessionWorkflow>()
                    .unwrap()
                    .build(),
            )
            .unwrap()
        };
        let stop_model = tokio::sync::Semaphore::new(0);
        let (model_result, ()) =
            tokio::join!(
                model_worker.run_until(async {
                    let _permit = stop_model.acquire().await.unwrap();
                }),
                async {
                    let request = session.send_request("first".into(), "go".into());
                    tokio::pin!(request);
                    make_workflow_worker().run_until(async {
                tokio::select! {
                    result = &mut request => panic!("model should be paused: {result:?}"),
                    _ = model.paused.acquire() => {},
                }
                assert_eq!(tool.count.load(Ordering::SeqCst), 1);
                assert_eq!(storage.read(session.id()).await.unwrap().turns[0].steps.len(), 2);
            }).await.unwrap();
                    // The workflow worker is gone, while the separately hosted model Activity
                    // remains paused. A fresh workflow worker must replay the completed tool.
                    make_workflow_worker()
                        .run_until(async {
                            let resumed = session.send_request("first".into(), "go".into());
                            tokio::pin!(resumed);
                            // A query proves the fresh worker has restored the execution before release.
                            use temporalio_client::WorkflowQueryOptions;
                            let handle = server
                                .client
                                .get_workflow_handle::<chat_session_workflow::Run>(
                                    session.workflow_id().to_owned(),
                                );
                            let live = handle
                                .query(
                                    ChatSessionWorkflow::snapshot,
                                    (),
                                    WorkflowQueryOptions::default(),
                                )
                                .await
                                .unwrap();
                            assert!(live.generating);
                            assert_eq!(tool.count.load(Ordering::SeqCst), 1);
                            model.release.add_permits(1);
                            assert_eq!(
                                request.await.unwrap(),
                                TurnResult::Completed("done".into())
                            );
                            assert_eq!(
                                resumed.await.unwrap(),
                                TurnResult::Completed("done".into())
                            );
                            assert_eq!(tool.count.load(Ordering::SeqCst), 1);
                            assert_eq!(
                                session.send_message("next".into()).await.unwrap(),
                                TurnResult::Completed("done".into())
                            );
                            let last = model.requests.lock().unwrap().last().unwrap().clone();
                            assert_eq!(last.history.entries.len(), 5);
                            assert_eq!(
                                last.history.entries[0].message,
                                ConversationMessage::user("go")
                            );
                            assert!(matches!(
                                last.history.entries[1].message,
                                ConversationMessage::Assistant { .. }
                            ));
                            assert!(matches!(
                                last.history.entries[2].message,
                                ConversationMessage::Tool { .. }
                            ));
                            assert_eq!(
                                last.history.entries[3].message,
                                ConversationMessage::assistant("done")
                            );
                            assert_eq!(
                                last.history.entries[4].message,
                                ConversationMessage::user("next")
                            );
                            session.close().await.unwrap();
                        })
                        .await
                        .unwrap();
                    stop_model.add_permits(1);
                }
            );
        model_result.unwrap();
    })
    .await
    .unwrap();
}
