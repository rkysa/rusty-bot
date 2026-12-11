use super::*;
use rusty_bot_providers::{DiscoveryRequest, ModelPage, ToolSpec};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
struct Fixture(AtomicUsize);
#[async_trait::async_trait]
impl Provider for Fixture {
    fn output_format(&self) -> &rusty_bot_providers::OutputFormat {
        static FORMAT: std::sync::LazyLock<rusty_bot_providers::OutputFormat> =
            std::sync::LazyLock::new(|| rusty_bot_providers::OutputFormat::JsonSchema {
                name: "answer".into(),
                strict: true,
                schema: json!({"type":"object","properties":{"answer":{"type":"integer"}},"required":["answer"],"additionalProperties":false}),
            });
        &FORMAT
    }
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(12))
    }
    fn build_request(&self, _: &GenerationRequest) -> Result<Value, ModelError> {
        Err(ModelError::unsupported("fixture"))
    }
    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        unreachable!()
    }
    async fn stream(
        &self,
        r: &GenerationRequest,
        tx: tokio::sync::mpsc::Sender<MessageStreamEvent>,
        _: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        use MessageStreamPayload as P;
        let attempt = self.0.fetch_add(1, Ordering::SeqCst);
        assert!(r.history.entries.iter().any(|e|matches!(&e.message,ConversationMessage::System{content} if content.contains(&ContentBlock::text("extra context")))));
        if attempt == 0 {
            for (i, event) in [
                P::Start,
                P::BlockStart {
                    index: 0,
                    block: BlockStart::Text,
                },
                P::BlockDelta {
                    index: 0,
                    delta: "abandoned output".into(),
                },
            ]
            .into_iter()
            .enumerate()
            {
                test_support::send_event(&tx, &r.message_id, i as u64 + 1, event).await;
            }
            return Err(ModelError::new(
                ModelErrorKind::Network,
                "socket disconnected",
                true,
            ));
        }
        assert!(
            !r.history
                .entries
                .iter()
                .any(|e| rusty_bot_session::visible_text(&e.message).contains("abandoned output"))
        );
        let call = |id: &str, name: &str, arguments: Value| ContentBlock::ToolCall {
            call: ToolInvocation {
                id: id.into(),
                name: name.into(),
                arguments,
            },
        };
        let msg = match attempt {
            1 => {
                assert!(!r.tools.iter().any(|s| s.name == "sample"));
                ConversationMessage::Assistant {
                    content: vec![
                        call("catalog", "discover_tools", json!({"query":"sample"})),
                        call("guess", "sample", json!({"value":"not yet advertised"})),
                    ],
                }
            }
            2 => {
                assert!(r.tools.iter().any(|s| s.name == "sample"));
                assert!(
                    rusty_bot_session::visible_text(&r.history.entries.last().unwrap().message)
                        .contains("not advertised")
                );
                ConversationMessage::Assistant {
                    content: vec![
                        call("first", "sample", json!({"value":"z".repeat(2_200_000)})),
                        call("second", "sample", json!({"value":"small"})),
                        call("blocked", "sample", json!({"value":"block"})),
                        call("unauthorized", "sample", json!({"value":"never execute"})),
                        call("invalid", "sample", json!({})),
                    ],
                }
            }
            3 => {
                let results = r
                    .history
                    .entries
                    .iter()
                    .filter_map(|e| match &e.message {
                        ConversationMessage::Tool { call_id, .. } => Some(call_id.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    results,
                    [
                        "catalog",
                        "guess",
                        "first",
                        "second",
                        "blocked",
                        "unauthorized",
                        "invalid"
                    ]
                );
                let seen = |s: &str| {
                    r.history
                        .entries
                        .iter()
                        .any(|e| rusty_bot_session::visible_text(&e.message).contains(s))
                };
                assert!(
                    seen("transformed first")
                        && seen("Tool preflight denied")
                        && seen("Tool authorization denied")
                );
                assert!(
                    rusty_bot_session::visible_text(&r.history.entries.last().unwrap().message)
                        .contains("missing required field(s): value")
                );
                ConversationMessage::assistant("{\"answer\":42}")
            }
            _ => panic!("unexpected model request"),
        };
        let mut response = HistoryEntry::completed(&r.message_id, msg);
        response.generation = Some(GenerationMetadata {
            finish_reason: Some(if attempt == 3 {
                FinishReason::Stop
            } else {
                FinishReason::ToolCalls
            }),
            ..Default::default()
        });
        test_support::send_event(&tx, &r.message_id, 1, P::Start).await;
        let mut seq = 2;
        for (i, b) in response.message.content().iter().enumerate() {
            test_support::send_event(
                &tx,
                &r.message_id,
                seq,
                P::BlockStart {
                    index: i,
                    block: BlockStart::Complete { block: b.clone() },
                },
            )
            .await;
            test_support::send_event(&tx, &r.message_id, seq + 1, P::BlockEnd { index: i }).await;
            seq += 2;
        }
        test_support::send_event(
            &tx,
            &r.message_id,
            seq,
            P::Completed {
                response: Box::new(response.clone()),
            },
        )
        .await;
        Ok(response)
    }
}
struct Sample(tokio::sync::Barrier, AtomicUsize, tokio::sync::Notify);
#[async_trait::async_trait]
impl Tool for Sample {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "sample".into(),
            description: "independent sample read".into(),
            parameters: json!({"type":"object","properties":{"value":{"type":"string"}},"required":["value"]}),
        }
    }
    fn output_schema(&self) -> Option<Value> {
        Some(json!({"type":"integer"}))
    }
    async fn execute(&self, _: Value, c: &ToolContext) -> Result<ToolOutput, ToolError> {
        self.1.fetch_add(1, Ordering::SeqCst);
        self.0.wait().await;
        if c.call_id == "first" {
            c.progress.as_ref().unwrap()(rusty_bot_workspace::OutputChunk {
                bytes: b"working".to_vec(),
                stream: rusty_bot_workspace::OutputStream::Stdout,
            });
            self.2.notified().await;
        }
        Ok(ToolOutput {
            content: vec![ContentBlock::text("result")],
            details: Some(json!(42)),
            is_error: false,
        })
    }
}
struct Permissions;
#[async_trait::async_trait]
impl ToolAuthorizer for Permissions {
    fn revision(&self) -> &str {
        "permissions-v1"
    }
    async fn authorize(
        &self,
        r: &ToolAuthorizationRequest<'_>,
        _: CancellationToken,
    ) -> Result<ToolPermission, ToolAuthorizationError> {
        assert_ne!(r.call.id, "blocked");
        Ok(if r.call.id == "unauthorized" {
            ToolPermission::Deny
        } else {
            ToolPermission::Allow
        })
    }
}
#[derive(Default)]
struct Observer(std::sync::Mutex<BTreeSet<(String, String)>>);
#[async_trait::async_trait]
impl SessionObserver for Observer {
    async fn observe(&self, s: &str, e: &SessionEvent) -> EngineResult<()> {
        self.0
            .lock()
            .unwrap()
            .insert((s.into(), e.cursor.as_str().into()));
        Ok(())
    }
}
struct Hooks(AtomicUsize);
#[async_trait::async_trait]
impl RuntimeHooks for Hooks {
    fn revision(&self) -> &str {
        "fixture-v1"
    }
    async fn preflight(&self, c: &ToolInvocation) -> Result<ToolPermission, HookError> {
        Ok(if c.id == "blocked" {
            ToolPermission::Deny
        } else {
            ToolPermission::Allow
        })
    }
    async fn tool_result(
        &self,
        c: &ToolInvocation,
        mut o: ToolOutput,
    ) -> Result<ToolOutput, HookError> {
        if c.id == "first" {
            o.content = vec![ContentBlock::text("transformed first")];
        }
        Ok(o)
    }
    async fn model_context(&self, _: &StoredTurn) -> Result<Option<String>, HookError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(Some("extra context".into()))
    }
}
#[tokio::test]
#[ignore = "uses explicitly supplied TEMPORAL_ADDRESS, in-memory storage and deterministic fixture model"]
async fn reference_runtime_overlaps_calls_recovers_stream_and_replays() {
    tokio::time::timeout(Duration::from_secs(80), async {
        let server = test_support::TestServer::connect("parity-runtime").await;
        let store = Arc::new(rusty_bot_session::MemorySessionStorage::default());
        let model = Arc::new(Fixture(AtomicUsize::new(0)));
        let sample = Arc::new(Sample(
            tokio::sync::Barrier::new(2),
            AtomicUsize::new(0),
            tokio::sync::Notify::new(),
        ));
        let hooks = Arc::new(Hooks(AtomicUsize::new(0)));
        let e = Engine::connect(
            EngineOptions {
                address: std::env::var("TEMPORAL_ADDRESS").unwrap(),
                namespace: "default".into(),
                task_queue: server.task_queue,
                idle_timeout: Duration::from_secs(50),
            },
            model.clone(),
            store.clone(),
        )
        .await
        .unwrap()
        .with_tools(vec![sample.clone()])
        .unwrap()
        .with_tool_authorizer(Arc::new(Permissions))
        .unwrap()
        .with_agent_runtime(
            AgentRuntime::default()
                .parallel_tools(3, ["sample"])
                .unwrap()
                .defer_tools(["sample"])
                .with_hooks(hooks.clone())
                .unwrap(),
        )
        .unwrap();
        let s = e
            .start_session(server.workflow_id, "fixture".into())
            .await
            .unwrap();
        e.run_until(async {
            let text = "a".repeat(2_200_000);
            let (result, ()) = tokio::join!(s.send_request("id".into(), text.clone()), async {
                loop {
                    let snapshot = s.snapshot_with_cursor().await.unwrap();
                    if snapshot.running_tools.iter().any(|t| {
                        t.tool.call_id.as_deref() == Some("first")
                            && t.preview.as_ref().is_some_and(|p| p.text == "working")
                    }) {
                        sample.2.notify_one();
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            });
            assert_eq!(
                result.unwrap(),
                TurnResult::Completed("{\"answer\":42}".into())
            );
            #[derive(serde::Deserialize)]
            struct Answer {
                answer: u32,
            }
            let TypedTurnResult::Completed(parsed) = s
                .send_typed_request::<Answer>("id".into(), text.clone())
                .await
                .unwrap()
            else {
                panic!("expected typed completion")
            };
            assert_eq!(parsed.value.answer, 42);
            assert_eq!(parsed.entry.id, "turn:1:assistant");
            assert!(
                s.send_typed_request::<Vec<String>>("id".into(), text)
                    .await
                    .is_err()
            );
            s.close().await.unwrap();
        })
        .await
        .unwrap();
        let stored = store.read(s.id()).await.unwrap();
        assert_eq!(stored.discovered_tools.get("sample"), Some(&1));
        let t = &stored.turns[0];
        assert_eq!(t.durable.interrupted.len(), 1);
        assert_eq!(
            t.durable.interrupted[0].message,
            ConversationMessage::assistant("abandoned output")
        );
        assert!(t.durable.running.is_empty());
        assert!(t.durable.receipts.is_empty());
        assert_eq!(sample.1.load(Ordering::SeqCst), 2);
        assert_eq!(hooks.0.load(Ordering::SeqCst), 3);
        assert_eq!(model.0.load(Ordering::SeqCst), 4);
        stored
            .generation_history()
            .unwrap()
            .validate_complete()
            .unwrap();
        let events = serde_json::to_string(&s.events(None, 64).await.unwrap()).unwrap();
        assert!(events.contains("tool_progress"));
        use temporalio_client::{
            WorkflowExecutionInfo, WorkflowFetchHistoryOptions, WorkflowHandle,
        };
        use temporalio_common::protos::temporal::api::history::v1::History;
        let handle = WorkflowHandle::<_, ChatSessionWorkflow>::new(
            server.client,
            WorkflowExecutionInfo::builder()
                .namespace("default")
                .workflow_id(s.workflow_id())
                .run_id(s.run_id())
                .build(),
        );
        let history = History {
            events: handle
                .fetch_history(WorkflowFetchHistoryOptions::default())
                .into_events()
                .await
                .unwrap(),
        };
        let bytes = serde_json::to_vec(&history).unwrap();
        assert!(bytes.len() < 200_000, "{}", bytes.len());
        replay_session_history(&bytes).await.unwrap();
        assert_eq!(hooks.0.load(Ordering::SeqCst), 3);
        let observer = Observer::default();
        s.observe_page(None, 64, &observer).await.unwrap();
        let count = observer.0.lock().unwrap().len();
        s.observe_page(None, 64, &observer).await.unwrap();
        assert!(count > 8);
        assert_eq!(observer.0.lock().unwrap().len(), count);
    })
    .await
    .unwrap();
}
