use super::*;
use rusty_bot_session::DurableChange;
use rusty_bot_workspace::{OutputChunk, OutputStream};

#[derive(Default)]
struct PreviewStore {
    inner: MemorySessionStorage,
    previews: AtomicUsize,
    blocked: Notify,
}

#[async_trait::async_trait]
impl SessionStorage for PreviewStore {
    async fn create(&self, session: StoredSession) -> StorageResult<StoredSession> {
        self.inner.create(session).await
    }

    async fn read(&self, id: &str) -> StorageResult<StoredSession> {
        self.inner.read(id).await
    }

    async fn change(&self, id: &str, change: SessionChange) -> StorageResult<StoredSession> {
        if matches!(
            change,
            SessionChange::Runtime {
                op: DurableChange::Preview { .. },
                ..
            }
        ) && self.previews.fetch_add(1, Ordering::SeqCst) == 1
        {
            self.blocked.notify_one();
            return std::future::pending().await;
        }
        self.inner.change(id, change).await
    }
}

#[derive(Default)]
struct PreviewTool(Notify);

#[async_trait::async_trait]
impl Tool for PreviewTool {
    fn spec(&self) -> rusty_bot_durable_tool::ToolSpec {
        PingTool.spec()
    }

    async fn execute(&self, _: Value, ctx: &ToolContext) -> Result<ToolOutput, ToolError> {
        let emit = |bytes: &[u8]| {
            ctx.progress
                .as_ref()
                .expect("explicit policy enabled progress")(OutputChunk {
                stream: OutputStream::Stderr,
                bytes: bytes.to_vec(),
            });
        };
        emit(b"phase one: private string");
        self.0.notified().await;
        emit(b"phase two: private string");
        ctx.cancellation.cancelled().await;
        Ok(ToolOutput {
            content: vec![ContentBlock::text("ack call-1")],
            details: Some(json!({"observed": "call-1"})),
            is_error: false,
        })
    }
}

struct UnrelatedPolicy;
#[async_trait::async_trait]
impl AgentMiddleware for UnrelatedPolicy {}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; scripted tool and provider, fault injected only in preview writes"]
async fn safe_previews_work_with_middleware_and_cannot_delay_receipt() {
    tokio::time::timeout(Duration::from_secs(25), async {
        let (server, options) = fixture("safe-progress").await;
        let storage = Arc::new(PreviewStore::default());
        let tool = Arc::new(PreviewTool::default());
        let model = Arc::new(StopProvider::new(1));
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let capture = observed.clone();
        let middleware = Reliability::new(RunLimits::default())
            .with_middleware(
                MiddlewareId::new("verification", "1", "fixture", 1),
                Arc::new(UnrelatedPolicy),
            )
            .unwrap();
        let engine = Engine::connect(options, model.clone(), storage.clone())
            .await
            .unwrap()
            .with_tools(vec![tool.clone()])
            .unwrap()
            .with_agent_runtime(
                AgentRuntime::default()
                    .with_reliability(middleware)
                    .unwrap(),
            )
            .unwrap()
            .with_admission_limits(AdmissionLimits::default())
            .unwrap()
            .with_tool_progress(Arc::new(move |chunk| {
                capture.lock().unwrap().push(chunk.bytes)
            }))
            .with_tool_progress_policy(ToolProgressPolicy::sanitized(|tool, stream, bytes| {
                if tool != "ping" || stream != OutputStream::Stderr {
                    return None;
                }
                let label = match bytes {
                    b"phase one: private string" => "started",
                    b"phase two: private string" => "working",
                    _ => return None,
                };
                Some(format!("\x1b{label}"))
            }));
        let session = engine
            .start_session(server.workflow_id, "fake".into())
            .await
            .unwrap();
        engine
            .run_until(async {
                while storage
                    .read(session.id())
                    .await
                    .unwrap()
                    .owner_run
                    .is_none()
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                let inspect = async {
                    loop {
                        let SessionEvents::Page(page) = session.events(None, 64).await.unwrap()
                        else {
                            panic!("unexpected journal gap");
                        };
                        if let Some(preview) =
                            page.events.iter().find_map(|event| match &event.kind {
                                SessionEventKind::ToolProgress { preview, .. } => Some(preview),
                                _ => None,
                            })
                        {
                            assert_eq!(preview.text, "started");
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    tokio::time::sleep(crate::tool_progress::PROGRESS_INTERVAL).await;
                    tool.0.notify_one();
                    storage.blocked.notified().await;
                    assert_eq!(
                        *observed.lock().unwrap(),
                        [b"started".to_vec(), b"working".to_vec()]
                    );
                    assert_eq!(
                        session.cancel_turn("order").await.unwrap(),
                        CancelTurnResult::Requested(TurnStopReason::Cancelled)
                    );
                };
                let (result, ()) = tokio::join!(
                    session.send_request("order".into(), "tools".into()),
                    inspect
                );
                assert_eq!(
                    result.unwrap(),
                    TurnResult::Stopped(TurnStop {
                        reason: TurnStopReason::Cancelled,
                        uncertain_tool: None
                    })
                );
                let stored = storage.read(session.id()).await.unwrap();
                assert_first_tool_result(&stored.turns[0]);
                assert_eq!(model.requests.load(Ordering::SeqCst), 1);
                assert!(
                    !serde_json::to_string(&stored)
                        .unwrap()
                        .contains("private string")
                );
                session.close().await.unwrap();
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}
