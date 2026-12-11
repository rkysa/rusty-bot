use super::*;
use rusty_bot_providers::{DiscoveryRequest, ModelPage};
use rusty_bot_session::{MemorySessionStorage, StorageError, StorageResult};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use temporalio_client::{WorkflowExecutionInfo, WorkflowFetchHistoryOptions, WorkflowHandle};
use temporalio_common::protos::temporal::api::history::v1::history_event::Attributes;
use tokio::sync::{Notify, Semaphore};

mod safe_progress;

struct StopProvider {
    requests: AtomicUsize,
    interrupted: CancellationToken,
    tool_calls: usize,
}

impl StopProvider {
    fn new(tool_calls: usize) -> Self {
        Self {
            requests: AtomicUsize::new(0),
            interrupted: CancellationToken::new(),
            tool_calls,
        }
    }
}

#[async_trait::async_trait]
impl Provider for StopProvider {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(15))
    }
    fn build_request(&self, request: &GenerationRequest) -> Result<Value, ModelError> {
        Ok(json!({"history": request.history, "tools": request.tools}))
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
        use MessageStreamPayload as P;
        self.requests.fetch_add(1, Ordering::SeqCst);
        let last = request.history.entries.last().unwrap();
        let id = &request.message_id;
        if matches!(last.message, ConversationMessage::Tool { .. }) {
            panic!("a stopped tool round must not start another model call");
        }
        let text = rusty_bot_session::visible_text(&last.message);
        if text == "stream" {
            // Ensure the provider's in-flight future is released with its token
            // cancelled rather than being left detached after a stop.
            let _watch = CancelWatch(cancel.clone(), self.interrupted.clone());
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
                    delta: "unfinished".into(),
                },
            )
            .await;
            cancel.cancelled().await;
            return Err(ModelError::cancelled());
        }
        if text == "tools" {
            let blocks: Vec<_> = (1..=self.tool_calls)
                .map(|index| ContentBlock::ToolCall {
                    call: ToolInvocation {
                        id: format!("call-{index}"),
                        name: "ping".into(),
                        arguments: json!({}),
                    },
                })
                .collect();
            let response =
                HistoryEntry::completed(id, ConversationMessage::Assistant { content: blocks });
            test_support::send_event(&events, id, 1, P::Start).await;
            for (index, block) in response.message.content().iter().enumerate() {
                let sequence = index as u64 * 2 + 2;
                test_support::send_event(
                    &events,
                    id,
                    sequence,
                    P::BlockStart {
                        index,
                        block: BlockStart::Complete {
                            block: block.clone(),
                        },
                    },
                )
                .await;
                test_support::send_event(&events, id, sequence + 1, P::BlockEnd { index }).await;
            }
            test_support::send_event(
                &events,
                id,
                self.tool_calls as u64 * 2 + 2,
                P::Completed {
                    response: Box::new(response.clone()),
                },
            )
            .await;
            return Ok(response);
        }
        assert_eq!(text, "next");
        assert_eq!(
            request.history.entries.len(),
            1,
            "stopped turns must not enter model context"
        );
        let response = HistoryEntry::completed(id, ConversationMessage::assistant("ready"));
        test_support::emit_text(&events, id, &response, &["ready"]).await;
        Ok(response)
    }
}

struct CancelWatch(CancellationToken, CancellationToken);
impl Drop for CancelWatch {
    fn drop(&mut self) {
        if self.0.is_cancelled() {
            self.1.cancel();
        }
    }
}

struct TestTool {
    pause_call: &'static str,
    acknowledge: bool,
    started: Semaphore,
    effects: AtomicUsize,
    observed_cancel: CancellationToken,
}
impl TestTool {
    fn new(pause_call: &'static str, acknowledge: bool) -> Self {
        Self {
            pause_call,
            acknowledge,
            started: Semaphore::new(0),
            effects: AtomicUsize::new(0),
            observed_cancel: CancellationToken::new(),
        }
    }
}
#[async_trait::async_trait]
impl Tool for TestTool {
    fn spec(&self) -> rusty_bot_providers::ToolSpec {
        PingTool.spec()
    }
    async fn execute(&self, _: Value, ctx: &ToolContext) -> Result<ToolOutput, ToolError> {
        self.effects.fetch_add(1, Ordering::SeqCst);
        if ctx.call_id == self.pause_call {
            self.started.add_permits(1);
            ctx.cancellation.cancelled().await;
            self.observed_cancel.cancel();
            if !self.acknowledge {
                // Simulate a remote effect that was dispatched but may have lost
                // its response. Non-acknowledgement must not be rendered as failure.
                return std::future::pending().await;
            }
        }
        Ok(ToolOutput {
            content: vec![ContentBlock::text(format!("ack {}", ctx.call_id))],
            details: Some(json!({"observed": ctx.call_id})),
            is_error: false,
        })
    }
}

async fn fixture(label: &str) -> (test_support::TestServer, EngineOptions) {
    let server = test_support::TestServer::connect(label).await;
    let options = EngineOptions {
        address: std::env::var("TEMPORAL_ADDRESS").unwrap(),
        namespace: std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()),
        task_queue: server.task_queue.clone(),
        idle_timeout: Duration::from_secs(60),
    };
    (server, options)
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; tests cancellation with out-of-order durable receipts"]
async fn reference_parallel_stop_preserves_confirmed_siblings_on_restart() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (server, options) = fixture("parallel-stop").await;
        let store = Arc::new(MemorySessionStorage::default());
        let model = Arc::new(StopProvider::new(3));
        let tool = Arc::new(TestTool::new("call-1", false));
        let build = || async {
            Engine::connect(options.clone(), model.clone(), store.clone())
                .await
                .unwrap()
                .with_tools(vec![tool.clone()])
                .unwrap()
                .with_agent_runtime(AgentRuntime::default().parallel_tools(3, ["ping"]).unwrap())
                .unwrap()
        };
        let engine = build().await;
        let session = engine
            .start_session(server.workflow_id, "fixture".into())
            .await
            .unwrap();
        let stop = TurnResult::Stopped(TurnStop {
            reason: TurnStopReason::Cancelled,
            uncertain_tool: Some(UncertainTool {
                call_id: "call-1".into(),
                name: "ping".into(),
            }),
        });
        engine
            .run_until(async {
                let request = session.send_request("r".into(), "tools".into());
                let cancel = async {
                    tool.started.acquire().await.unwrap().forget();
                    loop {
                        let latest = store.read_latest(session.id()).await.unwrap().turn.unwrap();
                        if latest.receipt(2).is_some() && latest.receipt(3).is_some() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    assert_eq!(
                        session.cancel_turn("r").await.unwrap(),
                        CancelTurnResult::Requested(TurnStopReason::Cancelled)
                    );
                };
                let (result, ()) = tokio::join!(request, cancel);
                assert_eq!(result.unwrap(), stop);
            })
            .await
            .unwrap();
        let fresh = build().await;
        fresh
            .run_until(async {
                let s = fresh.resume_session(session.id()).await.unwrap();
                assert_eq!(
                    s.send_request("r".into(), "tools".into()).await.unwrap(),
                    stop
                );
                let stored = store.read(s.id()).await.unwrap();
                assert_eq!(
                    s.uncertain_tools("r").await.unwrap().unwrap(),
                    [UncertainTool {
                        call_id: "call-1".into(),
                        name: "ping".into()
                    }]
                );
                assert!(stored.generation_history().unwrap().entries.is_empty());
                assert_eq!(
                    stored.turns[0]
                        .unacknowledged_tools()
                        .map(|c| c.id.as_str())
                        .collect::<Vec<_>>(),
                    ["call-1"]
                );
                let raw = s.history().await.unwrap();
                assert_eq!(
                    raw.entries
                        .iter()
                        .filter_map(|e| match &e.message {
                            ConversationMessage::Tool { call_id, .. } => Some(call_id.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>(),
                    ["call-2", "call-3"]
                );
                assert_eq!(
                    s.history_page(Default::default()).await.unwrap().entries,
                    raw.entries
                );
                assert_eq!(tool.effects.load(Ordering::SeqCst), 3);
                assert_eq!(model.requests.load(Ordering::SeqCst), 1);
                assert_next_turn(&s).await;
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}

async fn wait_for_draft(session: &Session) {
    loop {
        let snapshot = session.snapshot().await.unwrap();
        if snapshot.generating
            && snapshot.messages.last().is_some_and(|message| {
                message.message == ChatMessage::Assistant("unfinished".into())
            })
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn assert_next_turn(session: &Session) {
    assert_eq!(
        session.execution_status().await.unwrap(),
        ExecutionStatus::Running
    );
    assert_eq!(
        session
            .send_request("next-id".into(), "next".into())
            .await
            .unwrap(),
        TurnResult::Completed("ready".into())
    );
    assert_eq!(session.close().await.unwrap().messages.len(), 4);
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; uses fake model and memory storage only"]
async fn cancel_generation_preserves_draft_and_dedup_without_closing_session() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (server, options) = fixture("cancel-generation").await;
        let storage = Arc::new(MemorySessionStorage::default());
        let provider = Arc::new(StopProvider::new(0));
        let engine = Engine::connect(options, provider.clone(), storage.clone())
            .await
            .unwrap()
            .with_context_policy(ContextPolicy::BudgetOnly {
                budget: ContextBudget::new(2_048),
            })
            .unwrap();
        let session = engine
            .start_session(server.workflow_id, "fake".into())
            .await
            .unwrap();
        engine
            .run_until(async {
                assert_eq!(
                    session.cancel_turn("stream-id").await.unwrap(),
                    CancelTurnResult::NotActive
                );
                let request = session.send_request("stream-id".into(), "stream".into());
                let stopping = async {
                    wait_for_draft(&session).await;
                    assert_eq!(
                        session.cancel_turn("other").await.unwrap(),
                        CancelTurnResult::NotActive
                    );
                    assert_eq!(
                        session.cancel_turn("stream-id").await.unwrap(),
                        CancelTurnResult::Requested(TurnStopReason::Cancelled)
                    );
                };
                let (result, ()) = tokio::join!(request, stopping);
                let stop = TurnStop {
                    reason: TurnStopReason::Cancelled,
                    uncertain_tool: None,
                };
                assert_eq!(result.unwrap(), TurnResult::Stopped(stop.clone()));
                assert!(provider.interrupted.is_cancelled());
                let history = session.history().await.unwrap();
                assert_eq!(history.entries[1].status, MessageStatus::Failed);
                assert_eq!(
                    rusty_bot_session::visible_text(&history.entries[1].message),
                    "unfinished"
                );
                assert_eq!(
                    storage.read(session.id()).await.unwrap().turns[0].stop,
                    Some(stop.clone())
                );
                assert_eq!(
                    session
                        .send_request_with_options(
                            "stream-id".into(),
                            "stream".into(),
                            TurnOptions {
                                timeout: Some(Duration::from_millis(1))
                            }
                        )
                        .await
                        .unwrap(),
                    TurnResult::Stopped(stop)
                );
                assert!(
                    session
                        .send_request("stream-id".into(), "different".into())
                        .await
                        .is_err()
                );
                assert_eq!(
                    session.cancel_turn("stream-id").await.unwrap(),
                    CancelTurnResult::NotActive
                );
                assert_eq!(provider.requests.load(Ordering::SeqCst), 1);
                assert_next_turn(&session).await;
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; uses fake model, tool and memory storage only"]
async fn cancel_tool_keeps_acknowledged_output_and_skips_later_calls() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (server, options) = fixture("cancel-known-tool").await;
        let storage = Arc::new(MemorySessionStorage::default());
        let provider = Arc::new(StopProvider::new(2));
        let tool = Arc::new(TestTool::new("call-1", true));
        let engine = Engine::connect(options, provider.clone(), storage.clone())
            .await
            .unwrap()
            .with_tools(vec![tool.clone()])
            .unwrap();
        let session = engine
            .start_session(server.workflow_id, "fake".into())
            .await
            .unwrap();
        engine
            .run_until(async {
                let request = session.send_request("tool-id".into(), "tools".into());
                let stopping = async {
                    tool.started.acquire().await.unwrap().forget();
                    assert_eq!(
                        session.cancel_turn("tool-id").await.unwrap(),
                        CancelTurnResult::Requested(TurnStopReason::Cancelled)
                    );
                };
                let (result, ()) = tokio::join!(request, stopping);
                assert_eq!(
                    result.unwrap(),
                    TurnResult::Stopped(TurnStop {
                        reason: TurnStopReason::Cancelled,
                        uncertain_tool: None
                    })
                );
                assert!(tool.observed_cancel.is_cancelled());
                assert_eq!(tool.effects.load(Ordering::SeqCst), 1);
                assert_eq!(provider.requests.load(Ordering::SeqCst), 1);
                let stored = storage.read(session.id()).await.unwrap();
                assert_first_tool_result(&stored.turns[0]);
                assert_next_turn(&session).await;
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}

fn assert_first_tool_result(turn: &rusty_bot_session::StoredTurn) {
    assert_eq!(turn.steps.len(), 2);
    assert!(matches!(
        &turn.steps[1].message,
        ConversationMessage::Tool { call_id, name, content, is_error: false }
            if call_id == "call-1" && name == "ping" && content == &vec![ContentBlock::text("ack call-1")]
    ));
    assert_eq!(
        turn.steps[1].metadata["tool_details"],
        json!({"observed":"call-1"})
    );
}

#[derive(Clone, Copy)]
enum FaultAt {
    BeginDraft,
    StopAcknowledgement,
}
struct BlockingStorage {
    inner: MemorySessionStorage,
    at: FaultAt,
    failure: Notify,
    released: AtomicBool,
}
impl BlockingStorage {
    fn new(at: FaultAt) -> Self {
        Self {
            inner: MemorySessionStorage::default(),
            at,
            failure: Notify::new(),
            released: AtomicBool::new(false),
        }
    }
}
#[async_trait::async_trait]
impl SessionStorage for BlockingStorage {
    async fn create(&self, session: StoredSession) -> StorageResult<StoredSession> {
        self.inner.create(session).await
    }
    async fn read(&self, id: &str) -> StorageResult<StoredSession> {
        self.inner.read(id).await
    }
    async fn change(&self, id: &str, change: SessionChange) -> StorageResult<StoredSession> {
        if !self.released.load(Ordering::SeqCst) {
            match (self.at, &change) {
                (FaultAt::BeginDraft, SessionChange::BeginDraft { .. }) => {}
                (
                    FaultAt::StopAcknowledgement,
                    SessionChange::FinishStopped { .. }
                    | SessionChange::FinishStoppedWithToolReceipt { .. },
                ) => {
                    self.inner.change(id, change).await?;
                }
                _ => return self.inner.change(id, change).await,
            }
            self.failure.notify_one();
            return Err(StorageError::Backend("controlled storage outage".into()));
        }
        self.inner.change(id, change).await
    }
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; uses fake tools and controlled lost storage acknowledgement"]
async fn cancelled_tool_with_unknown_outcome_survives_replay_and_lost_stop_ack() {
    tokio::time::timeout(Duration::from_secs(45), async {
        let (server, options) = fixture("cancel-uncertain-tool").await;
        let storage = Arc::new(BlockingStorage::new(FaultAt::StopAcknowledgement));
        let provider = Arc::new(StopProvider::new(3));
        let tool = Arc::new(TestTool::new("call-2", false));
        let engine = Engine::connect(options.clone(), provider.clone(), storage.clone())
            .await
            .unwrap()
            .with_tools(vec![tool.clone()])
            .unwrap();
        let session = engine
            .start_session(server.workflow_id, "fake".into())
            .await
            .unwrap();
        let stop = TurnStop {
            reason: TurnStopReason::Cancelled,
            uncertain_tool: Some(UncertainTool {
                call_id: "call-2".into(),
                name: "ping".into(),
            }),
        };
        let request = session.send_request("tool-id".into(), "tools".into());
        tokio::pin!(request);
        engine
            .run_until(async {
                let trigger = async {
                    tool.started.acquire().await.unwrap().forget();
                    assert_eq!(
                        session.cancel_turn("tool-id").await.unwrap(),
                        CancelTurnResult::Requested(TurnStopReason::Cancelled)
                    );
                    storage.failure.notified().await;
                    assert_eq!(
                        session.cancel_turn("tool-id").await.unwrap(),
                        CancelTurnResult::Requested(TurnStopReason::Cancelled)
                    );
                };
                tokio::select! {
                    result = &mut request => panic!("finish was not acknowledged: {result:?}"),
                    () = trigger => {}
                }
                let stored = storage.read(session.id()).await.unwrap();
                assert_first_tool_result(&stored.turns[0]);
                assert_eq!(stored.turns[0].stop, Some(stop.clone()));
                assert!(tool.observed_cancel.is_cancelled());
            })
            .await
            .unwrap();

        let fresh = Engine::connect(options, provider.clone(), storage.clone())
            .await
            .unwrap()
            .with_tools(vec![tool.clone()])
            .unwrap();
        fresh
            .run_until(async {
                storage.released.store(true, Ordering::SeqCst);
                assert_eq!(request.await.unwrap(), TurnResult::Stopped(stop.clone()));
                let resumed = fresh.resume_session(session.id()).await.unwrap();
                assert_eq!(resumed.run_id(), session.run_id());
                assert_eq!(
                    resumed
                        .send_request("tool-id".into(), "tools".into())
                        .await
                        .unwrap(),
                    TurnResult::Stopped(stop)
                );
                assert_eq!(tool.effects.load(Ordering::SeqCst), 2);
                assert_eq!(provider.requests.load(Ordering::SeqCst), 1);
                assert!(
                    storage
                        .read(session.id())
                        .await
                        .unwrap()
                        .generation_history()
                        .unwrap()
                        .entries
                        .is_empty()
                );
                assert_next_turn(&resumed).await;
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; uses fake model and controlled storage outage"]
async fn deadline_fires_without_worker_and_prevents_model_after_replay() {
    tokio::time::timeout(Duration::from_secs(40), async {
        let (server, options) = fixture("deadline-replay").await;
        let storage = Arc::new(BlockingStorage::new(FaultAt::BeginDraft));
        let provider = Arc::new(StopProvider::new(0));
        let engine = Engine::connect(options.clone(), provider.clone(), storage.clone()).await.unwrap();
        let session = engine.start_session(server.workflow_id, "fake".into()).await.unwrap();
        let request = session.send_request_with_options("deadline-id".into(), "stream".into(), TurnOptions {
            timeout: Some(Duration::from_secs(4)),
        });
        tokio::pin!(request);
        engine.run_until(async {
            tokio::select! {
                result = &mut request => panic!("expected pending draft storage: {result:?}"),
                () = storage.failure.notified() => {}
            }
            assert_eq!(provider.requests.load(Ordering::SeqCst), 0);
        }).await.unwrap();
        let handle = WorkflowHandle::<_, crate::chat_session_workflow::Run>::new(
            server.client,
            WorkflowExecutionInfo::builder().namespace(options.namespace.clone())
                .workflow_id(session.workflow_id().to_string()).run_id(session.run_id().to_string()).build(),
        );
        loop {
            let events = handle.fetch_history(WorkflowFetchHistoryOptions::default()).into_events().await.unwrap();
            let deadline_timer_started = events.iter().any(|event| matches!(&event.attributes,
                Some(Attributes::TimerStartedEventAttributes(attrs))
                    if attrs.start_to_fire_timeout.as_ref().is_some_and(|timeout| timeout.seconds == 4)));
            let deadline_timer_fired = events.iter().any(|event| matches!(&event.attributes,
                Some(Attributes::TimerFiredEventAttributes(attrs)) if events.iter().any(|start|
                    start.event_id == attrs.started_event_id && matches!(&start.attributes,
                        Some(Attributes::TimerStartedEventAttributes(timer)) if timer.start_to_fire_timeout.as_ref().is_some_and(|timeout| timeout.seconds == 4)))));
            assert!(deadline_timer_started);
            if deadline_timer_fired { break; }
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
        let fresh = Engine::connect(options, provider.clone(), storage.clone()).await.unwrap();
        fresh.run_until(async {
            storage.released.store(true, Ordering::SeqCst);
            let stop = TurnStop { reason: TurnStopReason::DeadlineExceeded, uncertain_tool: None };
            assert_eq!(request.await.unwrap(), TurnResult::Stopped(stop.clone()));
            assert_eq!(session.send_request("deadline-id".into(), "stream".into()).await.unwrap(), TurnResult::Stopped(stop));
            assert_eq!(provider.requests.load(Ordering::SeqCst), 0);
            assert_next_turn(&session).await;
        }).await.unwrap();
    }).await.unwrap();
}

/// Commits the same terminal change repeatedly but withholds its reply until
/// released. A permanent receipt failure, unlike a rejected mutation, is repairable.
#[derive(Default)]
struct SettlementOutage {
    inner: MemorySessionStorage,
    read_down: AtomicBool,
    receipt_restored: AtomicBool,
    terminal_restored: AtomicBool,
    receipt_attempted: Notify,
    terminal_attempted: Notify,
    receipt: std::sync::Mutex<Option<Value>>,
}

#[async_trait::async_trait]
impl SessionStorage for SettlementOutage {
    async fn create(&self, session: StoredSession) -> StorageResult<StoredSession> {
        self.inner.create(session).await
    }
    async fn read(&self, id: &str) -> StorageResult<StoredSession> {
        use rusty_bot_session::StorageFailureKind::*;
        if self.read_down.load(Ordering::SeqCst) {
            return Err(StorageError::BackendFailure { kind: Transient, message: "not public" });
        }
        self.inner.read(id).await
    }
    async fn change(&self, id: &str, change: SessionChange) -> StorageResult<StoredSession> {
        use rusty_bot_session::{DurableChange as D, StorageFailureKind::*};
        match &change {
            SessionChange::Runtime { op: D::Receipt { .. }, .. } => {
                let serialized = serde_json::to_value(&change).unwrap();
                let mut receipt = self.receipt.lock().unwrap();
                assert_eq!(receipt.get_or_insert_with(|| serialized.clone()), &serialized);
                if !self.receipt_restored.load(Ordering::SeqCst) {
                    self.receipt_attempted.notify_one();
                    return Err(StorageError::BackendFailure { kind: Permanent, message: "not public" });
                }
            }
            SessionChange::Runtime { op: D::Stop { .. }, .. }
                if !self.terminal_restored.load(Ordering::SeqCst) => {
                self.inner.change(id, change).await?;
                self.terminal_attempted.notify_one();
                return Err(StorageError::BackendFailure { kind: UnknownCommit, message: "not public" });
            }
            _ => {}
        }
        self.inner.change(id, change).await
    }
}

async fn wait_for_issue(session: &Session, stage: SettlementStage, issue: StorageIssue) -> PendingSettlement {
    loop {
        if let Some(pending) = session.pending_settlements().await.unwrap().into_iter()
            .find(|pending| pending.stage == stage && pending.storage_issue == Some(issue)) {
            return pending;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; uses fake model, tool and storage outages only"]
async fn bounded_stop_waits_for_identical_receipt_and_unknown_terminal_ack() {
    tokio::time::timeout(Duration::from_secs(35), async {
        let (server, options) = fixture("bounded-settlement").await;
        let storage = Arc::new(SettlementOutage::default());
        let provider = Arc::new(StopProvider::new(1));
        let tool = Arc::new(TestTool::new("", true));
        let engine = Engine::connect(options, provider.clone(), storage.clone()).await.unwrap()
            .with_tools(vec![tool.clone()]).unwrap()
            .with_agent_runtime(AgentRuntime::default()).unwrap()
            .with_admission_limits(AdmissionLimits::default()).unwrap();
        let session = engine.start_session(server.workflow_id, "fake".into()).await.unwrap();
        engine.run_until(async {
            while storage.inner.read(session.id()).await.unwrap().owner_run.is_none() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let request = session.send_request("order".into(), "tools".into());
            tokio::pin!(request);
            let outage = async {
                storage.receipt_attempted.notified().await;
                assert_eq!(engine.request_reader().request_health(session.id(), "order").await.unwrap().unresolved_effects, 1);
                assert_eq!(session.request_status("order").await.unwrap(), RequestStatus::Active { turn_id: 1 });
                storage.read_down.store(true, Ordering::SeqCst);
                assert!(session.request_status("order").await.is_err());
                assert_eq!(session.cancel_turn("order").await.unwrap(), CancelTurnResult::Requested(TurnStopReason::Cancelled));
                let pending = wait_for_issue(&session, SettlementStage::SavingReceipt, StorageIssue::Permanent).await;
                assert_eq!((pending.turn_id, pending.attempt), (1, 1));
                // The old cancellation grace would have dropped this effect result.
                tokio::time::sleep(Duration::from_millis(1_200)).await;
                assert_eq!(storage.inner.read(session.id()).await.unwrap().turns[0].unacknowledged_tools().count(), 1);
                storage.read_down.store(false, Ordering::SeqCst);
                storage.receipt_restored.store(true, Ordering::SeqCst);
                storage.terminal_attempted.notified().await;
                wait_for_issue(&session, SettlementStage::CommittingTurn, StorageIssue::UnknownCommit).await;
                assert!(matches!(session.request_status("order").await.unwrap(), RequestStatus::Settled { uncertain_tools, .. } if uncertain_tools.is_empty()));
                storage.terminal_restored.store(true, Ordering::SeqCst);
            };
            tokio::select! {
                result = &mut request => panic!("request acknowledged before storage recovered: {result:?}"),
                () = outage => {}
            }
            let expected = TurnResult::Stopped(TurnStop { reason: TurnStopReason::Cancelled, uncertain_tool: None });
            assert_eq!(request.await.unwrap(), expected);
            assert!(session.pending_settlements().await.unwrap().is_empty());
            assert_eq!(session.send_request("order".into(), "tools".into()).await.unwrap(), expected);
            assert_first_tool_result(&storage.inner.read(session.id()).await.unwrap().turns[0]);
            assert_eq!(tool.effects.load(Ordering::SeqCst), 1);
            assert_eq!(provider.requests.load(Ordering::SeqCst), 1);
            assert_next_turn(&session).await;
        }).await.unwrap();
    }).await.unwrap();
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; runs split roles with fake providers and memory storage"]
async fn split_client_and_worker_enforce_the_logical_provider_binding() {
    tokio::time::timeout(Duration::from_secs(25), async {
        let (server, options) = fixture("split-roles").await;
        let storage = Arc::new(MemorySessionStorage::default());
        let original = Arc::new(StopProvider::new(0));
        let rotated = Arc::new(StopProvider::new(0));
        let wrong = Arc::new(StopProvider::new(0));
        let configure = |provider: Arc<StopProvider>, label: &'static str| {
            let options = options.clone();
            let storage = storage.clone();
            async move {
                Engine::connect(options, provider, storage).await.unwrap()
                    .with_agent_runtime(AgentRuntime::default().with_primary_provider_binding(
                        PrimaryProviderBinding::new(label, 1).unwrap(),
                    )).unwrap()
                    .with_admission_limits(AdmissionLimits::default()).unwrap()
            }
        };
        let engine = configure(original.clone(), "orders-live").await;
        let exported = serde_json::to_value(engine.agent_definition().unwrap()).unwrap();
        let definition: AgentDefinition = serde_json::from_value(exported.clone()).unwrap();
        assert_eq!(definition.primary_binding().name(), "orders-live");
        let mut future = exported;
        future["version"] = json!(2);
        assert!(serde_json::from_value::<AgentDefinition>(future).is_err());
        drop(engine);

        let submitter = SessionClient::from_temporal_client(server.client, definition, storage.clone()).unwrap();
        assert!(submitter.request_reader().request_status("split", "next-id").await.is_err());
        let claimed_by_wrong_worker = submitter.start_session("split".into(), "fake".into()).await.unwrap();
        let wrong_engine = configure(wrong.clone(), "different-account").await;
        assert!(wrong_engine.resume_session("split").await.is_err());
        wrong_engine.worker_host().run_until(async {
            assert!(claimed_by_wrong_worker.wait_closed().await.is_err());
            assert!(storage.read("split").await.unwrap().owner_run.is_none());
        }).await.unwrap();
        assert_eq!(wrong.requests.load(Ordering::SeqCst), 0);

        let worker = configure(rotated.clone(), "orders-live").await.worker_host();
        let session = submitter.resume_session("split").await.unwrap();
        assert_ne!(session.run_id(), claimed_by_wrong_worker.run_id());
        worker.run_until(async {
            while storage.read("split").await.unwrap().owner_run.is_none() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(session.send_request("next-id".into(), "next".into()).await.unwrap(), TurnResult::Completed("ready".into()));
            let status = submitter.request_reader().request_status("split", "next-id").await.unwrap();
            assert!(matches!(status, RequestStatus::Settled { .. }));
        }).await.unwrap();
        assert_eq!(original.requests.load(Ordering::SeqCst), 0);
        assert_eq!(rotated.requests.load(Ordering::SeqCst), 1);
    }).await.unwrap();
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; uses fake model and memory storage only"]
async fn deadline_interrupts_active_generation() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (server, options) = fixture("deadline-active-model").await;
        let provider = Arc::new(StopProvider::new(0));
        let engine = Engine::connect(
            options,
            provider.clone(),
            Arc::new(MemorySessionStorage::default()),
        )
        .await
        .unwrap();
        let session = engine
            .start_session(server.workflow_id, "fake".into())
            .await
            .unwrap();
        engine
            .run_until(async {
                let outcome = session
                    .send_request_with_options(
                        "deadline-id".into(),
                        "stream".into(),
                        TurnOptions {
                            timeout: Some(Duration::from_secs(2)),
                        },
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    outcome,
                    TurnResult::Stopped(TurnStop {
                        reason: TurnStopReason::DeadlineExceeded,
                        uncertain_tool: None
                    })
                );
                assert_eq!(provider.requests.load(Ordering::SeqCst), 1);
                assert!(provider.interrupted.is_cancelled());
                assert_next_turn(&session).await;
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}
