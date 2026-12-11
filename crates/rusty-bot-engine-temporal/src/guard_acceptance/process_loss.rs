use super::*;
use rusty_bot_providers::{DiscoveryRequest, ModelPage, ToolSpec};
use rusty_bot_session::{StorageError, StorageFailureKind, StorageResult};
use serde_json::{Value, json};
use std::{fs, io::Write, path::PathBuf};
use tokio::process::{Child, Command};

mod storage;
use storage::FixtureStorage;

const CHILD: &str = "guard_acceptance::process_loss::guard_worker_child";
const ROOT: &str = "RUSTY_GUARD_TEST_ROOT";
const QUEUE: &str = "RUSTY_GUARD_TEST_QUEUE";
const INPUT: &str = "order 50 boxes";
const REQUEST: &str = "order-50";
const ARTIFACT: &[u8] = b"order: 50 boxes\n";
const ARTIFACT_FILE: &str = "orders.log";
const CALL: &str = "order-call";
const TOOL: &str = "place_order";
const CONFIRMED: &str = "Order confirmed";

struct OrderTool(PathBuf);

#[async_trait::async_trait]
impl Tool for OrderTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: TOOL.into(),
            description: "Append one synthetic order to the isolated fixture".into(),
            parameters: json!({"type":"object", "properties":{"quantity":{"const":50}}, "required":["quantity"], "additionalProperties":false}),
        }
    }

    async fn execute(&self, arguments: Value, _: &ToolContext) -> Result<ToolOutput, ToolError> {
        assert_eq!(arguments, json!({"quantity":50}));
        let mut file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.0.join(ARTIFACT_FILE))
            .unwrap();
        // Deliberately append on every invocation: a repeat cannot be hidden by
        // fixture-side idempotency or a last-writer-wins artifact check.
        file.write_all(ARTIFACT).unwrap();
        file.sync_all().unwrap();
        Ok(ToolOutput {
            content: vec![ContentBlock::text(CONFIRMED)],
            details: None,
            is_error: false,
        })
    }
}

struct OrderModel;

#[async_trait::async_trait]
impl Provider for OrderModel {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(10))
    }
    fn build_request(&self, request: &GenerationRequest) -> Result<Value, ModelError> {
        Ok(json!({"history":request.history, "tools":request.tools}))
    }
    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        Err(ModelError::unsupported("fixture has no provider discovery"))
    }
    async fn stream(
        &self,
        request: &GenerationRequest,
        events: tokio::sync::mpsc::Sender<MessageStreamEvent>,
        _: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        use MessageStreamPayload as P;
        let id = &request.message_id;
        let last = &request.history.entries.last().unwrap().message;
        if let ConversationMessage::Tool {
            call_id,
            name,
            is_error,
            ..
        } = last
        {
            assert_eq!(
                (call_id.as_str(), name.as_str(), *is_error),
                (CALL, TOOL, false)
            );
            assert_eq!(last.text_only().unwrap(), CONFIRMED);
            let response = HistoryEntry::completed(id, ConversationMessage::assistant(CONFIRMED));
            test_support::emit_text(&events, id, &response, &[CONFIRMED]).await;
            return Ok(response);
        }
        assert_eq!(last.text_only().unwrap(), INPUT);
        let block = ContentBlock::ToolCall {
            call: ToolInvocation {
                id: CALL.into(),
                name: TOOL.into(),
                arguments: json!({"quantity":50}),
            },
        };
        let response = HistoryEntry::completed(
            id,
            ConversationMessage::Assistant {
                content: vec![block.clone()],
            },
        );
        for (n, event) in [
            P::Start,
            P::BlockStart {
                index: 0,
                block: BlockStart::Complete { block },
            },
            P::BlockEnd { index: 0 },
            P::Completed {
                response: Box::new(response.clone()),
            },
        ]
        .into_iter()
        .enumerate()
        {
            test_support::send_event(&events, id, n as u64 + 1, event).await;
        }
        Ok(response)
    }
}

async fn configure(options: EngineOptions, store: Arc<FixtureStorage>) -> Engine {
    Engine::connect(options, Arc::new(OrderModel), store.clone())
        .await
        .unwrap()
        .with_tools(vec![Arc::new(OrderTool(store.root.clone()))])
        .unwrap()
        .with_agent_runtime(
            AgentRuntime::default()
                .with_reliability(Reliability::new(RunLimits::default()))
                .unwrap()
                .with_primary_provider_binding(
                    PrimaryProviderBinding::new("test-orders", 1).unwrap(),
                ),
        )
        .unwrap()
        .with_tool_policy(ToolPolicy {
            timeout_ms: 10_000,
            max_calls_per_response: 1,
        })
        .unwrap()
        .with_admission_limits(AdmissionLimits::default())
        .unwrap()
}

#[tokio::test]
#[ignore = "spawned only by the guard process-loss controller"]
async fn guard_worker_child() {
    let root = PathBuf::from(std::env::var_os(ROOT).expect("controller-owned fixture"));
    let queue = std::env::var(QUEUE).expect("controller-owned queue");
    configure(options(queue), Arc::new(FixtureStorage { root }))
        .await
        .worker_host()
        .run_until(std::future::pending())
        .await
        .unwrap();
}

fn spawn_worker(queue: &str, store: &FixtureStorage) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args([CHILD, "--exact", "--ignored", "--nocapture"])
        .env(ROOT, &store.root)
        .env(QUEUE, queue)
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

async fn wait_for_issue(
    session: &Session,
    stage: SettlementStage,
    issue: StorageIssue,
) -> PendingSettlement {
    loop {
        if let Some(pending) = session
            .pending_settlements()
            .await
            .unwrap()
            .into_iter()
            .find(|pending| pending.stage == stage && pending.storage_issue == Some(issue))
        {
            return pending;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn loss_case(commit_first: bool) {
    use std::os::unix::process::ExitStatusExt;
    let scratch = tempfile::tempdir().unwrap();
    let store = Arc::new(FixtureStorage {
        root: scratch.path().into(),
    });
    store.block_receipt(commit_first);
    let server = connect("worker-loss-guard").await;
    let queue = server.task_queue.clone();
    let options = options(queue.clone());
    let namespace = options.namespace.clone();
    let engine = configure(options, store.clone()).await;
    let definition = engine.agent_definition().unwrap();
    drop(engine);
    let client =
        SessionClient::from_temporal_client(server.client.clone(), definition, store.clone())
            .unwrap();
    let reader = client.request_reader();
    let session = client
        .start_session("isolated-order".into(), "fixture".into())
        .await
        .unwrap();
    let mut first = spawn_worker(&queue, &store);
    while store.read(session.id()).await.unwrap().owner_run.is_none() {
        assert!(
            first.try_wait().unwrap().is_none(),
            "first worker exited before claiming the session"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    let receipt_issue = if commit_first {
        StorageIssue::UnknownCommit
    } else {
        StorageIssue::Permanent
    };
    let saving = tokio::select! {
        result = session.send_request(REQUEST.into(), INPUT.into()) => panic!("settled before the worker was lost: {result:?}"),
        pending = wait_for_issue(&session, SettlementStage::SavingReceipt, receipt_issue) => pending,
    }; // The submission future/transport is gone; no new submit or resume to settle.
    assert_eq!((saving.turn_id, saving.attempt), (1, 1));
    assert_eq!(
        reader.request_status(session.id(), REQUEST).await.unwrap(),
        RequestStatus::Active { turn_id: 1 }
    );
    assert_eq!(
        reader
            .request_health(session.id(), REQUEST)
            .await
            .unwrap()
            .unresolved_effects,
        usize::from(!commit_first)
    );
    assert_eq!(fs::read(store.root.join(ARTIFACT_FILE)).unwrap(), ARTIFACT);
    store.disable_reads();
    assert!(reader.request_status(session.id(), REQUEST).await.is_err());
    first.start_kill().unwrap();
    assert_eq!(first.wait().await.unwrap().signal(), Some(9));
    let mut replacement = spawn_worker(&queue, &store);
    {
        let checking = wait_for_issue(
            &session,
            SettlementStage::CheckingReceipt,
            StorageIssue::Transient,
        );
        tokio::select! {
            status = replacement.wait() => panic!("replacement exited during receipt reconciliation: {status:?}"),
            pending = checking => assert_eq!(pending.turn_id, 1),
        }
    }
    store.restore();
    let (result, uncertain_tools) = loop {
        match reader.request_status(session.id(), REQUEST).await.unwrap() {
            RequestStatus::Settled {
                turn_id: 1,
                result,
                uncertain_tools,
            } => break (result, uncertain_tools),
            RequestStatus::Active { turn_id: 1 } => {
                tokio::time::sleep(Duration::from_millis(30)).await
            }
            status => panic!("lost request identity through reconciliation: {status:?}"),
        }
    };
    if commit_first {
        assert_eq!(result, TurnResult::Completed(CONFIRMED.into()));
        assert!(uncertain_tools.is_empty());
    } else {
        assert!(
            matches!(&result, TurnResult::ModelFailed(error) if error.cause == Some(ModelErrorCause::UncertainEffect))
        );
        assert_eq!(
            uncertain_tools,
            [UncertainTool {
                call_id: CALL.into(),
                name: TOOL.into()
            }]
        );
    }
    let durable = store.read(session.id()).await.unwrap();
    assert_eq!(durable.turns.len(), 1);
    assert_eq!(
        durable.turns[0]
            .steps
            .iter()
            .filter(|entry| matches!(entry.message, ConversationMessage::Tool { .. }))
            .count(),
        usize::from(commit_first)
    );
    assert_eq!(session.current_run_id().await.unwrap(), session.run_id());
    session.close().await.unwrap();
    assert_eq!(
        session
            .send_request(REQUEST.into(), INPUT.into())
            .await
            .unwrap(),
        result
    );
    assert_eq!(fs::read(store.root.join(ARTIFACT_FILE)).unwrap(), ARTIFACT);
    replacement.kill().await.unwrap();

    use temporalio_client::{WorkflowExecutionInfo, WorkflowFetchHistoryOptions, WorkflowHandle};
    use temporalio_common::protos::temporal::api::history::v1::History;
    let handle = WorkflowHandle::<_, ChatSessionWorkflow>::new(
        server.client,
        WorkflowExecutionInfo::builder()
            .namespace(namespace)
            .workflow_id(session.workflow_id())
            .run_id(session.run_id())
            .build(),
    );
    let events = handle
        .fetch_history(WorkflowFetchHistoryOptions::default())
        .into_events()
        .await
        .unwrap();
    replay_session_history(&serde_json::to_vec(&History { events }).unwrap())
        .await
        .unwrap();
    assert_eq!(fs::read(store.root.join(ARTIFACT_FILE)).unwrap(), ARTIFACT);
}

#[tokio::test]
#[ignore = "requires local TEMPORAL_ADDRESS; spawns and kills only its own fixture workers"]
async fn disconnect_outage_and_process_loss_never_repeat_a_write() {
    tokio::time::timeout(Duration::from_secs(80), async {
        loss_case(false).await;
        loss_case(true).await;
    })
    .await
    .unwrap();
}
