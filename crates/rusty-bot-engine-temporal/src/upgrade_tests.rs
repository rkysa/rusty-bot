//! Synthetic histories and a real local two-build deployment. No model API or database.
use super::*;
use rusty_bot_providers::{DiscoveryRequest, ModelPage};
use rusty_bot_session::MemorySessionStorage;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use temporalio_client::{
    Url, WorkflowDescribeOptions, WorkflowExecutionInfo, WorkflowFetchHistoryOptions,
    WorkflowHandle,
};
use temporalio_common::protos::temporal::api::history::v1::History;
use tokio::sync::Semaphore;

const OPEN_HISTORY: &[u8] = include_bytes!("fixtures/replay/tool-in-flight.json");
const ROLLED_HISTORY: &[u8] = include_bytes!("fixtures/replay/cancelled-tool-rollover.json");
const SUCCESSOR_HISTORY: &[u8] = include_bytes!("fixtures/replay/rollover-successor.json");

#[tokio::test]
async fn replays_synthetic_pre_upgrade_runs_offline() {
    for history in [OPEN_HISTORY, ROLLED_HISTORY, SUCCESSOR_HISTORY] {
        replay_session_history(history).await.unwrap();
    }
}

#[tokio::test]
async fn replay_rejects_incompatible_recorded_activity() {
    use temporalio_common::protos::temporal::api::history::v1::history_event::Attributes as A;
    let mut history: History = serde_json::from_slice(ROLLED_HISTORY).unwrap();
    let effect = history
        .events
        .iter_mut()
        .find_map(|event| match &mut event.attributes {
            Some(A::ActivityTaskScheduledEventAttributes(attrs)) => attrs
                .activity_type
                .as_mut()
                .filter(|ty| ty.name == ToolActivities::execute.name()),
            _ => None,
        })
        .unwrap();
    effect.name = "IncompatibleFixture::different_effect".into();
    assert_eq!(
        replay_session_history(&serde_json::to_vec(&history).unwrap()).await,
        Err(SessionReplayError::Nondeterministic)
    );
}

#[tokio::test]
async fn replay_rejects_invalid_and_wrong_type_input_without_echoing_it() {
    use temporalio_common::protos::temporal::api::history::v1::history_event::Attributes as A;
    for input in [
        b"invalid-fixture-body".as_slice(),
        b"{\"events\":[]}",
        &OPEN_HISTORY[..OPEN_HISTORY.len() - 5],
    ] {
        assert_eq!(
            replay_session_history(input).await,
            Err(SessionReplayError::InvalidHistory)
        );
    }
    let mut history: History = serde_json::from_slice(OPEN_HISTORY).unwrap();
    let Some(A::WorkflowExecutionStartedEventAttributes(attrs)) = &mut history.events[0].attributes
    else {
        panic!("fixture start missing")
    };
    let ty = attrs.workflow_type.as_mut().unwrap();
    let original = std::mem::replace(&mut ty.name, "private-other-workflow-name".into());
    let error = replay_session_history(&serde_json::to_vec(&history).unwrap())
        .await
        .unwrap_err();
    assert_eq!(error, SessionReplayError::WrongWorkflowType);
    assert!(!error.to_string().contains("private-other-workflow-name"));
    let Some(A::WorkflowExecutionStartedEventAttributes(attrs)) = &mut history.events[0].attributes
    else {
        unreachable!()
    };
    attrs.workflow_type.as_mut().unwrap().name = original;
    history.events.remove(1);
    assert_eq!(
        replay_session_history(&serde_json::to_vec(&history).unwrap()).await,
        Err(SessionReplayError::InvalidHistory)
    );
    history.events.truncate(1);
    assert_eq!(
        replay_session_history(&serde_json::to_vec(&history).unwrap()).await,
        Err(SessionReplayError::InvalidHistory)
    );
}

struct ReleaseModel {
    release: &'static str,
    calls: AtomicUsize,
}

impl ReleaseModel {
    fn new(release: &'static str) -> Self {
        Self {
            release,
            calls: AtomicUsize::new(0),
        }
    }
}

#[async_trait::async_trait]
impl Provider for ReleaseModel {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(10))
    }

    fn build_request(&self, _: &GenerationRequest) -> Result<Value, ModelError> {
        Err(ModelError::unsupported("scripted model"))
    }

    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        Err(ModelError::unsupported("scripted model"))
    }

    async fn stream(
        &self,
        request: &GenerationRequest,
        events: tokio::sync::mpsc::Sender<MessageStreamEvent>,
        _: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        use MessageStreamPayload as P;
        self.calls.fetch_add(1, Ordering::SeqCst);
        let id = &request.message_id;
        let last = &request.history.entries.last().unwrap().message;
        let text = rusty_bot_session::visible_text(last);
        if matches!(last, ConversationMessage::User { .. }) && text == "run tool" {
            let block = ContentBlock::ToolCall {
                call: ToolInvocation {
                    id: "fixture-call".into(),
                    name: "ping".into(),
                    arguments: json!({}),
                },
            };
            let reply = HistoryEntry::completed(
                id,
                ConversationMessage::Assistant {
                    content: vec![block.clone()],
                },
            );
            test_support::send_event(&events, id, 1, P::Start).await;
            test_support::send_event(
                &events,
                id,
                2,
                P::BlockStart {
                    index: 0,
                    block: BlockStart::Complete { block },
                },
            )
            .await;
            test_support::send_event(&events, id, 3, P::BlockEnd { index: 0 }).await;
            test_support::send_event(
                &events,
                id,
                4,
                P::Completed {
                    response: Box::new(reply.clone()),
                },
            )
            .await;
            Ok(reply)
        } else {
            let text = format!("{}: {text}", self.release);
            let reply = HistoryEntry::completed(id, ConversationMessage::assistant(&text));
            test_support::emit_text(&events, id, &reply, &[&text]).await;
            Ok(reply)
        }
    }
}

struct ReleaseTool {
    release: &'static str,
    started: Semaphore,
    finish: Semaphore,
    calls: AtomicUsize,
}

impl ReleaseTool {
    fn new(release: &'static str) -> Self {
        Self {
            release,
            started: Semaphore::new(0),
            finish: Semaphore::new(0),
            calls: AtomicUsize::new(0),
        }
    }

    async fn wait_started(&self) {
        self.started.acquire().await.unwrap().forget();
    }
}

#[async_trait::async_trait]
impl Tool for ReleaseTool {
    fn spec(&self) -> rusty_bot_providers::ToolSpec {
        PingTool.spec()
    }

    fn version(&self) -> &str {
        self.release
    }

    async fn execute(&self, _: Value, ctx: &ToolContext) -> Result<ToolOutput, ToolError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.started.add_permits(1);
        tokio::select! {
            _ = ctx.cancellation.cancelled() => (),
            permit = self.finish.acquire() => permit.unwrap().forget(),
        }
        Ok(ToolOutput {
            content: vec![ContentBlock::text(format!("tool {}", self.release))],
            details: None,
            is_error: false,
        })
    }
}

async fn host_options(label: &str) -> (test_support::TestServer, EngineOptions) {
    let address =
        std::env::var("TEMPORAL_ADDRESS").expect("use a disposable loopback Temporal service");
    let url = Url::parse(&address).unwrap();
    assert_eq!(
        url.host_str(),
        Some("127.0.0.1"),
        "upgrade fixtures require literal IPv4 loopback"
    );
    assert_eq!(url.scheme(), "http");
    let server = test_support::TestServer::connect(label).await;
    let options = EngineOptions {
        address,
        namespace: std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()),
        task_queue: server.task_queue.clone(),
        idle_timeout: Duration::from_secs(60),
    };
    (server, options)
}

fn exact_handle(
    server: &test_support::TestServer,
    options: &EngineOptions,
    session: &Session,
    run_id: &str,
) -> WorkflowHandle<temporalio_client::Client, super::chat_session_workflow::Run> {
    WorkflowHandle::new(
        server.client.clone(),
        WorkflowExecutionInfo::builder()
            .namespace(options.namespace.clone())
            .workflow_id(session.workflow_id().to_owned())
            .run_id(run_id.to_owned())
            .build(),
    )
}

async fn history(
    server: &test_support::TestServer,
    options: &EngineOptions,
    session: &Session,
    run_id: &str,
) -> History {
    let events = exact_handle(server, options, session, run_id)
        .fetch_history(WorkflowFetchHistoryOptions::default())
        .into_events()
        .await
        .unwrap();
    History { events }
}

async fn successor(session: &Session, before: &str) -> String {
    loop {
        let run = session.current_run_id().await.unwrap();
        if run != before {
            return run;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// The only administrative write in this fixture: promote an already-polling
// release in the disposable development service, without bypassing server checks.
async fn set_current_release(
    server: &test_support::TestServer,
    options: &EngineOptions,
    deployment: &WorkerDeployment,
) {
    use temporalio_common::protos::temporal::api::{
        deployment::v1::WorkerDeploymentVersion,
        enums::v1::TaskQueueType,
        workflowservice::v1::{
            DescribeWorkerDeploymentVersionRequest, SetWorkerDeploymentCurrentVersionRequest,
        },
    };
    let describe = DescribeWorkerDeploymentVersionRequest {
        namespace: options.namespace.clone(),
        deployment_version: Some(WorkerDeploymentVersion {
            deployment_name: deployment.deployment_name().into(),
            build_id: deployment.build_id().into(),
        }),
        ..Default::default()
    };
    let request = SetWorkerDeploymentCurrentVersionRequest {
        namespace: options.namespace.clone(),
        deployment_name: deployment.deployment_name().into(),
        build_id: deployment.build_id().into(),
        identity: "synthetic-upgrade-test".into(),
        ..Default::default()
    };
    let mut service = server.client.connection().workflow_service();
    let ready = async {
        loop {
            if let Ok(response) = service
                .describe_worker_deployment_version(temporalio_client::tonic::Request::new(
                    describe.clone(),
                ))
                .await
            {
                let queues = response.into_inner().version_task_queues;
                if [TaskQueueType::Workflow, TaskQueueType::Activity]
                    .into_iter()
                    .all(|kind| {
                        queues
                            .iter()
                            .any(|queue| queue.name == options.task_queue && queue.r#type() == kind)
                    })
                {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), ready)
        .await
        .expect("both fixture pollers must register before promotion");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match tokio::time::timeout_at(
            deadline,
            service.set_worker_deployment_current_version(temporalio_client::tonic::Request::new(
                request.clone(),
            )),
        )
        .await
        {
            Ok(Ok(_)) => return,
            Ok(Err(error)) => {
                // The test future can start before the pollers register their queues.
                assert!(
                    tokio::time::Instant::now() + Duration::from_millis(100) < deadline,
                    "cannot set current fixture release: {error}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(_) => panic!("set-current RPC exceeded the fixture deadline"),
        }
    }
}

async fn assert_release(
    server: &test_support::TestServer,
    options: &EngineOptions,
    session: &Session,
    run: &str,
    release: &WorkerDeployment,
) {
    use temporalio_common::protos::temporal::api::{
        enums::v1::VersioningBehavior, workflow::v1::VersioningOverride,
    };
    let info = exact_handle(server, options, session, run)
        .describe(WorkflowDescribeOptions::default())
        .await
        .unwrap()
        .raw_description
        .workflow_execution_info
        .unwrap()
        .versioning_info
        .unwrap();
    // The server also fills backward-compatible fields that the client omits.
    let expected: VersioningOverride = release.start_override().into();
    assert_eq!(
        info.versioning_override.as_ref().unwrap().r#override,
        expected.r#override
    );
    assert_eq!(info.behavior(), VersioningBehavior::Pinned);
    let worker = info.deployment_version.unwrap();
    assert_eq!(worker.deployment_name, release.deployment_name());
    assert_eq!(worker.build_id, release.build_id());
}

#[tokio::test]
#[ignore = "requires a disposable loopback Temporal service with Worker Deployment Versioning"]
async fn pinned_releases_share_a_queue_without_moving_active_sessions() {
    // Avoid stacking both workers' test futures inside each other in debug builds.
    tokio::time::timeout(
        Duration::from_secs(50),
        Box::pin(async {
            let (server, options) = host_options("pinned-rollout").await;
            let storage = Arc::new(MemorySessionStorage::default());
            let old_release = WorkerDeployment::new(&server.task_queue, "v1.0.0").unwrap();
            let new_release = WorkerDeployment::new(&server.task_queue, "v2.0.0").unwrap();
            let old_model = Arc::new(ReleaseModel::new("old"));
            let new_model = Arc::new(ReleaseModel::new("new"));
            let old_tool = Arc::new(ReleaseTool::new("old"));
            let new_tool = Arc::new(ReleaseTool::new("new"));
            new_tool.finish.add_permits(1);
            let stable = Engine::connect(options.clone(), old_model.clone(), storage.clone())
                .await
                .unwrap()
                .with_worker_deployment(old_release.clone())
                .with_legacy_activity_payloads()
                .with_tools(vec![old_tool.clone()])
                .unwrap()
                .with_rollover_policy(RolloverPolicy {
                    max_turns: 2,
                    max_history_events: 8_000,
                })
                .unwrap();
            let candidate = Engine::connect(options.clone(), new_model.clone(), storage.clone())
                .await
                .unwrap()
                .with_worker_deployment(new_release.clone())
                .with_tools(vec![new_tool.clone()])
                .unwrap();
            stable
                .run_until(Box::pin(async {
                    set_current_release(&server, &options, &old_release).await;
                    let existing = stable
                        .start_session("existing".into(), "synthetic-model".into())
                        .await
                        .unwrap();
                    let original_run = existing.run_id();
                    let (first, ()) = tokio::join!(
                        existing.send_request("original-tool-call".into(), "run tool".into()),
                        async {
                            old_tool.wait_started().await;
                            assert_release(
                                &server,
                                &options,
                                &existing,
                                original_run,
                                &old_release,
                            )
                            .await;
                            candidate
                                .run_until(Box::pin(async {
                                    set_current_release(&server, &options, &new_release).await;
                                    let new_session = candidate
                                        .start_session("new".into(), "synthetic-model".into())
                                        .await
                                        .unwrap();
                                    assert_eq!(
                                        new_session.send_message("run tool".into()).await.unwrap(),
                                        TurnResult::Completed("new: tool new".into())
                                    );
                                    assert_release(
                                        &server,
                                        &options,
                                        &new_session,
                                        new_session.run_id(),
                                        &new_release,
                                    )
                                    .await;
                                    let attached =
                                        candidate.resume_session(existing.id()).await.unwrap();
                                    assert_eq!(attached.run_id(), original_run);
                                    assert_release(
                                        &server,
                                        &options,
                                        &attached,
                                        original_run,
                                        &old_release,
                                    )
                                    .await;
                                    old_tool.finish.add_permits(1);
                                    // An exact retry returns the old persisted result; it does not re-run its tool.
                                    let original = TurnResult::Completed("old: tool old".into());
                                    assert_eq!(
                                        attached
                                            .send_request(
                                                "original-tool-call".into(),
                                                "run tool".into()
                                            )
                                            .await
                                            .unwrap(),
                                        original
                                    );
                                    // The original and deduplicated Updates reach the rollover threshold.
                                    let next = successor(&attached, original_run).await;
                                    assert_eq!(
                                        attached
                                            .send_message("after rollover".into())
                                            .await
                                            .unwrap(),
                                        TurnResult::Completed("old: after rollover".into())
                                    );
                                    assert_release(
                                        &server,
                                        &options,
                                        &attached,
                                        &next,
                                        &old_release,
                                    )
                                    .await;
                                    assert!(attached.close().await.unwrap().closing);
                                    // A separate execution after closure may explicitly select the new build.
                                    let resumed =
                                        candidate.resume_session(existing.id()).await.unwrap();
                                    assert_ne!(resumed.run_id(), next);
                                    assert_eq!(resumed.workflow_id(), existing.workflow_id());
                                    assert_eq!(
                                        resumed.send_message("after closure".into()).await.unwrap(),
                                        TurnResult::Completed("new: after closure".into())
                                    );
                                    assert_release(
                                        &server,
                                        &options,
                                        &resumed,
                                        resumed.run_id(),
                                        &new_release,
                                    )
                                    .await;
                                    let transcript = resumed.close().await.unwrap();
                                    assert_eq!(transcript.messages.len(), 6);
                                    new_session.close().await.unwrap();
                                    let old_history =
                                        history(&server, &options, &existing, original_run).await;
                                    let new_history = history(
                                        &server,
                                        &options,
                                        &new_session,
                                        new_session.run_id(),
                                    )
                                    .await;
                                    for events in [old_history, new_history] {
                                        replay_session_history(
                                            &serde_json::to_vec(&events).unwrap(),
                                        )
                                        .await
                                        .unwrap();
                                    }
                                }))
                                .await
                                .unwrap();
                        }
                    );
                    assert_eq!(
                        first.unwrap(),
                        TurnResult::Completed("old: tool old".into())
                    );
                    assert_eq!(old_tool.calls.load(Ordering::SeqCst), 1);
                    assert_eq!(new_tool.calls.load(Ordering::SeqCst), 1);
                    assert_eq!(old_model.calls.load(Ordering::SeqCst), 3);
                    assert_eq!(new_model.calls.load(Ordering::SeqCst), 3);
                }))
                .await
                .unwrap();
        }),
    )
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires a disposable loopback Temporal service with Worker Deployment Versioning"]
async fn guarded_rollout_keeps_active_receipts_on_the_original_release() {
    async fn wait_for_owner(store: &MemorySessionStorage, session: &Session, run: &str) {
        while store.read(session.id()).await.unwrap().owner_run.as_deref() != Some(run) {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    tokio::time::timeout(
        Duration::from_secs(50),
        Box::pin(async {
            let (server, options) = host_options("guarded-rollout").await;
            let storage = Arc::new(MemorySessionStorage::default());
            let configure = async |release: WorkerDeployment, model, tool, account| {
                Engine::connect(options.clone(), model, storage.clone())
                    .await
                    .unwrap()
                    .with_worker_deployment(release)
                    .with_tools(vec![tool])
                    .unwrap()
                    .with_agent_runtime(AgentRuntime::default().with_primary_provider_binding(
                        PrimaryProviderBinding::new(account, 1).unwrap(),
                    ))
                    .unwrap()
                    .with_admission_limits(AdmissionLimits::default())
                    .unwrap()
                    .with_rollover_policy(RolloverPolicy {
                        max_turns: 2,
                        max_history_events: 8_000,
                    })
                    .unwrap()
            };
            let old = WorkerDeployment::new(&server.task_queue, "guard-v1").unwrap();
            let new = WorkerDeployment::new(&server.task_queue, "guard-v2").unwrap();
            let old_model = Arc::new(ReleaseModel::new("old"));
            let new_model = Arc::new(ReleaseModel::new("new"));
            let old_tool = Arc::new(ReleaseTool::new("old"));
            let new_tool = Arc::new(ReleaseTool::new("new"));
            new_tool.finish.add_permits(1);
            let stable = configure(
                old.clone(),
                old_model.clone(),
                old_tool.clone(),
                "account-a",
            )
            .await;
            let candidate = configure(
                new.clone(),
                new_model.clone(),
                new_tool.clone(),
                "account-b",
            )
            .await;
            stable
                .run_until(Box::pin(async {
                    set_current_release(&server, &options, &old).await;
                    let existing = stable
                        .start_session("stable".into(), "synthetic-model".into())
                        .await
                        .unwrap();
                    let original = existing.run_id().to_owned();
                    wait_for_owner(&storage, &existing, &original).await;
                    let original_done = tokio::sync::Notify::new();
                    let (result, ()) = tokio::join!(
                        async {
                            let result = existing
                                .send_request("effect".into(), "run tool".into())
                                .await;
                            original_done.notify_one();
                            result
                        },
                        async {
                            old_tool.wait_started().await;
                            assert_release(&server, &options, &existing, &original, &old).await;
                            candidate
                                .run_until(Box::pin(async {
                                    set_current_release(&server, &options, &new).await;
                                    let next = candidate
                                        .start_session("candidate".into(), "synthetic-model".into())
                                        .await
                                        .unwrap();
                                    wait_for_owner(&storage, &next, next.run_id()).await;
                                    assert_eq!(
                                        next.send_request("effect".into(), "run tool".into())
                                            .await
                                            .unwrap(),
                                        TurnResult::Completed("new: tool new".into())
                                    );
                                    assert_release(&server, &options, &next, next.run_id(), &new)
                                        .await;
                                    assert!(
                                        matches!(candidate.resume_session(existing.id()).await,
                            Err(error) if error.to_string() == "session runtime revision differs")
                                    );
                                    assert_eq!(
                                        existing.request_status("effect").await.unwrap(),
                                        RequestStatus::Active { turn_id: 1 }
                                    );
                                    assert_release(&server, &options, &existing, &original, &old)
                                        .await;
                                    old_tool.finish.add_permits(1);
                                    original_done.notified().await;
                                    assert_eq!(
                                        existing
                                            .send_request("effect".into(), "run tool".into())
                                            .await
                                            .unwrap(),
                                        TurnResult::Completed("old: tool old".into())
                                    );
                                    assert_eq!(
                                        existing
                                            .send_request("second".into(), "second turn".into())
                                            .await
                                            .unwrap(),
                                        TurnResult::Completed("old: second turn".into())
                                    );
                                    let continued = successor(&existing, &original).await;
                                    wait_for_owner(&storage, &existing, &continued).await;
                                    assert_eq!(
                                        existing
                                            .send_request(
                                                "continued".into(),
                                                "continued turn".into()
                                            )
                                            .await
                                            .unwrap(),
                                        TurnResult::Completed("old: continued turn".into())
                                    );
                                    assert_release(&server, &options, &existing, &continued, &old)
                                        .await;
                                    existing.close().await.unwrap();
                                    next.close().await.unwrap();
                                    for (session, run) in [
                                        (&existing, original.as_str()),
                                        (&existing, continued.as_str()),
                                        (&next, next.run_id()),
                                    ] {
                                        let history =
                                            history(&server, &options, session, run).await;
                                        replay_session_history(
                                            &serde_json::to_vec(&history).unwrap(),
                                        )
                                        .await
                                        .unwrap();
                                    }
                                }))
                                .await
                                .unwrap();
                        }
                    );
                    assert_eq!(
                        result.unwrap(),
                        TurnResult::Completed("old: tool old".into())
                    );
                    assert_eq!(old_tool.calls.load(Ordering::SeqCst), 1);
                    assert_eq!(new_tool.calls.load(Ordering::SeqCst), 1);
                    assert_eq!(old_model.calls.load(Ordering::SeqCst), 4);
                    assert_eq!(new_model.calls.load(Ordering::SeqCst), 2);
                }))
                .await
                .unwrap();
        }),
    )
    .await
    .unwrap();
}

fn capture(dir: &std::path::Path, name: &str, history: &History) {
    let path = dir.join(name);
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .unwrap();
    serde_json::to_writer(file, history).unwrap();
}

#[tokio::test]
#[ignore = "fixture capture only; requires loopback TEMPORAL_ADDRESS and a fresh REPLAY_FIXTURE_DIR"]
async fn capture_upgrade_replay_fixtures() {
    use temporalio_common::protos::temporal::api::history::v1::history_event::Attributes as A;
    let dir = std::path::PathBuf::from(
        std::env::var_os("REPLAY_FIXTURE_DIR")
            .expect("set REPLAY_FIXTURE_DIR to a fresh local directory"),
    );
    tokio::time::timeout(Duration::from_secs(30), async {
        let (server, options) = host_options("replay-capture").await;
        let storage = Arc::new(MemorySessionStorage::default());
        let model = Arc::new(ReleaseModel::new("old"));
        let tool = Arc::new(ReleaseTool::new("old"));
        let engine = Engine::connect(options.clone(), model.clone(), storage.clone())
            .await.unwrap()
            .with_legacy_activity_payloads()
            .with_tools(vec![tool.clone()]).unwrap()
            .with_rollover_policy(RolloverPolicy { max_turns: 1, max_history_events: 8_000 }).unwrap();
        let session = engine.start_session("synthetic-replay".into(), "synthetic-model".into()).await.unwrap();
        engine.run_until(async {
            let run = session.run_id();
            let (turn, ()) = tokio::join!(
                session.send_request_with_options("first".into(), "run tool".into(), TurnOptions { timeout: Some(Duration::from_secs(15)) }),
                async {
                    tool.wait_started().await;
                    let running = history(&server, &options, &session, run).await;
                    assert!(running.events.iter().any(|event| matches!(&event.attributes, Some(A::ActivityTaskScheduledEventAttributes(attrs)) if attrs.activity_type.as_ref().unwrap().name == "ToolActivities::execute")));
                    capture(&dir, "tool-in-flight.json", &running);
                    assert_eq!(session.cancel_turn("first").await.unwrap(), CancelTurnResult::Requested(TurnStopReason::Cancelled));
                }
            );
            assert_eq!(turn.unwrap(), TurnResult::Stopped(TurnStop { reason: TurnStopReason::Cancelled, uncertain_tool: None }));
            assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
            let next = successor(&session, run).await;
            let rolled = history(&server, &options, &session, run).await;
            assert!(matches!(rolled.events.last().unwrap().attributes, Some(A::WorkflowExecutionContinuedAsNewEventAttributes(_))));
            capture(&dir, "cancelled-tool-rollover.json", &rolled);
            assert!(session.close().await.unwrap().closing);
            let continued = history(&server, &options, &session, &next).await;
            assert!(matches!(continued.events.last().unwrap().attributes, Some(A::WorkflowExecutionCompletedEventAttributes(_))));
            capture(&dir, "rollover-successor.json", &continued);
            assert_eq!(model.calls.load(Ordering::SeqCst), 1);
        }).await.unwrap();
    }).await.unwrap();
}
