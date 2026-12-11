use super::*;
use crate::authorization::{AuthorizationOutcome, AuthorizedToolInput, AuthorizerBinding};
use rusty_bot_providers::{DiscoveryRequest, ModelPage, ToolSpec};
use rusty_bot_session::{MemorySessionStorage, StorageError, StorageResult};
use serde_json::{Value, json};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use temporalio_client::{WorkflowExecutionInfo, WorkflowFetchHistoryOptions, WorkflowHandle};
use temporalio_common::protos::temporal::api::history::v1::history_event::Attributes;
use tokio::sync::Notify;

const REVISION: &str = "project-policy:v1";

#[derive(Debug, PartialEq)]
struct CheckedCall {
    session: String,
    request: String,
    turn: u64,
    call: ToolInvocation,
    version: String,
    workspace: Option<rusty_bot_workspace::WorkspaceRef>,
}

#[derive(Clone, Copy)]
enum Behavior {
    ByValue,
    Deny,
    Error,
    Panic,
    Wait,
}

struct Policy {
    revision: &'static str,
    behavior: Behavior,
    checks: Mutex<Vec<CheckedCall>>,
    entered: Notify,
    cancelled: CancellationToken,
}

impl Policy {
    fn new(behavior: Behavior) -> Self {
        Self {
            revision: REVISION,
            behavior,
            checks: Mutex::default(),
            entered: Notify::new(),
            cancelled: CancellationToken::new(),
        }
    }

    fn count(&self) -> usize {
        self.checks.lock().unwrap().len()
    }
}

struct ObserveCancel(CancellationToken, CancellationToken);
impl Drop for ObserveCancel {
    fn drop(&mut self) {
        if self.0.is_cancelled() {
            self.1.cancel();
        }
    }
}

#[async_trait::async_trait]
impl ToolAuthorizer for Policy {
    fn revision(&self) -> &str {
        self.revision
    }

    async fn authorize(
        &self,
        request: &ToolAuthorizationRequest<'_>,
        cancel: CancellationToken,
    ) -> Result<ToolPermission, ToolAuthorizationError> {
        self.checks.lock().unwrap().push(CheckedCall {
            session: request.session_id.into(),
            request: request.request_id.into(),
            turn: request.turn_id,
            call: request.call.clone(),
            version: request.tool_version.into(),
            workspace: request.workspace.cloned(),
        });
        let _watch = ObserveCancel(cancel, self.cancelled.clone());
        self.entered.notify_one();
        match self.behavior {
            Behavior::ByValue if request.call.arguments["value"] == "yes" => {
                Ok(ToolPermission::Allow)
            }
            Behavior::ByValue | Behavior::Deny => Ok(ToolPermission::Deny),
            Behavior::Error => Err(ToolAuthorizationError),
            Behavior::Panic => panic!("private policy fixture diagnostic"),
            Behavior::Wait => std::future::pending().await,
        }
    }
}

#[derive(Default)]
struct Echo(AtomicUsize);
#[async_trait::async_trait]
impl Tool for Echo {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "echo".into(),
            description: "Echo one test value".into(),
            parameters: json!({"type":"object", "required":["value"],
                "properties":{"value":{"type":"string"}}, "additionalProperties":false}),
        }
    }
    fn version(&self) -> &str {
        "echo:v2"
    }
    async fn execute(&self, args: Value, _: &ToolContext) -> Result<ToolOutput, ToolError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(ToolOutput {
            content: vec![ContentBlock::text(format!(
                "echo:{}",
                args["value"].as_str().unwrap()
            ))],
            details: None,
            is_error: false,
        })
    }
}

fn call(id: &str, value: Value) -> ToolInvocation {
    ToolInvocation {
        id: id.into(),
        name: "echo".into(),
        arguments: json!({"value": value}),
    }
}

fn activity_input(registry: &tools::Registry) -> AuthorizedToolInput {
    AuthorizedToolInput {
        revision: REVISION.to_owned().try_into().unwrap(),
        request_id: "request".into(),
        tool: ToolActivityInput {
            session_id: "session".into(),
            turn_id: 7,
            call: call("one", json!("yes")),
            specs: registry.specs(),
            versions: registry.versions(),
            requirements: registry.requirements(),
            workspace: Some(rusty_bot_workspace::WorkspaceRef {
                resolver: "fixture".into(),
                resource_id: "one".into(),
            }),
        },
    }
}

#[tokio::test]
async fn exact_scope_is_checked_only_for_valid_registered_arguments() {
    use AuthorizationOutcome as Outcome;
    let policy = Arc::new(Policy::new(Behavior::ByValue));
    let tool = Arc::new(Echo::default());
    let mut registry = tools::Registry::default();
    registry.set_authorizer(AuthorizerBinding::new(policy.clone()).unwrap());
    let registry = registry.replacing_tools(vec![tool.clone()]).unwrap();
    let input = activity_input(&registry);
    assert_eq!(registry.authorizer_revision(), Some(&input.revision));
    let token = CancellationToken::new();
    assert_eq!(
        registry.authorize(&input, token.clone()).await,
        Outcome::Decision(ToolPermission::Allow)
    );
    assert_eq!(
        policy.checks.lock().unwrap().as_slice(),
        &[CheckedCall {
            session: "session".into(),
            request: "request".into(),
            turn: 7,
            call: call("one", json!("yes")),
            version: "echo:v2".into(),
            workspace: input.tool.workspace.clone(),
        }]
    );

    let mut invalid = input.clone();
    invalid.tool.call.arguments = json!({"value": 42});
    assert_eq!(
        registry.authorize(&invalid, token.clone()).await,
        Outcome::InvalidCall
    );
    invalid.tool.call.name = "unknown".into();
    assert_eq!(
        registry.authorize(&invalid, token.clone()).await,
        Outcome::InvalidCall
    );
    invalid = input.clone();
    invalid.tool.versions.insert("echo".into(), "other".into());
    assert_eq!(
        registry.authorize(&invalid, token.clone()).await,
        Outcome::Unavailable
    );
    invalid = input.clone();
    invalid.revision = "another-policy".to_owned().try_into().unwrap();
    assert_eq!(
        registry.authorize(&invalid, token.clone()).await,
        Outcome::Unavailable
    );
    let no_policy = tools::Registry::new(vec![tool.clone()]).unwrap();
    assert_eq!(
        no_policy.authorize(&input, token.clone()).await,
        Outcome::Unavailable
    );
    token.cancel();
    assert_eq!(
        registry.authorize(&input, token).await,
        Outcome::Unavailable
    );
    assert_eq!(policy.count(), 1);
    assert_eq!(tool.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn policy_error_and_panic_are_unavailable_without_returning_diagnostics() {
    for behavior in [Behavior::Error, Behavior::Panic] {
        let mut registry = tools::Registry::new(vec![Arc::new(Echo::default())]).unwrap();
        let policy = Arc::new(Policy::new(behavior));
        registry.set_authorizer(AuthorizerBinding::new(policy.clone()).unwrap());
        assert_eq!(
            registry
                .authorize(&activity_input(&registry), CancellationToken::new())
                .await,
            AuthorizationOutcome::Unavailable
        );
        assert_eq!(policy.count(), 1);
    }
}

#[derive(Default)]
struct ScriptedModel {
    generations: AtomicUsize,
    seen_results: Mutex<Vec<ConversationMessage>>,
}

#[async_trait::async_trait]
impl Provider for ScriptedModel {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(10))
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
        _: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        use MessageStreamPayload as P;
        self.generations.fetch_add(1, Ordering::SeqCst);
        let id = &request.message_id;
        let last = &request.history.entries.last().unwrap().message;
        if matches!(last, ConversationMessage::Tool { .. }) {
            let mut results = self.seen_results.lock().unwrap();
            results.extend(
                request
                    .history
                    .entries
                    .iter()
                    .rev()
                    .map(|entry| &entry.message)
                    .take_while(|message| matches!(message, ConversationMessage::Tool { .. }))
                    .cloned()
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev(),
            );
        }
        let instructions = rusty_bot_session::visible_text(last);
        let invocations = match instructions.as_str() {
            "batch" => vec![
                call(&format!("{id}-deny"), json!("no")),
                call(&format!("{id}-invalid"), json!(7)),
                call(&format!("{id}-allow"), json!("yes")),
            ],
            "single" => vec![call(&format!("{id}-allow"), json!("yes"))],
            _ => vec![],
        };
        if invocations.is_empty() {
            let response = HistoryEntry::completed(id, ConversationMessage::assistant("finished"));
            test_support::emit_text(&events, id, &response, &["finished"]).await;
            return Ok(response);
        }
        let response = HistoryEntry::completed(
            id,
            ConversationMessage::Assistant {
                content: invocations
                    .into_iter()
                    .map(|call| ContentBlock::ToolCall { call })
                    .collect(),
            },
        );
        test_support::send_event(&events, id, 1, P::Start).await;
        let mut sequence = 2;
        for (index, block) in response.message.content().iter().enumerate() {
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
            sequence += 2;
        }
        test_support::send_event(
            &events,
            id,
            sequence,
            P::Completed {
                response: Box::new(response.clone()),
            },
        )
        .await;
        Ok(response)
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

#[derive(Default)]
struct LoseResultAck {
    storage: MemorySessionStorage,
    accepted: Notify,
    released: AtomicBool,
    lost: AtomicUsize,
    block_ack: bool,
}

#[async_trait::async_trait]
impl SessionStorage for LoseResultAck {
    async fn create(&self, session: StoredSession) -> StorageResult<StoredSession> {
        self.storage.create(session).await
    }
    async fn read(&self, id: &str) -> StorageResult<StoredSession> {
        self.storage.read(id).await
    }
    async fn change(&self, id: &str, change: SessionChange) -> StorageResult<StoredSession> {
        let drop_ack = matches!(&change, SessionChange::AppendStep { entry, .. }
            if matches!(entry.message, ConversationMessage::Tool { is_error: false, .. }))
            && !self.released.load(Ordering::SeqCst);
        let stored = self.storage.change(id, change).await?;
        if drop_ack {
            self.lost.fetch_add(1, Ordering::SeqCst);
            self.accepted.notify_one();
            if self.block_ack {
                std::future::pending::<()>().await;
            }
            return Err(StorageError::Backend(
                "controlled lost tool result acknowledgement".into(),
            ));
        }
        Ok(stored)
    }
}

async fn activity_names(server: &test_support::TestServer, session: &Session) -> Vec<String> {
    let handle = WorkflowHandle::<_, crate::chat_session_workflow::Run>::new(
        server.client.clone(),
        WorkflowExecutionInfo::builder()
            .namespace(std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()))
            .workflow_id(session.workflow_id())
            .run_id(session.run_id())
            .build(),
    );
    handle
        .fetch_history(WorkflowFetchHistoryOptions::default())
        .into_events()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|event| match event.attributes {
            Some(Attributes::ActivityTaskScheduledEventAttributes(attributes)) => {
                attributes.activity_type.map(|activity| activity.name)
            }
            _ => None,
        })
        .collect()
}

fn tool_activity_names(all: &[String]) -> Vec<&'static str> {
    all.iter()
        .filter_map(|name| match name.as_str() {
            name if name == ToolActivities::authorize.name() => Some("authorize"),
            name if name == ToolActivities::execute_recorded.name() => Some("execute_recorded"),
            name if name == ToolActivities::recover_recorded.name() => Some("recover_recorded"),
            name if name == ToolActivities::execute_authorized.name() => Some("execute_authorized"),
            name if name == ToolActivities::execute.name() => Some("execute"),
            _ => None,
        })
        .collect()
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; scripted provider and memory storage only"]
async fn recorded_decisions_survive_worker_restart_and_tool_result_ack_loss() {
    tokio::time::timeout(Duration::from_secs(35), async {
        let (server, options) = fixture("authorization-replay").await;
        let provider = Arc::new(ScriptedModel::default());
        let storage = Arc::new(LoseResultAck::default());
        let tool = Arc::new(Echo::default());
        let initial_policy = Arc::new(Policy::new(Behavior::ByValue));
        let policy = || ContextPolicy::BudgetOnly { budget: ContextBudget::new(10_000) };
        let engine = Engine::connect(options.clone(), provider.clone(), storage.clone()).await.unwrap()
            .with_tool_authorizer(initial_policy.clone()).unwrap().with_tools(vec![tool.clone()]).unwrap()
            .with_context_policy(policy()).unwrap();
        let session = engine.start_session(server.workflow_id.clone(), "fake".into()).await.unwrap();
        let request = session.send_request("batch-id".into(), "batch".into());
        tokio::pin!(request);
        engine.run_until(async {
            tokio::select! {
                outcome = &mut request => panic!("tool result write was not acknowledged: {outcome:?}"),
                () = storage.accepted.notified() => {}
            }
            assert_eq!(tool.0.load(Ordering::SeqCst), 1);
            assert_eq!(provider.generations.load(Ordering::SeqCst), 1);
            let stored = storage.read(session.id()).await.unwrap();
            assert_eq!(stored.tool_authorization.unwrap().as_str(), REVISION);
            assert_eq!(stored.turns[0].steps.len(), 4);
            assert!(stored.turns[0].result.is_none());
        }).await.unwrap();
        assert_eq!(initial_policy.count(), 2, "invalid arguments must not reach policy");
        let fresh_policy = Arc::new(Policy::new(Behavior::Deny));
        let fresh = Engine::connect(options, provider.clone(), storage.clone()).await.unwrap()
            .with_tools(vec![tool.clone()]).unwrap().with_tool_authorizer(fresh_policy.clone()).unwrap()
            .with_context_policy(policy()).unwrap();
        fresh.run_until(async {
            storage.released.store(true, Ordering::SeqCst);
            assert_eq!(request.await.unwrap(), TurnResult::Completed("finished".into()));
            let resumed = fresh.resume_session(session.id()).await.unwrap();
            assert_eq!(resumed.run_id(), session.run_id());
            assert_eq!(resumed.send_request("batch-id".into(), "batch".into()).await.unwrap(),
                TurnResult::Completed("finished".into()));
            assert_eq!(fresh_policy.count(), 0, "replay/dedup must not reauthorize recorded decisions");
            assert_eq!(tool.0.load(Ordering::SeqCst), 1);
            assert_eq!(provider.generations.load(Ordering::SeqCst), 2);
            let stored = storage.read(session.id()).await.unwrap();
            let steps = &stored.turns[0].steps;
            assert_eq!(steps.len(), 4);
            for (index, (suffix, expected, is_error)) in [
                ("-deny", "Tool authorization denied", true),
                ("-invalid", "Tool execution failed", true),
                ("-allow", "echo:yes", false),
            ].into_iter().enumerate() {
                let expected_message = ConversationMessage::Tool {
                    call_id: format!("turn:1:step:0{suffix}"), name: "echo".into(),
                    content: vec![ContentBlock::text(expected)], is_error,
                };
                assert_eq!(steps[index + 1].message, expected_message);
                assert_eq!(provider.seen_results.lock().unwrap()[index], expected_message);
            }
            let all = activity_names(&server, &session).await;
            let names = tool_activity_names(&all);
            assert_eq!(&names[..4], ["authorize", "authorize", "authorize", "execute_recorded"]);
            // The old worker may shut down before acknowledging the commit.
            assert!(matches!(&names[4..], [] | ["recover_recorded"]));
            // A new call must use the current app policy, not a cached prior Allow.
            assert_eq!(resumed.send_message("single".into()).await.unwrap(), TurnResult::Completed("finished".into()));
            assert_eq!(fresh_policy.count(), 1);
            assert_eq!(tool.0.load(Ordering::SeqCst), 1);
            resumed.close().await.unwrap();
        }).await.unwrap();
    }).await.unwrap();
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; scripted provider and memory storage only"]
async fn recorded_tool_recovers_after_all_storage_acknowledgements_are_lost() {
    tokio::time::timeout(Duration::from_secs(25), async {
        let (server, options) = fixture("receipt-after-lost-ack").await;
        let provider = Arc::new(ScriptedModel::default());
        let storage = Arc::new(LoseResultAck::default());
        let tool = Arc::new(Echo::default());
        let engine = Engine::connect(options, provider.clone(), storage.clone())
            .await
            .unwrap()
            .with_tool_authorizer(Arc::new(Policy::new(Behavior::ByValue)))
            .unwrap()
            .with_tools(vec![tool.clone()])
            .unwrap();
        let session = engine
            .start_session(server.workflow_id.clone(), "fake".into())
            .await
            .unwrap();
        engine
            .run_until(async {
                assert_eq!(
                    session
                        .send_request("receipt".into(), "single".into())
                        .await
                        .unwrap(),
                    TurnResult::Completed("finished".into())
                );
                assert_eq!(tool.0.load(Ordering::SeqCst), 1);
                assert_eq!(storage.lost.load(Ordering::SeqCst), 3);
                assert_eq!(provider.generations.load(Ordering::SeqCst), 2);
                let durable = storage.read(session.id()).await.unwrap();
                let entry = &durable.turns[0].steps[1];
                assert_eq!(durable.turns[0].steps.len(), 2);
                assert_eq!(&entry.message, &provider.seen_results.lock().unwrap()[0]);
                assert_eq!(entry.message.text_only().unwrap(), "echo:yes");
                assert_eq!(
                    tool_activity_names(&activity_names(&server, &session).await),
                    ["authorize", "execute_recorded", "recover_recorded"]
                );
                session.close().await.unwrap();
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; cancels after the result commits but before its acknowledgement"]
async fn cancellation_reconciles_a_tool_receipt_without_an_activity_ack() {
    tokio::time::timeout(Duration::from_secs(25), async {
        let (server, options) = fixture("cancel-after-receipt").await;
        let provider = Arc::new(ScriptedModel::default());
        let storage = Arc::new(LoseResultAck {
            block_ack: true,
            ..Default::default()
        });
        let tool = Arc::new(Echo::default());
        let engine = Engine::connect(options, provider.clone(), storage.clone())
            .await
            .unwrap()
            .with_tools(vec![tool.clone()])
            .unwrap();
        let session = engine
            .start_session(server.workflow_id.clone(), "fake".into())
            .await
            .unwrap();
        engine
            .run_until(async {
                let (result, ()) = tokio::join!(
                    session.send_request("receipt".into(), "single".into()),
                    async {
                        storage.accepted.notified().await;
                        assert_eq!(
                            session.cancel_turn("receipt").await.unwrap(),
                            CancelTurnResult::Requested(TurnStopReason::Cancelled)
                        );
                    }
                );
                let expected = TurnStop {
                    reason: TurnStopReason::Cancelled,
                    uncertain_tool: None,
                };
                assert_eq!(result.unwrap(), TurnResult::Stopped(expected.clone()));
                assert_eq!(
                    session
                        .send_request("receipt".into(), "single".into())
                        .await
                        .unwrap(),
                    TurnResult::Stopped(expected)
                );
                let stored = storage.read(session.id()).await.unwrap();
                assert_eq!(stored.turns[0].steps.len(), 2);
                assert_eq!(
                    stored.turns[0].steps[1].message.text_only().unwrap(),
                    "echo:yes"
                );
                assert_eq!(tool.0.load(Ordering::SeqCst), 1);
                assert_eq!(provider.generations.load(Ordering::SeqCst), 1);
                assert_eq!(
                    tool_activity_names(&activity_names(&server, &session).await),
                    ["execute_recorded"]
                );
                session.close().await.unwrap();
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; scripted provider and memory storage only"]
async fn authorizer_requirement_survives_rollover_and_a_fresh_worker() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (server, options) = fixture("authorization-rollover").await;
        let provider = Arc::new(ScriptedModel::default());
        let storage = Arc::new(MemorySessionStorage::default());
        let tool = Arc::new(Echo::default());
        let first_policy = Arc::new(Policy::new(Behavior::ByValue));
        let engine = Engine::connect(options.clone(), provider.clone(), storage.clone())
            .await
            .unwrap()
            .with_tools(vec![tool.clone()])
            .unwrap()
            .with_tool_authorizer(first_policy.clone())
            .unwrap()
            .with_rollover_policy(RolloverPolicy {
                max_turns: 1,
                ..Default::default()
            })
            .unwrap();
        let session = engine
            .start_session(server.workflow_id.clone(), "fake".into())
            .await
            .unwrap();
        let mut successor = None;
        engine
            .run_until(async {
                assert_eq!(
                    session
                        .send_request("first".into(), "single".into())
                        .await
                        .unwrap(),
                    TurnResult::Completed("finished".into())
                );
                loop {
                    let current = session.current_run_id().await.unwrap();
                    if current != session.run_id() {
                        successor = Some(current);
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
        let successor = successor.unwrap();
        assert_eq!(first_policy.count(), 1);
        assert_eq!(tool.0.load(Ordering::SeqCst), 1);
        let no_policy = Engine::connect(options, provider.clone(), storage.clone())
            .await
            .unwrap()
            .with_tools(vec![tool.clone()])
            .unwrap();
        assert!(no_policy.resume_session(session.id()).await.is_err());
        let policy = Arc::new(Policy::new(Behavior::Deny));
        let fresh = no_policy.with_tool_authorizer(policy.clone()).unwrap();
        fresh
            .run_until(async {
                let resumed = fresh.resume_session(session.id()).await.unwrap();
                assert_eq!(resumed.run_id(), successor);
                assert_eq!(
                    resumed
                        .send_request("second".into(), "single".into())
                        .await
                        .unwrap(),
                    TurnResult::Completed("finished".into())
                );
                let stored = storage.read(session.id()).await.unwrap();
                assert_eq!(stored.tool_authorization.unwrap().as_str(), REVISION);
                assert!(
                    matches!(&stored.turns[1].steps[1].message, ConversationMessage::Tool {
                is_error: true, content, ..
            } if content == &vec![ContentBlock::text("Tool authorization denied")])
                );
                assert_eq!(policy.count(), 1);
                assert_eq!(tool.0.load(Ordering::SeqCst), 1);
                assert_eq!(
                    tool_activity_names(&activity_names(&server, &resumed).await),
                    ["authorize"]
                );
                resumed.close().await.unwrap();
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}

fn assert_permission_failure(result: TurnResult) {
    assert!(matches!(result, TurnResult::ModelFailed(error)
        if error.kind == ModelErrorKind::Permission && !error.retryable && error.message == "tool authorization unavailable"));
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; scripted provider and memory storage only"]
async fn wrong_worker_cannot_resume_or_execute_a_protected_call() {
    tokio::time::timeout(Duration::from_secs(25), async {
        let (server, options) = fixture("authorization-worker").await;
        let provider = Arc::new(ScriptedModel::default());
        let storage = Arc::new(MemorySessionStorage::default());
        let tool = Arc::new(Echo::default());
        let origin = Engine::connect(options.clone(), provider.clone(), storage.clone())
            .await
            .unwrap()
            .with_tools(vec![tool.clone()])
            .unwrap()
            .with_tool_authorizer(Arc::new(Policy::new(Behavior::ByValue)))
            .unwrap();
        let id = server.workflow_id.clone();
        let session = origin
            .start_session(id.clone(), "fake".into())
            .await
            .unwrap();
        let unprotected = Engine::connect(options, provider.clone(), storage.clone())
            .await
            .unwrap()
            .with_tools(vec![tool.clone()])
            .unwrap();
        assert!(unprotected.resume_session(&id).await.is_err());
        assert!(
            unprotected
                .start_session(id.clone(), "fake".into())
                .await
                .is_err()
        );
        let mut wrong = Policy::new(Behavior::ByValue);
        wrong.revision = "another-policy";
        let wrong = Arc::new(wrong);
        let worker = unprotected.with_tool_authorizer(wrong.clone()).unwrap();
        assert!(worker.resume_session(&id).await.is_err());
        worker
            .run_until(async {
                assert_permission_failure(
                    session
                        .send_request("wrong-worker".into(), "single".into())
                        .await
                        .unwrap(),
                );
                assert_eq!(wrong.count(), 0);
                assert_eq!(tool.0.load(Ordering::SeqCst), 0);
                assert_eq!(provider.generations.load(Ordering::SeqCst), 1);
                assert_eq!(
                    tool_activity_names(&activity_names(&server, &session).await),
                    ["authorize"]
                );
                let stored = storage.read(&id).await.unwrap();
                assert_eq!(stored.turns[0].steps.len(), 1);
                assert_eq!(
                    stored.turns[0].result,
                    Some(Err("tool authorization unavailable".into()))
                );
                session.close().await.unwrap();
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; scripted provider and memory storage only"]
async fn cancelling_authorization_never_dispatches_or_reports_an_uncertain_tool() {
    tokio::time::timeout(Duration::from_secs(25), async {
        let (server, options) = fixture("authorization-cancel").await;
        let storage = Arc::new(MemorySessionStorage::default());
        let policy = Arc::new(Policy::new(Behavior::Wait));
        let tool = Arc::new(Echo::default());
        let provider = Arc::new(ScriptedModel::default());
        let engine = Engine::connect(options, provider.clone(), storage.clone())
            .await
            .unwrap()
            .with_tool_authorizer(policy.clone())
            .unwrap()
            .add_tools(vec![tool.clone()])
            .unwrap();
        let session = engine
            .start_session(server.workflow_id.clone(), "fake".into())
            .await
            .unwrap();
        engine
            .run_until(async {
                let request = session.send_request("cancel".into(), "single".into());
                let stop = async {
                    policy.entered.notified().await;
                    session.cancel_turn("cancel").await.unwrap()
                };
                let (result, ack) = tokio::join!(request, stop);
                assert_eq!(ack, CancelTurnResult::Requested(TurnStopReason::Cancelled));
                let terminal = TurnStop {
                    reason: TurnStopReason::Cancelled,
                    uncertain_tool: None,
                };
                assert_eq!(result.unwrap(), TurnResult::Stopped(terminal.clone()));
                assert_eq!(
                    storage.read(session.id()).await.unwrap().turns[0].stop,
                    Some(terminal)
                );
                assert!(policy.cancelled.is_cancelled());
                assert_eq!(policy.count(), 1);
                assert_eq!(tool.0.load(Ordering::SeqCst), 0);
                assert_eq!(provider.generations.load(Ordering::SeqCst), 1);
                assert_eq!(
                    tool_activity_names(&activity_names(&server, &session).await),
                    ["authorize"]
                );
                session.close().await.unwrap();
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; scripted provider and memory storage only"]
async fn authorizer_timeout_fails_closed_without_retry_or_timing_out_the_session() {
    tokio::time::timeout(Duration::from_secs(25), async {
        let (server, options) = fixture("authorization-timeout").await;
        let provider = Arc::new(ScriptedModel::default());
        let tool = Arc::new(Echo::default());
        let policy = Arc::new(Policy::new(Behavior::Wait));
        let engine = Engine::connect(
            options,
            provider.clone(),
            Arc::new(MemorySessionStorage::default()),
        )
        .await
        .unwrap()
        .with_tool_policy(ToolPolicy {
            timeout_ms: 1_000,
            ..Default::default()
        })
        .unwrap()
        .with_tools(vec![tool.clone()])
        .unwrap()
        .with_tool_authorizer(policy.clone())
        .unwrap();
        let session = engine
            .start_session(server.workflow_id.clone(), "fake".into())
            .await
            .unwrap();
        engine
            .run_until(async {
                assert_permission_failure(
                    session
                        .send_request("blocked".into(), "single".into())
                        .await
                        .unwrap(),
                );
                assert_eq!(policy.count(), 1);
                assert_eq!(tool.0.load(Ordering::SeqCst), 0);
                assert_eq!(provider.generations.load(Ordering::SeqCst), 1);
                assert_eq!(
                    tool_activity_names(&activity_names(&server, &session).await),
                    ["authorize"]
                );
                assert_eq!(
                    session
                        .send_message("continue without tools".into())
                        .await
                        .unwrap(),
                    TurnResult::Completed("finished".into())
                );
                session.close().await.unwrap();
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}
