use super::*;
use rusty_bot_providers::{DiscoveryRequest, ModelPage, ToolSpec};
use rusty_bot_session::{
    DurableChange, InteractionChange, InteractionResolution, MemorySessionStorage, StorageError,
    StorageFailureKind, StorageResult,
};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
};
use temporalio_client::{WorkflowExecutionInfo, WorkflowFetchHistoryOptions, WorkflowHandle};
use temporalio_common::protos::temporal::api::{
    common::v1::Payloads,
    history::v1::{History, history_event::Attributes},
};
use tokio::sync::Notify;

const TOOL: &str = "place_order";
const PROMPT: &str = "order 50 boxes";
const CHECKPOINT: &str = "private-checkpoint-6d98";
const DISPLAY: &str = "confirm-display-362c";
const NEXT: &str = "private-continue-33fe";
const YES: &str = "private-approve-9dc2";
const OTHER_YES: &str = "private-also-approve-07d3";
const NO: &str = "private-decline-434d";
const APPROVED: &str = "Order recorded";
const DECLINED: &str = "Order declined";
const EXPIRED: &str = "Interaction expired without a reply; tool was not executed";
const DENIED: &str = "Tool authorization denied";

struct OrderTool {
    artifact: PathBuf,
    wait: Duration,
    two_steps: bool,
}

#[async_trait::async_trait]
impl Tool for OrderTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: TOOL.into(),
            description: "Place a fixture order".into(),
            parameters: json!({"type":"object","required":["boxes"],"properties":{
                "boxes":{"type":"integer"},"label":{"type":"string"}
            }, "additionalProperties":false}),
        }
    }
    fn interaction(&self) -> Option<&dyn InteractiveTool> {
        Some(self)
    }
    async fn execute(&self, arguments: Value, _: &ToolContext) -> Result<ToolOutput, ToolError> {
        assert_eq!(arguments, json!({"boxes":50,"label":"approved"}));
        let mut file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.artifact)
            .unwrap();
        writeln!(file, "order: 50 boxes").unwrap();
        Ok(output(APPROVED))
    }
}

fn output(text: &str) -> ToolOutput {
    ToolOutput {
        content: vec![ContentBlock::text(text)],
        details: None,
        is_error: false,
    }
}

#[async_trait::async_trait]
impl InteractiveTool for OrderTool {
    async fn prepare(
        &self,
        arguments: &Value,
        state: Preparation<'_>,
        _: &PreparationContext,
    ) -> Result<ToolPreparation, PreparationError> {
        let request = |kind, values, round| {
            Ok(ToolPreparation::Wait {
                request: InteractionRequest::new(
                    kind,
                    json!({"boxes":50,"title":DISPLAY}),
                    json!({"type":"string","enum":values}),
                    self.wait,
                )?,
                checkpoint: json!({"private":CHECKPOINT,"proposed":arguments,"round":round}),
            })
        };
        match state {
            Preparation::Start if self.two_steps => request("test.choice", vec![NEXT], 1),
            Preparation::Start => request("test.approval", vec![YES, NO], 2),
            Preparation::Resume { checkpoint, reply } => {
                assert_eq!(*arguments, json!({"boxes":50}));
                assert_eq!(checkpoint["private"], CHECKPOINT);
                assert_eq!(checkpoint["proposed"], *arguments);
                if checkpoint["round"] == 1 {
                    assert_eq!(reply, NEXT);
                    return request("test.approval", vec![YES, OTHER_YES, NO], 2);
                }
                assert_eq!(checkpoint["round"], 2);
                match reply.as_str() {
                    Some(NO) => Ok(ToolPreparation::Complete {
                        output: output(DECLINED),
                    }),
                    Some(YES | OTHER_YES) => Ok(ToolPreparation::Ready {
                        arguments: json!({"boxes":checkpoint["proposed"]["boxes"],"label":"approved"}),
                    }),
                    _ => panic!("invalid reply reached preparation"),
                }
            }
        }
    }
}

struct Model {
    mixed: bool,
}
#[async_trait::async_trait]
impl Provider for Model {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(15))
    }
    fn build_request(&self, request: &GenerationRequest) -> Result<Value, ModelError> {
        Ok(json!({"history":request.history,"tools":request.tools}))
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
        let id = &request.message_id;
        if matches!(
            request.history.entries.last().unwrap().message,
            ConversationMessage::Tool { .. }
        ) {
            let entry = request.history.entries.iter().rev().find(|e| matches!(&e.message, ConversationMessage::Tool { name, .. } if name == TOOL)).unwrap();
            let text = rusty_bot_session::visible_text(&entry.message);
            let response =
                HistoryEntry::completed(id, ConversationMessage::assistant(text.clone()));
            test_support::emit_text(&events, id, &response, &[&text]).await;
            return Ok(response);
        }
        use MessageStreamPayload as P;
        let invoke = |id: &str, name: &str, arguments| ContentBlock::ToolCall {
            call: ToolInvocation {
                id: id.into(),
                name: name.into(),
                arguments,
            },
        };
        let order_id = if self.mixed { "order-1" } else { id };
        let mut blocks = vec![invoke(order_id, TOOL, json!({"boxes":50}))];
        if self.mixed {
            blocks.insert(0, invoke("before", "ping", json!({})));
            blocks.push(invoke("after", "ping", json!({})));
        }
        let response =
            HistoryEntry::completed(id, ConversationMessage::Assistant { content: blocks });
        test_support::send_event(&events, id, 1, P::Start).await;
        for (index, block) in response.message.content().iter().enumerate() {
            let seq = index as u64 * 2 + 2;
            test_support::send_event(
                &events,
                id,
                seq,
                P::BlockStart {
                    index,
                    block: BlockStart::Complete {
                        block: block.clone(),
                    },
                },
            )
            .await;
            test_support::send_event(&events, id, seq + 1, P::BlockEnd { index }).await;
        }
        test_support::send_event(
            &events,
            id,
            response.message.content().len() as u64 * 2 + 2,
            P::Completed {
                response: Box::new(response.clone()),
            },
        )
        .await;
        Ok(response)
    }
}

async fn engine(options: EngineOptions, store: Arc<dyn SessionStorage>, tool: OrderTool) -> Engine {
    let mixed = tool.two_steps;
    let mut tools: Vec<Arc<dyn Tool>> = vec![Arc::new(tool)];
    let mut runtime = AgentRuntime::default().with_primary_provider_binding(
        PrimaryProviderBinding::new("interaction-fixture", 1).unwrap(),
    );
    if mixed {
        tools.push(Arc::new(PingTool));
        runtime = runtime
            .parallel_tools(3, [TOOL, "ping"])
            .unwrap()
            .with_reliability(Reliability::new(RunLimits::default()))
            .unwrap();
    }
    Engine::connect(options, Arc::new(Model { mixed }), store)
        .await
        .unwrap()
        .with_tools(tools)
        .unwrap()
        .with_agent_runtime(runtime)
        .unwrap()
        .with_admission_limits(AdmissionLimits::default())
        .unwrap()
}

async fn tick() {
    tokio::time::sleep(Duration::from_millis(25)).await;
}
async fn wait_for_owner(store: &dyn SessionStorage, session: &Session) {
    while store.read(session.id()).await.unwrap().owner_run.is_none() {
        tick().await;
    }
}
async fn wait_for_card(session: &Session) -> InteractionId {
    loop {
        let view = session.snapshot_with_cursor().await.unwrap();
        if let [id] = view.pending_interactions.as_slice() {
            return id.clone();
        }
        tick().await;
    }
}
async fn events(session: &Session) -> Vec<SessionEvent> {
    let mut events = Vec::new();
    let mut after = None;
    loop {
        let SessionEvents::Page(page) = session.events(after.as_ref(), 64).await.unwrap() else {
            panic!("unexpected journal gap")
        };
        events.extend(page.events);
        if !page.has_more {
            return events;
        }
        after = Some(page.next_cursor);
    }
}

fn no_private_fields(wire: &[u8]) {
    for marker in [
        CHECKPOINT,
        DISPLAY,
        NEXT,
        YES,
        OTHER_YES,
        NO,
        "response-first",
        "response-left",
        "response-right",
    ] {
        assert!(
            !wire.windows(marker.len()).any(|w| w == marker.as_bytes()),
            "leaked {marker}"
        );
    }
}

async fn replay_without_private_payloads(client: temporalio_client::Client, session: &Session) {
    let namespace = client.options().namespace.clone();
    let handle = WorkflowHandle::<_, ChatSessionWorkflow>::new(
        client,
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
    let check = |payloads: Option<&Payloads>| {
        for payload in payloads.into_iter().flat_map(|p| &p.payloads) {
            no_private_fields(&payload.data);
        }
    };
    let mut replies = 0;
    for event in &events {
        match &event.attributes {
            Some(Attributes::ActivityTaskScheduledEventAttributes(a)) => check(a.input.as_ref()),
            Some(Attributes::ActivityTaskCompletedEventAttributes(a)) => check(a.result.as_ref()),
            Some(Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(a)) => {
                if let Some(input) = a.accepted_request.as_ref().and_then(|r| r.input.as_ref()) {
                    check(input.args.as_ref());
                    if input.name == "respond_interaction_ref" {
                        replies += 1;
                    }
                }
            }
            _ => {}
        }
    }
    assert!(
        replies >= 2,
        "did not inspect both accepted reply references"
    );
    replay_session_history(&serde_json::to_vec(&History { events }).unwrap())
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable loopback TEMPORAL_ADDRESS"]
async fn reconnects_after_worker_replacement_and_executes_only_once() {
    tokio::time::timeout(Duration::from_secs(55), Box::pin(async {
        let server = guard_acceptance::connect("interaction-replacement").await;
        let options = guard_acceptance::options(server.task_queue);
        let scratch = tempfile::tempdir().unwrap();
        let artifact = scratch.path().join("orders");
        let store = Arc::new(MemorySessionStorage::default());
        let tool = || OrderTool { artifact: artifact.clone(), wait: Duration::from_secs(35), two_steps: true };
        let first = engine(options.clone(), store.clone(), tool()).await;
        let definition = first.agent_definition().unwrap();
        let session = first.start_session("order".into(), "fake".into()).await.unwrap();
        let run = session.run_id().to_owned();
        let mut opening = None;
        first.run_until(async {
            wait_for_owner(store.as_ref(), &session).await;
            opening = Some(tokio::select! {
                id = wait_for_card(&session) => id,
                result = session.send_request("turn-order".into(), PROMPT.into()) => panic!("resolved before input: {result:?}"),
            }); // Drop the original request future while the card is pending.
        }).await.unwrap();
        drop(session);
        drop(first);
        assert!(!artifact.exists());

        let client = SessionClient::from_temporal_client(server.client.clone(), definition, store.clone()).unwrap();
        let session = client.resume_session("order").await.unwrap();
        assert_eq!(session.run_id(), run);
        let first_id = opening.unwrap();
        let view = session.history_with_cursor().await.unwrap();
        assert_eq!(view.pending_interactions, [first_id.clone()]);
        assert_eq!(session.request_status("turn-order").await.unwrap(), RequestStatus::Active { turn_id: 1 });
        assert!(matches!(session.interaction(&first_id).await.unwrap(), Some(InteractionView::Pending {request, ..}) if request.kind() == "test.choice" && request.display()["title"] == DISPLAY));
        assert!(matches!(session.events(Some(&view.cursor), 64).await.unwrap(), SessionEvents::Page(p) if p.events.is_empty()));
        let before = events(&session).await;
        let calls = before.iter().filter_map(|e| match &e.kind { SessionEventKind::ToolStarted { tool, .. } => tool.call_id.as_deref(), _ => None }).collect::<Vec<_>>();
        assert_eq!(calls, ["before"], "interactive tool must be a barrier even when marked parallel");
        let second = engine(options, store.clone(), tool()).await;
        second.run_until(async {
            assert_eq!(session.respond_interaction(&first_id, "invalid", json!(50)).await.unwrap(), InteractionReplyResult::InvalidReply);
            assert_eq!(session.respond_interaction(&first_id, "response-first", json!(NEXT)).await.unwrap(), InteractionReplyResult::Accepted);
            let id = wait_for_card(&session).await;
            assert_ne!(id, first_id);
            assert!(!artifact.exists());
            let (left, right) = tokio::join!(
                session.respond_interaction(&id, "response-left", json!(YES)),
                session.respond_interaction(&id, "response-right", json!(OTHER_YES)),
            );
            let (accepted, closed) = (InteractionReplyResult::Accepted, InteractionReplyResult::Closed { outcome: InteractionOutcome::Answered });
            let (winner, body) = match (left.unwrap(), right.unwrap()) {
                (l, r) if (l,r) == (accepted,closed) => ("response-left", YES),
                (l, r) if (l,r) == (closed,accepted) => ("response-right", OTHER_YES),
                results => panic!("unexpected reply race: {results:?}"),
            };
            loop {
                match session.request_status("turn-order").await.unwrap() {
                    RequestStatus::Active { turn_id: 1 } => tick().await,
                    RequestStatus::Settled { turn_id: 1, result: TurnResult::Completed(text), uncertain_tools } => {
                        assert_eq!(text, APPROVED);
                        assert!(uncertain_tools.is_empty());
                        break;
                    }
                    status => panic!("original request did not settle: {status:?}"),
                }
            }
            assert!(session.history_with_cursor().await.unwrap().pending_interactions.is_empty());
            let journal = events(&session).await;
            let relevant = journal.iter().filter_map(|e| match &e.kind {
                SessionEventKind::ToolStarted { tool, .. } => tool.call_id.as_deref(),
                SessionEventKind::InteractionOpened { .. } => Some("opened"),
                SessionEventKind::InteractionResolved { outcome: InteractionOutcome::Answered, .. } => Some("answered"),
                _ => None,
            }).collect::<Vec<_>>();
            assert_eq!(relevant, ["before", "opened", "answered", "opened", "answered", "order-1", "after"]);
            no_private_fields(&serde_json::to_vec(&journal).unwrap());
            no_private_fields(&serde_json::to_vec(&store.read(session.id()).await.unwrap()).unwrap());
            session.close().await.unwrap();
            assert_eq!(session.respond_interaction(&id, winner, json!(body)).await.unwrap(), accepted);
            assert_eq!(session.respond_interaction(&id, winner, json!(NO)).await.unwrap(), InteractionReplyResult::Conflict);
            assert_eq!(fs::read_to_string(&artifact).unwrap(), "order: 50 boxes\n");
        }).await.unwrap();
        replay_without_private_payloads(server.client, &session).await;
    })).await.unwrap();
}

#[derive(Default)]
struct ReplyFaults {
    inner: MemorySessionStorage,
    staging_ack_lost: AtomicBool,
    resolution_ack_lost: AtomicBool,
    saving_answer: Notify,
    release_answer: Notify,
}

fn lost_ack() -> StorageError {
    StorageError::BackendFailure {
        kind: StorageFailureKind::UnknownCommit,
        message: "fixture lost acknowledgment",
    }
}

#[async_trait::async_trait]
impl SessionStorage for ReplyFaults {
    async fn create(&self, session: StoredSession) -> StorageResult<StoredSession> {
        self.inner.create(session).await
    }

    async fn read(&self, id: &str) -> StorageResult<StoredSession> {
        self.inner.read(id).await
    }

    async fn change(&self, id: &str, change: SessionChange) -> StorageResult<StoredSession> {
        if let SessionChange::Runtime {
            op: DurableChange::Interaction {
                change: interaction,
            },
            ..
        } = &change
        {
            match interaction.as_ref() {
                InteractionChange::Stage { .. }
                    if !self.staging_ack_lost.swap(true, Ordering::SeqCst) =>
                {
                    self.inner.change(id, change).await?;
                    return Err(lost_ack());
                }
                InteractionChange::Resolve {
                    resolution: InteractionResolution::Answer(_),
                    ..
                } if !self.resolution_ack_lost.swap(true, Ordering::SeqCst) => {
                    self.saving_answer.notify_one();
                    self.release_answer.notified().await;
                    self.inner.change(id, change).await?;
                    return Err(lost_ack());
                }
                _ => {}
            }
        }
        self.inner.change(id, change).await
    }
}

#[tokio::test]
#[ignore = "requires disposable loopback TEMPORAL_ADDRESS; injects lost storage acknowledgments"]
async fn retry_recovers_the_reply_and_stop_does_not_interrupt_its_commit() {
    tokio::time::timeout(Duration::from_secs(45), Box::pin(async {
        let server = guard_acceptance::connect("interaction-lost-ack").await;
        let scratch = tempfile::tempdir().unwrap();
        let artifact = scratch.path().join("orders");
        let store = Arc::new(ReplyFaults::default());
        let e = engine(guard_acceptance::options(server.task_queue), store.clone(), OrderTool {
            artifact: artifact.clone(), wait: Duration::from_secs(30), two_steps: false,
        }).await;
        let session = e.start_session("order".into(), "fake".into()).await.unwrap();
        e.run_until(async {
            wait_for_owner(store.as_ref(), &session).await;
            let mut send = std::pin::pin!(session.send_request("stopped".into(), PROMPT.into()));
            let id = tokio::select! {
                id = wait_for_card(&session) => id,
                result = send.as_mut() => panic!("resolved before input: {result:?}"),
            };
            let error = session.respond_interaction(&id, "answer", json!(YES)).await.unwrap_err();
            assert_eq!(error.downcast_ref::<StorageError>().and_then(StorageError::backend_kind), Some(StorageFailureKind::UnknownCommit));
            let mut retry = std::pin::pin!(session.respond_interaction(&id, "answer", json!(YES)));
            tokio::select! {
                () = store.saving_answer.notified() => {},
                result = retry.as_mut() => panic!("answer acknowledged before its commit: {result:?}"),
            }
            assert_eq!(session.cancel_turn("stopped").await.unwrap(), CancelTurnResult::Requested(TurnStopReason::Cancelled));
            assert_eq!(session.request_status("stopped").await.unwrap(), RequestStatus::Active { turn_id: 1 });
            assert!(matches!(session.interaction(&id).await.unwrap(), Some(InteractionView::Pending { .. })));
            assert!(!artifact.exists());
            store.release_answer.notify_one();
            let (result, reply) = tokio::join!(send, retry);
            assert_eq!(reply.unwrap(), InteractionReplyResult::Accepted);
            assert_eq!(result.unwrap(), TurnResult::Stopped(TurnStop { reason: TurnStopReason::Cancelled, uncertain_tool: None }));
            let journal = events(&session).await;
            assert_eq!(journal.iter().filter(|e| matches!(&e.kind, SessionEventKind::InteractionResolved { interaction_id, outcome: InteractionOutcome::Answered, .. } if interaction_id == &id)).count(), 1);
            assert!(!journal.iter().any(|e| matches!(e.kind, SessionEventKind::ToolStarted { .. })));
            assert!(!artifact.exists());
            session.close().await.unwrap();
            assert_eq!(session.respond_interaction(&id, "answer", json!(YES)).await.unwrap(), InteractionReplyResult::Accepted);
        }).await.unwrap();
    })).await.unwrap();
}

#[derive(Default)]
struct Policy(AtomicBool);
#[async_trait::async_trait]
impl ToolAuthorizer for Policy {
    fn revision(&self) -> &str {
        "order-policy-v1"
    }
    async fn authorize(
        &self,
        request: &ToolAuthorizationRequest<'_>,
        _: CancellationToken,
    ) -> Result<ToolPermission, ToolAuthorizationError> {
        assert_eq!(request.call.name, TOOL);
        Ok(
            if self.0.load(Ordering::SeqCst) && request.call.arguments.get("label").is_some() {
                ToolPermission::Deny
            } else {
                ToolPermission::Allow
            },
        )
    }
}

#[tokio::test]
#[ignore = "requires disposable loopback TEMPORAL_ADDRESS"]
async fn closing_a_wait_and_rechecking_policy_never_execute_an_effect() {
    tokio::time::timeout(
        Duration::from_secs(45),
        Box::pin(async {
            let server = guard_acceptance::connect("interaction-no-effect").await;
            let scratch = tempfile::tempdir().unwrap();
            let artifact = scratch.path().join("orders");
            let store = Arc::new(MemorySessionStorage::default());
            let options = guard_acceptance::options(server.task_queue);
            let policy = Arc::new(Policy::default());
            let e = engine(
                options,
                store.clone(),
                OrderTool {
                    artifact: artifact.clone(),
                    wait: Duration::from_secs(5),
                    two_steps: false,
                },
            )
            .await
            .with_tool_authorizer(policy.clone())
            .unwrap();
            let session = e
                .start_session("order".into(), "fake".into())
                .await
                .unwrap();
            e.run_until(async {
                wait_for_owner(store.as_ref(), &session).await;
                for (ticket, resolution, expected_text) in [
                    ("expired", InteractionOutcome::Expired, Some(EXPIRED)),
                    ("cancelled", InteractionOutcome::TurnEnded, None),
                    ("declined", InteractionOutcome::Answered, Some(DECLINED)),
                    ("denied", InteractionOutcome::Answered, Some(DENIED)),
                ] {
                    let mut send = std::pin::pin!(session.send_request(ticket.into(), PROMPT.into()));
                    let id = tokio::select! {
                        id = wait_for_card(&session) => id,
                        result = send.as_mut() => panic!("{ticket} resolved without opening an interaction: {result:?}"),
                    };
                    let inspect = async {
                        match ticket {
                            "cancelled" => assert_eq!(
                                session.cancel_turn(ticket).await.unwrap(),
                                CancelTurnResult::Requested(TurnStopReason::Cancelled)
                            ),
                            "declined" | "denied" => {
                                policy.0.store(true, Ordering::SeqCst);
                                assert_eq!(
                                    session
                                        .respond_interaction(
                                            &id,
                                            "reply",
                                            json!(if ticket == "declined" { NO } else { YES })
                                        )
                                        .await
                                        .unwrap(),
                                    InteractionReplyResult::Accepted
                                );
                            }
                            _ => {}
                        }
                    };
                    let (result, ()) = tokio::join!(send, inspect);
                    let expected = expected_text.map_or(
                        TurnResult::Stopped(TurnStop {
                            reason: TurnStopReason::Cancelled,
                            uncertain_tool: None,
                        }),
                        |text| TurnResult::Completed(text.into()),
                    );
                    assert_eq!(result.unwrap(), expected, "{ticket}");
                    assert_eq!(
                        session.interaction(&id).await.unwrap(),
                        Some(InteractionView::Resolved {
                            outcome: resolution
                        })
                    );
                    assert_eq!(
                        session
                            .respond_interaction(&id, "late-reply", json!(YES))
                            .await
                            .unwrap(),
                        InteractionReplyResult::Closed {
                            outcome: resolution
                        }
                    );
                    let stored = store.read(session.id()).await.unwrap();
                    let turn = stored.turns.last().unwrap();
                    assert!(turn.durable.allowed.is_empty() && turn.durable.running.is_empty());
                    if expected_text.is_some() {
                        assert_eq!(
                            turn.receipt(1).unwrap().metadata["rusty_bot.effect"],
                            "not_executed"
                        );
                    } else {
                        assert!(turn.receipt(1).is_none());
                    }
                    assert!(stored.pending_interactions().is_empty());
                }
                // The oldest exact ID remains addressable once newer turns exist.
                assert!(events(&session).await.iter().any(|e| matches!(
                    e.kind,
                    SessionEventKind::InteractionResolved {
                        outcome: InteractionOutcome::Expired,
                        ..
                    }
                )));
                assert!(
                    !events(&session)
                        .await
                        .iter()
                        .any(|e| matches!(e.kind, SessionEventKind::ToolStarted { .. }))
                );
                assert!(!artifact.exists());
                session.close().await.unwrap();
            })
            .await
            .unwrap();
        }),
    )
    .await
    .unwrap();
}
