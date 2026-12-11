use super::*;
use crate::adaptive_generation::{AdaptiveStepInput, AdaptiveStepResult, Attempt};
use rusty_bot_session::{ContextCut, ContextCutEnd, ContextRetryReason};
use std::{
    collections::VecDeque,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};

#[derive(Clone, Copy)]
enum Reply {
    Answer,
    Call,
    Length {
        output: Option<u64>,
        with_call: bool,
    },
    Error(ModelErrorKind),
    Interrupt,
    FilteredCall,
}

struct ScriptedModel {
    limit: Option<u32>,
    replies: Mutex<VecDeque<Reply>>,
    requests: Mutex<Vec<GenerationRequest>>,
}

impl ScriptedModel {
    fn new(limit: Option<u32>, replies: impl IntoIterator<Item = Reply>) -> Self {
        Self {
            limit,
            replies: Mutex::new(replies.into_iter().collect()),
            requests: Mutex::new(vec![]),
        }
    }
}

#[async_trait::async_trait]
impl Provider for ScriptedModel {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
    }

    fn max_output_tokens(&self) -> Option<u32> {
        self.limit
    }

    fn build_request(&self, request: &GenerationRequest) -> Result<Value, ModelError> {
        SizingProvider::default().build_request(request)
    }

    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        Err(ModelError::unsupported("test discovery unavailable"))
    }

    async fn stream(
        &self,
        request: &GenerationRequest,
        events: tokio::sync::mpsc::Sender<MessageStreamEvent>,
        _: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        self.requests.lock().unwrap().push(request.clone());
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model call");
        let (message, metadata, preview) = match reply {
            Reply::Answer => (
                ConversationMessage::assistant("recovered answer"),
                None,
                "recovered answer",
            ),
            Reply::Call => (call_message("single-tool"), None, "preparing tool"),
            Reply::FilteredCall => (
                call_message("filtered-tool"),
                Some(GenerationMetadata {
                    finish_reason: Some(FinishReason::Refusal),
                    ..Default::default()
                }),
                "filtered",
            ),
            Reply::Length { output, with_call } => (
                if with_call {
                    call_message("length-tool")
                } else {
                    ConversationMessage::assistant("abandoned answer")
                },
                Some(GenerationMetadata {
                    finish_reason: Some(FinishReason::Length),
                    usage: output.map(|tokens| rusty_bot_session::TokenUsage {
                        output_tokens: Some(tokens),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                "abandoned answer",
            ),
            Reply::Interrupt => {
                test_support::send_event(
                    &events,
                    &request.message_id,
                    1,
                    MessageStreamPayload::Start,
                )
                .await;
                return Err(ModelError::interrupted_stream());
            }
            Reply::Error(kind) => {
                let mut error = ModelError::new(kind, "scripted provider error", true);
                error.provider_request_id = Some("safe-request-id".into());
                error.provider_code = Some("safe-code".into());
                return Err(error.with_status(400));
            }
        };
        let mut response = HistoryEntry::completed(&request.message_id, message);
        response.generation = metadata;
        test_support::emit_text(&events, &request.message_id, &response, &[preview]).await;
        Ok(response)
    }
}

fn policy(compactor: &Arc<RecordingCompactor>) -> ContextPolicy {
    ContextPolicy::Adaptive {
        budget: ContextBudget::new(4_096),
        keep_recent_tokens: 256,
        compactor: compactor.clone(),
    }
}

fn pending(context: &ContextManager) -> (StoredSession, GenerateReference) {
    let mut stored = new_session(context.settings().unwrap().clone());
    begin(&mut stored, 1, "current request, kept verbatim");
    append_tool_pair(&mut stored, 1, "single-tool", &"tool evidence ".repeat(800));
    let reference = begin_draft(&mut stored, 1, vec![PingTool.spec()]);
    (stored, reference)
}

async fn attempt(
    activities: &LlmActivities,
    reference: &GenerateReference,
    attempt: Attempt,
) -> Result<AdaptiveStepResult, ModelError> {
    activities
        .attempt_adaptive_step(
            AdaptiveStepInput {
                reference: reference.clone(),
                attempt,
            },
            "run",
            CancellationToken::new(),
            None,
        )
        .await
}

fn recovery_change(reference: &GenerateReference, result: AdaptiveStepResult) -> SessionChange {
    let AdaptiveStepResult::NeedsRecovery {
        reason,
        rejected_input_tokens,
        response,
    } = result
    else {
        panic!("expected recovery disposition, got {result:?}");
    };
    SessionChange::RecordContextRecovery {
        run_id: "run".into(),
        turn_id: reference.turn_id,
        message_id: reference.message_id.clone(),
        reason,
        rejected_input_tokens,
        response,
    }
}

/// Inject a lost acknowledgement, not a failed/no-effect write.
#[derive(Default)]
struct LostAckStorage {
    inner: MemorySessionStorage,
    checkpoints: AtomicUsize,
    markers: AtomicUsize,
    hold_marker_ack: AtomicBool,
}

#[async_trait::async_trait]
impl SessionStorage for LostAckStorage {
    async fn create(&self, session: StoredSession) -> StorageResult<StoredSession> {
        self.inner.create(session).await
    }
    async fn read(&self, id: &str) -> StorageResult<StoredSession> {
        self.inner.read(id).await
    }
    async fn change(&self, id: &str, change: SessionChange) -> StorageResult<StoredSession> {
        let checkpoint = matches!(change, SessionChange::SaveAdaptiveCheckpoint { .. });
        let marker = matches!(change, SessionChange::RecordContextRecovery { .. });
        let stored = self.inner.change(id, change).await?;
        let lost = if checkpoint {
            self.checkpoints.fetch_add(1, Ordering::SeqCst) == 0
        } else if marker {
            self.markers.fetch_add(1, Ordering::SeqCst);
            self.hold_marker_ack.load(Ordering::SeqCst)
        } else {
            false
        };
        if lost {
            return Err(StorageError::Backend("test lost acknowledgement".into()));
        }
        Ok(stored)
    }
}

#[tokio::test]
async fn typed_overflow_retries_only_after_marker_without_recompacting_on_lost_ack() {
    let provider = Arc::new(ScriptedModel::new(
        Some(256),
        [Reply::Error(ModelErrorKind::ContextOverflow), Reply::Answer],
    ));
    let compactor = Arc::new(RecordingCompactor::new("tool evidence summary"));
    let context = ContextManager::new(policy(&compactor), provider.as_ref()).unwrap();
    let (stored, reference) = pending(&context);
    let original = stored.turns[0].steps.clone();
    let storage = Arc::new(LostAckStorage::default());
    storage.create(stored).await.unwrap();
    let activities =
        LlmActivities::with_storage(provider.clone(), storage.clone()).with_context(context);
    assert_eq!(
        attempt(&activities, &reference, Attempt::Recovery)
            .await
            .unwrap_err()
            .kind,
        ModelErrorKind::InvalidRequest
    );
    assert!(provider.requests.lock().unwrap().is_empty());
    let disposition = attempt(&activities, &reference, Attempt::Initial)
        .await
        .unwrap();
    assert!(matches!(
        disposition,
        AdaptiveStepResult::NeedsRecovery {
            reason: ContextRetryReason::ProviderOverflow,
            response: None,
            ..
        }
    ));
    assert!(
        storage.read("session").await.unwrap().turns[0]
            .context_recoveries
            .is_empty()
    );
    let marker = recovery_change(&reference, disposition);
    storage.change("session", marker.clone()).await.unwrap();
    storage.change("session", marker).await.unwrap();
    assert_eq!(
        attempt(&activities, &reference, Attempt::Initial)
            .await
            .unwrap_err()
            .kind,
        ModelErrorKind::InvalidRequest
    );
    let answer = attempt(&activities, &reference, Attempt::Recovery)
        .await
        .unwrap();
    assert!(
        matches!(answer, AdaptiveStepResult::Completed(entry) if entry.message.text_only().unwrap() == "recovered answer")
    );
    let saved = storage.read("session").await.unwrap();
    let turn = &saved.turns[0];
    assert_eq!(turn.steps, original);
    assert_eq!(turn.context_recoveries.len(), 1);
    assert_eq!(
        turn.adaptive_checkpoint.as_ref().unwrap().cut,
        ContextCut {
            turn_id: 1,
            end: ContextCutEnd::ToolBatch(2)
        }
    );
    assert_eq!(storage.checkpoints.load(Ordering::SeqCst), 2);
    assert_eq!(
        &*compactor.reasons.lock().unwrap(),
        &[CompactionReason::ProviderOverflow]
    );
    assert_eq!(compactor.calls.lock().unwrap().len(), 1);
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    let first = &requests[0];
    let second = &requests[1];
    assert_eq!(first.message_id, second.message_id);
    assert_eq!(first.tools, second.tools);
    assert_eq!(first.history.entries[0], second.history.entries[0]);
    assert_eq!(
        first.history.entries[1],
        *second.history.entries.last().unwrap()
    );
    assert!(
        second.history.entries[1]
            .message
            .text_only()
            .unwrap()
            .ends_with("tool evidence summary")
    );
    assert!(second.history.entries.iter().all(|entry| {
        first.history.entries[2..]
            .iter()
            .all(|old| entry.id != old.id)
    }));
    let measure = |request| {
        context::estimate_request(&ContextBudget::new(4_096), provider.as_ref(), request)
            .unwrap()
            .0
    };
    let rejected = measure(first);
    assert!(measure(second) <= rejected - rejected.div_ceil(10).max(1));
}

#[tokio::test]
async fn retry_terminal_overflow_is_non_retryable_and_keeps_provider_diagnostics() {
    let provider = Arc::new(ScriptedModel::new(
        Some(256),
        [
            Reply::Error(ModelErrorKind::ContextOverflow),
            Reply::Error(ModelErrorKind::ContextOverflow),
        ],
    ));
    let compactor = Arc::new(RecordingCompactor::new("brief"));
    let context = ContextManager::new(policy(&compactor), provider.as_ref()).unwrap();
    let (stored, reference) = pending(&context);
    let storage = Arc::new(MemorySessionStorage::default());
    storage.create(stored).await.unwrap();
    let activities =
        LlmActivities::with_storage(provider.clone(), storage.clone()).with_context(context);
    let first = attempt(&activities, &reference, Attempt::Initial)
        .await
        .unwrap();
    storage
        .change("session", recovery_change(&reference, first))
        .await
        .unwrap();
    let error = attempt(&activities, &reference, Attempt::Recovery)
        .await
        .unwrap_err();
    assert_eq!(error.kind, ModelErrorKind::ContextOverflow);
    assert!(!error.retryable);
    assert!(error.message.contains("after one recovery attempt"));
    assert_eq!(error.status, Some(400));
    assert_eq!(
        error.provider_request_id.as_deref(),
        Some("safe-request-id")
    );
    assert_eq!(error.provider_code.as_deref(), Some("safe-code"));
    assert_eq!(provider.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn checkpoint_policy_sees_early_length_not_an_invented_provider_overflow() {
    let provider = Arc::new(ScriptedModel::new(
        Some(256),
        [
            Reply::Length {
                output: Some(12),
                with_call: false,
            },
            Reply::Answer,
        ],
    ));
    let compactor = Arc::new(RecordingCompactor::new("brief"));
    let context = ContextManager::new(policy(&compactor), provider.as_ref()).unwrap();
    let (stored, reference) = pending(&context);
    let storage = Arc::new(MemorySessionStorage::default());
    storage.create(stored).await.unwrap();
    let activities = LlmActivities::with_storage(provider, storage.clone()).with_context(context);
    let initial = attempt(&activities, &reference, Attempt::Initial)
        .await
        .unwrap();
    storage
        .change("session", recovery_change(&reference, initial))
        .await
        .unwrap();
    assert!(matches!(
        attempt(&activities, &reference, Attempt::Recovery)
            .await
            .unwrap(),
        AdaptiveStepResult::Completed(_)
    ));
    assert_eq!(
        &*compactor.reasons.lock().unwrap(),
        &[CompactionReason::EarlyLength]
    );
}

#[tokio::test]
async fn only_early_length_without_calls_or_typed_overflow_requests_recovery() {
    // Some APIs cannot report their output cap or usage. A real output limit
    // or an unconfirmed early stop remains the ordinary final length response.
    for (limit, reply, expected) in [
        (
            Some(256),
            Reply::Length {
                output: Some(128),
                with_call: false,
            },
            Ok(true),
        ),
        (
            Some(256),
            Reply::Length {
                output: Some(256),
                with_call: false,
            },
            Ok(false),
        ),
        (
            Some(256),
            Reply::Length {
                output: None,
                with_call: false,
            },
            Ok(false),
        ),
        (
            None,
            Reply::Length {
                output: Some(128),
                with_call: false,
            },
            Ok(false),
        ),
        (
            Some(256),
            Reply::Length {
                output: Some(128),
                with_call: true,
            },
            Err(ModelErrorKind::Protocol),
        ),
        (
            Some(256),
            Reply::Error(ModelErrorKind::Network),
            Err(ModelErrorKind::Network),
        ),
        (
            Some(256),
            Reply::Error(ModelErrorKind::Cancelled),
            Err(ModelErrorKind::Cancelled),
        ),
    ] {
        let provider = Arc::new(ScriptedModel::new(limit, [reply]));
        let compactor = Arc::new(RecordingCompactor::new("brief"));
        let context = ContextManager::new(policy(&compactor), provider.as_ref()).unwrap();
        let (stored, reference) = pending(&context);
        let storage = Arc::new(MemorySessionStorage::default());
        storage.create(stored).await.unwrap();
        let activities =
            LlmActivities::with_storage(provider.clone(), storage.clone()).with_context(context);
        let observed = match attempt(&activities, &reference, Attempt::Initial).await {
            Ok(AdaptiveStepResult::NeedsRecovery {
                reason, response, ..
            }) => {
                assert_eq!(reason, ContextRetryReason::EarlyLength);
                assert_eq!(
                    response.unwrap().message.text_only().unwrap(),
                    "abandoned answer"
                );
                Ok(true)
            }
            Ok(AdaptiveStepResult::Completed(response)) => {
                assert_eq!(
                    response.generation.unwrap().finish_reason,
                    Some(FinishReason::Length)
                );
                Ok(false)
            }
            Err(error) => Err(error.kind),
        };
        assert_eq!(observed, expected);
        assert!(
            storage.read("session").await.unwrap().turns[0]
                .context_recoveries
                .is_empty()
        );
        assert_eq!(provider.requests.lock().unwrap().len(), 1);
        assert!(compactor.calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
#[ignore = "requires loopback TEMPORAL_ADDRESS; fake provider and in-memory storage"]
async fn reference_retry_reuses_compacted_request_after_recovery_stream_drops() {
    tokio::time::timeout(Duration::from_secs(50), async {
        let server = test_support::TestServer::connect("recovery-drop").await;
        let model = Arc::new(ScriptedModel::new(
            Some(256),
            [
                Reply::Call,
                Reply::Error(ModelErrorKind::ContextOverflow),
                Reply::Interrupt,
                Reply::Answer,
            ],
        ));
        let compactor = Arc::new(RecordingCompactor::new("tool evidence summary"));
        let tool = Arc::new(CountingTool::default());
        let store = Arc::new(MemorySessionStorage::default());
        let worker = Engine::connect(
            super::temporal::options(server.task_queue),
            model.clone(),
            store.clone(),
        )
        .await
        .unwrap()
        .with_tools(vec![tool.clone()])
        .unwrap()
        .with_context_policy(policy(&compactor))
        .unwrap()
        .with_agent_runtime(AgentRuntime::default())
        .unwrap();
        let session = worker
            .start_session(server.workflow_id, "model".into())
            .await
            .unwrap();
        worker
            .run_until(async {
                assert_eq!(
                    session.send_message("use ping".into()).await.unwrap(),
                    TurnResult::Completed("recovered answer".into())
                );
                session.close().await.unwrap();
            })
            .await
            .unwrap();
        let req = model.requests.lock().unwrap();
        assert_eq!(req.len(), 4);
        assert_eq!(req[2].history, req[3].history);
        assert_eq!(compactor.calls.lock().unwrap().len(), 1);
        assert_eq!(tool.0.load(Ordering::SeqCst), 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires loopback TEMPORAL_ADDRESS; fake filtered response and in-memory storage"]
async fn reference_filtered_tool_plan_never_reaches_preflight_or_effects() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_support::TestServer::connect("filtered-plan").await;
        let model = Arc::new(ScriptedModel::new(None,[Reply::FilteredCall]));
        let tool = Arc::new(CountingTool::default());
        let store = Arc::new(MemorySessionStorage::default());
        let worker = Engine::connect(super::temporal::options(server.task_queue),model.clone(),store.clone()).await.unwrap()
            .with_tools(vec![tool.clone()]).unwrap().with_agent_runtime(AgentRuntime::default()).unwrap();
        let s = worker.start_session(server.workflow_id,"model".into()).await.unwrap();
        worker.run_until(async {
            assert!(matches!(s.send_message("use ping".into()).await.unwrap(),TurnResult::ModelFailed(e) if e.kind == ModelErrorKind::Protocol));
            s.close().await.unwrap();
        }).await.unwrap();
        assert_eq!(model.requests.lock().unwrap().len(),1);
        assert_eq!(tool.0.load(Ordering::SeqCst),0);
        let t = store.read(s.id()).await.unwrap().turns.pop().unwrap();
        assert!(t.steps.is_empty() && t.durable.running.is_empty() && t.durable.allowed.is_empty());
    }).await.unwrap();
}

#[tokio::test]
async fn protected_preflight_overflow_never_enters_recovery() {
    let provider = Arc::new(ScriptedModel::new(Some(256), []));
    let compactor = Arc::new(RecordingCompactor::new("brief"));
    let context = ContextManager::new(policy(&compactor), provider.as_ref()).unwrap();
    let mut stored = new_session(context.settings().unwrap().clone());
    begin(&mut stored, 1, &"current user text ".repeat(3_000));
    let reference = begin_draft(&mut stored, 1, vec![]);
    let storage = Arc::new(MemorySessionStorage::default());
    storage.create(stored).await.unwrap();
    let activities =
        LlmActivities::with_storage(provider.clone(), storage.clone()).with_context(context);
    let error = attempt(&activities, &reference, Attempt::Initial)
        .await
        .unwrap_err();
    assert_eq!(error.kind, ModelErrorKind::ContextOverflow);
    assert!(!error.retryable);
    assert!(provider.requests.lock().unwrap().is_empty());
    assert!(compactor.calls.lock().unwrap().is_empty());
    assert!(
        storage.read("session").await.unwrap().turns[0]
            .context_recoveries
            .is_empty()
    );
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; fake provider, storage, compactor, and tool"]
async fn recovery_marker_ack_loss_and_worker_restart_do_not_repeat_model_or_tool() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let server = test_support::TestServer::connect("adaptive-recovery").await;
        let options = super::temporal::options(server.task_queue);
        let provider = Arc::new(ScriptedModel::new(Some(256), [
            Reply::Call,
            Reply::Length { output: Some(100), with_call: false },
            Reply::Answer,
        ]));
        let storage = Arc::new(LostAckStorage::default());
        storage.hold_marker_ack.store(true, Ordering::SeqCst);
        let compactor = Arc::new(RecordingCompactor::new("tool evidence summary"));
        let tool = Arc::new(CountingTool::default());
        let worker = Engine::connect(options.clone(), provider.clone(), storage.clone()).await.unwrap()
            .with_tools(vec![tool.clone()]).unwrap().with_context_policy(policy(&compactor)).unwrap();
        let session = worker.start_session(server.workflow_id, "model".into()).await.unwrap();
        let send = session.send_request("stable-request".into(), "use ping".into());
        tokio::pin!(send);
        worker.run_until(async {
            let ack_lost = async {
                while storage.markers.load(Ordering::SeqCst) < 2 {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            tokio::select! {
                result = &mut send => panic!("recovery settled before marker acknowledgement: {result:?}"),
                () = ack_lost => {},
            }
            let record = storage.read(session.id()).await.unwrap();
            assert_eq!(record.turns[0].context_recoveries.len(), 1);
            assert_eq!(record.turns[0].context_recoveries[0].reason, ContextRetryReason::EarlyLength);
            assert!(record.turns[0].result.is_none());
            assert_eq!(provider.requests.lock().unwrap().len(), 2);
            assert_eq!(tool.0.load(Ordering::SeqCst), 1);
            assert!(compactor.calls.lock().unwrap().is_empty());
        }).await.unwrap();
        drop(worker);

        let fresh = Engine::connect(options, provider.clone(), storage.clone()).await.unwrap()
            .with_tools(vec![tool.clone()]).unwrap().with_context_policy(policy(&compactor)).unwrap();
        fresh.run_until(async {
            storage.hold_marker_ack.store(false, Ordering::SeqCst);
            let expected = TurnResult::Completed("recovered answer".into());
            assert_eq!(send.await.unwrap(), expected);
            assert_eq!(session.send_request("stable-request".into(), "use ping".into()).await.unwrap(), expected);
            assert_eq!(session.close().await.unwrap().messages.len(), 2);
        }).await.unwrap();
        assert_eq!(tool.0.load(Ordering::SeqCst), 1);
        assert_eq!(provider.requests.lock().unwrap().len(), 3);
        assert_eq!(compactor.calls.lock().unwrap().len(), 1);
        let stored = storage.read(session.id()).await.unwrap();
        assert_eq!(stored.adaptive_checkpoint.as_ref().unwrap().cut.end, ContextCutEnd::ToolBatch(2));
        let turn = &stored.turns[0];
        assert_eq!(turn.steps.len(), 2);
        assert_eq!(turn.context_recoveries.len(), 1);
        let abandoned = turn.context_recoveries[0].response.as_ref().unwrap();
        assert_eq!(abandoned.message.text_only().unwrap(), "abandoned answer");
        assert_eq!(turn.response.as_ref().unwrap().message.text_only().unwrap(), "recovered answer");
        assert!(stored.history().entries.iter().all(|entry| !entry.message.text_only().is_ok_and(|text| text == "abandoned answer")));

        use temporalio_common::protos::temporal::api::history::v1::history_event::Attributes;
        let handle = server.client.get_workflow_handle::<chat_session_workflow::Run>(session.workflow_id());
        let events = handle.fetch_history(temporalio_client::WorkflowFetchHistoryOptions::default()).into_events().await.unwrap();
        let mut attempts = vec![];
        let mut tool_activities = 0;
        for event in events {
            if let Some(Attributes::ActivityTaskScheduledEventAttributes(attrs)) = event.attributes {
                let name = &attrs.activity_type.as_ref().unwrap().name;
                if name.ends_with("generate_adaptive_step") {
                    let payload = &attrs.input.as_ref().unwrap().payloads[0].data;
                    let input: AdaptiveStepInput = serde_json::from_slice(payload).unwrap();
                    assert!(payload.len() < 2_048);
                    attempts.push((input.reference.message_id, input.attempt));
                }
                if name == ToolActivities::execute_recorded.name() { tool_activities += 1; }
            }
        }
        assert_eq!(attempts, [("turn:1:step:0".into(), Attempt::Initial), ("turn:1:step:2".into(), Attempt::Initial), ("turn:1:step:2".into(), Attempt::Recovery)]);
        assert_eq!(tool_activities, 1);
    }).await.unwrap();
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; scripted provider, memory storage"]
async fn compacts_an_oversized_tool_result_before_the_following_model_call() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let server = test_support::TestServer::connect("adaptive-preflight").await;
        let provider = Arc::new(ScriptedModel::new(Some(256), [Reply::Call, Reply::Answer]));
        let storage = Arc::new(MemorySessionStorage::default());
        let compactor = Arc::new(RecordingCompactor::new("tool evidence summary"));
        let tool = Arc::new(CountingTool::default());
        let budget = ContextBudget::new(1_024);
        let host = Engine::connect(
            super::temporal::options(server.task_queue),
            provider.clone(),
            storage.clone(),
        )
        .await
        .unwrap()
        .with_tools(vec![tool.clone()])
        .unwrap()
        .with_context_policy(ContextPolicy::Adaptive {
            budget: budget.clone(),
            keep_recent_tokens: 256,
            compactor: compactor.clone(),
        })
        .unwrap();
        let session = host
            .start_session(server.workflow_id, "model".into())
            .await
            .unwrap();
        host.run_until(async {
            assert_eq!(
                session
                    .send_request("once".into(), "use ping".into())
                    .await
                    .unwrap(),
                TurnResult::Completed("recovered answer".into())
            );
            session.close().await.unwrap();
        })
        .await
        .unwrap();
        let stored = storage.read(session.id()).await.unwrap();
        let tool_result = &stored.turns[0].steps[1];
        assert_eq!(
            tool_result.message.text_only().unwrap(),
            "tool evidence ".repeat(800)
        );
        assert!(stored.turns[0].context_recoveries.is_empty());
        assert_eq!(
            stored.adaptive_checkpoint.unwrap().cut.end,
            ContextCutEnd::ToolBatch(2)
        );
        assert_eq!(tool.0.load(Ordering::SeqCst), 1);
        assert_eq!(compactor.calls.lock().unwrap().len(), 1);
        let requests = provider.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        let request = &requests[1];
        assert_eq!(request.history.entries.len(), 2);
        assert!(
            request.history.entries[0]
                .message
                .text_only()
                .unwrap()
                .ends_with("tool evidence summary")
        );
        assert_eq!(
            request.history.entries[1].message.text_only().unwrap(),
            "use ping"
        );
        assert!(
            context::estimate_request(&budget, provider.as_ref(), request)
                .unwrap()
                .0
                <= 1_024
        );
    })
    .await
    .unwrap();
}

#[derive(Default)]
struct CountingTool(AtomicUsize);
#[async_trait::async_trait]
impl Tool for CountingTool {
    fn spec(&self) -> ToolSpec {
        PingTool.spec()
    }
    async fn execute(&self, _: Value, _: &ToolContext) -> Result<ToolOutput, ToolError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(ToolOutput {
            content: vec![ContentBlock::text("tool evidence ".repeat(800))],
            details: None,
            is_error: false,
        })
    }
}
