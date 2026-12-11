use super::*;
use rusty_bot_providers::{DiscoveryRequest, ModelPage, ToolSpec};
use rusty_bot_session::{MemorySessionStorage, SessionConfig, StorageError, StorageResult};
use serde_json::{Value, json};
use std::sync::Mutex;

#[derive(Default)]
struct SizingProvider {
    requests: Mutex<Vec<GenerationRequest>>,
    call_id: Option<&'static str>,
    finish_reason: Option<FinishReason>,
    omit_native_fields: bool,
}

#[async_trait::async_trait]
impl Provider for SizingProvider {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
    }

    fn max_output_tokens(&self) -> Option<u32> {
        Some(256)
    }

    fn build_request(&self, request: &GenerationRequest) -> Result<Value, ModelError> {
        let mut body =
            json!({"model":"gpt-4o", "messages":request.history.entries, "tools":request.tools});
        if self.omit_native_fields {
            body["input"] = json!([
                {"type":"input_image","image_url":"opaque image data"},
                {"type":"reasoning","encrypted_content":"opaque reasoning data"}
            ]);
        }
        Ok(body)
    }

    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        Err(ModelError::unsupported("discovery unavailable"))
    }

    async fn stream(
        &self,
        request: &GenerationRequest,
        events: tokio::sync::mpsc::Sender<MessageStreamEvent>,
        _: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        self.requests.lock().unwrap().push(request.clone());
        let mut response = HistoryEntry::completed(
            &request.message_id,
            self.call_id
                .map_or_else(|| ConversationMessage::assistant("done"), call_message),
        );
        if let Some(reason) = &self.finish_reason {
            response.generation = Some(GenerationMetadata {
                finish_reason: Some(reason.clone()),
                ..Default::default()
            });
        }
        test_support::emit_text(&events, &request.message_id, &response, &["done"]).await;
        Ok(response)
    }
}

fn new_session(settings: ContextSettings) -> StoredSession {
    let mut session = StoredSession::new(
        SessionConfig {
            id: "session".into(),
            model: "model".into(),
            namespace: "default".into(),
            task_queue: "queue".into(),
            idle_timeout_ms: 1_000,
            workspace: None,
            initial_history: ChatHistory {
                schema_version: 1,
                entries: vec![HistoryEntry::completed(
                    "initial",
                    ConversationMessage::System {
                        content: vec![ContentBlock::Text {
                            text: "original instructions".into(),
                        }],
                    },
                )],
            },
        },
        "workflow".into(),
    );
    session.context = Some(settings);
    session
        .apply(&SessionChange::Claim {
            run_id: "run".into(),
        })
        .unwrap();
    session
}

fn begin(session: &mut StoredSession, id: u64, text: &str) {
    session
        .apply(&SessionChange::Begin {
            run_id: "run".into(),
            request_id: format!("request-{id}"),
            text: text.into(),
        })
        .unwrap();
}

fn begin_draft(session: &mut StoredSession, id: u64, tools: Vec<ToolSpec>) -> GenerateReference {
    let message_id = if tools.is_empty() {
        format!("turn:{id}:assistant")
    } else {
        format!(
            "turn:{id}:step:{}",
            session.turns.last().unwrap().steps.len()
        )
    };
    session
        .apply(&SessionChange::BeginDraft {
            run_id: "run".into(),
            turn_id: id,
            message_id: message_id.clone(),
        })
        .unwrap();
    GenerateReference {
        session_id: session.config.id.clone(),
        turn_id: id,
        model: session.config.model.clone(),
        message_id,
        settings: session.context.clone().unwrap(),
        tools,
    }
}

fn call_message(id: &str) -> ConversationMessage {
    ConversationMessage::Assistant {
        content: vec![ContentBlock::ToolCall {
            call: ToolInvocation {
                id: id.into(),
                name: "ping".into(),
                arguments: json!({}),
            },
        }],
    }
}

fn append_tool_pair(session: &mut StoredSession, turn_id: u64, call_id: &str, result: &str) {
    for (index, message) in [
        call_message(call_id),
        ConversationMessage::Tool {
            call_id: call_id.into(),
            name: "ping".into(),
            content: vec![ContentBlock::text(result)],
            is_error: false,
        },
    ]
    .into_iter()
    .enumerate()
    {
        let mut entry = HistoryEntry::completed(format!("turn:{turn_id}:step:{index}"), message);
        entry.turn_id = Some(turn_id);
        session
            .apply(&SessionChange::AppendStep {
                run_id: "run".into(),
                turn_id,
                entry: Box::new(entry),
            })
            .unwrap();
    }
}

fn finish(session: &mut StoredSession, turn_id: u64, text: &str) {
    let mut response = HistoryEntry::completed(
        format!("turn:{turn_id}:assistant"),
        ConversationMessage::assistant(text),
    );
    response.turn_id = Some(turn_id);
    session
        .apply(&SessionChange::FinishResponse {
            run_id: "run".into(),
            turn_id,
            response: Box::new(response),
        })
        .unwrap();
}

struct RecordingCompactor {
    summary: String,
    calls: Mutex<Vec<(Vec<CompactionTurn>, Option<ContextCheckpoint>)>>,
    reasons: Mutex<Vec<CompactionReason>>,
}

impl RecordingCompactor {
    fn new(summary: impl Into<String>) -> Self {
        Self {
            summary: summary.into(),
            calls: Mutex::new(vec![]),
            reasons: Mutex::new(vec![]),
        }
    }
}

#[async_trait::async_trait]
impl Compactor for RecordingCompactor {
    fn revision(&self) -> &str {
        "recording-v1"
    }

    async fn compact(
        &self,
        input: CompactionInput<'_>,
        _: CancellationToken,
    ) -> Result<String, ModelError> {
        assert_eq!(
            input.max_summary_bytes,
            rusty_bot_session::MAX_CONTEXT_SUMMARY_BYTES
        );
        assert!(input.max_summary_tokens > 0);
        assert!(input.plan.input_limit >= input.max_summary_tokens);
        assert!(
            input
                .plan
                .previous_cut
                .is_none_or(|cut| cut < input.plan.proposed_cut)
        );
        assert!(
            input
                .plan
                .retained
                .iter()
                .any(|e| matches!(e.message, ConversationMessage::User { .. }))
        );
        self.reasons.lock().unwrap().push(input.plan.reason);
        self.calls
            .lock()
            .unwrap()
            .push((input.turns.to_vec(), input.previous.cloned()));
        Ok(self.summary.clone())
    }
}

#[test]
fn preset_uses_input_ceiling_not_combined_window_and_keeps_off_default() {
    let c: Arc<dyn Compactor> = Arc::new(RecordingCompactor::new("summary"));
    let mut m = rusty_bot_providers::DiscoveredModel {
        id: "fixture".into(),
        display_name: None,
        max_input_tokens: Some(20_000),
        max_output_tokens: Some(5_000),
        raw: serde_json::json!({}),
    };
    for (reported, expected) in [(Some(20_000), 18_000), (None, 900)] {
        m.max_input_tokens = reported;
        let ContextPolicy::Adaptive {
            budget,
            keep_recent_tokens,
            ..
        } = ContextPolicy::adaptive_for_model(Some(&m), 1_000, c.clone()).unwrap()
        else {
            panic!()
        };
        assert_eq!(budget.input_limit(Some(5000)).unwrap(), expected);
        assert_eq!(keep_recent_tokens, expected / 4);
        assert_eq!(budget.omitted_token_allowances(), (Some(4096), Some(1024)));
    }
    assert!(ContextPolicy::adaptive_for_model(None, 0, c).is_err());
    assert!(matches!(ContextPolicy::default(), ContextPolicy::Off));
}

fn automatic(compactor: Arc<dyn Compactor>, cap: u64) -> ContextPolicy {
    ContextPolicy::AutoCompact {
        budget: ContextBudget::new(cap),
        keep_recent_turns: 1,
        compactor,
    }
}

fn pending_with_old_turns(context: &ContextManager) -> (StoredSession, GenerateReference) {
    let mut session = new_session(context.settings().unwrap().clone());
    begin(&mut session, 1, &"older data ".repeat(1_500));
    append_tool_pair(&mut session, 1, "old-call", "historical outcome");
    finish(&mut session, 1, "old answer");
    begin(&mut session, 2, "failed text");
    session
        .apply(&SessionChange::Finish {
            run_id: "run".into(),
            turn_id: 2,
            result: Err("failed".into()),
        })
        .unwrap();
    begin(&mut session, 3, "recent question");
    finish(&mut session, 3, "recent answer");
    begin(&mut session, 4, "current question");
    append_tool_pair(&mut session, 4, "active-call", "current tool data");
    let reference = begin_draft(&mut session, 4, vec![PingTool.spec()]);
    (session, reference)
}

#[tokio::test]
async fn referenced_budget_checks_tools_before_stream_and_uses_durable_history() {
    let provider = Arc::new(SizingProvider::default());
    let context = ContextManager::new(
        ContextPolicy::BudgetOnly {
            budget: ContextBudget::new(512).with_context_window(1_024, 256, 64),
        },
        provider.as_ref(),
    )
    .unwrap();
    let mut session = new_session(context.settings().unwrap().clone());
    begin(&mut session, 1, "current user");
    let mut reference = begin_draft(
        &mut session,
        1,
        vec![ToolSpec {
            name: "a_tool".into(),
            description: "large definition ".repeat(1_000),
            parameters: json!({"type":"object"}),
        }],
    );
    let storage = Arc::new(MemorySessionStorage::default());
    storage.create(session.clone()).await.unwrap();
    let activities = LlmActivities::with_storage(provider.clone(), storage).with_context(context);
    let error = activities
        .generate_referenced(reference.clone(), "run", CancellationToken::new(), None)
        .await
        .unwrap_err();
    assert_eq!(error.kind, ModelErrorKind::ContextOverflow);
    assert!(provider.requests.lock().unwrap().is_empty());

    reference.tools[0].description = "small definition".into();
    let error = activities
        .generate_referenced(reference.clone(), "retired", CancellationToken::new(), None)
        .await
        .unwrap_err();
    assert_eq!(error.kind, ModelErrorKind::InvalidRequest);
    assert!(provider.requests.lock().unwrap().is_empty());
    let response = activities
        .generate_referenced(reference, "run", CancellationToken::new(), None)
        .await
        .unwrap();
    assert_eq!(response.message.text_only().unwrap(), "done");
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].history, session.turn_prefix(1).unwrap());
    assert_eq!(requests[0].tools[0].name, "a_tool");
}

#[test]
fn effective_limit_is_tightest_and_covers_known_output() {
    let budget = ContextBudget::new(10_000)
        .with_provider_input_limit(9_000)
        .with_context_window(9_500, 1_000, 500);
    assert_eq!(budget.input_limit(Some(900)), Ok(8_000));
    assert_eq!(
        budget.input_limit(Some(1_001)),
        Err(ContextConfigError::OutputReserve)
    );
    assert_eq!(
        ContextBudget::new(1)
            .with_context_window(100, 80, 20)
            .input_limit(None),
        Err(ContextConfigError::Window)
    );
    assert_eq!(
        ContextBudget::new(0).input_limit(None),
        Err(ContextConfigError::Zero)
    );
}

#[test]
fn sizing_requires_explicit_charges_for_omitted_data() {
    let provider = SizingProvider {
        omit_native_fields: true,
        ..Default::default()
    };
    let request = GenerationRequest {
        history: ChatHistory::default(),
        message_id: "reply".into(),
        tools: vec![],
    };
    let budget = ContextBudget::new(2_000);
    let error = context::estimate_request(&budget, &provider, &request).unwrap_err();
    assert!(error.message.contains("media"));
    let error = context::estimate_request(
        &budget.clone().with_omitted_token_allowances(Some(10), None),
        &provider,
        &request,
    )
    .unwrap_err();
    assert!(error.message.contains("opaque provider state"));
    let sized = |media, opaque| {
        context::estimate_request(
            &budget
                .clone()
                .with_omitted_token_allowances(Some(media), Some(opaque)),
            &provider,
            &request,
        )
        .unwrap()
    };
    assert_eq!(sized(100, 200).0 - sized(1, 1).0, 298);
}

#[tokio::test]
async fn auto_compaction_preserves_whole_turns_and_reuses_the_durable_checkpoint() {
    let provider = Arc::new(SizingProvider::default());
    let compactor = Arc::new(RecordingCompactor::new("older objective and outcome"));
    let context =
        ContextManager::new(automatic(compactor.clone(), 1_024), provider.as_ref()).unwrap();
    let (original, reference) = pending_with_old_turns(&context);
    let original_history = original.history();
    let storage = Arc::new(MemorySessionStorage::default());
    storage.create(original.clone()).await.unwrap();
    let activities = LlmActivities::with_storage(provider.clone(), storage.clone())
        .with_context(context.clone());
    activities
        .generate_referenced(reference, "run", CancellationToken::new(), None)
        .await
        .unwrap();
    let saved = storage.read("session").await.unwrap();
    let checkpoint = saved.context_checkpoint.clone().unwrap();
    assert_eq!(checkpoint.through_turn_id, 1);
    assert_eq!(checkpoint.summary, "older objective and outcome");
    assert_eq!(saved.turns, original.turns);
    assert_eq!(saved.history(), original_history);
    {
        let calls = compactor.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert!(calls[0].1.is_none());
        assert_eq!(calls[0].0.len(), 1);
        assert_eq!(calls[0].0[0].turn_id, 1);
        assert_eq!(
            calls[0].0[0].entries,
            original.turns[0].completed_entries().unwrap()
        );
        let requests = provider.requests.lock().unwrap();
        let entries = &requests[0].history.entries;
        assert_eq!(entries[0], original.config.initial_history.entries[0]);
        assert!(
            entries[1]
                .message
                .text_only()
                .unwrap()
                .ends_with(&checkpoint.summary)
        );
        assert_eq!(
            entries[2..4],
            original.turns[2].completed_entries().unwrap()
        );
        assert_eq!(entries[4], original.turns[3].user_entry());
        assert_eq!(entries[5..], original.turns[3].steps);
        requests[0].history.validate_complete().unwrap();
    }

    let response =
        HistoryEntry::completed("turn:4:assistant", ConversationMessage::assistant("done"));
    let mut response = response;
    response.turn_id = Some(4);
    storage
        .change(
            "session",
            SessionChange::FinishResponse {
                run_id: "run".into(),
                turn_id: 4,
                response: Box::new(response),
            },
        )
        .await
        .unwrap();
    storage
        .change(
            "session",
            SessionChange::Claim {
                run_id: "next-run".into(),
            },
        )
        .await
        .unwrap();
    storage
        .change(
            "session",
            SessionChange::Begin {
                run_id: "next-run".into(),
                request_id: "next".into(),
                text: "follow-up".into(),
            },
        )
        .await
        .unwrap();
    let message_id = "turn:5:assistant".to_string();
    storage
        .change(
            "session",
            SessionChange::BeginDraft {
                run_id: "next-run".into(),
                turn_id: 5,
                message_id: message_id.clone(),
            },
        )
        .await
        .unwrap();
    let fresh_worker = LlmActivities::with_storage(provider.clone(), storage.clone())
        .with_context(context.clone());
    let reference = GenerateReference {
        session_id: "session".into(),
        turn_id: 5,
        model: "model".into(),
        message_id,
        settings: context.settings().unwrap().clone(),
        tools: vec![],
    };
    fresh_worker
        .generate_referenced(reference, "next-run", CancellationToken::new(), None)
        .await
        .unwrap();
    assert_eq!(compactor.calls.lock().unwrap().len(), 1);
    assert_eq!(
        storage.read("session").await.unwrap().context_checkpoint,
        Some(checkpoint)
    );
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1].history.entries[1],
        requests[0].history.entries[1]
    );
    assert_eq!(
        requests[1]
            .history
            .entries
            .last()
            .unwrap()
            .message
            .text_only()
            .unwrap(),
        "follow-up"
    );
}

#[tokio::test]
async fn second_compaction_receives_previous_summary_and_only_newly_eligible_turns() {
    let provider = Arc::new(SizingProvider::default());
    let compactor = Arc::new(RecordingCompactor::new("updated summary"));
    let context =
        ContextManager::new(automatic(compactor.clone(), 1_024), provider.as_ref()).unwrap();
    let (mut session, reference) = pending_with_old_turns(&context);
    let previous = ContextCheckpoint {
        through_turn_id: 1,
        summary: "previous summary".into(),
    };
    session
        .apply(&SessionChange::SaveContextCheckpoint {
            run_id: "run".into(),
            turn_id: 4,
            message_id: reference.message_id.clone(),
            expected_through_turn_id: None,
            checkpoint: previous.clone(),
        })
        .unwrap();
    finish(&mut session, 4, &"newly eligible answer ".repeat(1_500));
    begin(&mut session, 5, "new recent");
    finish(&mut session, 5, "recent reply");
    begin(&mut session, 6, "latest question");
    let reference = begin_draft(&mut session, 6, vec![]);
    let storage = Arc::new(MemorySessionStorage::default());
    storage.create(session).await.unwrap();
    LlmActivities::with_storage(provider, storage.clone())
        .with_context(context)
        .generate_referenced(reference, "run", CancellationToken::new(), None)
        .await
        .unwrap();
    assert_eq!(
        storage.read("session").await.unwrap().context_checkpoint,
        Some(ContextCheckpoint {
            through_turn_id: 4,
            summary: "updated summary".into()
        })
    );
    let calls = compactor.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0]
            .0
            .iter()
            .map(|turn| turn.turn_id)
            .collect::<Vec<_>>(),
        [3, 4]
    );
    assert_eq!(calls[0].1, Some(previous));
}

#[tokio::test]
async fn oversized_summary_or_protected_context_never_writes_a_checkpoint_or_calls_chat() {
    for (summary, protected_overflow, kind) in [
        (" ".into(), false, ModelErrorKind::InvalidRequest),
        ("long ".repeat(4_000), false, ModelErrorKind::InvalidRequest),
        (
            "large summary ".repeat(1_000),
            false,
            ModelErrorKind::ContextOverflow,
        ),
        ("small".into(), true, ModelErrorKind::ContextOverflow),
    ] {
        let provider = Arc::new(SizingProvider::default());
        let compactor = Arc::new(RecordingCompactor::new(summary));
        let context =
            ContextManager::new(automatic(compactor.clone(), 1_024), provider.as_ref()).unwrap();
        let (mut original, reference) = pending_with_old_turns(&context);
        if protected_overflow {
            original.turns[3].text = "current question ".repeat(1_500);
        }
        let storage = Arc::new(MemorySessionStorage::default());
        storage.create(original.clone()).await.unwrap();
        let error = LlmActivities::with_storage(provider.clone(), storage.clone())
            .with_context(context)
            .generate_referenced(reference, "run", CancellationToken::new(), None)
            .await
            .unwrap_err();
        assert_eq!(error.kind, kind);
        assert_eq!(
            compactor.calls.lock().unwrap().len(),
            usize::from(!protected_overflow)
        );
        assert!(provider.requests.lock().unwrap().is_empty());
        assert_eq!(storage.read("session").await.unwrap(), original);
    }
}

#[tokio::test]
async fn hidden_prior_tool_call_ids_are_still_checked_before_tool_dispatch() {
    let provider = Arc::new(SizingProvider {
        call_id: Some("old-call"),
        ..Default::default()
    });
    let context = ContextManager::new(
        automatic(Arc::new(RecordingCompactor::new("summary")), 1_024),
        provider.as_ref(),
    )
    .unwrap();
    let (original, reference) = pending_with_old_turns(&context);
    let storage = Arc::new(MemorySessionStorage::default());
    storage.create(original.clone()).await.unwrap();
    let error = LlmActivities::with_storage(provider.clone(), storage.clone())
        .with_context(context)
        .generate_referenced(reference, "run", CancellationToken::new(), None)
        .await
        .unwrap_err();
    assert_eq!(error.kind, ModelErrorKind::Protocol);
    assert_eq!(
        error.message,
        "provider response conflicts with canonical turn history"
    );
    assert!(
        provider.requests.lock().unwrap()[0]
            .history
            .entries
            .iter()
            .all(|entry| entry.message.tool_calls().all(|call| call.id != "old-call"))
    );
    assert_eq!(storage.read("session").await.unwrap().turns, original.turns);
}

struct IndexedContextStorage {
    state: StoredSession,
    read_error: bool,
}

#[async_trait::async_trait]
impl SessionStorage for IndexedContextStorage {
    async fn read(&self, _: &str) -> StorageResult<StoredSession> {
        Ok(self.state.clone())
    }

    async fn read_model_transcript(
        &self,
        id: &str,
    ) -> StorageResult<rusty_bot_session::ModelTranscript> {
        let mut session = self.read(id).await?;
        session.turns.retain(|turn| turn.id >= 3);
        Ok(rusty_bot_session::ModelTranscript {
            session,
            earlier_calls_indexed: true,
        })
    }

    async fn has_prior_tool_call(
        &self,
        id: &str,
        turn: u64,
        candidate: &HistoryEntry,
    ) -> StorageResult<bool> {
        assert_eq!((id, turn), ("session", 5));
        if self.read_error {
            return Err(StorageError::Backend("private index error".into()));
        }
        Ok(candidate
            .message
            .tool_calls()
            .any(|call| call.id == "old-call"))
    }

    async fn create(&self, _: StoredSession) -> StorageResult<StoredSession> {
        panic!("an indexed model read cannot create a session")
    }
    async fn change(&self, _: &str, _: SessionChange) -> StorageResult<StoredSession> {
        panic!("a fitting saved projection does not need a checkpoint write")
    }
}

#[tokio::test]
async fn model_checks_omitted_tool_ids_and_fails_closed_if_the_index_is_unavailable() {
    for (call, index_error, expected) in [
        (
            "old-call",
            false,
            Some("provider response conflicts with canonical turn history"),
        ),
        ("new-call", false, None),
        (
            "new-call",
            true,
            Some("prior tool call IDs could not be checked"),
        ),
    ] {
        let provider = Arc::new(SizingProvider {
            call_id: Some(call),
            ..Default::default()
        });
        let context = ContextManager::new(
            automatic(Arc::new(RecordingCompactor::new("not needed")), 2_048),
            provider.as_ref(),
        )
        .unwrap();
        let (mut state, _) = pending_with_old_turns(&context);
        finish(&mut state, 4, "answered");
        begin(&mut state, 5, "next question");
        let reference = begin_draft(&mut state, 5, vec![PingTool.spec()]);
        state
            .apply(&SessionChange::SaveContextCheckpoint {
                run_id: "run".into(),
                turn_id: 5,
                message_id: reference.message_id.clone(),
                expected_through_turn_id: None,
                checkpoint: ContextCheckpoint {
                    through_turn_id: 3,
                    summary: "older context".into(),
                },
            })
            .unwrap();
        let storage = Arc::new(IndexedContextStorage {
            state,
            read_error: index_error,
        });
        let got = LlmActivities::with_storage(provider, storage)
            .with_context(context)
            .generate_referenced(reference, "run", CancellationToken::new(), None)
            .await;
        if let Some(message) = expected {
            let error = got.unwrap_err();
            assert_eq!(
                (error.kind, error.message.as_str()),
                (ModelErrorKind::Protocol, message)
            );
        } else {
            assert_eq!(got.unwrap().message.tool_calls().next().unwrap().id, call);
        }
    }
}

struct CheckpointFault(MemorySessionStorage);

#[async_trait::async_trait]
impl SessionStorage for CheckpointFault {
    async fn create(&self, session: StoredSession) -> StorageResult<StoredSession> {
        self.0.create(session).await
    }
    async fn read(&self, id: &str) -> StorageResult<StoredSession> {
        self.0.read(id).await
    }
    async fn change(&self, id: &str, change: SessionChange) -> StorageResult<StoredSession> {
        if matches!(change, SessionChange::SaveContextCheckpoint { .. }) {
            return Err(StorageError::Backend("private backend detail".into()));
        }
        self.0.change(id, change).await
    }
}

#[tokio::test]
async fn checkpoint_must_be_acknowledged_before_chat() {
    let provider = Arc::new(SizingProvider::default());
    let context = ContextManager::new(
        automatic(Arc::new(RecordingCompactor::new("summary")), 1_024),
        provider.as_ref(),
    )
    .unwrap();
    let (original, reference) = pending_with_old_turns(&context);
    let storage = Arc::new(CheckpointFault(MemorySessionStorage::default()));
    storage.create(original.clone()).await.unwrap();
    let error = LlmActivities::with_storage(provider.clone(), storage.clone())
        .with_context(context)
        .generate_referenced(reference, "run", CancellationToken::new(), None)
        .await
        .unwrap_err();
    assert_eq!(error.message, "context checkpoint could not be committed");
    assert!(provider.requests.lock().unwrap().is_empty());
    assert_eq!(storage.read("session").await.unwrap(), original);
}

#[tokio::test]
async fn model_compactor_uses_bounded_visible_previews_with_no_tools() {
    use rusty_bot_session::MAX_CONTEXT_SUMMARY_BYTES;
    let provider = Arc::new(SizingProvider::default());
    let context = ContextManager::new(
        automatic(Arc::new(RecordingCompactor::new("unused")), 1_024),
        provider.as_ref(),
    )
    .unwrap();
    let (original, _) = pending_with_old_turns(&context);
    let mut entries = original.turns[0].completed_entries().unwrap();
    let ConversationMessage::Assistant { content } = &mut entries[1].message else {
        panic!("assistant fixture")
    };
    let ContentBlock::ToolCall { call } = &mut content[0] else {
        panic!("tool call fixture")
    };
    call.arguments = json!({"private_argument": "not for the summary model"});
    content.push(ContentBlock::Reasoning {
        text: "private thinking".into(),
    });
    let turns = [CompactionTurn {
        turn_id: 1,
        entries,
    }];
    let previous = ContextCheckpoint {
        through_turn_id: 0,
        summary: "carry forward".into(),
    };
    let input = || CompactionInput {
        plan: CompactionPlan {
            reason: CompactionReason::Proactive,
            previous_cut: None,
            proposed_cut: rusty_bot_session::ContextCut {
                turn_id: 1,
                end: rusty_bot_session::ContextCutEnd::CompletedTurn,
            },
            retained: &[],
            input_limit: 1024,
        },
        previous: Some(&previous),
        turns: &turns,
        max_summary_bytes: MAX_CONTEXT_SUMMARY_BYTES,
        max_summary_tokens: 500,
    };
    let compactor = ModelCompactor::new(provider.clone()).with_revision("summary-v2");
    assert_eq!(compactor.revision(), "summary-v2");
    assert_eq!(
        compactor
            .compact(input(), CancellationToken::new())
            .await
            .unwrap(),
        "done"
    );
    {
        let requests = provider.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].tools.is_empty());
        let preview = requests[0].history.entries[1].message.text_only().unwrap();
        for retained in [
            "carry forward",
            "preview clipped",
            "tool call: ping",
            "historical outcome",
            "old answer",
        ] {
            assert!(preview.contains(retained), "missing {retained}");
        }
        assert!(preview.len() < 5_000);
        assert!(!preview.contains("private thinking"));
        assert!(!preview.contains("private_argument"));
    }
    let truncated = ModelCompactor::new(Arc::new(SizingProvider {
        finish_reason: Some(FinishReason::Length),
        ..Default::default()
    }));
    assert_eq!(
        truncated
            .compact(input(), CancellationToken::new())
            .await
            .unwrap_err()
            .kind,
        ModelErrorKind::Protocol
    );
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert_eq!(
        compactor.compact(input(), cancel).await.unwrap_err().kind,
        ModelErrorKind::Cancelled
    );
    assert_eq!(provider.requests.lock().unwrap().len(), 1);
}

#[test]
fn off_decodes_old_inputs_and_keeps_the_legacy_close_payload() {
    let provider = SizingProvider::default();
    assert!(
        ContextManager::new(ContextPolicy::Off, &provider)
            .unwrap()
            .settings()
            .is_none()
    );
    let input: SessionInput =
        serde_json::from_value(json!({"session_id":"old", "idle_timeout_ms":1000})).unwrap();
    assert!(input.context.is_none());
    assert!(
        serde_json::to_value(input)
            .unwrap()
            .get("context")
            .is_none()
    );
    let snapshot = SessionSnapshot {
        closing: true,
        ..Default::default()
    };
    let old_payload = serde_json::to_value(&snapshot).unwrap();
    let result: ExecutionResult = serde_json::from_value(old_payload.clone()).unwrap();
    assert_eq!(result.snapshot, snapshot);
    assert_eq!(result.closed_through, None);
    assert_eq!(serde_json::to_value(result).unwrap(), old_payload);
}

#[path = "context_adaptive_tests.rs"]
mod adaptive;
#[path = "context_quality_tests.rs"]
mod quality;
#[path = "context_recovery_tests.rs"]
mod recovery;
#[path = "context_temporal_tests.rs"]
mod temporal;
