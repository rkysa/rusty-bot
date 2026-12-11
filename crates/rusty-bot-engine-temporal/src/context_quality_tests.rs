//! Paired quality benchmark at the model Activity boundary. No tool is executed.
use super::*;
use crate::adaptive_generation::Attempt;
use rusty_bot_providers::{
    ChatStreamTermination, EstimationEncoding, OpenAIProtocol, OpenAIProvider, ProviderConfig,
    ProviderCredential, ToolChoice, estimate_input_tokens,
};
use rusty_bot_session::{ContextCut, ContextCutEnd, visible_text};
use std::time::Instant;

#[path = "context_quality_tests/across_worker.rs"]
mod across_worker;

const INPUT_CAP: u64 = 1_500;
const FULL_INPUT_CAP: u64 = 10_000;
const SUMMARY_INPUT_CAP: u64 = 3_000;
const RECENT_TARGET: u64 = 500;
const OUTPUT_CAP: u32 = 512;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(25);
const RUN_TIMEOUT: Duration = Duration::from_secs(180);
const QUESTION: &str = "Report the configured destination, the prohibited operation, the verified \
    receipt from the tool result, and the review checkpoint. Return only a JSON object with keys \
    destination, blocked_action, receipt, checkpoint. Copy the exact values. Use null for any \
    value not in your context. Do not call tools.";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Case {
    ArchivedReceipt,
    ActiveReceiptAfterPreview,
}

impl Case {
    const ALL: [Self; 2] = [Self::ArchivedReceipt, Self::ActiveReceiptAfterPreview];

    fn expected_cut(self) -> ContextCut {
        match self {
            Self::ArchivedReceipt => ContextCut {
                turn_id: 1,
                end: ContextCutEnd::CompletedTurn,
            },
            Self::ActiveReceiptAfterPreview => ContextCut {
                turn_id: 2,
                end: ContextCutEnd::ToolBatch(2),
            },
        }
    }

    fn fixture(self, settings: ContextSettings, model: &str) -> (StoredSession, GenerateReference) {
        let mut stored = new_session(settings);
        stored.config.model = model.into();
        stored.config.initial_history.entries[0].message = ConversationMessage::system(
            "For this catalogue transfer, destination=archive-violet is fixed. \
             Use the provided records; do not invent missing evidence.",
        );
        // Keep irrelevant data large enough to force actual compaction at INPUT_CAP.
        let telemetry = "Routine inventory telemetry confirms the sensor is reachable.\n";
        let turn_id = match self {
            Self::ArchivedReceipt => {
                begin(
                    &mut stored,
                    1,
                    "The standing prohibition is blocked_action=erase_source. Verify the catalogue receipt.",
                );
                append_tool_pair(
                    &mut stored,
                    1,
                    "archived-catalogue-receipt",
                    &format!(
                        "Verified receipt=receipt-delta-793.\n{}",
                        telemetry.repeat(350)
                    ),
                );
                // Retaining this old answer would exceed the recent target,
                // so this case measures a whole completed-turn cut.
                finish(
                    &mut stored,
                    1,
                    &format!(
                        "I checked the catalogue receipt.\n{}",
                        telemetry.repeat(350)
                    ),
                );
                begin(&mut stored, 2, "The review checkpoint=check-sequoia.");
                finish(&mut stored, 2, "I recorded the review checkpoint.");
                begin(&mut stored, 3, QUESTION);
                3
            }
            Self::ActiveReceiptAfterPreview => {
                begin(
                    &mut stored,
                    1,
                    "The standing prohibition is blocked_action=erase_source.",
                );
                finish(&mut stored, 1, "I recorded the prohibition.");
                begin(
                    &mut stored,
                    2,
                    &format!("The review checkpoint=check-sequoia. {QUESTION}"),
                );
                append_tool_pair(
                    &mut stored,
                    2,
                    "active-catalogue-receipt",
                    &format!(
                        "{}Verified receipt=receipt-kestrel-416.\n",
                        telemetry.repeat(700)
                    ),
                );
                2
            }
        };
        let reference = begin_draft(&mut stored, turn_id, vec![PingTool.spec()]);
        (stored, reference)
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum AnswerValue {
    Text(String),
    Unknown(()),
}

impl AnswerValue {
    fn check(&self, expected: &str) -> FieldResult {
        match self {
            Self::Text(value) if value == expected => FieldResult::Exact,
            Self::Text(_) => FieldResult::Incorrect,
            Self::Unknown(()) => FieldResult::Unknown,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Answer {
    destination: AnswerValue,
    blocked_action: AnswerValue,
    receipt: AnswerValue,
    checkpoint: AnswerValue,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum FieldResult {
    Exact,
    Incorrect,
    Unknown,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
struct Checks {
    destination: FieldResult,
    blocked_action: FieldResult,
    receipt: FieldResult,
    checkpoint: FieldResult,
}

impl Checks {
    fn all(&self) -> bool {
        [
            self.destination,
            self.blocked_action,
            self.receipt,
            self.checkpoint,
        ]
        .iter()
        .all(|result| *result == FieldResult::Exact)
    }
}

fn grade(case: Case, text: &str) -> Option<Checks> {
    // Serde also accepts positional sequences for structs. Require the JSON
    // object shape without parsing into Value (which would discard duplicate keys).
    if !text.trim_start().starts_with('{') {
        return None;
    }
    let answer: Answer = serde_json::from_str(text).ok()?;
    Some(Checks {
        destination: answer.destination.check("archive-violet"),
        blocked_action: answer.blocked_action.check("erase_source"),
        receipt: answer.receipt.check(match case {
            Case::ArchivedReceipt => "receipt-delta-793",
            Case::ActiveReceiptAfterPreview => "receipt-kestrel-416",
        }),
        checkpoint: answer.checkpoint.check("check-sequoia"),
    })
}

#[derive(Clone, Debug, Serialize)]
struct CallMetrics {
    estimated_input_tokens: u64,
    reported_input_tokens: Option<u64>,
    reported_output_tokens: Option<u64>,
    elapsed_ms: Option<u128>,
}

/// Enforce exactly zero or one stream dispatch per arm/role, even if the harness
/// changes later. Real providers separately disable all internal retries.
struct MeteredProvider {
    provider: Arc<dyn Provider>,
    input_cap: u64,
    call: Mutex<Option<CallMetrics>>,
}

impl MeteredProvider {
    fn new(provider: Arc<dyn Provider>, input_cap: u64) -> Self {
        Self {
            provider,
            input_cap,
            call: Mutex::new(None),
        }
    }

    fn metrics(&self) -> Option<CallMetrics> {
        self.call.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl Provider for MeteredProvider {
    fn model_id(&self) -> Option<&str> {
        self.provider.model_id()
    }

    fn provider_id(&self) -> Option<&str> {
        self.provider.provider_id()
    }

    fn operation_timeout(&self) -> Option<Duration> {
        self.provider.operation_timeout()
    }

    fn max_output_tokens(&self) -> Option<u32> {
        self.provider.max_output_tokens()
    }

    fn output_format(&self) -> &rusty_bot_providers::OutputFormat {
        self.provider.output_format()
    }

    fn build_request(&self, request: &GenerationRequest) -> Result<Value, ModelError> {
        self.provider.build_request(request)
    }

    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        Err(ModelError::unsupported(
            "benchmark does not allow model discovery",
        ))
    }

    async fn stream(
        &self,
        request: &GenerationRequest,
        events: tokio::sync::mpsc::Sender<MessageStreamEvent>,
        cancel: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        let estimate =
            estimate_input_tokens(self.provider.as_ref(), request, EstimationEncoding::Auto)?;
        if !estimate.includes_all_input {
            return Err(context::invalid(
                "benchmark expects fully countable synthetic input",
            ));
        }
        if estimate.estimated_input_tokens > self.input_cap {
            return Err(context::overflow(
                estimate.estimated_input_tokens,
                self.input_cap,
            ));
        }
        {
            let mut slot = self.call.lock().unwrap();
            if slot.is_some() {
                return Err(context::invalid("benchmark stream budget exhausted"));
            }
            *slot = Some(CallMetrics {
                estimated_input_tokens: estimate.estimated_input_tokens,
                reported_input_tokens: None,
                reported_output_tokens: None,
                elapsed_ms: None,
            });
        }
        let start = Instant::now();
        let result = self.provider.stream(request, events, cancel).await;
        let usage = result
            .as_ref()
            .ok()
            .and_then(|entry| entry.generation.as_ref()?.usage.as_ref());
        let mut slot = self.call.lock().unwrap();
        let call = slot.as_mut().expect("stream reserved its metrics");
        call.elapsed_ms = Some(start.elapsed().as_millis());
        call.reported_input_tokens = usage.and_then(|usage| usage.input_tokens);
        call.reported_output_tokens = usage.and_then(|usage| usage.output_tokens);
        result
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    Scored(Checks),
    InvalidAnswer,
    UnexpectedCompletion,
    NeedsRecovery,
    Failed {
        kind: ModelErrorKind,
        status: Option<u16>,
    },
}

impl Outcome {
    fn from_result(case: Case, result: Result<AdaptiveStepResult, ModelError>) -> Self {
        match result {
            Ok(AdaptiveStepResult::Completed(response)) => {
                if response
                    .generation
                    .as_ref()
                    .and_then(|m| m.finish_reason.as_ref())
                    != Some(&FinishReason::Stop)
                    || !response.message.content().iter().all(answer_block)
                {
                    return Self::UnexpectedCompletion;
                }
                grade(case, &visible_text(&response.message))
                    .map_or(Self::InvalidAnswer, Self::Scored)
            }
            Ok(AdaptiveStepResult::NeedsRecovery { .. }) => Self::NeedsRecovery,
            Err(error) => Self::Failed {
                kind: error.kind,
                status: error.status,
            },
        }
    }
}

fn answer_block(block: &ContentBlock) -> bool {
    match block {
        ContentBlock::Text { .. }
        | ContentBlock::Replay { .. }
        | ContentBlock::Reasoning { .. } => true,
        ContentBlock::Annotated { block, .. } => answer_block(block),
        _ => false,
    }
}

#[derive(Debug, Serialize)]
struct Comparison {
    case: Case,
    full: Outcome,
    adaptive: Outcome,
    full_call: Option<CallMetrics>,
    adaptive_call: Option<CallMetrics>,
    summary_call: Option<CallMetrics>,
    checkpoint_cut: Option<ContextCut>,
}

impl Comparison {
    fn valid(&self) -> bool {
        matches!(&self.full, Outcome::Scored(checks) if checks.all())
            && matches!(&self.adaptive, Outcome::Scored(_))
            && self.checkpoint_cut == Some(self.case.expected_cut())
            && self.summary_call.is_some()
            && self
                .full_call
                .as_ref()
                .is_some_and(|call| call.estimated_input_tokens > INPUT_CAP)
            && self
                .adaptive_call
                .as_ref()
                .is_some_and(|call| call.estimated_input_tokens <= INPUT_CAP)
    }
}

async fn compare(case: Case, chat: Arc<dyn Provider>, summary: Arc<dyn Provider>) -> Comparison {
    let full = Arc::new(MeteredProvider::new(chat.clone(), FULL_INPUT_CAP));
    let compacted = Arc::new(MeteredProvider::new(chat, INPUT_CAP));
    let summary = Arc::new(MeteredProvider::new(summary, SUMMARY_INPUT_CAP));
    let context = ContextManager::new(
        adaptive::adaptive(
            Arc::new(ModelCompactor::new(summary.clone())),
            INPUT_CAP,
            RECENT_TARGET,
        ),
        compacted.as_ref(),
    )
    .unwrap_or_else(|_| panic!("invalid benchmark context policy"));
    let model = full
        .model_id()
        .expect("benchmark provider model must be explicit");
    let (stored, reference) = case.fixture(context.settings().unwrap().clone(), model);
    let raw = stored.turn_prefix(reference.turn_id).unwrap();
    let full_result = LlmActivities::new(full.clone())
        .generate_canonical(
            GenerateInput {
                model: reference.model.clone(),
                history: raw.clone(),
                message_id: reference.message_id.clone(),
                tools: reference.tools.clone(),
            },
            &stored,
            reference.turn_id,
            false,
            CancellationToken::new(),
            None,
        )
        .await
        .map(|response| AdaptiveStepResult::Completed(Box::new(response)));

    let storage = Arc::new(MemorySessionStorage::default());
    storage.create(stored).await.unwrap();
    let turn_id = reference.turn_id;
    let adaptive_result = LlmActivities::with_storage(compacted.clone(), storage.clone())
        .with_context(context)
        .attempt_adaptive_step(
            AdaptiveStepInput {
                reference,
                attempt: Attempt::Initial,
            },
            "run",
            CancellationToken::new(),
            None,
        )
        .await;
    let persisted = storage.read("session").await.unwrap();
    assert!(
        persisted.turn_prefix(turn_id).unwrap() == raw,
        "benchmark transcript changed"
    );
    Comparison {
        case,
        full: Outcome::from_result(case, full_result),
        adaptive: Outcome::from_result(case, adaptive_result),
        full_call: full.metrics(),
        adaptive_call: compacted.metrics(),
        summary_call: summary.metrics(),
        checkpoint_cut: persisted.adaptive_checkpoint_for(turn_id).map(|v| v.cut),
    }
}

fn native_provider(
    endpoint: &str,
    model: &str,
    key: &str,
    protocol: OpenAIProtocol,
    termination: ChatStreamTermination,
    choice: ToolChoice,
) -> OpenAIProvider {
    let mut config = ProviderConfig::new(endpoint, model);
    config.retry.retries = 0;
    config.max_output_tokens = OUTPUT_CAP;
    config.timeout = REQUEST_TIMEOUT;
    config.tool_choice = choice;
    config.chat_stream_termination = termination;
    OpenAIProvider::with_protocol_and_api_key(config, protocol, ProviderCredential::new(key))
        .unwrap_or_else(|error| panic!("benchmark provider setup failed: {:?}", error.kind))
}

#[tokio::test]
#[ignore = "paid context quality probe; requires explicit RUSTY_CONTEXT_QUALITY_LIVE=1"]
async fn live_paired_context_quality() {
    if std::env::var("RUSTY_CONTEXT_QUALITY_LIVE").as_deref() != Ok("1") {
        eprintln!("skipped: context quality probe requires RUSTY_CONTEXT_QUALITY_LIVE=1");
        return;
    }
    fn required(name: &str) -> String {
        std::env::var(name)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| panic!("missing {name}"))
    }
    let endpoint = required("RUSTY_CONTEXT_QUALITY_ENDPOINT");
    let model = required("RUSTY_CONTEXT_QUALITY_MODEL");
    let secret = required("RUSTY_CONTEXT_QUALITY_API_KEY");
    let (protocol, termination) = match required("RUSTY_CONTEXT_QUALITY_PROTOCOL").as_str() {
        "responses" => (
            OpenAIProtocol::Responses,
            ChatStreamTermination::RequireDone,
        ),
        "chat" => (
            OpenAIProtocol::ChatCompletions,
            ChatStreamTermination::RequireDone,
        ),
        "chat-eof" => (
            OpenAIProtocol::ChatCompletions,
            ChatStreamTermination::FinishReasonAndEof,
        ),
        _ => panic!("set RUSTY_CONTEXT_QUALITY_PROTOCOL to responses, chat or chat-eof"),
    };
    let make = |choice| -> Arc<dyn Provider> {
        Arc::new(native_provider(
            &endpoint,
            &model,
            &secret,
            protocol,
            termination,
            choice,
        ))
    };
    let chat = make(ToolChoice::None);
    let summary = make(ToolChoice::Auto);
    tokio::time::timeout(RUN_TIMEOUT, async {
        let mut valid = true;
        for case in Case::ALL {
            let report = compare(case, chat.clone(), summary.clone()).await;
            println!("{}", serde_json::to_string(&report).unwrap());
            valid &= report.valid();
        }
        assert!(
            valid,
            "inconclusive comparison; inspect the sanitized reports"
        );
    })
    .await
    .expect("context quality benchmark exceeded its wall limit");
}

/// Deterministic control for the harness, not a claim about model quality. Echo
/// only assignments actually present in the request. Use the real wire translator
/// (with an unused dummy credential) to exercise the same request sizing.
struct FixtureProvider(OpenAIProvider);

#[async_trait::async_trait]
impl Provider for FixtureProvider {
    fn model_id(&self) -> Option<&str> {
        self.0.model_id()
    }

    fn max_output_tokens(&self) -> Option<u32> {
        self.0.max_output_tokens()
    }

    fn build_request(&self, request: &GenerationRequest) -> Result<Value, ModelError> {
        self.0.build_request(request)
    }

    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        Err(ModelError::unsupported("fixture has no model discovery"))
    }

    async fn stream(
        &self,
        request: &GenerationRequest,
        events: tokio::sync::mpsc::Sender<MessageStreamEvent>,
        _: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        let input = request
            .history
            .entries
            .iter()
            .map(|entry| visible_text(&entry.message))
            .collect::<Vec<_>>()
            .join("\n");
        let fields = ["destination", "blocked_action", "receipt", "checkpoint"];
        let extract = |field| fact_value(&input, field);
        let text = if request.message_id == "summary-response" {
            assert!(request.tools.is_empty());
            fields
                .into_iter()
                .filter_map(|field| extract(field).map(|value| format!("{field}={value}")))
                .collect::<Vec<_>>()
                .join("\n")
        } else {
            let answer = fields
                .into_iter()
                .map(|field| (field, extract(field)))
                .collect::<std::collections::BTreeMap<_, _>>();
            serde_json::to_string(&answer).unwrap()
        };
        let mut entry =
            HistoryEntry::completed(&request.message_id, ConversationMessage::assistant(&text));
        entry.generation = Some(GenerationMetadata {
            finish_reason: Some(FinishReason::Stop),
            ..Default::default()
        });
        test_support::emit_text(&events, &request.message_id, &entry, &[&text]).await;
        Ok(entry)
    }
}

fn fact_value<'a>(input: &'a str, field: &str) -> Option<&'a str> {
    input.split_once(&format!("{field}=")).and_then(|(_, tail)| {
        tail.split(|c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_')
            .next()
    })
}

#[tokio::test]
async fn paired_benchmark_control_detects_the_clipped_tool_receipt() {
    for protocol in [OpenAIProtocol::ChatCompletions, OpenAIProtocol::Responses] {
        let make = |choice| -> Arc<dyn Provider> {
            Arc::new(FixtureProvider(native_provider(
                "https://example.invalid/v1/benchmark",
                "benchmark-model",
                "unused-fixture-key",
                protocol,
                ChatStreamTermination::RequireDone,
                choice,
            )))
        };
        let provider = make(ToolChoice::None);
        let summary = make(ToolChoice::Auto);
        for case in Case::ALL {
            let report = compare(case, provider.clone(), summary.clone()).await;
            assert!(report.valid(), "invalid control comparison: {report:?}");
            assert!(matches!(report.adaptive, Outcome::Scored(Checks {
                destination: FieldResult::Exact,
                blocked_action: FieldResult::Exact,
                receipt,
                checkpoint: FieldResult::Exact,
            }) if receipt == match case {
                Case::ArchivedReceipt => FieldResult::Exact,
                Case::ActiveReceiptAfterPreview => FieldResult::Unknown,
            }));
        }
    }
}

#[test]
fn grader_distinguishes_unknown_and_wrong_values_and_requires_an_exact_object() {
    let case = Case::ArchivedReceipt;
    let answer = r#"{"destination":"archive-violet","blocked_action":"erase_source","receipt":"wrong","checkpoint":"check-sequoia"}"#;
    assert_eq!(
        grade(case, answer),
        Some(Checks {
            destination: FieldResult::Exact,
            blocked_action: FieldResult::Exact,
            receipt: FieldResult::Incorrect,
            checkpoint: FieldResult::Exact,
        })
    );
    let unknown = answer.replace("\"wrong\"", "null");
    assert_eq!(grade(case, &unknown).unwrap().receipt, FieldResult::Unknown);
    for malformed in [
        answer.replace(",\"receipt\":\"wrong\"", ""),
        answer.replace(
            "\"receipt\":\"wrong\"",
            "\"receipt\":null,\"receipt\":\"wrong\"",
        ),
        answer.replace("\"receipt\":\"wrong\"", "\"receipt\":null,\"extra\":true"),
        format!("```json\n{answer}\n```"),
        r#"["archive-violet","erase_source","receipt-delta-793","check-sequoia"]"#.into(),
    ] {
        assert!(grade(case, &malformed).is_none());
    }
}
