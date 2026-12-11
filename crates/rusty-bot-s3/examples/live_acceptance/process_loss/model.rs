//! No-network control for the process-loss fixture. It uses the native Chat
//! translator for sizing, but its streaming implementation never sends HTTP.
use super::{
    rounds,
    scenario::{Round, FACTS, RECALL, SEED},
    CRASH_BYTES, CRASH_PATH,
};
use rusty_bot_engine_temporal::{
    BlockStart, ContentBlock, ConversationMessage, EngineResult, FinishReason, GenerationMetadata,
    HistoryEntry, MessageStreamEvent, MessageStreamPayload, ToolInvocation,
};
use rusty_bot_providers::{
    DiscoveryRequest, GenerationRequest, ModelError, ModelPage, OpenAIProtocol, OpenAIProvider,
    Provider, ProviderConfig, ProviderCredential,
};
use serde_json::{json, Map, Value};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub(super) const SCRIPTED_ID: &str = "scripted-process-loss";

pub(super) fn scripted() -> EngineResult<Arc<dyn Provider>> {
    let mut cfg = ProviderConfig::new("http://127.0.0.1:1/v1/chat/completions", SCRIPTED_ID);
    cfg.max_output_tokens = 1400;
    Ok(Arc::new(Scripted(
        OpenAIProvider::with_protocol_and_api_key(
            cfg,
            OpenAIProtocol::ChatCompletions,
            ProviderCredential::new("unused-local-fixture"),
        )?,
    )))
}

struct Scripted(OpenAIProvider);

#[async_trait::async_trait]
impl Provider for Scripted {
    fn model_id(&self) -> Option<&str> {
        self.0.model_id()
    }
    fn provider_id(&self) -> Option<&str> {
        self.0.provider_id()
    }
    fn max_output_tokens(&self) -> Option<u32> {
        self.0.max_output_tokens()
    }
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
    }
    fn max_wire_attempts(&self) -> Option<u32> {
        Some(0)
    }
    fn build_request(&self, req: &GenerationRequest) -> Result<Value, ModelError> {
        self.0.build_request(req)
    }
    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        Err(ModelError::unsupported(
            "scripted fixture does not discover models",
        ))
    }
    async fn stream(
        &self,
        req: &GenerationRequest,
        events: mpsc::Sender<MessageStreamEvent>,
        cancel: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        let message = if req.message_id == "summary-response" {
            // Keep only facts that actually occur in the input, never add an
            // answer from the oracle. This is a wiring check, not model quality.
            let present = facts_in(req);
            let text = std::iter::once("Completed inventory work and confirmed tool effects.")
                .chain(present.into_iter().flatten())
                .collect::<Vec<_>>()
                .join("\n");
            ConversationMessage::assistant(text)
        } else {
            plan(req)?
        };
        let reason = if message.tool_calls().next().is_some() {
            FinishReason::ToolCalls
        } else {
            FinishReason::Stop
        };
        let mut response = HistoryEntry::completed(&req.message_id, message);
        response.generation = Some(GenerationMetadata {
            finish_reason: Some(reason),
            ..Default::default()
        });
        use MessageStreamPayload as P;
        let frames = std::iter::once(P::Start)
            .chain(
                response
                    .message
                    .content()
                    .iter()
                    .enumerate()
                    .flat_map(|(index, block)| {
                        [
                            P::BlockStart {
                                index,
                                block: BlockStart::Complete {
                                    block: block.clone(),
                                },
                            },
                            P::BlockEnd { index },
                        ]
                    }),
            )
            .chain(std::iter::once(P::Completed {
                response: Box::new(response.clone()),
            }));
        for (n, event) in frames.enumerate() {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(ModelError::cancelled()),
                result = events.send(MessageStreamEvent {
                    message_id: req.message_id.clone(), sequence: n as u64 + 1, event,
                }) => result.map_err(|_| ModelError::protocol("scripted stream receiver closed"))?,
            }
        }
        Ok(response)
    }
}

fn facts_in(req: &GenerationRequest) -> [Option<&'static str>; FACTS.len()] {
    let preview = req
        .history
        .entries
        .iter()
        .map(|entry| rusty_bot_session::visible_text(&entry.message))
        .collect::<Vec<_>>()
        .join("\n");
    FACTS.map(|(_, value)| preview.contains(value).then_some(value))
}

fn unexpected() -> ModelError {
    ModelError::protocol("unexpected scripted process-loss model request or receipt")
}

fn plan(req: &GenerationRequest) -> Result<ConversationMessage, ModelError> {
    let mut entries = req.history.entries.iter().rev();
    let mut receipts = Vec::new();
    let prompt = loop {
        let entry = entries.next().ok_or_else(unexpected)?;
        match &entry.message {
            msg @ ConversationMessage::User { .. } => {
                break msg.text_only().map_err(|_| unexpected())?
            }
            msg @ ConversationMessage::Tool {
                is_error: false, ..
            } => {
                receipts.push(msg.text_only().map_err(|_| unexpected())?);
            }
            ConversationMessage::Tool { is_error: true, .. } => return Err(unexpected()),
            _ => {}
        }
    };
    // Step identity is from the SDK, not in user content. It is stable across
    // process replacement and cannot be confused with retained older receipts.
    let step = req
        .message_id
        .rsplit_once(":step:")
        .and_then(|(_, step)| step.parse::<usize>().ok())
        .ok_or_else(unexpected)?;
    let calls = |tools: &[(&str, Value)]| ConversationMessage::Assistant {
        content: tools
            .iter()
            .enumerate()
            .map(|(i, (name, args))| ContentBlock::ToolCall {
                call: ToolInvocation {
                    id: format!("{i}-{}", req.message_id),
                    name: (*name).into(),
                    arguments: args.clone(),
                },
            })
            .collect(),
    };
    let reply = |text: &str| Ok(ConversationMessage::assistant(text));
    if prompt == SEED && step == 0 {
        return reply("ACK");
    }
    if prompt == RECALL && step == 0 {
        let obj: Map<_, _> = FACTS
            .iter()
            .zip(facts_in(req))
            .map(|((key, _), value)| ((*key).into(), json!(value)))
            .collect();
        return reply(&Value::Object(obj).to_string());
    }
    if prompt.starts_with("Save this exact single line") {
        let bytes = std::str::from_utf8(CRASH_BYTES).map_err(|_| unexpected())?;
        return match step {
            0 => Ok(calls(&[(
                "write",
                json!({"path":CRASH_PATH,"content":bytes}),
            )])),
            2 => Ok(calls(&[("read", json!({"path":CRASH_PATH}))])),
            4 if receipts.first().is_some_and(|value| value == bytes) => {
                reply("CHECKPOINT-VERIFIED")
            }
            _ => Err(unexpected()),
        };
    }
    let round = rounds()
        .find(|n| {
            prompt.starts_with(&format!(
                "Run Sable depot inventory reconciliation for round {n}."
            ))
        })
        .ok_or_else(unexpected)?;
    let [(opening, _), (movements, _)] = Round(round).files();
    let path = super::report_path(round);
    match step {
        0 => Ok(calls(&[
            ("read", json!({"path":opening})),
            ("read", json!({"path":movements})),
        ])),
        3 => {
            let value = |label: &str| {
                receipts
                    .iter()
                    .flat_map(|content| content.lines())
                    .find_map(|line| line.strip_prefix(label))
                    .and_then(|n| n.trim().parse::<i64>().ok())
                    .ok_or_else(unexpected)
            };
            let closing =
                value("opening units:")? - value("sold units:")? + value("received units:")?;
            let price = value("unit price in cents:")?;
            let threshold = value("reorder threshold:")?;
            let report = json!({"round": round, "closing":closing,"value_cents":closing * price,"reorder":closing < threshold});
            Ok(calls(&[(
                "write",
                json!({"path":path,"content":report.to_string()}),
            )]))
        }
        5 => Ok(calls(&[("read", json!({"path":path}))])),
        7 if receipts
            .first()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .is_some_and(|value| value["round"] == round) =>
        {
            reply("ROUND-OK")
        }
        _ => Err(unexpected()),
    }
}
