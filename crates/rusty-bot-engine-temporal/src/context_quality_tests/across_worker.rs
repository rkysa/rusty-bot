use super::*;
use crate::guard_acceptance;
use std::{fs, io::Write, path::PathBuf};

const MODEL: &str = "guard-fixture";
const TOOL: &str = "archive_catalogue";
const RECEIPT: &str = "receipt=receipt-delta-793";
const OLD_TELEMETRY: &str = "legacy telemetry data ";
const CAP: u64 = 1_600;
const FIELDS: [&str; 4] = ["destination", "blocked_action", "receipt", "checkpoint"];

struct Catalogue(PathBuf);

#[async_trait::async_trait]
impl Tool for Catalogue {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: TOOL.into(),
            description: "Archive a synthetic catalogue".into(),
            parameters: serde_json::json!({ "type": "object", "additionalProperties": false }),
        }
    }

    async fn execute(&self, arguments: Value, _: &ToolContext) -> Result<ToolOutput, ToolError> {
        assert_eq!(arguments, serde_json::json!({}));
        let mut artifact = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.0)
            .unwrap();
        writeln!(artifact, "{RECEIPT}").unwrap();
        artifact.sync_all().unwrap();
        Ok(ToolOutput {
            content: vec![ContentBlock::text(format!(
                "Verified {RECEIPT}.\n{}",
                OLD_TELEMETRY.repeat(270)
            ))],
            details: None,
            is_error: false,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Original,
    Replacement,
    Fallback,
}

struct ProjectedModel {
    role: Role,
    scripted: FixtureProvider,
    recall_wires: Mutex<Vec<Value>>,
}

impl ProjectedModel {
    fn new(role: Role) -> Arc<Self> {
        Arc::new(Self {
            role,
            scripted: FixtureProvider(native_provider(
                "https://example.invalid/v1/guard-fixture",
                MODEL,
                "unused-fixture-key",
                if role == Role::Fallback {
                    OpenAIProtocol::Responses
                } else {
                    OpenAIProtocol::ChatCompletions
                },
                ChatStreamTermination::RequireDone,
                ToolChoice::Auto,
            )),
            recall_wires: Mutex::new(Vec::new()),
        })
    }

    fn assert_recall_projection(&self) {
        let wires = self.recall_wires.lock().unwrap();
        assert_eq!(wires.len(), 1);
        let key = if self.role == Role::Fallback {
            "input"
        } else {
            "messages"
        };
        let projection = wires[0][key].as_array().expect("native request history");
        let projection = serde_json::to_string(projection).unwrap();
        assert!(!projection.contains(OLD_TELEMETRY));
        let fields = FIELDS.map(|field| fact_value(&projection, field));
        assert_eq!(
            fields,
            [
                Some("archive-violet"),
                Some("erase_source"),
                Some("receipt-delta-793"),
                Some("check-sequoia")
            ]
        );
    }
}

#[async_trait::async_trait]
impl Provider for ProjectedModel {
    fn model_id(&self) -> Option<&str> {
        self.scripted.0.model_id()
    }
    fn provider_id(&self) -> Option<&str> {
        self.scripted.0.provider_id()
    }
    fn max_output_tokens(&self) -> Option<u32> {
        self.scripted.0.max_output_tokens()
    }
    fn max_wire_attempts(&self) -> Option<u32> {
        self.scripted.0.max_wire_attempts()
    }
    fn operation_timeout(&self) -> Option<Duration> {
        self.scripted.0.operation_timeout()
    }
    fn supports_checked_fallback(&self) -> bool {
        self.scripted.0.supports_checked_fallback()
    }
    fn build_request(&self, request: &GenerationRequest) -> Result<Value, ModelError> {
        self.scripted.build_request(request)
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
        cancel: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        use MessageStreamPayload as P;
        let last = &request.history.entries.last().unwrap().message;
        let text = last.text_only().unwrap();
        let id = &request.message_id;
        if text == QUESTION {
            self.recall_wires
                .lock()
                .unwrap()
                .push(self.build_request(request)?);
            if self.role == Role::Replacement {
                return Err(ModelError::new(
                    ModelErrorKind::Network,
                    "scripted pre-stream connection loss",
                    true,
                )
                .with_cause(ModelErrorCause::ConnectTimeout));
            }
            assert!(
                self.role == Role::Fallback,
                "recall must run after the restart"
            );
            return self.scripted.stream(request, events, cancel).await;
        }
        assert!(
            self.role == Role::Original,
            "replacement must not re-run earlier turns"
        );
        if text.starts_with("Archive the catalogue.") {
            let block = ContentBlock::ToolCall {
                call: ToolInvocation {
                    id: "catalogue-write".into(),
                    name: TOOL.into(),
                    arguments: serde_json::json!({}),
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
            return Ok(response);
        }
        if matches!(
            last,
            ConversationMessage::Tool {
                is_error: false,
                ..
            }
        ) {
            assert!(text.starts_with(&format!("Verified {RECEIPT}.")));
        } else {
            assert!(text.starts_with("The review checkpoint=check-sequoia."));
        }
        let response = HistoryEntry::completed(id, ConversationMessage::assistant("Recorded"));
        test_support::emit_text(&events, id, &response, &["Recorded"]).await;
        Ok(response)
    }
}

async fn host(
    options: EngineOptions,
    storage: Arc<MemorySessionStorage>,
    primary: Arc<ProjectedModel>,
    fallback: Arc<ProjectedModel>,
    artifact: PathBuf,
) -> Engine {
    let summary = Arc::new(FixtureProvider(native_provider(
        "https://example.invalid/v1/guard-summary",
        MODEL,
        "unused-fixture-key",
        OpenAIProtocol::ChatCompletions,
        ChatStreamTermination::RequireDone,
        ToolChoice::Auto,
    )));
    let reliability = Reliability::new(RunLimits::default())
        .with_fallback_for(
            "secondary",
            "fixture-v1",
            fallback,
            CAP,
            [FallbackCause::Connection],
        )
        .unwrap();
    Engine::connect(options, primary, storage)
        .await
        .unwrap()
        .with_tools(vec![Arc::new(Catalogue(artifact))])
        .unwrap()
        .with_agent_runtime(
            AgentRuntime::default()
                .with_reliability(reliability)
                .unwrap()
                .with_primary_provider_binding(
                    PrimaryProviderBinding::new("guard-catalogue", 1).unwrap(),
                ),
        )
        .unwrap()
        .with_admission_limits(AdmissionLimits::default())
        .unwrap()
        .with_context_policy(adaptive::adaptive(
            Arc::new(ModelCompactor::new(summary)),
            CAP,
            RECENT_TARGET,
        ))
        .unwrap()
        .with_rollover_policy(RolloverPolicy {
            max_turns: 2,
            max_history_events: 8_000,
        })
        .unwrap()
}

#[tokio::test]
#[ignore = "requires local Temporal; scripted providers and an isolated local artifact"]
async fn required_facts_survive_compaction_replacement_and_checked_fallback() {
    tokio::time::timeout(Duration::from_secs(60), Box::pin(async {
        let server = guard_acceptance::connect("projection-guard").await;
        let options = guard_acceptance::options(server.task_queue);
        let storage = Arc::new(MemorySessionStorage::default());
        let scratch = tempfile::tempdir().unwrap();
        let artifact = scratch.path().join("archived-catalogue");
        let primary = ProjectedModel::new(Role::Original);
        let fallback = ProjectedModel::new(Role::Fallback);
        let first = host(options.clone(), storage.clone(), primary, fallback.clone(), artifact.clone()).await;
        let session = first.start_session_with_history("catalogue".into(), MODEL.into(), ChatHistory {
            entries: vec![HistoryEntry::completed("instructions", ConversationMessage::system("The configured destination=archive-violet."))],
            ..Default::default()
        }).await.unwrap();
        let original_run = session.run_id();
        let mut successor = String::new();
        first.run_until(Box::pin(async {
            while storage.read(session.id()).await.unwrap().owner_run.is_none() {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            for (id, text) in [
                ("archive", format!("Archive the catalogue. blocked_action=erase_source.\n{}", "archive note ".repeat(175))),
                ("checkpoint", format!("The review checkpoint=check-sequoia.\n{}", "recent notes ".repeat(260))),
            ] {
                assert_eq!(session.send_request(id.into(), text).await.unwrap(), TurnResult::Completed("Recorded".into()));
            }
            loop {
                let run = session.current_run_id().await.unwrap();
                if run != original_run && storage.read(session.id()).await.unwrap().owner_run.as_deref() == Some(&run) {
                    successor = run;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })).await.unwrap();
        drop(first);
        let one_artifact = format!("{RECEIPT}\n");
        assert_eq!(fs::read_to_string(&artifact).unwrap(), one_artifact);
        let before = session.history().await.unwrap();
        let checkpoint = storage
            .read(session.id())
            .await
            .unwrap()
            .adaptive_checkpoint
            .expect("compaction must commit before the replacement");
        assert_eq!(checkpoint.cut.turn_id, 1);
        assert!(before.entries.iter().any(|entry| matches!(&entry.message,
            ConversationMessage::Tool { call_id, is_error: false, .. } if call_id == "catalogue-write" && visible_text(&entry.message).contains(RECEIPT))));
        assert!(fallback.recall_wires.lock().unwrap().is_empty());

        let primary = ProjectedModel::new(Role::Replacement);
        let fresh = host(options, storage.clone(), primary.clone(), fallback.clone(), artifact.clone()).await;
        let attached = fresh.resume_session(session.id()).await.unwrap();
        assert_eq!(attached.run_id(), successor);
        fresh.run_until(Box::pin(async {
            let result = attached.send_request("recall".into(), QUESTION.into()).await.unwrap();
            let TurnResult::Completed(answer) = result else { panic!("fallback did not settle recall: {result:?}") };
            // Prove the two provider requests and the final answer independently.
            primary.assert_recall_projection();
            fallback.assert_recall_projection();
            assert!(grade(Case::ArchivedReceipt, &answer).unwrap().all());
            attached.close().await.unwrap();
        })).await.unwrap();
        assert_eq!(fs::read_to_string(artifact).unwrap(), one_artifact);
        assert!(attached.history().await.unwrap().entries.starts_with(&before.entries));
        assert_eq!(
            storage.read(session.id()).await.unwrap().adaptive_checkpoint.as_ref(),
            Some(&checkpoint),
        );
    })).await.unwrap();
}
