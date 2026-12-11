use super::*;
use crate::bundle_tools::BundleTool;
use rusty_bot_providers::{DiscoveryRequest, ModelPage, ToolSpec};
use rusty_bot_session::MemorySessionStorage;
use rusty_bot_skills::{MemorySkillSource, SkillCatalog};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Mutex};
use temporalio_client::{WorkflowExecutionInfo, WorkflowFetchHistoryOptions, WorkflowHandle};
use temporalio_common::protos::temporal::api::history::v1::history_event::Attributes;

const CEDAR: &str = "---\nname: cedar\ndescription: Use when reviewing a cedar report\n---\n# Cedar review\n\nInspect the report, then check totals before replying.\n";
const PRIVATE: &str = "---\nname: private\ndescription: For a different application flow\n---\n# Other playbook\n\nInstructions that must not be disclosed by a denied call.\n";

fn playbooks<T: From<&'static str>>() -> BTreeMap<String, BTreeMap<String, T>> {
    [("private", PRIVATE), ("cedar", CEDAR)]
        .into_iter()
        .map(|(name, body)| {
            (
                name.into(),
                BTreeMap::from([("SKILL.md".into(), body.into())]),
            )
        })
        .collect()
}

fn catalog() -> Arc<SkillCatalog> {
    Arc::new(
        MemorySkillSource::new(playbooks())
            .unwrap()
            .into_catalog()
            .unwrap(),
    )
}

fn read(skill: &str) -> Value {
    json!({"action":"read", "skill":skill})
}

fn read_page(entry: &HistoryEntry) -> Value {
    assert!(matches!(
        &entry.message,
        ConversationMessage::Tool { name, is_error: false, .. } if name == SKILLS_TOOL
    ));
    serde_json::from_str(&entry.message.text_only().unwrap()).unwrap()
}

struct ReservedTool;
#[async_trait::async_trait]
impl Tool for ReservedTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: SKILLS_TOOL.into(),
            ..PingTool.spec()
        }
    }

    async fn execute(&self, _: Value, _: &ToolContext) -> Result<ToolOutput, ToolError> {
        unreachable!("collision fixture")
    }
}

struct RegisterSkills;
impl Extension for RegisterSkills {
    fn apply(&self, components: &mut Components) -> Result<(), String> {
        components.set_skill_bundles(catalog(), None, None)
    }
}

#[test]
fn extension_and_collision_checks_are_atomic_in_both_registration_orders() {
    let mut components = Components::default();
    components.add_tools(vec![Arc::new(ReservedTool)]).unwrap();
    assert!(components.add_extension(&RegisterSkills).is_err());
    assert_eq!(components.executable_tools().len(), 1);
    assert!(components.skill_revision().is_none());

    let mut components = Components::default()
        .with_extension(&RegisterSkills)
        .unwrap();
    let revision = components.skill_revision();
    assert!(revision.is_some());
    assert!(components.add_tools(vec![Arc::new(ReservedTool)]).is_err());
    assert!(components.add_extension(&RegisterSkills).is_err());
    struct Reset;
    impl Extension for Reset {
        fn apply(&self, components: &mut Components) -> Result<(), String> {
            *components = Components::default();
            Ok(())
        }
    }
    assert!(components.add_extension(&Reset).is_err());
    assert_eq!(components.executable_tools().len(), 1);
    assert_eq!(components.skill_revision(), revision);
    components.add_tools(vec![Arc::new(PingTool)]).unwrap();
    assert_eq!(components.executable_tools().len(), 2);
}

#[tokio::test]
async fn instruction_only_bundles_use_the_same_discovery_and_read_tool() {
    let tool = BundleTool::new(catalog(), None, None).unwrap();
    let spec = tool.spec();
    assert_eq!(spec.name, SKILLS_TOOL);
    assert_eq!(tool.workspace_requirement(), WorkspaceRequirement::None);
    assert_eq!(
        spec.parameters["properties"]["action"]["enum"],
        json!(["list", "browse", "read", "copy_to_workspace"])
    );
    let context = ToolContext {
        session_id: "session".into(),
        turn_id: 1,
        call_id: "read".into(),
        idempotency_key: "read-once".into(),
        cancellation: CancellationToken::new(),
        workspace: None,
        progress: None,
    };
    let output = tool
        .execute(json!({"action":"list"}), &context)
        .await
        .unwrap();
    let [ContentBlock::Text { text }] = output.content.as_slice() else {
        panic!("expected list result as JSON text");
    };
    assert!(!output.is_error);
    assert!(output.details.is_none());
    let listed: Value = serde_json::from_str(text).unwrap();
    assert_eq!(listed["items"][0]["name"], "cedar");
    assert_eq!(
        listed["items"][0]["description"],
        "Use when reviewing a cedar report"
    );
    assert_eq!(listed["items"][1]["name"], "private");
    assert!(!text.contains("# Cedar review"));
    assert!(!text.contains("# Other playbook"));

    let output = tool.execute(read("cedar"), &context).await.unwrap();
    assert!(!output.is_error);
    assert_eq!(output.details, Some(json!({"skill_instructions":"cedar"})));
    let [ContentBlock::Text { text }] = output.content.as_slice() else {
        panic!("expected instruction page as JSON text");
    };
    let page: Value = serde_json::from_str(text).unwrap();
    assert_eq!(
        page,
        json!({"path":"SKILL.md", "text":CEDAR, "offset":1, "next_offset":null})
    );
    for args in [
        json!({}),
        read("no-such-skill"),
        read("../cedar"),
        json!({"action":"read", "skill":"cedar", "extra":true}),
    ] {
        let output = tool.execute(args, &context).await.unwrap();
        assert!(output.is_error && output.details.is_none());
    }
    context.cancellation.cancel();
    let output = tool.execute(read("cedar"), &context).await.unwrap();
    assert!(output.is_error && output.details.is_none());
}

#[derive(Default)]
struct SkillModel(Mutex<Vec<GenerationRequest>>);

#[async_trait::async_trait]
impl Provider for SkillModel {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(10))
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
        use MessageStreamPayload as P;
        self.0.lock().unwrap().push(request.clone());
        let id = &request.message_id;
        if matches!(
            request.history.entries.last().unwrap().message,
            ConversationMessage::Tool { .. }
        ) {
            let answer = "reviewed";
            let response = HistoryEntry::completed(id, ConversationMessage::assistant(answer));
            test_support::emit_text(&events, id, &response, &[answer]).await;
            return Ok(response);
        }
        let content = ["cedar", "private"]
            .into_iter()
            .map(|name| ContentBlock::ToolCall {
                call: ToolInvocation {
                    id: format!("{id}-{name}"),
                    name: SKILLS_TOOL.into(),
                    arguments: read(name),
                },
            })
            .collect::<Vec<_>>();
        let response = HistoryEntry::completed(
            id,
            ConversationMessage::Assistant {
                content: content.clone(),
            },
        );
        test_support::send_event(&events, id, 1, P::Start).await;
        let mut seq = 2;
        for (index, block) in content.into_iter().enumerate() {
            test_support::send_event(
                &events,
                id,
                seq,
                P::BlockStart {
                    index,
                    block: BlockStart::Complete { block },
                },
            )
            .await;
            test_support::send_event(&events, id, seq + 1, P::BlockEnd { index }).await;
            seq += 2;
        }
        test_support::send_event(
            &events,
            id,
            seq,
            P::Completed {
                response: Box::new(response.clone()),
            },
        )
        .await;
        Ok(response)
    }
}

#[derive(Default)]
struct CedarOnly(Mutex<Vec<String>>);
#[async_trait::async_trait]
impl ToolAuthorizer for CedarOnly {
    fn revision(&self) -> &str {
        "cedar-bundle-policy-v1"
    }
    async fn authorize(
        &self,
        request: &ToolAuthorizationRequest<'_>,
        _: CancellationToken,
    ) -> Result<ToolPermission, ToolAuthorizationError> {
        assert_eq!(request.call.name, SKILLS_TOOL);
        assert_eq!(request.call.arguments["action"], "read");
        assert!(request.tool_version.starts_with("skill-bundles-v2-"));
        assert!(request.workspace.is_none());
        let name = request.call.arguments["skill"].as_str().unwrap();
        self.0.lock().unwrap().push(name.into());
        Ok(if name == "cedar" {
            ToolPermission::Allow
        } else {
            ToolPermission::Deny
        })
    }
}

fn local_options(server: &test_support::TestServer) -> EngineOptions {
    let address = std::env::var("TEMPORAL_ADDRESS").unwrap();
    let url = temporalio_client::Url::parse(&address).unwrap();
    assert_eq!(url.scheme(), "http");
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    EngineOptions {
        address,
        namespace: std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()),
        task_queue: server.task_queue.clone(),
        idle_timeout: Duration::from_secs(60),
    }
}

#[tokio::test]
#[ignore = "requires disposable loopback Temporal; scripted provider and memory storage only"]
async fn reads_only_authorized_bundle_instructions_and_survives_rollover() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_support::TestServer::connect("skills").await;
        let options = local_options(&server);
        let provider = Arc::new(SkillModel::default());
        let policy = Arc::new(CedarOnly::default());
        let storage = Arc::new(MemorySessionStorage::default());
        let host = Engine::connect(options.clone(), provider.clone(), storage.clone()).await.unwrap()
            .with_tool_authorizer(policy.clone()).unwrap()
            .with_extension(&RegisterSkills).unwrap()
            .with_tools(vec![Arc::new(PingTool)]).unwrap()
            .with_context_policy(ContextPolicy::BudgetOnly { budget: ContextBudget::new(10_000) }).unwrap()
            .with_rollover_policy(RolloverPolicy { max_turns: 1, ..Default::default() }).unwrap();
        let session = host.start_session(server.workflow_id.clone(), "model".into()).await.unwrap();
        let mut successor = None;
        host.run_until(async {
            assert_eq!(session.send_request("first".into(), "Review the cedar report".into()).await.unwrap(), TurnResult::Completed("reviewed".into()));
            loop {
                let current = session.current_run_id().await.unwrap();
                if current != session.run_id() {
                    successor = Some(current);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.unwrap();
        let successor = successor.unwrap();
        assert_eq!(*policy.0.lock().unwrap(), ["cedar", "private"]);
        let stored = storage.read(session.id()).await.unwrap();
        let expected = BundleTool::new(catalog(), None, None).unwrap().catalog_revision();
        assert_eq!(stored.skill_catalog, Some(expected.clone()));
        assert_eq!(stored.tool_authorization.unwrap().as_str(), policy.revision());
        {
            let requests = provider.0.lock().unwrap();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[0].tools.iter().map(|spec| spec.name.as_str()).collect::<Vec<_>>(), ["ping", SKILLS_TOOL]);
            let first_wire = serde_json::to_string(&provider.build_request(&requests[0]).unwrap()).unwrap();
            assert!(!first_wire.contains("# Cedar review"));
            assert!(!first_wire.contains("# Other playbook"));
            let recent = &requests[1].history.entries[2..];
            assert_eq!(recent, &stored.turns[0].steps[1..]);
            assert_eq!(read_page(&recent[0])["text"], CEDAR);
            assert_eq!(recent[0].metadata["tool_details"]["skill_instructions"], "cedar");
            assert!(matches!(&recent[1].message, ConversationMessage::Tool { content, is_error:true, .. } if content == &[ContentBlock::text("Tool authorization denied")]));
            assert!(!serde_json::to_string(&requests[1].history).unwrap().contains("# Other playbook"));
        }
        let execution = WorkflowHandle::<_, chat_session_workflow::Run>::new(
            server.client,
            WorkflowExecutionInfo::builder()
                .namespace(options.namespace.clone())
                .workflow_id(session.workflow_id()).run_id(session.run_id()).build(),
        );
        let events = execution.fetch_history(WorkflowFetchHistoryOptions::default()).into_events().await.unwrap();
        let names = events.iter().filter_map(|event| match &event.attributes {
            Some(Attributes::ActivityTaskScheduledEventAttributes(attributes)) => attributes.activity_type.as_ref().map(|a| a.name.as_str()),
            _ => None,
        }).collect::<Vec<_>>();
        assert!(names.contains(&SessionActivities::load_recorded.name()));
        assert_eq!(names.iter().copied().filter(|name| *name == ToolActivities::execute_recorded.name()).count(), 1);
        assert!(!names.contains(&ToolActivities::execute_authorized.name()));
        let start = events.iter().find_map(|event| match &event.attributes {
            Some(Attributes::WorkflowExecutionStartedEventAttributes(start)) => Some(start),
            _ => None,
        }).unwrap();
        let start_input = String::from_utf8(start.input.as_ref().unwrap().payloads[0].data.clone()).unwrap();
        assert!(start_input.contains(expected.as_str()));
        assert!(!start_input.contains("# Cedar review"));
        assert!(!start_input.contains("# Other playbook"));

        let second_policy = Arc::new(CedarOnly::default());
        let connect = || Engine::connect(options.clone(), provider.clone(), storage.clone());
        let without_catalog = connect().await.unwrap()
            .with_tool_authorizer(second_policy.clone()).unwrap()
            .with_context_policy(ContextPolicy::BudgetOnly { budget: ContextBudget::new(10_000) }).unwrap();
        assert!(without_catalog.resume_session(session.id()).await.err().expect("cannot resume without catalog").to_string().contains("skill catalog revision"));
        // A new reference changes the bundle pin even though instructions are unchanged.
        let mut edited = playbooks();
        edited.get_mut("cedar").unwrap().insert("references/extra.md".into(), "New reference".into());
        let edited = MemorySkillSource::new(edited).unwrap().into_catalog().unwrap();
        let wrong_catalog = connect().await.unwrap()
            .with_tool_authorizer(second_policy.clone()).unwrap()
            .with_context_policy(ContextPolicy::BudgetOnly { budget: ContextBudget::new(10_000) }).unwrap()
            .with_skill_bundles(Arc::new(edited), None, None).unwrap();
        assert!(wrong_catalog.resume_session(session.id()).await.err().unwrap().to_string().contains("skill catalog revision"));
        let fresh = without_catalog.with_skill_bundles(catalog(), None, None).unwrap()
            .with_tools(vec![Arc::new(PingTool)]).unwrap();
        fresh.run_until(async {
            let resumed = fresh.resume_session(session.id()).await.unwrap();
            assert_eq!(resumed.run_id(), successor);
            assert_eq!(resumed.send_request("first".into(), "Review the cedar report".into()).await.unwrap(), TurnResult::Completed("reviewed".into()));
            assert!(second_policy.0.lock().unwrap().is_empty());
            assert_eq!(resumed.send_request("second".into(), "Review again".into()).await.unwrap(), TurnResult::Completed("reviewed".into()));
            assert_eq!(*second_policy.0.lock().unwrap(), ["cedar", "private"]);
            assert_eq!(provider.0.lock().unwrap().len(), 4);
            resumed.close().await.unwrap();
        }).await.unwrap();
    }).await.unwrap();
}

#[tokio::test]
#[ignore = "requires disposable loopback Temporal; scripted provider and memory storage only"]
async fn a_worker_without_the_bundle_catalog_cannot_claim_the_session() {
    tokio::time::timeout(Duration::from_secs(25), async {
        let server = test_support::TestServer::connect("skills-missing-worker").await;
        let options = local_options(&server);
        let provider = Arc::new(SkillModel::default());
        let storage = Arc::new(MemorySessionStorage::default());
        let right = Engine::connect(options.clone(), provider.clone(), storage.clone())
            .await
            .unwrap()
            .with_skill_bundles(catalog(), None, None)
            .unwrap();
        let session = right
            .start_session(server.workflow_id, "model".into())
            .await
            .unwrap();
        let wrong = Engine::connect(options, provider.clone(), storage.clone())
            .await
            .unwrap();
        wrong
            .run_until(async {
                assert!(session.wait_closed().await.is_err());
                let stored = storage.read(session.id()).await.unwrap();
                assert_eq!(stored.owner_run, None);
                assert!(stored.turns.is_empty());
                assert!(provider.0.lock().unwrap().is_empty());
            })
            .await
            .unwrap();
        right
            .run_until(async {
                let resumed = right.resume_session(session.id()).await.unwrap();
                assert_ne!(resumed.run_id(), session.run_id());
                assert_eq!(
                    resumed
                        .send_message("Review the cedar report".into())
                        .await
                        .unwrap(),
                    TurnResult::Completed("reviewed".into())
                );
                let stored = storage.read(session.id()).await.unwrap();
                assert!(stored.tool_authorization.is_none());
                assert_eq!(read_page(&stored.turns[0].steps[1])["text"], CEDAR);
                assert_eq!(read_page(&stored.turns[0].steps[2])["text"], PRIVATE);
                resumed.close().await.unwrap();
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}
