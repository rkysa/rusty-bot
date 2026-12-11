//! Exercise the public session path, then replay the actual closed Workflow history.
//! No provider credentials or external database. Run only against a disposable server.
use super::*;
use rusty_bot_providers::{DiscoveryRequest, ModelPage, ToolSpec};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct Script(AtomicUsize);
#[async_trait::async_trait]
impl Provider for Script {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
    }
    fn build_request(&self, _: &GenerationRequest) -> Result<Value, ModelError> {
        Err(ModelError::unsupported("offline fixture"))
    }
    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        unreachable!()
    }
    async fn stream(
        &self,
        r: &GenerationRequest,
        tx: tokio::sync::mpsc::Sender<MessageStreamEvent>,
        _: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        let step = self.0.fetch_add(1, Ordering::SeqCst);
        let call = |name: &str| ConversationMessage::Assistant {
            content: vec![ContentBlock::ToolCall {
                call: ToolInvocation {
                    id: format!("slot-{step}"),
                    name: name.into(),
                    arguments: json!({}),
                },
            }],
        };
        let message = match step {
            0 | 4 => call("edit"),
            1 | 5 | 6 => ConversationMessage::assistant("I already checked"),
            2 => {
                assert!(r.history.entries.iter().any(|e| {
                    rusty_bot_session::visible_text(&e.message)
                        .contains("receipt for the current revision is missing")
                }));
                call("verify")
            }
            3 => ConversationMessage::assistant("verified revision one"),
            _ => panic!("unexpected model dispatch {step}"),
        };
        let finish_reason = if message.tool_calls().next().is_some() {
            FinishReason::ToolCalls
        } else {
            FinishReason::Stop
        };
        let mut entry = HistoryEntry::completed(&r.message_id, message);
        entry.generation = Some(GenerationMetadata {
            finish_reason: Some(finish_reason),
            ..Default::default()
        });
        use MessageStreamPayload as P;
        test_support::send_event(&tx, &r.message_id, 1, P::Start).await;
        let mut seq = 2;
        for (index, block) in entry.message.content().iter().enumerate() {
            test_support::send_event(
                &tx,
                &r.message_id,
                seq,
                P::BlockStart {
                    index,
                    block: BlockStart::Complete {
                        block: block.clone(),
                    },
                },
            )
            .await;
            test_support::send_event(&tx, &r.message_id, seq + 1, P::BlockEnd { index }).await;
            seq += 2;
        }
        test_support::send_event(
            &tx,
            &r.message_id,
            seq,
            P::Completed {
                response: Box::new(entry.clone()),
            },
        )
        .await;
        Ok(entry)
    }
}
struct RevisionTool {
    name: &'static str,
    calls: AtomicUsize,
}
#[async_trait::async_trait]
impl Tool for RevisionTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.name.into(),
            description: self.name.into(),
            parameters: json!({"type":"object","additionalProperties":false}),
        }
    }
    async fn execute(&self, _: Value, _: &ToolContext) -> Result<ToolOutput, ToolError> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(ToolOutput {
            content: vec![ContentBlock::text("ok")],
            details: Some(json!({"revision":format!("r{n}")})),
            is_error: false,
        })
    }
}
struct Count(AtomicUsize);
#[async_trait::async_trait]
impl AgentMiddleware for Count {
    async fn before_turn(&self, _: &MiddlewareContext<'_>) -> Result<StatePatch, HookError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(StatePatch::default())
    }
}
#[tokio::test]
#[ignore = "requires a disposable local Temporal dev server at TEMPORAL_ADDRESS"]
async fn reliability_verifies_current_revision_continues_and_replays() {
    tokio::time::timeout(Duration::from_secs(75), async {
        let address = std::env::var("TEMPORAL_ADDRESS").expect("start a disposable loopback dev server");
        let url = temporalio_client::Url::parse(&address).unwrap();
        assert!(matches!(url.host_str(), Some("127.0.0.1" | "[::1]")), "fixture requires a loopback server");
        let s = test_support::TestServer::connect("reliability").await;
        let store = Arc::new(rusty_bot_session::MemorySessionStorage::default());
        let model = Arc::new(Script::default());
        let edit = Arc::new(RevisionTool { name:"edit", calls:AtomicUsize::new(0) });
        let verify = Arc::new(RevisionTool { name:"verify", calls:AtomicUsize::new(0) });
        let counter = Arc::new(Count(AtomicUsize::new(0)));
        let policy = Reliability::new(RunLimits { continuations:1, ..Default::default() })
            .with_middleware(MiddlewareId::new("count","1","fixture",1), counter.clone()).unwrap()
            .with_middleware(MiddlewareId::new("verify","1","revision",1), Arc::new(RevisionVerifier { mutation_tool:"edit".into(), verification_tool:"verify".into() })).unwrap();
        let engine = Engine::connect(EngineOptions { address, namespace:"default".into(), task_queue:s.task_queue, idle_timeout:Duration::from_secs(50) },model.clone(),store.clone()).await.unwrap()
            .with_tools(vec![edit.clone(),verify.clone()]).unwrap().with_agent_runtime(AgentRuntime::default().with_reliability(policy).unwrap()).unwrap();
        let session = engine.start_session(s.workflow_id,"fixture".into()).await.unwrap();
        engine.run_until(async {
            assert_eq!(session.send_request("one".into(),"edit and verify".into()).await.unwrap(), TurnResult::Completed("verified revision one".into()));
            let failed = session.send_request("two".into(),"edit again".into()).await.unwrap();
            assert!(matches!(&failed,TurnResult::ModelFailed(e) if e.cause == Some(Cause::Incomplete)));
            assert_eq!(failed, session.send_request("two".into(),"edit again".into()).await.unwrap());
            session.close().await.unwrap();
        }).await.unwrap();
        let stored = store.read(session.id()).await.unwrap();
        assert_eq!(stored.turns[0].durable.reliability.as_ref().unwrap().revisions.len(),1);
        assert_eq!(stored.turns[1].durable.reliability.as_ref().unwrap().failure.as_ref().unwrap().cause,Some(Cause::Incomplete));
        assert!(stored.generation_history().unwrap().entries.iter().all(|e|rusty_bot_session::visible_text(&e.message)!="I already checked"));
        use temporalio_client::{WorkflowExecutionInfo, WorkflowFetchHistoryOptions, WorkflowHandle};
        use temporalio_common::protos::temporal::api::history::v1::History;
        let handle = WorkflowHandle::<_,ChatSessionWorkflow>::new(s.client,WorkflowExecutionInfo::builder().namespace("default").workflow_id(session.workflow_id()).run_id(session.run_id()).build());
        let history=History{events:handle.fetch_history(WorkflowFetchHistoryOptions::default()).into_events().await.unwrap()};
        replay_session_history(&serde_json::to_vec(&history).unwrap()).await.unwrap();
        assert_eq!((counter.0.load(Ordering::SeqCst),model.0.load(Ordering::SeqCst),edit.calls.load(Ordering::SeqCst),verify.calls.load(Ordering::SeqCst)),(2,7,2,1));
    }).await.unwrap();
}
