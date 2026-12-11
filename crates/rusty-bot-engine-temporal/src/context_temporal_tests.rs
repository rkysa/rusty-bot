use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use temporalio_client::{WorkflowExecutionInfo, WorkflowFetchHistoryOptions, WorkflowHandle};
use temporalio_common::protos::temporal::api::history::v1::history_event::Attributes;

pub(super) fn options(queue: String) -> EngineOptions {
    EngineOptions {
        address: std::env::var("TEMPORAL_ADDRESS").unwrap(),
        namespace: std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()),
        task_queue: queue,
        idle_timeout: Duration::from_secs(30),
    }
}

async fn send(session: &Session, id: &str, text: &str) {
    assert_eq!(
        session.send_request(id.into(), text.into()).await.unwrap(),
        TurnResult::Completed("done".into()),
        "request {id}"
    );
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; fake providers and memory storage"]
async fn compaction_survives_rollover_and_worker_restart_without_recopying_history() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let server = test_support::TestServer::connect("context-rollover").await;
        let options = options(server.task_queue);
        let storage = Arc::new(MemorySessionStorage::default());
        let compactor = Arc::new(RecordingCompactor::new("cedar brief"));
        let policy = automatic(compactor.clone(), 1_024);
        let host = Engine::connect(
            options.clone(),
            Arc::new(SizingProvider::default()),
            storage.clone(),
        )
        .await
        .unwrap()
        .with_context_policy(policy.clone())
        .unwrap()
        .with_rollover_policy(RolloverPolicy {
            max_turns: 3,
            max_history_events: 8_000,
        })
        .unwrap();
        let initial = vec![HistoryEntry::completed(
            "instructions",
            ConversationMessage::system("original instructions"),
        )];
        let session = host
            .start_session_with_history(
                server.workflow_id.clone(),
                "model".into(),
                ChatHistory {
                    entries: initial.clone(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let old = "older data ".repeat(350);
        host.run_until(async {
            send(&session, "old", &old).await;
            send(&session, "recent", &"recent context ".repeat(30)).await;
            send(&session, "current", &"new data ".repeat(160)).await;
            loop {
                if session.current_run_id().await.unwrap() != session.run_id() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        drop(host);
        let stored = storage.read(session.id()).await.unwrap();
        assert_eq!(
            stored.context_checkpoint.as_ref().unwrap().through_turn_id,
            1
        );
        assert_eq!(stored.turns.len(), 3);
        assert_eq!(stored.turns[0].text, old);
        assert_eq!(compactor.calls.lock().unwrap().len(), 1);

        let origin = WorkflowHandle::<_, chat_session_workflow::Run>::new(
            server.client,
            WorkflowExecutionInfo::builder()
                .namespace(options.namespace.clone())
                .workflow_id(session.workflow_id().to_string())
                .run_id(session.run_id().to_string())
                .build(),
        );
        let events = origin
            .fetch_history(WorkflowFetchHistoryOptions::default())
            .into_events()
            .await
            .unwrap();
        let mut references = 0;
        for event in events {
            if let Some(Attributes::ActivityTaskScheduledEventAttributes(attrs)) = event.attributes
            {
                let activity = attrs.activity_type.as_ref().unwrap().name.as_str();
                assert_ne!(activity, "generate");
                assert_ne!(activity, "load");
                assert_ne!(activity, "change");
                if activity.ends_with("generate_reference") {
                    let input = &attrs.input.as_ref().unwrap().payloads[0].data;
                    let reference: GenerateReference = serde_json::from_slice(input).unwrap();
                    assert_eq!(reference.session_id, session.id());
                    assert!(!String::from_utf8_lossy(input).contains("older data"));
                    assert!(input.len() < 1_024);
                    references += 1;
                }
            }
        }
        assert_eq!(references, 3);

        let provider = Arc::new(SizingProvider::default());
        let fresh = Engine::connect(options, provider.clone(), storage.clone())
            .await
            .unwrap();
        let error = fresh
            .resume_session(session.id())
            .await
            .err()
            .expect("policy mismatch");
        assert!(error.to_string().contains("context policy"));
        let fresh = fresh.with_context_policy(policy).unwrap();
        fresh
            .run_until(async {
                let resumed = fresh.resume_session(session.id()).await.unwrap();
                assert_eq!(resumed.run_id(), session.current_run_id().await.unwrap());
                send(&resumed, "follow-up", "continue from summary").await;
                let closed = session.close().await.unwrap();
                assert_eq!(closed.messages.len(), 8);
                assert_eq!(closed.messages[0].message, ChatMessage::User(old.clone()));
                let reopened = fresh.resume_session(session.id()).await.unwrap();
                send(&reopened, "new-run", "after closure").await;
                assert_eq!(session.wait_closed().await.unwrap(), closed);
                assert_eq!(reopened.close().await.unwrap().messages.len(), 10);
            })
            .await
            .unwrap();
        assert_eq!(compactor.calls.lock().unwrap().len(), 1);
        assert_eq!(storage.read(session.id()).await.unwrap().turns.len(), 5);
        let requests = provider.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for request in requests.iter() {
            let entries = &request.history.entries;
            assert_eq!(entries[0], initial[0]);
            assert!(
                entries[1]
                    .message
                    .text_only()
                    .unwrap()
                    .ends_with("cedar brief")
            );
            assert!(
                !entries
                    .iter()
                    .any(|entry| entry.message.text_only().is_ok_and(|text| text == old))
            );
        }
    })
    .await
    .unwrap();
}

#[derive(Default)]
struct LargeTool(AtomicUsize);

#[async_trait::async_trait]
impl Tool for LargeTool {
    fn spec(&self) -> ToolSpec {
        PingTool.spec()
    }

    async fn execute(&self, _: Value, _: &ToolContext) -> Result<ToolOutput, ToolError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(ToolOutput {
            content: vec![ContentBlock::text("tool data ".repeat(2_000))],
            details: None,
            is_error: false,
        })
    }
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; fake provider, one local tool execution"]
async fn budget_is_rechecked_after_persisting_a_tool_result() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let server = test_support::TestServer::connect("context-tool").await;
        let provider = Arc::new(SizingProvider { call_id: Some("active-tool-call"), ..Default::default() });
        let storage = Arc::new(MemorySessionStorage::default());
        let tool = Arc::new(LargeTool::default());
        let host = Engine::connect(options(server.task_queue), provider.clone(), storage.clone())
            .await.unwrap().with_tools(vec![tool.clone()]).unwrap()
            .with_context_policy(ContextPolicy::BudgetOnly { budget: ContextBudget::new(1_024) }).unwrap();
        let session = host.start_session(server.workflow_id, "model".into()).await.unwrap();
        host.run_until(async {
            let outcome = session.send_request("once".into(), "use ping".into()).await.unwrap();
            assert!(matches!(outcome, TurnResult::ModelFailed(error) if error.kind == ModelErrorKind::ContextOverflow));
            assert!(matches!(session.send_request("once".into(), "use ping".into()).await.unwrap(), TurnResult::Rejected(_)));
            assert_eq!(session.close().await.unwrap().messages.len(), 2);
        }).await.unwrap();
        assert_eq!(tool.0.load(Ordering::Relaxed), 1);
        assert_eq!(provider.requests.lock().unwrap().len(), 1);
        let stored = storage.read(session.id()).await.unwrap();
        assert!(stored.context_checkpoint.is_none());
        let turn = &stored.turns[0];
        assert_eq!(turn.steps.len(), 2);
        assert!(matches!(turn.result, Some(Err(_))));
        assert!(stored.generation_history().unwrap().entries.is_empty());
        assert_eq!(turn.steps[1].message.text_only().unwrap(), "tool data ".repeat(2_000));
    }).await.unwrap();
}
