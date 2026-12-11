use super::*;
use rusty_bot_providers::{DiscoveryRequest, ModelPage, ToolSpec};
use rusty_bot_session::MemorySessionStorage;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct BranchModel {
    plain: tests::FakeModel,
    tools: tool_tests::PingModel,
}

#[async_trait::async_trait]
impl Provider for BranchModel {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
    }
    fn build_request(&self, request: &GenerationRequest) -> Result<serde_json::Value, ModelError> {
        self.plain.build_request(request)
    }
    async fn list_models(
        &self,
        request: DiscoveryRequest,
        cancel: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        self.plain.list_models(request, cancel).await
    }
    async fn stream(
        &self,
        request: &GenerationRequest,
        events: tokio::sync::mpsc::Sender<MessageStreamEvent>,
        cancel: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        let use_tool = request.history.entries.last().is_some_and(|entry| {
            matches!(entry.message, ConversationMessage::Tool { .. })
                || entry
                    .message
                    .text_only()
                    .is_ok_and(|text| text == "parent uses a tool")
        });
        if use_tool {
            self.tools.stream(request, events, cancel).await
        } else {
            self.plain.stream(request, events, cancel).await
        }
    }
}

#[derive(Default)]
struct CountPing(AtomicUsize);

#[async_trait::async_trait]
impl Tool for CountPing {
    fn spec(&self) -> ToolSpec {
        PingTool.spec()
    }

    async fn execute(
        &self,
        args: serde_json::Value,
        ctx: &ToolContext,
    ) -> Result<ToolOutput, ToolError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        PingTool.execute(args, ctx).await
    }
}

async fn branch_round_trip(multimodal: bool) {
    tokio::time::timeout(Duration::from_secs(60), async {
        let provider = Arc::new(BranchModel::default());
        let tool = Arc::new(CountPing::default());
        let storage = Arc::new(MemorySessionStorage::default());
        let unique = uuid::Uuid::new_v4();
        let engine = Engine::connect(
            EngineOptions {
                address: std::env::var("TEMPORAL_ADDRESS").unwrap(),
                namespace: std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()),
                task_queue: format!("branch-test-{unique}"),
                idle_timeout: Duration::from_secs(45),
            },
            provider.clone(),
            storage.clone(),
        )
        .await
        .unwrap()
        .with_tools(vec![tool.clone()])
        .unwrap();
        let engine = if multimodal {
            engine.with_multimodal_input()
        } else {
            engine
        };
        let history = ChatHistory {
            entries: vec![HistoryEntry::completed(
                "rule",
                ConversationMessage::system("project instructions"),
            )],
            ..ChatHistory::default()
        };
        let parent = engine
            .start_session_with_history("parent".into(), "fake".into(), history)
            .await
            .unwrap();
        engine
            .run_until(async {
                assert_eq!(
                    parent
                        .send_request("request".into(), "parent uses a tool".into())
                        .await
                        .unwrap(),
                    TurnResult::Completed("done".into())
                );
                let inherited = parent.history().await.unwrap();
                assert_eq!(inherited.entries.len(), 5);
                assert!(matches!(
                    inherited.entries[3].message,
                    ConversationMessage::Tool { .. }
                ));
                assert!(matches!(
                    parent
                        .send_request("bad".into(), "fail".into())
                        .await
                        .unwrap(),
                    TurnResult::ModelFailed(_)
                ));
                assert!(matches!(
                    parent
                        .send_message("later parent turn".into())
                        .await
                        .unwrap(),
                    TurnResult::Completed(_)
                ));
                assert_eq!(tool.0.load(Ordering::SeqCst), 1);
                let before_branch = storage.read(parent.id()).await.unwrap();
                assert!(
                    engine
                        .branch_session(parent.id(), 2, "failed".into())
                        .await
                        .is_err()
                );
                assert!(storage.read("failed").await.is_err());

                let (a, b) = tokio::join!(
                    engine.branch_session(parent.id(), 1, "child".into()),
                    engine.branch_session(parent.id(), 1, "child".into())
                );
                let child = a.unwrap();
                assert_eq!(child.workflow_id(), b.unwrap().workflow_id());
                assert_ne!(child.workflow_id(), parent.workflow_id());
                assert_eq!(child.history().await.unwrap(), inherited);
                assert!(
                    engine
                        .branch_session(parent.id(), 3, "child".into())
                        .await
                        .is_err()
                );

                let reply = if multimodal {
                    child
                        .send_content_request(
                            "request".into(),
                            UserContent::new(vec![ContentBlock::text("child question")]).unwrap(),
                        )
                        .await
                        .unwrap()
                } else {
                    child
                        .send_request("request".into(), "child question".into())
                        .await
                        .unwrap()
                };
                assert_eq!(
                    reply,
                    TurnResult::Completed("reply to child question; 5 prior messages".into())
                );
                let request = provider
                    .plain
                    .requests
                    .lock()
                    .unwrap()
                    .last()
                    .unwrap()
                    .clone();
                assert_eq!(request.history.entries[..5], inherited.entries);
                assert_eq!(request.history.entries[5].id, "turn:2:user");
                assert_eq!(provider.tools.requests.lock().unwrap().len(), 2);
                assert_eq!(tool.0.load(Ordering::SeqCst), 1);
                assert_eq!(storage.read(parent.id()).await.unwrap(), before_branch);

                let first = engine
                    .list_sessions(SessionListOptions {
                        limit: 1,
                        cursor: None,
                    })
                    .await
                    .unwrap();
                assert_eq!(first.sessions[0].id, child.id());
                assert_eq!(first.sessions[0].last_turn_id, Some(2));
                assert_eq!(
                    first.sessions[0].branch,
                    Some(SessionBranch {
                        parent_session_id: parent.id().into(),
                        through_turn_id: 1
                    })
                );
                let second = engine
                    .list_sessions(SessionListOptions {
                        limit: 1,
                        cursor: first.next_cursor,
                    })
                    .await
                    .unwrap();
                assert_eq!(second.sessions[0].id, parent.id());
                assert!(second.next_cursor.is_none());
                child.close().await.unwrap();
                let resumed = engine.resume_session(child.id()).await.unwrap();
                assert_eq!(resumed.workflow_id(), child.workflow_id());
                assert_ne!(resumed.run_id(), child.run_id());
                assert_eq!(
                    resumed
                        .send_request("request".into(), "child question".into())
                        .await
                        .unwrap(),
                    reply
                );
                assert_eq!(storage.read(child.id()).await.unwrap().turns.len(), 2);
                resumed.close().await.unwrap();
                parent.close().await.unwrap();
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable loopback Temporal; fake model and in-memory storage"]
async fn branch_preserves_tool_history_without_replaying_effects() {
    branch_round_trip(false).await;
}

#[tokio::test]
#[ignore = "requires disposable loopback Temporal; fake model and in-memory storage"]
async fn branch_respects_request_identity_in_reference_only_execution() {
    branch_round_trip(true).await;
}
