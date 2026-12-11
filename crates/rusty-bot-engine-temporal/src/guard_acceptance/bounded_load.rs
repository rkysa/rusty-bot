use super::*;
use futures::future::join_all;
use rusty_bot_providers::{DiscoveryRequest, ModelPage};
use rusty_bot_session::{MemorySessionStorage, StagedInput};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::task::JoinSet;

const SESSIONS: usize = 4;
const BURST: usize = 16;
const HOLD: &str = "hold";
const FRESH: &str = "fresh";

#[derive(Default)]
struct LoadModel {
    held: AtomicUsize,
    fresh: AtomicUsize,
}

#[async_trait::async_trait]
impl Provider for LoadModel {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(40))
    }
    fn build_request(&self, request: &GenerationRequest) -> Result<Value, ModelError> {
        Ok(json!({"history":request.history}))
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
        let text = request
            .history
            .entries
            .last()
            .unwrap()
            .message
            .text_only()
            .unwrap();
        if text == HOLD {
            self.held.fetch_add(1, Ordering::SeqCst);
            cancel.cancelled().await;
            return Err(ModelError::cancelled());
        }
        assert_eq!(text, FRESH, "expired or rejected work reached the provider");
        self.fresh.fetch_add(1, Ordering::SeqCst);
        let response =
            HistoryEntry::completed(&request.message_id, ConversationMessage::assistant("ready"));
        test_support::emit_text(&events, &request.message_id, &response, &["ready"]).await;
        Ok(response)
    }
}

#[tokio::test]
#[ignore = "requires local TEMPORAL_ADDRESS; burst test with memory storage and a scripted provider"]
async fn concurrent_submissions_bound_count_and_bytes_per_session() {
    tokio::time::timeout(Duration::from_secs(50), async {
        let server = connect("bounded-burst").await;
        let store = Arc::new(MemorySessionStorage::default());
        let model = Arc::new(LoadModel::default());
        let small = "queued";
        let small_bytes = serde_json::to_vec(&StagedInput::Text(small.into()))
            .unwrap()
            .len();
        let max_pending = 3;
        let max_pending_bytes = max_pending * small_bytes;
        let large = "x".repeat(max_pending_bytes - (small_bytes - small.len()));
        let engine = Engine::connect(options(server.task_queue), model.clone(), store.clone())
            .await
            .unwrap()
            .with_agent_runtime(AgentRuntime::default())
            .unwrap()
            .with_admission_limits(AdmissionLimits {
                max_input_bytes: max_pending_bytes,
                max_pending_bytes,
                max_pending,
                queue_timeout_ms: 5_000,
                max_never_started: 64,
            })
            .unwrap();
        let mut sessions = Vec::new();
        for i in 0..SESSIONS {
            let session = engine
                .start_session(format!("load-{i}"), "fake".into())
                .await
                .unwrap();
            sessions.push(Arc::new(session));
        }
        engine
            .run_until(async {
                let mut active = JoinSet::new();
                for session in &sessions {
                    while store.read(session.id()).await.unwrap().owner_run.is_none() {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                    let s = session.clone();
                    active.spawn(async move {
                        s.send_request("active".into(), HOLD.into()).await.unwrap()
                    });
                }
                while model.held.load(Ordering::SeqCst) < SESSIONS {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                assert_eq!(
                    sessions[0]
                        .send_request("oversized".into(), format!("{large}x"))
                        .await
                        .unwrap(),
                    TurnResult::AdmissionRejected(AdmissionError::InputTooLarge)
                );

                let mut tickets = JoinSet::new();
                for (i, session) in sessions.iter().enumerate() {
                    for n in 0..BURST {
                        let s = session.clone();
                        let msg = if i < SESSIONS / 2 {
                            small.to_owned()
                        } else {
                            large.clone()
                        };
                        tickets.spawn(async move {
                            let result = s.send_request(format!("waiting-{n}"), msg).await.unwrap();
                            (i, n, result)
                        });
                    }
                }
                let waiting_total = SESSIONS / 2 * (max_pending + 1);
                let mut rejected = [[false; BURST]; SESSIONS];
                for _ in 0..(SESSIONS * BURST - waiting_total) {
                    let (i, n, result) = tickets.join_next().await.unwrap().unwrap();
                    assert_eq!(
                        result,
                        TurnResult::AdmissionRejected(AdmissionError::QueueFull)
                    );
                    rejected[i][n] = true;
                }
                let mut latest_expiry = 0;
                for (i, session) in sessions.iter().enumerate() {
                    let mut waiting = 0;
                    for n in 0..BURST {
                        let id = format!("waiting-{n}");
                        match session.request_status(&id).await.unwrap() {
                            RequestStatus::Waiting {
                                expires_at_ms: Some(expiry),
                            } if !rejected[i][n] => {
                                waiting += 1;
                                latest_expiry = latest_expiry.max(expiry);
                            }
                            RequestStatus::Unknown if rejected[i][n] => {}
                            status => {
                                panic!("unexpected waiting-line evidence for {i}/{n}: {status:?}")
                            }
                        }
                    }
                    assert_eq!(waiting, if i < SESSIONS / 2 { max_pending } else { 1 });
                }
                tokio::time::sleep(Duration::from_millis(
                    latest_expiry.saturating_sub(request_status::now_ms()) + 100,
                ))
                .await;
                for session in &sessions {
                    assert_eq!(
                        session.request_status("active").await.unwrap(),
                        RequestStatus::Active { turn_id: 1 }
                    );
                }
                for result in join_all(sessions.iter().map(|s| s.cancel_turn("active"))).await {
                    assert_eq!(
                        result.unwrap(),
                        CancelTurnResult::Requested(TurnStopReason::Cancelled)
                    );
                }
                while let Some(result) = active.join_next().await {
                    assert_eq!(
                        result.unwrap(),
                        TurnResult::Stopped(TurnStop {
                            reason: TurnStopReason::Cancelled,
                            uncertain_tool: None
                        })
                    );
                }
                let expired = AdmissionError::NeverStarted(NeverStartedReason::Expired);
                let mut retired = Vec::new();
                while let Some(result) = tickets.join_next().await {
                    let (i, n, result) = result.unwrap();
                    assert_eq!(result, TurnResult::AdmissionRejected(expired));
                    assert_eq!(
                        sessions[i]
                            .request_status(&format!("waiting-{n}"))
                            .await
                            .unwrap(),
                        RequestStatus::NeverStarted(NeverStartedReason::Expired)
                    );
                    retired.push((i, n));
                }
                assert_eq!(retired.len(), waiting_total);
                assert_eq!(model.fresh.load(Ordering::SeqCst), 0);
                let repeats = sessions
                    .iter()
                    .flat_map(|s| (0..4).map(move |_| s.send_request("new".into(), FRESH.into())));
                for result in join_all(repeats).await {
                    assert_eq!(result.unwrap(), TurnResult::Completed("ready".into()));
                }
                assert_eq!(model.fresh.load(Ordering::SeqCst), SESSIONS);
                assert_eq!(model.held.load(Ordering::SeqCst), SESSIONS);
                for session in &sessions {
                    session.close().await.unwrap();
                }
                for (i, n) in retired {
                    let msg = if i < SESSIONS / 2 { small } else { &large };
                    assert_eq!(
                        sessions[i]
                            .send_request(format!("waiting-{n}"), msg.into())
                            .await
                            .unwrap(),
                        TurnResult::AdmissionRejected(expired)
                    );
                }
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
}
