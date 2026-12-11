use super::*;
use crate::{streaming_tests::PausedModel, tests::FakeModel};
use rusty_bot_session::MemorySessionStorage;
use temporalio_client::{WorkflowExecutionInfo, WorkflowFetchHistoryOptions, WorkflowHandle};
use temporalio_common::protos::temporal::api::history::v1::history_event::Attributes;

fn options(queue: String) -> EngineOptions {
    EngineOptions {
        address: std::env::var("TEMPORAL_ADDRESS").unwrap(),
        namespace: std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()),
        task_queue: queue,
        idle_timeout: Duration::from_secs(30),
    }
}

async fn page(
    session: &Session,
    after: Option<&SessionEventCursor>,
    limit: usize,
) -> SessionEventPage {
    let SessionEvents::Page(page) = session.events(after, limit).await.unwrap() else {
        panic!("unexpected resync for a current cursor");
    };
    page
}

async fn wait_for_preview(
    session: &Session,
    mut after: Option<SessionEventCursor>,
    expected: &str,
) -> SessionEventCursor {
    loop {
        let page = page(session, after.as_ref(), 1).await;
        if let Some(event) = page.events.into_iter().next() {
            if let SessionEventKind::AssistantPreview { preview, .. } = &event.kind
                && preview.text == expected
            {
                return event.cursor;
            }
            after = Some(event.cursor);
        } else {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; scripted provider, no database"]
async fn progress_reconnects_mid_reply_and_observes_the_authoritative_completion() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let server = test_support::TestServer::connect("progress-stream").await;
        let model = Arc::new(PausedModel {
            advance: tokio::sync::Semaphore::new(0),
        });
        let host = Engine::connect(
            options(server.task_queue),
            model.clone(),
            Arc::new(MemorySessionStorage::default()),
        )
        .await
        .unwrap();
        let writer = host
            .start_session(server.workflow_id, "model".into())
            .await
            .unwrap();
        host.run_until(async {
            let request = writer.send_request("one".into(), "greet me".into());
            let observer = async {
                let first = wait_for_preview(&writer, None, "Hello").await;
                let snapshot = writer.snapshot_with_cursor().await.unwrap();
                assert_eq!(snapshot.cursor, first);
                let current = snapshot.snapshot.messages.last().unwrap();
                assert_eq!(current.status, MessageStatus::Generating);
                assert_eq!(current.message, ChatMessage::Assistant("Hello".into()));

                // A new transport/application consumer only needs the saved cursor.
                let saved_token = serde_json::to_string(&first).unwrap();
                let reader = host.resume_session(writer.id()).await.unwrap();
                assert_eq!(reader.run_id(), writer.run_id());
                let saved: SessionEventCursor = serde_json::from_str(&saved_token).unwrap();
                model.advance.add_permits(1);
                let second = wait_for_preview(&reader, Some(saved), "Hello, world").await;
                assert_eq!(reader.snapshot_with_cursor().await.unwrap().cursor, second);
                model.advance.add_permits(1);
                (reader, second)
            };
            let (result, (reader, cursor)) = tokio::join!(request, observer);
            assert_eq!(
                result.unwrap(),
                TurnResult::Completed("Hello, world!".into())
            );
            let remaining = page(&reader, Some(&cursor), 64).await;
            assert!(remaining.events.iter().any(|event| matches!(
                &event.kind,
                SessionEventKind::TurnFinished {
                    turn_id: 1,
                    outcome: SessionEventOutcome::Completed,
                    preview,
                } if preview.text == "Hello, world!"
            )));
            let canonical = reader.history_with_cursor().await.unwrap();
            assert_eq!(canonical.cursor, remaining.next_cursor);
            assert_eq!(
                canonical
                    .history
                    .entries
                    .last()
                    .unwrap()
                    .message
                    .text_only()
                    .unwrap(),
                "Hello, world!"
            );
            writer.close().await.unwrap();
        })
        .await
        .unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires TEMPORAL_ADDRESS; scripted provider, no database"]
async fn progress_survives_rollover_worker_restart_and_close_without_copying_the_journal() {
    tokio::time::timeout(Duration::from_secs(25), async {
        let server = test_support::TestServer::connect("progress-rollover").await;
        let options = options(server.task_queue);
        let storage = Arc::new(MemorySessionStorage::default());
        let first_model = Arc::new(FakeModel::default());
        let host = Engine::connect(options.clone(), first_model.clone(), storage.clone())
            .await
            .unwrap()
            .with_legacy_activity_payloads()
            .with_rollover_policy(RolloverPolicy {
                max_turns: 2,
                max_history_events: 8_000,
            })
            .unwrap();
        let session = host
            .start_session(server.workflow_id, "fake".into())
            .await
            .unwrap();
        let mut position = None;
        host.run_until(async {
            let first = session
                .send_request("one".into(), "hello".into())
                .await
                .unwrap();
            assert!(matches!(first, TurnResult::Completed(_)));
            let cursor = session.snapshot_with_cursor().await.unwrap().cursor;
            let second = session
                .send_request("two".into(), "again".into())
                .await
                .unwrap();
            assert!(matches!(second, TurnResult::Completed(_)));
            while session.current_run_id().await.unwrap() == session.run_id() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            position = Some(cursor);
        })
        .await
        .unwrap();
        assert_eq!(first_model.requests.lock().unwrap().len(), 2);
        drop(host);

        // Between workers, progress and atomic history/cursor reads only use storage.
        let events = page(&session, position.as_ref(), 64).await;
        assert!(matches!(
            events.events.first().unwrap().kind,
            SessionEventKind::TurnStarted { turn_id: 2, .. }
        ));
        assert!(matches!(
            events.events.last().unwrap().kind,
            SessionEventKind::TurnFinished { turn_id: 2, .. }
        ));
        assert!(!events.events.iter().any(|event| matches!(
            event.kind,
            SessionEventKind::ExecutionClosed | SessionEventKind::ExecutionOpened
        )));
        let baseline = session.history_with_cursor().await.unwrap();
        assert_eq!(baseline.cursor, events.next_cursor);

        let origin = WorkflowHandle::<_, chat_session_workflow::Run>::new(
            server.client,
            WorkflowExecutionInfo::builder()
                .namespace(options.namespace.clone())
                .workflow_id(session.workflow_id().to_string())
                .run_id(session.run_id().to_string())
                .build(),
        );
        let mut legacy_activity_ids = std::collections::BTreeSet::new();
        let mut legacy_session_receipts = 0;
        for event in origin
            .fetch_history(WorkflowFetchHistoryOptions::default())
            .into_events()
            .await
            .unwrap()
        {
            match event.attributes {
                Some(Attributes::ActivityTaskScheduledEventAttributes(scheduled))
                    if scheduled.activity_type.as_ref().is_some_and(|activity| {
                        activity.name == SessionActivities::load.name()
                            || activity.name == SessionActivities::change.name()
                    }) =>
                {
                    legacy_activity_ids.insert(event.event_id);
                }
                Some(Attributes::ActivityTaskCompletedEventAttributes(completed))
                    if legacy_activity_ids.contains(&completed.scheduled_event_id) =>
                {
                    let result = completed.result.unwrap();
                    let value: serde_json::Value =
                        serde_json::from_slice(&result.payloads[0].data).unwrap();
                    assert!(value.get("turns").is_some());
                    assert!(value.get("event_journal").is_none());
                    legacy_session_receipts += 1;
                }
                _ => {}
            }
        }
        assert!(
            legacy_session_receipts > 0,
            "exercise the compatibility payload path"
        );

        let fresh_model = Arc::new(FakeModel::default());
        let fresh = Engine::connect(options, fresh_model.clone(), storage)
            .await
            .unwrap();
        fresh
            .run_until(async {
                let resumed = fresh.resume_session(session.id()).await.unwrap();
                assert_ne!(resumed.run_id(), session.run_id());
                assert_eq!(resumed.workflow_id(), session.workflow_id());
                assert_eq!(
                    resumed
                        .send_request("two".into(), "again".into())
                        .await
                        .unwrap(),
                    TurnResult::Completed("reply to again; 2 prior messages".into())
                );
                assert!(
                    page(&resumed, Some(&baseline.cursor), 64)
                        .await
                        .events
                        .is_empty()
                );
                assert!(fresh_model.requests.lock().unwrap().is_empty());
                resumed.close().await.unwrap();
                let closed = page(&session, Some(&baseline.cursor), 64).await;
                assert_eq!(closed.events.len(), 1);
                assert_eq!(closed.events[0].kind, SessionEventKind::ExecutionClosed);

                let reopened = fresh.resume_session(session.id()).await.unwrap();
                assert_ne!(reopened.run_id(), resumed.run_id());
                assert!(matches!(
                    reopened
                        .send_request("three".into(), "next".into())
                        .await
                        .unwrap(),
                    TurnResult::Completed(_)
                ));
                let latest = page(&session, Some(&closed.next_cursor), 64).await;
                assert_eq!(
                    latest.events.first().unwrap().kind,
                    SessionEventKind::ExecutionOpened
                );
                assert!(matches!(
                    latest.events.last().unwrap().kind,
                    SessionEventKind::TurnFinished { turn_id: 3, .. }
                ));
                assert_eq!(
                    session.history_with_cursor().await.unwrap().cursor,
                    latest.next_cursor
                );
                reopened.close().await.unwrap();
            })
            .await
            .unwrap();
        assert_eq!(fresh_model.requests.lock().unwrap().len(), 1);
    })
    .await
    .unwrap();
}
