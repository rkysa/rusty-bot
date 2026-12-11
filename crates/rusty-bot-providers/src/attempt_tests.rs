//! Exercise actual HTTP attempts, not just provider invocations.
use super::*;

#[tokio::test]
async fn one_operation_reports_each_physical_send_and_response() {
    let (url, count, server) = server(vec![
        Reply::Status(
            "429 Too Many Requests",
            "Retry-After: 0\r\nx-request-id: req-429\r\n",
        ),
        Reply::Status("503 Unavailable", "x-request-id: not a safe id\r\n"),
        Reply::Body(success()),
    ])
    .await;
    let (tx, mut rx) = mpsc::channel(16);
    let mut cfg = config();
    cfg.endpoint = url;
    cfg.retry = fast();
    cfg.attempt_tap = Some(AttemptTap::new("west", tx).unwrap());
    let client = Client::new(cfg, Api::Chat, Arc::new(Credentials(AtomicUsize::new(0)))).unwrap();
    generate(&client, CancellationToken::new()).await.0.unwrap();
    let mut events = Vec::new();
    while let Ok(e) = rx.try_recv() {
        events.push(e);
    }
    assert_eq!(count.load(Ordering::SeqCst), 3);
    assert_eq!(events.len(), 9);
    for (i, batch) in events.as_chunks::<3>().0.iter().enumerate() {
        assert!(batch.iter().all(|e| e.attempt == i as u32 + 1
            && e.target == "west"
            && e.operation == events[0].operation));
        assert!(matches!(batch[0].stage, AttemptStage::Send));
        let AttemptStage::Response {
            status,
            retry_after,
            request_id,
        } = &batch[1].stage
        else {
            panic!("missing response: {:?}", batch[1])
        };
        assert_eq!(*status, [429, 503, 200][i]);
        assert_eq!(request_id.as_deref(), (i == 0).then_some("req-429"));
        assert_eq!(*retry_after, (i == 0).then_some(Duration::ZERO));
        let AttemptStage::Finished { error, emitted, .. } = batch[2].stage else {
            panic!("missing terminal attempt")
        };
        assert_eq!(
            error,
            [
                Some(ModelErrorKind::RateLimited),
                Some(ModelErrorKind::Server),
                None
            ][i]
        );
        assert_eq!(emitted, i == 2);
    }
    server.abort();
}

#[tokio::test]
async fn first_event_and_idle_timeouts_are_distinct_and_the_tap_never_blocks() {
    // The transport deliberately withholds a credential-sized suffix. A comment
    // flushes the first *complete* SSE message without creating another event.
    let first = format!(
        "data: {}\n\n:{}\n\n",
        chat(json!({"role":"assistant","content":"partial"}), Value::Null),
        "x".repeat(128)
    );
    for (reply, cause) in [
        (Reply::Stall, ModelErrorCause::FirstEventTimeout),
        (Reply::PartialThenStall(first), ModelErrorCause::IdleTimeout),
    ] {
        let (url, count, server) = server(vec![reply]).await;
        let (tx, mut rx) = mpsc::channel(1); // Never drain during generation.
        let mut cfg = config();
        cfg.endpoint = url;
        cfg.retry = if cause == ModelErrorCause::FirstEventTimeout {
            RetryPolicy {
                retries: 0,
                ..fast()
            }
        } else {
            fast()
        };
        cfg.timeout = Duration::from_secs(4);
        cfg.phase_timeouts = PhaseTimeouts {
            first_event: Some(Duration::from_millis(500)),
            stream_idle: Some(Duration::from_millis(80)),
            ..Default::default()
        };
        cfg.attempt_tap = Some(AttemptTap::new("local", tx).unwrap());
        let client =
            Client::new(cfg, Api::Chat, Arc::new(Credentials(AtomicUsize::new(0)))).unwrap();
        let (res, events) = generate(&client, CancellationToken::new()).await;
        let error = res.unwrap_err();
        assert_eq!(error.cause, Some(cause));
        assert_eq!(error.wire_attempt, Some(1));
        assert_eq!(
            events.is_empty(),
            cause == ModelErrorCause::FirstEventTimeout
        );
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert!(matches!(rx.try_recv().unwrap().stage, AttemptStage::Send));
        server.abort();
    }
}
