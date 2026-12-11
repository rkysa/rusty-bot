use super::*;

fn configured() -> StoredSession {
    let mut stored = StoredSession::new(
        SessionConfig {
            id: "session".into(), model: "fixture".into(), namespace: "test".into(),
            task_queue: "queue".into(), idle_timeout_ms: 20_000, workspace: None,
            initial_history: ChatHistory::default(),
        },
        "workflow".into(),
    );
    stored.runtime_revision = Some("agent-v3-test".into());
    stored.configure_admission(AdmissionLimits {
        max_input_bytes: 48, max_pending_bytes: 52, max_pending: 2,
        queue_timeout_ms: 100, max_never_started: 3,
    }).unwrap();
    claim(&mut stored, "r1");
    stored
}

fn change(owner: &str, op: DurableChange) -> SessionChange {
    SessionChange::Runtime { run_id: owner.into(), op }
}

fn claim(s: &mut StoredSession, owner: &str) {
    s.apply(&change(owner, DurableChange::Claim {
        revision: "agent-v3-test".into(), claim: Box::new(SessionChange::Claim { run_id: owner.into() }),
    })).unwrap();
}

fn stage(s: &mut StoredSession, owner: &str, id: &str, text: &str, now_ms: u64) -> StorageResult<()> {
    s.apply(&change(owner, DurableChange::StageBounded {
        request: id.into(), input: StagedInput::Text(text.into()), now_ms, timeout_ms: 1_000,
    }))
}

fn begin(s: &mut StoredSession, owner: &str, id: &str, now_ms: u64) -> StorageResult<()> {
    s.apply(&change(owner, DurableChange::BeginBounded { request: id.into(), now_ms, timeout_ms: 1_000 }))
}

#[test]
fn guarded_admission_bounds_waiting_bytes_and_count_and_never_expires_active_work() {
    let mut s = configured();
    assert!(matches!(stage(&mut s, "r1", "too-big", &"a".repeat(48), 5), Err(StorageError::Admission(AdmissionError::InputTooLarge))));
    stage(&mut s, "r1", "a", &"a".repeat(28), 5).unwrap();
    assert!(matches!(stage(&mut s, "r1", "over-bytes", &"a".repeat(12), 5), Err(StorageError::Admission(AdmissionError::QueueFull))));
    stage(&mut s, "r1", "b", "b", 5).unwrap();
    assert!(matches!(stage(&mut s, "r1", "over-count", "c", 5), Err(StorageError::Admission(AdmissionError::QueueFull))));
    assert!(s.queued_request("too-big").is_none());
    assert!(s.queued_request("over-bytes").is_none());
    assert_eq!(s.queued_request("b"), Some(QueuedRequest::Waiting { expires_at_ms: Some(105) }));
    begin(&mut s, "r1", "a", 104).unwrap();
    s.apply(&change("workflow", DurableChange::ExpirePending { now_ms: 105 })).unwrap();
    assert_eq!(s.queued_request("b"), Some(QueuedRequest::NeverStarted(NeverStartedReason::Expired)));
    assert!(s.request_turn("a").is_some_and(|turn| turn.result.is_none()));
    assert!(s.queued_request("a").is_none());
    begin(&mut s, "r1", "b", 105).unwrap();
    assert!(s.request_turn("b").is_none());
}

#[test]
fn guarded_admission_keeps_id_tombstones_across_close_and_storage_roundtrip() {
    let mut s = configured();
    stage(&mut s, "r1", "expired", "A", 0).unwrap();
    begin(&mut s, "r1", "expired", 100).unwrap();
    stage(&mut s, "r1", "b", "B", 101).unwrap();
    assert!(matches!(stage(&mut s, "r1", "b", "changed", 101), Err(StorageError::Conflict(_))));
    s.apply(&SessionChange::Close { run_id: "r1".into() }).unwrap();
    let mut s: StoredSession = serde_json::from_slice(&serde_json::to_vec(&s).unwrap()).unwrap();
    claim(&mut s, "r2");
    assert!(matches!(stage(&mut s, "r1", "never-staged", "N", 102), Err(StorageError::Admission(AdmissionError::ExecutionNotReady))));
    for (id, reason) in [("expired", NeverStartedReason::Expired), ("b", NeverStartedReason::ExecutionClosed)] {
        assert!(matches!(stage(&mut s, "r2", id, "attempted reuse", 102), Err(StorageError::Admission(AdmissionError::NeverStarted(r))) if r == reason));
        assert_eq!(s.queued_request(id), Some(QueuedRequest::NeverStarted(reason)));
    }
    stage(&mut s, "r2", "c", "C", 102).unwrap();
    assert!(matches!(stage(&mut s, "r2", "new", "new", 102), Err(StorageError::Admission(AdmissionError::RetiredIdLimit))));
    begin(&mut s, "r2", "c", 102).unwrap();
    stage(&mut s, "r2", "new", "new", 102).unwrap();
}
