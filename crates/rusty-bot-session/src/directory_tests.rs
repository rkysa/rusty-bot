use super::*;

fn stored(id: &str, namespace: &str, queue: &str) -> StoredSession {
    StoredSession::new(
        SessionConfig {
            id: id.into(),
            model: "test-model".into(),
            namespace: namespace.into(),
            task_queue: queue.into(),
            idle_timeout_ms: 1000,
            workspace: None,
            initial_history: ChatHistory::default(),
        },
        "test-workflow".into(),
    )
}

fn request(queue: &str, limit: usize, cursor: Option<SessionListCursor>) -> SessionListRequest {
    SessionListRequest::new(
        "ns".into(),
        queue.into(),
        SessionListOptions { limit, cursor },
    )
    .unwrap()
}

#[tokio::test]
async fn memory_lists_only_scoped_metadata_in_stable_pages() {
    let storage = MemorySessionStorage::default();
    for (id, ns, q) in [
        ("second", "ns", "q"),
        ("first", "ns", "q"),
        ("é", "ns", "q"),
        ("N", "other", "q"),
        ("Q", "ns", "other"),
    ] {
        storage.create(stored(id, ns, q)).await.unwrap();
    }
    let page = storage.list(request("q", 2, None)).await.unwrap();
    assert_eq!(
        page.sessions
            .iter()
            .map(|s| s.id.as_str())
            .collect::<Vec<_>>(),
        ["first", "second"]
    );
    assert!(page
        .sessions
        .iter()
        .all(|s| s.state == SessionListState::NotStarted
            && s.model == "test-model"
            && s.last_turn_id.is_none()));
    let cursor: SessionListCursor =
        serde_json::from_value(serde_json::to_value(page.next_cursor.unwrap()).unwrap()).unwrap();
    assert!(matches!(
        SessionListRequest::new(
            "ns".into(),
            "other".into(),
            SessionListOptions {
                limit: 2,
                cursor: Some(cursor.clone())
            }
        ),
        Err(SessionListError::InvalidRequest(_))
    ));

    storage
        .change(
            "first",
            SessionChange::Claim {
                run_id: "run".into(),
            },
        )
        .await
        .unwrap();
    storage
        .change(
            "first",
            SessionChange::Begin {
                run_id: "run".into(),
                request_id: "request".into(),
                text: "private conversation".into(),
            },
        )
        .await
        .unwrap();
    let first = storage.list(request("q", 1, None)).await.unwrap();
    assert_eq!(first.sessions[0].state, SessionListState::Open);
    assert_eq!(first.sessions[0].last_turn_id, Some(1));
    assert!(!serde_json::to_string(&first)
        .unwrap()
        .contains("private conversation"));
    assert!(storage
        .change(
            "first",
            SessionChange::Close {
                run_id: "run".into()
            }
        )
        .await
        .is_err());
    assert_eq!(storage.list(request("q", 1, None)).await.unwrap(), first);
    storage
        .change(
            "first",
            SessionChange::Finish {
                run_id: "run".into(),
                turn_id: 1,
                result: Ok("private answer".into()),
            },
        )
        .await
        .unwrap();
    storage
        .change(
            "first",
            SessionChange::Close {
                run_id: "run".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        storage.list(request("q", 1, None)).await.unwrap().sessions[0].state,
        SessionListState::Closed
    );

    // Changes to an earlier record and insertion before the cursor don't shift pages.
    storage.create(stored("middle", "ns", "q")).await.unwrap();
    let tail = storage.list(request("q", 1, Some(cursor))).await.unwrap();
    assert_eq!(tail.sessions[0].id, "é");
    assert!(tail.next_cursor.is_none());
    assert!(storage
        .list(request("missing", 50, None))
        .await
        .unwrap()
        .sessions
        .is_empty());
}

#[test]
fn listing_validates_page_size_cursor_and_adapter_order() {
    for limit in [0, MAX_SESSION_LIST_PAGE_SIZE + 1, usize::MAX] {
        assert!(SessionListRequest::new(
            "ns".into(),
            "q".into(),
            SessionListOptions {
                limit,
                cursor: None
            }
        )
        .is_err());
    }
    let invalid: SessionListCursor = serde_json::from_value(serde_json::json!({
        "version": 99, "namespace": "ns", "task_queue": "q", "after_id": "x"
    }))
    .unwrap();
    assert!(SessionListRequest::new(
        "ns".into(),
        "q".into(),
        SessionListOptions {
            limit: 1,
            cursor: Some(invalid)
        }
    )
    .is_err());
    let a = SessionListEntry::from(&stored("a", "ns", "q"));
    let b = SessionListEntry::from(&stored("b", "ns", "q"));
    let first = request("q", 1, None);
    assert!(matches!(
        first.finish(vec![b.clone(), a.clone()]),
        Err(SessionListError::InvalidPage)
    ));
    assert!(matches!(
        first.finish(vec![a.clone(), a.clone()]),
        Err(SessionListError::InvalidPage)
    ));
    assert!(matches!(
        first.finish(vec![a.clone(), b.clone(), b.clone()]),
        Err(SessionListError::InvalidPage)
    ));
    let page = first.finish(vec![a.clone(), b]).unwrap();
    assert!(matches!(
        request("q", 1, page.next_cursor).finish(vec![a]),
        Err(SessionListError::InvalidPage)
    ));
}

struct LegacyStorage;

#[async_trait]
impl SessionStorage for LegacyStorage {
    async fn create(&self, _: StoredSession) -> StorageResult<StoredSession> {
        unreachable!()
    }
    async fn read(&self, _: &str) -> StorageResult<StoredSession> {
        unreachable!()
    }
    async fn change(&self, _: &str, _: SessionChange) -> StorageResult<StoredSession> {
        unreachable!()
    }
}

#[tokio::test]
async fn old_adapters_opt_out_without_reading_documents() {
    assert!(matches!(
        LegacyStorage.list(request("q", 1, None)).await,
        Err(SessionListError::Unsupported)
    ));
}
