use super::*;
use sqlx::PgPool;

async fn setup() -> (PgPool, PgSessionStorage, StoredSession) {
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&std::env::var("RUSTY_TEST_DATABASE_URL").expect("dedicated database URL"))
        .await
        .unwrap();
    let storage = PgSessionStorage::new(pool.clone()).with_incremental_turns();
    storage.migrate().await.unwrap();
    (pool, storage, fresh_session())
}

fn fresh_session() -> StoredSession {
    let id = format!("per-turn-{}", uuid::Uuid::new_v4());
    StoredSession::new(
        SessionConfig {
            workspace: None,
            model: "test".into(),
            namespace: "per-turn-test".into(),
            task_queue: id.clone(),
            idle_timeout_ms: 1_000,
            initial_history: ChatHistory {
                entries: vec![HistoryEntry::completed(
                    "system",
                    ConversationMessage::system("instructions"),
                )],
                ..Default::default()
            },
            id,
        },
        uuid::Uuid::new_v4().to_string(),
    )
}

async fn delete(pool: &PgPool, id: &str) {
    sqlx::query("DELETE FROM rusty_bot_sessions WHERE id = $1")
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
}

fn begin(run: &str, request_id: &str) -> SessionChange {
    SessionChange::Begin {
        run_id: run.into(),
        request_id: request_id.into(),
        text: "question".into(),
    }
}

fn call(turn: u64, id: &str) -> SessionChange {
    let mut entry = HistoryEntry::completed(
        format!("turn:{turn}:step:0"),
        ConversationMessage::Assistant {
            content: vec![ContentBlock::ToolCall {
                call: ToolInvocation {
                    name: "probe".into(),
                    id: id.into(),
                    arguments: serde_json::json!({}),
                },
            }],
        },
    );
    entry.turn_id = Some(turn);
    SessionChange::AppendStep {
        run_id: "run".into(),
        turn_id: turn,
        entry: Box::new(entry),
    }
}

fn result(turn: u64, call_id: &str, body: &str) -> SessionChange {
    let mut entry = HistoryEntry::completed(
        format!("turn:{turn}:step:1"),
        ConversationMessage::Tool {
            call_id: call_id.into(),
            name: "probe".into(),
            content: vec![ContentBlock::text(body)],
            is_error: false,
        },
    );
    entry.turn_id = Some(turn);
    SessionChange::AppendStep {
        run_id: "run".into(),
        turn_id: turn,
        entry: Box::new(entry),
    }
}

fn finish(turn: u64) -> SessionChange {
    let mut entry = HistoryEntry::completed(
        format!("turn:{turn}:assistant"),
        ConversationMessage::assistant("done"),
    );
    entry.turn_id = Some(turn);
    // JSONB can round-trip this Value as an integer with a longer spelling.
    // Require the exact canonical value and its original compact byte count.
    entry.metadata.insert(
        "numeric".into(),
        serde_json::json!([1e18_f64, 51.248_178_375_505_404_f64]),
    );
    SessionChange::FinishResponse {
        run_id: "run".into(),
        turn_id: turn,
        response: Box::new(entry),
    }
}

async fn apply(
    storage: &impl SessionStorage,
    expected: &mut StoredSession,
    change: SessionChange,
) -> SessionChangeSummary {
    expected.apply(&change).unwrap();
    let summary = SessionChangeSummary::from_session(expected, &change).unwrap();
    assert_eq!(
        storage
            .change_summary(&expected.config.id, change)
            .await
            .unwrap(),
        summary
    );
    summary
}

#[tokio::test]
#[ignore = "requires RUSTY_TEST_DATABASE_URL pointing to a dedicated test database"]
async fn layouts_coexist_and_per_turn_writes_match_the_canonical_transition() {
    let (pool, storage, mut stored) = setup().await;
    let id = stored.config.id.clone();
    let plain = PgSessionStorage::new(pool.clone());
    let mut legacy = stored.clone();
    legacy.config.id = format!("{id}-legacy");
    legacy.workflow_id.push_str("-legacy");
    plain.create(legacy.clone()).await.unwrap();
    assert_eq!(storage.create(legacy.clone()).await.unwrap(), legacy);
    let (a, b) = tokio::join!(
        storage.create(stored.clone()),
        storage.create(stored.clone())
    );
    assert_eq!(a.unwrap(), stored);
    assert_eq!(b.unwrap(), stored);
    assert_eq!(plain.read(&id).await.unwrap(), stored);
    // The new root is a tagged envelope, not a partial old-format transcript.
    assert!(sqlx::query_scalar::<_, Json<StoredSession>>(
        "SELECT document FROM rusty_bot_sessions WHERE id = $1"
    )
    .bind(&id)
    .fetch_one(&pool)
    .await
    .is_err());
    assert_eq!(
        sqlx::query_scalar::<_, Json<StoredSession>>(
            "SELECT document FROM rusty_bot_sessions WHERE id = $1"
        )
        .bind(&legacy.config.id)
        .fetch_one(&pool)
        .await
        .unwrap()
        .0,
        legacy
    );
    let claim = SessionChange::Claim {
        run_id: "run".into(),
    };
    apply(&plain, &mut stored, claim).await;
    let first = begin("run", "original");
    let (a, b) = tokio::join!(
        storage.change_summary(&id, first.clone()),
        plain.change_summary(&id, first.clone())
    );
    stored.apply(&first).unwrap();
    let summary = SessionChangeSummary::from_session(&stored, &first).unwrap();
    assert_eq!(a.unwrap(), summary);
    assert_eq!(b.unwrap(), summary);
    for change in [
        call(1, "used"),
        result(1, "used", "exact α\r\n"),
        finish(1),
        finish(1),
    ] {
        apply(&storage, &mut stored, change).await;
    }
    let version = || {
        sqlx::query_scalar::<_, String>(
        "SELECT xmin::text FROM rusty_bot_session_turns_v1 WHERE session_id = $1 AND turn_id = 1",
    ).bind(id.clone()).fetch_one(&pool)
    };
    let sealed_version = version().await.unwrap();
    apply(&storage, &mut stored, begin("run", "failed")).await;
    let before = stored.clone();
    assert!(
        matches!(storage.change_summary(&id, call(2, "used")).await, Err(StorageError::Conflict(error)) if error.contains("duplicate tool call ID"))
    );
    assert_eq!(storage.read(&id).await.unwrap(), before);
    apply(&storage, &mut stored, call(2, "reuse-failed")).await;
    apply(
        &storage,
        &mut stored,
        SessionChange::FinishStopped {
            run_id: "run".into(),
            turn_id: 2,
            stop: TurnStop {
                reason: TurnStopReason::Cancelled,
                uncertain_tool: None,
            },
        },
    )
    .await;
    apply(&storage, &mut stored, begin("run", "pending")).await;
    let page = storage
        .history_page(
            &id,
            &stored.workflow_id,
            SessionHistoryOptions {
                limit: 4,
                cursor: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(page.through_turn_id, 2);
    assert_eq!(page.entries, stored.history().entries[..4]);
    apply(&storage, &mut stored, call(3, "reuse-failed")).await;
    apply(
        &storage,
        &mut stored,
        result(3, "reuse-failed", "reused legitimately"),
    )
    .await;
    apply(&storage, &mut stored, finish(3)).await;
    let next = storage
        .history_page(
            &id,
            &stored.workflow_id,
            SessionHistoryOptions {
                limit: 100,
                cursor: page.next_cursor,
            },
        )
        .await
        .unwrap();
    assert_eq!(next.through_turn_id, 2);
    assert_eq!(next.entries, stored.history().entries[4..7]);
    assert!(next.next_cursor.is_none());
    assert_eq!(
        version().await.unwrap(),
        sealed_version,
        "old turn was rewritten"
    );
    assert_eq!(apply(&storage, &mut stored, first).await.last_turn_id, 1);
    assert_eq!(
        storage.read_request(&id, "original").await.unwrap().turn,
        stored.request_turn("original").cloned()
    );
    apply(&storage, &mut stored, begin("run", "abandoned")).await;
    apply(
        &storage,
        &mut stored,
        SessionChange::Claim {
            run_id: "replacement".into(),
        },
    )
    .await;
    assert!(storage
        .change_summary(
            &id,
            SessionChange::Claim {
                run_id: "run".into()
            }
        )
        .await
        .is_err());
    assert_eq!(
        storage.read_latest(&id).await.unwrap().turn.as_ref(),
        stored.turns.last()
    );
    assert_eq!(
        storage
            .poll_events(&id, &stored.workflow_id, None, 64)
            .await
            .unwrap(),
        stored.events(None, 64).unwrap()
    );
    assert_eq!(plain.read(&id).await.unwrap(), stored);

    let mut child = stored
        .clone()
        .into_branch(format!("{id}-child"), "child-workflow".into(), 3)
        .unwrap();
    storage.create(child.clone()).await.unwrap();
    assert!(storage
        .read_request(&child.config.id, "original")
        .await
        .unwrap()
        .turn
        .is_none());
    apply(
        &storage,
        &mut child,
        SessionChange::Claim {
            run_id: "branch".into(),
        },
    )
    .await;
    assert_eq!(
        apply(&storage, &mut child, begin("branch", "original"))
            .await
            .last_turn_id,
        4
    );
    let page = storage
        .list(
            SessionListRequest::new(
                stored.config.namespace.clone(),
                stored.config.task_queue.clone(),
                SessionListOptions::default(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        page.sessions,
        [&stored, &child, &legacy].map(SessionListEntry::from)
    );
    for id in [&id, &child.config.id, &legacy.config.id] {
        delete(&pool, id).await;
    }
}

#[tokio::test]
#[ignore = "requires RUSTY_TEST_DATABASE_URL pointing to a dedicated test database"]
async fn checkpoint_loads_use_indexed_older_calls_and_keep_the_verified_boundary() {
    let (pool, storage, mut stored) = setup().await;
    stored.context = Some(ContextSettings::AutoCompact {
        budget: ContextBudget::new(10_000),
        keep_recent_turns: 1,
        compactor_revision: "test".into(),
    });
    let id = stored.config.id.clone();
    storage.create(stored.clone()).await.unwrap();
    for change in [
        SessionChange::Claim {
            run_id: "run".into(),
        },
        begin("run", "one"),
        call(1, "already-used"),
        result(1, "already-used", "raw"),
        finish(1),
        begin("run", "two"),
        finish(2),
        begin("run", "three"),
        finish(3),
        begin("run", "four"),
        SessionChange::BeginDraft {
            run_id: "run".into(),
            turn_id: 4,
            message_id: "turn:4:step:0".into(),
        },
    ] {
        apply(&storage, &mut stored, change).await;
    }
    let checkpoint = |through_turn_id| SessionChange::SaveContextCheckpoint {
        run_id: "run".into(),
        turn_id: 4,
        message_id: "turn:4:step:0".into(),
        expected_through_turn_id: None,
        checkpoint: ContextCheckpoint {
            through_turn_id,
            summary: "old context".into(),
        },
    };
    assert!(storage.change_summary(&id, checkpoint(3)).await.is_err());
    apply(&storage, &mut stored, checkpoint(2)).await;
    let model = storage.read_model_transcript(&id).await.unwrap();
    assert!(model.earlier_calls_indexed);
    assert_eq!(
        model.session.turns.iter().map(|t| t.id).collect::<Vec<_>>(),
        [2, 3, 4]
    );
    assert_eq!(model.session.context_checkpoint, stored.context_checkpoint);
    let candidate = call(4, "already-used");
    let SessionChange::AppendStep { entry, .. } = &candidate else {
        unreachable!()
    };
    assert!(storage.has_prior_tool_call(&id, 4, entry).await.unwrap());
    assert!(storage.change_summary(&id, candidate).await.is_err());
    assert_eq!(storage.read(&id).await.unwrap(), stored);
    delete(&pool, &id).await;
}

// Same transitions against the document contract and the indexed layout. A
// confirmed second sibling must remain addressable even when the first never acked.
async fn sparse_receipt_contract(storage: &impl SessionStorage, mut stored: StoredSession) {
    use DurableChange as D;
    let id = stored.config.id.clone();
    let workflow = stored.workflow_id.clone();
    let revision = "agent-v2-contract".to_owned();
    stored.runtime_revision = Some(revision.clone());
    storage.create(stored.clone()).await.unwrap();
    let op = |op| SessionChange::Runtime {
        run_id: "run".into(),
        op,
    };
    let stage = SessionChange::Runtime {
        run_id: workflow.clone(),
        op: D::Stage {
            request: "q".into(),
            input: StagedInput::Text("inspect".into()),
        },
    };
    for change in [
        op(D::Claim {
            revision,
            claim: Box::new(SessionChange::Claim {
                run_id: "run".into(),
            }),
        }),
        stage.clone(),
        stage,
        op(D::Begin {
            request: "q".into(),
        }),
    ] {
        apply(storage, &mut stored, change).await;
    }
    let content = ["first", "second"].map(|id| ContentBlock::ToolCall {
        call: ToolInvocation {
            id: id.into(),
            name: "read".into(),
            arguments: serde_json::json!({"path":id}),
        },
    });
    let mut plan = HistoryEntry::completed(
        "turn:1:step:0",
        ConversationMessage::Assistant {
            content: content.into(),
        },
    );
    plan.turn_id = Some(1);
    apply(
        storage,
        &mut stored,
        SessionChange::AppendStep {
            run_id: "run".into(),
            turn_id: 1,
            entry: Box::new(plan),
        },
    )
    .await;
    for ordinal in 0..2 {
        for action in [
            D::Allow {
                turn: 1,
                plan: 0,
                ordinal,
            },
            D::Start {
                turn: 1,
                plan: 0,
                ordinal,
            },
        ] {
            apply(storage, &mut stored, op(action)).await;
        }
    }
    let mut entry = HistoryEntry::completed(
        "turn:1:step:2",
        ConversationMessage::Tool {
            call_id: "second".into(),
            name: "read".into(),
            content: vec![ContentBlock::text("confirmed body")],
            is_error: false,
        },
    );
    entry.turn_id = Some(1);
    let receipt = op(D::Receipt {
        turn: 1,
        plan: 0,
        ordinal: 1,
        entry: Box::new(entry.clone()),
    });
    for change in [
        receipt.clone(),
        receipt,
        op(D::Stop {
            turn: 1,
            reason: TurnStopReason::Cancelled,
        }),
    ] {
        apply(storage, &mut stored, change).await;
    }
    let canonical = stored.history().entries;
    assert_eq!(canonical.last(), Some(&entry));
    let turn = storage.read_request(&id, "q").await.unwrap().turn.unwrap();
    assert_eq!(
        turn.unacknowledged_tools()
            .map(|c| c.id.as_str())
            .collect::<Vec<_>>(),
        ["first"]
    );
    assert_eq!(storage.read(&id).await.unwrap(), stored);
    let mut cursor = None;
    let mut entries = Vec::new();
    loop {
        let page = storage
            .history_page(&id, &workflow, SessionHistoryOptions { limit: 1, cursor })
            .await
            .unwrap();
        entries.extend(page.entries);
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(entries, canonical);
    assert_eq!(
        stored.generation_history().unwrap(),
        stored.config.initial_history
    );
}

#[tokio::test]
async fn document_contract_preserves_sparse_reference_receipts() {
    sparse_receipt_contract(&MemorySessionStorage::default(), fresh_session()).await;
}

#[tokio::test]
#[ignore = "requires RUSTY_TEST_DATABASE_URL pointing to a dedicated test database"]
async fn per_turn_indexes_sparse_reference_receipts_after_a_stop() {
    let (pool, storage, stored) = setup().await;
    let id = stored.config.id.clone();
    sparse_receipt_contract(&storage, stored).await;
    delete(&pool, &id).await;
}

#[tokio::test]
#[ignore = "requires RUSTY_TEST_DATABASE_URL pointing to a dedicated test database"]
async fn indexed_page_budget_is_exact_and_large_entries_are_not_truncated() {
    let (pool, storage, mut stored) = setup().await;
    let id = stored.config.id.clone();
    storage.create(stored.clone()).await.unwrap();
    let finish = |turn, bytes| SessionChange::Finish {
        run_id: "run".into(),
        turn_id: turn,
        result: Ok("é".repeat(bytes / 2)),
    };
    let cap = MAX_SESSION_HISTORY_PAGE_BYTES;
    for change in [
        SessionChange::Claim {
            run_id: "run".into(),
        },
        begin("run", "one"),
        finish(1, cap / 2),
        begin("run", "two"),
        finish(2, cap / 2),
        begin("run", "three"),
        finish(3, cap),
    ] {
        apply(&storage, &mut stored, change).await;
    }
    let mut cursor = None;
    for expected_count in [4, 2] {
        let options = SessionHistoryOptions {
            cursor,
            ..SessionHistoryOptions::default()
        };
        let page = storage
            .history_page(&id, &stored.workflow_id, options.clone())
            .await
            .unwrap();
        assert_eq!(
            page,
            stored.history_page(&stored.workflow_id, options).unwrap()
        );
        assert_eq!(page.entries.len(), expected_count);
        cursor = page.next_cursor;
    }
    assert!(
        matches!(storage.history_page(&id, &stored.workflow_id, SessionHistoryOptions { cursor, ..SessionHistoryOptions::default() }).await,
        Err(SessionHistoryPageError::EntryTooLarge { entry_id, bytes }) if entry_id == "turn:3:assistant" && bytes > cap)
    );
    delete(&pool, &id).await;
}
