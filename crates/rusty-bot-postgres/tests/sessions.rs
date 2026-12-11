//! Opt-in contract test; only use a dedicated database supplied by the caller.
use rusty_bot_postgres::PgSessionStorage;
use rusty_bot_session::*;
use sqlx::{postgres::PgPoolOptions, types::Json, AssertSqlSafe};

#[path = "sessions/per_turn.rs"]
mod per_turn;

#[tokio::test]
#[ignore = "requires RUSTY_TEST_DATABASE_URL pointing to a dedicated test database"]
async fn postgres_shared_storage_conformance_and_layout_capabilities() {
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&std::env::var("RUSTY_TEST_DATABASE_URL").expect("dedicated database URL"))
        .await
        .unwrap();
    let whole = PgSessionStorage::new(pool.clone());
    let indexed = whole.clone().with_incremental_turns();
    indexed.migrate().await.unwrap();
    for adapter in [&whole, &indexed] {
        let id = format!("adapter-conformance-{}", uuid::Uuid::new_v4());
        let second = adapter.clone();
        let result = storage_conformance::verify(adapter, &second, &id).await;
        let layout = indexed.capabilities_for(&id).await;
        sqlx::query("DELETE FROM rusty_bot_sessions WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        result.unwrap();
        assert_eq!(layout.unwrap(), adapter.capabilities());
    }
}

#[tokio::test]
#[ignore = "requires RUSTY_TEST_DATABASE_URL pointing to a dedicated test database"]
async fn postgres_session_transactions_and_reopen() {
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&std::env::var("RUSTY_TEST_DATABASE_URL").expect("dedicated database URL"))
        .await
        .unwrap();
    let storage = PgSessionStorage::new(pool.clone());
    storage.migrate().await.unwrap();
    let id = format!("adapter-test-{}", uuid::Uuid::new_v4());
    let config = SessionConfig {
        workspace: None,
        id: id.clone(),
        model: "fake".into(),
        namespace: "default".into(),
        task_queue: "test".into(),
        idle_timeout_ms: 1000,
        initial_history: Default::default(),
    };
    let (a, b) = tokio::join!(
        storage.create(StoredSession::new(config.clone(), "first".into())),
        storage.create(StoredSession::new(config, "second".into()))
    );
    assert_eq!(a.unwrap().workflow_id, b.unwrap().workflow_id);
    storage
        .change(
            &id,
            SessionChange::Claim {
                run_id: "run".into(),
            },
        )
        .await
        .unwrap();
    let begin = SessionChange::Begin {
        run_id: "run".into(),
        request_id: "request".into(),
        text: "hello".into(),
    };
    let (a, b) = tokio::join!(
        storage.change(&id, begin.clone()),
        storage.change(&id, begin)
    );
    assert_eq!(a.unwrap().turns.len(), 1);
    assert_eq!(b.unwrap().turns.len(), 1);
    let draft = |sequence, text: &str| SessionChange::Draft {
        run_id: "run".into(),
        turn_id: 1,
        sequence,
        text: text.into(),
    };
    let (a, b) = tokio::join!(
        storage.change(&id, draft(2, "new")),
        storage.change(&id, draft(1, "old"))
    );
    a.unwrap();
    b.unwrap();
    assert_eq!(storage.read(&id).await.unwrap().turns[0].draft, "new");
    storage
        .change(
            &id,
            SessionChange::Finish {
                run_id: "run".into(),
                turn_id: 1,
                result: Ok("final".into()),
            },
        )
        .await
        .unwrap();
    storage
        .change(
            &id,
            SessionChange::Close {
                run_id: "run".into(),
            },
        )
        .await
        .unwrap();
    let reopened = PgSessionStorage::new(pool.clone());
    reopened
        .change(
            &id,
            SessionChange::Claim {
                run_id: "new".into(),
            },
        )
        .await
        .unwrap();
    assert!(storage
        .change(
            &id,
            SessionChange::Claim {
                run_id: "run".into()
            }
        )
        .await
        .is_err());
    assert!(storage.change(&id, draft(999, "stale")).await.is_err());
    let before = storage.read(&id).await.unwrap();
    assert_eq!(before.completed_context().len(), 2);
    assert!(storage
        .change(
            &id,
            SessionChange::Begin {
                run_id: "new".into(),
                request_id: "request".into(),
                text: "conflict".into()
            }
        )
        .await
        .is_err());
    assert_eq!(storage.read(&id).await.unwrap(), before);
    // Clean only the unique row this test created; retain the database and schema.
    sqlx::query("DELETE FROM rusty_bot_sessions WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires RUSTY_TEST_DATABASE_URL pointing to a dedicated test database"]
async fn postgres_listing_migrates_existing_rows_and_tracks_old_writer_updates() {
    let url = std::env::var("RUSTY_TEST_DATABASE_URL").expect("dedicated database URL");
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let schema = format!("list_test_{}", uuid::Uuid::new_v4().simple());
    let other = format!("{schema}_other");
    // These identifiers are fixed strings plus locally generated UUID hex only.
    sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE SCHEMA {schema}; CREATE SCHEMA {other};
         CREATE TABLE {other}.unrelated (id TEXT);
         CREATE INDEX rusty_bot_session_list_idx ON {other}.unrelated (id);"
    )))
    .execute(&admin)
    .await
    .unwrap();
    let scope = format!("{schema}, {other}");
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |conn, _| {
            let scope = scope.clone();
            Box::pin(async move {
                sqlx::query("SELECT set_config('search_path', $1, false)")
                    .bind(scope)
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE rusty_bot_sessions (id TEXT PRIMARY KEY, document JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())")
        .execute(&pool).await.unwrap();
    let make = |id: &str, namespace: &str, queue: &str| {
        StoredSession::new(
            SessionConfig {
                id: id.into(),
                model: "test-model".into(),
                namespace: namespace.into(),
                task_queue: queue.into(),
                idle_timeout_ms: 1_000,
                initial_history: ChatHistory::default(),
                workspace: None,
            },
            format!("w-{id}"),
        )
    };
    let mut legacy = make("abc", "test", "queue");
    sqlx::query("INSERT INTO rusty_bot_sessions(id, document) VALUES ($1, $2)")
        .bind(&legacy.config.id)
        .bind(Json(&legacy))
        .execute(&pool)
        .await
        .unwrap();
    let storage = PgSessionStorage::new(pool.clone());
    let (a, b) = tokio::join!(storage.migrate(), storage.migrate());
    a.unwrap();
    b.unwrap();
    assert_eq!(storage.read("abc").await.unwrap(), legacy);
    for (id, ns, q) in [
        ("z", "test", "queue"),
        ("é", "test", "queue"),
        ("private-a", "elsewhere", "queue"),
        ("private-b", "test", "other"),
    ] {
        storage.create(make(id, ns, q)).await.unwrap();
    }
    let request = |cursor| {
        SessionListRequest::new(
            "test".into(),
            "queue".into(),
            SessionListOptions { limit: 2, cursor },
        )
        .unwrap()
    };
    let first = storage.list(request(None)).await.unwrap();
    assert_eq!(
        first
            .sessions
            .iter()
            .map(|e| e.id.as_str())
            .collect::<Vec<_>>(),
        ["abc", "z"]
    );
    assert_eq!(first.sessions[0], SessionListEntry::from(&legacy));
    let last = storage.list(request(first.next_cursor)).await.unwrap();
    assert_eq!(last.sessions.len(), 1);
    assert_eq!(last.sessions[0].id, "é");
    assert!(last.next_cursor.is_none());

    // Old binaries only update the JSONB, not any derived directory metadata.
    let run = "legacy-worker";
    for change in [
        SessionChange::Claim { run_id: run.into() },
        SessionChange::Begin {
            run_id: run.into(),
            request_id: "a".into(),
            text: "not directory data".into(),
        },
        SessionChange::Finish {
            run_id: run.into(),
            turn_id: 1,
            result: Ok("answer".into()),
        },
        SessionChange::Close { run_id: run.into() },
    ] {
        legacy.apply(&change).unwrap();
    }
    sqlx::query("UPDATE rusty_bot_sessions SET document = $2 WHERE id = $1")
        .bind(&legacy.config.id)
        .bind(Json(&legacy))
        .execute(&pool)
        .await
        .unwrap();
    let updated = storage.list(request(None)).await.unwrap();
    assert_eq!(updated.sessions[0], SessionListEntry::from(&legacy));
    assert_eq!(updated.sessions[0].state, SessionListState::Closed);
    assert_eq!(updated.sessions[0].last_turn_id, Some(1));

    let branch = || {
        legacy
            .clone()
            .into_branch("zz-child".into(), uuid::Uuid::new_v4().to_string(), 1)
            .unwrap()
    };
    let (a, b) = tokio::join!(storage.create(branch()), storage.create(branch()));
    let child = a.unwrap();
    assert_eq!(child.workflow_id, b.unwrap().workflow_id);
    let tail = storage.list(request(updated.next_cursor)).await.unwrap();
    assert_eq!(tail.sessions[0], SessionListEntry::from(&child));
    assert_eq!(
        tail.sessions[0].branch.as_ref().unwrap().parent_session_id,
        "abc"
    );
    assert_eq!(storage.read("abc").await.unwrap(), legacy);
    pool.close().await;
    sqlx::query(AssertSqlSafe(format!(
        "DROP SCHEMA {schema}, {other} CASCADE"
    )))
    .execute(&admin)
    .await
    .unwrap();
}
