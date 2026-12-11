# PostgreSQL session storage

`PgSessionStorage` implements the shared `rusty_bot_session::SessionStorage`
contract. The application supplies its SQLx pool, TLS policy and credentials.
The adapter does not connect to a default database or run migrations on startup.

## Opt into per-turn storage

```rust,no_run
use rusty_bot_postgres::PgSessionStorage;
use rusty_bot_session::StorageResult;
use sqlx::PgPool;
use std::sync::Arc;

async fn session_storage(pool: PgPool) -> StorageResult<Arc<PgSessionStorage>> {
    let storage = Arc::new(PgSessionStorage::new(pool).with_incremental_turns());
    storage.migrate().await?;
    Ok(storage)
}
```

Pass the returned adapter to the Temporal engine. Keep `PgSessionStorage::new`
if you want new sessions to use the original single-document format.

- **Rollout:** Upgrade every reader and writer that can access the new rows
  before enabling `with_incremental_turns()`. Call `migrate()` on an opted-in
  adapter to add the tables and indexes. The existing directory migration may
  require a maintenance window if it has never run. Existing sessions stay
  in their original format. New SDK versions read both formats; old versions
  cannot load per-turn rows. Turning the option off only affects future creates.
- **Atomicity:** The existing root row reserves the session ID and serializes
  mutations. Each transaction writes the affected turn and changed session head, not every prior turn. The head holds the bounded progress journal and, with `AgentRuntime`, staged inputs until admission and a session index of discovered tool names. Apply application quotas for large or abandoned uploads. Deduplication and
  previous tool-call ID checks compare original bytes after indexed lookup.
- **Reads:** Use `Session::history_page()` for stable, bounded pages of settled
  entries. The index picks positions and sizes before fetching bodies; older
  document sessions still require reading the document first. `history()`,
  full snapshots and full exports still grow with the session. Off and
  BudgetOnly still need the full successful model prefix. Compaction policies
  can skip stored bodies already covered by the saved summary.

No online conversion, transcript retention policy, or backfill is provided.
Retired runs and the transcript remain durable until the application deletes
closed session records under its own retention policy. Do not delete active
sessions. Treat all session tables and backups as sensitive.

See the [local benchmark](../../docs/benchmarks/long-sessions.md) and the
[Temporal SDK API](../rusty-bot-engine-temporal/README.md).
