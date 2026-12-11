# Sessions and storage

Temporal owns the execution state; your `SessionStorage` owns the conversation, saved request outcomes, and progress. A logical session ID names that data across many worker processes and possibly many Temporal runs. There is at most one active run for a logical session **within the same shared storage domain**.

## Session lifecycle

| API | Use it to… |
|---|---|
| `Engine::start_session(id, model)` | Create a session (or attach if the supplied configuration matches). Store an application-generated ID scoped to the owner. |
| `Engine::resume_session(id)` | Reattach to an open run, or reopen from saved completed context after it closes. No prompt replay is necessary. |
| `Session::id`, `workflow_id`, `run_id` | Distinguish the logical ID, stable workflow ID, and originally attached run. Use `current_run_id().await` for the current Continue-As-New successor. |
| `Session::execution_status()` | Read live Temporal status rather than inferring it from a stored transcript. |
| `Session::close()` / `wait_closed()` | Request graceful closure, or just wait for it. Neither deletes saved history. A handle follows Continue-As-New, not a separately reopened execution; obtain a fresh handle with `resume_session`. |

An idle execution can also close between turns. A dropped client handle or an offline worker is not a close request. Use [a stable request ID](turns.md#send-a-request-safely) to reconnect to a turn. Do not delete or recreate session data while a workflow is active. The application owns tenant isolation, authorization, retention, and backups.

## List, page, import, and branch

```rust,ignore
use rusty_bot_engine_temporal::{SessionHistoryOptions, SessionListOptions};

let page = engine.list_sessions(SessionListOptions::default()).await?;
let original = engine.resume_session("design-session").await?;
let transcript_page = original.history_page(SessionHistoryOptions::default()).await?;
// Turn 3 must have completed successfully.
let alternative = engine.branch_session("design-session", 3, "alternative".into()).await?;
```

- **List** from memory or PostgreSQL within the engine's namespace and task queue. Preserve `next_cursor` unchanged. A listing is not a snapshot; sessions created before a cursor appear when you restart the scan. Each page defaults to 50, with a maximum of 100. Redis and custom adapters without a directory implementation report unsupported.
- **Read** settled rich history with `history_page()`. A scan captures a `through_turn_id`; it does not include later turns or live drafts. Pages default to 50 entries, cap at 100 and have an 8 MiB serialized entry budget. An oversized single entry reports `EntryTooLarge`. Use `history()` for the full rich transcript (including draft/failure data) and `snapshot()` for a text display. These read storage without needing a workflow worker after you have a handle. Use [progress events](turns.md#reconnect-to-progress) for live changes.
- **Import** valid, complete `ChatHistory` with `start_session_with_history`. For exported SDK history, call `history.for_session_import()` to rebase reserved entry IDs. This creates a separate session and does not change the source's model. The new provider still has to support the content.
- **Branch** through a specific successful turn. The child receives saved instructions, successful history, recorded tool results and applicable policy pins, not later turns, ongoing work, or old progress. **Branching does not copy or roll back workspace files.** Both sessions can still write to the same workspace unless your application isolates them. Use a fresh child ID; retries must refer to the same branch point.

## Choose a session store

| Adapter | Good fit | Operational boundary |
|---|---|---|
| `MemorySessionStorage` (`rusty-bot-session`) | Local tests or a single process that owns the session lifetime | No sharing or persistence across process replacement. |
| `PgSessionStorage` (`rusty-bot-postgres`) | Shared durable history, indexed directory, optionally efficient long-session reads and writes | Pass your own SQLx pool with TLS/auth and call `migrate()` explicitly. |
| `RedisSessionStorage` (`rusty-bot-redis`) | Shared storage for bounded transcripts when Redis is your operational store | Pass an authenticated multiplexed connection and dedicated key prefix. Each write replaces one document with a single-key compare-and-set; the adapter has no TTL or listing. Configure persistence and no eviction. |
| `SessionStorage` implementation | Application-specific storage | Preserve atomic creation and updates, stable workflow identity, request deduplication, ownership fencing, draft order, and immutable final results. Add optional directory/paging support if needed. |

Pass `Arc::new(storage)` to `Engine::connect` for any of these. Set `PgSessionStorage::new(pool).with_incremental_turns()` **before** `migrate()` to opt new sessions into per-turn storage. This keeps old turns out of ordinary writes and serves settled pages without reading every body. Existing document sessions retain their layout; upgrade all readers/writers first, and plan directory migration on large existing tables. There is no automatic backfill, conversion, or retention service. Full history exports still grow with the transcript.

Custom adapters can check atomic behavior with `rusty_bot_session::storage_conformance::verify` on two handles in an isolated keyspace. Indexed reads are a separate performance contract: `SessionClient::with_required_storage_capabilities` can require them for both new and existing records, rather than allowing older layouts to fall back to full-document reads. Indexed paths do not guarantee durability.

All workers handling a session must share the same store and the same pinned configuration. See [worker operations](operations.md) for routing and recovery and [context management](context.md) for keeping the model input smaller than the stored transcript.
