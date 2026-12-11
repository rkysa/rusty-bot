# rusty-bot-engine-temporal

Durable agent sessions using the official Temporal Rust SDK 1.2.0 (Rust 1.92+), with provider-neutral history and rich responses. The old local engine is unchanged.

For new sessions see the [agent runtime guide](../../docs/agent-runtime.md): opt-in parallel reads, staged payloads, replay-safe hooks, provider stream recovery, registered tool discovery, output schemas, and typed responses. The [production guard guide](../../docs/production-guard.md) covers bounded waiting, durable request lookup, operator diagnostics, and separate client/worker roles. Existing deployments retain their protocol unless explicitly configured otherwise.

## Application boundary

The application supplies **both** an `Arc<dyn rusty_bot_providers::Provider>` and `Arc<dyn SessionStorage>`. The provider receives canonical `GenerationRequest` history and streams events ending in an authoritative rich `HistoryEntry`; its supported content depends on the adapter, which rejects unsupported input instead of silently projecting it to text. See [`rusty-bot-providers`](../rusty-bot-providers/README.md) for configuration and supported subsets:

```rust,ignore
let storage = Arc::new(PgSessionStorage::new(application_pool));
storage.migrate().await?; // explicit; only in the application's chosen database
let engine = Engine::connect(options, provider, storage).await?;
let mut outcome = Ok(());
engine.run_until(async {
    outcome = async {
        let session = engine.start_session("my-conversation".into(), "my-model".into()).await?;
        session.send_request("stable-request-id".into(), "Hello".into()).await?;
        // Poll session.events(...) concurrently for reconnectable progress.
        // Dropping this handle does not close the Workflow.
        Ok::<_, EngineError>(())
    }.await;
}).await?;
outcome?;
```

The sketch omits imports and application configuration. `run_until` takes a future returning `()`.  See the CLI for a complete runnable host.

- `rusty-bot-session`: SDK-owned storage contract and transcript types; no Temporal or database dependencies. `MemorySessionStorage` is process-local for tests.
- `rusty-bot-postgres::PgSessionStorage`: shared PostgreSQL adapter using an application-created SQLx pool. Credentials, TLS configuration, database creation and migrations belong to the application, never Workflow inputs.
- `EngineOptions`: application-supplied Temporal address, namespace, stable shared task queue and between-turn `idle_timeout`.
- `Engine::start_session(id, model)`: create or attach, rejecting incompatible configuration.
- `Engine::start_session_with_history(id, model, initial_history)`: store validated, immutable provider-neutral initial context. To copy an exported session history into a new session, pass `source.history().await?.for_session_import()`; this explicitly rebases every entry ID to `import:<index>` while preserving all other fields. Exported `turn:` IDs are reserved and otherwise rejected; supplied IDs are never silently rewritten. The history must be complete, and the chosen provider may explicitly reject unsupported content. This creates a new session, not a model change to the source session. Use `resume_session(id)` to reattach without resupplying initial history.
- `Session::history()`: read typed `ChatHistory` directly from the adapter, including initial messages, canonical responses and generation metadata, drafts and failure details. No live worker is required. `snapshot()` remains a legacy text display, not authoritative rich context. Schema and prompt-template types are re-exported by this crate; see [`rusty-bot-session`](../rusty-bot-session/README.md).
- `Engine::resume_session(id)`: attach to an open execution or start a fresh run restoring completed context from storage.
- `Session::snapshot()`: reads shared storage; works without a running Workflow worker.
- `Session::send_request(request_id, text)`: serialized turn with persistent request deduplication. Reuse the same ID and text when retrying an uncertain call. `send_message` generates a fresh ID.
- `Session::run_id()`: the run originally attached by this handle. `current_run_id().await?` resolves its current Continue-As-New successor. `id()` is the logical session and `workflow_id()` its stable Temporal identity.
- `Session::execution_status()`: reads Temporal's execution status (`ExecutionStatus`), not the transcript's `closing` flag.
- `Session::wait_closed()`: follows Continue-As-New successors and waits for final closure without requesting it. Failed/cancelled executions return an error.
- `Session::close()`: gracefully completes this execution and is safe to repeat after successful completion; the logical session remains stored and resumable. Concurrent close callers receive the same final snapshot.

## List and branch sessions

```rust,ignore
use rusty_bot_engine_temporal::SessionListOptions;

let first = engine.list_sessions(SessionListOptions::default()).await?;
if let Some(cursor) = first.next_cursor {
    let next = engine.list_sessions(SessionListOptions {
        cursor: Some(cursor),
        ..Default::default()
    }).await?;
    // Display next.sessions.
}

// Turn 3 must have completed successfully in "planning".
let alternate = engine.branch_session("planning", 3, "planning-alt".into()).await?;
```

**Listing** returns IDs, models, stored lifecycle, last turn IDs, and branch
origins. It doesn't read transcripts or call Temporal. Pages default to 50
entries (maximum 100) in ID order; save `next_cursor` unchanged or stop when
it's `None`. This isn't a snapshot: entries created before a cursor won't
appear until you start from the first page. `Open` reflects the stored record;
use `Session::execution_status()` for the live Temporal status.

Listing uses the injected adapter, within this engine's namespace and task
queue. The application still owns caller authorization and storage isolation.
PostgreSQL and memory support listing; Redis and existing custom adapters that
don't implement it return `SessionListError::Unsupported`. Run
`PgSessionStorage::migrate()` before using it. On an existing PostgreSQL table,
the first migration rewrites the table to store indexed metadata; schedule it
in a maintenance window.

**Branching** creates a new session and Workflow. It preserves the saved
instructions, successful turns through the selected turn, and recorded tool
results. Later, failed, and unfinished turns are left out. The inherited turns
can be compacted normally; the parent's checkpoints and progress journal are
not copied. The child keeps the original model, workspace reference and policy
pins. It does not reload instructions, rerun historical tools, or copy or
restore workspace files. If both sessions use the same workspace, their future
work can still affect the same files.

A child ID can retry the same parent and turn without overwriting the child;
reusing it for another branch or original session is rejected. Use
`resume_session` to reopen an existing child directly. The inherited transcript
is copied in session storage, not carried in the new Workflow input. Storage
capacity and the model's context budget still apply. Upgrade workers and storage
writers before creating branches so older writers don't strip the ancestry field.
The source need not be closed.

## Paged history and per-turn PostgreSQL

Use `Session::history_page(SessionHistoryOptions::default())` to read initial
context and settled turns without loading the whole transcript into the app.
The first page captures `through_turn_id`. Pass `next_cursor` unchanged in the
next request's options until it is `None`. A scan does not include later
settlements or live drafts. Start a new scan for newly settled turns; use
`events()` for live progress.

Pages default to 50 entries (maximum 100), with an 8 MiB total serialized
entry budget. A single entry larger than the budget returns `EntryTooLarge`,
not a truncated entry or a silent gap. Use the explicit full `history()` for
exports that need such entries or want the current draft.

For efficient storage-side pages and writes that don't rewrite earlier turns,
use [`PgSessionStorage::with_incremental_turns()`](../rusty-bot-postgres/README.md)
before `migrate()`. This only changes newly created sessions. Existing
adapters can use the same paging API with full-read fallback.

## Secure Temporal connections

Use `Engine::from_temporal_client` when the application needs TLS, credentials,
telemetry, or worker tuning. Pass the native Temporal Rust SDK 1.2.0 client,
runtime and worker options. The engine shares that connection between session
RPCs and worker polling; it does not reconnect using a separate URL or fall back
to plaintext. `Engine::connect` remains the default-options shortcut.

```rust,ignore
use std::time::Duration;
use rusty_bot_engine_temporal::Engine;
use temporalio_client::{Client, ClientOptions, ClientTlsOptions, Connection, ConnectionOptions, TlsOptions, Url};
use temporalio_sdk::{Runtime, WorkerOptions};

// PEM bytes supplied by the application, not loaded or saved by Rusty Bot.
let endpoint = Url::parse("https://temporal.example.com:7233")?;
let tls = TlsOptions::builder()
    .server_root_ca_cert(server_ca_pem)
    .client_tls_options(ClientTlsOptions::builder()
        .client_cert(client_cert_pem)
        .client_private_key(client_key_pem)
        .build())
    .build();
let runtime = Runtime::from_current_tokio(Default::default())?;
let connection = Connection::connect(ConnectionOptions::new(endpoint)
    .tls_options(tls)
    .connect_timeout(Duration::from_secs(10))
    .build()).await?;
let client = Client::new(connection, ClientOptions::new(namespace).build())?;
let worker = WorkerOptions::new(task_queue).build();
let engine = Engine::from_temporal_client(
    client, runtime, worker, Duration::from_secs(300), provider, storage,
)?;
```

For API-key auth, use an `https://` endpoint with `.api_key(api_key)` and
`.tls_options(TlsOptions::default())` on `ConnectionOptions`. That uses the system
trust roots without a client certificate. For a private CA, supply it in
`TlsOptions` instead. Keep hostname validation enabled and never send API keys
over plaintext. Do not log the connection options or put credentials in session
data or worker identities. Rusty Bot does not add them to Workflow inputs.

The `Client` supplies the namespace; `WorkerOptions` supplies the queue and
settings such as worker identity, polling and concurrency. Rusty Bot registers
its own Workflow and Activities. Use `Engine::with_worker_deployment` for pinned
routing rather than setting versioning separately on native worker options.

To verify both auth paths without production, start a disposable loopback dev
server in one terminal, then run the tests from another (requires `openssl`):

```sh
temporal server start-dev --ip 127.0.0.1 --port 7233 --headless

TEMPORAL_ADDRESS=http://127.0.0.1:7233 \
  cargo test -p rusty-bot-engine-temporal --lib --locked --offline transport_tests -- --ignored
```

Each test creates a TLS gateway on loopback and runs a real session with a fake
model and in-memory storage. The mTLS test rejects a missing client certificate,
wrong CA, wrong hostname and plaintext. The API-key test rejects missing or
incorrect keys and requires the right header for client RPCs and worker polls.
These tests verify the SDK connection, not a production namespace's permissions
or your deployment's certificate and credential lifecycle.

## Load project instructions

Register a trusted instruction document when setting up the SDK, just as you
register tools. The SDK loads it before creating the session; you do not need
to build the initial history yourself.

```rust,ignore
use rusty_bot_engine_temporal::{Engine, ProjectContext};

let engine = Engine::connect(options, provider, storage).await?
    .with_project_context(ProjectContext::file(project_root.join("AGENTS.md")));
let session = engine.start_session("my-conversation".into(), model).await?;
```

Use `ProjectContext::text("Run tests before handing off.")` for inline text.
For an application-owned source, implement `ProjectContextProvider` and
register it with `engine.with_project_context_provider(Arc::new(provider))`.
It receives the session ID and returns only the instruction text. For S3 or
MinIO, the app can use its own `S3Objects` scoped to the instruction bucket and
read the exact key. The SDK does not interpret `s3://` URIs or need to expose
that bucket as an agent workspace.

The existing `ProjectContext::sandbox_file("AGENTS.md")` and
`ProjectContext::object_key("docs/AGENTS.md")` are shortcuts for a document in
the configured agent workspace. Without registration the SDK never searches
for instruction files.

The source must yield nonblank UTF-8 text. Workspace shortcuts honor their
backend's transfer limits (up to 64 MiB); inline, local, and custom sources
have no SDK size quota. Loading has a 10-second deadline. A missing, invalid,
or unreadable source fails the start rather than omitting the instructions.
The text is stored as a system message alongside other initial instructions.
`resume_session` reuses that saved text without reading the source, even if it
has changed or been removed. A repeated `start_session` still checks that the
initial context matches. Use a new session ID to adopt edited instructions.

Only register sources you trust as system instructions. Do not put secrets in
the document: its contents are saved in the transcript and sent to the model.

## Send text and images

Enable multimodal input on the engine before starting a **new** logical session.
`send_message` and `send_request` still accept text. For ordered text and images:

```rust,ignore
use rusty_bot_engine_temporal::{ContentBlock, Engine, MediaSource, UserContent};

let engine = Engine::connect(options, provider, storage).await?.with_multimodal_input();
// With a worker running this engine:
let session = engine.start_session("photo-review".into(), model).await?;
let content = UserContent::new(vec![
    ContentBlock::text("Describe this image."),
    ContentBlock::Image {
        source: MediaSource::Inline {
            mime_type: "image/png".into(),
            base64: png_base64,
        },
    },
])?;
let result = session.send_content_request("photo-1".into(), content).await?;
```

`send_content` generates an ID; `send_content_request_with_options` accepts a
`TurnOptions` deadline. Retry a stable ID with identical ordered blocks. Changing
an image, text or block order is a conflict; only a single identical text block
is equivalent to the corresponding plain-text request.

There is no fixed number of text or image blocks. For a **direct Update**, the serialized blocks must fit below Temporal's default 2 MiB limit, with 4 KiB reserved for the envelope. With `AgentRuntime`, `UserContent::for_storage` accepts larger inputs and only the request reference crosses Temporal. PNG/JPEG/WebP/GIF images can be inline base64 or HTTPS URLs (up to
4 KiB); the SDK does not fetch URLs. The adapter and model determine actual
image support and validate inline bytes. File paths, references and other media
are not accepted here.
With context budgeting, supply an explicit media token allowance.

`history()` retains the original content; text snapshots and progress never
include the raw attachment. In the legacy protocol the bounded input is recorded in the Update and admission Activity inputs, while later model Activities use storage references. With `AgentRuntime` even admission is by reference.
Rollover carries no attachments. Protect the stored transcript **and** Temporal
history, especially when URLs contain signed query parameters. This is not an
upload service or a large-file API.

The mode is off by default and pinned to the logical session. Use matching
configuration on resume and on the workers serving the same release. Isolate
older binaries with a fresh queue or [pinned routing](#safe-worker-upgrades).

## Reconnect to progress

Load `session.snapshot_with_cursor().await?` for the text view, or
`session.history_with_cursor().await?` for the canonical transcript. Each
returns its **own cursor from the same storage read**. Render that view first,
then poll for changes after its cursor, including while a request is running:

```rust,ignore
use rusty_bot_engine_temporal::SessionEvents;

match session.events(Some(&saved_cursor), 32).await? {
    SessionEvents::Page(page) => {
        // Apply events in order, then save page.next_cursor.
        // When interrupted mid-page, resume after the last event you applied.
        // If page.has_more, fetch the next page without waiting for the poll interval.
    }
    SessionEvents::ResyncRequired { .. } => {
        // Replace the local view and cursor using a fresh snapshot_with_cursor()
        // or history_with_cursor(), then continue polling.
    }
}
```

This is a bounded **display feed**, not the transcript or a provider token stream.
`ModelStepStarted` clears the preview (including on recovery), and
`AssistantPreview` replaces it with cumulative text. Committed assistant steps,
tool results and terminal turn outcomes are separate events. A `truncated`
preview is a UTF-8 prefix, not the full content; read `history()` when you need
full fidelity. Events do not carry tool arguments, reasoning, replay state or media.
Protect previews and cursors with the same app access controls as the transcript.

Pages allow 1–64 events, previews are at most 2 KiB each, and each session retains
its latest 256 events. `None` starts before the first recorded event and may
require resync; older transcripts are not backfilled. Save the opaque cursor as
a string. An expired or ahead cursor requests resync; a malformed cursor or one
from another session is rejected. Cursors survive Continue-As-New, worker
restart and resume from the same stored logical session. Rollover does not emit
an execution close/open pair.

Reads use shared session storage, not Workflow Queries, and require no running
worker once you have a `Session` handle. Apps control polling frequency and transport. Per-turn PostgreSQL polls the session head; document adapters may load the full document. With `AgentRuntime`, `ToolStarted` and throttled `ToolProgress` precede committed receipts, and `snapshot_with_cursor()` includes running calls and their latest preview. The preview feed uses storage only; legacy model partial Signals are unchanged.

Author-defined [durable tool interactions](../../docs/site/src/interactions.md) use the same journal. Both cursor-bearing reads include pending interaction IDs; fetch display details separately and send replies through `respond_interaction`, not `send_message`.

## Stop a turn

Pass an optional execution deadline when sending a request. It starts when the
Workflow admits new work, after deduplication, not while the request waits behind
another turn. Use a positive timeout up to 24 hours.

```rust,ignore
use rusty_bot_engine_temporal::TurnOptions;
use std::time::Duration;

let result = session.send_request_with_options(
    "request-42".into(),
    "Update the report".into(),
    TurnOptions { timeout: Some(Duration::from_secs(30)) },
).await?;
```

To stop the same request manually, call `session.cancel_turn("request-42").await?`
from a concurrent caller while it is active. `Requested(reason)` acknowledges
that the Workflow recorded the first stop reason. `NotActive` does not cancel a
queued or future request, and `Settling` means the terminal result is already
being saved and cannot change. Older executions without turn controls return
`Unsupported`; close and resume on the new worker version to enable them.

After a stop is recorded, no new model or tool work is scheduled. The request
returns `TurnResult::Stopped(TurnStop { reason, uncertain_tool })` after the stop
is saved. The reason is `Cancelled` or `DeadlineExceeded`. Saved drafts and
confirmed tool results stay in the transcript. If an in-flight tool's outcome
cannot be confirmed, `uncertain_tool` identifies the call; no result is invented
and the SDK does not rerun it. Check external state before repeating affected
work. This does not roll back side effects or guarantee that remote work has stopped.

A stop is not an RPC timeout: a worker must process it, and any pending storage
commit must settle before the next turn. The deadline is a durable Temporal
timer that can fire while the worker is down. The session stays open and can
accept another turn after the stop settles. Retry the original request with the
same ID and text to retrieve its saved outcome, not to restart it or change its
deadline. Dropping the client call still does not cancel the turn, and
`Session::close()` still drains it gracefully.

## Durability

Application session IDs map to stable, independently assigned Workflow IDs. Adapter `create` atomically chooses that identity: concurrent candidates must all receive the same stored Workflow ID. The SDK uses Temporal's `UseExisting` conflict policy, so simultaneous create/resume calls attach to the same open run rather than replacing it. Only after completion may `AllowDuplicate` reuse the Workflow ID for a new run. **One logical session has at most one active run, not one run for its entire lifetime.**

Workers sharing sessions must use the same namespace, task queue and shared adapter data/keyspace (the same PostgreSQL database/table or Redis database/prefix). Workers serving the same release must use matching injected provider configuration, including provider, model, endpoint and account. Provider configuration and credentials live in workers, not Workflow input; isolate differing configurations by queue or [pinned deployment build](#safe-worker-upgrades). When `Provider::model_id()` is declared, session creation and resume reject a mismatched model, and the Activity checks it again; an undeclared model ID cannot establish that binding. Separate databases, Redis prefixes, or unshared in-memory adapters are separate session domains; identical application IDs there do not provide global uniqueness. Do not delete/recreate a session's storage record while its Workflow is active. Direct manual starts outside the SDK are outside this admission contract.

Workflow replay owns execution state; storage owns the application transcript. Database I/O runs in Activities (or host API calls), never Workflow code. A begin record precedes model execution, and the final result is persisted before the Update returns. Transactions serialize session mutations. Completed request retries do not invoke the model again. Run ownership fences writes from previously claimed, retired runs.

Canonical cumulative drafts are persisted about every 100 ms; incomplete tool arguments and executable tool calls are not published as drafts. The authoritative final response, including generation metadata, replaces the draft; stale sequences/late drafts cannot replace a committed result. Failed/interrupted turns remain visible with `Failed` status but are excluded from future model context. Text Partial Signals also maintain the Workflow Query view; they still contribute to Temporal history.

The durable idle timer runs **between** turns. Expiry completes the execution rather than imposing a hard lifetime. Reopening starts a new run and restores completed conversation messages. Stopping the host worker does not delete sessions; timers need a worker available to process their completion.

Session handles follow only explicit **Continue-As-New links** from their original run, not whichever execution most recently reused the Workflow ID. After final `close().await?` (or idle `wait_closed().await?`), call `engine.resume_session(id)` for the next execution chain. An old handle can read the latest stored transcript but cannot send to or close that separately resumed chain. Resuming while the old run is still closing attaches to that run; wait for completion before resuming. The SDK never silently starts a new execution on send/close errors. The CLI continues to explicitly close on exit.

## History rollover

Between turns, the Workflow continues as new when Temporal recommends it, after **100 settled requests**, or after **8,000 history events**, whichever is first. The count includes deduplicated requests and failed settled turns. Thresholds can be lowered for tests or adjusted by the application:

```rust,ignore
let engine = Engine::connect(options, provider, storage).await?
    .with_rollover_policy(RolloverPolicy { max_turns: 100, max_history_events: 8_000 })?;
```

The policy is recorded in Workflow input and carried forward; changing workers does not alter an existing run's policy. Zero thresholds are rejected. New runs reload completed model context and request deduplication from the adapter, preserving session/Workflow identity while receiving a fresh Run ID. No transcript is copied into Continue-As-New input. Remaining inactivity time is carried as an absolute Workflow-time deadline, not renewed by rollover.

Rollover waits for active turns and Update handlers to finish. Updates reaching the rollover admission boundary receive an internal `RollingOver` response; `Session::send_request` follows the successor and retries with the same request ID. Close and wait operations also follow the chain. New runs claim adapter ownership and fence predecessor writes. An explicit close wins over rollover when processed before the transition.

These are **between-turn thresholds, not hard size guarantees**: one long response, many partial Signals, or a large Activity payload can still exceed Temporal limits before the next boundary. Rollover does not limit the stored transcript or the model's context. Resolving an old handle traverses its retained successor links; it requires access to those histories and costs more RPCs as the chain grows.

## Safe worker upgrades

Worker versioning is opt-in. Configure both workers and session-starting clients
for the release they serve:

```rust,no_run
use rusty_bot_engine_temporal::{Engine, EngineResult, WorkerDeployment};

fn configure_release(engine: Engine) -> EngineResult<Engine> {
    let release = WorkerDeployment::new("coding-agents", "v2.0.0")?;
    Ok(engine.with_worker_deployment(release))
}
```

A new execution, including a resume **after** closure, pins to that build.
Attaching to an open execution does not change its pin. Continue-As-New on the
same queue preserves the pin. Keep each build ID immutable: changing code,
tools, or worker configuration under an existing ID defeats the isolation.
Session-level configuration checks still apply on reopen. Without this setting,
routing stays unversioned. Enabling it does not migrate existing unversioned runs.

Before rolling out, run `replay_session_history(&history_json).await?` on the
candidate build. Export **each exact run** using the Temporal Rust SDK's
`WorkflowHistory::to_json()` (not CLI JSON or the app transcript). Replay runs
offline on Tokio, with no Activities, worker connection, storage, or tool/model
calls. It rejects detected nondeterminism and malformed histories. Use trusted,
private exports from a range of states, including open runs, cancellations and
rollover successors. One sample does not prove compatibility with every history
or backend. The helper accepts up to 64 MiB and 51,200 events per run.

Start the new worker and verify it polls before changing application routing.
Keep the old build running until its pinned runs drain, including rollover
chains. Promotion, rollback and retirement are operator decisions; the SDK
never changes the deployment's current version or moves an existing execution.
Use a server with [Temporal Worker Deployment Versioning](https://docs.temporal.io/worker-versioning)
and pinned start overrides; the two-build test uses Server 1.32.2. For existing
unversioned sessions, keep compatible workers on their original queue and use
a fresh queue for new sessions until you have an explicit migration plan.

```sh
cargo test -p rusty-bot-engine-temporal --lib --locked --offline replay
# Use a disposable local server; this test changes the current build of its own test deployment.
TEMPORAL_ADDRESS=http://127.0.0.1:7233 \
  cargo test -p rusty-bot-engine-temporal --lib --locked pinned_releases_share_a_queue -- --ignored
```

## Run and test

```sh
cargo run -p rusty-bot-cli
cargo run -p rusty-bot-cli -- --session my-conversation --prompt "Hello"
cargo test -p rusty-bot-session -p rusty-bot-engine-temporal --locked
# Explicit PostgreSQL integration tests (use a dedicated database):
TEMPORAL_ADDRESS=http://your-temporal:7233 RUSTY_TEST_DATABASE_URL='postgres://...' \
  cargo test -p rusty-bot-engine-temporal --locked postgres_ -- --ignored --nocapture
RUSTY_TEST_DATABASE_URL='postgres://...' \
  cargo test -p rusty-bot-postgres --test sessions --locked -- --ignored
```

Tests use fake models, unique session IDs and an existing Temporal service; no server is started/stopped. Successful PostgreSQL tests delete only their own rows. They cover concurrent create/resume from independent SDK hosts and PostgreSQL connections, idle completion, new-host restoration, request deduplication, stored drafts before completion, graceful close, and worker replay without repeating completed model Activities.

To check context management against a disposable local Temporal server, use the
following test filter. These tests use memory storage and fake providers; they do
not require a database or call a model API.

```sh
TEMPORAL_ADDRESS=http://127.0.0.1:7233 \
  cargo test -p rusty-bot-engine-temporal --lib --locked context_tests::temporal -- --ignored
# Turn cancellation, deadlines and worker replay (also no database or model API):
TEMPORAL_ADDRESS=http://127.0.0.1:7233 \
  cargo test -p rusty-bot-engine-temporal --lib --locked turn_control_tests -- --ignored
# Application-owned tool authorization (same local dependencies):
TEMPORAL_ADDRESS=http://127.0.0.1:7233 \
  cargo test -p rusty-bot-engine-temporal --lib --locked tool_authorization_tests -- --ignored
# Developer-registered skills (same local dependencies):
TEMPORAL_ADDRESS=http://127.0.0.1:7233 \
  cargo test -p rusty-bot-engine-temporal --lib --locked skill_tests -- --ignored
# Reconnectable progress, including worker restart and rollover:
TEMPORAL_ADDRESS=http://127.0.0.1:7233 \
  cargo test -p rusty-bot-engine-temporal --lib --locked progress_tests -- --ignored
# Multimodal storage, rollover and provider translation (loopback HTTP only):
TEMPORAL_ADDRESS=http://127.0.0.1:7233 \
  cargo test -p rusty-bot-engine-temporal --lib --locked multimodal -- --ignored
```

## Recovery during a turn

- A dropped client call does not cancel an accepted turn. Retry with the **same request ID and input** to obtain its saved result rather than generate again.
- Transient storage `Backend` failures retry with exponential backoff (250 ms initially, capped at 5 seconds), without an attempt limit. Each storage attempt has a 15-second timeout. A pending final commit holds the recorded model result in Temporal; worker restart/replay retries persistence, not generation. A commit whose acknowledgement was lost is safe to repeat.
- While persistence is unavailable, the Update and graceful close may remain pending; subsequent turns do not bypass the unfinished commit. Recovery requires the backend and a worker to become available. Configuration/conflict/not-found failures are not treated as transient outages.
- Model Activity execution is **not automatically retried** after an uncertain interruption. A worker shutdown during generation can require waiting for the Activity timeout, derived from the provider's declared operation timeout plus a 60-second margin. The turn is then saved as failed, excluded from model context, and further requests can proceed. Retrying that failed request ID reports its saved failure; use a new request ID only when deliberately requesting new generation. Provider-internal retries, if configured, are distinct from Temporal Activity retries.
- Resuming a terminated execution starts a new run. Its claim marks unfinished turns failed and fences the old owner. Already committed successful turns remain available and deduplicated. Terminating a Workflow does not guarantee immediate cancellation of external provider work already in flight.

These cases are tested with controlled providers and storage failures on an existing Temporal server. Worker restart tests rebuild the worker/cache, not the Temporal service or the database. They do not establish exactly-once external API execution or recovery from arbitrary infrastructure corruption.

## Model context management

Configure the engine before creating a session. Sending messages and reading the
transcript use the same APIs in every mode.

| Policy | Before each model call, including after tools |
| --- | --- |
| `Off` (default) | Send full successful history without estimating its size. |
| `BudgetOnly { budget }` | Reject estimated input over the limit. |
| `AutoCompact { .. }` | Summarize older successful turns, keeping a configured number of recent whole turns. |
| `Adaptive { .. }` | Keep a token-sized recent suffix, compact resolved tool batches even in the active turn, and recover once from a confirmed provider overflow. |

```rust,ignore
use rusty_bot_engine_temporal::{ContextBudget, ContextPolicy, Engine, ModelCompactor};
use std::sync::Arc;

let budget = ContextBudget::new(100_000); // application input cap
let engine = Engine::connect(options, chat_provider, storage).await?
    .with_context_policy(ContextPolicy::Adaptive {
        budget,
        keep_recent_tokens: 20_000, // target when a compaction is needed
        compactor: Arc::new(ModelCompactor::new(summary_provider)),
    })?;
```

The SDK uses the tightest applicable cap: the app input cap, an optional
`with_provider_input_limit`, and an optional `with_context_window(window,
output_reserve, safety_margin)` minus its reserve and margin. The reserve must
cover a known provider output cap; for other providers the caller sets it.
Supply model limits explicitly; the SDK does not perform discovery during a
turn. Sizing uses an approximate token count of the translated request including
tool definitions, not an exact provider count. Custom providers must support
local `build_request` sizing. For media or opaque state omitted by the estimator,
set explicit per-item estimates with `with_omitted_token_allowances`, or the
request is rejected rather than counted as zero. `Adaptive` can add the latest
matching request's positive estimation error when normalized input usage is
available. It does not carry that correction across a different cut, provider,
model, output cap or tool set. Provider limits can still differ from the estimate.

Compaction changes only the **model's view**. Both compaction policies preserve
initial history and the current user message verbatim. `AutoCompact` also protects
the whole active turn; `Adaptive` can cut earlier in that turn, but only after
**all** results for a tool batch are saved. Its recent-token target is best effort
when the budget is tight. The SDK checks the rebuilt request and saves the
checkpoint before dispatch. Original tool results and turns remain in
`Session::history()`. A cut inside an active turn is usable in that turn but
becomes future context only if the turn succeeds. Committed checkpoints survive
worker restart, resume and Continue-As-New.

`ModelCompactor` uses a separately configured text-output provider and bounded
text excerpts, omitting media, reasoning, opaque replay state and tool arguments.
It sends no tool definitions. Set the summary provider's output cap for the job.
Replace it with an `Arc<dyn Compactor>` to supply your own summary text (not a
cut or rewritten history). The SDK owns selection, checks and persistence. It
allows one compactor attempt per over-budget call, up to 30 seconds, and accepts
at most 16 KiB of summary text. Keep policy and compactor revision identical
across workers and on resume; bump the revision when compactor behavior or
configuration changes. The policy is fixed per logical session, not a switch for
existing sessions.

### Adaptive recovery

- **Retry the model step, not the turn.** A typed provider `ContextOverflow`
  (including Anthropic's explicit context-window stop), or a tool-free `Length`
  response with known output usage below the provider's declared output cap,
  permits one recovery attempt for that step. It requires a safe cut
  and a rechecked estimate at least 10% smaller (at least one token smaller).
  Preflight failures, unrelated provider errors, and normal output-limit
  completions do not trigger recovery. A length-truncated tool plan is not run.
- **Record before retrying.** Temporal records the first outcome, then an
  idempotent storage Activity saves the recovery marker before a separate
  model Activity runs. A lost acknowledgement or worker restart does not
  resubmit the recorded first call or rerun tools. Late first-attempt drafts
  cannot overwrite retry progress. The adapter retains the abandoned response
  or saved draft separately in `StoredTurn::context_recoveries`.
- **Stop rather than guess.** If protected input still cannot fit, a summary
  cannot be produced or saved, or the retry is rejected, the turn fails.
  Adaptive checkpoint writes retry only the identical conditional change (up to
  three attempts), not the summary or model call. An uncertain model Activity
  timeout is still not eligible for automatic recovery.

New execution chains load the model context from session storage by reference,
even with context management `Off`. Storage Activities do not return the full
transcript to the Workflow. The low-level Workflow Query holds only the current
or latest turn. Use `Session::snapshot()` and `Session::history()` for full
persisted views, and `Session::close()` or `wait_closed()` for the full closing
snapshot. Existing execution chains keep the payload format recorded at start,
including across Continue-As-New; reopening after closure starts a new chain.

### Context quality probe

The [paired probe](src/context_quality_tests.rs) gives the same model two
versions of each synthetic session: full history and Adaptive compaction.
It runs the model Activity logic and `ModelCompactor` with memory storage; no
Temporal server, database, or tool execution is required. It checks four facts
in the final JSON answer, distinguishing exact values, wrong values, and
explicit `null` (unknown). One fixture tests an archived tool receipt; the
other places a receipt beyond the compactor's per-entry preview. The offline
control shows that the latter receipt never reaches the summarizer, even
though it remains in the stored transcript. This is not a model quality score.

```sh
cargo test -p rusty-bot-engine-temporal --lib --locked --offline context_tests::quality::
```

For a real-model measurement, supply `RUSTY_CONTEXT_QUALITY_ENDPOINT` (full
POST URL), `RUSTY_CONTEXT_QUALITY_MODEL`, `RUSTY_CONTEXT_QUALITY_API_KEY` from
a secret source, and `RUSTY_CONTEXT_QUALITY_PROTOCOL` (`responses`, `chat`,
or `chat-eof` for a router that omits `[DONE]`). Nothing is loaded from the
CLI `.env`. Run only after approving the endpoint and its cost:

```sh
RUSTY_CONTEXT_QUALITY_LIVE=1 cargo test -p rusty-bot-engine-temporal --lib --locked \
  context_tests::quality::live_paired_context_quality -- --ignored --exact --nocapture
```

The run sends at most six requests: one full answer, one summary and one
compacted answer per case. It uses no retries, at most 512 configured output
tokens per request, a 25-second request timeout and a 3-minute run deadline.
The local input estimates are capped at 10,000 for the full request, 3,000 for
summarization and 1,500 for the compacted answer; these are not billing limits.
Reports contain only scores, cut locations, token counts, timings, and
sanitized error kinds/statuses. A bad full-history answer or a missing expected
cut makes the comparison inconclusive. Compare the two grades and include the
summary call when comparing token cost; a completed run can still show lost
facts. Two fixtures are a diagnostic, not an overall model ranking.

## Current limits

Initial history and the selected messages must be supported by the provider;
adapters reject unsupported content. `Session::history()` is the canonical
transcript; text send/snapshot APIs are display conveniences. Context management
bounds estimated model input, not transcript storage, model responses, individual
Temporal payloads, or the size of one turn. The [per-turn PostgreSQL layout](#paged-history-and-per-turn-postgresql)
is opt-in. It keeps settled turns out of ordinary write transactions but does
not cap total storage or make full exports constant-sized. Continue-As-New
manages accumulated Temporal history only at safe between-turn boundaries.
No automatic conversion from existing document sessions is provided. The [local long-session benchmark](../../docs/benchmarks/long-sessions.md)
measures storage growth and Temporal payload limits separately.

The model Activity has one attempt and a start-to-close timeout equal to the provider's declared operation timeout plus 60 seconds. Both engine constructors require every provider to declare a positive, representable `operation_timeout()` and reject a missing, zero or unrepresentable budget. The Activity timeout is recorded in Workflow input, so changes apply to new executions rather than changing an existing run's recorded budget. There is no exactly-once guarantee for an external LLM request across a crash before final persistence. Closing is graceful, not immediate cancellation. Session content is sensitive in both PostgreSQL and Temporal history; credentials are not included in Workflow input. Do not assume earlier prototype histories are compatible; use offline replay and keep incompatible runs on their original workers.

### Tools

`Engine::with_tools` registers caller-owned `Arc<dyn Tool>` implementations. Names
must be unique and schemas must be valid object schemas; external schema retrieval
is disabled. The exported `PingTool` is a temporary example. Calls are serial by default. With `AgentRuntime::parallel_reads(n)` or an explicit independence list, calls can overlap while retaining assistant order. New executions have no default SDK cap on tool rounds or calls per response.
`Engine::with_tool_policy` can set a call count or a timeout; zero leaves the
application limit unset. Existing runs keep their recorded policy. Each tool
runs in a one-attempt Activity. Temporal requires a finite timeout, so without
an app timeout the Activity uses a 24-hour backstop. Its five-second heartbeat
timeout still detects lost workers; tools must observe `ToolContext::cancellation`
for app cancellation and turn deadlines. Cancellation does not guarantee that
an external side effect stopped or was rolled back. Temporal's per-run history
limits still apply; rollover occurs between turns.

On new execution chains, the tool Activity writes the exact canonical result
and its metadata to `SessionStorage` before returning a small receipt to
Temporal. The next model Activity reads the result from storage. There is no
separate blob store or SDK tool-result size quota. Storage and model limits still
apply. If an entry is larger than a history page, use the full `history()` export.
If storage does not confirm the write, the SDK does not truncate, invent a
result, or re-execute the tool.

Temporal replay reuses the recorded Activity outcome. If the acknowledgement
is lost, the Workflow can make one bounded read to verify the exact committed
step. A cancelled turn reconciles any matching durable result when it commits
the stop. Only the same idempotent storage write can be retried, not the tool.
Side-effecting tools should use `ToolContext::idempotency_key` and must not
assume exactly-once execution. If no receipt can be confirmed after timeout,
worker loss, panic or invalid output, the turn records an uncertain outcome.
The assistant's call remains in storage; no tool result is invented and no
further model call is made. Unknown tools, invalid arguments, version mismatches and
normally returned `ToolError` produce sanitized canonical error results; these may
continue to the model. A `ToolError` must mean a definite, safe-to-report outcome;
it must not be used for an uncertain side effect. Tool-enabled turns publish
per-model-step streaming drafts, including text before and after tool execution.
Registering tools does not disable text progress. Tool calls and incomplete arguments
are never streamed as executable calls. Failed turns retain their steps for inspection
but are not model context; callers must resolve uncertain external effects before
submitting a new turn.

Each tool has a caller-managed `Tool::version()` (default `"1"`). Legacy executions record it alongside the specification; `AgentRuntime` records a registry fingerprint instead. A worker refuses execution when
the requested revision or specification differs. This is not a code fingerprint:
replacing an implementation without changing its version and specification is the
caller's deployment responsibility. Legacy sessions allow a changed ordinary tool registry on reopen; `AgentRuntime` sessions require the original runtime/registry revision. Keep
implementations stable across all workers serving the same release. Use a fresh
queue or [pinned deployment builds](#safe-worker-upgrades) to separate incompatible
workers, and use offline replay before replacing workers that serve existing runs.

### Developer-registered skills

Register a [portable skill catalog](../../docs/skills.md) with
`Engine::with_skill_bundles` before starting workers or creating a session. A
bundle can contain only `SKILL.md`; references, assets and runnable modules are
optional. Extensions can register the same catalog with
`Components::set_skill_bundles`.

One `skills` tool handles discovery and retrieval. `list` returns names and
descriptions, `browse` returns file metadata, and `read` returns instruction
or reference pages. `copy_to_workspace` transfers files without returning
bytes to the model. Optional `run` executes a skill directly; `stage_bundle`
prepares code and selected assets for a preinstalled shell runner. An app
authorizer can deny individual calls. Returned text pages are part of the
transcript, so don't register secrets. Adaptive compaction preserves instruction
pages already delivered in the current turn.

The catalog pins file paths, sizes, and source versions across Continue-As-New;
workers read file bodies on demand. Register the same immutable source revision
on all workers serving a session. A changed catalog requires a new session.
Existing transcripts are not rewritten.

## Optional tool authorization

Install an application-owned `ToolAuthorizer` with `Engine::with_tool_authorizer`
before creating a session. Without one, registered tools keep their existing behavior.

```rust,ignore
use std::sync::Arc;
use rusty_bot_engine_temporal::{
    Engine, PingTool, ToolAuthorizationError, ToolAuthorizationRequest,
    ToolAuthorizer, ToolPermission,
};
use tokio_util::sync::CancellationToken;

struct PingOnly;

#[async_trait::async_trait]
impl ToolAuthorizer for PingOnly {
    fn revision(&self) -> &str { "ping-only:v1" }

    async fn authorize(
        &self,
        request: &ToolAuthorizationRequest<'_>,
        _cancel: CancellationToken,
    ) -> Result<ToolPermission, ToolAuthorizationError> {
        Ok(if request.call.name == "ping" {
            ToolPermission::Allow
        } else {
            ToolPermission::Deny
        })
    }
}

let engine = Engine::connect(options, provider, storage).await?
    .with_tools(vec![Arc::new(PingTool)])?
    .with_tool_authorizer(Arc::new(PingOnly))?;
```

The callback receives the validated call and exact arguments, session/request/turn
IDs, tool version, and any recorded workspace reference. Arguments are untrusted,
not proof of authority. Use application-owned identities and permissions to decide;
keep policy I/O read-only and cancellation-aware. The callback has no workspace
handle and must not perform the tool's action.

- **Allow:** Temporal records the decision before scheduling the tool. Replay
  reuses that decision; a new call gets a new check.
- **Deny:** the tool does not run. A `Tool authorization denied` error result
  with the original call ID is saved and sent back to the model.
- **Unavailable:** an error, panic, timeout, or incompatible worker fails the
  turn with a sanitized permission error, without running the unapproved tool.
  Cancellation while checking does not report an uncertain tool effect.

The check is a separate Activity with one attempt and a total limit of 10 seconds
(or the tool timeout if lower). The session pins the non-secret revision label
(1–128 ASCII letters, digits, `_`, `-`, `.`, or `:`) at creation and retains it
across rollover and reopen. Start/resume requires matching configuration; it
cannot retrofit authorization onto an existing unprotected session. Workers on
one task queue must run compatible policy implementations and revisions.

This is a per-call decision, not interactive approval, sandboxing, or atomic
revocation between the decision and the effect. Keep Temporal, its workers, and
application entry points trusted, and enforce resource-level permissions at the
backend where needed.

### Optional durable workspace

Inject a `WorkspaceBinding` containing a non-secret `WorkspaceRef` and an
application-owned resolver with `Engine::with_workspace`. A session records the
reference immutably; resuming with a different binding is refused. The exact
recorded reference travels through Workflow history and rollover. Tools receive
a resolved optional handle in `ToolContext` inside each tool Activity, before execution;
resolution failures or identity mismatches fail the Activity without invoking
the tool. Resolvers reopen existing resources, never create replacements.
Credentials and live handles stay on workers, not in Workflow history. Deploy
compatible resolvers and tools across workers on a fresh task queue when changing
these registrations; backend persistence and resource lifecycle remain the
application's responsibility. Close/idle does not delete a workspace.

`Components` and developer-written `Extension` implementations compose tools
and optional bindings transactionally. For example:

```rust
use rusty_bot_engine_temporal::{Components, Extension, PingTool, WorkspaceBinding};
use std::sync::Arc;
struct MyExtension { binding: WorkspaceBinding }
impl Extension for MyExtension {
    fn apply(&self, c: &mut Components) -> Result<(), String> {
        c.set_workspace(self.binding.clone())?;
        c.add_tools(vec![Arc::new(PingTool)])
    }
}
```

`with_tools` replaces the registry; `add_tools` appends and rejects duplicates.
Tools declare `WorkspaceRequirement::None` (the default), `Sandbox`, or
`ObjectStorage`. Start/resume checks the current host registry against the actual resolved workspace,
not the registry recorded by an already-active execution attached via `UseExisting`.
No Workflow Query is required: the worker may be started after start/resume. Before
a new turn and each subsequent model call, a worker Activity checks the execution-recorded
requirements, specs and versions against its registry and actual workspace; the
executing tool worker checks again. Completed request retries are read from storage
before workspace validation, including when the workspace is unavailable. A changed
text for an existing request ID remains a conflict. Workers on the same task queue
must be homogeneous; use a fresh queue or appropriate Temporal versioning when
changing registrations. No workspace is needed for ordinary tools such as `PingTool`.
Resolvers must honor cancellation. Configured workspaces are resolved even when
all tools require None. Adapter capabilities and resource lifecycle are caller-owned.
The read-only deduplication lookup and model-call validations add Workflow commands: deploy existing histories only
with appropriate Temporal Workflow versioning, or use a fresh task queue for new
executions and retain compatible old workers for existing histories.
See `rusty-bot-workspace` for backend contracts and limitations.

### Offline backend composition example

Run `cargo run --offline -p rusty-bot-engine-temporal --example backend_composition`
from the workspace root. The example supplies a read-only in-memory `ObjectStorage`,
an exact-reference resolver, and a custom `ReadObjectTool` declaring the
`ObjectStorage` requirement. Its developer-written extension registers the tool
and binding with `Components`. It then retains its own handles, resolves the
workspace and invokes the tool directly to print the stored content. This is a
low-level demonstration, **not** a Workflow or Temporal service execution; direct
calls do not get the registry's schema and capability validation automatically.

For an actual Engine, after connecting with application-supplied options, provider
and session storage, register that same kind of extension with
`let engine = Engine::connect(options, provider, storage).await?.with_extension(&extension)?;`.
Alternatively use `with_workspace(binding)?` and `add_tools(vec![tool])?` on the
Engine. The worker's tool Activity dispatch validates the recorded registrations and
resolved capability before invoking the tool. The example is not a production storage
adapter: its unsupported mutations/listing are refused and it provides no isolation
or durability guarantees. Implement resource scoping and authorization in your own adapter.
