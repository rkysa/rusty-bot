# Production guard for durable agent sessions

Suppose a user requests **50 boxes**, then loses their connection. Save the
session ID and a stable request ID before submitting. After reconnecting, look
up that same request. Do not create another order just to find out whether the
first one happened. The SDK can tell you what it committed; it cannot infer a
supplier's state from a missing reply.

## Configure a new session

Use shared, durable `SessionStorage` and a Temporal namespace and queue you
control. Configure the worker before starting **new** logical sessions:

```rust
use rusty_bot_engine_temporal::{
    AdmissionLimits, AgentRuntime, Engine, EngineResult, PrimaryProviderBinding,
    Reliability, RunLimits,
};

fn guard(engine: Engine) -> EngineResult<Engine> {
    let runtime = AgentRuntime::default()
        .with_primary_provider_binding(PrimaryProviderBinding::new("orders-primary", 1)?)
        .with_reliability(Reliability::new(RunLimits::default()))?;
    engine.with_agent_runtime(runtime)?.with_admission_limits(AdmissionLimits::default())
}
```

- **Bound the waiting line.** The defaults allow eight waiting IDs, 8 MiB per
  serialized input, and 24 MiB of waiting input per session. They expire after
  five minutes waiting, not five minutes executing. `TurnOptions::timeout`
  separately bounds admitted work; cancellation is not a settlement deadline.
  Handle `AdmissionRejected` separately from RPC errors. Back off on `QueueFull`
  or `ExecutionNotReady`; retry only the same ID and input if the request is
  still desired. Expired or closed-before-start IDs are retained so a delayed
  retry cannot start them. When the retained-ID limit is reached, use a new
  logical session for **new** work. Per-session limits do not implement shared
  tenant, upload, concurrency, or spend quotas. Tune `RunLimits`,
  `ToolPolicy`, and the turn deadline for your workload rather than relying
  on defaults as a production resource budget.
- **Pin the route, not its key.** `orders-primary` is a non-secret logical
  account/endpoint name. The binding revision, provider family, model and
  output contract participate in the runtime revision. Rotate credentials
  without changing the binding; give a different route a different binding or
  revision even when it advertises the same model name. The SDK matches
  definitions; the host must map labels to the right credentials and endpoint.
- **Keep roles separate when helpful.** `Engine` is the combined convenience
  API. The configured worker exports `engine.agent_definition()?`; distribute
  that versioned `AgentDefinition` as trusted configuration, not user input.
  In the API process, use `SessionClient::from_temporal_client(client,
  definition, storage)?` with an authenticated Temporal client and the same
  shared store. The API needs no model credentials, tools or worker runtime.
  Supply approved instructions via `start_session_with_history` if needed;
  the split client does not load files. On the worker, use
  `engine.worker_host().run_until(shutdown).await?`. An incompatible worker
  does not claim a bound workflow. The API must authenticate and authorize
  every read, submit, cancellation and session operation. Configure TLS,
  secrets, retention and backups in the application.

Use a new session for a different provider binding, tool revision or pinned
policy. Upgrade readers and writers before enabling the guard. Test exact
Temporal history replay, keep compatible workers available for existing pinned
runs and their Continue-As-New successors, and drain them before removal. See
[safe worker upgrades](../crates/rusty-bot-engine-temporal/README.md#safe-worker-upgrades).

## Reconnect without repeating the order

Use `Session::request_status(id)` on an existing handle, or
`RequestReader::request_status(session_id, id)` from a storage-only process.
`SessionClient::request_reader()` supplies the namespace/task-queue scope. This
lookup does not start or resume a workflow and also works after closure.

| Committed evidence | What to show or do |
|---|---|
| `Unknown` | “No committed record for this ID.” Not proof of rejection. If the original submission is still desired, use the same ID and input, not a new order. |
| `Waiting` | “Waiting to start.” An overdue deadline alone is not a terminal record. |
| `NeverStarted` | “Expired before starting” or “Closed before starting.” This ID cannot start in a later run. |
| `Active` | “In progress.” If settlement is observed, show “Saving or checking the result”; do not reissue the effect. |
| `Settled` with no uncertain tools | Display the stored result, including failures and stops. For the actual effect, read its receipt/history, not just the model's final text. |
| `Settled` with uncertain tools | “The action may have happened; confirmation is missing.” Reconcile in the supplier system before taking another action. More than one parallel call can be uncertain. |
| Read error | “Status unavailable.” Do not turn a storage outage into `Unknown` or `NeverStarted`. |

The worker records start evidence before invoking a tool. After acknowledgment,
it retries the **same receipt write**, not the invocation or presentation hook.
A lost commit reply also uses the same storage change. If the worker dies after
the effect but before recording its receipt, the replacement checks storage; it
never reissues the tool to discover what happened. Cancellation cannot roll
back an external effect. For repeatable external operations, pass
`ToolContext::idempotency_key` to systems that honor it. The key alone, or a
Temporal Activity, does not make a non-idempotent API exactly-once.

## Monitor settlement and verify storage

`request_health` reports approximate waiting age, unresolved effect count and,
with reliability enabled, provider dispatch and wire-attempt **reservations**,
not measured sends or billing. On a `Session` it can also annotate pending
settlement. If the store is unreadable, use `Session::pending_settlements()` for
best-effort evidence from Temporal alone. Absence of an observation does not
prove settlement. Alert on age and failure class; these diagnostics expose no
input, output, credentials or backend error text.

| Storage issue | Operator response |
|---|---|
| `Transient` | Restore availability; allow pending storage work to retry. |
| `UnknownCommit` | The store may already have committed. Recover and check the same request, never repeat the external effect. |
| `Permanent` | Page for operator repair, such as access or schema. Admitted settlement remains blocked while the worker can still retry storage. |
| `Rejected` | Investigate the state/ownership conflict or missing record. Do not override fencing. |

A stopped turn cannot release the session to more work while its acknowledged
receipt or terminal commit is pending. The local in-memory receipt retry has a
finite Activity backstop; losing that worker or exceeding that window may
require reconciliation. Do not terminate and replace the session just to clear
an alert. Reconcile retained evidence and external state after any restore that
might have lost committed history.

Storage is responsible for atomic create, atomic transition and owner fencing;
never acknowledge a write before it is durable to the advertised scope. Use
`rusty_bot_session::storage_conformance::verify` against two independent
adapter handles in one disposable keyspace. Storage conformance is not an
availability test. `StorageCapabilities` describes indexed read paths, not
persistence. `SessionClient::with_required_storage_capabilities` can reject an
unsuitable new adapter or an older stored layout; PostgreSQL's opt-in per-turn
layout advertises `INDEXED`, while full-document fallback remains supported.
The PostgreSQL and Redis integration suites include opt-in conformance cases
for caller-supplied dedicated test services; they are not part of the local gate.

Tool implementations can use `rusty-bot-durable-tool` without Temporal;
`rusty-bot-engine-temporal` re-exports the same contract. By default the guard
suppresses raw tool progress. Use `Engine::with_tool_progress_policy` with a
fast, allowlisted `ToolProgressPolicy::sanitized` filter if status text helps.
It filters both journal previews and local observers, independently of other
middleware. Progress is sampled and best-effort, not confirmation of an effect.
[Durable tool interactions](site/src/interactions.md) can pause before this guarded
execution path. A saved reply is not authorization or evidence of execution.

## Run the local release gate

Start a disposable loopback Temporal dev server with Worker Deployment
Versioning support (verified with Temporal CLI 1.10.2 / Server 1.32.3). Run
only the [reviewed cases](production-guard-temporal-cases.txt), from the
workspace root on Unix. They use scripted providers, private file fixtures or
memory, and no hosted provider or application database. The hard-loss case
kills only the workers it spawns.

```sh
export TEMPORAL_ADDRESS=http://127.0.0.1:7233
export TEMPORAL_NAMESPACE=default
while IFS= read -r name; do
  case "$name" in ''|\#*) continue ;; esac
  if ! summary=$(cargo test --locked -p rusty-bot-engine-temporal --lib "$name" \
    -- --exact --ignored --test-threads=1 2>&1); then
    printf '%s\n' "$summary" >&2
    exit 1
  fi
  # An unmatched filter is reported as a success with zero tests.
  printf '%s\n' "$summary" | grep -F '1 passed; 0 failed; 0 ignored' >/dev/null || exit 1
  printf 'PASS %s\n' "$name"
done < docs/production-guard-temporal-cases.txt
```

The gate covers hard loss before and after receipt commit while storage is
unavailable, restoration with exactly one external order, concurrent admission
count/byte limits and expiry, pinned rolling deployment with history replay,
provider binding, safe previews, and durable interaction replies through worker
replacement, reply races, expiry, cancellation, and lost acknowledgments. It
also grades **artifact and transcript
integrity** separately from **required facts**: after compaction, rollover and
worker replacement, four exact facts must appear in both translated provider
requests and the checked fallback's scripted final answer. This is not a model
quality benchmark.

Before deploying, repeat the relevant checks with your dedicated test adapter
and infrastructure. Exercise actual backend failover/restore, workload and
soak at expected scale, TLS/access, and approved provider endpoints. Check
artifact bytes and exact facts separately there too. The local gate cannot
establish cross-service durability or hosted model recall. See
[broader acceptance notes](live-acceptance.md) for prior opt-in checks and
limits. Shut down the disposable server and run `cargo clean` when no process
is using this workspace's build output.
