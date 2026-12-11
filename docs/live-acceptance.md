# Live SDK acceptance

This is an opt-in check of the SDK against a Temporal test namespace, a
MinIO test service, and, for the hosted model scenarios, Codex through a Chat
Completions gateway. Temporal and MinIO can be disposable local services.
Do not use production data. The [runtime adoption guide](agent-runtime.md)
explains which features require opting new sessions into the agent runtime or
reliability protocol.

## Local production guard gate

The [production guard guide](production-guard.md#run-the-local-release-gate)
has a separate loopback-only matrix for the bounded runtime. All **eleven**
exact cases passed on Temporal CLI 1.10.2 / Server 1.32.3, with scripted
providers and in-memory or private file fixtures.

- **Worker loss and storage:** `SIGKILL` on either side of receipt commit
  left exactly one external 50-box order per case. Reconciliation after
  storage recovered reported uncertainty only when the receipt was missing.
- **Concurrent admission:** 64 submissions across four sessions left eight
  waiting and 56 rejected by count/byte limits. The waiting entries expired
  without a provider call. Sixteen later submissions reusing four IDs
  produced four new provider calls.
- **Rollout and replay:** after promotion, a new session ran on the new build;
  the in-flight guarded turn and its Continue-As-New successor stayed on the
  original build. Replaying exact runs did not invoke tools.
- **Long-task checks:** the external artifact and canonical transcript were
  checked independently. All four required facts reached both provider wire
  projections and the scripted final answer after compaction, rollover,
  worker replacement, and checked fallback.
- **Durable interactions:** a fresh client found and answered the pending card
  after worker replacement, two competing replies yielded one winner, and the
  guarded tool appended exactly one order. History replay and the display
  journal contained no staged reply or checkpoint. Expiry, decline, stop,
  and final policy denial did not start an effect. With staging and resolution
  acknowledgments lost, retry recovered the exact reply without starting an
  effect after the stop.

This gate does not replace backend failover or hosted acceptance.

## Prior live matrix

| Area | Verified against live services |
|---|---|
| Sessions and workflow durability | **51/51** checks on real Temporal: 11 session lifecycle/history/rollover, 13 tools and authorization, 10 streaming/reconnect/provider translation, 11 context/recovery/skills, and 6 cancellation/deadline checks. Models were scripted or loopback HTTP fixtures. One case finished 12 tool rounds with 20 calls in its first batch. |
| Runtime and middleware | Two separate Temporal replay checks. The reference runtime exercised overlapping tools, interrupted-stream recovery, progress, deferred discovery, and typed replies. The reliability fixture rejected stale completion evidence, continued until verification of the current revision, and returned a typed failure when the continuation budget ran out. Workflow replay did not re-execute hooks or effects. |
| MinIO storage | Exact binary round trip, size bounds, metadata, ETag-based create/replace and conflict handling, prefix-bound pagination, and delete. |
| Object workspace and eval | Real Temporal + MinIO with a scripted model and the actual Wasm guest: an explicitly registered eval function, isolated scratch, exact binary publish, and a 48 KB result retained in history while the model received a bounded preview. |
| Skill bundles | **3/3** checks on disposable Temporal and MinIO with the actual Wasm guest and a scripted model. The MinIO catalog and compiled-in fixtures each verified eight bounded tool receipts, the persisted catalog pin, a byte-identical 1,048,579-byte asset copy, and identical 528,000-byte CSV outputs (48,000 rows) from standalone and eval `skills.run`. The third check built an instruction-only skill and a runnable skill entirely from Rust string literals, including an imported JavaScript helper. Both run paths produced the same 13-byte binary result; independent MinIO reads verified both outputs, the unchanged input, and an empty skill prefix. |
| Provider connection | Real hosted Codex through the SDK's OpenAI Chat Completions adapter: exact expected visible reply and 11 normalized stream events. Cross-provider history and multimodal wire shapes in the Temporal suite were checked with loopback HTTP fixtures, not hosted endpoints. |
| Complex task | Hosted Codex + Temporal + MinIO reconciled a warehouse inventory from three input objects. Seven tool receipts; an independent read from MinIO verified four quantities, the reorder list, the duplicate event, and the exact 13,165-cent total. Inputs stayed byte-identical, and resubmitting the request ID returned the same result without a second settled turn. |
| Long conversation | Hosted Codex + Temporal: 13 settled turns, 4 observed Temporal run IDs, and 11 adaptive compaction commits. After stopping and starting the worker, the model recalled all 4 early facts exactly and canonical history still contained the original input. The same process owned the injected memory store throughout. |

## Worker process loss

- **Scripted control passed** on real Temporal and MinIO with a disposable
  PostgreSQL cluster. After `SIGKILL`, the replacement finished the same
  request without repeating the confirmed write. The audit matched 13 actual
  writes to their receipts, including exactly one crash-path write. It also
  verified 14 settled turns, 7 matching history pages, 4 Temporal run IDs,
  4 compaction commits and 50 tool receipts. A separate tool-free recall turn
  recovered all 4 facts that the scripted compactor had carried forward.
- **Hosted Codex passed recovery and all 12 inventory rounds**, but its final
  answer did not exactly reproduce all four original facts. That earlier run
  stopped before the final history audit and did not capture which facts were
  absent from the model input, so it cannot locate the recall failure. The
  deterministic control verifies durability, not hosted recall quality.

The temporary buckets and private PostgreSQL clusters were removed. Those
hosted/backend runs did not cover sustained concurrency, a long soak, PostgreSQL or MinIO
server failure, live TLS/API-key worker configuration, worker deployment
upgrades, MCP, hosted vision output, or live provider failover. The inventory
tasks are not an exhaustive live test of all six object tools.

## Run the opt-in scenarios

From the workspace root, configure only the services required by your scenario.
Use a dedicated Temporal test namespace and a MinIO identity limited to
disposable test buckets. The hosted scenarios require an approved model/key and
send only built-in synthetic text, files, and their tool results. The example
has no default endpoints and does not load `.env` files.
Inject secrets from your environment or secret manager, never on the command
line. Do not run with shell tracing enabled. Treat test logs as private.

| Scenario | Required settings beyond the build |
|---|---|
| `storage` | MinIO |
| `eval` | MinIO, Temporal, `LIVE_EVAL_GUEST` |
| `skills-minio` / `skills-hardcoded` / `skills-inline` | MinIO workspace, Temporal, `LIVE_EVAL_GUEST`; no hosted model |
| `provider` | Model |
| `complex` | MinIO, Temporal, model |
| `long` | Temporal, model |
| `process-loss-scripted` | MinIO, Temporal, Unix and PostgreSQL server binaries; no hosted model |
| `process-loss` | Same infrastructure, plus a hosted model |

- **MinIO:** `LIVE_S3_URL` is an HTTP origin on `127.0.0.1` with an explicit port, either local MinIO or a dedicated loopback relay to the approved test service over a trusted encrypted connection. `LIVE_S3_REGION`, `LIVE_S3_ACCESS`, and `LIVE_S3_SECRET` are required; `LIVE_S3_TOKEN` is optional. The identity must be able to create, list, and delete only test buckets and to read, write, and delete their objects. The harness creates a UUID-named bucket and only deletes objects under its own `fixture/` prefix. If creation or cleanup is unconfirmed, inspect only the fixture named in the diagnostic. Do not weaken the SDK's endpoint policy for a test.
- **Temporal:** `LIVE_TEMPORAL_URL` and `LIVE_TEMPORAL_NAMESPACE`. The example uses the SDK's default client connection; use a test endpoint that supports it. The engine uses a unique queue and workflow IDs and test-owned session storage. Closing workflows does not erase Temporal's normal history retention.
- **Model:** `LIVE_MODEL_URL` is the approved HTTPS Chat Completions endpoint (including its path); `LIVE_MODEL_ID` is the tool-capable Codex alias advertised by that gateway; `LIVE_MODEL_KEY` is the matching key. `provider`, `complex`, `long`, and `process-loss` incur model usage. Run `provider` first to check the route. The recorded complex run used eight sends; the long run used twenty-four including compaction.
- **PostgreSQL:** Both process-loss scenarios need `initdb`, `postgres`, and `pg_ctl` on `PATH` (or in the directory set as `LIVE_PG_BIN`) and a non-root user. It starts a fresh cluster with durable commits on a private Unix socket, accepts no DSN, and never connects to an existing database. The controller reaps only the workers it starts and shuts down its own cluster.
- **Eval guest:** Build for `wasm32-wasip1` using a toolchain with that target installed. `eval` and the `skills-*` scenarios need the guest. The two larger skill cases (`skills-minio` and `skills-hardcoded`) give S3 streams a 75-second deadline to account for time spent processing chunks in the unoptimized Wasm runner.

```sh
LIVE_BUILD=$(mktemp -d)
export CARGO_TARGET_DIR="$LIVE_BUILD/target"
cargo build --locked -p rusty-bot-s3 --example live_acceptance
BIN="$CARGO_TARGET_DIR/debug/examples/live_acceptance"

# Set each scenario's environment before running it.
"$BIN" storage
CARGO_TARGET_DIR="$LIVE_BUILD/guest-target" cargo build --locked --release \
  --manifest-path guests/object-eval/Cargo.toml --target wasm32-wasip1
export LIVE_EVAL_GUEST="$LIVE_BUILD/guest-target/wasm32-wasip1/release/rusty_bot_object_eval_guest.wasm"
"$BIN" eval
"$BIN" skills-minio
"$BIN" skills-hardcoded
"$BIN" skills-inline
"$BIN" provider
"$BIN" complex
"$BIN" long
"$BIN" process-loss-scripted
"$BIN" process-loss
```

Both process-loss modes independently verify the PostgreSQL tool receipt and
MinIO bytes while the turn is still open, before sending `SIGKILL` to the first
worker. The replacement continues the same request and reads the object back.
The write-attempt audit, unchanged pre-crash history, paged history against full
history, and durable events are checked before the independent recall check.
`process-loss-scripted` uses a deterministic model that can only recall facts
present in its input; it checks the wiring, not hosted model quality.
`process-loss` grades hosted recall separately and only logs which fields were
missing or non-exact, never the model's actual answer. A summary can lose a fact
that remains in canonical history. The failpoint covers the window **after** the
tool receipt commits and **before** Temporal learns the activity completed;
it does not simulate loss of PostgreSQL or MinIO themselves.

## Repeat the Temporal matrix without a hosted model

Set `TEMPORAL_ADDRESS` and `TEMPORAL_NAMESPACE` for the test service. Run the
[reviewed list of exact cases](live-acceptance-temporal-cases.txt) one at a time.
Require **one passed test** per case: an unmatched filter reports success with
zero tests. Do not run every ignored test against an existing server; other
tests have their own local-server, database, or model prerequisites.

```sh
grep -vE '^(#|$)' docs/live-acceptance-temporal-cases.txt |
while IFS= read -r name; do
  summary=$(cargo test --locked -p rusty-bot-engine-temporal --lib "$name" \
    -- --exact --ignored --test-threads=1) || exit 1
  printf '%s\n' "$summary" | grep -F '1 passed; 0 failed; 0 ignored' >/dev/null || exit 1
  printf 'PASS %s\n' "$name"
done
```

For the separate replay fixtures and the opt-in vision check, follow their
[test prerequisites](agent-runtime.md#reproduce-the-local-checks). The
[disposable loopback MinIO/Temporal suite](../crates/rusty-bot-s3/README.md#local-integration-check)
is useful when checking all six object tools without touching an existing service.

After all runs exit, clean only the private build targets created above:

```sh
CARGO_TARGET_DIR="$LIVE_BUILD/target" cargo clean
CARGO_TARGET_DIR="$LIVE_BUILD/guest-target" cargo clean \
  --manifest-path guests/object-eval/Cargo.toml
unset CARGO_TARGET_DIR
```
