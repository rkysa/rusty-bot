# Storage-backed agent runtime

Use `Engine::with_agent_runtime` **before creating a new logical session**. It works with injected `SessionStorage`; the workflow does not know whether that store uses PostgreSQL, Redis, or memory. Memory is suitable only when the test or host process owns the whole session lifetime. Configure production workers and clients with the same shared store. For bounded admission, reconnectable request tickets, and a reproducible recovery check, start with the [production guard guide](production-guard.md).

```rust
use rusty_bot_engine_temporal::{AgentRuntime, Engine, EngineResult};

// `engine` already has its model, storage, workspace and tools registered.
fn configure(engine: Engine) -> EngineResult<Engine> {
    let runtime = AgentRuntime::default().parallel_reads(4)?.defer_tools(["grep"]);
    engine.with_agent_runtime(runtime)
}
```

- **Parallel tools:** `parallel_reads(n)` permits `read`, `ls`, `find`, and `grep` to overlap on either workspace. `parallel_tools(n, names)` supplies your own independence policy. Only consecutive explicitly named calls overlap. Other tools, including writes, shell and eval by default, are barriers. The bound of 1–32 is on one scheduling window, not the number of calls in a turn. Without an opt-in all calls are serial. Provider `parallel_tool_calls` controls the model's request format, not this scheduler.
- **Known versus uncertain outcomes:** The worker records argument checks, preflight decisions and receipts against immutable plan positions. Effects run once per scheduled Activity (no automatic effect retry). Receipts can arrive out of order; the model only sees a complete batch in its original order. After a stop, `session.history()` includes known results even beyond a missing sibling. `session.uncertain_tools(request_id)` lists started, unacknowledged calls on a settled reference-runtime request. Reconcile their external state; a timeout is not a rollback.
- **Inputs and provider recovery:** The client stages text/attachments in session storage and submits only a stable request ID. Use `with_multimodal_input()` and `UserContent::for_storage(blocks)` for rich inputs larger than a direct Update. The worker reads model inputs locally and stores assistant plans/arguments and final answers before returning references or small dispositions. A validated stream that disconnects before completion gets **one** model-only retry after a cancellable 250 ms backoff. The abandoned draft remains on `StoredTurn::durable.interrupted`, never in the next model request. Invalid protocol, authorization failure, an uncertain tool effect, and a lost model Activity acknowledgement are not stream-retry signals. Compaction recovery has its own bound and reuses its saved checkpoint.
- **Tool images:** Both file-tool backends and custom tools use the same provider projection, independent of the workflow opt-in. Set `ProviderConfig::tool_images` to `ToolImagePolicy::for_model(&model, profile)`, explicit `Vision(ImageLimits)`, or `TextOnly`. `Auto` uses 2000 × 2000 / 4.5 MiB base64 for OpenAI and Anthropic; DeepSeek defaults to text-only unless vision is explicitly configured. Images are normalized on the request copy. Responses uses `function_call_output` image parts; Chat puts images after all sibling tool results; Anthropic embeds images in successful results and moves error images after the result blocks. Unsupported or invalid images yield a text explanation. No tool-supplied URL is fetched.
- **Progress and validation:** A refused, malformed, or partially completed plan does not dispatch any siblings. Custom providers may omit finish metadata; if they supply it for an executable plan, use `FinishReason::ToolCalls`. Schema errors name missing or mistyped fields without echoing argument values. `Session::events` includes tool start, throttled previews, and receipt events. `snapshot_with_cursor()` includes currently running calls and their latest preview from the same storage revision. Fast calls need not emit a preview. The bounded journal is a UI feed, not a permanent audit log.
- **Extensions:** Keep `Extension` for transactional setup. Install `RuntimeHooks` using `runtime.with_hooks(hooks)?` for per-model-step context, tool veto, result presentation and final answer validation. These callbacks run in Activities, **never during workflow replay**. Use side-effect-free callbacks; an Activity or host crash is not an exactly-once delivery guarantee. The separately pinned `ToolAuthorizer` still has to allow the call. A result filter cannot turn a failed tool into success. For external notifications, use `Session::observe_page`, persist each delivered event cursor with your own write, and on `ResyncRequired` reload the snapshot. An observer cannot change execution.
- **Deferred tools and schemas:** `discover_tools` searches only registered, deferred tools; it returns up to 16 matching names and a continuation offset. Discovered tools become eligible on the **next** model step; discovering one cannot authorize a guessed sibling in the same plan. Successful turns remember their discoveries across compaction and resume. A branch inherits only discoveries through its branch point. `Tool::output_schema()` optionally validates successful `ToolOutput::details` before recording the result. External schema references are not retrieved. For MCP, use the [separate allowlisted adapter](../crates/rusty-bot-mcp/README.md); it does not register a whole remote server or make tools parallel-safe.
- **Typed final answers:** Configure the provider's `OutputFormat::JsonObject` or `JsonSchema` and call `session.send_typed_request::<T>(request_id, text)`. `TypedTurnResult::Completed` contains the deserialized value **and** the canonical assistant entry. Schema-invalid, truncated or refused output is not a successful typed result. Reading the same request as another Rust type does not regenerate it. `send_request` still returns `TurnResult`.
- **Adaptive preset:** `engine.with_adaptive_context(Some(&model), fallback_input_tokens)?` uses the discovered input ceiling when available, otherwise the supplied input ceiling, with 10% headroom. The caller supplies discovery metadata; setup makes no network call. This convenience uses the engine's text provider for compaction. For a dedicated compactor or a structured-output model, use `ContextPolicy::adaptive_for_model` with a separate compactor. The default remains `Off`.

## Reliability middleware (opt-in)

`with_agent_runtime` alone keeps the original behavior. To require evidence before reporting success, opt a **new session** into the reliability protocol:

```rust
use std::sync::Arc;
use rusty_bot_engine_temporal::{AgentRuntime, Engine, EngineResult, MiddlewareId,
    Reliability, RevisionVerifier, RunLimits};

fn require_verification(engine: Engine) -> EngineResult<Engine> {
    let limits = RunLimits { model_steps: 24, continuations: 2, tool_calls: 40,
        repair_json: true, ..RunLimits::default() };
    let policy = Reliability::new(limits).with_middleware(
        MiddlewareId::new("verification", "1", "edit-verify-v1", 1),
        Arc::new(RevisionVerifier { mutation_tool: "edit".into(),
            verification_tool: "verify".into() }),
    )?;
    engine.with_agent_runtime(AgentRuntime::default().with_reliability(policy)?)
}
```

Register the two tools separately. Both must return their actual artifact `revision` in trusted `ToolOutput::details`. After an edit, a model saying “verified” is not evidence. A successful `verify` for that revision permits completion; a later edit invalidates it. A continued candidate stays in turn diagnostics, not final history. If verification never arrives, the caller gets a typed failure, not a success. This is not a general proof that a model's answer is correct.

- **Middleware:** implement the `AgentMiddleware` methods you need. Configure unique IDs and bump the configuration or state version when semantics change. Before hooks run in order; after hooks run in reverse. A bad advisory `before_model` patch keeps the last safe projection and emits a report; tool gates, checkpoint checks and completion gates fail closed. The context supports cancellable, session-scoped history reads; no storage transaction spans a user callback. Do not perform non-idempotent external work in callbacks. Use `SessionObserver` for already-committed events, not decisions.
- **Tools:** a step can hide tools but cannot grant them. Rewritten arguments are revalidated and separately authorized. Synthetic failures are `not_executed`; receipt metadata distinguishes executed effects, original success and trusted revision from presentation. Raw tool progress is suppressed when middleware is installed or the guard is enabled. An explicit `ToolProgressPolicy::sanitized` allows bounded display previews independently of middleware. A `Tool::operation_key` can identify a re-planned operation in the same turn; without it there is no cross-call deduplication. A transient tool rejection is eligible for one retry only with both a tool safety declaration and an explicit allowlist. Never retry a missing acknowledgment.
- **Limits and retries:** `RunLimits` bounds logical steps, tool calls, repeated unchanged batches and continuations. `TurnOptions::timeout` bounds the turn. `wire_attempts` and `token_budget` are optional: reserve a provider's worst-case sends and estimated input plus configured output before dispatch, including compaction and fallback. These are conservative reservations, not billing meters. Unknown adapter bounds fail closed when a limit needs them. JSON repair is opt-in, once per turn, on a completed non-refused final only; the correction request advertises no tools.
- **Provider connections:** configure native phase timeouts and a bounded `AttemptTap` on the provider. Dropped or slow consumers never control execution; the tap is not a durable log. Register only approved data destinations. `Reliability::with_fallback_for` lets each destination accept a subset of connection, rate-limit and server failures; `with_fallback` accepts all three. Routing moves forward through that list. The new target must preserve schema, tools and supported media, and the translated request must fit its input limit; unverifiable opaque content is not routed. Auth, billing, permission and ambiguous completion do not trigger fallback.
- **Long conversations:** bounded namespaced state and receipt references are distinct from the compactor's prose summary. State survives smaller request projections; raw entries remain in session storage. Branches inherit only state at their successful branch point. Failures after potentially affecting the workspace invalidate inherited verification. Bump the runtime configuration when changing the meaning of stored evidence.

### Hook reference

| Boundary | What a layer can decide |
|---|---|
| `before_turn` | Initialize its stored state for this turn, or stop. |
| `before_model` | Append request-only context and narrow the set of tools available on this step. An invalid patch is reported and discarded. |
| `before_compact` / `validate_checkpoint` | Inspect the reason, proposed cut, retained entries and size limit; reject an unsafe projection or summary before it is saved. The engine owns the cut. |
| `before_provider_request` | Inspect the target alias and lower a supported output ceiling. No credentials, URL changes or raw HTTP bodies. |
| `after_model` / `on_model_error` | Reject a complete response before tool dispatch, or stop an otherwise eligible recovery. A layer cannot authorize a new retry class. |
| `before_tool` | Allow, deny, or replace arguments. Rewrites must still pass validation and authorization. |
| `present_tool_result` / `after_tools` | Filter an executed result without changing its effect status; then update state from the complete, ordered batch, including denied slots. A failed filter withholds the result. |
| `before_settle` | Accept a candidate, request another bounded model step with feedback, or fail. Only an accepted candidate is published as final. |

After an HTTP response, use `AttemptTap` rather than a decision hook. For an outcome after reconnect, read the stored turn or session events: a tap is best-effort and a reservation is not proof that a request was sent. For example, a missing tool acknowledgment requires reconciliation even if the provider is healthy again.

## Temporal and rollout

Workflow history holds bounded scheduling decisions, policy fingerprints, references and statuses—not the transcript or one command per output chunk. An individual payload can hit Temporal's default 2 MiB limit; a **batch** can also exceed the 4 MiB gRPC limit. Small per-call references and bounded windows address both. This does not remove the per-run event limit or the model's context window. Continue-As-New remains **between settled turns**, not inside an active tool batch. Configure deadlines/limits appropriate to untrusted workloads. Protect session storage, backups, and progress feeds as sensitive data.

The runtime revision pins tool specs/versions, workspace requirements, output schemas, parallel/deferred configuration, hook revision, and the structured output format. Bump an implementation's version when behavior changes. No in-place migration: old sessions keep the old protocol. Upgrade storage readers and writers first, then start new sessions on a separate task queue or [pinned worker deployment](../crates/rusty-bot-engine-temporal/README.md#safe-worker-upgrades). Keep compatible workers available and replay representative histories for every run in a chain. A legacy binary need not understand new storage fields or respect new policy pins. [PostgreSQL's per-turn layout](../crates/rusty-bot-postgres/README.md) is optional.

Object eval remains separate: JavaScript sees `objectFs` and explicitly registered `EvalFunction` helpers, not the agent tool registry or MCP. See [object tools](../crates/rusty-bot-object-tools/README.md#optional-eval).

## Reproduce the local checks

`cargo test --locked --workspace --all-features` runs the default suite without vendor credentials. With a disposable local Temporal dev server, these opt-in tests exercise the real worker and transports using only in-memory session storage:

```sh
export TEMPORAL_ADDRESS=http://127.0.0.1:7233
cargo test --locked -p rusty-bot-engine-temporal reliability_verifies_current_revision_continues_and_replays -- --ignored
cargo test --locked -p rusty-bot-engine-temporal reference_runtime_overlaps_calls_recovers_stream_and_replays -- --ignored
cargo test --locked -p rusty-bot-object-tools both_workspaces_complete_a_vision_turn_over_temporal_and_http -- --ignored
```

The vision fixture requests `read`, decodes the image from the *second HTTP request*, and answers with the pixel color. The reference-runtime fixture checks oversized inputs and arguments, receipt order, interrupted generation, authorization, and replay. The reliability fixture edits an artifact, rejects an unsupported claim, verifies the current revision, then exhausts the continuation budget on another edit. It reads the failure twice and replays the closed workflow history without new hook, model, or tool calls. None of these fixtures calls a hosted model. The separate PostgreSQL contract `per_turn_indexes_sparse_reference_receipts_after_a_stop` requires an explicitly supplied dedicated test database.
