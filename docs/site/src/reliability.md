# Hooks and reliability middleware

`Engine::with_agent_runtime` opts a **new logical session** into the storage-backed agent protocol. Its scheduler is serial by default. Runtime hooks, stronger reliability policies, and parallel tools are separate opt-ins. Interactive approval/pause and mid-turn steering are not part of this runtime.

## Runtime hooks

Use `AgentRuntime::with_hooks(Arc::new(hooks))` to install `RuntimeHooks`. Implement only the methods you need:

| Hook | Purpose |
|---|---|
| `model_context` | Add bounded, request-only context before a model step. |
| `preflight` | Veto a tool before its effect runs. |
| `tool_result` | Filter the result's presentation without turning failure into success. |
| `settle` | Accept or reject a final answer. Use reliability middleware for bounded continuation. |

Hooks run in Activities, not during workflow replay. Keep them side-effect-free or idempotent; a host crash does not imply exactly-once callback delivery. Hook and tool revisions are application-managed. A tool preflight does not replace the separate [authorizer](tools.md#authorize-before-executing).

For read-side integrations, implement `SessionObserver` and call `Session::observe_page`. It consumes committed display events; it cannot change execution. Persist a cursor with any durable consumer update and resync from a fresh view if the journal has moved on. Use provider [`AttemptTap`](providers.md#diagnostics-and-observation) for best-effort per-attempt diagnostics rather than a decision hook.

## Reliability middleware

Install an ordered list of `AgentMiddleware` implementations on `Reliability`, then call `AgentRuntime::with_reliability(policy)`. Configure a unique `MiddlewareId` per layer. Change the version/configuration identifiers when its behavior or persisted state changes. The policy is pinned to the logical session.

| Boundary | What a layer can do |
|---|---|
| `before_turn` | Initialize its stored state for this turn or stop. |
| `before_model` | Add request-only context or narrow eligible tools. Invalid advisory patches are discarded and reported. |
| `before_compact`, `validate_checkpoint` | Reject an unsafe cut or summary. The engine owns the proposed cut and the persisted checkpoint. |
| `before_provider_request` | Inspect the target alias and lower supported output bounds. It cannot change URL, credentials, or raw request body. |
| `after_model`, `on_model_error` | Reject a complete candidate before tool execution or block an otherwise allowed recovery. It cannot invent new retry classes. |
| `before_tool` | Allow, deny, or rewrite arguments. Rewrites still undergo validation and authorization. Middleware cannot grant a hidden or unauthorized tool. |
| `present_tool_result`, `after_tools` | Filter presentation without editing the receipt; update state from the complete ordered batch, including denied slots. A broken filter can withhold output. |
| `before_settle` | Accept, fail, or request another bounded model step with feedback. Only an accepted candidate becomes the final answer. |

Before hooks run in registered order; after hooks run in reverse. Tool, checkpoint, and completion gates fail closed. Context offers cancellable session history reads without holding a storage transaction across user code. Bounded namespaced state and trusted receipt references survive changes to the model's context. Branching takes state from the successful branch point. Raw tool progress is suppressed under reliability middleware and bounded admission. If needed, install `Engine::with_tool_progress_policy(ToolProgressPolicy::sanitized(...))` to allow sampled, sanitized previews independently of middleware. Prefer allowlisted status text; output chunks can split secrets. Previews and presentation filters do not change actual effects.

## Require evidence before completion

Use `RevisionVerifier` to refuse success after a mutation until a trusted tool verifies the **current** artifact revision. For example, register an `edit` wrapper and a `verify` tool that both record the actual `revision` in their structured `ToolOutput::details`:

```rust,no_run
use std::sync::Arc;
use rusty_bot_engine_temporal::{AgentRuntime, Engine, EngineResult, MiddlewareId,
    Reliability, RevisionVerifier, RunLimits};

fn require_verification(engine: Engine) -> EngineResult<Engine> {
    let limits = RunLimits { model_steps: 24, continuations: 2, tool_calls: 40,
        ..RunLimits::default() };
    let policy = Reliability::new(limits).with_middleware(
        MiddlewareId::new("verification", "1", "edit-verify-v1", 1),
        Arc::new(RevisionVerifier { mutation_tool: "edit".into(),
            verification_tool: "verify".into() }),
    )?;
    engine.with_agent_runtime(AgentRuntime::default().with_reliability(policy)?)
}
```

The tools must be registered separately; ordinary edit output is not automatically a revision receipt. “I checked it” is not evidence. A later edit invalidates the previous verification, and an uncertain mutation can invalidate inherited evidence. A rejected candidate stays in diagnostics, not final history. If the agent exhausts its continuation budget, it returns a typed failure rather than unverified success. Verification proves only what your tool confirms.

## Limits and bounded repair

- Use `RunLimits` for model steps, tool calls, repeated unchanged batches, and continuation steps. Use [a turn deadline](turns.md#cancel-or-set-a-deadline) to bound wall time after admission.
- `wire_attempts` and `token_budget` optionally reserve a provider's worst-case sends and estimated input plus configured output **before** dispatch, including fallback and compaction. Unknown bounds fail closed when needed. These are conservative reservations, not billing totals.
- `repair_json` permits one correction of a completed, non-refused final answer. The repair request advertises no tools. It is not a retry for a partial executable plan.
- A definite `ToolError::Transient` can retry once only for an explicitly allowlisted tool declaring `retry_safe()`. An optional `operation_key` can identify a re-planned operation within the same turn. A timeout, lost acknowledgment, or uncertain effect is not a safe retry signal.

## Model recovery and fallback

Native adapters can retry specified pre-stream failures ([transport policy](providers.md#retries-and-timeouts)). With `AgentRuntime`, a validated interrupted stream can trigger **one model-only retry** after a cancellable 250 ms backoff. The abandoned draft remains diagnostic only; tools are not rerun and partial plans are not executed. Protocol validation failures, unknown Activity completion, and uncertain tool effects do not qualify. [Adaptive overflow recovery](context.md#what-compaction-keeps) is a separate bounded path.

Register ordered fallback targets with `Reliability::with_fallback_for` to handle selected connection, rate-limit, or server failures; `with_fallback` opts into all three classes. The target must preserve required schemas, tool compatibility and media, and fit the translated input ceiling. Unverifiable opaque state, auth/billing failures, and ambiguous completion are not rerouted. Only register destinations that are allowed to receive the conversation. Inspect the saved outcome and reconcile external effects instead of assuming another provider will make a failed turn safe.
