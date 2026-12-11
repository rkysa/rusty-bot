# Register and authorize tools

A tool is a Rust implementation supplied by your application. It does not have to run in a workspace, and a model cannot register its own tools. Give it the smallest schema and permissions that it needs.

## Define a tool

```rust,no_run
use std::sync::Arc;
use rusty_bot_engine_temporal::{ContentBlock, Engine, EngineResult, Tool, ToolContext,
    ToolError, ToolOutput};
use rusty_bot_providers::ToolSpec;
use serde_json::{json, Value};

struct LookupStatus;

#[async_trait::async_trait]
impl Tool for LookupStatus {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "lookup_status".into(),
            description: "Read the application's current readiness status".into(),
            parameters: json!({"type":"object", "properties":{}, "additionalProperties":false}),
        }
    }

    async fn execute(&self, _: Value, _: &ToolContext) -> Result<ToolOutput, ToolError> {
        Ok(ToolOutput {
            content: vec![ContentBlock::text("ready")],
            details: Some(json!({"ready":true})),
            is_error: false,
        })
    }
}

fn register(engine: Engine) -> EngineResult<Engine> {
    engine.add_tools(vec![Arc::new(LookupStatus)])
}
```

This example requires `async-trait` and `serde_json` in the app as well as the [engine and providers crates](quickstart.md#install-the-crates). To build a reusable tool library without Temporal, import `Tool`, `ToolContext`, `ToolOutput`, `ToolError`, `ContentBlock` and `ToolSpec` from `rusty-bot-durable-tool`. The engine uses the same `Tool` type. `with_tools` replaces the explicitly registered set; `add_tools` appends and rejects duplicate names. Declare `WorkspaceRequirement::None`, `Sandbox` or `ObjectStorage` as appropriate. For reusable setup, implement `Extension::apply(&self, components: &mut Components)` and register it with `with_extension`. Extension changes to the components are applied together or rejected; use runtime hooks for decisions made during a turn.

The runtime validates object-shaped argument schemas without fetching external references. Validation errors identify missing or invalid fields without echoing argument values. `Tool::output_schema` optionally checks the successful `details` object in `AgentRuntime`. Content is presented to the model; diagnostics and trusted metadata are stored separately. Change `Tool::version()` when behavior or semantics change. A runtime fingerprint pins registrations but cannot detect new code running under an unchanged version.

Read `ToolContext::cancellation` during work and use its `idempotency_key` at external effect boundaries when supported. Return `ToolError::Failed` for a definite tool failure, `Transient` only when no effect is outstanding, and `Uncertain` when an effect might have happened. Never invent a successful receipt for unconfirmed work. Use `with_tool_policy` to set application-wide call-count and timeout limits; a timeout is not a rollback. [Reliability limits](reliability.md#limits-and-bounded-repair) add explicit retry and per-turn controls.

## Authorize before executing

Implement `ToolAuthorizer` and register it using `Engine::with_tool_authorizer`. Decide from the validated call, session and request identity, tool version, and recorded workspace reference against application-owned policy. The callback doesn't get a workspace handle. Never treat an argument as proof of authority; keep this check read-only and cancellation-aware.

| Outcome | Result |
|---|---|
| `ToolPermission::Allow` | Record the decision, then dispatch the tool. Replay uses the recorded decision. |
| `ToolPermission::Deny` | Do not run the tool. Save a sanitized error tied to the call ID. |
| Check unavailable | Stop the turn without running the tool. This includes a timeout, panic, or mismatched worker configuration. |

Pin the non-secret policy revision on new sessions. Existing sessions cannot silently acquire a different authorizer; enforce permissions at the backend too. Authorization is a per-call check, not a human approval prompt, a sandbox, or atomic revocation. For an author-defined prompt, add a [durable tool interaction](interactions.md); the final arguments still pass through authorization. Ordinary middleware rewrites are also revalidated and authorized.

## Run independent tools in parallel

```rust,ignore
let runtime = AgentRuntime::default().parallel_reads(4)?;
let engine = engine.with_agent_runtime(runtime)?;
```

`parallel_reads` marks `read`, `ls`, `find` and `grep` as independent. Mark other application tools only if they can safely overlap; use `parallel_tools(limit, names)` for the explicit allowlist. The scheduling window is 1–32 calls, not a total turn limit. Only consecutive eligible calls overlap; other calls are barriers. The model receives the complete batch in original call order even when receipts finish out of order. Known receipts remain inspectable after a stop, but a missing acknowledgment is not rerun. Parallel safety does not imply retry safety. The provider's `parallel_tool_calls` option controls what the model may request, not how workers execute calls.

## Defer tools until needed

Call `AgentRuntime::default().defer_tools(["lookup_status"])` to leave selected *installed* tools out of ordinary advertising. The runtime adds `discover_tools`; a call with `{"query":"status"}` finds names and descriptions by keyword and returns up to 16 names and `next_offset`. Pass that value as `offset` to continue. Fetched tools become eligible on the **next** model step, not as siblings in the same plan. Eligibility is not permission. Successful turns retain discoveries across resume and compaction; branches inherit them only through their branch point.

## Connect allowlisted MCP tools

`rusty-bot-mcp::registered_tools(peer, registrations, timeout).await` reads the catalog of an **already-connected** `rmcp::Peer<RoleClient>`. Each `Registration` supplies the remote name, local name, and app-owned revision; a missing or ambiguous remote name fails configuration. Pass the returned tools to `engine.add_tools` and keep the authenticated connection alive on each worker. The model cannot spawn a server, select its endpoint, or install tools.

Text and image blocks are supported; linked resources are not fetched. Input schemas become normal tool schemas; `structuredContent` becomes `details` and can be checked against the remote output schema by the runtime. Authorization still applies. MCP annotations alone do not make an effect parallel- or retry-safe. A lost response after dispatch is uncertain, not a reason to resend.
