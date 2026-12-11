# rusty-bot-mcp

An optional adapter from an **already-connected** `rmcp::Peer<RoleClient>` to ordinary Rusty Bot tools. The application chooses, authenticates and keeps the MCP service and transport alive on each worker. The agent cannot choose an endpoint, spawn a server or install tools.

```rust,no_run
use rusty_bot_engine_temporal::{Engine, EngineResult};
use rusty_bot_mcp::{Registration, registered_tools, rmcp::{Peer, RoleClient}};
use std::time::Duration;

async fn add_manual(engine: Engine, peer: Peer<RoleClient>) -> EngineResult<Engine> {
    let tools = registered_tools(peer, vec![Registration {
        remote: "manual.lookup".into(), local: "lookup_manual".into(),
        revision: "manual-v1".into(),
    }], Duration::from_secs(10)).await?;
    engine.add_tools(tools)
}
```

Registration reads the paged catalog and fails if an allowlisted name is missing or ambiguous. The remote input schema becomes the local tool schema; `structuredContent` becomes `ToolOutput::details`, checked against the output schema in the [agent runtime](../../docs/agent-runtime.md). Text and image blocks are supported; other media/resource links are not fetched. MCP calls use ordinary tool authorization. Only the host can opt a tool into discovery or parallelism; server annotations do not grant permission. A timeout, disconnect, or cancellation after dispatch is an **uncertain** outcome and never triggers automatic redispatch. Bump `revision` when the server identity or implementation changes.
