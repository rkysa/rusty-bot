# rusty-bot-sandbox-tools

Optional Temporal tools (`read`, `write`, `edit`, `ls`, `find`, `grep`, and
`bash`) backed by the selected `rusty-bot-workspace` sandbox. They require a
sandbox-capable workspace; there is no local-host fallback. Register the tools
explicitly with the engine.

The backend must enforce workspace confinement, access control, cancellation,
and safe process execution. Paths, symlinks, search semantics, and process
isolation are backend responsibilities; the tool bridge is not a security
sandbox. Reads need `open_read` streaming; writing needs rich `write_file` and
`create_dir`; searches need structured `search` with opaque, query-bound
continuation cursors; bash needs rich `exec` with bounded output, cancellation,
timeout, and optional spill support. Unsupported capabilities must return a
structured refusal. The engine may retry activities, so side-effecting backends
must account for replay and idempotency. Rich writes and command options receive
stable per-tool-operation keys; deduplication scope and retention belong to the
backend. Unknown mutation outcomes stop the agent turn rather than fabricating a
completed tool failure. This is not an exactly-once guarantee.

Read and search output is bounded (by default 50 KiB and 2,000 lines). For
`ls`, `find`, and `grep`, an omitted, empty, or whitespace-only cursor requests
the first page; other cursors pass through unchanged. Edit requires a complete
UTF-8 file and honors the backend's read and write limits. Edit keeps BOM and
line endings, checks replacement ambiguity and overlap, and emits a patch. Image reads use bounded provider limits, not model-specific capability
negotiation. Backend file and execution error diagnostics are replaced with
generic messages, retaining safe error codes and requested paths; actual file,
search, command output, and shell spill paths are treated as workspace data and
may reach model history. Bash signals truncated output even without complete
spill metadata. Optional progress forwards original stdout/stderr chunks and
bytes to the caller; the receiver is responsible for handling sensitive output.
Cancellation is checked before dispatch and before an edit write; the backend
must also honor the cancellation token during operations.

## Composition

The application chooses a workspace binding and registers ordinary tools; no
built-in extension or backend vendor is selected automatically:

```rust,ignore
use std::sync::Arc;
use rusty_bot_sandbox_tools::{ReadTool, WriteTool, EditTool, LsTool, FindTool, GrepTool, BashTool};

let engine = engine
    .with_workspace(binding)?
    .add_tools(vec![
        Arc::new(ReadTool), Arc::new(WriteTool), Arc::new(EditTool),
        Arc::new(LsTool), Arc::new(FindTool), Arc::new(GrepTool), Arc::new(BashTool),
    ])?
    .with_tool_progress(Arc::new(|chunk| {
        // Worker-local observer: forward bytes to an application-owned sink.
        // Do not block or panic. This is not a durable Temporal message stream.
        let _ = chunk;
    }));
```

Tool `details` are persisted under the history entry's `metadata.tool_details`;
known tool failures retain `is_error`. Providers send the tool content and a
failure indication, not the diagnostic metadata. The unit `ReadTool` retains its default
5 MiB and 8192 × 8192 image limits, subject to decoder limits. There is no
automatic model capability discovery: the application must choose limits that
match its provider and model and register a configured read tool instead:

```rust,ignore
use rusty_bot_providers::ImageLimits;
use rusty_bot_sandbox_tools::ReadTool;
use std::sync::Arc;

let read = ReadTool::with_image_limits(Some(ImageLimits {
    max_bytes: 1_000_000,
    max_width: 1024,
    max_height: 1024,
}))?;
let engine = engine.add_tools(vec![Arc::new(read)])?;
// For a model without image input, use ReadTool::with_image_limits(None)? instead.
```

`None` refuses image reads while retaining text reads. Limits must be positive;
invalid limits return an error at construction. Byte limits above the provider's
5 MiB hard cap are clamped to that cap. The caller must configure the provider
consistently; registering this tool does not configure the provider.

This port changes the tool Activity result contract. Use a fresh Temporal task
queue or appropriate Workflow versioning rather than replaying old histories
against this changed definition. Tests use in-memory sandboxes; no live Temporal
or vendor sandbox integration is claimed.
