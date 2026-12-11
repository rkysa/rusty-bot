# Object workspace tools

`ls`, `find`, `grep`, `read`, `write`, and `edit` use the same argument schemas
and result formatting as the [sandbox tools](../rusty-bot-sandbox-tools/README.md).
They share the file-tool implementations; only file access differs. For example,
`read {"path":"notes/cedar.txt","offset":2,"limit":3}` works with either workspace.
No shell or filesystem mount is used for object tools.

| Tool | Action |
|---|---|
| `ls` | List immediate files and directories; `all` controls hidden names. |
| `find` | Find paths by glob, with continuation. |
| `grep` | Search text by regex or literal, with glob, case, context and continuation options. |
| `read` | Read a bounded text window or supported inline image. |
| `write` | Create or replace a text file. |
| `edit` | Apply precise replacements, with diff and patch details. |

Pass `details.next_cursor` back to the same tool, workspace and query. Cursors
are opaque and cannot be swapped between backends. Reads with offsets and
search pages are not snapshots. Object writes use conditional commits, and an
edit uses the revision it read; a conflict is reported rather than overwritten.

Paths are relative to the object workspace; a leading `/` means its logical
root. Directories are inferred from slash-delimited keys. This view has no
symlinks, absolute OS paths, or worker-wide ignore configuration. Search uses
workspace-local ignore rules. Each request traverses a native listing page and can stop at a row, object or byte budget. Follow `details.next_cursor` even when a page contains **zero matches**. The cursor carries the listing/row position; no worker-local catalog is needed. Pages are ordered within each provider window, not guaranteed globally sorted. Malformed paths, unreadable data and unsupported individual objects are explicit errors, not no-match results. The underlying object API still uses opaque
keys rather than file paths.

## Register

`object_tools()` returns the six regular tools as `Arc<dyn Tool>`. Supply a
`WorkspaceBinding` whose resolver returns an `ObjectWorkspace` backed by
[`S3Objects`](../rusty-bot-s3/README.md) or `MemoryObjects`.

```rust
use rusty_bot_engine_temporal::{Engine, EngineResult, WorkspaceBinding};
use rusty_bot_object_tools::object_tools;

fn configure(engine: Engine, binding: WorkspaceBinding) -> EngineResult<Engine> {
    engine.with_workspace(binding)?.with_tools(object_tools())
}
```

Use `add_tools` instead of `with_tools` to preserve other tools. Do not register
these alongside the same-named sandbox tools on one engine. If upgrading from
the earlier `key`/`prefix` object tool schemas, start executions with the new
registry on a separate task queue; older executions record their original specs.

## Optional `eval`

Enable the `eval` Cargo feature, build the
[trusted Wasm guest](../rusty-bot-object-eval/README.md), then append the tool:

```rust
use rusty_bot_engine_temporal::{Engine, EngineResult, WorkspaceBinding};
use rusty_bot_object_tools::{object_tools, EvalPolicy, EvalTool, JsEvaluator};
use std::sync::Arc;

fn configure_eval(engine: Engine, binding: WorkspaceBinding, guest: &[u8])
    -> EngineResult<Engine>
{
    let mut tools = object_tools();
    let evaluator = JsEvaluator::new(guest, EvalPolicy::default())?;
    tools.push(Arc::new(EvalTool::new(Arc::new(evaluator))));
    engine.with_workspace(binding)?.with_tools(tools)
}
```

Scripts get the Node-style `objectFs` Promise API. For example, `readFile(path)`
returns a Buffer and `readFile(path, 'utf8')` returns text. Stored paths are
read-only; changes are limited to `/scratch/` for one call. Publication is
separate and disabled by default. For large returns the model sees a preview;
read the complete `{value, published}` in the canonical tool entry at
`metadata.tool_details.eval_result`, using `Session::history()` if it cannot
fit in one history page. A direct Rust `JsEvaluator::eval` call returns the
full value without a preview.

To expose reusable helpers to scripts, [register `EvalFunction` implementations](../rusty-bot-object-eval/README.md#register-eval-functions)
with `JsEvaluator::with_functions` before constructing `EvalTool`. Scripts call
`await functions.name(...)`. This does not expose the regular tools to scripts.

Rebuild the guest when upgrading. Deploy matching tool specs, Wasm bytes,
policy, and function registrations to workers on the same Temporal queue. Use a
new queue if active executions still record the old `eval` version.
