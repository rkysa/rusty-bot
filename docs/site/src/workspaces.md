# Workspace backends and built-in tools

## Choose a workspace

| Need | Choose | Register |
|---|---|---|
| Call application tools only | No workspace | Tools with `WorkspaceRequirement::None` |
| Share and process files in object storage without commands | `ObjectWorkspace` over `S3Objects` (including compatible MinIO), `MemoryObjects`, or your implementation | `rusty_bot_object_tools::object_tools()` and optional [eval](eval.md) |
| Run tools in an existing isolated command environment | `ShellWorkspace` over a `Sandbox` implementation, for example the `rusty-bot-daytona` adapter | Only the sandbox tools you want; shell is optional |

Pass a `WorkspaceBinding` to `engine.with_workspace` and register tools separately. A binding pairs a non-secret `WorkspaceRef` with a `WorkspaceResolver`. The reference is recorded immutably and the resolver must reopen **that exact existing resource**, not silently provision a replacement. Credentials and live handles remain on workers. A session's closure does not delete its workspace.

```rust,no_run
use rusty_bot_engine_temporal::{Engine, EngineResult, WorkspaceBinding};
use rusty_bot_object_tools::object_tools;

fn configure_files(engine: Engine, binding: WorkspaceBinding) -> EngineResult<Engine> {
    engine.with_workspace(binding)?.add_tools(object_tools())
}
```

Do not register same-named object and sandbox tools together. To offer read-only access, register only read/search tools and enforce read-only permissions at the backend. A binding does not enable `bash` or `eval` by itself. Worker Activities validate the binding and required capabilities; adapters must enforce their own path confinement, resource permissions, cancellation and isolation. There is no local-host fallback.

## Built-in tools

| Tool | Sandbox | Object storage | Behavior |
|---|---|---|---|
| `ls` | Yes | Yes | List immediate entries, with optional hidden entries. Daytona and object listings can have a continuation. |
| `find` | Yes | Yes | Find paths by glob. |
| `grep` | Yes | Yes | Search text by regex or literal, with case, glob, and context options. |
| `read` | Yes | Yes | Read a bounded text page or supported image. Example: `{"path":"notes/report.txt","offset":2,"limit":3}`. |
| `write` | Yes | Yes | Create or replace text; object commits are conditional. |
| `edit` | Yes | Yes | Apply exact replacements and return a diff. Ambiguous or overlapping replacements are refused. Object edits commit against the revision read. |
| `bash` | Optional | No | Run commands inside the sandbox with bounded output; backend support determines timeout, cancellation and spill behavior. |

`ls`, `find` and `grep` can return `details.next_cursor`. Pass it unchanged to the same workspace, tool and query, **even if the page is empty**. Pages and offset reads are not snapshots; changes can produce gaps or duplicates. Tool metadata lives in the canonical entry's `metadata.tool_details`. `read` image limits are configured independently of [provider vision](providers.md#images-in-tool-results).

## Attach an existing Daytona sandbox

Supply `DaytonaConfig` with an application-provided API key, control-plane URL, verified toolbox origins, root, private ledger directory, and timeout. Construct `DaytonaClient` and `DaytonaResolver` for an existing **running** sandbox. The adapter does not create, start, or delete it. The API uses HTTPS outside literal-loopback fixtures. It verifies the returned sandbox identity and toolbox origin before sending scoped credentials.

The root is a base path, **not containment**; absolute paths and symlinks can reach elsewhere within the sandbox. Rich writes and command execution need Python 3 plus a private persistent ledger directory; remote `find` and `grep` also need `fd` and `rg`, respectively. Provision these in your image. The ledger can replay acknowledged results while intact, but it is not hostile-code isolation or a guarantee of exactly-once external effects. Cancellation, timeouts, or lost logs may leave remote work running; verify state before repeating it.

## Attach S3 or MinIO

Use `S3Objects::new(S3Config { bucket, prefix, region, endpoint, timeout }, credentials)` with an existing general-purpose bucket. Supply credentials explicitly; the adapter does not discover a default credential chain, create a bucket or set its policies. Configure backend permissions for the bucket and prefix; prefix translation is not an authorization boundary. MinIO has been exercised locally. Other endpoints must support streaming GET, ListObjectsV2 and conditional PUT. See [object I/O](objects.md) for streaming and commit behavior.

Object tools present slash-delimited keys as directories, with no filesystem mount, shell or symlinks. Paths are relative to the logical workspace; `/` refers to its root. Search can use workspace-local ignore rules. Listing and search respect per-page/scan budgets and need not be globally sorted across pages.

## Implement a backend

Implement `WorkspaceResolver` and return a `ShellWorkspace` over your `Sandbox` or an `ObjectWorkspace` over your `ObjectStorage`. Rich capabilities are separate: e.g. streaming `open_read`, paged listing/search, conditional commits, or cancellable rich process execution. If not supported, return the typed refusal rather than emulating it with an unbounded read or unguarded write. Use explicit stable operation keys for effects with a defensible idempotency contract. See [tool registration](tools.md) for transactional extension composition and policy checks.
