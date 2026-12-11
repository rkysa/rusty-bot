# rusty-bot-daytona

Reconnects to an **existing, running** Daytona sandbox; it does not manage lifecycle. Stopped or expired sandboxes are rejected during workspace validation. The caller injects API key, control-plane URL, and exact trusted toolbox origins. Only HTTPS is permitted (HTTP only on literal loopback for offline fixtures). Redirects and proxy use are disabled. The returned sandbox ID and toolbox origin are verified before credentials are sent to the toolbox. No provider-host subprocesses are used.

```no_run
use rusty_bot_daytona::{DaytonaClient, DaytonaConfig, DaytonaResolver};
use rusty_bot_workspace::WorkspaceRef;
use std::{path::PathBuf, time::Duration};
# fn example() -> Result<(), Box<dyn std::error::Error>> {
let client = DaytonaClient::new(DaytonaConfig {
    api_key: "injected-by-caller".into(),
    control_plane: "https://api.daytona.com".parse()?,
    trusted_toolbox_origins: vec!["https://your-verified-toolbox.example/".parse()?],
    root: PathBuf::from("/home/daytona"),
    ledger_root: PathBuf::from("/private/daytona-ledger"),
    timeout: Duration::from_secs(30),
})?;
let resolver = DaytonaResolver::new(client, WorkspaceRef::new("daytona", "existing-id")?)?;
# let _ = resolver;
# Ok(()) }
```

Daytona v2 access uses `rusty-daytona` 0.1.1 for discovery and scoped filesystem/execution grants. Listing is the exception: the SDK returns `nextCursor` but cannot send one, so the adapter issues `GET /files` on the same verified filesystem endpoint, with the same scoped grant and no redirects, retries or proxy. Cursors are query parameters, never URLs. Configure the actual toolbox origin independently; the example is a placeholder. The timeout must be between 1 ms and 300 s.

Helpers run as detached SDK processes. The adapter polls cursor-based log pages and forwards new output to callbacks. It requires both complete logs and terminal status before best-effort process deletion. Cancelled, lost, oversized, or malformed output may leave a remote process behind. The aggregate decoded log limit is 32 MiB; large output may hit it even when the retained result is small.

`root` bases relative paths; it is **not a security boundary**. Absolute paths and symlinks can reach elsewhere in the sandbox. Parent traversal is refused. File downloads stream up to 64 MiB. Listing accepts a flat file array or an `items`/`nextCursor` page (4 MiB metadata per response). `ls` returns an opaque, query-bound continuation across server pages, including empty filtered pages. Basic `list` follows server pages or explicitly fails if the caller's bound cannot hold the complete listing. Results are sorted within each server page; a changing directory is not a snapshot. Recursive mkdir has uncertain outcomes on failures.

## Remote helpers and guarantees

Rich writes and rich execution require Python 3 in the sandbox and a private, persistent, absolute `ledger_root`. The ledger is scoped to that directory and sandbox filesystem lifetime: keys are SHA-256 names; claims are created exclusively and bind a SHA-256 fingerprint of the operation. Completion is fsynced and atomically renamed. A repeated completed request replays its result without executing the target again; a pending claim, different operation under the same key, transport error, lost logs, cancellation after dispatch, or unverified terminal outcome returns `Unknown` rather than re-executing. Claims and results do not expire automatically. The ledger assumes the filesystem honors exclusive creation, fsync and rename, and must not be modified or deleted by untrusted sandbox processes. Ledger loss, sandbox replacement, privileged tampering, or filesystem corruption voids deduplication. Basic unkeyed write and execute use a fresh UUID for each invocation and provide no cross-invocation deduplication. Keyed writes are limited to 20 MiB. Before each sensitive upload the provider requests ledger creation via the folder API with mode `0700`, then runs a Python bootstrap as the helper identity to reject a final symlink, non-directory, or owner mismatch and enforce `0700` on the opened directory. Failure is reported without uploading the payload. The ledger's parent path and sandbox processes must be trusted not to replace or redirect it between verification and use; this is not hostile-code isolation. The SDK uploads a bounded manifest and, for writes, a separate raw data file. Each upload is limited to 20 MiB. The helper removes staging files when consumed; failed uploads or dispatch may leave orphan files. Helper command arguments are capped at 120 KiB.

Execution supports shell and argv, cwd, environment, per-operation timeout, buffered or callback output, and a bounded combined tail in adapter-observed order. Basic `Sandbox::execute` returns raw stdout and stderr in separate `ShellOutput` vectors. Rich `Sandbox::exec` instead returns the combined tail in `ShellExecResult.stdout` with an empty `stderr`, as required by the rich workspace contract; streaming callbacks retain channel identity. Missing keys receive fresh UUIDs. The helper multiplexes stdout and stderr through one ordered log stream while callbacks preserve channel identity; the remote spill contains the same combined order and is retained on truncation. This ordering is the helper's pipe-read order, not a claim about simultaneous writes. Callback runs during polling, but cached-result replay has no original callback frames. Output strings use UTF-8 lossy decoding; callback bytes and spill are raw. `full_output` is not populated. Truncated results include Pi-compatible line/byte statistics and a raw full-output spill; byte counts in metadata describe lossy-decoded UTF-8, while `total_bytes` counts raw bytes. The client-wide timeout bounds asynchronous network work, polling and result fetch. Callbacks must be fast, nonblocking and nonpanicking: synchronous callback code cannot be preempted by an async deadline. Dropping or cancelling an operation does not guarantee remote helper termination. The command timeout kills the process group and limits post-kill drain to one second. If pipes remain open the result is uncertain, not complete. Timeout or cancellation after dispatch returns `Unknown`: signal delivery does not prove all descendants stopped. Callback panic, lost logs, remote helper failures and HTTP uncertainties likewise return `Unknown`. A command can itself mutate/delete the ledger; this is not a hostile-code isolation guarantee.

Search: List uses the files API. Find and grep require Python 3 plus respectively `fd` and `rg` on the **sandbox's** PATH; missing tools return `NotSupported`, with no installation or fallback. The helper uses the local adapters' hidden/ignore, glob, case, literal/regex, context and path-rendering flags. Grep uses rg's Rust regex dialect, emits `path:line: text` matches and `path-line- text` context rows, and clips text at 500 UTF-16 units. Find returns sorted, deduplicated relative paths. Results are paged under the local 50,000-row/50 KiB maxima, including partial UTF-8-safe rows when needed; `matched` counts matches, not context rows. Cursors bind the complete query and pagination rescans, so concurrent changes can produce duplicates or omissions. fd records over 1 MiB, output keys over 4096 bytes, oversized rg metadata records, and non-UTF-8 output are explicitly refused. Invalid patterns return `Invalid` when identified; other command failures are sanitized. Helper pipes and retained results are bounded, but tool execution time and remote termination have the process cancellation/timeout limitations described above; cancellation does not guarantee stopping a remote helper or its descendants.

The adapter supports the seven sandbox tools' default operations, with the explicit search and output limitations above; it does not reproduce every backend option. There is no implicit provisioning or lifecycle management.

## Coding snapshot

Use [`images/coding/Dockerfile`](images/coding/Dockerfile) for a minimal,
non-root environment with Python, Bash, Git, ripgrep and a recent fd.
[`images/coding/README.md`](images/coding/README.md) shows caller-owned snapshot
creation. The Rust SDK still only reconnects to an existing sandbox.

## Live smoke test

The SDK-backed adapter is covered by local fixtures. To check your v2 deployment against an **existing disposable sandbox**, supply its ID and set `DAYTONA_API_KEY` and `DAYTONA_TOOLBOX_ORIGIN` in the command's environment. `DAYTONA_API_URL` defaults to `https://api.daytona.com`:

```sh
cargo run -p rusty-bot-daytona --example live_smoke -- <sandbox-id>
```

The example creates test files and ledger records inside that sandbox and does **not** delete it. Set `DAYTONA_WORKSPACE_ROOT` if the writable base is not `/home/daytona`. Pass `--core-only` after the sandbox ID to test transfers, listing, and execution without the coding image's `rg` and `fd` dependencies. The caller owns sandbox provisioning and deletion. Never run this smoke test in a production workspace.
