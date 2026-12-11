# Minimal coding snapshot

A small Linux environment for `rusty-bot-daytona` and the seven sandbox tools:
Python 3, Bash, Git, `rg`, and `fd`, based on Debian Trixie. Bookworm's
`fd` 8.6 lacks `--no-require-git`, which this adapter needs outside Git repos.
The build checks that exact flag. Debian names the last package `fd-find`;
the image supplies the `fd` executable alias expected by the adapter.

The base image is digest-pinned. Debian packages are resolved at build time,
so rebuilding later may select security updates. Reuse a created snapshot ID
when you need the same deployed environment. No project code or credentials
are copied into the image. The sandbox runs as the non-root `daytona` user.
Additional project runtimes (Rust, Node, etc.) are intentionally not included.

## Build a Daytona snapshot

Provisioning is a caller/deployment task, **not** part of the Rust resolver.
For example, using the official Python SDK (tested with `daytona==0.198.0`):

```python
import os
from daytona import Daytona, DaytonaConfig, Image, CreateSnapshotParams

daytona = Daytona(DaytonaConfig(
    api_key=os.environ["DAYTONA_API_KEY"],
    api_url="https://app.daytona.io/api",
))
snapshot = daytona.snapshot.create(
    CreateSnapshotParams(
        name="rusty-bot-coding-v1",  # choose a fresh name for changed images
        image=Image.from_dockerfile("crates/rusty-bot-daytona/images/coding/Dockerfile"),
        entrypoint=["sleep", "infinity"],
    ),
    timeout=600,
    on_logs=print,
)
print(snapshot.id, snapshot.name)
```

Create a sandbox from the snapshot through Daytona's SDK or dashboard, then
pass its existing ID to `DaytonaClient::connect` / `DaytonaResolver`.
Snapshot creation and retained snapshots may incur Daytona charges. Delete
throwaway sandboxes after validation; retain the snapshot only while useful.

## Verified snapshot

Created in the configured Daytona account and retained for reuse:

- Name: `rusty-bot-coding-v1-20261123-052916`
- ID: `9a693676-f459-4d8b-98ef-1b1727d6d67c`
- Python 3.12.16, ripgrep 14.1.1, fd 10.2.0, Git 2.47.3, Bash 5.2.37.

The Rust adapter smoke test passed against a sandbox created from this snapshot.
That disposable sandbox was deleted afterward. Snapshot availability is
account-specific and can change if it is deleted or deactivated.

## Verify a disposable sandbox

The existing Rust smoke example checks dependency versions first, then file
operations, `fd` / `rg` search, live shell output, and keyed write/command replay:

```sh
# Supply DAYTONA_API_KEY through your own environment, not a source constant.
cargo run -p rusty-bot-daytona --example live_smoke -- <disposable-sandbox-id>
```

This example writes files and runs commands in that sandbox. It does not
provision or delete it. No Temporal server or model provider is involved.
