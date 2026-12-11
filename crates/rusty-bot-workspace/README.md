# Workspace abstractions

A `WorkspaceRef` is a non-secret durable identifier. The application injects a
`WorkspaceResolver` that reopens exactly that resource; lifecycle, persistence,
credentials, isolation and permissions belong to the backend. Resolution must
not provision a replacement. Dropping a handle never implies deletion.

`ShellWorkspace` exposes an injected scoped `Sandbox`; `ObjectWorkspace` exposes
an injected `ObjectStorage`. Object keys are opaque, not filesystem paths. The
traits do not assert security isolation or a universal filesystem.

Legacy object reads and complete listings refuse over-limit results. Adapters
can also implement separate metadata, paged-listing, streaming-read, and
conditional-commit capabilities. The defaults explicitly return `Unsupported`;
they never buffer a stream or perform an unguarded write as a fallback. Page
cursors are scoped to the backend resource and prefix, not snapshots. Adapters
must observe cancellation and distinguish known refusal from an uncertain commit.

No vendor clients are included here. See [bounded object processing](../rusty-bot-objects/README.md)
for the in-memory adapter and shared I/O, or [`rusty-bot-s3`](../rusty-bot-s3/README.md)
for an S3-compatible backend.
