# S3-compatible object workspace backend

`S3Objects` implements the rich `ObjectStorage` contract using the AWS SDK.
Point it at an existing general-purpose bucket and supply your own credential
provider. It does not load a default credential chain, create buckets, or change
bucket policy. MinIO was tested locally; other endpoints must support streaming
GET, ListObjectsV2, and conditional PUT.

```rust
use rusty_bot_s3::{ProvideCredentials, S3Config, S3Objects};
use rusty_bot_workspace::{ObjectWorkspace, WorkspaceRef};
use std::{sync::Arc, time::Duration};

fn workspace(credentials: impl ProvideCredentials + 'static)
    -> Result<ObjectWorkspace, Box<dyn std::error::Error>>
{
    let backend = S3Objects::new(S3Config {
        bucket: "existing-bucket".into(),
        prefix: "projects/cedar".into(),
        region: "us-east-1".into(),
        endpoint: None, // Or a custom HTTPS origin, or loopback HTTP for development.
        timeout: Duration::from_secs(10),
    }, credentials)?;
    Ok(ObjectWorkspace::new(
        WorkspaceRef::new("s3", "cedar")?, Arc::new(backend),
    )?)
}
```

Inject this workspace via a resolver and register the
[six object tools](../rusty-bot-object-tools/README.md). The configured prefix is
prepended to requests, not exposed in returned keys. Use IAM or equivalent
server policy to restrict the bucket and prefix; adapter scoping is not a
substitute for permissions. `list_page` uses service cursors, not a snapshot.

Reads stream up to 64 MiB in chunks of at most 64 KiB. A conditional commit
validates and stages one bounded body before a single PUT (`If-None-Match: *`
or `If-Match: <ETag>`). The ETag is an opaque validator, not a version-history
identifier. A lost acknowledgement is uncertain and is not retried. The
agent-facing tools also have their own search and mutation limits.

## Local integration check

Supply a MinIO server binary and a Temporal CLI binary. The test starts and
removes both disposable loopback services, writes only to its own bucket, and
uses a scripted provider and in-memory session storage.

```sh
RUSTY_BOT_TEST_MINIO_BIN=/path/to/minio \
RUSTY_BOT_TEST_TEMPORAL_BIN=/path/to/temporal \
cargo test -p rusty-bot-s3 local_minio_and_temporal_six_tool_round_trip -- --ignored
```

To test registered `eval` functions as well, [build the Wasm guest](../rusty-bot-object-eval/README.md#build-and-load-the-guest).
This check chains two helpers through scratch, publishes to MinIO, reads back
the exact binary output, and verifies that a large eval result survives intact
in session history while the model gets a preview.

```sh
RUSTY_BOT_TEST_MINIO_BIN=/path/to/minio \
RUSTY_BOT_TEST_TEMPORAL_BIN=/path/to/temporal \
OBJECT_EVAL_GUEST=/path/to/rusty_bot_object_eval_guest.wasm \
cargo test -p rusty-bot-s3 --locked --offline local_minio_and_temporal_registered_eval_round_trip \
  -- --ignored --nocapture
```
