# Bounded object processing

Use `Objects` with a caller-scoped `ObjectStorage` to page through metadata,
stream object bytes, or conditionally commit an object. This library does not
need an agent or a Temporal worker. Keys are exact strings, not paths. Backends
own authentication, access control, and storage lifecycle.

`ArtifactIo` adds job-local scratch. A function can accept either a stored
object or another function's finished scratch as an `InputRef`. For example:

```rust
use futures::StreamExt;
use rusty_bot_objects::{ArtifactIo, ArtifactRef, InputRef, IoBudget, ObjectResult};

async fn uppercase_ascii(io: &ArtifactIo, input: &InputRef, budget: &IoBudget)
    -> ObjectResult<ArtifactRef>
{
    let mut reader = io.open(input, 1024 * 1024, budget).await?.chunks;
    let mut writer = io.create_scratch(budget.clone())?;
    while let Some(chunk) = reader.next().await {
        writer.write_chunk(&chunk?.to_ascii_uppercase())?;
    }
    writer.finish()
}
```

Pass `InputRef::Scratch { artifact }` to the next function in the same job.
Finishing scratch does not write to object storage. Call `ArtifactIo::publish`
explicitly with `Create` or `Replace { version }`. A failed condition leaves
the object unchanged; an uncertain commit is not proof that it failed.

`find_page` filters metadata without opening objects. `search_text` uses the
same filters and streams plain UTF-8 lines with bounded parallel reads and a
shared deadline. Check `complete` and `stops` before treating no matches as
absence. Listing and search are not snapshots; no index or document extraction
is included.

`MemoryObjects` implements the rich capabilities for local development. Its
quotas cover current entries and staged writes; open readers can retain old
revisions. Data is process-local. For an existing S3-compatible bucket, see
[`rusty-bot-s3`](../rusty-bot-s3/README.md). Custom backends can implement the
rich [`ObjectStorage`](../rusty-bot-workspace/README.md) methods.
