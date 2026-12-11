# Object and artifact I/O

`rusty-bot-objects` supplies bounded Rust helpers over a caller-scoped `ObjectStorage`. An application can use them without an agent, a shell, or Temporal. The lower-level object keys are **exact strings**, not OS paths. The file-like workspace view is an adapter above this interface.

## Page and stream

- Use `Objects` to read metadata, walk pages, open bounded streams, and make conditional commits. Preserve service cursors unchanged within their resource and prefix. Listing is not a snapshot.
- `find_page` filters metadata without opening object bodies. `search_text` streams UTF-8 lines with bounded parallel reads and a shared deadline. Check `complete` and `stops` before interpreting no matches as absence. This is not a search index or a format converter.
- `IoBudget` bounds work and carries cancellation. `MemoryObjects` is useful for bounded tests; it is process-local and current/staged quotas do not prevent open readers from retaining old data. `S3Objects` supports bounded streaming reads (up to 64 MiB) from an existing scoped bucket.

## Pass a reference between processing steps

`ArtifactIo` adds per-job scratch. A processing function can accept a stored object or a finished scratch artifact as an `InputRef`:

```rust,no_run
use futures::StreamExt;
use rusty_bot_objects::{ArtifactIo, ArtifactRef, InputRef, IoBudget, ObjectResult};

async fn uppercase_ascii(io: &ArtifactIo, input: &InputRef, budget: &IoBudget)
    -> ObjectResult<ArtifactRef>
{
    let mut chunks = io.open(input, 1024 * 1024, budget).await?.chunks;
    let mut writer = io.create_scratch(budget.clone())?;
    while let Some(chunk) = chunks.next().await {
        writer.write_chunk(&chunk?.to_ascii_uppercase())?;
    }
    writer.finish()
}
```

Supply `InputRef::Scratch { artifact }` to the next step. Finishing scratch does not write to the object store. Keep bulk bytes in the processing path, not in model messages or workflow arguments. Return a small summary or explicit file reference to the model when needed. JavaScript can do this through [eval scratch](eval.md) or a [skill module](skills.md#run-the-same-module-three-ways).

## Publish deliberately

Use `ArtifactIo::publish` with `Create` for an absent key or `Replace { version }` when you know the expected revision. An S3-compatible backend uses a conditional PUT with `If-None-Match` or `If-Match`. The returned ETag is an opaque conditional validator, not an object-history ID. A known conflict is not overwritten. A lost commit response is **uncertain**, not proof that the object stayed unchanged. Inspect backend state before deciding what to do next.

The application provides credentials, resource scoping and retention. An adapter without rich conditional commit support must refuse publication rather than falling back to an unconditional write.
