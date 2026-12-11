# Turns, streaming, and typed answers

## Send a request safely

```rust,ignore
let result = session.send_request("question-42".into(), "Summarize the report.".into()).await?;
```

Generate a request ID when a user submits work, and save it on the client before sending. If the connection drops, resend **the same ID and identical input**. The same accepted request is deduplicated; a different input for that ID is rejected. `send_message` generates a new ID every time. Turns run serially within a session, even if some of their tools run in parallel.

A turn returns `Completed`, `Rejected`, `ModelFailed`, or `Stopped`. With bounded admission it can also return `AdmissionRejected`, such as `QueueFull` or `NeverStarted`. Handle an SDK/transport error separately: it may not tell you whether the turn was accepted. Read `history()` for the rich, authoritative response; a failed turn does not become successful context for the next model call.

### Check the same request after disconnect

Use `session.request_status(id)` or `RequestReader::request_status(session_id, id)`. This reads storage without starting or resuming a workflow. `Waiting` means staged, `NeverStarted` is terminal, and `Active` means admitted but not yet settled. `Settled` includes the saved outcome and any started tools without a receipt. Reconcile those effects externally before repeating the work. `Unknown` means no committed record was found, not proof of rejection; a read error means the status is unavailable. Use [settlement diagnostics](operations.md#recovery-and-uncertain-effects) to distinguish waiting for storage from ordinary work.

## Send text and images

Enable `engine.with_multimodal_input()` before creating the session; use the same mode when resuming. Preserve the block order when retrying a request:

```rust,ignore
use rusty_bot_engine_temporal::{ContentBlock, MediaSource, UserContent};

let input = UserContent::new(vec![
    ContentBlock::text("Describe this image."),
    ContentBlock::Image {
        source: MediaSource::Inline {
            mime_type: "image/png".into(),
            base64: png_base64,
        },
    },
])?;
let result = session.send_content_request("photo-1".into(), input).await?;
```

PNG, JPEG, WebP and GIF are permitted input types; the adapter/model can be stricter. Input can also use an HTTPS URL of up to 4 KiB, if that backend accepts it. The SDK does not fetch URLs itself. Do not send workspace paths as media. `send_content` generates the ID; `send_content_request_with_options` accepts a deadline. When using [context budgeting](context.md#choose-a-context-policy), configure explicit media allowances if the estimator omits the images.

Images returned by tools follow a separate [provider policy](providers.md#images-in-tool-results). A file tool does not confer vision capability on the model.

## Request a typed answer

Configure a provider with `OutputFormat::JsonObject` or `OutputFormat::JsonSchema` and create the session with `AgentRuntime`. Give the Rust type fields matching the requested shape. For example:

```rust,ignore
use rusty_bot_engine_temporal::TypedTurnResult;
use serde::Deserialize;

#[derive(Deserialize)]
struct Summary { title: String, highlights: Vec<String> }

if let TypedTurnResult::Completed(answer) = session.send_typed_request::<Summary>(
    "summary-1".into(), "Return title and highlights for the report.".into(),
).await? {
    println!("{}: {} points", answer.value.title, answer.value.highlights.len());
    // answer.entry is the stored, authoritative assistant entry.
}
```

Check the other typed outcomes in production. Refused, incomplete, or schema-invalid final output is not a successful typed answer. Rust deserialization can also fail locally even though the provider output passed its schema. Changing the Rust type and rereading the same request does not trigger a new generation. Schema configuration is checked by the [selected adapter](providers.md#model-and-tool-controls); opt-in [JSON repair](reliability.md#limits-and-bounded-repair) is bounded.

## Cancel or set a deadline

Use `send_request_with_options` (or its content variant) with `TurnOptions { timeout: Some(Duration::from_secs(30)) }`. The clock starts at workflow admission, not while queued, and the maximum is 24 hours. A worker can process the recorded timer when it returns. With an active turn, a concurrent caller can call `session.cancel_turn("question-42")`. It does not cancel a queued or future request. Once settling starts, its result cannot be changed. Older executions can report `Unsupported`; close and reopen with compatible turn controls.

A stopped turn preserves committed receipts and saved drafts. It can identify an uncertain tool; use `uncertain_tools(request_id)` on a settled reference-runtime request for the set of started calls without a receipt. **Stop does not mean rollback or guarantee remote termination.** Reconcile before creating another request for affected work. The session does not admit the next turn until settlement finishes. With [bounded admission](operations.md#configure-bounded-sessions), an acknowledged receipt can still be saving after a stop or deadline. Closing is graceful and dropping a client call does not cancel it.

## Reconnect to progress

1. Read `snapshot_with_cursor()` for the text view or `history_with_cursor()` for the rich view. Start from the cursor returned with **that** view.
2. Poll `session.events(Some(&cursor), 32)` concurrently with the turn. Apply events in order and persist the returned cursor after applying the page. If interrupted mid-page, resume after the last event applied. If `has_more`, fetch the next page immediately.
3. On `SessionEvents::ResyncRequired`, replace the view and cursor with a fresh same-read pair.

This is a storage-backed display feed, not the provider's raw token stream or a permanent audit log. Pages allow 1–64 events; the session keeps its most recent 256. `ModelStepStarted` clears the preview and `AssistantPreview` replaces it with cumulative text, not a delta. Text previews are capped at 2 KiB. With `AgentRuntime`, the snapshot also includes running tools and their latest throttled previews. Tool arguments, media and reasoning are not included in event bodies. Use `history()` for exact content and [observers](reliability.md#runtime-hooks) for read-side integrations.

[Interactive tools](interactions.md) use the same journal. Fetch pending cards by ID from the baseline and after an `InteractionOpened` event; submit answers separately from chat.

## Large inputs and results

Without `AgentRuntime`, a direct multimodal update must fit Temporal's default 2 MiB payload limit minus 4 KiB for the envelope. With it, use `UserContent::for_storage(blocks)` for a larger rich input. The client stages inputs, then sends a reference; the worker stores plans and detailed results in session storage rather than copying every body into Temporal history. This does not remove model limits, storage costs, application upload quotas, or per-run event limits. Apply cleanup quotas to staged requests that may never be admitted.

Use [object and artifact I/O](objects.md) for bulk data the model does not need to see. Protect saved transcripts, signed media URLs, drafts, and exports as sensitive data.
