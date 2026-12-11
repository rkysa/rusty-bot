# Work with messages and output parsers

`rusty-bot-messages` is a Serde-based data and validation library. It does not require a runtime, storage, or network. Use it with the standalone providers, a custom adapter, or a conversation store.

## Model messages and streams

```rust
use rusty_bot_messages::{ChatHistory, ConversationMessage, HistoryEntry};

let history = ChatHistory {
    schema_version: 1,
    entries: vec![
        HistoryEntry::completed("system:1", ConversationMessage::system("Be concise.")),
        HistoryEntry::completed("user:1", ConversationMessage::user("What changed?")),
    ],
};
history.validate_complete()?;
# Ok::<(), rusty_bot_messages::HistoryError>(())
```

| Type | What it represents |
|---|---|
| `ChatHistory`, `HistoryEntry` | Versioned canonical history, stable entry IDs, lifecycle status, and metadata. |
| `ConversationMessage`, `ContentBlock` | Ordered content in system, developer, user, assistant, and tool messages. Blocks include text, media, JSON, reasoning, tool calls, invalid calls, refusals, annotations, extensions, and replay. |
| `MediaSource` | Inline data, URL, or app reference. This crate does not fetch or decode it. |
| `GenerationMetadata`, `TokenUsage`, `FinishReason` | Facts returned by a model, distinct from `MessageStatus`. |
| `ReplayState` | Opaque provider/model/format-bound continuation data. Redacted debug output does not protect serialized history. |
| `MessageStreamEvent`, `MessageAccumulator` | Ordered provisional updates and one authoritative terminal snapshot. |

Not all providers accept every representable block. Check the [adapter](providers.md#stream-and-replay-history) before sending. `validate_complete` checks structure, completed entries, unique IDs, and resolved tool-call relationships; it is not provider-specific schema validation. Legacy assistant `tool_calls` deserialize into ordered blocks; new serialization uses the canonical representation. Use `ChatHistory::for_session_import()` when handing an exported transcript to storage code that reserves its own ID prefix.

Use provisional updates for a live display only. A final `Completed` snapshot replaces the draft; previews do not have to be byte-identical to it. With a native provider, discard the draft when the stream returns an error. Never dispatch an incomplete tool argument fragment. Persist authoritative final entries and protect serialized metadata as carefully as the conversation itself.

## Render reusable prompts

`PromptTemplate` substitutes named `{identifier}` strings. Double braces (`{{` and `}}`) produce literal braces. Extra or missing variables return errors. `partial` returns a new template with defaults; explicit render values override them. Strings are inserted as-is, without expression evaluation, escaping, recursive rendering, or I/O. Keep user content in a user role instead of letting it change a trusted system template.

```rust
use rusty_bot_messages::{PromptTemplate, PromptVariables};

let template = PromptTemplate::new("Summarize {topic} in {format}.")?;
let defaults: PromptVariables = [("format".into(), "one sentence".into())].into();
let values: PromptVariables = [("topic".into(), "the report".into())].into();
assert_eq!(template.partial(defaults)?.render(&values)?,
           "Summarize the report in one sentence.");
# Ok::<(), rusty_bot_messages::PromptError>(())
```

`ChatPromptTemplate` combines ordered `PromptMessage::Text { role, template }` and `PromptMessage::Literal { message }`. Literal messages (including multimodal blocks) are preserved verbatim. It returns `ConversationMessage`s for the app to attach to history. These templates do not register [engine project instructions](context.md#add-project-instructions).

## Parse a completed answer

Use the optional `rusty-bot-output-parsers` crate to parse completed responses without network or runtime dependencies. The string API assumes final text; `parse_response` checks a completed, nonfailed assistant entry and requires `Stop` when a finish reason exists. It refuses tool calls, media, refusals, non-text answers and incomplete finishes. Parse projection concatenates text and ignores reasoning and replay without editing the entry. It does not strip Markdown or ask a model to repair JSON.

```rust
use rusty_bot_messages::{ConversationMessage, HistoryEntry};
use rusty_bot_output_parsers::{OutputParser, TypedJsonOutputParser};
use serde::Deserialize;

#[derive(Deserialize)]
struct Answer { answer: u32 }
let response = HistoryEntry::completed("answer:1", ConversationMessage::assistant(r#"{"answer":42}"#));
let parsed = TypedJsonOutputParser::<Answer>::new().parse_response(&response)?;
assert_eq!(parsed.answer, 42);
# Ok::<(), rusty_bot_output_parsers::ParseError>(())
```

Choose `TextOutputParser`, `JsonOutputParser`, or `TypedJsonOutputParser<T>`. JSON parsers accept an optional `with_schema(&schema)` compiled once, with internal references but no external retrieval. Invalid syntax, schema mismatch, and Rust type mismatch are distinct sanitized failures. Inputs default to a 1 MiB text cap, configurable via `with_max_input_bytes`; schema JSON is capped at 64 KiB. There is no partial parser or retry. This does not change the provider's [native format](providers.md#model-and-tool-controls) or the [engine's turn protocol](turns.md#request-a-typed-answer).
