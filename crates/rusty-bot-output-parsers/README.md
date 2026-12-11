# rusty-bot-output-parsers

Optional helpers for turning completed LLM output into text, JSON, or a Rust type.
They depend on `rusty-bot-messages`, not providers, Temporal, Tokio, or networking.
Nothing runs unless you explicitly call a parser.

This crate is currently available in the workspace; it has not been published.

## Parse text or JSON

```rust
use rusty_bot_output_parsers::{JsonOutputParser, OutputParser, TextOutputParser};

let text = TextOutputParser::new().parse("Hello")?;
let json = JsonOutputParser::new().parse(r#"{"answer":42}"#)?;
# Ok::<(), rusty_bot_output_parsers::ParseError>(())
```

The string API assumes the caller supplied final text. It cannot know whether a
network request finished. A complete-looking JSON object alone does not prove a
model finished successfully.

## Parse a completed response

```rust
use rusty_bot_messages::{ConversationMessage, HistoryEntry};
use rusty_bot_output_parsers::{OutputParser, TypedJsonOutputParser};
use serde::Deserialize;

#[derive(Deserialize)]
struct Answer { answer: u32 }

let response = HistoryEntry::completed(
    "answer-1",
    ConversationMessage::assistant(r#"{"answer":42}"#),
);
let value = TypedJsonOutputParser::<Answer>::new().parse_response(&response)?;
assert_eq!(value.answer, 42);
// `response` is borrowed and remains unchanged, including usage/replay metadata.
# Ok::<(), rusty_bot_output_parsers::ParseError>(())
```

`parse_response` requires a completed assistant entry with no failure. When a
finish reason is recorded, only `Stop` succeeds; refusal has its own error, and
length limits, tool calls, errors, aborts, and unknown reasons are not final
answers. Missing finish metadata is accepted for manually created/stored entries:
the caller is responsible for their declared completion status.

Text blocks are concatenated exactly, including annotated text. Reasoning and
opaque replay state are ignored for this **display/parse projection only**;
they are not deleted or changed in the original message. Refusals return an error.
Tool calls, media, extensions, and pre-parsed `Json` blocks are not silently
discarded or converted. A message without any text block returns `MissingText`.

You can display provider stream events normally, then parse the authoritative
completed response. There is no partial/incremental JSON parser.

## Optional schema validation

```rust
use rusty_bot_output_parsers::{JsonOutputParser, OutputParser};
use serde_json::json;

let parser = JsonOutputParser::new().with_schema(&json!({
    "type": "object",
    "properties": { "rating": { "type": "integer", "minimum": 1, "maximum": 5 } },
    "required": ["rating"],
    "additionalProperties": false
}))?;
let value = parser.parse(r#"{"rating":5}"#)?;
# Ok::<(), rusty_bot_output_parsers::ParseError>(())
```

`TypedJsonOutputParser<T>` supports the same `with_schema` method: JSON syntax,
then optional schema validation, then Serde deserialization. Serde alone does not
enforce constraints such as numeric ranges. Normal Serde behavior applies (for
example, use `#[serde(deny_unknown_fields)]` if extra fields should be rejected).
Schema compilation happens once when configured; external references cannot read
files or fetch URLs, including when Cargo features are unified by another crate.
Local `$defs` references are supported.

## Strict and bounded

- No Markdown stripping, bracket repair, value coercion, model calls, or retries.
- Malformed JSON, schema mismatch, and Rust type mismatch are distinct errors.
- JSON includes arrays and scalar values unless a schema restricts them. Standard
  `serde_json::Value` semantics apply, including last-value-wins duplicate keys.
- Maximum input defaults to **1 MiB of UTF-8 bytes**, configurable with
  `with_max_input_bytes`. Input is rejected rather than truncated. For messages,
  this bounds the concatenated answer text, not the already allocated metadata.
- Schemas are limited to **64 KiB serialized**. Bounds are not a CPU deadline;
  schema complexity and Serde/custom validation work still belong to the caller.
- Errors and parser Debug output omit source text, schema values, and underlying
  deserializer messages. Keep the original response yourself if diagnostics need it.

The parser does not configure provider-native structured output or change prompts.
Use either feature independently, or combine them. Existing provider helpers such
as `generate_structured<T>()` are unchanged.
