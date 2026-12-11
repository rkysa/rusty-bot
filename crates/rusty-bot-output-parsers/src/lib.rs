//! Optional, local helpers for complete LLM output. No generation, repair, or retries.
//!
//! ```
//! use rusty_bot_output_parsers::{OutputParser, TypedJsonOutputParser};
//! use serde::Deserialize;
//!
//! #[derive(Debug, Deserialize, PartialEq)]
//! struct Answer { answer: u32 }
//! let parser = TypedJsonOutputParser::<Answer>::new();
//! assert_eq!(parser.parse(r#"{"answer":42}"#)?.answer, 42);
//! # Ok::<(), rusty_bot_output_parsers::ParseError>(())
//! ```
use rusty_bot_messages::{
    ContentBlock, ConversationMessage, FinishReason, HistoryEntry, MessageStatus,
};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::{marker::PhantomData, sync::Arc};

/// Default maximum UTF-8 output size: one MiB. Oversized output is never truncated.
pub const DEFAULT_MAX_INPUT_BYTES: usize = 1024 * 1024;
/// Maximum serialized schema size accepted by [`JsonOutputParser::with_schema`].
pub const MAX_SCHEMA_BYTES: usize = 64 * 1024;

/// Errors intentionally contain no response text, schema values, or deserializer messages.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ParseError {
    #[error("parser limits must be positive")]
    InvalidLimit,
    #[error("output exceeds the configured byte limit")]
    InputTooLarge,
    #[error("expected a completed assistant response")]
    InvalidResponse,
    #[error("response is incomplete or did not finish successfully")]
    IncompleteResponse,
    #[error("model refused the request")]
    Refusal,
    #[error("response contains unsupported non-text content")]
    UnsupportedContent,
    #[error("response contains no text block")]
    MissingText,
    #[error("output is not valid complete JSON")]
    InvalidJson,
    #[error("output does not match the JSON schema")]
    SchemaMismatch,
    #[error("output does not match the requested Rust type")]
    TypeMismatch,
    #[error("invalid or unsupported JSON schema")]
    InvalidSchema,
    #[error("JSON schema exceeds the size limit")]
    SchemaTooLarge,
}

pub type ParseResult<T> = Result<T, ParseError>;

/// Pure parsing contract. `parse` treats its string as final text supplied by the caller.
/// `parse_response` also checks persistence status, finish reason, role, and content.
/// Neither method changes the source or calls a model.
pub trait OutputParser {
    type Output;
    fn parse(&self, text: &str) -> ParseResult<Self::Output>;
    fn max_input_bytes(&self) -> usize;

    fn parse_response(&self, response: &HistoryEntry) -> ParseResult<Self::Output> {
        let text = response_text(response, self.max_input_bytes())?;
        self.parse(&text)
    }
}

/// Extract text exactly, without trimming or adding separators.
#[derive(Clone, Debug)]
pub struct TextOutputParser {
    max_input_bytes: usize,
}
impl Default for TextOutputParser {
    fn default() -> Self {
        Self {
            max_input_bytes: DEFAULT_MAX_INPUT_BYTES,
        }
    }
}
impl TextOutputParser {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn with_max_input_bytes(mut self, limit: usize) -> ParseResult<Self> {
        check_limit(limit)?;
        self.max_input_bytes = limit;
        Ok(self)
    }
}
impl OutputParser for TextOutputParser {
    type Output = String;
    fn max_input_bytes(&self) -> usize {
        self.max_input_bytes
    }
    fn parse(&self, text: &str) -> ParseResult<String> {
        check_size(text, self.max_input_bytes)?;
        Ok(text.to_owned())
    }
}

/// Exact JSON parsing: no Markdown extraction, coercion, or incomplete JSON repair.
/// JSON arrays and scalars are valid unless an optional schema restricts them.
#[derive(Clone, Default)]
pub struct JsonOutputParser {
    text: TextOutputParser,
    validator: Option<Arc<jsonschema::Validator>>,
}
// Do not expose schema contents through Debug.
impl std::fmt::Debug for JsonOutputParser {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JsonOutputParser")
            .field("max_input_bytes", &self.text.max_input_bytes)
            .field("has_schema", &self.validator.is_some())
            .finish()
    }
}
impl JsonOutputParser {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn with_max_input_bytes(mut self, limit: usize) -> ParseResult<Self> {
        self.text = self.text.with_max_input_bytes(limit)?;
        Ok(self)
    }
    /// Compile once, then reuse. External references cannot fetch network or local files,
    /// even if another dependency enables jsonschema's HTTP/file resolver features.
    pub fn with_schema(mut self, schema: &Value) -> ParseResult<Self> {
        // A capped writer avoids allocating an unbounded serialized schema just to size it.
        let mut writer = SchemaSize {
            bytes: 0,
            exceeded: false,
        };
        if serde_json::to_writer(&mut writer, schema).is_err() {
            return Err(if writer.exceeded {
                ParseError::SchemaTooLarge
            } else {
                ParseError::InvalidSchema
            });
        }
        let validator = jsonschema::options()
            .with_retriever(NoExternalSchemas)
            .build(schema)
            .map_err(|_| ParseError::InvalidSchema)?;
        self.validator = Some(Arc::new(validator));
        Ok(self)
    }
}
impl OutputParser for JsonOutputParser {
    type Output = Value;
    fn max_input_bytes(&self) -> usize {
        self.text.max_input_bytes
    }
    fn parse(&self, text: &str) -> ParseResult<Value> {
        check_size(text, self.max_input_bytes())?;
        let value: Value = serde_json::from_str(text).map_err(|_| ParseError::InvalidJson)?;
        if self.validator.as_ref().is_some_and(|v| !v.is_valid(&value)) {
            return Err(ParseError::SchemaMismatch);
        }
        Ok(value)
    }
}

/// JSON Schema validation (if configured) followed by Serde deserialization.
/// Serde alone does not enforce semantic constraints such as minimum/maximum values.
pub struct TypedJsonOutputParser<T> {
    json: JsonOutputParser,
    output: PhantomData<fn() -> T>,
}
impl<T> Default for TypedJsonOutputParser<T> {
    fn default() -> Self {
        Self {
            json: JsonOutputParser::new(),
            output: PhantomData,
        }
    }
}
impl<T> std::fmt::Debug for TypedJsonOutputParser<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TypedJsonOutputParser")
            .field("json", &self.json)
            .finish()
    }
}
impl<T> TypedJsonOutputParser<T> {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn with_schema(mut self, schema: &Value) -> ParseResult<Self> {
        self.json = self.json.with_schema(schema)?;
        Ok(self)
    }
    pub fn with_max_input_bytes(mut self, limit: usize) -> ParseResult<Self> {
        self.json = self.json.with_max_input_bytes(limit)?;
        Ok(self)
    }
}
impl<T: DeserializeOwned> OutputParser for TypedJsonOutputParser<T> {
    type Output = T;
    fn max_input_bytes(&self) -> usize {
        self.json.max_input_bytes()
    }
    fn parse(&self, text: &str) -> ParseResult<T> {
        // Validate syntax/schema separately, but deserialize T from the original bytes.
        // Going through Value would round integers outside i64/u64 and lose support
        // for otherwise valid Serde i128/u128 outputs.
        self.json.parse(text)?;
        serde_json::from_str(text).map_err(|_| ParseError::TypeMismatch)
    }
}

fn check_limit(limit: usize) -> ParseResult<()> {
    if limit == 0 {
        Err(ParseError::InvalidLimit)
    } else {
        Ok(())
    }
}
fn check_size(text: &str, limit: usize) -> ParseResult<()> {
    check_limit(limit)?;
    if text.len() > limit {
        Err(ParseError::InputTooLarge)
    } else {
        Ok(())
    }
}

fn response_text(response: &HistoryEntry, limit: usize) -> ParseResult<String> {
    check_limit(limit)?;
    if response.status != MessageStatus::Completed || response.failure.is_some() {
        return Err(ParseError::IncompleteResponse);
    }
    let ConversationMessage::Assistant { content } = &response.message else {
        return Err(ParseError::InvalidResponse);
    };
    match response
        .generation
        .as_ref()
        .and_then(|g| g.finish_reason.as_ref())
    {
        Some(FinishReason::Refusal) => return Err(ParseError::Refusal),
        Some(FinishReason::Stop) | None => {}
        Some(_) => return Err(ParseError::IncompleteResponse),
    }
    // Explicit inspection avoids silently dropping tool calls/media, or recursively
    // walking arbitrary nested wrappers. The canonical schema allows only one wrapper.
    let mut text = String::new();
    let mut found = false;
    for block in content {
        let inner = match block {
            ContentBlock::Annotated { block, .. } => block.as_ref(),
            _ => block,
        };
        match inner {
            ContentBlock::Text { text: part } => {
                if part.len() > limit.saturating_sub(text.len()) {
                    return Err(ParseError::InputTooLarge);
                }
                text.push_str(part);
                found = true;
            }
            ContentBlock::Reasoning { .. } | ContentBlock::Replay { .. } => {}
            ContentBlock::Refusal { .. } => return Err(ParseError::Refusal),
            _ => return Err(ParseError::UnsupportedContent),
        }
    }
    if !found {
        return Err(ParseError::MissingText);
    }
    response
        .validate()
        .map_err(|_| ParseError::InvalidResponse)?;
    Ok(text)
}

struct NoExternalSchemas;
impl jsonschema::Retrieve for NoExternalSchemas {
    fn retrieve(
        &self,
        _uri: &jsonschema::Uri<&str>,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        Err("external schemas are not supported".into())
    }
}
struct SchemaSize {
    bytes: usize,
    exceeded: bool,
}
impl std::io::Write for SchemaSize {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if buf.len() > MAX_SCHEMA_BYTES.saturating_sub(self.bytes) {
            self.exceeded = true;
            return Err(std::io::Error::other("schema size limit"));
        }
        self.bytes += buf.len();
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
