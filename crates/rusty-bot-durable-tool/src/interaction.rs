//! Author-defined, retryable preparation before a tool may perform an effect.
use crate::ToolOutput;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{fmt, time::Duration};
use tokio_util::sync::CancellationToken;

pub const MAX_INTERACTION_BODY_BYTES: usize = 8 * 1024;
pub const MAX_INTERACTION_CHECKPOINT_BYTES: usize = 16 * 1024;
pub const MAX_PREPARED_ARGUMENT_BYTES: usize = 64 * 1024;
const MAX_WAIT_MS: u64 = 24 * 60 * 60 * 1_000;

/// The application chooses a renderer for `kind`. `display` is deliberately
/// provided by the tool author: put only data safe for the intended respondent
/// here. `reply_schema` describes one JSON value (not a chat message).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InteractionRequest {
    kind: String,
    display: Value,
    reply_schema: Value,
    timeout_ms: u64,
}

impl InteractionRequest {
    pub fn new(
        kind: impl Into<String>,
        display: Value,
        reply_schema: Value,
        timeout: Duration,
    ) -> Result<Self, PreparationError> {
        let request = Self {
            kind: kind.into(),
            display,
            reply_schema,
            timeout_ms: timeout
                .as_nanos()
                .div_ceil(1_000_000)
                .try_into()
                .map_err(|_| PreparationError)?,
        };
        request.validate()?;
        Ok(request)
    }
    pub fn kind(&self) -> &str {
        &self.kind
    }
    pub fn display(&self) -> &Value {
        &self.display
    }
    pub fn reply_schema(&self) -> &Value {
        &self.reply_schema
    }
    pub fn timeout_ms(&self) -> u64 {
        self.timeout_ms
    }
    /// Check the wire bounds. Hosts must also check the reply schema before opening.
    pub fn validate(&self) -> Result<(), PreparationError> {
        if self.kind.is_empty()
            || self.kind.len() > 64
            || !self
                .kind
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
            || !(1..=MAX_WAIT_MS).contains(&self.timeout_ms)
            || !(self.reply_schema.is_object() || self.reply_schema.is_boolean())
            || !bounded_json(&self.display, MAX_INTERACTION_BODY_BYTES)
            || !bounded_json(&self.reply_schema, MAX_INTERACTION_BODY_BYTES)
        {
            return Err(PreparationError);
        }
        Ok(())
    }
}

impl fmt::Debug for InteractionRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InteractionRequest")
            .field("kind", &self.kind)
            .field("timeout_ms", &self.timeout_ms)
            .finish_non_exhaustive()
    }
}

#[doc(hidden)]
pub fn bounded_json(value: &Value, max_bytes: usize) -> bool {
    // Bound depth before serialization (programmatically constructed Values
    // need not have gone through serde_json's parser depth guard).
    let mut todo = vec![(value, 0)];
    let mut budget = max_bytes;
    while let Some((value, depth)) = todo.pop() {
        if depth >= 64 || budget == 0 {
            return false;
        }
        budget -= 1;
        match value {
            Value::String(text) => {
                let Some(left) = budget.checked_sub(text.len()) else {
                    return false;
                };
                budget = left;
            }
            Value::Array(values) if values.len() <= budget => {
                todo.extend(values.iter().map(|value| (value, depth + 1)));
            }
            Value::Object(fields) if fields.len() <= budget => {
                for (key, value) in fields {
                    let Some(left) = budget.checked_sub(1 + key.len()) else {
                        return false;
                    };
                    budget = left;
                    todo.push((value, depth + 1));
                }
            }
            Value::Array(_) | Value::Object(_) => return false,
            _ => {}
        }
    }
    serde_json::to_vec(value).is_ok_and(|bytes| bytes.len() <= max_bytes)
}

/// No effecting workspace, credentials, or progress callback is provided here.
#[derive(Clone, Debug)]
pub struct PreparationContext {
    pub session_id: String,
    pub turn_id: u64,
    pub call_id: String,
    pub cancellation: CancellationToken,
}

pub enum Preparation<'a> {
    Start,
    Resume {
        checkpoint: &'a Value,
        reply: &'a Value,
    },
}

pub enum ToolPreparation {
    /// Persist the bounded checkpoint privately; expose only the request to UI.
    Wait {
        request: InteractionRequest,
        checkpoint: Value,
    },
    /// Finish a conversational tool call without ever admitting an effect.
    Complete { output: ToolOutput },
    /// Propose the exact arguments for execution. The host still checks policy.
    /// To approve an action, bind the displayed proposal to the checkpoint and
    /// return only that approved action; ask again if the action would change.
    Ready { arguments: Value },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PreparationError;

impl fmt::Display for PreparationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid or failed tool preparation")
    }
}
impl std::error::Error for PreparationError {}

/// Opt in by returning this interface from `Tool::interaction`. Preparation
/// may be rerun after a lost acknowledgement; never perform external effects
/// or rely on process-local state here. Effects belong in `Tool::execute`.
#[async_trait::async_trait]
pub trait InteractiveTool: Send + Sync {
    async fn prepare(
        &self,
        arguments: &Value,
        state: Preparation<'_>,
        context: &PreparationContext,
    ) -> Result<ToolPreparation, PreparationError>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validates_wire_bounds_even_for_deserialized_requests() {
        let request =
            |kind, timeout| InteractionRequest::new(kind, json!({}), json!(true), timeout);
        assert!(
            request("order.approval", Duration::from_nanos(1)).is_ok_and(|r| r.timeout_ms() == 1)
        );
        assert!(request("with spaces", Duration::from_secs(1)).is_err());
        assert!(request("valid", Duration::ZERO).is_err());
        assert!(request("valid", Duration::from_secs(86_401)).is_err());
        let wire = json!({"kind":"valid","display":"x".repeat(MAX_INTERACTION_BODY_BYTES),"reply_schema":true,"timeout_ms":100});
        let oversized: InteractionRequest = serde_json::from_value(wire).unwrap();
        assert!(oversized.validate().is_err());
    }

    #[test]
    fn bounds_serialized_bytes_and_programmatic_nesting() {
        assert!(!bounded_json(
            &json!("\n".repeat(4_096)),
            MAX_INTERACTION_BODY_BYTES
        ));
        let mut value = Value::Null;
        for _ in 0..64 {
            value = Value::Array(vec![value]);
        }
        assert!(!bounded_json(&value, MAX_INTERACTION_BODY_BYTES));
    }
}
