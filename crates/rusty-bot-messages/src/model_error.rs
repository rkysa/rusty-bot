//! Wire-compatible model failures shared by transports and durable storage.
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelErrorKind {
    Auth,
    RateLimited,
    Billing,
    QuotaExceeded,
    ModelNotFound,
    Permission,
    InvalidRequest,
    ContextOverflow,
    Server,
    Network,
    Cancelled,
    Protocol,
    Unsupported,
}

/// Machine-readable cause independent of the (sanitized) human-readable message.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelErrorCause {
    InterruptedStream,
    ConnectTimeout,
    FirstEventTimeout,
    IdleTimeout,
    Deadline,
    InvalidArguments,
    InvalidOutput,
    Incomplete,
    PolicyUnavailable,
    BudgetExceeded,
    UncertainEffect,
    MissingAcknowledgment,
    IncompatibleFallback,
}

/// Bounded references and accounting, not a transcript or a copy of tool input.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailureContext {
    pub phase: FailurePhase,
    pub turn_id: u64,
    /// Index of the logical plan in canonical turn history.
    pub plan: usize,
    pub target: Option<String>,
    /// Native physical send number, when the adapter can observe it.
    pub wire_attempt: Option<u32>,
    /// Absolute tool-result slot in this turn; absent when no single slot is known.
    pub slot: Option<usize>,
    pub effect: EffectCertainty,
    pub recovery: RecoveryDisposition,
    pub remaining_steps: Option<u32>,
    pub remaining_wire_attempts: Option<u32>,
    pub remaining_tokens: Option<u64>,
    pub remaining_continuations: Option<u32>,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailurePhase {
    #[default]
    Model,
    Projection,
    Compaction,
    Validation,
    ToolGate,
    ToolExecution,
    Completion,
}
/// Describes recorded tool dispatches on the turn, not whether a remote write succeeded.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectCertainty {
    #[default]
    NoKnownDispatch,
    Acknowledged,
    Unknown,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryDisposition {
    #[default]
    Stopped,
    Exhausted,
    Reconcile,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelError {
    pub kind: ModelErrorKind,
    pub message: String,
    pub retryable: bool,
    pub status: Option<u16>,
    pub provider_request_id: Option<String>,
    #[serde(default)]
    pub provider_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<ModelErrorCause>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wire_attempt: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<Box<FailureContext>>,
}

impl ModelError {
    pub fn new(kind: ModelErrorKind, message: impl Into<String>, retryable: bool) -> Self {
        Self {
            kind,
            message: message.into(),
            retryable,
            status: None,
            provider_request_id: None,
            provider_code: None,
            cause: None,
            retry_after_ms: None,
            wire_attempt: None,
            context: None,
        }
    }
    pub fn with_cause(mut self, cause: ModelErrorCause) -> Self {
        self.cause = Some(cause);
        self
    }
    pub fn interrupted_stream() -> Self {
        Self::new(
            ModelErrorKind::Protocol,
            "provider stream ended without completion",
            true,
        )
        .with_cause(ModelErrorCause::InterruptedStream)
    }
    pub fn is_interrupted_stream(&self) -> bool {
        self.cause == Some(ModelErrorCause::InterruptedStream) && self.retryable
    }
    pub fn cancelled() -> Self {
        Self::new(ModelErrorKind::Cancelled, "model request cancelled", false)
    }
    pub fn protocol(message: impl Into<String>) -> Self {
        Self::new(ModelErrorKind::Protocol, message, true)
    }
    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new(ModelErrorKind::Unsupported, message, false)
    }
    pub fn with_status(mut self, status: u16) -> Self {
        self.status = Some(status);
        self
    }
}
impl std::fmt::Display for ModelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.status {
            Some(status) => write!(
                f,
                "model {:?} (HTTP {}): {}",
                self.kind, status, self.message
            ),
            None => write!(f, "model {:?}: {}", self.kind, self.message),
        }
    }
}
impl std::error::Error for ModelError {}
