#![doc = include_str!("../README.md")]
use serde::{Deserialize, Serialize};

mod generation;
pub use generation::*;
mod model_error;
pub use model_error::{
    EffectCertainty, FailureContext, FailurePhase, ModelError, ModelErrorCause, ModelErrorKind,
    RecoveryDisposition,
};
mod history;
pub use history::*;
mod message_stream;
pub use message_stream::*;
mod prompt;
pub use prompt::*;

/// Provider-neutral tool declaration, used to construct requests and validate arguments.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub parameters: serde_json::Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessageStatus {
    Generating,
    Completed,
    Failed,
}

#[cfg(test)]
mod history_tests;
#[cfg(test)]
mod message_contract_tests;
#[cfg(test)]
mod prompt_tests;
