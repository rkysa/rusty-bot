//! Durable tool interface shared by implementations and execution hosts.
//! Acknowledgment, retries and persistence policy belong to the host.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub use rusty_bot_messages::{ContentBlock, MediaSource, ToolSpec};

mod interaction;
pub use interaction::{
    InteractionRequest, InteractiveTool, MAX_INTERACTION_BODY_BYTES, MAX_INTERACTION_CHECKPOINT_BYTES,
    MAX_PREPARED_ARGUMENT_BYTES, Preparation, PreparationContext, PreparationError, ToolPreparation,
    bounded_json,
};

#[derive(Clone)]
pub struct ToolContext {
    pub session_id: String,
    pub turn_id: u64,
    pub call_id: String,
    /// Stable for the same logical invocation. Pass this to effecting services
    /// that support deduplication; the key alone does not make an effect safe.
    pub idempotency_key: String,
    pub cancellation: CancellationToken,
    pub workspace: Option<Arc<dyn rusty_bot_workspace::Workspace>>,
    /// Optional worker-local output observer. Callbacks must be fast and not
    /// panic. Delivery is observational, not a durable receipt or audit stream.
    pub progress: Option<rusty_bot_workspace::OutputCallback>,
}

impl std::fmt::Debug for ToolContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolContext")
            .field("session_id", &self.session_id)
            .field("turn_id", &self.turn_id)
            .field("call_id", &self.call_id)
            .field("idempotency_key", &self.idempotency_key)
            .field("workspace", &self.workspace.as_ref().map(|_| "<handle>"))
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolOutput {
    pub content: Vec<ContentBlock>,
    /// Structured diagnostics, which may be persisted as history-entry metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
    #[serde(default)]
    pub is_error: bool,
}

impl ToolOutput {
    /// Construct a failed result from already-sanitized, user-safe text.
    pub fn safe_error(message: &str) -> Self {
        Self {
            content: vec![ContentBlock::text(message)],
            details: None,
            is_error: true,
        }
    }
}

#[derive(Clone, Debug)]
pub enum ToolError {
    /// A known tool-level failure; the model may respond to a sanitized result.
    Failed,
    /// Acknowledged transient rejection with no effect outstanding. Only an
    /// explicitly opted-in, repeat-safe tool may retry this failure.
    Transient,
    /// An effect may have occurred. Stop without inventing a receipt or retrying.
    Uncertain,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkspaceRequirement {
    #[default]
    None,
    Sandbox,
    ObjectStorage,
}

#[async_trait::async_trait]
pub trait Tool: Send + Sync {
    fn spec(&self) -> ToolSpec;
    /// Opt in to retryable preparation and author-defined, pre-effect waits.
    /// This capability must be static for a registered tool revision.
    fn interaction(&self) -> Option<&dyn InteractiveTool> {
        None
    }
    /// Repeating the same invocation and key is safe. Parallel registration
    /// is not evidence of this guarantee.
    fn retry_safe(&self) -> bool {
        false
    }
    /// Stable identity of the intended operation after rewriting. `None`
    /// means no cross-call deduplication. Change `version` if this changes.
    fn operation_key(&self, _arguments: &Value) -> Option<String> {
        None
    }
    /// Optional JSON Schema for successful `details`, not display content.
    fn output_schema(&self) -> Option<Value> {
        None
    }
    /// Host-managed implementation revision, not a code fingerprint.
    fn version(&self) -> &str {
        "1"
    }
    fn workspace_requirement(&self) -> WorkspaceRequirement {
        WorkspaceRequirement::None
    }
    async fn execute(
        &self,
        arguments: Value,
        context: &ToolContext,
    ) -> Result<ToolOutput, ToolError>;
}
