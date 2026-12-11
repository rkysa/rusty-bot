//! Application-owned authorization for one exact tool call. Policy code runs on
//! workers; the Workflow records the decision before scheduling any tool effect.

use crate::{ToolActivityInput, ToolAuthorizationRevision, ToolInvocation, ToolOutput};
use futures::FutureExt;
use rusty_bot_workspace::WorkspaceRef;
use serde::{Deserialize, Serialize};
use std::{panic::AssertUnwindSafe, sync::Arc};
use tokio_util::sync::CancellationToken;

/// An explicit decision, not a request for interactive approval.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ToolPermission {
    Allow,
    Deny,
}

/// The policy could not make a decision. No application error text is recorded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ToolAuthorizationError;

impl std::fmt::Display for ToolAuthorizationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("tool authorization unavailable")
    }
}

impl std::error::Error for ToolAuthorizationError {}

/// Exact validated arguments and recorded scope. Model-supplied arguments are
/// untrusted; use the application-owned session ID to look up authority.
pub struct ToolAuthorizationRequest<'a> {
    pub session_id: &'a str,
    pub request_id: &'a str,
    pub turn_id: u64,
    pub call: &'a ToolInvocation,
    pub tool_version: &'a str,
    pub workspace: Option<&'a WorkspaceRef>,
}

#[async_trait::async_trait]
pub trait ToolAuthorizer: Send + Sync {
    /// Non-secret deployment label, stable across workers and session resumes.
    fn revision(&self) -> &str;

    /// Make a bounded, read-only decision. Observe cancellation, and do not
    /// perform the tool's action or rely on the callback running exactly once.
    async fn authorize(
        &self,
        request: &ToolAuthorizationRequest<'_>,
        cancellation: CancellationToken,
    ) -> Result<ToolPermission, ToolAuthorizationError>;
}

#[derive(Clone)]
pub(crate) struct AuthorizerBinding {
    revision: ToolAuthorizationRevision,
    authorizer: Arc<dyn ToolAuthorizer>,
}

impl AuthorizerBinding {
    pub(crate) fn new(authorizer: Arc<dyn ToolAuthorizer>) -> Result<Self, &'static str> {
        Ok(Self {
            revision: authorizer.revision().to_owned().try_into()?,
            authorizer,
        })
    }

    pub(crate) fn revision(&self) -> &ToolAuthorizationRevision {
        &self.revision
    }

    pub(crate) async fn check(
        &self,
        request: &ToolAuthorizationRequest<'_>,
        cancel: CancellationToken,
    ) -> Result<ToolPermission, ToolAuthorizationError> {
        if cancel.is_cancelled() {
            return Err(ToolAuthorizationError);
        }
        let permission = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(ToolAuthorizationError),
            decision = AssertUnwindSafe(async {
                self.authorizer.authorize(request, cancel.clone()).await
            }).catch_unwind() => decision.map_err(|_| ToolAuthorizationError)??,
        };
        if cancel.is_cancelled() {
            return Err(ToolAuthorizationError);
        }
        Ok(permission)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct AuthorizedToolInput {
    pub(crate) revision: ToolAuthorizationRevision,
    pub(crate) request_id: String,
    pub(crate) tool: ToolActivityInput,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AuthorizationOutcome {
    Decision(ToolPermission),
    InvalidCall,
    Unavailable,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum AuthorizedToolResult {
    Output(ToolOutput),
    Unavailable,
}
