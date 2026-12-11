//! Adapt explicitly approved tools from an already-connected MCP peer. The host owns
//! transport, credentials, lifecycle and name/revision policy. No remote annotations
//! grant authority, no process or endpoint is selected by the model, and effect calls
//! are never retried by this adapter.
use rmcp::{
    Peer, RoleClient,
    model::{CallToolRequestParams, CallToolResult, ContentBlock as McpContent},
};
use rusty_bot_durable_tool::{ContentBlock, MediaSource, Tool, ToolContext, ToolError, ToolOutput, ToolSpec};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

pub use rmcp;

/// Allow exactly one server name under a provider-safe local name. Change the
/// revision when the trusted server/identity or its behavior changes.
#[derive(Clone, Debug)]
pub struct Registration {
    pub remote: String,
    pub local: String,
    pub revision: String,
}
#[derive(Debug, thiserror::Error)]
pub enum RegistrationError {
    #[error("invalid or duplicate MCP tool registration")]
    Invalid,
    #[error("MCP tool catalog unavailable or incomplete")]
    Catalog,
    #[error("requested MCP tool is missing or ambiguous")]
    Missing,
}

/// Snapshot only the allowlisted definitions. A partial catalog is never installed.
/// Keep the running service alive on the worker. Pass the result to `Engine::add_tools`.
pub async fn registered_tools(
    peer: Peer<RoleClient>,
    registrations: Vec<Registration>,
    timeout: Duration,
) -> Result<Vec<Arc<dyn Tool>>, RegistrationError> {
    if timeout.is_zero() || tokio::time::Instant::now().checked_add(timeout).is_none() {
        return Err(RegistrationError::Invalid);
    }
    let mut local = BTreeSet::new();
    let mut wanted = BTreeMap::new();
    for r in registrations {
        if r.remote.is_empty()
            || r.local.is_empty()
            || r.local.len() > 64
            || !r
                .local
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
            || r.revision.trim().is_empty()
            || r.revision.len() > 128
            || !local.insert(r.local.clone())
            || wanted.insert(r.remote.clone(), r).is_some()
        {
            return Err(RegistrationError::Invalid);
        }
    }
    if wanted.is_empty() {
        return Ok(vec![]);
    }
    let catalog = tokio::time::timeout(timeout, peer.list_all_tools())
        .await
        .map_err(|_| RegistrationError::Catalog)?
        .map_err(|_| RegistrationError::Catalog)?;
    let mut tools = BTreeMap::<String, Arc<dyn Tool>>::new();
    for definition in catalog {
        let Some(r) = wanted.get(definition.name.as_ref()) else {
            continue;
        };
        let tool = McpTool {
            peer: peer.clone(),
            remote: r.remote.clone(),
            revision: r.revision.clone(),
            timeout,
            spec: ToolSpec {
                name: r.local.clone(),
                description: definition
                    .description
                    .as_deref()
                    .unwrap_or_default()
                    .to_owned(),
                parameters: Value::Object((*definition.input_schema).clone()),
            },
            output: definition
                .output_schema
                .map(|schema| Value::Object((*schema).clone())),
        };
        if tools.insert(r.local.clone(), Arc::new(tool)).is_some() {
            return Err(RegistrationError::Missing);
        }
    }
    if tools.len() != wanted.len() {
        return Err(RegistrationError::Missing);
    }
    Ok(tools.into_values().collect())
}
struct McpTool {
    peer: Peer<RoleClient>,
    remote: String,
    revision: String,
    timeout: Duration,
    spec: ToolSpec,
    output: Option<Value>,
}
#[async_trait::async_trait]
impl Tool for McpTool {
    fn spec(&self) -> ToolSpec {
        self.spec.clone()
    }
    fn output_schema(&self) -> Option<Value> {
        self.output.clone()
    }
    fn version(&self) -> &str {
        &self.revision
    }
    async fn execute(&self, arguments: Value, ctx: &ToolContext) -> Result<ToolOutput, ToolError> {
        let Value::Object(args) = arguments else {
            return Err(ToolError::Failed);
        };
        if ctx.cancellation.is_cancelled() {
            return Err(ToolError::Failed);
        }
        let request = CallToolRequestParams::new(self.remote.clone()).with_arguments(args);
        // Once dispatched, lack of a complete result is no evidence of rollback.
        tokio::select! { biased;
            response=tokio::time::timeout(self.timeout,self.peer.call_tool(request))=>{
                let result=response.map_err(|_|ToolError::Uncertain)?.map_err(|_|ToolError::Uncertain)?;
                Ok(project(result))
            }
            _=ctx.cancellation.cancelled()=>Err(ToolError::Uncertain),
        }
    }
}
fn project(result: CallToolResult) -> ToolOutput {
    let mut content: Vec<_> = result
        .content
        .into_iter()
        .map(|block| match block {
            McpContent::Text(t) => ContentBlock::text(t.text),
            McpContent::Image(i) => ContentBlock::Image {
                source: MediaSource::Inline {
                    mime_type: i.mime_type,
                    base64: i.data,
                },
            },
            // Never resolve resource links or download media on the server's say-so.
            _ => ContentBlock::text("[Unsupported MCP content; no resource fetched]"),
        })
        .collect();
    if content.is_empty() {
        content.push(ContentBlock::text(
            result
                .structured_content
                .as_ref()
                .map(Value::to_string)
                .unwrap_or_else(|| "[No MCP display content]".into()),
        ));
    }
    ToolOutput {
        content,
        details: result.structured_content,
        is_error: result.is_error.unwrap_or(false),
    }
}
#[cfg(test)]
mod tests;
