//! Agent-facing tools for an object workspace. Not a POSIX filesystem.
mod discovery;
#[cfg(feature = "eval")]
mod eval;
mod files;

#[cfg(feature = "eval")]
pub use eval::{
    EvalFunction, EvalFunctionContext, EvalFunctionError, EvalFunctionFileError,
    EvalFunctionRegistrationError, EvalFunctionSpec, EvalPolicy, EvalTool, JsEvaluator,
};

#[cfg(feature = "eval")]
use rusty_bot_durable_tool::ContentBlock;
use rusty_bot_durable_tool::{Tool, ToolContext, ToolError, ToolOutput, ToolSpec, WorkspaceRequirement};
use rusty_bot_file_tools::{default_image_limits, FileTool};
use serde_json::Value;
use std::sync::Arc;

#[cfg(feature = "eval")]
use rusty_bot_objects::{ObjectError, ObjectResult, Objects};
#[cfg(any(feature = "eval", test))]
#[cfg(feature = "eval")]
use serde::de::DeserializeOwned;
#[cfg(any(feature = "eval", test))]
use serde_json::json;

/// Register these in an object workspace instead of the same-named sandbox tools.
#[derive(Clone, Copy, Debug)]
pub enum ObjectTool {
    Ls,
    Find,
    Grep,
    Read,
    Write,
    Edit,
}

pub fn object_tools() -> Vec<Arc<dyn Tool>> {
    [
        ObjectTool::Ls,
        ObjectTool::Find,
        ObjectTool::Grep,
        ObjectTool::Read,
        ObjectTool::Write,
        ObjectTool::Edit,
    ]
    .into_iter()
    .map(|tool| Arc::new(tool) as Arc<dyn Tool>)
    .collect()
}

impl ObjectTool {
    fn file_tool(self) -> FileTool {
        match self {
            Self::Ls => FileTool::Ls,
            Self::Find => FileTool::Find,
            Self::Grep => FileTool::Grep,
            Self::Read => FileTool::Read,
            Self::Write => FileTool::Write,
            Self::Edit => FileTool::Edit,
        }
    }
}

#[async_trait::async_trait]
impl Tool for ObjectTool {
    fn spec(&self) -> ToolSpec {
        self.file_tool().spec()
    }
    fn workspace_requirement(&self) -> WorkspaceRequirement {
        WorkspaceRequirement::ObjectStorage
    }
    async fn execute(
        &self,
        arguments: Value,
        context: &ToolContext,
    ) -> Result<ToolOutput, ToolError> {
        self.execute_file_tool(arguments, context, default_image_limits())
            .await
    }
}

impl ObjectTool {
    async fn execute_file_tool(
        self,
        arguments: Value,
        context: &ToolContext,
        image_limits: Option<rusty_bot_providers::ImageLimits>,
    ) -> Result<ToolOutput, ToolError> {
        let result = if context.cancellation.is_cancelled() {
            rusty_bot_file_tools::aborted()
        } else {
            let files = files::ObjectFiles::from_context(context).map_err(|_| ToolError::Failed)?;
            self.file_tool()
                .execute(
                    arguments,
                    &files,
                    context.cancellation.clone(),
                    image_limits,
                )
                .await
                .map_err(|_| ToolError::Uncertain)?
        };
        Ok(ToolOutput {
            content: result.content,
            details: result.details,
            is_error: result.is_error,
        })
    }
}

/// Image-input policy matching the sandbox read tool; `None` permits only text.
pub struct ConfiguredReadTool(Option<rusty_bot_providers::ImageLimits>);

impl ConfiguredReadTool {
    pub fn new(limits: Option<rusty_bot_providers::ImageLimits>) -> Result<Self, &'static str> {
        if limits
            .as_ref()
            .is_some_and(|l| l.max_bytes == 0 || l.max_width == 0 || l.max_height == 0)
        {
            return Err("image limits must be positive");
        }
        Ok(Self(limits))
    }
}

#[async_trait::async_trait]
impl Tool for ConfiguredReadTool {
    fn spec(&self) -> ToolSpec {
        FileTool::Read.spec()
    }
    fn workspace_requirement(&self) -> WorkspaceRequirement {
        WorkspaceRequirement::ObjectStorage
    }
    async fn execute(
        &self,
        arguments: Value,
        context: &ToolContext,
    ) -> Result<ToolOutput, ToolError> {
        ObjectTool::Read
            .execute_file_tool(arguments, context, self.0.clone())
            .await
    }
}

#[cfg(feature = "eval")]
fn objects(context: &ToolContext) -> ObjectResult<Objects> {
    context
        .workspace
        .as_ref()
        .and_then(|workspace| workspace.object_storage())
        .map(Objects::new)
        .ok_or(ObjectError::Invalid("requires an object workspace"))
}

#[cfg(feature = "eval")]
fn args<T: DeserializeOwned>(arguments: Value) -> ObjectResult<T> {
    serde_json::from_value(arguments).map_err(|_| ObjectError::Invalid("tool arguments"))
}

#[cfg(feature = "eval")]
fn spec(name: &str, description: &str, properties: Value, required: &[&str]) -> ToolSpec {
    ToolSpec {
        name: name.into(),
        description: description.into(),
        parameters: json!({
            "type": "object", "additionalProperties": false, "properties": properties, "required": required
        }),
    }
}

#[cfg(feature = "eval")]
fn tool_output(result: ObjectResult<String>) -> Result<ToolOutput, ToolError> {
    let (text, is_error) = match result {
        Ok(text) => (text, false),
        Err(ObjectError::Uncertain) => return Err(ToolError::Uncertain),
        Err(error) => (error.to_string(), true),
    };
    Ok(ToolOutput {
        content: vec![ContentBlock::text(text)],
        details: None,
        is_error,
    })
}

#[cfg(test)]
mod mutation_tests;
#[cfg(test)]
mod parity_tests;
#[cfg(test)]
mod tests;
