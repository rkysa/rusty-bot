use crate::*;

pub struct WriteTool;

#[async_trait]
impl Tool for WriteTool {
    fn spec(&self) -> ToolSpec {
        spec(
            "write",
            "Create or overwrite a text file, creating parent directories.",
            json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "content": { "type": "string" }
                },
                "required": ["path", "content"]
            }),
        )
    }

    async fn execute(
        &self,
        arguments: Value,
        ctx: &ToolContext<'_>,
    ) -> Result<ToolOutput, ToolError> {
        let Some(path_text) = arguments.get("path").and_then(Value::as_str) else {
            return Ok(invalid("invalid write arguments: missing or invalid path"));
        };
        let path = Path::new(path_text);
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                if let Err(error) = ctx.files.create_dir(parent, true).await {
                    return mutation_error(error);
                }
            }
        }
        let content = match arguments.get("content") {
            Some(Value::String(content)) => content,
            value => {
                let received = match value {
                    None => "undefined".to_owned(),
                    Some(Value::Null) => "null".to_owned(),
                    Some(Value::Bool(v)) => format!("type boolean ({v})"),
                    Some(Value::Number(v)) => format!("type number ({v})"),
                    Some(Value::Object(_)) => "an instance of Object".to_owned(),
                    _ => return Ok(invalid("invalid write arguments: content must be a string")),
                };
                return Ok(ToolOutput { content: crate::prompt::text_content(&format!("The \"data\" argument must be of type string or an instance of Buffer, TypedArray, or DataView. Received {received}")), details: None, is_error: true });
            }
        };
        match ctx
            .files
            .write_file(path, content.as_bytes(), WriteMode::Overwrite)
            .await
        {
            Ok(()) => Ok(ToolOutput::success(format!(
                "Successfully wrote to {}",
                path_text
            ))),
            Err(error) => mutation_error(error),
        }
    }
}
