use super::{
    args, objects, spec, tool_output, ContentBlock, ObjectError, Tool, ToolContext, ToolError,
    ToolOutput, ToolSpec, WorkspaceRequirement,
};
use rusty_bot_object_eval::{EvalError, EvalOutput};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

const RESULT_PREVIEW_BYTES: usize = 40 * 1024;

pub use rusty_bot_object_eval::{
    EvalFunction, EvalFunctionContext, EvalFunctionError, EvalFunctionFileError,
    EvalFunctionRegistrationError, EvalFunctionSpec, EvalPolicy, JsEvaluator,
};

/// Opt-in tool backed by a caller-supplied, trusted QuickJS Wasm module.
/// The model supplies JavaScript and JSON only, never the module or policy.
pub struct EvalTool {
    evaluator: Arc<JsEvaluator>,
}
impl EvalTool {
    pub fn new(evaluator: Arc<JsEvaluator>) -> Self {
        Self { evaluator }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EvalArgs {
    source: String,
    #[serde(default)]
    input: Value,
}

#[async_trait::async_trait]
impl Tool for EvalTool {
    fn spec(&self) -> ToolSpec {
        let mut description = concat!(
            "Run a fresh JavaScript function body; return a JSON value. No shell, network, or host filesystem. `input` is supplied JSON. Large results show a preview; return focused results when you need all of the data in context. ",
            "Use `await objectFs.readdir(path,{withFileTypes:true})`, `opendir(path)` (async iterator), `stat(path)`, `access(path)`, ",
            "`mkdir(path,{recursive:true})`, `rmdir(path)`, `rm(path,{recursive:true})`, ",
            "`readFile(path)` for a Buffer or `readFile(path,'utf8')` for text; `writeFile(path,data)` and `appendFile(path,data)` accept strings and byte views. ",
            "Use `copyFile(src,dest)`, `rename(src,dest)`, `unlink(path)`, or `open(path,flags)` for sequential FileHandle read/write and close(). These are Promise methods. ",
            "Stored paths are read-only. Modify only `/scratch/`, which expires at the end of the call."
        ).to_string();
        if self.evaluator.allows_publication() {
            description.push_str(" `publish(scratchPath,key,{ifVersion})` selects a closed scratch file for one conditional write after successful evaluation; omit ifVersion to create only.");
        }
        if self.evaluator.allows_skills() {
            description.push_str(" Use `await skills.run({skill,entry,input,inputs,outputs})` to run a pinned bundle entry in isolation. Map input names to existing object or scratch paths and output names to new paths under `/scratch/`; then read or publish the returned path in this eval. File bytes stay out of context.");
        }
        if self.evaluator.function_specs().len() != 0 {
            description.push_str(" Registered helpers take JSON arguments and return JSON. ");
            for function in self.evaluator.function_specs() {
                description.push_str("`await functions.");
                description.push_str(&function.name);
                description.push_str("(...)` — ");
                description.push_str(&function.description);
                description.push_str(". ");
            }
        }
        spec(
            "eval",
            &description,
            json!({
                "source":{"type":"string","minLength":1,"maxLength":self.evaluator.max_source_bytes()},
                "input":{"description":"Optional JSON data supplied as input; defaults to null"}
            }),
            &["source"],
        )
    }

    fn version(&self) -> &str {
        self.evaluator.version()
    }
    fn workspace_requirement(&self) -> WorkspaceRequirement {
        WorkspaceRequirement::ObjectStorage
    }

    async fn execute(
        &self,
        arguments: Value,
        context: &ToolContext,
    ) -> Result<ToolOutput, ToolError> {
        let (arguments, objects) = match args::<EvalArgs>(arguments)
            .and_then(|arguments| Ok((arguments, objects(context)?)))
        {
            Ok(ready) => ready,
            Err(error) => return tool_output(Err(error)),
        };
        match self
            .evaluator
            .eval(
                &arguments.source,
                &arguments.input,
                objects,
                context.cancellation.clone(),
            )
            .await
        {
            Ok(output) => match render(output) {
                Ok(output) => Ok(output),
                Err(error) => tool_output(Err(error)),
            },
            Err(EvalError::Object(ObjectError::Uncertain)) => Err(ToolError::Uncertain),
            Err(error) => Ok(ToolOutput {
                content: vec![ContentBlock::text(error.to_string())],
                details: None,
                is_error: true,
            }),
        }
    }
}

fn render(output: EvalOutput) -> Result<ToolOutput, ObjectError> {
    let text = serde_json::to_string(&output).map_err(|_| ObjectError::Unavailable)?;
    let (text, details) = if text.len() > RESULT_PREVIEW_BYTES {
        let end = text.floor_char_boundary(RESULT_PREVIEW_BYTES);
        let preview = json!({
            "truncated": true,
            "serializedBytes": text.len(),
            "preview": &text[..end],
            "published": &output.published,
        });
        // Providers receive only `content`. The canonical tool receipt keeps
        // this entire JSON result in session history, not in Temporal payloads.
        (preview.to_string(), Some(json!({"eval_result": output})))
    } else {
        (text, None)
    };
    Ok(ToolOutput {
        content: vec![ContentBlock::text(text)],
        details,
        is_error: false,
    })
}
