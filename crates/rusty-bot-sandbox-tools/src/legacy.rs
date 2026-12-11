use crate::*;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct BashArgs {
    command: String,
    timeout_ms: Option<u64>,
    timeout: Option<f64>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct BashTool;
#[async_trait]
impl Tool for BashTool {
    fn spec(&self) -> ToolSpec {
        spec(
            "bash",
            "Run a shell command in the workspace. Requires a selected execution environment.",
            json!({
                "type": "object",
                "properties": {
                    "command": { "type": "string" },
                    "timeout_ms": { "type": "integer", "minimum": 1 },
                    "timeout": { "type": "number", "exclusiveMinimum": 0 }
                },
                "not": { "required": ["timeout", "timeout_ms"] },
                "required": ["command"]
            }),
        )
    }

    fn workspace_requirement(&self) -> WorkspaceRequirement {
        WorkspaceRequirement::Sandbox
    }
    async fn execute(&self, arguments: Value, ctx: &ToolContext) -> Result<ToolOutput, ToolError> {
        if ctx.cancellation.is_cancelled() {
            return Ok(public_output(rusty_bot_file_tools::aborted()));
        }
        let sandbox = ctx
            .workspace
            .as_ref()
            .and_then(|w| w.sandbox())
            .ok_or(ToolError::Failed)?;
        execute_shell(arguments, ctx, sandbox.as_ref()).await
    }
}

async fn execute_shell(
    arguments: Value,
    ctx: &ToolContext,
    sandbox: &dyn Sandbox,
) -> Result<ToolOutput, ToolError> {
    let args: BashArgs = match serde_json::from_value(arguments) {
        Ok(args) => args,
        Err(error) => return Ok(invalid(format!("invalid bash arguments: {error}"))),
    };
    if args.timeout_ms == Some(0) || (args.timeout_ms.is_some() && args.timeout.is_some()) {
        return Ok(invalid("invalid or conflicting timeout"));
    }
    let timeout = if let Some(seconds) = args.timeout {
        match Duration::try_from_secs_f64(seconds) {
            Ok(value) if !value.is_zero() => Some(value),
            _ => {
                return Ok(ToolOutput {
                    content: crate::prompt::text_content(
                        "Invalid timeout: must be a finite number of seconds",
                    ),
                    details: None,
                    is_error: true,
                })
            }
        }
    } else {
        args.timeout_ms.map(Duration::from_millis)
    };
    if timeout.is_some_and(|value| std::time::Instant::now().checked_add(value).is_none()) {
        return Ok(invalid("timeout is too large"));
    }
    let progress = ctx.progress.clone();
    let output = OutputMode::Stream(Arc::new(move |chunk| {
        if let Some(callback) = &progress {
            callback(chunk);
        }
    }));
    let options = ExecOptions {
        idempotency_key: Some(ctx.idempotency_key.clone()),
        cwd: Some(Path::new(".").to_path_buf()),
        timeout,
        output,
        spill: SpillPolicy::default(),
        ..ExecOptions::default()
    };
    let command = CommandSpec::Shell {
        command: args.command,
    };
    let result = sandbox
        .exec(command, options, ctx.cancellation.clone())
        .await;
    match result {
        Ok(result) => Ok(bash_output(result)),
        Err(mut error) => {
            error.message = match error.code {
                ExecutionErrorCode::Aborted => "command aborted",
                ExecutionErrorCode::Timeout => "command timed out",
                ExecutionErrorCode::ShellUnavailable => "shell unavailable",
                ExecutionErrorCode::SpawnError => "command could not be started",
                ExecutionErrorCode::Unknown | ExecutionErrorCode::CallbackError => {
                    return Err(ToolError::Uncertain)
                }
            }
            .into();
            let code = match error.code {
                ExecutionErrorCode::Aborted => "aborted",
                ExecutionErrorCode::Timeout => "timeout",
                ExecutionErrorCode::ShellUnavailable => "shell_unavailable",
                ExecutionErrorCode::SpawnError => "spawn_error",
                ExecutionErrorCode::CallbackError => "callback_error",
                ExecutionErrorCode::Unknown => "unknown",
            };
            if matches!(
                error.code,
                ExecutionErrorCode::Timeout | ExecutionErrorCode::Aborted
            ) {
                let seconds = args
                    .timeout
                    .map(|v| v.to_string())
                    .or_else(|| args.timeout_ms.map(|v| (v as f64 / 1000.0).to_string()))
                    .unwrap_or_default();
                let rich = error.truncation.is_some() && error.spill_path.is_some();
                let mut partial = match (&error.truncation, &error.spill_path) {
                    (Some(truncation), Some(path)) => {
                        format_truncated_shell(truncation, path, error.last_line_bytes)
                    }
                    _ => error.partial_output.clone().unwrap_or_default(),
                };
                if error.truncated && !rich {
                    if !partial.is_empty() {
                        partial.push_str("\n\n");
                    }
                    partial.push_str("[Output truncated]");
                }
                let status = if error.code == ExecutionErrorCode::Timeout {
                    format!("Command timed out after {seconds} seconds")
                } else {
                    "Command aborted".to_owned()
                };
                return Ok(ToolOutput {
                    content: crate::prompt::text_content(&if partial.is_empty() {
                        status
                    } else {
                        format!("{partial}\n\n{status}")
                    }),
                    details: if error.truncated {
                        Some(
                            json!({"code": code, "truncated": true, "spill_path": error.spill_path, "truncation": error.truncation, "partial_output": error.partial_output}),
                        )
                    } else {
                        None
                    },
                    is_error: true,
                });
            }
            let message = if error.truncated {
                format!("{}\n\n[Output truncated]", error.message)
            } else {
                error.message.clone()
            };
            Ok(ToolOutput {
                content: crate::prompt::text_content(&message),
                details: Some(
                    json!({ "code": code, "spill_path": error.spill_path, "partial_output": error.partial_output, "truncated": error.truncated, "truncation": error.truncation, "last_line_bytes": error.last_line_bytes }),
                ),
                is_error: true,
            })
        }
    }
}

#[cfg(test)]
#[path = "shell_output_tests.rs"]
mod shell_output_tests;

fn bash_output(result: ShellExecResult) -> ToolOutput {
    let mut content = String::new();
    if !result.stdout.is_empty() {
        content.push_str(&result.stdout);
    }
    if !result.stderr.is_empty() {
        if !content.is_empty() && !content.ends_with('\n') {
            content.push('\n');
        }
        content.push_str(&result.stderr);
    }
    let details = if let (Some(truncation), Some(path)) = (&result.truncation, &result.spill_path) {
        content = format_truncated_shell(truncation, path, result.last_line_bytes);
        Some(json!({"truncation":truncation,"fullOutputPath":path}))
    } else if result.truncated {
        if !content.is_empty() {
            content.push_str("\n\n");
        }
        content.push_str("[Output truncated]");
        Some(
            json!({"truncated":true,"truncation":result.truncation,"fullOutputPath":result.spill_path}),
        )
    } else {
        None
    };
    if content.is_empty() {
        content = "(no output)".into();
    }
    if result.exit_code != Some(0) {
        let status = match (result.exit_code, result.signal) {
            (Some(code), _) => format!("Command exited with code {code}"),
            (None, Some(signal)) => format!("Command terminated by signal {signal}"),
            (None, None) => "Command exit status unknown".to_string(),
        };
        if !content.is_empty() {
            content.push_str("\n\n");
        }
        content.push_str(&status);
    }
    ToolOutput {
        content: crate::prompt::text_content(&content),
        details,
        is_error: result.exit_code != Some(0),
    }
}

fn format_truncated_shell(truncation: &Value, path: &Path, last_line_bytes: usize) -> String {
    let displayed = truncation["content"].as_str().unwrap_or("");
    let total = truncation["totalLines"].as_u64().unwrap_or(0);
    let shown = truncation["outputLines"].as_u64().unwrap_or(0);
    let note = if truncation["lastLinePartial"] == true {
        format!(
            "Showing last {} of line {total} (line is {}). Full output: {}",
            shell_size(truncation["outputBytes"].as_u64().unwrap_or(0)),
            shell_size(last_line_bytes as u64),
            path.display()
        )
    } else if truncation["truncatedBy"] == "lines" {
        format!(
            "Showing lines {}-{total} of {total}. Full output: {}",
            total.saturating_sub(shown).saturating_add(1),
            path.display()
        )
    } else {
        format!(
            "Showing lines {}-{total} of {total} (50.0KB limit). Full output: {}",
            total.saturating_sub(shown).saturating_add(1),
            path.display()
        )
    };
    format!("{displayed}\n\n[{note}]")
}

fn shell_size(bytes: u64) -> String {
    if bytes < 1024 {
        format!("{bytes}B")
    } else if bytes < 1024 * 1024 {
        format!("{:.1}KB", bytes as f64 / 1024.0)
    } else {
        format!("{:.1}MB", bytes as f64 / 1_048_576.0)
    }
}

#[cfg(test)]
fn text_parts(text: &str) -> Vec<ContentPart> {
    crate::prompt::text_content(text)
}
