//! Workspace tools backed exclusively by the caller's sandbox.
//!
//! File tools share the agent-facing contract with object workspaces. Bash
//! remains specific to sandboxes that provide command execution.
use async_trait::async_trait;
use rusty_bot_durable_tool::{
    ContentBlock as ContentPart, Tool, ToolContext, ToolError, ToolOutput, ToolSpec, WorkspaceRequirement,
};
use rusty_bot_file_tools::{
    default_image_limits, safe_file_error, FileBackend, FileTool, FileToolOutput, MutationError,
    OpenFile, WriteMode,
};
use rusty_bot_providers::ImageLimits;
use rusty_bot_workspace::{
    CommandSpec, ExecOptions, ExecutionErrorCode, FileError, FileErrorCode, OutputMode, Sandbox,
    SearchPage, SearchRequest, ShellExecResult, SpillPolicy,
};
use serde_json::{json, Value};
use std::{path::Path, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

mod legacy;
pub use legacy::BashTool;

mod prompt {
    use super::ContentPart;
    pub fn text_content(text: &str) -> Vec<ContentPart> {
        vec![ContentPart::Text { text: text.into() }]
    }
}
#[cfg(test)]
struct Message;
#[cfg(test)]
impl Message {
    fn text_content(content: &[ContentPart]) -> String {
        content
            .iter()
            .filter_map(|part| match part {
                ContentPart::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
}
fn spec(name: &str, description: &str, parameters: Value) -> ToolSpec {
    ToolSpec {
        name: name.into(),
        description: description.into(),
        parameters,
    }
}
fn invalid(message: impl Into<String>) -> ToolOutput {
    coded_error(message, "invalid_arguments")
}
fn coded_error(message: impl Into<String>, code: &str) -> ToolOutput {
    ToolOutput {
        content: vec![ContentPart::Text {
            text: message.into(),
        }],
        details: Some(json!({"code": code})),
        is_error: true,
    }
}
fn public_output(result: FileToolOutput) -> ToolOutput {
    ToolOutput {
        content: result.content,
        details: result.details,
        is_error: result.is_error,
    }
}

struct SandboxFiles {
    backend: Arc<dyn Sandbox>,
    idempotency_key: String,
}

fn mutation_failure(error: FileError, path: &Path) -> MutationError {
    match error.code {
        FileErrorCode::Unknown | FileErrorCode::Aborted => MutationError::Uncertain,
        code => MutationError::Refused(safe_file_error(code, path)),
    }
}

#[async_trait]
impl FileBackend for SandboxFiles {
    async fn open(&self, path: &Path, cancel: CancellationToken) -> Result<OpenFile, FileError> {
        use futures::StreamExt;
        let stream = self
            .backend
            .open_read(path, cancel)
            .await
            .map_err(|e| safe_file_error(e.code, path))?;
        let path = path.to_path_buf();
        Ok(OpenFile {
            chunks: Box::pin(
                stream.map(move |item| item.map_err(|e| safe_file_error(e.code, &path))),
            ),
            revision: None,
        })
    }
    async fn search(
        &self,
        request: SearchRequest,
        cancel: CancellationToken,
    ) -> Result<SearchPage, FileError> {
        let path = match &request {
            SearchRequest::Grep(q) => q.root.clone(),
            SearchRequest::Find(q) => q.root.clone(),
            SearchRequest::List(q) => q.root.clone(),
        };
        self.backend
            .search(request, cancel)
            .await
            .map_err(|e| safe_file_error(e.code, &path))
    }
    async fn create_dir(
        &self,
        path: &Path,
        recursive: bool,
        cancel: CancellationToken,
    ) -> Result<(), MutationError> {
        self.backend
            .create_dir(path, recursive, cancel)
            .await
            .map_err(|e| mutation_failure(e, path))
    }
    async fn write(
        &self,
        path: &Path,
        bytes: Vec<u8>,
        _mode: WriteMode<'_>,
        cancel: CancellationToken,
    ) -> Result<(), MutationError> {
        self.backend
            .write_file(path, bytes, &self.idempotency_key, cancel)
            .await
            .map_err(|e| mutation_failure(e, path))
    }
}

async fn file_tool(
    tool: FileTool,
    arguments: Value,
    ctx: &ToolContext,
    image_limits: Option<ImageLimits>,
) -> Result<ToolOutput, ToolError> {
    if ctx.cancellation.is_cancelled() {
        return Ok(public_output(rusty_bot_file_tools::aborted()));
    }
    let backend = ctx
        .workspace
        .as_ref()
        .and_then(|w| w.sandbox())
        .ok_or(ToolError::Failed)?;
    let files = SandboxFiles {
        backend,
        idempotency_key: format!("{}:write", ctx.idempotency_key),
    };
    tool.execute(arguments, &files, ctx.cancellation.clone(), image_limits)
        .await
        .map(public_output)
        .map_err(|_| ToolError::Uncertain)
}

macro_rules! wrapper {
    ($name:ident, $kind:ident) => {
        #[derive(Clone, Copy, Debug, Default)]
        pub struct $name;
        #[async_trait]
        impl Tool for $name {
            fn spec(&self) -> ToolSpec {
                FileTool::$kind.spec()
            }
            fn workspace_requirement(&self) -> WorkspaceRequirement {
                WorkspaceRequirement::Sandbox
            }
            async fn execute(
                &self,
                arguments: Value,
                ctx: &ToolContext,
            ) -> Result<ToolOutput, ToolError> {
                file_tool(FileTool::$kind, arguments, ctx, default_image_limits()).await
            }
        }
    };
}
wrapper!(ReadTool, Read);
wrapper!(WriteTool, Write);
wrapper!(EditTool, Edit);
wrapper!(LsTool, Ls);
wrapper!(FindTool, Find);
wrapper!(GrepTool, Grep);

/// A read tool with explicitly selected image limits.
#[derive(Clone, Debug)]
pub struct ConfiguredReadTool {
    image_limits: Option<ImageLimits>,
}
impl ReadTool {
    /// Configure image input. `None` disables image reads, but permits text reads.
    /// All limits must be positive. Byte limits above the provider's hard maximum
    /// are clamped by the image processor.
    pub fn with_image_limits(
        limits: Option<ImageLimits>,
    ) -> Result<ConfiguredReadTool, &'static str> {
        if limits
            .as_ref()
            .is_some_and(|l| l.max_bytes == 0 || l.max_width == 0 || l.max_height == 0)
        {
            return Err("image limits must be positive");
        }
        Ok(ConfiguredReadTool {
            image_limits: limits,
        })
    }
}
#[async_trait]
impl Tool for ConfiguredReadTool {
    fn spec(&self) -> ToolSpec {
        FileTool::Read.spec()
    }
    fn workspace_requirement(&self) -> WorkspaceRequirement {
        WorkspaceRequirement::Sandbox
    }
    async fn execute(&self, arguments: Value, ctx: &ToolContext) -> Result<ToolOutput, ToolError> {
        file_tool(FileTool::Read, arguments, ctx, self.image_limits.clone()).await
    }
}

#[cfg(test)]
mod bridge_tests {
    use super::*;
    use rusty_bot_durable_tool::{
        Tool as PublicTool, ToolContext as PublicContext, WorkspaceRequirement,
    };
    use rusty_bot_workspace::{
        CommandSpec, FileByteStream, OutputChunk, OutputStream, ShellOutput, ShellWorkspace,
        WorkspaceRef, WorkspaceResult,
    };
    use std::sync::Mutex;
    #[derive(Default)]
    struct Backend {
        files: Mutex<std::collections::BTreeMap<String, Vec<u8>>>,
        searches: Mutex<Vec<SearchRequest>>,
        commands: Mutex<Vec<(CommandSpec, ExecOptions)>>,
        failure: Mutex<Option<&'static str>>,
        cancel_after_read: Mutex<Option<CancellationToken>>,
        writes: Mutex<usize>,
        write_keys: Mutex<Vec<String>>,
        mkdirs: Mutex<usize>,
    }
    #[async_trait]
    impl Sandbox for Backend {
        async fn read(&self, _: &str, _: usize, _: CancellationToken) -> WorkspaceResult<Vec<u8>> {
            panic!("streaming reads required")
        }
        async fn write(&self, _: &str, _: Vec<u8>, _: CancellationToken) -> WorkspaceResult<()> {
            panic!("rich write required")
        }
        async fn write_file(
            &self,
            path: &Path,
            bytes: Vec<u8>,
            key: &str,
            _: CancellationToken,
        ) -> Result<(), FileError> {
            self.write_keys.lock().unwrap().push(key.into());
            if let Some(failure) = *self.failure.lock().unwrap() {
                let code = match failure {
                    "write_unknown" => Some(FileErrorCode::Unknown),
                    "write_abort" => Some(FileErrorCode::Aborted),
                    "write_denied" => Some(FileErrorCode::PermissionDenied),
                    _ => None,
                };
                if let Some(code) = code {
                    return Err(FileError::new(
                        code,
                        Some("secret-backend-path".into()),
                        "secret-backend-message",
                    ));
                }
            }
            *self.writes.lock().unwrap() += 1;
            self.files
                .lock()
                .unwrap()
                .insert(path.to_str().unwrap().into(), bytes);
            Ok(())
        }
        async fn list(
            &self,
            _: &str,
            _: usize,
            _: CancellationToken,
        ) -> WorkspaceResult<Vec<String>> {
            panic!("structured search required")
        }
        async fn execute(
            &self,
            _: &str,
            _: usize,
            _: CancellationToken,
        ) -> WorkspaceResult<ShellOutput> {
            panic!("rich execution required")
        }
        async fn open_read(
            &self,
            path: &Path,
            _: CancellationToken,
        ) -> Result<FileByteStream, FileError> {
            let failure = *self.failure.lock().unwrap();
            if failure == Some("open") {
                return Err(FileError::new(
                    FileErrorCode::NotFound,
                    Some("secret-backend-path".into()),
                    "secret-backend-message",
                ));
            }
            if failure == Some("read") {
                return Ok(Box::pin(futures::stream::iter(vec![Err(FileError::new(
                    FileErrorCode::Unknown,
                    Some("secret-backend-path".into()),
                    "secret-backend-message",
                ))])));
            }
            let bytes = self
                .files
                .lock()
                .unwrap()
                .get(path.to_str().unwrap())
                .cloned()
                .ok_or_else(|| {
                    FileError::new(FileErrorCode::NotFound, Some(path.into()), "missing")
                })?;
            use futures::StreamExt;
            let token = self.cancel_after_read.lock().unwrap().clone();
            let first = futures::stream::iter(vec![Ok(bytes::Bytes::from(bytes))]);
            let end = futures::stream::poll_fn(move |_| {
                if let Some(token) = &token {
                    token.cancel();
                }
                std::task::Poll::Ready(None)
            });
            Ok(Box::pin(first.chain(end)))
        }
        async fn create_dir(
            &self,
            _: &Path,
            _: bool,
            _: CancellationToken,
        ) -> Result<(), FileError> {
            *self.mkdirs.lock().unwrap() += 1;
            let failure = *self.failure.lock().unwrap();
            if matches!(failure, Some("mkdir" | "mkdir_unknown")) {
                return Err(FileError::new(
                    if failure == Some("mkdir_unknown") {
                        FileErrorCode::Unknown
                    } else {
                        FileErrorCode::PermissionDenied
                    },
                    Some("secret-backend-path".into()),
                    "secret-backend-message",
                ));
            }
            Ok(())
        }
        async fn search(
            &self,
            query: SearchRequest,
            _: CancellationToken,
        ) -> Result<SearchPage, FileError> {
            if *self.failure.lock().unwrap() == Some("search") {
                return Err(FileError::new(
                    FileErrorCode::Unknown,
                    Some("secret-backend-path".into()),
                    "secret-backend-message",
                ));
            }
            let cursor = match &query {
                SearchRequest::List(q) => &q.cursor,
                SearchRequest::Find(q) => &q.cursor,
                SearchRequest::Grep(q) => &q.cursor,
            };
            let first = cursor.is_none();
            self.searches.lock().unwrap().push(query);
            Ok(SearchPage {
                next_cursor: first.then(|| "next-page".into()),
                lines: vec!["found".into()],
                matched: 1,
                has_more: first,
                truncated_bytes: false,
                truncated_lines: false,
                output_totals: None,
            })
        }
        async fn exec(
            &self,
            command: CommandSpec,
            options: ExecOptions,
            _: CancellationToken,
        ) -> Result<ShellExecResult, rusty_bot_workspace::ExecutionError> {
            if let Some(failure) = *self.failure.lock().unwrap() {
                if matches!(
                    failure,
                    "shell" | "callback" | "spawn" | "timeout" | "abort"
                ) {
                    let mut error = rusty_bot_workspace::ExecutionError::new(
                        if failure == "timeout" {
                            ExecutionErrorCode::Timeout
                        } else if failure == "abort" {
                            ExecutionErrorCode::Aborted
                        } else if failure == "callback" {
                            ExecutionErrorCode::CallbackError
                        } else if failure == "spawn" {
                            ExecutionErrorCode::SpawnError
                        } else {
                            ExecutionErrorCode::Unknown
                        },
                        "secret-backend-message",
                    );
                    error.partial_output = Some("command output".into());
                    error.truncated = true;
                    return Err(error);
                }
            }
            if let OutputMode::Stream(callback) = &options.output {
                callback(OutputChunk {
                    stream: OutputStream::Stdout,
                    bytes: b"partial".to_vec(),
                });
                callback(OutputChunk {
                    stream: OutputStream::Stderr,
                    bytes: vec![0xff, 0],
                });
            }
            self.commands.lock().unwrap().push((command, options));
            Ok(ShellExecResult {
                exit_code: Some(1),
                signal: None,
                total_bytes: 4,
                full_output: None,
                stdout: "oops".into(),
                stderr: String::new(),
                truncated: false,
                spill_path: None,
                duration_ms: 0,
                truncation: None,
                last_line_bytes: 0,
            })
        }
    }
    fn context(backend: Option<Arc<Backend>>) -> PublicContext {
        PublicContext {
            session_id: "s".into(),
            turn_id: 1,
            call_id: "c".into(),
            idempotency_key: "k".into(),
            cancellation: CancellationToken::new(),
            progress: None,
            workspace: backend.map(|b| {
                Arc::new(
                    ShellWorkspace::new(WorkspaceRef::new("fake", "workspace").unwrap(), b)
                        .unwrap(),
                ) as Arc<dyn rusty_bot_workspace::Workspace>
            }),
        }
    }
    #[tokio::test]
    async fn configured_read_limits_cross_public_bridge() {
        use base64::Engine as _;
        use rusty_bot_durable_tool::{ContentBlock, MediaSource};
        let mut png = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(16, 8)
            .write_to(&mut png, image::ImageFormat::Png)
            .unwrap();
        let backend = Arc::new(Backend::default());
        backend
            .files
            .lock()
            .unwrap()
            .insert("image.png".into(), png.into_inner());
        backend
            .files
            .lock()
            .unwrap()
            .insert("text.txt".into(), b"hello".to_vec());
        let ctx = context(Some(backend));
        let limits = ImageLimits {
            max_bytes: 1024 * 1024,
            max_width: 4,
            max_height: 8,
        };
        let configured = ReadTool::with_image_limits(Some(limits.clone())).unwrap();
        assert_eq!(
            serde_json::to_value(PublicTool::spec(&configured)).unwrap(),
            serde_json::to_value(PublicTool::spec(&ReadTool)).unwrap()
        );
        assert_eq!(
            configured.workspace_requirement(),
            ReadTool.workspace_requirement()
        );
        let output = configured
            .execute(json!({"path":"image.png"}), &ctx)
            .await
            .unwrap();
        assert!(!output.is_error, "{}", output_json(&output));
        let data = output
            .content
            .iter()
            .find_map(|part| match part {
                ContentBlock::Image {
                    source: MediaSource::Inline { base64, .. },
                } => Some(base64),
                _ => None,
            })
            .unwrap();
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(data)
            .unwrap();
        let image = image::load_from_memory(&bytes).unwrap();
        assert_eq!((image.width(), image.height()), (4, 2));

        let tiny = ReadTool::with_image_limits(Some(ImageLimits {
            max_bytes: 1,
            ..limits.clone()
        }))
        .unwrap();
        let output = tiny
            .execute(json!({"path":"image.png"}), &ctx)
            .await
            .unwrap();
        assert!(output.is_error);
        assert_eq!(output.details.unwrap()["code"], "invalid_image");
        let disabled = ReadTool::with_image_limits(None).unwrap();
        let output = disabled
            .execute(json!({"path":"image.png"}), &ctx)
            .await
            .unwrap();
        assert!(output.is_error);
        assert_eq!(output.details.unwrap()["code"], "unsupported_image");
        let output = disabled
            .execute(json!({"path":"text.txt"}), &ctx)
            .await
            .unwrap();
        assert!(!output.is_error);
        assert!(matches!(&output.content[0], ContentBlock::Text { text } if text == "hello"));
        let output = ReadTool
            .execute(json!({"path":"image.png"}), &ctx)
            .await
            .unwrap();
        assert!(!output.is_error);
        let data = output
            .content
            .iter()
            .find_map(|part| match part {
                ContentBlock::Image {
                    source: MediaSource::Inline { base64, .. },
                } => Some(base64),
                _ => None,
            })
            .unwrap();
        let image = image::load_from_memory(
            &base64::engine::general_purpose::STANDARD
                .decode(data)
                .unwrap(),
        )
        .unwrap();
        assert_eq!((image.width(), image.height()), (16, 8));
        for invalid in [
            ImageLimits {
                max_bytes: 0,
                ..limits.clone()
            },
            ImageLimits {
                max_width: 0,
                ..limits.clone()
            },
            ImageLimits {
                max_height: 0,
                ..limits.clone()
            },
        ] {
            assert!(ReadTool::with_image_limits(Some(invalid)).is_err());
        }
    }

    #[tokio::test]
    async fn tools_use_sandbox_and_preserve_result_metadata() {
        let backend = Arc::new(Backend::default());
        let ctx = context(Some(backend.clone()));
        let tools: Vec<Box<dyn PublicTool>> = vec![
            Box::new(ReadTool),
            Box::new(WriteTool),
            Box::new(EditTool),
            Box::new(LsTool),
            Box::new(FindTool),
            Box::new(GrepTool),
            Box::new(BashTool),
        ];
        for tool in &tools {
            assert_eq!(tool.workspace_requirement(), WorkspaceRequirement::Sandbox);
            assert!(tool.execute(json!({}), &context(None)).await.is_err());
        }
        assert!(
            !tools[1]
                .execute(json!({"path":"dir/a", "content":"old\n"}), &ctx)
                .await
                .unwrap()
                .is_error
        );
        let read = tools[0]
            .execute(json!({"path":"dir/a"}), &ctx)
            .await
            .unwrap();
        assert!(!read.is_error);
        assert!(
            matches!(&read.content[0], rusty_bot_durable_tool::ContentBlock::Text { text } if text == "old\n")
        );
        let edit = tools[2]
            .execute(
                json!({"path":"dir/a", "oldText":"old", "newText":"new"}),
                &ctx,
            )
            .await
            .unwrap();
        assert!(!edit.is_error);
        assert!(edit.details.as_ref().unwrap().get("patch").is_some());
        assert_eq!(backend.files.lock().unwrap()["dir/a"], b"new\n");
        for (tool, args) in [
            (&tools[3], json!({})),
            (&tools[4], json!({"pattern":"*.rs"})),
            (&tools[5], json!({"pattern":"new"})),
        ] {
            assert!(!tool.execute(args, &ctx).await.unwrap().is_error);
        }
        assert_eq!(backend.searches.lock().unwrap().len(), 3);
        let output = tools[6]
            .execute(json!({"command":"false", "timeout_ms":10}), &ctx)
            .await
            .unwrap();
        assert!(output.is_error);
        {
            let commands = backend.commands.lock().unwrap();
            assert_eq!(
                commands[0].0,
                CommandSpec::Shell {
                    command: "false".into()
                }
            );
            assert_eq!(commands[0].1.cwd.as_deref(), Some(Path::new(".")));
            assert_eq!(commands[0].1.timeout, Some(Duration::from_millis(10)));
            assert_eq!(commands[0].1.spill.dir, None);
        }
        let missing = tools[0]
            .execute(json!({"path":"missing"}), &ctx)
            .await
            .unwrap();
        assert!(missing.is_error);
        assert_eq!(missing.details.unwrap()["code"], "not_found");
    }
    fn output_json(output: &ToolOutput) -> String {
        serde_json::to_string(output).unwrap()
    }

    #[tokio::test]
    async fn backend_diagnostics_are_sanitized_at_public_boundary() {
        let backend = Arc::new(Backend::default());
        let ctx = context(Some(backend.clone()));
        for (failure, tool, args) in [
            (
                "open",
                &ReadTool as &dyn PublicTool,
                json!({"path":"requested"}),
            ),
            (
                "read",
                &ReadTool as &dyn PublicTool,
                json!({"path":"requested"}),
            ),
            (
                "read",
                &EditTool as &dyn PublicTool,
                json!({"path":"requested", "oldText":"a", "newText":"b"}),
            ),
            (
                "mkdir",
                &WriteTool as &dyn PublicTool,
                json!({"path":"requested/file", "content":"x"}),
            ),
            (
                "search",
                &FindTool as &dyn PublicTool,
                json!({"path":"requested", "pattern":"*"}),
            ),
        ] {
            *backend.failure.lock().unwrap() = Some(failure);
            let output = tool.execute(args, &ctx).await.unwrap();
            assert!(output.is_error, "{failure}");
            let encoded = output_json(&output);
            assert!(!encoded.contains("secret-backend"), "{encoded}");
        }
    }

    #[tokio::test]
    async fn stable_operation_keys_and_uncertain_mutations_stop_the_bridge() {
        let backend = Arc::new(Backend::default());
        let ctx = context(Some(backend.clone()));
        for _ in 0..2 {
            assert!(
                !WriteTool
                    .execute(json!({"path":"f", "content":"x"}), &ctx)
                    .await
                    .unwrap()
                    .is_error
            );
            BashTool
                .execute(json!({"command":"x"}), &ctx)
                .await
                .unwrap();
        }
        assert_eq!(
            *backend.write_keys.lock().unwrap(),
            vec!["k:write", "k:write"]
        );
        assert!(backend
            .commands
            .lock()
            .unwrap()
            .iter()
            .all(|(_, o)| o.idempotency_key.as_deref() == Some("k")));
        for failure in ["write_unknown", "write_abort", "mkdir_unknown"] {
            *backend.failure.lock().unwrap() = Some(failure);
            let path = if failure == "mkdir_unknown" {
                "dir/f"
            } else {
                "f"
            };
            assert!(
                matches!(
                    WriteTool
                        .execute(json!({"path":path, "content":"x"}), &ctx)
                        .await,
                    Err(ToolError::Uncertain)
                ),
                "{failure}"
            );
        }
        *backend.failure.lock().unwrap() = Some("write_unknown");
        assert!(matches!(
            EditTool
                .execute(json!({"path":"f", "oldText":"x", "newText":"y"}), &ctx)
                .await,
            Err(ToolError::Uncertain)
        ));
        for failure in ["shell", "callback"] {
            *backend.failure.lock().unwrap() = Some(failure);
            assert!(
                matches!(
                    BashTool.execute(json!({"command":"x"}), &ctx).await,
                    Err(ToolError::Uncertain)
                ),
                "{failure}"
            );
        }
        for (failure, tool, args) in [
            (
                "write_denied",
                &WriteTool as &dyn PublicTool,
                json!({"path":"f", "content":"x"}),
            ),
            (
                "spawn",
                &BashTool as &dyn PublicTool,
                json!({"command":"x"}),
            ),
        ] {
            *backend.failure.lock().unwrap() = Some(failure);
            let output = tool.execute(args, &ctx).await.unwrap();
            assert!(output.is_error);
            assert!(!output_json(&output).contains("secret-backend"));
        }
    }

    #[tokio::test]
    async fn timeout_without_spill_or_statistics_reports_truncation() {
        for failure in ["timeout", "abort"] {
            let backend = Arc::new(Backend::default());
            *backend.failure.lock().unwrap() = Some(failure);
            let output = BashTool
                .execute(
                    json!({"command":"x", "timeout_ms":10}),
                    &context(Some(backend)),
                )
                .await
                .unwrap();
            let encoded = output_json(&output);
            assert!(output.is_error);
            assert!(encoded.contains("command output"));
            assert!(encoded.contains("Output truncated"));
            assert_eq!(output.details.unwrap()["truncated"], true);
            assert!(!encoded.contains("secret-backend"));
        }
    }

    #[tokio::test]
    async fn edit_preserves_bom_crlf_and_rejects_overlaps() {
        let backend = Arc::new(Backend::default());
        backend.files.lock().unwrap().insert(
            "f".into(),
            "\u{feff}alpha\r\nbeta\r\ngamma\r\n".as_bytes().to_vec(),
        );
        let ctx = context(Some(backend.clone()));
        let output = EditTool.execute(json!({"path":"f", "edits":[{"oldText":"alpha", "newText":"A"},{"oldText":"gamma", "newText":"G"}]}), &ctx).await.unwrap();
        assert!(!output.is_error, "{}", output_json(&output));
        assert_eq!(
            backend.files.lock().unwrap()["f"],
            "\u{feff}A\r\nbeta\r\nG\r\n".as_bytes()
        );
        let output = EditTool.execute(json!({"path":"f", "edits":[{"oldText":"beta", "newText":"B"},{"oldText":"eta", "newText":"E"}]}), &ctx).await.unwrap();
        assert!(output.is_error);
        assert!(output_json(&output).contains("overlap"));
        assert_eq!(*backend.writes.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn cancellation_blocks_side_effects_before_dispatch_and_after_edit_read() {
        let backend = Arc::new(Backend::default());
        backend
            .files
            .lock()
            .unwrap()
            .insert("f".into(), b"alpha".to_vec());
        let ctx = context(Some(backend.clone()));
        ctx.cancellation.cancel();
        for (tool, args) in [
            (
                &WriteTool as &dyn PublicTool,
                json!({"path":"dir/f","content":"x"}),
            ),
            (&BashTool as &dyn PublicTool, json!({"command":"x"})),
            (&FindTool as &dyn PublicTool, json!({"pattern":"*"})),
        ] {
            assert!(tool.execute(args, &ctx).await.unwrap().is_error);
        }
        assert_eq!(*backend.writes.lock().unwrap(), 0);
        assert_eq!(*backend.mkdirs.lock().unwrap(), 0);
        assert!(backend.commands.lock().unwrap().is_empty());
        assert!(backend.searches.lock().unwrap().is_empty());
        let ctx = context(Some(backend.clone()));
        *backend.cancel_after_read.lock().unwrap() = Some(ctx.cancellation.clone());
        let output = EditTool
            .execute(json!({"path":"f","oldText":"alpha","newText":"beta"}), &ctx)
            .await
            .unwrap();
        assert!(output.is_error);
        assert!(output_json(&output).contains("edit aborted"));
        assert_eq!(*backend.writes.lock().unwrap(), 0);
        assert_eq!(backend.files.lock().unwrap()["f"], b"alpha");
    }

    #[tokio::test]
    async fn blank_search_cursors_request_the_first_page() {
        let backend = Arc::new(Backend::default());
        let ctx = context(Some(backend.clone()));
        for cursor in ["", " \t\n"] {
            for (tool, args) in [
                (&LsTool as &dyn PublicTool, json!({"cursor":cursor})),
                (
                    &FindTool as &dyn PublicTool,
                    json!({"pattern":"*.rs","cursor":cursor}),
                ),
                (
                    &GrepTool as &dyn PublicTool,
                    json!({"pattern":"needle","cursor":cursor}),
                ),
            ] {
                let output = tool.execute(args, &ctx).await.unwrap();
                assert!(!output.is_error);
                assert_eq!(
                    output
                        .details
                        .expect("expected the first page with a cursor")["next_cursor"],
                    "next-page"
                );
            }
        }
        let searches = backend.searches.lock().unwrap();
        assert_eq!(searches.len(), 6);
        for query in searches.iter() {
            let cursor = match query {
                SearchRequest::List(q) => &q.cursor,
                SearchRequest::Find(q) => &q.cursor,
                SearchRequest::Grep(q) => &q.cursor,
            };
            assert!(cursor.is_none());
        }
    }

    #[tokio::test]
    async fn cursor_and_progress_cross_the_public_bridge() {
        let backend = Arc::new(Backend::default());
        let mut ctx = context(Some(backend.clone()));
        let chunks = Arc::new(Mutex::new(Vec::new()));
        let received = chunks.clone();
        ctx.progress = Some(Arc::new(move |chunk| received.lock().unwrap().push(chunk)));
        for (tool, args, next) in [
            (
                &LsTool as &dyn PublicTool,
                json!({"path":"dir"}),
                json!({"path":"dir", "cursor":"next-page"}),
            ),
            (
                &FindTool as &dyn PublicTool,
                json!({"path":"dir", "pattern":"*.rs"}),
                json!({"path":"dir", "pattern":"*.rs", "cursor":"next-page"}),
            ),
            (
                &GrepTool as &dyn PublicTool,
                json!({"path":"dir", "pattern":"needle"}),
                json!({"path":"dir", "pattern":"needle", "cursor":"next-page"}),
            ),
        ] {
            let first = tool.execute(args, &ctx).await.unwrap();
            assert_eq!(first.details.unwrap()["next_cursor"], "next-page");
            assert!(!tool.execute(next, &ctx).await.unwrap().is_error);
        }
        {
            let searches = backend.searches.lock().unwrap();
            for query in searches.iter().skip(1).step_by(2) {
                let (root, cursor) = match query {
                    SearchRequest::List(q) => (&q.root, &q.cursor),
                    SearchRequest::Find(q) => (&q.root, &q.cursor),
                    SearchRequest::Grep(q) => (&q.root, &q.cursor),
                };
                assert_eq!(root, Path::new("dir"));
                assert_eq!(cursor.as_deref(), Some("next-page"));
            }
        }
        BashTool
            .execute(json!({"command":"x"}), &ctx)
            .await
            .unwrap();
        let chunks = chunks.lock().unwrap();
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].stream, OutputStream::Stdout);
        assert_eq!(chunks[0].bytes, b"partial");
        assert_eq!(chunks[1].stream, OutputStream::Stderr);
        assert_eq!(chunks[1].bytes, [0xff, 0]);
    }
}
