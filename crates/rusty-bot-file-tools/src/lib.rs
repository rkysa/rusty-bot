//! Shared file-tool contracts. Backends supply scoped reads, searches and mutations;
//! they don't own the agent-facing argument parsing or result formatting.
use async_trait::async_trait;
use rusty_bot_providers::{
    messages::{ContentBlock, MediaSource},
    ImageLimits, ToolSpec,
};
use rusty_bot_workspace::{
    FileByteStream, FileError, FileErrorCode, FindQuery, GrepQuery, ListQuery, SearchPage,
    SearchRequest,
};
use serde_json::{json, Value};
use std::path::Path;
use tokio_util::sync::CancellationToken;

mod image_read;
mod phase1_edit;
mod phase1_read;
mod search;
mod write;

const DEFAULT_MAX_BYTES: usize = 50 * 1024;
const DEFAULT_MAX_LINES: usize = 2000;
/// An edit operates on a complete UTF-8 snapshot, not a truncated preview.
/// Historical shared edit limit; current reads and writes use backend limits.
pub const MAX_EDIT_BYTES: usize = 20 * 1024 * 1024;

/// One opened revision. If the backend supports guarded replacement, the token
/// must describe these exact bytes, not a later metadata lookup.
pub struct OpenFile {
    pub chunks: FileByteStream,
    pub revision: Option<String>,
}

/// The operation behind the common `write` or `edit` contract. A versioned
/// backend must refuse an `Edit` it cannot guard; a filesystem backend may
/// preserve its usual non-versioned semantics.
#[derive(Clone, Copy, Debug)]
pub enum WriteMode<'a> {
    Overwrite,
    Edit { revision: Option<&'a str> },
}

#[derive(Debug, thiserror::Error)]
pub enum MutationError {
    #[error(transparent)]
    Refused(#[from] FileError),
    #[error("file mutation outcome uncertain")]
    Uncertain,
}

#[async_trait]
pub trait FileBackend: Send + Sync {
    async fn open(&self, path: &Path, cancel: CancellationToken) -> Result<OpenFile, FileError>;
    async fn search(
        &self,
        request: SearchRequest,
        cancel: CancellationToken,
    ) -> Result<SearchPage, FileError>;
    async fn create_dir(
        &self,
        path: &Path,
        recursive: bool,
        cancel: CancellationToken,
    ) -> Result<(), MutationError>;
    async fn write(
        &self,
        path: &Path,
        bytes: Vec<u8>,
        mode: WriteMode<'_>,
        cancel: CancellationToken,
    ) -> Result<(), MutationError>;
}

#[derive(Clone, Copy, Debug)]
pub enum FileTool {
    Read,
    Write,
    Edit,
    Ls,
    Find,
    Grep,
}

pub struct FileToolOutput {
    pub content: Vec<ContentBlock>,
    pub details: Option<Value>,
    pub is_error: bool,
}

pub fn aborted() -> FileToolOutput {
    ToolOutput::error("operation aborted", "aborted").into()
}

pub fn default_image_limits() -> Option<ImageLimits> {
    Some(ImageLimits {
        max_bytes: rusty_bot_providers::MAX_TOOL_IMAGE_BYTES,
        max_width: 8192,
        max_height: 8192,
    })
}

impl FileTool {
    fn implementation(self) -> &'static dyn Tool {
        match self {
            Self::Read => &phase1_read::ReadTool,
            Self::Write => &write::WriteTool,
            Self::Edit => &phase1_edit::EditTool,
            Self::Ls => &search::LsTool,
            Self::Find => &search::FindTool,
            Self::Grep => &search::GrepTool,
        }
    }

    pub fn spec(self) -> ToolSpec {
        self.implementation().spec()
    }

    pub async fn execute(
        self,
        arguments: Value,
        backend: &dyn FileBackend,
        cancel: CancellationToken,
        image_limits: Option<ImageLimits>,
    ) -> Result<FileToolOutput, FileToolError> {
        if cancel.is_cancelled() {
            return Ok(aborted());
        }
        let ctx = ToolContext {
            files: Files {
                backend,
                cancel: cancel.clone(),
            },
            cancel,
            image_limits,
        };
        self.implementation()
            .execute(arguments, &ctx)
            .await
            .map(Into::into)
    }
}

#[derive(Clone, Copy, Debug, thiserror::Error)]
pub enum FileToolError {
    #[error("file mutation outcome uncertain")]
    Uncertain,
}

type ToolError = FileToolError;

fn mutation_error(error: MutationError) -> Result<ToolOutput, ToolError> {
    match error {
        MutationError::Refused(error) => Ok(file_error(error.code, error)),
        MutationError::Uncertain => Err(FileToolError::Uncertain),
    }
}

#[derive(Clone, Debug, PartialEq)]
enum ContentPart {
    Text {
        text: String,
    },
    Image {
        mime_type: String,
        data_base64: String,
    },
}
#[derive(Clone, Debug, PartialEq)]
struct ToolOutput {
    content: Vec<ContentPart>,
    details: Option<Value>,
    is_error: bool,
}
impl ToolOutput {
    fn success(text: impl Into<String>) -> Self {
        Self {
            content: vec![ContentPart::Text { text: text.into() }],
            details: None,
            is_error: false,
        }
    }
    fn error(text: impl Into<String>, code: impl Into<String>) -> Self {
        Self {
            content: vec![ContentPart::Text { text: text.into() }],
            details: Some(json!({"code": code.into()})),
            is_error: true,
        }
    }
}
impl From<ToolOutput> for FileToolOutput {
    fn from(result: ToolOutput) -> Self {
        Self {
            content: result
                .content
                .into_iter()
                .map(|part| match part {
                    ContentPart::Text { text } => ContentBlock::Text { text },
                    ContentPart::Image {
                        mime_type,
                        data_base64,
                    } => ContentBlock::Image {
                        source: MediaSource::Inline {
                            mime_type,
                            base64: data_base64,
                        },
                    },
                })
                .collect(),
            details: result.details,
            is_error: result.is_error,
        }
    }
}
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
#[async_trait]
trait Tool: Send + Sync {
    fn spec(&self) -> ToolSpec;
    async fn execute(
        &self,
        arguments: Value,
        ctx: &ToolContext<'_>,
    ) -> Result<ToolOutput, ToolError>;
}
fn spec(name: &str, description: &str, parameters: Value) -> ToolSpec {
    ToolSpec {
        name: name.into(),
        description: description.into(),
        parameters,
    }
}
fn invalid(message: impl Into<String>) -> ToolOutput {
    ToolOutput::error(message, "invalid_arguments")
}
fn file_error(code: FileErrorCode, message: impl std::fmt::Display) -> ToolOutput {
    let code = match code {
        FileErrorCode::Aborted => "aborted",
        FileErrorCode::NotFound => "not_found",
        FileErrorCode::PermissionDenied => "permission_denied",
        FileErrorCode::NotDirectory => "not_directory",
        FileErrorCode::IsDirectory => "is_directory",
        FileErrorCode::Invalid => "invalid",
        FileErrorCode::NotSupported => "not_supported",
        FileErrorCode::Unknown => "unknown",
    };
    ToolOutput::error(message.to_string(), code)
}

/// Retain the requested path and known error category, not backend diagnostics.
pub fn safe_file_error(code: FileErrorCode, path: &Path) -> FileError {
    let message = match code {
        FileErrorCode::Aborted => "file operation aborted",
        FileErrorCode::NotFound => "path not found",
        FileErrorCode::PermissionDenied => "permission denied",
        FileErrorCode::NotDirectory => "path is not a directory",
        FileErrorCode::IsDirectory => "path is a directory",
        FileErrorCode::Invalid => "invalid file operation",
        FileErrorCode::NotSupported => "file operation not supported",
        FileErrorCode::Unknown => "file operation failed",
    };
    FileError::new(code, Some(path.to_path_buf()), message)
}

struct ToolContext<'a> {
    files: Files<'a>,
    cancel: CancellationToken,
    image_limits: Option<ImageLimits>,
}
struct Files<'a> {
    backend: &'a dyn FileBackend,
    cancel: CancellationToken,
}
struct EditSnapshot {
    text: String,
    revision: Option<String>,
}
impl Files<'_> {
    async fn open_read(
        &self,
        path: &Path,
        cancel: CancellationToken,
    ) -> Result<FileByteStream, FileError> {
        self.backend
            .open(path, cancel)
            .await
            .map(|file| file.chunks)
    }
    async fn read_text_file(&self, path: &Path) -> Result<EditSnapshot, FileError> {
        use futures::StreamExt;
        let OpenFile {
            mut chunks,
            revision,
        } = self.backend.open(path, self.cancel.clone()).await?;
        let mut bytes = Vec::new();
        loop {
            let chunk = tokio::select! { _ = self.cancel.cancelled() => return Err(FileError::new(FileErrorCode::Aborted,Some(path.into()), "read aborted")), item = chunks.next() => item };
            let Some(chunk) = chunk else { break };
            let chunk = chunk?;
            bytes.extend_from_slice(&chunk);
        }
        let text = String::from_utf8(bytes).map_err(|_| {
            FileError::new(
                FileErrorCode::Invalid,
                Some(path.into()),
                "file is not UTF-8",
            )
        })?;
        Ok(EditSnapshot { text, revision })
    }
    async fn write_file(
        &self,
        path: &Path,
        bytes: &[u8],
        mode: WriteMode<'_>,
    ) -> Result<(), MutationError> {
        self.backend
            .write(path, bytes.to_vec(), mode, self.cancel.clone())
            .await
    }
    async fn create_dir(&self, path: &Path, recursive: bool) -> Result<(), MutationError> {
        self.backend
            .create_dir(path, recursive, self.cancel.clone())
            .await
    }
}
