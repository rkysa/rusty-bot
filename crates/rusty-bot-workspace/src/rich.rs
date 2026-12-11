//! Optional rich sandbox capabilities. Paths and spill destinations are backend-scoped.
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

/// File error codes reuse Pi's public vocabulary deliberately.
/// For mutations, `Unknown` and `Aborted` may indicate a side effect occurred;
/// all other codes guarantee the attempted mutation had no effect. Backends
/// must use `Unknown` whenever they cannot make that guarantee.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileErrorCode {
    Aborted,
    NotFound,
    PermissionDenied,
    NotDirectory,
    IsDirectory,
    Invalid,
    NotSupported,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileError {
    pub code: FileErrorCode,
    pub path: Option<PathBuf>,
    pub message: String,
}

impl FileError {
    pub fn new(code: FileErrorCode, path: Option<PathBuf>, message: impl Into<String>) -> Self {
        Self {
            code,
            path,
            message: message.into(),
        }
    }

    pub fn from_io(path: &Path, error: &std::io::Error) -> Self {
        use std::io::ErrorKind;
        let code = match error.kind() {
            ErrorKind::NotFound => FileErrorCode::NotFound,
            ErrorKind::PermissionDenied => FileErrorCode::PermissionDenied,
            ErrorKind::NotADirectory => FileErrorCode::NotDirectory,
            ErrorKind::IsADirectory => FileErrorCode::IsDirectory,
            ErrorKind::InvalidData | ErrorKind::InvalidInput => FileErrorCode::Invalid,
            ErrorKind::Unsupported => FileErrorCode::NotSupported,
            _ => FileErrorCode::Unknown,
        };
        Self::new(code, Some(path.to_path_buf()), error.to_string())
    }
}

impl std::fmt::Display for FileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "file {:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for FileError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileKind {
    File,
    Directory,
    Symlink,
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirEntry {
    pub name: String,
    pub path: PathBuf,
    pub kind: FileKind,
    pub size: u64,
    pub mtime_ms: i64,
}

pub type FileByteStream =
    std::pin::Pin<Box<dyn futures::Stream<Item = Result<bytes::Bytes, FileError>> + Send>>;

/// Provider-bound search requests; no execution environment is required.
#[derive(Clone, Debug, Serialize)]
pub enum SearchRequest {
    Grep(GrepQuery),
    Find(FindQuery),
    List(ListQuery),
}

#[derive(Clone, Debug, Serialize)]
pub struct GrepQuery {
    pub root: PathBuf,
    pub pattern: String,
    pub glob: Option<String>,
    pub literal: bool,
    pub ignore_case: bool,
    pub context: usize,
    pub limit: usize,
    pub byte_cap: usize,
    pub cursor: Option<String>,
}
#[derive(Clone, Debug, Serialize)]
pub struct FindQuery {
    pub root: PathBuf,
    pub pattern: String,
    pub limit: usize,
    pub byte_cap: usize,
    pub cursor: Option<String>,
}
#[derive(Clone, Debug, Serialize)]
pub struct ListQuery {
    pub root: PathBuf,
    pub include_hidden: bool,
    pub limit: usize,
    pub byte_cap: usize,
    pub cursor: Option<String>,
}
#[derive(Clone, Debug)]
pub struct SearchPage {
    /// Opaque continuation for the same operation and query, if more output exists.
    pub next_cursor: Option<String>,
    pub lines: Vec<String>,
    pub matched: u64,
    pub has_more: bool,
    pub truncated_bytes: bool,
    pub truncated_lines: bool,
    /// Totals for rendered lines before the byte cap, if known exactly.
    pub output_totals: Option<(u64, u64)>,
}

use std::collections::BTreeMap;

use std::time::Duration;

/// Execution error codes reuse Pi's public vocabulary deliberately. `SpawnError`
/// and `ShellUnavailable` guarantee no process started. `Unknown` and
/// `CallbackError` mean the command outcome may be uncertain. `Timeout` and
/// `Aborted` report a known terminated outcome; adapters that cannot guarantee
/// termination must return `Unknown` instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionErrorCode {
    Aborted,
    Timeout,
    ShellUnavailable,
    SpawnError,
    CallbackError,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionError {
    pub code: ExecutionErrorCode,
    pub message: String,
    pub spill_path: Option<PathBuf>,
    #[serde(default)]
    pub partial_output: Option<String>,
    #[serde(default)]
    pub truncated: bool,
    #[serde(default)]
    pub truncation: Option<serde_json::Value>,
    #[serde(default)]
    pub last_line_bytes: usize,
}

impl ExecutionError {
    pub fn new(code: ExecutionErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            spill_path: None,
            partial_output: None,
            truncated: false,
            truncation: None,
            last_line_bytes: 0,
        }
    }
}

impl std::fmt::Display for ExecutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "execution {:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for ExecutionError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommandSpec {
    Shell { command: String },
    Argv { program: String, args: Vec<String> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecOptions {
    /// Backend-scoped stable identity for the same operation across retries.
    /// When supplied, an adapter must deduplicate the same key and operation,
    /// and document key scope and retention; if it cannot, it must refuse before
    /// starting a process. Callers must not reuse a key for a different operation.
    pub idempotency_key: Option<String>,
    pub cwd: Option<PathBuf>,
    pub env: BTreeMap<String, String>,
    pub inherit_env: bool,
    pub timeout: Option<Duration>,
    pub output: OutputMode,
    pub spill: SpillPolicy,
}

impl Default for ExecOptions {
    fn default() -> Self {
        Self {
            idempotency_key: None,
            cwd: None,
            env: BTreeMap::new(),
            inherit_env: true,
            timeout: None,
            output: OutputMode::Buffer,
            spill: SpillPolicy::default(),
        }
    }
}

#[derive(Clone)]
pub enum OutputMode {
    Buffer,
    Stream(OutputCallback),
}

impl std::fmt::Debug for OutputMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OutputMode::Buffer => f.write_str("Buffer"),
            OutputMode::Stream(_) => f.write_str("Stream(..)"),
        }
    }
}

impl PartialEq for OutputMode {
    fn eq(&self, other: &Self) -> bool {
        matches!((self, other), (OutputMode::Buffer, OutputMode::Buffer))
    }
}

impl Eq for OutputMode {}

pub type OutputCallback = Arc<dyn Fn(OutputChunk) + Send + Sync>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputChunk {
    pub stream: OutputStream,
    pub bytes: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutputStream {
    Stdout,
    Stderr,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpillPolicy {
    pub max_bytes: usize,
    pub max_lines: usize,
    /// Optional backend-scoped spill destination; None delegates placement to the backend.
    pub dir: Option<PathBuf>,
}

impl Default for SpillPolicy {
    fn default() -> Self {
        Self {
            max_bytes: 50 * 1024,
            max_lines: 2000,
            dir: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShellExecResult {
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub signal: Option<i32>,
    #[serde(default)]
    pub total_bytes: usize,
    #[serde(default)]
    pub full_output: Option<String>,
    /// Combined stdout/stderr in adapter arrival order.
    pub stdout: String,
    pub stderr: String,
    pub truncated: bool,
    pub spill_path: Option<PathBuf>,
    pub duration_ms: u64,
    /// Coding-agent-compatible bounded tail statistics, when captured by the adapter.
    #[serde(default)]
    pub truncation: Option<serde_json::Value>,
    #[serde(default)]
    pub last_line_bytes: usize,
}
