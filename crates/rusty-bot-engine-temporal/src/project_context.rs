//! Trusted application-supplied instructions for a session's immutable initial context.
use crate::config_source::{LoadFailure, LocalFileError, bounded_load, read_local_text};
use crate::{ChatHistory, ConversationMessage, EngineResult, HistoryEntry};
use rusty_bot_workspace::{Workspace, WorkspaceError};
use std::{fmt, path::PathBuf, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

const ENTRY_ID: &str = "project-context";
/// Transfer ceiling for buffered workspace reads. Does not apply to trusted
/// local files, inline text, or custom providers.
pub const MAX_PROJECT_CONTEXT_BYTES: usize = 64 * 1024 * 1024;
const LOAD_TIMEOUT: Duration = Duration::from_secs(10);

/// Application-owned source of system instructions, independent of the agent's workspace.
#[async_trait::async_trait]
pub trait ProjectContextProvider: Send + Sync {
    /// Return instructions for a session start (including repeated starts).
    /// Called before session creation, never during resume or Workflow replay.
    /// Use a read-only, nonblocking implementation that observes cancellation.
    /// The SDK validates the returned text; the model's context budget still applies.
    async fn load_instructions(
        &self,
        session_id: &str,
        cancellation: CancellationToken,
    ) -> Result<String, ProjectContextProviderError>;
}

/// Safe to expose to a caller. Do not include credentials, locators or instruction text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProjectContextProviderError {
    Unavailable,
    NotFound,
    TooLarge,
    InvalidText,
    NotRegularFile,
}

impl fmt::Display for ProjectContextProviderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unavailable => "project context could not be read",
            Self::NotFound => "project context not found",
            Self::TooLarge => "project context exceeds the source transfer limit",
            Self::InvalidText => "project context must be UTF-8 text",
            Self::NotRegularFile => "project context must be a regular file, not a symlink",
        })
    }
}

impl std::error::Error for ProjectContextProviderError {}

/// Reads one explicitly configured local file on the SDK client's host.
#[derive(Clone)]
pub struct LocalProjectContextProvider(PathBuf);

impl LocalProjectContextProvider {
    /// Relative paths are resolved against the client's working directory at session start.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self(path.into())
    }
}

#[async_trait::async_trait]
impl ProjectContextProvider for LocalProjectContextProvider {
    async fn load_instructions(
        &self,
        _: &str,
        cancellation: CancellationToken,
    ) -> Result<String, ProjectContextProviderError> {
        use ProjectContextProviderError as E;
        if cancellation.is_cancelled() {
            return Err(E::Unavailable);
        }
        read_local_text(&self.0).await.map_err(|error| match error {
            LocalFileError::NotFound => E::NotFound,
            LocalFileError::Unreadable => E::Unavailable,
            LocalFileError::NotRegular => E::NotRegularFile,
            LocalFileError::InvalidUtf8 => E::InvalidText,
        })
    }
}

/// Exact source for one trusted instruction document, such as `AGENTS.md`.
/// Use [`crate::Engine::with_project_context`] to register it. Constructors do not do I/O.
/// The application decides which document is trusted enough to become system instructions.
#[derive(Clone)]
pub struct ProjectContext(Source);

#[derive(Clone)]
enum Source {
    Provider(Arc<dyn ProjectContextProvider>),
    Text(Arc<str>),
    SandboxFile(String),
    ObjectKey(String),
}

impl ProjectContext {
    /// An explicit regular file on the SDK client's host, not in a remote workspace.
    /// Relative paths are relative to the client's working directory at session start.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self::from_provider(Arc::new(LocalProjectContextProvider::new(path)))
    }

    /// Inline system instructions, validated at session start like a file.
    pub fn text(instructions: impl Into<String>) -> Self {
        Self(Source::Text(instructions.into().into()))
    }

    pub(crate) fn from_provider(provider: Arc<dyn ProjectContextProvider>) -> Self {
        Self(Source::Provider(provider))
    }

    /// A relative slash-separated file path in the configured sandbox workspace.
    pub fn sandbox_file(path: impl Into<String>) -> Self {
        Self(Source::SandboxFile(path.into()))
    }

    /// An exact object key in the configured object-storage workspace.
    pub fn object_key(key: impl Into<String>) -> Self {
        Self(Source::ObjectKey(key.into()))
    }

    pub(crate) async fn add_to_history(
        &self,
        session_id: &str,
        history: &mut ChatHistory,
        workspace: Option<&dyn Workspace>,
    ) -> EngineResult<()> {
        if history.entries.iter().any(|entry| entry.id == ENTRY_ID) {
            return Err("initial history already uses the project-context entry ID".into());
        }
        let text = bounded_load(LOAD_TIMEOUT, |cancel| {
            self.read(session_id, workspace, cancel)
        })
        .await
        .map_err(|failure| match failure {
            LoadFailure::Timeout => "project context read timed out",
            LoadFailure::Panicked => "project context provider failed",
        })??;
        if text.trim_start_matches('\u{feff}').trim().is_empty() || text.contains('\0') {
            return Err("project context must be nonblank text without NUL bytes".into());
        }
        // Keep the application's leading system instructions and entry IDs intact,
        // and place the project context before any conversation messages.
        let index = history
            .entries
            .iter()
            .take_while(|entry| matches!(entry.message, ConversationMessage::System { .. }))
            .count();
        history.entries.insert(
            index,
            HistoryEntry::completed(ENTRY_ID, ConversationMessage::system(text)),
        );
        Ok(())
    }

    async fn read(
        &self,
        session_id: &str,
        workspace: Option<&dyn Workspace>,
        cancel: CancellationToken,
    ) -> EngineResult<String> {
        let bytes = match &self.0 {
            Source::Provider(provider) => {
                return Ok(provider.load_instructions(session_id, cancel).await?);
            }
            Source::Text(text) => return Ok(text.to_string()),
            Source::SandboxFile(path) => {
                if !valid_locator(path)
                    || path.contains(['\\', ':'])
                    || path.split('/').any(|part| matches!(part, "" | "." | ".."))
                {
                    return Err("project context requires a relative sandbox file path".into());
                }
                let sandbox = workspace
                    .and_then(Workspace::sandbox)
                    .ok_or("project context requires a sandbox workspace")?;
                sandbox
                    .read(path, MAX_PROJECT_CONTEXT_BYTES, cancel)
                    .await
                    .map_err(workspace_error)?
            }
            Source::ObjectKey(key) => {
                if !valid_locator(key) {
                    return Err("invalid project context object key".into());
                }
                let store = workspace
                    .and_then(Workspace::object_storage)
                    .ok_or("project context requires an object-storage workspace")?;
                store
                    .get(key, MAX_PROJECT_CONTEXT_BYTES, cancel)
                    .await
                    .map_err(workspace_error)?
            }
        };
        check_size(bytes.len())?;
        Ok(String::from_utf8(bytes).map_err(|_| ProjectContextProviderError::InvalidText)?)
    }
}

fn check_size(bytes: usize) -> Result<(), ProjectContextProviderError> {
    if bytes > MAX_PROJECT_CONTEXT_BYTES {
        return Err(ProjectContextProviderError::TooLarge);
    }
    Ok(())
}

fn valid_locator(locator: &str) -> bool {
    !locator.is_empty() && locator.len() <= 1024 && !locator.chars().any(char::is_control)
}

fn workspace_error(error: WorkspaceError) -> &'static str {
    match error {
        WorkspaceError::NotFound => "project context not found",
        WorkspaceError::Refused => "project context read refused by the workspace",
        _ => "project context could not be read from the workspace",
    }
}

#[cfg(test)]
#[path = "project_context_tests.rs"]
mod tests;
