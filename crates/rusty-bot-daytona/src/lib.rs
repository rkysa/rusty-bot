//! Daytona existing-sandbox adapter. See README for the deliberately limited contract.
use async_trait::async_trait;
use futures::StreamExt;
use rusty_bot_workspace::*;
use rusty_daytona::{
    DaytonaClient as SdkClient, Error as SdkError, PreparedFilesystem, PreparedToolbox,
    SandboxState,
};
use serde::Deserialize;
use std::{
    path::{Component, Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use url::Url;

mod listing;
mod process;
mod search;

const MAX_METADATA: usize = 4 * 1024 * 1024;
const MAX_DOWNLOAD: usize = 64 * 1024 * 1024;

/// Credentials and explicit trusted toolbox origins are injected by the caller.
/// Debug intentionally omits all values, including URLs and credentials.
#[derive(Clone)]
pub struct DaytonaConfig {
    pub api_key: String,
    pub control_plane: Url,
    /// Exact scheme/host/port origins. Wildcards and redirects are never allowed.
    pub trusted_toolbox_origins: Vec<Url>,
    /// Default base for relative paths. Not a security boundary.
    pub root: PathBuf,
    /// Private, persistent absolute sandbox directory for operation claims/results.
    pub ledger_root: PathBuf,
    pub timeout: Duration,
}
impl std::fmt::Debug for DaytonaConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DaytonaConfig([redacted])")
    }
}

#[derive(Clone)]
pub struct DaytonaClient {
    sdk: SdkClient,
    config: Arc<DaytonaConfig>,
}
impl std::fmt::Debug for DaytonaClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DaytonaClient([redacted])")
    }
}
fn safe_url(url: &Url) -> bool {
    let host = url.host_str().unwrap_or("");
    let loopback = host == "127.0.0.1" || host == "[::1]";
    (url.scheme() == "https" || (url.scheme() == "http" && loopback))
        && !host.is_empty()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
}
fn resolve_path(root: &Path, path: &Path) -> Option<String> {
    if root.to_str()?.contains('\0') || path.to_str()?.contains('\0') {
        return None;
    }
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        root.join(path)
    };
    let mut parts = Vec::new();
    for c in joined.components() {
        match c {
            Component::RootDir => {}
            Component::CurDir => {}
            Component::Normal(s) => parts.push(s.to_str()?),
            _ => return None,
        }
    }
    if !joined.is_absolute() {
        return None;
    }
    Some(format!("/{}", parts.join("/")))
}
impl DaytonaClient {
    pub fn new(config: DaytonaConfig) -> WorkspaceResult<Self> {
        if config.api_key.is_empty()
            || !safe_url(&config.control_plane)
            || !(Duration::from_millis(1)..=Duration::from_secs(300)).contains(&config.timeout)
            || config.trusted_toolbox_origins.is_empty()
            || resolve_path(Path::new("/"), &config.root).is_none()
            || !config.root.is_absolute()
            || !config.ledger_root.is_absolute()
            || resolve_path(Path::new("/"), &config.ledger_root).is_none()
            || config.ledger_root == Path::new("/")
            || config
                .trusted_toolbox_origins
                .iter()
                .any(|u| !safe_url(u) || u.path() != "/")
        {
            return Err(WorkspaceError::Refused);
        }
        let mut config = config;
        let sdk = SdkClient::new(rusty_daytona::DaytonaConfig {
            api_key: Some(std::mem::take(&mut config.api_key)),
            api_url: Some(config.control_plane.to_string()),
        })
        .map_err(|_| WorkspaceError::Refused)?;
        config.root = PathBuf::from(
            resolve_path(Path::new("/"), &config.root).ok_or(WorkspaceError::Refused)?,
        );
        config.ledger_root = PathBuf::from(
            resolve_path(Path::new("/"), &config.ledger_root).ok_or(WorkspaceError::Refused)?,
        );
        if config.ledger_root == Path::new("/") {
            return Err(WorkspaceError::Refused);
        }
        Ok(Self {
            sdk,
            config: Arc::new(config),
        })
    }
    /// Reconnect to an exact running sandbox; never creates, starts or deletes it.
    pub async fn connect(
        &self,
        id: &str,
        cancel: CancellationToken,
    ) -> WorkspaceResult<DaytonaSandbox> {
        WorkspaceRef::new("daytona", id)?;
        if id == "." || id == ".." {
            return Err(WorkspaceError::InvalidReference);
        }
        let record = sdk_call(self.config.timeout, &cancel, self.sdk.get_sandbox(id))
            .await
            .map_err(|code| match code {
                FileErrorCode::Aborted => WorkspaceError::Cancelled,
                FileErrorCode::NotFound => WorkspaceError::NotFound,
                FileErrorCode::Invalid => WorkspaceError::InvalidReference,
                _ => WorkspaceError::Unavailable,
            })?;
        if record.id != id {
            return Err(WorkspaceError::Refused);
        }
        match record.state {
            SandboxState::Started => {}
            SandboxState::Destroyed => return Err(WorkspaceError::NotFound),
            _ => return Err(WorkspaceError::Unavailable),
        }
        if !record
            .extra
            .get("toolbox_proxy_url")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|url| self.trusts_toolbox(url))
        {
            return Err(WorkspaceError::Refused);
        }
        Ok(DaytonaSandbox {
            client: self.clone(),
            id: id.to_owned(),
        })
    }

    fn trusts_toolbox(&self, endpoint: &str) -> bool {
        Url::parse(endpoint).is_ok_and(|url| {
            safe_url(&url)
                && self
                    .config
                    .trusted_toolbox_origins
                    .iter()
                    .any(|trusted| url.origin() == trusted.origin())
        })
    }
}

/// Resolver is bound to one explicit reference and rejects any other identity.
pub struct DaytonaResolver {
    client: DaytonaClient,
    reference: WorkspaceRef,
}
impl DaytonaResolver {
    pub fn new(client: DaytonaClient, reference: WorkspaceRef) -> WorkspaceResult<Self> {
        reference.validate()?;
        Ok(Self { client, reference })
    }
}
#[async_trait]
impl WorkspaceResolver for DaytonaResolver {
    async fn resolve(
        &self,
        reference: &WorkspaceRef,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Arc<dyn Workspace>> {
        reference.validate()?;
        if reference != &self.reference {
            return Err(WorkspaceError::NotFound);
        }
        let sandbox = self.client.connect(&reference.resource_id, cancel).await?;
        Ok(Arc::new(ShellWorkspace::new(
            reference.clone(),
            Arc::new(sandbox),
        )?))
    }
}
#[derive(Clone)]
pub struct DaytonaSandbox {
    client: DaytonaClient,
    id: String,
}
impl std::fmt::Debug for DaytonaSandbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DaytonaSandbox([redacted])")
    }
}
fn file_err(code: FileErrorCode, path: &Path) -> FileError {
    FileError::new(code, Some(path.into()), "Daytona file operation failed")
}
fn sdk_error(error: SdkError) -> FileErrorCode {
    match error {
        SdkError::HttpStatus { status: 404 } => FileErrorCode::NotFound,
        SdkError::HttpStatus { status: 401 | 403 } => FileErrorCode::PermissionDenied,
        SdkError::InvalidConfig | SdkError::InvalidSandboxId | SdkError::ResponseTooLarge => {
            FileErrorCode::Invalid
        }
        _ => FileErrorCode::Unknown,
    }
}

async fn sdk_call<T>(
    timeout: Duration,
    cancel: &CancellationToken,
    operation: impl std::future::Future<Output = Result<T, SdkError>>,
) -> Result<T, FileErrorCode> {
    bounded(timeout, cancel, async {
        operation.await.map_err(sdk_error)
    })
    .await
}

async fn bounded<T>(
    timeout: Duration,
    cancel: &CancellationToken,
    operation: impl std::future::Future<Output = Result<T, FileErrorCode>>,
) -> Result<T, FileErrorCode> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(FileErrorCode::Aborted),
        result = tokio::time::timeout(timeout, operation) => {
            result.map_err(|_| FileErrorCode::Unknown)?
        }
    }
}
impl DaytonaSandbox {
    fn path(&self, path: &Path) -> Result<String, FileError> {
        resolve_path(&self.client.config.root, path)
            .ok_or_else(|| file_err(FileErrorCode::Invalid, path))
    }
    async fn filesystem(
        &self,
        cancel: &CancellationToken,
    ) -> Result<PreparedFilesystem, FileErrorCode> {
        let fs = sdk_call(
            self.client.config.timeout,
            cancel,
            self.client.sdk.prepare_filesystem(&self.id),
        )
        .await?;
        if !self.client.trusts_toolbox(fs.endpoint()) {
            return Err(FileErrorCode::PermissionDenied);
        }
        Ok(fs)
    }

    async fn toolbox(&self, cancel: &CancellationToken) -> Result<PreparedToolbox, FileErrorCode> {
        let toolbox = sdk_call(
            self.client.config.timeout,
            cancel,
            self.client.sdk.prepare_toolbox(&self.id),
        )
        .await?;
        if !self.client.trusts_toolbox(toolbox.endpoint()) {
            return Err(FileErrorCode::PermissionDenied);
        }
        Ok(toolbox)
    }
}
#[async_trait]
impl Sandbox for DaytonaSandbox {
    async fn open_read(
        &self,
        path: &Path,
        cancel: CancellationToken,
    ) -> Result<FileByteStream, FileError> {
        let resolved = self.path(path)?;
        let timeout = self.client.config.timeout;
        let fs = self
            .filesystem(&cancel)
            .await
            .map_err(|code| file_err(code, path))?;
        let source = sdk_call(
            timeout,
            &cancel,
            fs.open_download_stream_with_timeout(&resolved, MAX_DOWNLOAD, timeout),
        )
        .await
        .map_err(|code| file_err(code, path))?;
        let stream = futures::stream::unfold(
            (Some(source), cancel, path.to_path_buf()),
            |(source, cancel, path)| async move {
                let mut source = source?;
                let result = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(FileErrorCode::Aborted),
                    result = source.next_chunk() => result.map_err(sdk_error),
                };
                match result {
                    Ok(Some(chunk)) => Some((Ok(chunk), (Some(source), cancel, path))),
                    Ok(None) => None,
                    Err(code) => Some((Err(file_err(code, &path)), (None, cancel, path))),
                }
            },
        );
        Ok(Box::pin(stream))
    }
    async fn create_dir(
        &self,
        path: &Path,
        recursive: bool,
        cancel: CancellationToken,
    ) -> Result<(), FileError> {
        if !recursive {
            return Err(file_err(FileErrorCode::NotSupported, path));
        }
        let resolved = self.path(path)?;
        let fs = self
            .filesystem(&cancel)
            .await
            .map_err(|code| file_err(code, path))?;
        sdk_call(
            self.client.config.timeout,
            &cancel,
            fs.mkdir_with_mode(&resolved, "0755"),
        )
        .await
        .map_err(|_| file_err(FileErrorCode::Unknown, path))
    }
    async fn exec(
        &self,
        spec: CommandSpec,
        options: ExecOptions,
        cancel: CancellationToken,
    ) -> Result<ShellExecResult, ExecutionError> {
        self.durable_exec(spec, options, cancel).await
    }
    async fn write_file(
        &self,
        path: &Path,
        data: Vec<u8>,
        idempotency_key: &str,
        cancel: CancellationToken,
    ) -> Result<(), FileError> {
        self.durable_write(path, data, idempotency_key, cancel)
            .await
    }
    fn stream_write_limit(&self) -> Option<u64> {
        Some(process::MAX_UPLOAD as u64)
    }
    async fn write_stream(
        &self,
        path: &Path,
        size: u64,
        chunks: FileByteStream,
        idempotency_key: &str,
        cancel: CancellationToken,
    ) -> Result<(), FileError> {
        self.durable_stream_write(path, size, chunks, idempotency_key, cancel)
            .await
    }
    async fn search(
        &self,
        request: SearchRequest,
        cancel: CancellationToken,
    ) -> Result<SearchPage, FileError> {
        let q = match request {
            SearchRequest::List(q) => q,
            other => return self.remote_search(other, cancel).await,
        };
        self.list_search(q, &cancel).await
    }
    async fn read(
        &self,
        path: &str,
        max_bytes: usize,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Vec<u8>> {
        let mut stream = self
            .open_read(Path::new(path), cancel)
            .await
            .map_err(workspace_file_error)?;
        let mut data = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(workspace_file_error)?;
            if chunk.len() > max_bytes.saturating_sub(data.len()) {
                return Err(WorkspaceError::Refused);
            }
            data.extend_from_slice(&chunk);
        }
        Ok(data)
    }
    async fn write(
        &self,
        path: &str,
        data: Vec<u8>,
        cancel: CancellationToken,
    ) -> WorkspaceResult<()> {
        self.durable_write(
            Path::new(path),
            data,
            &uuid::Uuid::new_v4().to_string(),
            cancel,
        )
        .await
        .map_err(workspace_file_error)
    }
    async fn list(
        &self,
        path: &str,
        max_entries: usize,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Vec<String>> {
        self.list_complete(path, max_entries, &cancel)
            .await
            .map_err(workspace_file_error)
    }
    async fn execute(
        &self,
        command: &str,
        max_output_bytes: usize,
        cancel: CancellationToken,
    ) -> WorkspaceResult<ShellOutput> {
        if max_output_bytes == 0 || max_output_bytes > 512 * 1024 {
            return Err(WorkspaceError::Refused);
        }
        let mut options = ExecOptions::default();
        options.spill.max_bytes = max_output_bytes;
        let output = Arc::new(std::sync::Mutex::new((Vec::new(), Vec::new())));
        let capture = output.clone();
        options.output = OutputMode::Stream(Arc::new(move |chunk| {
            let mut out = capture.lock().unwrap();
            let used = out.0.len().saturating_add(out.1.len());
            if chunk.bytes.len() <= max_output_bytes.saturating_sub(used) {
                match chunk.stream {
                    OutputStream::Stdout => out.0.extend_from_slice(&chunk.bytes),
                    OutputStream::Stderr => out.1.extend_from_slice(&chunk.bytes),
                }
            }
        }));
        let result = self
            .durable_exec(
                CommandSpec::Shell {
                    command: command.to_owned(),
                },
                options,
                cancel,
            )
            .await
            .map_err(|e| match e.code {
                ExecutionErrorCode::Aborted => WorkspaceError::Cancelled,
                ExecutionErrorCode::ShellUnavailable | ExecutionErrorCode::SpawnError => {
                    WorkspaceError::Refused
                }
                _ => WorkspaceError::Unavailable,
            })?;
        // Rich execution truncation also accounts for rendered UTF-8 and line
        // limits. Basic execution promises raw bytes, so only its raw cap applies.
        if result.total_bytes > max_output_bytes {
            return Err(WorkspaceError::Refused);
        }
        let (stdout, stderr) = output.lock().unwrap().clone();
        if stdout.len().saturating_add(stderr.len()) != result.total_bytes {
            return Err(WorkspaceError::Unavailable);
        }
        Ok(ShellOutput {
            exit_code: result.exit_code.ok_or(WorkspaceError::Unavailable)?,
            stdout,
            stderr,
        })
    }
}
fn workspace_file_error(error: FileError) -> WorkspaceError {
    match error.code {
        FileErrorCode::NotFound => WorkspaceError::NotFound,
        FileErrorCode::Aborted => WorkspaceError::Cancelled,
        FileErrorCode::Invalid | FileErrorCode::NotSupported => WorkspaceError::Refused,
        _ => WorkspaceError::Unavailable,
    }
}

#[cfg(test)]
mod sdk_tests;
#[cfg(test)]
mod test_support;
