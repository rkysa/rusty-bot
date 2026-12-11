//! Optional handles to existing caller-owned resources. These interfaces do not
//! imply isolation or security: each adapter must document its own guarantees.
mod objects;
mod rich;
pub use objects::*;
pub use rich::*;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

/// Public, non-secret identity. Resolver keys and resource IDs must not contain
/// credentials, URLs or configuration; adapters define their own identifier syntax.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WorkspaceRef {
    pub resolver: String,
    pub resource_id: String,
}
impl WorkspaceRef {
    pub fn new(
        resolver: impl Into<String>,
        resource_id: impl Into<String>,
    ) -> Result<Self, WorkspaceError> {
        let value = Self {
            resolver: resolver.into(),
            resource_id: resource_id.into(),
        };
        value.validate()?;
        Ok(value)
    }
    pub fn validate(&self) -> Result<(), WorkspaceError> {
        fn valid(s: &str) -> bool {
            !s.is_empty()
                && s.len() <= 256
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':'))
        }
        if !valid(&self.resolver) || !valid(&self.resource_id) {
            return Err(WorkspaceError::InvalidReference);
        }
        Ok(())
    }
}
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum WorkspaceError {
    #[error("invalid workspace reference")]
    InvalidReference,
    #[error("workspace not found")]
    NotFound,
    #[error("workspace backend unavailable")]
    Unavailable,
    #[error("workspace operation cancelled")]
    Cancelled,
    #[error("workspace operation refused")]
    Refused,
}
pub type WorkspaceResult<T> = Result<T, WorkspaceError>;

/// Open the exact existing resource, never create a replacement. Cancellation
/// must be observed by implementations. Errors must not include credentials.
#[async_trait]
pub trait WorkspaceResolver: Send + Sync {
    async fn resolve(
        &self,
        reference: &WorkspaceRef,
        cancellation: CancellationToken,
    ) -> WorkspaceResult<Arc<dyn Workspace>>;
}
pub trait Workspace: Send + Sync {
    fn reference(&self) -> &WorkspaceRef;
    fn sandbox(&self) -> Option<Arc<dyn Sandbox>> {
        None
    }
    fn object_storage(&self) -> Option<Arc<dyn ObjectStorage>> {
        None
    }
}
/// Scoped paths are interpreted and enforced by the adapter, not this trait.
/// Reads/listing must refuse results exceeding the caller's bounds, not truncate.
/// Shell execution returns bounded output or an error; adapters define process
/// termination semantics on cancellation and must document isolation guarantees.
#[async_trait]
pub trait Sandbox: Send + Sync {
    /// Stream file chunks without buffering an entire file. Cancellation must be observed
    /// throughout the stream, including after it has been opened.
    async fn open_read(
        &self,
        path: &std::path::Path,
        _cancellation: CancellationToken,
    ) -> Result<FileByteStream, FileError> {
        Err(FileError::new(
            FileErrorCode::NotSupported,
            Some(path.to_path_buf()),
            "streaming reads are not supported",
        ))
    }
    /// Execute a structured bounded search; cursors are opaque and scoped to the
    /// identical query. Adapters own ignore rules and need not provide external tools.
    async fn search(
        &self,
        _request: SearchRequest,
        _cancellation: CancellationToken,
    ) -> Result<SearchPage, FileError> {
        Err(FileError::new(
            FileErrorCode::NotSupported,
            None,
            "search is not supported",
        ))
    }
    /// Create a directory within the adapter's scope. Repeating the same
    /// request must be idempotent, including when the directory already exists.
    async fn create_dir(
        &self,
        path: &std::path::Path,
        _recursive: bool,
        _cancellation: CancellationToken,
    ) -> Result<(), FileError> {
        Err(FileError::new(
            FileErrorCode::NotSupported,
            Some(path.to_path_buf()),
            "directory creation is not supported",
        ))
    }
    /// Write within the backend's scope. The key identifies the same operation
    /// across retries: a backend must deduplicate a retry with the same key and
    /// operation, and define the key's scope and retention. Callers must not use
    /// one key for different operations. Mutation errors follow FileErrorCode's
    /// side-effect taxonomy. This default refuses rather than falling back to the
    /// basic write method, which cannot preserve idempotency.
    async fn write_file(
        &self,
        path: &std::path::Path,
        _data: Vec<u8>,
        _idempotency_key: &str,
        _cancellation: CancellationToken,
    ) -> Result<(), FileError> {
        Err(FileError::new(
            FileErrorCode::NotSupported,
            Some(path.to_path_buf()),
            "rich writes are not supported",
        ))
    }
    /// Maximum size of a supported atomic streaming write. This capability
    /// is separate from buffered writes; there is no buffered fallback.
    fn stream_write_limit(&self) -> Option<u64> {
        None
    }
    /// Consume exactly `size` bytes through EOF and publish one whole file
    /// atomically. The idempotency and effect rules match `write_file`.
    async fn write_stream(
        &self,
        path: &std::path::Path,
        _size: u64,
        _chunks: FileByteStream,
        _idempotency_key: &str,
        _cancellation: CancellationToken,
    ) -> Result<(), FileError> {
        Err(FileError::new(
            FileErrorCode::NotSupported,
            Some(path.to_path_buf()),
            "streaming writes are not supported",
        ))
    }
    /// Rich execution is intentionally not adapted to the basic execute method:
    /// doing so would discard timeout, output, cancellation and spill semantics.
    async fn exec(
        &self,
        _spec: CommandSpec,
        _options: ExecOptions,
        _cancellation: CancellationToken,
    ) -> Result<ShellExecResult, ExecutionError> {
        Err(ExecutionError::new(
            ExecutionErrorCode::ShellUnavailable,
            "rich execution is not supported",
        ))
    }
    async fn read(
        &self,
        path: &str,
        max_bytes: usize,
        cancellation: CancellationToken,
    ) -> WorkspaceResult<Vec<u8>>;
    async fn write(
        &self,
        path: &str,
        data: Vec<u8>,
        cancellation: CancellationToken,
    ) -> WorkspaceResult<()>;
    async fn list(
        &self,
        path: &str,
        max_entries: usize,
        cancellation: CancellationToken,
    ) -> WorkspaceResult<Vec<String>>;
    async fn execute(
        &self,
        command: &str,
        max_output_bytes: usize,
        cancellation: CancellationToken,
    ) -> WorkspaceResult<ShellOutput>;
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShellOutput {
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}
/// Keys are opaque, not paths; no shell or directory semantics are implied.
/// The legacy `list` returns a bounded complete prefix listing or `Refused`.
/// The additive `list_page` is a separate capability; neither promises snapshot
/// consistency. All operations must respect caller bounds and cancellation.
#[async_trait]
pub trait ObjectStorage: Send + Sync {
    /// Fetch metadata without reading object data.
    async fn metadata(
        &self,
        _key: &str,
        _cancel: CancellationToken,
    ) -> ObjectResult<ObjectMetadata> {
        Err(ObjectError::Unsupported)
    }
    /// Page exact prefix matches. Cursors are opaque and valid only for the
    /// same resource and prefix. `None` means enumeration is complete; ordering
    /// and snapshot consistency are not promised. Enforce `request.limit`.
    async fn list_page(
        &self,
        _request: ObjectList,
        _cancel: CancellationToken,
    ) -> ObjectResult<ObjectPage> {
        Err(ObjectError::Unsupported)
    }
    /// Refuse advertised sizes above `max_bytes` before yielding data. Stream
    /// chunks of at most 64 KiB, check the byte bound throughout, and report
    /// errors rather than a successful partial read. Dropping the stream must
    /// release the read; cancellation applies for its full lifetime.
    async fn open_read(
        &self,
        _key: &str,
        _max_bytes: u64,
        _cancel: CancellationToken,
    ) -> ObjectResult<ObjectRead> {
        Err(ObjectError::Unsupported)
    }
    /// Write exactly `request.size` bytes from `chunks` and commit atomically
    /// under the given condition. Never expose a partial write. Conflict means
    /// the condition failed and no write occurred; loss of confirmation after a
    /// possible commit is `Uncertain`, not a retryable known failure. Abandon
    /// staging on cancellation/drop (or document backend expiry). No fallback
    /// to the unguarded legacy `put`.
    async fn commit_object(
        &self,
        _request: ObjectWrite,
        _chunks: ObjectStream,
        _cancel: CancellationToken,
    ) -> ObjectResult<ObjectMetadata> {
        Err(ObjectError::Unsupported)
    }
    /// Capabilities for large streaming copies. Implementations may use
    /// bounded staging (e.g., multipart parts or disk) but must not collect a
    /// file body in RAM. Ordinary bounded tool I/O retains its own limits.
    fn stream_write_limit(&self) -> Option<u64> {
        None
    }
    /// Same commit semantics as `commit_object`, with a bounded-memory
    /// implementation and a separately declared byte limit.
    async fn commit_stream(
        &self,
        _request: ObjectWrite,
        _chunks: ObjectStream,
        _cancel: CancellationToken,
    ) -> ObjectResult<ObjectMetadata> {
        Err(ObjectError::Unsupported)
    }
    async fn get(
        &self,
        key: &str,
        max_bytes: usize,
        cancellation: CancellationToken,
    ) -> WorkspaceResult<Vec<u8>>;
    async fn put(
        &self,
        key: &str,
        data: Vec<u8>,
        cancellation: CancellationToken,
    ) -> WorkspaceResult<()>;
    async fn list(
        &self,
        prefix: &str,
        max_entries: usize,
        cancellation: CancellationToken,
    ) -> WorkspaceResult<Vec<String>>;
    async fn delete(&self, key: &str, cancellation: CancellationToken) -> WorkspaceResult<()>;
}
pub struct ShellWorkspace {
    reference: WorkspaceRef,
    backend: Arc<dyn Sandbox>,
}
impl ShellWorkspace {
    pub fn new(reference: WorkspaceRef, backend: Arc<dyn Sandbox>) -> WorkspaceResult<Self> {
        reference.validate()?;
        Ok(Self { reference, backend })
    }
}
impl Workspace for ShellWorkspace {
    fn reference(&self) -> &WorkspaceRef {
        &self.reference
    }
    fn sandbox(&self) -> Option<Arc<dyn Sandbox>> {
        Some(self.backend.clone())
    }
}
pub struct ObjectWorkspace {
    reference: WorkspaceRef,
    backend: Arc<dyn ObjectStorage>,
}
impl ObjectWorkspace {
    pub fn new(reference: WorkspaceRef, backend: Arc<dyn ObjectStorage>) -> WorkspaceResult<Self> {
        reference.validate()?;
        Ok(Self { reference, backend })
    }
}
impl Workspace for ObjectWorkspace {
    fn reference(&self) -> &WorkspaceRef {
        &self.reference
    }
    fn object_storage(&self) -> Option<Arc<dyn ObjectStorage>> {
        Some(self.backend.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct FakeSandbox;
    #[async_trait]
    impl Sandbox for FakeSandbox {
        async fn read(
            &self,
            path: &str,
            _: usize,
            _: CancellationToken,
        ) -> WorkspaceResult<Vec<u8>> {
            Ok(path.as_bytes().to_vec())
        }
        async fn write(&self, _: &str, _: Vec<u8>, _: CancellationToken) -> WorkspaceResult<()> {
            Ok(())
        }
        async fn list(
            &self,
            _: &str,
            _: usize,
            _: CancellationToken,
        ) -> WorkspaceResult<Vec<String>> {
            Ok(vec![])
        }
        async fn execute(
            &self,
            _: &str,
            _: usize,
            _: CancellationToken,
        ) -> WorkspaceResult<ShellOutput> {
            Ok(ShellOutput {
                exit_code: 0,
                stdout: vec![],
                stderr: vec![],
            })
        }
    }
    // A distinct backend implementation, not merely a different resolver value.
    struct FixedSandbox;
    #[async_trait]
    impl Sandbox for FixedSandbox {
        async fn read(
            &self,
            path: &str,
            max_bytes: usize,
            cancellation: CancellationToken,
        ) -> WorkspaceResult<Vec<u8>> {
            if cancellation.is_cancelled() {
                return Err(WorkspaceError::Cancelled);
            }
            let contents = format!("fixed:{path}").into_bytes();
            if contents.len() > max_bytes {
                return Err(WorkspaceError::Refused);
            }
            Ok(contents)
        }
        async fn write(&self, _: &str, _: Vec<u8>, _: CancellationToken) -> WorkspaceResult<()> {
            Err(WorkspaceError::Refused)
        }
        async fn list(
            &self,
            _: &str,
            _: usize,
            _: CancellationToken,
        ) -> WorkspaceResult<Vec<String>> {
            Err(WorkspaceError::Refused)
        }
        async fn execute(
            &self,
            _: &str,
            _: usize,
            _: CancellationToken,
        ) -> WorkspaceResult<ShellOutput> {
            Err(WorkspaceError::Refused)
        }
    }
    struct FakeShellResolver {
        workspace: Arc<dyn Workspace>,
    }
    #[async_trait]
    impl WorkspaceResolver for FakeShellResolver {
        async fn resolve(
            &self,
            reference: &WorkspaceRef,
            cancellation: CancellationToken,
        ) -> WorkspaceResult<Arc<dyn Workspace>> {
            if cancellation.is_cancelled() {
                return Err(WorkspaceError::Cancelled);
            }
            if self.workspace.reference() != reference {
                return Err(WorkspaceError::NotFound);
            }
            Ok(self.workspace.clone())
        }
    }
    struct FakeObjects;
    #[async_trait]
    impl ObjectStorage for FakeObjects {
        async fn get(&self, key: &str, _: usize, _: CancellationToken) -> WorkspaceResult<Vec<u8>> {
            Ok(key.as_bytes().to_vec())
        }
        async fn put(&self, _: &str, _: Vec<u8>, _: CancellationToken) -> WorkspaceResult<()> {
            Ok(())
        }
        async fn list(
            &self,
            _: &str,
            _: usize,
            _: CancellationToken,
        ) -> WorkspaceResult<Vec<String>> {
            Ok(vec![])
        }
        async fn delete(&self, _: &str, _: CancellationToken) -> WorkspaceResult<()> {
            Ok(())
        }
    }
    #[tokio::test]
    async fn legacy_objects_do_not_implicitly_offer_rich_capabilities() {
        let backend = FakeObjects;
        let cancel = CancellationToken::new();
        assert_eq!(backend.get("key", 3, cancel.clone()).await.unwrap(), b"key");
        assert_eq!(
            backend.metadata("key", cancel.clone()).await,
            Err(ObjectError::Unsupported)
        );
        assert_eq!(
            backend.open_read("key", 3, cancel.clone()).await.err(),
            Some(ObjectError::Unsupported)
        );
        assert_eq!(
            backend
                .list_page(
                    ObjectList {
                        prefix: String::new(),
                        limit: 1,
                        cursor: None
                    },
                    cancel.clone()
                )
                .await,
            Err(ObjectError::Unsupported)
        );
        let write = ObjectWrite {
            key: "key".into(),
            size: 0,
            content_type: None,
            condition: ObjectWriteCondition::Create,
        };
        assert_eq!(
            backend
                .commit_object(write, Box::pin(futures::stream::empty()), cancel)
                .await,
            Err(ObjectError::Unsupported)
        );
    }

    #[tokio::test]
    async fn rich_capabilities_refuse_by_default() {
        let backend = FakeSandbox;
        let cancel = CancellationToken::new();
        let path = std::path::Path::new("scoped");
        assert_eq!(
            backend
                .open_read(path, cancel.clone())
                .await
                .err()
                .unwrap()
                .code,
            FileErrorCode::NotSupported
        );
        assert_eq!(
            backend
                .search(
                    SearchRequest::List(ListQuery {
                        root: path.into(),
                        include_hidden: true,
                        limit: 10,
                        byte_cap: 100,
                        cursor: None
                    }),
                    cancel.clone()
                )
                .await
                .unwrap_err()
                .code,
            FileErrorCode::NotSupported
        );
        assert_eq!(
            backend
                .create_dir(path, true, cancel.clone())
                .await
                .unwrap_err()
                .code,
            FileErrorCode::NotSupported
        );
        assert_eq!(
            backend
                .write_file(path, b"data".to_vec(), "key", cancel.clone())
                .await
                .unwrap_err()
                .code,
            FileErrorCode::NotSupported
        );
        assert_eq!(
            backend
                .exec(
                    CommandSpec::Shell {
                        command: "ignored".into()
                    },
                    ExecOptions::default(),
                    cancel
                )
                .await
                .unwrap_err()
                .code,
            ExecutionErrorCode::ShellUnavailable
        );
        assert_eq!(SpillPolicy::default().dir, None);
    }
    #[test]
    fn identity_roundtrips() {
        let id = WorkspaceRef::new("shell", "resource-1").unwrap();
        assert_eq!(
            serde_json::from_str::<WorkspaceRef>(&serde_json::to_string(&id).unwrap()).unwrap(),
            id
        );
    }
    #[test]
    fn invalid_identity_is_refused() {
        for (resolver, id) in [
            ("", "x"),
            (" ", "x"),
            ("s", "https://example"),
            ("s", "a/b"),
            ("s", "x y"),
        ] {
            assert!(WorkspaceRef::new(resolver, id).is_err());
        }
        assert!(WorkspaceRef::new("s", "x".repeat(257)).is_err());
    }
    #[tokio::test]
    async fn shell_wrapper_delegates() {
        let id = WorkspaceRef::new("shell", "one").unwrap();
        let w = ShellWorkspace::new(id.clone(), Arc::new(FakeSandbox)).unwrap();
        assert_eq!(w.reference(), &id);
        assert!(w.object_storage().is_none());
        assert_eq!(
            w.sandbox()
                .unwrap()
                .read("a/b", 20, CancellationToken::new())
                .await
                .unwrap(),
            b"a/b"
        );
    }
    #[tokio::test]
    async fn resolvers_open_interchangeable_shell_backends() {
        let id = WorkspaceRef::new("shell", "one").unwrap();
        let resolvers: Vec<Box<dyn WorkspaceResolver>> = vec![
            Box::new(FakeShellResolver {
                workspace: Arc::new(
                    ShellWorkspace::new(id.clone(), Arc::new(FakeSandbox)).unwrap(),
                ),
            }),
            Box::new(FakeShellResolver {
                workspace: Arc::new(
                    ShellWorkspace::new(id.clone(), Arc::new(FixedSandbox)).unwrap(),
                ),
            }),
        ];
        let mut results = Vec::new();
        for resolver in resolvers {
            let workspace = resolver
                .resolve(&id, CancellationToken::new())
                .await
                .unwrap();
            assert_eq!(workspace.reference(), &id);
            results.push(
                workspace
                    .sandbox()
                    .unwrap()
                    .read("a/b", 20, CancellationToken::new())
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(results, vec![b"a/b".to_vec(), b"fixed:a/b".to_vec()]);
    }
    #[tokio::test]
    async fn object_wrapper_delegates_opaque_keys() {
        let id = WorkspaceRef::new("object", "one").unwrap();
        let w = ObjectWorkspace::new(id.clone(), Arc::new(FakeObjects)).unwrap();
        assert_eq!(w.reference(), &id);
        assert!(w.sandbox().is_none());
        assert_eq!(
            w.object_storage()
                .unwrap()
                .get("../opaque/key", 20, CancellationToken::new())
                .await
                .unwrap(),
            b"../opaque/key"
        );
    }
}
