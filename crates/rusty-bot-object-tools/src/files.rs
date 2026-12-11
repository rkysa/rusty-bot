//! A logical file view over exact object keys. No filesystem or mount is used;
//! paths are translated only at this adapter boundary.
use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use rusty_bot_durable_tool::ToolContext;
use rusty_bot_file_tools::{safe_file_error, FileBackend, MutationError, OpenFile, WriteMode};
use rusty_bot_objects::{
    chunks_from_bytes, IoBudget, ObjectError, ObjectList, ObjectMetadata, ObjectResult,
    ObjectWrite, ObjectWriteCondition, Objects, MAX_KEY_BYTES, MAX_OBJECT_BYTES,
};
use rusty_bot_workspace::{FileError, FileErrorCode, SearchPage, SearchRequest, WorkspaceRef};
use std::{path::Path, time::Duration};
use tokio_util::sync::CancellationToken;

pub(crate) struct ObjectFiles {
    pub objects: Objects,
    pub budget: IoBudget,
    pub scope: WorkspaceRef,
}

impl ObjectFiles {
    pub fn from_context(context: &ToolContext) -> ObjectResult<Self> {
        let workspace = context.workspace.as_ref().ok_or(ObjectError::Unsupported)?;
        let storage = workspace.object_storage().ok_or(ObjectError::Unsupported)?;
        Ok(Self {
            objects: Objects::new(storage),
            budget: IoBudget::new(Duration::from_secs(15), context.cancellation.clone())?,
            scope: workspace.reference().clone(),
        })
    }

    pub async fn metadata(&self, key: &str) -> ObjectResult<Option<ObjectMetadata>> {
        if key.len() > MAX_KEY_BYTES {
            return Ok(None);
        }
        match self.objects.metadata(key, &self.budget).await {
            Ok(meta) => Ok(Some(meta)),
            Err(ObjectError::NotFound) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(super) async fn has_descendant(&self, key: &str) -> ObjectResult<bool> {
        Ok(self.first_descendant(key).await?.is_some())
    }

    pub(super) async fn first_descendant(&self, key: &str) -> ObjectResult<Option<String>> {
        let prefix = directory_prefix(key);
        if prefix.len() > MAX_KEY_BYTES {
            return Ok(None);
        }
        let mut cursor = None;
        // Usually the first key is valid. Skip non-addressable keys without mistaking
        // an empty provider page for EOF. I/O is deadline- and cancellation-bound.
        loop {
            let page = self
                .objects
                .list_page(
                    ObjectList {
                        prefix: prefix.clone(),
                        limit: rusty_bot_objects::MAX_PAGE_ENTRIES,
                        cursor,
                    },
                    &self.budget,
                )
                .await?;
            if let Some(entry) = page
                .entries
                .into_iter()
                .find(|e| super::discovery::logical_entry(e).is_some())
            {
                return Ok(Some(entry.key));
            }
            cursor = page.next_cursor;
            if cursor.is_none() {
                return Ok(None);
            }
        }
    }

    pub async fn require_parents(&self, key: &str, path: &Path) -> Result<(), FileError> {
        for (index, _) in key.match_indices('/') {
            self.require_directory(&key[..index], path).await?;
        }
        Ok(())
    }

    async fn require_directory(&self, key: &str, path: &Path) -> Result<(), FileError> {
        if !key.is_empty()
            && self
                .metadata(key)
                .await
                .map_err(|error| file_error(error, path))?
                .is_some()
        {
            return Err(safe_file_error(FileErrorCode::NotDirectory, path));
        }
        Ok(())
    }
}

/// Accept relative paths and logical absolute paths rooted in this workspace.
/// Parent traversal, nonportable separators and control characters aren't
/// valid in this view, but the underlying ObjectStorage keys are unchanged.
pub(crate) fn file_key(path: &Path) -> Result<String, FileError> {
    let text = path
        .to_str()
        .ok_or_else(|| safe_file_error(FileErrorCode::Invalid, path))?;
    if text.len() > MAX_KEY_BYTES + 1 || text.contains('\\') || text.chars().any(char::is_control) {
        return Err(safe_file_error(FileErrorCode::Invalid, path));
    }
    let mut parts = Vec::new();
    for part in text.split('/') {
        match part {
            "" | "." => (),
            ".." => return Err(safe_file_error(FileErrorCode::Invalid, path)),
            _ => parts.push(part),
        }
    }
    let key = parts.join("/");
    if key.len() > MAX_KEY_BYTES || parts.len() > 64 {
        return Err(safe_file_error(FileErrorCode::Invalid, path));
    }
    Ok(key)
}

pub(crate) fn directory_prefix(key: &str) -> String {
    if key.is_empty() {
        String::new()
    } else {
        format!("{key}/")
    }
}

pub(crate) fn file_error(error: ObjectError, path: &Path) -> FileError {
    let (code, reason) = match error {
        ObjectError::Conflict => (
            FileErrorCode::Invalid,
            Some("file changed concurrently; read it again before writing"),
        ),
        ObjectError::Limit => (
            FileErrorCode::Invalid,
            Some("file operation exceeded its limit; narrow the path or query"),
        ),
        ObjectError::Timeout => (
            FileErrorCode::Unknown,
            Some("object file operation timed out"),
        ),
        ObjectError::NotFound => (FileErrorCode::NotFound, None),
        ObjectError::Cancelled => (FileErrorCode::Aborted, None),
        ObjectError::Unsupported => (FileErrorCode::NotSupported, None),
        ObjectError::Invalid(_) => (FileErrorCode::Invalid, None),
        ObjectError::Unavailable | ObjectError::Uncertain => (FileErrorCode::Unknown, None),
    };
    match reason {
        Some(reason) => FileError::new(code, Some(path.into()), reason),
        None => safe_file_error(code, path),
    }
}

#[async_trait]
impl FileBackend for ObjectFiles {
    async fn open(&self, path: &Path, _cancel: CancellationToken) -> Result<OpenFile, FileError> {
        let key = file_key(path)?;
        if key.is_empty() {
            return Err(safe_file_error(FileErrorCode::IsDirectory, path));
        }
        self.require_parents(&key, path).await?;
        let read = match self
            .objects
            .open(&key, MAX_OBJECT_BYTES, &self.budget)
            .await
        {
            Err(ObjectError::NotFound)
                if self
                    .has_descendant(&key)
                    .await
                    .map_err(|e| file_error(e, path))? =>
            {
                return Err(safe_file_error(FileErrorCode::IsDirectory, path));
            }
            other => other.map_err(|e| file_error(e, path))?,
        };
        let requested = path.to_path_buf();
        Ok(OpenFile {
            chunks: Box::pin(
                read.chunks
                    .map(move |item| item.map_err(|e| file_error(e, &requested))),
            ),
            revision: read.metadata.version,
        })
    }

    async fn search(
        &self,
        request: SearchRequest,
        _cancel: CancellationToken,
    ) -> Result<SearchPage, FileError> {
        super::discovery::search(self, request).await
    }

    async fn create_dir(
        &self,
        path: &Path,
        _recursive: bool,
        _cancel: CancellationToken,
    ) -> Result<(), MutationError> {
        let key = file_key(path)?;
        self.require_parents(&key, path).await?;
        self.require_directory(&key, path).await?;
        // Directories are inferred from prefixes, not written as objects.
        Ok(())
    }

    async fn write(
        &self,
        path: &Path,
        bytes: Vec<u8>,
        mode: WriteMode<'_>,
        _cancel: CancellationToken,
    ) -> Result<(), MutationError> {
        let key = file_key(path)?;
        if key.is_empty() {
            return Err(safe_file_error(FileErrorCode::IsDirectory, path).into());
        }
        // This also makes a direct caller of the view obey its path contract.
        // Checks across different keys are not an atomic directory transaction.
        self.require_parents(&key, path).await?;
        if self
            .has_descendant(&key)
            .await
            .map_err(|e| file_error(e, path))?
        {
            return Err(safe_file_error(FileErrorCode::IsDirectory, path).into());
        }
        let condition = match mode {
            WriteMode::Edit {
                revision: Some(version),
            } => ObjectWriteCondition::Replace {
                version: version.into(),
            },
            WriteMode::Edit { revision: None } => {
                return Err(file_error(ObjectError::Unsupported, path).into())
            }
            WriteMode::Overwrite => {
                match self.metadata(&key).await.map_err(|e| file_error(e, path))? {
                    None => ObjectWriteCondition::Create,
                    Some(ObjectMetadata {
                        version: Some(version),
                        ..
                    }) => ObjectWriteCondition::Replace { version },
                    Some(_) => return Err(file_error(ObjectError::Unsupported, path).into()),
                }
            }
        };
        self.objects
            .write(
                ObjectWrite {
                    key,
                    size: bytes.len() as u64,
                    content_type: Some("text/plain; charset=utf-8".into()),
                    condition,
                },
                chunks_from_bytes(Bytes::from(bytes)),
                &self.budget,
            )
            .await
            .map_err(|error| match error {
                ObjectError::Uncertain => MutationError::Uncertain,
                known => MutationError::Refused(file_error(known, path)),
            })?;
        Ok(())
    }
}
