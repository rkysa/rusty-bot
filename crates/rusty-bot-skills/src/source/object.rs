use super::*;
use crate::{index::MAX_INDEX_BYTES, valid_relative_path};
use rusty_bot_workspace::{ObjectError, ObjectStorage};
use std::sync::Arc;

/// Read from an application-published index and a scoped object store. The
/// manifest identifies each file's opaque revision (for S3 this is its ETag).
/// Reopening an old catalog requires the app to retain its published objects.
pub struct ObjectSkillSource {
    storage: Arc<dyn ObjectStorage>,
    prefix: String,
    index_key: String,
}

impl ObjectSkillSource {
    pub fn new(storage: Arc<dyn ObjectStorage>, prefix: &str) -> SkillResult<Self> {
        Ok(Self {
            storage,
            prefix: if prefix.is_empty() {
                String::new()
            } else if valid_relative_path(prefix) {
                format!("{prefix}/")
            } else {
                return Err(E::Invalid);
            },
            index_key: "skill-index.json".into(),
        })
    }

    /// Choose a version-specific manifest key relative to the same prefix.
    pub fn with_index_key(mut self, key: &str) -> SkillResult<Self> {
        if !valid_relative_path(key) {
            return Err(E::Invalid);
        }
        self.index_key = key.to_owned();
        Ok(self)
    }

    fn key(&self, key: &str) -> SkillResult<String> {
        let path = format!("{}{key}", self.prefix);
        valid_relative_path(&path).then_some(path).ok_or(E::Invalid)
    }
}

#[async_trait::async_trait]
impl SkillSource for ObjectSkillSource {
    async fn index(&self, cancel: CancellationToken) -> SkillResult<SkillIndex> {
        let key = self.key(&self.index_key)?;
        let read = self
            .storage
            .open_read(&key, MAX_INDEX_BYTES as u64, cancel.clone())
            .await
            .map_err(map_object)?;
        if read.metadata.key != key {
            return Err(E::Unavailable);
        }
        if read.metadata.size > MAX_INDEX_BYTES as u64 {
            return Err(E::Limit);
        }
        let stream = exact_stream(
            Box::pin(read.chunks.map(|chunk| chunk.map_err(map_object))),
            read.metadata.size,
            cancel,
        );
        SkillIndex::parse(&collect(stream, MAX_INDEX_BYTES).await?)
    }

    async fn open_file(
        &self,
        index: &SkillIndex,
        skill: &str,
        path: &str,
        max_bytes: u64,
        cancel: CancellationToken,
    ) -> SkillResult<SkillStream> {
        check_cancel(&cancel)?;
        let (key, file) = index.locate(skill, path)?;
        if file.bytes > max_bytes {
            return Err(E::Limit);
        }
        let key = self.key(&key)?;
        if key == self.key(&self.index_key)? {
            return Err(E::Invalid);
        }
        let read = self
            .storage
            .open_read(&key, file.bytes.max(1), cancel.clone())
            .await
            .map_err(|error| match error {
                ObjectError::NotFound => E::RevisionUnavailable,
                error => map_object(error),
            })?;
        if read.metadata.key != key {
            return Err(E::Unavailable);
        }
        if read.metadata.size != file.bytes
            || read.metadata.version.as_deref() != Some(&file.version)
        {
            return Err(E::RevisionUnavailable);
        }
        Ok(exact_stream(
            Box::pin(read.chunks.map(|chunk| chunk.map_err(map_object))),
            file.bytes,
            cancel,
        ))
    }
}

fn map_object(error: ObjectError) -> E {
    match error {
        ObjectError::Unsupported => E::Unsupported,
        ObjectError::NotFound => E::NotFound,
        ObjectError::Limit => E::Limit,
        ObjectError::Timeout => E::Timeout,
        ObjectError::Cancelled => E::Cancelled,
        ObjectError::Uncertain => E::Uncertain,
        _ => E::Unavailable,
    }
}
