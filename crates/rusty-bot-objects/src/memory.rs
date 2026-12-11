use crate::{
    io::{
        chunks_from_bytes, validate_key, validate_list, validate_max_bytes, validate_write,
        MAX_CURSOR_BYTES,
    },
    ObjectError, ObjectList, ObjectMetadata, ObjectPage, ObjectRead, ObjectResult, ObjectStorage,
    ObjectStream, ObjectWrite, ObjectWriteCondition, MAX_CHUNK_BYTES,
};
use async_trait::async_trait;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use bytes::Bytes;
use futures::{stream, StreamExt};
use rusty_bot_workspace::{WorkspaceError, WorkspaceResult};
use std::{collections::BTreeMap, ops::Bound, sync::Mutex};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Bounded process-local adapter for development and tests. One instance is
/// one storage scope. No persistence or snapshot-consistent enumeration.
pub struct MemoryObjects {
    id: Uuid,
    max_objects: usize,
    max_bytes: usize,
    staging: Semaphore,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    objects: BTreeMap<String, Entry>,
    bytes: usize,
}
struct Entry {
    metadata: ObjectMetadata,
    data: Bytes,
}

impl MemoryObjects {
    pub fn new(max_objects: usize, max_bytes: usize) -> ObjectResult<Self> {
        if !(1..=16_384).contains(&max_objects) || !(1..=(256 * 1024 * 1024)).contains(&max_bytes) {
            return Err(ObjectError::Invalid("memory storage quota"));
        }
        Ok(Self {
            id: Uuid::new_v4(),
            max_objects,
            max_bytes,
            staging: Semaphore::new(max_bytes),
            state: Mutex::default(),
        })
    }

    fn store(
        &self,
        key: String,
        data: Bytes,
        content_type: Option<String>,
        condition: Option<ObjectWriteCondition>,
        cancel: &CancellationToken,
    ) -> ObjectResult<ObjectMetadata> {
        let mut state = self.state.lock().map_err(|_| ObjectError::Unavailable)?;
        check_cancel(cancel)?;
        let previous = state.objects.get(&key);
        let matches = match condition {
            None => true,
            Some(ObjectWriteCondition::Create) => previous.is_none(),
            Some(ObjectWriteCondition::Replace { version }) => {
                previous.is_some_and(|entry| entry.metadata.version.as_ref() == Some(&version))
            }
        };
        if !matches {
            return Err(ObjectError::Conflict);
        }
        let bytes = state.bytes - previous.map_or(0, |entry| entry.data.len()) + data.len();
        if bytes > self.max_bytes || (previous.is_none() && state.objects.len() >= self.max_objects)
        {
            return Err(ObjectError::Limit);
        }
        let metadata = ObjectMetadata {
            key: key.clone(),
            size: data.len() as u64,
            content_type,
            version: Some(Uuid::new_v4().to_string()),
        };
        state.objects.insert(
            key,
            Entry {
                metadata: metadata.clone(),
                data,
            },
        );
        state.bytes = bytes;
        Ok(metadata)
    }

    fn cursor(&self, prefix: &str, key: &str) -> ObjectResult<String> {
        let mut bytes = Vec::with_capacity(18 + prefix.len() + key.len());
        bytes.extend_from_slice(self.id.as_bytes());
        bytes.extend_from_slice(&(prefix.len() as u16).to_be_bytes());
        bytes.extend_from_slice(prefix.as_bytes());
        bytes.extend_from_slice(key.as_bytes());
        let value = URL_SAFE_NO_PAD.encode(bytes);
        if value.len() > MAX_CURSOR_BYTES {
            return Err(ObjectError::Limit);
        }
        Ok(value)
    }

    fn after(&self, prefix: &str, cursor: &str) -> ObjectResult<String> {
        let invalid = ObjectError::Invalid("listing cursor");
        let data = URL_SAFE_NO_PAD
            .decode(cursor)
            .map_err(|_| invalid.clone())?;
        let (header, rest) = data.split_at_checked(18).ok_or_else(|| invalid.clone())?;
        let size = u16::from_be_bytes([header[16], header[17]]) as usize;
        let (scope, key) = rest.split_at_checked(size).ok_or_else(|| invalid.clone())?;
        let key = std::str::from_utf8(key).map_err(|_| invalid.clone())?;
        if &header[..16] != self.id.as_bytes()
            || scope != prefix.as_bytes()
            || !key.starts_with(prefix)
            || validate_key(key, false).is_err()
        {
            return Err(invalid);
        }
        Ok(key.to_owned())
    }
}

fn check_cancel(cancel: &CancellationToken) -> ObjectResult<()> {
    if cancel.is_cancelled() {
        Err(ObjectError::Cancelled)
    } else {
        Ok(())
    }
}

fn legacy(err: ObjectError) -> WorkspaceError {
    match err {
        ObjectError::NotFound => WorkspaceError::NotFound,
        ObjectError::Cancelled => WorkspaceError::Cancelled,
        ObjectError::Unavailable | ObjectError::Uncertain | ObjectError::Timeout => {
            WorkspaceError::Unavailable
        }
        _ => WorkspaceError::Refused,
    }
}

#[async_trait]
impl ObjectStorage for MemoryObjects {
    async fn metadata(&self, key: &str, cancel: CancellationToken) -> ObjectResult<ObjectMetadata> {
        check_cancel(&cancel)?;
        validate_key(key, false)?;
        let state = self.state.lock().map_err(|_| ObjectError::Unavailable)?;
        state
            .objects
            .get(key)
            .map(|entry| entry.metadata.clone())
            .ok_or(ObjectError::NotFound)
    }

    async fn list_page(
        &self,
        request: ObjectList,
        cancel: CancellationToken,
    ) -> ObjectResult<ObjectPage> {
        check_cancel(&cancel)?;
        validate_list(&request)?;
        let start = match &request.cursor {
            Some(cursor) => Bound::Excluded(self.after(&request.prefix, cursor)?),
            None => Bound::Included(request.prefix.clone()),
        };
        let state = self.state.lock().map_err(|_| ObjectError::Unavailable)?;
        let mut range = state
            .objects
            .range((start, Bound::Unbounded))
            .take_while(|(key, _)| key.starts_with(&request.prefix));
        let entries: Vec<_> = range
            .by_ref()
            .take(request.limit)
            .map(|(_, entry)| entry.metadata.clone())
            .collect();
        let next_cursor = if let (Some(_), Some(last)) = (range.next(), entries.last()) {
            Some(self.cursor(&request.prefix, &last.key)?)
        } else {
            None
        };
        check_cancel(&cancel)?;
        Ok(ObjectPage {
            entries,
            next_cursor,
        })
    }

    async fn open_read(
        &self,
        key: &str,
        max_bytes: u64,
        cancel: CancellationToken,
    ) -> ObjectResult<ObjectRead> {
        check_cancel(&cancel)?;
        validate_key(key, false)?;
        validate_max_bytes(max_bytes)?;
        let state = self.state.lock().map_err(|_| ObjectError::Unavailable)?;
        let entry = state.objects.get(key).ok_or(ObjectError::NotFound)?;
        if entry.metadata.size > max_bytes {
            return Err(ObjectError::Limit);
        }
        let chunks = Box::pin(stream::try_unfold(
            (chunks_from_bytes(entry.data.clone()), cancel),
            |(mut chunks, cancel)| async move {
                check_cancel(&cancel)?;
                Ok(chunks
                    .next()
                    .await
                    .transpose()?
                    .map(|chunk| (chunk, (chunks, cancel))))
            },
        ));
        Ok(ObjectRead {
            metadata: entry.metadata.clone(),
            chunks,
        })
    }

    async fn commit_object(
        &self,
        request: ObjectWrite,
        mut chunks: ObjectStream,
        cancel: CancellationToken,
    ) -> ObjectResult<ObjectMetadata> {
        check_cancel(&cancel)?;
        validate_write(&request)?;
        let pending = self
            .staging
            .try_acquire_many(request.size as u32)
            .map_err(|_| ObjectError::Limit)?;
        let mut data = Vec::new();
        loop {
            let next = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(ObjectError::Cancelled),
                next = chunks.next() => next,
            };
            let Some(chunk) = next.transpose()? else {
                break;
            };
            if chunk.is_empty()
                || chunk.len() > MAX_CHUNK_BYTES
                || chunk.len() as u64 > request.size - data.len() as u64
            {
                return Err(ObjectError::Invalid("write stream size"));
            }
            data.try_reserve(chunk.len())
                .map_err(|_| ObjectError::Limit)?;
            data.extend_from_slice(&chunk);
        }
        if data.len() as u64 != request.size {
            return Err(ObjectError::Invalid("write stream size"));
        }
        let result = self.store(
            request.key,
            Bytes::from(data),
            request.content_type,
            Some(request.condition),
            &cancel,
        );
        drop(pending);
        result
    }

    async fn get(
        &self,
        key: &str,
        max_bytes: usize,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Vec<u8>> {
        check_cancel(&cancel).map_err(legacy)?;
        validate_key(key, false).map_err(legacy)?;
        let state = self.state.lock().map_err(|_| WorkspaceError::Unavailable)?;
        let data = &state.objects.get(key).ok_or(WorkspaceError::NotFound)?.data;
        if data.len() > max_bytes {
            return Err(WorkspaceError::Refused);
        }
        Ok(data.to_vec())
    }

    async fn put(
        &self,
        key: &str,
        data: Vec<u8>,
        cancel: CancellationToken,
    ) -> WorkspaceResult<()> {
        validate_key(key, false).map_err(legacy)?;
        validate_max_bytes(data.len() as u64).map_err(legacy)?;
        self.store(key.into(), Bytes::from(data), None, None, &cancel)
            .map(|_| ())
            .map_err(legacy)
    }

    async fn list(
        &self,
        prefix: &str,
        max_entries: usize,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Vec<String>> {
        validate_key(prefix, true).map_err(legacy)?;
        check_cancel(&cancel).map_err(legacy)?;
        let state = self.state.lock().map_err(|_| WorkspaceError::Unavailable)?;
        let mut result = Vec::new();
        for (key, _) in state
            .objects
            .range(prefix.to_owned()..)
            .take_while(|(key, _)| key.starts_with(prefix))
        {
            if result.len() == max_entries {
                return Err(WorkspaceError::Refused);
            }
            result.push(key.clone());
        }
        check_cancel(&cancel).map_err(legacy)?;
        Ok(result)
    }

    async fn delete(&self, key: &str, cancel: CancellationToken) -> WorkspaceResult<()> {
        validate_key(key, false).map_err(legacy)?;
        let mut state = self.state.lock().map_err(|_| WorkspaceError::Unavailable)?;
        check_cancel(&cancel).map_err(legacy)?;
        if let Some(entry) = state.objects.remove(key) {
            state.bytes -= entry.data.len();
        }
        Ok(())
    }
}
