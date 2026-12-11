//! Caller-scoped S3-compatible object storage. Does not discover credentials,
//! create buckets or change bucket policy.
mod config;
mod listing;

use async_trait::async_trait;
use aws_sdk_s3::{
    error::{ProvideErrorMetadata, SdkError},
    primitives::ByteStream,
};
use bytes::Bytes;
use futures::{stream, StreamExt};
use rusty_bot_objects::{
    adapter::{
        checked_stream, validate_key, validate_max_bytes, validate_metadata, validate_stream_write,
        validate_write,
    },
    IoBudget, ObjectError, ObjectList, ObjectMetadata, ObjectPage, ObjectRead, ObjectResult,
    ObjectStorage, ObjectStream, ObjectWrite, ObjectWriteCondition, MAX_CHUNK_BYTES, MAX_KEY_BYTES,
    MAX_OBJECT_BYTES, MAX_PAGE_ENTRIES,
};
use rusty_bot_workspace::{WorkspaceError, WorkspaceResult};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncSeekExt, AsyncWriteExt},
    sync::Semaphore,
};
use tokio_util::sync::CancellationToken;

pub use config::{Credentials, ProvideCredentials, S3Config};

const MAX_STAGING_BYTES: usize = MAX_OBJECT_BYTES as usize;
const MAX_TRANSFER_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_LEGACY_LIST_PAGES: usize = 512;

#[derive(Clone)]
pub struct S3Objects {
    client: aws_sdk_s3::Client,
    bucket: String,
    // Empty for bucket root; otherwise ends with '/' (never part of caller keys).
    prefix: String,
    scope: [u8; 32],
    timeout: Duration,
    staging: Arc<Semaphore>,
    disk_slots: Arc<Semaphore>,
}

impl S3Objects {
    fn budget(&self, cancel: CancellationToken) -> ObjectResult<IoBudget> {
        IoBudget::new(self.timeout, cancel)
    }

    fn key(&self, key: &str, allow_empty: bool) -> ObjectResult<String> {
        validate_key(key, allow_empty)?;
        if !config::uri_key_is_safe(key) || self.prefix.len() + key.len() > MAX_KEY_BYTES {
            return Err(ObjectError::Invalid("S3 key or prefix"));
        }
        Ok(format!("{}{key}", self.prefix))
    }

    async fn upload(
        &self,
        key: String,
        body: ByteStream,
        size: u64,
        content_type: Option<String>,
        condition: Option<ObjectWriteCondition>,
        budget: &IoBudget,
    ) -> ObjectResult<Option<String>> {
        let (if_match, if_none_match) = match condition {
            Some(ObjectWriteCondition::Create) => (None, Some("*".into())),
            Some(ObjectWriteCondition::Replace { version }) => {
                // Never pass a wildcard, weak validator or tag list as a CAS.
                if !valid_etag(&version) {
                    return Err(ObjectError::Invalid("S3 version"));
                }
                (Some(version), None)
            }
            None => (None, None),
        };
        let put = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .set_if_match(if_match)
            .set_if_none_match(if_none_match)
            .set_content_type(content_type)
            .content_length(size as i64)
            .body(body);
        let result = budget
            .commit(async { put.send().await.map_err(write_error) })
            .await?;
        Ok(result
            .e_tag()
            .filter(|etag| valid_etag(etag))
            .map(str::to_owned))
    }
}

#[async_trait]
impl ObjectStorage for S3Objects {
    async fn metadata(&self, key: &str, cancel: CancellationToken) -> ObjectResult<ObjectMetadata> {
        let path = self.key(key, false)?;
        let budget = self.budget(cancel)?;
        let output = budget
            .read(async {
                self.client
                    .head_object()
                    .bucket(&self.bucket)
                    .key(path)
                    .send()
                    .await
                    .map_err(read_error)
            })
            .await?;
        metadata(
            key,
            output.content_length(),
            output.content_type(),
            output.e_tag(),
        )
    }

    async fn list_page(
        &self,
        request: ObjectList,
        cancel: CancellationToken,
    ) -> ObjectResult<ObjectPage> {
        self.page(request, &self.budget(cancel)?).await
    }

    async fn open_read(
        &self,
        key: &str,
        max_bytes: u64,
        cancel: CancellationToken,
    ) -> ObjectResult<ObjectRead> {
        if max_bytes > MAX_TRANSFER_BYTES {
            return Err(ObjectError::Limit);
        }
        let path = self.key(key, false)?;
        let budget = self.budget(cancel)?;
        let output = budget
            .read(async {
                self.client
                    .get_object()
                    .bucket(&self.bucket)
                    .key(path)
                    .send()
                    .await
                    .map_err(read_error)
            })
            .await?;
        let metadata = metadata(
            key,
            output.content_length(),
            output.content_type(),
            output.e_tag(),
        )?;
        if metadata.size > max_bytes {
            return Err(ObjectError::Limit);
        }
        let chunks = stream::try_unfold(
            (output.body, Bytes::new()),
            |(mut body, mut pending)| async move {
                if pending.is_empty() {
                    let Some(chunk) = body
                        .next()
                        .await
                        .transpose()
                        .map_err(|_| ObjectError::Unavailable)?
                    else {
                        return Ok(None);
                    };
                    pending = chunk;
                }
                let chunk = pending.split_to(pending.len().min(MAX_CHUNK_BYTES));
                Ok(Some((chunk, (body, pending))))
            },
        );
        Ok(ObjectRead {
            chunks: checked_stream(Box::pin(chunks), metadata.size, budget),
            metadata,
        })
    }

    async fn commit_object(
        &self,
        request: ObjectWrite,
        chunks: ObjectStream,
        cancel: CancellationToken,
    ) -> ObjectResult<ObjectMetadata> {
        validate_write(&request)?;
        let path = self.key(&request.key, false)?;
        let budget = self.budget(cancel)?;
        budget.check()?;
        // Validate an entire bounded stream before sending a single atomic PUT.
        // Keep a shared staging cap across clones; no temp paths or multipart leaks.
        let _permit = self
            .staging
            .try_acquire_many(request.size as u32)
            .map_err(|_| ObjectError::Limit)?;
        let bytes = collect(
            checked_stream(chunks, request.size, budget.clone()),
            request.size,
        )
        .await?;
        let version = self
            .upload(
                path,
                ByteStream::from(bytes),
                request.size,
                request.content_type.clone(),
                Some(request.condition),
                &budget,
            )
            .await?;
        let version = version.ok_or(ObjectError::Uncertain)?;
        Ok(ObjectMetadata {
            key: request.key,
            size: request.size,
            content_type: request.content_type,
            version: Some(version),
        })
    }

    fn stream_write_limit(&self) -> Option<u64> {
        Some(MAX_TRANSFER_BYTES)
    }

    async fn commit_stream(
        &self,
        request: ObjectWrite,
        chunks: ObjectStream,
        cancel: CancellationToken,
    ) -> ObjectResult<ObjectMetadata> {
        validate_stream_write(&request, MAX_TRANSFER_BYTES)?;
        let path = self.key(&request.key, false)?;
        let budget = self.budget(cancel)?;
        let _slot = self
            .disk_slots
            .try_acquire()
            .map_err(|_| ObjectError::Limit)?;
        budget.check()?;
        // An unnamed file is removed on drop. Verify EOF before sending any
        // mutation; a single conditional PUT is also supported by MinIO.
        let mut staged =
            tokio::fs::File::from_std(tempfile::tempfile().map_err(|_| ObjectError::Unavailable)?);
        let mut chunks = checked_stream(chunks, request.size, budget.clone());
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk?;
            budget
                .read(async {
                    staged
                        .write_all(&chunk)
                        .await
                        .map_err(|_| ObjectError::Unavailable)
                })
                .await?;
        }
        budget
            .read(async {
                staged.flush().await.map_err(|_| ObjectError::Unavailable)?;
                staged
                    .rewind()
                    .await
                    .map_err(|_| ObjectError::Unavailable)?;
                Ok(())
            })
            .await?;
        let body = ByteStream::read_from()
            .file(staged)
            .buffer_size(MAX_CHUNK_BYTES)
            .build()
            .await
            .map_err(|_| ObjectError::Unavailable)?;
        let version = self
            .upload(
                path,
                body,
                request.size,
                request.content_type.clone(),
                Some(request.condition),
                &budget,
            )
            .await?
            .ok_or(ObjectError::Uncertain)?;
        Ok(ObjectMetadata {
            key: request.key,
            size: request.size,
            content_type: request.content_type,
            version: Some(version),
        })
    }

    async fn get(
        &self,
        key: &str,
        max_bytes: usize,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Vec<u8>> {
        let read = self
            .open_read(key, (max_bytes as u64).min(MAX_OBJECT_BYTES), cancel)
            .await
            .map_err(legacy_error)?;
        collect(read.chunks, read.metadata.size)
            .await
            .map_err(legacy_error)
    }

    async fn put(
        &self,
        key: &str,
        data: Vec<u8>,
        cancel: CancellationToken,
    ) -> WorkspaceResult<()> {
        validate_max_bytes(data.len() as u64).map_err(legacy_error)?;
        let path = self.key(key, false).map_err(legacy_error)?;
        let _permit = self
            .staging
            .try_acquire_many(data.len() as u32)
            .map_err(|_| WorkspaceError::Refused)?;
        let size = data.len() as u64;
        self.upload(
            path,
            ByteStream::from(data),
            size,
            None,
            None,
            &self.budget(cancel).map_err(legacy_error)?,
        )
        .await
        .map_err(legacy_error)?;
        Ok(())
    }

    async fn list(
        &self,
        prefix: &str,
        max_entries: usize,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Vec<String>> {
        let budget = self.budget(cancel).map_err(legacy_error)?;
        let limit = max_entries.saturating_add(1).clamp(1, MAX_PAGE_ENTRIES);
        let mut seen = std::collections::HashSet::new();
        let mut entries = Vec::new();
        let mut cursor = None;
        for _ in 0..MAX_LEGACY_LIST_PAGES {
            let page = self
                .page(
                    ObjectList {
                        prefix: prefix.to_owned(),
                        limit,
                        cursor,
                    },
                    &budget,
                )
                .await
                .map_err(legacy_error)?;
            for meta in page.entries {
                if entries.len() >= max_entries {
                    return Err(WorkspaceError::Refused);
                }
                entries.push(meta.key);
            }
            let Some(next) = page.next_cursor else {
                return Ok(entries);
            };
            if !seen.insert(next.clone()) {
                return Err(WorkspaceError::Unavailable);
            }
            cursor = Some(next);
        }
        Err(WorkspaceError::Refused)
    }

    async fn delete(&self, key: &str, cancel: CancellationToken) -> WorkspaceResult<()> {
        let path = self.key(key, false).map_err(legacy_error)?;
        let budget = self.budget(cancel).map_err(legacy_error)?;
        budget
            .commit(async {
                self.client
                    .delete_object()
                    .bucket(&self.bucket)
                    .key(path)
                    .send()
                    .await
                    .map_err(write_error)?;
                Ok(())
            })
            .await
            .map_err(legacy_error)
    }
}

async fn collect(mut chunks: ObjectStream, size: u64) -> ObjectResult<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(size as usize)
        .map_err(|_| ObjectError::Limit)?;
    while let Some(chunk) = chunks.next().await {
        bytes.extend_from_slice(&chunk?);
    }
    Ok(bytes)
}

fn metadata(
    key: &str,
    size: Option<i64>,
    content_type: Option<&str>,
    etag: Option<&str>,
) -> ObjectResult<ObjectMetadata> {
    let meta = ObjectMetadata {
        key: key.into(),
        size: size
            .and_then(|n| n.try_into().ok())
            .ok_or(ObjectError::Unavailable)?,
        content_type: content_type.map(str::to_owned),
        version: etag.filter(|etag| valid_etag(etag)).map(str::to_owned),
    };
    validate_metadata(&meta)?;
    Ok(meta)
}

fn valid_etag(etag: &str) -> bool {
    (3..=256).contains(&etag.len())
        && etag.starts_with('"')
        && etag.ends_with('"')
        && etag.as_bytes()[1..etag.len() - 1]
            .iter()
            .all(|&b| matches!(b, 0x21 | 0x23..=0x7e) && b != b',')
}

fn read_error<E>(error: SdkError<E>) -> ObjectError {
    match error {
        SdkError::ServiceError(e) if e.raw().status().as_u16() == 404 => ObjectError::NotFound,
        SdkError::ConstructionFailure(_) => ObjectError::Invalid("S3 request"),
        SdkError::TimeoutError(_) => ObjectError::Timeout,
        _ => ObjectError::Unavailable,
    }
}

fn write_error<E: ProvideErrorMetadata>(error: SdkError<E>) -> ObjectError {
    match error {
        SdkError::ConstructionFailure(_) => ObjectError::Invalid("S3 request"),
        SdkError::ServiceError(e) => match (e.raw().status().as_u16(), e.err().code()) {
            (412, _) | (409, Some("ConditionalRequestConflict")) => ObjectError::Conflict,
            (400, Some("InvalidArgument" | "InvalidRequest" | "InvalidObjectName")) => {
                ObjectError::Invalid("S3 request")
            }
            (501, Some("NotImplemented")) => ObjectError::Unsupported,
            (404, Some("NoSuchBucket")) => ObjectError::NotFound,
            (401 | 403, _) => ObjectError::Unavailable,
            _ => ObjectError::Uncertain,
        },
        _ => ObjectError::Uncertain,
    }
}

fn legacy_error(error: ObjectError) -> WorkspaceError {
    match error {
        ObjectError::NotFound => WorkspaceError::NotFound,
        ObjectError::Cancelled => WorkspaceError::Cancelled,
        ObjectError::Invalid(_)
        | ObjectError::Limit
        | ObjectError::Unsupported
        | ObjectError::Conflict => WorkspaceError::Refused,
        _ => WorkspaceError::Unavailable,
    }
}
#[cfg(test)]
mod live_tests;
#[cfg(test)]
mod wire_tests;
