use crate::{
    ObjectError, ObjectFilter, ObjectList, ObjectMetadata, ObjectPage, ObjectRead, ObjectResult,
    ObjectStorage, ObjectStream, ObjectWrite,
};
use futures::{stream, StreamExt};
use std::{collections::HashSet, future::Future, sync::Arc, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub const MAX_KEY_BYTES: usize = 1024;
pub const MAX_CHUNK_BYTES: usize = 64 * 1024;
pub const MAX_OBJECT_BYTES: u64 = 64 * 1024 * 1024;
pub const MAX_PAGE_ENTRIES: usize = 128;
pub(crate) const MAX_CURSOR_BYTES: usize = 4096;

/// One cancellation token and optional deadline, shared across a complete operation.
#[derive(Clone)]
pub struct IoBudget {
    deadline: Option<Instant>,
    cancellation: CancellationToken,
}
impl IoBudget {
    pub fn new(duration: Duration, cancellation: CancellationToken) -> ObjectResult<Self> {
        if duration.is_zero() || duration > Duration::from_secs(300) {
            return Err(ObjectError::Invalid(
                "duration must be positive and at most 300 seconds",
            ));
        }
        Ok(Self::with_deadline(
            Some(Instant::now() + duration),
            cancellation,
        ))
    }

    /// Use a caller-selected deadline, or run until cancellation when absent.
    pub fn with_deadline(deadline: Option<Instant>, cancellation: CancellationToken) -> Self {
        Self {
            deadline,
            cancellation,
        }
    }

    async fn expired(&self) {
        match self.deadline {
            Some(deadline) => tokio::time::sleep_until(deadline).await,
            None => std::future::pending().await,
        }
    }

    pub fn check(&self) -> ObjectResult<()> {
        if self.cancellation.is_cancelled() {
            Err(ObjectError::Cancelled)
        } else if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            Err(ObjectError::Timeout)
        } else {
            Ok(())
        }
    }

    pub fn cancellation(&self) -> &CancellationToken {
        &self.cancellation
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// Run read-only I/O (or mutation staging with no external effect).
    pub async fn read<T>(&self, io: impl Future<Output = ObjectResult<T>>) -> ObjectResult<T> {
        self.check()?;
        tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => Err(ObjectError::Cancelled),
            _ = self.expired() => Err(ObjectError::Timeout),
            response = io => { self.check()?; response }
        }
    }

    /// Dispatch a mutation once. Interruption after dispatch is not proof of rollback.
    pub async fn commit<T>(&self, io: impl Future<Output = ObjectResult<T>>) -> ObjectResult<T> {
        self.check()?;
        tokio::select! {
            biased;
            result = io => result,
            _ = self.cancellation.cancelled() => Err(ObjectError::Uncertain),
            _ = self.expired() => Err(ObjectError::Uncertain),
        }
    }
}

/// Reusable read/list/write service over one caller-scoped backend.
#[derive(Clone)]
pub struct Objects(Arc<dyn ObjectStorage>);
impl Objects {
    pub fn new(storage: Arc<dyn ObjectStorage>) -> Self {
        Self(storage)
    }

    pub async fn metadata(&self, key: &str, budget: &IoBudget) -> ObjectResult<ObjectMetadata> {
        validate_key(key, false)?;
        let metadata = budget
            .read(self.0.metadata(key, budget.cancellation.clone()))
            .await?;
        validate_metadata(&metadata)?;
        if metadata.key != key {
            return Err(ObjectError::Unavailable);
        }
        Ok(metadata)
    }

    pub async fn list_page(
        &self,
        query: ObjectList,
        budget: &IoBudget,
    ) -> ObjectResult<ObjectPage> {
        validate_list(&query)?;
        let page = budget
            .read(self.0.list_page(query.clone(), budget.cancellation.clone()))
            .await?;
        if page.entries.len() > query.limit
            || !valid_cursor(&page.next_cursor)
            || (page.next_cursor.is_some() && page.next_cursor == query.cursor)
        {
            return Err(ObjectError::Unavailable);
        }
        let mut keys = HashSet::with_capacity(page.entries.len());
        for item in &page.entries {
            validate_metadata(item)?;
            if !item.key.starts_with(&query.prefix) || !keys.insert(&item.key) {
                return Err(ObjectError::Unavailable);
            }
        }
        Ok(page)
    }

    /// Filter one backend page without downloading objects. A filtered page
    /// may be empty and still have a continuation for the same prefix.
    pub async fn find_page(
        &self,
        query: ObjectList,
        filter: &ObjectFilter,
        budget: &IoBudget,
    ) -> ObjectResult<ObjectPage> {
        let mut page = self.list_page(query, budget).await?;
        page.entries.retain(|item| filter.matches(item));
        Ok(page)
    }

    pub async fn open(
        &self,
        key: &str,
        max_bytes: u64,
        budget: &IoBudget,
    ) -> ObjectResult<ObjectRead> {
        validate_key(key, false)?;
        validate_max_bytes(max_bytes)?;
        let mut object = budget
            .read(
                self.0
                    .open_read(key, max_bytes, budget.cancellation.clone()),
            )
            .await?;
        validate_metadata(&object.metadata)?;
        if object.metadata.key != key {
            return Err(ObjectError::Unavailable);
        }
        if object.metadata.size > max_bytes {
            return Err(ObjectError::Limit);
        }
        object.chunks = checked_stream(object.chunks, object.metadata.size, budget.clone());
        Ok(object)
    }

    /// Explicit atomic write; cancellation after dispatch is not proof of rollback.
    pub async fn write(
        &self,
        request: ObjectWrite,
        chunks: ObjectStream,
        budget: &IoBudget,
    ) -> ObjectResult<ObjectMetadata> {
        validate_write(&request)?;
        let chunks = checked_stream(chunks, request.size, budget.clone());
        let receipt = budget
            .commit(
                self.0
                    .commit_object(request.clone(), chunks, budget.cancellation.clone()),
            )
            .await?;
        check_receipt(&request, receipt)
    }

    /// The maximum for opt-in bounded-memory file transfers, if supported.
    pub fn stream_write_limit(&self) -> Option<u64> {
        self.0.stream_write_limit()
    }

    pub async fn write_stream(
        &self,
        request: ObjectWrite,
        chunks: ObjectStream,
        budget: &IoBudget,
    ) -> ObjectResult<ObjectMetadata> {
        let cap = self.stream_write_limit().ok_or(ObjectError::Unsupported)?;
        validate_stream_write(&request, cap)?;
        let chunks = checked_stream(chunks, request.size, budget.clone());
        let receipt = budget
            .commit(
                self.0
                    .commit_stream(request.clone(), chunks, budget.cancellation.clone()),
            )
            .await?;
        check_receipt(&request, receipt)
    }
}

fn check_receipt(request: &ObjectWrite, receipt: ObjectMetadata) -> ObjectResult<ObjectMetadata> {
    if validate_metadata(&receipt).is_err()
        || receipt.key != request.key
        || receipt.size != request.size
    {
        Err(ObjectError::Uncertain)
    } else {
        Ok(receipt)
    }
}

pub fn validate_key(key: &str, allow_empty: bool) -> ObjectResult<()> {
    if (!allow_empty && key.is_empty())
        || key.len() > MAX_KEY_BYTES
        || key.chars().any(char::is_control)
    {
        Err(ObjectError::Invalid("key or prefix"))
    } else {
        Ok(())
    }
}

pub fn validate_max_bytes(max_bytes: u64) -> ObjectResult<()> {
    if max_bytes > MAX_OBJECT_BYTES {
        Err(ObjectError::Limit)
    } else {
        Ok(())
    }
}

fn valid_field(value: &str, max: usize) -> bool {
    !value.is_empty() && value.len() <= max && !value.chars().any(char::is_control)
}

pub fn validate_metadata(metadata: &ObjectMetadata) -> ObjectResult<()> {
    validate_key(&metadata.key, false).map_err(|_| ObjectError::Unavailable)?;
    if metadata
        .content_type
        .as_ref()
        .is_some_and(|s| !valid_field(s, 128))
        || metadata
            .version
            .as_ref()
            .is_some_and(|s| !valid_field(s, 256))
    {
        return Err(ObjectError::Unavailable);
    }
    Ok(())
}

pub fn validate_write(request: &ObjectWrite) -> ObjectResult<()> {
    validate_stream_write(request, MAX_OBJECT_BYTES)
}

pub fn validate_stream_write(request: &ObjectWrite, max_bytes: u64) -> ObjectResult<()> {
    validate_key(&request.key, false)?;
    if request.size > max_bytes {
        return Err(ObjectError::Limit);
    }
    if request
        .content_type
        .as_ref()
        .is_some_and(|s| !valid_field(s, 128))
    {
        return Err(ObjectError::Invalid("content type"));
    }
    if let crate::ObjectWriteCondition::Replace { version } = &request.condition {
        if !valid_field(version, 256) {
            return Err(ObjectError::Invalid("version"));
        }
    }
    Ok(())
}

pub fn valid_cursor(cursor: &Option<String>) -> bool {
    cursor
        .as_ref()
        .is_none_or(|c| valid_field(c, MAX_CURSOR_BYTES))
}

pub fn validate_list(query: &ObjectList) -> ObjectResult<()> {
    validate_key(&query.prefix, true)?;
    if !(1..=MAX_PAGE_ENTRIES).contains(&query.limit) || !valid_cursor(&query.cursor) {
        return Err(ObjectError::Invalid("page size or cursor"));
    }
    Ok(())
}

pub fn checked_stream(chunks: ObjectStream, size: u64, budget: IoBudget) -> ObjectStream {
    Box::pin(stream::try_unfold(
        (chunks, size, budget),
        |(mut chunks, remaining, budget)| async move {
            let chunk = budget
                .read(async { chunks.next().await.transpose() })
                .await?;
            match chunk {
                Some(chunk)
                    if !chunk.is_empty()
                        && chunk.len() <= MAX_CHUNK_BYTES
                        && chunk.len() as u64 <= remaining =>
                {
                    let remaining = remaining - chunk.len() as u64;
                    Ok(Some((chunk, (chunks, remaining, budget))))
                }
                None if remaining == 0 => Ok(None),
                _ => Err(ObjectError::Unavailable),
            }
        },
    ))
}

/// Stream a buffer in contract-sized chunks without copying it.
pub fn chunks_from_bytes(bytes: bytes::Bytes) -> ObjectStream {
    Box::pin(stream::unfold(bytes, |mut data| async move {
        if data.is_empty() {
            return None;
        }
        Some((Ok(data.split_to(data.len().min(MAX_CHUNK_BYTES))), data))
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancellation_after_dispatch_is_uncertain_not_a_known_refusal() {
        let cancel = CancellationToken::new();
        let budget = IoBudget::new(Duration::from_secs(2), cancel.clone()).unwrap();
        let result = budget
            .commit(async {
                cancel.cancel();
                std::future::pending::<ObjectResult<()>>().await
            })
            .await;
        assert_eq!(result, Err(ObjectError::Uncertain));
        let result: ObjectResult<()> = budget
            .commit(async { panic!("already cancelled; do not poll the commit") })
            .await;
        assert_eq!(result, Err(ObjectError::Cancelled));
    }
}
