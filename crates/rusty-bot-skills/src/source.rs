use crate::{
    read_text_page, SkillDescriptor, SkillError as E, SkillFile, SkillIndex, SkillLines,
    SkillResult, SkillStream, CHUNK_BYTES, MAX_CONTROL_BYTES,
};
use bytes::Bytes;
use futures::StreamExt;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::sync::CancellationToken;

#[cfg(unix)]
pub(crate) mod local;
mod memory;
mod object;
#[cfg(unix)]
pub use local::LocalSkillSource;
pub use memory::MemorySkillSource;
pub use object::ObjectSkillSource;

pub const MAX_PAGE_ITEMS: usize = 20;

#[derive(Clone, Copy, Debug)]
pub struct SkillPageRequest {
    offset: usize,
    limit: usize,
}

impl SkillPageRequest {
    pub fn new(offset: usize, limit: usize) -> SkillResult<Self> {
        if offset == 0 || !(1..=MAX_PAGE_ITEMS).contains(&limit) {
            return Err(E::Invalid);
        }
        Ok(Self { offset, limit })
    }
    pub fn offset(&self) -> usize {
        self.offset
    }
    pub fn limit(&self) -> usize {
        self.limit
    }
}

#[derive(Debug, serde::Serialize)]
pub struct SkillPage<T> {
    pub items: Vec<T>,
    pub next_offset: Option<usize>,
}

/// Read-only snapshot source. An open is always scoped to an index and must
/// enforce the indexed file identity before reading data. No fallback to latest.
/// Catalog setup reads metadata (and small instruction documents for discovery),
/// not file bodies. Implementations must honor cancellation until stream drop.
#[async_trait::async_trait]
pub trait SkillSource: Send + Sync {
    async fn index(&self, cancel: CancellationToken) -> SkillResult<SkillIndex>;

    async fn list_skills(
        &self,
        index: &SkillIndex,
        page: SkillPageRequest,
        cancel: CancellationToken,
    ) -> SkillResult<SkillPage<SkillDescriptor>> {
        check_cancel(&cancel)?;
        paginate(index.descriptors(), page)
    }

    async fn browse(
        &self,
        index: &SkillIndex,
        skill: &str,
        directory: Option<&str>,
        page: SkillPageRequest,
        cancel: CancellationToken,
    ) -> SkillResult<SkillPage<SkillFile>> {
        check_cancel(&cancel)?;
        paginate(index.files(skill, directory)?, page)
    }

    /// Return a bounded UTF-8 line page (default implementation streams the
    /// pinned file; an indexed backend may seek directly to the requested line).
    async fn read(
        &self,
        index: &SkillIndex,
        skill: &str,
        path: &str,
        offset: usize,
        limit: usize,
        cancel: CancellationToken,
    ) -> SkillResult<SkillLines> {
        let (_, file) = index.locate(skill, path)?;
        if offset == 0 || !(1..=crate::MAX_READ_LINES).contains(&limit) {
            return Err(E::Invalid);
        }
        let stream = self
            .open_file(index, skill, path, file.bytes, cancel.clone())
            .await?;
        let stream = exact_stream(stream, file.bytes, cancel.clone());
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(E::Cancelled),
            page = read_text_page(path, stream, offset, limit) => page,
        }
    }

    /// Open the exact indexed file as raw chunks. Enforce `max_bytes`, the
    /// indexed size, and a 64 KiB chunk limit; report a truncated stream as an
    /// error. This is independent of the caller's destination workspace.
    async fn open_file(
        &self,
        index: &SkillIndex,
        skill: &str,
        path: &str,
        max_bytes: u64,
        cancel: CancellationToken,
    ) -> SkillResult<SkillStream>;
}

fn paginate<T: serde::Serialize>(
    entries: impl Iterator<Item = T>,
    request: SkillPageRequest,
) -> SkillResult<SkillPage<T>> {
    let mut items = Vec::new();
    // Charge fixed JSON overhead and commas as well as each entry.
    let mut bytes = 128;
    let mut next_offset = None;
    for entry in entries.skip(request.offset - 1) {
        bytes += serde_json::to_vec(&entry).map_err(|_| E::Invalid)?.len() + 1;
        if items.len() == request.limit || bytes > MAX_CONTROL_BYTES {
            if items.is_empty() {
                return Err(E::Limit);
            }
            next_offset = Some(request.offset.checked_add(items.len()).ok_or(E::Limit)?);
            break;
        }
        items.push(entry);
    }
    Ok(SkillPage { items, next_offset })
}

pub(crate) fn check_cancel(cancel: &CancellationToken) -> SkillResult<()> {
    if cancel.is_cancelled() {
        Err(E::Cancelled)
    } else {
        Ok(())
    }
}

pub fn file_stream(
    reader: impl AsyncRead + Send + Unpin + 'static,
    max_bytes: u64,
    cancel: CancellationToken,
) -> SkillStream {
    Box::pin(futures::stream::try_unfold(
        (reader, max_bytes, cancel),
        |(mut reader, left, cancel)| async move {
            let mut data = vec![0u8; left.saturating_add(1).min(CHUNK_BYTES as u64) as usize];
            let n = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(E::Cancelled),
                result = reader.read(&mut data) => result.map_err(|_| E::Unavailable)?,
            };
            if n == 0 {
                return Ok(None);
            }
            if n as u64 > left {
                return Err(E::Limit);
            }
            data.truncate(n);
            Ok(Some((Bytes::from(data), (reader, left - n as u64, cancel))))
        },
    ))
}

pub(crate) fn exact_stream(
    chunks: SkillStream,
    size: u64,
    cancel: CancellationToken,
) -> SkillStream {
    Box::pin(futures::stream::try_unfold(
        (chunks, size, cancel),
        |(mut chunks, left, cancel)| async move {
            let next = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(E::Cancelled),
                next = chunks.next() => next,
            };
            match next {
                Some(Ok(chunk))
                    if !chunk.is_empty()
                        && chunk.len() <= 64 * 1024
                        && chunk.len() as u64 <= left =>
                {
                    let remaining = left - chunk.len() as u64;
                    Ok(Some((chunk, (chunks, remaining, cancel))))
                }
                Some(Err(error)) => Err(error),
                None if left == 0 => Ok(None),
                _ => Err(E::Unavailable),
            }
        },
    ))
}

pub(crate) async fn collect(mut chunks: SkillStream, max: usize) -> SkillResult<Vec<u8>> {
    let mut data = Vec::new();
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk?;
        if chunk.len() > max - data.len() {
            return Err(E::Limit);
        }
        data.extend_from_slice(&chunk);
    }
    Ok(data)
}
