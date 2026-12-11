//! A single staged, size-bounded shell bundle. Only metadata is indexed in RAM.
use crate::{
    is_script, source::check_cancel, SkillBundle, SkillError as E, SkillFileVersion, SkillIndex,
    SkillIndexEntry, SkillResult, SkillStream, MAX_BINDINGS,
};
use bytes::Bytes;
use futures::StreamExt;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

const MAGIC: &[u8] = b"RBSK\0\x02";
pub const MAX_ARCHIVE_BYTES: u64 = 1024 * 1024 * 1024;

pub struct StagedBundle {
    pub size: u64,
    pub chunks: SkillStream,
    digest: ArchiveDigest,
}

#[derive(Clone)]
pub struct ArchiveDigest(Arc<Mutex<Option<String>>>);

impl ArchiveDigest {
    /// Available only after the archive has been streamed to EOF successfully.
    pub fn finished(&self) -> SkillResult<String> {
        self.0
            .lock()
            .map_err(|_| E::Unavailable)?
            .clone()
            .ok_or(E::Incomplete)
    }
}

impl StagedBundle {
    pub fn digest(&self) -> ArchiveDigest {
        self.digest.clone()
    }
}

/// Stage all .js/.mjs modules (including potential dynamic imports) and only
/// explicit non-code assets. The selected files are streamed in index order.
pub fn stage_bundle(
    bundle: &SkillBundle,
    assets: &[String],
    max_bytes: u64,
    cancel: CancellationToken,
) -> SkillResult<StagedBundle> {
    if assets.len() > MAX_BINDINGS {
        return Err(E::Limit);
    }
    check_cancel(&cancel)?;
    let descriptor = bundle.descriptor();
    let mut selected = BTreeSet::from(["SKILL.md".to_owned()]);
    selected.extend(
        bundle
            .files()
            .filter(|(path, _)| is_script(path))
            .map(|(path, _)| path.to_owned()),
    );
    let mut explicit = BTreeSet::new();
    for path in assets {
        if !explicit.insert(path) {
            return Err(E::Duplicate);
        }
        bundle.file_size(path)?;
        selected.insert(path.clone());
    }
    let records: BTreeMap<_, _> = selected
        .iter()
        .map(|path| {
            Ok((
                path.clone(),
                SkillFileVersion {
                    bytes: bundle.file_size(path)?,
                    version: "archive/v2".into(),
                },
            ))
        })
        .collect::<SkillResult<_>>()?;
    let index = SkillIndex::new(BTreeMap::from([(
        descriptor.name.clone(),
        SkillIndexEntry {
            root: String::new(),
            description: descriptor.description.clone(),
            files: records,
        },
    )]))?;
    let index = index.encode()?;
    let mut header = Vec::new();
    header.extend_from_slice(MAGIC);
    header.extend_from_slice(&(index.len() as u32).to_be_bytes());
    header.extend_from_slice(&index);
    let cap = max_bytes.min(MAX_ARCHIVE_BYTES);
    let size = selected
        .iter()
        .try_fold(header.len() as u64, |size, path| {
            size.checked_add(bundle.file_size(path)?)
                .filter(|n| *n <= cap)
                .ok_or(E::Limit)
        })?;
    if size > cap {
        return Err(E::Limit);
    }
    let digest = ArchiveDigest(Arc::new(Mutex::new(None)));
    let final_digest = digest.clone();
    let body = archive_files(bundle.clone(), selected, cancel.clone());
    let header = Bytes::from(header);
    let head = futures::stream::unfold(header, |mut header| async move {
        if header.is_empty() {
            return None;
        }
        let bytes = header.split_to(header.len().min(crate::CHUNK_BYTES));
        Some((Ok(bytes), header))
    });
    let joined: SkillStream = Box::pin(head.chain(body));
    let chunks = Box::pin(futures::stream::try_unfold(
        (joined, Sha256::new(), final_digest, cancel),
        |(mut joined, mut hash, digest, cancel)| async move {
            check_cancel(&cancel)?;
            match joined.next().await {
                Some(chunk) => {
                    let chunk = chunk?;
                    hash.update(&chunk);
                    Ok(Some((chunk, (joined, hash, digest, cancel))))
                }
                None => {
                    *digest.0.lock().map_err(|_| E::Unavailable)? =
                        Some(format!("{:x}", hash.finalize()));
                    Ok(None)
                }
            }
        },
    ));
    Ok(StagedBundle {
        size,
        chunks,
        digest,
    })
}

fn archive_files(
    bundle: SkillBundle,
    paths: BTreeSet<String>,
    cancel: CancellationToken,
) -> SkillStream {
    Box::pin(futures::stream::try_unfold(
        (bundle, paths.into_iter(), None::<SkillStream>, cancel),
        |(bundle, mut paths, mut current, cancel)| async move {
            loop {
                check_cancel(&cancel)?;
                if let Some(chunks) = current.as_mut() {
                    if let Some(chunk) = chunks.next().await {
                        return Ok(Some((chunk?, (bundle, paths, current, cancel))));
                    }
                }
                let Some(path) = paths.next() else {
                    return Ok(None);
                };
                current = Some(
                    bundle
                        .open_file(&path, bundle.file_size(&path)?, cancel.clone())
                        .await?,
                );
            }
        },
    ))
}

#[cfg(unix)]
mod local {
    use super::*;
    use crate::{
        index::MAX_INDEX_BYTES,
        source::local::{identity, local_stream},
        SkillCatalog, SkillSource,
    };
    use std::{
        fs::File,
        io::{Read, Seek},
        os::unix::fs::FileExt,
    };

    struct ArchiveSource {
        file: Arc<File>,
        identity: SkillFileVersion,
        index: SkillIndex,
        ranges: BTreeMap<String, (u64, u64)>,
        name: String,
    }

    /// Verify the stage digest while reading sequentially, then resolve all
    /// subsequent reads by offsets on the same open descriptor.
    pub async fn open_staged_bundle(
        file: File,
        digest: &str,
        cancel: CancellationToken,
    ) -> SkillResult<Arc<SkillBundle>> {
        if digest.len() != 64
            || !digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(E::Invalid);
        }
        let digest = digest.to_owned();
        let work_cancel = cancel.clone();
        let work = tokio::task::spawn_blocking(move || open(file, &digest, &work_cancel));
        let source = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(E::Cancelled),
            result = work => result.map_err(|_| E::Unavailable)??,
        };
        let name = source.name.clone();
        let index = source.index.clone();
        SkillCatalog::from_index(Arc::new(source), index)?.get(&name)
    }

    fn open(
        mut file: File,
        digest: &str,
        cancel: &CancellationToken,
    ) -> SkillResult<ArchiveSource> {
        let meta = file.metadata().map_err(|_| E::Unavailable)?;
        if !meta.is_file() {
            return Err(E::Invalid);
        }
        let stamp = identity(&meta);
        if stamp.bytes > MAX_ARCHIVE_BYTES {
            return Err(E::Limit);
        }
        file.rewind().map_err(|_| E::Unavailable)?;
        let mut magic = [0u8; MAGIC.len()];
        let mut size = [0u8; 4];
        file.read_exact(&mut magic).map_err(|_| E::Invalid)?;
        file.read_exact(&mut size).map_err(|_| E::Invalid)?;
        if magic != MAGIC {
            return Err(E::Invalid);
        }
        let len = u32::from_be_bytes(size) as usize;
        if len > MAX_INDEX_BYTES {
            return Err(E::Limit);
        }
        let mut header = vec![0u8; len];
        file.read_exact(&mut header).map_err(|_| E::Invalid)?;
        let index = SkillIndex::parse(&header)?;
        let mut descriptors = index.descriptors();
        let name = descriptors.next().ok_or(E::Invalid)?.name;
        if descriptors.next().is_some() {
            return Err(E::Invalid);
        }
        drop(descriptors);
        let mut offset = (MAGIC.len() + 4 + len) as u64;
        let ranges = index
            .entry(&name)?
            .files
            .iter()
            .map(|(path, f)| {
                let next = offset
                    .checked_add(f.bytes)
                    .filter(|n| *n <= stamp.bytes)
                    .ok_or(E::Invalid)?;
                let entry = (path.clone(), (offset, f.bytes));
                offset = next;
                Ok(entry)
            })
            .collect::<SkillResult<_>>()?;
        if offset != stamp.bytes {
            return Err(E::Invalid);
        }
        let mut hash = Sha256::new();
        hash.update(magic);
        hash.update(size);
        hash.update(header);
        let mut pos = (MAGIC.len() + 4 + len) as u64;
        let mut buf = vec![0; 64 * 1024];
        while pos < stamp.bytes {
            check_cancel(cancel)?;
            let take = (stamp.bytes - pos).min(buf.len() as u64) as usize;
            file.read_exact_at(&mut buf[..take], pos)
                .map_err(|_| E::RevisionUnavailable)?;
            hash.update(&buf[..take]);
            pos += take as u64;
        }
        if format!("{:x}", hash.finalize()) != digest
            || identity(&file.metadata().map_err(|_| E::Unavailable)?) != stamp
        {
            return Err(E::RevisionUnavailable);
        }
        Ok(ArchiveSource {
            file: Arc::new(file),
            identity: stamp,
            index,
            ranges,
            name,
        })
    }

    #[async_trait::async_trait]
    impl SkillSource for ArchiveSource {
        async fn index(&self, cancel: CancellationToken) -> SkillResult<SkillIndex> {
            check_cancel(&cancel)?;
            Ok(self.index.clone())
        }

        async fn open_file(
            &self,
            index: &SkillIndex,
            skill: &str,
            path: &str,
            limit: u64,
            cancel: CancellationToken,
        ) -> SkillResult<SkillStream> {
            check_cancel(&cancel)?;
            let locator = index.locate(skill, path)?;
            if skill != self.name || locator != self.index.locate(skill, path)? {
                return Err(E::RevisionUnavailable);
            }
            let (start, size) = self.ranges[path];
            if size > limit {
                return Err(E::Limit);
            }
            Ok(local_stream(
                self.file.clone(),
                start,
                size,
                self.identity.clone(),
                cancel,
            ))
        }
    }
}

#[cfg(unix)]
pub use local::open_staged_bundle;
