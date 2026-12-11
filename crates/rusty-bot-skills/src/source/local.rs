use super::*;
use crate::{
    catalog::metadata, index::MAX_SKILLS, valid_relative_path, SkillFileVersion, SkillIndexEntry,
    MAX_SOURCE_ENTRIES,
};
use rustix::fs::{fstat, open, openat, statat, AtFlags, Dir, FileType, Mode, OFlags};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    os::{
        fd::OwnedFd,
        unix::fs::{FileExt, MetadataExt},
    },
    path::Path,
    sync::Arc,
};

/// Unix local source rooted at an open directory. Traversal opens each component
/// relative to that descriptor with `NOFOLLOW`. Publish revisions in directories
/// that remain immutable; editing a pinned file causes reads to fail closed.
#[derive(Clone)]
pub struct LocalSkillSource(Arc<OwnedFd>);

impl LocalSkillSource {
    pub fn new(root: impl AsRef<Path>) -> SkillResult<Self> {
        let root = open(root.as_ref(), DIRECTORY, Mode::empty()).map_err(io_error)?;
        Ok(Self(Arc::new(root)))
    }

    fn open_path(&self, path: &str) -> SkillResult<std::fs::File> {
        if !valid_relative_path(path) {
            return Err(E::Invalid);
        }
        let mut parts = path.split('/').peekable();
        let mut parent = None;
        while let Some(part) = parts.next() {
            let fd = parent.as_ref().unwrap_or(self.0.as_ref());
            if parts.peek().is_none() {
                let opened = openat(
                    fd,
                    part,
                    OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
                    Mode::empty(),
                )
                .map_err(io_error)?;
                if FileType::from_raw_mode(fstat(&opened).map_err(io_error)?.st_mode)
                    != FileType::RegularFile
                {
                    return Err(E::Invalid);
                }
                return Ok(opened.into());
            }
            parent = Some(openat(fd, part, DIRECTORY, Mode::empty()).map_err(io_error)?);
        }
        Err(E::Invalid)
    }

    fn build_index(&self, cancel: &CancellationToken) -> SkillResult<SkillIndex> {
        let mut files = BTreeMap::new();
        let mut left = MAX_SOURCE_ENTRIES;
        scan(&self.0, "", &mut left, &mut files, cancel)?;
        let roots: BTreeSet<_> = files
            .keys()
            .filter_map(|key| {
                key.strip_suffix("/SKILL.md")
                    .or_else(|| (key == "SKILL.md").then_some(""))
            })
            .collect();
        if roots.len() > MAX_SKILLS {
            return Err(E::Limit);
        }
        let mut entries = BTreeMap::new();
        for root in &roots {
            check_cancel(cancel)?;
            let prefix = if root.is_empty() {
                String::new()
            } else {
                format!("{root}/")
            };
            let path = format!("{prefix}SKILL.md");
            let identity = &files[&path];
            if identity.bytes > 256 * 1024 {
                return Err(E::Limit);
            }
            let mut f = self.open_path(&path)?;
            confirm_file(&f, identity)?;
            let mut instructions = Vec::new();
            (&mut f)
                .take(identity.bytes + 1)
                .read_to_end(&mut instructions)
                .map_err(|_| E::Unavailable)?;
            confirm_file(&f, identity)?;
            if instructions.len() as u64 != identity.bytes {
                return Err(E::RevisionUnavailable);
            }
            let meta = metadata(&instructions)?;
            if !root.is_empty() && root.rsplit('/').next() != Some(&meta.name) {
                return Err(E::Metadata);
            }
            let members = files
                .range(path_prefix_bounds(&prefix))
                .filter_map(|(key, version)| {
                    let rel = key.strip_prefix(&prefix)?;
                    if rel
                        .match_indices('/')
                        .any(|(i, _)| roots.contains(&key[..prefix.len() + i]))
                    {
                        return None;
                    }
                    Some((rel.to_owned(), version.clone()))
                })
                .collect();
            if entries
                .insert(
                    meta.name,
                    SkillIndexEntry {
                        root: (*root).to_owned(),
                        description: meta.description,
                        files: members,
                    },
                )
                .is_some()
            {
                return Err(E::Duplicate);
            }
        }
        SkillIndex::new(entries)
    }
}

fn path_prefix_bounds(prefix: &str) -> (std::ops::Bound<String>, std::ops::Bound<String>) {
    use std::ops::Bound::*;
    if let Some(root) = prefix.strip_suffix('/') {
        (Included(prefix.to_owned()), Excluded(format!("{root}0")))
    } else {
        (Unbounded, Unbounded)
    }
}

const DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::CLOEXEC)
    .union(OFlags::NOFOLLOW);

fn scan(
    fd: &OwnedFd,
    prefix: &str,
    left: &mut usize,
    files: &mut BTreeMap<String, SkillFileVersion>,
    cancel: &CancellationToken,
) -> SkillResult<()> {
    for entry in Dir::read_from(fd).map_err(io_error)? {
        check_cancel(cancel)?;
        let entry = entry.map_err(io_error)?;
        let name = entry.file_name().to_str().map_err(|_| E::Invalid)?;
        if matches!(name, "." | ".." | ".git") {
            continue;
        }
        *left = left.checked_sub(1).ok_or(E::Limit)?;
        let path = format!("{prefix}{name}");
        if !valid_relative_path(&path) {
            return Err(E::Invalid);
        }
        let stat = statat(fd, name, AtFlags::SYMLINK_NOFOLLOW).map_err(io_error)?;
        match FileType::from_raw_mode(stat.st_mode) {
            FileType::Directory => {
                let nested = openat(fd, name, DIRECTORY, Mode::empty()).map_err(io_error)?;
                scan(&nested, &format!("{path}/"), left, files, cancel)?;
            }
            FileType::RegularFile => {
                let opened = openat(
                    fd,
                    name,
                    OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
                    Mode::empty(),
                )
                .map_err(io_error)?;
                let file: std::fs::File = opened.into();
                let meta = file.metadata().map_err(|_| E::Unavailable)?;
                if !meta.is_file() {
                    return Err(E::Invalid);
                }
                files.insert(path, identity(&meta));
            }
            _ => return Err(E::Invalid),
        }
    }
    Ok(())
}

pub(crate) fn identity(meta: &std::fs::Metadata) -> SkillFileVersion {
    SkillFileVersion {
        bytes: meta.len(),
        version: format!(
            "local-v1:{}:{}:{}:{}:{}",
            meta.dev(),
            meta.ino(),
            meta.mtime(),
            meta.mtime_nsec(),
            meta.ctime() as i128 * 1_000_000_000 + meta.ctime_nsec() as i128
        ),
    }
}

fn confirm_file(file: &std::fs::File, expected: &SkillFileVersion) -> SkillResult<()> {
    if identity(&file.metadata().map_err(|_| E::Unavailable)?) == *expected {
        Ok(())
    } else {
        Err(E::RevisionUnavailable)
    }
}

#[async_trait::async_trait]
impl SkillSource for LocalSkillSource {
    async fn index(&self, cancel: CancellationToken) -> SkillResult<SkillIndex> {
        let source = self.clone();
        tokio::task::spawn_blocking(move || source.build_index(&cancel))
            .await
            .map_err(|_| E::Unavailable)?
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
        let (key, identity) = index.locate(skill, path)?;
        if identity.bytes > max_bytes {
            return Err(E::Limit);
        }
        let expected = identity.clone();
        let source = self.clone();
        let (file, expected) = tokio::task::spawn_blocking(move || {
            let file = source.open_path(&key).map_err(|error| match error {
                E::NotFound | E::Invalid => E::RevisionUnavailable,
                error => error,
            })?;
            confirm_file(&file, &expected)?;
            Ok((file, expected))
        })
        .await
        .map_err(|_| E::Unavailable)??;
        Ok(local_stream(
            Arc::new(file),
            0,
            expected.bytes,
            expected,
            cancel,
        ))
    }
}

/// Positional reads protect a staged archive from cross-stream cursor movement.
pub(crate) fn local_stream(
    file: Arc<std::fs::File>,
    start: u64,
    size: u64,
    expected: SkillFileVersion,
    cancel: CancellationToken,
) -> SkillStream {
    let expected = Arc::new(expected);
    Box::pin(futures::stream::try_unfold(
        (file, start, size, expected, cancel),
        |(file, offset, left, expected, cancel)| async move {
            check_cancel(&cancel)?;
            let read = file.clone();
            let identity = expected.clone();
            let job = tokio::task::spawn_blocking(move || {
                confirm_file(&read, &identity)?;
                let mut data = vec![0u8; left.min(CHUNK_BYTES as u64) as usize];
                if !data.is_empty() {
                    read.read_exact_at(&mut data, offset)
                        .map_err(|_| E::RevisionUnavailable)?;
                    confirm_file(&read, &identity)?;
                }
                Ok::<_, E>(data)
            });
            let data = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(E::Cancelled),
                data = job => data.map_err(|_| E::Unavailable)??,
            };
            let len = data.len() as u64;
            Ok((len != 0).then(|| {
                (
                    Bytes::from(data),
                    (file, offset + len, left - len, expected, cancel),
                )
            }))
        },
    ))
}

fn io_error(error: rustix::io::Errno) -> E {
    use rustix::io::Errno;
    match error {
        Errno::NOENT => E::NotFound,
        Errno::LOOP | Errno::NOTDIR => E::Invalid,
        _ => E::Unavailable,
    }
}
