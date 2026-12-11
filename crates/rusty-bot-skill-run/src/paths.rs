use futures::StreamExt;
use rustix::fs::{fstat, linkat, open, openat, statat, unlinkat, AtFlags, FileType, Mode, OFlags};
use rusty_bot_skills::{OutputFile, SkillStream, MAX_RUN_FILE_BYTES};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::{OsStr, OsString},
    fs::File,
    io::{self, Read},
    os::fd::OwnedFd,
    path::{Path, PathBuf},
};
use tokio::{
    io::AsyncWriteExt,
    signal::unix::{signal, SignalKind},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

pub(crate) type Inputs = BTreeMap<String, SkillStream>;

pub(crate) fn regular_file(path: &Path) -> io::Result<File> {
    // O_NONBLOCK prevents a pipe or device at an input path from stalling
    // before we can reject it. The final path component cannot be a symlink.
    let fd = open(
        path,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::empty(),
    )?;
    if FileType::from_raw_mode(fstat(&fd)?.st_mode) != FileType::RegularFile {
        return Err(io::Error::other("input must be a regular file"));
    }
    Ok(fd.into())
}

pub(crate) fn read_limited(path: &Path, limit: usize) -> io::Result<Vec<u8>> {
    let file = regular_file(path)?;
    if file.metadata()?.len() > limit as u64 {
        return Err(io::Error::other("file exceeds its size limit"));
    }
    let mut data = Vec::new();
    file.take((limit + 1) as u64).read_to_end(&mut data)?;
    if data.len() > limit {
        return Err(io::Error::other("file exceeds its size limit"));
    }
    Ok(data)
}

pub(crate) fn cancel_on_signal(cancel: CancellationToken) -> io::Result<JoinHandle<()>> {
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(tokio::spawn(async move {
        tokio::select! {
            _ = interrupt.recv() => {},
            _ = terminate.recv() => {},
        }
        cancel.cancel();
    }))
}

fn check(cancel: &CancellationToken) -> io::Result<()> {
    if cancel.is_cancelled() {
        Err(io::Error::other("skill operation cancelled"))
    } else {
        Ok(())
    }
}

/// Prepare every output privately. Link to its requested name only after all
/// bytes are staged and the guest has succeeded. Linking is create-only. If any
/// install step fails, Drop rolls back the links made by this invocation.
pub(crate) struct OutputSet {
    targets: BTreeMap<String, Target>,
    committed: bool,
}

struct Target {
    path: PathBuf,
    dir: OwnedFd,
    name: OsString,
    staged: Option<Staged>,
    installed: bool,
}

struct Staged {
    name: String,
    size: u64,
}

impl OutputSet {
    pub(crate) fn new(bindings: Vec<(String, PathBuf)>) -> io::Result<Self> {
        let mut targets = BTreeMap::new();
        let mut seen = BTreeSet::new();
        for (binding, path) in bindings {
            let name = path
                .file_name()
                .ok_or_else(|| io::Error::other("output must name a new file"))?
                .to_owned();
            let parent = path
                .parent()
                .filter(|path| !path.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            let dir = open(
                parent,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
            )?;
            let stat = fstat(&dir)?;
            match statat(&dir, &name, AtFlags::SYMLINK_NOFOLLOW) {
                Err(rustix::io::Errno::NOENT) => {}
                Err(error) => return Err(error.into()),
                Ok(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "output file already exists",
                    ))
                }
            }
            if !seen.insert((stat.st_dev, stat.st_ino, name.clone()))
                || targets.contains_key(&binding)
            {
                return Err(io::Error::other("duplicate output destination or binding"));
            }
            targets.insert(
                binding,
                Target {
                    path,
                    dir,
                    name,
                    staged: None,
                    installed: false,
                },
            );
        }
        Ok(Self {
            targets,
            committed: false,
        })
    }

    pub(crate) fn names(&self) -> Vec<String> {
        self.targets.keys().cloned().collect()
    }

    pub(crate) async fn stage(
        &mut self,
        mut files: BTreeMap<String, OutputFile>,
        cancel: &CancellationToken,
    ) -> io::Result<()> {
        if files.keys().ne(self.targets.keys()) {
            return Err(io::Error::other("missing or unexpected output"));
        }
        let mut total = 0u64;
        for (binding, target) in &mut self.targets {
            check(cancel)?;
            let OutputFile { size, mut chunks } = files
                .remove(binding)
                .ok_or_else(|| io::Error::other("missing output"))?;
            total = total
                .checked_add(size)
                .filter(|&n| n <= MAX_RUN_FILE_BYTES)
                .ok_or_else(|| io::Error::other("output files exceed the invocation limit"))?;
            let name = format!(".skill-run-{}.tmp", uuid::Uuid::new_v4().simple());
            let fd = openat(
                &target.dir,
                &name,
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            )?;
            target.staged = Some(Staged { name, size });
            let mut file = tokio::fs::File::from_std(fd.into());
            let mut remaining = size;
            loop {
                let next = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return check(cancel),
                    next = chunks.next() => next,
                };
                let Some(chunk) = next else {
                    break;
                };
                let chunk = chunk.map_err(io::Error::other)?;
                remaining = remaining
                    .checked_sub(chunk.len() as u64)
                    .filter(|_| !chunk.is_empty())
                    .ok_or_else(|| io::Error::other("invalid output stream"))?;
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return check(cancel),
                    result = file.write_all(&chunk) => result?,
                }
            }
            if remaining != 0 {
                return Err(io::Error::other("incomplete output stream"));
            }
            file.flush().await?;
        }
        check(cancel)
    }

    pub(crate) fn references(&self) -> BTreeMap<&str, Value> {
        self.targets
            .iter()
            .filter_map(|(name, target)| {
                let size = target.staged.as_ref()?.size;
                Some((name.as_str(), json!({"path":target.path, "size":size})))
            })
            .collect()
    }

    pub(crate) fn install(&mut self, cancel: &CancellationToken) -> io::Result<()> {
        for target in self.targets.values_mut() {
            check(cancel)?;
            let staged = target
                .staged
                .as_ref()
                .ok_or_else(|| io::Error::other("output not staged"))?;
            linkat(
                &target.dir,
                &staged.name,
                &target.dir,
                &target.name,
                AtFlags::empty(),
            )?;
            target.installed = true;
        }
        check(cancel)
    }

    pub(crate) fn finish(mut self) {
        self.committed = true;
    }
}

impl Drop for OutputSet {
    fn drop(&mut self) {
        for target in self.targets.values() {
            let Some(staged) = &target.staged else {
                continue;
            };
            if !self.committed
                && target.installed
                && same_file(&target.dir, staged.name.as_ref(), &target.name)
            {
                let _ = unlinkat(&target.dir, &target.name, AtFlags::empty());
            }
            let _ = unlinkat(&target.dir, &staged.name, AtFlags::empty());
        }
    }
}

fn same_file(dir: &OwnedFd, a: &OsStr, b: &OsStr) -> bool {
    let a = statat(dir, a, AtFlags::SYMLINK_NOFOLLOW);
    let b = statat(dir, b, AtFlags::SYMLINK_NOFOLLOW);
    matches!((a, b), (Ok(a), Ok(b)) if a.st_dev == b.st_dev && a.st_ino == b.st_ino)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn conflict_during_commit_rolls_back_other_outputs() {
        let root = tempfile::tempdir().unwrap();
        let a = root.path().join("a");
        let b = root.path().join("b");
        let mut outputs =
            OutputSet::new(vec![("a".into(), a.clone()), ("b".into(), b.clone())]).unwrap();
        let file = || OutputFile {
            size: 0,
            chunks: Box::pin(futures::stream::empty()),
        };
        let cancel = CancellationToken::new();
        outputs
            .stage(
                BTreeMap::from([("a".into(), file()), ("b".into(), file())]),
                &cancel,
            )
            .await
            .unwrap();
        std::fs::write(&b, b"before").unwrap();
        assert_eq!(
            outputs.install(&cancel).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        drop(outputs);
        assert!(!a.exists());
        assert_eq!(std::fs::read(&b).unwrap(), b"before");
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
    }
}
