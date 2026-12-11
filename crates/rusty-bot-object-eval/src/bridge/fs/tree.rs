use super::{Entry, FsError, FsResult, Kind};
use rusty_bot_objects::{ScratchFile, MAX_KEY_BYTES};
use std::collections::{BTreeMap, VecDeque};

pub(super) const SCRATCH: &str = "scratch";
// Resident namespace metadata, independent of the number of mutations made.
const MAX_NODES: usize = 16 * 1024;
const MAX_DEPTH: usize = 64;

pub(super) struct Path {
    pub key: String,
    pub directory: bool,
}

impl Path {
    pub fn new(raw: &str) -> FsResult<Self> {
        if raw.is_empty() {
            return Err(FsError::Missing);
        }
        if raw.len() > MAX_KEY_BYTES + 1 || raw.contains('\\') || raw.chars().any(char::is_control)
        {
            return Err(FsError::Invalid);
        }
        let mut parts = Vec::new();
        for part in raw.split('/') {
            match part {
                "" | "." => (),
                ".." => return Err(FsError::Invalid),
                part => parts.push(part),
            }
        }
        let key = parts.join("/");
        if key.len() > MAX_KEY_BYTES || parts.len() > MAX_DEPTH {
            return Err(FsError::Invalid);
        }
        Ok(Self {
            directory: key.is_empty() || raw.ends_with('/') || raw.rsplit('/').next() == Some("."),
            key,
        })
    }

    pub fn scratch(&self) -> bool {
        within(&self.key, SCRATCH)
    }

    /// The only mutable namespace. Its root cannot itself be removed or moved.
    pub fn mutable(&self) -> FsResult<()> {
        if !self.scratch() {
            Err(FsError::ReadOnly)
        } else if self.key == SCRATCH {
            Err(FsError::Busy)
        } else {
            Ok(())
        }
    }

    pub fn created_name(&self, raw: &str, key: &str) -> String {
        if key == self.key && raw.trim_end_matches('/').rsplit('/').next() != Some(".") {
            return raw.into();
        }
        // Recursive mkdir returns the argument spelling of the first created
        // ancestor, not its normalized storage key. Trim its one separator.
        let depth = key.split('/').count();
        let mut seen = 0;
        let mut offset = 0;
        for segment in raw.split_inclusive('/') {
            let part = segment.trim_end_matches('/');
            if !part.is_empty() && part != "." {
                seen += 1;
                if seen == depth {
                    let end = offset + part.len();
                    let slashes = raw.as_bytes()[end..]
                        .iter()
                        .take_while(|&&byte| byte == b'/')
                        .count();
                    return raw[..end + slashes.saturating_sub(1)].into();
                }
            }
            offset += segment.len();
        }
        // A validated path always contains the prefix chosen by the tree.
        key.into()
    }
}

pub(super) fn within(path: &str, parent: &str) -> bool {
    path == parent
        || path
            .strip_prefix(parent)
            .is_some_and(|tail| tail.starts_with('/'))
}

pub(super) fn parent(key: &str) -> &str {
    key.rsplit_once('/').map_or("", |(head, _)| head)
}

/// Return an addressable file key or a zero-byte directory marker. Do not
/// reinterpret opaque keys via path normalization.
pub(super) fn stored_key(key: &str, size: u64) -> Option<(&str, Kind)> {
    let (key, kind) = match key.strip_suffix('/') {
        Some(key) if size == 0 => (key, Kind::Directory),
        Some(_) => return None,
        None => (key, Kind::File(size)),
    };
    let path = Path::new(key).ok()?;
    (path.key == key && !path.scratch()).then_some((key, kind))
}

#[derive(Clone)]
pub(super) enum Node {
    Directory,
    File(ScratchFile),
}
impl Node {
    fn kind(&self) -> Kind {
        match self {
            Self::Directory => Kind::Directory,
            Self::File(file) => Kind::File(file.size()),
        }
    }
}

/// Contains only names and immutable, quota-charged scratch snapshots. The
/// directory root is implicit and the mutable tree never calls a backend.
#[derive(Clone, Default)]
pub(in crate::bridge) struct Tree(BTreeMap<String, Node>);

impl Tree {
    pub(super) fn kind(&self, path: &Path) -> FsResult<Kind> {
        if path.key == SCRATCH {
            return Ok(Kind::Directory);
        }
        self.parents(&path.key)?;
        let kind = self.0.get(&path.key).ok_or(FsError::Missing)?.kind();
        if path.directory && !kind.directory() {
            return Err(FsError::NotDirectory);
        }
        Ok(kind)
    }

    pub(super) fn file(&self, path: &Path) -> FsResult<&ScratchFile> {
        self.kind(path)?;
        match self.0.get(&path.key) {
            Some(Node::File(file)) => Ok(file),
            _ => Err(FsError::IsDirectory),
        }
    }

    fn parents(&self, key: &str) -> FsResult<()> {
        for (index, _) in key.match_indices('/').skip(1) {
            match self.0.get(&key[..index]) {
                Some(Node::Directory) => (),
                Some(Node::File(_)) => return Err(FsError::NotDirectory),
                None => return Err(FsError::Missing),
            }
        }
        Ok(())
    }

    pub(super) fn mkdir(
        &mut self,
        path: &Path,
        recursive: bool,
        reserved: usize,
    ) -> FsResult<Option<String>> {
        if path.key == SCRATCH {
            return if recursive {
                Ok(None)
            } else {
                Err(FsError::Exists)
            };
        }
        path.mutable()?;
        if !recursive {
            self.parents(&path.key)?;
            if self.0.contains_key(&path.key) {
                return Err(FsError::Exists);
            }
            self.check_capacity(1 + reserved)?;
            self.0.insert(path.key.clone(), Node::Directory);
            return Ok(None);
        }
        let mut missing = Vec::new();
        let prefixes = path
            .key
            .match_indices('/')
            .skip(1)
            .map(|(index, _)| &path.key[..index]);
        for key in prefixes.chain(std::iter::once(path.key.as_str())) {
            match self.0.get(key) {
                Some(Node::Directory) => (),
                Some(Node::File(_)) => {
                    return Err(if key == path.key {
                        FsError::Exists
                    } else {
                        FsError::NotDirectory
                    })
                }
                None => missing.push(key),
            }
        }
        self.check_capacity(missing.len() + reserved)?;
        let first = missing.first().map(|key| (*key).to_owned());
        for key in missing {
            self.0.insert(key.into(), Node::Directory);
        }
        Ok(first)
    }

    pub(super) fn prepare_file(
        &self,
        path: &Path,
        exclusive: bool,
        reserved: usize,
    ) -> FsResult<Option<&ScratchFile>> {
        path.mutable()?;
        self.parents(&path.key)?;
        if path.directory {
            return Err(FsError::IsDirectory);
        }
        match self.0.get(&path.key) {
            Some(_) if exclusive => Err(FsError::Exists),
            Some(Node::Directory) => Err(FsError::IsDirectory),
            Some(Node::File(file)) => Ok(Some(file)),
            None => {
                self.check_capacity(1 + reserved)?;
                Ok(None)
            }
        }
    }

    pub(super) fn contains(&self, key: &str) -> bool {
        self.0.contains_key(key)
    }

    pub(super) fn finish_file(&mut self, key: String, file: ScratchFile) {
        self.0.insert(key, Node::File(file));
    }

    pub(super) fn list(&self, path: &Path) -> FsResult<VecDeque<Entry>> {
        if !self.kind(path)?.directory() {
            return Err(FsError::NotDirectory);
        }
        Ok(self
            .0
            .iter()
            .filter(|(key, _)| parent(key) == path.key)
            .map(|(key, node)| {
                Entry::new(
                    key.rsplit('/').next().unwrap_or_default(),
                    node.kind().directory(),
                )
            })
            .collect())
    }

    pub(super) fn unlink(&mut self, path: &Path) -> FsResult<()> {
        path.mutable()?;
        self.file(path)?;
        self.0.remove(&path.key);
        Ok(())
    }

    pub(super) fn remove(
        &mut self,
        path: &Path,
        directory_only: bool,
        recursive: bool,
        force: bool,
    ) -> FsResult<()> {
        path.mutable()?;
        match self.kind(path) {
            Err(FsError::Missing) if force => return Ok(()),
            result => match result? {
                Kind::File(_) if directory_only => return Err(FsError::NotDirectory),
                Kind::Directory if !directory_only && !recursive => {
                    return Err(FsError::RemoveDirectory)
                }
                Kind::Directory if !recursive && self.has_children(&path.key) => {
                    return Err(FsError::NotEmpty)
                }
                _ => (),
            },
        }
        self.0.retain(|key, _| !within(key, &path.key));
        Ok(())
    }

    pub(super) fn rename(&mut self, old: &Path, new: &Path) -> FsResult<()> {
        old.mutable()?;
        new.mutable()?;
        let kind = self.kind(old)?;
        self.parents(&new.key)?;
        if new.directory && !kind.directory() {
            return Err(FsError::NotDirectory);
        }
        if old.key == new.key {
            return Ok(());
        }
        if within(&new.key, &old.key) {
            return Err(FsError::Invalid);
        }
        match self.0.get(&new.key) {
            Some(Node::Directory) if !kind.directory() => return Err(FsError::IsDirectory),
            Some(Node::File(_)) if kind.directory() => return Err(FsError::NotDirectory),
            Some(Node::Directory) if self.has_children(&new.key) => return Err(FsError::NotEmpty),
            _ => (),
        }
        // Validate the entire move before removing any names. There can be no
        // target descendants: the destination is absent, a file or an empty dir.
        let mut moved = Vec::new();
        for key in self.0.keys().filter(|key| within(key, &old.key)) {
            let target = format!("{}{}", new.key, &key[old.key.len()..]);
            Path::new(&target)?;
            moved.push((key.clone(), target));
        }
        for (key, target) in moved {
            if let Some(node) = self.0.remove(&key) {
                self.0.insert(target, node);
            }
        }
        Ok(())
    }

    fn has_children(&self, key: &str) -> bool {
        self.0
            .keys()
            .any(|child| child != key && within(child, key))
    }

    fn check_capacity(&self, additional: usize) -> FsResult<()> {
        if self.0.len() + additional > MAX_NODES {
            Err(FsError::Limit)
        } else {
            Ok(())
        }
    }
}
