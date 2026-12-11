//! The eval file API over read-only objects and a private scratch tree.
mod directory;
mod skills;
mod tree;

use self::{
    directory::{Directory, StoredDirectory},
    tree::{within, Path},
};
use super::{encode, json_value, Bridge, ByteReader, CHUNK_BYTES, MAX_EXCHANGE_BYTES};
use crate::EvalFunctionFileError;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use futures::StreamExt;
use rusty_bot_objects::{
    ArtifactRead, InputRef, ObjectError, ObjectResult, ObjectStream, ScratchWriter,
    MAX_CHUNK_BYTES, MAX_OBJECT_BYTES,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
pub(super) use tree::Tree;

#[derive(Clone)]
pub(super) enum FsError {
    Missing,
    Invalid,
    Ambiguous,
    ReadOnly,
    Busy,
    Exists,
    NotDirectory,
    IsDirectory,
    RemoveDirectory,
    NotEmpty,
    BadHandle,
    DirClosed,
    Limit,
    Object(ObjectError),
}

type FsResult<T> = Result<T, FsError>;

impl From<ObjectError> for FsError {
    fn from(error: ObjectError) -> Self {
        Self::Object(error)
    }
}

impl From<FsError> for EvalFunctionFileError {
    fn from(error: FsError) -> Self {
        Self::new(error.code())
    }
}

impl FsError {
    pub(super) fn code(&self) -> &'static str {
        match self {
            Self::Missing | Self::Object(ObjectError::NotFound) => "ENOENT",
            Self::Invalid | Self::Ambiguous | Self::Object(ObjectError::Invalid(_)) => "EINVAL",
            Self::ReadOnly => "EROFS",
            Self::Busy => "EBUSY",
            Self::Exists | Self::Object(ObjectError::Conflict) => "EEXIST",
            Self::NotDirectory => "ENOTDIR",
            Self::IsDirectory => "EISDIR",
            Self::RemoveDirectory => "ERR_FS_EISDIR",
            Self::NotEmpty => "ENOTEMPTY",
            Self::BadHandle => "EBADF",
            Self::DirClosed => "ERR_DIR_CLOSED",
            Self::Limit | Self::Object(ObjectError::Limit) => "ENOSPC",
            Self::Object(ObjectError::Unsupported) => "ENOTSUP",
            Self::Object(ObjectError::Timeout) => "ETIMEDOUT",
            Self::Object(ObjectError::Cancelled) => "ABORT_ERR",
            Self::Object(ObjectError::Unavailable | ObjectError::Uncertain) => "EIO",
        }
    }

    pub(super) fn message(&self) -> String {
        match self {
            Self::Missing => "file or directory not found",
            Self::Invalid => "invalid objectFs path or argument",
            Self::Ambiguous => "object keys collide as a file and directory",
            Self::ReadOnly => "stored objects are read-only; write under /scratch/",
            Self::Busy => "path is reserved or has an unfinished writer",
            Self::Exists => "file or directory already exists",
            Self::NotDirectory => "not a directory",
            Self::IsDirectory => "path is a directory",
            Self::RemoveDirectory => "rm of a directory requires recursive: true",
            Self::NotEmpty => "directory is not empty",
            Self::BadHandle => "invalid or closed file handle",
            Self::DirClosed => "directory handle is closed",
            Self::Limit => "objectFs operation exceeded its limit",
            Self::Object(error) => return error.to_string(),
        }
        .into()
    }
}

#[derive(Clone, Copy)]
enum Kind {
    Directory,
    File(u64),
}
impl Kind {
    fn directory(self) -> bool {
        matches!(self, Self::Directory)
    }
}

#[derive(Serialize)]
struct Entry {
    name: String,
    directory: bool,
}
impl Entry {
    fn new(name: &str, directory: bool) -> Self {
        Self {
            name: name.into(),
            directory,
        }
    }
}

pub(super) struct Handle(Resource);
enum Resource {
    Read(ByteReader),
    Write(Writer),
    Directory(Directory),
}
struct Writer {
    key: String,
    data: ScratchWriter,
    failed: Option<FsError>,
}

#[derive(Clone, Copy, Deserialize)]
pub(super) enum Flag {
    #[serde(rename = "r")]
    Read,
    #[serde(rename = "w")]
    Write,
    #[serde(rename = "wx")]
    Exclusive,
    #[serde(rename = "a")]
    Append,
    #[serde(rename = "ax")]
    AppendExclusive,
}
impl Flag {
    fn exclusive(self) -> bool {
        matches!(self, Self::Exclusive | Self::AppendExclusive)
    }
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Request {
    Stat {
        path: String,
        #[serde(default)]
        bigint: bool,
    },
    ReadDir {
        path: String,
    },
    OpenDir {
        path: String,
    },
    NextDir {
        handle: u32,
    },
    CloseDir {
        handle: u32,
    },
    Mkdir {
        path: String,
        recursive: bool,
    },
    Remove {
        path: String,
        directory_only: bool,
        recursive: bool,
        force: bool,
    },
    Unlink {
        path: String,
    },
    Rename {
        old: String,
        new: String,
    },
    Copy {
        source: String,
        dest: String,
        exclusive: bool,
    },
    Open {
        path: String,
        flag: Flag,
    },
    ReadFile {
        path: String,
    },
    WriteSmall {
        path: String,
        flag: Flag,
        data: String,
    },
    Read {
        handle: u32,
        length: usize,
    },
    Write {
        handle: u32,
        data: String,
    },
    Close {
        handle: u32,
    },
    Abort {
        handle: u32,
    },
    Publish {
        path: String,
        key: String,
        if_version: Option<String>,
    },
}

impl Bridge {
    pub(super) async fn dispatch_fs(&mut self, request: Request) -> FsResult<Value> {
        match request {
            Request::Stat { path, bigint } => {
                let kind = self.fs_kind(&Path::new(&path)?).await?;
                let size = match kind {
                    Kind::File(size) => size,
                    Kind::Directory => 0,
                };
                // JSON numbers would lose precision when parsed by JavaScript.
                let size = if bigint {
                    Value::String(size.to_string())
                } else {
                    Value::from(size)
                };
                Ok(json!({"size":size,"directory":kind.directory()}))
            }
            Request::ReadDir { path } => {
                let mut directory = self.fs_directory(&Path::new(&path)?).await?;
                let mut entries = Vec::new();
                // Keep even the intermediate list bounded by the reply size.
                let mut remaining = MAX_EXCHANGE_BYTES - 32;
                while let Some(entry) = directory.next(&self.io, &self.budget).await? {
                    let len = encode(&entry, remaining).ok_or(FsError::Limit)?.len();
                    remaining = remaining.checked_sub(len + 1).ok_or(FsError::Limit)?;
                    entries.push(entry);
                }
                entries.sort_unstable_by(|a, b| a.name.cmp(&b.name));
                Ok(json_value(entries)?)
            }
            Request::OpenDir { path } => {
                self.check_handle_capacity()?;
                let dir = self.fs_directory(&Path::new(&path)?).await?;
                self.insert_fs(Resource::Directory(dir))
            }
            Request::NextDir { handle } => {
                let Some(Handle(Resource::Directory(dir))) = self.handles.get_mut(&handle) else {
                    return Err(FsError::DirClosed);
                };
                Ok(json_value(dir.next(&self.io, &self.budget).await?)?)
            }
            Request::CloseDir { handle } => {
                if !matches!(
                    self.handles.get(&handle),
                    Some(Handle(Resource::Directory(_)))
                ) {
                    return Err(FsError::DirClosed);
                }
                self.handles.remove(&handle);
                Ok(Value::Null)
            }
            Request::Mkdir {
                path: raw,
                recursive,
            } => {
                let path = Path::new(&raw)?;
                self.fs_idle(&path.key, false)?;
                let reserved = self.reserved_names();
                let first = self.fs.mkdir(&path, recursive, reserved)?;
                Ok(json_value(first.map(|key| path.created_name(&raw, &key)))?)
            }
            Request::Unlink { path } => {
                let path = Path::new(&path)?;
                path.mutable()?;
                self.fs_idle(&path.key, true)?;
                self.fs.unlink(&path)?;
                Ok(Value::Null)
            }
            Request::Remove {
                path,
                directory_only,
                recursive,
                force,
            } => {
                let path = Path::new(&path)?;
                path.mutable()?;
                self.fs_idle(&path.key, true)?;
                self.fs.remove(&path, directory_only, recursive, force)?;
                Ok(Value::Null)
            }
            Request::Rename { old, new } => {
                let old = Path::new(&old)?;
                let new = Path::new(&new)?;
                old.mutable()?;
                new.mutable()?;
                self.fs_idle(&old.key, true)?;
                self.fs_idle(&new.key, true)?;
                self.fs.rename(&old, &new)?;
                Ok(Value::Null)
            }
            Request::Copy {
                source,
                dest,
                exclusive,
            } => {
                self.check_handle_capacity()?;
                self.fs_copy(Path::new(&source)?, Path::new(&dest)?, exclusive)
                    .await?;
                Ok(Value::Null)
            }
            Request::Open { path, flag } => {
                self.check_handle_capacity()?;
                let path = Path::new(&path)?;
                let resource = if matches!(flag, Flag::Read) {
                    let read = self.fs_open_read(&path).await?;
                    Resource::Read(ByteReader::new(read.chunks))
                } else {
                    Resource::Write(self.fs_writer(path, flag).await?)
                };
                self.insert_fs(resource)
            }
            Request::ReadFile { path } => {
                self.check_handle_capacity()?;
                let read = self.fs_open_read(&Path::new(&path)?).await?;
                let size = read.size as usize;
                let chunks = read.chunks;
                if size <= CHUNK_BYTES {
                    let data = read_all(chunks, size).await?;
                    return Ok(json!({"data":STANDARD.encode(data)}));
                }
                let handle = self.insert_fs(Resource::Read(ByteReader::new(chunks)))?;
                Ok(json!({"handle":handle, "size":size}))
            }
            Request::WriteSmall { path, flag, data } => {
                self.check_handle_capacity()?;
                if matches!(flag, Flag::Read) {
                    return Err(FsError::BadHandle);
                }
                let mut writer = self.fs_writer(Path::new(&path)?, flag).await?;
                write_bytes(&mut writer.data, &data)?;
                self.fs_finish(writer)?;
                Ok(Value::Null)
            }
            Request::Read { handle, length } => {
                if length > CHUNK_BYTES {
                    return Err(FsError::Limit);
                }
                let Some(Handle(Resource::Read(reader))) = self.handles.get_mut(&handle) else {
                    return Err(FsError::BadHandle);
                };
                Ok(Value::String(
                    reader
                        .read(length)
                        .await?
                        .map_or_else(String::new, |bytes| STANDARD.encode(bytes)),
                ))
            }
            Request::Write { handle, data } => {
                let Some(Handle(Resource::Write(writer))) = self.handles.get_mut(&handle) else {
                    return Err(FsError::BadHandle);
                };
                if let Some(error) = &writer.failed {
                    return Err(error.clone());
                }
                let result = write_bytes(&mut writer.data, &data);
                writer.failed = result.as_ref().err().cloned();
                Ok(Value::from(result?))
            }
            Request::Close { handle } => {
                if !matches!(
                    self.handles.get(&handle),
                    Some(Handle(Resource::Read(_) | Resource::Write(_)))
                ) {
                    return Err(FsError::BadHandle);
                }
                if let Some(Handle(Resource::Write(writer))) = self.handles.remove(&handle) {
                    self.fs_finish(writer)?;
                }
                Ok(Value::Null)
            }
            Request::Abort { handle } => {
                if !matches!(self.handles.get(&handle), Some(Handle(Resource::Write(_)))) {
                    return Err(FsError::BadHandle);
                }
                self.handles.remove(&handle);
                Ok(Value::Null)
            }
            Request::Publish {
                path,
                key,
                if_version,
            } => {
                if !self.allow_publish {
                    return Err(ObjectError::Unsupported.into());
                }
                let path = Path::new(&path)?;
                if !path.scratch() {
                    return Err(FsError::ReadOnly);
                }
                self.fs_idle(&path.key, false)?;
                let file = self.fs.file(&path)?.clone();
                self.queue_publish(file, key, if_version)?;
                Ok(Value::Null)
            }
        }
    }

    pub(crate) async fn read_function_file(
        &mut self,
        path: &str,
    ) -> Result<Vec<u8>, EvalFunctionFileError> {
        self.check_function_io()?;
        let read = self.fs_open_read(&Path::new(path)?).await?;
        let size = read.size as usize;
        Ok(read_all(read.chunks, size).await.map_err(FsError::from)?)
    }

    pub(crate) async fn write_function_file(
        &mut self,
        path: &str,
        bytes: &[u8],
    ) -> Result<(), EvalFunctionFileError> {
        self.check_function_io()?;
        let mut writer = self.fs_writer(Path::new(path)?, Flag::Write).await?;
        for chunk in bytes.chunks(MAX_CHUNK_BYTES) {
            writer.data.write_chunk(chunk).map_err(FsError::from)?;
        }
        self.fs_finish(writer)?;
        Ok(())
    }

    fn check_function_io(&self) -> FsResult<()> {
        self.budget.check()?;
        self.check_handle_capacity()?;
        Ok(())
    }

    fn insert_fs(&mut self, resource: Resource) -> FsResult<Value> {
        Ok(self.insert(Handle(resource))?)
    }

    fn writers(&self) -> impl Iterator<Item = &Writer> {
        self.handles.values().filter_map(|slot| match slot {
            Handle(Resource::Write(writer)) => Some(writer),
            _ => None,
        })
    }

    fn fs_idle(&self, key: &str, include_descendants: bool) -> FsResult<()> {
        if self.writers().any(|writer| {
            within(key, &writer.key) || include_descendants && within(&writer.key, key)
        }) {
            Err(FsError::Busy)
        } else {
            Ok(())
        }
    }

    fn reserved_names(&self) -> usize {
        self.writers()
            .filter(|writer| !self.fs.contains(&writer.key))
            .count()
    }

    async fn fs_store_parents(&mut self, key: &str) -> FsResult<()> {
        for (index, _) in key.match_indices('/') {
            if self.fs_metadata(&key[..index]).await?.is_some() {
                return Err(FsError::NotDirectory);
            }
        }
        Ok(())
    }

    async fn fs_metadata(&mut self, key: &str) -> FsResult<Option<u64>> {
        match self.metadata(key).await {
            Ok(metadata) => Ok(Some(metadata.size)),
            Err(ObjectError::NotFound) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    async fn fs_kind(&mut self, path: &Path) -> FsResult<Kind> {
        if path.key.is_empty() {
            return Ok(Kind::Directory);
        }
        if path.scratch() {
            return self.fs.kind(path);
        }
        self.fs_store_parents(&path.key).await?;
        if let Some(size) = self.fs_metadata(&path.key).await? {
            return if path.directory {
                Err(FsError::NotDirectory)
            } else {
                Ok(Kind::File(size))
            };
        }
        self.fs_stored_dir(&path.key).await?;
        Ok(Kind::Directory)
    }

    async fn fs_stored_dir(&mut self, key: &str) -> FsResult<StoredDirectory> {
        StoredDirectory::open(key, &self.io, &self.budget).await
    }

    async fn fs_directory(&mut self, path: &Path) -> FsResult<Directory> {
        if path.scratch() {
            return Ok(Directory::Scratch(self.fs.list(path)?));
        }
        if !path.key.is_empty() {
            self.fs_store_parents(&path.key).await?;
            if self.fs_metadata(&path.key).await?.is_some() {
                return Err(FsError::NotDirectory);
            }
        }
        Ok(Directory::Stored(self.fs_stored_dir(&path.key).await?))
    }

    async fn fs_open_read(&mut self, path: &Path) -> FsResult<ArtifactRead> {
        if path.key.is_empty() {
            return Err(FsError::IsDirectory);
        }
        if path.scratch() {
            return Ok(self.fs.file(path)?.open(MAX_OBJECT_BYTES, &self.budget)?);
        }
        self.fs_store_parents(&path.key).await?;
        if path.directory {
            if self.fs_metadata(&path.key).await?.is_some() {
                return Err(FsError::NotDirectory);
            }
            self.fs_stored_dir(&path.key).await?;
            return Err(FsError::IsDirectory);
        }
        let input = InputRef::Object {
            key: path.key.clone(),
        };
        let read = match self.io.open(&input, MAX_OBJECT_BYTES, &self.budget).await {
            Ok(read) => read,
            Err(ObjectError::NotFound) => {
                self.fs_stored_dir(&path.key).await?;
                return Err(FsError::IsDirectory);
            }
            Err(error) => return Err(error.into()),
        };
        Ok(read)
    }

    async fn fs_writer(&mut self, path: Path, flag: Flag) -> FsResult<Writer> {
        path.mutable()?;
        self.fs_idle(&path.key, true)?;
        let previous = self
            .fs
            .prepare_file(&path, flag.exclusive(), self.reserved_names())?;
        let append = match (flag, previous) {
            (Flag::Append, Some(file)) => Some(file.open(MAX_OBJECT_BYTES, &self.budget)?),
            _ => None,
        };
        let mut writer = Writer {
            key: path.key,
            data: self.io.create_scratch(self.budget.clone())?,
            failed: None,
        };
        if let Some(read) = append {
            copy_chunks(read.chunks, &mut writer.data).await?;
        }
        Ok(writer)
    }

    async fn fs_copy(&mut self, from: Path, to: Path, exclusive: bool) -> FsResult<()> {
        to.mutable()?;
        self.fs_idle(&to.key, true)?;
        if from.key == to.key && !exclusive {
            self.fs.file(&from)?;
            self.fs.prepare_file(&to, false, self.reserved_names())?;
            return Ok(());
        }
        let flag = if exclusive {
            Flag::Exclusive
        } else {
            Flag::Write
        };
        let mut writer = self.fs_writer(to, flag).await?;
        let read = self.fs_open_read(&from).await?;
        copy_chunks(read.chunks, &mut writer.data).await?;
        self.fs_finish(writer)
    }

    fn fs_finish(&mut self, writer: Writer) -> FsResult<()> {
        if let Some(error) = writer.failed {
            return Err(error);
        }
        self.fs.finish_file(writer.key, writer.data.finish_file()?);
        Ok(())
    }
}

async fn read_all(mut chunks: ObjectStream, size: usize) -> ObjectResult<Vec<u8>> {
    let mut data = Vec::with_capacity(size);
    while let Some(chunk) = chunks.next().await {
        data.extend_from_slice(&chunk?);
    }
    Ok(data)
}

async fn copy_chunks(mut chunks: ObjectStream, writer: &mut ScratchWriter) -> FsResult<()> {
    while let Some(chunk) = chunks.next().await {
        writer.write_chunk(&chunk?)?;
    }
    Ok(())
}

fn write_bytes(writer: &mut ScratchWriter, data: &str) -> FsResult<usize> {
    if data.len() > CHUNK_BYTES.div_ceil(3) * 4 {
        return Err(FsError::Limit);
    }
    let bytes = STANDARD.decode(data).map_err(|_| FsError::Invalid)?;
    if bytes.len() > CHUNK_BYTES {
        return Err(FsError::Limit);
    }
    writer.write_chunk(&bytes)?;
    Ok(bytes.len())
}
