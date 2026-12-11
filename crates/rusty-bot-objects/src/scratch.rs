use crate::{
    io::{checked_stream, chunks_from_bytes, validate_max_bytes},
    IoBudget, ObjectError, ObjectMetadata, ObjectResult, ObjectStream, ObjectWrite,
    ObjectWriteCondition, Objects, MAX_CHUNK_BYTES,
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

/// Opaque, job-local reference. A serialized reference does not keep it alive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ArtifactRef(Uuid);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum InputRef {
    Object { key: String },
    Scratch { artifact: ArtifactRef },
}

pub struct ArtifactRead {
    pub size: u64,
    pub chunks: ObjectStream,
}

/// Opens both stored objects and completed scratch with the same byte-stream
/// interface. Clones share the job; separate jobs cannot open each other's refs.
#[derive(Clone)]
pub struct ArtifactIo {
    objects: Objects,
    quota: Arc<Quota>,
    artifacts: ArtifactIndex,
}

type ArtifactIndex = Arc<Mutex<HashMap<ArtifactRef, ScratchFile>>>;

struct Quota {
    byte_limit: usize,
    file_limit: usize,
    used: Mutex<Usage>,
}

#[derive(Default)]
struct Usage {
    bytes: usize,
    files: usize,
}

struct Reservation {
    quota: Arc<Quota>,
    bytes: usize,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let Ok(mut used) = self.quota.used.lock() {
            used.bytes -= self.bytes;
            used.files -= 1;
        }
    }
}

/// Immutable scratch bytes owned by the caller instead of indexed by an opaque
/// ref. Clones and streamed chunks retain the same reservation until dropped.
#[derive(Clone)]
pub struct ScratchFile(Bytes);

struct ChargedBytes {
    data: Vec<u8>,
    _reservation: Reservation,
}
impl AsRef<[u8]> for ChargedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl ScratchFile {
    pub fn size(&self) -> u64 {
        self.0.len() as u64
    }

    pub fn open(&self, max_bytes: u64, budget: &IoBudget) -> ObjectResult<ArtifactRead> {
        budget.check()?;
        validate_max_bytes(max_bytes)?;
        let size = self.size();
        if size > max_bytes {
            return Err(ObjectError::Limit);
        }
        Ok(ArtifactRead {
            size,
            chunks: checked_stream(chunks_from_bytes(self.0.clone()), size, budget.clone()),
        })
    }
}

impl ArtifactIo {
    /// Quotas include unfinished writers and retained scratch snapshots. Storage
    /// is in bounded host memory; a dropped writer releases its reservation.
    pub fn new(objects: Objects, byte_limit: usize, file_limit: usize) -> ObjectResult<Self> {
        if byte_limit == 0
            || byte_limit as u64 > crate::MAX_OBJECT_BYTES
            || !(1..=64).contains(&file_limit)
        {
            return Err(ObjectError::Invalid("scratch quota"));
        }
        Ok(Self {
            objects,
            quota: Arc::new(Quota {
                byte_limit,
                file_limit,
                used: Mutex::default(),
            }),
            artifacts: Arc::default(),
        })
    }

    pub fn objects(&self) -> &Objects {
        &self.objects
    }

    pub async fn open(
        &self,
        input: &InputRef,
        max_bytes: u64,
        budget: &IoBudget,
    ) -> ObjectResult<ArtifactRead> {
        match input {
            InputRef::Object { key } => {
                let read = self.objects.open(key, max_bytes, budget).await?;
                Ok(ArtifactRead {
                    size: read.metadata.size,
                    chunks: read.chunks,
                })
            }
            InputRef::Scratch { artifact } => {
                budget.check()?;
                self.artifact(artifact)?.open(max_bytes, budget)
            }
        }
    }

    pub fn create_scratch(&self, budget: IoBudget) -> ObjectResult<ScratchWriter> {
        budget.check()?;
        let mut used = self
            .quota
            .used
            .lock()
            .map_err(|_| ObjectError::Unavailable)?;
        if used.files >= self.quota.file_limit {
            return Err(ObjectError::Limit);
        }
        used.files += 1;
        Ok(ScratchWriter {
            artifacts: self.artifacts.clone(),
            data: Vec::new(),
            budget,
            reservation: Reservation {
                quota: self.quota.clone(),
                bytes: 0,
            },
        })
    }

    /// Publication is a separate conditional write, never a side effect of
    /// finishing scratch. The caller decides if publication is authorized.
    pub async fn publish(
        &self,
        artifact: &ArtifactRef,
        key: &str,
        content_type: Option<String>,
        condition: ObjectWriteCondition,
        budget: &IoBudget,
    ) -> ObjectResult<ObjectMetadata> {
        budget.check()?;
        self.publish_file(
            &self.artifact(artifact)?,
            key,
            content_type,
            condition,
            budget,
        )
        .await
    }

    /// Publish an owned scratch snapshot, using the same conditional commit as
    /// an opaque reference. Dropping or replacing its name has no effect here.
    pub async fn publish_file(
        &self,
        file: &ScratchFile,
        key: &str,
        content_type: Option<String>,
        condition: ObjectWriteCondition,
        budget: &IoBudget,
    ) -> ObjectResult<ObjectMetadata> {
        budget.check()?;
        self.objects
            .write(
                ObjectWrite {
                    key: key.into(),
                    size: file.size(),
                    content_type,
                    condition,
                },
                chunks_from_bytes(file.0.clone()),
                budget,
            )
            .await
    }

    fn artifact(&self, artifact: &ArtifactRef) -> ObjectResult<ScratchFile> {
        self.artifacts
            .lock()
            .map_err(|_| ObjectError::Unavailable)?
            .get(artifact)
            .cloned()
            .ok_or(ObjectError::NotFound)
    }
}

pub struct ScratchWriter {
    artifacts: ArtifactIndex,
    data: Vec<u8>,
    budget: IoBudget,
    reservation: Reservation,
}
impl ScratchWriter {
    pub fn write_chunk(&mut self, chunk: &[u8]) -> ObjectResult<()> {
        self.budget.check()?;
        let quota = &self.reservation.quota;
        let mut used = quota.used.lock().map_err(|_| ObjectError::Unavailable)?;
        if chunk.len() > MAX_CHUNK_BYTES || chunk.len() > quota.byte_limit - used.bytes {
            return Err(ObjectError::Limit);
        }
        self.data
            .try_reserve(chunk.len())
            .map_err(|_| ObjectError::Limit)?;
        self.data.extend_from_slice(chunk);
        self.reservation.bytes += chunk.len();
        used.bytes += chunk.len();
        Ok(())
    }

    /// Finish into an owned snapshot instead of storing a job-long ref.
    pub fn finish_file(self) -> ObjectResult<ScratchFile> {
        self.budget.check()?;
        Ok(ScratchFile(Bytes::from_owner(ChargedBytes {
            data: self.data,
            _reservation: self.reservation,
        })))
    }

    pub fn finish(self) -> ObjectResult<ArtifactRef> {
        let artifacts = self.artifacts.clone();
        let file = self.finish_file()?;
        let reference = ArtifactRef(Uuid::new_v4());
        let mut files = artifacts.lock().map_err(|_| ObjectError::Unavailable)?;
        if files.contains_key(&reference) {
            return Err(ObjectError::Unavailable);
        }
        files.insert(reference, file);
        Ok(reference)
    }
}
