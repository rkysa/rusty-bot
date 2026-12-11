use super::*;
use crate::{catalog::metadata, valid_skill_name, SkillCatalog, SkillFileVersion, SkillIndexEntry};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};

/// Source for files an application already owns in memory, or test fixtures.
/// Unlike local/object adapters this does not provide external persistence.
pub struct MemorySkillSource {
    index: SkillIndex,
    files: BTreeMap<String, BTreeMap<String, Bytes>>,
}

impl MemorySkillSource {
    pub fn new(files: BTreeMap<String, BTreeMap<String, Bytes>>) -> SkillResult<Self> {
        let skills = files
            .iter()
            .map(|(name, files)| {
                if !valid_skill_name(name) {
                    return Err(E::Invalid);
                }
                let instructions = files.get("SKILL.md").ok_or(E::Metadata)?;
                if instructions.len() > 256 * 1024 {
                    return Err(E::Limit);
                }
                let meta = metadata(instructions)?;
                if meta.name != *name {
                    return Err(E::Metadata);
                }
                let files = files
                    .iter()
                    .map(|(path, bytes)| {
                        (
                            path.clone(),
                            SkillFileVersion {
                                bytes: bytes.len() as u64,
                                version: format!("{:x}", Sha256::digest(bytes)),
                            },
                        )
                    })
                    .collect();
                Ok((
                    name.clone(),
                    SkillIndexEntry {
                        root: name.clone(),
                        description: meta.description,
                        files,
                    },
                ))
            })
            .collect::<SkillResult<_>>()?;
        Ok(Self {
            index: SkillIndex::new(skills)?,
            files,
        })
    }

    pub fn into_catalog(self) -> SkillResult<SkillCatalog> {
        let index = self.index.clone();
        SkillCatalog::from_index(Arc::new(self), index)
    }
}

#[async_trait::async_trait]
impl SkillSource for MemorySkillSource {
    async fn index(&self, cancel: CancellationToken) -> SkillResult<SkillIndex> {
        check_cancel(&cancel)?;
        Ok(self.index.clone())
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
        let expected = index.locate(skill, path)?;
        if expected != self.index.locate(skill, path)? {
            return Err(E::RevisionUnavailable);
        }
        if expected.1.bytes > max_bytes {
            return Err(E::Limit);
        }
        let bytes = self
            .files
            .get(skill)
            .and_then(|v| v.get(path))
            .ok_or(E::NotFound)?
            .clone();
        Ok(file_stream(std::io::Cursor::new(bytes), max_bytes, cancel))
    }
}
