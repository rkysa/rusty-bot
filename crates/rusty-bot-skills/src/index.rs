use crate::{
    valid_relative_path, valid_skill_name, SkillDescriptor, SkillError as E, SkillFile, SkillResult,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const MAX_INDEX_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const MAX_SKILLS: usize = 128;
const MAX_FILES: usize = 4096;

/// A stable identity for bytes at a relative path. The source must refuse an
/// open if the identity no longer matches, rather than substitute a newer file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkillFileVersion {
    pub bytes: u64,
    pub version: String,
}

impl SkillFileVersion {
    pub(crate) fn validate(&self) -> SkillResult<()> {
        if self.version.is_empty()
            || self.version.len() > 512
            || self.version.chars().any(char::is_control)
        {
            return Err(E::Invalid);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkillIndexEntry {
    /// Directory relative to the source root; empty for a root-level bundle.
    pub root: String,
    pub description: String,
    pub files: BTreeMap<String, SkillFileVersion>,
}

/// Published metadata, not file bodies. Its deterministic digest is the pin
/// recorded by the SDK. A source can keep any number of published revisions.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkillIndex {
    skills: BTreeMap<String, SkillIndexEntry>,
}

impl SkillIndex {
    pub fn new(skills: BTreeMap<String, SkillIndexEntry>) -> SkillResult<Self> {
        let index = Self { skills };
        index.check_encoded_size()?;
        Ok(index)
    }

    pub fn parse(bytes: &[u8]) -> SkillResult<Self> {
        if bytes.len() > MAX_INDEX_BYTES {
            return Err(E::Limit);
        }
        let index: Self = serde_json::from_slice(bytes).map_err(|_| E::Invalid)?;
        index.validate()?;
        Ok(index)
    }

    pub(crate) fn check_encoded_size(&self) -> SkillResult<()> {
        self.encode().map(drop)
    }

    pub fn encode(&self) -> SkillResult<Vec<u8>> {
        self.validate()?;
        let data = serde_json::to_vec(self).map_err(|_| E::Invalid)?;
        if data.len() > MAX_INDEX_BYTES {
            return Err(E::Limit);
        }
        Ok(data)
    }

    pub fn revision(&self) -> String {
        let mut hash = Sha256::new();
        hash.update(b"rusty-bot/skill-index/v2\0");
        for (name, entry) in &self.skills {
            frame(&mut hash, entry_revision(name, entry).as_bytes());
        }
        format!("{:x}", hash.finalize())
    }

    pub(crate) fn entry(&self, name: &str) -> SkillResult<&SkillIndexEntry> {
        if !valid_skill_name(name) {
            return Err(E::Invalid);
        }
        self.skills.get(name).ok_or(E::NotFound)
    }

    /// Look up a bundle-relative file, returning its source key and identity.
    pub fn locate(&self, name: &str, path: &str) -> SkillResult<(String, &SkillFileVersion)> {
        if !valid_relative_path(path) {
            return Err(E::Invalid);
        }
        let entry = self.entry(name)?;
        let version = entry.files.get(path).ok_or(E::NotFound)?;
        let key = if entry.root.is_empty() {
            path.to_owned()
        } else {
            format!("{}/{path}", entry.root)
        };
        Ok((key, version))
    }

    pub(crate) fn descriptor(&self, name: &str) -> SkillResult<SkillDescriptor> {
        let entry = self.entry(name)?;
        Ok(descriptor(name, entry))
    }

    pub(crate) fn descriptors(&self) -> impl Iterator<Item = SkillDescriptor> + '_ {
        self.skills
            .iter()
            .map(|(name, entry)| descriptor(name, entry))
    }

    pub(crate) fn files(
        &self,
        name: &str,
        directory: Option<&str>,
    ) -> SkillResult<impl Iterator<Item = SkillFile> + '_> {
        let prefix = match directory {
            Some(path) if valid_relative_path(path) => Some(format!("{path}/")),
            None => None,
            _ => return Err(E::Invalid),
        };
        Ok(self
            .entry(name)?
            .files
            .iter()
            .filter(move |(path, _)| {
                prefix
                    .as_ref()
                    .is_none_or(|prefix| path.starts_with(prefix))
            })
            .map(|(path, file)| SkillFile {
                path: path.clone(),
                bytes: file.bytes,
            }))
    }

    fn validate(&self) -> SkillResult<()> {
        if self.skills.is_empty() {
            return Err(E::NotFound);
        }
        if self.skills.len() > MAX_SKILLS {
            return Err(E::Limit);
        }
        let mut left = MAX_FILES;
        let mut roots = BTreeSet::new();
        let mut locators = BTreeSet::new();
        for (name, entry) in &self.skills {
            left = left.checked_sub(entry.files.len()).ok_or(E::Limit)?;
            if !valid_skill_name(name)
                || entry.description.trim().is_empty()
                || entry.description.chars().count() > 1024
                || entry.description.chars().any(char::is_control)
                || !entry.files.contains_key("SKILL.md")
            {
                return Err(E::Metadata);
            }
            if (!entry.root.is_empty() && !valid_relative_path(&entry.root))
                || !roots.insert(entry.root.as_str())
            {
                return Err(E::Invalid);
            }
            for (path, file) in &entry.files {
                let (key, _) = self.locate(name, path)?;
                if !valid_relative_path(&key) || !locators.insert(key) {
                    return Err(E::Invalid);
                }
                file.validate()?;
            }
        }
        for (name, entry) in &self.skills {
            for path in entry.files.keys() {
                let (key, _) = self.locate(name, path)?;
                let prefix = if entry.root.is_empty() {
                    0
                } else {
                    entry.root.len() + 1
                };
                if key.match_indices('/').any(|(i, _)| {
                    locators.contains(&key[..i]) || (i >= prefix && roots.contains(&key[..i]))
                }) || roots.contains(key.as_str())
                {
                    return Err(E::Invalid);
                }
            }
        }
        Ok(())
    }
}

fn descriptor(name: &str, entry: &SkillIndexEntry) -> SkillDescriptor {
    SkillDescriptor {
        name: name.into(),
        description: entry.description.clone(),
        revision: entry_revision(name, entry),
    }
}

fn entry_revision(name: &str, entry: &SkillIndexEntry) -> String {
    let mut hash = Sha256::new();
    hash.update(b"rusty-bot/skill-bundle/v2\0");
    frame(&mut hash, name.as_bytes());
    frame(&mut hash, entry.root.as_bytes());
    frame(&mut hash, entry.description.as_bytes());
    for (path, file) in &entry.files {
        frame(&mut hash, path.as_bytes());
        hash.update(file.bytes.to_be_bytes());
        frame(&mut hash, file.version.as_bytes());
    }
    format!("{:x}", hash.finalize())
}

fn frame(hash: &mut Sha256, bytes: &[u8]) {
    hash.update((bytes.len() as u64).to_be_bytes());
    hash.update(bytes);
}
