use crate::{
    source::exact_stream, valid_skill_name, SkillError as E, SkillIndex, SkillPage,
    SkillPageRequest, SkillResult, SkillSource, SkillStream, MAX_CONTROL_BYTES,
};
use serde::{Deserialize, Serialize};
use std::{future::Future, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Serialize)]
pub struct SkillDescriptor {
    pub name: String,
    pub description: String,
    pub revision: String,
}

#[derive(Debug, Serialize)]
pub struct SkillFile {
    pub path: String,
    pub bytes: u64,
}

#[derive(Debug, Serialize)]
pub struct SkillLines {
    pub path: String,
    pub text: String,
    pub offset: usize,
    pub next_offset: Option<usize>,
}

/// A view of a single skill in a pinned catalog; no file bodies are cached.
#[derive(Clone)]
pub struct SkillBundle {
    descriptor: SkillDescriptor,
    catalog: SkillCatalog,
}

impl SkillBundle {
    pub fn descriptor(&self) -> &SkillDescriptor {
        &self.descriptor
    }

    pub fn file_size(&self, path: &str) -> SkillResult<u64> {
        Ok(self
            .catalog
            .0
            .index
            .locate(&self.descriptor.name, path)?
            .1
            .bytes)
    }

    /// The pinned inventory; listing does not open any files.
    pub fn files(&self) -> impl ExactSizeIterator<Item = (&str, u64)> {
        self.catalog
            .0
            .index
            .entry(&self.descriptor.name)
            .expect("validated skill handle")
            .files
            .iter()
            .map(|(p, f)| (p.as_str(), f.bytes))
    }

    pub async fn open_file(
        &self,
        path: &str,
        max_bytes: u64,
        cancel: CancellationToken,
    ) -> SkillResult<SkillStream> {
        let size = self.file_size(path)?;
        if size > max_bytes {
            return Err(E::Limit);
        }
        let catalog = &self.catalog.0;
        let stream = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(E::Cancelled),
            result = catalog.source.open_file(&catalog.index, &self.descriptor.name, path, max_bytes, cancel.clone()) => result?,
        };
        Ok(exact_stream(stream, size, cancel))
    }
}

impl std::fmt::Debug for SkillBundle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SkillBundle")
            .field(self.descriptor())
            .finish()
    }
}

#[derive(Deserialize)]
pub(crate) struct Metadata {
    pub name: String,
    pub description: String,
}

pub(crate) fn metadata(bytes: &[u8]) -> SkillResult<Metadata> {
    let text = std::str::from_utf8(bytes).map_err(|_| E::Metadata)?;
    let mut lines = text.split_inclusive('\n');
    if lines.next().map(|s| s.trim_end_matches(['\n', '\r'])) != Some("---") {
        return Err(E::Metadata);
    }
    let start = text.find('\n').map(|index| index + 1).ok_or(E::Metadata)?;
    let mut end = start;
    for line in &mut lines {
        if line.trim_end_matches(['\n', '\r']) == "---" {
            if lines.all(|line| line.trim().is_empty()) {
                return Err(E::Metadata);
            }
            let mut options = serde_saphyr::Options::default();
            options.with_snippet = false;
            options.reject_unsupported_tags = true;
            options.merge_keys = serde_saphyr::options::MergeKeyPolicy::Error;
            options.duplicate_keys = serde_saphyr::options::DuplicateKeyPolicy::Error;
            let mut meta: Metadata =
                serde_saphyr::from_str_with_options(&text[start..end], options)
                    .map_err(|_| E::Metadata)?;
            meta.description = meta
                .description
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            if !valid_skill_name(&meta.name)
                || meta.description.is_empty()
                || meta.description.chars().count() > 1024
                || meta.description.chars().any(char::is_control)
            {
                return Err(E::Metadata);
            }
            return Ok(meta);
        }
        end += line.len();
        if end - start > MAX_CONTROL_BYTES {
            return Err(E::Limit);
        }
    }
    Err(E::Metadata)
}

async fn bounded<T>(
    cancel: &CancellationToken,
    future: impl Future<Output = SkillResult<T>>,
) -> SkillResult<T> {
    let _guard = cancel.clone().drop_guard();
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(E::Cancelled),
        result = tokio::time::timeout(Duration::from_secs(30), future) => result.map_err(|_| E::Timeout)?,
    }
}

fn check_page<T: Serialize>(result: &SkillPage<T>, request: SkillPageRequest) -> SkillResult<()> {
    let len = result.items.len();
    if len > request.limit()
        || result
            .next_offset
            .is_some_and(|next| len == 0 || request.offset().checked_add(len) != Some(next))
    {
        return Err(E::Unavailable);
    }
    if serde_json::to_vec(result)
        .map_err(|_| E::Unavailable)?
        .len()
        > MAX_CONTROL_BYTES
    {
        return Err(E::Limit);
    }
    Ok(())
}

struct Catalog {
    source: Arc<dyn SkillSource>,
    index: SkillIndex,
    revision: String,
}

/// Setup-time source handle and immutable, size-bounded metadata index.
#[derive(Clone)]
pub struct SkillCatalog(Arc<Catalog>);

impl SkillCatalog {
    pub async fn load(
        source: Arc<dyn SkillSource>,
        cancel: CancellationToken,
    ) -> SkillResult<Self> {
        let cancel = cancel.child_token();
        let index = bounded(&cancel, source.index(cancel.clone())).await?;
        Self::from_index(source, index)
    }

    pub(crate) fn from_index(source: Arc<dyn SkillSource>, index: SkillIndex) -> SkillResult<Self> {
        index.check_encoded_size()?;
        let revision = index.revision();
        Ok(Self(Arc::new(Catalog {
            source,
            index,
            revision,
        })))
    }

    pub fn revision(&self) -> &str {
        &self.0.revision
    }

    pub async fn list(
        &self,
        page: SkillPageRequest,
        cancel: CancellationToken,
    ) -> SkillResult<SkillPage<SkillDescriptor>> {
        let cancel = cancel.child_token();
        let result = bounded(
            &cancel,
            self.0
                .source
                .list_skills(&self.0.index, page, cancel.clone()),
        )
        .await?;
        check_page(&result, page)?;
        Ok(result)
    }

    pub async fn browse(
        &self,
        skill: &str,
        directory: Option<&str>,
        page: SkillPageRequest,
        cancel: CancellationToken,
    ) -> SkillResult<SkillPage<SkillFile>> {
        self.0.index.entry(skill)?;
        if directory.is_some_and(|path| !crate::valid_relative_path(path)) {
            return Err(E::Invalid);
        }
        let cancel = cancel.child_token();
        let result = bounded(
            &cancel,
            self.0
                .source
                .browse(&self.0.index, skill, directory, page, cancel.clone()),
        )
        .await?;
        check_page(&result, page)?;
        Ok(result)
    }

    pub async fn read(
        &self,
        skill: &str,
        path: &str,
        offset: usize,
        limit: usize,
        cancel: CancellationToken,
    ) -> SkillResult<SkillLines> {
        if offset == 0 || !(1..=crate::MAX_READ_LINES).contains(&limit) {
            return Err(E::Invalid);
        }
        let (_, file) = self.0.index.locate(skill, path)?;
        let cancel = cancel.child_token();
        let result = bounded(
            &cancel,
            self.0
                .source
                .read(&self.0.index, skill, path, offset, limit, cancel.clone()),
        )
        .await?;
        if result.text.len() > MAX_CONTROL_BYTES || result.text.len() as u64 > file.bytes {
            return Err(E::Limit);
        }
        let count = result.text.split_inclusive('\n').count();
        if result.path != path
            || result.offset != offset
            || count > limit
            || result.next_offset.is_some_and(|next| {
                count == 0
                    || !result.text.ends_with('\n')
                    || offset.checked_add(count) != Some(next)
            })
        {
            return Err(E::Unavailable);
        }
        if result
            .text
            .chars()
            .any(|ch| ch.is_control() && !matches!(ch, '\r' | '\n' | '\t'))
        {
            return Err(E::Binary);
        }
        if serde_json::to_vec(&result)
            .map_err(|_| E::Unavailable)?
            .len()
            > MAX_CONTROL_BYTES
        {
            return Err(E::Limit);
        }
        Ok(result)
    }

    pub fn get(&self, name: &str) -> SkillResult<Arc<SkillBundle>> {
        Ok(Arc::new(SkillBundle {
            descriptor: self.0.index.descriptor(name)?,
            catalog: self.clone(),
        }))
    }
}
