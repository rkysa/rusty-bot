//! Read-only, content-pinned Agent Skills bundles and the portable runner contract.
mod archive;
mod catalog;
mod index;
mod lines;
mod source;
#[cfg(test)]
mod tests;

#[cfg(unix)]
pub use archive::open_staged_bundle;
pub use archive::{stage_bundle, ArchiveDigest, StagedBundle, MAX_ARCHIVE_BYTES};
pub use catalog::{SkillBundle, SkillCatalog, SkillDescriptor, SkillFile, SkillLines};
pub use index::{SkillFileVersion, SkillIndex, SkillIndexEntry};
pub use lines::{read_text_page, MAX_READ_LINES};
#[cfg(unix)]
pub use source::LocalSkillSource;
pub use source::{
    file_stream, MemorySkillSource, ObjectSkillSource, SkillPage, SkillPageRequest, SkillSource,
    MAX_PAGE_ITEMS,
};

use bytes::Bytes;
use futures::Stream;
use serde::Deserialize;
use serde_json::Value;
use std::{collections::BTreeMap, pin::Pin, sync::Arc};
use tokio_util::sync::CancellationToken;

pub const RUNNER_PROTOCOL: &str = "rusty-bot-skill-run/2";
pub const MAX_RUN_FILE_BYTES: u64 = 512 * 1024 * 1024;
pub const MAX_BINDINGS: usize = 8;
pub const MAX_CONTROL_BYTES: usize = 16 * 1024;
pub const CHUNK_BYTES: usize = 16 * 1024;
pub(crate) const MAX_SOURCE_ENTRIES: usize = 4096;

#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
pub enum SkillError {
    #[error("invalid skill argument or bundle path")]
    Invalid,
    #[error("invalid SKILL.md frontmatter or instructions")]
    Metadata,
    #[error("duplicate skill or file")]
    Duplicate,
    #[error("skill or file not found")]
    NotFound,
    #[error("skill operation exceeds a resource limit")]
    Limit,
    #[error("file is not UTF-8 text; use copy_to_workspace for binary files")]
    Binary,
    #[error("the pinned skill revision is unavailable or has changed")]
    RevisionUnavailable,
    #[error("skill source or destination is unavailable")]
    Unavailable,
    #[error("skill operation cancelled")]
    Cancelled,
    #[error("skill operation timed out")]
    Timeout,
    #[error("skill runner is unavailable or incompatible")]
    Unsupported,
    #[error("skill runner is at its concurrency limit")]
    Busy,
    #[error("skill script failed; check the entry export, imports and named files")]
    Script,
    #[error("requested output missing or not closed")]
    Incomplete,
    #[error("write may have been applied; inspect the destination before another attempt")]
    Uncertain,
}

pub type SkillResult<T> = Result<T, SkillError>;
pub type SkillStream = Pin<Box<dyn Stream<Item = SkillResult<Bytes>> + Send>>;

/// Workspace paths and source paths use a single portable spelling. Unicode
/// names are supported; no dot components, backslashes or control characters.
pub fn valid_relative_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= 1024
        && path.split('/').count() <= 32
        && path.split('/').all(|part| {
            !matches!(part, "" | "." | "..")
                && part.len() <= 255
                && !part.contains(['\\', ':'])
                && !part.chars().any(char::is_control)
        })
}

pub fn is_script(path: &str) -> bool {
    valid_relative_path(path) && (path.ends_with(".js") || path.ends_with(".mjs"))
}

pub fn valid_skill_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !name.starts_with('-')
        && !name.ends_with('-')
        && !name.contains("--")
}

pub fn valid_binding(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.as_bytes()[0].is_ascii_alphabetic()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        && !matches!(name, "constructor" | "prototype" | "then")
}

/// The common invocation used at all three boundaries. File values are caller
/// references; neither these paths nor storage credentials reach QuickJS.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunRequest<I, O> {
    pub skill: String,
    pub entry: String,
    #[serde(default)]
    pub input: Value,
    #[serde(default = "BTreeMap::new")]
    pub inputs: BTreeMap<String, I>,
    #[serde(default = "BTreeMap::new")]
    pub outputs: BTreeMap<String, O>,
}

pub struct RunSpec {
    pub entry: String,
    pub input: Value,
    pub inputs: BTreeMap<String, SkillStream>,
    pub outputs: Vec<String>,
}

pub struct OutputFile {
    pub size: u64,
    pub chunks: SkillStream,
}

pub struct RunResult {
    pub value: Value,
    pub files: BTreeMap<String, OutputFile>,
}

/// The host offers only explicitly selected input streams. The guest returns
/// private staged outputs; the caller owns any workspace publication.
#[async_trait::async_trait]
pub trait SkillRunner: Send + Sync {
    fn revision(&self) -> &str;
    async fn run(
        &self,
        bundle: Arc<SkillBundle>,
        spec: RunSpec,
        cancel: CancellationToken,
    ) -> SkillResult<RunResult>;
}
