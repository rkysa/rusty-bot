//! Additive object capabilities. Keys are exact UTF-8 strings, not OS paths.
use bytes::Bytes;
use futures::Stream;
use serde::{Deserialize, Serialize};
use std::pin::Pin;

pub type ObjectResult<T> = Result<T, ObjectError>;
pub type ObjectStream = Pin<Box<dyn Stream<Item = ObjectResult<Bytes>> + Send>>;

/// Safe to report to callers. Adapters must not attach raw service responses or secrets.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ObjectError {
    #[error("object operation is not supported by this backend")]
    Unsupported,
    #[error("object not found")]
    NotFound,
    #[error("object already exists or its revision changed")]
    Conflict,
    #[error("invalid object operation: {0}")]
    Invalid(&'static str),
    #[error("object operation exceeded its limit")]
    Limit,
    #[error("object operation timed out")]
    Timeout,
    #[error("object operation cancelled")]
    Cancelled,
    #[error("object backend unavailable")]
    Unavailable,
    /// The commit might have taken effect. Do not retry it as a known failure.
    #[error("object write outcome uncertain")]
    Uncertain,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectMetadata {
    pub key: String,
    pub size: u64,
    pub content_type: Option<String>,
    /// Opaque concurrency token. If absent, guarded replacement is unavailable.
    pub version: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectList {
    pub prefix: String,
    pub limit: usize,
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectPage {
    pub entries: Vec<ObjectMetadata>,
    pub next_cursor: Option<String>,
}

pub struct ObjectRead {
    /// Metadata and bytes must describe the same revision.
    pub metadata: ObjectMetadata,
    pub chunks: ObjectStream,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ObjectWriteCondition {
    Create,
    Replace { version: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectWrite {
    pub key: String,
    pub size: u64,
    pub content_type: Option<String>,
    pub condition: ObjectWriteCondition,
}
