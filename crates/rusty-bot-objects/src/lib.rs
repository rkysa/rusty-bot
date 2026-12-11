//! Bounded object I/O and plain-text processing, independent of agent runtimes.
mod io;
mod lines;
mod memory;
mod scratch;
mod search;

pub use io::{
    chunks_from_bytes, IoBudget, Objects, MAX_CHUNK_BYTES, MAX_KEY_BYTES, MAX_OBJECT_BYTES,
    MAX_PAGE_ENTRIES,
};
pub use lines::{TextLine, TextLines, MAX_LINE_BYTES};
pub use memory::MemoryObjects;
pub use rusty_bot_workspace::{
    ObjectError, ObjectList, ObjectMetadata, ObjectPage, ObjectRead, ObjectResult, ObjectStorage,
    ObjectStream, ObjectWrite, ObjectWriteCondition,
};
pub use scratch::{ArtifactIo, ArtifactRead, ArtifactRef, InputRef, ScratchFile, ScratchWriter};
pub use search::{
    ObjectFilter, SearchLimits, SearchMatch, SearchQuery, SearchReport, SearchStop,
    MAX_SEARCH_PAGES,
};

/// Contract checks for storage adapter implementations and direct trait callers.
pub mod adapter {
    pub use crate::io::{
        checked_stream, valid_cursor, validate_key, validate_list, validate_max_bytes,
        validate_metadata, validate_stream_write, validate_write,
    };
}

#[cfg(test)]
mod tests;
