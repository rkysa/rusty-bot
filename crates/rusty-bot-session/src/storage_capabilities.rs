//! Opt-in performance guarantees; not claims about durability or availability.

/// Indexed read paths supported by an adapter. False allows the full-document
/// compatibility fallback (except directory listing, which may be unsupported).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageCapabilities {
    /// Latest-turn and exact request reads don't hydrate earlier turn bodies.
    pub indexed_turns: bool,
    /// Polling the event journal does not load the transcript.
    pub indexed_events: bool,
    /// A page of settled history can be read without hydrating the full transcript.
    pub indexed_history: bool,
    /// A model projection can omit a compacted prefix while still checking exact
    /// prior tool-call IDs in the omitted material.
    pub compacted_model_projection: bool,
    /// Metadata and paging come from a directory index, not transcript scans.
    pub session_directory: bool,
}

impl StorageCapabilities {
    pub const INDEXED: Self = Self {
        indexed_turns: true,
        indexed_events: true,
        indexed_history: true,
        compacted_model_projection: true,
        session_directory: true,
    };

    /// Reject before opening work when the required performance contract is absent.
    pub fn require(self, required: Self) -> Result<(), MissingStorageCapabilities> {
        let missing = Self {
            indexed_turns: required.indexed_turns && !self.indexed_turns,
            indexed_events: required.indexed_events && !self.indexed_events,
            indexed_history: required.indexed_history && !self.indexed_history,
            compacted_model_projection: required.compacted_model_projection
                && !self.compacted_model_projection,
            session_directory: required.session_directory && !self.session_directory,
        };
        if missing == Self::default() {
            Ok(())
        } else {
            Err(MissingStorageCapabilities { missing })
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("storage adapter is missing required capabilities: {missing:?}")]
pub struct MissingStorageCapabilities {
    pub missing: StorageCapabilities,
}
