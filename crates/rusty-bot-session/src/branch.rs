//! Copy a settled conversation prefix without importing execution state.
use crate::{StorageError, StorageResult, StoredSession};
use serde::{Deserialize, Serialize};

/// Historical branch-size limit, no longer applied to storage-only copies.
pub const MAX_SESSION_BRANCH_BYTES: usize = 512 * 1024;

/// Immediate ancestry of an independently stored branch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionBranch {
    pub parent_session_id: String,
    pub through_turn_id: u64,
}

impl StoredSession {
    /// Build a new record from an owned, coherent storage read. Inherit the
    /// policy pins and successful turns, including canonical tool results. The
    /// caller persists this under a new ID; this never writes to the source row.
    pub fn into_branch(
        mut self,
        id: String,
        workflow_id: String,
        through_turn_id: u64,
    ) -> StorageResult<Self> {
        if id == self.config.id
            || id.trim().is_empty()
            || workflow_id.trim().is_empty()
            || workflow_id == self.workflow_id
        {
            return Err(StorageError::Conflict(
                "a branch needs new session and Workflow IDs".into(),
            ));
        }
        let boundary = self
            .turns
            .iter()
            .position(|turn| turn.id == through_turn_id)
            .ok_or(StorageError::NotFound)?;
        if !matches!(self.turns[boundary].result, Some(Ok(_))) {
            return Err(StorageError::Conflict(
                "branch point must be a successful completed turn".into(),
            ));
        }
        self.turns.truncate(boundary + 1);
        self.turns.retain(|turn| matches!(turn.result, Some(Ok(_))));
        if through_turn_id == u64::MAX || self.turns.windows(2).any(|pair| pair[0].id >= pair[1].id)
        {
            return Err(StorageError::Conflict("invalid branch turn order".into()));
        }
        for turn in &mut self.turns {
            turn.draft = String::new();
            turn.sequence = 0;
            turn.draft_response = None;
            turn.active_draft_id = None;
            turn.begun_draft_ids = Vec::new();
            turn.context_recoveries = Vec::new();
            turn.adaptive_checkpoint = None;
            turn.stop = None;
            let state = turn.working_set().cloned();
            turn.durable = Default::default();
            turn.durable.reliability = state.map(|state| {
                Box::new(crate::ReliabilityTurn {
                    state,
                    ..Default::default()
                })
            });
        }
        let mut config = self.config;
        let parent_session_id = std::mem::replace(&mut config.id, id);
        let mut branch = Self::new(config, workflow_id);
        branch.branch = Some(SessionBranch {
            parent_session_id,
            through_turn_id,
        });
        branch.working_set = self
            .turns
            .last()
            .and_then(|t| t.working_set())
            .cloned()
            .unwrap_or_default();
        branch.turns = self.turns;
        branch.context = self.context;
        branch.tool_authorization = self.tool_authorization;
        branch.skill_catalog = self.skill_catalog;
        branch.multimodal_input = self.multimodal_input;
        branch.runtime_revision = self.runtime_revision;
        branch.request_queue = self
            .request_queue
            .map(|q| crate::admission::RequestQueue::new(q.limits()));
        branch.discovered_tools = self
            .discovered_tools
            .into_iter()
            .filter(|(_, first_turn)| *first_turn <= through_turn_id)
            .collect();
        branch.validate_config()?;
        branch
            .generation_history()
            .map_err(|e| StorageError::Conflict(e.to_string()))?;
        Ok(branch)
    }

    /// Request IDs belong to this logical session, not to its inherited turns.
    pub fn request_turn(&self, request_id: &str) -> Option<&crate::StoredTurn> {
        self.turns.iter().find(|turn| {
            self.branch
                .as_ref()
                .is_none_or(|branch| turn.id > branch.through_turn_id)
                && turn.request_id == request_id
        })
    }
}
