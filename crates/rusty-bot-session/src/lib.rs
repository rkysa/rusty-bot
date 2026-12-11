//! Shared session persistence contract. No Temporal, provider or database dependency.
use async_trait::async_trait;
pub use rusty_bot_messages::*;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use tokio::sync::Mutex;

mod admission;
#[cfg(test)]
mod admission_tests;
pub use admission::{AdmissionError, AdmissionLimits, NeverStartedReason, QueuedRequest};
mod branch;
#[cfg(test)]
mod branch_tests;
mod context;
#[cfg(test)]
mod context_tests;
mod reliability;
pub use reliability::{
    ReliabilityChange, ReliabilityTurn, RevisionRequest, StepPolicy, WorkingSet,
};
mod durable;
pub use durable::{DurableChange, DurableTurn, StagedInput, DISCOVERED_TOOLS_KEY};
mod directory;
#[cfg(test)]
mod directory_tests;
mod history_page;
mod interaction;
pub use interaction::{
    InteractionChange, InteractionId, InteractionOutcome, InteractionRecord, InteractionReplyResult,
    InteractionRequest, InteractionResolution, InteractionStageError, InteractionView,
    InvalidInteractionId, MAX_INTERACTIONS_PER_TURN, MAX_INTERACTION_WAITS,
    MAX_STAGED_INTERACTION_REPLIES, ResponseKey,
    StagedInteractionReply, TurnInteractions,
};
mod progress;
#[cfg(test)]
mod progress_tests;
#[cfg(test)]
mod skill_catalog_tests;
mod storage_views;
#[cfg(test)]
mod tool_authorization_tests;
mod user_content;
#[cfg(test)]
mod user_content_tests;
pub use branch::{SessionBranch, MAX_SESSION_BRANCH_BYTES};
pub use context::{
    AdaptiveCheckpoint, ContextBudget, ContextCheckpoint, ContextConfigError, ContextCut,
    ContextCutEnd, ContextRecovery, ContextRetryReason, ContextSettings, MAX_CONTEXT_SUMMARY_BYTES,
    RECOVERY_DRAFT_SEQUENCE_START,
};
pub use directory::{
    SessionListCursor, SessionListEntry, SessionListError, SessionListOptions, SessionListPage,
    SessionListRequest, SessionListState, MAX_SESSION_LIST_PAGE_SIZE,
};
pub use history_page::{
    history_entry_bytes, SessionHistoryCursor, SessionHistoryIndex, SessionHistoryOptions,
    SessionHistoryPage, SessionHistoryPageError, SessionHistoryScan,
    MAX_SESSION_HISTORY_PAGE_BYTES, MAX_SESSION_HISTORY_PAGE_SIZE,
    SESSION_HISTORY_ID_PREVIEW_CHARS,
};
use progress::{bounded_reference, EventJournal};
pub use progress::{
    EventPreview, EventToolReference, RunningTool, SessionEvent, SessionEventCursor,
    SessionEventKind, SessionEventOutcome, SessionEventPage, SessionEvents,
    SessionHistoryWithCursor, SessionResyncReason, SessionSnapshotWithCursor,
    MAX_SESSION_EVENT_PAGE_SIZE, MAX_SESSION_EVENT_PREVIEW_BYTES, SESSION_EVENT_RETENTION,
};
pub use storage_views::{
    LatestSession, ModelTranscript, RequestTurn, SessionChangeSummary, SessionMutationFacts,
};
pub use user_content::{
    valid_content_request_id, UserContent, UserContentError, MAX_USER_CONTENT_BLOCKS,
    MAX_USER_CONTENT_BYTES, MAX_USER_CONTENT_REQUEST_ID_BYTES, MAX_USER_IMAGES,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "role", content = "text", rename_all = "snake_case")]
pub enum ChatMessage {
    User(String),
    Assistant(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMessage {
    pub turn_id: u64,
    pub message: ChatMessage,
    pub status: MessageStatus,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSnapshot {
    pub messages: Vec<SessionMessage>,
    pub generating: bool,
    /// The most recent execution ended, not a permanent prohibition on resuming.
    pub closing: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionConfig {
    pub id: String,
    pub model: String,
    pub namespace: String,
    pub task_queue: String,
    pub idle_timeout_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<rusty_bot_workspace::WorkspaceRef>,
    /// Immutable rendered context. Templates are resolved by the application before storage.
    #[serde(default)]
    pub initial_history: ChatHistory,
}

impl SessionConfig {
    pub fn validate(&self) -> StorageResult<()> {
        if self.id.trim().is_empty()
            || self.model.trim().is_empty()
            || self.namespace.trim().is_empty()
            || self.task_queue.trim().is_empty()
            || self.idle_timeout_ms == 0
        {
            return Err(StorageError::Conflict(
                "invalid session configuration".into(),
            ));
        }
        if let Some(workspace) = &self.workspace {
            workspace
                .validate()
                .map_err(|_| StorageError::Conflict("invalid workspace reference".into()))?;
        }
        self.initial_history
            .validate_complete()
            .map_err(|e| StorageError::Conflict(e.to_string()))?;
        if self
            .initial_history
            .entries
            .iter()
            .any(|entry| entry.id.starts_with("turn:"))
        {
            return Err(StorageError::Conflict(
                "initial history IDs must not use reserved turn: prefix".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredTurn {
    pub id: u64,
    pub request_id: String,
    /// Text-only display projection when `user_content` is present.
    pub text: String,
    /// Original ordered user blocks. Older turns store `text` only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_content: Option<UserContent>,
    pub draft: String,
    pub sequence: u64,
    pub result: Option<Result<String, String>>,
    /// Canonical assistant response. Legacy turns have no rich response.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<HistoryEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft_response: Option<HistoryEntry>,
    /// Current model step allowed to publish drafts. Missing in legacy stored turns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_draft_id: Option<String>,
    /// Draft starts already accepted, including starts for failed turns.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub begun_draft_ids: Vec<String>,
    /// Contiguous canonical tool plans and receipts in assistant order, not arrival order.
    #[serde(default)]
    pub steps: Vec<HistoryEntry>,
    #[serde(default, skip_serializing_if = "DurableTurn::is_empty")]
    pub durable: DurableTurn,
    /// Abandoned generations are inspectable without contaminating model history.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub context_recoveries: Vec<ContextRecovery>,
    /// A cut into this turn becomes session context only if the turn succeeds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adaptive_checkpoint: Option<AdaptiveCheckpoint>,
    /// Typed terminal stop. Older turns and other failures have no stop record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop: Option<TurnStop>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TurnStopReason {
    Cancelled,
    DeadlineExceeded,
}

impl std::fmt::Display for TurnStopReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Cancelled => "turn cancelled",
            Self::DeadlineExceeded => "turn deadline exceeded",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UncertainTool {
    pub call_id: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnStop {
    pub reason: TurnStopReason,
    /// A scheduled tool did not produce an acknowledged result. No rollback is implied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uncertain_tool: Option<UncertainTool>,
}

impl std::fmt::Display for TurnStop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.reason)?;
        if let Some(tool) = &self.uncertain_tool {
            write!(f, "; tool {} outcome uncertain", tool.name)?;
        }
        Ok(())
    }
}

impl StoredTurn {
    /// First unresolved invocation in the most recent assistant tool-call batch.
    pub fn next_unresolved_tool(&self) -> Option<&ToolInvocation> {
        let batch = self
            .steps
            .iter()
            .rposition(|step| matches!(step.message, ConversationMessage::Assistant { .. }))?;
        self.steps[batch].message.tool_calls().find(|call| {
            !self.steps[batch + 1..].iter().any(|step| {
                matches!(&step.message, ConversationMessage::Tool { call_id, .. } if call_id == &call.id)
            })
        })
    }

    /// A legacy text retry can match only a single identical text block.
    pub fn matches_text(&self, text: &str) -> bool {
        self.user_content
            .as_ref()
            .map_or_else(|| self.text == text, |content| content.is_exact_text(text))
    }

    /// Compare the original input, not its text-only display projection.
    pub fn matches_content(&self, content: &UserContent) -> bool {
        self.user_content
            .as_ref()
            .map_or_else(|| content.is_exact_text(&self.text), |old| old == content)
    }

    pub fn user_entry(&self) -> HistoryEntry {
        let message = match &self.user_content {
            Some(content) => ConversationMessage::User {
                content: content.blocks().to_vec(),
            },
            None => ConversationMessage::user(self.text.clone()),
        };
        let mut entry = HistoryEntry::completed(format!("turn:{}:user", self.id), message);
        entry.turn_id = Some(self.id);
        entry
    }

    /// The exact final/draft display entry for this turn, if tool calls do not
    /// still need results. Shared by full history and settled history pages.
    #[doc(hidden)]
    pub fn history_tail(&self) -> Option<HistoryEntry> {
        let mut pending = BTreeSet::new();
        for step in &self.steps {
            match &step.message {
                ConversationMessage::Assistant { .. } => {
                    pending.extend(step.message.tool_calls().map(|call| &call.id));
                }
                ConversationMessage::Tool { call_id, .. } => {
                    pending.remove(call_id);
                }
                _ => {}
            }
        }
        if !pending.is_empty() {
            return None;
        }
        if let Some(response) = &self.response {
            return Some(response.clone());
        }
        if let Some(draft) = &self.draft_response {
            if !matches!(self.result, Some(Ok(_))) {
                let mut draft = draft.clone();
                if let Some(Err(error)) = &self.result {
                    draft.status = MessageStatus::Failed;
                    draft.failure = Some(error.clone());
                }
                return Some(draft);
            }
        }
        let (text, status, failure) = match &self.result {
            Some(Ok(text)) => (text.clone(), MessageStatus::Completed, None),
            Some(Err(error)) => (
                self.draft.clone(),
                MessageStatus::Failed,
                Some(error.clone()),
            ),
            None => (self.draft.clone(), MessageStatus::Generating, None),
        };
        Some(HistoryEntry {
            id: format!("turn:{}:assistant", self.id),
            turn_id: Some(self.id),
            message: ConversationMessage::assistant(text),
            status,
            failure,
            metadata: BTreeMap::new(),
            created_at_ms: None,
            generation: None,
            artifact: None,
        })
    }

    fn completed_entries_iter(
        &self,
        skip_steps: usize,
    ) -> Option<impl Iterator<Item = HistoryEntry> + '_> {
        let reply = self.result.as_ref()?.as_ref().ok()?;
        let response = self.response.clone().unwrap_or_else(|| {
            let mut entry = HistoryEntry::completed(
                format!("turn:{}:assistant", self.id),
                ConversationMessage::assistant(reply.clone()),
            );
            entry.turn_id = Some(self.id);
            entry
        });
        Some(
            std::iter::once(self.user_entry())
                .chain(self.steps.iter().skip(skip_steps).cloned())
                .chain(std::iter::once(response)),
        )
    }

    /// Canonical user, tool steps, and final response for a successful turn.
    pub fn completed_entries(&self) -> Option<Vec<HistoryEntry>> {
        self.completed_entries_after_steps(0)
    }

    /// For a projection whose validated cut already covers some tool steps.
    /// Keep the original user and final answer until the entire turn is covered.
    pub fn completed_entries_after_steps(&self, skip_steps: usize) -> Option<Vec<HistoryEntry>> {
        self.completed_entries_iter(skip_steps)
            .map(Iterator::collect)
    }

    /// Exclusive end indices of contiguous, fully resolved tool batches.
    /// A partially saved batch is not a legal compaction boundary.
    pub fn completed_tool_batch_ends(&self) -> impl Iterator<Item = u32> + '_ {
        let mut start = 0usize;
        std::iter::from_fn(move || {
            let assistant = self.steps.get(start)?;
            let mut pending = BTreeMap::new();
            if !matches!(assistant.message, ConversationMessage::Assistant { .. }) {
                return None;
            }
            for call in assistant.message.tool_calls() {
                if pending.insert(&call.id, &call.name).is_some() {
                    return None;
                }
            }
            if pending.is_empty() {
                return None;
            }
            let end = (start + 1).checked_add(pending.len())?;
            for entry in self.steps.get(start + 1..end)? {
                let ConversationMessage::Tool { call_id, name, .. } = &entry.message else {
                    return None;
                };
                if pending.remove(call_id) != Some(name) {
                    return None;
                }
            }
            start = end;
            u32::try_from(end).ok()
        })
    }
}

/// Non-secret identity of the application policy pinned to a logical session.
/// It is a deployment label, not a fingerprint of the authorizer's code.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct ToolAuthorizationRevision(String);

impl ToolAuthorizationRevision {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for ToolAuthorizationRevision {
    type Error = &'static str;

    fn try_from(revision: String) -> Result<Self, Self::Error> {
        if revision.is_empty()
            || revision.len() > 128
            || !revision
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-.:".contains(&b))
        {
            return Err("invalid tool authorizer revision");
        }
        Ok(Self(revision))
    }
}

/// Fingerprint of the developer-registered skill catalog pinned to a session.
/// Only the revision, not the catalog bodies, is stored in session configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct SkillCatalogRevision(String);

impl SkillCatalogRevision {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for SkillCatalogRevision {
    type Error = &'static str;

    fn try_from(revision: String) -> Result<Self, Self::Error> {
        // Keep older session records readable. A worker still has to match
        // the complete revision, including its version, to claim the session.
        let digest = revision
            .strip_prefix("skills-v2-")
            .or_else(|| revision.strip_prefix("skills-v1-"));
        let valid = digest.is_some_and(|digest| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        });
        if !valid {
            return Err("invalid skill catalog revision");
        }
        Ok(Self(revision))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredSession {
    pub config: SessionConfig,
    pub workflow_id: String,
    pub owner_run: Option<String>,
    pub retired_runs: Vec<String>,
    pub closed: bool,
    pub turns: Vec<StoredTurn>,
    /// Immutable branch point and request namespace boundary; absent on original sessions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<SessionBranch>,
    /// Immutable context policy selected at creation; absent on legacy sessions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<ContextSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_checkpoint: Option<ContextCheckpoint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adaptive_checkpoint: Option<AdaptiveCheckpoint>,
    /// Immutable authorization requirement; absent for older and unprotected sessions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_authorization: Option<ToolAuthorizationRevision>,
    /// Immutable catalog fingerprint, absent when no skills are registered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skill_catalog: Option<SkillCatalogRevision>,
    /// Immutable opt-in to bounded content turns and reference-only execution.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub multimodal_input: bool,
    /// Optional immutable runtime/registry revision. Legacy workers cannot claim this session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_revision: Option<String>,
    /// First successful turn that discovered each registered tool. Small session index:
    /// compaction may elide those turns from the model-only storage working set.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub discovered_tools: BTreeMap<String, u64>,
    /// Last successfully settled middleware state; kept on the head even when a
    /// model-only read elides history. Failed turns cannot overwrite this.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub working_set: WorkingSet,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    staged_inputs: BTreeMap<String, StagedInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    request_queue: Option<admission::RequestQueue>,
    #[serde(default, skip_serializing_if = "EventJournal::is_empty")]
    event_journal: EventJournal,
}
impl StoredSession {
    pub fn new(config: SessionConfig, workflow_id: String) -> Self {
        Self {
            config,
            workflow_id,
            owner_run: None,
            retired_runs: vec![],
            closed: false,
            turns: vec![],
            branch: None,
            context: None,
            context_checkpoint: None,
            adaptive_checkpoint: None,
            tool_authorization: None,
            skill_catalog: None,
            multimodal_input: false,
            runtime_revision: None,
            discovered_tools: BTreeMap::new(),
            working_set: WorkingSet::new(),
            staged_inputs: BTreeMap::new(),
            request_queue: None,
            event_journal: EventJournal::default(),
        }
    }

    pub fn validate_config(&self) -> StorageResult<()> {
        self.config.validate()?;
        if let Some(limits) = self.admission_limits() {
            limits.validate()?;
            if self.runtime_revision.is_none() || !self.staged_inputs.is_empty() {
                return Err(StorageError::Conflict("invalid guarded session state".into()));
            }
        }
        if self.branch.as_ref().is_some_and(|branch| {
            branch.parent_session_id.trim().is_empty()
                || branch.parent_session_id == self.config.id
                || branch.through_turn_id == 0
                || !self.turns.iter().any(|turn| {
                    turn.id == branch.through_turn_id && matches!(turn.result, Some(Ok(_)))
                })
        }) {
            return Err(StorageError::Conflict("invalid branch ancestry".into()));
        }
        if let Some(context) = &self.context {
            context
                .validate(None)
                .map_err(|error| StorageError::Conflict(error.to_string()))?;
        }
        Ok(())
    }

    pub fn same_config(&self, other: &Self) -> bool {
        self.config == other.config
            && self.context == other.context
            && self.tool_authorization == other.tool_authorization
            && self.skill_catalog == other.skill_catalog
            && self.multimodal_input == other.multimodal_input
            && self.runtime_revision == other.runtime_revision
            && self.admission_limits() == other.admission_limits()
            && self.branch == other.branch
    }

    /// Full provider-neutral transcript. Legacy snapshot remains a text-turn view.
    /// Failed turns with unresolved tool calls preserve the calls without inventing
    /// results; if later turns exist, this raw transcript may not validate as model
    /// context. `generation_history` excludes failed and unfinished turns.
    pub fn history(&self) -> ChatHistory {
        let mut history = self.config.initial_history.clone();
        for turn in &self.turns {
            history.entries.push(turn.user_entry());
            history.entries.extend(turn.confirmed_steps().cloned());
            history.entries.extend(turn.history_tail());
        }
        history
    }
    /// Completed model context only; failed and unfinished turns are excluded.
    /// This is the uncompacted, canonical history even if a checkpoint exists.
    pub fn generation_history(&self) -> Result<ChatHistory, HistoryError> {
        self.completed_history(self.turns.iter())
    }

    fn completed_history<'a>(
        &self,
        turns: impl Iterator<Item = &'a StoredTurn>,
    ) -> Result<ChatHistory, HistoryError> {
        let mut history = self.config.initial_history.clone();
        history.entries.extend(
            turns
                .filter_map(|turn| turn.completed_entries_iter(0))
                .flatten(),
        );
        history.validate_complete()?;
        Ok(history)
    }
    pub fn snapshot(&self) -> SessionSnapshot {
        self.snapshot_through(u64::MAX)
    }
    /// Text snapshot limited to a previously closed execution's last turn.
    /// Closure flags are supplied by the caller for that execution.
    pub fn snapshot_through(&self, last_turn_id: u64) -> SessionSnapshot {
        let mut messages = vec![];
        let mut generating = false;
        for turn in self.turns.iter().take_while(|turn| turn.id <= last_turn_id) {
            messages.push(SessionMessage {
                turn_id: turn.id,
                message: ChatMessage::User(turn.text.clone()),
                status: MessageStatus::Completed,
            });
            let (text, status) = match &turn.result {
                Some(Ok(text)) => (text.clone(), MessageStatus::Completed),
                Some(Err(_)) => (turn.draft.clone(), MessageStatus::Failed),
                None => {
                    generating = true;
                    (turn.draft.clone(), MessageStatus::Generating)
                }
            };
            messages.push(SessionMessage {
                turn_id: turn.id,
                message: ChatMessage::Assistant(text),
                status,
            });
        }
        SessionSnapshot {
            messages,
            generating,
            closing: self.closed,
        }
    }
    /// Legacy text turns only. Use history() for the full canonical transcript.
    pub fn completed_context(&self) -> Vec<ChatMessage> {
        self.turns
            .iter()
            .filter(|t| t.user_content.is_none() && t.response.is_none())
            .filter_map(|t| match &t.result {
                Some(Ok(reply)) => Some([
                    ChatMessage::User(t.text.clone()),
                    ChatMessage::Assistant(reply.clone()),
                ]),
                _ => None,
            })
            .flatten()
            .collect()
    }
    /// Legacy model-context projection refuses rich initial history or turns.
    pub fn try_completed_context(&self) -> Result<Vec<ChatMessage>, HistoryError> {
        if self.requires_history_translation() {
            return Err(HistoryError(
                "provider-neutral history requires explicit provider translation".into(),
            ));
        }
        Ok(self.completed_context())
    }
    /// Safe admission guard for the legacy text engine, before beginning a new turn.
    pub fn requires_history_translation(&self) -> bool {
        !self.config.initial_history.entries.is_empty()
            || self
                .turns
                .iter()
                .any(|t| t.user_content.is_some() || t.response.is_some() || !t.steps.is_empty())
    }
    /// Latest successful turn that may be compacted without touching the active
    /// turn or the configured number of recent successful turns.
    pub fn compaction_boundary(&self, before_turn_id: u64) -> Option<u64> {
        let Some(ContextSettings::AutoCompact {
            keep_recent_turns, ..
        }) = &self.context
        else {
            return None;
        };
        self.turns
            .iter()
            .rev()
            .filter(|turn| turn.id < before_turn_id && matches!(turn.result, Some(Ok(_))))
            .nth(*keep_recent_turns as usize)
            .map(|turn| turn.id)
    }

    /// Validate a saved or proposed projection boundary against canonical turns.
    pub fn validate_context_checkpoint(
        &self,
        before_turn_id: u64,
        checkpoint: &ContextCheckpoint,
    ) -> StorageResult<()> {
        self.validate_checkpoint_at(self.compaction_boundary(before_turn_id), checkpoint)
    }

    fn validate_checkpoint_at(
        &self,
        boundary: Option<u64>,
        checkpoint: &ContextCheckpoint,
    ) -> StorageResult<()> {
        if checkpoint.summary.len() > MAX_CONTEXT_SUMMARY_BYTES
            || checkpoint.summary.trim().is_empty()
            || boundary.is_none_or(|last| checkpoint.through_turn_id > last)
            || !self.turns.iter().any(|turn| {
                turn.id == checkpoint.through_turn_id && matches!(turn.result, Some(Ok(_)))
            })
        {
            return Err(StorageError::Conflict("invalid context checkpoint".into()));
        }
        Ok(())
    }

    pub fn adaptive_checkpoint_for(&self, turn_id: u64) -> Option<&AdaptiveCheckpoint> {
        self.turns
            .last()
            .filter(|turn| turn.id == turn_id && turn.result.is_none())
            .and_then(|turn| turn.adaptive_checkpoint.as_ref())
            .or(self.adaptive_checkpoint.as_ref())
    }

    pub fn validate_adaptive_checkpoint(
        &self,
        active_turn_id: u64,
        checkpoint: &AdaptiveCheckpoint,
    ) -> StorageResult<()> {
        let cut = checkpoint.cut;
        let valid = self
            .context
            .as_ref()
            .is_some_and(ContextSettings::is_adaptive)
            && cut.turn_id <= active_turn_id
            && self
                .turns
                .iter()
                .find(|turn| turn.id == cut.turn_id)
                .is_some_and(|turn| {
                    let eligible = if turn.id == active_turn_id {
                        turn.result.is_none()
                    } else {
                        matches!(turn.result, Some(Ok(_)))
                    };
                    eligible
                        && match cut.end {
                            ContextCutEnd::CompletedTurn => turn.id < active_turn_id,
                            ContextCutEnd::ToolBatch(steps) => {
                                turn.completed_tool_batch_ends().any(|end| end == steps)
                            }
                        }
                });
        if !valid
            || checkpoint.summary.trim().is_empty()
            || checkpoint.summary.len() > MAX_CONTEXT_SUMMARY_BYTES
        {
            return Err(StorageError::Conflict(
                "invalid adaptive context checkpoint".into(),
            ));
        }
        Ok(())
    }

    fn is_active_model_step(&self, turn_id: u64, message_id: &str) -> bool {
        !self.closed
            && self.turns.last().is_some_and(|turn| {
                turn.id == turn_id
                    && turn.result.is_none()
                    && turn.active_draft_id.as_deref() == Some(message_id)
            })
    }

    /// Pure transition shared by all adapters. Apply atomically under the session lock.
    /// Errors never mutate state. A caller must persist the entire result or nothing.
    pub fn apply(&mut self, change: &SessionChange) -> StorageResult<()> {
        self.apply_inner(change, None)
    }

    /// Adapter-only: apply the same transition under a lock to a sorted working
    /// set containing the latest turn, the target, and any matching request or
    /// checkpoint turn. `facts` must come from the same locked revision. Older
    /// successful turns and initial history were validated when indexed.
    #[doc(hidden)]
    pub fn apply_partitioned(
        &mut self,
        change: &SessionChange,
        facts: SessionMutationFacts,
    ) -> StorageResult<()> {
        self.apply_inner(change, Some(facts))
    }

    fn apply_inner(
        &mut self,
        change: &SessionChange,
        facts: Option<SessionMutationFacts>,
    ) -> StorageResult<()> {
        if let SessionChange::Runtime { run_id, op } = change {
            return self.apply_runtime(run_id, op, facts);
        }
        if self.runtime_revision.is_some()
            && matches!(
                change,
                SessionChange::Claim { .. }
                    | SessionChange::ClaimWithToolAuthorization { .. }
                    | SessionChange::ClaimWithSkillCatalog { .. }
                    | SessionChange::ClaimWithMultimodalInput { .. }
            )
        {
            return Err(StorageError::Conflict(
                "session requires its pinned runtime".into(),
            ));
        }
        match change {
            SessionChange::Claim { run_id }
            | SessionChange::ClaimWithToolAuthorization { run_id, .. }
            | SessionChange::ClaimWithSkillCatalog { run_id, .. }
            | SessionChange::ClaimWithMultimodalInput { run_id, .. } => {
                let (authorization, catalog, multimodal) = match change {
                    SessionChange::ClaimWithToolAuthorization { revision, .. } => {
                        (Some(revision), None, false)
                    }
                    SessionChange::ClaimWithSkillCatalog {
                        revision,
                        tool_authorization,
                        ..
                    } => (tool_authorization.as_ref(), Some(revision), false),
                    SessionChange::ClaimWithMultimodalInput {
                        tool_authorization,
                        skill_catalog,
                        ..
                    } => (tool_authorization.as_ref(), skill_catalog.as_ref(), true),
                    _ => (None, None, false),
                };
                if self.multimodal_input != multimodal {
                    return Err(StorageError::Conflict(
                        "session multimodal input mode mismatch".into(),
                    ));
                }
                if self.tool_authorization.as_ref() != authorization {
                    return Err(StorageError::Conflict(
                        "session tool authorizer revision mismatch".into(),
                    ));
                }
                if self.skill_catalog.as_ref() != catalog {
                    return Err(StorageError::Conflict(
                        "session skill catalog revision mismatch".into(),
                    ));
                }
                if run_id.trim().is_empty() {
                    return Err(StorageError::Conflict("blank run ID".into()));
                }
                if self.owner_run.as_ref() == Some(run_id) {
                    return Ok(());
                }
                if self.retired_runs.contains(run_id) {
                    return Err(StorageError::Conflict(
                        "retired run cannot reclaim session".into(),
                    ));
                }
                let opened = self.owner_run.is_none() || self.closed;
                let abandoned = self.turns.iter().filter(|turn| turn.result.is_none()).fold(
                    0_usize,
                    |n, turn| n.saturating_add(1 + usize::from(turn.durable.interactions.pending_id().is_some())),
                );
                self.event_journal
                    .reserve_sequences(abandoned.saturating_add(usize::from(opened)))?;
                if let Some(old) = self.owner_run.replace(run_id.clone()) {
                    self.retired_runs.push(old);
                }
                for turn in &mut self.turns {
                    if turn.result.is_none() {
                        let message = "previous execution ended before turn committed";
                        if turn.may_have_affected_workspace() {
                            self.working_set.clear();
                        }
                        let uncertain = !turn.durable.running.is_empty();
                        if let Some(r) = &mut turn.durable.reliability {
                            use rusty_bot_messages::{ModelError, ModelErrorCause, ModelErrorKind};
                            r.failure = Some(
                                ModelError::new(ModelErrorKind::Protocol, message, false)
                                    .with_cause(if uncertain {
                                        ModelErrorCause::UncertainEffect
                                    } else {
                                        ModelErrorCause::MissingAcknowledgment
                                    }),
                            );
                        }
                        turn.result = Some(Err(message.into()));
                        turn.active_draft_id = None;
                        turn.durable.interactions.finish(&mut self.event_journal);
                        self.event_journal.push(SessionEventKind::finished(turn));
                    }
                }
                self.closed = false;
                if opened {
                    self.event_journal.push(SessionEventKind::ExecutionOpened);
                }
                return Ok(());
            }
            _ if self.owner_run.as_deref() != Some(change.run_id()) => {
                return Err(StorageError::Conflict("stale session owner".into()));
            }
            _ => {}
        }
        // A terminal transition may also resolve a pending interaction atomically.
        let pending = self.turns.last().is_some_and(|t| t.durable.interactions.pending_id().is_some());
        self.event_journal.reserve_sequences(1 + usize::from(pending && matches!(change,
            SessionChange::Finish { .. } | SessionChange::FinishResponse { .. }
                | SessionChange::FinishStopped { .. } | SessionChange::FinishStoppedWithToolReceipt { .. }
        )))?;
        let event = match change {
            SessionChange::Begin {
                request_id, text, ..
            } => {
                if request_id.trim().is_empty() || text.trim().is_empty() {
                    return Err(StorageError::Conflict("blank request ID or message".into()));
                }
                self.begin_turn(request_id, text, None)?
            }
            SessionChange::BeginContent {
                request_id,
                content,
                ..
            } => {
                if !self.multimodal_input {
                    return Err(StorageError::Conflict(
                        "multimodal input is not enabled".into(),
                    ));
                }
                if !valid_content_request_id(request_id) {
                    return Err(StorageError::Conflict("invalid content request ID".into()));
                }
                self.begin_turn(request_id, &content.display_text(), Some(content))?
            }
            SessionChange::Draft {
                turn_id,
                sequence,
                text,
                ..
            } => {
                if self
                    .context
                    .as_ref()
                    .is_some_and(ContextSettings::is_adaptive)
                {
                    return Err(StorageError::Conflict(
                        "adaptive drafts require a model step identity".into(),
                    ));
                }
                let turn = self.turn_mut(*turn_id)?;
                if turn.result.is_none() && *sequence > turn.sequence {
                    turn.draft = text.clone();
                    turn.sequence = *sequence;
                    Some(SessionEventKind::AssistantPreview {
                        turn_id: *turn_id,
                        message_id: turn.active_draft_id.clone(),
                        preview: EventPreview::text(text),
                    })
                } else {
                    None
                }
            }
            SessionChange::BeginDraft {
                turn_id,
                message_id,
                ..
            } => {
                let turn = self
                    .turns
                    .iter()
                    .find(|t| t.id == *turn_id)
                    .ok_or(StorageError::NotFound)?;
                let expected_step = turn.next_draft_id();
                let legacy = format!("turn:{turn_id}:assistant");
                // Old records may lack begun IDs. A committed assistant step, or
                // a successful canonical final at the expected step, is durable
                // evidence of that model invocation. Never reopen an old draft.
                if turn.begun_draft_ids.contains(message_id)
                    || turn.active_draft_id.as_ref() == Some(message_id)
                    || turn.steps.iter().any(|step| {
                        step.id == *message_id
                            && matches!(step.message, ConversationMessage::Assistant { .. })
                    })
                    || (turn.response.is_some()
                        && (message_id == &expected_step
                            || (turn.steps.is_empty() && message_id == &legacy)))
                {
                    return Ok(());
                }
                if turn.result.is_some() {
                    return Err(StorageError::Conflict("turn already committed".into()));
                }
                if message_id != &expected_step && !(turn.steps.is_empty() && message_id == &legacy)
                {
                    return Err(StorageError::Conflict("invalid model step draft ID".into()));
                }
                if turn.active_draft_id.is_some() {
                    return Err(StorageError::Conflict(
                        "another model draft is active".into(),
                    ));
                }
                self.transition_prefix(*turn_id, facts.is_some())?
                    .validate_complete()
                    .map_err(|e| StorageError::Conflict(e.to_string()))?;
                let turn = self.turn_mut(*turn_id)?;
                turn.active_draft_id = Some(message_id.clone());
                turn.begun_draft_ids.push(message_id.clone());
                turn.sequence = 0;
                turn.draft.clear();
                turn.draft_response = None;
                Some(SessionEventKind::ModelStepStarted {
                    turn_id: *turn_id,
                    message_id: message_id.clone(),
                    recovery: false,
                })
            }
            SessionChange::DraftResponse {
                turn_id,
                sequence,
                response,
                ..
            } => {
                if response.turn_id != Some(*turn_id)
                    || response.status != MessageStatus::Generating
                    || response.failure.is_some()
                    || !matches!(response.message, ConversationMessage::Assistant { .. })
                    || response
                        .message
                        .content()
                        .iter()
                        .any(|block| block.tool_call().is_some() || matches!(block, ContentBlock::InvalidToolCall { .. }) || matches!(block, ContentBlock::Annotated { block, .. } if matches!(block.as_ref(), ContentBlock::InvalidToolCall { .. })))
                {
                    return Err(StorageError::Conflict(
                        "invalid canonical assistant draft".into(),
                    ));
                }
                response
                    .validate()
                    .map_err(|e| StorageError::Conflict(e.to_string()))?;
                let adaptive = self
                    .context
                    .as_ref()
                    .is_some_and(ContextSettings::is_adaptive);
                let turn = self.turn_mut(*turn_id)?;
                let recovering = turn
                    .context_recoveries
                    .last()
                    .is_some_and(|record| record.message_id == response.id);
                let wrong_attempt =
                    adaptive && (*sequence >= RECOVERY_DRAFT_SEQUENCE_START) != recovering;
                let legacy = !adaptive
                    && turn.active_draft_id.is_none()
                    && turn.steps.is_empty()
                    && response.id == format!("turn:{turn_id}:assistant");
                if turn.result.is_some()
                    || wrong_attempt
                    || (!legacy && turn.active_draft_id.as_deref() != Some(response.id.as_str()))
                    || *sequence <= turn.sequence
                {
                    return Err(StorageError::Conflict(
                        "stale or duplicate canonical draft".into(),
                    ));
                }
                turn.draft = visible_text(&response.message);
                turn.sequence = *sequence;
                turn.draft_response = Some(*response.clone());
                Some(SessionEventKind::AssistantPreview {
                    turn_id: *turn_id,
                    message_id: Some(response.id.clone()),
                    preview: EventPreview::text(&turn.draft),
                })
            }
            SessionChange::AppendStep { turn_id, entry, .. } => {
                let turn = self
                    .turns
                    .iter()
                    .find(|t| t.id == *turn_id)
                    .ok_or(StorageError::NotFound)?;
                if let Some(old) = turn.steps.iter().find(|e| e.id == entry.id) {
                    return if old == entry.as_ref() {
                        Ok(())
                    } else {
                        Err(StorageError::Conflict(
                            "step ID reused with different content".into(),
                        ))
                    };
                }
                if turn.result.is_some()
                    || entry.turn_id != Some(*turn_id)
                    || entry.id != turn.next_draft_id()
                    || entry.status != MessageStatus::Completed
                    || entry.failure.is_some()
                {
                    return Err(StorageError::Conflict("invalid or immutable step".into()));
                }
                let invalid = |block: &ContentBlock| match block {
                    ContentBlock::InvalidToolCall { .. } => true,
                    ContentBlock::Annotated { block, .. } => {
                        matches!(block.as_ref(), ContentBlock::InvalidToolCall { .. })
                    }
                    _ => false,
                };
                if entry.message.content().iter().any(invalid)
                    || !matches!(&entry.message, ConversationMessage::Tool { .. })
                        && !(matches!(&entry.message, ConversationMessage::Assistant { .. })
                            && entry.message.tool_calls().next().is_some())
                {
                    return Err(StorageError::Conflict(
                        "invalid intermediate message".into(),
                    ));
                }
                if facts.is_some_and(|facts| facts.reuses_earlier_call_id) {
                    return Err(StorageError::Conflict(
                        HistoryError("duplicate tool call ID in history".into()).to_string(),
                    ));
                }
                let mut history = self.transition_prefix(*turn_id, facts.is_some())?;
                history.entries.push(*entry.clone());
                history
                    .validate()
                    .map_err(|e| StorageError::Conflict(e.to_string()))?;
                let turn = self.turn_mut(*turn_id)?;
                turn.steps.push(*entry.clone());
                turn.active_draft_id = None;
                turn.draft.clear();
                turn.draft_response = None;
                turn.sequence = 0;
                Some(SessionEventKind::committed_step(*turn_id, entry))
            }
            SessionChange::Finish {
                turn_id, result, ..
            } => {
                let turn = self.turn_mut(*turn_id)?;
                if result.is_ok() && !turn.steps.is_empty() {
                    return Err(StorageError::Conflict(
                        "canonical steps require canonical final response".into(),
                    ));
                }
                if turn.response.is_some() {
                    return Err(StorageError::Conflict(
                        "canonical response already committed".into(),
                    ));
                }
                if turn.stop.is_some() {
                    return Err(StorageError::Conflict("turn already stopped".into()));
                }
                let event = if let Some(old) = &turn.result {
                    if old != result {
                        return Err(StorageError::Conflict(
                            "turn already committed with a different result".into(),
                        ));
                    }
                    None
                } else {
                    turn.result = Some(result.clone());
                    Some(SessionEventKind::finished(turn))
                };
                turn.active_draft_id = None;
                event
            }
            SessionChange::FinishResponse {
                turn_id, response, ..
            } => {
                if response.id != format!("turn:{turn_id}:assistant")
                    || response.turn_id != Some(*turn_id)
                    || response.status != MessageStatus::Completed
                    || response.failure.is_some()
                    || !matches!(response.message, ConversationMessage::Assistant { .. })
                {
                    return Err(StorageError::Conflict(
                        "invalid canonical assistant response identity/status".into(),
                    ));
                }
                response
                    .validate()
                    .map_err(|e| StorageError::Conflict(e.to_string()))?;
                let mut history = self.transition_prefix(*turn_id, facts.is_some())?;
                history.entries.push(*response.clone());
                history
                    .validate_complete()
                    .map_err(|e| StorageError::Conflict(e.to_string()))?;
                if response.message.content().iter().any(|b| matches!(b, ContentBlock::InvalidToolCall { .. }) || matches!(b, ContentBlock::Annotated { block, .. } if matches!(block.as_ref(), ContentBlock::InvalidToolCall { .. }))) {
                    return Err(StorageError::Conflict("invalid final tool call".into()));
                }
                let turn = self.turn_mut(*turn_id)?;
                let event = if let Some(old) = &turn.response {
                    if old != response.as_ref() {
                        return Err(StorageError::Conflict(
                            "different canonical response already committed".into(),
                        ));
                    }
                    None
                } else {
                    if turn.result.is_some() {
                        return Err(StorageError::Conflict(
                            "legacy result already committed".into(),
                        ));
                    }
                    // Snapshot is a legacy display view, never authoritative model context.
                    turn.result = Some(Ok(visible_text(&response.message)));
                    turn.response = Some(*response.clone());
                    turn.durable.candidate = None;
                    turn.draft_response = None;
                    Some(SessionEventKind::finished(turn))
                };
                turn.active_draft_id = None;
                let checkpoint = turn.adaptive_checkpoint.take();
                let working_set = turn.working_set().cloned();
                let discoveries: Vec<_> = turn
                    .discovered_tools_before(turn.steps.len())
                    .map(str::to_owned)
                    .collect();
                if let Some(checkpoint) = checkpoint {
                    self.adaptive_checkpoint = Some(checkpoint);
                }
                if let Some(state) = working_set {
                    self.working_set = state;
                }
                for name in discoveries {
                    self.discovered_tools.entry(name).or_insert(*turn_id);
                }
                event
            }
            SessionChange::FinishStopped { turn_id, stop, .. }
            | SessionChange::FinishStoppedWithToolReceipt { turn_id, stop, .. } => {
                let turn = self.turn_mut(*turn_id)?;
                let mut stop = stop.clone();
                // A tool can commit before its Activity acknowledgement is lost.
                // Reconcile under the same lock as the stop, not in a stale read.
                if matches!(change, SessionChange::FinishStoppedWithToolReceipt { .. })
                    && stop.uncertain_tool.as_ref().is_some_and(|tool| {
                        turn.steps.last().is_some_and(|entry| {
                            matches!(&entry.message, ConversationMessage::Tool { call_id, name, .. }
                                if call_id == &tool.call_id && name == &tool.name)
                        })
                    })
                {
                    stop.uncertain_tool = None;
                }
                if turn.stop.as_ref() == Some(&stop) {
                    return Ok(());
                }
                if turn.result.is_some() {
                    return Err(StorageError::Conflict("turn already committed".into()));
                }
                if stop.uncertain_tool.as_ref().is_some_and(|tool| {
                    !turn
                        .next_unresolved_tool()
                        .is_some_and(|call| call.id == tool.call_id && call.name == tool.name)
                }) {
                    return Err(StorageError::Conflict(
                        "uncertain tool does not match next unresolved call".into(),
                    ));
                }
                turn.result = Some(Err(stop.to_string()));
                turn.stop = Some(stop);
                turn.active_draft_id = None;
                Some(SessionEventKind::finished(turn))
            }
            SessionChange::SaveContextCheckpoint {
                turn_id,
                message_id,
                expected_through_turn_id,
                checkpoint,
                ..
            } => {
                if !self.is_active_model_step(*turn_id, message_id) {
                    return Err(StorageError::Conflict(
                        "stale context checkpoint step".into(),
                    ));
                }
                match facts {
                    Some(facts) => {
                        self.validate_checkpoint_at(facts.compaction_boundary, checkpoint)?
                    }
                    None => self.validate_context_checkpoint(*turn_id, checkpoint)?,
                }
                if self.context_checkpoint.as_ref() == Some(checkpoint) {
                    return Ok(());
                }
                let previous = self
                    .context_checkpoint
                    .as_ref()
                    .map(|old| old.through_turn_id);
                if previous != *expected_through_turn_id
                    || previous.is_some_and(|old| checkpoint.through_turn_id <= old)
                {
                    return Err(StorageError::Conflict(
                        "context checkpoint did not advance from expected boundary".into(),
                    ));
                }
                self.context_checkpoint = Some(checkpoint.clone());
                self.runtime_revision
                    .as_deref()
                    .is_some_and(|r| r.starts_with("agent-v3-"))
                    .then_some(SessionEventKind::CompactionCommitted {
                        turn_id: *turn_id,
                        cut: ContextCut {
                            turn_id: checkpoint.through_turn_id,
                            end: ContextCutEnd::CompletedTurn,
                        },
                    })
            }
            SessionChange::SaveAdaptiveCheckpoint {
                turn_id,
                message_id,
                expected,
                checkpoint,
                ..
            } => {
                if !self.is_active_model_step(*turn_id, message_id) {
                    return Err(StorageError::Conflict(
                        "stale adaptive checkpoint step".into(),
                    ));
                }
                self.validate_adaptive_checkpoint(*turn_id, checkpoint)?;
                let previous = self.adaptive_checkpoint_for(*turn_id);
                if previous == Some(checkpoint) {
                    return Ok(());
                }
                let previous = previous.map(|old| old.cut);
                if previous != *expected || previous.is_some_and(|cut| checkpoint.cut <= cut) {
                    return Err(StorageError::Conflict(
                        "adaptive checkpoint did not advance from expected boundary".into(),
                    ));
                }
                if checkpoint.cut.turn_id == *turn_id {
                    self.turn_mut(*turn_id)?.adaptive_checkpoint = Some(checkpoint.clone());
                } else {
                    self.adaptive_checkpoint = Some(checkpoint.clone());
                }
                self.runtime_revision
                    .as_deref()
                    .is_some_and(|r| r.starts_with("agent-v3-"))
                    .then_some(SessionEventKind::CompactionCommitted {
                        turn_id: *turn_id,
                        cut: checkpoint.cut,
                    })
            }
            SessionChange::RecordContextRecovery {
                turn_id,
                message_id,
                reason,
                rejected_input_tokens,
                response,
                ..
            } => {
                if !self
                    .context
                    .as_ref()
                    .is_some_and(ContextSettings::is_adaptive)
                    || !self.is_active_model_step(*turn_id, message_id)
                    || *rejected_input_tokens == 0
                {
                    return Err(StorageError::Conflict(
                        "invalid context recovery step".into(),
                    ));
                }
                if let Some(entry) = response {
                    if *reason != ContextRetryReason::EarlyLength
                        || entry.id != *message_id
                        || entry.turn_id.is_some()
                        || entry.status != MessageStatus::Completed
                        || !matches!(entry.message, ConversationMessage::Assistant { .. })
                        || entry.message.tool_calls().next().is_some()
                        || entry
                            .generation
                            .as_ref()
                            .and_then(|meta| meta.finish_reason.as_ref())
                            != Some(&FinishReason::Length)
                    {
                        return Err(StorageError::Conflict(
                            "invalid abandoned model response".into(),
                        ));
                    }
                    entry
                        .validate()
                        .map_err(|error| StorageError::Conflict(error.to_string()))?;
                } else if *reason == ContextRetryReason::EarlyLength {
                    return Err(StorageError::Conflict(
                        "early length recovery requires the original response".into(),
                    ));
                }
                let turn = self.turn_mut(*turn_id)?;
                if let Some(old) = turn
                    .context_recoveries
                    .last()
                    .filter(|old| old.message_id == *message_id)
                {
                    if old.reason == *reason
                        && old.rejected_input_tokens == *rejected_input_tokens
                        && (response.is_none() || old.response.as_ref() == response.as_deref())
                    {
                        return Ok(());
                    }
                    return Err(StorageError::Conflict(
                        "context recovery already recorded for this step".into(),
                    ));
                }
                if turn.sequence >= RECOVERY_DRAFT_SEQUENCE_START {
                    return Err(StorageError::Conflict(
                        "context retry already started".into(),
                    ));
                }
                turn.context_recoveries.push(ContextRecovery {
                    message_id: message_id.clone(),
                    reason: *reason,
                    rejected_input_tokens: *rejected_input_tokens,
                    response: response
                        .as_deref()
                        .cloned()
                        .or_else(|| turn.draft_response.take()),
                });
                turn.draft.clear();
                turn.draft_response = None;
                turn.sequence = RECOVERY_DRAFT_SEQUENCE_START;
                Some(SessionEventKind::ModelStepStarted {
                    turn_id: *turn_id,
                    message_id: message_id.clone(),
                    recovery: true,
                })
            }
            SessionChange::Close { .. } => {
                if self.turns.iter().any(|t| t.result.is_none()) {
                    return Err(StorageError::Conflict("cannot close during a turn".into()));
                }
                if self.closed {
                    None
                } else {
                    self.closed = true;
                    // All accepted updates have settled. Drop uploads whose client never
                    // submitted a turn; a later chain must stage its own input.
                    self.staged_inputs.clear();
                    if let Some(queue) = &mut self.request_queue {
                        queue.close();
                    }
                    Some(SessionEventKind::ExecutionClosed)
                }
            }
            SessionChange::Claim { .. }
            | SessionChange::ClaimWithToolAuthorization { .. }
            | SessionChange::ClaimWithSkillCatalog { .. }
            | SessionChange::ClaimWithMultimodalInput { .. }
            | SessionChange::Runtime { .. } => unreachable!(),
        };
        if let Some(event) = event {
            if let SessionEventKind::TurnFinished { turn_id, .. } = &event {
                if let Some(turn) = self.turns.iter_mut().find(|t| t.id == *turn_id) {
                    turn.durable.interactions.finish(&mut self.event_journal);
                }
            }
            self.event_journal.push(event);
        }
        Ok(())
    }

    fn begin_turn(
        &mut self,
        request_id: &str,
        text: &str,
        content: Option<&UserContent>,
    ) -> StorageResult<Option<SessionEventKind>> {
        if let Some(old) = self.request_turn(request_id) {
            let matches = match content {
                Some(content) => old.matches_content(content),
                None => old.matches_text(text),
            };
            return if matches {
                Ok(None)
            } else {
                let field = if content.is_some() || old.user_content.is_some() {
                    "content"
                } else {
                    "text"
                };
                Err(StorageError::Conflict(format!(
                    "request ID reused with different {field}"
                )))
            };
        }
        if self.closed || self.turns.iter().any(|turn| turn.result.is_none()) {
            return Err(StorageError::Conflict(
                "session closed or turn active".into(),
            ));
        }
        let id = self
            .turns
            .last()
            .map_or(Some(1), |turn| turn.id.checked_add(1))
            .ok_or_else(|| StorageError::Conflict("session turn ID exhausted".into()))?;
        self.turns.push(StoredTurn {
            id,
            request_id: request_id.into(),
            text: text.into(),
            user_content: content.cloned(),
            draft: String::new(),
            sequence: 0,
            result: None,
            response: None,
            draft_response: None,
            active_draft_id: None,
            begun_draft_ids: vec![],
            durable: DurableTurn {
                reliability: self
                    .runtime_revision
                    .as_deref()
                    .filter(|pin| pin.starts_with("agent-v3-"))
                    .map(|_| {
                        Box::new(ReliabilityTurn {
                            state: self.working_set.clone(),
                            ..Default::default()
                        })
                    }),
                ..Default::default()
            },
            steps: vec![],
            context_recoveries: vec![],
            adaptive_checkpoint: None,
            stop: None,
        });
        Ok(Some(SessionEventKind::TurnStarted {
            turn_id: id,
            request_id: bounded_reference(request_id),
            input: EventPreview::text(text),
        }))
    }

    fn transition_prefix(&self, id: u64, partitioned: bool) -> StorageResult<ChatHistory> {
        if !partitioned {
            return self.turn_prefix(id);
        }
        let turn = self
            .turns
            .iter()
            .find(|turn| turn.id == id)
            .ok_or(StorageError::NotFound)?;
        let mut history = ChatHistory::default();
        history.entries.push(turn.user_entry());
        history.entries.extend(turn.steps.iter().cloned());
        Ok(history)
    }

    /// Uncompacted prefix up to and including the given turn's user and steps.
    /// The caller chooses whether tool calls must already have results.
    pub fn turn_prefix(&self, id: u64) -> StorageResult<ChatHistory> {
        let turn = self
            .turns
            .iter()
            .find(|t| t.id == id)
            .ok_or(StorageError::NotFound)?;
        let mut history = self
            .completed_history(self.turns.iter().take_while(|t| t.id < id))
            .map_err(|e| StorageError::Conflict(e.to_string()))?;
        history.entries.push(turn.user_entry());
        history.entries.extend(turn.steps.iter().cloned());
        Ok(history)
    }
    fn turn_mut(&mut self, id: u64) -> StorageResult<&mut StoredTurn> {
        self.turns
            .iter_mut()
            .find(|t| t.id == id)
            .ok_or(StorageError::NotFound)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum SessionChange {
    Runtime {
        run_id: String,
        op: DurableChange,
    },
    Claim {
        run_id: String,
    },
    /// Claim a protected session without downgrading its creation-time policy.
    ClaimWithToolAuthorization {
        run_id: String,
        revision: ToolAuthorizationRevision,
    },
    /// Claim a skill-enabled session without downgrading other pinned policies.
    ClaimWithSkillCatalog {
        run_id: String,
        revision: SkillCatalogRevision,
        tool_authorization: Option<ToolAuthorizationRevision>,
    },
    /// Claim a multimodal session without downgrading other pinned policies.
    ClaimWithMultimodalInput {
        run_id: String,
        tool_authorization: Option<ToolAuthorizationRevision>,
        skill_catalog: Option<SkillCatalogRevision>,
    },
    Begin {
        run_id: String,
        request_id: String,
        text: String,
    },
    BeginContent {
        run_id: String,
        request_id: String,
        content: UserContent,
    },
    Draft {
        run_id: String,
        turn_id: u64,
        sequence: u64,
        text: String,
    },
    BeginDraft {
        run_id: String,
        turn_id: u64,
        message_id: String,
    },
    DraftResponse {
        run_id: String,
        turn_id: u64,
        sequence: u64,
        response: Box<HistoryEntry>,
    },
    AppendStep {
        run_id: String,
        turn_id: u64,
        entry: Box<HistoryEntry>,
    },
    Finish {
        run_id: String,
        turn_id: u64,
        result: Result<String, String>,
    },
    FinishResponse {
        run_id: String,
        turn_id: u64,
        response: Box<HistoryEntry>,
    },
    FinishStopped {
        run_id: String,
        turn_id: u64,
        stop: TurnStop,
    },
    /// Atomically clear uncertainty if the last step is the named tool's result.
    /// Used when the tool commits its own receipt before replying to the Workflow.
    FinishStoppedWithToolReceipt {
        run_id: String,
        turn_id: u64,
        stop: TurnStop,
    },
    /// Compare-and-set the latest context projection checkpoint for an active model step.
    SaveContextCheckpoint {
        run_id: String,
        turn_id: u64,
        message_id: String,
        expected_through_turn_id: Option<u64>,
        checkpoint: ContextCheckpoint,
    },
    SaveAdaptiveCheckpoint {
        run_id: String,
        turn_id: u64,
        message_id: String,
        expected: Option<ContextCut>,
        checkpoint: AdaptiveCheckpoint,
    },
    RecordContextRecovery {
        run_id: String,
        turn_id: u64,
        message_id: String,
        reason: ContextRetryReason,
        rejected_input_tokens: u64,
        response: Option<Box<HistoryEntry>>,
    },
    Close {
        run_id: String,
    },
}
impl SessionChange {
    pub fn run_id(&self) -> &str {
        match self {
            Self::Runtime { run_id, .. }
            | Self::Claim { run_id }
            | Self::ClaimWithToolAuthorization { run_id, .. }
            | Self::ClaimWithSkillCatalog { run_id, .. }
            | Self::ClaimWithMultimodalInput { run_id, .. }
            | Self::Begin { run_id, .. }
            | Self::BeginContent { run_id, .. }
            | Self::Draft { run_id, .. }
            | Self::BeginDraft { run_id, .. }
            | Self::DraftResponse { run_id, .. }
            | Self::AppendStep { run_id, .. }
            | Self::Finish { run_id, .. }
            | Self::FinishResponse { run_id, .. }
            | Self::FinishStopped { run_id, .. }
            | Self::FinishStoppedWithToolReceipt { run_id, .. }
            | Self::SaveContextCheckpoint { run_id, .. }
            | Self::SaveAdaptiveCheckpoint { run_id, .. }
            | Self::RecordContextRecovery { run_id, .. }
            | Self::Close { run_id } => run_id,
        }
    }
}

fn visible_text_parts(message: &ConversationMessage) -> impl Iterator<Item = &str> {
    fn part(block: &ContentBlock) -> Option<&str> {
        match block {
            ContentBlock::Text { text } | ContentBlock::Refusal { text } => Some(text),
            ContentBlock::Annotated { block, .. } => part(block),
            _ => None,
        }
    }
    message.content().iter().filter_map(part)
}

/// Human-visible answer projection, not a model-context conversion.
pub fn visible_text(message: &ConversationMessage) -> String {
    visible_text_parts(message).collect()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum StorageFailureKind {
    Transient,
    Permanent,
    UnknownCommit,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StorageError {
    #[error("session or turn not found")]
    NotFound,
    #[error("session conflict: {0}")]
    Conflict(String),
    /// Compatibility variant for adapters without a typed failure policy.
    #[error("session backend: {0}")]
    Backend(String),
    #[error("session backend {kind:?}: {message}")]
    BackendFailure {
        kind: StorageFailureKind,
        message: &'static str,
    },
    #[error(transparent)]
    Admission(#[from] AdmissionError),
    #[error(transparent)]
    InteractionStage(#[from] InteractionStageError),
}
impl StorageError {
    pub fn backend_kind(&self) -> Option<StorageFailureKind> {
        match self {
            Self::Backend(_) => Some(StorageFailureKind::Transient),
            Self::BackendFailure { kind, .. } => Some(*kind),
            _ => None,
        }
    }

    /// Replay only the same atomic storage transition, never the underlying effect.
    pub fn retry_same_change(&self) -> bool {
        matches!(self.backend_kind(), Some(StorageFailureKind::Transient | StorageFailureKind::UnknownCommit))
    }
}
pub type StorageResult<T> = Result<T, StorageError>;
mod storage_capabilities;
pub use storage_capabilities::{MissingStorageCapabilities, StorageCapabilities};
pub mod storage_conformance;

/// Shared, transactional session adapter injected by the host application.
/// `create` atomically selects one record per session ID, including across independent
/// adapter instances sharing the same backend/keyspace. It is idempotent for identical
/// config: every racing caller receives the existing Workflow ID, never its losing
/// candidate. Incompatible config must fail without replacing the record or identity.
/// This immutable mapping plus Temporal's namespace-level admission provides one active
/// Workflow run per session; adapters must not delete/reassign active session records.
/// `change` atomically validates and applies `StoredSession::apply`; no lost updates.
/// Preserve the whole result, including its bounded event journal. A successful
/// adapter read returns transcript and journal from the same revision.
/// No adapter may acknowledge a write before it is durable to its advertised scope.
#[async_trait]
pub trait SessionStorage: Send + Sync {
    /// Indexed read paths for newly created sessions. This does not guarantee
    /// the layout of existing records or that migrations have been run.
    fn capabilities(&self) -> StorageCapabilities {
        StorageCapabilities::default()
    }

    /// Performance guarantees for a specific record. Adapters that can open
    /// older layouts must report those weaker capabilities here.
    async fn capabilities_for(&self, _id: &str) -> StorageResult<StorageCapabilities> {
        Ok(self.capabilities())
    }

    async fn create(&self, session: StoredSession) -> StorageResult<StoredSession>;
    async fn read(&self, id: &str) -> StorageResult<StoredSession>;
    async fn change(&self, id: &str, change: SessionChange) -> StorageResult<StoredSession>;

    /// Apply exactly the same atomic transition without returning the transcript.
    #[doc(hidden)]
    async fn change_summary(
        &self,
        id: &str,
        change: SessionChange,
    ) -> StorageResult<SessionChangeSummary> {
        let stored = self.change(id, change.clone()).await?;
        SessionChangeSummary::from_session(&stored, &change)
    }

    #[doc(hidden)]
    async fn claim_model(
        &self,
        id: &str,
        expected_context: Option<&ContextSettings>,
        claim: SessionChange,
    ) -> StorageResult<String> {
        if self.read(id).await?.context.as_ref() != expected_context {
            return Err(StorageError::Conflict(
                "session context policy mismatch".into(),
            ));
        }
        Ok(self.change_summary(id, claim).await?.model)
    }

    #[doc(hidden)]
    async fn read_latest(&self, id: &str) -> StorageResult<LatestSession> {
        Ok(self.read(id).await?.into())
    }

    #[doc(hidden)]
    async fn read_request(&self, id: &str, request_id: &str) -> StorageResult<RequestTurn> {
        Ok(RequestTurn::from_session(self.read(id).await?, request_id))
    }

    /// Read an exact record (including the acknowledgment of a settled reply).
    /// An adapter must not serve it from a different logical session.
    #[doc(hidden)]
    async fn read_interaction(&self, id: &str, interaction: &InteractionId) -> StorageResult<Option<InteractionRecord>> {
        Ok(self.read(id).await?.interaction_record(interaction).cloned())
    }

    /// Read the authoritative entries needed for the current model projection.
    /// The default gives the full record. An indexed adapter may omit settled
    /// bodies already covered by a durable summary, not uncommitted evidence.
    #[doc(hidden)]
    async fn read_model_transcript(&self, id: &str) -> StorageResult<ModelTranscript> {
        Ok(ModelTranscript {
            session: self.read(id).await?,
            earlier_calls_indexed: false,
        })
    }

    /// Check an indexed projection's omitted prefix for candidate invocation IDs.
    #[doc(hidden)]
    async fn has_prior_tool_call(
        &self,
        _id: &str,
        _turn_id: u64,
        _candidate: &HistoryEntry,
    ) -> StorageResult<bool> {
        Err(StorageError::BackendFailure {
            kind: StorageFailureKind::Permanent,
            message: "storage does not index prior tool calls",
        })
    }

    /// Poll the bounded durable event journal, scoped to the same logical session.
    async fn poll_events(
        &self,
        id: &str,
        workflow_id: &str,
        after: Option<&SessionEventCursor>,
        limit: usize,
    ) -> StorageResult<SessionEvents> {
        self.read(id)
            .await?
            .scoped_events(workflow_id, after, limit)
    }

    /// Page the immutable, settled prefix. Adapters with indexed histories should
    /// override this to avoid reading the full transcript. The default bounds
    /// the returned entries, not the underlying read.
    async fn history_page(
        &self,
        id: &str,
        workflow_id: &str,
        options: SessionHistoryOptions,
    ) -> Result<SessionHistoryPage, SessionHistoryPageError> {
        options.validate()?;
        self.read(id).await?.history_page(workflow_id, options)
    }

    /// Optional metadata listing. Never scan/read full session documents as a fallback.
    async fn list(
        &self,
        _request: SessionListRequest,
    ) -> Result<SessionListPage, SessionListError> {
        Err(SessionListError::Unsupported)
    }
}

#[derive(Default)]
struct MemorySessions {
    records: BTreeMap<String, StoredSession>,
    directory: BTreeMap<(String, String), BTreeMap<String, SessionListEntry>>,
}

impl MemorySessions {
    fn scope(session: &StoredSession) -> (String, String) {
        (
            session.config.namespace.clone(),
            session.config.task_queue.clone(),
        )
    }
}

/// Process-local test adapter. Not suitable for a distributed worker deployment.
#[derive(Clone, Default)]
pub struct MemorySessionStorage(Arc<Mutex<MemorySessions>>);
#[async_trait]
impl SessionStorage for MemorySessionStorage {
    fn capabilities(&self) -> StorageCapabilities {
        StorageCapabilities { session_directory: true, ..Default::default() }
    }

    async fn create(&self, session: StoredSession) -> StorageResult<StoredSession> {
        session.validate_config()?;
        let mut state = self.0.lock().await;
        if let Some(old) = state.records.get(&session.config.id) {
            if !old.same_config(&session) {
                return Err(StorageError::Conflict(
                    "session configuration mismatch".into(),
                ));
            }
            return Ok(old.clone());
        }
        state
            .directory
            .entry(MemorySessions::scope(&session))
            .or_default()
            .insert(session.config.id.clone(), SessionListEntry::from(&session));
        state
            .records
            .insert(session.config.id.clone(), session.clone());
        Ok(session)
    }
    async fn read(&self, id: &str) -> StorageResult<StoredSession> {
        self.0
            .lock()
            .await
            .records
            .get(id)
            .cloned()
            .ok_or(StorageError::NotFound)
    }
    async fn change(&self, id: &str, change: SessionChange) -> StorageResult<StoredSession> {
        let mut state = self.0.lock().await;
        let MemorySessions { records, directory } = &mut *state;
        let session = records.get_mut(id).ok_or(StorageError::NotFound)?;
        session.apply(&change)?;
        *directory
            .get_mut(&MemorySessions::scope(session))
            .and_then(|entries| entries.get_mut(id))
            .expect("directory entry created with session") = SessionListEntry::from(&*session);
        Ok(session.clone())
    }
    async fn list(&self, request: SessionListRequest) -> Result<SessionListPage, SessionListError> {
        use std::ops::Bound;
        let state = self.0.lock().await;
        let scope = (
            request.namespace().to_owned(),
            request.task_queue().to_owned(),
        );
        let rows = state
            .directory
            .get(&scope)
            .map_or_else(Vec::new, |entries| {
                let start = request.after_id().map_or(Bound::Unbounded, Bound::Excluded);
                entries
                    .range::<str, _>((start, Bound::Unbounded))
                    .take(request.fetch_limit())
                    .map(|(_, entry)| entry.clone())
                    .collect()
            });
        request.finish(rows)
    }
}

#[cfg(test)]
mod history_tests;
#[cfg(test)]
mod message_contract_tests;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod canonical_generation_tests {
    use super::*;

    fn session() -> StoredSession {
        let mut session = StoredSession::new(
            SessionConfig {
                workspace: None,
                id: "s".into(),
                model: "label".into(),
                namespace: "n".into(),
                task_queue: "q".into(),
                idle_timeout_ms: 1,
                initial_history: ChatHistory {
                    entries: vec![HistoryEntry::completed(
                        "system",
                        ConversationMessage::system("rules"),
                    )],
                    ..Default::default()
                },
            },
            "workflow".into(),
        );
        session
            .apply(&SessionChange::Claim { run_id: "r".into() })
            .unwrap();
        session
    }
    #[test]
    fn rich_draft_survives_claim_but_is_excluded_from_generation() {
        let mut s = session();
        s.apply(&SessionChange::Begin {
            run_id: "r".into(),
            request_id: "one".into(),
            text: "hello".into(),
        })
        .unwrap();
        let mut draft = HistoryEntry::completed(
            "turn:1:assistant",
            ConversationMessage::Assistant {
                content: vec![
                    ContentBlock::Reasoning {
                        text: "secret".into(),
                    },
                    ContentBlock::Refusal { text: "no".into() },
                ],
            },
        );
        draft.turn_id = Some(1);
        draft.status = MessageStatus::Generating;
        let change = SessionChange::DraftResponse {
            run_id: "r".into(),
            turn_id: 1,
            sequence: 1,
            response: Box::new(draft),
        };
        s.apply(&change).unwrap();
        assert!(s.apply(&change).is_err());
        assert_eq!(
            s.snapshot().messages[1].message,
            ChatMessage::Assistant("no".into())
        );
        s.apply(&SessionChange::Claim {
            run_id: "new".into(),
        })
        .unwrap();
        let history = s.history();
        assert_eq!(history.entries[2].status, MessageStatus::Failed);
        assert!(history.entries[2].failure.is_some());
        assert!(matches!(
            history.entries[2].message.content()[0],
            ContentBlock::Reasoning { .. }
        ));
        assert_eq!(s.generation_history().unwrap().entries.len(), 1);
    }
    #[test]
    fn completed_rich_response_projects_visible_text_but_preserves_context() {
        let mut s = session();
        s.apply(&SessionChange::Begin {
            run_id: "r".into(),
            request_id: "one".into(),
            text: "hello".into(),
        })
        .unwrap();
        let mut response = HistoryEntry::completed(
            "turn:1:assistant",
            ConversationMessage::Assistant {
                content: vec![
                    ContentBlock::Reasoning {
                        text: "hidden".into(),
                    },
                    ContentBlock::Text {
                        text: "answer".into(),
                    },
                ],
            },
        );
        response.turn_id = Some(1);
        s.apply(&SessionChange::FinishResponse {
            run_id: "r".into(),
            turn_id: 1,
            response: Box::new(response.clone()),
        })
        .unwrap();
        assert_eq!(
            s.snapshot().messages[1].message,
            ChatMessage::Assistant("answer".into())
        );
        assert_eq!(s.generation_history().unwrap().entries[2], response);
    }
}

#[cfg(test)]
mod tool_step_tests {
    use super::*;
    fn setup() -> StoredSession {
        let mut s = StoredSession::new(
            SessionConfig {
                workspace: None,
                id: "s".into(),
                model: "m".into(),
                namespace: "n".into(),
                task_queue: "q".into(),
                idle_timeout_ms: 1,
                initial_history: ChatHistory::default(),
            },
            "w".into(),
        );
        s.apply(&SessionChange::Claim { run_id: "r".into() })
            .unwrap();
        s.apply(&SessionChange::Begin {
            run_id: "r".into(),
            request_id: "x".into(),
            text: "hello".into(),
        })
        .unwrap();
        s
    }
    fn step(index: usize, message: ConversationMessage) -> HistoryEntry {
        let mut e = HistoryEntry::completed(format!("turn:1:step:{index}"), message);
        e.turn_id = Some(1);
        e
    }
    fn append(entry: HistoryEntry) -> SessionChange {
        SessionChange::AppendStep {
            run_id: "r".into(),
            turn_id: 1,
            entry: Box::new(entry),
        }
    }
    fn call() -> HistoryEntry {
        step(
            0,
            ConversationMessage::Assistant {
                content: vec![ContentBlock::ToolCall {
                    call: ToolInvocation {
                        id: "c".into(),
                        name: "ping".into(),
                        arguments: serde_json::json!({}),
                    },
                }],
            },
        )
    }
    fn result(name: &str) -> HistoryEntry {
        step(
            1,
            ConversationMessage::Tool {
                call_id: "c".into(),
                name: name.into(),
                content: vec![ContentBlock::text("pong")],
                is_error: false,
            },
        )
    }
    #[test]
    fn terminal_stop_is_owner_fenced_idempotent_and_keeps_raw_tool_evidence() {
        let mut stored = setup();
        let mut invocation = call();
        let ConversationMessage::Assistant { content } = &mut invocation.message else {
            unreachable!();
        };
        content.push(ContentBlock::ToolCall {
            call: ToolInvocation {
                id: "in-flight".into(),
                name: "ping".into(),
                arguments: serde_json::json!({}),
            },
        });
        stored.apply(&append(invocation)).unwrap();
        stored.apply(&append(result("ping"))).unwrap();
        let finish = |owner: &str, reason, call_id: &str| SessionChange::FinishStopped {
            run_id: owner.into(),
            turn_id: 1,
            stop: TurnStop {
                reason,
                uncertain_tool: Some(UncertainTool {
                    call_id: call_id.into(),
                    name: "ping".into(),
                }),
            },
        };
        let before = stored.clone();
        for invalid in [
            finish("stale", TurnStopReason::Cancelled, "in-flight"),
            finish("r", TurnStopReason::Cancelled, "not-scheduled"),
            finish("r", TurnStopReason::Cancelled, "c"),
        ] {
            assert!(stored.apply(&invalid).is_err());
            assert_eq!(stored, before);
        }
        let committed = finish("r", TurnStopReason::Cancelled, "in-flight");
        stored.apply(&committed).unwrap();
        let saved = stored.clone();
        stored.apply(&committed).unwrap();
        assert_eq!(stored, saved);
        assert!(stored
            .apply(&finish("r", TurnStopReason::DeadlineExceeded, "in-flight"))
            .is_err());
        let mut late = result("ping");
        late.id = "turn:1:step:2".into();
        let ConversationMessage::Tool { call_id, .. } = &mut late.message else {
            unreachable!();
        };
        *call_id = "in-flight".into();
        assert!(stored.apply(&append(late)).is_err());
        assert_eq!(stored, saved);
        assert_eq!(stored.turns[0].steps, before.turns[0].steps);
        assert!(stored.generation_history().unwrap().entries.is_empty());
        let round_trip: StoredSession =
            serde_json::from_value(serde_json::to_value(&stored).unwrap()).unwrap();
        assert_eq!(round_trip, saved);
    }
    #[test]
    fn stop_with_receipt_reconciles_an_already_committed_tool_atomically() {
        let mut stored = setup();
        stored.apply(&append(call())).unwrap();
        stored.apply(&append(result("ping"))).unwrap();
        let stop = TurnStop {
            reason: TurnStopReason::Cancelled,
            uncertain_tool: Some(UncertainTool {
                call_id: "c".into(),
                name: "ping".into(),
            }),
        };
        let finish = |run: &str| SessionChange::FinishStoppedWithToolReceipt {
            run_id: run.into(),
            turn_id: 1,
            stop: stop.clone(),
        };
        assert!(stored.apply(&finish("old-owner")).is_err());
        assert!(stored.turns[0].result.is_none());
        stored.apply(&finish("r")).unwrap();
        assert_eq!(stored.turns[0].steps[1], result("ping"));
        assert_eq!(
            stored.turns[0].stop,
            Some(TurnStop {
                uncertain_tool: None,
                ..stop.clone()
            })
        );
        let committed = stored.clone();
        stored.apply(&finish("r")).unwrap();
        assert_eq!(stored, committed);
    }
    #[test]
    fn settled_response_cannot_be_replaced_by_a_stop_and_legacy_records_have_no_stop() {
        let mut stored = setup();
        stored
            .apply(&SessionChange::Finish {
                run_id: "r".into(),
                turn_id: 1,
                result: Ok("already completed".into()),
            })
            .unwrap();
        let before = stored.clone();
        assert!(stored
            .apply(&SessionChange::FinishStopped {
                run_id: "r".into(),
                turn_id: 1,
                stop: TurnStop {
                    reason: TurnStopReason::Cancelled,
                    uncertain_tool: None
                },
            })
            .is_err());
        assert_eq!(stored, before);
        let wire = serde_json::to_value(&stored).unwrap();
        assert!(wire["turns"][0].get("stop").is_none());
        let restored: StoredSession = serde_json::from_value(wire).unwrap();
        assert_eq!(restored.turns[0].stop, None);
    }
    #[test]
    fn model_step_drafts_are_fenced_and_reset_across_tool_rounds() {
        let mut s = setup();
        let begin = |id: &str| SessionChange::BeginDraft {
            run_id: "r".into(),
            turn_id: 1,
            message_id: id.into(),
        };
        let draft = |id: &str, text: &str| {
            let mut response = HistoryEntry::completed(id, ConversationMessage::assistant(text));
            response.turn_id = Some(1);
            response.status = MessageStatus::Generating;
            SessionChange::DraftResponse {
                run_id: "r".into(),
                turn_id: 1,
                sequence: 1,
                response: Box::new(response),
            }
        };
        s.apply(&begin("turn:1:step:0")).unwrap();
        s.apply(&draft("turn:1:step:0", "before")).unwrap();
        s.apply(&begin("turn:1:step:0")).unwrap();
        assert_eq!(s.turns[0].draft, "before");
        s.apply(&append(call())).unwrap();
        assert!(s.turns[0].draft.is_empty());
        assert!(s.turns[0].draft_response.is_none());
        let history = s.history();
        assert_eq!(
            history
                .entries
                .iter()
                .filter(|e| e.id == "turn:1:step:0")
                .count(),
            1
        );
        let before = s.clone();
        assert!(s.apply(&draft("turn:1:step:0", "late")).is_err());
        assert_eq!(s, before);
        assert!(s.apply(&begin("turn:1:step:1")).is_err());
        s.apply(&append(result("ping"))).unwrap();
        s.apply(&begin("turn:1:step:2")).unwrap();
        s.apply(&draft("turn:1:step:2", "after")).unwrap();
        let before = s.clone();
        assert!(s.apply(&draft("turn:1:step:0", "late")).is_err());
        assert_eq!(s, before);
        assert_eq!(s.turns[0].sequence, 1);
        assert_eq!(s.turns[0].draft, "after");
    }
    #[test]
    fn late_begin_retry_never_reopens_committed_or_newer_draft() {
        let mut s = setup();
        let begin = |id: &str| SessionChange::BeginDraft {
            run_id: "r".into(),
            turn_id: 1,
            message_id: id.into(),
        };
        s.apply(&begin("turn:1:step:0")).unwrap();
        s.apply(&append(call())).unwrap();
        let before = s.clone();
        s.apply(&begin("turn:1:step:0")).unwrap();
        assert_eq!(s, before);
        s.apply(&append(result("ping"))).unwrap();
        s.apply(&begin("turn:1:step:2")).unwrap();
        let mut draft =
            HistoryEntry::completed("turn:1:step:2", ConversationMessage::assistant("new"));
        draft.turn_id = Some(1);
        draft.status = MessageStatus::Generating;
        s.apply(&SessionChange::DraftResponse {
            run_id: "r".into(),
            turn_id: 1,
            sequence: 1,
            response: Box::new(draft),
        })
        .unwrap();
        let before = s.clone();
        s.apply(&begin("turn:1:step:0")).unwrap();
        assert_eq!(s, before);
        let mut final_entry =
            HistoryEntry::completed("turn:1:assistant", ConversationMessage::assistant("done"));
        final_entry.turn_id = Some(1);
        s.apply(&SessionChange::FinishResponse {
            run_id: "r".into(),
            turn_id: 1,
            response: Box::new(final_entry),
        })
        .unwrap();
        let before = s.clone();
        s.apply(&begin("turn:1:step:0")).unwrap();
        s.apply(&begin("turn:1:step:2")).unwrap();
        assert_eq!(s, before);
        assert!(s.apply(&begin("turn:1:step:1")).is_err());
        assert!(s.apply(&begin("turn:1:step:4")).is_err());
        // Legacy records without begun IDs infer successful steps from evidence.
        s.turns[0].begun_draft_ids.clear();
        let before = s.clone();
        s.apply(&begin("turn:1:step:0")).unwrap();
        s.apply(&begin("turn:1:step:2")).unwrap();
        assert_eq!(s, before);
    }
    #[test]
    fn history_exposes_pending_calls_then_result_and_new_draft_without_duplicate_ids() {
        let mut s = setup();
        s.apply(&SessionChange::BeginDraft {
            run_id: "r".into(),
            turn_id: 1,
            message_id: "turn:1:step:0".into(),
        })
        .unwrap();
        s.apply(&append(call())).unwrap();
        let history = s.history();
        assert_eq!(history.entries.len(), 2);
        assert_eq!(history.entries[1], call());
        history.validate().unwrap();
        assert!(history.validate_complete().is_err());
        s.apply(&append(result("ping"))).unwrap();
        s.history().validate().unwrap();
        s.apply(&SessionChange::BeginDraft {
            run_id: "r".into(),
            turn_id: 1,
            message_id: "turn:1:step:2".into(),
        })
        .unwrap();
        let mut draft =
            HistoryEntry::completed("turn:1:step:2", ConversationMessage::assistant("after"));
        draft.turn_id = Some(1);
        draft.status = MessageStatus::Generating;
        s.apply(&SessionChange::DraftResponse {
            run_id: "r".into(),
            turn_id: 1,
            sequence: 1,
            response: Box::new(draft.clone()),
        })
        .unwrap();
        let history = s.history();
        history.validate().unwrap();
        assert_eq!(history.entries.last(), Some(&draft));
        let ids: BTreeSet<_> = history.entries.iter().map(|entry| &entry.id).collect();
        assert_eq!(ids.len(), history.entries.len());
    }
    #[test]
    fn partially_resolved_multiple_calls_do_not_add_a_draft() {
        let mut s = setup();
        let mut calls = call();
        if let ConversationMessage::Assistant { content } = &mut calls.message {
            content.push(ContentBlock::ToolCall {
                call: ToolInvocation {
                    id: "other".into(),
                    name: "ping".into(),
                    arguments: serde_json::json!({}),
                },
            });
        }
        s.apply(&append(calls)).unwrap();
        s.apply(&append(result("ping"))).unwrap();
        let history = s.history();
        assert_eq!(history.entries.len(), 3);
        history.validate().unwrap();
        assert!(history.validate_complete().is_err());
        let second_result = step(
            2,
            ConversationMessage::Tool {
                call_id: "other".into(),
                name: "ping".into(),
                content: vec![ContentBlock::text("pong")],
                is_error: false,
            },
        );
        s.apply(&append(second_result)).unwrap();
        let history = s.history();
        assert_eq!(history.entries.len(), 5);
        history.validate().unwrap();
    }
    #[test]
    fn failed_begun_draft_retry_is_idempotent_but_unknown_id_is_rejected() {
        let mut s = setup();
        let begin = SessionChange::BeginDraft {
            run_id: "r".into(),
            turn_id: 1,
            message_id: "turn:1:step:0".into(),
        };
        s.apply(&begin).unwrap();
        s.apply(&SessionChange::Finish {
            run_id: "r".into(),
            turn_id: 1,
            result: Err("failed".into()),
        })
        .unwrap();
        let mut s: StoredSession =
            serde_json::from_str(&serde_json::to_string(&s).unwrap()).unwrap();
        let before = s.clone();
        s.apply(&begin).unwrap();
        assert_eq!(s, before);
        assert!(s
            .apply(&SessionChange::BeginDraft {
                run_id: "r".into(),
                turn_id: 1,
                message_id: "turn:1:step:1".into()
            })
            .is_err());
    }
    #[test]
    fn steps_are_fenced_idempotent_and_require_valid_complete_prefix() {
        let mut s = setup();
        assert!(s.apply(&append(result("ping"))).is_err());
        s.apply(&append(call())).unwrap();
        s.apply(&append(call())).unwrap();
        let mut altered = call();
        altered.message = ConversationMessage::assistant("different");
        assert!(s.apply(&append(altered)).is_err());
        assert!(s.apply(&append(result("wrong"))).is_err());
        let mut final_entry =
            HistoryEntry::completed("turn:1:assistant", ConversationMessage::assistant("done"));
        final_entry.turn_id = Some(1);
        let finish = SessionChange::FinishResponse {
            run_id: "r".into(),
            turn_id: 1,
            response: Box::new(final_entry),
        };
        assert!(s.apply(&finish).is_err());
        s.apply(&append(result("ping"))).unwrap();
        s.apply(&finish).unwrap();
        assert_eq!(s.generation_history().unwrap().entries.len(), 4);
        assert!(s
            .apply(&append(step(2, ConversationMessage::assistant("extra"))))
            .is_err());
        s.apply(&SessionChange::Claim {
            run_id: "new".into(),
        })
        .unwrap();
        assert!(s.apply(&append(call())).is_err());
    }
    #[test]
    fn duplicate_call_in_initial_context_is_refused_atomically() {
        let mut s = setup();
        let mut initial_call = call();
        initial_call.id = "initial-call".into();
        initial_call.turn_id = None;
        let mut initial_result = result("ping");
        initial_result.id = "initial-result".into();
        initial_result.turn_id = None;
        s.config.initial_history.entries = vec![initial_call, initial_result];
        let before = s.clone();
        assert!(s.apply(&append(call())).is_err());
        assert_eq!(s, before);
    }
    #[test]
    fn duplicate_call_in_previous_turn_is_refused_atomically() {
        let mut s = setup();
        s.apply(&append(call())).unwrap();
        s.apply(&append(result("ping"))).unwrap();
        let mut final_entry =
            HistoryEntry::completed("turn:1:assistant", ConversationMessage::assistant("done"));
        final_entry.turn_id = Some(1);
        let finish = SessionChange::FinishResponse {
            run_id: "r".into(),
            turn_id: 1,
            response: Box::new(final_entry),
        };
        s.apply(&finish).unwrap();
        s.apply(&finish).unwrap();
        s.apply(&SessionChange::Begin {
            run_id: "r".into(),
            request_id: "two".into(),
            text: "again".into(),
        })
        .unwrap();
        let mut duplicate = call();
        duplicate.id = "turn:2:step:0".into();
        duplicate.turn_id = Some(2);
        let before = s.clone();
        assert!(s
            .apply(&SessionChange::AppendStep {
                run_id: "r".into(),
                turn_id: 2,
                entry: Box::new(duplicate)
            })
            .is_err());
        assert_eq!(s, before);
    }
    #[test]
    fn failed_steps_remain_visible_but_do_not_enter_generation() {
        let mut s = setup();
        s.apply(&append(call())).unwrap();
        s.apply(&SessionChange::Finish {
            run_id: "r".into(),
            turn_id: 1,
            result: Err("failed".into()),
        })
        .unwrap();
        let history = s.history();
        assert_eq!(history.entries.len(), 2);
        assert_eq!(history.entries[1], call());
        history.validate().unwrap();
        assert!(history.validate_complete().is_err());
        assert!(s.generation_history().unwrap().entries.is_empty());
        s.apply(&SessionChange::Begin {
            run_id: "r".into(),
            request_id: "next".into(),
            text: "next".into(),
        })
        .unwrap();
        // The raw UI transcript preserves the uncertain call and later turn,
        // without claiming an outcome. Such a transcript is not model-ready.
        assert_eq!(s.history().entries[1], call());
        assert!(s.history().validate().is_err());
        assert!(s.generation_history().unwrap().entries.is_empty());
    }
}
