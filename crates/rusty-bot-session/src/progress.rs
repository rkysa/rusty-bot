//! Bounded, durable display events, committed with the transcript rather than
//! reconstructed from Workflow history or live Signals.
use super::{
    visible_text_parts, ChatHistory, ConversationMessage, HistoryEntry, InteractionId, InteractionOutcome, SessionSnapshot,
    StorageError, StorageResult, StoredSession, StoredTurn, TurnStopReason,
};
use serde::{Deserialize, Serialize};
use std::{collections::VecDeque, str::FromStr};

pub const SESSION_EVENT_RETENTION: usize = 256;
pub const MAX_SESSION_EVENT_PAGE_SIZE: usize = 64;
pub const MAX_SESSION_EVENT_PREVIEW_BYTES: usize = 2 * 1024;
const MAX_REFERENCE_BYTES: usize = 256;
const CURSOR_PREFIX: &str = "rb-events-v1:";

/// Opaque position within one logical session. Store this as a string, not as
/// a Temporal event ID or a numerical offset. A cursor does not grant access.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SessionEventCursor(String);

impl SessionEventCursor {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn new(workflow_id: &str, sequence: u64) -> Self {
        Self(format!("{CURSOR_PREFIX}{workflow_id}:{sequence}"))
    }
}

impl FromStr for SessionEventCursor {
    type Err = StorageError;

    fn from_str(value: &str) -> StorageResult<Self> {
        parse_cursor(value)?;
        Ok(Self(value.to_owned()))
    }
}

fn parse_cursor(value: &str) -> StorageResult<(&str, u64)> {
    let parsed = value
        .strip_prefix(CURSOR_PREFIX)
        .and_then(|token| token.rsplit_once(':'))
        .and_then(|(scope, seq)| {
            if scope.is_empty()
                || seq.len() > 20
                || (seq.len() > 1 && seq.starts_with('0'))
                || !seq.bytes().all(|b| b.is_ascii_digit())
            {
                return None;
            }
            Some((scope, seq.parse().ok()?))
        });
    parsed.ok_or_else(|| StorageError::Conflict("invalid session event cursor".into()))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSnapshotWithCursor {
    pub snapshot: SessionSnapshot,
    pub cursor: SessionEventCursor,
    /// Reconnect baseline, even if the start event has aged out of the journal.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub running_tools: Vec<RunningTool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_interactions: Vec<InteractionId>,
    /// Last turn's durable v3 failure, even if its terminal event has expired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<rusty_bot_messages::ModelError>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunningTool {
    pub turn_id: u64,
    pub ordinal: usize,
    pub tool: EventToolReference,
    pub preview: Option<EventPreview>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionHistoryWithCursor {
    pub history: ChatHistory,
    pub cursor: SessionEventCursor,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_interactions: Vec<InteractionId>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
pub enum SessionEvents {
    Page(SessionEventPage),
    /// Replace local state with `snapshot_with_cursor()` before polling again.
    ResyncRequired {
        reason: SessionResyncReason,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionResyncReason {
    CursorExpired,
    CursorAhead,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionEventPage {
    pub events: Vec<SessionEvent>,
    /// Position after the last event returned, not the latest event in storage.
    pub next_cursor: SessionEventCursor,
    /// More events existed at the time of this read. A later poll can see new ones.
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionEvent {
    pub cursor: SessionEventCursor,
    #[serde(flatten)]
    pub kind: SessionEventKind,
}

/// Display-only UTF-8 prefix. `history()` remains authoritative for full content.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventPreview {
    pub text: String,
    pub truncated: bool,
}

impl EventPreview {
    pub fn text(text: &str) -> Self {
        Self::from_parts(std::iter::once(text))
    }

    fn message(message: &ConversationMessage) -> Self {
        Self::from_parts(visible_text_parts(message))
    }

    fn from_parts<'a>(parts: impl Iterator<Item = &'a str>) -> Self {
        let mut text = String::new();
        for part in parts {
            let room = MAX_SESSION_EVENT_PREVIEW_BYTES - text.len();
            if part.len() > room {
                let mut end = room;
                while !part.is_char_boundary(end) {
                    end -= 1;
                }
                text.push_str(&part[..end]);
                return Self {
                    text,
                    truncated: true,
                };
            }
            text.push_str(part);
        }
        Self {
            text,
            truncated: false,
        }
    }
}

/// Exact identifiers when they fit the bound, otherwise `None` (not a truncated ID).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventToolReference {
    pub call_id: Option<String>,
    pub name: Option<String>,
}

impl EventToolReference {
    pub(crate) fn new(call_id: &str, name: &str) -> Self {
        Self {
            call_id: bounded_reference(call_id),
            name: bounded_reference(name),
        }
    }
}

pub(super) fn bounded_reference(value: &str) -> Option<String> {
    (value.len() <= MAX_REFERENCE_BYTES).then(|| value.to_string())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SessionEventOutcome {
    Completed,
    /// Opt-in reliability protocol; legacy failures retain their original wire shape.
    ModelFailed {
        error: rusty_bot_messages::ModelError,
    },
    Failed {
        error: EventPreview,
    },
    Stopped {
        reason: TurnStopReason,
        uncertain_tool: Option<EventToolReference>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SessionEventKind {
    ExecutionOpened,
    ExecutionClosed,
    TurnStarted {
        turn_id: u64,
        request_id: Option<String>,
        input: EventPreview,
    },
    /// Clear the transient assistant preview. Recovery may reuse the message ID.
    ModelStepStarted {
        turn_id: u64,
        message_id: String,
        recovery: bool,
    },
    /// An opt-in middleware stack committed its decision. Reports contain only a
    /// registered component ID and a fixed diagnostic code, never hook output.
    ModelPolicyCommitted {
        turn_id: u64,
        message_id: String,
        reports: Vec<String>,
    },
    /// A candidate is evidence, not a final response. Never publish its body here.
    CandidateContinued {
        turn_id: u64,
        message_id: String,
        repair: bool,
    },
    /// Published only after a validated checkpoint and its cut are durable.
    CompactionCommitted {
        turn_id: u64,
        cut: crate::ContextCut,
    },
    /// Replace the preceding preview, not append to it. Legacy drafts lack an ID.
    AssistantPreview {
        turn_id: u64,
        message_id: Option<String>,
        preview: EventPreview,
    },
    /// Commit pre-tool assistant text and clear its transient preview.
    AssistantStepCommitted {
        turn_id: u64,
        entry_id: String,
        preview: EventPreview,
    },
    ToolStarted {
        turn_id: u64,
        tool: EventToolReference,
    },
    ToolProgress {
        turn_id: u64,
        tool: EventToolReference,
        preview: EventPreview,
    },
    ToolFinished {
        turn_id: u64,
        entry_id: String,
        tool: EventToolReference,
        is_error: bool,
        preview: EventPreview,
    },
    /// Fetch the display request by ID. The event contains no private body.
    InteractionOpened {
        turn_id: u64,
        interaction_id: InteractionId,
    },
    InteractionResolved {
        turn_id: u64,
        interaction_id: InteractionId,
        outcome: InteractionOutcome,
    },
    TurnFinished {
        turn_id: u64,
        outcome: SessionEventOutcome,
        preview: EventPreview,
    },
}

impl SessionEventKind {
    pub(super) fn committed_step(turn_id: u64, entry: &HistoryEntry) -> Self {
        let preview = EventPreview::message(&entry.message);
        match &entry.message {
            ConversationMessage::Tool {
                call_id,
                name,
                is_error,
                ..
            } => Self::ToolFinished {
                turn_id,
                entry_id: entry.id.clone(),
                tool: EventToolReference::new(call_id, name),
                is_error: *is_error,
                preview,
            },
            _ => Self::AssistantStepCommitted {
                turn_id,
                entry_id: entry.id.clone(),
                preview,
            },
        }
    }

    pub(super) fn finished(turn: &StoredTurn) -> Self {
        let (outcome, text) = match (&turn.result, &turn.stop) {
            (Some(Ok(text)), _) => (SessionEventOutcome::Completed, text.as_str()),
            (_, Some(stop)) => (
                SessionEventOutcome::Stopped {
                    reason: stop.reason,
                    uncertain_tool: stop
                        .uncertain_tool
                        .as_ref()
                        .map(|tool| EventToolReference::new(&tool.call_id, &tool.name)),
                },
                turn.draft.as_str(),
            ),
            (Some(Err(error)), None) => (
                match turn
                    .durable
                    .reliability
                    .as_ref()
                    .and_then(|r| r.failure.clone())
                {
                    Some(error) => SessionEventOutcome::ModelFailed { error },
                    None => SessionEventOutcome::Failed {
                        error: EventPreview::text(error),
                    },
                },
                turn.draft.as_str(),
            ),
            (None, None) => unreachable!("only settled turns produce terminal events"),
        };
        Self::TurnFinished {
            turn_id: turn.id,
            outcome,
            preview: EventPreview::text(text),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct StoredEvent {
    sequence: u64,
    kind: SessionEventKind,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct EventJournal(VecDeque<StoredEvent>);

impl EventJournal {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn latest(&self) -> u64 {
        self.0.back().map_or(0, |event| event.sequence)
    }

    /// Check before mutating session state so exhaustion cannot half-commit a change.
    pub(super) fn reserve_sequences(&self, count: usize) -> StorageResult<()> {
        if self.latest().checked_add(count as u64).is_none() {
            return Err(StorageError::Conflict(
                "session event sequence exhausted".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn push(&mut self, kind: SessionEventKind) {
        let sequence = self.latest() + 1;
        if self.0.len() == SESSION_EVENT_RETENTION {
            self.0.pop_front();
        }
        self.0.push_back(StoredEvent { sequence, kind });
    }
}

impl StoredSession {
    /// Text snapshot and high-water cursor from the *same* storage revision.
    pub fn snapshot_with_cursor(&self) -> SessionSnapshotWithCursor {
        SessionSnapshotWithCursor {
            snapshot: self.snapshot(),
            pending_interactions: self.pending_interactions(),
            failure: self
                .turns
                .last()
                .and_then(|t| t.durable.reliability.as_ref()?.failure.clone()),
            cursor: SessionEventCursor::new(&self.workflow_id, self.event_journal.latest()),
            running_tools: self
                .turns
                .last()
                .filter(|t| t.result.is_none())
                .map_or_else(Vec::new, |turn| {
                    let Some(plan) = turn
                        .steps
                        .iter()
                        .rposition(|e| matches!(e.message, ConversationMessage::Assistant { .. }))
                    else {
                        return vec![];
                    };
                    turn.durable
                        .running
                        .iter()
                        .filter_map(|slot| {
                            let ordinal = slot.checked_sub(plan + 1)?;
                            let c = turn.planned_call(plan, ordinal)?;
                            Some(RunningTool {
                                turn_id: turn.id,
                                ordinal,
                                tool: EventToolReference::new(&c.id, &c.name),
                                preview: turn.durable.previews.get(slot).cloned(),
                            })
                        })
                        .collect()
                }),
        }
    }

    /// Canonical transcript and high-water cursor from the same storage revision.
    pub fn history_with_cursor(&self) -> SessionHistoryWithCursor {
        SessionHistoryWithCursor {
            history: self.history(),
            pending_interactions: self.pending_interactions(),
            cursor: SessionEventCursor::new(&self.workflow_id, self.event_journal.latest()),
        }
    }

    #[doc(hidden)]
    pub fn scoped_events(
        &self,
        workflow_id: &str,
        after: Option<&SessionEventCursor>,
        limit: usize,
    ) -> StorageResult<SessionEvents> {
        if self.workflow_id != workflow_id {
            return Err(StorageError::Conflict(
                "stored logical session identity changed".into(),
            ));
        }
        self.events(after, limit)
    }

    /// Read at most `limit` events strictly after `after`. `None` starts before
    /// the first recorded event, and requires resync if that prefix was pruned.
    /// Malformed or unrelated cursors are errors; an expired/ahead cursor needs
    /// a fresh snapshot. Older transcripts are not backfilled.
    pub fn events(
        &self,
        after: Option<&SessionEventCursor>,
        limit: usize,
    ) -> StorageResult<SessionEvents> {
        if !(1..=MAX_SESSION_EVENT_PAGE_SIZE).contains(&limit) {
            return Err(StorageError::Conflict(
                "invalid session event page limit".into(),
            ));
        }
        let after = if let Some(cursor) = after {
            let (scope, sequence) = parse_cursor(cursor.as_str())?;
            if scope != self.workflow_id {
                return Err(StorageError::Conflict(
                    "cursor belongs to a different session".into(),
                ));
            }
            sequence
        } else {
            0
        };
        let latest = self.event_journal.latest();
        let oldest = self
            .event_journal
            .0
            .front()
            .map_or(1, |event| event.sequence);
        if after < oldest.saturating_sub(1) {
            return Ok(SessionEvents::ResyncRequired {
                reason: SessionResyncReason::CursorExpired,
            });
        }
        if after > latest {
            return Ok(SessionEvents::ResyncRequired {
                reason: SessionResyncReason::CursorAhead,
            });
        }
        let mut last = after;
        let events = self
            .event_journal
            .0
            .iter()
            .filter(|event| event.sequence > after)
            .take(limit)
            .map(|event| {
                last = event.sequence;
                SessionEvent {
                    cursor: SessionEventCursor::new(&self.workflow_id, last),
                    kind: event.kind.clone(),
                }
            })
            .collect();
        Ok(SessionEvents::Page(SessionEventPage {
            events,
            next_cursor: SessionEventCursor::new(&self.workflow_id, last),
            has_more: last < latest,
        }))
    }

    /// Project onto the legacy session document passed through Workflow Activities.
    /// Do not persist this projection: the durable adapter must keep the journal.
    #[doc(hidden)]
    pub fn without_event_journal(mut self) -> Self {
        self.event_journal = EventJournal::default();
        self
    }
}
