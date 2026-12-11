//! Storage-owned interactions and their safe UI projection. Open and resolution
//! events are written by the same transition that changes the private record.
use super::*;
use rusty_bot_durable_tool::{
    bounded_json, MAX_INTERACTION_BODY_BYTES, MAX_INTERACTION_CHECKPOINT_BYTES,
    MAX_PREPARED_ARGUMENT_BYTES,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{fmt, str::FromStr};

pub use rusty_bot_durable_tool::InteractionRequest;

pub const MAX_INTERACTION_WAITS: u8 = 4;
pub const MAX_INTERACTIONS_PER_TURN: usize = 32;
pub const MAX_STAGED_INTERACTION_REPLIES: usize = 8;
const ID_PREFIX: &str = "rb-interaction-v1:";

/// Opaque, versioned address in one logical session. This is not authorization.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct InteractionId(String);

impl InteractionId {
    #[doc(hidden)]
    pub fn for_slot(workflow_id: &str, turn: u64, plan: usize, ordinal: usize, round: u8) -> Self {
        let scope = Sha256::digest(workflow_id.as_bytes());
        Self(format!(
            "{ID_PREFIX}{scope:x}:{turn}:{plan}:{ordinal}:{round}"
        ))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn turn_id(&self) -> u64 {
        self.position().0
    }

    #[doc(hidden)]
    pub fn matches_workflow(&self, workflow_id: &str) -> bool {
        self.0
            .strip_prefix(ID_PREFIX)
            .and_then(|s| s.split(':').next())
            .is_some_and(|scope| scope == format!("{:x}", Sha256::digest(workflow_id.as_bytes())))
    }

    fn position(&self) -> (u64, usize, usize, u8) {
        parse(&self.0).expect("validated interaction ID")
    }
}

fn parse(s: &str) -> Option<(u64, usize, usize, u8)> {
    fn number<T: FromStr>(s: &str) -> Option<T> {
        if s.is_empty()
            || s.len() > 20
            || (s.len() > 1 && s.starts_with('0'))
            || !s.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        s.parse().ok()
    }
    let mut fields = s.strip_prefix(ID_PREFIX)?.split(':');
    let scope = fields.next()?;
    if scope.len() != 64
        || !scope
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let turn = number(fields.next()?)?;
    let plan = number(fields.next()?)?;
    let ordinal = number(fields.next()?)?;
    let round = number(fields.next()?)?;
    if turn == 0 || !(1..=MAX_INTERACTION_WAITS).contains(&round) || fields.next().is_some() {
        return None;
    }
    Some((turn, plan, ordinal, round))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid interaction ID")]
pub struct InvalidInteractionId;

impl FromStr for InteractionId {
    type Err = InvalidInteractionId;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse(s).ok_or(InvalidInteractionId)?;
        Ok(Self(s.into()))
    }
}
impl TryFrom<String> for InteractionId {
    type Error = InvalidInteractionId;
    fn try_from(s: String) -> Result<Self, Self::Error> {
        parse(&s).ok_or(InvalidInteractionId)?;
        Ok(Self(s))
    }
}
impl From<InteractionId> for String {
    fn from(id: InteractionId) -> Self {
        id.0
    }
}
impl fmt::Display for InteractionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InteractionOutcome {
    Answered,
    Expired,
    TurnEnded,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum InteractionView {
    Pending {
        deadline_ms: u64,
        request: InteractionRequest,
    },
    Resolved {
        outcome: InteractionOutcome,
    },
}

/// A reply acknowledgment never authorizes an action or confirms execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum InteractionReplyResult {
    Accepted,
    Closed { outcome: InteractionOutcome },
    NotFound,
    InvalidReply,
    Conflict,
    StagingFull,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InteractionStageError {
    #[error("interaction already resolved")]
    Closed,
    #[error("response ID reused with a different reply")]
    Conflict,
    #[error("interaction reply staging is full")]
    Full,
}

/// A bounded reference to a response ID, not the reply body or caller identity.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResponseKey([u8; 32]);

impl fmt::Display for ResponseKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

#[doc(hidden)]
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedInteractionReply {
    stamp: ReplyStamp,
    body: Value,
}

impl fmt::Debug for StagedInteractionReply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StagedInteractionReply")
            .finish_non_exhaustive()
    }
}

impl StagedInteractionReply {
    pub fn new(response_id: &str, mut body: Value) -> Option<Self> {
        if response_id.is_empty()
            || response_id.len() > 96
            || !response_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            || !bounded_json(&body, MAX_INTERACTION_BODY_BYTES)
        {
            return None;
        }
        body.sort_all_objects();
        let stamp = ReplyStamp {
            key: ResponseKey(Sha256::digest(response_id.as_bytes()).into()),
            body_hash: Sha256::digest(serde_json::to_vec(&body).ok()?).into(),
        };
        Some(Self { stamp, body })
    }

    pub fn key(&self) -> ResponseKey {
        self.stamp.key
    }
    pub fn body(&self) -> &Value {
        &self.body
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ReplyStamp {
    key: ResponseKey,
    body_hash: [u8; 32],
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct PreparationData {
    arguments: Value,
    checkpoint: Value,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
enum InteractionState {
    Pending {
        deadline_ms: u64,
        request: InteractionRequest,
        preparation: PreparationData,
        replies: Vec<StagedInteractionReply>,
    },
    Answered {
        stamp: ReplyStamp,
        /// Cleared on the next wait, admission, observation, or terminal turn.
        continuation: Option<(PreparationData, Value)>,
    },
    Closed(InteractionOutcome),
}

#[doc(hidden)]
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct InteractionRecord(InteractionState);

impl fmt::Debug for InteractionRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InteractionRecord")
            .field("view", &self.view())
            .finish_non_exhaustive()
    }
}

impl InteractionRecord {
    pub fn view(&self) -> InteractionView {
        match &self.0 {
            InteractionState::Pending {
                deadline_ms,
                request,
                ..
            } => InteractionView::Pending {
                deadline_ms: *deadline_ms,
                request: request.clone(),
            },
            InteractionState::Answered { .. } => InteractionView::Resolved {
                outcome: InteractionOutcome::Answered,
            },
            InteractionState::Closed(outcome) => InteractionView::Resolved { outcome: *outcome },
        }
    }

    pub fn reply_result(&self, reply: &StagedInteractionReply) -> Option<InteractionReplyResult> {
        match &self.0 {
            InteractionState::Pending { .. } => None,
            InteractionState::Answered { stamp, .. } if stamp.key == reply.key() => {
                Some(if *stamp == reply.stamp {
                    InteractionReplyResult::Accepted
                } else {
                    InteractionReplyResult::Conflict
                })
            }
            InteractionState::Answered { .. } => Some(InteractionReplyResult::Closed {
                outcome: InteractionOutcome::Answered,
            }),
            InteractionState::Closed(outcome) => {
                Some(InteractionReplyResult::Closed { outcome: *outcome })
            }
        }
    }

    pub fn continuation(&self) -> Option<(&Value, &Value, &Value)> {
        let InteractionState::Answered {
            continuation: Some((prep, reply)),
            ..
        } = &self.0
        else {
            return None;
        };
        Some((&prep.arguments, &prep.checkpoint, reply))
    }

    pub fn staged_body(&self, key: ResponseKey) -> Option<&Value> {
        let InteractionState::Pending { replies, .. } = &self.0 else {
            return None;
        };
        replies
            .iter()
            .find(|r| r.key() == key)
            .map(StagedInteractionReply::body)
    }

    pub fn answered_by(&self, key: ResponseKey) -> bool {
        matches!(&self.0, InteractionState::Answered { stamp, .. } if stamp.key == key)
    }

    fn is_pending(&self) -> bool {
        matches!(self.0, InteractionState::Pending { .. })
    }
}

/// One pending request per turn; interactive calls are scheduling barriers.
#[doc(hidden)]
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnInteractions {
    records: BTreeMap<InteractionId, InteractionRecord>,
    prepared_arguments: BTreeMap<usize, Value>,
}

impl fmt::Debug for TurnInteractions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TurnInteractions")
            .field("records", &self.records.len())
            .finish_non_exhaustive()
    }
}

impl TurnInteractions {
    pub fn can_open_more(&self) -> bool {
        self.records.len() < MAX_INTERACTIONS_PER_TURN
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.records.is_empty() && self.prepared_arguments.is_empty()
    }

    pub fn get(&self, id: &InteractionId) -> Option<&InteractionRecord> {
        self.records.get(id)
    }

    pub fn prepared_arguments(&self, slot: usize) -> Option<&Value> {
        self.prepared_arguments.get(&slot)
    }

    pub(super) fn pending_id(&self) -> Option<&InteractionId> {
        self.records
            .iter()
            .find(|(_, r)| r.is_pending())
            .map(|(id, _)| id)
    }

    pub(super) fn pending_at(&self, plan: usize, ordinal: usize) -> bool {
        self.pending_id().is_some_and(|id| {
            let (_, p, o, _) = id.position();
            (p, o) == (plan, ordinal)
        })
    }

    pub(super) fn clear_preparation(&mut self, plan: usize, ordinal: usize) {
        for (id, record) in &mut self.records {
            let (_, p, o, _) = id.position();
            if (p, o) == (plan, ordinal) {
                if let InteractionState::Answered { continuation, .. } = &mut record.0 {
                    *continuation = None;
                }
            }
        }
    }

    pub(super) fn allow_prepared(
        &mut self,
        plan: usize,
        ordinal: usize,
        slot: usize,
        args: &Value,
    ) -> StorageResult<()> {
        if !bounded_json(args, MAX_PREPARED_ARGUMENT_BYTES)
            || self
                .prepared_arguments
                .get(&slot)
                .is_some_and(|old| old != args)
        {
            return Err(conflict());
        }
        self.clear_preparation(plan, ordinal);
        self.prepared_arguments.insert(slot, args.clone());
        Ok(())
    }

    pub(super) fn receipt_committed(&mut self, plan: usize, ordinal: usize, slot: usize) {
        self.clear_preparation(plan, ordinal);
        self.prepared_arguments.remove(&slot);
    }

    pub(super) fn finish(&mut self, journal: &mut crate::progress::EventJournal) {
        for (id, record) in &mut self.records {
            match &mut record.0 {
                InteractionState::Pending { .. } => {
                    record.0 = InteractionState::Closed(InteractionOutcome::TurnEnded);
                    journal.push(resolved(id, InteractionOutcome::TurnEnded));
                }
                InteractionState::Answered { continuation, .. } => *continuation = None,
                _ => {}
            }
        }
        self.prepared_arguments.clear();
    }
}

#[doc(hidden)]
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum InteractionResolution {
    Answer(ResponseKey),
    Expire,
}

#[doc(hidden)]
#[derive(Clone, Serialize, Deserialize)]
pub enum InteractionChange {
    Open {
        id: InteractionId,
        started_ms: u64,
        request: InteractionRequest,
        arguments: Value,
        checkpoint: Value,
    },
    Stage {
        id: InteractionId,
        reply: StagedInteractionReply,
    },
    Resolve {
        id: InteractionId,
        now_ms: u64,
        resolution: InteractionResolution,
    },
}

impl InteractionChange {
    fn id(&self) -> &InteractionId {
        match self {
            Self::Open { id, .. } | Self::Stage { id, .. } | Self::Resolve { id, .. } => id,
        }
    }
}
impl fmt::Debug for InteractionChange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InteractionChange")
            .field("id", self.id())
            .finish_non_exhaustive()
    }
}

fn conflict() -> StorageError {
    StorageError::Conflict("stale or conflicting interaction transition".into())
}
fn resolved(id: &InteractionId, outcome: InteractionOutcome) -> SessionEventKind {
    SessionEventKind::InteractionResolved {
        interaction_id: id.clone(),
        turn_id: id.turn_id(),
        outcome,
    }
}

pub(super) fn apply(
    t: &mut StoredTurn,
    workflow_id: &str,
    change: &InteractionChange,
) -> StorageResult<Option<SessionEventKind>> {
    let id = change.id();
    let (turn, plan, ordinal, round) = id.position();
    if turn != t.id || !id.matches_workflow(workflow_id) {
        return Err(StorageError::NotFound);
    }
    let interactions = &mut t.durable.interactions;
    match change {
        InteractionChange::Open {
            started_ms,
            request,
            arguments,
            checkpoint,
            ..
        } => {
            let slot = plan
                .checked_add(1)
                .and_then(|p| p.checked_add(ordinal))
                .ok_or_else(conflict)?;
            let latest_plan = t
                .steps
                .iter()
                .rposition(|e| matches!(e.message, ConversationMessage::Assistant { .. }));
            if latest_plan != Some(plan)
                || t.steps
                    .get(plan)
                    .and_then(|e| e.message.tool_calls().nth(ordinal))
                    .is_none()
                || t.steps.get(slot).is_some()
                || t.durable.receipts.contains_key(&slot)
                || t.durable.allowed.contains(&slot)
                || t.durable.running.contains(&slot)
                || request.validate().is_err()
                || !bounded_json(arguments, MAX_PREPARED_ARGUMENT_BYTES)
                || !bounded_json(checkpoint, MAX_INTERACTION_CHECKPOINT_BYTES)
            {
                return Err(conflict());
            }
            let deadline_ms = started_ms
                .checked_add(request.timeout_ms())
                .ok_or_else(conflict)?;
            if let Some(old) = interactions.get(id) {
                return match &old.0 {
                    InteractionState::Pending {
                        deadline_ms: old,
                        request: req,
                        preparation,
                        ..
                    } if *old == deadline_ms
                        && req == request
                        && preparation.arguments == *arguments
                        && preparation.checkpoint == *checkpoint =>
                    {
                        Ok(None)
                    }
                    _ => Err(conflict()),
                };
            }
            if !interactions.can_open_more() || interactions.pending_id().is_some() {
                return Err(conflict());
            }
            if round > 1 {
                let prev = InteractionId::for_slot(workflow_id, turn, plan, ordinal, round - 1);
                if interactions
                    .get(&prev)
                    .and_then(InteractionRecord::continuation)
                    .is_none_or(|(old, _, _)| old != arguments)
                {
                    return Err(conflict());
                }
                interactions.clear_preparation(plan, ordinal);
            }
            interactions.records.insert(
                id.clone(),
                InteractionRecord(InteractionState::Pending {
                    deadline_ms,
                    request: request.clone(),
                    preparation: PreparationData {
                        arguments: arguments.clone(),
                        checkpoint: checkpoint.clone(),
                    },
                    replies: vec![],
                }),
            );
            Ok(Some(SessionEventKind::InteractionOpened {
                interaction_id: id.clone(),
                turn_id: turn,
            }))
        }
        InteractionChange::Stage { reply, .. } => {
            if !bounded_json(reply.body(), MAX_INTERACTION_BODY_BYTES) {
                return Err(conflict());
            }
            let record = interactions
                .records
                .get_mut(id)
                .ok_or(StorageError::NotFound)?;
            let InteractionState::Pending { replies, .. } = &mut record.0 else {
                return Err(InteractionStageError::Closed.into());
            };
            if let Some(old) = replies.iter().find(|old| old.key() == reply.key()) {
                return if old.stamp == reply.stamp {
                    Ok(None)
                } else {
                    Err(InteractionStageError::Conflict.into())
                };
            }
            if replies.len() >= MAX_STAGED_INTERACTION_REPLIES {
                return Err(InteractionStageError::Full.into());
            }
            replies.push(reply.clone());
            Ok(None)
        }
        InteractionChange::Resolve {
            now_ms, resolution, ..
        } => {
            let record = interactions
                .records
                .get_mut(id)
                .ok_or(StorageError::NotFound)?;
            let InteractionState::Pending {
                deadline_ms,
                preparation,
                replies,
                ..
            } = &record.0
            else {
                return match resolution {
                    InteractionResolution::Answer(key) if record.answered_by(*key) => Ok(None),
                    InteractionResolution::Expire
                        if matches!(
                            record.0,
                            InteractionState::Closed(InteractionOutcome::Expired)
                        ) =>
                    {
                        Ok(None)
                    }
                    _ => Err(conflict()),
                };
            };
            let (state, outcome) = match resolution {
                InteractionResolution::Answer(key) if now_ms < deadline_ms => {
                    let reply = replies
                        .iter()
                        .find(|r| r.key() == *key)
                        .ok_or(StorageError::NotFound)?;
                    (
                        InteractionState::Answered {
                            stamp: reply.stamp,
                            continuation: Some((preparation.clone(), reply.body.clone())),
                        },
                        InteractionOutcome::Answered,
                    )
                }
                InteractionResolution::Expire if now_ms >= deadline_ms => (
                    InteractionState::Closed(InteractionOutcome::Expired),
                    InteractionOutcome::Expired,
                ),
                _ => return Err(conflict()),
            };
            record.0 = state;
            Ok(Some(resolved(id, outcome)))
        }
    }
}

impl StoredSession {
    #[doc(hidden)]
    pub fn interaction_record(&self, id: &InteractionId) -> Option<&InteractionRecord> {
        if !id.matches_workflow(&self.workflow_id) {
            return None;
        }
        let turn = self
            .turns
            .binary_search_by_key(&id.turn_id(), |turn| turn.id)
            .ok()?;
        self.turns[turn].durable.interactions.get(id)
    }

    pub fn pending_interactions(&self) -> Vec<InteractionId> {
        self.turns
            .last()
            .filter(|t| t.result.is_none())
            .and_then(|t| t.durable.interactions.pending_id())
            .cloned()
            .into_iter()
            .collect()
    }
}
