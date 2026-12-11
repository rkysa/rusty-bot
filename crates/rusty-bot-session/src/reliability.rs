//! Atomic decisions for opt-in reliability sessions. No hook code is run by storage.
use super::*;
use rusty_bot_messages::ModelError;
use serde_json::Value;

pub type WorkingSet = BTreeMap<String, Value>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepPolicy {
    /// Full allowlist for this dispatch, applied again during execution.
    pub tools: BTreeSet<String>,
    pub context: String,
    pub state: WorkingSet,
    /// Advisory stages which retained their previous safe value. No callback error text.
    pub reports: Vec<String>,
    /// Signature and consecutive occurrence count of the last completed tool batch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<(String, u32)>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RevisionRequest {
    pub candidate: HistoryEntry,
    pub feedback: String,
    pub repair: bool,
    pub plan: usize,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReliabilityTurn {
    pub requests: BTreeMap<String, StepPolicy>,
    pub reservations: BTreeMap<String, u32>,
    #[serde(default)]
    pub token_reservations: BTreeMap<String, u64>,
    #[serde(default)]
    pub output_caps: BTreeMap<String, Option<u32>>,
    pub revisions: Vec<RevisionRequest>,
    pub effective_arguments: BTreeMap<usize, Value>,
    /// Digests of tool-defined operation identities, including reservations in the current batch.
    #[serde(default)]
    pub operation_keys: BTreeMap<String, usize>,
    pub state: WorkingSet,
    pub failure: Option<ModelError>,
}
impl ReliabilityTurn {
    pub fn reserved_tokens(&self) -> u64 {
        self.token_reservations
            .values()
            .copied()
            .fold(0, u64::saturating_add)
    }
    pub fn reserved(&self) -> u64 {
        self.reservations.values().copied().map(u64::from).sum()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ReliabilityChange {
    Request {
        message: String,
        policy: StepPolicy,
    },
    Provider {
        message: String,
        target: String,
        cap: Option<u32>,
    },
    /// Insert-only. A lost generation acknowledgment never buys another dispatch.
    Reserve {
        message: String,
        attempt: String,
        units: u32,
        limit: u32,
        tokens: u64,
        token_limit: u64,
    },
    Continue {
        message: String,
        request: Box<RevisionRequest>,
        max: u32,
    },
    AdmitTool {
        plan: usize,
        ordinal: usize,
        arguments: Option<Value>,
        #[serde(default)]
        key: Option<String>,
    },
    Fail {
        error: ModelError,
    },
}
impl StoredTurn {
    pub(crate) fn may_have_affected_workspace(&self) -> bool {
        self.durable.reliability.is_some()
            && (!self.durable.running.is_empty()
                || self
                    .steps
                    .iter()
                    .chain(self.durable.receipts.values())
                    .any(|e| {
                        e.metadata.get("rusty_bot.effect").and_then(Value::as_str)
                            == Some("executed")
                    }))
    }
    pub fn working_set(&self) -> Option<&WorkingSet> {
        self.durable.reliability.as_ref().map(|r| &r.state)
    }
    pub fn next_draft_id(&self) -> String {
        let base = format!("turn:{}:step:{}", self.id, self.steps.len());
        let n = self.durable.reliability.as_ref().map_or(0, |r| {
            r.revisions
                .iter()
                .filter(|v| v.plan == self.steps.len())
                .count()
        });
        if n == 0 {
            base
        } else {
            format!("{base}:revision:{n}")
        }
    }
}
fn bad() -> StorageError {
    StorageError::Conflict("invalid or stale reliability decision".into())
}
fn check_state(state: &WorkingSet) -> bool {
    state.len() <= 32
        && state.keys().all(|k| !k.is_empty() && k.len() <= 128)
        && serde_json::to_vec(state).is_ok_and(|b| b.len() <= 16 * 1024)
}
/// Every error path precedes mutation. Owner, pin and open turn are fenced by apply_runtime.
pub(crate) fn apply(
    t: &mut StoredTurn,
    change: &ReliabilityChange,
) -> StorageResult<Option<SessionEventKind>> {
    use ReliabilityChange::*;
    let existing = t.durable.reliability.as_deref();
    match change {
        Request { message, policy } => {
            if t.active_draft_id.as_ref() != Some(message)
                || !check_state(&policy.state)
                || policy.context.len() > 32 * 1024
                || policy.reports.len() > 32
                || policy.reports.iter().any(|s| {
                    s.len() > 160
                        || !s
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
                })
            {
                return Err(bad());
            }
            if let Some(old) = existing.and_then(|r| r.requests.get(message)) {
                return if old == policy { Ok(None) } else { Err(bad()) };
            }
            let r = t.durable.reliability.get_or_insert_with(Default::default);
            r.requests.insert(message.clone(), policy.clone());
            r.state.clone_from(&policy.state);
            return Ok(Some(SessionEventKind::ModelPolicyCommitted {
                turn_id: t.id,
                message_id: message.clone(),
                reports: policy.reports.clone(),
            }));
        }
        Provider {
            message,
            target,
            cap,
        } => {
            let r = existing.ok_or_else(bad)?;
            if t.active_draft_id.as_ref() != Some(message)
                || !r.requests.contains_key(message)
                || target.is_empty()
                || target.len() > 128
                || *cap == Some(0)
            {
                return Err(bad());
            }
            let key = format!("{message}@{target}");
            if let Some(old) = r.output_caps.get(&key) {
                return if old == cap { Ok(None) } else { Err(bad()) };
            }
            t.durable
                .reliability
                .as_mut()
                .unwrap()
                .output_caps
                .insert(key, *cap);
        }
        Reserve {
            message,
            attempt,
            units,
            limit,
            tokens,
            token_limit,
        } => {
            let r = existing.ok_or_else(bad)?;
            if t.active_draft_id.as_ref() != Some(message)
                || !r.requests.contains_key(message)
                || attempt.len() > 200
                || r.reservations.contains_key(attempt)
                || r.reserved() + u64::from(*units) > u64::from(*limit)
                || r.reserved_tokens()
                    .checked_add(*tokens)
                    .is_none_or(|n| n > *token_limit)
            {
                return Err(bad());
            }
            let r = t.durable.reliability.as_mut().unwrap();
            r.reservations.insert(attempt.clone(), *units);
            r.token_reservations.insert(attempt.clone(), *tokens);
        }
        Continue {
            message,
            request,
            max,
        } => {
            let r = existing.ok_or_else(bad)?;
            if let Some(old) = r.revisions.iter().find(|v| v.candidate.id == *message) {
                return if old == request.as_ref() {
                    Ok(None)
                } else {
                    Err(bad())
                };
            }
            let e = &request.candidate;
            if t.active_draft_id.as_ref() != Some(message)
                || e.id != *message
                || request.plan != t.steps.len()
                || !r.requests.contains_key(message)
                || r.revisions.len() >= *max as usize
                || request.feedback.trim().is_empty()
                || request.feedback.len() > 4096
                || t.durable.candidate.is_some()
                || e.status != MessageStatus::Completed
                || e.failure.is_some()
                || e.turn_id.is_some()
                || !matches!(&e.message, ConversationMessage::Assistant { .. })
                || e.message.tool_calls().next().is_some()
                || e.validate().is_err()
            {
                return Err(bad());
            }
            t.durable
                .reliability
                .as_mut()
                .unwrap()
                .revisions
                .push(*request.clone());
            t.active_draft_id = None;
            t.draft.clear();
            t.draft_response = None;
            t.sequence = 0;
            return Ok(Some(SessionEventKind::CandidateContinued {
                turn_id: t.id,
                message_id: message.clone(),
                repair: request.repair,
            }));
        }
        AdmitTool {
            plan,
            ordinal,
            arguments,
            key,
        } => {
            let call = t.planned_call(*plan, *ordinal).ok_or_else(bad)?;
            let slot = plan
                .checked_add(1)
                .and_then(|i| i.checked_add(*ordinal))
                .ok_or_else(bad)?;
            let step = t.steps.get(*plan).ok_or_else(bad)?;
            let policy = existing
                .and_then(|r| r.requests.get(&step.id))
                .ok_or_else(bad)?;
            if !policy.tools.contains(&call.name)
                || t.durable.interactions.pending_at(*plan, *ordinal)
                || t.receipt(slot).is_some()
                || t.durable.running.contains(&slot)
                || t.steps
                    .iter()
                    .rposition(|e| matches!(&e.message, ConversationMessage::Assistant { .. }))
                    != Some(*plan)
                || arguments.as_ref().is_some_and(|a| !a.is_object())
            {
                return Err(bad());
            }
            let r = existing.ok_or_else(bad)?;
            if key.as_ref().is_some_and(|k| {
                k.len() != 64
                    || !k.bytes().all(|b| b.is_ascii_hexdigit())
                    || r.operation_keys.get(k).is_some_and(|v| *v != slot)
            }) {
                return Err(bad());
            }
            if t.durable.allowed.contains(&slot) {
                return if r.effective_arguments.get(&slot) == arguments.as_ref()
                    && r.operation_keys
                        .iter()
                        .find_map(|(k, v)| (*v == slot).then_some(k))
                        == key.as_ref()
                {
                    Ok(None)
                } else {
                    Err(bad())
                };
            }
            let r = t.durable.reliability.as_mut().unwrap();
            if let Some(a) = arguments {
                r.effective_arguments.insert(slot, a.clone());
            }
            if let Some(k) = key {
                r.operation_keys.insert(k.clone(), slot);
            }
            t.durable.interactions.clear_preparation(*plan, *ordinal);
            t.durable.allowed.insert(slot);
        }
        Fail { error } => {
            let r = t.durable.reliability.get_or_insert_with(Default::default);
            r.failure = Some(error.clone());
            t.result = Some(Err(error.message.clone()));
            t.active_draft_id = None;
            return Ok(Some(SessionEventKind::finished(t)));
        }
    }
    Ok(None)
}
