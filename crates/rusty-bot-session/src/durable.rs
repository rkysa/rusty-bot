//! Atomic storage transitions for reference-only executions. An ordinal identifies a call
//! in an immutable assistant plan; arrival order never determines transcript order.
use super::*;
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StagedInput {
    Text(String),
    Content(UserContent),
}
impl StagedInput {
    fn matches(&self, t: &StoredTurn) -> bool {
        match self {
            Self::Text(s) => t.matches_text(s),
            Self::Content(c) => t.matches_content(c),
        }
    }
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DurableTurn {
    /// Confirmed results waiting for an earlier sibling (including after a failed turn).
    #[serde(default)]
    pub receipts: BTreeMap<usize, HistoryEntry>,
    /// Preflighted, effect-admitted and still unacknowledged ordinals respectively.
    #[serde(default)]
    pub allowed: BTreeSet<usize>,
    #[serde(default)]
    pub running: BTreeSet<usize>,
    /// Latest throttled preview for each running ordinal; retained across journal eviction.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub previews: BTreeMap<usize, EventPreview>,
    #[serde(default)]
    pub candidate: Option<HistoryEntry>,
    #[serde(default)]
    pub interrupted: Vec<HistoryEntry>,
    #[serde(default)]
    pub model_context: BTreeMap<String, Option<String>>,
    /// Present only for the opt-in reliability protocol.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reliability: Option<Box<crate::ReliabilityTurn>>,
    #[serde(default, skip_serializing_if = "TurnInteractions::is_empty")]
    pub interactions: TurnInteractions,
}
impl DurableTurn {
    pub fn is_empty(&self) -> bool {
        self == &Self::default()
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum DurableChange {
    Claim {
        revision: String,
        claim: Box<SessionChange>,
    },
    /// Client-only compare-and-set, scoped to the logical Workflow ID, not its current run.
    Stage {
        request: String,
        input: StagedInput,
    },
    Begin {
        request: String,
    },
    /// Client-side staging against the exact current owner; zero is no turn deadline.
    StageBounded {
        request: String,
        input: StagedInput,
        now_ms: u64,
        timeout_ms: u64,
    },
    /// Activity-side admission and expiry compete under the same storage lock.
    BeginBounded {
        request: String,
        now_ms: u64,
        timeout_ms: u64,
    },
    /// Retire only entries which are still waiting and past their deadline.
    ExpirePending {
        now_ms: u64,
    },
    Reliability {
        turn: u64,
        change: Box<crate::ReliabilityChange>,
    },
    Interaction {
        change: Box<InteractionChange>,
    },
    Allow {
        turn: u64,
        plan: usize,
        ordinal: usize,
    },
    /// Effective arguments for a guarded prepared call without reliability middleware.
    PreparedAllow {
        turn: u64,
        plan: usize,
        ordinal: usize,
        arguments: Box<Value>,
    },
    Start {
        turn: u64,
        plan: usize,
        ordinal: usize,
    },
    Preview {
        turn: u64,
        plan: usize,
        ordinal: usize,
        text: String,
    },
    Receipt {
        turn: u64,
        plan: usize,
        ordinal: usize,
        entry: Box<HistoryEntry>,
    },
    /// A conversational result, without writing an effect start or receipt.
    Observation {
        turn: u64,
        plan: usize,
        ordinal: usize,
        entry: Box<HistoryEntry>,
    },
    Candidate {
        turn: u64,
        message: String,
        response: Box<HistoryEntry>,
    },
    Interrupt {
        turn: u64,
        message: String,
        sequence_base: u64,
    },
    Context {
        turn: u64,
        message: String,
        preamble: Option<String>,
    },
    Stop {
        turn: u64,
        reason: TurnStopReason,
    },
}
/// Engine-owned receipt metadata (not arbitrary `ToolOutput::details`).
/// Only validated names in the pinned deferred registry are recorded here.
#[doc(hidden)]
pub const DISCOVERED_TOOLS_KEY: &str = "rusty_bot.discovered_tools";

impl StoredTurn {
    #[doc(hidden)]
    pub fn discovered_tools_before(&self, step: usize) -> impl Iterator<Item = &str> {
        self.steps
            .iter()
            .take(step)
            .filter(|e| {
                matches!(
                    e.message,
                    ConversationMessage::Tool {
                        is_error: false,
                        ..
                    }
                )
            })
            .filter_map(|e| e.metadata.get(DISCOVERED_TOOLS_KEY)?.as_array())
            .flatten()
            .filter_map(|v| v.as_str())
    }

    /// Source-ordered confirmed entries, including receipts beyond a missing sibling.
    /// For raw inspection only: a model must never see an incomplete batch.
    pub fn confirmed_steps(&self) -> impl Iterator<Item = &HistoryEntry> {
        self.steps.iter().chain(self.durable.receipts.values())
    }

    /// Every started call without a confirmed receipt, in assistant order. On a
    /// settled reference-runtime turn these are uncertain, not safe to repeat.
    pub fn unacknowledged_tools(&self) -> impl Iterator<Item = &ToolInvocation> {
        let plan = self
            .steps
            .iter()
            .rposition(|e| matches!(e.message, ConversationMessage::Assistant { .. }));
        self.durable.running.iter().filter_map(move |slot| {
            let plan = plan?;
            self.planned_call(plan, slot.checked_sub(plan + 1)?)
        })
    }

    pub fn planned_call(&self, plan: usize, ordinal: usize) -> Option<&ToolInvocation> {
        self.steps.get(plan)?.message.tool_calls().nth(ordinal)
    }
    pub fn receipt(&self, step: usize) -> Option<&HistoryEntry> {
        self.steps
            .get(step)
            .or_else(|| self.durable.receipts.get(&step))
            .filter(|e| matches!(e.message, ConversationMessage::Tool { .. }))
    }
}
fn conflict() -> StorageError {
    StorageError::Conflict("stale or conflicting durable transition".into())
}
impl StoredSession {
    pub fn verify_staged(&self, request: &str) -> StorageResult<()> {
        if self.request_turn(request).is_some()
            || matches!(self.queued_request(request), Some(QueuedRequest::Waiting { .. }))
        {
            Ok(())
        } else {
            Err(StorageError::NotFound)
        }
    }
    fn valid_staged_input(&self, request: &str, input: &StagedInput) -> bool {
        valid_content_request_id(request) && match input {
            StagedInput::Text(s) => !s.trim().is_empty(),
            StagedInput::Content(_) => self.multimodal_input,
        }
    }

    fn begin_staged(&mut self, request: &str, owner: &str, input: StagedInput, facts: Option<SessionMutationFacts>) -> StorageResult<()> {
        let change = match input {
            StagedInput::Text(text) => SessionChange::Begin { run_id: owner.into(), request_id: request.into(), text },
            StagedInput::Content(content) => SessionChange::BeginContent { run_id: owner.into(), request_id: request.into(), content },
        };
        self.apply_inner(&change, facts)
    }

    pub(super) fn apply_runtime(
        &mut self,
        owner: &str,
        op: &DurableChange,
        facts: Option<SessionMutationFacts>,
    ) -> StorageResult<()> {
        use DurableChange::*;
        let revision = self.runtime_revision.as_ref().ok_or_else(conflict)?;
        match op {
            Claim {
                revision: expected,
                claim,
            } => {
                if revision != expected
                    || claim.run_id() != owner
                    || !matches!(
                        claim.as_ref(),
                        SessionChange::Claim { .. }
                            | SessionChange::ClaimWithToolAuthorization { .. }
                            | SessionChange::ClaimWithSkillCatalog { .. }
                            | SessionChange::ClaimWithMultimodalInput { .. }
                    )
                {
                    return Err(conflict());
                }
                let pin = self.runtime_revision.take();
                let result = self.apply_inner(claim, facts);
                self.runtime_revision = pin;
                return result;
            }
            StageBounded { request, input, now_ms, timeout_ms } => {
                if !self.valid_staged_input(request, input) || *timeout_ms > 24 * 60 * 60 * 1_000 {
                    return Err(conflict());
                }
                if self.closed || self.owner_run.as_deref() != Some(owner) {
                    return Err(AdmissionError::ExecutionNotReady.into());
                }
                if let Some(t) = self.request_turn(request) {
                    return if input.matches(t) { Ok(()) } else { Err(conflict()) };
                }
                return self.request_queue.as_mut().ok_or_else(conflict)?
                    .stage(request, input, *now_ms, *timeout_ms);
            }
            ExpirePending { now_ms } => {
                if owner != self.workflow_id {
                    return Err(conflict());
                }
                self.request_queue.as_mut().ok_or_else(conflict)?.expire(*now_ms);
                return Ok(());
            }
            Stage { request, input } => {
                if self.request_queue.is_some() || owner != self.workflow_id
                    || !self.valid_staged_input(request, input)
                {
                    return Err(conflict());
                }
                if let Some(t) = self.request_turn(request) {
                    return if input.matches(t) {
                        Ok(())
                    } else {
                        Err(conflict())
                    };
                }
                if let Some(old) = self.staged_inputs.get(request) {
                    return if old == input {
                        Ok(())
                    } else {
                        Err(conflict())
                    };
                }
                self.staged_inputs.insert(request.clone(), input.clone());
                return Ok(());
            }
            _ if self.owner_run.as_deref() != Some(owner) || self.closed => return Err(conflict()),
            Begin { request } => {
                if self.request_queue.is_some() {
                    return Err(conflict());
                }
                if self.request_turn(request).is_some() {
                    return Ok(());
                }
                let input = self.staged_inputs.get(request).cloned().ok_or(StorageError::NotFound)?;
                self.begin_staged(request, owner, input, facts)?;
                self.staged_inputs.remove(request);
                return Ok(());
            }
            BeginBounded { request, now_ms, timeout_ms } => {
                if self.request_turn(request).is_some() {
                    return Ok(());
                }
                let Some(input) = self.request_queue.as_mut().ok_or_else(conflict)?
                    .begin(request, *now_ms, *timeout_ms)? else { return Ok(()); };
                self.begin_staged(request, owner, input, facts)?;
                self.request_queue.as_mut().expect("guarded admission").remove(request);
                return Ok(());
            }
            _ => {}
        }
        let may_close_interaction = matches!(op, Stop { .. })
            || matches!(op, Reliability { change, .. } if matches!(change.as_ref(), crate::ReliabilityChange::Fail { .. }));
        let pending = self.turns.last().is_some_and(|t| t.durable.interactions.pending_id().is_some());
        self.event_journal.reserve_sequences(1 + usize::from(may_close_interaction && pending))?;
        let t = self
            .turns
            .last_mut()
            .filter(|t| t.result.is_none())
            .ok_or_else(conflict)?;
        let event = match op {
            Reliability { turn, change } if t.id == *turn && revision.starts_with("agent-v3-") => {
                crate::reliability::apply(t, change)?
            }
            Interaction { change } if self.request_queue.is_some() => {
                crate::interaction::apply(t, &self.workflow_id, change)?
            }
            Context {
                turn,
                message,
                preamble,
            } if t.id == *turn && t.active_draft_id.as_ref() == Some(message) => {
                if let Some(old) = t.durable.model_context.get(message) {
                    return if old == preamble {
                        Ok(())
                    } else {
                        Err(conflict())
                    };
                }
                t.durable
                    .model_context
                    .insert(message.clone(), preamble.clone());
                None
            }
            Candidate {
                turn,
                message,
                response,
            } if t.id == *turn && t.active_draft_id.as_ref() == Some(message) => {
                if response.id != *message
                    || response.turn_id.is_some()
                    || response.status != MessageStatus::Completed
                    || !matches!(response.message, ConversationMessage::Assistant { .. })
                    || response.message.tool_calls().next().is_some()
                {
                    return Err(conflict());
                }
                response.validate().map_err(|_| conflict())?;
                if let Some(old) = &t.durable.candidate {
                    return if old == response.as_ref() {
                        Ok(())
                    } else {
                        Err(conflict())
                    };
                }
                t.durable.candidate = Some(*response.clone());
                None
            }
            Interrupt {
                turn,
                message,
                sequence_base,
            } if t.id == *turn && t.active_draft_id.as_ref() == Some(message) => {
                if t.sequence >= *sequence_base {
                    return Err(conflict());
                }
                let mut entry = t.draft_response.take().unwrap_or_else(|| {
                    HistoryEntry::completed(message, ConversationMessage::assistant(""))
                });
                entry.status = MessageStatus::Failed;
                entry.turn_id = Some(*turn);
                entry.failure = Some("model stream interrupted".into());
                t.durable.interrupted.push(entry);
                t.draft.clear();
                t.sequence = *sequence_base;
                Some(SessionEventKind::ModelStepStarted {
                    turn_id: *turn,
                    message_id: message.clone(),
                    recovery: true,
                })
            }
            Stop { turn, reason } if t.id == *turn => {
                let uncertain_tool = t.unacknowledged_tools().next().map(|c| UncertainTool {
                    call_id: c.id.clone(),
                    name: c.name.clone(),
                });
                let stop = TurnStop {
                    reason: *reason,
                    uncertain_tool,
                };
                t.result = Some(Err(stop.to_string()));
                t.stop = Some(stop);
                t.active_draft_id = None;
                Some(SessionEventKind::finished(t))
            }
            Allow {
                turn,
                plan,
                ordinal,
            }
            | PreparedAllow { turn, plan, ordinal, .. }
            | Start {
                turn,
                plan,
                ordinal,
            }
            | Preview {
                turn,
                plan,
                ordinal,
                ..
            }
            | Receipt { turn, plan, ordinal, .. }
            | Observation { turn, plan, ordinal, .. } if t.id == *turn => {
                let slot = plan
                    .checked_add(1)
                    .and_then(|i| i.checked_add(*ordinal))
                    .ok_or_else(conflict)?;
                let call = t.planned_call(*plan, *ordinal).ok_or_else(conflict)?;
                if let Some(old) = t.receipt(slot) {
                    return match op {
                        Receipt { entry, .. } | Observation { entry, .. } if old == entry.as_ref() => Ok(()),
                        _ => Err(conflict()),
                    };
                }
                if t.steps
                    .iter()
                    .rposition(|e| matches!(e.message, ConversationMessage::Assistant { .. }))
                    != Some(*plan)
                {
                    return Err(conflict());
                }
                if t.durable.interactions.pending_at(*plan, *ordinal) {
                    return Err(conflict());
                }
                let tool = EventToolReference::new(&call.id, &call.name);
                match op {
                    Allow { .. } => {
                        t.durable.allowed.insert(slot);
                        None
                    }
                    PreparedAllow { arguments, .. } => {
                        if self.request_queue.is_none() || t.durable.reliability.is_some()
                            || t.durable.running.contains(&slot)
                            || (t.durable.allowed.contains(&slot) && t.durable.interactions.prepared_arguments(slot).is_none())
                        {
                            return Err(conflict());
                        }
                        t.durable.interactions.allow_prepared(*plan, *ordinal, slot, arguments)?;
                        t.durable.allowed.insert(slot);
                        None
                    }
                    Start { .. } => {
                        if !t.durable.allowed.contains(&slot) || !t.durable.running.insert(slot) {
                            return Err(conflict());
                        }
                        Some(SessionEventKind::ToolStarted {
                            turn_id: *turn,
                            tool,
                        })
                    }
                    Preview { text, .. } => {
                        if !t.durable.running.contains(&slot) {
                            return Err(conflict());
                        }
                        let preview = EventPreview::text(text);
                        t.durable.previews.insert(slot, preview.clone());
                        Some(SessionEventKind::ToolProgress {
                            turn_id: *turn,
                            tool,
                            preview,
                        })
                    }
                    Receipt { entry, .. } | Observation { entry, .. } => {
                        let observation = matches!(op, Observation { .. });
                        if observation && (self.request_queue.is_none() || t.durable.allowed.contains(&slot)
                            || t.durable.running.contains(&slot)
                            || entry.metadata.get("rusty_bot.effect").and_then(Value::as_str) != Some("not_executed"))
                        {
                            return Err(conflict());
                        }
                        if !matches!(&entry.message,ConversationMessage::Tool{call_id,name,is_error,..} if call_id==&call.id && name==&call.name && (observation || *is_error || t.durable.running.contains(&slot)))
                            || entry.id != format!("turn:{turn}:step:{slot}")
                            || entry.turn_id != Some(*turn)
                            || entry.status != MessageStatus::Completed
                            || entry.failure.is_some()
                        {
                            return Err(conflict());
                        }
                        entry.validate().map_err(|_| conflict())?;
                        t.durable.allowed.remove(&slot);
                        t.durable.running.remove(&slot);
                        t.durable.previews.remove(&slot);
                        t.durable.interactions.receipt_committed(*plan, *ordinal, slot);
                        t.durable.receipts.insert(slot, *entry.clone());
                        while let Some(next) = t.durable.receipts.remove(&t.steps.len()) {
                            t.steps.push(next);
                        }
                        Some(SessionEventKind::committed_step(*turn, entry))
                    }
                    _ => unreachable!(),
                }
            }
            _ => return Err(conflict()),
        };
        // An unsuccessful turn can still have changed the artifact. Never inherit
        // a positive verification across an executed or unacknowledged operation.
        if t.result.as_ref().is_some_and(Result::is_err) && t.may_have_affected_workspace() {
            self.working_set.clear();
        }
        if let Some(event) = event {
            if matches!(&event, SessionEventKind::TurnFinished { .. }) {
                t.durable.interactions.finish(&mut self.event_journal);
            }
            self.event_journal.push(event);
        }
        Ok(())
    }
}
