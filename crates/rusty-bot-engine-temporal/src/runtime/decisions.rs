//! The decision runner holds no execution lock. The activity reloads a committed
//! policy rather than calling middleware a second time for the same draft.
use super::*;
use rusty_bot_session::{RevisionRequest, StepPolicy};

pub(super) fn policy_error(stage: &str) -> ModelError {
    ModelError::new(
        ModelErrorKind::Permission,
        format!("required middleware unavailable: {stage}"),
        false,
    )
    .with_cause(Cause::PolicyUnavailable)
}
pub(super) fn exhausted(reason: &str) -> ModelError {
    ModelError::new(ModelErrorKind::InvalidRequest, reason, false).with_cause(Cause::BudgetExceeded)
}
pub(super) fn incomplete(reason: &str) -> ModelError {
    ModelError::new(
        ModelErrorKind::InvalidRequest,
        EventPreview::text(reason).text,
        false,
    )
    .with_cause(Cause::Incomplete)
}
pub(super) fn incompatible() -> ModelError {
    ModelError::unsupported("fallback cannot preserve the required request")
        .with_cause(Cause::IncompatibleFallback)
}
pub(super) fn repairable(entry: &HistoryEntry) -> bool {
    fn eligible(b: &ContentBlock) -> Option<bool> {
        match b {
            ContentBlock::Text { .. } => Some(true),
            ContentBlock::Reasoning { .. } | ContentBlock::Replay { .. } => Some(false),
            ContentBlock::Annotated { block, .. } => eligible(block),
            _ => None,
        }
    }
    entry.status == MessageStatus::Completed
        && entry.failure.is_none()
        && entry
            .generation
            .as_ref()
            .and_then(|g| g.finish_reason.as_ref())
            == Some(&FinishReason::Stop)
        && entry
            .message
            .content()
            .iter()
            .try_fold(false, |text, b| Some(text | eligible(b)?))
            == Some(true)
}
/// Environment shared by all layers for one boundary. Namespace selection and
/// cancellation are engine owned; neither the store nor a mutable turn is public.
pub(super) struct Boundary<'a> {
    pub session: &'a str,
    pub workflow: &'a str,
    pub store: &'a dyn SessionStorage,
    pub turn: &'a StoredTurn,
    pub cancel: &'a CancellationToken,
}
impl<'a> Boundary<'a> {
    pub fn context<'b>(
        &'b self,
        layer: &middleware::Layer,
        state: &'b WorkingSet,
    ) -> MiddlewareContext<'b> {
        MiddlewareContext {
            session_id: self.session,
            turn: self.turn,
            state: state.get(&layer.id.name),
            cancel: self.cancel.child_token(),
            storage: self.store,
            workflow_id: self.workflow,
        }
    }
}
fn apply_patch(
    l: &middleware::Layer,
    patch: StatePatch,
    state: &mut WorkingSet,
) -> Result<(), ModelError> {
    if let Some(reason) = patch.stop {
        return Err(incomplete(&reason));
    }
    if let Some(v) = patch.value {
        state.insert(l.id.name.clone(), v);
    }
    if serde_json::to_vec(state).map_or(true, |v| v.len() > 16 * 1024) {
        return Err(policy_error("working state exceeds limit"));
    }
    Ok(())
}
impl Reliability {
    pub(super) async fn request(
        &self,
        b: &Boundary<'_>,
        message: &str,
        names: BTreeSet<String>,
    ) -> Result<StepPolicy, ModelError> {
        let r = b.turn.durable.reliability.as_ref().ok_or_else(problem)?;
        if let Some(saved) = r.requests.get(message) {
            return Ok(saved.clone());
        }
        if r.requests.len() >= self.limits.model_steps as usize {
            return Err(exhausted("model step budget exhausted"));
        }
        let mut state = r.state.clone();
        let mut progress = None;
        if r.requests.is_empty() {
            for l in &self.layers {
                let c = b.context(l, &state);
                let patch = self
                    .invoke(b.cancel, l.implementation.before_turn(&c))
                    .await
                    .map_err(|_| policy_error("before_turn"))?;
                apply_patch(l, patch, &mut state)?;
            }
        } else if let Some(plan) = b
            .turn
            .steps
            .iter()
            .rposition(|e| matches!(e.message, ConversationMessage::Assistant { .. }))
            && !r.revisions.iter().any(|v| v.plan == b.turn.steps.len())
        {
            let receipts = &b.turn.steps[plan + 1..];
            if receipts.len() != b.turn.steps[plan].message.tool_calls().count()
                || !b.turn.durable.running.is_empty()
                || !b.turn.durable.receipts.is_empty()
            {
                return Err(problem());
            }
            for l in self.layers.iter().rev() {
                let c = b.context(l, &state);
                let patch = self
                    .invoke(b.cancel, l.implementation.after_tools(&c, receipts))
                    .await
                    .map_err(|_| policy_error("after_tools"))?;
                apply_patch(l, patch, &mut state)?;
            }
            // Grant one correction step per turn, not one per fresh tool call ID.
            // A second invalid batch still has a complete ordered set of receipts.
            let invalid = |e: &HistoryEntry| {
                e.metadata
                    .get("rusty_bot.invalid_arguments")
                    .and_then(serde_json::Value::as_bool)
                    == Some(true)
            };
            if receipts.iter().any(invalid) && b.turn.steps[..plan].iter().any(invalid) {
                return Err(ModelError::new(ModelErrorKind::InvalidRequest, "tool argument correction exhausted; inspect the field feedback in the stored receipt", false).with_cause(Cause::InvalidArguments));
            }
            if let Some(limit) = self.limits.no_progress_batches {
                let plan_entry = &b.turn.steps[plan];
                let mut hasher = Sha256::new();
                for (i, (call, receipt)) in
                    plan_entry.message.tool_calls().zip(receipts).enumerate()
                {
                    let args = r
                        .effective_arguments
                        .get(&(plan + 1 + i))
                        .unwrap_or(&call.arguments);
                    // Never count a fresh provider call ID, assistant prose, or receipt ID as progress.
                    let fact = (
                        &call.name,
                        args,
                        receipt.message.content(),
                        &receipt.metadata,
                    );
                    serde_json::to_writer(&mut hasher, &fact).map_err(|_| problem())?;
                }
                serde_json::to_writer(&mut hasher, &state).map_err(|_| problem())?;
                let signature = format!("{:x}", hasher.finalize());
                let repeats = r
                    .requests
                    .get(&plan_entry.id)
                    .and_then(|p| p.progress.as_ref())
                    .filter(|(s, _)| s == &signature)
                    .map_or(1, |(_, n)| n.saturating_add(1));
                if repeats >= limit {
                    return Err(incomplete("repeated tool batch produced no new evidence"));
                }
                progress = Some((signature, repeats));
            }
        } else if let Some(last) = r.revisions.last() {
            progress = r
                .requests
                .get(&last.candidate.id)
                .and_then(|p| p.progress.clone());
        }
        let repair = r
            .revisions
            .last()
            .is_some_and(|v| v.plan == b.turn.steps.len() && v.repair);
        let mut p = StepPolicy {
            state,
            progress,
            context: String::new(),
            tools: if repair { BTreeSet::new() } else { names },
            reports: vec![],
        };
        for l in &self.layers {
            let c = b.context(l, &p.state);
            match self
                .invoke(
                    b.cancel,
                    l.implementation.before_model(&c, &p.context, &p.tools),
                )
                .await
            {
                Ok(v)
                    if v.tools.as_ref().is_none_or(|t| t.is_subset(&p.tools))
                        && v.context.as_ref().is_none_or(|s| {
                            s.len() < (32 * 1024usize).saturating_sub(p.context.len())
                        }) =>
                {
                    if let Some(tools) = v.tools {
                        p.tools = tools;
                    }
                    if let Some(s) = v.context {
                        p.context.push_str(&s);
                        p.context.push('\n');
                    }
                }
                _ => p
                    .reports
                    .push(format!("{}:before_model:ignored", l.id.name)),
            }
        }
        Ok(p)
    }
    pub(super) async fn recovery(
        &self,
        b: &Boundary<'_>,
        e: &ModelError,
        alias: &str,
        default: Recovery,
    ) -> Recovery {
        if b.cancel.is_cancelled() || e.kind == ModelErrorKind::Cancelled {
            return Recovery::Stop;
        }
        for l in self.layers.iter().rev() {
            let c = b.context(l, b.turn.working_set().expect("v3 turn"));
            match self
                .invoke(b.cancel, l.implementation.on_model_error(&c, e, alias))
                .await
            {
                Ok(Recovery::Default) => {}
                Ok(v) if v == default => return v,
                _ => return Recovery::Stop,
            }
        }
        default
    }
    pub(super) async fn terminal(
        &self,
        b: &Boundary<'_>,
        entry: &HistoryEntry,
    ) -> Result<Completion, ModelError> {
        let mut decision = Completion::Accept;
        for l in self.layers.iter().rev() {
            let c = b.context(l, b.turn.working_set().expect("v3 turn"));
            match self
                .invoke(b.cancel, l.implementation.before_settle(&c, entry))
                .await
                .map_err(|_| {
                    diagnostics::at(policy_error("before_settle"), FailurePhase::Completion)
                })? {
                Completion::Accept => {}
                Completion::Continue(s) if matches!(decision, Completion::Accept) => {
                    decision = Completion::Continue(s)
                }
                Completion::Continue(_) => {}
                Completion::Fail(s) => return Ok(Completion::Fail(s)),
            }
        }
        Ok(decision)
    }
    pub(super) fn check_tools(
        &self,
        t: &StoredTurn,
        entry: &HistoryEntry,
    ) -> Result<(), ModelError> {
        let mut counts = std::collections::BTreeMap::new();
        let mut total = 0usize;
        for call in t
            .steps
            .iter()
            .chain(std::iter::once(entry))
            .flat_map(|e| e.message.tool_calls())
        {
            total += 1;
            let n = counts.entry(&call.name).or_insert(0usize);
            *n += 1;
            if total > self.limits.tool_calls as usize
                || self
                    .limits
                    .per_tool
                    .get(&call.name)
                    .is_some_and(|limit| *n > *limit as usize)
            {
                return Err(exhausted("tool call budget exhausted"));
            }
        }
        Ok(())
    }
}
impl RuntimeActivities {
    pub(super) async fn commit_decision(
        &self,
        ctx: &ActivityContext,
        s: &Step,
        change: R,
    ) -> Result<(), ActivityError> {
        self.write(
            ctx,
            &s.scope,
            D::Reliability {
                turn: s.turn,
                change: Box::new(change),
            },
        )
        .await
    }
    pub(super) async fn revise(
        &self,
        ctx: &ActivityContext,
        s: &Step,
        turn: &StoredTurn,
        entry: HistoryEntry,
        revision: (String, bool),
        policy: &Reliability,
    ) -> Result<Result<Generation, ModelError>, ActivityError> {
        let Some(r) = &turn.durable.reliability else {
            return Err(fault());
        };
        let (feedback, repair) = revision;
        let max = policy.limits.continuations;
        if feedback.trim().is_empty() {
            return Ok(Err(policy_error("empty continuation feedback")));
        }
        if (repair && r.revisions.iter().any(|v| v.repair))
            || (!repair && r.revisions.iter().filter(|v| !v.repair).count() >= max as usize)
        {
            return Ok(Err(if repair {
                ModelError::protocol("structured answer repair exhausted")
                    .with_cause(Cause::InvalidOutput)
            } else {
                incomplete(&feedback)
            }));
        }
        self.commit_decision(
            ctx,
            s,
            R::Continue {
                message: entry.id.clone(),
                request: Box::new(RevisionRequest {
                    candidate: entry,
                    feedback: EventPreview::text(&feedback).text,
                    repair,
                    plan: s.plan,
                }),
                max: max.saturating_add(u32::from(policy.limits.repair_json)),
            },
        )
        .await?;
        Ok(Ok(Generation::Continue))
    }
}
