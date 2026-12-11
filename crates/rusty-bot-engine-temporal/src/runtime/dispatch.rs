//! A dispatch is an activity-local capability for one model generation. The
//! canonical model and transcript remain pinned, even on an authorized fallback.
use super::*;
use rusty_bot_providers::{EstimationEncoding, estimate_input_tokens};

pub(crate) struct Dispatch {
    pub(crate) logical_model: String,
    policy: Reliability,
    store: Arc<dyn SessionStorage>,
    session: String,
    workflow: String,
    owner: String,
    turn: StoredTurn,
    message: String,
    attempt: String,
    input_limit: Option<u64>,
    allowances: (Option<u64>, Option<u64>),
}
fn ambiguous() -> ModelError {
    ModelError::new(
        ModelErrorKind::Protocol,
        "dispatch reservation was not acknowledged; not retried",
        false,
    )
    .with_cause(Cause::MissingAcknowledgment)
}
impl Dispatch {
    async fn reserve(
        &self,
        purpose: &str,
        wires: Option<u32>,
        tokens: Option<u64>,
        cancel: &CancellationToken,
    ) -> Result<(), ModelError> {
        if cancel.is_cancelled() {
            return Err(ModelError::cancelled());
        }
        let units = match (wires, self.policy.limits.wire_attempts) {
            (Some(n), _) => n,
            (None, None) => 1,
            (None, Some(_)) => {
                return Err(decisions::exhausted(
                    "adapter has no enforceable wire attempt bound",
                ));
            }
        };
        let cost = match (tokens, self.policy.limits.token_budget) {
            (_, None) => 0,
            (Some(n), Some(_)) => n,
            (None, Some(_)) => {
                return Err(decisions::exhausted(
                    "no token reservation available for this dispatch",
                ));
            }
        };
        let attempt = format!("{}:{purpose}", self.attempt);
        let latest = self
            .store
            .read_latest(&self.session)
            .await
            .map_err(|_| ambiguous())?;
        let r = latest
            .turn
            .as_ref()
            .filter(|t| t.id == self.turn.id && t.active_draft_id.as_ref() == Some(&self.message))
            .and_then(|t| t.durable.reliability.as_ref())
            .ok_or_else(ambiguous)?;
        if r.reservations.contains_key(&attempt) {
            return Err(ambiguous());
        }
        let limit = self.policy.limits.wire_attempts.unwrap_or(u32::MAX);
        let token_limit = self.policy.limits.token_budget.unwrap_or(u64::MAX);
        if r.reserved() + u64::from(units) > u64::from(limit)
            || r.reserved_tokens()
                .checked_add(cost)
                .is_none_or(|n| n > token_limit)
        {
            return Err(decisions::exhausted(
                "dispatch would exceed remaining wire attempt or token budget",
            ));
        }
        self.store
            .change_summary(
                &self.session,
                SessionChange::Runtime {
                    run_id: self.owner.clone(),
                    op: D::Reliability {
                        turn: self.turn.id,
                        change: Box::new(R::Reserve {
                            message: self.message.clone(),
                            attempt,
                            units,
                            limit,
                            tokens: cost,
                            token_limit,
                        }),
                    },
                },
            )
            .await
            .map_err(|_| ambiguous())?;
        if cancel.is_cancelled() {
            Err(ModelError::cancelled())
        } else {
            Ok(())
        }
    }
    pub(crate) async fn before_send(
        &self,
        provider: &Arc<dyn Provider>,
        request: &GenerationRequest,
        cancel: &CancellationToken,
    ) -> Result<(), ModelError> {
        let wires = provider.max_wire_attempts();
        let cost = if self.input_limit.is_some() || self.policy.limits.token_budget.is_some() {
            let provider = provider.clone();
            let req = request.clone();
            let limit = self.input_limit;
            let allowances = self.allowances;
            let size = tokio::task::spawn_blocking(move || {
                let estimate =
                    estimate_input_tokens(provider.as_ref(), &req, EstimationEncoding::Auto)
                        .map_err(|e| {
                            if limit.is_some() {
                                decisions::incompatible()
                            } else {
                                e
                            }
                        })?;
                if limit.is_some() {
                    validate_portable(&req, estimate.omitted_media)?;
                }
                let add = |n: u64, allowance: Option<u64>| {
                    if n == 0 {
                        Some(0)
                    } else {
                        n.checked_mul(allowance?)
                    }
                };
                let input = add(estimate.omitted_media, allowances.0)
                    .and_then(|m| estimate.estimated_input_tokens.checked_add(m))
                    .and_then(|n| n.checked_add(add(estimate.omitted_opaque_fields, allowances.1)?))
                    .ok_or_else(|| {
                        if limit.is_some() {
                            decisions::incompatible()
                        } else {
                            decisions::exhausted("unbounded media or opaque token estimate")
                        }
                    })?;
                if limit.is_some_and(|n| input > n) {
                    return Err(decisions::incompatible());
                }
                Ok(provider
                    .max_output_tokens()
                    .and_then(|output| input.checked_add(u64::from(output)))
                    .and_then(|n| n.checked_mul(u64::from(wires?))))
            });
            tokio::select! {biased; _=cancel.cancelled()=>return Err(ModelError::cancelled()),r=size=>r.map_err(|_|ambiguous())??}
        } else {
            None
        };
        self.reserve("generation", wires, cost, cancel).await
    }
}
// Only a projection which can preserve every protected block is routable.
// Opaque and provider-specific fields are conservatively refused, not dropped.
fn validate_portable(req: &GenerationRequest, translated_images: u64) -> Result<(), ModelError> {
    fn images(b: &ContentBlock) -> Result<u64, ModelError> {
        match b {
            ContentBlock::Image { .. } => Ok(1),
            ContentBlock::Text { .. }
            | ContentBlock::Json { .. }
            | ContentBlock::ToolCall { .. } => Ok(0),
            ContentBlock::Annotated {
                block,
                id: None,
                annotations,
                replay,
            } if replay.is_empty() && annotations.is_empty() => images(block),
            _ => Err(decisions::incompatible()),
        }
    }
    let mut count = 0;
    for b in req.history.entries.iter().flat_map(|e| e.message.content()) {
        count += images(b)?;
    }
    if translated_images != count {
        Err(decisions::incompatible())
    } else {
        Ok(())
    }
}
struct CheckedCompactor {
    dispatch: Arc<Dispatch>,
    inner: Arc<dyn Compactor>,
}
#[async_trait::async_trait]
impl Compactor for CheckedCompactor {
    fn revision(&self) -> &str {
        self.inner.revision()
    }
    async fn compact(
        &self,
        input: CompactionInput<'_>,
        cancel: CancellationToken,
    ) -> Result<String, ModelError> {
        self.compact_checked(input, cancel)
            .await
            .map_err(|error| diagnostics::at(error, FailurePhase::Compaction))
    }
}
impl CheckedCompactor {
    async fn compact_checked(
        &self,
        input: CompactionInput<'_>,
        cancel: CancellationToken,
    ) -> Result<String, ModelError> {
        let d = &self.dispatch;
        let p = &d.policy;
        let b = decisions::Boundary {
            session: &d.session,
            workflow: &d.workflow,
            store: d.store.as_ref(),
            turn: &d.turn,
            cancel: &cancel,
        };
        for l in &p.layers {
            let c = b.context(l, d.turn.working_set().ok_or_else(problem)?);
            p.invoke(&cancel, l.implementation.before_compact(&c, &input))
                .await
                .map_err(|_| decisions::policy_error("before_compact"))?;
        }
        let tokens = if p.limits.token_budget.is_some() {
            self.inner.token_reservation(&input)?
        } else {
            None
        };
        d.reserve(
            "compaction",
            self.inner.max_wire_attempts(),
            tokens,
            &cancel,
        )
        .await?;
        let summary = self
            .inner
            .compact(input, cancel.child_token())
            .await
            .map_err(|mut e| {
                e.retryable = false;
                e
            })?;
        for l in p.layers.iter().rev() {
            let c = b.context(l, d.turn.working_set().ok_or_else(problem)?);
            p.invoke(
                &cancel,
                l.implementation.validate_checkpoint(&c, &input, &summary),
            )
            .await
            .map_err(|_| decisions::policy_error("validate_checkpoint"))?;
        }
        Ok(summary)
    }
}
impl RuntimeActivities {
    pub(super) async fn dispatch_model(
        &self,
        p: &Reliability,
        ctx: &ActivityContext,
        i: &ModelStep,
        b: &decisions::Boundary<'_>,
        logical_model: &str,
    ) -> Result<LlmActivities, ModelError> {
        let s = &i.step;
        let t = b.turn;
        let r = t.durable.reliability.as_ref().ok_or_else(problem)?;
        let target = i
            .target
            .checked_sub(1)
            .map(|index| p.targets.get(index).ok_or_else(decisions::incompatible))
            .transpose()?;
        let alias = target.map_or("primary", |t| t.alias.as_str());
        let mut provider = target.map_or(&self.model.provider, |t| &t.provider).clone();
        if target.is_none() {
            validate_provider_model(provider.as_ref(), logical_model)?;
        } else if !provider.supports_checked_fallback()
            || provider.output_format() != self.model.provider.output_format()
        {
            return Err(decisions::incompatible());
        }
        if r.revisions
            .last()
            .is_some_and(|v| v.repair && v.plan == s.plan)
            && let Some(scoped) = provider.for_answer_repair()
        {
            provider = scoped;
        }
        let message = t.next_draft_id();
        let key = format!("{message}@{alias}");
        let mut cap = provider.max_output_tokens();
        let initial = cap;
        if let Some(saved) = r.output_caps.get(&key) {
            if let Some(c) = saved {
                cap = Some(*c);
            }
        } else {
            for l in &p.layers {
                let c = b.context(l, &r.state);
                match p
                    .invoke(
                        b.cancel,
                        l.implementation.before_provider_request(&c, alias, cap),
                    )
                    .await
                    .map_err(|_| decisions::policy_error("before_provider_request"))?
                {
                    None => {}
                    Some(n) if n > 0 && cap.is_some_and(|old| n <= old) => cap = Some(n),
                    _ => return Err(decisions::policy_error("invalid provider ceiling")),
                }
            }
            self.commit_decision(
                ctx,
                s,
                R::Provider {
                    message: message.clone(),
                    target: alias.into(),
                    cap: cap.filter(|_| cap != initial),
                },
            )
            .await
            .map_err(|_| ambiguous())?;
        }
        if cap != initial {
            provider = provider.capped(cap.ok_or_else(problem)?)?;
        }
        let d = Arc::new(Dispatch {
            logical_model: logical_model.into(),
            policy: p.clone(),
            store: self.tools.storage.clone(),
            session: s.scope.session.clone(),
            workflow: b.workflow.into(),
            owner: ctx.info().workflow_run_id.clone().ok_or_else(ambiguous)?,
            turn: t.clone(),
            attempt: format!(
                "{message}:{}:{}:{}",
                i.target,
                u8::from(i.stream_retry),
                u8::from(i.context_recovery)
            ),
            message,
            input_limit: target.map(|t| t.input_limit),
            allowances: self
                .model
                .context
                .settings()
                .map(|s| s.budget().omitted_token_allowances())
                .unwrap_or((None, None)),
        });
        let mut context = self.model.context.clone();
        context.wrap_compactor(|inner| {
            Arc::new(CheckedCompactor {
                dispatch: d.clone(),
                inner,
            })
        });
        Ok(LlmActivities {
            provider,
            storage: self.model.storage.clone(),
            context,
            multimodal_input: self.model.multimodal_input,
            dispatch: Some(d),
        })
    }
}
