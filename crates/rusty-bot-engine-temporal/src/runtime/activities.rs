use super::*;
use interaction_workflow::{PrepareTools, PreparedTools, ResolveInteraction};
use rusty_bot_session::RECOVERY_DRAFT_SEQUENCE_START;
#[activities]
impl RuntimeActivities {
    #[activity]
    pub async fn claim(
        self: Arc<Self>,
        ctx: ActivityContext,
        request: Claim,
    ) -> Result<String, ActivityError> {
        self.config(&request.pin)?;
        let input = request.input;
        let id = input.session_id.clone();
        let revision = request.pin;
        if input.multimodal_input != self.model.multimodal_input
            || input.context.as_ref() != self.model.context.settings()
            || input.tool_authorization.as_ref() != self.tools.registry.authorizer_revision()
        {
            return Err(fault());
        }
        let owner = ctx.info().workflow_run_id.clone().ok_or_else(fault)?;
        let settings = input.context.clone();
        self.tools
            .storage
            .claim_model(
                &id,
                settings.as_ref(),
                SessionChange::Runtime {
                    run_id: owner.clone(),
                    op: D::Claim {
                        revision,
                        claim: Box::new(input.claim(owner)),
                    },
                },
            )
            .await
            .map_err(persistence::storage_error)
    }
    #[activity]
    pub async fn admit(
        self: Arc<Self>,
        ctx: ActivityContext,
        i: Admission,
    ) -> Result<Result<AdmissionResult, String>, ActivityError> {
        let l = self.latest(&ctx, &i.scope).await?;
        let prior = self
            .tools
            .storage
            .read_request(&i.scope.session, &i.request)
            .await
            .map_err(persistence::storage_error)?;
        if let Some(t) = prior.turn.filter(|t| t.result.is_some()) {
            return Ok(Ok(AdmissionResult {
                turn: t.id,
                settled: true,
            }));
        }
        let c = CancellationToken::new();
        let _guard = c.clone().drop_guard();
        if self
            .tools
            .registry
            .validate_workspace(
                &self.validation(l.workspace),
                c,
                self.tools.resolver.as_deref(),
            )
            .await
            .is_err()
        {
            return Ok(Err("workspace validation failed".into()));
        }
        self.write(
            &ctx,
            &i.scope,
            D::Begin {
                request: i.request.clone(),
            },
        )
        .await?;
        let t = self
            .tools
            .storage
            .read_request(&i.scope.session, &i.request)
            .await
            .map_err(persistence::storage_error)?
            .turn
            .ok_or_else(fault)?;
        Ok(Ok(AdmissionResult {
            turn: t.id,
            settled: t.result.is_some(),
        }))
    }
    #[activity]
    pub async fn admit_bounded(
        self: Arc<Self>,
        ctx: ActivityContext,
        i: BoundedAdmission,
    ) -> Result<Result<AdmissionResult, AdmissionError>, ActivityError> {
        use rusty_bot_session::QueuedRequest;
        let latest = self.latest(&ctx, &i.scope).await?;
        let read = || async {
            self.tools.storage.read_request(&i.scope.session, &i.request).await
                .map_err(persistence::storage_error)
        };
        let prior = read().await?;
        if let Some(turn) = prior.turn {
            return Ok(Ok(AdmissionResult { turn: turn.id, settled: turn.result.is_some() }));
        }
        match prior.queued {
            Some(QueuedRequest::NeverStarted(reason)) => return Ok(Err(reason.into())),
            Some(QueuedRequest::Waiting { .. }) => {},
            None => return Ok(Err(AdmissionError::ExecutionNotReady)),
        }
        let cancel = CancellationToken::new();
        let _guard = cancel.clone().drop_guard();
        if self.tools.registry.validate_workspace(
            &self.validation(latest.workspace), cancel, self.tools.resolver.as_deref(),
        ).await.is_err() {
            return Ok(Err(AdmissionError::WorkspaceUnavailable));
        }
        self.write(&ctx, &i.scope, D::BeginBounded {
            request: i.request.clone(), now_ms: request_status::now_ms(), timeout_ms: i.timeout_ms,
        }).await?;
        let current = read().await?;
        if let Some(turn) = current.turn {
            return Ok(Ok(AdmissionResult { turn: turn.id, settled: turn.result.is_some() }));
        }
        match current.queued {
            Some(QueuedRequest::NeverStarted(reason)) => Ok(Err(reason.into())),
            _ => Err(fault()),
        }
    }
    #[activity]
    pub async fn generate_step(
        self: Arc<Self>,
        ctx: ActivityContext,
        i: ModelStep,
    ) -> Result<Result<Generation, ModelError>, ActivityError> {
        let cancel = CancellationToken::new();
        activity_work::run(
            &ctx,
            cancel.clone(),
            async { self.generate_inner(&ctx, i, cancel).await },
            activity_work::OnCancel::DropWork,
        )
        .await
    }
    #[activity]
    pub async fn preflight(
        self: Arc<Self>,
        ctx: ActivityContext,
        slot: Slot,
    ) -> Result<Vec<bool>, ActivityError> {
        let cancel = CancellationToken::new();
        activity_work::run(
            &ctx,
            cancel.clone(),
            self.preflight_inner(&ctx, slot, cancel),
            activity_work::OnCancel::DropWork,
        )
        .await
    }
    #[activity]
    pub async fn prepare_tools(
        self: Arc<Self>, ctx: ActivityContext, input: PrepareTools,
    ) -> Result<PreparedTools, ActivityError> {
        let cancel = CancellationToken::new();
        activity_work::run(&ctx, cancel.clone(), self.prepare_tools_inner(&ctx, input, cancel), activity_work::OnCancel::DropWork).await
    }
    #[activity]
    pub async fn resolve_interaction(
        self: Arc<Self>, ctx: ActivityContext, input: ResolveInteraction,
    ) -> Result<bool, ActivityError> {
        self.resolve_interaction_inner(&ctx, input).await
    }
    #[activity]
    pub async fn effect(
        self: Arc<Self>,
        ctx: ActivityContext,
        slot: Slot,
    ) -> Result<(), ActivityError> {
        let cancel = CancellationToken::new();
        activity_work::run(
            &ctx,
            cancel.clone(),
            self.effect_inner(&ctx, slot, cancel, None),
            activity_work::OnCancel::KeepAcknowledged,
        )
        .await
    }
    /// Never retry this Activity: only its in-memory receipt write may retry.
    #[activity]
    pub async fn guarded_effect(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: GuardedEffect,
    ) -> Result<(), ActivityError> {
        let (receipt, phase) = crate::settlement::ReceiptStatus::new();
        let cancel = CancellationToken::new();
        let budget = if input.timeout_ms == 0 {
            Duration::from_secs(24 * 60 * 60)
        } else {
            Duration::from_millis(input.timeout_ms)
        };
        activity_work::run_effect(
            &ctx,
            cancel.clone(),
            self.effect_inner(&ctx, input.slot, cancel, Some(receipt)),
            budget,
            phase,
        )
        .await
    }
    #[activity]
    pub async fn has_receipt(
        self: Arc<Self>,
        ctx: ActivityContext,
        slot: Slot,
    ) -> Result<bool, ActivityError> {
        self.check_receipt(&ctx, slot, false).await
    }
    #[activity]
    pub async fn guarded_has_receipt(
        self: Arc<Self>,
        ctx: ActivityContext,
        slot: Slot,
    ) -> Result<bool, ActivityError> {
        self.check_receipt(&ctx, slot, true).await
    }
    async fn check_receipt(
        &self,
        ctx: &ActivityContext,
        slot: Slot,
        guarded: bool,
    ) -> Result<bool, ActivityError> {
        let l = if guarded {
            self.latest_for_settlement(ctx, &slot.step.scope).await?
        } else {
            self.latest(ctx, &slot.step.scope).await?
        };
        let t = l
            .turn
            .filter(|t| t.id == slot.step.turn)
            .ok_or_else(fault)?;
        Ok(t.receipt(slot.index()?).is_some())
    }
    #[activity]
    pub async fn finish(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: (Step, Settlement),
    ) -> Result<(), ActivityError> {
        self.finish_inner(&ctx, input, false).await
    }
    #[activity]
    pub async fn guarded_finish(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: (Step, Settlement),
    ) -> Result<(), ActivityError> {
        self.finish_inner(&ctx, input, true).await
    }
    async fn finish_inner(
        &self,
        ctx: &ActivityContext,
        input: (Step, Settlement),
        guarded: bool,
    ) -> Result<(), ActivityError> {
        let (s, outcome) = input;
        let l = if guarded {
            self.latest_for_settlement(ctx, &s.scope).await?
        } else {
            self.latest(ctx, &s.scope).await?
        };
        let t = l.turn.filter(|t| t.id == s.turn).ok_or_else(fault)?;
        if t.result.is_some() {
            return Ok(());
        }
        let run_id = ctx.info().workflow_run_id.clone().ok_or_else(fault)?;
        let turn_id = t.id;
        let change = match outcome {
            Settlement::Stopped(reason) => SessionChange::Runtime {
                run_id,
                op: D::Stop {
                    turn: turn_id,
                    reason,
                },
            },
            Settlement::TypedFailure { error, target } => {
                let p = self
                    .config(&s.scope.pin)?
                    .reliability
                    .as_ref()
                    .ok_or_else(fault)?;
                let alias = target.and_then(|index| {
                    if index == 0 {
                        Some("primary")
                    } else {
                        p.targets.get(index - 1).map(|t| t.alias.as_str())
                    }
                });
                let error = diagnostics::describe(error, &t, s.plan, alias, &p.limits);
                SessionChange::Runtime {
                    run_id,
                    op: D::Reliability {
                        turn: turn_id,
                        change: Box::new(R::Fail { error }),
                    },
                }
            }
            Settlement::Failed(message) => SessionChange::Finish {
                run_id,
                turn_id,
                result: Err(message),
            },
            Settlement::Final => {
                let mut response = t.durable.candidate.ok_or_else(fault)?;
                response.id = format!("turn:{turn_id}:assistant");
                response.turn_id = Some(turn_id);
                SessionChange::FinishResponse {
                    run_id,
                    turn_id,
                    response: Box::new(response),
                }
            }
        };
        self.tools
            .storage
            .change_summary(&s.scope.session, change)
            .await
            .map(|_| ())
            .map_err(if guarded { persistence::settlement_error } else { persistence::storage_error })
    }
}
impl RuntimeActivities {
    async fn generate_inner(
        &self,
        ctx: &ActivityContext,
        i: ModelStep,
        cancel: CancellationToken,
    ) -> Result<Result<Generation, ModelError>, ActivityError> {
        let s = &i.step;
        let l = self.latest(ctx, &s.scope).await?;
        let owner = l.owner_run.ok_or_else(fault)?;
        let config = self.config(&s.scope.pin)?;
        let mut turn = l
            .turn
            .filter(|t| t.id == s.turn && t.result.is_none() && t.steps.len() == s.plan)
            .ok_or_else(fault)?;
        let message = turn.next_draft_id();
        let store = &self.tools.storage;
        let id = &s.scope.session;
        if self
            .tools
            .registry
            .validate_workspace(
                &self.validation(l.workspace),
                cancel.clone(),
                self.tools.resolver.as_deref(),
            )
            .await
            .is_err()
        {
            return Ok(Err(problem()));
        }
        store
            .change_summary(
                id,
                SessionChange::BeginDraft {
                    run_id: owner.clone(),
                    turn_id: s.turn,
                    message_id: message.clone(),
                },
            )
            .await
            .map_err(persistence::storage_error)?;
        if let Some(hooks) = &config.hooks
            && !turn.durable.model_context.contains_key(&message)
        {
            let preamble = match guarded(hooks.model_context(&turn)).await {
                Ok(p) => p,
                Err(_) => return Ok(Err(problem())),
            };
            self.write(
                ctx,
                &s.scope,
                D::Context {
                    turn: s.turn,
                    message: message.clone(),
                    preamble,
                },
            )
            .await?;
        }
        let mut tools = discovery::visible(
            config,
            self.tools.registry.specs(),
            &l.discovered_tools,
            &turn,
            s.plan,
        );
        let reliability = config.reliability.as_ref();
        let mut selected = None;
        if let Some(p) = reliability {
            let b = decisions::Boundary {
                session: id,
                workflow: &l.workflow_id,
                store: store.as_ref(),
                turn: &turn,
                cancel: &cancel,
            };
            let policy = match p
                .request(&b, &message, tools.iter().map(|t| t.name.clone()).collect())
                .await
            {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            tools.retain(|t| policy.tools.contains(&t.name));
            self.commit_decision(
                ctx,
                s,
                R::Request {
                    message: message.clone(),
                    policy,
                },
            )
            .await?;
            turn = self.latest(ctx, &s.scope).await?.turn.ok_or_else(fault)?;
            let b = decisions::Boundary {
                session: id,
                workflow: &l.workflow_id,
                store: store.as_ref(),
                turn: &turn,
                cancel: &cancel,
            };
            selected = match self.dispatch_model(p, ctx, &i, &b, &l.model).await {
                Ok(v) => Some(v),
                Err(e) => return Ok(Err(e)),
            };
        }
        let boundary = decisions::Boundary {
            session: id,
            workflow: &l.workflow_id,
            store: store.as_ref(),
            turn: &turn,
            cancel: &cancel,
        };
        let llm = selected.as_ref().unwrap_or(&self.model);
        let alias = reliability
            .and_then(|p| i.target.checked_sub(1).and_then(|j| p.targets.get(j)))
            .map_or("primary", |t| t.alias.as_str());
        let model = l.model;
        let settings = l.context;
        let mut progress = self.model.progress_target(ctx, id.clone(), s.turn);
        progress.storage_only = true;
        progress.sequence_base = if i.context_recovery {
            RECOVERY_DRAFT_SEQUENCE_START
        } else {
            0
        } + if i.stream_retry {
            STREAM_RETRY_SEQUENCE
        } else {
            0
        };
        let base = progress.sequence_base;
        let result = if let Some(settings) = settings {
            let reference = GenerateReference {
                session_id: id.clone(),
                turn_id: s.turn,
                model,
                message_id: message.clone(),
                settings: settings.clone(),
                tools,
            };
            if settings.is_adaptive() {
                match llm
                    .attempt_adaptive_step(
                        AdaptiveStepInput {
                            reference,
                            attempt: if i.context_recovery {
                                adaptive_generation::Attempt::Recovery
                            } else {
                                adaptive_generation::Attempt::Initial
                            },
                        },
                        &owner,
                        cancel.child_token(),
                        Some(progress),
                    )
                    .await
                {
                    Ok(AdaptiveStepResult::Completed(entry)) => Ok(*entry),
                    Ok(AdaptiveStepResult::NeedsRecovery {
                        reason,
                        rejected_input_tokens,
                        response,
                    }) => {
                        if let Some(p) = reliability {
                            let e = ModelError::new(
                                ModelErrorKind::ContextOverflow,
                                "smaller model projection required",
                                false,
                            );
                            if p.recovery(&boundary, &e, alias, Recovery::Compact).await
                                != Recovery::Compact
                            {
                                return Ok(Err(e));
                            }
                        }
                        store
                            .change_summary(
                                id,
                                SessionChange::RecordContextRecovery {
                                    run_id: owner,
                                    turn_id: s.turn,
                                    message_id: message,
                                    reason,
                                    rejected_input_tokens,
                                    response,
                                },
                            )
                            .await
                            .map_err(persistence::storage_error)?;
                        return Ok(Ok(Generation::RecoverContext));
                    }
                    Err(e) => Err(e),
                }
            } else {
                llm.generate_referenced(reference, &owner, cancel.child_token(), Some(progress))
                    .await
            }
        } else {
            llm.generate_stored_step(
                GenerateStoredInput {
                    session_id: id.clone(),
                    turn_id: s.turn,
                    model,
                    message_id: message.clone(),
                    tools,
                },
                &owner,
                cancel.child_token(),
                Some(progress),
            )
            .await
        };
        if cancel.is_cancelled() {
            return Ok(Err(ModelError::cancelled()));
        }
        let mut response = match result {
            Ok(r) => r,
            Err(e) if !i.stream_retry && e.is_interrupted_stream() => {
                if let Some(p) = reliability
                    && p.recovery(&boundary, &e, alias, Recovery::RetryStream)
                        .await
                        != Recovery::RetryStream
                {
                    return Ok(Err(e));
                }
                self.write(
                    ctx,
                    &s.scope,
                    D::Interrupt {
                        turn: s.turn,
                        message,
                        sequence_base: base + STREAM_RETRY_SEQUENCE,
                    },
                )
                .await?;
                return Ok(Ok(Generation::RetryStream));
            }
            Err(mut e) => {
                if let Some(p) = reliability {
                    let next = p.next_target(i.target, &e);
                    let suggested = if next.is_some() {
                        Recovery::NextTarget
                    } else {
                        Recovery::Stop
                    };
                    if p.recovery(&boundary, &e, alias, suggested).await == Recovery::NextTarget
                        && let Some(index) = next
                    {
                        return Ok(Ok(Generation::RouteTo(index)));
                    }
                }
                e.message = EventPreview::text(&e.message).text;
                e.provider_request_id = e.provider_request_id.map(|s| EventPreview::text(&s).text);
                e.provider_code = e.provider_code.map(|s| EventPreview::text(&s).text);
                return Ok(Err(e));
            }
        };
        let count = match executable_call_count(&response, i.max_calls) {
            Ok(n) => n,
            Err(e) => {
                return Ok(Err(if reliability.is_some() {
                    diagnostics::at(e, FailurePhase::Validation)
                } else {
                    e
                }));
            }
        };
        if let Some(p) = reliability {
            for layer in p.layers.iter().rev() {
                let c = boundary.context(layer, turn.working_set().ok_or_else(fault)?);
                if p.invoke(&cancel, layer.implementation.after_model(&c, &response))
                    .await
                    .is_err()
                {
                    return Ok(Err(decisions::policy_error("after_model")));
                }
            }
        }
        if count > 0 {
            if turn.durable.reliability.as_ref().is_some_and(|r| {
                r.revisions
                    .last()
                    .is_some_and(|v| v.repair && v.plan == s.plan)
            }) {
                return Ok(Err(ModelError::new(
                    ModelErrorKind::Protocol,
                    "structured repair returned a tool plan",
                    false,
                )
                .with_cause(Cause::InvalidOutput)));
            }
            if let Some(p) = reliability
                && let Err(e) = p.check_tools(&turn, &response)
            {
                return Ok(Err(e));
            }
            response.turn_id = Some(s.turn);
            store
                .change_summary(
                    id,
                    SessionChange::AppendStep {
                        run_id: owner,
                        turn_id: s.turn,
                        entry: Box::new(response),
                    },
                )
                .await
                .map_err(persistence::storage_error)?;
            Ok(Ok(Generation::Plan(count)))
        } else {
            let format = self.model.provider.output_format();
            if !matches!(format, rusty_bot_providers::OutputFormat::Text)
                && let Err(error) =
                    rusty_bot_providers::parse_structured::<serde_json::Value>(format, &response)
            {
                if let Some(p) = reliability
                    && p.limits.repair_json
                    && decisions::repairable(&response)
                {
                    return self.revise(ctx,s,&turn,response,("Return one JSON value matching the requested output schema. Do not call tools.".into(),true),p).await;
                }
                return Ok(Err(if reliability.is_some() {
                    error.with_cause(Cause::InvalidOutput)
                } else {
                    error
                }));
            }
            if let Some(p) = reliability {
                if response.generation.as_ref().and_then(|m|m.finish_reason.as_ref()).is_some_and(|f| f != &FinishReason::Stop) || response.message.content().iter().any(|b| matches!(b,ContentBlock::Refusal { .. }) || matches!(b,ContentBlock::Annotated { block,.. } if matches!(block.as_ref(),ContentBlock::Refusal{..}))) { return Ok(Err(decisions::incomplete("provider did not produce a complete final answer"))); }
                match p.terminal(&boundary, &response).await {
                    Ok(Completion::Accept) => {}
                    Ok(Completion::Continue(feedback)) => {
                        return self
                            .revise(ctx, s, &turn, response, (feedback, false), p)
                            .await;
                    }
                    Ok(Completion::Fail(reason)) => return Ok(Err(decisions::incomplete(&reason))),
                    Err(e) => return Ok(Err(e)),
                }
            }
            if let Some(h) = &config.hooks
                && guarded(h.settle(&response)).await.is_err()
            {
                return Ok(Err(problem()));
            }
            self.write(
                ctx,
                &s.scope,
                D::Candidate {
                    turn: s.turn,
                    message,
                    response: Box::new(response),
                },
            )
            .await?;
            Ok(Ok(Generation::Final))
        }
    }
}
// Native adapters supply ToolCalls; custom providers may omit optional generation
// metadata. A parsed JSON argument is not evidence of a complete, unfiltered plan.
fn executable_call_count(entry: &HistoryEntry, max: usize) -> Result<usize, ModelError> {
    let n = entry.message.tool_calls().count();
    let finish = entry
        .generation
        .as_ref()
        .and_then(|g| g.finish_reason.as_ref());
    fn malformed(block: &ContentBlock) -> bool {
        match block {
            ContentBlock::InvalidToolCall { .. } => true,
            ContentBlock::Annotated { block, .. } => malformed(block),
            _ => false,
        }
    }
    // A malformed-only plan has zero executable calls. That does not make it a final answer.
    if entry.message.content().iter().any(malformed) {
        return Err(ModelError::new(
            ModelErrorKind::Protocol,
            "malformed tool plan was not executed",
            false,
        ));
    }
    if n == 0 {
        return if finish == Some(&FinishReason::ToolCalls) {
            Err(ModelError::protocol(
                "provider finished a tool plan without calls",
            ))
        } else {
            Ok(0)
        };
    }
    let invalid_block = entry.message.content().iter().any(|block| {
        let block = match block {
            ContentBlock::Annotated { block, .. } => block.as_ref(),
            other => other,
        };
        matches!(
            block,
            ContentBlock::Refusal { .. } | ContentBlock::InvalidToolCall { .. }
        )
    });
    if entry.status != MessageStatus::Completed
        || !matches!(finish, None | Some(FinishReason::ToolCalls))
        || invalid_block
    {
        return Err(ModelError::protocol(
            "incomplete or refused tool plan was not executed",
        ));
    }
    if max != 0 && n > max {
        return Err(ModelError::unsupported(
            "tool plan exceeds configured call limit",
        ));
    }
    Ok(n)
}

impl Slot {
    pub(super) fn index(&self) -> Result<usize, ActivityError> {
        self.step
            .plan
            .checked_add(1)
            .and_then(|v| v.checked_add(self.ordinal))
            .ok_or_else(fault)
    }
}

#[cfg(test)]
mod plan_tests {
    use super::*;
    #[test]
    fn dispatch_requires_an_unambiguous_complete_plan() {
        let call = ContentBlock::ToolCall {
            call: ToolInvocation {
                id: "a".into(),
                name: "read".into(),
                arguments: serde_json::json!({}),
            },
        };
        let mut entry = HistoryEntry::completed(
            "id",
            ConversationMessage::Assistant {
                content: vec![call.clone()],
            },
        );
        assert_eq!(executable_call_count(&entry, 0).unwrap(), 1); // optional metadata
        for reason in [
            FinishReason::Stop,
            FinishReason::Length,
            FinishReason::Refusal,
            FinishReason::Aborted,
            FinishReason::Error,
            FinishReason::Other,
        ] {
            entry.generation = Some(GenerationMetadata {
                finish_reason: Some(reason),
                ..Default::default()
            });
            assert!(executable_call_count(&entry, 0).is_err());
        }
        entry.generation.as_mut().unwrap().finish_reason = Some(FinishReason::ToolCalls);
        assert_eq!(executable_call_count(&entry, 1).unwrap(), 1);
        entry.message = ConversationMessage::Assistant {
            content: vec![
                call,
                ContentBlock::Refusal {
                    text: "filtered".into(),
                },
            ],
        };
        assert!(executable_call_count(&entry, 0).is_err());
        entry.message = ConversationMessage::assistant("missing call");
        assert!(executable_call_count(&entry, 0).is_err());
        entry.generation = None;
        entry.message = ConversationMessage::Assistant {
            content: vec![ContentBlock::InvalidToolCall {
                id: Some("x".into()),
                name: Some("read".into()),
                arguments_text: "{".into(),
                error: "incomplete".into(),
            }],
        };
        assert!(executable_call_count(&entry, 0).is_err());
    }
}
