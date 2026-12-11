//! Worker-only preparation and storage settlement. Workflow inputs and results
//! carry only positions, clocks, and response references, not private bodies.
use super::*;
use crate::runtime::interaction_workflow::{PrepareTools, PreparedTools, ResolveInteraction};
use rusty_bot_durable_tool::{
    MAX_PREPARED_ARGUMENT_BYTES, Preparation, PreparationContext, ToolPreparation, bounded_json,
};
use rusty_bot_session::{
    InteractionChange, InteractionOutcome, InteractionResolution, InteractionView,
    MAX_INTERACTION_WAITS,
};

impl RuntimeActivities {
    pub(in crate::runtime) async fn prepare_tools_inner(
        &self,
        ctx: &ActivityContext,
        work: PrepareTools,
        cancel: CancellationToken,
    ) -> Result<PreparedTools, ActivityError> {
        if !(1..=MAX_INTERACTION_WAITS + 1).contains(&work.round) {
            return Err(fault());
        }
        let slot = &work.slot;
        let s = &slot.step;
        let cfg = self.config(&s.scope.pin)?;
        let l = self.latest_for_settlement(ctx, &s.scope).await?;
        let t = l
            .turn
            .as_ref()
            .filter(|t| t.id == s.turn && t.result.is_none())
            .ok_or_else(fault)?;
        let call = t.planned_call(s.plan, slot.ordinal).ok_or_else(fault)?;
        let registry = &self.tools.registry;
        if !registry.interacting().contains(&call.name) {
            if work.round != 1 {
                return Err(fault());
            }
            return self
                .preflight_window(ctx, work.slot, &l, cancel)
                .await
                .map(PreparedTools::Batch);
        }
        let index = slot.index()?;
        if t.receipt(index).is_some() {
            return Ok(PreparedTools::Batch(vec![false]));
        }
        if t.durable.running.contains(&index) {
            return Err(fault());
        }
        if t.durable.allowed.contains(&index) {
            return Ok(PreparedTools::Batch(vec![true]));
        }
        let id = work.interaction_id(&l.workflow_id);
        if let Some(record) = id.as_ref().and_then(|id| t.durable.interactions.get(id)) {
            // Same owner/slot/round: a lost Activity acknowledgment must not ask again.
            return match record.view() {
                InteractionView::Pending { deadline_ms, .. } => {
                    Ok(PreparedTools::Waiting { deadline_ms })
                }
                _ => Err(fault()),
            };
        }
        let plan = t.steps.get(s.plan).ok_or_else(fault)?;
        let advertised = discovery::visible(cfg, registry.specs(), &l.discovered_tools, t, s.plan);
        let gate = EffectGate {
            config: cfg,
            step: s,
            latest: &l,
            turn: t,
            cancel: &cancel,
        };
        let mut input = self.tool_input(s, call.clone(), l.workspace.clone());
        let observation = |output| {
            self.record(
                ctx,
                s,
                slot.ordinal,
                call.clone(),
                (output, ReceiptFacts::Observation),
                None,
            )
        };
        if !advertised.iter().any(|spec| spec.name == call.name)
            || t.durable.reliability.as_ref().is_some_and(|r| {
                !r.requests
                    .get(&plan.id)
                    .is_some_and(|p| p.tools.contains(&call.name))
            })
        {
            observation(ToolOutput::safe_error(
                "Tool is not advertised; use discover_tools for deferred tools",
            ))
            .await?;
            return Ok(PreparedTools::Batch(vec![false]));
        }
        let (arguments, state) = if work.round == 1 {
            if let Some(reason) = registry.invalid_arguments(&input) {
                self.record(
                    ctx,
                    s,
                    slot.ordinal,
                    call.clone(),
                    (
                        ToolOutput::safe_error(&reason),
                        ReceiptFacts::InvalidArguments,
                    ),
                    None,
                )
                .await?;
                return Ok(PreparedTools::Batch(vec![false]));
            }
            if let Some(reason) = self.check_tool_gate(gate, &mut input, false).await? {
                observation(ToolOutput::safe_error(&reason)).await?;
                return Ok(PreparedTools::Batch(vec![false]));
            }
            (input.call.arguments.clone(), Preparation::Start)
        } else {
            let prev = InteractionId::for_slot(
                &l.workflow_id,
                s.turn,
                s.plan,
                slot.ordinal,
                work.round - 1,
            );
            let (original, checkpoint, reply) = t
                .durable
                .interactions
                .get(&prev)
                .and_then(|record| record.continuation())
                .ok_or_else(fault)?;
            input.call.arguments = original.clone();
            (original.clone(), Preparation::Resume { checkpoint, reply })
        };
        if !bounded_json(&arguments, MAX_PREPARED_ARGUMENT_BYTES) {
            observation(ToolOutput::safe_error(
                "Tool preparation input exceeds its size limit",
            ))
            .await?;
            return Ok(PreparedTools::Batch(vec![false]));
        }
        let tool = registry.interactive_tool(&input).ok_or_else(fault)?;
        let prep_context = PreparationContext {
            session_id: s.scope.session.clone(),
            turn_id: s.turn,
            call_id: call.id.clone(),
            cancellation: cancel.child_token(),
        };
        let _cancel_on_drop = prep_context.cancellation.clone().drop_guard();
        let work_result = std::panic::AssertUnwindSafe(async {
            tool.prepare(&arguments, state, &prep_context).await
        });
        use futures::FutureExt;
        let preparation = tokio::time::timeout(
            Duration::from_millis(work.timeout_ms),
            work_result.catch_unwind(),
        )
        .await;
        match preparation {
            Ok(Ok(Ok(ToolPreparation::Wait {
                request,
                checkpoint,
            }))) => {
                if let Some(id) = id
                    && t.durable.interactions.can_open_more()
                    && request.validate().is_ok()
                    && crate::tools::reply_validator(request.reply_schema()).is_ok()
                    && bounded_json(
                        &checkpoint,
                        rusty_bot_durable_tool::MAX_INTERACTION_CHECKPOINT_BYTES,
                    )
                    && let Some(deadline_ms) = work.started_ms.checked_add(request.timeout_ms())
                {
                    self.write_interaction(
                        ctx,
                        &s.scope,
                        InteractionChange::Open {
                            id,
                            started_ms: work.started_ms,
                            request,
                            arguments,
                            checkpoint,
                        },
                    )
                    .await?;
                    return Ok(PreparedTools::Waiting { deadline_ms });
                }
                observation(ToolOutput::safe_error(
                    "Tool cannot open another valid interaction",
                ))
                .await?;
            }
            Ok(Ok(Ok(ToolPreparation::Complete { output }))) => {
                let presented = self
                    .present_result(gate, call, output, Presentation::Observation)
                    .await;
                observation(presented).await?;
            }
            Ok(Ok(Ok(ToolPreparation::Ready { arguments }))) => {
                input.call.arguments = arguments;
                let denied = if !bounded_json(&input.call.arguments, MAX_PREPARED_ARGUMENT_BYTES) {
                    Some("Prepared arguments exceed their size limit".into())
                } else if let Some(reason) = registry.invalid_arguments(&input) {
                    Some(reason)
                } else {
                    self.check_tool_gate(gate, &mut input, true).await?
                };
                if let Some(reason) = denied {
                    observation(ToolOutput::safe_error(&reason)).await?;
                } else if let Some(reliability) = &t.durable.reliability {
                    let key = registry.operation_key(&input).map_err(|_| fault())?;
                    if key
                        .as_ref()
                        .is_some_and(|key| reliability.operation_keys.contains_key(key))
                    {
                        observation(ToolOutput::safe_error(
                            "Operation already admitted; use the original receipt",
                        ))
                        .await?;
                    } else {
                        // Store the exact prepared arguments, even if unchanged. This is
                        // evidence that the slot passed preparation, not just an ordinary Allow.
                        self.write_preparation(
                            ctx,
                            &s.scope,
                            D::Reliability {
                                turn: s.turn,
                                change: Box::new(R::AdmitTool {
                                    plan: s.plan,
                                    ordinal: slot.ordinal,
                                    arguments: Some(input.call.arguments),
                                    key,
                                }),
                            },
                        )
                        .await?;
                        return Ok(PreparedTools::Batch(vec![true]));
                    }
                } else {
                    self.write_preparation(
                        ctx,
                        &s.scope,
                        D::PreparedAllow {
                            turn: s.turn,
                            plan: s.plan,
                            ordinal: slot.ordinal,
                            arguments: Box::new(input.call.arguments),
                        },
                    )
                    .await?;
                    return Ok(PreparedTools::Batch(vec![true]));
                }
            }
            _ => observation(ToolOutput::safe_error("Tool preparation did not complete")).await?,
        }
        Ok(PreparedTools::Batch(vec![false]))
    }

    pub(in crate::runtime) async fn resolve_interaction_inner(
        &self,
        ctx: &ActivityContext,
        work: ResolveInteraction,
    ) -> Result<bool, ActivityError> {
        let slot = &work.slot;
        let s = &slot.step;
        let l = self.latest_for_settlement(ctx, &s.scope).await?;
        let t = l
            .turn
            .as_ref()
            .filter(|t| t.id == s.turn && t.result.is_none())
            .ok_or_else(fault)?;
        let call = t.planned_call(s.plan, slot.ordinal).ok_or_else(fault)?;
        if !(1..=MAX_INTERACTION_WAITS).contains(&work.round) {
            return Err(fault());
        }
        let expected =
            InteractionId::for_slot(&l.workflow_id, s.turn, s.plan, slot.ordinal, work.round);
        if expected != work.id || !self.tools.registry.interacting().contains(&call.name) {
            return Err(fault());
        }
        let record = t.durable.interactions.get(&work.id).ok_or_else(fault)?;
        if let InteractionResolution::Answer(key) = work.resolution {
            if record.answered_by(key) {
                return Ok(true);
            }
            let InteractionView::Pending { request, .. } = record.view() else {
                return Ok(false);
            };
            // SDK staging validates first; recheck before accepting a reference.
            if !record.staged_body(key).is_some_and(|body| {
                crate::tools::reply_validator(request.reply_schema())
                    .is_ok_and(|v| v.is_valid(body))
            }) {
                return Ok(false);
            }
        } else if !matches!(
            record.view(),
            InteractionView::Pending { .. }
                | InteractionView::Resolved {
                    outcome: InteractionOutcome::Expired
                }
        ) {
            return Err(fault());
        }
        self.write_interaction(
            ctx,
            &s.scope,
            InteractionChange::Resolve {
                id: work.id,
                now_ms: work.now_ms,
                resolution: work.resolution,
            },
        )
        .await?;
        if matches!(work.resolution, InteractionResolution::Expire)
            && t.receipt(slot.index()?).is_none()
        {
            self.record(
                ctx,
                s,
                slot.ordinal,
                call.clone(),
                (
                    ToolOutput::safe_error(
                        "Interaction expired without a reply; tool was not executed",
                    ),
                    ReceiptFacts::Observation,
                ),
                None,
            )
            .await?;
        }
        Ok(true)
    }

    async fn write_interaction(
        &self,
        ctx: &ActivityContext,
        scope: &Scope,
        change: InteractionChange,
    ) -> Result<(), ActivityError> {
        self.write_preparation(
            ctx,
            scope,
            D::Interaction {
                change: Box::new(change),
            },
        )
        .await
    }
    async fn write_preparation(
        &self,
        ctx: &ActivityContext,
        scope: &Scope,
        op: D,
    ) -> Result<(), ActivityError> {
        self.tools
            .storage
            .change_summary(
                &scope.session,
                SessionChange::Runtime {
                    run_id: ctx.info().workflow_run_id.clone().ok_or_else(fault)?,
                    op,
                },
            )
            .await
            .map(|_| ())
            .map_err(persistence::settlement_error)
    }
}
