use super::*;
use futures::future::join_all;

pub(in crate::runtime) async fn submit_inner(
    ctx: &WorkflowContext<ChatSessionWorkflow>,
    scope: Scope,
    i: Submission,
) -> Result<Reply, EngineError> {
    let admission = ctx
        .execute_activity(
            RuntimeActivities::admit,
            Admission {
                scope: scope.clone(),
                request: i.request.clone(),
            },
            storage_options(),
        )
        .await?;
    let admission = match admission {
        Ok(a) => a,
        Err(e) => return Ok(Reply::Rejected(e)),
    };
    execute_admitted(ctx, scope, admission).await
}

async fn execute_admitted(
    ctx: &WorkflowContext<ChatSessionWorkflow>,
    scope: Scope,
    admission: AdmissionResult,
) -> Result<Reply, EngineError> {
    if admission.settled {
        return Ok(Reply::Settled);
    }
    let mut step = Step {
        scope,
        turn: admission.turn,
        plan: 0,
    };
    let policy = ctx.state(|s| s.input.tool_policy.clone());
    let (timeout, bounded) = ctx.state(|s| (s.input.activity_timeout_ms, s.input.bounded_admission));
    // Preserve the command stream of already-recorded bounded turns. Unbounded
    // and legacy sessions keep their original activity names and options.
    let guarded = bounded && ctx.patched("rusty-bot-guarded-settlement-v1");
    let interactions = guarded && ctx.state(|s| s.input.interactions);
    let reliable = step.scope.pin.starts_with("agent-v3-");
    let mut failed_target = None;
    let outcome = 'rounds: loop {
        let mut target = 0usize;
        let mut context_recovery = false;
        let mut stream_retry = false;
        let count = loop {
            let Some(opts) = turn_control::work_options(ctx, activity_options(timeout)) else {
                break 'rounds Err(ModelError::cancelled());
            };
            match turn_control::wait_for_work(
                ctx,
                ctx.execute_activity(
                    RuntimeActivities::generate_step,
                    ModelStep {
                        step: step.clone(),
                        context_recovery,
                        stream_retry,
                        target,
                        max_calls: policy.max_calls_per_response,
                    },
                    opts,
                ),
            )
            .await
            {
                Ok(Ok(Generation::Final)) => break 'rounds Ok(()),
                Ok(Ok(Generation::Plan(n))) if n > 0 => break n,
                Ok(Ok(Generation::RecoverContext)) if !context_recovery => {
                    context_recovery = true;
                }
                Ok(Ok(Generation::RetryStream)) if !stream_retry => {
                    stream_retry = true;
                    turn_control::wait_for_work(ctx, ctx.timer(Duration::from_millis(250))).await;
                }
                Ok(Ok(Generation::Continue)) if reliable => continue 'rounds,
                Ok(Ok(Generation::RouteTo(next))) if reliable && next > target && next <= 8 => {
                    target = next;
                }
                Ok(Err(e)) => {
                    failed_target = Some(target);
                    break 'rounds Err(e);
                }
                _ => {
                    failed_target = Some(target);
                    let e = ModelError::new(
                        ModelErrorKind::Protocol,
                        "model activity did not acknowledge completion",
                        false,
                    );
                    break 'rounds Err(if reliable {
                        e.with_cause(Cause::MissingAcknowledgment)
                    } else {
                        e
                    });
                }
            }
        };
        let mut start = 0;
        while start < count {
            let slot = Slot { step: step.clone(), ordinal: start };
            let decisions = if interactions {
                Box::pin(interaction_workflow::prepare_window(ctx, slot, policy.validation_timeout_ms())).await.ok()
            } else {
                let Some(opts) = turn_control::work_options(ctx, activity_options(policy.validation_timeout_ms()))
                else { break 'rounds Err(ModelError::cancelled()); };
                turn_control::wait_for_work(ctx, ctx.execute_activity(RuntimeActivities::preflight, slot, opts)).await.ok()
            };
            let decisions = match decisions {
                Some(d) if !d.is_empty() && d.len() <= 32 && d.len() <= count - start => d,
                _ => {
                    let e = ModelError::new(
                        ModelErrorKind::Permission,
                        "tool preflight unavailable",
                        false,
                    );
                    break 'rounds Err(if reliable {
                        diagnostics::at(
                            e.with_cause(Cause::PolicyUnavailable),
                            FailurePhase::ToolGate,
                        )
                    } else {
                        e
                    });
                }
            };
            let len = decisions.len();
            let effects = decisions
                .into_iter()
                .enumerate()
                .filter(|(_, allow)| *allow)
                .map(|(j, _)| {
                    execute_slot(
                        ctx,
                        Slot {
                            step: step.clone(),
                            ordinal: start + j,
                        },
                        policy.timeout_ms,
                        guarded,
                    )
                });
            if join_all(effects).await.contains(&false) {
                let e = ModelError::new(
                    ModelErrorKind::Protocol,
                    "tool outcome uncertain; inspect stored receipts (not retried)",
                    false,
                );
                break 'rounds Err(if reliable {
                    e.with_cause(Cause::UncertainEffect)
                } else {
                    e
                });
            }
            start += len;
        }
        step.plan = step
            .plan
            .checked_add(1)
            .and_then(|p| p.checked_add(count))
            .ok_or("step index exhausted")?;
    };
    let reason = turn_control::settle(ctx);
    let terminal = match (reason, &outcome) {
        (Some(r), _) => Settlement::Stopped(r),
        (None, Ok(())) => Settlement::Final,
        (None, Err(e)) if reliable => Settlement::TypedFailure {
            error: e.clone(),
            target: failed_target,
        },
        (None, Err(e)) => Settlement::Failed(e.message.clone()),
    };
    if guarded {
        let mut opts = storage_options();
        opts.activity_id = Some(crate::settlement::activity_id(step.turn, SettlementStage::CommittingTurn, step.plan, 0, workflow_ms(ctx)));
        ctx.execute_activity(RuntimeActivities::guarded_finish, (step, terminal), opts)
            .await?;
    } else {
        ctx.execute_activity(RuntimeActivities::finish, (step, terminal), storage_options())
            .await?;
    }
    Ok(match (reason, outcome) {
        // Reliability callers read the committed envelope, just like a reconnecting client.
        (None, Err(e)) if !reliable => Reply::Failed(e),
        _ => Reply::Settled,
    })
}
async fn execute_slot(
    ctx: &WorkflowContext<ChatSessionWorkflow>,
    slot: Slot,
    timeout: u64,
    guarded: bool,
) -> bool {
    let id = |stage| crate::settlement::activity_id(slot.step.turn, stage, slot.step.plan, slot.ordinal, workflow_ms(ctx));
    let opts = if guarded {
        let mut opts = guarded_tool_options(timeout);
        opts.activity_id = Some(id(SettlementStage::SavingReceipt));
        opts
    } else {
        tool_activity_options(timeout)
    };
    let Some(opts) = turn_control::work_options(ctx, opts) else {
        return false;
    };
    let outcome = if guarded {
        turn_control::wait_for_work(ctx, ctx.execute_activity(
            RuntimeActivities::guarded_effect,
            GuardedEffect { slot: slot.clone(), timeout_ms: timeout },
            opts,
        )).await
    } else {
        turn_control::wait_for_work(ctx, ctx.execute_activity(RuntimeActivities::effect, slot.clone(), opts)).await
    };
    if outcome.is_ok() {
        return true;
    }
    // This is deliberately not cancellable by a turn stop and does not run a
    // tool. A failed storage read cannot establish the absence of a receipt.
    if guarded {
        let mut opts = storage_options();
        opts.activity_id = Some(id(SettlementStage::CheckingReceipt));
        ctx.execute_activity(RuntimeActivities::guarded_has_receipt, slot, opts)
            .await
            .unwrap_or(false)
    } else {
        ctx.execute_activity(RuntimeActivities::has_receipt, slot, activity_options(5_000))
            .await
            .unwrap_or(false)
    }
}
pub(crate) async fn submit(
    ctx: &mut WorkflowContext<ChatSessionWorkflow>,
    input: Submission,
) -> Result<Reply, EngineError> {
    if !rusty_bot_session::valid_content_request_id(&input.request)
        || input
            .timeout_ms
            .is_some_and(|n| !turn_control::valid_timeout_ms(n))
    {
        return Ok(Reply::Rejected("invalid submission".into()));
    }
    let Some(scope) = ctx.state(|s| {
        s.input.runtime_pin.clone().map(|pin| Scope {
            session: s.input.session_id.clone(),
            pin,
        })
    }) else {
        return Ok(Reply::Rejected(
            "session does not support staged requests".into(),
        ));
    };
    ctx.wait_condition(|s| s.ready && !s.snapshot.generating)
        .await?;
    if ctx.state(|s| s.snapshot.closing) {
        return Ok(Reply::Rejected("session is closing".into()));
    }
    if ctx.state(|s| s.rolling_over) {
        return Ok(Reply::Retry);
    }
    ctx.state_mut(|s| {
        s.snapshot.generating = true;
        s.generation += 1;
    });
    let bounded = ctx.state(|s| s.input.bounded_admission);
    let result = if bounded {
        submit_bounded(ctx, scope, input).await
    } else {
        turn_control::run(
            ctx,
            input.request.clone(),
            input.timeout_ms,
            submit_inner(ctx, scope, input),
        ).await
    };
    ctx.state_mut(|s| {
        s.snapshot.generating = false;
        s.generation += 1;
        if !bounded || matches!(&result, Ok(Reply::Settled | Reply::Failed(_))) {
            s.settled_turns += 1;
        }
        s.active_turn = None;
        s.interaction_wait = None;
    });
    result
}

async fn submit_bounded(
    ctx: &WorkflowContext<ChatSessionWorkflow>,
    scope: Scope,
    input: Submission,
) -> Result<Reply, EngineError> {
    let admitted = ctx.execute_activity(
        RuntimeActivities::admit_bounded,
        BoundedAdmission { scope: scope.clone(), request: input.request.clone(), timeout_ms: input.timeout_ms.unwrap_or(0) },
        storage_options(),
    ).await?;
    match admitted {
        Ok(admission) if admission.settled => Ok(Reply::Settled),
        Ok(admission) => turn_control::run(
            ctx, input.request, input.timeout_ms, execute_admitted(ctx, scope, admission),
        ).await,
        Err(error) => Ok(Reply::AdmissionRejected(error)),
    }
}
