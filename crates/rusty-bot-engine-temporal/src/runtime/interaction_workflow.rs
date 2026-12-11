//! Deterministic wait and reply arbitration. Only references cross Temporal.
use super::*;
use crate::turn_control::ActiveTurn;
use futures::FutureExt;
use rusty_bot_session::{InteractionResolution, MAX_INTERACTION_WAITS, ResponseKey};
use temporalio_workflow::{CancellableFuture, TimerResult};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PrepareTools {
    pub(super) slot: Slot,
    pub(super) started_ms: u64,
    pub(super) round: u8,
    pub(super) timeout_ms: u64,
}
impl PrepareTools {
    pub(super) fn interaction_id(&self, workflow_id: &str) -> Option<InteractionId> {
        (1..=MAX_INTERACTION_WAITS).contains(&self.round).then(|| {
            InteractionId::for_slot(
                workflow_id,
                self.slot.step.turn,
                self.slot.step.plan,
                self.slot.ordinal,
                self.round,
            )
        })
    }
}
#[derive(Debug, Serialize, Deserialize)]
pub enum PreparedTools {
    Batch(Vec<bool>),
    Waiting { deadline_ms: u64 },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResolveInteraction {
    pub(super) slot: Slot,
    pub(super) id: InteractionId,
    pub(super) round: u8,
    pub(super) now_ms: u64,
    pub(super) resolution: InteractionResolution,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InteractionReplyRef {
    pub(crate) id: InteractionId,
    pub(crate) key: ResponseKey,
}

pub(crate) struct InteractionWait {
    id: InteractionId,
    phase: WaitPhase,
}
enum WaitPhase {
    Preparing,
    Open(Option<ResponseKey>),
    Settling,
}

pub(crate) async fn respond(
    ctx: &mut WorkflowContext<ChatSessionWorkflow>,
    reply: InteractionReplyRef,
) -> EngineResult<()> {
    // An event can be read after commit but before Temporal sees the Activity
    // acknowledgment. Wait for the exact opening, never for a different round.
    let id = reply.id.clone();
    ctx.wait_condition(move |s| {
        s.interaction_wait
            .as_ref()
            .is_none_or(|w| w.id != id || !matches!(w.phase, WaitPhase::Preparing))
    })
    .await?;
    ctx.state_mut(|s| {
        if let Some(w) = &mut s.interaction_wait
            && w.id == reply.id
            && let WaitPhase::Open(candidate) = &mut w.phase
            && candidate.is_none()
        {
            *candidate = Some(reply.key);
        }
    });
    ctx.wait_condition(move |s| s.interaction_wait.as_ref().is_none_or(|w| w.id != reply.id))
        .await?;
    // This RPC doesn't say if this or a competing reply won. The client reads
    // the authoritative receipt, even after losing the Update acknowledgment.
    Ok(())
}

pub(super) async fn prepare_window(
    ctx: &WorkflowContext<ChatSessionWorkflow>,
    slot: Slot,
    timeout_ms: u64,
) -> EngineResult<Vec<bool>> {
    let budget_ms = timeout_ms.min(30_000);
    for round in 1..=MAX_INTERACTION_WAITS + 1 {
        let input = PrepareTools {
            slot: slot.clone(),
            started_ms: workflow_ms(ctx),
            round,
            timeout_ms: budget_ms,
        };
        let id = input.interaction_id(ctx.info().workflow_id());
        // Preparation is retryable but should not wedge a turn if code itself
        // repeatedly hangs. An opened wait can survive a lost acknowledgment.
        let opts =
            ActivityOptions::with_start_to_close_timeout(Duration::from_millis(budget_ms + 15_000))
                .heartbeat_timeout(Duration::from_secs(5))
                .retry_policy(
                    temporalio_common::RetryPolicy::builder()
                        .initial_interval(Duration::from_millis(250))
                        .maximum_attempts(3)
                        .build(),
                )
                .build();
        let Some(opts) = turn_control::work_options(ctx, opts) else {
            return Err("interaction stopped".into());
        };
        ctx.state_mut(|s| {
            s.interaction_wait = id.clone().map(|id| InteractionWait {
                id,
                phase: WaitPhase::Preparing,
            })
        });
        let result = turn_control::wait_for_work(
            ctx,
            ctx.execute_activity(RuntimeActivities::prepare_tools, input, opts),
        )
        .await?;
        match result {
            PreparedTools::Batch(batch) => {
                ctx.state_mut(|s| s.interaction_wait = None);
                return Ok(batch);
            }
            PreparedTools::Waiting { deadline_ms } => {
                let id = id.ok_or("tool interaction limit exceeded")?;
                let (resolution, now_ms) = wait_for_reply(ctx, deadline_ms).await?;
                let expired = matches!(resolution, InteractionResolution::Expire);
                if !ctx
                    .execute_activity(
                        RuntimeActivities::resolve_interaction,
                        ResolveInteraction {
                            slot: slot.clone(),
                            id,
                            round,
                            now_ms,
                            resolution,
                        },
                        storage_options(),
                    )
                    .await?
                {
                    return Err("staged interaction reply could not be verified".into());
                }
                ctx.state_mut(|s| s.interaction_wait = None);
                if expired {
                    return Ok(vec![false]);
                }
            }
        }
    }
    Err("tool interaction limit exceeded".into())
}

async fn wait_for_reply(
    ctx: &WorkflowContext<ChatSessionWorkflow>,
    deadline_ms: u64,
) -> EngineResult<(InteractionResolution, u64)> {
    if turn_control::reason(ctx).is_some() {
        return Err("interaction stopped".into());
    }
    ctx.state_mut(|s| {
        s.interaction_wait
            .as_mut()
            .expect("interaction is opening")
            .phase = WaitPhase::Open(None)
    });
    let mut now = workflow_ms(ctx);
    if now < deadline_ms {
        let timer = std::pin::pin!(ctx.timer(Duration::from_millis(deadline_ms - now)));
        let mut timer = timer;
        let timer_fired = temporalio_workflow::select! {
            result = timer.as_mut() => result == TimerResult::Fired,
            wake = ctx.wait_condition(|s| {
                s.active_turn.as_ref().is_some_and(ActiveTurn::stop_requested)
                    || s.interaction_wait.as_ref().is_some_and(|w| matches!(w.phase, WaitPhase::Open(Some(_))))
            }).fuse() => {
                timer.as_ref().get_ref().cancel();
                wake?;
                false
            }
        };
        now = workflow_ms(ctx);
        if timer_fired {
            now = now.max(deadline_ms);
        }
    }
    // Refresh both fences in the same Workflow activation as the decision.
    // No stop can cancel a resolution commit once it has been scheduled.
    let stopped = turn_control::reason(ctx).is_some();
    let candidate = ctx.state_mut(|s| {
        let w = s.interaction_wait.as_mut().expect("open interaction");
        match std::mem::replace(&mut w.phase, WaitPhase::Settling) {
            WaitPhase::Open(candidate) => candidate,
            _ => None,
        }
    });
    if stopped {
        return Err("interaction stopped".into());
    }
    let resolution = if now >= deadline_ms {
        InteractionResolution::Expire
    } else {
        InteractionResolution::Answer(candidate.ok_or("interaction did not receive a reply")?)
    };
    Ok((resolution, now))
}
