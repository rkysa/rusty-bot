//! Deterministic, request-scoped stop state. A stop never cancels storage commits.

use crate::{ChatSessionWorkflow, TurnInput, TurnStopReason};
use serde::{Deserialize, Serialize};
use std::{
    future::Future,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use temporalio_sdk::{ActivityCancellationType, ActivityOptions, WorkflowContext};
use temporalio_workflow::{CancellableFuture, TimerResult};

const MAX_TIMEOUT_MS: u64 = 24 * 60 * 60 * 1000;

/// Limits a single admitted turn, not its time queued behind another turn.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TurnOptions {
    pub timeout: Option<Duration>,
}

impl TurnOptions {
    pub(super) fn timeout_ms(self) -> Result<Option<u64>, &'static str> {
        self.timeout
            .map(|duration| {
                // Round up so a positive timeout cannot disappear or fire early.
                let millis = duration.as_nanos().div_ceil(1_000_000);
                if millis == 0 || millis > u128::from(MAX_TIMEOUT_MS) {
                    return Err("turn timeout must be positive and at most 24 hours");
                }
                Ok(millis as u64)
            })
            .transpose()
    }
}

#[doc(hidden)]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TimedTurnInput {
    pub(super) request: TurnInput,
    pub(super) timeout_ms: u64,
}

pub(super) fn valid_timeout_ms(timeout_ms: u64) -> bool {
    (1..=MAX_TIMEOUT_MS).contains(&timeout_ms)
}

/// Acknowledgement from the Workflow, not an assertion that external work stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CancelTurnResult {
    /// The first stop reason (possibly a deadline that already elapsed) is recorded.
    Requested(TurnStopReason),
    /// No active turn has this ID. This does not cancel a queued or future request.
    NotActive,
    /// The terminal outcome is already being committed; it cannot be changed.
    Settling,
    /// This execution predates turn controls. Close and resume to start a new one.
    Unsupported,
}

pub(super) struct ActiveTurn {
    request_id: String,
    deadline: Option<SystemTime>,
    reason: Option<TurnStopReason>,
    settling: bool,
}

impl ActiveTurn {
    fn new(request_id: String, deadline: Option<SystemTime>) -> Self {
        Self {
            request_id,
            deadline,
            reason: None,
            settling: false,
        }
    }

    fn stop(&mut self, reason: TurnStopReason) {
        if self.reason.is_none() && !self.settling {
            self.reason = Some(reason);
        }
    }

    fn check_deadline(&mut self, now: Option<SystemTime>) {
        if self
            .deadline
            .is_some_and(|deadline| now.expect("Workflow time") >= deadline)
        {
            self.stop(TurnStopReason::DeadlineExceeded);
        }
    }

    pub(super) fn stop_requested(&self) -> bool {
        self.reason.is_some()
    }

    pub(super) fn cancel(&mut self, request_id: &str, now: Option<SystemTime>) -> CancelTurnResult {
        if self.request_id != request_id {
            return CancelTurnResult::NotActive;
        }
        // A repeated stop must not change the first reason, even during its commit.
        if self.settling {
            return self
                .reason
                .map_or(CancelTurnResult::Settling, CancelTurnResult::Requested);
        }
        self.check_deadline(now);
        self.stop(TurnStopReason::Cancelled);
        CancelTurnResult::Requested(self.reason.expect("stop reason recorded"))
    }
}

pub(super) fn time_ms(time: Option<SystemTime>) -> u64 {
    time.expect("Workflow time")
        .duration_since(UNIX_EPOCH)
        .expect("post-epoch Workflow time")
        .as_millis()
        .try_into()
        .expect("representable Workflow time")
}

pub(super) async fn run<T>(
    ctx: &WorkflowContext<ChatSessionWorkflow>,
    request_id: String,
    timeout_ms: Option<u64>,
    work: impl Future<Output = T>,
) -> T {
    let timeout = timeout_ms.map(Duration::from_millis);
    let deadline = timeout.map(|duration| ctx.workflow_time().expect("Workflow time") + duration);
    ctx.state_mut(|state| {
        state.active_turn = Some(ActiveTurn::new(request_id, deadline));
    });
    let Some(timeout) = timeout else {
        return work.await;
    };
    use futures::FutureExt;
    let timer = std::pin::pin!(ctx.timer(timeout));
    let mut work = std::pin::pin!(work.fuse());
    let mut timer = timer;
    temporalio_workflow::select! {
        fired = timer.as_mut() => {
            if fired == TimerResult::Fired {
                ctx.state_mut(|s| {
                    if let Some(turn) = &mut s.active_turn {
                        turn.stop(TurnStopReason::DeadlineExceeded);
                    }
                });
            }
            work.await
        },
        result = work.as_mut() => {
            timer.as_ref().get_ref().cancel();
            result
        },
    }
}

/// Refresh the time fence even if the work continuation wins a simultaneous wakeup.
pub(super) fn reason(ctx: &WorkflowContext<ChatSessionWorkflow>) -> Option<TurnStopReason> {
    let now = ctx.workflow_time();
    ctx.state_mut(|state| {
        let turn = state.active_turn.as_mut()?;
        turn.check_deadline(now);
        turn.reason
    })
}

/// There is no await between making this decision and scheduling the terminal commit.
pub(super) fn settle(ctx: &WorkflowContext<ChatSessionWorkflow>) -> Option<TurnStopReason> {
    let reason = reason(ctx);
    ctx.state_mut(|s| {
        if let Some(turn) = &mut s.active_turn {
            turn.settling = true;
        }
    });
    reason
}

/// No new I/O Activity is scheduled after the fence; replay of a legacy run keeps
/// the original options. Wait for an acknowledged tool result when one exists.
pub(super) fn work_options(
    ctx: &WorkflowContext<ChatSessionWorkflow>,
    mut opts: ActivityOptions,
) -> Option<ActivityOptions> {
    if reason(ctx).is_some() {
        return None;
    }
    if ctx.state(|s| s.active_turn.is_some()) {
        opts.cancellation_type = ActivityCancellationType::WaitCancellationCompleted;
        opts.heartbeat_timeout = Some(Duration::from_secs(5));
    }
    Some(opts)
}

/// Wrap only external work. Acknowledged storage operations are never cancelled
/// by this mechanism and must settle before the next turn is admitted.
pub(super) async fn wait_for_work<T>(
    ctx: &WorkflowContext<ChatSessionWorkflow>,
    work: impl CancellableFuture<Output = T>,
) -> T {
    if !ctx.state(|s| s.active_turn.is_some()) {
        return work.await;
    }
    use futures::FutureExt;
    let mut work = std::pin::pin!(work);
    temporalio_workflow::select! {
        result = work.as_mut() => result,
        stopped = ctx.wait_condition(|s| s.active_turn.as_ref().is_some_and(ActiveTurn::stop_requested)).fuse() => {
            if stopped.is_ok() {
                work.as_ref().get_ref().cancel();
            }
            work.await
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeout_rounds_up_and_rejects_out_of_range_values() {
        let timeout = |duration| {
            TurnOptions {
                timeout: Some(duration),
            }
            .timeout_ms()
        };
        assert_eq!(TurnOptions::default().timeout_ms(), Ok(None));
        assert_eq!(timeout(Duration::from_nanos(1)), Ok(Some(1)));
        assert_eq!(timeout(Duration::from_micros(1_001)), Ok(Some(2)));
        assert_eq!(
            timeout(Duration::from_millis(MAX_TIMEOUT_MS)),
            Ok(Some(MAX_TIMEOUT_MS))
        );
        assert!(timeout(Duration::ZERO).is_err());
        assert!(timeout(Duration::from_millis(MAX_TIMEOUT_MS) + Duration::from_nanos(1)).is_err());
        assert!(timeout(Duration::MAX).is_err());
    }

    #[test]
    fn only_the_matching_request_can_stop_and_first_reason_wins() {
        let now = UNIX_EPOCH + Duration::from_nanos(1);
        let deadline = now + Duration::from_millis(1);
        let mut turn = ActiveTurn::new("active".into(), Some(deadline));
        assert_eq!(
            turn.cancel("queued", Some(deadline)),
            CancelTurnResult::NotActive
        );
        assert!(!turn.stop_requested());
        turn.check_deadline(Some(deadline - Duration::from_nanos(1)));
        assert!(!turn.stop_requested());
        assert_eq!(
            turn.cancel("active", Some(now)),
            CancelTurnResult::Requested(TurnStopReason::Cancelled)
        );
        turn.check_deadline(Some(deadline));
        turn.settling = true;
        assert_eq!(
            turn.cancel("active", Some(deadline)),
            CancelTurnResult::Requested(TurnStopReason::Cancelled)
        );

        let mut turn = ActiveTurn::new("active".into(), Some(deadline));
        assert_eq!(
            turn.cancel("active", Some(deadline)),
            CancelTurnResult::Requested(TurnStopReason::DeadlineExceeded)
        );
        let mut turn = ActiveTurn::new("active".into(), None);
        turn.settling = true;
        assert_eq!(turn.cancel("active", None), CancelTurnResult::Settling);
        assert!(!turn.stop_requested());
    }
}
