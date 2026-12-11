//! Worker-side cancellation delivery. The Workflow decides the terminal turn state.

use std::{future::Future, time::Duration};
use tokio::sync::watch;
use temporalio_sdk::activities::{ActivityContext, ActivityError};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy)]
pub(super) enum OnCancel {
    DropWork,
    /// Keep a definitive tool result if cooperative cleanup produces one quickly.
    KeepAcknowledged,
}

pub(super) async fn run<T>(
    ctx: &ActivityContext,
    cancel: CancellationToken,
    work: impl Future<Output = Result<T, ActivityError>>,
    on_cancel: OnCancel,
) -> Result<T, ActivityError> {
    let _cancel_on_drop = cancel.clone().drop_guard();
    let mut heartbeat = tokio::time::interval(Duration::from_secs(1));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let heartbeats = ctx.info().heartbeat_timeout.is_some();
    tokio::pin!(work);
    loop {
        tokio::select! {
            biased;
            _ = ctx.cancelled() => {
                cancel.cancel();
                if matches!(on_cancel, OnCancel::KeepAcknowledged)
                    && let Ok(Ok(output)) = tokio::time::timeout(Duration::from_secs(1), &mut work).await
                {
                    return Ok(output);
                }
                return Err(ActivityError::Cancelled { details: None });
            }
            result = &mut work => return result,
            _ = heartbeat.tick(), if heartbeats => { ctx.record_heartbeat(()).await?; }
        }
    }
}

/// A guarded effect has an execution budget, but its acknowledged receipt is
/// not execution. Keep polling it during a stop and heartbeat while it settles.
/// A lost worker can still lose an in-memory result; reconciliation must then
/// use the durable receipt or report uncertainty, never invoke the tool again.
pub(super) async fn run_effect<T>(
    ctx: &ActivityContext,
    cancel: CancellationToken,
    work: impl Future<Output = Result<T, ActivityError>>,
    budget: Duration,
    phase: watch::Receiver<Option<crate::settlement::ReceiptPhase>>,
) -> Result<T, ActivityError> {
    let _cancel_on_drop = cancel.clone().drop_guard();
    let stop = async {
        tokio::select! {
            _ = ctx.cancelled() => {},
            _ = tokio::time::sleep(budget) => {},
        }
    };
    run_effect_until(cancel, work, stop, phase, |phase| async move {
        ctx.record_heartbeat(phase).await?;
        Ok(())
    })
    .await
}

async fn run_effect_until<T, H>(
    cancel: CancellationToken,
    work: impl Future<Output = Result<T, ActivityError>>,
    stop: impl Future<Output = ()>,
    phase: watch::Receiver<Option<crate::settlement::ReceiptPhase>>,
    mut heartbeat: impl FnMut(Option<crate::settlement::ReceiptPhase>) -> H,
) -> Result<T, ActivityError>
where
    H: Future<Output = Result<(), ActivityError>>,
{
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let grace = tokio::time::sleep(Duration::ZERO);
    tokio::pin!(work, stop, grace);
    let mut stopped = false;
    loop {
        tokio::select! {
            biased;
            _ = &mut stop, if !stopped => {
                stopped = true;
                if phase.borrow().is_none() {
                    cancel.cancel();
                    grace.as_mut().reset(tokio::time::Instant::now() + Duration::from_secs(1));
                }
            }
            result = &mut work => return result,
            _ = &mut grace, if stopped && phase.borrow().is_none() => {
                return Err(ActivityError::Cancelled { details: None });
            }
            _ = interval.tick() => {
                let observed = *phase.borrow();
                heartbeat(observed).await?;
            }
        }
    }
}

#[cfg(test)]
mod guarded_tests {
    use super::*;
    use crate::settlement::ReceiptStatus;
    use tokio::sync::Notify;

    #[tokio::test]
    async fn pending_acknowledged_receipt_outlives_stop_grace() {
        let (receipt, phase) = ReceiptStatus::new();
        let finish = Notify::new();
        let observed = Notify::new();
        let stopped = CancellationToken::new();
        let cancel = CancellationToken::new();
        let work = async {
            receipt.acknowledged();
            finish.notified().await;
            assert!(!cancel.is_cancelled());
            Ok("receipt committed")
        };
        let heartbeat = |phase: Option<crate::settlement::ReceiptPhase>| {
            if phase.is_some() {
                observed.notify_one();
            }
            std::future::ready(Ok(()))
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                run_effect_until(cancel.clone(), work, stopped.cancelled(), phase, heartbeat),
                async {
                    observed.notified().await;
                    stopped.cancel();
                    tokio::time::sleep(Duration::from_millis(1_100)).await;
                    finish.notify_one();
                }
            )
        }).await.unwrap();
        assert_eq!(result.unwrap(), "receipt committed");
    }

    #[tokio::test]
    async fn stop_bounds_work_without_an_acknowledgment() {
        let (_receipt, phase) = ReceiptStatus::new();
        let cancel = CancellationToken::new();
        let result = tokio::time::timeout(Duration::from_secs(4), run_effect_until(
            cancel.clone(), std::future::pending::<Result<(), _>>(), std::future::ready(()),
            phase, |_| std::future::ready(Ok(())),
        )).await.unwrap();
        assert!(cancel.is_cancelled());
        assert!(matches!(result, Err(ActivityError::Cancelled { .. })));
    }
}
