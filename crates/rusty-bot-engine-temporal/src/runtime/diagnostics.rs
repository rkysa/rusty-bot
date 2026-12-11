//! Construct caller diagnostics from the committed turn, not a model's description of it.
use super::*;

pub(super) fn at(mut error: ModelError, phase: FailurePhase) -> ModelError {
    error.context.get_or_insert_with(Default::default).phase = phase;
    error
}

/// Use the same record for the first reply, duplicate requests and the event journal.
/// Missing adapter facts stay absent; a reservation is not a measured HTTP send.
pub(super) fn describe(
    mut error: ModelError,
    turn: &StoredTurn,
    plan: usize,
    target: Option<&str>,
    limits: &RunLimits,
) -> ModelError {
    let phase = error
        .context
        .as_ref()
        .map(|c| c.phase)
        .unwrap_or(match error.cause {
            Some(Cause::IncompatibleFallback) => FailurePhase::Projection,
            Some(Cause::InvalidArguments | Cause::InvalidOutput) => FailurePhase::Validation,
            Some(Cause::Incomplete) => FailurePhase::Completion,
            Some(Cause::UncertainEffect) => FailurePhase::ToolExecution,
            _ if error.kind == ModelErrorKind::ContextOverflow => FailurePhase::Projection,
            _ => FailurePhase::Model,
        });
    let effect = if !turn.durable.running.is_empty() || error.cause == Some(Cause::UncertainEffect)
    {
        EffectCertainty::Unknown
    } else if turn
        .steps
        .iter()
        .chain(turn.durable.receipts.values())
        .any(|e| {
            e.metadata
                .get("rusty_bot.effect")
                .and_then(serde_json::Value::as_str)
                == Some("executed")
        })
    {
        EffectCertainty::Acknowledged
    } else {
        EffectCertainty::NoKnownDispatch
    };
    let state = turn.durable.reliability.as_deref();
    let used = |n: usize| u32::try_from(n).unwrap_or(u32::MAX);
    let recovery = match error.cause {
        Some(Cause::MissingAcknowledgment | Cause::UncertainEffect) => {
            RecoveryDisposition::Reconcile
        }
        Some(Cause::BudgetExceeded | Cause::InvalidArguments) => RecoveryDisposition::Exhausted,
        Some(Cause::InvalidOutput)
            if state.is_some_and(|s| s.revisions.iter().any(|v| v.repair)) =>
        {
            RecoveryDisposition::Exhausted
        }
        Some(Cause::Incomplete)
            if state.is_some_and(|s| {
                s.revisions.iter().filter(|v| !v.repair).count() >= limits.continuations as usize
            }) =>
        {
            RecoveryDisposition::Exhausted
        }
        _ => RecoveryDisposition::Stopped,
    };
    error.context = Some(Box::new(FailureContext {
        phase,
        turn_id: turn.id,
        plan,
        target: target.map(str::to_owned),
        wire_attempt: error.wire_attempt,
        slot: if turn.durable.running.len() == 1 {
            turn.durable.running.first().copied()
        } else {
            None
        },
        effect,
        recovery,
        remaining_steps: state.map(|s| limits.model_steps.saturating_sub(used(s.requests.len()))),
        remaining_wire_attempts: limits
            .wire_attempts
            .zip(state)
            .map(|(n, s)| n.saturating_sub(u32::try_from(s.reserved()).unwrap_or(u32::MAX))),
        remaining_tokens: limits
            .token_budget
            .zip(state)
            .map(|(n, s)| n.saturating_sub(s.reserved_tokens())),
        remaining_continuations: state.map(|s| {
            limits
                .continuations
                .saturating_sub(used(s.revisions.iter().filter(|v| !v.repair).count()))
        }),
    }));
    error
}
