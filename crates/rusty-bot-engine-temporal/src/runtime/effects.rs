use super::*;
use crate::authorization::{AuthorizationOutcome, AuthorizedToolInput};
use crate::tool_progress::PROGRESS_INTERVAL;
use rusty_bot_session::LatestSession;
mod prepare;

#[derive(Clone, Copy)]
struct EffectGate<'a> {
    config: &'a AgentRuntime,
    step: &'a Step,
    latest: &'a LatestSession,
    turn: &'a StoredTurn,
    cancel: &'a CancellationToken,
}

enum ReceiptFacts {
    NotExecuted,
    InvalidArguments,
    Observation,
    Executed {
        success: bool,
        revision: Option<String>,
        retried: bool,
    },
}

#[derive(Clone, Copy)]
enum Presentation {
    LegacyEffect,
    GuardedEffect,
    Observation,
}
impl Presentation {
    fn withheld(self) -> &'static str {
        match self {
            Self::Observation => "Tool preparation result withheld; tool was not executed",
            _ => "Tool ran; result withheld. Do not repeat the action.",
        }
    }
}

/// A serial tool is a barrier even when adjacent calls are parallel-safe.
fn window<'a>(names: impl Iterator<Item = &'a str>, cfg: &AgentRuntime) -> usize {
    let mut n = 0;
    for name in names.take(cfg.concurrency.max(1)) {
        if !cfg.independent.contains(name) {
            if n == 0 {
                n = 1;
            }
            break;
        }
        n += 1;
    }
    n
}
impl RuntimeActivities {
    pub(super) async fn preflight_inner(
        &self,
        ctx: &ActivityContext,
        start: Slot,
        cancel: CancellationToken,
    ) -> Result<Vec<bool>, ActivityError> {
        let latest = self.latest(ctx, &start.step.scope).await?;
        self.preflight_window(ctx, start, &latest, cancel).await
    }

    async fn preflight_window(
        &self, ctx: &ActivityContext, start: Slot, l: &LatestSession, cancel: CancellationToken,
    ) -> Result<Vec<bool>, ActivityError> {
        let s = &start.step;
        let cfg = self.config(&s.scope.pin)?;
        let t = l.turn.as_ref().filter(|t| t.id == s.turn && t.result.is_none()).ok_or_else(fault)?;
        let plan = t.steps.get(s.plan).ok_or_else(fault)?;
        let calls = || plan.message.tool_calls().skip(start.ordinal);
        // An interactive call is a barrier regardless of parallel registration.
        let interactive = self.tools.registry.interacting();
        let len = window(calls().take_while(|c| !interactive.contains(&c.name)).map(|c| c.name.as_str()), cfg);
        if len == 0 {
            return Err(fault());
        }
        let advertised = discovery::visible(
            cfg,
            self.tools.registry.specs(),
            &l.discovered_tools,
            &t,
            s.plan,
        );
        let mut decisions = Vec::with_capacity(len);
        let mut keys = t
            .durable
            .reliability
            .as_deref()
            .map(|r| r.operation_keys.clone())
            .unwrap_or_default();
        for (i, call) in calls().take(len).enumerate() {
            if cancel.is_cancelled() {
                return Err(fault());
            }
            let ordinal = start.ordinal + i;
            let index = s.plan + 1 + ordinal;
            if t.receipt(index).is_some() {
                decisions.push(false);
                continue;
            }
            if t.durable.running.contains(&index) {
                return Err(fault());
            }
            if t.durable.allowed.contains(&index) {
                decisions.push(true);
                continue;
            }
            let mut input = self.tool_input(s, call.clone(), l.workspace.clone());
            let allowed_by_step = t.durable.reliability.as_ref().is_none_or(|r| {
                r.requests
                    .get(&plan.id)
                    .is_some_and(|p| p.tools.contains(&call.name))
            });
            let mut denied =
                if !allowed_by_step || !advertised.iter().any(|spec| spec.name == call.name) {
                    Some("Tool is not advertised; use discover_tools for deferred tools".into())
                } else {
                    self.tools.registry.invalid_arguments(&input)
                };
            // Only a model-supplied schema mismatch earns a repair step. A denied
            // permission or a broken middleware rewrite is not a correctable input.
            let invalid_arguments = denied.is_some()
                && allowed_by_step
                && advertised.iter().any(|spec| spec.name == call.name);
            if denied.is_none() {
                denied = self.check_tool_gate(EffectGate { config: cfg, step: s, latest: l, turn: t, cancel: &cancel }, &mut input, false).await?;
            }
            let effective =
                (input.call.arguments != call.arguments).then(|| input.call.arguments.clone());
            let key = if cfg.reliability.is_some() && denied.is_none() {
                self.tools
                    .registry
                    .operation_key(&input)
                    .map_err(|_| fault())?
            } else {
                None
            };
            if let Some(prior) = key.as_ref().and_then(|k| keys.get(k)) {
                denied = Some(format!(
                    "Operation already admitted at turn {} slot {prior}; this call was not executed. Use the original receipt.",
                    s.turn
                ));
            }
            if let Some(reason) = denied {
                self.record(
                    ctx,
                    s,
                    ordinal,
                    call.clone(),
                    (
                        ToolOutput::safe_error(&reason),
                        if invalid_arguments {
                            ReceiptFacts::InvalidArguments
                        } else {
                            ReceiptFacts::NotExecuted
                        },
                    ),
                    None,
                )
                .await?;
                decisions.push(false);
            } else {
                if cfg.reliability.is_some() {
                    if let Some(k) = &key {
                        keys.insert(k.clone(), index);
                    }
                    self.commit_decision(
                        ctx,
                        s,
                        R::AdmitTool {
                            plan: s.plan,
                            ordinal,
                            arguments: effective,
                            key,
                        },
                    )
                    .await?;
                } else {
                    self.write(
                        ctx,
                        &s.scope,
                        D::Allow {
                            turn: s.turn,
                            plan: s.plan,
                            ordinal,
                        },
                    )
                    .await?;
                }
                decisions.push(true);
            }
        }
        Ok(decisions)
    }

    /// Tentative input may be rewritten before preparation. Once a tool
    /// returns exact prepared arguments, every policy may veto but not edit.
    async fn check_tool_gate(
        &self, gate: EffectGate<'_>, input: &mut ToolActivityInput, exact: bool,
    ) -> Result<Option<String>, ActivityError> {
        let EffectGate { config, step, latest, turn, cancel } = gate;
        if let Some(p) = &config.reliability {
            let b = decisions::Boundary {
                session: &step.scope.session, workflow: &latest.workflow_id,
                store: self.tools.storage.as_ref(), turn, cancel,
            };
            for layer in &p.layers {
                let context = b.context(layer, turn.working_set().ok_or_else(fault)?);
                match p.invoke(cancel, layer.implementation.before_tool(&context, &input.call))
                    .await.map_err(|_| fault())? {
                    ToolGate::Pass => {}
                    ToolGate::Deny(reason) => return Ok(Some(EventPreview::text(&reason).text)),
                    ToolGate::Arguments(args) => {
                        if exact && args != input.call.arguments {
                            return Ok(Some("Policy would change the prepared action; it was not executed".into()));
                        }
                        input.call.arguments = args;
                        if let Some(reason) = self.tools.registry.invalid_arguments(input) {
                            return Ok(Some(reason));
                        }
                    }
                }
            }
        }
        if let Some(h) = &config.hooks
            && guarded(h.preflight(&input.call)).await.map_err(|_| fault())? == ToolPermission::Deny
        {
            return Ok(Some("Tool preflight denied".into()));
        }
        if let Some(revision) = &latest.tool_authorization {
            match self.tools.registry.authorize(&AuthorizedToolInput {
                tool: input.clone(), revision: revision.clone(), request_id: turn.request_id.clone(),
            }, cancel.clone()).await {
                AuthorizationOutcome::Decision(ToolPermission::Allow) => {}
                AuthorizationOutcome::Decision(ToolPermission::Deny) => return Ok(Some("Tool authorization denied".into())),
                _ => return Err(fault()),
            }
        }
        Ok(None)
    }

    fn tool_input(
        &self,
        s: &Step,
        call: ToolInvocation,
        workspace: Option<rusty_bot_workspace::WorkspaceRef>,
    ) -> ToolActivityInput {
        let v = self.validation(workspace);
        ToolActivityInput {
            session_id: s.scope.session.clone(),
            turn_id: s.turn,
            call,
            specs: v.specs,
            versions: v.versions,
            requirements: v.requirements,
            workspace: v.workspace,
        }
    }
    async fn record(
        &self,
        ctx: &ActivityContext,
        s: &Step,
        ordinal: usize,
        call: ToolInvocation,
        (output, facts): (ToolOutput, ReceiptFacts),
        settlement: Option<&crate::settlement::ReceiptStatus>,
    ) -> Result<(), ActivityError> {
        let catalog = call.name == discovery::NAME && !output.is_error;
        let mut entry = Box::new(tool_receipt::tool_entry(
            s.turn,
            s.plan
                .checked_add(1)
                .and_then(|v| v.checked_add(ordinal))
                .ok_or_else(fault)?,
            call,
            output,
        ));
        let observation = matches!(facts, ReceiptFacts::Observation);
        if observation || self.config(&s.scope.pin)?.reliability.is_some() {
            entry.metadata.insert(
                "rusty_bot.effect".into(),
                serde_json::json!(if matches!(facts, ReceiptFacts::Executed { .. }) {
                    "executed"
                } else {
                    "not_executed"
                }),
            );
            if matches!(facts, ReceiptFacts::InvalidArguments) {
                entry
                    .metadata
                    .insert("rusty_bot.invalid_arguments".into(), true.into());
            }
            if let ReceiptFacts::Executed {
                success,
                revision,
                retried,
            } = facts
            {
                if retried {
                    entry
                        .metadata
                        .insert("rusty_bot.retried".into(), true.into());
                }
                entry
                    .metadata
                    .insert("rusty_bot.success".into(), serde_json::json!(success));
                if let Some(revision) = revision {
                    entry
                        .metadata
                        .insert("rusty_bot.revision".into(), serde_json::json!(revision));
                }
            }
        }
        if catalog
            && let Some(names) = entry
                .metadata
                .get("tool_details")
                .and_then(|d| d["tools"].as_array())
        {
            let registered = &self.config(&s.scope.pin)?.deferred;
            let names: BTreeSet<_> = names
                .iter()
                .filter_map(|n| n.as_str())
                .filter(|n| registered.contains(*n))
                .collect();
            entry.metadata.insert(
                rusty_bot_session::DISCOVERED_TOOLS_KEY.into(),
                serde_json::json!(names),
            );
        }
        let op = if observation {
            D::Observation { turn: s.turn, plan: s.plan, ordinal, entry }
        } else {
            D::Receipt { turn: s.turn, plan: s.plan, ordinal, entry }
        };
        let change = SessionChange::Runtime {
            run_id: ctx.info().workflow_run_id.clone().ok_or_else(fault)?,
            op,
        };
        if let Some(settlement) = settlement {
            return crate::settlement::save_receipt(
                self.tools.storage.as_ref(), &s.scope.session, change, settlement,
            )
            .await;
        }
        if observation {
            return self.tools.storage.change_summary(&s.scope.session, change).await
                .map(|_| ()).map_err(persistence::settlement_error);
        }
        // Legacy Activities keep their existing bounded retry behavior.
        for attempt in 0..3 {
            match self.tools.storage.change_summary(&s.scope.session, change.clone()).await {
                Ok(_) => return Ok(()),
                Err(e) if e.retry_same_change() && attempt < 2 => {
                    tokio::time::sleep(Duration::from_millis(50 << attempt)).await
                }
                Err(e) => return Err(persistence::storage_error(e)),
            }
        }
        unreachable!()
    }
    pub(super) async fn effect_inner(
        &self,
        ctx: &ActivityContext,
        slot: Slot,
        cancel: CancellationToken,
        settlement: Option<crate::settlement::ReceiptStatus>,
    ) -> Result<(), ActivityError> {
        let s = &slot.step;
        let l = self.latest(ctx, &s.scope).await?;
        let t = l
            .turn.as_ref()
            .filter(|t| t.id == s.turn && t.result.is_none())
            .ok_or_else(fault)?;
        let mut call = t
            .planned_call(s.plan, slot.ordinal)
            .cloned()
            .ok_or_else(fault)?;
        let index = slot.index()?;
        if t.receipt(index).is_some() {
            return Ok(());
        }
        let effective = t.durable.reliability.as_ref().and_then(|r| r.effective_arguments.get(&index))
            .or_else(|| t.durable.interactions.prepared_arguments(index));
        if let Some(args) = effective {
            call.arguments = args.clone();
        }
        if !t.durable.allowed.contains(&index)
            || (self.tools.registry.interacting().contains(&call.name) && (settlement.is_none() || effective.is_none()))
        {
            return Err(fault());
        }
        self.write(
            ctx,
            &s.scope,
            D::Start {
                turn: s.turn,
                plan: s.plan,
                ordinal: slot.ordinal,
            },
        )
        .await?;
        let registry = &self.tools.registry;
        let (tx, mut rx) = tokio::sync::watch::channel(None);
        let cfg = self.config(&s.scope.pin)?;
        // Explicit progress policy applies even with unrelated middleware.
        // Guarded executions never forward raw bytes by default.
        let allow_legacy = settlement.is_none()
            && cfg.reliability.as_ref().is_none_or(|p| p.layers.is_empty());
        let progress = registry.progress_for(&call.name, allow_legacy, Some(tx));
        let observe_progress = progress.is_some();
        let input = self.tool_input(s, call.clone(), l.workspace.clone());
        let retry_transient = cfg
            .reliability
            .as_ref()
            .is_some_and(|p| p.limits.retry_safe_tools.contains(&call.name));
        let work = registry.execute_bounded(
            &input,
            cancel.clone(),
            self.tools.resolver.as_deref(),
            retry_transient,
            progress,
        );
        let previews = async {
            if !observe_progress {
                std::future::pending::<()>().await;
            }
            let mut tick = tokio::time::interval(PROGRESS_INTERVAL);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                if rx.has_changed().unwrap_or(false) {
                    let preview = rx.borrow_and_update().clone();
                    if let Some(text) = preview {
                        let _ = self.write(ctx, &s.scope, D::Preview {
                            turn: s.turn, plan: s.plan, ordinal: slot.ordinal, text,
                        }).await;
                    }
                }
            }
        };
        // A preview write is best effort. An unavailable preview sink must not
        // stop polling the effect or delay marking its acknowledged result.
        let (output, retried) = tokio::select! {
            biased;
            result = work => result.map_err(|_| fault())?,
            () = previews => unreachable!("preview loop does not complete"),
        };
        if let Some(settlement) = &settlement {
            settlement.acknowledged();
        }
        // After acknowledgment, presentation can withhold output, but a turn
        // stop must not discard the receipt or cause a new invocation.
        let presentation_cancel = if settlement.is_some() { CancellationToken::new() } else { cancel };
        let original_failed = output.is_error || !registry.validate_result(&call.name, &output);
        let revision = output
            .details
            .as_ref()
            .and_then(|d| d.get("revision"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty() && s.len() <= 256)
            .map(str::to_owned);
        let facts = ReceiptFacts::Executed {
            success: !original_failed,
            revision,
            retried,
        };
        let gate = EffectGate { config: cfg, step: s, latest: &l, turn: t, cancel: &presentation_cancel };
        let presentation = if settlement.is_some() { Presentation::GuardedEffect } else { Presentation::LegacyEffect };
        let output = self.present_result(gate, &call, output, presentation).await;
        self.record(ctx, s, slot.ordinal, call, (output, facts), settlement.as_ref()).await
    }

    async fn present_result(
        &self, gate: EffectGate<'_>, call: &ToolInvocation, mut output: ToolOutput, presentation: Presentation,
    ) -> ToolOutput {
        let EffectGate { config: cfg, step: s, latest, turn, cancel } = gate;
        let registry = &self.tools.registry;
        if let Some(p) = &cfg.reliability {
            if !output.is_error && !registry.validate_result(&call.name, &output) {
                output =
                    ToolOutput::safe_error("Tool result does not match its declared output schema");
            }
            let b = decisions::Boundary {
                session: &s.scope.session,
                workflow: &latest.workflow_id,
                store: self.tools.storage.as_ref(),
                turn,
                cancel,
            };
            let Some(working_set) = turn.working_set() else {
                return ToolOutput::safe_error("Tool result could not be presented");
            };
            for layer in p.layers.iter().rev() {
                let context = b.context(layer, working_set);
                let was_error = output.is_error;
                match p
                    .invoke(
                        cancel,
                        layer.implementation.present_tool_result(&context, call, output),
                    )
                    .await
                {
                    Ok(mut safe) => {
                        safe.is_error |= was_error;
                        output = safe;
                    }
                    Err(_) => {
                        output = ToolOutput::safe_error(presentation.withheld());
                        break;
                    }
                }
            }
        }
        if let Some(h) = &cfg.hooks {
            let was_error = output.is_error;
            // The underlying effect is acknowledged even if presentation fails. Never
            // publish an unfiltered result or imply that the effect should run again.
            let present = guarded(h.tool_result(call, output));
            let presented = if !matches!(presentation, Presentation::LegacyEffect) {
                tokio::time::timeout(Duration::from_secs(5), present).await.unwrap_or(Err(HookError))
            } else {
                present.await
            };
            output = presented.unwrap_or_else(|_| ToolOutput::safe_error(if matches!(presentation, Presentation::Observation) {
                presentation.withheld()
            } else {
                "Tool ran; its result could not be presented. Do not repeat the action."
            }));
            output.is_error |= was_error;
        }
        if !registry.validate_result(&call.name, &output) {
            output =
                ToolOutput::safe_error("Tool result does not match its declared output schema");
        }
        output
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn serial_calls_split_bounded_windows() {
        let c = AgentRuntime::default().parallel_reads(3).unwrap();
        for (batch, n) in [
            (vec!["read", "grep", "write", "read"], 2),
            (vec!["write", "ls"], 1),
            (vec!["ls"; 9], 3),
        ] {
            assert_eq!(window(batch.into_iter(), &c), n);
        }
    }
}
