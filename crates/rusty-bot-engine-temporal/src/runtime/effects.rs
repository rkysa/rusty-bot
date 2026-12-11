use super::*;
use crate::authorization::{AuthorizationOutcome, AuthorizedToolInput};
use crate::tool_progress::PROGRESS_INTERVAL;

enum ReceiptFacts {
    NotExecuted,
    InvalidArguments,
    Executed {
        success: bool,
        revision: Option<String>,
        retried: bool,
    },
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
        let s = &start.step;
        let cfg = self.config(&s.scope.pin)?;
        let l = self.latest(ctx, &s.scope).await?;
        let t = l
            .turn
            .filter(|t| t.id == s.turn && t.result.is_none())
            .ok_or_else(fault)?;
        let plan = t.steps.get(s.plan).ok_or_else(fault)?;
        let calls = plan.message.tool_calls().skip(start.ordinal);
        let len = window(
            plan.message
                .tool_calls()
                .skip(start.ordinal)
                .map(|c| c.name.as_str()),
            cfg,
        );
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
        for (i, call) in calls.take(len).enumerate() {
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
            if let Some(p) = &cfg.reliability
                && denied.is_none()
            {
                let b = decisions::Boundary {
                    session: &s.scope.session,
                    workflow: &l.workflow_id,
                    store: self.tools.storage.as_ref(),
                    turn: &t,
                    cancel: &cancel,
                };
                for layer in &p.layers {
                    let context = b.context(layer, t.working_set().ok_or_else(fault)?);
                    match p
                        .invoke(
                            &cancel,
                            layer.implementation.before_tool(&context, &input.call),
                        )
                        .await
                        .map_err(|_| fault())?
                    {
                        ToolGate::Pass => {}
                        ToolGate::Deny(reason) => {
                            denied = Some(EventPreview::text(&reason).text);
                            break;
                        }
                        ToolGate::Arguments(args) => {
                            input.call.arguments = args;
                            if let Some(reason) = self.tools.registry.invalid_arguments(&input) {
                                denied = Some(reason);
                                break;
                            }
                        }
                    }
                }
            }
            let effective =
                (input.call.arguments != call.arguments).then(|| input.call.arguments.clone());
            if denied.is_none()
                && let Some(h) = &cfg.hooks
                && guarded(h.preflight(&input.call))
                    .await
                    .map_err(|_| fault())?
                    == ToolPermission::Deny
            {
                denied = Some("Tool preflight denied".into());
            }
            if denied.is_none()
                && let Some(revision) = &l.tool_authorization
            {
                match self
                    .tools
                    .registry
                    .authorize(
                        &AuthorizedToolInput {
                            tool: input.clone(),
                            revision: revision.clone(),
                            request_id: t.request_id.clone(),
                        },
                        cancel.clone(),
                    )
                    .await
                {
                    AuthorizationOutcome::Decision(ToolPermission::Allow) => {}
                    AuthorizationOutcome::Decision(ToolPermission::Deny) => {
                        denied = Some("Tool authorization denied".into())
                    }
                    _ => return Err(fault()),
                }
            }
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
        if self.config(&s.scope.pin)?.reliability.is_some() {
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
        let op = D::Receipt {
            turn: s.turn,
            plan: s.plan,
            ordinal,
            entry,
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
            .turn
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
        if let Some(args) = t
            .durable
            .reliability
            .as_ref()
            .and_then(|r| r.effective_arguments.get(&index))
        {
            call.arguments = args.clone();
        }
        if !t.durable.allowed.contains(&index) {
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
        let input = self.tool_input(s, call.clone(), l.workspace);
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
        let (mut output, retried) = tokio::select! {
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
        if let Some(p) = &cfg.reliability {
            if original_failed && !output.is_error {
                output =
                    ToolOutput::safe_error("Tool result does not match its declared output schema");
            }
            let b = decisions::Boundary {
                session: &s.scope.session,
                workflow: &l.workflow_id,
                store: self.tools.storage.as_ref(),
                turn: &t,
                cancel: &presentation_cancel,
            };
            for layer in p.layers.iter().rev() {
                let context = b.context(layer, t.working_set().ok_or_else(fault)?);
                let was_error = output.is_error;
                match p
                    .invoke(
                        &presentation_cancel,
                        layer
                            .implementation
                            .present_tool_result(&context, &call, output),
                    )
                    .await
                {
                    Ok(mut safe) => {
                        safe.is_error |= was_error;
                        output = safe;
                    }
                    Err(_) => {
                        output = ToolOutput::safe_error(
                            "Tool ran; result withheld. Do not repeat the action.",
                        );
                        break;
                    }
                }
            }
        }
        if let Some(h) = &cfg.hooks {
            let was_error = output.is_error;
            // The underlying effect is acknowledged even if presentation fails. Never
            // publish an unfiltered result or imply that the effect should run again.
            let present = guarded(h.tool_result(&call, output));
            let presented = if settlement.is_some() {
                tokio::time::timeout(Duration::from_secs(5), present).await.unwrap_or(Err(HookError))
            } else {
                present.await
            };
            output = presented.unwrap_or_else(|_| {
                ToolOutput::safe_error(
                    "Tool ran; its result could not be presented. Do not repeat the action.",
                )
            });
            output.is_error |= was_error;
        }
        if !registry.validate_result(&call.name, &output) {
            output =
                ToolOutput::safe_error("Tool result does not match its declared output schema");
        }
        self.record(ctx, s, slot.ordinal, call, (output, facts), settlement.as_ref()).await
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
