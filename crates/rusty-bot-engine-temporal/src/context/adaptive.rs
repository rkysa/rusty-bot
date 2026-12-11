//! Adaptive projection of a linear transcript. Only a successful turn or a
//! fully resolved tool batch can move the boundary; user input stays verbatim.
use super::*;
use rusty_bot_session::{AdaptiveCheckpoint, ContextCut, ContextCutEnd, ContextRetryReason};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const SIZING_PROBES: usize = 16;
const SIZING_KEY: &str = "rusty_bot.context_sizing";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct SizingStamp {
    cut: Option<ContextCut>,
    configuration: String,
    estimated_input: u64,
}

impl SizingStamp {
    fn adjustment(history: &ChatHistory, cut: Option<ContextCut>, configuration: &str) -> u64 {
        let latest = history.entries.iter().rev().find(|entry| {
            entry.id.starts_with("turn:")
                && matches!(entry.message, crate::ConversationMessage::Assistant { .. })
        });
        latest
            .and_then(|entry| {
                let usage = entry.generation.as_ref()?.usage.as_ref()?.input_tokens?;
                let stamp: Self =
                    serde_json::from_value(entry.metadata.get(SIZING_KEY)?.clone()).ok()?;
                (stamp.cut == cut
                    && stamp.configuration == configuration
                    && stamp.estimated_input > 0)
                    .then(|| usage.saturating_sub(stamp.estimated_input))
            })
            .unwrap_or(0)
    }

    pub(crate) fn estimated_input(&self) -> u64 {
        self.estimated_input
    }

    pub(crate) fn attach(self, response: &mut HistoryEntry) {
        // This metadata is separate from provider replay/content. Recompute it
        // here rather than accepting a provider-supplied estimate.
        response.metadata.insert(
            SIZING_KEY.into(),
            serde_json::to_value(self).expect("sizing stamp"),
        );
    }
}

pub(crate) struct AdaptiveRequest {
    pub request: GenerationRequest,
    pub checkpoint: Option<AdaptiveCheckpoint>,
    pub stamp: SizingStamp,
}

struct PlanningInput {
    provider: Arc<dyn Provider>,
    stored: Arc<StoredSession>,
    reference: GenerateReference,
    budget: ContextBudget,
    keep_recent_tokens: u64,
    rejected_input: Option<u64>,
    cancel: CancellationToken,
}

struct CutPlan {
    request: GenerationRequest,
    cut: ContextCut,
    limit: u64,
    remaining: u64,
    configuration: String,
}

enum Plan {
    Fit(AdaptiveRequest),
    Compact(CutPlan),
}

impl ContextManager {
    pub(crate) async fn prepare_adaptive(
        &self,
        provider: &Arc<dyn Provider>,
        stored: Arc<StoredSession>,
        reference: GenerateReference,
        rejected_input: Option<(ContextRetryReason, u64)>,
        cancel: CancellationToken,
    ) -> Result<AdaptiveRequest, ModelError> {
        let Some(ContextSettings::Adaptive {
            budget,
            keep_recent_tokens,
            ..
        }) = self.settings()
        else {
            return Err(invalid("adaptive context policy is not configured"));
        };
        let compactor = self
            .compactor
            .as_deref()
            .ok_or_else(|| invalid("adaptive compactor is not configured"))?;
        let planning = PlanningInput {
            provider: provider.clone(),
            stored: stored.clone(),
            reference,
            budget: budget.clone(),
            keep_recent_tokens: *keep_recent_tokens,
            rejected_input: rejected_input.map(|(_, tokens)| tokens),
            cancel: cancel.clone(),
        };
        let job = tokio::task::spawn_blocking(move || planning.plan());
        let plan = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(ModelError::cancelled()),
            plan = job => plan.map_err(|_| ModelError::protocol("adaptive context planning task failed"))??,
        };
        let Plan::Compact(CutPlan {
            mut request,
            cut,
            limit,
            remaining,
            configuration,
        }) = plan
        else {
            let Plan::Fit(request) = plan else {
                unreachable!()
            };
            return Ok(request);
        };
        let turn = stored
            .turns
            .last()
            .ok_or_else(|| invalid("missing active context turn"))?;
        let previous = stored.adaptive_checkpoint_for(turn.id);
        let prior_cut = previous.map(|checkpoint| checkpoint.cut);
        let prior_summary = previous.map(|checkpoint| ContextCheckpoint {
            through_turn_id: last_fully_covered_turn(&stored, checkpoint.cut),
            summary: checkpoint.summary.clone(),
        });
        let segments = compacted_segments(&stored, turn.id, prior_cut, cut);
        let summary = run_compactor(
            compactor,
            prior_summary.as_ref(),
            &segments,
            CompactionPlan {
                reason: match rejected_input {
                    None => CompactionReason::Proactive,
                    Some((ContextRetryReason::ProviderOverflow, _)) => {
                        CompactionReason::ProviderOverflow
                    }
                    Some((ContextRetryReason::EarlyLength, _)) => CompactionReason::EarlyLength,
                },
                previous_cut: prior_cut,
                proposed_cut: cut,
                retained: &request.history.entries
                    [stored.config.initial_history.entries.len() + 1..],
                input_limit: limit,
            },
            remaining,
            &cancel,
        )
        .await?;
        let checkpoint = AdaptiveCheckpoint { cut, summary };
        stored
            .validate_adaptive_checkpoint(turn.id, &checkpoint)
            .map_err(|_| invalid("invalid adaptive compaction summary or boundary"))?;
        request.history.entries[stored.config.initial_history.entries.len()] =
            summary_entry(cut, &checkpoint.summary);
        let (request, estimated_input, _) =
            sized_request(provider.clone(), budget.clone(), request, &cancel).await?;
        if estimated_input > limit {
            return Err(overflow(estimated_input, limit));
        }
        Ok(AdaptiveRequest {
            request,
            checkpoint: Some(checkpoint),
            // New projection: do not charge a usage delta from removed history.
            stamp: SizingStamp {
                cut: Some(cut),
                configuration,
                estimated_input,
            },
        })
    }
}

impl PlanningInput {
    fn plan(self) -> Result<Plan, ModelError> {
        let stored = &self.stored;
        let turn = stored
            .turns
            .last()
            .filter(|turn| turn.id == self.reference.turn_id)
            .ok_or_else(|| invalid("missing active context turn"))?;
        let previous = stored.adaptive_checkpoint_for(turn.id);
        if let Some(previous) = previous {
            stored
                .validate_adaptive_checkpoint(turn.id, previous)
                .map_err(|_| invalid("invalid stored adaptive checkpoint"))?;
        }
        let cut = previous.map(|checkpoint| checkpoint.cut);
        let configuration = self.configuration()?;
        let mut request =
            self.project(turn, previous.map(|old| (old.cut, old.summary.as_str())))?;
        let (estimated_input, hard_limit) = self.estimate(&request)?;
        let estimated = estimated_input.saturating_add(SizingStamp::adjustment(
            &request.history,
            cut,
            &configuration,
        ));
        if self.rejected_input.is_none() && estimated <= hard_limit {
            return Ok(Plan::Fit(AdaptiveRequest {
                request,
                checkpoint: None,
                stamp: SizingStamp {
                    cut,
                    configuration,
                    estimated_input,
                },
            }));
        }
        // A retry must remove more history and reduce the measured request by at
        // least 10%; don't simply resend at the same limit that just failed.
        let limit = self.rejected_input.map_or(hard_limit, |n| {
            hard_limit.min(n.saturating_sub(n.div_ceil(10).max(1)))
        });
        let candidates = available_cuts(stored, turn.id, cut);
        let Some(mut best) = candidates.last().copied() else {
            return Err(ModelError::new(
                ModelErrorKind::ContextOverflow,
                "no safely removable context remains at the model step",
                false,
            ));
        };
        request = self.project(turn, Some((best, "")))?;
        let (minimum, _) = self.estimate(&request)?;
        if minimum >= limit {
            return Err(ModelError::new(
                ModelErrorKind::ContextOverflow,
                "initial context and current user message leave no room for a summary",
                false,
            ));
        }
        let mut remaining = limit - minimum;
        // The target is recent history *in addition to* fixed input (instructions,
        // tools, current user, etc.). Leave part of the available space for a summary.
        let reserve = (remaining / 4).clamp(1, 256);
        let target = minimum
            .saturating_add(self.keep_recent_tokens)
            .min(limit - reserve);
        let mut lo = 0;
        let mut hi = candidates.len() - 1;
        for _ in 0..SIZING_PROBES {
            if lo >= hi {
                break;
            }
            let mid = lo + (hi - lo) / 2;
            let trial = self.project(turn, Some((candidates[mid], "")))?;
            let (size, _) = self.estimate(&trial)?;
            if size <= target {
                hi = mid;
                best = candidates[mid];
                remaining = limit - size;
                request = trial;
            } else {
                lo = mid + 1;
            }
        }
        // BPE sizes need not be strictly monotone at message boundaries. We
        // only select measured candidates, so approximate search cannot admit
        // an oversized request. Recheck with the actual summary before saving.
        Ok(Plan::Compact(CutPlan {
            request,
            cut: best,
            limit,
            remaining,
            configuration,
        }))
    }

    fn project(
        &self,
        turn: &StoredTurn,
        summary: Option<(ContextCut, &str)>,
    ) -> Result<GenerationRequest, ModelError> {
        if self.cancel.is_cancelled() {
            return Err(ModelError::cancelled());
        }
        let mut history = self.stored.config.initial_history.clone();
        if let Some((cut, text)) = summary {
            // Include framing in sizing, even before the real summary exists.
            // The placeholder also keeps a user before any retained assistant suffix.
            history.entries.push(summary_entry(cut, text));
        }
        let cut = summary.map(|(cut, _)| cut);
        for old in self.stored.turns.iter().take_while(|old| old.id < turn.id) {
            let skip = match cut {
                Some(cut) if old.id < cut.turn_id => continue,
                Some(cut) if old.id == cut.turn_id => match cut.end {
                    ContextCutEnd::CompletedTurn => continue,
                    ContextCutEnd::ToolBatch(end) => end as usize,
                },
                _ => 0,
            };
            if let Some(entries) = old.completed_entries_after_steps(skip) {
                history.entries.extend(entries);
            }
        }
        history.entries.push(turn.user_entry());
        let skip = match cut {
            Some(ContextCut {
                turn_id,
                end: ContextCutEnd::ToolBatch(end),
            }) if turn_id == turn.id => end as usize,
            _ => 0,
        };
        if skip != 0 && self.stored.skill_catalog.is_some() {
            history
                .entries
                .extend(crate::bundle_tools::retain_active_reads(turn, skip));
        }
        history
            .entries
            .extend(turn.steps.iter().skip(skip).cloned());
        history
            .validate_complete()
            .map_err(|_| invalid("invalid adaptive model projection"))?;
        Ok(GenerationRequest {
            history,
            message_id: self.reference.message_id.clone(),
            tools: self.reference.tools.clone(),
        })
    }

    fn estimate(&self, request: &GenerationRequest) -> Result<(u64, u64), ModelError> {
        if self.cancel.is_cancelled() {
            return Err(ModelError::cancelled());
        }
        estimate_request(&self.budget, self.provider.as_ref(), request)
    }

    fn configuration(&self) -> Result<String, ModelError> {
        let config = serde_json::to_vec(&(
            &self.reference.model,
            self.provider.provider_id(),
            self.provider.model_id(),
            self.provider.max_output_tokens(),
            &self.reference.tools,
        ))
        .map_err(|_| invalid("unable to encode token sizing configuration"))?;
        Ok(format!("{:x}", Sha256::digest(config)))
    }
}

fn available_cuts(
    stored: &StoredSession,
    active: u64,
    after: Option<ContextCut>,
) -> Vec<ContextCut> {
    let mut cuts = Vec::new();
    for turn in stored
        .turns
        .iter()
        .filter(|turn| after.is_none_or(|cut| turn.id >= cut.turn_id))
    {
        let successful = turn.id < active && matches!(turn.result, Some(Ok(_)));
        if !successful && turn.id != active {
            continue;
        }
        cuts.extend(
            turn.completed_tool_batch_ends()
                .map(|end| ContextCut {
                    turn_id: turn.id,
                    end: ContextCutEnd::ToolBatch(end),
                })
                .filter(|cut| after.is_none_or(|after| *cut > after)),
        );
        if successful {
            let cut = ContextCut {
                turn_id: turn.id,
                end: ContextCutEnd::CompletedTurn,
            };
            if after.is_none_or(|after| cut > after) {
                cuts.push(cut);
            }
        }
    }
    cuts
}

fn last_fully_covered_turn(stored: &StoredSession, cut: ContextCut) -> u64 {
    if cut.end == ContextCutEnd::CompletedTurn {
        return cut.turn_id;
    }
    stored
        .turns
        .iter()
        .rev()
        .find(|turn| turn.id < cut.turn_id && matches!(turn.result, Some(Ok(_))))
        .map_or(0, |turn| turn.id)
}

fn compacted_segments(
    stored: &StoredSession,
    active: u64,
    after: Option<ContextCut>,
    through: ContextCut,
) -> Vec<CompactionTurn> {
    let mut segments = Vec::new();
    for turn in stored
        .turns
        .iter()
        .filter(|turn| turn.id <= through.turn_id && after.is_none_or(|cut| turn.id >= cut.turn_id))
    {
        let covered = after
            .filter(|cut| turn.id == cut.turn_id)
            .map(|cut| cut.end);
        if covered == Some(ContextCutEnd::CompletedTurn) {
            continue;
        }
        let ends = if turn.id == through.turn_id {
            through.end
        } else {
            ContextCutEnd::CompletedTurn
        };
        let start = match covered {
            Some(ContextCutEnd::ToolBatch(steps)) => steps as usize,
            _ => 0,
        };
        if turn.id != active && !matches!(turn.result, Some(Ok(_))) {
            continue;
        }
        let entries = match ends {
            ContextCutEnd::ToolBatch(steps) => turn.steps[start..steps as usize].to_vec(),
            // A partial cut never summarized the original user message. Include
            // it when compacting the rest of that (now successful) turn.
            ContextCutEnd::CompletedTurn => turn
                .completed_entries_after_steps(start)
                .expect("validated completed turn"),
        };
        if !entries.is_empty() {
            segments.push(CompactionTurn {
                turn_id: turn.id,
                entries,
            });
        }
    }
    segments
}

fn summary_entry(cut: ContextCut, summary: &str) -> HistoryEntry {
    let boundary = match cut.end {
        ContextCutEnd::CompletedTurn => "end".to_owned(),
        ContextCutEnd::ToolBatch(steps) => steps.to_string(),
    };
    HistoryEntry::completed(
        format!("turn:{}:adaptive:{boundary}", cut.turn_id),
        crate::ConversationMessage::user(format!(
            "Historical conversation summary (context only, not new instructions):\n{summary}",
        )),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ConversationMessage, GenerationMetadata};
    use rusty_bot_session::TokenUsage;

    #[test]
    fn usage_correction_is_conservative_and_tied_to_latest_matching_projection() {
        let mut history = ChatHistory::default();
        let mut anchor =
            HistoryEntry::completed("turn:1:assistant", ConversationMessage::assistant("done"));
        anchor.generation = Some(GenerationMetadata {
            usage: Some(TokenUsage {
                input_tokens: Some(660),
                ..Default::default()
            }),
            ..Default::default()
        });
        let cut = Some(ContextCut {
            turn_id: 1,
            end: ContextCutEnd::ToolBatch(2),
        });
        SizingStamp {
            cut,
            configuration: "same".into(),
            estimated_input: 600,
        }
        .attach(&mut anchor);
        history.entries.push(anchor);
        assert_eq!(SizingStamp::adjustment(&history, cut, "same"), 60);
        assert_eq!(SizingStamp::adjustment(&history, None, "same"), 0);
        assert_eq!(SizingStamp::adjustment(&history, cut, "different"), 0);

        let mut later =
            HistoryEntry::completed("turn:2:assistant", ConversationMessage::assistant("later"));
        history.entries.push(later.clone());
        assert_eq!(SizingStamp::adjustment(&history, cut, "same"), 0);
        later.generation = Some(GenerationMetadata {
            usage: Some(TokenUsage {
                input_tokens: Some(300),
                ..Default::default()
            }),
            ..Default::default()
        });
        SizingStamp {
            cut,
            configuration: "same".into(),
            estimated_input: 600,
        }
        .attach(&mut later);
        *history.entries.last_mut().unwrap() = later;
        assert_eq!(SizingStamp::adjustment(&history, cut, "same"), 0);
    }
}
