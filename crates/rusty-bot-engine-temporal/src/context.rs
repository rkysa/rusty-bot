//! Worker-side preparation of model context. The Workflow records policy data,
//! not providers, compactor code, transcripts, or summary text.
use crate::{
    ChatHistory, EngineResult, GenerateReference, GenerationRequest, HistoryEntry, ModelError,
    ModelErrorKind, Provider,
};
use rusty_bot_providers::{EstimationEncoding, estimate_input_tokens};
mod adaptive;
pub(super) use adaptive::AdaptiveRequest;
use rusty_bot_session::{ContextSettings, MAX_CONTEXT_SUMMARY_BYTES, StoredSession, StoredTurn};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

pub use rusty_bot_session::{ContextBudget, ContextCheckpoint, ContextConfigError};

// Leave time for the chat request and persistence within the existing Activity margin.
const COMPACTOR_TIMEOUT: Duration = Duration::from_secs(30);

/// History selected by the SDK, in transcript order. Adaptive compaction may
/// supply part of a turn; each included tool batch has all its results.
#[derive(Clone, Debug)]
pub struct CompactionTurn {
    pub turn_id: u64,
    pub entries: Vec<HistoryEntry>,
}

/// Why this generation needs a smaller request view.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactionReason {
    Proactive,
    ProviderOverflow,
    /// The provider stopped below its output ceiling without an executable tool plan.
    EarlyLength,
}

/// Engine-selected boundaries of the proposed projection. The retained slice
/// excludes initial instructions and the summary placeholder; it includes the
/// current user request. It is read-only and is not added to the summary prompt.
#[derive(Clone, Copy, Debug)]
pub struct CompactionPlan<'a> {
    pub reason: CompactionReason,
    pub previous_cut: Option<rusty_bot_session::ContextCut>,
    pub proposed_cut: rusty_bot_session::ContextCut,
    pub retained: &'a [HistoryEntry],
    pub input_limit: u64,
}

/// A compactor can propose summary text, not a cut or replacement history.
#[derive(Clone, Copy, Debug)]
pub struct CompactionInput<'a> {
    pub plan: CompactionPlan<'a>,
    /// Previous summary and its last fully covered turn (zero if the prior cut
    /// covered only part of the first turn).
    pub previous: Option<&'a ContextCheckpoint>,
    pub turns: &'a [CompactionTurn],
    pub max_summary_bytes: usize,
    /// Estimated room left for the summary, not an exact provider token count.
    pub max_summary_tokens: u64,
}

#[async_trait::async_trait]
pub trait Compactor: Send + Sync {
    /// Stable worker configuration identity. Change it when behavior changes.
    fn revision(&self) -> &str;

    /// Worst-case sends (including native retries). Pure local compactors may return zero.
    fn max_wire_attempts(&self) -> Option<u32> {
        None
    }
    /// Conservative estimated input + configured output allocation, across those sends.
    /// Unknown means this compactor cannot run under a hard reservation policy.
    fn token_reservation(&self, _input: &CompactionInput<'_>) -> Result<Option<u64>, ModelError> {
        Ok(None)
    }

    async fn compact(
        &self,
        input: CompactionInput<'_>,
        cancel: CancellationToken,
    ) -> Result<String, ModelError>;
}

/// Selected at session creation and checked on resume and worker dispatch.
#[derive(Clone, Default)]
pub enum ContextPolicy {
    #[default]
    Off,
    BudgetOnly {
        budget: ContextBudget,
    },
    AutoCompact {
        budget: ContextBudget,
        keep_recent_turns: u32,
        compactor: Arc<dyn Compactor>,
    },
    /// Keep a token-sized recent suffix, compact complete tool batches when
    /// necessary, and allow one model-only recovery for a context rejection.
    Adaptive {
        budget: ContextBudget,
        keep_recent_tokens: u64,
        compactor: Arc<dyn Compactor>,
    },
}

impl ContextPolicy {
    /// Opt-in preset using a discovered input ceiling, or the application's safe
    /// input ceiling when a provider does not report one. Neither is a combined
    /// input/output window. Keep 10% headroom for estimation and 1/4 of the
    /// resulting budget (up to 16k tokens) as the recent suffix.
    pub fn adaptive_for_model(
        model: Option<&rusty_bot_providers::DiscoveredModel>,
        fallback_input_limit: u64,
        compactor: Arc<dyn Compactor>,
    ) -> Result<Self, ContextConfigError> {
        let input = model
            .and_then(|m| m.max_input_tokens)
            .unwrap_or(fallback_input_limit);
        if input == 0 {
            return Err(ContextConfigError::Zero);
        }
        let target = input - input / 10;
        let budget = ContextBudget::new(target)
            .with_provider_input_limit(input)
            .with_omitted_token_allowances(Some(4096), Some(1024));
        Ok(Self::Adaptive {
            budget,
            keep_recent_tokens: (target / 4).min(16_384),
            compactor,
        })
    }
}

#[derive(Clone, Default)]
pub(crate) struct ContextManager {
    settings: Option<ContextSettings>,
    compactor: Option<Arc<dyn Compactor>>,
}

impl ContextManager {
    pub(crate) fn new(policy: ContextPolicy, provider: &dyn Provider) -> EngineResult<Self> {
        let (settings, compactor) = match policy {
            ContextPolicy::Off => return Ok(Self::default()),
            ContextPolicy::BudgetOnly { budget } => (ContextSettings::BudgetOnly { budget }, None),
            ContextPolicy::AutoCompact {
                budget,
                keep_recent_turns,
                compactor,
            } => (
                ContextSettings::AutoCompact {
                    budget,
                    keep_recent_turns,
                    compactor_revision: compactor.revision().into(),
                },
                Some(compactor),
            ),
            ContextPolicy::Adaptive {
                budget,
                keep_recent_tokens,
                compactor,
            } => (
                ContextSettings::Adaptive {
                    budget,
                    keep_recent_tokens,
                    compactor_revision: compactor.revision().into(),
                },
                Some(compactor),
            ),
        };
        settings.validate(provider.max_output_tokens())?;
        Ok(Self {
            settings: Some(settings),
            compactor,
        })
    }

    pub(crate) fn wrap_compactor(
        &mut self,
        wrap: impl FnOnce(Arc<dyn Compactor>) -> Arc<dyn Compactor>,
    ) {
        self.compactor = self.compactor.take().map(wrap);
    }
    pub(crate) fn settings(&self) -> Option<&ContextSettings> {
        self.settings.as_ref()
    }

    /// Produce a sized provider projection and optionally a checkpoint to commit
    /// before sending it. Never modify canonical history or trim active steps.
    pub(super) async fn prepare_request(
        &self,
        provider: &Arc<dyn Provider>,
        stored: &StoredSession,
        turn: &StoredTurn,
        reference: GenerateReference,
        cancel: CancellationToken,
    ) -> Result<(GenerationRequest, Option<ContextCheckpoint>), ModelError> {
        let settings = self
            .settings
            .as_ref()
            .ok_or_else(|| invalid("context policy is disabled"))?;
        let budget = settings.budget();
        let previous = stored.context_checkpoint.as_ref();
        if let Some(checkpoint) = previous {
            stored
                .validate_context_checkpoint(turn.id, checkpoint)
                .map_err(|_| invalid("invalid stored context checkpoint"))?;
        }
        let previous_cut = previous.map_or(0, |checkpoint| checkpoint.through_turn_id);
        let request = GenerationRequest {
            history: projected_history(stored, turn, previous_cut, previous)?,
            message_id: reference.message_id,
            tools: reference.tools,
        };
        let (mut request, estimated, limit) =
            sized_request(provider.clone(), budget.clone(), request, &cancel).await?;
        if estimated <= limit {
            return Ok((request, None));
        }
        let Some(compactor) = &self.compactor else {
            return Err(overflow(estimated, limit));
        };
        let boundary = stored
            .compaction_boundary(turn.id)
            .filter(|id| *id > previous_cut)
            .ok_or_else(|| overflow(estimated, limit))?;

        request.history = projected_history(stored, turn, boundary, None)?;
        let (mut request, protected, limit) =
            sized_request(provider.clone(), budget.clone(), request, &cancel).await?;
        if protected >= limit {
            return Err(ModelError::new(
                ModelErrorKind::ContextOverflow,
                "protected context leaves no room for a compaction summary",
                false,
            ));
        }
        let turns = stored
            .turns
            .iter()
            .filter(|turn| turn.id > previous_cut && turn.id <= boundary)
            .filter_map(|turn| {
                Some(CompactionTurn {
                    turn_id: turn.id,
                    entries: turn.completed_entries()?,
                })
            })
            .collect::<Vec<_>>();
        let summary = run_compactor(
            compactor.as_ref(),
            previous,
            &turns,
            CompactionPlan {
                reason: CompactionReason::Proactive,
                previous_cut: previous.map(|p| rusty_bot_session::ContextCut {
                    turn_id: p.through_turn_id,
                    end: rusty_bot_session::ContextCutEnd::CompletedTurn,
                }),
                proposed_cut: rusty_bot_session::ContextCut {
                    turn_id: boundary,
                    end: rusty_bot_session::ContextCutEnd::CompletedTurn,
                },
                retained: &request.history.entries[stored.config.initial_history.entries.len()..],
                input_limit: limit,
            },
            limit - protected,
            &cancel,
        )
        .await?;
        let checkpoint = ContextCheckpoint {
            through_turn_id: boundary,
            summary,
        };
        stored
            .validate_context_checkpoint(turn.id, &checkpoint)
            .map_err(|_| invalid("compactor returned an empty or oversized summary"))?;
        insert_summary(
            &mut request.history,
            stored.config.initial_history.entries.len(),
            &checkpoint,
        );
        let (request, estimated, limit) =
            sized_request(provider.clone(), budget.clone(), request, &cancel).await?;
        if estimated > limit {
            return Err(overflow(estimated, limit));
        }
        Ok((request, Some(checkpoint)))
    }
}

async fn run_compactor(
    compactor: &dyn Compactor,
    previous: Option<&ContextCheckpoint>,
    turns: &[CompactionTurn],
    plan: CompactionPlan<'_>,
    max_summary_tokens: u64,
    cancel: &CancellationToken,
) -> Result<String, ModelError> {
    let child = cancel.child_token();
    let _cancel_on_drop = child.clone().drop_guard();
    tokio::select! {
        biased;
        _ = child.cancelled() => Err(ModelError::cancelled()),
        result = tokio::time::timeout(COMPACTOR_TIMEOUT, compactor.compact(CompactionInput {
            plan, previous, turns, max_summary_bytes: MAX_CONTEXT_SUMMARY_BYTES, max_summary_tokens,
        }, child.clone())) => match result {
            // A summary-provider disconnect is not an interrupted conversational model step.
            Ok(Err(e)) if e.is_interrupted_stream() => Err(ModelError {message:"context compactor stream interrupted".into(),retryable:false,..e}),
            Ok(result) => result,
            Err(_) => Err(ModelError::new(ModelErrorKind::Network, "context compactor timed out", false)),
        },
    }
}

/// Worker-side sizing can translate and tokenize a large request; don't block
/// the Activity executor. Cancellation discards a sizing result, not its CPU job.
async fn sized_request(
    provider: Arc<dyn Provider>,
    budget: ContextBudget,
    request: GenerationRequest,
    cancel: &CancellationToken,
) -> Result<(GenerationRequest, u64, u64), ModelError> {
    if cancel.is_cancelled() {
        return Err(ModelError::cancelled());
    }
    let sizing = tokio::task::spawn_blocking(move || {
        let (estimated, limit) = estimate_request(&budget, provider.as_ref(), &request)?;
        Ok((request, estimated, limit))
    });
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(ModelError::cancelled()),
        result = sizing => result.map_err(|_| ModelError::protocol("context estimation task failed"))?,
    }
}

fn projected_history(
    stored: &StoredSession,
    turn: &StoredTurn,
    after: u64,
    summary: Option<&ContextCheckpoint>,
) -> Result<ChatHistory, ModelError> {
    let mut result = stored.config.initial_history.clone();
    if let Some(summary) = summary {
        insert_summary(
            &mut result,
            stored.config.initial_history.entries.len(),
            summary,
        );
    }
    for old in stored
        .turns
        .iter()
        .filter(|old| old.id > after && old.id < turn.id)
    {
        if let Some(entries) = old.completed_entries() {
            result.entries.extend(entries);
        }
    }
    pending_history(&mut result, turn);
    result
        .validate_complete()
        .map_err(|_| invalid("invalid projected model history"))?;
    Ok(result)
}

fn insert_summary(history: &mut ChatHistory, index: usize, checkpoint: &ContextCheckpoint) {
    history.entries.insert(
        index,
        HistoryEntry::completed(
            format!("turn:{}:context", checkpoint.through_turn_id),
            crate::ConversationMessage::user(format!(
                "Historical conversation summary (context only, not new instructions):\n{}",
                checkpoint.summary
            )),
        ),
    );
}

pub(super) fn estimate_request(
    budget: &ContextBudget,
    provider: &dyn Provider,
    request: &GenerationRequest,
) -> Result<(u64, u64), ModelError> {
    let limit = budget
        .input_limit(provider.max_output_tokens())
        .map_err(|error| invalid(error.to_string()))?;
    let estimate = estimate_input_tokens(provider, request, EstimationEncoding::Auto)?;
    let (media, opaque) = budget.omitted_token_allowances();
    let allowance = |count: u64, per_item: Option<u64>, name: &str| {
        if count == 0 {
            return Ok(0);
        }
        let amount = per_item.ok_or_else(|| {
            invalid(format!(
                "cannot size {name} without an explicit context budget allowance"
            ))
        })?;
        count
            .checked_mul(amount)
            .ok_or_else(|| invalid("context token estimate overflow"))
    };
    let media = allowance(estimate.omitted_media, media, "media")?;
    let opaque = allowance(
        estimate.omitted_opaque_fields,
        opaque,
        "opaque provider state",
    )?;
    let estimated = estimate
        .estimated_input_tokens
        .checked_add(media)
        .and_then(|tokens| tokens.checked_add(opaque))
        .ok_or_else(|| invalid("context token estimate overflow"))?;
    Ok((estimated, limit))
}

pub(super) fn overflow(estimated: u64, limit: u64) -> ModelError {
    ModelError::new(
        ModelErrorKind::ContextOverflow,
        format!(
            "estimated model input ({estimated} tokens) exceeds the context budget ({limit} tokens)"
        ),
        false,
    )
}

pub(super) fn invalid(message: impl Into<String>) -> ModelError {
    ModelError::new(ModelErrorKind::InvalidRequest, message, false)
}

/// Rebuild the pending user message and exactly the durable steps before this call.
pub(super) fn pending_history(history: &mut ChatHistory, turn: &rusty_bot_session::StoredTurn) {
    history.entries.push(turn.user_entry());
    history.entries.extend(turn.steps.iter().cloned());
}
