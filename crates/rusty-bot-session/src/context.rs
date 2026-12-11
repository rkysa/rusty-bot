//! Durable context policy and projection metadata; never part of the transcript.
use serde::{Deserialize, Serialize};

/// Maximum stored summary size including UTF-8 text, before prompt framing.
pub const MAX_CONTEXT_SUMMARY_BYTES: usize = 16 * 1024;

/// Input budget for one translated model request, including tool definitions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextBudget {
    max_input_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    provider_input_limit: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    window: Option<Window>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tokens_per_media: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tokens_per_opaque_field: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Window {
    tokens: u64,
    output_reserve: u64,
    safety_margin: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ContextConfigError {
    #[error("context limits and allowances must be positive")]
    Zero,
    #[error("output reserve is below the provider's configured output limit")]
    OutputReserve,
    #[error("output reserve and safety margin leave no room for input")]
    Window,
    #[error("invalid compactor revision or retention target")]
    Compactor,
}

impl ContextBudget {
    pub fn new(max_input_tokens: u64) -> Self {
        Self {
            max_input_tokens,
            provider_input_limit: None,
            window: None,
            tokens_per_media: None,
            tokens_per_opaque_field: None,
        }
    }

    /// Optional independent model input ceiling (for example, from model discovery).
    pub fn with_provider_input_limit(mut self, tokens: u64) -> Self {
        self.provider_input_limit = Some(tokens);
        self
    }

    /// Optional combined window. If the provider exposes its output limit,
    /// `output_reserve` must cover it. Otherwise the caller supplies the reserve.
    pub fn with_context_window(
        mut self,
        tokens: u64,
        output_reserve: u64,
        safety_margin: u64,
    ) -> Self {
        self.window = Some(Window {
            tokens,
            output_reserve,
            safety_margin,
        });
        self
    }

    /// Explicit per-item estimates for items the text tokenizer omits. With no
    /// allowance for an encountered kind, budgeting fails rather than counting zero.
    pub fn with_omitted_token_allowances(
        mut self,
        media: Option<u64>,
        opaque_field: Option<u64>,
    ) -> Self {
        self.tokens_per_media = media;
        self.tokens_per_opaque_field = opaque_field;
        self
    }

    pub fn input_limit(
        &self,
        provider_output_limit: Option<u32>,
    ) -> Result<u64, ContextConfigError> {
        if self.max_input_tokens == 0
            || self.provider_input_limit == Some(0)
            || self.tokens_per_media == Some(0)
            || self.tokens_per_opaque_field == Some(0)
        {
            return Err(ContextConfigError::Zero);
        }
        let mut limit = self
            .max_input_tokens
            .min(self.provider_input_limit.unwrap_or(u64::MAX));
        if let Some(window) = &self.window {
            if window.output_reserve == 0 {
                return Err(ContextConfigError::Zero);
            }
            if provider_output_limit.is_some_and(|tokens| u64::from(tokens) > window.output_reserve)
            {
                return Err(ContextConfigError::OutputReserve);
            }
            let input = window
                .tokens
                .checked_sub(window.output_reserve)
                .and_then(|tokens| tokens.checked_sub(window.safety_margin))
                .filter(|tokens| *tokens > 0)
                .ok_or(ContextConfigError::Window)?;
            limit = limit.min(input);
        }
        Ok(limit)
    }

    pub fn omitted_token_allowances(&self) -> (Option<u64>, Option<u64>) {
        (self.tokens_per_media, self.tokens_per_opaque_field)
    }
}

/// Serializable part of the context policy. The compactor itself lives in the worker.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum ContextSettings {
    BudgetOnly {
        budget: ContextBudget,
    },
    AutoCompact {
        budget: ContextBudget,
        keep_recent_turns: u32,
        compactor_revision: String,
    },
    Adaptive {
        budget: ContextBudget,
        keep_recent_tokens: u64,
        compactor_revision: String,
    },
}

impl ContextSettings {
    pub fn budget(&self) -> &ContextBudget {
        match self {
            Self::BudgetOnly { budget }
            | Self::AutoCompact { budget, .. }
            | Self::Adaptive { budget, .. } => budget,
        }
    }

    pub fn is_adaptive(&self) -> bool {
        matches!(self, Self::Adaptive { .. })
    }

    pub fn validate(&self, provider_output_limit: Option<u32>) -> Result<(), ContextConfigError> {
        let input_limit = self.budget().input_limit(provider_output_limit)?;
        let revision = match self {
            Self::BudgetOnly { .. } => return Ok(()),
            Self::AutoCompact {
                keep_recent_turns,
                compactor_revision,
                ..
            } if *keep_recent_turns <= 1_000 => compactor_revision,
            Self::Adaptive {
                keep_recent_tokens,
                compactor_revision,
                ..
            } if *keep_recent_tokens <= input_limit => compactor_revision,
            _ => return Err(ContextConfigError::Compactor),
        };
        if revision.is_empty()
            || revision.len() > 128
            || !revision
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._:-/".contains(&b))
        {
            return Err(ContextConfigError::Compactor);
        }
        Ok(())
    }
}

/// Latest validated summary of successful turns through an inclusive durable turn ID.
/// Raw turns and initial history are never removed or rewritten.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextCheckpoint {
    pub through_turn_id: u64,
    pub summary: String,
}

/// Inclusive projection cut. A completed turn sorts after all its tool batches.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ContextCut {
    pub turn_id: u64,
    pub end: ContextCutEnd,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextCutEnd {
    /// Number of durable steps covered, including every result of the last call batch.
    ToolBatch(u32),
    CompletedTurn,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdaptiveCheckpoint {
    pub cut: ContextCut,
    pub summary: String,
}

/// Sequence partition for one same-step retry. Old draft Signals never catch up.
pub const RECOVERY_DRAFT_SEQUENCE_START: u64 = 1 << 63;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextRetryReason {
    ProviderOverflow,
    EarlyLength,
}

/// Durable evidence of an abandoned model attempt, never model-visible context.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextRecovery {
    pub message_id: String,
    pub reason: ContextRetryReason,
    pub rejected_input_tokens: u64,
    pub response: Option<rusty_bot_messages::HistoryEntry>,
}
