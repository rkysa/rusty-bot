//! Adaptive model-step attempts and the durable boundary between them.
use crate::{context::AdaptiveRequest, *};
use rusty_bot_session::{ContextRetryReason, RECOVERY_DRAFT_SEQUENCE_START, StorageError};
use temporalio_workflow::ActivityExecutionError;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Attempt {
    Initial,
    Recovery,
}

impl Attempt {
    pub(super) fn sequence_base(self) -> u64 {
        match self {
            Self::Initial => 0,
            Self::Recovery => RECOVERY_DRAFT_SEQUENCE_START,
        }
    }
}

pub(super) fn same_attempt(current_sequence: u64, incoming_sequence: u64) -> bool {
    (current_sequence >= RECOVERY_DRAFT_SEQUENCE_START)
        == (incoming_sequence >= RECOVERY_DRAFT_SEQUENCE_START)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdaptiveStepInput {
    pub(super) reference: GenerateReference,
    pub(super) attempt: Attempt,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum AdaptiveStepResult {
    Completed(Box<HistoryEntry>),
    NeedsRecovery {
        reason: ContextRetryReason,
        rejected_input_tokens: u64,
        response: Option<Box<HistoryEntry>>,
    },
}

impl LlmActivities {
    pub(super) async fn attempt_adaptive_step(
        &self,
        input: AdaptiveStepInput,
        run_id: &str,
        cancel: CancellationToken,
        progress: Option<ProgressTarget>,
    ) -> Result<AdaptiveStepResult, ModelError> {
        let AdaptiveStepInput { reference, attempt } = input;
        let transcript = self.load_model_step(&reference, run_id).await?;
        let stored = Arc::new(transcript.session);
        let turn = stored.turns.last().expect("validated model step");
        let recovery = turn
            .context_recoveries
            .last()
            .filter(|record| record.message_id == reference.message_id);
        let rejected_input = match (attempt, recovery) {
            (Attempt::Initial, None) => None,
            (Attempt::Recovery, Some(record)) if turn.sequence >= attempt.sequence_base() => {
                // If the *recovery* stream disconnected, its smaller projection
                // has already been committed. Resend that projection, not a second cut.
                let already_reduced = stored.runtime_revision.is_some()
                    && turn.sequence
                        >= RECOVERY_DRAFT_SEQUENCE_START + runtime::STREAM_RETRY_SEQUENCE;
                (!already_reduced).then_some((record.reason, record.rejected_input_tokens))
            }
            _ => {
                return Err(context::invalid(
                    "model attempt does not match the durable recovery state",
                ));
            }
        };
        // Errors in sizing, compaction, or storage are not provider rejections.
        let AdaptiveRequest { request, stamp, .. } = self
            .prepare_adaptive_step(&reference, run_id, &stored, rejected_input, &cancel)
            .await?;
        let result = self
            .generate_canonical(
                GenerateInput {
                    model: reference.model,
                    history: request.history,
                    message_id: request.message_id,
                    tools: request.tools,
                },
                &stored,
                reference.turn_id,
                transcript.earlier_calls_indexed,
                cancel.child_token(),
                progress,
            )
            .await;
        if cancel.is_cancelled() {
            return Err(ModelError::cancelled());
        }
        let rejected_input_tokens = stamp.estimated_input();
        match result {
            Ok(response) if length_with_calls(&response) => Err(ModelError::new(
                ModelErrorKind::Protocol,
                "length-truncated tool plan was not executed",
                false,
            )),
            Ok(response) if early_length(&response, self.provider.max_output_tokens()) => {
                match attempt {
                    Attempt::Initial => Ok(AdaptiveStepResult::NeedsRecovery {
                        reason: ContextRetryReason::EarlyLength,
                        rejected_input_tokens,
                        response: Some(Box::new(response)),
                    }),
                    Attempt::Recovery => Err(exhausted()),
                }
            }
            Ok(mut response) => {
                stamp.attach(&mut response);
                Ok(AdaptiveStepResult::Completed(Box::new(response)))
            }
            Err(error) if error.kind == ModelErrorKind::ContextOverflow => match attempt {
                Attempt::Initial => Ok(AdaptiveStepResult::NeedsRecovery {
                    reason: ContextRetryReason::ProviderOverflow,
                    rejected_input_tokens,
                    response: None,
                }),
                Attempt::Recovery => Err(ModelError {
                    provider_request_id: error.provider_request_id,
                    status: error.status,
                    provider_code: error.provider_code,
                    wire_attempt: error.wire_attempt,
                    retry_after_ms: error.retry_after_ms,
                    ..exhausted()
                }),
            },
            Err(error) => Err(error),
        }
    }

    async fn prepare_adaptive_step(
        &self,
        reference: &GenerateReference,
        run_id: &str,
        stored: &Arc<StoredSession>,
        rejected_input: Option<(ContextRetryReason, u64)>,
        cancel: &CancellationToken,
    ) -> Result<AdaptiveRequest, ModelError> {
        let mut prepared = self
            .context
            .prepare_adaptive(
                &self.provider,
                stored.clone(),
                reference.clone(),
                rejected_input,
                cancel.clone(),
            )
            .await?;
        if let Some(checkpoint) = prepared.checkpoint.take() {
            let change = SessionChange::SaveAdaptiveCheckpoint {
                run_id: run_id.into(),
                turn_id: reference.turn_id,
                message_id: reference.message_id.clone(),
                expected: stored
                    .adaptive_checkpoint_for(reference.turn_id)
                    .map(|old| old.cut),
                checkpoint,
            };
            let storage = self.storage.as_ref().expect("loaded session storage");
            commit_checkpoint(storage.as_ref(), &reference.session_id, change, cancel).await?;
        }
        if cancel.is_cancelled() {
            return Err(ModelError::cancelled());
        }
        Ok(prepared)
    }
}

async fn commit_checkpoint(
    storage: &dyn SessionStorage,
    id: &str,
    change: SessionChange,
    cancel: &CancellationToken,
) -> Result<(), ModelError> {
    // Retry only an identical CAS write, never the compactor or a model request.
    // A lost acknowledgement may mean it is already committed.
    for attempt in 0..3 {
        let write = tokio::time::timeout(
            Duration::from_secs(5),
            storage.change_summary(id, change.clone()),
        );
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(ModelError::cancelled()),
            result = write => result,
        };
        match result {
            Ok(Ok(_)) => return Ok(()),
            Ok(Err(StorageError::Backend(_))) | Err(_) => {}
            Ok(Err(_)) => {
                return Err(context::invalid(
                    "adaptive context checkpoint rejected by storage",
                ));
            }
        }
        if attempt < 2 {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(ModelError::cancelled()),
                _ = tokio::time::sleep(Duration::from_millis(100 << attempt)) => {},
            }
        }
    }
    Err(ModelError::new(
        ModelErrorKind::Network,
        "context checkpoint commit was not acknowledged",
        false,
    )
    .with_cause(rusty_bot_providers::ModelErrorCause::MissingAcknowledgment))
}

fn length_with_calls(response: &HistoryEntry) -> bool {
    response.message.tool_calls().next().is_some()
        && response
            .generation
            .as_ref()
            .and_then(|meta| meta.finish_reason.as_ref())
            == Some(&FinishReason::Length)
}

fn early_length(response: &HistoryEntry, max_output_tokens: Option<u32>) -> bool {
    let Some(limit) = max_output_tokens.filter(|limit| *limit > 0) else {
        return false;
    };
    response.message.tool_calls().next().is_none()
        && response.generation.as_ref().is_some_and(|meta| {
            meta.finish_reason == Some(FinishReason::Length)
                && meta
                    .usage
                    .as_ref()
                    .and_then(|usage| usage.output_tokens)
                    .is_some_and(|tokens| tokens < u64::from(limit))
        })
}

fn exhausted() -> ModelError {
    ModelError::new(
        ModelErrorKind::ContextOverflow,
        "model context was rejected after one recovery attempt",
        false,
    )
}

/// The first outcome is recorded in Temporal before saving the recovery marker.
/// Backing-store retries therefore cannot replay a model call or a tool effect.
pub(super) async fn generate_adaptive_response(
    ctx: &WorkflowContext<ChatSessionWorkflow>,
    reference: GenerateReference,
    initial_options: ActivityOptions,
    timeout_ms: u64,
) -> Result<Result<HistoryEntry, ModelError>, Box<ActivityExecutionError>> {
    let first = turn_control::wait_for_work(
        ctx,
        ctx.execute_activity(
            LlmActivities::generate_adaptive_step,
            AdaptiveStepInput {
                reference: reference.clone(),
                attempt: Attempt::Initial,
            },
            initial_options,
        ),
    )
    .await
    .map_err(Box::new)?;
    let (reason, rejected_input_tokens, response) = match first {
        Ok(AdaptiveStepResult::Completed(response)) => return Ok(Ok(*response)),
        Err(error) => return Ok(Err(error)),
        Ok(AdaptiveStepResult::NeedsRecovery {
            reason,
            rejected_input_tokens,
            response,
        }) => (reason, rejected_input_tokens, response),
    };
    ctx.execute_activity(
        SessionActivities::change_reference,
        ChangeInput {
            session_id: reference.session_id.clone(),
            change: SessionChange::RecordContextRecovery {
                run_id: ctx.info().run_id().into(),
                turn_id: reference.turn_id,
                message_id: reference.message_id.clone(),
                reason,
                rejected_input_tokens,
                response,
            },
        },
        storage_options(),
    )
    .await
    .map_err(Box::new)?;
    let Some(options) = turn_control::work_options(ctx, activity_options(timeout_ms)) else {
        return Ok(Err(ModelError::cancelled()));
    };
    ctx.state_mut(|state| {
        state.partial_sequence = Attempt::Recovery.sequence_base();
        if let Some(last) = state.snapshot.messages.last_mut() {
            last.message = ChatMessage::Assistant(String::new());
        }
    });
    Ok(
        match turn_control::wait_for_work(
            ctx,
            ctx.execute_activity(
                LlmActivities::generate_adaptive_step,
                AdaptiveStepInput {
                    reference,
                    attempt: Attempt::Recovery,
                },
                options,
            ),
        )
        .await
        .map_err(Box::new)?
        {
            Ok(AdaptiveStepResult::Completed(response)) => Ok(*response),
            Err(error) => Err(error),
            Ok(AdaptiveStepResult::NeedsRecovery { .. }) => Err(exhausted()),
        },
    )
}
