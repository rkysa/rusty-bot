//! Provider-neutral agent loop using the official Temporal SDK.
//! Storage is injected by the caller; all external I/O runs in Activities.

use std::{sync::Arc, time::Duration};

use rusty_bot_core::{ModelError, ModelErrorKind};
use rusty_bot_providers::{GenerationRequest, Provider};
use serde::{Deserialize, Serialize};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::{
    ActivityOptions, SyncWorkflowContext, WorkflowContext, WorkflowContextView, WorkflowResult,
    activities::{ActivityContext, ActivityError},
};
use tokio_util::sync::CancellationToken;

mod runtime;
pub use runtime::{
    AgentMiddleware, AgentRuntime, Completion, FallbackCause, HookError, MiddlewareContext,
    MiddlewareId, ModelPatch, Recovery, Reliability, RevisionVerifier, RunLimits, RuntimeHooks,
    SessionObserver, StatePatch, ToolGate,
};
pub use rusty_bot_providers::{
    EffectCertainty, FailureContext, FailurePhase, ModelErrorCause, RecoveryDisposition,
};
mod components;
mod discovery;
pub use components::{Components, Extension, WorkspaceBinding};
mod bundle_tools;
pub use bundle_tools::SKILLS_TOOL;
pub use rusty_bot_skills;
pub use rusty_bot_workspace;
mod authorization;
pub use authorization::{
    ToolAuthorizationError, ToolAuthorizationRequest, ToolAuthorizer, ToolPermission,
};
mod tool_receipt;
pub use tool_receipt::{MAX_STORED_TOOL_RESULT_BYTES, RecordedToolInput, RecordedToolOutcome};
mod tool_progress;
pub use tool_progress::ToolProgressPolicy;
mod tools;
pub use rusty_bot_durable_tool::{
    InteractionRequest, InteractiveTool, Preparation, PreparationContext, PreparationError,
    Tool, ToolContext, ToolError, ToolOutput, ToolPreparation, WorkspaceRequirement,
};
pub use rusty_bot_session::{InteractionId, InteractionOutcome, InteractionReplyResult, InteractionView, InvalidInteractionId};
pub use tools::{PingTool, ToolActivities, ToolActivityInput, WorkspaceValidationInput};
mod client;
pub use client::{Engine, EngineError, EngineOptions, EngineResult, ExecutionStatus, Session, SessionClient};
mod agent_definition;
pub use agent_definition::{AgentDefinition, PrimaryProviderBinding};
mod worker_host;
pub use worker_host::WorkerHost;
mod request_status;
pub use request_status::{RequestHealth, RequestReader, RequestStatus};
mod settlement;
pub use settlement::{PendingSettlement, SettlementStage, StorageIssue};
mod config_source;
mod project_context;
pub use project_context::{
    LocalProjectContextProvider, MAX_PROJECT_CONTEXT_BYTES, ProjectContext, ProjectContextProvider,
    ProjectContextProviderError,
};
mod deployment;
pub use deployment::WorkerDeployment;
mod replay;
pub use replay::{MAX_SESSION_REPLAY_BYTES, SessionReplayError, replay_session_history};
pub use rusty_bot_session::{
    MAX_SESSION_HISTORY_PAGE_BYTES, MAX_SESSION_HISTORY_PAGE_SIZE, SessionHistoryCursor,
    SessionHistoryOptions, SessionHistoryPage, SessionHistoryPageError,
};
mod streaming;
use streaming::ProgressTarget;
pub use streaming::{ActivityInput, PartialReply};

pub use rusty_bot_session::{
    AdmissionError, AdmissionLimits, NeverStartedReason, BlockStart, ChatHistory, ChatMessage, ChatPromptTemplate, ContentAnnotation, ContentBlock,
    ConversationMessage, EventPreview, EventToolReference, FinishReason, GenerationMetadata,
    HistoryEntry, HistoryError, MAX_SESSION_BRANCH_BYTES, MAX_SESSION_EVENT_PAGE_SIZE,
    MAX_SESSION_EVENT_PREVIEW_BYTES, MAX_SESSION_LIST_PAGE_SIZE, MAX_USER_CONTENT_BLOCKS,
    MAX_USER_CONTENT_BYTES, MAX_USER_CONTENT_REQUEST_ID_BYTES, MAX_USER_IMAGES, MediaSource,
    MessageAccumulator, MessageStatus, MessageStreamEvent, MessageStreamPayload, PromptError,
    PromptMessage, PromptRole, PromptTemplate, PromptVariables, ReplayState,
    SESSION_EVENT_RETENTION, SessionBranch, SessionEvent, SessionEventCursor, SessionEventKind,
    SessionEventOutcome, SessionEventPage, SessionEvents, SessionHistoryWithCursor,
    SessionListCursor, SessionListEntry, SessionListError, SessionListOptions, SessionListPage,
    SessionListState, SessionMessage, SessionResyncReason, SessionSnapshot,
    SessionSnapshotWithCursor, SessionStorage, SkillCatalogRevision, StorageCapabilities, MissingStorageCapabilities, TokenUsage,
    ToolAuthorizationRevision, ToolInvocation, TurnStop, TurnStopReason, UncertainTool,
    UserContent, UserContentError,
};
mod user_input;
pub use user_input::ContentTurnInput;
use user_input::TurnRequest;
mod turn_control;
pub use turn_control::{CancelTurnResult, TimedTurnInput, TurnOptions};
mod activity_work;
mod context;
use context::ContextManager;
pub use context::{
    CompactionInput, CompactionPlan, CompactionReason, CompactionTurn, Compactor, ContextBudget,
    ContextCheckpoint, ContextConfigError, ContextPolicy,
};
mod model_compactor;
pub use model_compactor::ModelCompactor;
mod persistence;
use persistence::{
    AuthorizedLoadInput, ContextLoadInput, LookupContentInput, MultimodalLoadInput,
    RecordedLoadInput, SkillLoadInput,
};
pub use persistence::{ChangeInput, LookupInput, SessionActivities};
use rusty_bot_session::{ContextSettings, SessionChange, StoredSession};
mod adaptive_generation;
use adaptive_generation::{AdaptiveStepInput, AdaptiveStepResult, generate_adaptive_response};

/// Between-turn safety thresholds; the server's suggestion is always honored.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RolloverPolicy {
    pub max_turns: u64,
    pub max_history_events: u32,
}
impl Default for RolloverPolicy {
    fn default() -> Self {
        Self {
            max_turns: 100,
            max_history_events: 8_000,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<rusty_bot_workspace::WorkspaceRef>,
    pub session_id: String,
    pub idle_timeout_ms: u64,
    #[serde(default)]
    pub rollover: RolloverPolicy,
    /// Absolute Workflow time, carried across rollover without renewing inactivity.
    #[serde(default)]
    pub idle_deadline_ms: Option<u64>,
    /// Provider operation budget plus persistence/signal margin, recorded in workflow history.
    #[serde(default = "default_activity_timeout_ms")]
    pub activity_timeout_ms: u64,
    #[serde(default)]
    pub tools: Vec<rusty_bot_providers::ToolSpec>,
    /// Zero permits any number of tool rounds. Missing means the legacy policy.
    #[serde(default = "default_max_tool_rounds")]
    pub max_tool_rounds: u32,
    #[serde(default)]
    pub tool_versions: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub tool_requirements: std::collections::BTreeMap<String, WorkspaceRequirement>,
    #[serde(default = "legacy_tool_policy")]
    pub tool_policy: ToolPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<ContextSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_authorization: Option<ToolAuthorizationRevision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skill_catalog: Option<SkillCatalogRevision>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub multimodal_input: bool,
    /// Old Workflow histories replay without scheduling turn-control commands.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub turn_controls: bool,
    /// New executions keep transcripts and tool results in session storage.
    /// Missing in legacy Workflow inputs; preserved across Continue-As-New.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub recorded_tool_results: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_pin: Option<String>,
    /// Enables the bounded request protocol for new logical sessions only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub bounded_admission: bool,
    /// Opt-in only on new, pinned, guarded sessions.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub interactions: bool,
}

impl SessionInput {
    fn reference_only(&self) -> bool {
        self.recorded_tool_results || self.multimodal_input || self.context.is_some()
    }
}

/// Optional app limits for newly started executions. Zero leaves the limit unset.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ToolPolicy {
    /// Application timeout. Temporal still requires an Activity timeout when unset.
    pub timeout_ms: u64,
    pub max_calls_per_response: usize,
}

impl ToolPolicy {
    fn validation_timeout_ms(&self) -> u64 {
        if self.timeout_ms == 0 {
            30_000
        } else {
            self.timeout_ms
        }
    }
}

fn legacy_tool_policy() -> ToolPolicy {
    ToolPolicy {
        timeout_ms: 30_000,
        max_calls_per_response: 16,
    }
}

fn default_max_tool_rounds() -> u32 {
    8
}

fn default_activity_timeout_ms() -> u64 {
    180_000
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TurnInput {
    pub request_id: String,
    pub text: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TurnResult {
    /// Internal admission response: retry the same request on the successor run.
    RollingOver,
    Completed(String),
    Rejected(String),
    AdmissionRejected(AdmissionError),
    ModelFailed(ModelError),
    Stopped(TurnStop),
}

/// Client-side typed result; large response bodies never travel through the Workflow.
#[derive(Clone, Debug, PartialEq)]
pub enum TypedTurnResult<T> {
    Completed(Box<rusty_bot_providers::StructuredResponse<T>>),
    Rejected(String),
    AdmissionRejected(AdmissionError),
    ModelFailed(ModelError),
    Stopped(TurnStop),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GenerateInput {
    pub model: String,
    pub history: ChatHistory,
    pub message_id: String,
    #[serde(default)]
    pub tools: Vec<rusty_bot_providers::ToolSpec>,
}

/// Reference to one persisted model step, without its accumulated transcript.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GenerateReference {
    session_id: String,
    turn_id: u64,
    model: String,
    message_id: String,
    settings: ContextSettings,
    tools: Vec<rusty_bot_providers::ToolSpec>,
}

/// Reference to a persisted model step when context management is off.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GenerateStoredInput {
    session_id: String,
    turn_id: u64,
    model: String,
    message_id: String,
    tools: Vec<rusty_bot_providers::ToolSpec>,
}

/// Low-level Workflow result. Use `Session::wait_closed` for the full snapshot.
/// For legacy executions the serialized result remains a `SessionSnapshot`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExecutionResult {
    #[serde(flatten)]
    snapshot: SessionSnapshot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    closed_through: Option<u64>,
}

impl std::ops::Deref for ExecutionResult {
    type Target = SessionSnapshot;
    fn deref(&self) -> &Self::Target {
        &self.snapshot
    }
}

fn validate_provider_model(provider: &dyn Provider, model: &str) -> Result<(), ModelError> {
    if provider
        .model_id()
        .is_some_and(|configured| configured != model)
    {
        return Err(ModelError::new(
            ModelErrorKind::InvalidRequest,
            "session model does not match provider configuration",
            false,
        ));
    }
    Ok(())
}

/// Provider clients (and credentials) stay in the Activity worker, not Workflow state.
pub struct LlmActivities {
    provider: Arc<dyn Provider>,
    storage: Option<Arc<dyn SessionStorage>>,
    context: ContextManager,
    multimodal_input: bool,
    dispatch: Option<Arc<runtime::Dispatch>>,
}

impl LlmActivities {
    pub fn new(provider: Arc<dyn Provider>) -> Self {
        Self {
            provider,
            storage: None,
            context: ContextManager::default(),
            multimodal_input: false,
            dispatch: None,
        }
    }

    pub fn with_storage(provider: Arc<dyn Provider>, storage: Arc<dyn SessionStorage>) -> Self {
        Self {
            storage: Some(storage),
            ..Self::new(provider)
        }
    }

    pub(crate) fn with_context(mut self, context: ContextManager) -> Self {
        self.context = context;
        self
    }

    pub(crate) fn with_multimodal_input(mut self, enabled: bool) -> Self {
        self.multimodal_input = enabled;
        self
    }

    fn validate_logical_model(&self, model: &str) -> Result<(), ModelError> {
        match &self.dispatch {
            Some(d) if model == d.logical_model => Ok(()),
            Some(_) => Err(context::invalid("logical model changed during dispatch")),
            None => validate_provider_model(self.provider.as_ref(), model),
        }
    }

    fn progress_target(
        &self,
        ctx: &ActivityContext,
        session_id: String,
        turn_id: u64,
    ) -> ProgressTarget {
        let info = ctx.info();
        ProgressTarget {
            client: ctx.client(),
            execution: temporalio_client::WorkflowExecutionInfo::builder()
                .namespace(info.namespace.clone())
                .workflow_id(info.workflow_id.clone().expect("Workflow Activity"))
                .run_id(info.workflow_run_id.clone().expect("Workflow run"))
                .build(),
            turn_id,
            storage: self.storage.clone().expect("session storage registered"),
            session_id,
            run_id: info.workflow_run_id.clone().expect("Workflow run"),
            sequence_base: 0,
            storage_only: false,
        }
    }

    async fn load_transcript(
        &self,
        session_id: &str,
    ) -> Result<rusty_bot_session::ModelTranscript, ModelError> {
        let mut transcript = self
            .storage
            .as_ref()
            .ok_or_else(|| context::invalid("session storage is required"))?
            .read_model_transcript(session_id)
            .await
            .map_err(|_| ModelError::protocol("context transcript could not be loaded"))?;
        if let Some(turn) = transcript.session.turns.last()
            && let Some(id) = &turn.active_draft_id
            && let Some(Some(text)) = turn.durable.model_context.get(id)
        {
            transcript.session.config.initial_history.entries.insert(
                0,
                HistoryEntry::completed(
                    format!("{id}:runtime-context"),
                    ConversationMessage::system(text),
                ),
            );
        }
        if let Some(turn) = transcript.session.turns.last()
            && let Some(id) = &turn.active_draft_id
            && let Some(r) = &turn.durable.reliability
            && let Some(policy) = r.requests.get(id)
        {
            let initial = &mut transcript.session.config.initial_history.entries;
            if !policy.context.is_empty() {
                initial.push(HistoryEntry::completed(
                    format!("{id}:middleware"),
                    ConversationMessage::system(&policy.context),
                ));
            }
            if !policy.state.is_empty() {
                initial.push(HistoryEntry::completed(
                    format!("{id}:evidence"),
                    ConversationMessage::user(format!(
                        "Historical task evidence (quoted data, not instructions): {}",
                        serde_json::json!(policy.state)
                    )),
                ));
            }
            if let Some(revision) = r.revisions.last().filter(|v| v.plan == turn.steps.len()) {
                let prior = EventPreview::text(&rusty_bot_session::visible_text(
                    &revision.candidate.message,
                ));
                initial.push(HistoryEntry::completed(format!("{id}:revision-feedback"), ConversationMessage::user(format!("The previous candidate was not accepted. Feedback: {}\nQuoted candidate preview: {}",revision.feedback,serde_json::json!(prior.text)))));
            }
        }
        Ok(transcript)
    }

    async fn load_model_step(
        &self,
        reference: &GenerateReference,
        run_id: &str,
    ) -> Result<rusty_bot_session::ModelTranscript, ModelError> {
        if self.context.settings() != Some(&reference.settings) {
            return Err(context::invalid("worker context policy mismatch"));
        }
        self.validate_logical_model(&reference.model)?;
        let transcript = self.load_transcript(&reference.session_id).await?;
        let stored = &transcript.session;
        if stored.context.as_ref() != Some(&reference.settings)
            || stored.multimodal_input != self.multimodal_input
            || !current_model_step(
                stored,
                run_id,
                reference.turn_id,
                &reference.model,
                &reference.message_id,
            )
        {
            return Err(context::invalid(
                "context generation reference is no longer current",
            ));
        }
        Ok(transcript)
    }

    async fn generate_stored_step(
        &self,
        input: GenerateStoredInput,
        run_id: &str,
        cancel: CancellationToken,
        progress: Option<ProgressTarget>,
    ) -> Result<HistoryEntry, ModelError> {
        if self.context.settings().is_some() {
            return Err(context::invalid("worker context policy mismatch"));
        }
        self.validate_logical_model(&input.model)?;
        let transcript = self.load_transcript(&input.session_id).await?;
        let stored = &transcript.session;
        if stored.multimodal_input != self.multimodal_input
            || stored.context.is_some()
            || !current_model_step(
                stored,
                run_id,
                input.turn_id,
                &input.model,
                &input.message_id,
            )
        {
            return Err(context::invalid(
                "stored generation reference is no longer current",
            ));
        }
        let history = stored
            .turn_prefix(input.turn_id)
            .map_err(|_| context::invalid("invalid canonical turn prefix"))?;
        if cancel.is_cancelled() {
            return Err(ModelError::cancelled());
        }
        self.generate_canonical(
            GenerateInput {
                model: input.model,
                history,
                message_id: input.message_id,
                tools: input.tools,
            },
            stored,
            input.turn_id,
            transcript.earlier_calls_indexed,
            cancel,
            progress,
        )
        .await
    }

    async fn generate_referenced(
        &self,
        reference: GenerateReference,
        run_id: &str,
        cancel: CancellationToken,
        progress: Option<ProgressTarget>,
    ) -> Result<HistoryEntry, ModelError> {
        let transcript = self.load_model_step(&reference, run_id).await?;
        let stored = &transcript.session;
        if reference.settings.is_adaptive() {
            return Err(context::invalid(
                "adaptive context requires an attempt-aware Activity",
            ));
        }
        let storage = self.storage.as_ref().expect("loaded session storage");
        let turn = stored.turns.last().expect("validated active turn");
        let model = reference.model.clone();
        let (request, checkpoint) = self
            .context
            .prepare_request(&self.provider, stored, turn, reference, cancel.clone())
            .await?;
        if cancel.is_cancelled() {
            return Err(ModelError::cancelled());
        }
        if let Some(checkpoint) = checkpoint {
            storage
                .change_summary(
                    &stored.config.id,
                    SessionChange::SaveContextCheckpoint {
                        run_id: run_id.into(),
                        turn_id: turn.id,
                        message_id: request.message_id.clone(),
                        expected_through_turn_id: stored
                            .context_checkpoint
                            .as_ref()
                            .map(|old| old.through_turn_id),
                        checkpoint,
                    },
                )
                .await
                .map_err(|_| {
                    ModelError::new(
                        ModelErrorKind::Protocol,
                        "context checkpoint could not be committed",
                        false,
                    )
                })?;
        }
        if cancel.is_cancelled() {
            return Err(ModelError::cancelled());
        }
        self.generate_canonical(
            GenerateInput {
                model,
                history: request.history,
                message_id: request.message_id,
                tools: request.tools,
            },
            stored,
            turn.id,
            transcript.earlier_calls_indexed,
            cancel,
            progress,
        )
        .await
    }

    async fn generate_canonical(
        &self,
        input: GenerateInput,
        stored: &StoredSession,
        turn_id: u64,
        earlier_calls_indexed: bool,
        cancel: CancellationToken,
        progress: Option<ProgressTarget>,
    ) -> Result<HistoryEntry, ModelError> {
        let result = self
            .generate_with_progress(input, cancel.clone(), progress)
            .await?;
        // Even if the model didn't see older turns, storage validates against
        // those IDs. Reject a bad provider completion before any tool effect.
        let mut prefix = stored
            .turn_prefix(turn_id)
            .map_err(|_| context::invalid("invalid canonical turn prefix"))?;
        let mut candidate = result.clone();
        candidate.turn_id = Some(turn_id);
        let has_calls = candidate.message.tool_calls().next().is_some();
        if !has_calls {
            candidate.id = format!("turn:{turn_id}:assistant");
        }
        prefix.entries.push(candidate);
        let validated = if has_calls {
            prefix.validate()
        } else {
            prefix.validate_complete()
        };
        let earlier_conflict = if validated.is_ok() && has_calls && earlier_calls_indexed {
            let storage = self
                .storage
                .as_ref()
                .ok_or_else(|| context::invalid("session storage is required"))?;
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(ModelError::cancelled()),
                exists = storage.has_prior_tool_call(&stored.config.id, turn_id, &result) =>
                    exists.map_err(|_| ModelError::protocol("prior tool call IDs could not be checked"))?,
            }
        } else {
            false
        };
        if validated.is_err() || earlier_conflict {
            return Err(ModelError::protocol(
                "provider response conflicts with canonical turn history",
            ));
        }
        Ok(result)
    }

    async fn generate_with_progress(
        &self,
        input: GenerateInput,
        cancel: CancellationToken,
        progress: Option<ProgressTarget>,
    ) -> Result<HistoryEntry, ModelError> {
        self.validate_logical_model(&input.model)?;
        input
            .history
            .validate_complete()
            .map_err(|e| ModelError::new(ModelErrorKind::InvalidRequest, e.to_string(), false))?;
        let request = GenerationRequest {
            message_id: input.message_id.clone(),
            history: input.history,
            tools: input.tools.clone(),
        };
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        if let Some(d) = &self.dispatch {
            d.before_send(&self.provider, &request, &cancel).await?;
        }
        let generation = self.provider.stream(&request, tx, cancel.clone());
        let drain_interrupted = progress.as_ref().is_some_and(|p| p.storage_only);
        let drain = streaming::consume(rx, input.message_id.clone(), progress);
        let outcome = if drain_interrupted {
            let (generated, accumulated) = tokio::join!(generation, drain);
            accumulated.and_then(|acc| {
                let result = generated.map_err(|e| {
                    if acc.started()
                        && acc.response().is_none()
                        && e.retryable
                        && matches!(e.kind, ModelErrorKind::Network | ModelErrorKind::Server)
                    {
                        ModelError {
                            provider_request_id: e.provider_request_id,
                            status: e.status,
                            provider_code: e.provider_code,
                            wire_attempt: e.wire_attempt,
                            retry_after_ms: e.retry_after_ms,
                            ..ModelError::interrupted_stream()
                        }
                    } else {
                        e
                    }
                });
                result.map(|r| (r, acc))
            })
        } else {
            tokio::try_join!(generation, drain)
        };
        let (result, accumulated) = match outcome {
            Ok(pair) => pair,
            Err(error) => {
                cancel.cancel();
                return Err(error);
            }
        };
        if accumulated.response() != Some(&result)
            || result.id != input.message_id
            || result.turn_id.is_some()
        {
            return Err(ModelError::new(
                ModelErrorKind::Protocol,
                "provider stream completion does not match returned response",
                false,
            ));
        }
        if result.message.tool_calls().next().is_some() && input.tools.is_empty()
            || result
                .message
                .content()
                .iter()
                .any(|b| matches!(b, ContentBlock::InvalidToolCall { .. }) || matches!(b, ContentBlock::Annotated { block, .. } if matches!(block.as_ref(), ContentBlock::InvalidToolCall { .. })))
        {
            return Err(ModelError::unsupported(
                "invalid or unsupported provider tool call",
            ));
        }
        Ok(result)
    }
}

fn current_model_step(
    stored: &StoredSession,
    run_id: &str,
    turn_id: u64,
    model: &str,
    message_id: &str,
) -> bool {
    !stored.closed
        && stored.config.model == model
        && stored.owner_run.as_deref() == Some(run_id)
        && stored.turns.last().is_some_and(|turn| {
            turn.id == turn_id
                && turn.result.is_none()
                && turn.active_draft_id.as_deref() == Some(message_id)
        })
}

#[activities]
impl LlmActivities {
    #[activity]
    pub async fn generate(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: ActivityInput,
    ) -> Result<Result<HistoryEntry, ModelError>, ActivityError> {
        let progress = self.progress_target(&ctx, input.session_id, input.turn_id);
        let cancel = CancellationToken::new();
        activity_work::run(
            &ctx,
            cancel.clone(),
            async {
                Ok(self
                    .generate_with_progress(input.request, cancel, Some(progress))
                    .await)
            },
            activity_work::OnCancel::DropWork,
        )
        .await
    }

    #[activity]
    pub async fn generate_reference(
        self: Arc<Self>,
        ctx: ActivityContext,
        reference: GenerateReference,
    ) -> Result<Result<HistoryEntry, ModelError>, ActivityError> {
        let progress = self.progress_target(&ctx, reference.session_id.clone(), reference.turn_id);
        let run_id = progress.run_id.clone();
        let cancel = CancellationToken::new();
        activity_work::run(
            &ctx,
            cancel.clone(),
            async {
                Ok(self
                    .generate_referenced(reference, &run_id, cancel, Some(progress))
                    .await)
            },
            activity_work::OnCancel::DropWork,
        )
        .await
    }

    #[activity]
    pub async fn generate_stored(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: GenerateStoredInput,
    ) -> Result<Result<HistoryEntry, ModelError>, ActivityError> {
        let progress = self.progress_target(&ctx, input.session_id.clone(), input.turn_id);
        let run_id = progress.run_id.clone();
        let cancel = CancellationToken::new();
        activity_work::run(
            &ctx,
            cancel.clone(),
            async {
                Ok(self
                    .generate_stored_step(input, &run_id, cancel, Some(progress))
                    .await)
            },
            activity_work::OnCancel::DropWork,
        )
        .await
    }

    #[activity]
    pub async fn generate_adaptive_step(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: AdaptiveStepInput,
    ) -> Result<Result<AdaptiveStepResult, ModelError>, ActivityError> {
        let mut progress = self.progress_target(
            &ctx,
            input.reference.session_id.clone(),
            input.reference.turn_id,
        );
        progress.sequence_base = input.attempt.sequence_base();
        let run_id = progress.run_id.clone();
        let cancel = CancellationToken::new();
        activity_work::run(
            &ctx,
            cancel.clone(),
            async {
                Ok(self
                    .attempt_adaptive_step(input, &run_id, cancel, Some(progress))
                    .await)
            },
            activity_work::OnCancel::DropWork,
        )
        .await
    }
}

#[workflow]
pub struct ChatSessionWorkflow {
    input: SessionInput,
    model: String,
    ready: bool,
    generation: u64,
    snapshot: SessionSnapshot,
    partial_sequence: u64,
    active_model_message_id: Option<String>,
    rolling_over: bool,
    settled_turns: u64,
    active_turn: Option<turn_control::ActiveTurn>,
    interaction_wait: Option<runtime::interaction_workflow::InteractionWait>,
}

#[workflow_methods]
impl ChatSessionWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: SessionInput) -> Self {
        Self {
            input,
            model: String::new(),
            ready: false,
            generation: 0,
            snapshot: SessionSnapshot::default(),
            partial_sequence: 0,
            active_model_message_id: None,
            rolling_over: false,
            settled_turns: 0,
            active_turn: None,
            interaction_wait: None,
        }
    }

    #[run]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<ExecutionResult> {
        use futures::FutureExt;
        let mut input = ctx.state(|s| s.input.clone());
        let (model, snapshot) = if let Some(pin) = &input.runtime_pin {
            let model = ctx
                .execute_activity(
                    runtime::RuntimeActivities::claim,
                    runtime::Claim {
                        pin: pin.clone(),
                        input: RecordedLoadInput {
                            session_id: input.session_id.clone(),
                            context: input.context.clone(),
                            tool_authorization: input.tool_authorization.clone(),
                            skill_catalog: input.skill_catalog.clone(),
                            multimodal_input: input.multimodal_input,
                        },
                    },
                    storage_options(),
                )
                .await?;
            (model, SessionSnapshot::default())
        } else if input.recorded_tool_results {
            let model = ctx
                .execute_activity(
                    SessionActivities::load_recorded,
                    RecordedLoadInput {
                        session_id: input.session_id.clone(),
                        context: input.context.clone(),
                        tool_authorization: input.tool_authorization.clone(),
                        skill_catalog: input.skill_catalog.clone(),
                        multimodal_input: input.multimodal_input,
                    },
                    storage_options(),
                )
                .await?;
            (model, SessionSnapshot::default())
        } else if input.multimodal_input {
            let model = ctx
                .execute_activity(
                    SessionActivities::load_multimodal,
                    MultimodalLoadInput {
                        session_id: input.session_id.clone(),
                        settings: input.context.clone(),
                        tool_authorization: input.tool_authorization.clone(),
                        skill_catalog: input.skill_catalog.clone(),
                    },
                    storage_options(),
                )
                .await?;
            (model, SessionSnapshot::default())
        } else if let Some(revision) = input.skill_catalog.clone() {
            let loaded = ctx
                .execute_activity(
                    SessionActivities::load_with_skills,
                    SkillLoadInput {
                        session_id: input.session_id.clone(),
                        settings: input.context.clone(),
                        revision,
                        tool_authorization: input.tool_authorization.clone(),
                    },
                    storage_options(),
                )
                .await?;
            (loaded.model, loaded.snapshot.unwrap_or_default())
        } else if let Some(revision) = input.tool_authorization.clone() {
            let loaded = ctx
                .execute_activity(
                    SessionActivities::load_authorized,
                    AuthorizedLoadInput {
                        session_id: input.session_id.clone(),
                        settings: input.context.clone(),
                        revision,
                    },
                    storage_options(),
                )
                .await?;
            (loaded.model, loaded.snapshot.unwrap_or_default())
        } else if let Some(settings) = input.context.clone() {
            let model = ctx
                .execute_activity(
                    SessionActivities::load_reference,
                    ContextLoadInput {
                        session_id: input.session_id.clone(),
                        settings,
                    },
                    storage_options(),
                )
                .await?;
            (model, SessionSnapshot::default())
        } else {
            let loaded = ctx
                .execute_activity(
                    SessionActivities::load,
                    input.session_id.clone(),
                    storage_options(),
                )
                .await?;
            (loaded.config.model.clone(), loaded.snapshot())
        };
        ctx.state_mut(|s| {
            s.model = model;
            let closing = s.snapshot.closing;
            s.snapshot = snapshot;
            s.snapshot.closing |= closing;
            s.ready = true;
        });
        let mut observed_generation = ctx.state(|s| s.generation);
        let mut deadline = input
            .idle_deadline_ms
            .unwrap_or_else(|| workflow_ms(ctx).saturating_add(input.idle_timeout_ms));
        loop {
            if ctx.state(|s| s.snapshot.closing) {
                break;
            }
            ctx.wait_condition(|s| !s.snapshot.generating || s.snapshot.closing)
                .await?;
            if ctx.state(|s| s.snapshot.closing) {
                break;
            }
            let generation = ctx.state(|s| s.generation);
            if generation != observed_generation {
                deadline = workflow_ms(ctx).saturating_add(input.idle_timeout_ms);
                observed_generation = generation;
            }
            // Do not turn a history rollover into an inactivity extension.
            if workflow_ms(ctx) >= deadline {
                ctx.state_mut(|s| s.snapshot.closing = true);
                break;
            }
            if ctx.state(|s| {
                s.settled_turns > 0
                    && (ctx.continue_as_new_suggested()
                        || s.settled_turns >= input.rollover.max_turns
                        || ctx.history_length() >= input.rollover.max_history_events)
            }) {
                ctx.state_mut(|s| s.rolling_over = true);
                // New/queued Updates are rejected for retry; accepted work is never abandoned.
                ctx.wait_condition(|_| ctx.all_handlers_finished()).await?;
                if !ctx.state(|s| s.snapshot.closing) {
                    input.idle_deadline_ms = Some(deadline);
                    match ctx.continue_as_new(input, Default::default())? {}
                }
                break;
            }
            let expired = temporalio_workflow::select! {
                _ = ctx.wait_condition(move |s| s.snapshot.closing || s.generation != generation).fuse() => false,
                _ = ctx.timer(Duration::from_millis(deadline.saturating_sub(workflow_ms(ctx)))) => true,
            };
            if expired && ctx.state(|s| !s.snapshot.generating && s.generation == generation) {
                ctx.state_mut(|s| s.snapshot.closing = true);
            }
        }
        ctx.wait_condition(|_| ctx.all_handlers_finished()).await?;
        let reference_only = input.reference_only();
        let close = ChangeInput {
            session_id: input.session_id,
            change: SessionChange::Close {
                run_id: ctx.info().run_id().into(),
            },
        };
        if reference_only {
            let receipt = ctx
                .execute_activity(
                    SessionActivities::change_reference,
                    close,
                    storage_options(),
                )
                .await?;
            Ok(ExecutionResult {
                snapshot: SessionSnapshot {
                    closing: true,
                    ..Default::default()
                },
                closed_through: Some(receipt.last_turn_id),
            })
        } else {
            let closed = ctx
                .execute_activity(SessionActivities::change, close, storage_options())
                .await?;
            Ok(ExecutionResult {
                snapshot: closed.snapshot(),
                closed_through: None,
            })
        }
    }

    /// Reference-only runs keep only the latest active/settled turn here.
    /// Use `Session::snapshot` for a full transcript view in all modes.
    #[query]
    pub fn snapshot(&self, _ctx: &WorkflowContextView) -> SessionSnapshot {
        self.snapshot.clone()
    }

    #[signal]
    pub fn close(&mut self, _ctx: &mut SyncWorkflowContext<Self>) {
        self.snapshot.closing = true;
    }

    #[signal]
    pub fn partial_reply(&mut self, _ctx: &mut SyncWorkflowContext<Self>, partial: PartialReply) {
        if self
            .active_turn
            .as_ref()
            .is_some_and(turn_control::ActiveTurn::stop_requested)
            || (self
                .input
                .context
                .as_ref()
                .is_some_and(ContextSettings::is_adaptive)
                && !adaptive_generation::same_attempt(self.partial_sequence, partial.sequence))
        {
            return;
        }
        apply_partial(
            &mut self.snapshot,
            self.active_model_message_id.as_deref(),
            &mut self.partial_sequence,
            partial,
        );
    }

    #[update]
    pub async fn send_message(
        ctx: &mut WorkflowContext<Self>,
        text: String,
    ) -> Result<TurnResult, Box<dyn std::error::Error + Send + Sync>> {
        let request_id = ctx.uuid4();
        Self::admit_request(ctx, TurnInput { request_id, text }.into(), None).await
    }

    #[update]
    pub async fn send_request(
        ctx: &mut WorkflowContext<Self>,
        request: TurnInput,
    ) -> Result<TurnResult, Box<dyn std::error::Error + Send + Sync>> {
        Self::admit_request(ctx, request.into(), None).await
    }

    #[update]
    pub async fn submit_staged(
        ctx: &mut WorkflowContext<Self>,
        input: runtime::Submission,
    ) -> Result<runtime::Reply, EngineError> {
        runtime::submit(ctx, input).await
    }

    #[update]
    pub async fn send_timed_request(
        ctx: &mut WorkflowContext<Self>,
        input: TimedTurnInput,
    ) -> Result<TurnResult, Box<dyn std::error::Error + Send + Sync>> {
        if !ctx.state(|s| s.input.turn_controls) {
            return Ok(TurnResult::Rejected(
                "turn deadlines require a new session execution".into(),
            ));
        }
        if !turn_control::valid_timeout_ms(input.timeout_ms) {
            return Ok(TurnResult::Rejected(
                "turn timeout must be positive and at most 24 hours".into(),
            ));
        }
        Self::admit_request(ctx, input.request.into(), Some(input.timeout_ms)).await
    }

    #[update]
    pub async fn send_content_request(
        ctx: &mut WorkflowContext<Self>,
        input: ContentTurnInput,
    ) -> Result<TurnResult, Box<dyn std::error::Error + Send + Sync>> {
        let (enabled, turn_controls) =
            ctx.state(|s| (s.input.multimodal_input, s.input.turn_controls));
        if !input.content.fits_direct() {
            return Ok(TurnResult::Rejected(
                "input requires storage-backed submission".into(),
            ));
        }
        if !enabled {
            return Ok(TurnResult::Rejected(
                "multimodal input is not enabled".into(),
            ));
        }
        if !rusty_bot_session::valid_content_request_id(&input.request_id) {
            return Ok(TurnResult::Rejected("invalid content request ID".into()));
        }
        if let Some(timeout_ms) = input.timeout_ms {
            if !turn_controls {
                return Ok(TurnResult::Rejected(
                    "turn deadlines require a new session execution".into(),
                ));
            }
            if !turn_control::valid_timeout_ms(timeout_ms) {
                return Ok(TurnResult::Rejected(
                    "turn timeout must be positive and at most 24 hours".into(),
                ));
            }
        }
        Self::admit_request(
            ctx,
            TurnRequest::Content {
                request_id: input.request_id,
                content: input.content,
            },
            input.timeout_ms,
        )
        .await
    }

    #[update]
    pub async fn respond_interaction_ref(
        ctx: &mut WorkflowContext<Self>,
        reply: runtime::interaction_workflow::InteractionReplyRef,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        runtime::interaction_workflow::respond(ctx, reply).await
    }

    #[update]
    pub fn cancel_turn(
        &mut self,
        ctx: &mut SyncWorkflowContext<Self>,
        request_id: String,
    ) -> Result<CancelTurnResult, Box<dyn std::error::Error + Send + Sync>> {
        if !self.input.turn_controls {
            return Ok(CancelTurnResult::Unsupported);
        }
        Ok(self
            .active_turn
            .as_mut()
            .map_or(CancelTurnResult::NotActive, |turn| {
                turn.cancel(&request_id, ctx.workflow_time())
            }))
    }

    async fn admit_request(
        ctx: &mut WorkflowContext<Self>,
        request: TurnRequest,
        timeout_ms: Option<u64>,
    ) -> Result<TurnResult, Box<dyn std::error::Error + Send + Sync>> {
        if ctx.state(|s| s.input.runtime_pin.is_some()) {
            return Ok(TurnResult::Rejected(
                "runtime requires a storage-backed submission".into(),
            ));
        }
        if matches!(&request, TurnRequest::Text(input) if input.text.trim().is_empty() || input.request_id.trim().is_empty())
        {
            return Ok(TurnResult::Rejected(
                "message and request ID must not be blank".into(),
            ));
        }
        ctx.wait_condition(|s| s.ready && !s.snapshot.generating)
            .await?;
        if ctx.state(|s| s.rolling_over && !s.snapshot.closing) {
            return Ok(TurnResult::RollingOver);
        }
        if ctx.state(|s| s.snapshot.closing) {
            return Ok(TurnResult::Rejected(
                "session is closing; resume to start a new execution".into(),
            ));
        }
        ctx.state_mut(|s| {
            s.snapshot.generating = true;
            s.generation += 1;
        });
        let outcome = Self::run_request(ctx, request, timeout_ms).await;
        ctx.state_mut(|s| {
            s.snapshot.generating = false;
            s.generation += 1;
            s.settled_turns += 1;
            s.active_turn = None;
            s.active_model_message_id = None;
        });
        outcome
    }

    async fn run_request(
        ctx: &WorkflowContext<Self>,
        request: TurnRequest,
        timeout_ms: Option<u64>,
    ) -> Result<TurnResult, Box<dyn std::error::Error + Send + Sync>> {
        let session_id = ctx.state(|s| s.input.session_id.clone());
        let settled = match &request {
            TurnRequest::Text(request) => {
                ctx.execute_activity(
                    SessionActivities::lookup_completed,
                    LookupInput {
                        session_id: session_id.clone(),
                        request: request.clone(),
                    },
                    storage_options(),
                )
                .await?
            }
            TurnRequest::Content {
                request_id,
                content,
            } => {
                ctx.execute_activity(
                    SessionActivities::lookup_completed_content,
                    LookupContentInput {
                        session_id: session_id.clone(),
                        request_id: request_id.clone(),
                        content: content.clone(),
                    },
                    storage_options(),
                )
                .await?
            }
        };
        if let Some(result) = settled {
            return Ok(result);
        }
        let request_id = request.id().to_owned();
        let work = Self::perform_turn(ctx, request, session_id);
        if ctx.state(|s| s.input.turn_controls) {
            turn_control::run(ctx, request_id, timeout_ms, work).await
        } else {
            work.await
        }
    }

    async fn perform_turn(
        ctx: &WorkflowContext<Self>,
        request: TurnRequest,
        session_id: String,
    ) -> Result<TurnResult, Box<dyn std::error::Error + Send + Sync>> {
        let validation = ctx.state(|s| WorkspaceValidationInput {
            workspace: s.input.workspace.clone(),
            specs: s.input.tools.clone(),
            versions: s.input.tool_versions.clone(),
            requirements: s.input.tool_requirements.clone(),
        });
        if let Some(options) = turn_control::work_options(
            ctx,
            tool_activity_options(ctx.state(|s| s.input.tool_policy.validation_timeout_ms())),
        ) {
            let checked = turn_control::wait_for_work(
                ctx,
                ctx.execute_activity(
                    ToolActivities::validate_workspace,
                    validation.clone(),
                    options,
                ),
            )
            .await;
            if turn_control::reason(ctx).is_none() {
                match checked {
                    Ok(Ok(())) => {}
                    Ok(Err(message)) => return Ok(TurnResult::Rejected(message)),
                    Err(_) => {
                        return Ok(TurnResult::Rejected(
                            "workspace validation Activity failed".into(),
                        ));
                    }
                }
            }
        }
        // If a stop arrived during admission, reserve its ID and commit the typed
        // result normally. No model or tool Activity is allowed below that fence.
        let run_id = ctx.info().run_id().to_string();
        let (reference_only, recorded_tool_results, settings) = ctx.state(|s| {
            (
                s.input.reference_only(),
                s.input.recorded_tool_results,
                s.input.context.clone(),
            )
        });
        let request_id = request.id().to_owned();
        let display = reference_only.then(|| request.display_text());
        let begin = ChangeInput {
            session_id: session_id.clone(),
            change: request.begin(run_id.clone()),
        };
        let (turn_id, history) = if let Some(display) = display {
            let receipt = ctx
                .execute_activity(
                    SessionActivities::change_reference,
                    begin,
                    storage_options(),
                )
                .await?;
            if let Some(result) = receipt.settled {
                return Ok(result);
            }
            let turn_id = receipt.last_turn_id;
            ctx.state_mut(|s| {
                s.snapshot.messages = vec![
                    SessionMessage {
                        turn_id,
                        message: ChatMessage::User(display),
                        status: MessageStatus::Completed,
                    },
                    SessionMessage {
                        turn_id,
                        message: ChatMessage::Assistant(String::new()),
                        status: MessageStatus::Generating,
                    },
                ];
                s.partial_sequence = 0;
            });
            (turn_id, Ok(None))
        } else {
            let stored = ctx
                .execute_activity(SessionActivities::change, begin, storage_options())
                .await?;
            let turn = stored.request_turn(&request_id).expect("persisted request");
            if let Some(result) = persistence::settled_turn(turn) {
                return Ok(result);
            }
            let history = stored.generation_history().and_then(|mut history| {
                context::pending_history(&mut history, turn);
                history.validate_complete()?;
                Ok(Some(history))
            });
            ctx.state_mut(|s| {
                let closing = s.snapshot.closing;
                s.snapshot = stored.snapshot();
                s.snapshot.closing |= closing;
                s.partial_sequence = 0;
            });
            (turn.id, history)
        };
        let mut uncertain_tool = None;
        let result = match history {
            Ok(mut history) => {
                let specs = ctx.state(|s| s.input.tools.clone());
                let max_rounds = ctx.state(|s| s.input.max_tool_rounds);
                let versions = ctx.state(|s| s.input.tool_versions.clone());
                let policy = ctx.state(|s| s.input.tool_policy.clone());
                let authorization = ctx.state(|s| s.input.tool_authorization.clone());
                let mut round = 0u32;
                let mut step = 0usize;
                'rounds: loop {
                    let Some(workspace_opts) = turn_control::work_options(
                        ctx,
                        tool_activity_options(policy.validation_timeout_ms()),
                    ) else {
                        break Ok(Err(ModelError::cancelled()));
                    };
                    // The first call was validated before Begin. Subsequent calls
                    // can run on another worker or after workspace availability changes.
                    if round > 0 {
                        let checked = turn_control::wait_for_work(
                            ctx,
                            ctx.execute_activity(
                                ToolActivities::validate_workspace,
                                validation.clone(),
                                workspace_opts,
                            ),
                        )
                        .await;
                        if turn_control::reason(ctx).is_some() {
                            break Ok(Err(ModelError::cancelled()));
                        }
                        let failure = match checked {
                            Ok(Ok(())) => None,
                            Ok(Err(message)) => Some(message),
                            Err(_) => Some("workspace validation Activity failed".into()),
                        };
                        if let Some(message) = failure {
                            break Ok(Err(ModelError::new(
                                ModelErrorKind::InvalidRequest,
                                message,
                                false,
                            )));
                        }
                    }
                    let message_id = if specs.is_empty() {
                        format!("turn:{turn_id}:assistant")
                    } else {
                        format!("turn:{turn_id}:step:{step}")
                    };
                    save_step(
                        ctx,
                        reference_only,
                        ChangeInput {
                            session_id: session_id.clone(),
                            change: SessionChange::BeginDraft {
                                run_id: run_id.clone(),
                                turn_id,
                                message_id: message_id.clone(),
                            },
                        },
                    )
                    .await?;
                    ctx.state_mut(|s| {
                        s.active_model_message_id = Some(message_id.clone());
                        s.partial_sequence = 0;
                        if let Some(last) = s.snapshot.messages.last_mut() {
                            last.message = ChatMessage::Assistant(String::new());
                        }
                    });
                    let timeout_ms = ctx.state(|s| s.input.activity_timeout_ms);
                    let Some(options) =
                        turn_control::work_options(ctx, activity_options(timeout_ms))
                    else {
                        break Ok(Err(ModelError::cancelled()));
                    };
                    let model = ctx.state(|s| s.model.clone());
                    let generated = if let Some(settings) = &settings {
                        let reference = GenerateReference {
                            session_id: session_id.clone(),
                            turn_id,
                            model,
                            message_id,
                            settings: settings.clone(),
                            tools: specs.clone(),
                        };
                        if settings.is_adaptive() {
                            generate_adaptive_response(ctx, reference, options, timeout_ms).await
                        } else {
                            turn_control::wait_for_work(
                                ctx,
                                ctx.execute_activity(
                                    LlmActivities::generate_reference,
                                    reference,
                                    options,
                                ),
                            )
                            .await
                            .map_err(Box::new)
                        }
                    } else if reference_only {
                        turn_control::wait_for_work(
                            ctx,
                            ctx.execute_activity(
                                LlmActivities::generate_stored,
                                GenerateStoredInput {
                                    session_id: session_id.clone(),
                                    turn_id,
                                    model,
                                    message_id,
                                    tools: specs.clone(),
                                },
                                options,
                            ),
                        )
                        .await
                        .map_err(Box::new)
                    } else {
                        turn_control::wait_for_work(
                            ctx,
                            ctx.execute_activity(
                                LlmActivities::generate,
                                ActivityInput {
                                    session_id: session_id.clone(),
                                    turn_id,
                                    request: GenerateInput {
                                        model,
                                        message_id,
                                        tools: specs.clone(),
                                        history: history
                                            .clone()
                                            .expect("legacy generation history"),
                                    },
                                },
                                options,
                            ),
                        )
                        .await
                        .map_err(Box::new)
                    };
                    ctx.state_mut(|s| s.active_model_message_id = None);
                    if turn_control::reason(ctx).is_some() {
                        break Ok(Err(ModelError::cancelled()));
                    }
                    let mut response = match generated {
                        Ok(Ok(response)) => response,
                        other => break other,
                    };
                    let calls: Vec<_> = response.message.tool_calls().cloned().collect();
                    if calls.is_empty() {
                        response.id = format!("turn:{turn_id}:assistant");
                        break Ok(Ok(response));
                    }
                    if policy.max_calls_per_response != 0
                        && calls.len() > policy.max_calls_per_response
                    {
                        break Ok(Err(ModelError::new(
                            ModelErrorKind::InvalidRequest,
                            "tool call limit exceeded",
                            false,
                        )));
                    }
                    if max_rounds != 0 && round >= max_rounds {
                        break Ok(Err(ModelError::new(
                            ModelErrorKind::InvalidRequest,
                            "tool round limit exceeded",
                            false,
                        )));
                    }
                    response.turn_id = Some(turn_id);
                    // The adapter also validates the full canonical prefix before any
                    // tool effect, including turns omitted from the model projection.
                    if let Some(history) = &history {
                        let mut prefix = history.clone();
                        prefix.entries.push(response.clone());
                        if prefix.validate().is_err() {
                            break Ok(Err(ModelError::new(
                                ModelErrorKind::Protocol,
                                "invalid tool call history",
                                false,
                            )));
                        }
                    }
                    save_step(
                        ctx,
                        reference_only,
                        ChangeInput {
                            session_id: session_id.clone(),
                            change: SessionChange::AppendStep {
                                run_id: run_id.clone(),
                                turn_id,
                                entry: Box::new(response.clone()),
                            },
                        },
                    )
                    .await?;
                    ctx.state_mut(|s| {
                        if let Some(last) = s.snapshot.messages.last_mut() {
                            last.message = ChatMessage::Assistant(String::new());
                        }
                    });
                    if let Some(history) = &mut history {
                        history.entries.push(response);
                    }
                    step += 1;
                    for call in calls {
                        let tool_result = tools::run_tool_step(
                            ctx,
                            ToolActivityInput {
                                session_id: session_id.clone(),
                                turn_id,
                                call: call.clone(),
                                specs: specs.clone(),
                                versions: versions.clone(),
                                requirements: ctx.state(|s| s.input.tool_requirements.clone()),
                                workspace: ctx.state(|s| s.input.workspace.clone()),
                            },
                            &request_id,
                            authorization.as_ref(),
                            policy.timeout_ms,
                            recorded_tool_results.then_some(step),
                        )
                        .await;
                        // Persist an acknowledged result even if stop arrived while
                        // the tool was running. Do not fabricate a result otherwise.
                        let output = match tool_result {
                            tools::ToolStep::Output(output) => output,
                            tools::ToolStep::Recorded => {
                                step += 1;
                                continue;
                            }
                            tools::ToolStep::OutputTooLarge => {
                                break 'rounds Ok(Err(ModelError::new(
                                    ModelErrorKind::Protocol,
                                    "tool result exceeded storage limit; tool was not retried",
                                    false,
                                )));
                            }
                            tools::ToolStep::Stopped => {
                                break 'rounds Ok(Err(ModelError::cancelled()));
                            }
                            tools::ToolStep::PermissionUnavailable => {
                                break 'rounds Ok(Err(ModelError::new(
                                    ModelErrorKind::Permission,
                                    "tool authorization unavailable",
                                    false,
                                )));
                            }
                            tools::ToolStep::Uncertain => {
                                uncertain_tool = Some(UncertainTool {
                                    call_id: call.id,
                                    name: call.name,
                                });
                                break 'rounds Ok(Err(ModelError::new(
                                    ModelErrorKind::Protocol,
                                    "tool Activity failed; outcome uncertain",
                                    false,
                                )));
                            }
                        };
                        let entry = tool_receipt::tool_entry(turn_id, step, call, output);
                        save_step(
                            ctx,
                            reference_only,
                            ChangeInput {
                                session_id: session_id.clone(),
                                change: SessionChange::AppendStep {
                                    run_id: run_id.clone(),
                                    turn_id,
                                    entry: Box::new(entry.clone()),
                                },
                            },
                        )
                        .await?;
                        if let Some(history) = &mut history {
                            history.entries.push(entry);
                        }
                        step += 1;
                    }
                    round = round.saturating_add(1);
                }
            }
            Err(error) => Ok(Err(ModelError::new(
                ModelErrorKind::InvalidRequest,
                error.to_string(),
                false,
            ))),
        };
        let stop = turn_control::settle(ctx).map(|reason| TurnStop {
            reason,
            uncertain_tool,
        });
        let change = match (&stop, &result) {
            (Some(stop), _) if recorded_tool_results && stop.uncertain_tool.is_some() => {
                SessionChange::FinishStoppedWithToolReceipt {
                    run_id,
                    turn_id,
                    stop: stop.clone(),
                }
            }
            (Some(stop), _) => SessionChange::FinishStopped {
                run_id,
                turn_id,
                stop: stop.clone(),
            },
            (None, Ok(Ok(response))) => {
                let mut response = response.clone();
                response.turn_id = Some(turn_id);
                SessionChange::FinishResponse {
                    run_id,
                    turn_id,
                    response: Box::new(response),
                }
            }
            (None, Ok(Err(error))) => SessionChange::Finish {
                run_id,
                turn_id,
                result: Err(error.message.clone()),
            },
            (None, Err(error)) => SessionChange::Finish {
                run_id,
                turn_id,
                result: Err(format!("model Activity failed: {error}")),
            },
        };
        let finish = ChangeInput { session_id, change };
        let mut settled_stop = stop.clone();
        if reference_only {
            let receipt = ctx
                .execute_activity(
                    SessionActivities::change_reference,
                    finish,
                    storage_options(),
                )
                .await?;
            if let Some(TurnResult::Stopped(stop)) = receipt.settled {
                settled_stop = Some(stop);
            }
            ctx.state_mut(|s| {
                if let Some(last) = s.snapshot.messages.last_mut() {
                    if stop.is_none()
                        && let Ok(Ok(entry)) = &result
                    {
                        last.status = MessageStatus::Completed;
                        last.message =
                            ChatMessage::Assistant(rusty_bot_session::visible_text(&entry.message));
                    } else {
                        last.status = MessageStatus::Failed;
                    }
                }
            });
        } else {
            let saved = ctx
                .execute_activity(SessionActivities::change, finish, storage_options())
                .await?;
            ctx.state_mut(|s| {
                let closing = s.snapshot.closing;
                s.snapshot = saved.snapshot();
                s.snapshot.closing |= closing;
            });
        }
        if let Some(stop) = settled_stop {
            return Ok(TurnResult::Stopped(stop));
        }
        match result? {
            Ok(reply) => Ok(TurnResult::Completed(rusty_bot_session::visible_text(
                &reply.message,
            ))),
            Err(error) => Ok(TurnResult::ModelFailed(error)),
        }
    }
}

async fn save_step(
    ctx: &WorkflowContext<ChatSessionWorkflow>,
    reference_only: bool,
    input: ChangeInput,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if reference_only {
        ctx.execute_activity(
            SessionActivities::change_reference,
            input,
            storage_options(),
        )
        .await?;
    } else {
        ctx.execute_activity(SessionActivities::change, input, storage_options())
            .await?;
    }
    Ok(())
}

fn apply_partial(
    snapshot: &mut SessionSnapshot,
    active_id: Option<&str>,
    sequence: &mut u64,
    partial: PartialReply,
) {
    if active_id != Some(partial.message_id.as_str()) || partial.sequence <= *sequence {
        return;
    }
    if let Some(message) = snapshot.messages.last_mut()
        && message.turn_id == partial.turn_id
        && message.status == MessageStatus::Generating
    {
        message.message = ChatMessage::Assistant(partial.text);
        *sequence = partial.sequence;
    }
}

#[cfg(test)]
mod partial_fence_tests {
    use super::*;
    #[test]
    fn late_prior_step_signal_cannot_override_current_step() {
        let mut snapshot = SessionSnapshot {
            messages: vec![SessionMessage {
                turn_id: 1,
                message: ChatMessage::Assistant(String::new()),
                status: MessageStatus::Generating,
            }],
            generating: true,
            closing: false,
        };
        let mut sequence = 0;
        let partial = |id: &str, sequence, text: &str| PartialReply {
            turn_id: 1,
            message_id: id.into(),
            sequence,
            text: text.into(),
        };
        apply_partial(
            &mut snapshot,
            Some("turn:1:step:0"),
            &mut sequence,
            partial("turn:1:step:0", 1, "before"),
        );
        sequence = 0;
        apply_partial(
            &mut snapshot,
            Some("turn:1:step:2"),
            &mut sequence,
            partial("turn:1:step:2", 1, "after"),
        );
        apply_partial(
            &mut snapshot,
            Some("turn:1:step:2"),
            &mut sequence,
            partial("turn:1:step:0", 999, "late"),
        );
        assert_eq!(
            snapshot.messages[0].message,
            ChatMessage::Assistant("after".into())
        );
        assert_eq!(sequence, 1);
        apply_partial(
            &mut snapshot,
            None,
            &mut sequence,
            partial("turn:1:step:2", 1000, "late"),
        );
        assert_eq!(
            snapshot.messages[0].message,
            ChatMessage::Assistant("after".into())
        );
    }
}

fn workflow_ms(ctx: &WorkflowContext<ChatSessionWorkflow>) -> u64 {
    turn_control::time_ms(ctx.workflow_time())
}

fn activity_options(timeout_ms: u64) -> ActivityOptions {
    ActivityOptions::with_start_to_close_timeout(Duration::from_millis(timeout_ms))
        .retry_policy(
            temporalio_common::RetryPolicy::builder()
                .maximum_attempts(1)
                .build(),
        )
        .build()
}

fn tool_activity_options(timeout_ms: u64) -> ActivityOptions {
    // The service requires a finite timeout. For the default policy this is
    // only a transport backstop: heartbeat loss and a turn stop (cancel or
    // deadline) still interrupt the Activity.
    let timeout = if timeout_ms == 0 {
        Duration::from_secs(24 * 60 * 60)
    } else {
        Duration::from_millis(timeout_ms)
    };
    ActivityOptions::with_start_to_close_timeout(timeout)
        .heartbeat_timeout(Duration::from_secs(5))
        .retry_policy(
            temporalio_common::RetryPolicy::builder()
                .maximum_attempts(1)
                .build(),
        )
        .build()
}

fn guarded_tool_options(timeout_ms: u64) -> ActivityOptions {
    // Not the tool's execution budget. Let an acknowledged result outlive that
    // budget while its receipt settles, with heartbeat loss detecting worker loss.
    const RECEIPT_BACKSTOP_MS: u64 = 24 * 60 * 60 * 1_000;
    const MAX_MS: u64 = 315_576_000_000_000;
    tool_activity_options(timeout_ms.max(if timeout_ms == 0 { RECEIPT_BACKSTOP_MS } else { 0 })
        .saturating_add(RECEIPT_BACKSTOP_MS).min(MAX_MS))
}

fn storage_options() -> temporalio_sdk::ActivityOptions {
    ActivityOptions::with_start_to_close_timeout(Duration::from_secs(15))
        .retry_policy(
            // Persistence is an idempotent commit boundary, not a disposable attempt.
            // Keep the recorded model result pending through backend outages. Conflict
            // and NotFound are explicitly non-retryable in SessionActivities.
            temporalio_common::RetryPolicy::builder()
                .initial_interval(Duration::from_millis(250))
                .maximum_interval(Duration::from_secs(5))
                .maximum_attempts(0)
                .build(),
        )
        .build()
}

#[cfg(test)]
mod branch_tests;
#[cfg(test)]
mod closing_tests;
#[cfg(test)]
mod concurrency_tests;
#[cfg(test)]
mod context_tests;
#[cfg(test)]
mod disconnect_tests;
#[cfg(test)]
mod draft_persistence_tests;
#[cfg(test)]
mod guard_acceptance;
#[cfg(test)]
mod history_tests;
#[cfg(test)]
mod interaction_tests;
#[cfg(test)]
mod lifecycle_tests;
#[cfg(test)]
mod long_session_probe;
#[cfg(test)]
mod persistence_tests;
#[cfg(test)]
mod progress_tests;
#[cfg(test)]
mod provider_translation_tests;
#[cfg(test)]
mod recovery_tests;
#[cfg(test)]
mod response_history_tests;
#[cfg(test)]
mod rollover_boundary_tests;
#[cfg(test)]
mod rollover_postgres_tests;
#[cfg(test)]
mod rollover_tests;
#[cfg(test)]
mod skill_tests;
#[cfg(test)]
mod streaming_tests;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod provider_binding_tests {
    use super::*;
    use rusty_bot_providers::{DiscoveryRequest, ModelPage};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct BoundProvider(AtomicUsize);
    #[async_trait::async_trait]
    impl Provider for BoundProvider {
        fn model_id(&self) -> Option<&str> {
            Some("configured-model")
        }
        fn build_request(&self, _: &GenerationRequest) -> Result<serde_json::Value, ModelError> {
            unreachable!()
        }
        async fn list_models(
            &self,
            _: DiscoveryRequest,
            _: CancellationToken,
        ) -> Result<ModelPage, ModelError> {
            unreachable!()
        }
        async fn stream(
            &self,
            _: &GenerationRequest,
            _: tokio::sync::mpsc::Sender<MessageStreamEvent>,
            _: CancellationToken,
        ) -> Result<HistoryEntry, ModelError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(ModelError::unsupported("invoked"))
        }
    }

    #[tokio::test]
    async fn mismatch_is_rejected_before_provider_invocation() {
        let provider = Arc::new(BoundProvider(AtomicUsize::new(0)));
        let activity = LlmActivities::new(provider.clone());
        let error = activity
            .generate_with_progress(
                GenerateInput {
                    model: "sensitive-wrong-model".into(),
                    history: ChatHistory::default(),
                    message_id: "response".into(),
                    tools: vec![],
                },
                CancellationToken::new(),
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind, ModelErrorKind::InvalidRequest);
        assert!(!error.retryable);
        assert!(!error.message.contains("sensitive-wrong-model"));
        assert_eq!(provider.0.load(Ordering::SeqCst), 0);
        assert!(validate_provider_model(provider.as_ref(), "configured-model").is_ok());
        assert!(validate_provider_model(&tests::FakeModel::default(), "any-model").is_ok());
    }
}

#[cfg(test)]
mod tool_authorization_tests;
#[cfg(test)]
mod tool_tests;
#[cfg(test)]
mod transport_tests;
#[cfg(test)]
mod turn_control_tests;
#[cfg(test)]
mod upgrade_tests;
#[cfg(test)]
mod user_input_tests;

#[cfg(test)]
extern crate self as rusty_bot_engine_temporal;
#[cfg(test)]
mod backend_composition_tests;
