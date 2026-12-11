//! Opt-in, versioned reference-only protocol. Workflow commands never carry input,
//! model plans, arguments, result bodies, hook context or deferred tool catalogs.
use super::*;
use rusty_bot_session::{DurableChange as D, StorageError, StoredTurn};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
mod activities;
mod decisions;
mod diagnostics;
mod dispatch;
mod effects;
pub(super) mod interaction_workflow;
mod middleware;
pub(crate) use dispatch::Dispatch;
pub use middleware::*;
use rusty_bot_providers::ModelErrorCause as Cause;
use rusty_bot_session::{ReliabilityChange as R, WorkingSet};
mod orchestration;
#[cfg(test)]
mod reliability_temporal_tests;
#[cfg(test)]
mod reliability_tests;
#[cfg(test)]
mod tests;
pub(super) use orchestration::submit;
pub(super) const STREAM_RETRY_SEQUENCE: u64 = 1 << 40;

/// Hooks run on an Activity worker, never in deterministic Workflow code. Keep them
/// side-effect free and change the revision when behavior changes. Tool preflight
/// can only veto, never override the separately pinned authorizer.
#[async_trait::async_trait]
pub trait RuntimeHooks: Send + Sync {
    fn revision(&self) -> &str;
    /// Optional additional system context. The original transcript is never rewritten.
    async fn model_context(&self, _turn: &StoredTurn) -> Result<Option<String>, HookError> {
        Ok(None)
    }
    /// May veto but never grant authorization.
    async fn preflight(&self, _call: &ToolInvocation) -> Result<ToolPermission, HookError> {
        Ok(ToolPermission::Allow)
    }
    async fn tool_result(
        &self,
        _call: &ToolInvocation,
        result: ToolOutput,
    ) -> Result<ToolOutput, HookError> {
        Ok(result)
    }
    /// Inspect a candidate final answer. A rejection fails the turn before commit.
    async fn settle(&self, _response: &HistoryEntry) -> Result<(), HookError> {
        Ok(())
    }
}
/// Observers receive already committed records outside the workflow and cannot alter
/// decisions. Deduplicate by `(logical session ID, event.cursor)`. Persist the returned
/// page cursor only after committing your observation; deliveries may repeat.
#[async_trait::async_trait]
pub trait SessionObserver: Send + Sync {
    async fn observe(&self, session: &str, event: &SessionEvent) -> EngineResult<()>;
}
async fn guarded<T>(
    work: impl std::future::Future<Output = Result<T, HookError>>,
) -> Result<T, HookError> {
    futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(work))
        .await
        .map_err(|_| HookError)?
}
#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("runtime hook unavailable")]
pub struct HookError;
#[derive(Clone, Default)]
pub struct AgentRuntime {
    concurrency: usize,
    independent: BTreeSet<String>,
    hooks: Option<Arc<dyn RuntimeHooks>>,
    reliability: Option<Reliability>,
    pub(super) deferred: BTreeSet<String>,
    pub(super) primary_binding: Option<PrimaryProviderBinding>,
}
impl AgentRuntime {
    /// All other tools are serialization barriers. Concurrency is a scheduling
    /// window (max 32 commands), never a total tool-call limit.
    pub fn parallel_tools(
        mut self,
        n: usize,
        names: impl IntoIterator<Item = impl Into<String>>,
    ) -> EngineResult<Self> {
        if !(1..=32).contains(&n) {
            return Err("tool concurrency must be between 1 and 32".into());
        }
        self.concurrency = n;
        self.independent = names.into_iter().map(Into::into).collect();
        Ok(self)
    }
    pub fn parallel_reads(self, n: usize) -> EngineResult<Self> {
        self.parallel_tools(n, ["read", "ls", "find", "grep"])
    }
    pub fn with_hooks(mut self, hooks: Arc<dyn RuntimeHooks>) -> EngineResult<Self> {
        if hooks.revision().is_empty() || hooks.revision().len() > 128 {
            return Err("invalid hook revision".into());
        }
        self.hooks = Some(hooks);
        Ok(self)
    }
    /// Enable the pinned reliability protocol on newly created sessions only.
    pub fn with_reliability(mut self, policy: Reliability) -> EngineResult<Self> {
        policy.validate()?;
        self.reliability = Some(policy);
        Ok(self)
    }
    pub(super) fn longest_provider_timeout(&self, primary: Duration) -> Duration {
        self.reliability
            .iter()
            .flat_map(|p| &p.targets)
            .filter_map(|t| t.provider.operation_timeout())
            .fold(primary, Duration::max)
    }
    /// Pin new sessions to a logical provider account without pinning its key.
    pub fn with_primary_provider_binding(mut self, binding: PrimaryProviderBinding) -> Self {
        self.primary_binding = Some(binding);
        self
    }

    pub fn defer_tools(mut self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.deferred = names.into_iter().map(Into::into).collect();
        self
    }
    pub(super) fn revision(
        &self,
        r: &tools::Registry,
        format: &rusty_bot_providers::OutputFormat,
    ) -> String {
        let data = serde_json::to_vec(&(
            2,
            self.concurrency,
            &self.independent,
            &self.deferred,
            self.hooks.as_ref().map(|h| h.revision()),
            r.specs(),
            r.versions(),
            r.requirements(),
            r.output_schemas(),
        ))
        .expect("JSON registry");
        let mut hash = Sha256::new();
        hash.update(data);
        // Text deployments keep their original revision. JSON constraints are immutable.
        if !matches!(format, rusty_bot_providers::OutputFormat::Text) {
            hash.update(serde_json::to_vec(format).expect("JSON output format"));
        }
        if !r.interacting().is_empty() {
            hash.update(serde_json::to_vec(&("durable-interactions-v1", r.interacting())).expect("JSON registry"));
        }
        if let Some(policy) = &self.reliability {
            hash.update(policy.fingerprint());
            return format!("agent-v3-{:x}", hash.finalize());
        }
        format!("agent-v2-{:x}", hash.finalize())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Submission {
    pub(super) request: String,
    pub(super) timeout_ms: Option<u64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Reply {
    Settled,
    Retry,
    Rejected(String),
    Failed(ModelError),
    AdmissionRejected(AdmissionError),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Scope {
    session: String,
    pin: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Step {
    scope: Scope,
    turn: u64,
    plan: usize,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Slot {
    step: Step,
    ordinal: usize,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GuardedEffect {
    slot: Slot,
    timeout_ms: u64,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum Generation {
    Plan(usize),
    Final,
    RecoverContext,
    RetryStream,
    Continue,
    RouteTo(usize),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Settlement {
    Final,
    Failed(String),
    TypedFailure {
        error: ModelError,
        target: Option<usize>,
    },
    Stopped(TurnStopReason),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelStep {
    step: Step,
    context_recovery: bool,
    stream_retry: bool,
    #[serde(default, skip_serializing_if = "is_primary")]
    target: usize,
    max_calls: usize,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Admission {
    scope: Scope,
    request: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdmissionResult {
    turn: u64,
    settled: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BoundedAdmission {
    scope: Scope,
    request: String,
    timeout_ms: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Claim {
    pub(super) pin: String,
    pub(super) input: RecordedLoadInput,
}
pub struct RuntimeActivities {
    pub(super) model: LlmActivities,
    pub(super) tools: ToolActivities,
    pub(super) config: Option<AgentRuntime>,
    pub(super) runtime_pin: Option<String>,
}
fn is_primary(target: &usize) -> bool {
    *target == 0
}
fn problem() -> ModelError {
    ModelError::new(
        ModelErrorKind::InvalidRequest,
        "runtime configuration or active step mismatch",
        false,
    )
}
fn fault() -> ActivityError {
    persistence::storage_error(StorageError::Conflict(
        "runtime scope or state mismatch".into(),
    ))
}
impl RuntimeActivities {
    fn config(&self, pin: &str) -> Result<&AgentRuntime, ActivityError> {
        self.config.as_ref().filter(|_| self.runtime_pin.as_deref() == Some(pin)).ok_or_else(fault)
    }
    fn validation(
        &self,
        workspace: Option<rusty_bot_workspace::WorkspaceRef>,
    ) -> WorkspaceValidationInput {
        let r = &self.tools.registry;
        WorkspaceValidationInput {
            workspace,
            specs: r.specs(),
            versions: r.versions(),
            requirements: r.requirements(),
        }
    }
    async fn latest(
        &self,
        ctx: &ActivityContext,
        s: &Scope,
    ) -> Result<rusty_bot_session::LatestSession, ActivityError> {
        self.read_scope(ctx, s, persistence::storage_error).await
    }
    async fn latest_for_settlement(
        &self,
        ctx: &ActivityContext,
        s: &Scope,
    ) -> Result<rusty_bot_session::LatestSession, ActivityError> {
        self.read_scope(ctx, s, persistence::settlement_error).await
    }
    async fn read_scope(
        &self,
        ctx: &ActivityContext,
        s: &Scope,
        storage_failure: fn(StorageError) -> ActivityError,
    ) -> Result<rusty_bot_session::LatestSession, ActivityError> {
        self.config(&s.pin)?;
        let l = self
            .tools
            .storage
            .read_latest(&s.session)
            .await
            .map_err(storage_failure)?;
        let i = ctx.info();
        if l.closed
            || l.runtime_revision.as_deref() != Some(&s.pin)
            || l.owner_run.is_none()
            || l.owner_run != i.workflow_run_id
            || Some(&l.workflow_id) != i.workflow_id.as_ref()
            || l.namespace != i.namespace
            || l.tool_authorization.as_ref() != self.tools.registry.authorizer_revision()
        {
            return Err(fault());
        }
        Ok(l)
    }
    async fn write(&self, ctx: &ActivityContext, s: &Scope, op: D) -> Result<(), ActivityError> {
        self.tools
            .storage
            .change_summary(
                &s.session,
                SessionChange::Runtime {
                    run_id: ctx.info().workflow_run_id.clone().ok_or_else(fault)?,
                    op,
                },
            )
            .await
            .map(|_| ())
            .map_err(persistence::storage_error)
    }
}
