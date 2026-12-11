//! Composable, bounded policy for the opt-in durable loop. No callback owns a continuation.
use super::*;
use serde_json::Value;
use std::collections::BTreeMap;

/// Budgets apply to one submitted request. Physical attempt limits require adapters
/// that declare their worst-case number of sends. Unknown usage is never refunded.
#[derive(Clone, Debug, Serialize)]
pub struct RunLimits {
    pub model_steps: u32,
    pub wire_attempts: Option<u32>,
    /// Limit on reserved estimated input plus configured output, not a provider billing guarantee.
    pub token_budget: Option<u64>,
    pub tool_calls: u32,
    pub per_tool: BTreeMap<String, u32>,
    pub continuations: u32,
    /// Stop after this many consecutive equivalent tool batches with unchanged evidence.
    /// None disables this guard; model and tool quotas still apply.
    pub no_progress_batches: Option<u32>,
    pub repair_json: bool,
    /// Explicitly allow one retry of an acknowledged transient rejection, and only
    /// when the tool also declares that repeating the operation is safe.
    pub retry_safe_tools: BTreeSet<String>,
    pub hook_timeout_ms: u64,
}
impl Default for RunLimits {
    fn default() -> Self {
        Self {
            model_steps: 64,
            wire_attempts: None,
            token_budget: None,
            tool_calls: 128,
            per_tool: Default::default(),
            continuations: 2,
            no_progress_batches: Some(3),
            repair_json: false,
            retry_safe_tools: Default::default(),
            hook_timeout_ms: 5_000,
        }
    }
}
/// A versioned identity for a registered component; change configuration when
/// gate behavior changes. Identifiers must not contain credentials.
#[derive(Clone, Debug, Serialize)]
pub struct MiddlewareId {
    pub name: String,
    pub version: String,
    pub configuration: String,
    pub state_version: u32,
}
impl MiddlewareId {
    pub fn new(
        name: impl Into<String>,
        version: impl Into<String>,
        configuration: impl Into<String>,
        state_version: u32,
    ) -> Self {
        Self {
            name: name.into(),
            version: version.into(),
            configuration: configuration.into(),
            state_version,
        }
    }
}
/// Read-only snapshot. Reads are scoped to this logical session, and never take
/// the execution lock. `state` is only this component's namespace.
pub struct MiddlewareContext<'a> {
    pub session_id: &'a str,
    pub turn: &'a StoredTurn,
    pub state: Option<&'a Value>,
    pub cancel: CancellationToken,
    pub(crate) storage: &'a dyn SessionStorage,
    pub(crate) workflow_id: &'a str,
}
impl MiddlewareContext<'_> {
    pub async fn history_page(
        &self,
        options: SessionHistoryOptions,
    ) -> Result<SessionHistoryPage, HookError> {
        tokio::select! { biased; _ = self.cancel.cancelled() => Err(HookError), page = self.storage.history_page(self.session_id,self.workflow_id,options) => page.map_err(|_|HookError) }
    }
}
#[derive(Clone, Debug, Default)]
pub struct ModelPatch {
    pub context: Option<String>,
    pub tools: Option<BTreeSet<String>>,
}
#[derive(Clone, Debug)]
pub enum ToolGate {
    Pass,
    Arguments(Value),
    Deny(String),
}
#[derive(Clone, Debug)]
pub enum Completion {
    Accept,
    Continue(String),
    Fail(String),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recovery {
    Default,
    Stop,
    RetryStream,
    Compact,
    NextTarget,
}
#[derive(Clone, Debug, Default)]
pub struct StatePatch {
    pub value: Option<Value>,
    pub stop: Option<String>,
}
/// Request transforms are advisory. Gates, checkpoint validation and completion
/// requirements fail closed. Tool presentation cannot change trusted receipt facts.
#[async_trait::async_trait]
pub trait AgentMiddleware: Send + Sync {
    async fn before_turn(&self, _: &MiddlewareContext<'_>) -> Result<StatePatch, HookError> {
        Ok(StatePatch::default())
    }
    async fn before_model(
        &self,
        _: &MiddlewareContext<'_>,
        _: &str,
        _: &BTreeSet<String>,
    ) -> Result<ModelPatch, HookError> {
        Ok(ModelPatch::default())
    }
    async fn before_provider_request(
        &self,
        _: &MiddlewareContext<'_>,
        _: &str,
        _: Option<u32>,
    ) -> Result<Option<u32>, HookError> {
        Ok(None)
    }
    async fn after_model(
        &self,
        _: &MiddlewareContext<'_>,
        _: &HistoryEntry,
    ) -> Result<(), HookError> {
        Ok(())
    }
    async fn on_model_error(
        &self,
        _: &MiddlewareContext<'_>,
        _: &ModelError,
        _: &str,
    ) -> Result<Recovery, HookError> {
        Ok(Recovery::Default)
    }
    async fn before_tool(
        &self,
        _: &MiddlewareContext<'_>,
        _: &ToolInvocation,
    ) -> Result<ToolGate, HookError> {
        Ok(ToolGate::Pass)
    }
    async fn present_tool_result(
        &self,
        _: &MiddlewareContext<'_>,
        _: &ToolInvocation,
        output: ToolOutput,
    ) -> Result<ToolOutput, HookError> {
        Ok(output)
    }
    /// `receipts` includes every slot in the plan, in source order. Synthetic
    /// denials carry the engine-owned `rusty_bot.effect` value `not_executed`.
    async fn after_tools(
        &self,
        _: &MiddlewareContext<'_>,
        _: &[HistoryEntry],
    ) -> Result<StatePatch, HookError> {
        Ok(StatePatch::default())
    }
    async fn before_settle(
        &self,
        _: &MiddlewareContext<'_>,
        _: &HistoryEntry,
    ) -> Result<Completion, HookError> {
        Ok(Completion::Accept)
    }
    async fn before_compact(
        &self,
        _: &MiddlewareContext<'_>,
        _: &CompactionInput<'_>,
    ) -> Result<(), HookError> {
        Ok(())
    }
    async fn validate_checkpoint(
        &self,
        _: &MiddlewareContext<'_>,
        _: &CompactionInput<'_>,
        _: &str,
    ) -> Result<(), HookError> {
        Ok(())
    }
}
#[derive(Clone)]
pub(super) struct Layer {
    pub id: MiddlewareId,
    pub implementation: Arc<dyn AgentMiddleware>,
}
/// Transient failures which may route to an explicitly authorized fallback.
/// Authentication, billing, cancellation, protocol errors and ambiguous acknowledgments
/// are never routable, even if an adapter marks the error retryable.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FallbackCause {
    Connection,
    RateLimit,
    Server,
}
impl FallbackCause {
    fn from_error(error: &ModelError) -> Option<Self> {
        if !error.retryable
            || !matches!(
                error.cause,
                None | Some(Cause::ConnectTimeout | Cause::FirstEventTimeout)
            )
        {
            return None;
        }
        match error.kind {
            ModelErrorKind::Network => Some(Self::Connection),
            ModelErrorKind::RateLimited => Some(Self::RateLimit),
            ModelErrorKind::Server => Some(Self::Server),
            _ => None,
        }
    }
}
#[derive(Clone)]
pub(super) struct Target {
    pub alias: String,
    pub revision: String,
    pub provider: Arc<dyn Provider>,
    pub input_limit: u64,
    causes: BTreeSet<FallbackCause>,
}
impl Target {
    pub(super) fn allows(&self, error: &ModelError) -> bool {
        FallbackCause::from_error(error).is_some_and(|cause| self.causes.contains(&cause))
    }
}
#[derive(Clone, Default)]
pub struct Reliability {
    pub limits: RunLimits,
    pub(super) layers: Vec<Layer>,
    pub(super) targets: Vec<Target>,
}
fn label(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
}
impl Reliability {
    pub fn new(limits: RunLimits) -> Self {
        Self {
            limits,
            ..Default::default()
        }
    }
    pub fn with_middleware(
        mut self,
        id: MiddlewareId,
        implementation: Arc<dyn AgentMiddleware>,
    ) -> EngineResult<Self> {
        self.layers.push(Layer { id, implementation });
        self.validate()?;
        Ok(self)
    }
    /// Explicitly authorize routing this session's data to this target. The
    /// supplied ceiling is an input limit; the exact request is translated and
    /// sized before sending. No unsupported part may be silently removed.
    pub fn with_fallback(
        self,
        alias: impl Into<String>,
        revision: impl Into<String>,
        provider: Arc<dyn Provider>,
        input_limit: u64,
    ) -> EngineResult<Self> {
        self.with_fallback_for(
            alias,
            revision,
            provider,
            input_limit,
            [
                FallbackCause::Connection,
                FallbackCause::RateLimit,
                FallbackCause::Server,
            ],
        )
    }
    /// Limit the failures for which this destination is authorized. The first eligible
    /// destination after the current target wins; a route never moves backward.
    pub fn with_fallback_for(
        mut self,
        alias: impl Into<String>,
        revision: impl Into<String>,
        provider: Arc<dyn Provider>,
        input_limit: u64,
        causes: impl IntoIterator<Item = FallbackCause>,
    ) -> EngineResult<Self> {
        let causes: BTreeSet<_> = causes.into_iter().collect();
        if causes.is_empty() || provider.operation_timeout().is_none_or(|d| d.is_zero()) {
            return Err("fallback requires allowed causes and a positive operation timeout".into());
        }
        self.targets.push(Target {
            alias: alias.into(),
            revision: revision.into(),
            provider,
            input_limit,
            causes,
        });
        self.validate()?;
        Ok(self)
    }
    pub(super) fn next_target(&self, current: usize, error: &ModelError) -> Option<usize> {
        self.targets
            .iter()
            .enumerate()
            .skip(current)
            .find(|(_, t)| t.allows(error))
            .map(|(i, _)| i + 1)
    }
    pub(super) fn validate(&self) -> EngineResult<()> {
        let mut ids = BTreeSet::new();
        let mut aliases = BTreeSet::from(["primary"]);
        if self.limits.no_progress_batches == Some(0)
            || self.limits.model_steps == 0
            || self.limits.wire_attempts == Some(0)
            || self.limits.token_budget == Some(0)
            || !(1..=60_000).contains(&self.limits.hook_timeout_ms)
            || self.layers.len() > 32
            || self.targets.len() > 8
            || self.layers.iter().any(|l| {
                !label(&l.id.name)
                    || !label(&l.id.version)
                    || !label(&l.id.configuration)
                    || !ids.insert(&l.id.name)
            })
            || self.targets.iter().any(|t| {
                !label(&t.alias)
                    || !label(&t.revision)
                    || !aliases.insert(&t.alias)
                    || t.input_limit == 0
            })
        {
            return Err(
                "invalid reliability policy, duplicate middleware or fallback alias".into(),
            );
        }
        Ok(())
    }
    pub(super) fn fingerprint(&self) -> Vec<u8> {
        let ids: Vec<_> = self.layers.iter().map(|l| &l.id).collect();
        let targets: Vec<_> = self
            .targets
            .iter()
            .map(|t| {
                (
                    &t.alias,
                    &t.revision,
                    t.input_limit,
                    &t.causes,
                    t.provider.provider_id(),
                    t.provider.model_id(),
                    t.provider.output_format(),
                    t.provider.operation_timeout(),
                )
            })
            .collect();
        serde_json::to_vec(&(1, &self.limits, ids, targets))
            .expect("serializable reliability settings")
    }
    pub(super) async fn invoke<T>(
        &self,
        cancel: &CancellationToken,
        f: impl std::future::Future<Output = Result<T, HookError>>,
    ) -> Result<T, HookError> {
        tokio::select! { biased; _ = cancel.cancelled() => Err(HookError), r = tokio::time::timeout(Duration::from_millis(self.limits.hook_timeout_ms), guarded(f)) => r.map_err(|_|HookError)? }
    }
}
/// Require a successful verification of the current revision. Tools supply a
/// `revision` string in their *trusted result details*, never in assistant text.
pub struct RevisionVerifier {
    pub mutation_tool: String,
    pub verification_tool: String,
}
#[async_trait::async_trait]
impl AgentMiddleware for RevisionVerifier {
    async fn after_tools(
        &self,
        ctx: &MiddlewareContext<'_>,
        receipts: &[HistoryEntry],
    ) -> Result<StatePatch, HookError> {
        let mut state = ctx.state.cloned().unwrap_or_else(|| serde_json::json!({}));
        for receipt in receipts {
            let ConversationMessage::Tool { name, .. } = &receipt.message else {
                return Err(HookError);
            };
            if receipt
                .metadata
                .get("rusty_bot.effect")
                .and_then(Value::as_str)
                != Some("executed")
            {
                continue;
            }
            let success = receipt
                .metadata
                .get("rusty_bot.success")
                .and_then(Value::as_bool)
                == Some(true);
            let revision = receipt
                .metadata
                .get("rusty_bot.revision")
                .and_then(Value::as_str);
            if name == &self.mutation_tool {
                state["verified"] = Value::Null;
                state["receipt"] = Value::Null;
                state["revision"] = serde_json::json!(revision.filter(|_| success));
            } else if name == &self.verification_tool {
                // A failed or stale recheck supersedes earlier success. Never infer a
                // revision from presentation text or from the model's assertion.
                if success && revision.is_some() && revision == state["revision"].as_str() {
                    state["verified"] = serde_json::json!(revision);
                    state["receipt"] = serde_json::json!([ctx.turn.id, receipt.id]);
                } else {
                    state["verified"] = Value::Null;
                    state["receipt"] = Value::Null;
                }
            }
        }
        Ok(StatePatch {
            value: Some(state),
            stop: None,
        })
    }
    async fn before_settle(
        &self,
        ctx: &MiddlewareContext<'_>,
        _: &HistoryEntry,
    ) -> Result<Completion, HookError> {
        if ctx
            .state
            .is_some_and(|s| s["verified"].is_string() && s["revision"] == s["verified"])
        {
            Ok(Completion::Accept)
        } else {
            Ok(Completion::Continue(format!(
                "A successful {} receipt for the current revision is missing. Verify the existing artifact; do not repeat the edit.",
                self.verification_tool
            )))
        }
    }
}
