//! Bounded, caller-provided tools, with separate authorization and execution.
//! Use the idempotency key when side effects require deduplication.
use super::*;
use crate::authorization::{
    AuthorizationOutcome, AuthorizedToolInput, AuthorizedToolResult, AuthorizerBinding,
};
use futures::FutureExt;
use rusty_bot_providers::ToolSpec;
use serde_json::Value;
use std::collections::BTreeMap;

/// Temporary connectivity example, without access to workspace or legacy tools.
pub struct PingTool;
#[async_trait::async_trait]
impl Tool for PingTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "ping".into(),
            description: "Return pong".into(),
            parameters: serde_json::json!({"type":"object","properties":{},"additionalProperties":false}),
        }
    }
    async fn execute(&self, _: Value, _: &ToolContext) -> Result<ToolOutput, ToolError> {
        Ok(ToolOutput {
            content: vec![ContentBlock::text("pong")],
            details: None,
            is_error: false,
        })
    }
}
struct NoExternalSchemas;
impl jsonschema::Retrieve for NoExternalSchemas {
    fn retrieve(
        &self,
        _: &jsonschema::Uri<&str>,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        Err("external schemas are not supported".into())
    }
}
pub(crate) fn validator(schema: &Value) -> Result<jsonschema::Validator, String> {
    if !schema.is_object() || schema.get("type") != Some(&Value::String("object".into())) {
        return Err("tool schema must be an object schema".into());
    }
    reply_validator(schema).map_err(|_| "invalid or unsupported tool schema".into())
}

/// Unlike a model tool's arguments, a human reply can be any JSON value.
pub(crate) fn reply_validator(schema: &Value) -> Result<jsonschema::Validator, String> {
    jsonschema::options()
        .with_retriever(NoExternalSchemas)
        .build(schema)
        .map_err(|_| "invalid or unsupported reply schema".into())
}
#[derive(Clone, Default)]
pub(crate) struct Registry {
    tools: BTreeMap<String, (ToolSpec, String, WorkspaceRequirement, Arc<dyn Tool>)>,
    outputs: BTreeMap<String, (Value, Arc<jsonschema::Validator>)>,
    interacting: std::collections::BTreeSet<String>,
    progress: Option<rusty_bot_workspace::OutputCallback>,
    progress_policy: Option<ToolProgressPolicy>,
    authorizer: Option<AuthorizerBinding>,
}
impl Registry {
    pub(crate) fn set_authorizer(&mut self, binding: AuthorizerBinding) {
        self.authorizer = Some(binding);
    }
    pub(crate) fn authorizer_revision(&self) -> Option<&ToolAuthorizationRevision> {
        self.authorizer.as_ref().map(AuthorizerBinding::revision)
    }
    pub(crate) fn replacing_tools(&self, tools: Vec<Arc<dyn Tool>>) -> Result<Self, String> {
        let mut next = Self::new(tools)?;
        next.progress = self.progress.clone();
        next.progress_policy = self.progress_policy.clone();
        next.authorizer = self.authorizer.clone();
        Ok(next)
    }
    pub(crate) fn set_progress(&mut self, progress: Option<rusty_bot_workspace::OutputCallback>) {
        self.progress = progress;
    }
    pub(crate) fn set_progress_policy(&mut self, policy: ToolProgressPolicy) {
        self.progress_policy = Some(policy);
    }
    pub(super) fn progress_for(
        &self,
        tool: &str,
        allow_legacy: bool,
        preview: Option<tokio::sync::watch::Sender<Option<String>>>,
    ) -> Option<rusty_bot_workspace::OutputCallback> {
        match &self.progress_policy {
            Some(policy) => policy.callback(tool, self.progress.clone(), preview),
            None if allow_legacy => crate::tool_progress::legacy_callback(self.progress.clone(), preview),
            None => None,
        }
    }
    pub fn new(tools: Vec<Arc<dyn Tool>>) -> Result<Self, String> {
        let mut registry = Self::default();
        for tool in tools {
            let spec = tool.spec();
            if spec.name.is_empty()
                || spec.name.len() > 64
                || !spec
                    .name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
            {
                return Err("invalid tool name".into());
            }
            validator(&spec.parameters)?;
            if let Some(schema) = tool.output_schema() {
                let validator = jsonschema::options()
                    .with_retriever(NoExternalSchemas)
                    .build(&schema)
                    .map_err(|_| "invalid tool output schema")?;
                registry
                    .outputs
                    .insert(spec.name.clone(), (schema, Arc::new(validator)));
            }
            if tool.interaction().is_some() {
                registry.interacting.insert(spec.name.clone());
            }
            let version = tool.version().to_owned();
            if version.trim().is_empty() || version.len() > 128 {
                return Err("invalid tool version".into());
            }
            let requirement = tool.workspace_requirement();
            if registry
                .tools
                .insert(spec.name.clone(), (spec, version, requirement, tool))
                .is_some()
            {
                return Err("duplicate tool name".into());
            }
        }
        Ok(registry)
    }
    pub(crate) fn output_schemas(&self) -> BTreeMap<String, Value> {
        self.outputs
            .iter()
            .map(|(n, (schema, _))| (n.clone(), schema.clone()))
            .collect()
    }
    pub(super) fn validate_result(&self, name: &str, output: &ToolOutput) -> bool {
        output.is_error
            || self.outputs.get(name).is_none_or(|(_, validator)| {
                output
                    .details
                    .as_ref()
                    .is_some_and(|details| validator.is_valid(details))
            })
    }
    pub(super) fn invalid_arguments(&self, input: &ToolActivityInput) -> Option<String> {
        let Some((spec, _, _, _)) = self.tools.get(&input.call.name) else {
            return Some("Unknown tool; use a registered tool name".into());
        };
        if self.validated_tool(input).is_some() {
            return None;
        }
        // Never print the input or a validator error that includes a supplied value.
        let fields: Vec<_> = spec
            .parameters
            .get("required")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .filter(|k| {
                input.call.arguments.get(k).is_none()
                    && k.len() <= 64
                    && k.bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
            })
            .take(8)
            .collect();
        Some(if fields.is_empty() {
            let mismatch = spec
                .parameters
                .get("properties")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .find_map(|(field, schema)| {
                    if field.len() > 64
                        || !field
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
                    {
                        return None;
                    }
                    let v = input.call.arguments.get(field)?;
                    let typ = schema.get("type")?.as_str()?;
                    let valid = match typ {
                        "string" => v.is_string(),
                        "object" => v.is_object(),
                        "boolean" => v.is_boolean(),
                        "array" => v.is_array(),
                        "integer" => v.as_f64().is_some_and(|f| f.fract() == 0.),
                        "number" => v.is_number(),
                        "null" => v.is_null(),
                        _ => true,
                    };
                    (!valid).then(|| format!("field {field} must be {typ}"))
                });
            format!(
                "Invalid arguments for {}: {}",
                spec.name,
                mismatch
                    .as_deref()
                    .unwrap_or("check the declared property types and allowed fields")
            )
        } else {
            format!(
                "Invalid arguments for {}: missing required field(s): {}",
                spec.name,
                fields.join(", ")
            )
        })
    }
    pub(super) fn interacting(&self) -> &std::collections::BTreeSet<String> {
        &self.interacting
    }
    pub(super) fn interactive_tool(&self, input: &ToolActivityInput) -> Option<&dyn rusty_bot_durable_tool::InteractiveTool> {
        if !self.interacting.contains(&input.call.name) {
            return None;
        }
        self.validated_tool(input)?.1.interaction()
    }
    pub fn specs(&self) -> Vec<ToolSpec> {
        self.tools.values().map(|(s, _, _, _)| s.clone()).collect()
    }
    pub fn versions(&self) -> BTreeMap<String, String> {
        self.tools
            .iter()
            .map(|(name, (_, version, _, _))| (name.clone(), version.clone()))
            .collect()
    }
    pub fn requirements(&self) -> BTreeMap<String, WorkspaceRequirement> {
        self.tools
            .iter()
            .map(|(name, (_, _, requirement, _))| (name.clone(), *requirement))
            .collect()
    }
    pub(super) fn validate_registration(
        &self,
        input: &WorkspaceValidationInput,
    ) -> Result<(), String> {
        if input.specs != self.specs() || input.versions != self.versions() {
            return Err(
                "worker tool specifications or versions disagree with recorded registry".into(),
            );
        }
        let expected = self.requirements();
        // An absent map from legacy inputs means every recorded requirement is None.
        let recorded = if input.requirements.is_empty() {
            input
                .specs
                .iter()
                .map(|s| (s.name.clone(), WorkspaceRequirement::None))
                .collect()
        } else {
            input.requirements.clone()
        };
        if recorded != expected {
            let name = expected
                .keys()
                .chain(recorded.keys())
                .find(|name| expected.get(*name) != recorded.get(*name));
            return Err(match name {
                Some(name) if self.tools.contains_key(name) => {
                    format!("tool {name} workspace requirement disagrees with recorded registry")
                }
                _ => "worker tool workspace requirements disagree with recorded registry".into(),
            });
        }
        if let Some(reference) = &input.workspace {
            reference
                .validate()
                .map_err(|_| "invalid workspace reference")?;
        }
        Ok(())
    }
    pub async fn validate_workspace(
        &self,
        input: &WorkspaceValidationInput,
        cancel: CancellationToken,
        resolver: Option<&dyn rusty_bot_workspace::WorkspaceResolver>,
    ) -> Result<Option<Arc<dyn rusty_bot_workspace::Workspace>>, String> {
        self.validate_registration(input)?;
        let handle = match &input.workspace {
            None => None,
            Some(reference) => {
                let resolver = resolver.ok_or("workspace resolver not configured")?;
                let handle = resolver
                    .resolve(reference, cancel.clone())
                    .await
                    .map_err(|_| "workspace could not be resolved")?;
                if handle.reference() != reference {
                    return Err("workspace resolver returned a different resource".into());
                }
                Some(handle)
            }
        };
        if cancel.is_cancelled() {
            return Err("workspace validation cancelled".into());
        }
        for (name, (_, _, requirement, _)) in &self.tools {
            let supported = match requirement {
                WorkspaceRequirement::None => true,
                WorkspaceRequirement::Sandbox => {
                    handle.as_ref().is_some_and(|w| w.sandbox().is_some())
                }
                WorkspaceRequirement::ObjectStorage => handle
                    .as_ref()
                    .is_some_and(|w| w.object_storage().is_some()),
            };
            if !supported {
                return Err(format!(
                    "tool {name} requires workspace interface {requirement:?}"
                ));
            }
        }
        Ok(handle)
    }
    #[cfg(test)]
    pub(crate) async fn execute(
        &self,
        input: &ToolActivityInput,
        cancel: CancellationToken,
        resolver: Option<&dyn rusty_bot_workspace::WorkspaceResolver>,
    ) -> Result<(Vec<ContentBlock>, bool), ()> {
        self.execute_output(input, cancel, resolver)
            .await
            .map(|output| (output.content, output.is_error))
    }
    fn validated_tool(&self, input: &ToolActivityInput) -> Option<(&str, &dyn Tool)> {
        let (spec, version, _, tool) = self.tools.get(&input.call.name)?;
        (input.versions.get(&input.call.name) == Some(version)
            && input.specs.contains(spec)
            && input.call.arguments.is_object()
            && validator(&spec.parameters).is_ok_and(|v| v.is_valid(&input.call.arguments)))
        .then_some((version.as_str(), tool.as_ref()))
    }
    pub(super) async fn authorize(
        &self,
        input: &AuthorizedToolInput,
        cancel: CancellationToken,
    ) -> AuthorizationOutcome {
        let Some(binding) = self
            .authorizer
            .as_ref()
            .filter(|b| b.revision() == &input.revision)
        else {
            return AuthorizationOutcome::Unavailable;
        };
        let tool = &input.tool;
        if cancel.is_cancelled() || self.validate_registration(&tool.validation()).is_err() {
            return AuthorizationOutcome::Unavailable;
        }
        let Some((version, _)) = self.validated_tool(tool) else {
            return AuthorizationOutcome::InvalidCall;
        };
        let request = ToolAuthorizationRequest {
            session_id: &tool.session_id,
            request_id: &input.request_id,
            turn_id: tool.turn_id,
            call: &tool.call,
            tool_version: version,
            workspace: tool.workspace.as_ref(),
        };
        match binding.check(&request, cancel).await {
            Ok(permission) => AuthorizationOutcome::Decision(permission),
            Err(_) => AuthorizationOutcome::Unavailable,
        }
    }
    pub(super) fn operation_key(&self, input: &ToolActivityInput) -> Result<Option<String>, ()> {
        let (version, tool) = self.validated_tool(input).ok_or(())?;
        let raw = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            tool.operation_key(&input.call.arguments)
        }))
        .map_err(|_| ())?;
        raw.map(|s| {
            if s.is_empty() || s.len() > 4096 {
                return Err(());
            }
            use sha2::{Digest, Sha256};
            let bytes = serde_json::to_vec(&(&input.call.name, version, &input.workspace, s))
                .map_err(|_| ())?;
            Ok(format!("{:x}", Sha256::digest(bytes)))
        })
        .transpose()
    }
    pub(super) async fn execute_output(
        &self,
        input: &ToolActivityInput,
        cancel: CancellationToken,
        resolver: Option<&dyn rusty_bot_workspace::WorkspaceResolver>,
    ) -> Result<ToolOutput, ()> {
        if self.interacting.contains(&input.call.name) {
            return Ok(ToolOutput::safe_error("Tool requires guarded preparation"));
        }
        let progress = self.progress_for(&input.call.name, true, None);
        self.execute_bounded(input, cancel, resolver, false, progress)
            .await
            .map(|(output, _)| output)
    }
    pub(super) async fn execute_bounded(
        &self,
        input: &ToolActivityInput,
        cancel: CancellationToken,
        resolver: Option<&dyn rusty_bot_workspace::WorkspaceResolver>,
        retry_transient: bool,
        progress: Option<rusty_bot_workspace::OutputCallback>,
    ) -> Result<(ToolOutput, bool), ()> {
        let error = |retried| Ok((ToolOutput::safe_error("Tool execution failed"), retried));
        let Some((_, tool)) = self.validated_tool(input) else {
            return error(false);
        };
        let workspace = self
            .validate_workspace(&input.validation(), cancel.clone(), resolver)
            .await
            .map_err(|_| ())?;
        if cancel.is_cancelled() {
            return Err(());
        }
        let context = ToolContext {
            session_id: input.session_id.clone(),
            turn_id: input.turn_id,
            call_id: input.call.id.clone(),
            idempotency_key: format!(
                "{}:{}:{}:{}",
                input.session_id.len(),
                input.session_id,
                input.turn_id,
                input.call.id
            ),
            cancellation: cancel,
            workspace,
            progress,
        };
        let invoke = || {
            std::panic::AssertUnwindSafe(async {
                tool.execute(input.call.arguments.clone(), &context).await
            })
            .catch_unwind()
        };
        let mut outcome = invoke().await;
        let retried = matches!(outcome, Ok(Err(ToolError::Transient)))
            && retry_transient
            && tool.retry_safe()
            && !context.cancellation.is_cancelled();
        if retried {
            outcome = invoke().await;
        }
        match outcome {
            Ok(Ok(mut output)) => {
                let message = ConversationMessage::Tool {
                    call_id: input.call.id.clone(),
                    name: input.call.name.clone(),
                    content: std::mem::take(&mut output.content),
                    is_error: output.is_error,
                };
                message.validate().map_err(|_| ())?;
                let ConversationMessage::Tool { content, .. } = message else {
                    unreachable!("constructed tool message");
                };
                output.content = content;
                Ok((output, retried))
            }
            Ok(Err(ToolError::Uncertain)) => Err(()),
            Ok(Err(ToolError::Failed | ToolError::Transient)) => error(retried),
            Err(_) => Err(()),
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkspaceValidationInput {
    #[serde(default)]
    pub workspace: Option<rusty_bot_workspace::WorkspaceRef>,
    pub specs: Vec<ToolSpec>,
    #[serde(default)]
    pub versions: BTreeMap<String, String>,
    #[serde(default)]
    pub requirements: BTreeMap<String, WorkspaceRequirement>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolActivityInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<rusty_bot_workspace::WorkspaceRef>,
    pub session_id: String,
    pub turn_id: u64,
    pub call: ToolInvocation,
    pub specs: Vec<ToolSpec>,
    #[serde(default)]
    pub versions: BTreeMap<String, String>,
    #[serde(default)]
    pub requirements: BTreeMap<String, WorkspaceRequirement>,
}
impl ToolActivityInput {
    pub(super) fn validation(&self) -> WorkspaceValidationInput {
        WorkspaceValidationInput {
            workspace: self.workspace.clone(),
            specs: self.specs.clone(),
            versions: self.versions.clone(),
            requirements: self.requirements.clone(),
        }
    }
}

pub struct ToolActivities {
    pub(crate) registry: Arc<Registry>,
    pub(crate) resolver: Option<Arc<dyn rusty_bot_workspace::WorkspaceResolver>>,
    pub(crate) storage: Arc<dyn SessionStorage>,
}
#[activities]
impl ToolActivities {
    #[activity]
    pub async fn validate_workspace(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: WorkspaceValidationInput,
    ) -> Result<Result<(), String>, ActivityError> {
        let cancel = CancellationToken::new();
        activity_work::run(
            &ctx,
            cancel.clone(),
            async {
                Ok(self
                    .registry
                    .validate_workspace(&input, cancel, self.resolver.as_deref())
                    .await
                    .map(|_| ()))
            },
            activity_work::OnCancel::DropWork,
        )
        .await
    }
    #[activity]
    pub async fn execute(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: ToolActivityInput,
    ) -> Result<ToolOutput, ActivityError> {
        if self.registry.authorizer_revision().is_some() {
            return Err(std::io::Error::other("tool authorization required").into());
        }
        self.execute_with_cancellation(&ctx, &input).await
    }

    #[activity]
    pub async fn authorize(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: AuthorizedToolInput,
    ) -> Result<AuthorizationOutcome, ActivityError> {
        let cancel = CancellationToken::new();
        activity_work::run(
            &ctx,
            cancel.clone(),
            async { Ok(self.registry.authorize(&input, cancel).await) },
            activity_work::OnCancel::DropWork,
        )
        .await
    }

    #[activity]
    pub async fn execute_recorded(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: RecordedToolInput,
    ) -> Result<RecordedToolOutcome, ActivityError> {
        tool_receipt::execute(&self, &ctx, input).await
    }

    #[activity]
    pub async fn recover_recorded(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: RecordedToolInput,
    ) -> Result<bool, ActivityError> {
        tool_receipt::recover(&*self.storage, &ctx, &input).await
    }

    // Separate name: old workers cannot deserialize this as an unprotected call.
    // Only the trusted Workflow schedules this, after a recorded Allow.
    #[activity]
    pub async fn execute_authorized(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: AuthorizedToolInput,
    ) -> Result<AuthorizedToolResult, ActivityError> {
        if self.registry.authorizer_revision() != Some(&input.revision)
            || self
                .registry
                .validate_registration(&input.tool.validation())
                .is_err()
        {
            return Ok(AuthorizedToolResult::Unavailable);
        }
        self.execute_with_cancellation(&ctx, &input.tool)
            .await
            .map(AuthorizedToolResult::Output)
    }
}

impl ToolActivities {
    async fn execute_with_cancellation(
        &self,
        ctx: &ActivityContext,
        input: &ToolActivityInput,
    ) -> Result<ToolOutput, ActivityError> {
        let cancel = CancellationToken::new();
        activity_work::run(
            ctx,
            cancel.clone(),
            async {
                self.registry
                    .execute_output(input, cancel, self.resolver.as_deref())
                    .await
                    .map_err(|_| std::io::Error::other("tool outcome uncertain").into())
            },
            activity_work::OnCancel::KeepAcknowledged,
        )
        .await
    }
}

pub(super) enum ToolStep {
    Output(ToolOutput),
    Recorded,
    OutputTooLarge,
    Stopped,
    PermissionUnavailable,
    Uncertain,
}

/// Workflow-side orchestration only. The authorization decision is durable
/// before a tool is scheduled, and replay does not recheck the policy.
pub(super) async fn run_tool_step(
    ctx: &WorkflowContext<ChatSessionWorkflow>,
    tool: ToolActivityInput,
    request_id: &str,
    revision: Option<&ToolAuthorizationRevision>,
    timeout_ms: u64,
    record_step: Option<usize>,
) -> ToolStep {
    let Some(revision) = revision else {
        let Some(options) = turn_control::work_options(ctx, tool_activity_options(timeout_ms))
        else {
            return ToolStep::Stopped;
        };
        if let Some(step) = record_step {
            return execute_recorded(ctx, tool, step, None, options).await;
        }
        return match turn_control::wait_for_work(
            ctx,
            ctx.execute_activity(ToolActivities::execute, tool, options),
        )
        .await
        {
            Ok(output) => ToolStep::Output(output),
            Err(_) => ToolStep::Uncertain,
        };
    };
    let input = AuthorizedToolInput {
        revision: revision.clone(),
        request_id: request_id.into(),
        tool,
    };
    let budget = Duration::from_millis(if timeout_ms == 0 {
        10_000
    } else {
        timeout_ms.min(10_000)
    });
    let authorization_options = ActivityOptions::with_schedule_to_close_timeout(budget)
        .retry_policy(
            temporalio_common::RetryPolicy::builder()
                .maximum_attempts(1)
                .build(),
        )
        .build();
    let Some(mut options) = turn_control::work_options(ctx, authorization_options) else {
        return ToolStep::Stopped;
    };
    options.heartbeat_timeout = Some(budget.min(Duration::from_secs(5)));
    let decision = turn_control::wait_for_work(
        ctx,
        ctx.execute_activity(ToolActivities::authorize, input.clone(), options),
    )
    .await;
    // A stop during authorization is not uncertain tool execution. Refresh the
    // deadline even if the authorization completion wins the wakeup race.
    let Some(options) = turn_control::work_options(ctx, tool_activity_options(timeout_ms)) else {
        return ToolStep::Stopped;
    };
    match decision {
        Ok(AuthorizationOutcome::Decision(ToolPermission::Allow)) => {}
        Ok(AuthorizationOutcome::Decision(ToolPermission::Deny)) => {
            return ToolStep::Output(ToolOutput::safe_error("Tool authorization denied"));
        }
        Ok(AuthorizationOutcome::InvalidCall) => {
            return ToolStep::Output(ToolOutput::safe_error("Tool execution failed"));
        }
        Ok(AuthorizationOutcome::Unavailable) | Err(_) => return ToolStep::PermissionUnavailable,
    }
    if let Some(step) = record_step {
        return execute_recorded(ctx, input.tool, step, Some(input.revision), options).await;
    }
    match turn_control::wait_for_work(
        ctx,
        ctx.execute_activity(ToolActivities::execute_authorized, input, options),
    )
    .await
    {
        Ok(AuthorizedToolResult::Output(output)) => ToolStep::Output(output),
        Ok(AuthorizedToolResult::Unavailable) => ToolStep::PermissionUnavailable,
        Err(_) => ToolStep::Uncertain,
    }
}

async fn execute_recorded(
    ctx: &WorkflowContext<ChatSessionWorkflow>,
    tool: ToolActivityInput,
    step: usize,
    authorization: Option<ToolAuthorizationRevision>,
    options: ActivityOptions,
) -> ToolStep {
    let input = RecordedToolInput {
        tool,
        step,
        authorization,
    };
    match turn_control::wait_for_work(
        ctx,
        ctx.execute_activity(ToolActivities::execute_recorded, input.clone(), options),
    )
    .await
    {
        Ok(RecordedToolOutcome::Committed) => ToolStep::Recorded,
        Ok(RecordedToolOutcome::OutputTooLarge) => ToolStep::OutputTooLarge,
        Ok(RecordedToolOutcome::PermissionUnavailable) => ToolStep::PermissionUnavailable,
        Err(_) if turn_control::reason(ctx).is_some() => ToolStep::Uncertain,
        Err(_) => {
            // The write may have succeeded before the effect Activity lost its
            // acknowledgement. Verify via a bounded read, never another effect.
            let options = ActivityOptions::with_schedule_to_close_timeout(Duration::from_secs(5))
                .retry_policy(
                    temporalio_common::RetryPolicy::builder()
                        .maximum_attempts(1)
                        .build(),
                )
                .build();
            match ctx
                .execute_activity(ToolActivities::recover_recorded, input, options)
                .await
            {
                Ok(true) => ToolStep::Recorded,
                _ => ToolStep::Uncertain,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct CountTool(AtomicUsize);
    #[async_trait::async_trait]
    impl Tool for CountTool {
        fn spec(&self) -> ToolSpec {
            PingTool.spec()
        }
        async fn execute(&self, _: Value, _: &ToolContext) -> Result<ToolOutput, ToolError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(ToolError::Failed)
        }
    }
    struct OutcomeTool {
        uncertain: bool,
    }
    #[async_trait::async_trait]
    impl Tool for OutcomeTool {
        fn spec(&self) -> ToolSpec {
            PingTool.spec()
        }
        async fn execute(&self, _: Value, _: &ToolContext) -> Result<ToolOutput, ToolError> {
            if self.uncertain {
                return Err(ToolError::Uncertain);
            }
            Ok(ToolOutput {
                content: vec![ContentBlock::text("known failure")],
                details: Some(serde_json::json!({"code":"not_found"})),
                is_error: true,
            })
        }
    }
    #[tokio::test]
    async fn registry_preserves_diagnostics_and_stops_uncertain_effects() {
        for uncertain in [false, true] {
            let registry = Registry::new(vec![Arc::new(OutcomeTool { uncertain })]).unwrap();
            let input = ToolActivityInput {
                workspace: None,
                session_id: "s".into(),
                turn_id: 1,
                call: ToolInvocation {
                    id: "c".into(),
                    name: "ping".into(),
                    arguments: serde_json::json!({}),
                },
                specs: registry.specs(),
                versions: registry.versions(),
                requirements: registry.requirements(),
            };
            let result = registry
                .execute_output(&input, CancellationToken::new(), None)
                .await;
            if uncertain {
                assert!(result.is_err());
            } else {
                let output = result.unwrap();
                assert!(output.is_error);
                assert_eq!(output.details.unwrap()["code"], "not_found");
            }
        }
    }
    #[tokio::test]
    async fn registry_validates_before_execution_and_sanitizes_errors() {
        let tool = Arc::new(CountTool(AtomicUsize::new(0)));
        assert!(Registry::new(vec![tool.clone(), tool.clone()]).is_err());
        let r = Registry::new(vec![tool.clone()]).unwrap();
        let mut input = ToolActivityInput {
            workspace: None,
            session_id: "s".into(),
            turn_id: 1,
            call: ToolInvocation {
                id: "c".into(),
                name: "unknown".into(),
                arguments: serde_json::json!({}),
            },
            specs: r.specs(),
            versions: r.versions(),
            requirements: r.requirements(),
        };
        let expected = Ok((vec![ContentBlock::text("Tool execution failed")], true));
        assert_eq!(
            r.execute(&input, CancellationToken::new(), None).await,
            expected
        );
        input.call.name = "ping".into();
        input.call.arguments = serde_json::json!({"extra":1});
        assert_eq!(
            r.execute(&input, CancellationToken::new(), None).await,
            expected
        );
        assert_eq!(tool.0.load(Ordering::SeqCst), 0);
        input.call.arguments = serde_json::json!({});
        input.versions.insert("ping".into(), "changed".into());
        assert_eq!(
            r.execute(&input, CancellationToken::new(), None).await,
            expected
        );
        assert_eq!(tool.0.load(Ordering::SeqCst), 0);
        input.versions = r.versions();
        assert_eq!(
            r.execute(&input, CancellationToken::new(), None).await,
            expected
        );
        assert_eq!(tool.0.load(Ordering::SeqCst), 1);
        let ping = Registry::new(vec![Arc::new(PingTool)]).unwrap();
        assert_eq!(
            ping.execute(&input, CancellationToken::new(), None).await,
            Ok((vec![ContentBlock::text("pong")], false))
        );
    }
}

#[cfg(test)]
mod workspace_tests {
    use super::*;
    use rusty_bot_workspace::{
        Workspace, WorkspaceError, WorkspaceRef, WorkspaceResolver, WorkspaceResult,
    };
    use std::sync::Mutex;
    struct Handle(WorkspaceRef);
    impl Workspace for Handle {
        fn reference(&self) -> &WorkspaceRef {
            &self.0
        }
    }
    struct Resolver {
        seen: Mutex<Vec<WorkspaceRef>>,
        returned: Option<WorkspaceRef>,
    }
    #[async_trait::async_trait]
    impl WorkspaceResolver for Resolver {
        async fn resolve(
            &self,
            reference: &WorkspaceRef,
            _: CancellationToken,
        ) -> WorkspaceResult<Arc<dyn Workspace>> {
            self.seen.lock().unwrap().push(reference.clone());
            self.returned
                .clone()
                .map(|r| Arc::new(Handle(r)) as Arc<dyn Workspace>)
                .ok_or(WorkspaceError::NotFound)
        }
    }
    struct Inspect(Mutex<Vec<Option<WorkspaceRef>>>);
    #[async_trait::async_trait]
    impl Tool for Inspect {
        fn spec(&self) -> ToolSpec {
            PingTool.spec()
        }
        async fn execute(&self, _: Value, context: &ToolContext) -> Result<ToolOutput, ToolError> {
            self.0
                .lock()
                .unwrap()
                .push(context.workspace.as_ref().map(|w| w.reference().clone()));
            Ok(ToolOutput {
                content: vec![ContentBlock::text("ok")],
                details: None,
                is_error: false,
            })
        }
    }
    fn setup() -> (Arc<Inspect>, Registry, ToolActivityInput, WorkspaceRef) {
        let tool = Arc::new(Inspect(Mutex::new(vec![])));
        let registry = Registry::new(vec![tool.clone()]).unwrap();
        let id = WorkspaceRef::new("fake", "resource").unwrap();
        let input = ToolActivityInput {
            workspace: Some(id.clone()),
            session_id: "s".into(),
            turn_id: 1,
            call: ToolInvocation {
                id: "c".into(),
                name: "ping".into(),
                arguments: serde_json::json!({}),
            },
            specs: registry.specs(),
            versions: registry.versions(),
            requirements: registry.requirements(),
        };
        (tool, registry, input, id)
    }
    #[tokio::test]
    async fn exact_reference_resolved_and_passed_to_context() {
        let (tool, registry, input, id) = setup();
        let resolver = Resolver {
            seen: Mutex::new(vec![]),
            returned: Some(id.clone()),
        };
        assert!(
            registry
                .execute(&input, CancellationToken::new(), Some(&resolver))
                .await
                .is_ok()
        );
        assert_eq!(*resolver.seen.lock().unwrap(), vec![id.clone()]);
        assert_eq!(*tool.0.lock().unwrap(), vec![Some(id)]);
    }
    #[tokio::test]
    async fn absent_workspace_never_resolves() {
        let (tool, registry, mut input, _) = setup();
        input.workspace = None;
        let resolver = Resolver {
            seen: Mutex::new(vec![]),
            returned: None,
        };
        assert!(
            registry
                .execute(&input, CancellationToken::new(), Some(&resolver))
                .await
                .is_ok()
        );
        assert!(resolver.seen.lock().unwrap().is_empty());
        assert_eq!(*tool.0.lock().unwrap(), vec![None]);
    }
    #[tokio::test]
    async fn missing_or_wrong_resource_never_invokes_tool() {
        let (tool, registry, input, _) = setup();
        let missing = Resolver {
            seen: Mutex::new(vec![]),
            returned: None,
        };
        let wrong = Resolver {
            seen: Mutex::new(vec![]),
            returned: Some(WorkspaceRef::new("fake", "wrong").unwrap()),
        };
        for resolver in [
            None,
            Some(&missing as &dyn WorkspaceResolver),
            Some(&wrong as &dyn WorkspaceResolver),
        ] {
            assert!(
                registry
                    .execute(&input, CancellationToken::new(), resolver)
                    .await
                    .is_err()
            );
        }
        assert!(tool.0.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn interchangeable_resolvers_open_same_identity() {
        let (tool, registry, input, id) = setup();
        let a = Resolver {
            seen: Mutex::new(vec![]),
            returned: Some(id.clone()),
        };
        let b = Resolver {
            seen: Mutex::new(vec![]),
            returned: Some(id.clone()),
        };
        for resolver in [&a, &b] {
            assert!(
                registry
                    .execute(&input, CancellationToken::new(), Some(resolver))
                    .await
                    .is_ok()
            );
        }
        assert_eq!(*tool.0.lock().unwrap(), vec![Some(id.clone()), Some(id)]);
    }
    #[test]
    fn legacy_activity_and_workflow_inputs_default_workspace() {
        let (_, _, input, _) = setup();
        let mut value = serde_json::to_value(input).unwrap();
        value.as_object_mut().unwrap().remove("workspace");
        assert!(
            serde_json::from_value::<ToolActivityInput>(value)
                .unwrap()
                .workspace
                .is_none()
        );
        let workflow: SessionInput =
            serde_json::from_value(serde_json::json!({"session_id":"s", "idle_timeout_ms": 100}))
                .unwrap();
        assert!(workflow.workspace.is_none());
    }
}

#[cfg(test)]
mod requirement_tests {
    use super::*;
    use rusty_bot_workspace::{
        ObjectStorage, Sandbox, ShellOutput, Workspace, WorkspaceRef, WorkspaceResolver,
        WorkspaceResult,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Backend;
    #[async_trait::async_trait]
    impl Sandbox for Backend {
        async fn read(&self, _: &str, _: usize, _: CancellationToken) -> WorkspaceResult<Vec<u8>> {
            unreachable!()
        }
        async fn write(&self, _: &str, _: Vec<u8>, _: CancellationToken) -> WorkspaceResult<()> {
            unreachable!()
        }
        async fn list(
            &self,
            _: &str,
            _: usize,
            _: CancellationToken,
        ) -> WorkspaceResult<Vec<String>> {
            unreachable!()
        }
        async fn execute(
            &self,
            _: &str,
            _: usize,
            _: CancellationToken,
        ) -> WorkspaceResult<ShellOutput> {
            unreachable!()
        }
    }
    #[async_trait::async_trait]
    impl ObjectStorage for Backend {
        async fn get(&self, _: &str, _: usize, _: CancellationToken) -> WorkspaceResult<Vec<u8>> {
            unreachable!()
        }
        async fn put(&self, _: &str, _: Vec<u8>, _: CancellationToken) -> WorkspaceResult<()> {
            unreachable!()
        }
        async fn list(
            &self,
            _: &str,
            _: usize,
            _: CancellationToken,
        ) -> WorkspaceResult<Vec<String>> {
            unreachable!()
        }
        async fn delete(&self, _: &str, _: CancellationToken) -> WorkspaceResult<()> {
            unreachable!()
        }
    }
    struct Handle {
        id: WorkspaceRef,
        sandbox: bool,
        objects: bool,
    }
    impl Workspace for Handle {
        fn reference(&self) -> &WorkspaceRef {
            &self.id
        }
        fn sandbox(&self) -> Option<Arc<dyn Sandbox>> {
            self.sandbox.then(|| Arc::new(Backend) as Arc<dyn Sandbox>)
        }
        fn object_storage(&self) -> Option<Arc<dyn ObjectStorage>> {
            self.objects
                .then(|| Arc::new(Backend) as Arc<dyn ObjectStorage>)
        }
    }
    struct Resolver(Arc<Handle>, AtomicUsize);
    #[async_trait::async_trait]
    impl WorkspaceResolver for Resolver {
        async fn resolve(
            &self,
            _: &WorkspaceRef,
            _: CancellationToken,
        ) -> WorkspaceResult<Arc<dyn Workspace>> {
            self.1.fetch_add(1, Ordering::SeqCst);
            Ok(self.0.clone())
        }
    }
    struct Required {
        name: &'static str,
        requirement: WorkspaceRequirement,
        calls: Arc<AtomicUsize>,
    }
    #[async_trait::async_trait]
    impl Tool for Required {
        fn spec(&self) -> ToolSpec {
            let mut spec = PingTool.spec();
            spec.name = self.name.into();
            spec
        }
        fn workspace_requirement(&self) -> WorkspaceRequirement {
            self.requirement
        }
        async fn execute(&self, _: Value, _: &ToolContext) -> Result<ToolOutput, ToolError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(ToolOutput {
                content: vec![ContentBlock::text("ok")],
                details: None,
                is_error: false,
            })
        }
    }
    fn make_registry(requirements: &[WorkspaceRequirement], calls: Arc<AtomicUsize>) -> Registry {
        let names = ["first", "second"];
        Registry::new(
            requirements
                .iter()
                .enumerate()
                .map(|(i, req)| {
                    Arc::new(Required {
                        name: names[i],
                        requirement: *req,
                        calls: calls.clone(),
                    }) as Arc<dyn Tool>
                })
                .collect(),
        )
        .unwrap()
    }
    fn input(registry: &Registry, workspace: Option<WorkspaceRef>) -> WorkspaceValidationInput {
        WorkspaceValidationInput {
            workspace,
            specs: registry.specs(),
            versions: registry.versions(),
            requirements: registry.requirements(),
        }
    }
    #[tokio::test]
    async fn actual_interfaces_and_all_none_are_checked() {
        let calls = Arc::new(AtomicUsize::new(0));
        let id = WorkspaceRef::new("same-resolver", "same-id").unwrap();
        for requirement in [
            WorkspaceRequirement::None,
            WorkspaceRequirement::Sandbox,
            WorkspaceRequirement::ObjectStorage,
        ] {
            let registry = make_registry(&[requirement], calls.clone());
            let absent = input(&registry, None);
            assert_eq!(
                registry
                    .validate_workspace(&absent, CancellationToken::new(), None)
                    .await
                    .is_ok(),
                requirement == WorkspaceRequirement::None
            );
            for (sandbox, objects) in [(true, false), (false, true), (true, true)] {
                let resolver = Resolver(
                    Arc::new(Handle {
                        id: id.clone(),
                        sandbox,
                        objects,
                    }),
                    AtomicUsize::new(0),
                );
                let checked = registry
                    .validate_workspace(
                        &input(&registry, Some(id.clone())),
                        CancellationToken::new(),
                        Some(&resolver),
                    )
                    .await;
                let expected = match requirement {
                    WorkspaceRequirement::None => true,
                    WorkspaceRequirement::Sandbox => sandbox,
                    WorkspaceRequirement::ObjectStorage => objects,
                };
                assert_eq!(checked.is_ok(), expected);
                if !expected {
                    let msg = checked.err().unwrap();
                    assert!(msg.contains("first"));
                    assert!(msg.contains(&format!("{requirement:?}")));
                }
            }
        }
        let dual = make_registry(
            &[
                WorkspaceRequirement::Sandbox,
                WorkspaceRequirement::ObjectStorage,
            ],
            calls.clone(),
        );
        let resolver = Resolver(
            Arc::new(Handle {
                id: id.clone(),
                sandbox: true,
                objects: true,
            }),
            AtomicUsize::new(0),
        );
        assert!(
            dual.validate_workspace(
                &input(&dual, Some(id)),
                CancellationToken::new(),
                Some(&resolver)
            )
            .await
            .is_ok()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
    #[tokio::test]
    async fn worker_disagreement_and_capability_mismatch_never_execute() {
        let calls = Arc::new(AtomicUsize::new(0));
        let recorded = make_registry(&[WorkspaceRequirement::Sandbox], calls.clone());
        let worker = make_registry(&[WorkspaceRequirement::ObjectStorage], calls.clone());
        let id = WorkspaceRef::new("fake", "id").unwrap();
        let resolver = Resolver(
            Arc::new(Handle {
                id: id.clone(),
                sandbox: true,
                objects: false,
            }),
            AtomicUsize::new(0),
        );
        let activity = ToolActivityInput {
            workspace: Some(id),
            session_id: "s".into(),
            turn_id: 1,
            call: ToolInvocation {
                id: "c".into(),
                name: "first".into(),
                arguments: serde_json::json!({}),
            },
            specs: recorded.specs(),
            versions: recorded.versions(),
            requirements: recorded.requirements(),
        };
        assert!(
            worker
                .execute(&activity, CancellationToken::new(), Some(&resolver))
                .await
                .is_err()
        );
        assert_eq!(resolver.1.load(Ordering::SeqCst), 0);
        let mut mismatched = activity.clone();
        mismatched.requirements = worker.requirements();
        assert!(
            worker
                .execute(&mismatched, CancellationToken::new(), Some(&resolver))
                .await
                .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
