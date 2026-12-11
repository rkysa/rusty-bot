//! Embeddable host API. Configuration and storage are owned by the caller.
use super::*;
use crate::{agent_definition::{ProviderProfile, SessionConfiguration}, authorization::AuthorizerBinding, worker_host::WorkerServices};
use rusty_bot_session::{
    DurableChange, InteractionChange, InteractionRecord, InteractionStageError, SessionConfig,
    SessionListRequest, StagedInteractionReply, StorageError, StoredSession,
};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, HistoryEventFilterType, Url,
    WorkflowDescribeOptions, WorkflowExecuteUpdateOptions, WorkflowExecutionInfo,
    WorkflowFetchHistoryOptions, WorkflowGetResultOptions, WorkflowHandle,
    WorkflowIdConflictPolicy, WorkflowIdReusePolicy, WorkflowSignalOptions, WorkflowStartOptions,
};
use temporalio_sdk::{Runtime, WorkerOptions};

pub use temporalio_client::WorkflowExecutionStatus as ExecutionStatus;

pub type EngineError = Box<dyn std::error::Error + Send + Sync>;
pub type EngineResult<T> = Result<T, EngineError>;

#[derive(Clone, Debug)]
pub struct EngineOptions {
    pub address: String,
    pub namespace: String,
    pub task_queue: String,
    /// Durable between-turn inactivity timer, not a hard session lifetime.
    pub idle_timeout: Duration,
}

struct EngineTiming {
    idle_timeout_ms: u64,
    activity_timeout_ms: u64,
}

impl EngineTiming {
    fn validate(
        namespace: &str,
        task_queue: &str,
        idle_timeout: Duration,
        provider: &dyn Provider,
    ) -> EngineResult<Self> {
        let idle_timeout_ms = u64::try_from(idle_timeout.as_millis())
            .ok()
            .filter(|&ms| ms > 0);
        let Some(idle_timeout_ms) = idle_timeout_ms
            .filter(|_| !namespace.trim().is_empty() && !task_queue.trim().is_empty())
        else {
            return Err(
                "namespace, task queue and a positive representable idle timeout are required"
                    .into(),
            );
        };
        // A provider without an operation budget cannot be safely bounded by the Activity.
        let budget = provider
            .operation_timeout()
            .ok_or("provider must declare an operation timeout")?;
        if budget.is_zero() {
            return Err("provider operation timeout must be positive".into());
        }
        let activity_timeout_ms = Self::activity_budget(budget)?;
        Ok(Self {
            idle_timeout_ms,
            activity_timeout_ms,
        })
    }
    fn activity_budget(budget: Duration) -> EngineResult<u64> {
        budget
            .checked_add(Duration::from_secs(60))
            .and_then(|timeout| timeout.as_millis().try_into().ok())
            .ok_or_else(|| "provider timeout too large".into())
    }
}

pub struct Engine {
    runtime: Arc<Runtime>,
    client: Client,
    provider: Arc<dyn rusty_bot_providers::Provider>,
    storage: Arc<dyn SessionStorage>,
    worker_options: WorkerOptions,
    timing: EngineTiming,
    rollover: RolloverPolicy,
    tools: Arc<tools::Registry>,
    tool_policy: ToolPolicy,
    components: Components,
    context: ContextManager,
    project_context: Option<ProjectContext>,
    multimodal_input: bool,
    runtime_config: Option<AgentRuntime>,
    admission: Option<AdmissionLimits>,
    deployment: Option<WorkerDeployment>,
    #[cfg(test)]
    legacy_activity_payloads: bool,
}
impl Engine {
    /// Connects using the Temporal SDK's default connection, runtime and worker options.
    /// For application-controlled TLS or credentials, use [`Self::from_temporal_client`].
    pub async fn connect(
        options: EngineOptions,
        provider: Arc<dyn rusty_bot_providers::Provider>,
        storage: Arc<dyn SessionStorage>,
    ) -> EngineResult<Self> {
        let timing = EngineTiming::validate(
            &options.namespace,
            &options.task_queue,
            options.idle_timeout,
            provider.as_ref(),
        )?;
        let connection =
            Connection::connect(ConnectionOptions::new(Url::parse(&options.address)?).build())
                .await?;
        let client = Client::new(connection, ClientOptions::new(options.namespace).build())?;
        Ok(Self::new(
            client,
            Runtime::from_current_tokio(Default::default())?,
            WorkerOptions::new(options.task_queue).build(),
            timing,
            provider,
            storage,
        ))
    }
    /// Uses an application-configured Temporal client for both session RPCs and worker polling.
    /// The namespace comes from the client; the queue comes from the native worker options.
    /// This constructor does not open a second connection or configure authentication itself.
    ///
    /// The application owns credentials, TLS and runtime configuration. Do not register Rusty
    /// Bot's workflow or activities in `worker_options`: [`Self::run_until`] registers those.
    /// Set versioning via [`Self::with_worker_deployment`] so worker polling and workflow starts
    /// agree. Native worker options that independently enable versioning are rejected.
    pub fn from_temporal_client(
        client: Client,
        runtime: Runtime,
        worker_options: WorkerOptions,
        idle_timeout: Duration,
        provider: Arc<dyn rusty_bot_providers::Provider>,
        storage: Arc<dyn SessionStorage>,
    ) -> EngineResult<Self> {
        let deployment = &worker_options.deployment_options;
        if deployment.use_worker_versioning || deployment.default_versioning_behavior.is_some() {
            return Err("configure worker versioning with Engine::with_worker_deployment".into());
        }
        let timing = EngineTiming::validate(
            &client.options().namespace,
            &worker_options.task_queue,
            idle_timeout,
            provider.as_ref(),
        )?;
        Ok(Self::new(
            client,
            runtime,
            worker_options,
            timing,
            provider,
            storage,
        ))
    }
    fn new(
        client: Client,
        runtime: Runtime,
        worker_options: WorkerOptions,
        timing: EngineTiming,
        provider: Arc<dyn rusty_bot_providers::Provider>,
        storage: Arc<dyn SessionStorage>,
    ) -> Self {
        Self {
            runtime: Arc::new(runtime),
            client,
            provider,
            storage,
            worker_options,
            timing,
            rollover: RolloverPolicy::default(),
            tools: Arc::new(tools::Registry::default()),
            tool_policy: ToolPolicy::default(),
            components: Components::default(),
            context: ContextManager::default(),
            project_context: None,
            multimodal_input: false,
            deployment: None,
            runtime_config: None,
            admission: None,
            #[cfg(test)]
            legacy_activity_payloads: false,
        }
    }
    #[cfg(test)]
    pub(crate) fn with_legacy_activity_payloads(mut self) -> Self {
        self.legacy_activity_payloads = true;
        self
    }

    /// Uses pinned Temporal Worker Deployment routing for this release.
    /// New executions (including closed-session resumes) target this build. Attaching to an
    /// already-open execution does not change its routing. This does not promote builds.
    pub fn with_worker_deployment(mut self, deployment: WorkerDeployment) -> Self {
        self.deployment = Some(deployment);
        self
    }
    /// Observes worker-local progress after any progress policy. This is not a
    /// durable UI stream. Legacy executions without a policy can emit raw chunks;
    /// new guarded executions require an explicit policy. Callbacks may be concurrent.
    pub fn with_tool_progress(mut self, progress: rusty_bot_workspace::OutputCallback) -> Self {
        Arc::make_mut(&mut self.tools).set_progress(Some(progress));
        self
    }
    /// Configure best-effort previews and local progress independently of middleware.
    pub fn with_tool_progress_policy(mut self, policy: ToolProgressPolicy) -> Self {
        Arc::make_mut(&mut self.tools).set_progress_policy(policy);
        self
    }
    /// Requires an explicit application decision before each tool call. New
    /// sessions pin the revision, and resume requires the same revision.
    pub fn with_tool_authorizer(
        mut self,
        authorizer: Arc<dyn ToolAuthorizer>,
    ) -> EngineResult<Self> {
        Arc::make_mut(&mut self.tools).set_authorizer(AuthorizerBinding::new(authorizer)?);
        Ok(self)
    }
    /// Enable the versioned, storage-backed execution protocol for new logical sessions.
    pub fn with_agent_runtime(mut self, config: AgentRuntime) -> EngineResult<Self> {
        let primary = self
            .provider
            .operation_timeout()
            .ok_or("provider must declare an operation timeout")?;
        self.timing.activity_timeout_ms =
            EngineTiming::activity_budget(config.longest_provider_timeout(primary))?;
        self.runtime_config = Some(config);
        self.rebuild_tools()?;
        Ok(self)
    }
    /// Limit staged work for new reference-runtime sessions. Existing sessions
    /// keep their original protocol; resume them with a matching configuration.
    pub fn with_admission_limits(mut self, limits: AdmissionLimits) -> EngineResult<Self> {
        limits.validate()?;
        if self.runtime_config.is_none() {
            return Err("admission limits require AgentRuntime".into());
        }
        self.admission = Some(limits);
        Ok(self)
    }

    pub fn request_reader(&self) -> RequestReader {
        RequestReader::new(self.storage.clone(), self.client.options().namespace.clone(), self.worker_options.task_queue.clone())
    }

    /// Registers an immutable set of tools for newly started workflow executions.
    pub fn with_tools(mut self, tools: Vec<Arc<dyn Tool>>) -> EngineResult<Self> {
        self.components.tools = tools;
        self.rebuild_tools()?;
        Ok(self)
    }
    /// Appends tools, rejecting duplicate names without changing the registry.
    pub fn add_tools(mut self, tools: Vec<Arc<dyn Tool>>) -> EngineResult<Self> {
        self.components.add_tools(tools)?;
        self.rebuild_tools()?;
        Ok(self)
    }
    /// Register an immutable bundle catalog, including instruction-only bundles.
    /// Sessions pin its revision; resumed sessions must use the same catalog.
    /// Provisioning the sandbox image is the app's job; `sandbox_command` is an
    /// opt-in path to the runner installed in that image.
    pub fn with_skill_bundles(
        mut self,
        catalog: Arc<rusty_bot_skills::SkillCatalog>,
        runner: Option<Arc<dyn rusty_bot_skills::SkillRunner>>,
        sandbox_command: Option<String>,
    ) -> EngineResult<Self> {
        self.components
            .set_skill_bundles(catalog, runner, sandbox_command)?;
        self.rebuild_tools()?;
        Ok(self)
    }

    fn rebuild_tools(&mut self) -> EngineResult<()> {
        let mut tools = self.components.executable_tools();
        if let Some(config) = &self.runtime_config {
            discovery::register(config, &mut tools)?;
        }
        self.tools = Arc::new(self.tools.replacing_tools(tools)?);
        Ok(())
    }
    pub fn with_workspace(mut self, binding: WorkspaceBinding) -> EngineResult<Self> {
        self.components.set_workspace(binding)?;
        Ok(self)
    }
    /// Automatically loads one application-selected instruction document on session start.
    /// The saved initial history is used on resume without reading the source again.
    pub fn with_project_context(mut self, context: ProjectContext) -> Self {
        self.project_context = Some(context);
        self
    }
    /// Registers a custom instruction provider independently of the workspace.
    /// Only one project context is used; this replaces an earlier registration.
    pub fn with_project_context_provider(self, provider: Arc<dyn ProjectContextProvider>) -> Self {
        self.with_project_context(ProjectContext::from_provider(provider))
    }
    pub fn with_extension(mut self, extension: &dyn Extension) -> EngineResult<Self> {
        self.components.add_extension(extension)?;
        self.rebuild_tools()?;
        Ok(self)
    }
    /// Sets optional per-execution limits; zero disables the corresponding app limit.
    pub fn with_tool_policy(mut self, policy: ToolPolicy) -> EngineResult<Self> {
        // Protobuf Duration's positive representable range, in milliseconds.
        if policy.timeout_ms > 315_576_000_000_000 {
            return Err("invalid tool policy".into());
        }
        self.tool_policy = policy;
        Ok(self)
    }
    /// Sets between-turn rollover thresholds for newly started executions.
    /// Existing runs retain their recorded policy across worker changes/rollovers.
    pub fn with_rollover_policy(mut self, policy: RolloverPolicy) -> EngineResult<Self> {
        if policy.max_turns == 0 || policy.max_history_events == 0 {
            return Err("rollover thresholds must be positive".into());
        }
        self.rollover = policy;
        Ok(self)
    }
    /// Selects context management for newly created sessions. Off preserves the
    /// existing full-history behavior. Resume requires the original policy.
    pub fn with_context_policy(mut self, policy: ContextPolicy) -> EngineResult<Self> {
        self.context = ContextManager::new(policy, self.provider.as_ref())?;
        Ok(self)
    }
    /// One-line opt-in to Adaptive with the configured text provider as compactor.
    /// No model discovery/network access is performed here. For a separate summary
    /// model use `ContextPolicy::adaptive_for_model` with your own compactor.
    pub fn with_adaptive_context(
        self,
        model: Option<&rusty_bot_providers::DiscoveredModel>,
        fallback_input_limit: u64,
    ) -> EngineResult<Self> {
        if let Some(m) = model {
            validate_provider_model(self.provider.as_ref(), &m.id)?;
        }
        if !matches!(
            self.provider.output_format(),
            rusty_bot_providers::OutputFormat::Text
        ) {
            return Err(
                "adaptive preset needs a text-output compactor; use adaptive_for_model".into(),
            );
        }
        let compactor = Arc::new(ModelCompactor::new(self.provider.clone()));
        self.with_context_policy(ContextPolicy::adaptive_for_model(
            model,
            fallback_input_limit,
            compactor,
        )?)
    }

    /// Enables bounded text-and-image turns for newly created sessions.
    /// Use the same mode on workers and clients when resuming those sessions.
    pub fn with_multimodal_input(mut self) -> Self {
        self.multimodal_input = true;
        self
    }
    /// Export the configuration for a submission process. Requires an AgentRuntime
    /// with a primary provider binding. Project-context loaders and workspace
    /// resolvers are not exported; supply initial history explicitly on split clients.
    pub fn agent_definition(&self) -> EngineResult<AgentDefinition> {
        AgentDefinition::new(self.session_configuration())
    }

    /// The submission/inspection role, without access to provider and tool implementations.
    pub fn session_client(&self) -> EngineResult<SessionClient> {
        SessionClient::from_temporal_client(self.client.clone(), self.agent_definition()?, self.storage.clone())
    }

    /// The execution role, independently usable from the application session API.
    pub fn worker_host(&self) -> WorkerHost {
        WorkerHost {
            runtime: self.runtime.clone(),
            client: self.client.clone(),
            options: self.worker_options.clone(),
            deployment: self.deployment.clone(),
            services: WorkerServices {
                provider: self.provider.clone(),
                storage: self.storage.clone(),
                registry: self.tools.clone(),
                resolver: self.components.workspace.as_ref().map(|b| b.resolver.clone()),
                context: self.context.clone(),
                skill_catalog: self.components.skill_revision(),
                multimodal_input: self.multimodal_input,
                agent_runtime: self.runtime_config.clone(),
                runtime_pin: self.session_configuration().runtime_pin(),
                bounded_admission: self.admission.is_some(),
            },
        }
    }

    /// Stopping the host worker does not close or delete sessions.
    pub async fn run_until(&self, until: impl std::future::Future<Output = ()>) -> EngineResult<()> {
        self.worker_host().run_until(until).await
    }

    fn session_configuration(&self) -> SessionConfiguration {
        let recorded_tool_results = true;
        #[cfg(test)]
        let recorded_tool_results = recorded_tool_results && !self.legacy_activity_payloads;
        let legacy = self.runtime_config.is_none();
        let provider = ProviderProfile::from_provider(self.provider.as_ref(), self.runtime_config.as_ref().and_then(|r| r.primary_binding.clone()));
        SessionConfiguration {
            namespace: self.client.options().namespace.clone(),
            task_queue: self.worker_options.task_queue.clone(),
            idle_timeout_ms: self.timing.idle_timeout_ms,
            activity_timeout_ms: self.timing.activity_timeout_ms,
            rollover: self.rollover.clone(),
            tool_policy: self.tool_policy.clone(),
            workspace: self.components.workspace.as_ref().map(|b| b.reference.clone()),
            context: self.context.settings().cloned(),
            tool_authorization: self.tools.authorizer_revision().cloned(),
            skill_catalog: self.components.skill_revision(),
            multimodal_input: self.multimodal_input,
            admission: self.admission,
            deployment: self.deployment.clone(),
            runtime_base: self.runtime_config.as_ref().map(|r| r.revision(&self.tools, &provider.output)),
            provider,
            recorded_tool_results,
            interactions: !self.tools.interacting().is_empty(),
            legacy_tools: if legacy { self.tools.specs() } else { Default::default() },
            legacy_versions: if legacy { self.tools.versions() } else { Default::default() },
            legacy_requirements: if legacy { self.tools.requirements() } else { Default::default() },
        }
    }

    fn combined_client(&self) -> SessionClient {
        SessionClient::new(self.client.clone(), self.session_configuration(), self.storage.clone())
    }
    /// Creates a logical session or resumes an existing one with identical configuration.
    /// Concurrent callers sharing the same adapter data attach to the same open execution.
    /// Session identity requires one shared storage backend/keyspace and Temporal namespace.
    /// After idle/explicit completion,
    /// a fresh run restores the transcript from the adapter; no fixed execution timeout.
    pub async fn start_session(&self, id: String, model: String) -> EngineResult<Session> {
        self.start_session_with_history(id, model, ChatHistory::default())
            .await
    }
    /// Stores immutable provider-neutral initial context. Declared provider models must
    /// match the session model. Callers must isolate differing providers and accounts by queue.
    /// To copy an exported session transcript, explicitly call
    /// [`ChatHistory::for_session_import`] first to rebase reserved turn entry IDs.
    /// Supplied IDs are otherwise left unchanged. Registered project context is inserted
    /// before conversation messages as a system entry with the ID `project-context`.
    pub async fn start_session_with_history(
        &self,
        id: String,
        model: String,
        mut initial_history: ChatHistory,
    ) -> EngineResult<Session> {
        validate_provider_model(self.provider.as_ref(), &model)?;
        let workspace = self
            .validate_workspace(self.components.workspace.as_ref().map(|b| &b.reference))
            .await?;
        if let Some(context) = &self.project_context {
            context
                .add_to_history(&id, &mut initial_history, workspace.as_deref())
                .await?;
        }
        // The combined role also validates the actual workspace on open. The split
        // submission role cannot resolve it; the worker checks before admission.
        let client = self.combined_client();
        let stored = client.store_new(id, model, initial_history).await?;
        self.open(&client, stored).await
    }
    /// Lists metadata in the injected storage for this namespace and task queue.
    /// Does not contact Temporal, read transcripts, or perform access checks for the app.
    pub async fn list_sessions(
        &self,
        options: SessionListOptions,
    ) -> Result<SessionListPage, SessionListError> {
        self.combined_client().list_sessions(options).await
    }
    /// Creates or reopens a child at a successful parent turn. The child inherits
    /// the original context and policy pins, not the parent's active execution.
    /// Neither workspace data nor past tool effects are copied or rolled back.
    pub async fn branch_session(
        &self,
        parent_id: &str,
        through_turn_id: u64,
        child_id: String,
    ) -> EngineResult<Session> {
        let client = self.combined_client();
        let child = client.branch_record(parent_id, through_turn_id, child_id).await?;
        self.validate_workspace(child.config.workspace.as_ref()).await?;
        client.open_workflow(self.storage.create(child).await?).await
    }
    /// Reopens a known session, checking a declared provider model against its stored label.
    pub async fn resume_session(&self, id: &str) -> EngineResult<Session> {
        self.open(&self.combined_client(), self.storage.read(id).await?).await
    }
    async fn validate_workspace(
        &self,
        workspace: Option<&rusty_bot_workspace::WorkspaceRef>,
    ) -> EngineResult<Option<Arc<dyn rusty_bot_workspace::Workspace>>> {
        let input = WorkspaceValidationInput {
            workspace: workspace.cloned(),
            specs: self.tools.specs(),
            versions: self.tools.versions(),
            requirements: self.tools.requirements(),
        };
        let cancel = CancellationToken::new();
        let result = tokio::time::timeout(
            Duration::from_millis(self.tool_policy.validation_timeout_ms()),
            self.tools.validate_workspace(
                &input,
                cancel.clone(),
                self.components
                    .workspace
                    .as_ref()
                    .map(|b| b.resolver.as_ref()),
            ),
        )
        .await;
        match result {
            Ok(result) => Ok(result?),
            Err(_) => {
                cancel.cancel();
                Err("workspace validation timed out".into())
            }
        }
    }
    async fn open(&self, client: &SessionClient, stored: StoredSession) -> EngineResult<Session> {
        client.config.validate_binding(&stored)?;
        self.validate_workspace(stored.config.workspace.as_ref()).await?;
        client.open_workflow(stored).await
    }
}

/// Starts, resumes and inspects sessions without a worker Runtime, provider
/// credentials, workspace resolver, or tools. The host supplies authenticated
/// Temporal and storage clients and enforces access control for every session ID.
#[derive(Clone)]
pub struct SessionClient {
    client: Client,
    config: Arc<SessionConfiguration>,
    storage: Arc<dyn SessionStorage>,
    required_storage: StorageCapabilities,
}

impl SessionClient {
    pub fn from_temporal_client(client: Client, definition: AgentDefinition, storage: Arc<dyn SessionStorage>) -> EngineResult<Self> {
        if client.options().namespace != definition.namespace() {
            return Err("Temporal namespace differs from the agent definition".into());
        }
        Ok(Self::new(client, definition.into_config(), storage))
    }

    fn new(client: Client, config: SessionConfiguration, storage: Arc<dyn SessionStorage>) -> Self {
        Self { client, config: Arc::new(config), storage, required_storage: StorageCapabilities::default() }
    }

    /// Enforce indexed read paths both for new sessions and when resuming a
    /// record that may use an older layout. Not a guarantee of shared durability.
    pub fn with_required_storage_capabilities(mut self, required: StorageCapabilities) -> Result<Self, MissingStorageCapabilities> {
        self.storage.capabilities().require(required)?;
        self.required_storage = required;
        Ok(self)
    }

    pub fn request_reader(&self) -> RequestReader {
        RequestReader::new(self.storage.clone(), self.config.namespace.clone(), self.config.task_queue.clone())
    }

    pub async fn list_sessions(&self, options: SessionListOptions) -> Result<SessionListPage, SessionListError> {
        let request = SessionListRequest::new(self.config.namespace.clone(), self.config.task_queue.clone(), options)?;
        self.storage.list(request).await
    }

    pub async fn start_session(&self, id: String, model: String) -> EngineResult<Session> {
        self.start_session_with_history(id, model, ChatHistory::default()).await
    }

    /// Supply any project instructions in `initial_history`. The client does not
    /// load host files or resolve workspaces. Worker validation happens before work.
    pub async fn start_session_with_history(&self, id: String, model: String, initial_history: ChatHistory) -> EngineResult<Session> {
        let stored = self.store_new(id, model, initial_history).await?;
        self.open_workflow(stored).await
    }

    async fn store_new(&self, id: String, model: String, initial_history: ChatHistory) -> EngineResult<StoredSession> {
        let c = &self.config;
        c.validate_interactions()?;
        c.provider.validate_model(&model)?;
        let config = SessionConfig {
            id, model, initial_history,
            namespace: c.namespace.clone(),
            task_queue: c.task_queue.clone(),
            idle_timeout_ms: c.idle_timeout_ms,
            workspace: c.workspace.clone(),
        };
        let mut stored = StoredSession::new(config, new_workflow_id());
        stored.runtime_revision = c.runtime_pin();
        stored.context = c.context.clone();
        stored.tool_authorization = c.tool_authorization.clone();
        stored.skill_catalog = c.skill_catalog.clone();
        stored.multimodal_input = c.multimodal_input;
        if let Some(limits) = c.admission { stored.configure_admission(limits)?; }
        stored.validate_config()?;
        Ok(self.storage.create(stored).await?)
    }

    pub async fn resume_session(&self, id: &str) -> EngineResult<Session> {
        self.open_workflow(self.storage.read(id).await?).await
    }

    pub async fn branch_session(&self, parent_id: &str, through_turn_id: u64, child_id: String) -> EngineResult<Session> {
        let child = self.branch_record(parent_id, through_turn_id, child_id).await?;
        self.open_workflow(self.storage.create(child).await?).await
    }

    async fn branch_record(&self, parent_id: &str, through_turn_id: u64, child_id: String) -> EngineResult<StoredSession> {
        let parent = self.storage.read(parent_id).await?;
        self.config.validate_binding(&parent)?;
        Ok(parent.into_branch(child_id, new_workflow_id(), through_turn_id)?)
    }

    async fn open_workflow(&self, stored: StoredSession) -> EngineResult<Session> {
        let c = &self.config;
        c.validate_binding(&stored)?;
        if self.required_storage != StorageCapabilities::default() {
            self.storage.capabilities_for(&stored.config.id).await?.require(self.required_storage)?;
        }
        let bounded_admission = stored.admission_limits().is_some();
        let recorded_tool_results = c.recorded_tool_results;
        let handle = self
            .client
            .start_workflow(
                ChatSessionWorkflow::run,
                SessionInput {
                    workspace: stored.config.workspace.clone(),
                    session_id: stored.config.id.clone(),
                    idle_timeout_ms: stored.config.idle_timeout_ms,
                    rollover: c.rollover.clone(),
                    idle_deadline_ms: None,
                    activity_timeout_ms: c.activity_timeout_ms,
                    tools: c.legacy_tools.clone(),
                    runtime_pin: stored.runtime_revision.clone(),
                    bounded_admission,
                    interactions: c.interactions,
                    max_tool_rounds: if recorded_tool_results { 0 } else { 8 },
                    tool_versions: c.legacy_versions.clone(),
                    tool_requirements: c.legacy_requirements.clone(),
                    tool_policy: c.tool_policy.clone(),
                    context: stored.context.clone(),
                    tool_authorization: stored.tool_authorization.clone(),
                    skill_catalog: stored.skill_catalog,
                    multimodal_input: stored.multimodal_input,
                    turn_controls: true,
                    recorded_tool_results,
                },
                WorkflowStartOptions::new(
                    c.task_queue.clone(),
                    stored.workflow_id.clone(),
                )
                // The adapter's atomic create fixes one Workflow ID per logical session.
                // Temporal arbitrates concurrent opens across hosts: attach, never replace.
                .id_conflict_policy(WorkflowIdConflictPolicy::UseExisting)
                // A closed run may be resumed, but never alongside an open run.
                .id_reuse_policy(WorkflowIdReusePolicy::AllowDuplicate)
                .maybe_versioning_override(
                    c.deployment.as_ref().map(WorkerDeployment::start_override),
                )
                .build(),
            )
            .await?;
        Ok(Session {
            bounded_admission,
            id: stored.config.id,
            runtime_enabled: stored.runtime_revision.is_some(),
            output_format: c.provider.output.clone(),
            workflow_id: stored.workflow_id,
            multimodal_input: stored.multimodal_input,
            handle,
            client: self.client.clone(),
            namespace: self.client.options().namespace.clone(),
            storage: self.storage.clone(),
        })
    }
}

fn new_workflow_id() -> String {
    format!("rusty-session-{}", uuid::Uuid::new_v4())
}

/// A logical application session. `snapshot` does not require a live Workflow worker.
pub struct Session {
    id: String,
    runtime_enabled: bool,
    bounded_admission: bool,
    output_format: rusty_bot_providers::OutputFormat,
    workflow_id: String,
    multimodal_input: bool,
    handle: WorkflowHandle<Client, super::chat_session_workflow::Run>,
    client: Client,
    namespace: String,
    storage: Arc<dyn SessionStorage>,
}
impl Session {
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn workflow_id(&self) -> &str {
        &self.workflow_id
    }
    /// Run originally attached by this handle. Rollover successors are followed,
    /// but separately resumed executions after closure are never followed.
    pub fn run_id(&self) -> &str {
        self.handle.run_id().expect("started Workflow has a run ID")
    }
    /// Resolves only explicit Continue-As-New links, never the latest run by Workflow ID.
    async fn current_handle(
        &self,
    ) -> EngineResult<WorkflowHandle<Client, super::chat_session_workflow::Run>> {
        use temporalio_common::protos::temporal::api::history::v1::history_event::Attributes;
        let mut handle = WorkflowHandle::<Client, super::chat_session_workflow::Run>::new(
            self.client.clone(),
            WorkflowExecutionInfo::builder()
                .namespace(self.namespace.clone())
                .workflow_id(self.workflow_id.clone())
                .run_id(self.run_id())
                .build(),
        );
        loop {
            if handle
                .describe(WorkflowDescribeOptions::default())
                .await?
                .status()
                != ExecutionStatus::ContinuedAsNew
            {
                return Ok(handle);
            }
            let events = handle
                .fetch_history(
                    WorkflowFetchHistoryOptions::builder()
                        .event_filter_type(HistoryEventFilterType::CloseEvent)
                        .build(),
                )
                .into_events()
                .await?;
            let next = events
                .into_iter()
                .find_map(|event| match event.attributes {
                    Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(attrs)) => {
                        Some(attrs.new_execution_run_id)
                    }
                    _ => None,
                })
                .filter(|id| !id.is_empty())
                .ok_or("missing Continue-As-New successor")?;
            handle = WorkflowHandle::new(
                self.client.clone(),
                WorkflowExecutionInfo::builder()
                    .namespace(self.namespace.clone())
                    .workflow_id(self.workflow_id.clone())
                    .run_id(next)
                    .build(),
            );
        }
    }
    /// Current run within this handle's Continue-As-New chain.
    pub async fn current_run_id(&self) -> EngineResult<String> {
        Ok(self
            .current_handle()
            .await?
            .run_id()
            .expect("pinned run")
            .to_string())
    }
    /// Chain's current execution status, distinct from the adapter's closing flag.
    pub async fn execution_status(&self) -> EngineResult<ExecutionStatus> {
        Ok(self
            .current_handle()
            .await?
            .describe(WorkflowDescribeOptions::default())
            .await?
            .status())
    }
    /// Waits for this execution to finish without requesting closure.
    /// A worker must be available to process timers, Signals and pending Activities.
    /// Failed/cancelled executions return an error, not a successful close snapshot.
    pub async fn wait_closed(&self) -> EngineResult<SessionSnapshot> {
        let result = self
            .handle
            .get_result(WorkflowGetResultOptions::default())
            .await?;
        if let Some(last_turn_id) = result.closed_through {
            let mut snapshot = self
                .storage
                .read(&self.id)
                .await?
                .snapshot_through(last_turn_id);
            snapshot.closing = true;
            Ok(snapshot)
        } else {
            Ok(result.snapshot)
        }
    }
    /// Convenience call. Use send_request with a stable ID to retry safely across reconnects.
    pub async fn send_message(&self, text: String) -> EngineResult<TurnResult> {
        self.send_request(uuid::Uuid::new_v4().to_string(), text)
            .await
    }
    pub async fn send_request(&self, request_id: String, text: String) -> EngineResult<TurnResult> {
        self.send_request_with_options(request_id, text, TurnOptions::default())
            .await
    }
    /// Send once (or reattach by request ID), then decode the authoritative stored
    /// assistant entry. Requires `AgentRuntime` and a provider configured for JSON.
    /// An incompatible Rust type is a local decode error, not a new model request.
    pub async fn send_typed_request<T: serde::de::DeserializeOwned>(
        &self,
        request_id: String,
        text: String,
    ) -> EngineResult<super::TypedTurnResult<T>> {
        use super::TypedTurnResult as Typed;
        use rusty_bot_providers::{OutputFormat, StructuredResponse, parse_structured};
        if !self.runtime_enabled || matches!(self.output_format, OutputFormat::Text) {
            return Err("typed turns require AgentRuntime and a JSON output format".into());
        }
        Ok(match self.send_request(request_id.clone(), text).await? {
            TurnResult::Completed(_) => {
                let entry = self
                    .storage
                    .read_request(&self.id, &request_id)
                    .await?
                    .turn
                    .and_then(|turn| turn.response)
                    .ok_or("missing committed assistant response")?;
                let value = parse_structured(&self.output_format, &entry)?;
                Typed::Completed(Box::new(StructuredResponse { value, entry }))
            }
            TurnResult::Rejected(e) => Typed::Rejected(e),
            TurnResult::AdmissionRejected(e) => Typed::AdmissionRejected(e),
            TurnResult::ModelFailed(e) => Typed::ModelFailed(e),
            TurnResult::Stopped(s) => Typed::Stopped(s),
            TurnResult::RollingOver => return Err("unexpected unresolved rollover".into()),
        })
    }

    /// Sends a turn with an optional durable execution timeout after admission.
    /// An existing request's original outcome and deadline are not replaced by a retry.
    pub async fn send_request_with_options(
        &self,
        request_id: String,
        text: String,
        options: TurnOptions,
    ) -> EngineResult<TurnResult> {
        self.send_turn(
            TurnRequest::Text(TurnInput { request_id, text }),
            options.timeout_ms()?,
        )
        .await
    }

    /// Sends ordered text and images with a generated request ID. Use
    /// [`Self::send_content_request`] when the caller needs to retry safely.
    pub async fn send_content(&self, content: UserContent) -> EngineResult<TurnResult> {
        self.send_content_request(uuid::Uuid::new_v4().to_string(), content)
            .await
    }

    /// Sends bounded structured input on a multimodal session. A repeated ID
    /// must carry the same ordered blocks, not just the same visible text.
    pub async fn send_content_request(
        &self,
        request_id: String,
        content: UserContent,
    ) -> EngineResult<TurnResult> {
        self.send_content_request_with_options(request_id, content, TurnOptions::default())
            .await
    }

    /// Like [`Self::send_content_request`], with an optional durable timeout.
    pub async fn send_content_request_with_options(
        &self,
        request_id: String,
        content: UserContent,
        options: TurnOptions,
    ) -> EngineResult<TurnResult> {
        let timeout_ms = options.timeout_ms()?;
        if !self.multimodal_input {
            return Ok(TurnResult::Rejected(
                "multimodal input is not enabled".into(),
            ));
        }
        if !rusty_bot_session::valid_content_request_id(&request_id) {
            return Ok(TurnResult::Rejected("invalid content request ID".into()));
        }
        self.send_turn(
            TurnRequest::Content {
                request_id,
                content,
            },
            timeout_ms,
        )
        .await
    }

    async fn send_turn(
        &self,
        request: TurnRequest,
        timeout_ms: Option<u64>,
    ) -> EngineResult<TurnResult> {
        if self.runtime_enabled {
            use rusty_bot_session::{DurableChange, StagedInput};
            let id = request.id().to_owned();
            if !rusty_bot_session::valid_content_request_id(&id) {
                return Ok(TurnResult::Rejected("invalid request ID".into()));
            }
            let input = match request {
                TurnRequest::Text(r) if r.text.trim().is_empty() => {
                    return Ok(TurnResult::Rejected("message must not be blank".into()));
                }
                TurnRequest::Text(r) => StagedInput::Text(r.text),
                TurnRequest::Content { content, .. } => StagedInput::Content(content),
            };
            // A guarded duplicate can be read even after the Workflow closes.
            if self.bounded_admission {
                let prior = self.read_request(&id).await?;
                if let Some(turn) = prior.turn.as_ref() {
                    if !match &input {
                        StagedInput::Text(text) => turn.matches_text(text),
                        StagedInput::Content(content) => turn.matches_content(content),
                    } {
                        return Ok(TurnResult::Rejected("request ID reused with different input".into()));
                    }
                    if let Some(result) = persistence::settled_turn(turn) {
                        return Ok(result);
                    }
                }
                if let Some(rusty_bot_session::QueuedRequest::NeverStarted(reason)) = prior.queued {
                    return Ok(TurnResult::AdmissionRejected(reason.into()));
                }
            }
            // A stale, closed handle must not reserve a request ID for a later chain.
            let handle = self.current_handle().await?;
            if handle.describe(WorkflowDescribeOptions::default()).await?.status() != ExecutionStatus::Running {
                return if self.bounded_admission {
                    Ok(TurnResult::AdmissionRejected(AdmissionError::ExecutionNotReady))
                } else {
                    Err("this session execution is not running".into())
                };
            }
            let (owner, op) = if self.bounded_admission {
                (handle.run_id().expect("pinned run").to_owned(), DurableChange::StageBounded {
                    request: id.clone(), input, now_ms: request_status::now_ms(), timeout_ms: timeout_ms.unwrap_or(0),
                })
            } else {
                (self.workflow_id.clone(), DurableChange::Stage { request: id.clone(), input })
            };
            let staged = self.storage.change_summary(&self.id, SessionChange::Runtime { run_id: owner, op }).await;
            match staged {
                Ok(_) => {}
                Err(rusty_bot_session::StorageError::Admission(error)) => {
                    return Ok(TurnResult::AdmissionRejected(error));
                }
                Err(rusty_bot_session::StorageError::Conflict(_)) => {
                    return Ok(TurnResult::Rejected(
                        "request ID or staged input conflicts with this session".into(),
                    ));
                }
                Err(e) => return Err(e.into()),
            }
            loop {
                let handle = self.current_handle().await?;
                match handle
                    .execute_update(
                        ChatSessionWorkflow::submit_staged,
                        runtime::Submission {
                            request: id.clone(),
                            timeout_ms,
                        },
                        WorkflowExecuteUpdateOptions::default(),
                    )
                    .await
                {
                    Ok(runtime::Reply::Settled) => {
                        let turn = self
                            .storage
                            .read_request(&self.id, &id)
                            .await?
                            .turn
                            .ok_or("missing settled request")?;
                        return persistence::settled_turn(&turn)
                            .ok_or_else(|| "request did not settle".into());
                    }
                    Ok(runtime::Reply::Rejected(e)) => return Ok(TurnResult::Rejected(e)),
                    Ok(runtime::Reply::AdmissionRejected(e)) => return Ok(TurnResult::AdmissionRejected(e)),
                    Ok(runtime::Reply::Failed(e)) => return Ok(TurnResult::ModelFailed(e)),
                    Ok(runtime::Reply::Retry) => {
                        tokio::time::sleep(Duration::from_millis(20)).await
                    }
                    Err(e) => {
                        if self.current_handle().await?.run_id() == handle.run_id() {
                            return Err(e.into());
                        }
                    }
                }
            }
        }
        if matches!(&request,TurnRequest::Content{content,..} if !content.fits_direct()) {
            return Ok(TurnResult::Rejected(
                "large input requires AgentRuntime".into(),
            ));
        }
        loop {
            let handle = self.current_handle().await?;
            let options = WorkflowExecuteUpdateOptions::default();
            let result = match &request {
                TurnRequest::Text(request) => match timeout_ms {
                    Some(timeout_ms) => {
                        handle
                            .execute_update(
                                ChatSessionWorkflow::send_timed_request,
                                TimedTurnInput {
                                    request: request.clone(),
                                    timeout_ms,
                                },
                                options,
                            )
                            .await
                    }
                    None => {
                        handle
                            .execute_update(
                                ChatSessionWorkflow::send_request,
                                request.clone(),
                                options,
                            )
                            .await
                    }
                },
                TurnRequest::Content {
                    request_id,
                    content,
                } => {
                    handle
                        .execute_update(
                            ChatSessionWorkflow::send_content_request,
                            ContentTurnInput {
                                request_id: request_id.clone(),
                                content: content.clone(),
                                timeout_ms,
                            },
                            options,
                        )
                        .await
                }
            };
            match result {
                Ok(TurnResult::RollingOver) => tokio::time::sleep(Duration::from_millis(20)).await,
                Ok(result) => return Ok(result),
                Err(error) => {
                    // Retry only a proven rollover race, with the same application request ID.
                    if self.current_handle().await?.run_id() == handle.run_id() {
                        return Err(error.into());
                    }
                }
            }
        }
    }
    /// Requests a stop of the active turn with this ID, without closing the session.
    /// The original request returns `TurnResult::Stopped` once its outcome settles.
    pub async fn cancel_turn(
        &self,
        request_id: impl Into<String>,
    ) -> EngineResult<CancelTurnResult> {
        let request_id = request_id.into();
        if request_id.trim().is_empty() {
            return Err("request ID must not be blank".into());
        }
        let handle = self.current_handle().await?;
        if handle
            .describe(WorkflowDescribeOptions::default())
            .await?
            .status()
            != ExecutionStatus::Running
        {
            return Ok(CancelTurnResult::NotActive);
        }
        match handle
            .execute_update(
                ChatSessionWorkflow::cancel_turn,
                request_id,
                WorkflowExecuteUpdateOptions::default(),
            )
            .await
        {
            Ok(result) => Ok(result),
            Err(error) => {
                if handle
                    .describe(WorkflowDescribeOptions::default())
                    .await?
                    .status()
                    != ExecutionStatus::Running
                {
                    return Ok(CancelTurnResult::NotActive);
                }
                Err(error.into())
            }
        }
    }
    pub async fn snapshot(&self) -> EngineResult<SessionSnapshot> {
        Ok(self.storage.read(&self.id).await?.snapshot())
    }
    async fn read_request(&self, request_id: &str) -> Result<rusty_bot_session::RequestTurn, rusty_bot_session::StorageError> {
        let view = request_status::read(self.storage.as_ref(), &self.id, request_id).await?;
        if view.workflow_id != self.workflow_id || view.namespace != self.namespace {
            return Err(rusty_bot_session::StorageError::NotFound);
        }
        Ok(view)
    }

    /// Inspect the last committed evidence without starting or resuming a Workflow.
    pub async fn request_status(&self, request_id: &str) -> EngineResult<RequestStatus> {
        Ok(request_status::status(self.read_request(request_id).await?))
    }

    /// Read redacted queue, provider and settlement evidence. This never sends an
    /// Update. Storage is authoritative; use [`Self::pending_settlements`] to look
    /// for a blocked operation even when storage is unavailable.
    pub async fn request_health(&self, request_id: &str) -> EngineResult<RequestHealth> {
        let view = self.read_request(request_id).await?;
        let mut health = request_status::health(&view, request_status::now_ms());
        // A final write may already be committed, with its acknowledgment still pending.
        if let Some(turn) = view.turn {
            health.pending_settlements = self.observe_settlement(Some(turn.id)).await.ok();
        }
        Ok(health)
    }

    /// Read best-effort settlement diagnostics for this execution chain from
    /// Temporal alone. No pending observation is not evidence of a settled request.
    pub async fn pending_settlements(&self) -> EngineResult<Vec<PendingSettlement>> {
        self.observe_settlement(None).await
    }

    async fn observe_settlement(&self, turn: Option<u64>) -> EngineResult<Vec<PendingSettlement>> {
        let description = self.current_handle().await?
            .describe(WorkflowDescribeOptions::default()).await?;
        Ok(crate::settlement::observe(
            &description.raw().pending_activities,
            &self.client.options().data_converter,
            request_status::now_ms(),
            turn,
        ).await)
    }

    /// Every started tool call without an acknowledged outcome for a settled request.
    /// Read directly from storage; a parallel batch may have several. Inspect external
    /// state before deciding whether to act. An active or unknown request returns None.
    pub async fn uncertain_tools(
        &self,
        request_id: &str,
    ) -> EngineResult<Option<Vec<UncertainTool>>> {
        Ok(match self.request_status(request_id).await? {
            RequestStatus::Settled { uncertain_tools, .. } => Some(uncertain_tools),
            _ => None,
        })
    }
    /// Read one display request or resolution from storage, without a worker.
    /// The host must authorize this read; an interaction ID is not a credential.
    pub async fn interaction(&self, id: &InteractionId) -> EngineResult<Option<InteractionView>> {
        Ok(self.read_interaction(id).await?.map(|record| record.view()))
    }

    async fn read_interaction(&self, id: &InteractionId) -> EngineResult<Option<InteractionRecord>> {
        if !id.matches_workflow(&self.workflow_id) {
            return Ok(None);
        }
        Ok(self.storage.read_interaction(&self.id, id).await?)
    }

    /// Submit a JSON reply separately from chat. Reuse the same response ID
    /// and body after disconnect or an error with unknown acknowledgment.
    /// `Accepted` means that this exact answer is durable, not that a tool ran.
    pub async fn respond_interaction(
        &self, id: &InteractionId, response_id: &str, body: serde_json::Value,
    ) -> EngineResult<InteractionReplyResult> {
        use InteractionReplyResult as Reply;
        let Some(reply) = StagedInteractionReply::new(response_id, body) else { return Ok(Reply::InvalidReply); };
        let Some(record) = self.read_interaction(id).await? else { return Ok(Reply::NotFound); };
        if let Some(result) = record.reply_result(&reply) {
            return Ok(result);
        }
        let InteractionView::Pending { request, .. } = record.view() else { unreachable!("resolved replies were handled") };
        if !crate::tools::reply_validator(request.reply_schema()).is_ok_and(|v| v.is_valid(reply.body())) {
            return Ok(Reply::InvalidReply);
        }
        let handle = self.current_handle().await?;
        let key = reply.key();
        let change = SessionChange::Runtime {
            run_id: handle.run_id().ok_or("interaction reply requires a pinned execution")?.into(),
            op: DurableChange::Interaction { change: Box::new(InteractionChange::Stage { id: id.clone(), reply: reply.clone() }) },
        };
        if let Err(error) = self.storage.change_summary(&self.id, change).await {
            if let Some(result) = self.read_interaction(id).await?.and_then(|r| r.reply_result(&reply)) {
                return Ok(result);
            }
            return match error {
                StorageError::InteractionStage(InteractionStageError::Conflict) => Ok(Reply::Conflict),
                StorageError::InteractionStage(InteractionStageError::Full) => Ok(Reply::StagingFull),
                _ => Err(error.into()),
            };
        }
        let notice = runtime::interaction_workflow::InteractionReplyRef { id: id.clone(), key };
        let result = tokio::time::timeout(Duration::from_secs(30), handle.execute_update(
            ChatSessionWorkflow::respond_interaction_ref, notice,
            WorkflowExecuteUpdateOptions::builder().update_id(format!("interaction-reply:{id}:{key}")).build(),
        )).await;
        // The activity and its caller may lose an acknowledgment independently.
        // Only the exact stored receipt may turn any of these cases into Accepted.
        if let Some(result) = self.read_interaction(id).await?.and_then(|r| r.reply_result(&reply)) {
            return Ok(result);
        }
        match result {
            Ok(Err(error)) => Err(error.into()),
            Ok(Ok(())) | Err(_) => Err("interaction reply is not acknowledged; retry the same response ID and body".into()),
        }
    }

    /// Read the text view and catch-up cursor atomically from the adapter.
    pub async fn snapshot_with_cursor(&self) -> EngineResult<SessionSnapshotWithCursor> {
        Ok(self.read_progress().await?.snapshot_with_cursor())
    }
    /// Read the full canonical transcript and catch-up cursor atomically.
    pub async fn history_with_cursor(&self) -> EngineResult<SessionHistoryWithCursor> {
        Ok(self.read_progress().await?.history_with_cursor())
    }
    /// Read durable progress in commit order, independent of a running worker
    /// and without sending an Update. A cursor follows the logical session
    /// across Continue-As-New and subsequent resumes.
    pub async fn events(
        &self,
        after: Option<&SessionEventCursor>,
        limit: usize,
    ) -> EngineResult<SessionEvents> {
        Ok(self
            .storage
            .poll_events(&self.id, &self.workflow_id, after, limit)
            .await?)
    }
    /// Deliver one retained event page in order. On observer error no cursor is
    /// acknowledged. Handle ResyncRequired by loading snapshot_with_cursor().
    pub async fn observe_page(
        &self,
        after: Option<&SessionEventCursor>,
        limit: usize,
        observer: &dyn SessionObserver,
    ) -> EngineResult<SessionEvents> {
        let events = self.events(after, limit).await?;
        if let SessionEvents::Page(page) = &events {
            for event in &page.events {
                observer.observe(&self.workflow_id, event).await?;
            }
        }
        Ok(events)
    }
    async fn read_progress(&self) -> EngineResult<StoredSession> {
        let stored = self.storage.read(&self.id).await?;
        if stored.workflow_id != self.workflow_id {
            return Err("stored logical session identity changed".into());
        }
        Ok(stored)
    }
    /// Provider-neutral transcript, including initial context and draft/failure details.
    /// Reads the adapter directly; no Workflow worker is required.
    pub async fn history(&self) -> EngineResult<ChatHistory> {
        Ok(self.storage.read(&self.id).await?.history())
    }
    /// Page initial context and settled canonical entries without a running worker.
    /// The first page pins a settled high-water. Use events for live drafts and
    /// start a new scan to include newly settled turns.
    pub async fn history_page(
        &self,
        options: SessionHistoryOptions,
    ) -> Result<SessionHistoryPage, SessionHistoryPageError> {
        self.storage
            .history_page(&self.id, &self.workflow_id, options)
            .await
    }
    /// Completes this execution after active turns settle; safe to repeat after completion.
    /// The logical session remains readable and can be reopened with Engine::resume_session.
    /// An old handle never closes a newer run. This is graceful close, not cancellation.
    pub async fn close(&self) -> EngineResult<SessionSnapshot> {
        loop {
            let handle = self.current_handle().await?;
            match handle
                .describe(WorkflowDescribeOptions::default())
                .await?
                .status()
            {
                ExecutionStatus::ContinuedAsNew => continue,
                ExecutionStatus::Running => {}
                _ => return self.wait_closed().await,
            }
            match handle
                .signal(
                    ChatSessionWorkflow::close,
                    (),
                    WorkflowSignalOptions::default(),
                )
                .await
            {
                Ok(()) => return self.wait_closed().await,
                Err(error) => {
                    if self.current_handle().await?.run_id() != handle.run_id() {
                        continue;
                    }
                    if self.execution_status().await? != ExecutionStatus::Completed {
                        return Err(error.into());
                    }
                    return self.wait_closed().await;
                }
            }
        }
    }
}
