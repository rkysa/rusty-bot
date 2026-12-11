//! Worker-owned services. Session creation and request RPCs live in SessionClient.
use crate::{
    AgentRuntime, ChatSessionWorkflow, ContextManager, EngineResult, LlmActivities,
    SessionActivities, SessionStorage, SkillCatalogRevision, ToolActivities, WorkerDeployment,
    runtime::RuntimeActivities, tools::Registry,
};
use rusty_bot_providers::Provider;
use rusty_bot_workspace::WorkspaceResolver;
use std::{future::Future, sync::Arc};
use temporalio_client::Client;
use temporalio_sdk::{Runtime, Worker, WorkerOptions};

/// Polls and executes work using the host's provider, tools and credentials.
/// Build it from an [`Engine`](crate::Engine)'s configuration. Stopping a
/// worker does not close a logical session.
pub struct WorkerHost {
    pub(super) runtime: Arc<Runtime>,
    pub(super) client: Client,
    pub(super) options: WorkerOptions,
    pub(super) deployment: Option<WorkerDeployment>,
    pub(super) services: WorkerServices,
}

pub(super) struct WorkerServices {
    pub provider: Arc<dyn Provider>,
    pub storage: Arc<dyn SessionStorage>,
    pub registry: Arc<Registry>,
    pub resolver: Option<Arc<dyn WorkspaceResolver>>,
    pub context: ContextManager,
    pub skill_catalog: Option<SkillCatalogRevision>,
    pub multimodal_input: bool,
    pub agent_runtime: Option<AgentRuntime>,
    pub runtime_pin: Option<String>,
    pub bounded_admission: bool,
}

impl WorkerHost {
    pub async fn run_until(&self, until: impl Future<Output = ()>) -> EngineResult<()> {
        let mut options = self.options.clone();
        if let Some(deployment) = &self.deployment {
            options.deployment_options = deployment.worker_options();
        }
        let services = &self.services;
        if !services.registry.interacting().is_empty() && (!services.bounded_admission || services.agent_runtime.is_none()) {
            return Err("interactive tools require AgentRuntime and bounded admission".into());
        }
        let model = || {
            LlmActivities::with_storage(services.provider.clone(), services.storage.clone())
                .with_context(services.context.clone())
                .with_multimodal_input(services.multimodal_input)
        };
        let tools = || ToolActivities {
            registry: services.registry.clone(),
            storage: services.storage.clone(),
            resolver: services.resolver.clone(),
        };
        options
            .register_activities(model())
            .register_activities(
                SessionActivities::new(services.storage.clone())
                    .with_skill_catalog(services.skill_catalog.clone())
                    .with_multimodal_input(services.multimodal_input),
            )
            .register_activities(tools())
            .register_activities(RuntimeActivities {
                model: model(),
                tools: tools(),
                config: services.agent_runtime.clone(),
                runtime_pin: services.runtime_pin.clone(),
            })
            .register_workflow::<ChatSessionWorkflow>()?;
        Worker::new(&self.runtime, self.client.clone(), options)?
            .run_until(until)
            .await?;
        Ok(())
    }
}
