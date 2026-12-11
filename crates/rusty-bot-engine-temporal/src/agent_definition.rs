//! The non-secret configuration an API server needs to start compatible Workflows.
use crate::{
    AdmissionLimits, EngineResult, RolloverPolicy, SkillCatalogRevision, ToolAuthorizationRevision,
    ToolPolicy, WorkerDeployment, WorkspaceRequirement,
};
use rusty_bot_providers::{ModelError, ModelErrorKind, OutputFormat, ToolSpec};
use rusty_bot_session::{ContextSettings, StoredSession};
use rusty_bot_workspace::WorkspaceRef;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// A host-assigned identity for a logical provider account/endpoint. Rotate
/// credentials under the same binding; use a new identity or revision when
/// moving work to a different account, endpoint or provider. Never put keys,
/// URLs or connection strings in this label. The SDK cannot attest to account
/// ownership: use these labels consistently in your deployment configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "(String, u32)", into = "(String, u32)")]
pub struct PrimaryProviderBinding {
    name: String,
    revision: u32,
}

impl PrimaryProviderBinding {
    pub fn new(name: impl Into<String>, revision: u32) -> EngineResult<Self> {
        Ok(Self::try_from((name.into(), revision))?)
    }

    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn revision(&self) -> u32 {
        self.revision
    }
}

impl TryFrom<(String, u32)> for PrimaryProviderBinding {
    type Error = &'static str;

    fn try_from((name, revision): (String, u32)) -> Result<Self, Self::Error> {
        if revision == 0 || !crate::deployment::valid_label(&name, true) {
            return Err("invalid logical primary provider binding");
        }
        Ok(Self { name, revision })
    }
}

impl From<PrimaryProviderBinding> for (String, u32) {
    fn from(binding: PrimaryProviderBinding) -> Self {
        (binding.name, binding.revision)
    }
}

/// Versioned compatibility information exported from a configured worker.
/// Contains no provider clients, credentials, tools, or hook implementations.
/// Distribute it through trusted configuration, not from end-user input.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(try_from = "DefinitionWire")]
pub struct AgentDefinition {
    version: u32,
    config: SessionConfiguration,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DefinitionWire {
    version: u32,
    config: SessionConfiguration,
}

impl TryFrom<DefinitionWire> for AgentDefinition {
    type Error = String;

    fn try_from(wire: DefinitionWire) -> Result<Self, Self::Error> {
        let definition = Self {
            version: wire.version,
            config: wire.config,
        };
        definition.validate().map_err(|error| error.to_string())?;
        Ok(definition)
    }
}

impl AgentDefinition {
    pub(super) fn new(config: SessionConfiguration) -> EngineResult<Self> {
        let definition = Self { version: 1, config };
        definition.validate()?;
        Ok(definition)
    }

    pub fn namespace(&self) -> &str {
        &self.config.namespace
    }
    pub fn task_queue(&self) -> &str {
        &self.config.task_queue
    }
    pub fn primary_binding(&self) -> &PrimaryProviderBinding {
        self.config
            .provider
            .binding
            .as_ref()
            .expect("validated definition has a binding")
    }

    pub(super) fn into_config(self) -> SessionConfiguration {
        self.config
    }

    fn validate(&self) -> EngineResult<()> {
        let c = &self.config;
        c.validate_interactions()?;
        if self.version != 1 {
            return Err("unsupported agent definition version".into());
        }
        if c.provider.binding.is_none()
            || !c.runtime_base.as_deref().is_some_and(valid_base_pin)
            || !c.recorded_tool_results
            || !c.legacy_tools.is_empty()
            || !c.legacy_versions.is_empty()
            || !c.legacy_requirements.is_empty()
        {
            return Err("agent definition requires a bound reference runtime".into());
        }
        if c.namespace.trim().is_empty()
            || c.task_queue.trim().is_empty()
            || c.idle_timeout_ms == 0
            || !(1..=315_576_000_000_000).contains(&c.activity_timeout_ms)
            || c.rollover.max_turns == 0
            || c.rollover.max_history_events == 0
            || c.tool_policy.timeout_ms > 315_576_000_000_000
        {
            return Err("invalid agent definition limits or scope".into());
        }
        if let Some(limits) = c.admission {
            limits.validate()?;
        }
        Ok(())
    }
}

fn valid_base_pin(value: &str) -> bool {
    value
        .strip_prefix("agent-v2-")
        .or_else(|| value.strip_prefix("agent-v3-"))
        .is_some_and(|hash| {
            hash.len() == 64
                && hash
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}

/// Only the identity and model contract cross the process boundary. In
/// particular do not fingerprint or serialize a provider config or API key.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct ProviderProfile {
    pub binding: Option<PrimaryProviderBinding>,
    pub api: Option<String>,
    pub model: Option<String>,
    pub output: OutputFormat,
}

impl ProviderProfile {
    pub(super) fn from_provider(
        provider: &dyn rusty_bot_providers::Provider,
        binding: Option<PrimaryProviderBinding>,
    ) -> Self {
        Self {
            binding,
            api: provider.provider_id().map(str::to_owned),
            model: provider.model_id().map(str::to_owned),
            output: provider.output_format().clone(),
        }
    }

    pub(super) fn pin(&self, base: String) -> String {
        let Some(binding) = &self.binding else {
            return base;
        };
        // Keep the protocol prefix (v2 or v3) for workflow/storage dispatch.
        // Hash a separate, versioned domain without changing legacy fingerprints.
        let protocol = if base.starts_with("agent-v3-") {
            "agent-v3"
        } else {
            "agent-v2"
        };
        let bytes = serde_json::to_vec(&(
            "primary-profile-v1",
            &base,
            binding,
            &self.api,
            &self.model,
            &self.output,
        ))
        .expect("serializable binding");
        format!("{protocol}-{:x}", Sha256::digest(bytes))
    }

    pub(super) fn validate_model(&self, model: &str) -> Result<(), ModelError> {
        if self.model.as_ref().is_some_and(|m| m != model) {
            return Err(ModelError::new(
                ModelErrorKind::InvalidRequest,
                "session model does not match provider configuration",
                false,
            ));
        }
        Ok(())
    }
}

/// Private projection also used by the combined Engine path for legacy sessions.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SessionConfiguration {
    pub namespace: String,
    pub task_queue: String,
    pub idle_timeout_ms: u64,
    pub activity_timeout_ms: u64,
    pub rollover: RolloverPolicy,
    pub tool_policy: ToolPolicy,
    pub workspace: Option<WorkspaceRef>,
    pub context: Option<ContextSettings>,
    pub tool_authorization: Option<ToolAuthorizationRevision>,
    pub skill_catalog: Option<SkillCatalogRevision>,
    pub multimodal_input: bool,
    pub admission: Option<AdmissionLimits>,
    pub deployment: Option<WorkerDeployment>,
    pub runtime_base: Option<String>,
    pub provider: ProviderProfile,
    pub recorded_tool_results: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub interactions: bool,
    pub legacy_tools: Vec<ToolSpec>,
    pub legacy_versions: BTreeMap<String, String>,
    pub legacy_requirements: BTreeMap<String, WorkspaceRequirement>,
}

impl SessionConfiguration {
    pub(super) fn runtime_pin(&self) -> Option<String> {
        self.runtime_base.clone().map(|mut base| {
            if self.interactions {
                let protocol = if base.starts_with("agent-v3-") { "agent-v3" } else { "agent-v2" };
                base = format!("{protocol}-{:x}", Sha256::digest(format!("interactions-v1:{base}")));
            }
            self.provider.pin(base)
        })
    }

    pub(super) fn validate_interactions(&self) -> EngineResult<()> {
        if self.interactions && !(self.admission.is_some() && self.runtime_base.is_some() && self.recorded_tool_results) {
            return Err("interactive tools require AgentRuntime and bounded admission".into());
        }
        Ok(())
    }

    pub(super) fn validate_binding(&self, stored: &StoredSession) -> EngineResult<()> {
        self.validate_interactions()?;
        stored.validate_config()?;
        if stored.runtime_revision != self.runtime_pin() {
            return Err("session runtime revision differs".into());
        }
        if stored.admission_limits() != self.admission {
            return Err("session admission limits do not match this engine".into());
        }
        if stored.multimodal_input != self.multimodal_input {
            return Err("session multimodal input mode does not match this worker".into());
        }
        if stored.context != self.context {
            return Err("session context policy does not match this worker".into());
        }
        if stored.tool_authorization != self.tool_authorization {
            return Err("session tool authorizer revision does not match this worker".into());
        }
        if stored.skill_catalog != self.skill_catalog {
            return Err("session skill catalog revision does not match this worker".into());
        }
        if stored.config.workspace != self.workspace {
            return Err("session workspace does not match this worker".into());
        }
        self.provider.validate_model(&stored.config.model)?;
        if stored.config.namespace != self.namespace || stored.config.task_queue != self.task_queue
        {
            return Err("session namespace/task queue does not match this worker".into());
        }
        Ok(())
    }
}
