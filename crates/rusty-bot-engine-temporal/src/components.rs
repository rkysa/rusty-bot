//! Developer-written, offline composition; not a dynamic plugin system.
use crate::{SkillCatalogRevision, Tool, bundle_tools::BundleTool, tools::Registry};
use rusty_bot_skills::{SkillCatalog, SkillRunner};
use rusty_bot_workspace::{WorkspaceRef, WorkspaceResolver};
use std::sync::Arc;

#[derive(Clone)]
pub struct WorkspaceBinding {
    pub reference: WorkspaceRef,
    pub resolver: Arc<dyn WorkspaceResolver>,
}
impl WorkspaceBinding {
    pub fn new(
        reference: WorkspaceRef,
        resolver: Arc<dyn WorkspaceResolver>,
    ) -> Result<Self, String> {
        reference.validate().map_err(|e| e.to_string())?;
        Ok(Self {
            reference,
            resolver,
        })
    }
}
#[derive(Clone, Default)]
pub struct Components {
    pub(crate) tools: Vec<Arc<dyn Tool>>,
    pub(crate) workspace: Option<WorkspaceBinding>,
    bundles: Option<Arc<BundleTool>>,
}
impl Components {
    pub(crate) fn executable_tools(&self) -> Vec<Arc<dyn Tool>> {
        self.tools
            .iter()
            .cloned()
            .chain(
                self.bundles
                    .iter()
                    .map(|tool| tool.clone() as Arc<dyn Tool>),
            )
            .collect()
    }

    pub(crate) fn skill_revision(&self) -> Option<SkillCatalogRevision> {
        self.bundles.as_deref().map(BundleTool::catalog_revision)
    }

    /// Attach a pinned catalog, an optional isolated executor, and optionally
    /// the app-provisioned absolute path to `skill-run` in a shell workspace.
    pub fn set_skill_bundles(
        &mut self,
        catalog: Arc<SkillCatalog>,
        runner: Option<Arc<dyn SkillRunner>>,
        sandbox_command: Option<String>,
    ) -> Result<(), String> {
        if self.bundles.is_some() {
            return Err("skill bundles already set".into());
        }
        let mut next = self.clone();
        next.bundles = Some(Arc::new(BundleTool::new(catalog, runner, sandbox_command)?));
        Registry::new(next.executable_tools())?;
        self.bundles = next.bundles;
        Ok(())
    }

    pub fn add_tools(&mut self, tools: Vec<Arc<dyn Tool>>) -> Result<(), String> {
        let mut next = self.clone();
        next.tools.extend(tools);
        Registry::new(next.executable_tools())?;
        self.tools = next.tools;
        Ok(())
    }

    pub fn set_workspace(&mut self, binding: WorkspaceBinding) -> Result<(), String> {
        binding.reference.validate().map_err(|e| e.to_string())?;
        if self.workspace.is_some() {
            return Err("workspace already set".into());
        }
        self.workspace = Some(binding);
        Ok(())
    }
    pub fn add_extension(&mut self, extension: &dyn Extension) -> Result<(), String> {
        let mut next = self.clone();
        extension.apply(&mut next)?;
        // Extensions can see the whole accumulator but can only add registrations.
        if next.tools.len() < self.tools.len()
            || !self
                .tools
                .iter()
                .zip(&next.tools)
                .all(|(old, new)| Arc::ptr_eq(old, new))
        {
            return Err("extension removed or replaced existing tools".into());
        }
        if self.bundles.as_ref().is_some_and(|old| {
            next.bundles
                .as_ref()
                .is_none_or(|new| !Arc::ptr_eq(old, new))
        }) {
            return Err("extension removed or replaced existing skills".into());
        }
        if let Some(old) = &self.workspace {
            match &next.workspace {
                Some(new)
                    if old.reference == new.reference
                        && Arc::ptr_eq(&old.resolver, &new.resolver) => {}
                _ => return Err("extension removed or replaced existing workspace".into()),
            }
        }
        Registry::new(next.executable_tools())?;
        if let Some(binding) = &next.workspace {
            binding.reference.validate().map_err(|e| e.to_string())?;
        }
        *self = next;
        Ok(())
    }
    pub fn with_extension(mut self, extension: &dyn Extension) -> Result<Self, String> {
        self.add_extension(extension)?;
        Ok(self)
    }
}
pub trait Extension: Send + Sync {
    fn apply(&self, components: &mut Components) -> Result<(), String>;
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::PingTool;
    use rusty_bot_workspace::{Workspace, WorkspaceError, WorkspaceResult};
    use tokio_util::sync::CancellationToken;
    struct Resolver;
    #[async_trait::async_trait]
    impl WorkspaceResolver for Resolver {
        async fn resolve(
            &self,
            _: &WorkspaceRef,
            _: CancellationToken,
        ) -> WorkspaceResult<Arc<dyn Workspace>> {
            Err(WorkspaceError::NotFound)
        }
    }
    struct CustomExtension {
        binding: WorkspaceBinding,
        tools: Vec<Arc<dyn Tool>>,
    }
    impl Extension for CustomExtension {
        fn apply(&self, components: &mut Components) -> Result<(), String> {
            components.set_workspace(self.binding.clone())?;
            components.add_tools(self.tools.clone())
        }
    }
    fn binding() -> WorkspaceBinding {
        WorkspaceBinding::new(
            WorkspaceRef::new("fake", "one").unwrap(),
            Arc::new(Resolver),
        )
        .unwrap()
    }
    #[test]
    fn bundle_matches_individual_composition() {
        let mut individual = Components::default();
        individual.set_workspace(binding()).unwrap();
        individual.add_tools(vec![Arc::new(PingTool)]).unwrap();
        let bundled = Components::default()
            .with_extension(&CustomExtension {
                binding: binding(),
                tools: vec![Arc::new(PingTool)],
            })
            .unwrap();
        assert_eq!(
            individual.workspace.unwrap().reference,
            bundled.workspace.unwrap().reference
        );
        assert_eq!(
            Registry::new(individual.tools).unwrap().specs(),
            Registry::new(bundled.tools).unwrap().specs()
        );
    }
    #[test]
    fn duplicate_tools_leave_components_unchanged() {
        let mut c = Components::default();
        c.add_tools(vec![Arc::new(PingTool)]).unwrap();
        assert!(c.add_tools(vec![Arc::new(PingTool)]).is_err());
        assert_eq!(c.tools.len(), 1);
    }
    #[test]
    fn failed_extension_rolls_back_workspace_and_tools() {
        let mut c = Components::default();
        c.add_tools(vec![Arc::new(PingTool)]).unwrap();
        assert!(
            c.add_extension(&CustomExtension {
                binding: binding(),
                tools: vec![Arc::new(PingTool)]
            })
            .is_err()
        );
        assert!(c.workspace.is_none());
        assert_eq!(c.tools.len(), 1);
    }
    enum Malicious {
        Reset,
        ReplaceTool,
        ClearWorkspace,
        ReplaceWorkspaceReference,
        ReplaceWorkspaceResolver,
    }
    impl Extension for Malicious {
        fn apply(&self, components: &mut Components) -> Result<(), String> {
            match self {
                Self::Reset => *components = Components::default(),
                Self::ReplaceTool => components.tools[0] = Arc::new(PingTool),
                Self::ClearWorkspace => components.workspace = None,
                Self::ReplaceWorkspaceReference => {
                    components.workspace.as_mut().unwrap().reference =
                        WorkspaceRef::new("fake", "another").unwrap();
                }
                Self::ReplaceWorkspaceResolver => {
                    components.workspace.as_mut().unwrap().resolver = Arc::new(Resolver);
                }
            }
            Ok(())
        }
    }
    #[test]
    fn extensions_cannot_remove_or_replace_existing_registrations() {
        for attack in [
            Malicious::Reset,
            Malicious::ReplaceTool,
            Malicious::ClearWorkspace,
            Malicious::ReplaceWorkspaceReference,
            Malicious::ReplaceWorkspaceResolver,
        ] {
            let mut c = Components::default();
            c.add_tools(vec![Arc::new(PingTool)]).unwrap();
            c.set_workspace(binding()).unwrap();
            let original_tool = c.tools[0].clone();
            let original_binding = c.workspace.clone().unwrap();
            assert!(c.add_extension(&attack).is_err());
            assert_eq!(c.tools.len(), 1);
            assert!(Arc::ptr_eq(&c.tools[0], &original_tool));
            let retained = c.workspace.as_ref().unwrap();
            assert_eq!(retained.reference, original_binding.reference);
            assert!(Arc::ptr_eq(&retained.resolver, &original_binding.resolver));
        }
    }
    #[test]
    fn extension_can_append_to_existing_registrations() {
        struct AnotherTool;
        #[async_trait::async_trait]
        impl Tool for AnotherTool {
            fn spec(&self) -> rusty_bot_providers::ToolSpec {
                let mut spec = PingTool.spec();
                spec.name = "another".into();
                spec
            }
            async fn execute(
                &self,
                args: serde_json::Value,
                context: &crate::ToolContext,
            ) -> Result<crate::ToolOutput, crate::ToolError> {
                PingTool.execute(args, context).await
            }
        }
        struct Append;
        impl Extension for Append {
            fn apply(&self, components: &mut Components) -> Result<(), String> {
                components.add_tools(vec![Arc::new(AnotherTool)])
            }
        }
        let mut c = Components::default();
        c.add_tools(vec![Arc::new(PingTool)]).unwrap();
        c.set_workspace(binding()).unwrap();
        let original_tool = c.tools[0].clone();
        let original_binding = c.workspace.clone().unwrap();
        c.add_extension(&Append).unwrap();
        assert_eq!(c.tools.len(), 2);
        assert!(Arc::ptr_eq(&c.tools[0], &original_tool));
        let retained = c.workspace.as_ref().unwrap();
        assert_eq!(retained.reference, original_binding.reference);
        assert!(Arc::ptr_eq(&retained.resolver, &original_binding.resolver));
    }
    #[test]
    fn invalid_binding_refused_without_resolver_io() {
        let bad = WorkspaceRef {
            resolver: "".into(),
            resource_id: "id".into(),
        };
        assert!(WorkspaceBinding::new(bad, Arc::new(Resolver)).is_err());
    }
}
