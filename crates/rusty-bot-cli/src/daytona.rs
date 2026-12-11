use crate::{EngineResult, credential, local_setting};
use rusty_bot_daytona::{DaytonaClient, DaytonaConfig, DaytonaResolver};
use rusty_bot_engine_temporal::{Tool, WorkspaceBinding};
use rusty_bot_sandbox_tools::{
    BashTool, EditTool, FindTool, GrepTool, LsTool, ReadTool, WriteTool,
};
use rusty_bot_workspace::WorkspaceRef;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use url::Url;

pub(crate) struct DaytonaWorkspace {
    pub(crate) binding: WorkspaceBinding,
    pub(crate) queue_scope: String,
}

impl DaytonaWorkspace {
    pub(crate) fn load(local: &BTreeMap<String, String>, id: &str) -> EngineResult<Self> {
        let reference = WorkspaceRef::new("daytona", id)?;
        let parse_url = |name, value: String| {
            value
                .parse::<Url>()
                .map_err(|_| format!("invalid {name} (value redacted)"))
        };
        let control_plane = parse_url(
            "DAYTONA_API_URL",
            local_setting(local, "DAYTONA_API_URL")?
                .unwrap_or_else(|| "https://api.daytona.com".into()),
        )?;
        let origin = parse_url(
            "DAYTONA_TOOLBOX_ORIGIN",
            credential(local, "DAYTONA_TOOLBOX_ORIGIN")?,
        )?;
        let root = credential(local, "DAYTONA_WORKSPACE_ROOT")?;
        let ledger_root = credential(local, "DAYTONA_LEDGER_ROOT")?;
        let queue_scope = scope([
            id,
            control_plane.as_str(),
            origin.as_str(),
            &root,
            &ledger_root,
        ]);
        let client = DaytonaClient::new(DaytonaConfig {
            api_key: credential(local, "DAYTONA_API_KEY")?,
            control_plane,
            trusted_toolbox_origins: vec![origin],
            root: root.into(),
            ledger_root: ledger_root.into(),
            timeout: Duration::from_secs(25),
        })?;
        let resolver = DaytonaResolver::new(client, reference.clone())?;
        let binding = WorkspaceBinding::new(reference, Arc::new(resolver))?;
        Ok(Self {
            binding,
            queue_scope,
        })
    }
}

pub(crate) fn sandbox_tools() -> Vec<Arc<dyn Tool>> {
    vec![
        Arc::new(ReadTool),
        Arc::new(WriteTool),
        Arc::new(EditTool),
        Arc::new(LsTool),
        Arc::new(FindTool),
        Arc::new(GrepTool),
        Arc::new(BashTool),
    ]
}

fn scope<const N: usize>(values: [&str; N]) -> String {
    let mut hash = Sha256::new();
    for value in values {
        hash.update((value.len() as u64).to_be_bytes());
        hash.update(value);
    }
    format!("{:x}", hash.finalize())
}

pub(crate) fn workspace_queue(model_queue: &str, workspace_scope: &str) -> String {
    format!(
        "rusty-bot-chat-daytona-v1-{}",
        scope([model_queue, workspace_scope])
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusty_bot_engine_temporal::WorkspaceRequirement;

    #[test]
    fn registers_seven_sandbox_tools() {
        let tools: Vec<_> = sandbox_tools()
            .iter()
            .map(|tool| {
                assert_eq!(tool.workspace_requirement(), WorkspaceRequirement::Sandbox);
                tool.spec().name
            })
            .collect();
        assert_eq!(
            tools,
            ["read", "write", "edit", "ls", "find", "grep", "bash"]
        );
    }

    #[test]
    fn workspace_queue_is_stable_bounded_and_scope_specific() {
        let base = workspace_queue("provider-model", &scope(["sandbox-a", "/one"]));
        assert_eq!(
            base,
            workspace_queue("provider-model", &scope(["sandbox-a", "/one"]))
        );
        for other in [
            workspace_queue("provider-model", &scope(["sandbox-b", "/one"])),
            workspace_queue("provider-model", &scope(["sandbox-a", "/two"])),
            workspace_queue("other-model", &scope(["sandbox-a", "/one"])),
        ] {
            assert_ne!(base, other);
        }
        assert!(base.len() < 100);
        assert!(!base.contains("sandbox-a"));
    }
}
