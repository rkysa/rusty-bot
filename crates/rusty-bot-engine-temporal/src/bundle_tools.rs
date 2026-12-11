//! Model-facing bundle discovery and workspace delivery; no backend provisioning.
mod instructions;
#[cfg(test)]
mod tests;
mod transfer;

use crate::{ContentBlock, SkillCatalogRevision, Tool, ToolContext, ToolError, ToolOutput};
pub(crate) use instructions::retain_active_reads;
use rusty_bot_providers::ToolSpec;
use rusty_bot_skills::{
    MAX_BINDINGS, MAX_CONTROL_BYTES, MAX_PAGE_ITEMS, MAX_READ_LINES, SkillCatalog, SkillError as E,
    SkillPageRequest, SkillResult, SkillRunner, valid_relative_path,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};

pub const SKILLS_TOOL: &str = "skills";
const MAX_RESPONSE_BYTES: usize = MAX_CONTROL_BYTES + 2048;

pub(crate) struct BundleTool {
    catalog: Arc<SkillCatalog>,
    runner: Option<Arc<dyn SkillRunner>>,
    version: String,
    sandbox_command: Option<String>,
}

impl BundleTool {
    pub(crate) fn new(
        catalog: Arc<SkillCatalog>,
        runner: Option<Arc<dyn SkillRunner>>,
        sandbox_command: Option<String>,
    ) -> Result<Self, String> {
        if sandbox_command
            .as_deref()
            .is_some_and(|path| !path.strip_prefix('/').is_some_and(valid_relative_path))
        {
            return Err("sandbox skill runner command must be an absolute path".into());
        }
        let mut hash = Sha256::new();
        hash.update(b"rusty-bot/skills-tool/v2\0");
        hash.update(catalog.revision());
        let runner_revision = runner
            .as_deref()
            .map(SkillRunner::revision)
            .unwrap_or_default();
        hash.update((runner_revision.len() as u64).to_le_bytes());
        hash.update(runner_revision);
        if let Some(path) = &sandbox_command {
            hash.update(path);
        }
        Ok(Self {
            catalog,
            runner,
            version: format!("skill-bundles-v2-{:x}", hash.finalize()),
            sandbox_command,
        })
    }

    pub(crate) fn catalog_revision(&self) -> SkillCatalogRevision {
        SkillCatalogRevision::try_from(format!("skills-v2-{}", self.catalog.revision()))
            .expect("canonical catalog digest")
    }

    async fn run(&self, action: Action, context: &ToolContext) -> SkillResult<Value> {
        if context.cancellation.is_cancelled() {
            return Err(E::Cancelled);
        }
        let cancel = context.cancellation.clone();
        match action {
            Action::List { offset, limit } => Ok(json!(
                self.catalog
                    .list(SkillPageRequest::new(offset, limit)?, cancel)
                    .await?
            )),
            Action::Browse {
                skill,
                directory,
                offset,
                limit,
            } => Ok(json!(
                self.catalog
                    .browse(
                        &skill,
                        directory.as_deref(),
                        SkillPageRequest::new(offset, limit)?,
                        cancel,
                    )
                    .await?
            )),
            Action::Read {
                skill,
                path,
                offset,
                limit,
            } => Ok(json!(
                self.catalog
                    .read(
                        &skill,
                        path.as_deref().unwrap_or("SKILL.md"),
                        offset,
                        limit.unwrap_or(MAX_READ_LINES),
                        cancel,
                    )
                    .await?
            )),
            Action::CopyToWorkspace {
                skill,
                paths,
                destination,
            } => {
                let bundle = self.catalog.get(&skill)?;
                transfer::copy_files(bundle.as_ref(), &paths, &destination, context).await
            }
            Action::StageBundle {
                skill,
                assets,
                destination,
            } => {
                let command = self.sandbox_command.as_deref().ok_or(E::Unsupported)?;
                let bundle = self.catalog.get(&skill)?;
                transfer::stage_runner_bundle(
                    bundle.as_ref(),
                    &assets,
                    &destination,
                    context,
                    command,
                )
                .await
            }
            Action::Run {
                skill,
                entry,
                input,
                inputs,
                outputs,
            } => {
                let runner = self.runner.as_ref().ok_or(E::Unsupported)?;
                let bundle = self.catalog.get(&skill)?;
                transfer::run(
                    runner.as_ref(),
                    bundle,
                    entry,
                    input,
                    inputs,
                    outputs,
                    context,
                )
                .await
            }
        }
    }
}

fn one() -> usize {
    1
}
fn page_size() -> usize {
    MAX_PAGE_ITEMS
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Action {
    List {
        #[serde(default = "one")]
        offset: usize,
        #[serde(default = "page_size")]
        limit: usize,
    },
    Browse {
        skill: String,
        directory: Option<String>,
        #[serde(default = "one")]
        offset: usize,
        #[serde(default = "page_size")]
        limit: usize,
    },
    Read {
        skill: String,
        path: Option<String>,
        #[serde(default = "one")]
        offset: usize,
        limit: Option<usize>,
    },
    CopyToWorkspace {
        skill: String,
        paths: Vec<String>,
        destination: String,
    },
    StageBundle {
        skill: String,
        destination: String,
        #[serde(default)]
        assets: Vec<String>,
    },
    Run {
        skill: String,
        entry: String,
        #[serde(default)]
        input: Value,
        #[serde(default)]
        inputs: BTreeMap<String, transfer::Input>,
        #[serde(default)]
        outputs: BTreeMap<String, String>,
    },
}

#[async_trait::async_trait]
impl Tool for BundleTool {
    fn spec(&self) -> ToolSpec {
        let mut actions = vec!["list", "browse", "read", "copy_to_workspace"];
        if self.runner.is_some() {
            actions.push("run");
        }
        let sandbox_hint = if self.sandbox_command.is_some() {
            actions.push("stage_bundle");
            " In a compatible shell workspace, stage_bundle takes skill, destination archive file and optional assets; it stages code and any selected assets for skill-run without executing them."
        } else {
            ""
        };
        ToolSpec {
            name: SKILLS_TOOL.into(),
            description: format!(
                "Use pinned skill bundles. list pages through skills; browse needs skill and can filter by directory; read needs skill and returns text from path (default SKILL.md). These actions take 1-based offset/limit (max 20 for list/browse, 500 for read). copy_to_workspace needs skill, paths, and destination directory; copies binary or text bytes preserving paths and returns references, not contents. Actions: {}. run takes skill, entry, optional JSON input, named inputs from workspace paths (or {{path,version}} for an exact object revision), and named outputs to new paths. No copy is needed before run.{sandbox_hint}",
                actions.join(", ")
            ),
            parameters: json!({
                "type":"object", "required":["action"], "additionalProperties":false,
                "properties":{
                    "action":{"type":"string", "enum":actions},
                    "skill":{"type":"string","maxLength":64}, "path":{"type":"string","maxLength":1024},
                    "directory":{"type":"string","maxLength":1024},
                    "offset":{"type":"integer","minimum":1}, "limit":{"type":"integer","minimum":1,"maximum":500},
                    "paths":{"type":"array","minItems":1,"maxItems":MAX_BINDINGS,"items":{"type":"string","maxLength":1024}},
                    "assets":{"type":"array","maxItems":MAX_BINDINGS,"items":{"type":"string","maxLength":1024}},
                    "destination":{"type":"string","maxLength":1024}, "entry":{"type":"string","maxLength":1024}, "input":{},
                    "inputs":{"type":"object","maxProperties":MAX_BINDINGS}, "outputs":{"type":"object","maxProperties":MAX_BINDINGS}
                }
            }),
        }
    }

    fn version(&self) -> &str {
        &self.version
    }

    async fn execute(
        &self,
        arguments: Value,
        context: &ToolContext,
    ) -> Result<ToolOutput, ToolError> {
        let Ok(action) = serde_json::from_value(arguments) else {
            return Ok(ToolOutput::safe_error(&E::Invalid.to_string()));
        };
        let details = match &action {
            Action::Read { skill, path, .. }
                if instructions::is_instruction_path(path.as_deref()) =>
            {
                Some(json!({ (instructions::DETAIL): skill }))
            }
            _ => None,
        };
        match self.run(action, context).await {
            Ok(value) => {
                let text = value.to_string();
                if text.len() > MAX_RESPONSE_BYTES {
                    return Ok(ToolOutput::safe_error(&E::Limit.to_string()));
                }
                Ok(ToolOutput {
                    content: vec![ContentBlock::text(text)],
                    details,
                    is_error: false,
                })
            }
            Err(E::Uncertain) => Err(ToolError::Uncertain),
            Err(error) => Ok(ToolOutput::safe_error(&error.to_string())),
        }
    }
}
