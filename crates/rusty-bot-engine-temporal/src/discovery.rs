//! Discovery is limited to tools explicitly installed by the host. A discovery result
//! changes advertising, never the registry, workspace requirements or authorization.
use super::*;
use rusty_bot_providers::ToolSpec;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
pub(super) const NAME: &str = "discover_tools";
struct Catalog(Vec<ToolSpec>);
pub(super) fn register(r: &AgentRuntime, tools: &mut Vec<Arc<dyn Tool>>) -> EngineResult<()> {
    if r.deferred.is_empty() {
        return Ok(());
    }
    if r.deferred.contains(NAME) {
        return Err("cannot defer tool discovery itself".into());
    }
    let mut specs = tools
        .iter()
        .map(|t| t.spec())
        .filter(|s| r.deferred.contains(&s.name))
        .collect::<Vec<_>>();
    specs.sort_by(|a, b| a.name.cmp(&b.name));
    tools.push(Arc::new(Catalog(specs)));
    Ok(())
}
#[async_trait::async_trait]
impl Tool for Catalog {
    fn spec(&self) -> ToolSpec {
        ToolSpec{name:NAME.into(),description:"Find registered tools by keyword; matching names become available on the next model step. Use offset for more matches.".into(),parameters:json!({"type":"object","properties":{"query":{"type":"string"},"offset":{"type":"integer","minimum":0}},"required":["query"],"additionalProperties":false})}
    }
    async fn execute(&self, args: Value, _: &ToolContext) -> Result<ToolOutput, ToolError> {
        let q = args["query"]
            .as_str()
            .ok_or(ToolError::Failed)?
            .to_lowercase();
        let offset = args["offset"].as_u64().unwrap_or(0) as usize;
        let mut found = self
            .0
            .iter()
            .filter(|s| {
                s.name.to_lowercase().contains(&q) || s.description.to_lowercase().contains(&q)
            })
            .skip(offset);
        let names: Vec<_> = found.by_ref().take(16).map(|s| s.name.clone()).collect();
        let details = json!({"tools":names,"next_offset":found.next().map(|_|offset+names.len())});
        Ok(ToolOutput {
            content: vec![ContentBlock::text(details.to_string())],
            details: Some(details),
            is_error: false,
        })
    }
}
pub(super) fn visible(
    config: &AgentRuntime,
    specs: Vec<ToolSpec>,
    discovered: &BTreeMap<String, u64>,
    active: &rusty_bot_session::StoredTurn,
    plan: usize,
) -> Vec<ToolSpec> {
    // A discovery call cannot retroactively advertise a guessed sibling in its own plan.
    let known: BTreeSet<_> = discovered
        .keys()
        .map(String::as_str)
        .chain(active.discovered_tools_before(plan))
        .collect();
    specs
        .into_iter()
        .filter(|s| !config.deferred.contains(&s.name) || known.contains(s.name.as_str()))
        .collect()
}
