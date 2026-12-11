//! Live acceptance for skill bundles made entirely from Rust string literals.
use super::{
    scenarios::{answer, close, engine, id, receipts, scripted_response, worker, workspace},
    setting,
};
use async_trait::async_trait;
use bytes::Bytes;
use rusty_bot_engine_temporal::{
    rusty_bot_skills::{MemorySkillSource, SkillCatalog, SkillRunner},
    AgentRuntime, ChatHistory, ContentBlock, ConversationMessage, EngineResult, HistoryEntry,
    MessageStreamEvent, ToolInvocation,
};
use rusty_bot_object_eval::{SkillRunPolicy, WasmSkillRunner};
use rusty_bot_object_tools::{EvalPolicy, EvalTool, JsEvaluator};
use rusty_bot_providers::{DiscoveryRequest, GenerationRequest, ModelError, ModelPage, Provider};
use rusty_bot_s3::S3Objects;
use rusty_bot_session::{MemorySessionStorage, SessionStorage};
use rusty_bot_workspace::{ObjectList, ObjectStorage};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

const MODE: &str = "skills-inline";
const INPUT: &str = "in/seed.bin";
const DIRECT: &str = "out/standalone.bin";
const EVAL: &str = "out/eval.bin";
const SEED: &[u8] = b"cedar\nlime\0\xff\n";
const EXPECTED: &[u8] = b"CEDAR\nLIME\0\xff\n";
const DONE: &str = "INLINE-SKILLS-COMPLETE";
const TOOLS: [&str; 5] = ["skills", "skills", "skills", "skills", "eval"];

const STYLE: &str = r#"---
name: report-style
description: Explain how to report a file transformation.
---
Report the output path and exact byte count.
"#;
const UPPER: &str = r#"---
name: inline-upper
description: Uppercase ASCII in an input stream and preserve every other byte.
---
Run `scripts/run.mjs` with a `source` input and a `result` output.
"#;
const MAIN: &str = r#"
import { uppercaseAscii } from './ascii.mjs';

export async function run({ files }) {
    const output = await files.createOutput('result');
    let bytes = 0;
    for await (const chunk of files.readInput('source')) {
        await output.write(uppercaseAscii(chunk));
        bytes += chunk.length;
    }
    await output.close();
    return { bytes };
}
"#;
const HELPER: &str = r#"
export function uppercaseAscii(bytes) {
    return bytes.map(b => b >= 97 && b <= 122 ? b - 32 : b);
}
"#;

fn catalog() -> EngineResult<Arc<SkillCatalog>> {
    let text =
        |path: &str, source: &'static str| (path.to_owned(), Bytes::from_static(source.as_bytes()));
    let source = MemorySkillSource::new(
        [
            ("report-style".into(), [text("SKILL.md", STYLE)].into()),
            (
                "inline-upper".into(),
                [
                    text("SKILL.md", UPPER),
                    text("scripts/run.mjs", MAIN),
                    text("scripts/ascii.mjs", HELPER),
                ]
                .into(),
            ),
        ]
        .into(),
    )?;
    Ok(Arc::new(source.into_catalog()?))
}

struct InlinePlan;

fn verified_steps(history: &ChatHistory) -> EngineResult<usize> {
    let entries: Vec<_> = receipts(history).collect();
    for (step, &(tool, content, is_error)) in entries.iter().enumerate() {
        let [ContentBlock::Text { text }] = content else {
            return Err(format!("inline step {} did not return a text receipt", step + 1).into());
        };
        if TOOLS.get(step) != Some(&tool) || is_error || text.len() > 2048 {
            return Err(format!(
                "bad inline receipt at step {}: {tool} {text:.160}",
                step + 1
            )
            .into());
        }
        let result: Value = serde_json::from_str(text)?;
        let valid = match step {
            0 => {
                matches!(result["items"].as_array().map(Vec::as_slice), Some([upper, style])
                if upper["name"] == "inline-upper" && style["name"] == "report-style")
                    && result["next_offset"].is_null()
            }
            1 => result["path"] == "SKILL.md" && result["text"] == STYLE,
            2 => {
                result["items"]
                    == json!([
                        { "path": "scripts/ascii.mjs", "bytes": HELPER.len() },
                        { "path": "scripts/run.mjs", "bytes": MAIN.len() }
                    ])
            }
            3 => {
                result["files"]["result"]["path"] == DIRECT
                    && result["files"]["result"]["bytes"] == EXPECTED.len()
                    && result["value"]["bytes"] == EXPECTED.len()
            }
            4 => {
                result["published"]["key"] == EVAL
                    && result["published"]["size"] == EXPECTED.len()
                    && result["value"]["bytes"] == EXPECTED.len()
            }
            _ => false,
        };
        if !valid {
            return Err(
                format!("unexpected inline result at step {}: {text:.160}", step + 1).into(),
            );
        }
    }
    Ok(entries.len())
}

#[async_trait]
impl Provider for InlinePlan {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(8))
    }

    fn build_request(&self, _: &GenerationRequest) -> Result<Value, ModelError> {
        Err(ModelError::unsupported("scripted inline skills fixture"))
    }

    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        Err(ModelError::unsupported("scripted inline skills fixture"))
    }

    async fn stream(
        &self,
        req: &GenerationRequest,
        events: mpsc::Sender<MessageStreamEvent>,
        cancel: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        if !req.tools.iter().any(|tool| tool.name == "skills")
            || !req
                .tools
                .iter()
                .any(|tool| tool.name == "eval" && tool.description.contains("await skills.run"))
        {
            return Err(ModelError::protocol(
                "expected both skills and skills-enabled eval",
            ));
        }
        let step = verified_steps(&req.history).map_err(|error| {
            eprintln!("{error}");
            ModelError::protocol("invalid inline skill history")
        })?;
        let arguments = match step {
            0 => json!({ "action": "list" }),
            1 => json!({ "action": "read", "skill": "report-style" }),
            2 => json!({ "action": "browse", "skill": "inline-upper", "directory": "scripts" }),
            3 => json!({
                "action": "run", "skill": "inline-upper", "entry": "scripts/run.mjs",
                "inputs": { "source": INPUT }, "outputs": { "result": DIRECT }
            }),
            4 => json!({
                "input": { "source": INPUT, "output": EVAL },
                "source": r#"
                    const result = await skills.run({ skill: 'inline-upper', entry: 'scripts/run.mjs',
                        inputs: { source: input.source }, outputs: { result: '/scratch/result.bin' } });
                    publish(result.files.result.path, input.output);
                    return result.value;
                "#
            }),
            _ => {
                return scripted_response(
                    req,
                    events,
                    cancel,
                    ConversationMessage::assistant(DONE),
                )
                .await;
            }
        };
        let message = ConversationMessage::Assistant {
            content: vec![ContentBlock::ToolCall {
                call: ToolInvocation {
                    id: format!("inline-{step}"),
                    name: TOOLS[step].into(),
                    arguments,
                },
            }],
        };
        scripted_response(req, events, cancel, message).await
    }
}

pub(super) async fn run(store: Arc<S3Objects>) -> EngineResult<()> {
    let catalog = catalog()?;
    let pin = format!("skills-v2-{}", catalog.revision());
    let guest = std::fs::read(setting("LIVE_EVAL_GUEST")?)?;
    let runner: Arc<dyn SkillRunner> =
        Arc::new(WasmSkillRunner::new(&guest, SkillRunPolicy::default())?);
    let evaluator = JsEvaluator::new(
        &guest,
        EvalPolicy {
            allow_publish: true,
            wall_time: Duration::from_secs(15),
            ..EvalPolicy::default()
        },
    )?
    .with_skills(catalog.clone(), runner.clone())?;
    let storage = Arc::new(MemorySessionStorage::default());
    let engine = engine(MODE, Arc::new(InlinePlan), storage.clone())
        .await?
        .with_workspace(workspace(store.clone())?)?
        .with_tools(vec![Arc::new(EvalTool::new(Arc::new(evaluator)))])?
        .with_skill_bundles(catalog, Some(runner), None)?
        .with_agent_runtime(AgentRuntime::default())?;
    let cancel = CancellationToken::new();
    store.put(INPUT, SEED.to_vec(), cancel.clone()).await?;
    let session = engine
        .start_session(id(MODE), "deterministic-fixture".into())
        .await?;
    worker(&engine, async {
        let tested = async {
            let result = session
                .send_request(
                    "check-inline".into(),
                    "Read the reporting instructions and run the inline script both ways.".into(),
                )
                .await?;
            if answer(result)? != DONE || verified_steps(&session.history().await?)? != TOOLS.len()
            {
                return Err("incomplete inline skills turn".into());
            }
            if !storage
                .read(session.id())
                .await?
                .skill_catalog
                .as_ref()
                .is_some_and(|saved| saved.as_str() == pin)
            {
                return Err("incorrect persisted inline catalog pin".into());
            }
            for (key, expected) in [(INPUT, SEED), (DIRECT, EXPECTED), (EVAL, EXPECTED)] {
                if store.get(key, expected.len(), cancel.clone()).await? != expected {
                    return Err(format!("independent MinIO verification failed: {key}").into());
                }
            }
            let page = store
                .list_page(
                    ObjectList {
                        prefix: "skills/".into(),
                        limit: 1,
                        cursor: None,
                    },
                    cancel,
                )
                .await?;
            if !page.entries.is_empty() || page.next_cursor.is_some() {
                return Err("inline fixture unexpectedly populated a MinIO skill catalog".into());
            }
            Ok(())
        }
        .await;
        close(&session, tested).await
    })
    .await?;
    println!(
        "PASS {MODE}: two literal-only bundles, instruction read, standalone and eval runs with an inline import, {} verified bytes each; no MinIO skill objects",
        EXPECTED.len()
    );
    Ok(())
}
