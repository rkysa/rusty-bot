//! Same real Temporal and MinIO workspace pipeline, differing only in the skill source.
use super::{
    scenarios::{answer, close, engine, id, receipts, scripted_response, worker, workspace},
    setting,
};
use async_trait::async_trait;
use bytes::Bytes;
use rusty_bot_engine_temporal::{
    rusty_bot_skills::{
        MemorySkillSource, ObjectSkillSource, SkillCatalog, SkillFileVersion, SkillIndex,
        SkillIndexEntry, SkillRunner,
    },
    AgentRuntime, ChatHistory, ContentBlock, ConversationMessage, EngineResult, HistoryEntry,
    MessageStreamEvent, ToolInvocation,
};
use rusty_bot_object_eval::{SkillRunPolicy, WasmSkillRunner};
use rusty_bot_object_tools::{EvalPolicy, EvalTool, JsEvaluator};
use rusty_bot_providers::{DiscoveryRequest, GenerationRequest, ModelError, ModelPage, Provider};
use rusty_bot_s3::S3Objects;
use rusty_bot_session::{MemorySessionStorage, SessionStorage};
use rusty_bot_workspace::{ObjectError, ObjectStorage};
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

const SKILL: &str = "row-count";
const DESCRIPTION: &str = "Count newline-terminated rows and preserve the filtered CSV.";
const ENTRY: &str = "scripts/run.mjs";
const ASSET: &str = "assets/weights.bin";
const SKILL_PREFIX: &str = "skills";
const BUNDLE_ROOT: &str = "revisions/fixture/row-count";
const INDEX_KEY: &str = "skills/skill-index.json";
const INPUT: &str = "raw/seed.csv";
const COPIED: &str = "staging/assets/weights.bin";
const DIRECT_COPY: &str = "out/direct.csv";
const DIRECT_REPORT: &str = "out/direct.json";
const EVAL_COPY: &str = "out/eval.csv";
const CSV_ROW: &[u8] = b"42,foo,bar\n";
const ROWS: usize = 48_000;
const ASSET_BYTES: usize = 1024 * 1024 + 3;
const FINAL: &str = "SKILL-FIXTURE-COMPLETE";
const RECEIPT_TOOLS: [&str; 8] = [
    "skills", "skills", "skills", "skills", "skills", "skills", "eval", "skills",
];

#[derive(Clone, Copy)]
pub(super) enum Source {
    Minio,
    Hardcoded,
}

impl Source {
    fn name(self) -> &'static str {
        match self {
            Self::Minio => "skills-minio",
            Self::Hardcoded => "skills-hardcoded",
        }
    }

    async fn catalog(
        self,
        store: Arc<S3Objects>,
        files: BTreeMap<String, Bytes>,
        cancel: &CancellationToken,
    ) -> EngineResult<Arc<SkillCatalog>> {
        let catalog = match self {
            Self::Hardcoded => {
                MemorySkillSource::new([(SKILL.into(), files)].into())?.into_catalog()?
            }
            Self::Minio => {
                let mut versions = BTreeMap::new();
                for (path, bytes) in files {
                    let key = format!("{SKILL_PREFIX}/{BUNDLE_ROOT}/{path}");
                    store.put(&key, bytes.to_vec(), cancel.clone()).await?;
                    let opened = store
                        .open_read(&key, bytes.len() as u64, cancel.clone())
                        .await?;
                    let version = opened
                        .metadata
                        .version
                        .ok_or("MinIO returned no skill file ETag")?;
                    if opened.metadata.size != bytes.len() as u64 || opened.metadata.key != key {
                        return Err("MinIO returned unexpected skill file metadata".into());
                    }
                    versions.insert(
                        path,
                        SkillFileVersion {
                            bytes: opened.metadata.size,
                            version,
                        },
                    );
                }
                let index = SkillIndex::new(
                    [(
                        SKILL.into(),
                        SkillIndexEntry {
                            root: BUNDLE_ROOT.into(),
                            description: DESCRIPTION.into(),
                            files: versions,
                        },
                    )]
                    .into(),
                )?;
                store
                    .put(INDEX_KEY, index.encode()?, cancel.clone())
                    .await?;
                let catalog = SkillCatalog::load(
                    Arc::new(ObjectSkillSource::new(store, SKILL_PREFIX)?),
                    cancel.clone(),
                )
                .await?;
                if catalog.revision() != index.revision() {
                    return Err("loaded MinIO manifest did not match its published revision".into());
                }
                catalog
            }
        };
        Ok(Arc::new(catalog))
    }
}

fn bundle(asset: Bytes) -> BTreeMap<String, Bytes> {
    macro_rules! file {
        ($path:literal) => {
            (
                $path.to_owned(),
                Bytes::from_static(include_bytes!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../tests/fixtures/skills/row-count/",
                    $path
                ))),
            )
        };
    }
    [
        file!("SKILL.md"),
        file!("scripts/run.mjs"),
        file!("scripts/helpers/count.mjs"),
        file!("scripts/helpers/label.mjs"),
        file!("scripts/helpers/nested/clean.mjs"),
        file!("assets/label.txt"),
        (ASSET.into(), asset),
    ]
    .into()
}

fn expected_value() -> Value {
    json!({"rows": ROWS, "bytes": ROWS * CSV_ROW.len(), "label": "portable"})
}

struct SkillPlan {
    revision: String,
    seed_version: String,
}

fn verify_history(history: &ChatHistory) -> EngineResult<Vec<Value>> {
    let mut results = Vec::new();
    for (step, (name, content, is_error)) in receipts(history).enumerate() {
        let [ContentBlock::Text { text }] = content else {
            return Err(format!("skill step {} did not return a text receipt", step + 1).into());
        };
        if RECEIPT_TOOLS.get(step).copied() != Some(name) || is_error || text.len() > 2048 {
            return Err(format!(
                "unexpected skill receipt at step {}: {name} {text:.180}",
                step + 1
            )
            .into());
        }
        results.push(serde_json::from_str(text)?);
    }
    Ok(results)
}

fn expect(condition: bool, assertion: &'static str) -> EngineResult<()> {
    if !condition {
        return Err(assertion.into());
    }
    Ok(())
}

fn versioned_file(reference: &Value, path: &str, bytes: u64) -> EngineResult<String> {
    expect(
        reference["path"] == path && reference["bytes"] == bytes,
        "incorrect workspace reference",
    )?;
    reference["version"]
        .as_str()
        .filter(|v| !v.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| "workspace reference has no version".into())
}

impl SkillPlan {
    fn verify(
        &self,
        results: &[Value],
        published_size: u64,
    ) -> EngineResult<(String, String, String, String)> {
        let [list, browse, first, next, copy, direct, eval, label] = results else {
            return Err("expected eight tool receipts".into());
        };
        expect(
            list["items"]
                == json!([{ "name": SKILL, "description": DESCRIPTION, "revision": self.revision }])
                && list["next_offset"].is_null(),
            "unexpected skill catalog list",
        )?;
        expect(
            browse["items"]
                == json!([ { "path": "assets/label.txt", "bytes": 9 }, { "path": ASSET, "bytes": ASSET_BYTES } ])
                && browse["next_offset"].is_null(),
            "unexpected skill assets listing",
        )?;
        expect(
            first["path"] == "SKILL.md"
                && first["offset"] == 5
                && first["text"] == "# Row count\n"
                && first["next_offset"] == 6
                && next["offset"] == 6
                && next["next_offset"].is_null()
                && next["text"]
                    .as_str()
                    .is_some_and(|text| text.contains("scripts/run.mjs")),
            "incorrect paged skill instructions",
        )?;
        expect(
            copy["revision"] == self.revision && direct["revision"] == self.revision,
            "copy or standalone runner returned a different bundle revision",
        )?;
        let copied_version = versioned_file(&copy["files"][ASSET], COPIED, ASSET_BYTES as u64)?;
        let direct_version = versioned_file(&direct["files"]["copy"], DIRECT_COPY, published_size)?;
        let report_version = direct["files"]["report"]["version"]
            .as_str()
            .filter(|v| !v.is_empty())
            .ok_or("standalone report has no version")?
            .to_owned();
        expect(
            direct["files"]["report"]["path"] == DIRECT_REPORT
                && direct["value"] == expected_value(),
            "incorrect standalone skill report",
        )?;
        expect(
            eval["value"]["summary"] == expected_value()
                && eval["value"]["report"] == expected_value()
                && eval["value"]["copied"] == ASSET_BYTES
                && eval["value"]["scratch"] == "/scratch/copy.csv",
            "incorrect eval skill report",
        )?;
        let published_version = eval["published"]["version"]
            .as_str()
            .filter(|v| !v.is_empty())
            .ok_or("eval publication has no version")?
            .to_owned();
        expect(
            eval["published"]["key"] == EVAL_COPY && eval["published"]["size"] == published_size,
            "incorrect eval publication",
        )?;
        expect(
            label["path"] == "assets/label.txt"
                && label["text"] == "portable\n"
                && label["next_offset"].is_null(),
            "unexpected post-run skill read",
        )?;
        Ok((
            copied_version,
            direct_version,
            report_version,
            published_version,
        ))
    }
}

#[async_trait]
impl Provider for SkillPlan {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(8))
    }

    fn build_request(&self, _: &GenerationRequest) -> Result<Value, ModelError> {
        Err(ModelError::unsupported("scripted skills fixture"))
    }

    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        Err(ModelError::unsupported("scripted skills fixture"))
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
            return Err(ModelError::protocol("missing skills tools"));
        }
        let results = match verify_history(&req.history) {
            Ok(results) => results,
            Err(error) => {
                eprintln!("{error}");
                return Err(ModelError::protocol("invalid skills tool history"));
            }
        };
        let step = results.len();
        let action = match step {
            0 => json!({"action":"list", "limit":1}),
            1 => json!({"action":"browse", "skill":SKILL, "directory":"assets", "limit":2}),
            2 => json!({"action":"read", "skill":SKILL, "offset":5, "limit":1}),
            3 => {
                let offset = results[2]["next_offset"]
                    .as_u64()
                    .ok_or_else(|| ModelError::protocol("missing instruction continuation"))?;
                json!({"action":"read", "skill":SKILL, "offset":offset, "limit":2})
            }
            4 => {
                json!({"action":"copy_to_workspace", "skill":SKILL, "paths":[ASSET], "destination":"staging"})
            }
            5 => json!({
                "action":"run", "skill":SKILL, "entry":ENTRY,
                "inputs":{"source":{"path":INPUT,"version":self.seed_version}},
                "outputs":{"copy":DIRECT_COPY,"report":DIRECT_REPORT},
            }),
            6 => json!({"input": {
                "skill":SKILL, "entry":ENTRY, "source":DIRECT_COPY,
                "asset":COPIED, "output":EVAL_COPY,
            },"source": r#"
                const copied = (await objectFs.stat(input.asset)).size;
                await objectFs.copyFile(input.source, '/scratch/input.csv');
                const result = await skills.run({ skill: input.skill, entry: input.entry,
                  inputs: { source: '/scratch/input.csv' },
                  outputs: { copy: '/scratch/copy.csv', report: '/scratch/report.json' } });
                const scratch = result.files.copy.path;
                const report = JSON.parse(await objectFs.readFile(result.files.report.path, 'utf8'));
                publish(scratch, input.output);
                return { summary: result.value, report, scratch, copied };
            "#}),
            7 => json!({"action":"read", "skill":SKILL, "path":"assets/label.txt"}),
            8 => {
                return scripted_response(
                    req,
                    events,
                    cancel,
                    ConversationMessage::assistant(FINAL),
                )
                .await
            }
            _ => return Err(ModelError::protocol("extra skill tool round")),
        };
        let name = RECEIPT_TOOLS[step].into();
        scripted_response(
            req,
            events,
            cancel,
            ConversationMessage::Assistant {
                content: vec![ContentBlock::ToolCall {
                    call: ToolInvocation {
                        id: format!("skills-fixture-{step}"),
                        name,
                        arguments: action,
                    },
                }],
            },
        )
        .await
    }
}

pub(super) async fn run(store: Arc<S3Objects>, source: Source) -> EngineResult<()> {
    let cancel = CancellationToken::new();
    let seed = CSV_ROW.repeat(ROWS);
    let asset = Bytes::from(
        (0..ASSET_BYTES)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let catalog = source
        .catalog(store.clone(), bundle(asset.clone()), &cancel)
        .await?;
    let bundle_revision = catalog.get(SKILL)?.descriptor().revision.clone();
    let expected_catalog_pin = format!("skills-v2-{}", catalog.revision());
    let guest = std::fs::read(setting("LIVE_EVAL_GUEST")?)?;
    let runner: Arc<dyn SkillRunner> =
        Arc::new(WasmSkillRunner::new(&guest, SkillRunPolicy::default())?);
    let evaluator = JsEvaluator::new(
        &guest,
        EvalPolicy {
            allow_publish: true,
            wall_time: Duration::from_secs(75),
            ..EvalPolicy::default()
        },
    )?
    .with_skills(catalog.clone(), runner.clone())?;
    store.put(INPUT, seed.clone(), cancel.clone()).await?;
    let seed_version = object_version(&store, INPUT, &cancel).await?;
    let plan = Arc::new(SkillPlan {
        revision: bundle_revision,
        seed_version,
    });
    let storage = Arc::new(MemorySessionStorage::default());
    let engine = engine(source.name(), plan.clone(), storage.clone())
        .await?
        .with_workspace(workspace(store.clone())?)?
        .with_tools(vec![Arc::new(EvalTool::new(Arc::new(evaluator)))])?
        .with_skill_bundles(catalog, Some(runner), None)?
        .with_agent_runtime(AgentRuntime::default())?;
    let session = engine
        .start_session(id(source.name()), "deterministic-fixture".into())
        .await?;
    worker(&engine, async {
        let tested = async {
            let reply = answer(
                session
                    .send_request(
                        "scripted-skills".into(),
                        "Inspect the skill and run both file pipelines.".into(),
                    )
                    .await?,
            )?;
            expect(reply == FINAL, "unexpected final skills reply")?;
            let result = verify_history(&session.history().await?)?;
            let (copy_version, direct_version, report_version, published_version) =
                plan.verify(&result, seed.len() as u64)?;
            for (key, bytes, version) in [
                (INPUT, seed.as_slice(), &plan.seed_version),
                (COPIED, asset.as_ref(), &copy_version),
                (DIRECT_COPY, seed.as_slice(), &direct_version),
                (EVAL_COPY, seed.as_slice(), &published_version),
            ] {
                if store.get(key, bytes.len(), cancel.clone()).await? != bytes
                    || object_version(&store, key, &cancel).await? != *version
                {
                    return Err(
                        format!("independent MinIO bytes/version did not match for {key}").into(),
                    );
                }
            }
            let report: Value =
                serde_json::from_slice(&store.get(DIRECT_REPORT, 2048, cancel.clone()).await?)?;
            expect(
                report == expected_value()
                    && object_version(&store, DIRECT_REPORT, &cancel).await? == report_version,
                "independent MinIO report did not match",
            )?;
            if matches!(source, Source::Hardcoded) {
                expect(
                    matches!(
                        store.metadata(INDEX_KEY, cancel.clone()).await,
                        Err(ObjectError::NotFound)
                    ),
                    "hardcoded skill test unexpectedly created a MinIO catalog",
                )?;
            }
            expect(
                storage
                    .read(session.id())
                    .await?
                    .skill_catalog
                    .as_ref()
                    .is_some_and(|pin| pin.as_str() == expected_catalog_pin),
                "session did not persist the expected skill catalog pin",
            )?;
            Ok(())
        }
        .await;
        close(&session, tested).await
    })
    .await?;
    println!("PASS {}: 8 bounded tool receipts; pinned catalog; byte-identical {}-byte binary copy and {}-byte CSV from both standalone run and eval; {} rows; MinIO versions checked", source.name(), ASSET_BYTES, seed.len(), ROWS);
    Ok(())
}

async fn object_version(
    store: &S3Objects,
    key: &str,
    cancel: &CancellationToken,
) -> EngineResult<String> {
    store
        .metadata(key, cancel.clone())
        .await?
        .version
        .ok_or_else(|| "MinIO returned no object ETag".into())
}
