use super::{hosted, setting, Fixed};
use async_trait::async_trait;
use rusty_bot_engine_temporal::{
    AgentMiddleware, AgentRuntime, BlockStart, ChatHistory, ContentBlock, ConversationMessage,
    Engine, EngineOptions, EngineResult, HistoryEntry, HookError, MessageStreamEvent,
    MessageStreamPayload, MiddlewareContext, MiddlewareId, Reliability, RolloverPolicy, RunLimits,
    Session, SessionEventKind, SessionEvents, Tool, ToolGate, ToolInvocation, TurnResult,
    WorkspaceBinding,
};
use rusty_bot_object_tools::{
    object_tools, EvalFunction, EvalFunctionContext, EvalFunctionError, EvalFunctionSpec,
    EvalPolicy, EvalTool, JsEvaluator,
};
use rusty_bot_providers::{DiscoveryRequest, GenerationRequest, ModelError, ModelPage, Provider};
use rusty_bot_s3::S3Objects;
use rusty_bot_session::{MemorySessionStorage, SessionStorage};
use rusty_bot_workspace::{ObjectStorage, ObjectWorkspace, WorkspaceRef};
use serde_json::{json, Value};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub(super) fn id(label: &str) -> String {
    format!("rusty-live-{label}-{}", uuid::Uuid::new_v4().simple())
}

pub(super) async fn engine(
    label: &str,
    provider: Arc<dyn Provider>,
    storage: Arc<MemorySessionStorage>,
) -> EngineResult<Engine> {
    let options = EngineOptions {
        address: setting("LIVE_TEMPORAL_URL")?,
        namespace: setting("LIVE_TEMPORAL_NAMESPACE")?,
        task_queue: id(label),
        idle_timeout: Duration::from_secs(150),
    };
    tokio::time::timeout(
        Duration::from_secs(15),
        Engine::connect(options, provider, storage),
    )
    .await
    .map_err(|_| "Temporal connection timed out")?
    .map_err(|_| "Temporal connection failed".into())
}

pub(super) fn workspace(store: Arc<S3Objects>) -> EngineResult<WorkspaceBinding> {
    let reference = WorkspaceRef::new("live-minio", id("workspace"))?;
    let workspace = ObjectWorkspace::new(reference.clone(), store)?;
    Ok(WorkspaceBinding::new(
        reference,
        Arc::new(Fixed(Arc::new(workspace))),
    )?)
}

pub(super) async fn worker<T>(
    engine: &Engine,
    work: impl Future<Output = EngineResult<T>>,
) -> EngineResult<T> {
    let mut result = None;
    engine
        .run_until(async { result = Some(work.await) })
        .await?;
    result.unwrap_or_else(|| Err("worker stopped before finishing the scenario".into()))
}

pub(super) async fn close<T>(session: &Session, tested: EngineResult<T>) -> EngineResult<T> {
    let closed = tokio::time::timeout(Duration::from_secs(20), session.close()).await;
    match tested {
        Err(error) => {
            if !matches!(closed, Ok(Ok(_))) {
                eprintln!(
                    "fixture workflow {} did not close promptly",
                    session.workflow_id()
                );
            }
            Err(error)
        }
        Ok(value) => {
            if !matches!(closed, Ok(Ok(_))) {
                eprintln!(
                    "fixture workflow {} did not close promptly",
                    session.workflow_id()
                );
                return Err("Temporal fixture close failed".into());
            }
            Ok(value)
        }
    }
}

pub(super) fn answer(result: TurnResult) -> EngineResult<String> {
    match result {
        TurnResult::Completed(text) => Ok(text),
        TurnResult::ModelFailed(error) => Err(format!(
            "turn model failure kind={:?} cause={:?} status={:?}",
            error.kind, error.cause, error.status
        )
        .into()),
        TurnResult::Rejected(_) => Err("fixture turn rejected".into()),
        TurnResult::AdmissionRejected(error) => Err(error.into()),
        TurnResult::Stopped(_) => Err("fixture turn stopped".into()),
        TurnResult::RollingOver => Err("fixture turn did not wait for rollover".into()),
    }
}

pub(super) fn receipts(
    history: &ChatHistory,
) -> impl Iterator<Item = (&str, &[ContentBlock], bool)> {
    history
        .entries
        .iter()
        .filter_map(|entry| match &entry.message {
            ConversationMessage::Tool {
                name,
                content,
                is_error,
                ..
            } => Some((name.as_str(), content.as_slice(), *is_error)),
            _ => None,
        })
}

struct Uppercase;
#[async_trait]
impl EvalFunction for Uppercase {
    fn spec(&self) -> EvalFunctionSpec {
        EvalFunctionSpec {
            name: "uppercase".into(),
            description: "Uppercase ASCII bytes into /scratch".into(),
            revision: "1".into(),
        }
    }
    async fn call(
        &self,
        arguments: Vec<Value>,
        context: &mut EvalFunctionContext<'_>,
    ) -> Result<Value, EvalFunctionError> {
        let [Value::String(input), Value::String(output)] = arguments.as_slice() else {
            return Err(EvalFunctionError::InvalidArguments);
        };
        let mut data = context.read_file(input).await?;
        data.make_ascii_uppercase();
        context.write_scratch_file(output, &data).await?;
        Ok(json!(output))
    }
}

fn eval_tool() -> EngineResult<Arc<dyn Tool>> {
    let wasm = std::fs::read(setting("LIVE_EVAL_GUEST")?)?;
    let evaluator = JsEvaluator::new(
        &wasm,
        EvalPolicy {
            allow_publish: true,
            wall_time: Duration::from_secs(8),
            ..EvalPolicy::default()
        },
    )?
    .with_functions(vec![Arc::new(Uppercase)])?;
    Ok(Arc::new(EvalTool::new(Arc::new(evaluator))))
}

struct EvalPlan;
#[async_trait]
impl Provider for EvalPlan {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
    }
    fn build_request(&self, _: &GenerationRequest) -> Result<Value, ModelError> {
        Err(ModelError::unsupported("scripted fixture"))
    }
    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        Err(ModelError::unsupported("scripted fixture"))
    }
    async fn stream(
        &self,
        req: &GenerationRequest,
        events: mpsc::Sender<MessageStreamEvent>,
        cancel: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        if !req
            .tools
            .iter()
            .any(|tool| tool.name == "eval" && tool.description.contains("functions.uppercase"))
            || req.tools.iter().any(|tool| tool.name == "uppercase")
        {
            return Err(ModelError::protocol("unexpected eval tool catalog"));
        }
        let n = receipts(&req.history).count();
        let arguments = match n {
            0 => Some(json!({"input":"raw/seed.bin", "source":r#"
                const result = await functions.uppercase(input, '/scratch/upper.bin');
                publish(result, 'out/published.bin');
                return {binary: Buffer.isBuffer(await objectFs.readFile(result)), ordinary: typeof functions.read};
            "#})),
            1 => Some(json!({"source":r#"
                let scratch;
                try { await objectFs.stat('/scratch/upper.bin'); } catch (error) { scratch = error.code; }
                const hex = (await objectFs.readFile('out/published.bin')).toString('hex');
                return {scratch, hex, large: hex.repeat(3000)};
            "#})),
            2 => None,
            _ => return Err(ModelError::protocol("unexpected extra eval turn")),
        };
        let message = match arguments {
            Some(arguments) => ConversationMessage::Assistant {
                content: vec![ContentBlock::ToolCall {
                    call: ToolInvocation {
                        id: format!("eval-{n}"),
                        name: "eval".into(),
                        arguments,
                    },
                }],
            },
            None => ConversationMessage::assistant("EVAL-FIXTURE-COMPLETE"),
        };
        scripted_response(req, events, cancel, message).await
    }
}

pub(super) async fn scripted_response(
    req: &GenerationRequest,
    events: mpsc::Sender<MessageStreamEvent>,
    cancel: CancellationToken,
    message: ConversationMessage,
) -> Result<HistoryEntry, ModelError> {
    let response = HistoryEntry::completed(&req.message_id, message);
    use MessageStreamPayload as P;
    for (n, event) in [
        P::Start,
        P::BlockStart {
            index: 0,
            block: BlockStart::Complete {
                block: response.message.content()[0].clone(),
            },
        },
        P::BlockEnd { index: 0 },
        P::Completed {
            response: Box::new(response.clone()),
        },
    ]
    .into_iter()
    .enumerate()
    {
        tokio::select! { biased;
            _ = cancel.cancelled() => return Err(ModelError::cancelled()),
            delivered = events.send(MessageStreamEvent { message_id: req.message_id.clone(), sequence: n as u64 + 1, event }) => delivered.map_err(|_| ModelError::protocol("fixture stream receiver closed"))?,
        }
    }
    Ok(response)
}

pub(super) async fn eval(store: Arc<S3Objects>) -> EngineResult<()> {
    let storage = Arc::new(MemorySessionStorage::default());
    let mut tools = object_tools();
    tools.push(eval_tool()?);
    let engine = engine("eval", Arc::new(EvalPlan), storage)
        .await?
        .with_workspace(workspace(store.clone())?)?
        .with_tools(tools)?
        .with_agent_runtime(AgentRuntime::default())?;
    let seed = b"cedar\0\xff\n";
    let cancel = CancellationToken::new();
    store
        .put("raw/seed.bin", seed.to_vec(), cancel.clone())
        .await?;
    let session = engine
        .start_session(id("eval"), "deterministic-fixture".into())
        .await?;
    worker(&engine, async {
        let tested = async {
            if answer(session.send_request("scripted-eval".into(), "Check isolated object eval.".into()).await?)? != "EVAL-FIXTURE-COMPLETE" { return Err("unexpected eval turn answer".into()); }
            let history = session.history().await?;
            history.validate_complete()?;
            let result: Vec<_> = receipts(&history).collect();
            if result.len() != 2 || result.iter().any(|(name, _, error)| *name != "eval" || *error) {
                return Err("expected two successful eval receipts".into());
            }
            let [ContentBlock::Text { text }] = result[0].1 else { return Err("missing eval JSON result".into()); };
            let published: Value = serde_json::from_str(text)?;
            if published["value"] != json!({"binary":true, "ordinary":"undefined"}) || published["published"]["key"] != "out/published.bin" {
                return Err("eval registration or publication receipt mismatch".into());
            }
            let [ContentBlock::Text { text }] = result[1].1 else { return Err("missing large eval preview".into()); };
            let preview: Value = serde_json::from_str(text)?;
            let large = history.entries.iter().find(|entry| matches!(&entry.message, ConversationMessage::Tool { call_id, .. } if call_id == "eval-1")).ok_or("missing second eval entry")?;
            if preview["truncated"] != true || large.metadata["tool_details"]["eval_result"]["value"] != json!({"scratch":"ENOENT", "hex":"434544415200ff0a", "large":"434544415200ff0a".repeat(3000)}) {
                return Err("large eval result, preview, or scratch expiry mismatch".into());
            }
            if store.get("raw/seed.bin", seed.len(), cancel.clone()).await? != seed || store.get("out/published.bin", seed.len(), cancel.clone()).await? != b"CEDAR\0\xff\n" {
                return Err("exact MinIO bytes or unchanged input check failed".into());
            }
            Ok(())
        }.await;
        close(&session, tested).await
    }).await?;
    println!(
        "PASS real Temporal + MinIO: registered eval helper, isolated scratch, exact binary publish, full 48 KB receipt and bounded model preview"
    );
    Ok(())
}

struct ReportGate;
#[async_trait]
impl AgentMiddleware for ReportGate {
    async fn before_tool(
        &self,
        _: &MiddlewareContext<'_>,
        call: &ToolInvocation,
    ) -> Result<ToolGate, HookError> {
        if matches!(call.name.as_str(), "write" | "edit")
            && call.arguments["path"] != "report/reconciliation.json"
        {
            return Ok(ToolGate::Deny(
                "The fixture only permits writing report/reconciliation.json".into(),
            ));
        }
        Ok(ToolGate::Pass)
    }
}

const INPUTS: [(&str, &str); 3] = [
    (
        "inputs/opening.csv",
        "sku,on_hand,unit_cents,reorder_at\nMUG,12,950,8\nPEN,40,125,25\nPAD,18,475,9\nCLIP,100,10,65\n",
    ),
    (
        "inputs/movements.csv",
        "event_id,sku,kind,qty\nM01,MUG,sale,5\nM02,PEN,sale,20\nM03,PAD,sale,7\nM04,CLIP,sale,40\nM05,PEN,receipt,4\nM06,CLIP,receipt,25\nM07,PAD,return,3\nM08,MUG,sale,3\nM08,MUG,sale,3\nM09,MUG,receipt,2\nM10,PAD,sale,6\nM11,CLIP,writeoff,8\nM12,PEN,writeoff,1\nM13,CLIP,return,2\n",
    ),
    (
        "inputs/rules.md",
        "Treat sale and writeoff as negative and receipt and return as positive. Deduplicate by event_id; report each duplicated ID once. Reorder when closing stock is strictly below reorder_at. Value is closing quantity times unit price, in integer cents. List SKUs in alphabetical order.\n",
    ),
];
const REPORT: &str = "report/reconciliation.json";

pub(super) async fn complex(store: Arc<S3Objects>) -> EngineResult<()> {
    let cancel = CancellationToken::new();
    for (path, contents) in INPUTS {
        store
            .put(path, contents.as_bytes().to_vec(), cancel.clone())
            .await?;
    }
    let storage = Arc::new(MemorySessionStorage::default());
    let reliability = Reliability::new(RunLimits {
        model_steps: 11,
        wire_attempts: Some(13),
        tool_calls: 24,
        ..RunLimits::default()
    })
    .with_middleware(
        MiddlewareId::new("fixture-report-path", "1", "one-output", 1),
        Arc::new(ReportGate),
    )?;
    let runtime = AgentRuntime::default()
        .parallel_tools(4, ["read", "ls", "find", "grep"])?
        .with_reliability(reliability)?;
    let model = setting("LIVE_MODEL_ID")?;
    let engine = engine("complex", hosted(1800)?, storage.clone())
        .await?
        .with_workspace(workspace(store.clone())?)?
        .with_tools(object_tools())?
        .with_agent_runtime(runtime)?;
    let session = engine.start_session(id("complex"), model).await?;
    worker(&engine, async {
        let tested = async {
            let prompt = "Reconcile a small warehouse's end-of-day inventory. Discover the three input files under inputs/ (list or find first). Read all three, use the business rules in rules.md, and do not modify any source. Write report/reconciliation.json with exactly these keys: closing (object mapping SKU to closing quantity), reorder (sorted array of SKU strings), duplicate_events (sorted array of duplicated event IDs), value_cents (integer total valuation). After writing, read the report back and check the result. Do the work using the workspace tools, then give a brief final status.";
            let completed = session.send_request("reconcile".into(), prompt.into()).await?;
            let _ = answer(completed.clone())?;
            let duplicate = session.send_request("reconcile".into(), prompt.into()).await?;
            if duplicate != completed || storage.read(session.id()).await?.turns.len() != 1 { return Err("resubmission did not deduplicate".into()); }
            let history = session.history().await?;
            history.validate_complete()?;
            let bytes = store.get(REPORT, 4096, cancel.clone()).await?;
            let actual: Value = serde_json::from_slice(&bytes)?;
            let expected = json!({"closing":{"CLIP":79,"MUG":6,"PAD":8,"PEN":23}, "reorder":["MUG","PAD","PEN"], "duplicate_events":["M08"], "value_cents":13165});
            if actual != expected { return Err("independent report oracle mismatch".into()); }
            for (path, contents) in INPUTS {
                if store.get(path, contents.len(), cancel.clone()).await? != contents.as_bytes() { return Err("agent changed an input object".into()); }
            }
            let calls: Vec<_> = history.entries.iter().flat_map(|entry| entry.message.tool_calls()).collect();
            let done: Vec<_> = receipts(&history).collect();
            for path in [INPUTS[0].0, INPUTS[1].0, INPUTS[2].0, REPORT] {
                if !calls.iter().any(|call| call.name == "read" && call.arguments["path"] == path) { return Err(format!("missing agent read for {path}").into()); }
            }
            if !done.iter().any(|(name, _, failed)| matches!(*name, "ls" | "find") && !failed) || !done.iter().any(|(name, _, failed)| *name == "write" && !failed) {
                return Err("missing discover or write receipt".into());
            }
            println!("PASS hosted Codex + Temporal + MinIO: {} tool receipts, 4 exact stock counts, exact reorder list, deduplication and 13,165-cent valuation; stable request replay", done.len());
            Ok(())
        }.await;
        close(&session, tested).await
    }).await
}

const SEED: &str = "Harbor launch ground truth: anchor code CEDAR-47-LANTERN; rollback owner Imani; freeze date 2032-04-17; the exclusion is violet seal adhesive. These four operational facts must be retained for the final handoff. Reply only ACK. Do not repeat the facts in your reply.";
const RECALL: &str = "Give the four original Harbor launch facts (anchor code, rollback owner, freeze date, excluded item) as a JSON object with keys code, owner, freeze, exclusion and no other text. Do not make up missing values.";
const EXPECTED_TURNS: usize = 13;

fn filler(n: usize) -> String {
    let mut text = format!(
        "Harbor planning exercise note {n}. This synthetic shipping log does not change the original four facts. Read it and reply only ACK.\n"
    );
    for i in 0..56 {
        use std::fmt::Write as _;
        let bin = 300 + i * 13 + n * 37;
        let case = 10 + (i * n + bin) % 123;
        let _ = writeln!(
            text,
            "Zone {n}.{i}: bin {bin} inspected, carton {case} relabelled; dock coordinator filed a provisional packing slip."
        );
    }
    text
}

async fn expect_ack(session: &Session, n: usize) -> EngineResult<()> {
    let input = if n == 0 { SEED.into() } else { filler(n) };
    let text = answer(session.send_request(format!("note-{n}"), input).await?)?;
    if text.trim().trim_end_matches('.') != "ACK" {
        return Err(format!("unexpected answer at planning note {n}").into());
    }
    println!("completed long-session note {n}");
    Ok(())
}

pub(super) async fn long() -> EngineResult<()> {
    let model = setting("LIVE_MODEL_ID")?;
    let storage = Arc::new(MemorySessionStorage::default());
    let runtime = AgentRuntime::default().with_reliability(Reliability::new(RunLimits {
        model_steps: 3,
        wire_attempts: Some(4),
        tool_calls: 2,
        ..RunLimits::default()
    }))?;
    let engine = engine("long", hosted(1200)?, storage.clone())
        .await?
        .with_adaptive_context(None, 8_000)?
        .with_agent_runtime(runtime)?
        .with_rollover_policy(RolloverPolicy {
            max_turns: 4,
            max_history_events: 8_000,
        })?;
    let session = engine.start_session(id("long"), model).await?;
    let run0 = session.run_id().to_owned();
    let cursor = session.snapshot_with_cursor().await?.cursor;
    let mut actual_runs = vec![run0];
    let mut first = Ok(());
    worker(&engine, async {
        for n in 0..6 {
            if let Err(error) = expect_ack(&session, n).await {
                first = Err(error);
                break;
            }
        }
        let current = session.current_run_id().await?;
        if !actual_runs.contains(&current) {
            actual_runs.push(current);
        }
        Ok(())
    })
    .await?;
    // Restart the worker against the same server and same injected memory store.
    // This is a worker stop/start, not loss of the process that owns the store.
    worker(&engine, async {
        let tested = async {
            first?;
            let resumed = engine.resume_session(session.id()).await?;
            for n in 6..(EXPECTED_TURNS - 1) {
                expect_ack(&resumed, n).await?;
                let current = resumed.current_run_id().await?;
                if !actual_runs.contains(&current) { actual_runs.push(current); }
            }
            let before = storage.read(session.id()).await?;
            let checkpoint = before.adaptive_checkpoint.ok_or("long chat never committed an adaptive checkpoint")?;
            if checkpoint.cut.turn_id < 1 || actual_runs.len() < 3 { return Err("did not establish compaction and repeated Continue-As-New".into()); }
            let recall = answer(resumed.send_request("recall".into(), RECALL.into()).await?)?;
            let cleaned = recall.trim().strip_prefix("```json").and_then(|s| s.trim_end().strip_suffix("```")).unwrap_or(recall.trim());
            let recovered: Value = serde_json::from_str(cleaned)?;
            if recovered != json!({"code":"CEDAR-47-LANTERN","owner":"Imani","freeze":"2032-04-17","exclusion":"violet seal adhesive"}) {
                return Err("recall oracle mismatch after compaction".into());
            }
            let history = resumed.history().await?;
            history.validate_complete()?;
            if !history.entries.iter().any(|entry| entry.message.text_only().ok().as_deref() == Some(SEED)) { return Err("compaction removed canonical original input".into()); }
            let state = storage.read(session.id()).await?;
            if state.turns.len() != EXPECTED_TURNS { return Err("settled turns were lost".into()); }
            let mut commits = 0;
            let mut cursor = Some(cursor);
            loop {
                let SessionEvents::Page(page) = resumed.events(cursor.as_ref(), 40).await? else { return Err("unexpected cursor resync during long acceptance run".into()); };
                commits += page.events.iter().filter(|event| matches!(&event.kind, SessionEventKind::CompactionCommitted { .. })).count();
                if !page.has_more { break; }
                cursor = Some(page.next_cursor);
            }
            if commits == 0 { return Err("missing durable compaction events".into()); }
            println!("PASS hosted long chat: {} settled turns, {} distinct observed Temporal runs, {commits} compaction commits, 4/4 exact old facts, full original history after worker restart", state.turns.len(), actual_runs.len());
            Ok(())
        }.await;
        close(&session, tested).await
    }).await
}
