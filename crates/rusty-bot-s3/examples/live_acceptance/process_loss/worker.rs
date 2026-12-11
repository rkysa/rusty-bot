use super::{model, postgres, Config, Model, CRASH_PATH};
use crate::{hosted, setting, Fixed, Fixture};
use async_trait::async_trait;
use rusty_bot_engine_temporal::{
    AgentRuntime, ConversationMessage, Engine, EngineOptions, EngineResult, Reliability,
    RolloverPolicy, RunLimits, Tool, ToolContext, ToolError, ToolOutput, ToolPolicy,
    WorkspaceBinding, WorkspaceRequirement,
};
use rusty_bot_object_tools::ObjectTool;
use rusty_bot_postgres::PgSessionStorage;
use rusty_bot_providers::ToolSpec;
use rusty_bot_session::{
    ContextSettings, DurableChange, HistoryEntry, LatestSession, ModelTranscript, SessionChange,
    SessionChangeSummary, SessionStorage, StorageError, StorageResult, StoredSession,
};
use rusty_bot_workspace::{ObjectWorkspace, WorkspaceRef};
use serde_json::{json, Value};
use std::{
    fs::{File, OpenOptions},
    io::Write as _,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

/// First-worker-only failpoint. The durable result is committed to PostgreSQL
/// before parking the effect Activity, so Temporal cannot receive its completion.
struct ParkAfterReceipt {
    pg: PgSessionStorage,
    marker: PathBuf,
}

#[async_trait]
impl SessionStorage for ParkAfterReceipt {
    async fn create(&self, session: StoredSession) -> StorageResult<StoredSession> {
        self.pg.create(session).await
    }
    async fn read(&self, id: &str) -> StorageResult<StoredSession> {
        self.pg.read(id).await
    }
    async fn change(&self, id: &str, change: SessionChange) -> StorageResult<StoredSession> {
        self.pg.change(id, change).await
    }
    async fn change_summary(
        &self,
        id: &str,
        change: SessionChange,
    ) -> StorageResult<SessionChangeSummary> {
        let park = matches!(
            &change,
            SessionChange::Runtime { op: DurableChange::Receipt { entry, .. }, .. }
            if is_crash_receipt(entry)
        );
        let committed = self.pg.change_summary(id, change).await?;
        if park {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&self.marker)
                .map_err(|_| StorageError::Backend("could not publish receipt failpoint".into()))?;
            std::future::pending::<()>().await;
        }
        Ok(committed)
    }
    async fn claim_model(
        &self,
        id: &str,
        context: Option<&ContextSettings>,
        claim: SessionChange,
    ) -> StorageResult<String> {
        self.pg.claim_model(id, context, claim).await
    }
    async fn read_latest(&self, id: &str) -> StorageResult<LatestSession> {
        self.pg.read_latest(id).await
    }
    async fn read_model_transcript(&self, id: &str) -> StorageResult<ModelTranscript> {
        self.pg.read_model_transcript(id).await
    }
    async fn has_prior_tool_call(
        &self,
        id: &str,
        turn: u64,
        entry: &HistoryEntry,
    ) -> StorageResult<bool> {
        self.pg.has_prior_tool_call(id, turn, entry).await
    }
}

pub(super) fn is_crash_receipt(entry: &HistoryEntry) -> bool {
    matches!(
        &entry.message,
        ConversationMessage::Tool { name, is_error: false, .. }
        if name == "write" && entry.message.text_only().ok().as_deref() == Some("Successfully wrote to report/crash.txt")
    )
}

struct AuditedWrite(Mutex<File>);

#[async_trait]
impl Tool for AuditedWrite {
    fn spec(&self) -> ToolSpec {
        ObjectTool::Write.spec()
    }
    fn workspace_requirement(&self) -> WorkspaceRequirement {
        ObjectTool::Write.workspace_requirement()
    }
    async fn execute(&self, value: Value, ctx: &ToolContext) -> Result<ToolOutput, ToolError> {
        let path = value["path"].as_str().unwrap_or_default();
        // A second invocation is observable even if it uses a new call ID or
        // overwrites the same bytes. Flush before letting it mutate MinIO.
        {
            let mut audit = self.0.lock().map_err(|_| ToolError::Failed)?;
            let mut line = serde_json::to_vec(&json!({
                "path": path,
                "pid": std::process::id(),
                "turn": ctx.turn_id,
                "call": ctx.call_id,
            }))
            .map_err(|_| ToolError::Failed)?;
            line.push(b'\n');
            audit.write_all(&line).map_err(|_| ToolError::Failed)?;
            audit.sync_data().map_err(|_| ToolError::Failed)?;
        }
        if path != CRASH_PATH && !super::rounds().any(|n| path == super::report_path(n)) {
            return Err(ToolError::Failed);
        }
        ObjectTool::Write.execute(value, ctx).await
    }
}

pub(super) async fn engine(
    scope: &Config,
    storage: Arc<dyn SessionStorage>,
    workspace: &Fixture,
) -> EngineResult<Engine> {
    let options = EngineOptions {
        address: setting("LIVE_TEMPORAL_URL")?,
        namespace: setting("LIVE_TEMPORAL_NAMESPACE")?,
        task_queue: scope.queue(),
        idle_timeout: Duration::from_secs(180),
    };
    let provider = match scope.model {
        Model::Hosted => hosted(1400)?,
        Model::Scripted => model::scripted()?,
    };
    let engine = tokio::time::timeout(
        Duration::from_secs(15),
        Engine::connect(options, provider, storage),
    )
    .await
    .map_err(|_| "Temporal client startup timed out")?
    .map_err(|_| "Temporal client startup failed")?;
    let reference = WorkspaceRef::new("live-minio", scope.queue())?;
    let object_workspace = Arc::new(ObjectWorkspace::new(
        reference.clone(),
        workspace.store.clone(),
    )?);
    let runtime = AgentRuntime::default()
        .parallel_tools(2, ["read"])?
        .with_reliability(Reliability::new(RunLimits {
            model_steps: 7,
            wire_attempts: Some(12),
            tool_calls: 10,
            ..RunLimits::default()
        }))?;
    let audit = OpenOptions::new()
        .append(true)
        .create(true)
        .open(scope.audit())?;
    engine
        .with_workspace(WorkspaceBinding::new(
            reference,
            Arc::new(Fixed(object_workspace)),
        )?)?
        .with_tools(vec![
            Arc::new(ObjectTool::Read),
            Arc::new(AuditedWrite(Mutex::new(audit))),
        ])?
        .with_tool_policy(ToolPolicy {
            timeout_ms: 30_000,
            ..ToolPolicy::default()
        })?
        .with_rollover_policy(RolloverPolicy {
            max_turns: 4,
            max_history_events: 8_000,
        })?
        .with_adaptive_context(None, 8_000)?
        .with_agent_runtime(runtime)
}

pub(super) async fn serve(scope: Config, first: bool) -> EngineResult<()> {
    let workspace = Fixture::for_bucket(scope.bucket())?;
    let pg = postgres::adapter(&scope.root).await?;
    let storage: Arc<dyn SessionStorage> = if first {
        Arc::new(ParkAfterReceipt {
            pg,
            marker: scope.marker(),
        })
    } else {
        Arc::new(pg)
    };
    let engine = engine(&scope, storage, &workspace).await?;
    let stop = scope.stop();
    engine
        .run_until(async {
            while !stop.exists() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
}
