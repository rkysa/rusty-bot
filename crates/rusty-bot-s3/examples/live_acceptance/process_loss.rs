//! Opt-in process-loss acceptance. The controller never runs a Temporal worker.
mod model;
mod postgres;
mod scenario;
mod worker;

use crate::{setting, Fixture};
use rusty_bot_engine_temporal::{EngineResult, Session};
use rusty_bot_postgres::PgSessionStorage;
use std::{
    os::unix::{fs::PermissionsExt, process::ExitStatusExt},
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{
    process::{Child, Command},
    time::timeout,
};
use uuid::Uuid;

const CRASH_PATH: &str = "report/crash.txt";
const CRASH_REQUEST: &str = "crash-write";
const CRASH_BYTES: &[u8] = b"confirmed once before process loss";
const PRE_LOSS_ROUNDS: usize = 6;
const CRASH_TURN: usize = 2 + PRE_LOSS_ROUNDS;

fn rounds() -> std::ops::RangeInclusive<usize> {
    1..=12
}

fn report_path(round: usize) -> String {
    format!("report/round-{round}.json")
}

#[derive(Clone, Copy)]
pub(super) enum Model {
    Hosted,
    Scripted,
}

impl Model {
    fn label(self) -> &'static str {
        match self {
            Self::Hosted => "hosted",
            Self::Scripted => "scripted",
        }
    }

    fn id(self) -> EngineResult<String> {
        match self {
            Self::Hosted => setting("LIVE_MODEL_ID"),
            Self::Scripted => Ok(model::SCRIPTED_ID.into()),
        }
    }
}

struct Config {
    root: PathBuf,
    id: Uuid,
    model: Model,
}

impl Config {
    fn queue(&self) -> String {
        format!("rusty-crash-{}", self.id.simple())
    }
    fn bucket(&self) -> String {
        self.queue()
    }
    fn marker(&self) -> PathBuf {
        self.root.join("receipt-committed")
    }
    fn audit(&self) -> PathBuf {
        self.root.join("write-attempts.jsonl")
    }
    fn stop(&self) -> PathBuf {
        self.root.join("stop-worker")
    }
    fn token(&self) -> PathBuf {
        self.root.join("run-id")
    }
}

struct Worker(Option<Child>);

impl Worker {
    fn launch(&mut self, scope: &Config, first: bool) -> EngineResult<u32> {
        if self.0.is_some() {
            return Err("cannot launch overlapping workers for the fixture".into());
        }
        let mut command = Command::new(std::env::current_exe()?);
        command
            .arg("_process-loss-worker")
            .arg(&scope.root)
            .arg(scope.id.to_string())
            .arg(scope.model.label())
            .arg(if first { "first" } else { "replacement" })
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        for key in [
            "LIVE_TEMPORAL_URL",
            "LIVE_TEMPORAL_NAMESPACE",
            "LIVE_S3_URL",
            "LIVE_S3_REGION",
            "LIVE_S3_ACCESS",
            "LIVE_S3_SECRET",
            "LIVE_S3_TOKEN",
        ] {
            if let Some(value) = std::env::var_os(key) {
                command.env(key, value);
            }
        }
        if matches!(scope.model, Model::Hosted) {
            for key in ["LIVE_MODEL_URL", "LIVE_MODEL_ID", "LIVE_MODEL_KEY"] {
                if let Some(value) = std::env::var_os(key) {
                    command.env(key, value);
                }
            }
        }
        let child = command.spawn()?;
        let pid = child.id().ok_or("worker did not start")?;
        self.0 = Some(child);
        Ok(pid)
    }

    async fn wait_for_receipt(&mut self, scope: &Config) -> EngineResult<()> {
        let child = self.0.as_mut().ok_or("no worker is running")?;
        timeout(Duration::from_secs(170), async {
            loop {
                if let Some(status) = child.try_wait()? {
                    return Err(
                        format!("first worker exited before the failpoint: {status}").into(),
                    );
                }
                if scope.marker().try_exists()? {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .map_err(|_| "write did not reach the receipt failpoint")?
    }

    async fn kill_at_failpoint(&mut self) -> EngineResult<()> {
        let child = self.0.as_mut().ok_or("no worker to kill")?;
        child.start_kill()?;
        let status = timeout(Duration::from_secs(10), child.wait()).await??;
        self.0 = None;
        if status.signal() != Some(9) {
            return Err("first worker was not reaped after SIGKILL".into());
        }
        Ok(())
    }

    async fn stop(&mut self, scope: &Config) -> EngineResult<()> {
        if let Some(mut child) = self.0.take() {
            std::fs::write(scope.stop(), [])?;
            if !matches!(timeout(Duration::from_secs(15), child.wait()).await, Ok(Ok(status)) if status.success())
            {
                child.kill().await?;
                return Err("fixture worker did not exit cleanly".into());
            }
        }
        Ok(())
    }
}

/// Internal child mode; the run token prevents accidentally pointing it at an
/// unrelated database directory. No connection details are passed on argv.
pub(super) async fn serve(args: impl Iterator<Item = String>) -> EngineResult<()> {
    let args: Vec<_> = args.collect();
    let [root, id, model, role] = args.as_slice() else {
        return Err("expected an owned fixture directory, model and worker role".into());
    };
    let root = Path::new(root).canonicalize()?;
    let id: Uuid = id.parse()?;
    let model = match model.as_str() {
        "hosted" => Model::Hosted,
        "scripted" => Model::Scripted,
        _ => return Err("invalid fixture model".into()),
    };
    let scope = Config { root, id, model };
    if scope.root.parent() != Some(Path::new("/tmp").canonicalize()?.as_path())
        || !scope
            .root
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("rb-pg-"))
        || scope.root.metadata()?.permissions().mode() & 0o077 != 0
        || std::fs::read(scope.token())? != id.to_string().as_bytes()
    {
        return Err("invalid private fixture directory".into());
    }
    let first = match role.as_str() {
        "first" => true,
        "replacement" => false,
        _ => return Err("invalid fixture worker role".into()),
    };
    worker::serve(scope, first).await
}

fn cleaned<T>(test: EngineResult<T>, cleanup: EngineResult<()>, resource: &str) -> EngineResult<T> {
    if let Err(error) = cleanup {
        if test.is_ok() {
            return Err(error);
        }
        eprintln!("{resource} cleanup also failed: {error}");
    }
    test
}

async fn close(session: &Session, request: Option<String>) -> EngineResult<()> {
    let result = timeout(Duration::from_secs(20), async {
        if let Some(request) = request {
            let _ = session.cancel_turn(request).await;
        }
        session.close().await
    })
    .await;
    if !matches!(result, Ok(Ok(_))) {
        eprintln!(
            "fixture workflow did not close promptly: {}",
            session.workflow_id()
        );
        return Err("Temporal fixture close failed".into());
    }
    Ok(())
}

pub(super) async fn run(model: Model) -> EngineResult<()> {
    let id = Uuid::new_v4();
    let mut db = postgres::Database::start().await?;
    let result = async {
        let scope = Config {
            id,
            root: db.path().canonicalize()?,
            model,
        };
        std::fs::write(scope.token(), scope.id.to_string())?;
        let pool = db.ready().await?;
        let pg = Arc::new(PgSessionStorage::new(pool.clone()).with_incremental_turns());
        pg.migrate().await?;
        let fixture = Fixture::for_bucket(scope.bucket())?;
        fixture.create().await?;
        let result = run_workers(&scope, &fixture, pg, &pool).await;
        let result = cleaned(result, fixture.cleanup().await, "MinIO");
        pool.close().await;
        result
    }
    .await;
    cleaned(result, db.stop().await, "PostgreSQL")
}

async fn run_workers(
    scope: &Config,
    fixture: &Fixture,
    pg: Arc<PgSessionStorage>,
    pool: &sqlx::PgPool,
) -> EngineResult<()> {
    let engine = worker::engine(scope, pg.clone(), fixture).await?;
    let model = scope.model.id()?;
    scenario::seed_files(&fixture.store).await?;
    let mut worker = Worker(None);
    let pid = worker.launch(scope, true)?;
    let result = async {
        let session = timeout(
            Duration::from_secs(20),
            engine.start_session(scope.queue(), model),
        )
        .await??;
        let mut run = scenario::Run {
            scope,
            store: &fixture.store,
            engine: &engine,
            session: &session,
            pg: &pg,
            pool,
            active: None,
        };
        let test = run.exercise(&mut worker, pid).await;
        cleaned(test, close(&session, run.active).await, "Temporal")
    }
    .await;
    cleaned(result, worker.stop(scope).await, "worker")
}
