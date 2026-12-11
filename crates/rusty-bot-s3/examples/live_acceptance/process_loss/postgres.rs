use rusty_bot_engine_temporal::EngineResult;
use rusty_bot_postgres::PgSessionStorage;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::process::{Child, Command};

/// A new cluster on a private Unix socket. There is deliberately no DSN or
/// existing-database option for this acceptance test.
pub(super) struct Database {
    root: tempfile::TempDir,
    server: Child,
}

fn pg(program: &str) -> Command {
    let binary = std::env::var_os("LIVE_PG_BIN")
        .map(|dir| PathBuf::from(dir).join(program))
        .unwrap_or_else(|| PathBuf::from(program));
    let mut cmd = Command::new(binary);
    cmd.env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("LANG", "C")
        .stdin(Stdio::null())
        .kill_on_drop(true);
    cmd
}

pub(super) async fn pool(root: &Path) -> EngineResult<sqlx::PgPool> {
    let options = PgConnectOptions::new_without_pgpass()
        .socket(root.join("sock"))
        .port(5432)
        .username("rusty_fixture")
        .database("postgres")
        .ssl_mode(PgSslMode::Disable);
    PgPoolOptions::new()
        .max_connections(6)
        .acquire_timeout(Duration::from_secs(2))
        .connect_with(options)
        .await
        .map_err(|_| "private PostgreSQL socket unavailable".into())
}

pub(super) async fn adapter(root: &Path) -> EngineResult<PgSessionStorage> {
    Ok(PgSessionStorage::new(pool(root).await?).with_incremental_turns())
}

impl Database {
    pub(super) async fn start() -> EngineResult<Self> {
        // Short paths matter for sockaddr_un; never use a shared socket directory.
        let root = tempfile::Builder::new()
            .prefix("rb-pg-")
            .tempdir_in("/tmp")?;
        let data = root.path().join("data");
        let socket = root.path().join("sock");
        std::fs::create_dir(&socket)?;
        let init = tokio::time::timeout(
            Duration::from_secs(40),
            pg("initdb")
                .arg("-D")
                .arg(&data)
                .args([
                    "--username=rusty_fixture",
                    "--auth-local=trust",
                    "--auth-host=reject",
                    "--no-locale",
                    "--encoding=UTF8",
                ])
                .stdout(Stdio::null())
                .status(),
        )
        .await??;
        if !init.success() {
            return Err("initdb failed for the private test cluster".into());
        }
        let server = pg("postgres")
            .arg("-D")
            .arg(&data)
            .arg("-k")
            .arg(&socket)
            .args([
                "-h",
                "",
                "-p",
                "5432",
                "-c",
                "unix_socket_permissions=0700",
                "-c",
                "fsync=on",
                "-c",
                "synchronous_commit=on",
            ])
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(root.path().join("postgres.log"))?)
            .spawn()?;
        Ok(Self { root, server })
    }

    pub(super) fn path(&self) -> &Path {
        self.root.path()
    }

    pub(super) async fn ready(&mut self) -> EngineResult<sqlx::PgPool> {
        for _ in 0..7 {
            if let Some(status) = self.server.try_wait()? {
                return Err(format!("private PostgreSQL exited before readiness: {status}").into());
            }
            if let Ok(pool) = pool(self.path()).await {
                return Ok(pool);
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        Err("private PostgreSQL did not become ready".into())
    }

    pub(super) async fn stop(mut self) -> EngineResult<()> {
        if self.server.try_wait()?.is_none() {
            let status = tokio::time::timeout(
                Duration::from_secs(25),
                pg("pg_ctl")
                    .arg("-D")
                    .arg(self.path().join("data"))
                    .args(["stop", "-m", "fast", "-w", "-t", "20"])
                    .stdout(Stdio::null())
                    .status(),
            )
            .await;
            if !matches!(status, Ok(Ok(status)) if status.success()) {
                // Reap only our child; never target another cluster.
                self.server.kill().await?;
                return Err("test PostgreSQL shutdown was not clean".into());
            }
            if !self.server.wait().await?.success() {
                return Err("test PostgreSQL exited unsuccessfully".into());
            }
        }
        self.root.close()?;
        println!("Private PostgreSQL stopped and removed");
        Ok(())
    }
}
