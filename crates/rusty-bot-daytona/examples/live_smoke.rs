//! Opt-in smoke test against an existing, disposable Daytona sandbox.
//! Daytona credentials and endpoints are supplied at runtime.
use rusty_bot_daytona::{DaytonaClient, DaytonaConfig};
use rusty_bot_workspace::*;
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let id = args.next().ok_or("expected sandbox ID [--core-only]")?;
    let core_only = match args.next().as_deref() {
        None => false,
        Some("--core-only") if args.next().is_none() => true,
        _ => return Err("expected sandbox ID [--core-only]".into()),
    };
    let base = std::env::var("DAYTONA_WORKSPACE_ROOT").unwrap_or_else(|_| "/home/daytona".into());
    let cancel = CancellationToken::new();
    let client = DaytonaClient::new(DaytonaConfig {
        api_key: std::env::var("DAYTONA_API_KEY").map_err(|_| "missing DAYTONA_API_KEY")?,
        control_plane: std::env::var("DAYTONA_API_URL")
            .unwrap_or_else(|_| "https://api.daytona.com".into())
            .parse()?,
        trusted_toolbox_origins: vec![std::env::var("DAYTONA_TOOLBOX_ORIGIN")
            .map_err(|_| "missing DAYTONA_TOOLBOX_ORIGIN")?
            .parse()?],
        root: base.clone().into(),
        ledger_root: Path::new(&base)
            .join(format!(".rusty-bot-smoke-ledger-{}", uuid::Uuid::new_v4())),
        timeout: Duration::from_secs(60),
    })?;
    let sandbox = client.connect(&id, cancel.clone()).await?;
    println!("PASS exact-ID connection");
    let check = if core_only {
        "set -eu; python3 --version; bash --version"
    } else {
        "set -eu; python3 --version; rg --version; fd --version; git --version; bash --version"
    };
    let dependencies = sandbox.execute(check, 8192, cancel.clone()).await?;
    print!("{}", String::from_utf8_lossy(&dependencies.stdout));
    eprint!("{}", String::from_utf8_lossy(&dependencies.stderr));
    assert_eq!(dependencies.exit_code, 0, "sandbox dependencies");
    println!("PASS sandbox dependency checks");
    let root = format!(
        "{}/rusty-smoke-{}",
        base.trim_end_matches('/'),
        uuid::Uuid::new_v4()
    );
    sandbox
        .create_dir(Path::new(&root), true, cancel.clone())
        .await?;
    let path = format!("{root}/hello.txt");
    sandbox
        .write_file(
            Path::new(&path),
            b"hello cedar\nsecond line\n".to_vec(),
            "smoke-write",
            cancel.clone(),
        )
        .await?;
    sandbox
        .write_file(
            Path::new(&path),
            b"hello cedar\nsecond line\n".to_vec(),
            "smoke-write",
            cancel.clone(),
        )
        .await?;
    let bytes = sandbox.read(&path, 1024, cancel.clone()).await?;
    assert_eq!(bytes, b"hello cedar\nsecond line\n");
    println!("PASS mkdir, durable write/retry, bounded read");
    let listed = sandbox.list(&root, 10, cancel.clone()).await?;
    assert_eq!(listed.len(), 1);
    println!("PASS list");
    if !core_only {
        let found = sandbox
            .search(
                SearchRequest::Find(FindQuery {
                    root: root.clone().into(),
                    pattern: "*.txt".into(),
                    limit: 10,
                    byte_cap: 4096,
                    cursor: None,
                }),
                cancel.clone(),
            )
            .await?;
        assert!(found.lines.iter().any(|s| s.contains("hello.txt")));
        let grep = sandbox
            .search(
                SearchRequest::Grep(GrepQuery {
                    root: root.clone().into(),
                    pattern: "cedar".into(),
                    glob: None,
                    literal: true,
                    ignore_case: false,
                    context: 0,
                    limit: 10,
                    byte_cap: 4096,
                    cursor: None,
                }),
                cancel.clone(),
            )
            .await?;
        assert!(grep.lines.iter().any(|s| s.contains("hello cedar")));
        println!("PASS find and grep");
    } else {
        println!("SKIP find and grep (--core-only)");
    }
    let chunks = Arc::new(Mutex::new(Vec::new()));
    let captured = chunks.clone();
    let started = Instant::now();
    let options = ExecOptions {
        idempotency_key: Some("smoke-exec".into()),
        output: OutputMode::Stream(Arc::new(move |chunk| {
            captured.lock().unwrap().push((started.elapsed(), chunk))
        })),
        timeout: Some(Duration::from_secs(10)),
        ..Default::default()
    };
    let spec = CommandSpec::Shell { command: format!("printf 'first\\n'; sleep 5; printf 'err\\n' >&2; printf 'done\\n'; printf x >> '{root}/counter'") };
    let result = sandbox
        .exec(spec.clone(), options.clone(), cancel.clone())
        .await?;
    assert_eq!(result.exit_code, Some(0));
    assert!(
        result.stdout.contains("first")
            && result.stdout.contains("err")
            && result.stdout.contains("done")
    );
    assert!(result.stderr.is_empty());
    {
        let chunks = chunks.lock().unwrap();
        assert!(chunks.iter().any(|(_, c)| c.stream == OutputStream::Stdout));
        assert!(chunks.iter().any(|(_, c)| c.stream == OutputStream::Stderr));
        assert!(
            started.elapsed().saturating_sub(chunks.first().unwrap().0) > Duration::from_secs(2),
            "progress arrived only after command completion"
        );
        println!(
            "PASS stdout/stderr callbacks; first chunk at {:.2}s",
            chunks[0].0.as_secs_f64()
        );
    }
    let replay = sandbox.exec(spec, options, cancel.clone()).await?;
    assert_eq!(result.stdout, replay.stdout);
    assert_eq!(
        sandbox
            .read(&format!("{root}/counter"), 10, cancel.clone())
            .await?,
        b"x"
    );
    println!("PASS execution retry does not repeat side effect");
    let conflict = sandbox
        .write_file(
            Path::new(&path),
            b"different".to_vec(),
            "smoke-write",
            cancel.clone(),
        )
        .await;
    assert!(conflict.is_err());
    assert_eq!(sandbox.read(&path, 1024, cancel.clone()).await?, bytes);
    println!("PASS conflicting key refused without overwrite");
    let error = sandbox
        .exec(
            CommandSpec::Shell {
                command: "sleep 5".into(),
            },
            ExecOptions {
                idempotency_key: Some("smoke-timeout".into()),
                timeout: Some(Duration::from_millis(200)),
                ..Default::default()
            },
            cancel.clone(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, ExecutionErrorCode::Unknown);
    println!("PASS command timeout reported conservatively as uncertain");
    let basic = sandbox
        .execute("printf out; printf err >&2", 1024, cancel.clone())
        .await?;
    assert_eq!(basic.stdout, b"out");
    assert_eq!(basic.stderr, b"err");
    println!("PASS basic execution preserves separate stdout and stderr");
    let stopped = CancellationToken::new();
    stopped.cancel();
    assert!(sandbox.read(&path, 1024, stopped).await.is_err());
    println!("PASS pre-cancelled operation");
    Ok(())
}
