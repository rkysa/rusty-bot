//! Opt-in acceptance fixture. Use only with a dedicated integration service/bucket identity.
use async_trait::async_trait;
use aws_sdk_s3::config::{retry::RetryConfig, timeout::TimeoutConfig, BehaviorVersion, Region};
use bytes::Bytes;
use futures::stream;
use rusty_bot_engine_temporal::{rusty_bot_workspace::*, EngineResult};
use rusty_bot_providers::{
    AttemptStage, AttemptTap, ChatStreamTermination, GenerationRequest, OpenAIProtocol,
    OpenAIProvider, PhaseTimeouts, Provider, ProviderConfig, ProviderCredential,
};
use rusty_bot_s3::{Credentials, S3Config, S3Objects};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

mod inline_skills;
#[cfg(unix)]
mod process_loss;
mod scenarios;
mod skills;

const S3_TIMEOUT: Duration = Duration::from_secs(12);

fn setting(name: &str) -> EngineResult<String> {
    std::env::var(name).map_err(|_| format!("missing {name}").into())
}

struct Fixture {
    client: aws_sdk_s3::Client,
    bucket: String,
    store: Arc<S3Objects>,
}
impl Fixture {
    fn new(store_timeout: Duration) -> EngineResult<Self> {
        Self::with_store_timeout(
            format!("rusty-live-{}", uuid::Uuid::new_v4().simple()),
            store_timeout,
        )
    }

    fn for_bucket(bucket: String) -> EngineResult<Self> {
        Self::with_store_timeout(bucket, S3_TIMEOUT)
    }

    fn with_store_timeout(bucket: String, store_timeout: Duration) -> EngineResult<Self> {
        let endpoint =
            url::Url::parse(&setting("LIVE_S3_URL")?).map_err(|_| "invalid LIVE_S3_URL")?;
        if endpoint.scheme() != "http"
            || endpoint.host_str() != Some("127.0.0.1")
            || endpoint.port().is_none()
            || endpoint.path() != "/"
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
        {
            return Err("LIVE_S3_URL must be a loopback HTTP origin with an explicit port".into());
        }
        let region = setting("LIVE_S3_REGION")?;
        let credentials = Credentials::new(
            setting("LIVE_S3_ACCESS")?,
            setting("LIVE_S3_SECRET")?,
            std::env::var("LIVE_S3_TOKEN").ok(),
            None,
            "live-fixture",
        );
        let store = Arc::new(S3Objects::new(
            S3Config {
                bucket: bucket.clone(),
                prefix: "fixture".into(),
                region: region.clone(),
                endpoint: Some(endpoint.clone()),
                timeout: store_timeout,
            },
            credentials.clone(),
        )?);
        let client = aws_sdk_s3::Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new(region))
                .force_path_style(true)
                .endpoint_url(endpoint.as_str())
                .credentials_provider(credentials)
                .retry_config(RetryConfig::standard().with_max_attempts(1))
                .timeout_config(
                    TimeoutConfig::builder()
                        .operation_timeout(S3_TIMEOUT)
                        .build(),
                )
                .build(),
        );
        Ok(Self {
            client,
            bucket,
            store,
        })
    }
    async fn create(&self) -> EngineResult<()> {
        self.client
            .create_bucket()
            .bucket(&self.bucket)
            .send()
            .await
            .map_err(|_| {
                // If the acknowledgement was lost, an operator can inspect just this bucket.
                eprintln!(
                    "MinIO fixture creation unconfirmed (fixture bucket {})",
                    self.bucket
                );
                "MinIO fixture creation failed"
            })?;
        Ok(())
    }
    async fn cleanup(&self) -> EngineResult<()> {
        let page = self
            .client
            .list_objects_v2()
            .bucket(&self.bucket)
            .max_keys(64)
            .send()
            .await
            .map_err(|_| "list owned fixture bucket for cleanup failed")?;
        if page.is_truncated() == Some(true) {
            return Err("fixture unexpectedly exceeded cleanup bound".into());
        }
        let keys = page
            .contents()
            .iter()
            .map(|object| {
                object
                    .key()
                    .filter(|key| key.starts_with("fixture/"))
                    .ok_or("unexpected foreign key in fixture bucket")
            })
            .collect::<Result<Vec<_>, _>>()?;
        for key in keys {
            self.client
                .delete_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await
                .map_err(|_| "delete owned fixture object failed")?;
        }
        self.client
            .delete_bucket()
            .bucket(&self.bucket)
            .send()
            .await
            .map_err(|_| "delete owned fixture bucket failed")?;
        println!("MinIO fixture removed");
        Ok(())
    }
}

async fn storage(store: &S3Objects) -> EngineResult<()> {
    let cancel = CancellationToken::new();
    let commit = |condition, bytes: &'static [u8]| {
        store.commit_object(
            ObjectWrite {
                key: "probe/a".into(),
                size: bytes.len() as u64,
                content_type: Some("application/octet-stream".into()),
                condition,
            },
            Box::pin(stream::once(async move { Ok(Bytes::from_static(bytes)) })),
            cancel.clone(),
        )
    };
    let first = commit(ObjectWriteCondition::Create, b"v1\x00\xff").await?;
    if !matches!(
        commit(ObjectWriteCondition::Create, b"bad").await,
        Err(ObjectError::Conflict)
    ) {
        return Err("conditional create did not conflict".into());
    }
    let version = first.version.ok_or("MinIO did not return an ETag")?;
    let second = commit(
        ObjectWriteCondition::Replace {
            version: version.clone(),
        },
        b"v2\x00\xff",
    )
    .await?;
    if second.version.as_ref() == Some(&version)
        || !matches!(
            commit(ObjectWriteCondition::Replace { version }, b"bad").await,
            Err(ObjectError::Conflict)
        )
    {
        return Err("stale revision did not conflict".into());
    }
    if store.get("probe/a", 4, cancel.clone()).await? != b"v2\x00\xff"
        || !matches!(
            store.open_read("probe/a", 3, cancel.clone()).await,
            Err(ObjectError::Limit)
        )
    {
        return Err("byte-bound or content verification failed".into());
    }
    store
        .put("probe/b", b"more".to_vec(), cancel.clone())
        .await?;
    let q = ObjectList {
        prefix: "probe/".into(),
        limit: 1,
        cursor: None,
    };
    let first = store.list_page(q.clone(), cancel.clone()).await?;
    let cursor = first
        .next_cursor
        .ok_or("expected MinIO continuation cursor")?;
    if !matches!(
        store
            .list_page(
                ObjectList {
                    prefix: "other/".into(),
                    cursor: Some(cursor.clone()),
                    ..q.clone()
                },
                cancel.clone()
            )
            .await,
        Err(ObjectError::Invalid(_))
    ) {
        return Err("cursor was not bound to prefix".into());
    }
    let second = store
        .list_page(
            ObjectList {
                cursor: Some(cursor),
                ..q
            },
            cancel.clone(),
        )
        .await?;
    let mut keys: Vec<_> = first
        .entries
        .into_iter()
        .chain(second.entries)
        .map(|item| item.key)
        .collect();
    keys.sort();
    if keys != ["probe/a", "probe/b"] || second.next_cursor.is_some() {
        return Err("incorrect cursor traversal".into());
    }
    store.delete("probe/b", cancel.clone()).await?;
    if !matches!(
        store.metadata("probe/b", cancel).await,
        Err(ObjectError::NotFound)
    ) {
        return Err("deleted fixture still exists".into());
    }
    println!(
        "PASS real MinIO: binary read/write, metadata, bounds, ETag create/replace, stale and duplicate conflicts, prefix-bound pagination and delete"
    );
    Ok(())
}

struct Fixed(Arc<dyn Workspace>);
#[async_trait]
impl WorkspaceResolver for Fixed {
    async fn resolve(
        &self,
        reference: &WorkspaceRef,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Arc<dyn Workspace>> {
        if cancel.is_cancelled() {
            return Err(WorkspaceError::Cancelled);
        }
        if self.0.reference() != reference {
            return Err(WorkspaceError::NotFound);
        }
        Ok(self.0.clone())
    }
}

fn hosted(out: u32) -> EngineResult<Arc<dyn Provider>> {
    let endpoint = setting("LIVE_MODEL_URL")?;
    if !endpoint.starts_with("https://") {
        return Err("LIVE_MODEL_URL must be the approved HTTPS Chat Completions endpoint".into());
    }
    let mut cfg = ProviderConfig::new(endpoint, setting("LIVE_MODEL_ID")?);
    cfg.max_output_tokens = out;
    cfg.retry.retries = 0;
    cfg.timeout = Duration::from_secs(85);
    cfg.phase_timeouts = PhaseTimeouts {
        connect: Some(Duration::from_secs(10)),
        first_event: Some(Duration::from_secs(55)),
        stream_idle: Some(Duration::from_secs(30)),
    };
    cfg.chat_stream_termination = ChatStreamTermination::FinishReasonAndEof;
    let (tx, mut rx) = tokio::sync::mpsc::channel::<rusty_bot_providers::AttemptEvent>(512);
    cfg.attempt_tap = Some(AttemptTap::new("codex-live", tx)?);
    tokio::spawn(async move {
        while let Some(event) = rx.recv().await {
            let (stage, detail) = match event.stage {
                AttemptStage::Send => ("send", String::new()),
                AttemptStage::Response { status, .. } => ("response", status.to_string()),
                AttemptStage::Finished {
                    error,
                    cause,
                    emitted,
                } => ("finish", format!("{error:?} {cause:?} emitted={emitted}")),
                AttemptStage::Abandoned => ("abandoned", String::new()),
            };
            println!(
                "provider operation {} attempt {} {} {} {}ms",
                event.operation,
                event.attempt,
                stage,
                detail,
                event.elapsed.as_millis()
            );
        }
    });
    Ok(Arc::new(OpenAIProvider::with_protocol_and_api_key(
        cfg,
        OpenAIProtocol::ChatCompletions,
        ProviderCredential::new(setting("LIVE_MODEL_KEY")?),
    )?))
}

async fn provider_probe() -> EngineResult<()> {
    use rusty_bot_engine_temporal::{ChatHistory, ConversationMessage, HistoryEntry};
    let req = GenerationRequest {
        message_id: "probe-a".into(),
        history: ChatHistory {
            entries: vec![HistoryEntry::completed(
                "input-a",
                ConversationMessage::user("Reply with exactly RUSTY-LIVE-OK and nothing else."),
            )],
            ..ChatHistory::default()
        },
        tools: vec![],
    };
    let (tx, mut rx) = tokio::sync::mpsc::channel(128);
    let provider = hosted(768)?;
    let (result, events) =
        tokio::join!(provider.stream(&req, tx, CancellationToken::new()), async {
            let mut n = 0;
            while rx.recv().await.is_some() {
                n += 1;
            }
            n
        });
    let output = result.map_err(|e| {
        format!(
            "native router: kind={:?}, cause={:?}, status={:?}",
            e.kind, e.cause, e.status
        )
    })?;
    if rusty_bot_session::visible_text(&output.message).trim() != "RUSTY-LIVE-OK" || events < 2 {
        return Err("unexpected streamed provider answer".into());
    }
    println!("PASS native hosted Codex stream, exact reply, {events} stream events");
    Ok(())
}

async fn execute(mode: &str) -> EngineResult<()> {
    if mode == "provider" {
        return provider_probe().await;
    }
    if mode == "long" {
        return scenarios::long().await;
    }
    // The S3 stream deadline includes time spent by its consumer between
    // reads. Give the unoptimized Wasm runner time to process 528 KB.
    let store_timeout = if matches!(mode, "skills-minio" | "skills-hardcoded") {
        Duration::from_secs(75)
    } else {
        S3_TIMEOUT
    };
    let fixture = Fixture::new(store_timeout)?;
    fixture.create().await?;
    let tested = tokio::time::timeout(Duration::from_secs(420), async {
        match mode {
            "storage" => storage(&fixture.store).await,
            "eval" => scenarios::eval(fixture.store.clone()).await,
            "skills-minio" => skills::run(fixture.store.clone(), skills::Source::Minio).await,
            "skills-hardcoded" => {
                skills::run(fixture.store.clone(), skills::Source::Hardcoded).await
            }
            "skills-inline" => inline_skills::run(fixture.store.clone()).await,
            "complex" => scenarios::complex(fixture.store.clone()).await,
            _ => Err("unknown scenario".into()),
        }
    })
    .await
    .unwrap_or_else(|_| Err("scenario timed out".into()));
    let cleanup = fixture.cleanup().await;
    if let Err(error) = cleanup {
        eprintln!("CLEANUP FAILED (owned bucket {}): {error}", fixture.bucket);
        return Err(error);
    }
    tested
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let mode = args.next().unwrap_or_default();
    let result = match mode.as_str() {
        #[cfg(unix)]
        "process-loss" => process_loss::run(process_loss::Model::Hosted).await,
        #[cfg(unix)]
        "process-loss-scripted" => process_loss::run(process_loss::Model::Scripted).await,
        #[cfg(unix)]
        "_process-loss-worker" => process_loss::serve(args).await,
        "storage" | "eval" | "skills-minio" | "skills-hardcoded" | "skills-inline" | "provider"
        | "complex" | "long" => execute(&mode).await,
        _ => {
            eprintln!("use an explicit live scenario (process-loss requires Unix)");
            std::process::exit(2);
        }
    };
    if let Err(error) = result {
        eprintln!("FAIL {mode}: {error}");
        std::process::exit(1);
    }
}
