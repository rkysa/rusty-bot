//! Opt-in: owns two disposable loopback services, one bucket and one workflow.
//! No production endpoint, real credential, or paid provider is used.
use super::*;
use rusty_bot_engine_temporal::{
    Engine, EngineOptions, ExecutionStatus, TurnResult, WorkspaceBinding,
};
use rusty_bot_object_tools::object_tools;
use rusty_bot_objects::chunks_from_bytes;
use rusty_bot_providers::{
    messages::{
        BlockStart, ContentBlock, ConversationMessage, HistoryEntry, MessageStreamEvent,
        MessageStreamPayload, ToolInvocation,
    },
    DiscoveryRequest, GenerationRequest, ModelError, ModelPage, Provider,
};
use rusty_bot_session::{MemorySessionStorage, SessionStorage};
use rusty_bot_workspace::{ObjectWorkspace, Workspace, WorkspaceRef, WorkspaceResolver};
use serde_json::{json, Value};
use std::{
    fs::File,
    net::{Ipv4Addr, TcpListener},
    process::{Child, Command, Stdio},
};
use tempfile::TempDir;
use tokio::time::{sleep, timeout, Instant};

#[path = "eval_live_test.rs"]
mod eval;

const STARTUP_LIMIT: Duration = Duration::from_secs(20);

struct Service {
    child: Child,
    root: TempDir,
    port: u16,
}
impl Service {
    fn start(binary_env: &str, port: u16, configure: impl FnOnce(&mut Command, &TempDir)) -> Self {
        let binary =
            std::fs::canonicalize(std::env::var_os(binary_env).expect(binary_env)).unwrap();
        assert!(binary.is_file());
        let root = tempfile::tempdir().unwrap();
        let log = File::create(root.path().join("service.log")).unwrap();
        let mut cmd = Command::new(binary);
        cmd.env_clear()
            .env("HOME", root.path())
            .env("TMPDIR", root.path())
            .current_dir(root.path())
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log);
        configure(&mut cmd, &root);
        let child = cmd.spawn().expect("start disposable loopback service");
        Self { child, root, port }
    }

    fn assert_running(&mut self) {
        if let Some(status) = self.child.try_wait().unwrap() {
            panic!(
                "local service exited early ({status}); workdir was {:?}",
                self.root.path()
            );
        }
    }

    fn address(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }
}
impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        // TempDir cleans only after the child has exited.
    }
}

fn free_ports<const N: usize>() -> [u16; N] {
    let sockets: [_; N] =
        std::array::from_fn(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    std::array::from_fn(|index| sockets[index].local_addr().unwrap().port())
}

struct Minio {
    _service: Service,
    client: aws_sdk_s3::Client,
    config: S3Config,
    credentials: Credentials,
}
impl Minio {
    async fn start() -> Self {
        let [port, console] = free_ports();
        let access = format!("test{}", uuid::Uuid::new_v4().simple());
        let secret = uuid::Uuid::new_v4().simple().to_string();
        let mut service = Service::start("RUSTY_BOT_TEST_MINIO_BIN", port, |cmd, root| {
            cmd.env("MINIO_ROOT_USER", &access)
                .env("MINIO_ROOT_PASSWORD", &secret)
                .env("MINIO_BROWSER", "off")
                .env("MINIO_UPDATE", "off")
                .args([
                    "server",
                    "--quiet",
                    "--anonymous",
                    "--address",
                    &format!("127.0.0.1:{port}"),
                    "--console-address",
                    &format!("127.0.0.1:{console}"),
                ])
                .arg(root.path().join("data"));
        });
        let credentials = Credentials::new(access, secret, None, None, "disposable test");
        let config = S3Config {
            bucket: "rusty-test-bucket".into(),
            prefix: "".into(),
            region: "us-east-1".into(),
            endpoint: Some(url::Url::parse(&service.address()).unwrap()),
            timeout: Duration::from_secs(5),
        };
        let client = config.client(credentials.clone()).unwrap();
        let deadline = Instant::now() + STARTUP_LIMIT;
        loop {
            service.assert_running();
            if client.list_buckets().send().await.is_ok() {
                break;
            }
            assert!(Instant::now() < deadline, "local MinIO readiness deadline");
            sleep(Duration::from_millis(50)).await;
        }
        client
            .create_bucket()
            .bucket(&config.bucket)
            .send()
            .await
            .expect("create bucket in owned MinIO process");
        Self {
            _service: service,
            client,
            config,
            credentials,
        }
    }

    fn store(&self, prefix: &str) -> Arc<S3Objects> {
        let config = S3Config {
            prefix: prefix.into(),
            ..self.config.clone()
        };
        Arc::new(S3Objects::new(config, self.credentials.clone()).unwrap())
    }
}

async fn check_storage(minio: &Minio) {
    let store = minio.store("probe");
    let root = minio.store("");
    let cancel = CancellationToken::new();
    root.put(
        "probe-neighbor/secret.txt",
        b"outside".to_vec(),
        cancel.clone(),
    )
    .await
    .unwrap();
    let bytes = Bytes::from(vec![b'z'; MAX_CHUNK_BYTES * 2 + 1]);
    let key = "a/space %2F 🌲.txt";
    let create = ObjectWrite {
        key: key.into(),
        size: bytes.len() as u64,
        content_type: Some("text/plain".into()),
        condition: ObjectWriteCondition::Create,
    };
    let receipt = store
        .commit_object(
            create.clone(),
            chunks_from_bytes(bytes.clone()),
            cancel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .commit_object(create, chunks_from_bytes(bytes.clone()), cancel.clone())
            .await,
        Err(ObjectError::Conflict)
    );
    assert!(matches!(
        store
            .open_read(key, bytes.len() as u64 - 1, cancel.clone())
            .await,
        Err(ObjectError::Limit)
    ));
    let read = store
        .open_read(key, bytes.len() as u64, cancel.clone())
        .await
        .unwrap();
    assert_eq!(read.metadata, receipt);
    assert_eq!(
        collect(read.chunks, read.metadata.size).await.unwrap(),
        bytes.as_ref()
    );
    assert_eq!(
        root.get(&format!("probe/{key}"), bytes.len(), cancel.clone())
            .await
            .unwrap(),
        bytes.as_ref()
    );
    let old = receipt.version.unwrap();
    let replacement = ObjectWrite {
        key: key.into(),
        size: 3,
        content_type: None,
        condition: ObjectWriteCondition::Replace { version: old },
    };
    store
        .commit_object(
            replacement.clone(),
            chunks_from_bytes(Bytes::from_static(b"new")),
            cancel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .commit_object(
                replacement,
                chunks_from_bytes(Bytes::from_static(b"old")),
                cancel.clone()
            )
            .await,
        Err(ObjectError::Conflict)
    );
    assert_eq!(store.get(key, 16, cancel.clone()).await.unwrap(), b"new");
    assert!(matches!(
        store
            .metadata("../probe-neighbor/secret.txt", cancel.clone())
            .await,
        Err(ObjectError::Invalid(_))
    ));
    assert_eq!(
        store.metadata("absent.txt", cancel.clone()).await,
        Err(ObjectError::NotFound)
    );

    // A real directory marker round-trips without aliasing the corresponding file.
    // MinIO's directory marker support is through a conventional empty PUT.
    minio
        .client
        .put_object()
        .bucket(&minio.config.bucket)
        .key("probe/empty/")
        .body(ByteStream::from_static(b""))
        .send()
        .await
        .unwrap();
    let query = ObjectList {
        prefix: String::new(),
        limit: 1,
        cursor: None,
    };
    let first = store
        .list_page(query.clone(), cancel.clone())
        .await
        .unwrap();
    assert_eq!(first.entries[0].key, key);
    let cursor = first.next_cursor.expect("second scope entry");
    assert!(matches!(
        root.list_page(
            ObjectList {
                cursor: Some(cursor.clone()),
                ..query.clone()
            },
            cancel.clone()
        )
        .await,
        Err(ObjectError::Invalid(_))
    ));
    let last = store
        .list_page(
            ObjectList {
                cursor: Some(cursor),
                ..query
            },
            cancel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(last.entries[0].key, "empty/");
    assert_eq!(last.entries[0].size, 0);
    assert!(last.next_cursor.is_none());
    assert_eq!(
        store.list("", 1, cancel.clone()).await,
        Err(WorkspaceError::Refused)
    );
    store.delete(key, cancel.clone()).await.unwrap();
    assert_eq!(store.list("", 2, cancel).await.unwrap(), ["empty/"]);
}

struct FixedWorkspace(Arc<dyn Workspace>);
#[async_trait]
impl WorkspaceResolver for FixedWorkspace {
    async fn resolve(
        &self,
        reference: &WorkspaceRef,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Arc<dyn Workspace>> {
        if cancel.is_cancelled() {
            return Err(WorkspaceError::Cancelled);
        }
        if reference != self.0.reference() {
            return Err(WorkspaceError::NotFound);
        }
        Ok(self.0.clone())
    }
}

fn steps() -> [(&'static str, Value, &'static str); 6] {
    [
        (
            "write",
            json!({"path":"notes/cedar.txt", "content":"heading\nold cedar\nclosing\n"}),
            "Successfully wrote to notes/cedar.txt",
        ),
        (
            "edit",
            json!({"path":"notes/cedar.txt", "edits":[{"oldText":"old cedar", "newText":"temporal cedar"}]}),
            "Successfully replaced 1 block(s) in notes/cedar.txt.",
        ),
        (
            "read",
            json!({"path":"notes/cedar.txt"}),
            "heading\ntemporal cedar\nclosing\n",
        ),
        (
            "ls",
            json!({"path":"notes", "cursor":""}),
            "cedar.txt\ndeep/",
        ),
        (
            "find",
            json!({"path":"notes", "pattern":"*.txt"}),
            "cedar.txt",
        ),
        (
            "grep",
            json!({"path":"notes", "pattern":"^temporal cedar", "context":1, "glob":"*.txt"}),
            "cedar.txt-1- heading\ncedar.txt:2: temporal cedar\ncedar.txt-3- closing",
        ),
    ]
}

fn tool_call_count(request: &GenerationRequest) -> usize {
    request
        .history
        .entries
        .iter()
        .filter(|entry| matches!(&entry.message, ConversationMessage::Tool { .. }))
        .count()
}

fn file_tool_message(request: &GenerationRequest) -> Result<ConversationMessage, ModelError> {
    let index = tool_call_count(request);
    Ok(match steps().get(index) {
        Some((name, arguments, _)) => ConversationMessage::Assistant {
            content: vec![ContentBlock::ToolCall {
                call: ToolInvocation {
                    id: format!("call-{index}"),
                    name: (*name).into(),
                    arguments: arguments.clone(),
                },
            }],
        },
        None => ConversationMessage::assistant("local object round trip complete"),
    })
}

struct ScriptedProvider(fn(&GenerationRequest) -> Result<ConversationMessage, ModelError>);
#[async_trait]
impl Provider for ScriptedProvider {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
    }
    fn build_request(&self, _: &GenerationRequest) -> Result<Value, ModelError> {
        Err(ModelError::unsupported("local fixture"))
    }
    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        Err(ModelError::unsupported("local fixture"))
    }
    async fn stream(
        &self,
        request: &GenerationRequest,
        events: tokio::sync::mpsc::Sender<MessageStreamEvent>,
        cancel: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        let response = HistoryEntry::completed(&request.message_id, (self.0)(request)?);
        use MessageStreamPayload as P;
        for (i, event) in [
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
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(ModelError::protocol("local fixture cancelled")),
                result = events.send(MessageStreamEvent { message_id: request.message_id.clone(), sequence: i as u64 + 1, event }) =>
                    result.map_err(|_| ModelError::protocol("local fixture observer closed"))?,
            }
        }
        Ok(response)
    }
}

async fn start_temporal(
    task_queue: &str,
    provider: Arc<dyn Provider>,
    storage: Arc<dyn SessionStorage>,
) -> (Service, Engine) {
    let [port] = free_ports();
    let mut server = Service::start("RUSTY_BOT_TEST_TEMPORAL_BIN", port, |cmd, _| {
        cmd.args([
            "server",
            "start-dev",
            "--headless",
            "--ip",
            "127.0.0.1",
            "--port",
            &port.to_string(),
        ]);
    });
    let deadline = Instant::now() + STARTUP_LIMIT;
    loop {
        server.assert_running();
        let options = EngineOptions {
            address: server.address(),
            namespace: "default".into(),
            task_queue: task_queue.into(),
            idle_timeout: Duration::from_secs(30),
        };
        if let Ok(Ok(engine)) = timeout(
            Duration::from_secs(2),
            Engine::connect(options, provider.clone(), storage.clone()),
        )
        .await
        {
            return (server, engine);
        }
        assert!(
            Instant::now() < deadline,
            "local Temporal readiness deadline"
        );
        sleep(Duration::from_millis(50)).await;
    }
}

async fn temporal_round_trip(minio: &Minio) {
    let store = minio.store("agent");
    store
        .put(
            "notes/deep/elm.md",
            b"elm\n".to_vec(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let reference = WorkspaceRef::new("minio-test", "agent").unwrap();
    let workspace = ObjectWorkspace::new(reference.clone(), store.clone()).unwrap();
    let binding =
        WorkspaceBinding::new(reference, Arc::new(FixedWorkspace(Arc::new(workspace)))).unwrap();
    let storage = Arc::new(MemorySessionStorage::default());
    let label = format!("s3-test-{}", uuid::Uuid::new_v4());
    let (_server, engine) = start_temporal(
        &label,
        Arc::new(ScriptedProvider(file_tool_message)),
        storage.clone(),
    )
    .await;
    let engine = engine
        .with_tools(object_tools())
        .unwrap()
        .with_workspace(binding)
        .unwrap();
    let session = session_started(&engine, label).await;
    engine
        .run_until(async {
            let result = session
                .send_request("exercise".into(), "run local object-tool fixture".into())
                .await
                .unwrap();
            let state = storage.read(session.id()).await.unwrap();
            let calls = &state.turns[0].steps;
            assert_eq!(
                calls.len(),
                12,
                "tool call/result pairs; turn ended {result:?}"
            );
            for (i, (name, arguments, text)) in steps().into_iter().enumerate() {
                let call = calls[i * 2].message.tool_calls().next().unwrap();
                assert_eq!(call.name, name);
                assert_eq!(call.arguments, arguments);
                assert_eq!(
                    calls[i * 2 + 1].message,
                    ConversationMessage::Tool {
                        name: name.into(),
                        call_id: format!("call-{i}"),
                        content: vec![ContentBlock::text(text)],
                        is_error: false
                    }
                );
            }
            let edit = &calls[3].metadata["tool_details"];
            assert_eq!(edit["firstChangedLine"], 2);
            assert!(edit["diff"]
                .as_str()
                .is_some_and(|diff| diff.contains("temporal cedar")));
            assert_eq!(
                result,
                TurnResult::Completed("local object round trip complete".into())
            );
            session
                .history()
                .await
                .unwrap()
                .validate_complete()
                .unwrap();
            session.close().await.unwrap();
            assert_eq!(
                session.execution_status().await.unwrap(),
                ExecutionStatus::Completed
            );
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .get("notes/cedar.txt", 256, CancellationToken::new())
            .await
            .unwrap(),
        b"heading\ntemporal cedar\nclosing\n"
    );
}

async fn session_started(engine: &Engine, id: String) -> rusty_bot_engine_temporal::Session {
    // Client connection may succeed just before the dev server finishes registering
    // its default namespace. Give the start call its own finite deadline.
    timeout(
        Duration::from_secs(10),
        engine.start_session(id, "local-script".into()),
    )
    .await
    .unwrap()
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "starts isolated local servers from RUSTY_BOT_TEST_MINIO_BIN and RUSTY_BOT_TEST_TEMPORAL_BIN"]
async fn local_minio_and_temporal_six_tool_round_trip() {
    timeout(Duration::from_secs(90), async {
        let minio = Minio::start().await;
        check_storage(&minio).await;
        temporal_round_trip(&minio).await;
    })
    .await
    .expect("bounded local integration");
}
