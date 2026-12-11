use super::*;
use futures::TryStreamExt;
use rusty_bot_objects::{IoBudget, MemoryObjects, Objects, chunks_from_bytes};
use rusty_bot_skills::{
    MemorySkillSource, OutputFile, RunResult, RunSpec, SkillBundle, SkillResult, SkillRunner,
};
use rusty_bot_workspace::{
    CommandSpec, ExecOptions, ExecutionError, FileByteStream, FileError, ObjectWorkspace,
    ObjectWrite, ObjectWriteCondition, Sandbox, ShellExecResult, ShellOutput, ShellWorkspace,
    WorkspaceError, WorkspaceRef, WorkspaceResult,
};
use std::{path::Path, sync::Mutex};
use tokio_util::sync::CancellationToken;

fn catalog(script: &'static str) -> Arc<SkillCatalog> {
    let source = MemorySkillSource::new(BTreeMap::from([(
        "cedar".into(),
        BTreeMap::from([
            (
                "SKILL.md".into(),
                "---\nname: cedar\ndescription: Count rows\n---\nCedar\n".into(),
            ),
            ("scripts/nested/run.mjs".into(), script.into()),
            ("assets/model.weights".into(), vec![0, 0xff, 0].into()),
        ]),
    )]))
    .unwrap();
    Arc::new(source.into_catalog().unwrap())
}

fn context(workspace: Arc<dyn rusty_bot_workspace::Workspace>) -> ToolContext {
    ToolContext {
        session_id: "session".into(),
        turn_id: 1,
        call_id: "call".into(),
        idempotency_key: "stable-key".into(),
        cancellation: CancellationToken::new(),
        workspace: Some(workspace),
        progress: None,
    }
}

#[tokio::test]
async fn model_facing_discovery_and_copy_pin_the_same_files() {
    let catalog = catalog("export function run() { return 7; }");
    let bundle = catalog.get("cedar").unwrap();
    let sandbox = Arc::new(ProbeSandbox {
        protocol: "",
        writes: Mutex::default(),
    });
    let workspace = ShellWorkspace::new(
        WorkspaceRef::new("sandbox", "one").unwrap(),
        sandbox.clone(),
    )
    .unwrap();
    let context = context(Arc::new(workspace));
    let tool = BundleTool::new(catalog, None, None).unwrap();
    let list = tool
        .run(
            Action::List {
                offset: 1,
                limit: 1,
            },
            &context,
        )
        .await
        .unwrap();
    assert_eq!(list["items"][0]["revision"], bundle.descriptor().revision);
    let files = tool
        .run(
            Action::Browse {
                skill: "cedar".into(),
                directory: Some("scripts".into()),
                offset: 1,
                limit: 1,
            },
            &context,
        )
        .await
        .unwrap();
    assert_eq!(files["items"][0]["path"], "scripts/nested/run.mjs");
    let request = json!({"action":"copy_to_workspace","skill":"cedar","paths":["assets/model.weights"],"destination":"stage"});
    let out = tool.execute(request.clone(), &context).await.unwrap();
    assert!(!out.is_error, "{out:?}");
    assert_eq!(
        *sandbox.writes.lock().unwrap(),
        [("stage/assets/model.weights".into(), vec![0, 0xff, 0])]
    );
    let memory = Arc::new(MemoryObjects::new(16, 1024 * 1024).unwrap());
    let memory = ObjectWorkspace::new(WorkspaceRef::new("memory", "one").unwrap(), memory).unwrap();
    let refused = tool
        .execute(request, &self::context(Arc::new(memory)))
        .await
        .unwrap();
    assert!(refused.is_error);
    let old_action = tool
        .execute(json!({"action":"list_files","skill":"cedar"}), &context)
        .await
        .unwrap();
    assert!(old_action.is_error);
}

struct CopyRunner;

#[async_trait::async_trait]
impl SkillRunner for CopyRunner {
    fn revision(&self) -> &str {
        "copy-test/1"
    }

    async fn run(
        &self,
        bundle: Arc<SkillBundle>,
        mut spec: RunSpec,
        _: CancellationToken,
    ) -> SkillResult<RunResult> {
        assert_eq!(bundle.descriptor().name, "cedar");
        assert_eq!(spec.entry, "scripts/nested/run.mjs");
        assert_eq!(spec.outputs, ["copy"]);
        assert_eq!(spec.input, json!({"label":"fixture"}));
        Ok(RunResult {
            value: json!({"count": 1}),
            files: BTreeMap::from([(
                "copy".into(),
                OutputFile {
                    size: 100_000,
                    chunks: spec.inputs.remove("source").unwrap(),
                },
            )]),
        })
    }
}

#[tokio::test]
async fn top_level_run_returns_a_versioned_ref_and_refuses_a_stale_input() {
    let catalog = catalog("export function run() { return 7; }");
    let revision = catalog.get("cedar").unwrap().descriptor().revision.clone();
    let storage = Arc::new(MemoryObjects::new(16, 1024 * 1024).unwrap());
    let workspace =
        ObjectWorkspace::new(WorkspaceRef::new("memory", "one").unwrap(), storage.clone()).unwrap();
    let context = context(Arc::new(workspace));
    let objects = Objects::new(storage);
    let budget = IoBudget::new(
        std::time::Duration::from_secs(1),
        context.cancellation.clone(),
    )
    .unwrap();
    let data = vec![b'x'; 100_000];
    let source = objects
        .write(
            ObjectWrite {
                key: "input/data".into(),
                size: data.len() as u64,
                content_type: None,
                condition: ObjectWriteCondition::Create,
            },
            chunks_from_bytes(data.clone().into()),
            &budget,
        )
        .await
        .unwrap();
    let tool = BundleTool::new(catalog, Some(Arc::new(CopyRunner)), None).unwrap();
    let request = |version: &str| {
        json!({
            "action":"run","skill":"cedar","entry":"scripts/nested/run.mjs",
            "input":{"label":"fixture"},"inputs":{"source":{"path":"input/data","version":version}},
            "outputs":{"copy":"output/copy"}
        })
    };
    let stale = tool.execute(request("stale"), &context).await.unwrap();
    assert!(stale.is_error);
    assert!(objects.open("output/copy", 100_000, &budget).await.is_err());

    let call_arguments = request(source.version.as_deref().unwrap());
    let output = tool
        .execute(call_arguments.clone(), &context)
        .await
        .unwrap();
    assert!(!output.is_error);
    let [ContentBlock::Text { text, .. }] = output.content.as_slice() else {
        panic!("expected one control result");
    };
    assert!(text.len() < 512);
    let result: Value = serde_json::from_str(text).unwrap();
    assert_eq!(result["value"], json!({"count":1}));
    assert_eq!(result["revision"], revision);
    let read = objects.open("output/copy", 100_000, &budget).await.unwrap();
    assert_eq!(
        result["files"]["copy"],
        json!({"path":"output/copy","bytes":100_000,"version":read.metadata.version})
    );
    let actual = read
        .chunks
        .try_fold(Vec::new(), |mut bytes, chunk| async move {
            bytes.extend_from_slice(&chunk);
            Ok(bytes)
        })
        .await
        .unwrap();
    assert_eq!(actual, data);
    assert!(
        tool.execute(call_arguments, &context)
            .await
            .unwrap()
            .is_error
    );
}

struct ProbeSandbox {
    protocol: &'static str,
    writes: Mutex<Vec<(String, Vec<u8>)>>,
}

#[async_trait::async_trait]
impl Sandbox for ProbeSandbox {
    async fn exec(
        &self,
        spec: CommandSpec,
        options: ExecOptions,
        _: CancellationToken,
    ) -> Result<ShellExecResult, ExecutionError> {
        assert!(
            matches!(spec, CommandSpec::Argv { program, args } if program == "/opt/bin/skill-run" && args == ["--protocol-version"])
        );
        assert!(!options.inherit_env);
        Ok(ShellExecResult {
            exit_code: Some(0),
            signal: None,
            total_bytes: self.protocol.len(),
            full_output: None,
            stdout: self.protocol.into(),
            stderr: String::new(),
            truncated: false,
            spill_path: None,
            duration_ms: 0,
            truncation: None,
            last_line_bytes: 0,
        })
    }

    fn stream_write_limit(&self) -> Option<u64> {
        Some(20 * 1024 * 1024)
    }

    async fn create_dir(&self, _: &Path, _: bool, _: CancellationToken) -> Result<(), FileError> {
        Ok(())
    }

    async fn write_stream(
        &self,
        path: &Path,
        size: u64,
        chunks: FileByteStream,
        _: &str,
        _: CancellationToken,
    ) -> Result<(), FileError> {
        let data = chunks
            .try_fold(Vec::new(), |mut data, chunk| async move {
                data.extend_from_slice(&chunk);
                Ok(data)
            })
            .await?;
        assert_eq!(data.len() as u64, size);
        self.writes
            .lock()
            .unwrap()
            .push((path.to_str().unwrap().into(), data));
        Ok(())
    }

    async fn read(&self, _: &str, _: usize, _: CancellationToken) -> WorkspaceResult<Vec<u8>> {
        Err(WorkspaceError::Refused)
    }
    async fn write(&self, _: &str, _: Vec<u8>, _: CancellationToken) -> WorkspaceResult<()> {
        Err(WorkspaceError::Refused)
    }
    async fn list(&self, _: &str, _: usize, _: CancellationToken) -> WorkspaceResult<Vec<String>> {
        Err(WorkspaceError::Refused)
    }
    async fn execute(
        &self,
        _: &str,
        _: usize,
        _: CancellationToken,
    ) -> WorkspaceResult<ShellOutput> {
        Err(WorkspaceError::Refused)
    }
}

#[cfg(unix)]
#[tokio::test]
async fn stages_archives_only_for_the_provisioned_compatible_runner() {
    use std::io::Write;
    let catalog = catalog("export function run() { return 7; }");
    let revision = catalog.get("cedar").unwrap().descriptor().revision.clone();
    let tool = BundleTool::new(catalog, None, Some("/opt/bin/skill-run".into())).unwrap();
    for (protocol, compatible) in [
        ("rusty-bot-skill-run/2\n", true),
        ("unsupported/2\n", false),
    ] {
        let sandbox = Arc::new(ProbeSandbox {
            protocol,
            writes: Mutex::default(),
        });
        let workspace = ShellWorkspace::new(
            WorkspaceRef::new("sandbox", "one").unwrap(),
            sandbox.clone(),
        )
        .unwrap();
        let output = tool
            .run(
                Action::StageBundle {
                    skill: "cedar".into(),
                    assets: vec![],
                    destination: "stage.rbsk".into(),
                },
                &context(Arc::new(workspace)),
            )
            .await;
        let writes = sandbox.writes.lock().unwrap().clone();
        if compatible {
            let result = output.unwrap();
            assert_eq!(result["revision"], revision);
            assert_eq!(result["command"], "/opt/bin/skill-run");
            assert_eq!(writes.len(), 1);
            assert_eq!(writes[0].0, "stage.rbsk");
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(&writes[0].1).unwrap();
            let snapshot = rusty_bot_skills::open_staged_bundle(
                file,
                result["sha256"].as_str().unwrap(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
            assert_eq!(snapshot.descriptor().name, "cedar");
            assert_eq!(snapshot.file_size("assets/model.weights"), Err(E::NotFound));
        } else {
            assert_eq!(output.unwrap_err(), E::Unsupported);
            assert!(writes.is_empty());
        }
    }
}
