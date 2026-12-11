use super::guest::load_guest;
use super::*;
use rusty_bot_skills::{
    LocalSkillSource, MemorySkillSource, SkillCatalog, SkillError, SkillIndex, SkillResult,
    SkillRunner, SkillSource, SkillStream,
};

async fn catalog() -> Arc<SkillCatalog> {
    let source = LocalSkillSource::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/skills"
    ))
    .unwrap();
    Arc::new(
        SkillCatalog::load(Arc::new(source), CancellationToken::new())
            .await
            .unwrap(),
    )
}

fn evaluator(guest: &[u8], catalog: Arc<SkillCatalog>, policy: SkillRunPolicy) -> JsEvaluator {
    let runner: Arc<dyn SkillRunner> = Arc::new(WasmSkillRunner::new(guest, policy).unwrap());
    JsEvaluator::new(guest, EvalPolicy::default())
        .unwrap()
        .with_skills(catalog, runner)
        .unwrap()
}

const CALL: &str = r#"
    const invoke = () => skills.run({
        skill: 'row-count', entry: 'scripts/run.mjs', input,
        inputs: {source:'/scratch/filtered.csv'},
        outputs: {copy:'/scratch/copy.csv', report:'/scratch/report.json'},
    });
"#;

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn portable_skill_streams_scratch_data_and_returns_only_refs() {
    let guest = load_guest();
    let io = Objects::new(memory());
    let cancel = CancellationToken::new();
    let ordinary = JsEvaluator::new(&guest, EvalPolicy::default()).unwrap();
    let configured = evaluator(&guest, catalog().await, SkillRunPolicy::default());
    assert_ne!(ordinary.version(), configured.version());
    let disabled = ordinary
        .eval(
            "return typeof skills;",
            &Value::Null,
            io.clone(),
            cancel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(disabled.value, "undefined");
    let source = format!(
        r#"
        await objectFs.writeFile('/scratch/filtered.csv', 'keep,cedar\n'.repeat(48_000));
        {CALL}
        const run = await invoke();
        const size = (await objectFs.stat(run.files.copy.path)).size;
        const report = JSON.parse(await objectFs.readFile(run.files.report.path, 'utf8'));
        return {{run, size, report}};
    "#
    );
    let result = configured
        .eval(&source, &Value::Null, io, cancel)
        .await
        .unwrap();
    let data = json!({"rows":48000,"bytes":528000,"label":"portable"});
    assert_eq!(result.value["run"]["value"], data);
    assert_eq!(result.value["report"], data);
    assert_eq!(result.value["size"], 528000);
    assert_eq!(
        result.value["run"]["files"],
        json!({
            "copy":{"path":"/scratch/copy.csv","size":528000},
            "report":{"path":"/scratch/report.json","size":48}
        })
    );
    assert!(result.value.to_string().len() < 512);
    assert!(result.published.is_none());
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn portable_skill_does_not_commit_files_after_denied_import_or_timeout() {
    let guest = load_guest();
    let catalog = catalog().await;
    let configured = evaluator(&guest, catalog.clone(), SkillRunPolicy::default());
    let bounded = evaluator(
        &guest,
        catalog,
        SkillRunPolicy {
            wall_time: Duration::from_millis(25),
            ..SkillRunPolicy::default()
        },
    );
    let source = format!(
        r#"
        await objectFs.writeFile('/scratch/filtered.csv', 'keep,cedar\n');
        {CALL}
        let rejected = false;
        try {{ await invoke(); }} catch (_) {{ rejected = true; }}
        return {{rejected, files:await objectFs.readdir('/scratch')}};
    "#
    );
    for (case, eval) in [
        ("import", &configured),
        ("escape", &configured),
        ("loop", &bounded),
    ] {
        let result = eval
            .eval(
                &source,
                &json!({"fail":case}),
                Objects::new(memory()),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            result.value,
            json!({"rejected":true,"files":["filtered.csv"]}),
            "{case}"
        );
    }
}

struct RecordingSource {
    source: MemorySkillSource,
    opened: std::sync::Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl SkillSource for RecordingSource {
    async fn index(&self, cancel: CancellationToken) -> SkillResult<SkillIndex> {
        self.source.index(cancel).await
    }

    async fn open_file(
        &self,
        index: &SkillIndex,
        skill: &str,
        path: &str,
        max_bytes: u64,
        cancel: CancellationToken,
    ) -> SkillResult<SkillStream> {
        self.opened.lock().unwrap().push(path.to_owned());
        self.source
            .open_file(index, skill, path, max_bytes, cancel)
            .await
    }
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn portable_skill_loads_large_import_but_skips_unused_module_and_asset() {
    let entry = r#"
        import { answer } from './lib/answer.mjs';
        export async function run({ files }) {
            let bytes = 0;
            for await (const chunk of files.readResource('assets/used.bin')) bytes += chunk.length;
            return { answer, bytes };
        }
    "#;
    let helper = format!("/*{}*/\nexport const answer = 42;", "x".repeat(1024 * 1024));
    let source = Arc::new(RecordingSource {
        source: MemorySkillSource::new([(
            "practical".into(),
            [
                ("SKILL.md".into(), bytes::Bytes::from_static(b"---\nname: practical\ndescription: Test selective imports.\n---\nUse the entry.")),
                ("run.mjs".into(), bytes::Bytes::from_static(entry.as_bytes())),
                ("lib/answer.mjs".into(), bytes::Bytes::from(helper)),
                ("unused.mjs".into(), bytes::Bytes::from_static(b"not even valid JS!")),
                ("assets/used.bin".into(), bytes::Bytes::from(vec![0xff; 256 * 1024])),
                ("assets/unused.bin".into(), bytes::Bytes::from_static(&[0xff, 0, 0x80])),
            ].into(),
        )].into()).unwrap(),
        opened: Default::default(),
    });
    let cancel = CancellationToken::new();
    let catalog = Arc::new(
        SkillCatalog::load(source.clone(), cancel.clone())
            .await
            .unwrap(),
    );
    assert!(source.opened.lock().unwrap().is_empty());
    let configured = evaluator(&load_guest(), catalog, SkillRunPolicy::default());
    let result = configured
        .eval(
            "return (await skills.run({skill:'practical',entry:'run.mjs'})).value;",
            &Value::Null,
            Objects::new(memory()),
            cancel,
        )
        .await
        .unwrap();
    assert_eq!(result.value, json!({"answer":42,"bytes":262144}));
    assert_eq!(
        *source.opened.lock().unwrap(),
        ["run.mjs", "lib/answer.mjs", "assets/used.bin"]
    );
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn portable_skill_runner_observes_cancellation_while_waiting_for_input() {
    let catalog = catalog().await;
    let runner = WasmSkillRunner::new(&load_guest(), SkillRunPolicy::default()).unwrap();
    let cancel = CancellationToken::new();
    let (entered, waiting_for_input) = tokio::sync::oneshot::channel();
    let stream = futures::stream::once(async move {
        let _ = entered.send(());
        std::future::pending().await
    });
    let spec = rusty_bot_skills::RunSpec {
        entry: "scripts/run.mjs".into(),
        input: Value::Null,
        inputs: [(
            "source".into(),
            Box::pin(stream) as rusty_bot_skills::SkillStream,
        )]
        .into(),
        outputs: vec!["copy".into(), "report".into()],
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(
            runner.run(catalog.get("row-count").unwrap(), spec, cancel.clone()),
            async {
                waiting_for_input.await.unwrap();
                cancel.cancel();
            }
        )
    })
    .await
    .expect("cancellation reaches the blocked file bridge");
    assert!(matches!(result, Err(SkillError::Cancelled)));
}
