use super::*;
use rusty_bot_objects::{MemoryObjects, ObjectStorage};
use rusty_bot_workspace::{ObjectWorkspace, WorkspaceRef};
use tokio_util::sync::CancellationToken;

fn fixture() -> (Arc<MemoryObjects>, ToolContext) {
    fixture_with_capacity(2 * 1024 * 1024)
}

fn fixture_with_capacity(bytes: usize) -> (Arc<MemoryObjects>, ToolContext) {
    let backend = Arc::new(MemoryObjects::new(32, bytes).unwrap());
    let workspace = ObjectWorkspace::new(
        WorkspaceRef::new("memory", "tools").unwrap(),
        backend.clone(),
    )
    .unwrap();
    let context = ToolContext {
        session_id: "session".into(),
        turn_id: 1,
        call_id: "call".into(),
        idempotency_key: "test".into(),
        cancellation: CancellationToken::new(),
        workspace: Some(Arc::new(workspace)),
        progress: None,
    };
    (backend, context)
}

async fn run(tool: ObjectTool, input: Value, context: &ToolContext) -> (bool, String) {
    let output = tool.execute(input, context).await.unwrap();
    let [ContentBlock::Text { text }] = output.content.as_slice() else {
        panic!("expected text output")
    };
    (output.is_error, text.clone())
}

async fn success(tool: ObjectTool, input: Value, context: &ToolContext) -> String {
    let (error, text) = run(tool, input, context).await;
    assert!(!error, "{text}");
    text
}

#[test]
fn bundle_has_valid_unique_specs_and_only_object_storage_requirements() {
    let tools = object_tools();
    let mut names = tools
        .iter()
        .map(|tool| {
            assert_eq!(
                tool.workspace_requirement(),
                WorkspaceRequirement::ObjectStorage
            );
            let ToolSpec {
                name, parameters, ..
            } = tool.spec();
            assert!(jsonschema::validator_for(&parameters).is_ok());
            name
        })
        .collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, ["edit", "find", "grep", "ls", "read", "write"]);
}

#[tokio::test]
async fn discovery_pages_are_bound_and_grep_context_continues_without_duplicates() {
    let (store, context) = fixture();
    for (key, data) in [
        ("log/a.txt", "before\ncedar\nafter\ncedar\nlast\n"),
        ("log/b.bin", "cedar\0"),
        ("log/deep/c.txt", "cedar\n"),
        ("other/a.txt", "cedar\n"),
        ("log/.ignore", "deep/\n"),
    ] {
        store
            .put(key, data.as_bytes().to_vec(), context.cancellation.clone())
            .await
            .unwrap();
    }
    let first = ObjectTool::Ls
        .execute(
            json!({"path":"log/","all":false,"limit":1,"cursor":" "}),
            &context,
        )
        .await
        .unwrap();
    assert!(!first.is_error);
    let cursor = first.details.unwrap()["next_cursor"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(success(
        ObjectTool::Ls,
        json!({"path":"log","all":false,"limit":1,"cursor":cursor}),
        &context
    )
    .await
    .starts_with("b.bin\n\n[More"));
    assert!(
        run(
            ObjectTool::Find,
            json!({"path":"log","pattern":"*.txt","limit":1,"cursor":cursor}),
            &context
        )
        .await
        .0
    );
    assert_eq!(
        success(
            ObjectTool::Find,
            json!({"path":"log","pattern":"*.txt"}),
            &context
        )
        .await,
        "a.txt"
    );
    let mut cursor = Value::Null;
    let mut rows = Vec::new();
    for _ in 0..3 {
        let output = ObjectTool::Grep
            .execute(
                json!({"path":"log","pattern":"cedar", "context":1,"limit":2,"cursor":cursor}),
                &context,
            )
            .await
            .unwrap();
        assert!(!output.is_error, "{:?}", output.content);
        let [ContentBlock::Text { text }] = output.content.as_slice() else {
            panic!("expected text");
        };
        rows.extend(
            text.split("\n\n[More")
                .next()
                .unwrap()
                .lines()
                .map(str::to_owned),
        );
        cursor = output
            .details
            .map_or(Value::Null, |d| d["next_cursor"].clone());
    }
    assert!(cursor.is_null());
    assert_eq!(
        rows,
        [
            "a.txt-1- before",
            "a.txt:2: cedar",
            "a.txt-3- after",
            "a.txt:4: cedar",
            "a.txt-5- last"
        ]
    );
    // Explicit file search does not consult traversal globs/ignore files.
    assert_eq!(
        success(
            ObjectTool::Grep,
            json!({"path":"log/deep/c.txt","pattern":"cedar","glob":"*.md"}),
            &context
        )
        .await,
        "c.txt:1: cedar"
    );
}

#[tokio::test]
async fn discovery_resumes_native_windows_and_applies_rules_from_earlier_pages() {
    let store = Arc::new(MemoryObjects::new(450, 100_000).unwrap());
    let (_, mut ctx) = fixture();
    ctx.workspace = Some(Arc::new(
        ObjectWorkspace::new(WorkspaceRef::new("memory", "large").unwrap(), store.clone()).unwrap(),
    ));
    for n in 0..350 {
        store
            .put(
                &format!("nested/file{n:03}.txt"),
                if n == 349 {
                    b"before\nneedle\nafter".to_vec()
                } else {
                    b"hay".to_vec()
                },
                ctx.cancellation.clone(),
            )
            .await
            .unwrap();
    }
    for (k, v) in [(".ignore", "omit/"), ("omit/late", "needle")] {
        store
            .put(k, v.as_bytes().to_vec(), ctx.cancellation.clone())
            .await
            .unwrap();
    }
    for (tool, mut args, expected) in [
        (
            ObjectTool::Grep,
            json!({"pattern":"needle","context":1}),
            vec![
                "nested/file349.txt-1- before",
                "nested/file349.txt:2: needle",
                "nested/file349.txt-3- after",
            ],
        ),
        (
            ObjectTool::Ls,
            json!({"all":false}),
            vec!["nested/", "omit/"],
        ),
        (
            ObjectTool::Find,
            json!({"pattern":"nested"}),
            vec!["nested/"],
        ),
    ] {
        let mut rows = Vec::new();
        let mut cursors = std::collections::HashSet::new();
        loop {
            let out = tool.execute(args.clone(), &ctx).await.unwrap();
            assert!(!out.is_error, "{:?}", out.content);
            let [ContentBlock::Text { text }] = out.content.as_slice() else {
                panic!()
            };
            rows.extend(
                text.lines()
                    .filter(|s| {
                        !s.is_empty()
                            && !s.starts_with('[')
                            && *s != "No files found"
                            && *s != "No matches found"
                            && *s != "(empty directory)"
                    })
                    .map(str::to_owned),
            );
            let Some(cursor) = out.details.as_ref().and_then(|v| v["next_cursor"].as_str()) else {
                break;
            };
            assert!(cursors.insert(cursor.to_owned()) && cursors.len() < 10);
            if matches!(tool, ObjectTool::Grep) {
                assert!(text.contains("Search not finished"));
            }
            args["cursor"] = json!(cursor);
        }
        assert!(cursors.len() >= 2);
        assert_eq!(rows, expected);
    }
}

#[tokio::test]
async fn hidden_search_honors_repo_excludes_with_local_override_precedence() {
    let (store, context) = fixture();
    for (key, text) in [
        (".git/info/exclude", "skip.txt\nkeep.txt\n"),
        (".git/logs/git.txt", "cedar\n"),
        (".gitignore", "!keep.txt\n"),
        ("keep.txt", "cedar\n"),
        ("skip.txt", "cedar\n"),
    ] {
        store
            .put(key, text.as_bytes().to_vec(), context.cancellation.clone())
            .await
            .unwrap();
    }
    assert_eq!(
        success(ObjectTool::Find, json!({"pattern":"*.txt"}), &context).await,
        ".git/logs/git.txt\nkeep.txt"
    );
    assert_eq!(
        success(ObjectTool::Grep, json!({"pattern":"cedar"}), &context).await,
        ".git/logs/git.txt:1: cedar\nkeep.txt:1: cedar"
    );
    assert_eq!(
        success(
            ObjectTool::Grep,
            json!({"pattern":"cedar", "glob":"*.txt"}),
            &context
        )
        .await,
        ".git/logs/git.txt:1: cedar\nkeep.txt:1: cedar\nskip.txt:1: cedar"
    );
}

#[tokio::test]
async fn grep_cursor_preserves_rg_path_walk_order_across_sibling_names() {
    let (store, context) = fixture();
    for key in ["a.txt", "a-sibling.txt", "a/first.txt"] {
        store
            .put(key, b"cedar\n".to_vec(), context.cancellation.clone())
            .await
            .unwrap();
    }
    let mut cursor = Value::Null;
    for expected in [
        "a/first.txt:1: cedar",
        "a-sibling.txt:1: cedar",
        "a.txt:1: cedar",
    ] {
        let output = ObjectTool::Grep
            .execute(
                json!({"pattern":"cedar", "limit":1, "cursor":cursor}),
                &context,
            )
            .await
            .unwrap();
        assert!(!output.is_error, "{:?}", output.content);
        let [ContentBlock::Text { text }] = output.content.as_slice() else {
            panic!("expected text");
        };
        assert_eq!(text.lines().next(), Some(expected));
        cursor = output
            .details
            .map_or(Value::Null, |d| d["next_cursor"].clone());
    }
    assert!(cursor.is_null());
}

#[tokio::test]
async fn late_binary_bytes_do_not_leak_tentative_grep_rows_or_cursors() {
    let (store, context) = fixture();
    let mut binary = b"cedar\ncedar\n".to_vec();
    binary.resize(rusty_bot_objects::MAX_CHUNK_BYTES + 1, b'x');
    binary.push(0);
    store
        .put("a.bin", binary, context.cancellation.clone())
        .await
        .unwrap();
    store
        .put("b.txt", b"cedar".to_vec(), context.cancellation.clone())
        .await
        .unwrap();
    let output = ObjectTool::Grep
        .execute(json!({"pattern":"cedar","limit":1}), &context)
        .await
        .unwrap();
    assert!(!output.is_error);
    assert_eq!(output.content, vec![ContentBlock::text("b.txt:1: cedar")]);
    assert!(output.details.is_none());
}

#[tokio::test]
async fn logical_file_paths_create_prefixes_without_aliasing_opaque_keys() {
    let (store, context) = fixture();
    store
        .put(
            "logs/../literal",
            b"opaque".to_vec(),
            context.cancellation.clone(),
        )
        .await
        .unwrap();
    assert!(
        run(
            ObjectTool::Write,
            json!({"path":"logs/../literal","content":"no"}),
            &context
        )
        .await
        .0
    );
    assert_eq!(
        store
            .get("logs/../literal", 20, context.cancellation.clone())
            .await
            .unwrap(),
        b"opaque"
    );
    let key = "logs/sub/file.txt";
    assert_eq!(
        success(
            ObjectTool::Write,
            json!({"path":"/logs/./sub/file.txt","content":"one\r\nold cedar\r\n"}),
            &context
        )
        .await,
        "Successfully wrote to /logs/./sub/file.txt"
    );
    assert_eq!(
        success(ObjectTool::Read, json!({"path":key,"limit":1}), &context).await,
        "one\r\n\n[2 more lines in file. Use offset=2 to continue.]"
    );
    assert!(success(
        ObjectTool::Edit,
        json!({"path":key,"old_text":"old cedar","new_text":"new cedar"}),
        &context
    )
    .await
    .contains("Successfully replaced"));
    assert_eq!(
        store
            .get(key, 100, context.cancellation.clone())
            .await
            .unwrap(),
        b"one\r\nnew cedar\r\n"
    );
    assert_eq!(
        success(ObjectTool::Ls, json!({"path":"logs"}), &context).await,
        "sub/"
    );
    assert!(
        run(
            ObjectTool::Write,
            json!({"path":"logs/sub","content":"cannot overwrite a directory"}),
            &context
        )
        .await
        .0
    );
    store
        .put(
            "opaque/../leaf",
            b"literal".to_vec(),
            context.cancellation.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        success(
            ObjectTool::Write,
            json!({"path":"opaque","content":"not a directory"}),
            &context
        )
        .await,
        "Successfully wrote to opaque"
    );
    assert_eq!(
        store
            .get("opaque/../leaf", 20, context.cancellation.clone())
            .await
            .unwrap(),
        b"literal"
    );
}

#[tokio::test]
async fn write_and_edit_can_use_the_backends_capacity_above_twenty_mib() {
    let (store, context) = fixture_with_capacity(24 * 1024 * 1024);
    let suffix = "x".repeat(21 * 1024 * 1024);
    let bytes = suffix.len() + 7;
    success(
        ObjectTool::Write,
        json!({"path":"large.txt", "content":format!("before\n{suffix}")}),
        &context,
    )
    .await;
    success(
        ObjectTool::Edit,
        json!({"path":"large.txt", "oldText":"before", "newText":"after!"}),
        &context,
    )
    .await;
    let edited = store
        .get("large.txt", bytes, context.cancellation.clone())
        .await
        .unwrap();
    assert_eq!(&edited[..7], b"after!\n");
    assert_eq!(&edited[7..], suffix.as_bytes());
}

#[tokio::test]
async fn ambiguous_replacements_are_refused_and_workspace_free_calls_do_not_run() {
    let (store, mut context) = fixture();
    store
        .put("key", b"aa and aa".to_vec(), context.cancellation.clone())
        .await
        .unwrap();
    assert!(
        run(
            ObjectTool::Edit,
            json!({"path":"key","old_text":"aa","new_text":"b"}),
            &context
        )
        .await
        .0
    );
    assert_eq!(
        store
            .get("key", 20, context.cancellation.clone())
            .await
            .unwrap(),
        b"aa and aa"
    );
    context.workspace = None;
    assert!(matches!(
        ObjectTool::Ls.execute(json!({}), &context).await,
        Err(ToolError::Failed)
    ));
}

#[cfg(feature = "eval")]
#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn eval_tool_uses_its_workspace_and_returns_a_bounded_json_result() {
    let (store, mut context) = fixture();
    store
        .put(
            "input",
            b"cedar\nelm\n".to_vec(),
            context.cancellation.clone(),
        )
        .await
        .unwrap();
    let path = std::env::var_os("OBJECT_EVAL_GUEST").expect("set OBJECT_EVAL_GUEST");
    let guest = std::fs::read(path).unwrap();
    let evaluator = JsEvaluator::new(&guest, EvalPolicy::default()).unwrap();
    let tool = EvalTool::new(Arc::new(evaluator));
    let spec = tool.spec();
    assert_eq!(spec.name, "eval");
    assert!(spec.description.contains("objectFs.readdir"));
    assert!(spec.description.contains("`readFile(path)` for a Buffer"));
    assert!(!spec.description.contains("objects."));
    assert!(!spec.description.contains("publish("));
    assert!(jsonschema::validator_for(&spec.parameters).is_ok());
    assert_eq!(
        tool.workspace_requirement(),
        WorkspaceRequirement::ObjectStorage
    );
    let args = json!({
        "source": "await objectFs.copyFile(input, '/scratch/local'); return {text:await objectFs.readFile('/scratch/local', 'utf8'), legacy:typeof objects, publish:typeof publish};",
        "input": "input"
    });
    let output = tool.execute(args.clone(), &context).await.unwrap();
    assert!(!output.is_error);
    let [ContentBlock::Text { text }] = output.content.as_slice() else {
        panic!("expected a JSON text result");
    };
    assert_eq!(
        serde_json::from_str::<Value>(text).unwrap(),
        json!({"value":{"text":"cedar\nelm\n","legacy":"undefined","publish":"undefined"},"published":null})
    );
    store
        .put("binary", vec![0, 255, 10], context.cancellation.clone())
        .await
        .unwrap();
    let binary = tool
        .execute(
            json!({
                "source": "const data = await objectFs.readFile(input); return [Buffer.isBuffer(data), data.toString('hex')];",
                "input": "binary"
            }),
            &context,
        )
        .await
        .unwrap();
    assert!(!binary.is_error);
    let [ContentBlock::Text { text }] = binary.content.as_slice() else {
        panic!("expected a JSON text result");
    };
    assert_eq!(
        serde_json::from_str::<Value>(text).unwrap(),
        json!({"value":[true,"00ff0a"],"published":null})
    );
    context.workspace = None;
    assert!(tool.execute(args, &context).await.unwrap().is_error);
}

#[cfg(feature = "eval")]
#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn eval_tool_previews_large_results_but_keeps_the_full_json_in_details() {
    use crate::eval::{EvalPolicy, EvalTool, JsEvaluator};
    let guest = std::fs::read(std::env::var_os("OBJECT_EVAL_GUEST").unwrap()).unwrap();
    let evaluator = JsEvaluator::new(&guest, EvalPolicy::default()).unwrap();
    let tool = EvalTool::new(Arc::new(evaluator));
    let (_, context) = fixture();
    let data = "🌲é".repeat(16 * 1024);
    let output = tool
        .execute(json!({"source":"return input;", "input": &data}), &context)
        .await
        .unwrap();
    assert!(!output.is_error);
    let [ContentBlock::Text { text }] = output.content.as_slice() else {
        panic!("expected a text preview");
    };
    let preview: Value = serde_json::from_str(text).unwrap();
    assert_eq!(preview["truncated"], true);
    assert!(preview["preview"].as_str().unwrap().len() < data.len());
    assert_eq!(
        output.details.unwrap()["eval_result"],
        json!({"value": data, "published":null})
    );
}

#[cfg(feature = "eval")]
#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn eval_tool_advertises_and_executes_only_its_registered_helpers() {
    struct SizeOf;

    #[async_trait::async_trait]
    impl EvalFunction for SizeOf {
        fn spec(&self) -> EvalFunctionSpec {
            EvalFunctionSpec {
                name: "sizeOf".into(),
                description: "Pass one file path and get its byte count".into(),
                revision: "1".into(),
            }
        }

        async fn call(
            &self,
            args: Vec<Value>,
            ctx: &mut EvalFunctionContext<'_>,
        ) -> Result<Value, EvalFunctionError> {
            let [Value::String(path)] = args.as_slice() else {
                return Err(EvalFunctionError::InvalidArguments);
            };
            Ok(json!(ctx.read_file(path).await?.len()))
        }
    }

    let (store, context) = fixture();
    store
        .put("file", vec![0, 255, 10], context.cancellation.clone())
        .await
        .unwrap();
    let path = std::env::var_os("OBJECT_EVAL_GUEST").expect("set OBJECT_EVAL_GUEST");
    let guest = std::fs::read(path).unwrap();
    let baseline = EvalTool::new(Arc::new(
        JsEvaluator::new(&guest, EvalPolicy::default()).unwrap(),
    ));
    let evaluator = JsEvaluator::new(&guest, EvalPolicy::default())
        .unwrap()
        .with_functions(vec![Arc::new(SizeOf)])
        .unwrap();
    let tool = EvalTool::new(Arc::new(evaluator));
    let spec = tool.spec();
    assert_eq!(spec.parameters, baseline.spec().parameters);
    assert_ne!(tool.version(), baseline.version());
    assert!(spec.description.contains("await functions.sizeOf(...)"));
    assert!(spec
        .description
        .contains("one file path and get its byte count"));
    assert!(!baseline.spec().description.contains("functions.sizeOf"));
    let output = tool
        .execute(
            json!({
                "source": "return [await functions.sizeOf(input), typeof functions.read];",
                "input": "file"
            }),
            &context,
        )
        .await
        .unwrap();
    assert!(!output.is_error, "{:?}", output.content);
    let [ContentBlock::Text { text }] = output.content.as_slice() else {
        panic!("expected a JSON text result");
    };
    assert_eq!(
        serde_json::from_str::<Value>(text).unwrap(),
        json!({"value":[3,"undefined"],"published":null})
    );
}
