//! Opt-in eval smoke using the same disposable servers as the file-tool check.
use super::*;
use rusty_bot_object_tools::{
    EvalFunction, EvalFunctionContext, EvalFunctionError, EvalFunctionSpec, EvalPolicy, EvalTool,
    JsEvaluator,
};
use sha2::{Digest, Sha256};

const SOURCE_KEY: &str = "notes/seed.bin";
const OUTPUT_KEY: &str = "notes/result.bin";
const SOURCE_BYTES: &[u8] = b"cedar\0\xff\n";
const OUTPUT_BYTES: &[u8] = b"CEDAR\0\xff\nchecked\n";
const COMPLETE: &str = "local eval round trip complete";
const LARGE_RETURN_REPEATS: usize = 4096;

enum Transform {
    Uppercase,
    AddTag,
}

#[async_trait]
impl EvalFunction for Transform {
    fn spec(&self) -> EvalFunctionSpec {
        let (name, description) = match self {
            Self::Uppercase => ("uppercase", "Uppercase ASCII bytes into a scratch file"),
            Self::AddTag => ("addTag", "Append a checked tag into a scratch file"),
        };
        EvalFunctionSpec {
            name: name.into(),
            description: description.into(),
            revision: "1".into(),
        }
    }

    async fn call(
        &self,
        args: Vec<Value>,
        context: &mut EvalFunctionContext<'_>,
    ) -> Result<Value, EvalFunctionError> {
        let [Value::String(input), Value::String(output)] = args.as_slice() else {
            return Err(EvalFunctionError::InvalidArguments);
        };
        let mut bytes = context.read_file(input).await?;
        match self {
            Self::Uppercase => bytes.make_ascii_uppercase(),
            Self::AddTag => bytes.extend_from_slice(b"checked\n"),
        }
        context.write_scratch_file(output, &bytes).await?;
        Ok(json!(output))
    }
}

fn eval_steps() -> [Value; 3] {
    [
        json!({
            "source": r#"
                const first = await functions.uppercase(input.source, '/scratch/uppercase.bin');
                const result = await functions.addTag(first, '/scratch/tagged.bin');
                let overwrite;
                try { await functions.addTag(first, input.source); }
                catch (error) { overwrite = error.code; }
                publish(result, input.output);
                return {
                    helpers: Object.keys(functions), ordinaryTool: typeof functions.read,
                    size: (await objectFs.stat(result)).size, overwrite,
                };
            "#,
            "input": {"source": SOURCE_KEY, "output": OUTPUT_KEY}
        }),
        json!({
            "source": r#"
                let scratch;
                try { await objectFs.stat('/scratch/tagged.bin'); }
                catch (error) { scratch = error.code; }
                const bytes = await objectFs.readFile(input);
                return {scratch, binary: Buffer.isBuffer(bytes), hex: bytes.toString('hex')};
            "#,
            "input": OUTPUT_KEY
        }),
        json!({
            "source": "const bytes = await objectFs.readFile(input.key); return bytes.toString('hex').repeat(input.repeats);",
            "input": {"key": OUTPUT_KEY, "repeats": LARGE_RETURN_REPEATS}
        }),
    ]
}

fn eval_message(request: &GenerationRequest) -> Result<ConversationMessage, ModelError> {
    let spec = request.tools.iter().find(|spec| spec.name == "eval");
    if !spec.is_some_and(|spec| {
        spec.parameters["properties"]["source"]["type"] == "string"
            && spec.description.contains("await functions.uppercase(...)")
            && spec.description.contains("await functions.addTag(...)")
    }) || !request.tools.iter().any(|spec| spec.name == "read")
        || request
            .tools
            .iter()
            .any(|spec| matches!(spec.name.as_str(), "uppercase" | "addTag"))
    {
        return Err(ModelError::protocol(
            "generation request did not advertise the expected eval registry",
        ));
    }
    let index = tool_call_count(request);
    Ok(match eval_steps().get(index) {
        Some(arguments) => ConversationMessage::Assistant {
            content: vec![ContentBlock::ToolCall {
                call: ToolInvocation {
                    id: format!("eval-{index}"),
                    name: "eval".into(),
                    arguments: arguments.clone(),
                },
            }],
        },
        None if index == eval_steps().len() => ConversationMessage::assistant(COMPLETE),
        None => return Err(ModelError::protocol("unexpected extra eval tool call")),
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "starts isolated local Temporal and MinIO; also needs OBJECT_EVAL_GUEST"]
async fn local_minio_and_temporal_registered_eval_round_trip() {
    timeout(Duration::from_secs(90), async {
        let guest_path = std::env::var_os("OBJECT_EVAL_GUEST").expect("set OBJECT_EVAL_GUEST");
        let guest = std::fs::read(guest_path).expect("read built eval guest");
        let evaluator = JsEvaluator::new(
            &guest,
            EvalPolicy {
                allow_publish: true,
                ..EvalPolicy::default()
            },
        )
        .unwrap()
        .with_functions(vec![Arc::new(Transform::Uppercase), Arc::new(Transform::AddTag)])
        .unwrap();
        let mut tools = object_tools();
        tools.push(Arc::new(EvalTool::new(Arc::new(evaluator))));

        let minio = Minio::start().await;
        let store = minio.store("eval");
        let cancel = CancellationToken::new();
        store.put(SOURCE_KEY, SOURCE_BYTES.to_vec(), cancel.clone()).await.unwrap();
        let reference = WorkspaceRef::new("minio-test", "eval").unwrap();
        let workspace = ObjectWorkspace::new(reference.clone(), store.clone()).unwrap();
        let binding =
            WorkspaceBinding::new(reference, Arc::new(FixedWorkspace(Arc::new(workspace)))).unwrap();
        let storage = Arc::new(MemorySessionStorage::default());
        let label = format!("s3-eval-test-{}", uuid::Uuid::new_v4());
        let (_server, engine) = start_temporal(
            &label,
            Arc::new(ScriptedProvider(eval_message)),
            storage.clone(),
        )
        .await;
        let engine = engine.with_workspace(binding).unwrap().with_tools(tools).unwrap();
        let session = session_started(&engine, label).await;
        engine
            .run_until(async {
                let outcome = session
                    .send_request("exercise".into(), "run local eval registration fixture".into())
                    .await
                    .unwrap();
                let state = storage.read(session.id()).await.unwrap();
                assert_eq!(state.turns.len(), 1);
                let calls = &state.turns[0].steps;
                assert_eq!(calls.len(), 2 * eval_steps().len(), "expected every tool call/result pair: {outcome:?}");
                let mut results = Vec::new();
                for (index, arguments) in eval_steps().into_iter().enumerate() {
                    let call = calls[index * 2].message.tool_calls().next().unwrap();
                    assert_eq!(call.name, "eval");
                    assert_eq!(call.id, format!("eval-{index}"));
                    assert_eq!(call.arguments, arguments);
                    let ConversationMessage::Tool { name, call_id, content, is_error } = &calls[index * 2 + 1].message else {
                        panic!("expected a recorded eval tool result");
                    };
                    assert_eq!(name, "eval");
                    assert_eq!(call_id, &call.id);
                    assert!(!is_error, "eval step {index} failed: {content:?}");
                    let [ContentBlock::Text { text }] = content.as_slice() else {
                        panic!("expected one JSON text block");
                    };
                    results.push(serde_json::from_str::<Value>(text).unwrap());
                }
                assert_eq!(outcome, TurnResult::Completed(COMPLETE.into()));
                let stored = store.metadata(OUTPUT_KEY, cancel.clone()).await.unwrap();
                assert_eq!(stored.size, OUTPUT_BYTES.len() as u64);
                assert!(stored.version.is_some());
                // MinIO supplies its default content type on HEAD. The PUT
                // receipt records the requested type (none) and its ETag.
                assert_eq!(results[0], json!({
                    "value": {"helpers":["addTag","uppercase"], "ordinaryTool":"undefined",
                              "size": OUTPUT_BYTES.len(), "overwrite":"EROFS"},
                    "published": {"key": OUTPUT_KEY, "size": OUTPUT_BYTES.len(),
                                  "version": stored.version, "content_type": null}
                }));
                let hex: String = OUTPUT_BYTES.iter().map(|byte| format!("{byte:02x}")).collect();
                assert_eq!(results[1], json!({
                    "value": {"scratch":"ENOENT", "binary":true, "hex":hex},
                    "published": null
                }));
                assert_eq!(results[2]["truncated"], true);
                assert!(results[2]["preview"].as_str().unwrap().len() < 50 * 1024);
                let history = session.history().await.unwrap();
                history.validate_complete().unwrap();
                let large = history.entries.iter().find(|entry| matches!(
                    &entry.message, ConversationMessage::Tool { call_id, .. } if call_id == "eval-2"
                )).unwrap();
                assert_eq!(large.metadata["tool_details"]["eval_result"],
                           json!({"value":hex.repeat(LARGE_RETURN_REPEATS), "published":null}));
                session.close().await.unwrap();
                assert_eq!(session.execution_status().await.unwrap(), ExecutionStatus::Completed);
            })
            .await
            .unwrap();
        let original = store.get(SOURCE_KEY, SOURCE_BYTES.len(), cancel.clone()).await.unwrap();
        assert_eq!(original, SOURCE_BYTES);
        let published = store.get(OUTPUT_KEY, OUTPUT_BYTES.len(), cancel.clone()).await.unwrap();
        assert_eq!(published, OUTPUT_BYTES);
        assert_eq!(store.list("", 3, cancel).await.unwrap(), [OUTPUT_KEY, SOURCE_KEY]);
        println!(
            "registered helpers advertised; large result and preview verified; scratch expired; {} MinIO bytes verified (sha256 {:x})",
            published.len(), Sha256::digest(&published),
        );
    })
    .await
    .expect("bounded local eval integration");
}
