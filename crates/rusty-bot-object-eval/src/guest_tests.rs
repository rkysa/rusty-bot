use super::*;

pub(super) fn load_guest() -> Vec<u8> {
    let path = std::env::var_os("OBJECT_EVAL_GUEST")
        .expect("set OBJECT_EVAL_GUEST to the built Wasm guest");
    std::fs::read(path).unwrap()
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn quickjs_is_disposable_and_does_not_have_ambient_io() {
    let guest = JsEvaluator::new(&load_guest(), EvalPolicy::default()).unwrap();
    let io = Objects::new(memory());
    let source = r#"
        globalThis.visits = (globalThis.visits || 0) + 1;
        return {answer: await Promise.resolve(input.num + 2), visits,
                ambient: [typeof fetch, typeof process, typeof require, typeof std, typeof os]};
    "#;
    for _ in 0..2 {
        let result = guest
            .eval(
                source,
                &json!({"num":40}),
                io.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            result.value,
            json!({"answer":42,"visits":1,"ambient":["undefined","undefined","undefined","undefined","undefined"]})
        );
    }
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn quickjs_rejects_imports_after_loading_the_trusted_bindings() {
    let guest = JsEvaluator::new(&load_guest(), EvalPolicy::default()).unwrap();
    let result = guest
        .eval(
            r#"
            const ready = [typeof objectFs.stat, typeof Buffer];
            const rejected = [];
            for (const name of input) {
                try { await import(name); rejected.push(false); }
                catch (_) { rejected.push(true); }
            }
            return {ready, rejected};
            "#,
            &json!(["bindings", "files", "buffer", "node:fs/promises"]),
            Objects::new(memory()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        result.value,
        json!({"ready":["function","function"],"rejected":[true,true,true,true]})
    );
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn quickjs_functions_reuse_named_scratch_files_only_within_one_call() {
    let memory = memory();
    memory
        .put(
            "input/a.txt",
            b"cedar\r\nelm\n".to_vec(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    memory
        .put("input/b.txt", b"other".to_vec(), CancellationToken::new())
        .await
        .unwrap();
    let io = Objects::new(memory);
    let guest = JsEvaluator::new(&load_guest(), EvalPolicy::default()).unwrap();
    let source = r#"
        async function upper(path) {
            const text = await objectFs.readFile(path, 'utf8');
            const out = '/scratch/upper.txt';
            await objectFs.writeFile(out, text.toUpperCase());
            return out;
        }
        async function copy(path) {
            const out = '/scratch/copy.txt';
            await objectFs.copyFile(path, out);
            return out;
        }
        const path = await copy(await upper(input.key));
        return {path, names:await objectFs.readdir('/input'), text:await objectFs.readFile(path, 'utf8')};
    "#;
    let output = guest
        .eval(
            source,
            &json!({"key":"input/a.txt"}),
            io.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        output.value,
        json!({"path":"/scratch/copy.txt","names":["a.txt","b.txt"],"text":"CEDAR\r\nELM\n"})
    );
    assert!(output.published.is_none());
    let output = guest
        .eval(
            "try { await objectFs.open(input); } catch (e) { return e.code; }",
            &output.value["path"],
            io,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(output.value, "ENOENT");
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn quickjs_publish_is_explicit_conditional_and_after_success_only() {
    let module = load_guest();
    let memory = memory();
    let io = Objects::new(memory.clone());
    let no_publish = JsEvaluator::new(&module, EvalPolicy::default()).unwrap();
    let cancel = CancellationToken::new();
    let prefix = r#"
        await objectFs.writeFile('/scratch/result', 'cedar');
        publish('/scratch/result', 'output', {ifVersion: input.version});
    "#;
    let success = format!("{prefix} return true;");
    let input = json!({});
    assert!(matches!(
        no_publish
            .eval(&success, &input, io.clone(), cancel.clone())
            .await,
        Err(EvalError::Script)
    ));
    assert_eq!(
        memory.metadata("output", cancel.clone()).await,
        Err(ObjectError::NotFound)
    );

    let guest = JsEvaluator::new(
        &module,
        EvalPolicy {
            allow_publish: true,
            ..EvalPolicy::default()
        },
    )
    .unwrap();
    let failed = format!("{prefix} throw Error('do not publish');");
    let outcome = guest
        .eval(&failed, &input, io.clone(), cancel.clone())
        .await;
    assert!(matches!(outcome, Err(EvalError::Script)), "{outcome:?}");
    assert_eq!(
        memory.metadata("output", cancel.clone()).await,
        Err(ObjectError::NotFound)
    );

    let result = guest
        .eval(&success, &input, io.clone(), cancel.clone())
        .await
        .unwrap();
    let receipt = result.published.unwrap();
    assert_eq!(receipt.key, "output");
    assert_eq!(
        memory.get("output", 20, cancel.clone()).await.unwrap(),
        b"cedar"
    );
    assert!(matches!(
        guest
            .eval(&success, &input, io.clone(), cancel.clone())
            .await,
        Err(EvalError::Object(ObjectError::Conflict))
    ));
    let result = guest
        .eval(&success, &json!({"version": receipt.version}), io, cancel)
        .await
        .unwrap();
    assert_ne!(result.published.unwrap().version, receipt.version);
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn real_js_infinite_loop_is_stopped_by_explicit_wasm_fuel() {
    let guest = JsEvaluator::new(
        &load_guest(),
        EvalPolicy {
            fuel: 100_000_000,
            ..EvalPolicy::default()
        },
    )
    .unwrap();
    let io = Objects::new(memory());
    assert!(matches!(
        guest
            .eval(
                "while (true) {}",
                &Value::Null,
                io,
                CancellationToken::new()
            )
            .await,
        Err(EvalError::Fuel)
    ));
}
