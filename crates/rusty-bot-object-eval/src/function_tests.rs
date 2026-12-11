use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Clone, Copy)]
enum Mode {
    Echo,
    Copy,
    Large,
    Panic,
    Wait,
}

struct Helper {
    spec: EvalFunctionSpec,
    mode: Mode,
    calls: Arc<AtomicUsize>,
}

impl Helper {
    fn new(name: &str, mode: Mode) -> Self {
        Self {
            spec: EvalFunctionSpec {
                name: name.into(),
                description: "Test helper".into(),
                revision: "1".into(),
            },
            mode,
            calls: Arc::default(),
        }
    }
}

#[async_trait::async_trait]
impl EvalFunction for Helper {
    fn spec(&self) -> EvalFunctionSpec {
        self.spec.clone()
    }

    async fn call(
        &self,
        args: Vec<Value>,
        context: &mut EvalFunctionContext<'_>,
    ) -> Result<Value, EvalFunctionError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.mode {
            Mode::Echo => Ok(Value::Array(args)),
            Mode::Copy => {
                let [Value::String(from), Value::String(to)] = args.as_slice() else {
                    return Err(EvalFunctionError::InvalidArguments);
                };
                let mut bytes = context.read_file(from).await?;
                bytes.make_ascii_uppercase();
                context.write_scratch_file(to, &bytes).await?;
                Ok(json!(to))
            }
            Mode::Large => Ok(json!("x".repeat(MAX_EXCHANGE_BYTES))),
            Mode::Panic => panic!("internal test function panic"),
            Mode::Wait => std::future::pending().await,
        }
    }
}

fn advertised(wat: &str) -> String {
    format!(
        "{} (func (export \"object_eval_functions_v1\")))",
        wat.trim_end().strip_suffix(')').unwrap()
    )
}

fn registration_error(functions: Vec<Arc<dyn EvalFunction>>) -> EvalFunctionRegistrationError {
    evaluator(&advertised(COUNTER), EvalPolicy::default())
        .with_functions(functions)
        .err()
        .expect("expected a registration error")
}

#[test]
fn registry_rejects_reserved_names_and_duplicates_without_a_count_quota() {
    for name in [
        "",
        "has.dot",
        "a-b",
        "1a",
        "ř",
        "then",
        "__proto__",
        "constructor",
        "prototype",
        &"x".repeat(65),
    ] {
        assert_eq!(
            registration_error(vec![Arc::new(Helper::new(name, Mode::Echo))]),
            EvalFunctionRegistrationError::InvalidName,
            "{name}"
        );
    }
    assert_eq!(
        registration_error(vec![
            Arc::new(Helper::new("echo", Mode::Echo)),
            Arc::new(Helper::new("echo", Mode::Echo)),
        ]),
        EvalFunctionRegistrationError::DuplicateName("echo".into())
    );
    let mut description = Helper::new("echo", Mode::Echo);
    description.spec.description = "line\nbreak".into();
    let mut revision = Helper::new("echo", Mode::Echo);
    revision.spec.revision.clear();
    for invalid in [description, revision] {
        assert_eq!(
            registration_error(vec![Arc::new(invalid)]),
            EvalFunctionRegistrationError::InvalidMetadata("echo".into())
        );
    }
    let many = (0..17)
        .map(|i| Arc::new(Helper::new(&format!("fn{i}"), Mode::Echo)) as Arc<dyn EvalFunction>);
    assert_eq!(
        FunctionRegistry::new(many.collect()).unwrap().specs().len(),
        17
    );
}

#[test]
fn registry_is_opt_in_bound_to_guest_support_and_versioned() {
    assert_eq!(
        evaluator(COUNTER, EvalPolicy::default())
            .with_functions(vec![Arc::new(Helper::new("echo", Mode::Echo))])
            .err(),
        Some(EvalFunctionRegistrationError::UnsupportedGuest)
    );
    let wasm = advertised(COUNTER);
    let fresh = || evaluator(&wasm, EvalPolicy::default());
    let a: Arc<dyn EvalFunction> = Arc::new(Helper::new("alpha", Mode::Echo));
    let b: Arc<dyn EvalFunction> = Arc::new(Helper::new("beta", Mode::Echo));
    let first = fresh().with_functions(vec![b.clone(), a.clone()]).unwrap();
    let second = fresh().with_functions(vec![a, b.clone()]).unwrap();
    assert_eq!(first.version(), second.version());
    assert_eq!(
        first
            .function_specs()
            .map(|s| s.name.as_str())
            .collect::<Vec<_>>(),
        ["alpha", "beta"]
    );
    let mut updated = Helper::new("alpha", Mode::Echo);
    updated.spec.revision = "2".into();
    let updated = fresh().with_functions(vec![Arc::new(updated), b]).unwrap();
    assert_ne!(first.version(), updated.version());
    let removed = first.with_functions(vec![]).unwrap();
    assert_eq!(removed.function_specs().len(), 0);
    assert_eq!(removed.version(), fresh().version());
}

fn packet_evaluator(packet: Value, function: Arc<dyn EvalFunction>) -> JsEvaluator {
    evaluator(
        &advertised(&request_module(&packet.to_string(), 1)),
        EvalPolicy::default(),
    )
    .with_functions(vec![function])
    .unwrap()
}

async fn run(evaluator: &JsEvaluator) -> Result<EvalOutput, EvalError> {
    evaluator
        .eval(
            "return null;",
            &Value::Null,
            Objects::new(memory()),
            CancellationToken::new(),
        )
        .await
}

#[tokio::test]
async fn function_dispatch_checks_names_and_packet_shape_before_calling() {
    let helper = Arc::new(Helper::new("echo", Mode::Echo));
    for (packet, code) in [
        (
            json!({"op":"call_function","name":"constructor","args":[]}),
            "ERR_EVAL_FUNCTION_NOT_FOUND",
        ),
        (
            json!({"op":"call_function","name":"echo","args":[],"other":true}),
            "EINVAL",
        ),
    ] {
        let evaluator = packet_evaluator(packet, helper.clone());
        assert_eq!(run(&evaluator).await.unwrap().value["code"], code);
    }
    assert_eq!(helper.calls.load(Ordering::SeqCst), 0);
    let args = json!((0..20)
        .map(|n| json!({"nested":[n,true,null,"cedar"]}))
        .collect::<Vec<_>>());
    let echo = packet_evaluator(
        json!({"op":"call_function","name":"echo","args":args}),
        helper.clone(),
    );
    assert_eq!(run(&echo).await.unwrap().value, json!({"value":args}));
    assert_eq!(helper.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn large_callback_result_and_panic_abort_evaluation() {
    for (mode, expected) in [
        (Mode::Large, "eval exceeded its bridge limit"),
        (Mode::Panic, "a registered eval function panicked"),
    ] {
        let evaluator = packet_evaluator(
            json!({"op":"call_function","name":"test","args":[]}),
            Arc::new(Helper::new("test", mode)),
        );
        assert_eq!(run(&evaluator).await.unwrap_err().to_string(), expected);
    }
}

#[tokio::test]
async fn pending_callback_observes_the_eval_cancellation_and_deadline() {
    let packet = r#"{"op":"call_function","name":"wait","args":[]}"#;
    let helper = Arc::new(Helper::new("wait", Mode::Wait));
    let configured = packet_evaluator(serde_json::from_str(packet).unwrap(), helper.clone());
    let cancel = CancellationToken::new();
    let mut future = Box::pin(configured.eval(
        "return null;",
        &Value::Null,
        Objects::new(memory()),
        cancel.clone(),
    ));
    assert!(futures::poll!(&mut future).is_pending());
    assert_eq!(helper.calls.load(Ordering::SeqCst), 1);
    cancel.cancel();
    assert!(matches!(
        future.await,
        Err(EvalError::Object(ObjectError::Cancelled))
    ));

    let evaluator = evaluator(
        &advertised(&request_module(packet, 1)),
        EvalPolicy {
            wall_time: Duration::from_millis(100),
            ..EvalPolicy::default()
        },
    )
    .with_functions(vec![helper])
    .unwrap();
    assert!(matches!(
        run(&evaluator).await,
        Err(EvalError::Object(ObjectError::Timeout))
    ));
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn large_source_input_output_and_helper_messages_are_lossless() {
    let helper = Arc::new(Helper::new("echo", Mode::Echo));
    let evaluator = JsEvaluator::new(&guest::load_guest(), EvalPolicy::default())
        .unwrap()
        .with_functions(vec![helper.clone()])
        .unwrap();
    let source = format!("/*{}*/\n for (let i=0; i<300; i++) {{ await objectFs.stat('/'); }}\n return await functions.echo(input, 'cedar');", "x".repeat(36 * 1024));
    let data = "α🦀".repeat(16 * 1024); // 96 KiB, including non-BMP characters.
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        evaluator.eval(
            &source,
            &json!(data),
            Objects::new(memory()),
            CancellationToken::new(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.value, json!([data, "cedar"]));
    assert_eq!(helper.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
#[ignore = "requires the locally built guest; set OBJECT_EVAL_GUEST"]
async fn registered_helpers_chain_through_script_scratch_without_storage_mutation() {
    let guest = guest::load_guest();
    let evaluator = JsEvaluator::new(&guest, EvalPolicy::default())
        .unwrap()
        .with_functions(vec![Arc::new(Helper::new("upperCopy", Mode::Copy))])
        .unwrap();
    let store = memory();
    let cancel = CancellationToken::new();
    store
        .put("sample.txt", b"cedar\n".to_vec(), cancel.clone())
        .await
        .unwrap();
    let io = Objects::new(store.clone());
    let output = evaluator
        .eval(
            r#"
        const first = await functions.upperCopy(input, '/scratch/first');
        const second = await functions.upperCopy(first, '/scratch/second');
        return {text: await objectFs.readFile(second, 'utf8'),
                names: Object.keys(functions), frozen: Object.isFrozen(functions),
                unregistered: typeof functions.bash, proto: Object.getPrototypeOf(functions),
                global: typeof globalThis.functions, publish: typeof publish};
    "#,
            &json!("sample.txt"),
            io.clone(),
            cancel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        output.value,
        json!({"text":"CEDAR\n","names":["upperCopy"],"frozen":true,
        "unregistered":"undefined", "proto":null,"global":"undefined","publish":"undefined"})
    );
    assert!(output.published.is_none());
    let output = evaluator
        .eval(
            r#"
        const codes = [];
        for (const args of [[input, '/sample.txt'], ['../sample.txt', '/scratch/local'],
                             ['/scratch/second', '/scratch/local'], [input]]) {
            try { await functions.upperCopy(...args); codes.push('accepted'); }
            catch (error) { codes.push(error.code); }
        }
        return codes;
    "#,
            &json!("sample.txt"),
            io,
            cancel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(output.value, json!(["EROFS", "EINVAL", "ENOENT", "EINVAL"]));
    assert_eq!(
        store.get("sample.txt", 10, cancel).await.unwrap(),
        b"cedar\n"
    );
}
