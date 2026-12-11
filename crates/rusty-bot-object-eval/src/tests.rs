use super::*;
use rusty_bot_objects::{MemoryObjects, ObjectStorage};
use serde_json::json;
use std::sync::Arc;

#[path = "function_tests.rs"]
mod functions;
#[path = "guest_tests.rs"]
mod guest;
#[path = "node_compat_tests.rs"]
mod node_compat;
#[path = "fs_guest_tests.rs"]
mod object_fs;
#[cfg(unix)]
#[path = "skill_tests.rs"]
mod portable_skills;

fn evaluator(wat: &str, policy: EvalPolicy) -> JsEvaluator {
    JsEvaluator::new(&wat::parse_str(wat).unwrap(), policy).unwrap()
}

fn memory() -> Arc<MemoryObjects> {
    Arc::new(MemoryObjects::new(32, 1024 * 1024).unwrap())
}

const COUNTER: &str = r#"(module
    (import "object_eval_v2" "result" (func $result (param i32 i32) (result i32)))
    (memory (export "memory") 1)
    (data (i32.const 1) "0")
    (func (export "run") (result i32)
        i32.const 1
        i32.const 1
        i32.load8_u
        i32.const 1
        i32.add
        i32.store8
        i32.const 1
        i32.const 1
        call $result))"#;

const LOOP: &str = r#"(module
    (memory (export "memory") 1)
    (func (export "run") (result i32) (loop $again br $again) i32.const 1))"#;

fn packet(data: &str) -> String {
    use std::fmt::Write;
    data.bytes().fold(String::new(), |mut text, byte| {
        write!(text, "\\{byte:02x}").unwrap();
        text
    })
}

fn request_module(data: &str, count: u32) -> String {
    // Put the packet on page zero and reserve page one for the host response.
    format!(
        r#"(module
        (import "object_eval_v2" "request" (func $request (param i32 i32 i32 i32) (result i32)))
        (import "object_eval_v2" "result" (func $result (param i32 i32) (result i32)))
        (memory (export "memory") 2)
        (data (i32.const 0) "{packet}")
        (func (export "run") (result i32) (local $calls i32) (local $size i32)
            (loop $requests
                i32.const 0 i32.const {length} i32.const 65536 i32.const 65536
                call $request
                local.set $size
                local.get $calls i32.const 1 i32.add local.tee $calls
                i32.const {count} i32.lt_u br_if $requests)
            i32.const 65536 local.get $size call $result))"#,
        packet = packet(data),
        length = data.len()
    )
}

#[tokio::test]
async fn instances_are_fresh_and_policy_part_of_tool_revision() {
    let guest = evaluator(COUNTER, EvalPolicy::default());
    assert_eq!(
        guest.version(),
        evaluator(COUNTER, EvalPolicy::default()).version()
    );
    assert_ne!(
        guest.version(),
        evaluator(
            COUNTER,
            EvalPolicy {
                allow_publish: true,
                ..EvalPolicy::default()
            }
        )
        .version()
    );
    let io = Objects::new(memory());
    for _ in 0..2 {
        let result = guest
            .eval(
                "return 1",
                &json!(null),
                io.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(result.value, 1);
        assert!(result.published.is_none());
    }
}

#[test]
fn module_with_ambient_import_or_start_function_is_refused() {
    for module in [
        r#"(module (import "wasi_snapshot_preview1" "path_open" (func))
            (memory (export "memory") 1) (func (export "run") (result i32) i32.const 1))"#,
        r#"(module (func $start) (start $start)
            (memory (export "memory") 1) (func (export "run") (result i32) i32.const 1))"#,
        r#"(module (memory (export "memory") 513) (func (export "run") (result i32) i32.const 1))"#,
    ] {
        assert!(matches!(
            JsEvaluator::new(&wat::parse_str(module).unwrap(), EvalPolicy::default()),
            Err(EvalError::Configuration)
        ));
    }
}

#[test]
fn previous_guest_abi_requires_a_rebuild() {
    let previous = COUNTER.replace("object_eval_v2", "object_eval_v1");
    assert!(matches!(
        JsEvaluator::new(&wat::parse_str(previous).unwrap(), EvalPolicy::default()),
        Err(EvalError::Configuration)
    ));
}

#[tokio::test]
async fn guest_can_handle_failed_growth_without_gaining_memory() {
    let wat = r#"(module
        (import "object_eval_v2" "result" (func $result (param i32 i32) (result i32)))
        (memory (export "memory") 1)
        (data (i32.const 1) "true")
        (func (export "run") (result i32)
            i32.const 512 memory.grow i32.const -1 i32.ne
            if i32.const 2 return end
            memory.size i32.const 1 i32.ne
            if i32.const 2 return end
            i32.const 1 i32.const 4 call $result))"#;
    let result = evaluator(wat, EvalPolicy::default())
        .eval(
            "return true",
            &Value::Null,
            Objects::new(memory()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(result.value, true);
}

#[tokio::test]
async fn bounded_loop_and_oversized_input_stop_at_host_limits() {
    let guest = evaluator(
        LOOP,
        EvalPolicy {
            fuel: 100_000,
            ..EvalPolicy::default()
        },
    );
    let io = Objects::new(memory());
    let cancel = CancellationToken::new();
    assert!(matches!(
        guest
            .eval("while(true){}", &Value::Null, io.clone(), cancel.clone())
            .await,
        Err(EvalError::Fuel)
    ));
    assert!(matches!(
        guest
            .eval(
                "return input",
                &json!("x".repeat(LEGACY_INPUT_BYTES)),
                io.clone(),
                cancel.clone()
            )
            .await,
        Err(EvalError::Input)
    ));
    let oversized = "x".repeat(LEGACY_SOURCE_BYTES + 1);
    assert!(matches!(
        guest
            .eval(&oversized, &Value::Null, io.clone(), cancel.clone())
            .await,
        Err(EvalError::Input)
    ));
    cancel.cancel();
    assert!(matches!(
        guest.eval("return null", &Value::Null, io, cancel).await,
        Err(EvalError::Object(ObjectError::Cancelled))
    ));
}

#[tokio::test]
async fn v3_rejects_a_result_larger_than_the_transfer_envelope() {
    let module = format!(
        r#"(module
        (import "object_eval_v3" "result" (func $result (param i32 i32) (result i32)))
        (memory (export "memory") 257)
        (func (export "run") (result i32) i32.const 0 i32.const {} call $result))"#,
        MAX_RESULT_BYTES + 1
    );
    let guest = evaluator(&module, EvalPolicy::default());
    assert!(matches!(
        guest
            .eval(
                "return 0",
                &Value::Null,
                Objects::new(memory()),
                CancellationToken::new()
            )
            .await,
        Err(EvalError::Guest)
    ));
}

#[tokio::test]
async fn yielded_execution_observes_cancellation_and_admission_cap() {
    let policy = EvalPolicy {
        concurrent_calls: 1,
        ..EvalPolicy::default()
    };
    let guest = evaluator(LOOP, policy);
    let io = Objects::new(memory());
    let cancel = CancellationToken::new();
    let mut running = Box::pin(guest.eval("return null", &Value::Null, io.clone(), cancel.clone()));
    assert!(futures::poll!(&mut running).is_pending());
    assert!(matches!(
        guest
            .eval("return 1", &Value::Null, io, CancellationToken::new())
            .await,
        Err(EvalError::Busy)
    ));
    cancel.cancel();
    assert!(matches!(
        running.await,
        Err(EvalError::Object(ObjectError::Cancelled))
    ));
}

#[tokio::test]
async fn repeated_suspended_packets_go_to_the_scoped_backend() {
    let storage = memory();
    storage
        .put("test/input", b"pine".to_vec(), CancellationToken::new())
        .await
        .unwrap();
    let io = Objects::new(storage);
    let query = request_module(r#"{"op":"stat","path":"test/input"}"#, 1);
    let output = evaluator(&query, EvalPolicy::default())
        .eval(
            "return input",
            &Value::Null,
            io.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(output.value, json!({"value":{"size":4,"directory":false}}));

    let many = request_module(r#"{"op":"stat","path":"/"}"#, 300);
    assert_eq!(
        evaluator(&many, EvalPolicy::default())
            .eval("return null", &Value::Null, io, CancellationToken::new())
            .await
            .unwrap()
            .value,
        json!({"value":{"size":0,"directory":true}})
    );
}
