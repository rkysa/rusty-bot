//! Run the same bounded scripts against real Node fs/promises and the Wasm guest.
use super::guest::load_guest;
use super::*;
use std::path::PathBuf;
use tokio::process::Command;

const INPUT_PATH: &str = "input/raw";
const INPUT: &[u8] = b"\x00\xff\xef\xbb\xbfa\xe2\x82b\xfb\xff";

async fn node_reference(script: &str) -> Value {
    let node = std::env::var_os("OBJECT_EVAL_NODE")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .expect("set OBJECT_EVAL_NODE to the absolute path of a local Node.js executable");
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("input")).unwrap();
    std::fs::create_dir(root.path().join("scratch")).unwrap();
    std::fs::write(root.path().join(INPUT_PATH), INPUT).unwrap();
    let command = format!(
        "const fs = require('node:fs/promises');\n(async (objectFs, input) => {{\n'use strict';\n{script}\n}})(fs, {}).then(result => process.stdout.write(JSON.stringify(result)));",
        json!(INPUT_PATH),
    );
    let output = tokio::time::timeout(
        Duration::from_secs(5),
        Command::new(node)
            .current_dir(root.path())
            .env_clear()
            .args(["--unhandled-rejections=strict", "-e", &command])
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("Node reference timed out")
    .expect("could not run Node reference");
    assert!(
        output.status.success(),
        "Node reference failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("Node reference did not return JSON")
}

async fn guest_result(script: &str, policy: EvalPolicy) -> Value {
    let store = memory();
    let cancel = CancellationToken::new();
    store
        .put(INPUT_PATH, INPUT.to_vec(), cancel.clone())
        .await
        .unwrap();
    let result = JsEvaluator::new(&load_guest(), policy)
        .unwrap()
        .eval(script, &json!(INPUT_PATH), Objects::new(store), cancel)
        .await
        .unwrap();
    assert!(result.published.is_none());
    result.value
}

async fn check(script: &str, policy: EvalPolicy) {
    let expected = node_reference(script).await;
    assert_eq!(guest_result(script, policy).await, expected);
}

fn batch_policy() -> EvalPolicy {
    EvalPolicy {
        fuel: 300_000_000,
        ..EvalPolicy::default()
    }
}

#[tokio::test]
#[ignore = "requires the local Wasm guest and Node.js; set OBJECT_EVAL_GUEST and OBJECT_EVAL_NODE"]
async fn default_budget_reads_a_real_buffer() {
    check(
        "const data = await objectFs.readFile(input); return [Buffer.isBuffer(data), data.toString('hex')];",
        EvalPolicy::default(),
    )
    .await;
}

#[tokio::test]
#[ignore = "requires the local Wasm guest and Node.js; set OBJECT_EVAL_GUEST and OBJECT_EVAL_NODE"]
async fn buffers_encodings_and_typed_writes_match_node() {
    check(include_str!("fixtures/node-buffer.js"), batch_policy()).await;
}

#[tokio::test]
#[ignore = "requires the local Wasm guest and Node.js; set OBJECT_EVAL_GUEST and OBJECT_EVAL_NODE"]
async fn sequential_handle_overloads_match_node() {
    check(include_str!("fixtures/node-handles.js"), batch_policy()).await;
}

#[tokio::test]
#[ignore = "requires the local Wasm guest and Node.js; set OBJECT_EVAL_GUEST and OBJECT_EVAL_NODE"]
async fn directory_metadata_and_mutation_shapes_match_node() {
    check(include_str!("fixtures/node-directories.js"), batch_policy()).await;
}
