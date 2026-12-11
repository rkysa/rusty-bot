use super::*;
use std::{fs, process::Command};

fn run_payload(root: &Path, args: &serde_json::Value) -> std::process::Output {
    let staging = root.join(format!("payload-{}", uuid::Uuid::new_v4()));
    fs::write(&staging, serde_json::to_vec(args).unwrap()).unwrap();
    let envelope = json!({"payload": staging});
    let output = Command::new("python3")
        .args([
            "-c",
            HELPER,
            &STANDARD.encode(serde_json::to_vec(&envelope).unwrap()),
        ])
        .output()
        .unwrap();
    assert!(!staging.exists());
    output
}

#[test]
fn staged_large_write_replay_and_conflict_before_effect() {
    let root = std::env::temp_dir().join(format!("daytona-large-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&root).unwrap();
    let target = root.join("target");
    let data = vec![b'x'; 4 * 1024 * 1024 + 17];
    let mut args = json!({"op":"write", "path":target, "data":STANDARD.encode(&data), "key":"key", "ledger":root});
    assert!(run_payload(&root, &args).status.success());
    assert_eq!(fs::read(&target).unwrap(), data);
    fs::write(&target, b"external").unwrap();
    assert!(run_payload(&root, &args).status.success());
    assert_eq!(fs::read(&target).unwrap(), b"external");
    args["path"] = json!(root.join("other"));
    assert_eq!(run_payload(&root, &args).status.code(), Some(71));
    assert!(!root.join("other").exists());
    assert_eq!(fs::read(&target).unwrap(), b"external");
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn helper_truncation_metadata_counts_decoded_lines_and_raw_spill() {
    let root = std::env::temp_dir().join(format!("daytona-stats-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&root).unwrap();
    let args = json!({"op":"exec", "command":["python3", "-c", "import os;os.write(1, b'one\\n');os.write(1, 'éééé'.encode())"], "shell":false, "cwd":null, "env":{}, "inherit_env":true, "timeout_ms":null, "max_bytes":5, "max_lines":10, "spill_dir":root, "key":"exec", "ledger":root});
    assert!(run_payload(&root, &args).status.success());
    let hash = format!("{:x}", Sha256::digest(b"exec"));
    let result: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join(format!("{hash}.json"))).unwrap()).unwrap();
    let r = &result["result"];
    assert_eq!(r["total_bytes"], 12);
    assert_eq!(r["last_line_bytes"], 8);
    let t = &r["truncation"];
    assert_eq!(t["totalLines"], 2);
    assert_eq!(t["totalBytes"], 12);
    assert_eq!(t["lastLinePartial"], true);
    assert_eq!(t["content"], "éé");
    assert_eq!(t["outputBytes"], 4);
    assert_eq!(
        fs::read(r["spill_path"].as_str().unwrap()).unwrap(),
        "one\néééé".as_bytes()
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn helper_line_limit_and_invalid_utf8_statistics() {
    let root = std::env::temp_dir().join(format!("daytona-lines-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&root).unwrap();
    let args = json!({"op":"exec", "command":["python3", "-c", "import os;os.write(1,b'a\\nb\\n\\xffz\\n')"], "shell":false, "cwd":null, "env":{}, "inherit_env":true, "timeout_ms":null, "max_bytes":100, "max_lines":2, "spill_dir":root, "key":"lines", "ledger":root});
    assert!(run_payload(&root, &args).status.success());
    let hash = format!("{:x}", Sha256::digest(b"lines"));
    let value: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join(format!("{hash}.json"))).unwrap()).unwrap();
    let result = &value["result"];
    assert_eq!(result["total_bytes"], 7);
    assert_eq!(result["last_line_bytes"], 0);
    let t = &result["truncation"];
    assert_eq!(t["truncatedBy"], "lines");
    assert_eq!(t["totalLines"], 3);
    assert_eq!(t["totalBytes"], 9);
    assert_eq!(t["content"], "b\n�z");
    assert_eq!(t["outputLines"], 2);
    assert_eq!(t["outputBytes"], 6);
    assert_eq!(t["lastLinePartial"], false);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn lossy_line_truncation_respects_rendered_byte_limit() {
    let root = std::env::temp_dir().join(format!("daytona-lossy-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&root).unwrap();
    let args = json!({"op":"exec", "command":["python3", "-c", "import os;os.write(1,b'\\xff\\xff\\n\\xff\\n')"], "shell":false, "cwd":null, "env":{}, "inherit_env":true, "timeout_ms":null, "max_bytes":5, "max_lines":2, "spill_dir":root, "key":"lossy", "ledger":root});
    assert!(run_payload(&root, &args).status.success());
    let hash = format!("{:x}", Sha256::digest(b"lossy"));
    let value: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join(format!("{hash}.json"))).unwrap()).unwrap();
    let t = &value["result"]["truncation"];
    assert_eq!(t["content"], "�");
    assert_eq!(t["truncatedBy"], "bytes");
    assert_eq!(t["totalLines"], 2);
    assert_eq!(t["totalBytes"], 11);
    assert_eq!(t["outputLines"], 1);
    assert_eq!(t["outputBytes"], 3);
    assert_eq!(t["lastLinePartial"], false);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn helper_preserves_invalid_continuations_and_clips_only_proven_utf8_boundaries() {
    let root = std::env::temp_dir().join(format!("daytona-continuation-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&root).unwrap();
    for (key, script, max_bytes, expected_raw, expected_text, partial) in [
        (
            "invalid",
            "import os;os.write(1,b'\\x80\\x80')",
            3,
            &b"\x80\x80"[..],
            "�",
            true,
        ),
        (
            "clipped-invalid",
            "import os;os.write(1,b'abc\\x80\\x80\\x80')",
            3,
            &b"\x80\x80\x80"[..],
            "�",
            true,
        ),
        (
            "valid",
            "import os;os.write(1,'éééé'.encode())",
            5,
            "éé".as_bytes(),
            "éé",
            true,
        ),
    ] {
        let args = json!({"op":"exec", "command":["python3", "-c", script], "shell":false, "cwd":null, "env":{}, "inherit_env":true, "timeout_ms":null, "max_bytes":max_bytes, "max_lines":10, "spill_dir":root, "key":key, "ledger":root});
        let output = run_payload(&root, &args);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let hash = format!("{:x}", Sha256::digest(key.as_bytes()));
        let value: serde_json::Value =
            serde_json::from_slice(&fs::read(root.join(format!("{hash}.json"))).unwrap()).unwrap();
        let result = &value["result"];
        assert_eq!(
            STANDARD.decode(result["stdout"].as_str().unwrap()).unwrap(),
            expected_raw
        );
        let truncation = &result["truncation"];
        assert_eq!(truncation["content"], expected_text);
        assert_eq!(truncation["outputBytes"], expected_text.len());
        assert_eq!(truncation["lastLinePartial"], partial);
    }
    fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn ledger_bootstrap_secures_directories_and_refuses_symlinks_or_files() {
    use std::os::unix::fs::{symlink, PermissionsExt};
    for scenario in ["new", "existing", "symlink", "file"] {
        let root = std::env::temp_dir().join(format!("daytona-ledger-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let ledger = root.join("ledger");
        let other = root.join("other");
        match scenario {
            "new" | "existing" => {
                fs::create_dir(&ledger).unwrap();
                let mode = if scenario == "new" { 0o700 } else { 0o755 };
                fs::set_permissions(&ledger, fs::Permissions::from_mode(mode)).unwrap();
            }
            "symlink" => {
                fs::create_dir(&other).unwrap();
                fs::set_permissions(&other, fs::Permissions::from_mode(0o755)).unwrap();
                symlink(&other, &ledger).unwrap();
            }
            _ => fs::write(&ledger, b"not a directory").unwrap(),
        }
        let arg = STANDARD.encode(serde_json::to_vec(&json!({"ledger":ledger})).unwrap());
        let output = Command::new("python3")
            .args(["-c", LEDGER_BOOTSTRAP, &arg])
            .output()
            .unwrap();
        let valid = matches!(scenario, "new" | "existing");
        assert_eq!(output.status.success(), valid);
        if valid {
            assert_eq!(
                fs::metadata(&ledger).unwrap().permissions().mode() & 0o777,
                0o700
            );
        } else if scenario == "symlink" {
            assert_eq!(
                fs::metadata(other).unwrap().permissions().mode() & 0o777,
                0o755
            );
        }
        fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn raw_staged_write_keeps_the_legacy_fingerprint_and_removes_staging() {
    let root = std::env::temp_dir().join(format!("daytona-raw-write-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&root).unwrap();
    let target = root.join("target");
    let payload = root.join("manifest");
    let raw = root.join("manifest.bin");
    let data = [0xff, 0, b'x'];
    fs::write(&raw, data).unwrap();
    fs::write(
        &payload,
        json!({"op":"write","path":target,"data_file":raw,"ledger":root,"key":"same"}).to_string(),
    )
    .unwrap();
    let run = |args: serde_json::Value| {
        let arg = STANDARD.encode(serde_json::to_vec(&args).unwrap());
        Command::new("python3")
            .args(["-c", HELPER, &arg])
            .output()
            .unwrap()
    };
    assert!(run(json!({"payload":payload})).status.success());
    assert_eq!(fs::read(&target).unwrap(), data);
    assert!(!payload.exists() && !raw.exists());
    fs::write(&target, b"later edit").unwrap();
    assert!(run(
        json!({"op":"write","path":target,"data":STANDARD.encode(data),"ledger":root,"key":"same"})
    )
    .status
    .success());
    assert_eq!(fs::read(&target).unwrap(), b"later edit");
    fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn ledger_bootstrap_rejects_owner_mismatch_before_chmod() {
    use std::os::unix::fs::PermissionsExt;
    let root = std::env::temp_dir().join(format!("daytona-ledger-owner-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&root).unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
    let encoded = STANDARD.encode(serde_json::to_vec(&json!({"ledger":root})).unwrap());
    let script = "import os,sys; source=sys.argv[1]; sys.argv=[sys.argv[0],sys.argv[2]]; uid=os.geteuid(); os.geteuid=lambda:uid+1; exec(source)";
    let out = Command::new("python3")
        .args(["-c", script, LEDGER_BOOTSTRAP, &encoded])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(out.stdout.is_empty() && out.stderr.is_empty());
    assert_eq!(
        fs::metadata(&root).unwrap().permissions().mode() & 0o777,
        0o755
    );
    fs::remove_dir_all(root).unwrap();
}
