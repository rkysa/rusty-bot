use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use std::{fs, path::PathBuf, process::Command};

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        let root =
            std::env::temp_dir().join(format!("daytona-search-fidelity-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(root.join("nested")).unwrap();
        fs::write(root.join(".ignore"), "ignored.txt\n").unwrap();
        fs::write(root.join("ignored.txt"), "needle\n").unwrap();
        fs::write(root.join(".hidden.txt"), "needle\n").unwrap();
        fs::write(
            root.join("a.txt"),
            "before\nneedle\nafter\nspacer\nneedle\nafter2\n",
        )
        .unwrap();
        fs::write(root.join("nested/b.rs"), "needle\n").unwrap();
        Self(root)
    }
    fn query(&self, op: &str, pattern: &str) -> Value {
        json!({"root":self.0, "op":op, "pattern":pattern, "literal":false,
            "ignore_case":false, "glob":null, "context":0, "limit":100, "cap":51200})
    }
    fn run(&self, q: &Value) -> Value {
        run(q, None)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
fn run(q: &Value, path: Option<&str>) -> Value {
    let python = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|dir| dir.join("python3"))
        .find(|path| path.is_file())
        .expect("python3 on PATH");
    let mut c = Command::new(python);
    c.args([
        "-c",
        include_str!("search.py"),
        &STANDARD.encode(serde_json::to_vec(q).unwrap()),
    ]);
    if let Some(path) = path {
        c.env("PATH", path);
    }
    let out = c.output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

#[test]
fn rg_globs_context_rust_regex_and_matching_counts() {
    let f = Fixture::new();
    let mut q = f.query("grep", r"need(?:le)");
    q["glob"] = json!("./*.txt");
    q["context"] = json!(1);
    let r = f.run(&q);
    assert_eq!(
        r["lines"],
        json!([
            ".hidden.txt:1: needle",
            "a.txt-1- before",
            "a.txt:2: needle",
            "a.txt-3- after",
            "a.txt-4- spacer",
            "a.txt:5: needle",
            "a.txt-6- after2",
            "ignored.txt:1: needle"
        ])
    );
    assert_eq!(r["matched"], 4);
    let plain = f.run(&f.query("grep", "needle"));
    assert!(!plain["lines"]
        .as_array()
        .unwrap()
        .iter()
        .any(|line| line.as_str().unwrap().starts_with("ignored.txt:")));
    q["glob"] = json!("!./*.txt");
    q["context"] = json!(0);
    assert_eq!(f.run(&q)["lines"], json!(["nested/b.rs:1: needle"]));
}

#[test]
fn fd_hidden_ignore_relative_glob_and_sorted_rescan() {
    let f = Fixture::new();
    fs::write(f.0.join("nested/C.RS"), "x").unwrap();
    let mut q = f.query("find", "*.txt");
    q["limit"] = json!(1);
    let a = f.run(&q);
    assert_eq!(a["lines"], json!([".hidden.txt"]));
    assert_eq!(a["more"], true);
    q["position"] = a["next"].clone();
    let b = f.run(&q);
    assert_eq!(b["lines"], json!(["a.txt"]));
    assert_eq!(b["more"], false);
    let mut q = f.query("find", "./nested/*.rs");
    assert_eq!(f.run(&q)["lines"], json!(["nested/C.RS", "nested/b.rs"]));
    q["pattern"] = json!("[");
    assert_eq!(f.run(&q)["error"], "invalid");
}

#[test]
fn clipping_and_byte_pagination_keep_utf8_and_match_metadata() {
    let f = Fixture::new();
    fs::write(f.0.join("long"), format!("x{}\n", "😀".repeat(300))).unwrap();
    let mut q = f.query("grep", "^x");
    let full = f.run(&q);
    let row = full["lines"][0].as_str().unwrap();
    assert!(row.ends_with("... [truncated]"));
    assert_eq!(row.matches('😀').count(), 249);
    assert_eq!(full["truncated_lines"], true);
    q["cap"] = json!(13);
    let mut joined = String::new();
    loop {
        let r = f.run(&q);
        assert_eq!(r["matched"], 1);
        joined.push_str(r["lines"][0].as_str().unwrap());
        if r["more"] == false {
            break;
        }
        assert_eq!(r["truncated_bytes"], true);
        q["position"] = r["next"].clone();
    }
    assert_eq!(joined, row);
}

#[test]
fn explicit_errors_and_file_root() {
    let f = Fixture::new();
    let mut q = f.query("grep", "[");
    assert_eq!(f.run(&q)["error"], "invalid");
    q["pattern"] = json!("needle");
    q["root"] = json!(f.0.join("a.txt"));
    assert_eq!(
        f.run(&q)["lines"],
        json!(["a.txt:2: needle", "a.txt:5: needle"])
    );
    assert_eq!(run(&q, Some("/nonexistent"))["error"], "not_supported");
    q["root"] = json!(f.0.join("missing"));
    assert_eq!(f.run(&q)["error"], "not_found");
    fs::write(f.0.join("bad"), b"needle\xff\n").unwrap();
    q["root"] = json!(f.0.join("bad"));
    assert_eq!(f.run(&q)["error"], "invalid");
}

#[test]
fn fd_preserves_whitespace_names_and_refuses_newlines() {
    let f = Fixture::new();
    fs::write(f.0.join("name"), "").unwrap();
    fs::write(f.0.join("name "), "").unwrap();
    let mut q = f.query("find", "name*");
    q["limit"] = json!(1);
    let first = f.run(&q);
    assert_eq!(first["lines"], json!(["name"]));
    assert_eq!(first["more"], true);
    q["position"] = first["next"].clone();
    assert_eq!(f.run(&q)["lines"], json!(["name "]));
    fs::write(f.0.join("name\n"), "").unwrap();
    q["limit"] = json!(100);
    q.as_object_mut().unwrap().remove("position");
    assert_eq!(f.run(&q)["error"], "invalid");
}
