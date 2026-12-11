use super::*;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::Mutex;

const MAX_CURSOR: usize = 32 * 1024;

// Keep the accepted and emitted position shapes identical to the helper's
// bounded find key and bounded grep record/row representation.
fn valid_position(position: &Value, op: &str) -> bool {
    let Some(obj) = position.as_object().filter(|o| o.len() == 2) else {
        return false;
    };
    let offset = obj.get("row_offset").and_then(Value::as_u64);
    match op {
        "find" => obj
            .get("key")
            .and_then(Value::as_str)
            .is_some_and(|key| key.len() <= 4096 && offset.is_some_and(|n| n <= key.len() as u64)),
        "grep" => {
            obj.get("key").and_then(Value::as_u64).is_some()
                && offset.is_some_and(|n| n <= 128 * 1024)
        }
        _ => false,
    }
}

impl DaytonaSandbox {
    pub(super) async fn remote_search(
        &self,
        request: SearchRequest,
        cancel: CancellationToken,
    ) -> Result<SearchPage, FileError> {
        let (path, mut query, limit, cap, cursor) = match request {
            SearchRequest::Find(q) => {
                let path = q.root.clone();
                (
                    path,
                    json!({"op":"find", "pattern":q.pattern}),
                    q.limit,
                    q.byte_cap,
                    q.cursor,
                )
            }
            SearchRequest::Grep(q) => {
                let path = q.root.clone();
                (
                    path,
                    json!({"op":"grep", "pattern":q.pattern, "literal":q.literal, "ignore_case":q.ignore_case, "glob":q.glob, "context":q.context}),
                    q.limit,
                    q.byte_cap,
                    q.cursor,
                )
            }
            SearchRequest::List(_) => unreachable!(),
        };
        if limit == 0 || limit > 100_000 || cap == 0 || cap > 1024 * 1024 {
            return Err(file_err(FileErrorCode::Invalid, &path));
        }
        query["root"] = json!(self.path(&path)?);
        query["limit"] = json!(limit);
        query["cap"] = json!(cap);
        let digest = format!(
            "{:x}",
            Sha256::digest(
                serde_json::to_vec(&query).map_err(|_| file_err(FileErrorCode::Invalid, &path))?
            )
        );
        let op = query["op"].as_str().unwrap().to_owned();
        let position = if let Some(cursor) = cursor {
            if cursor.len() > MAX_CURSOR {
                return Err(file_err(FileErrorCode::Invalid, &path));
            }
            let c: Value = serde_json::from_str(&cursor)
                .map_err(|_| file_err(FileErrorCode::Invalid, &path))?;
            if c.as_object().is_none_or(|o| o.len() != 2)
                || c.get("query_hash").and_then(Value::as_str) != Some(&digest)
            {
                return Err(file_err(FileErrorCode::Invalid, &path));
            }
            c.get("position")
                .filter(|v| valid_position(v, &op))
                .cloned()
                .ok_or_else(|| file_err(FileErrorCode::Invalid, &path))?
        } else {
            Value::Null
        };
        query["position"] = position;
        let data = Arc::new(Mutex::new(Vec::new()));
        let overflow = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let copy = data.clone();
        let flag = overflow.clone();
        let cb: OutputCallback = Arc::new(move |chunk| {
            if chunk.stream != OutputStream::Stdout {
                return;
            }
            let mut data = copy.lock().unwrap();
            if chunk.bytes.len() > MAX_METADATA.saturating_sub(data.len()) {
                flag.store(true, std::sync::atomic::Ordering::Relaxed);
            } else {
                data.extend(chunk.bytes);
            }
        });
        if cancel.is_cancelled() {
            return Err(file_err(FileErrorCode::Aborted, &path));
        }
        self.run_remote(include_str!("search.py"), query, &cancel, Some(&cb))
            .await
            .map_err(|_| {
                file_err(
                    if cancel.is_cancelled() {
                        FileErrorCode::Aborted
                    } else {
                        FileErrorCode::Unknown
                    },
                    &path,
                )
            })?;
        if overflow.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(file_err(FileErrorCode::Invalid, &path));
        }
        let result: Value = serde_json::from_slice(&data.lock().unwrap())
            .map_err(|_| file_err(FileErrorCode::Unknown, &path))?;
        if let Some(error) = result.get("error").and_then(Value::as_str) {
            let code = match error {
                "invalid" => FileErrorCode::Invalid,
                "not_found" => FileErrorCode::NotFound,
                "permission_denied" => FileErrorCode::PermissionDenied,
                "not_directory" => FileErrorCode::NotDirectory,
                "is_directory" => FileErrorCode::IsDirectory,
                "not_supported" => FileErrorCode::NotSupported,
                _ => FileErrorCode::Unknown,
            };
            return Err(file_err(code, &path));
        }
        let invalid_response = || file_err(FileErrorCode::Unknown, &path);
        let lines: Vec<String> =
            serde_json::from_value(result.get("lines").cloned().ok_or_else(invalid_response)?)
                .map_err(|_| invalid_response())?;
        let more = result
            .get("more")
            .and_then(Value::as_bool)
            .ok_or_else(invalid_response)?;
        let matched = result
            .get("matched")
            .and_then(Value::as_u64)
            .ok_or_else(invalid_response)?;
        let truncated_bytes = result
            .get("truncated_bytes")
            .and_then(Value::as_bool)
            .ok_or_else(invalid_response)?;
        let truncated_lines = result
            .get("truncated_lines")
            .and_then(Value::as_bool)
            .ok_or_else(invalid_response)?;
        let next = result.get("next").ok_or_else(invalid_response)?;
        if lines.len() > limit.min(50_000)
            || matched > lines.len() as u64
            || (more && (lines.is_empty() || !valid_position(next, &op)))
            || (!more && !next.is_null())
        {
            return Err(invalid_response());
        }
        let next_cursor = if more {
            let cursor = json!({"query_hash":digest, "position":next}).to_string();
            if cursor.len() > MAX_CURSOR {
                return Err(invalid_response());
            }
            Some(cursor)
        } else {
            None
        };
        Ok(SearchPage {
            matched,
            lines,
            next_cursor,
            has_more: more,
            truncated_bytes,
            truncated_lines,
            output_totals: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use std::{fs, process::Command};

    #[test]
    fn cursor_position_bounds_cover_escaped_find_keys_and_reject_invalid_shapes() {
        let key = "\u{1}".repeat(4096);
        let position = json!({"key":key, "row_offset":4096});
        let cursor = json!({"query_hash":"a".repeat(64), "position":position}).to_string();
        assert!(cursor.len() <= MAX_CURSOR);
        assert!(valid_position(&position, "find"));
        assert!(!valid_position(
            &json!({"key":"a".repeat(4097),"row_offset":0}),
            "find"
        ));
        assert!(!valid_position(&json!({"key":"a","row_offset":2}), "find"));
        assert!(!valid_position(
            &json!({"key":1,"row_offset":131073}),
            "grep"
        ));
        assert!(!valid_position(
            &json!({"key":1,"row_offset":0,"extra":0}),
            "grep"
        ));
    }

    #[test]
    fn python_find_and_literal_grep_are_bounded_and_include_hidden() {
        let root = std::env::temp_dir().join(format!(
            "daytona-search-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&root).unwrap();
        fs::write(root.join("b.txt"), "hello\nHELLO again\n").unwrap();
        fs::write(root.join("a.txt"), "hello\n").unwrap();
        fs::write(root.join(".hidden"), "hello\n").unwrap();
        let run = |q: Value| {
            let out = Command::new("python3")
                .args([
                    "-c",
                    include_str!("search.py"),
                    &STANDARD.encode(serde_json::to_vec(&q).unwrap()),
                ])
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            serde_json::from_slice::<Value>(&out.stdout).unwrap()
        };
        let find =
            run(json!({"root":root,"op":"find","pattern":"*.txt","offset":0,"limit":1,"cap":100}));
        assert_eq!(find["lines"], json!(["a.txt"]));
        assert_eq!(find["more"], true);
        let grep = run(
            json!({"root":root,"op":"grep","pattern":"hello","ignore_case":true,"literal":true,"context":0,"offset":0,"limit":10,"cap":1000}),
        );
        assert_eq!(
            grep["lines"],
            json!([
                ".hidden:1: hello",
                "a.txt:1: hello",
                "b.txt:1: hello",
                "b.txt:2: HELLO again"
            ])
        );
        let regex = run(
            json!({"root":root,"op":"grep","pattern":"^h.llo$","literal":false,"ignore_case":false,"context":0,"offset":0,"limit":10,"cap":1000}),
        );
        assert_eq!(
            regex["lines"],
            json!([".hidden:1: hello", "a.txt:1: hello", "b.txt:1: hello"])
        );
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
#[path = "search_tests.rs"]
mod fidelity_tests;
