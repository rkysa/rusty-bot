//! Run sandbox helpers through the SDK's detached processes and cursor-based logs.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use rusty_daytona::{ProcessCommand, ProcessLogOptions, ProcessTerminalReason};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{collections::HashSet, io::Cursor};

const HELPER: &str = include_str!("helper.py");
const LEDGER_BOOTSTRAP: &str = include_str!("ledger_bootstrap.py");

#[derive(Deserialize)]
struct Frame {
    channel: String,
    data: String,
}

const MAX_PROCESS_LOGS: usize = 32 * 1024 * 1024;
const MAX_LOG_PAGES: usize = 16_384;
pub(super) const MAX_UPLOAD: usize = 20 * 1024 * 1024;
type StreamDigest = Arc<std::sync::Mutex<Option<String>>>;
struct RawWrite {
    size: u64,
    reader: Box<dyn tokio::io::AsyncRead + Unpin + Send>,
    digest: Option<StreamDigest>,
}

// The SDK upload reads exactly the declared prefix. Hold the last chunk
// back until the source confirms EOF (including any late integrity error).
fn exact_upload(
    chunks: FileByteStream,
    size: u64,
    cancel: CancellationToken,
    digest: StreamDigest,
) -> impl tokio::io::AsyncRead + Send + Unpin + 'static {
    let stream = futures::stream::try_unfold(
        (chunks, size, cancel, Sha256::new(), digest),
        |(mut chunks, remaining, cancel, mut hash, digest)| async move {
            let invalid =
                || std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid streaming write");
            let next = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(std::io::Error::new(std::io::ErrorKind::Interrupted, "write cancelled")),
                next = chunks.next() => next,
            };
            let Some(next) = next else {
                if remaining != 0 {
                    return Err(invalid());
                }
                let mut result = digest.lock().map_err(|_| invalid())?;
                if result.is_none() {
                    *result = Some(format!("{:x}", hash.finalize()));
                }
                return Ok(None);
            };
            let bytes = next.map_err(|_| invalid())?;
            let left = remaining
                .checked_sub(bytes.len() as u64)
                .ok_or_else(invalid)?;
            if bytes.is_empty() || bytes.len() > 64 * 1024 {
                return Err(invalid());
            }
            hash.update(&bytes);
            if left == 0 {
                let end = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(std::io::Error::new(std::io::ErrorKind::Interrupted, "write cancelled")),
                    end = chunks.next() => end,
                };
                if end.is_some() {
                    return Err(invalid());
                }
                *digest.lock().map_err(|_| invalid())? =
                    Some(format!("{:x}", hash.clone().finalize()));
                chunks = Box::pin(futures::stream::empty());
            }
            Ok(Some((bytes, (chunks, left, cancel, hash, digest))))
        },
    );
    tokio_util::io::StreamReader::new(Box::pin(stream))
}

struct OutputDecoder<'a> {
    multiplexed: bool,
    pending: Vec<u8>,
    callback: Option<&'a OutputCallback>,
}
impl OutputDecoder<'_> {
    fn emit(&mut self, channel: &str, bytes: &[u8]) -> Result<(), ()> {
        if self.multiplexed {
            if channel != "stdout" {
                return Err(());
            }
            self.pending.extend_from_slice(bytes);
            let mut consumed = 0;
            while let Some(relative_end) = self.pending[consumed..].iter().position(|b| *b == b'\n')
            {
                let end = consumed + relative_end;
                let record: Frame =
                    serde_json::from_slice(&self.pending[consumed..end]).map_err(|_| ())?;
                let stream = match record.channel.as_str() {
                    "stdout" => OutputStream::Stdout,
                    "stderr" => OutputStream::Stderr,
                    _ => return Err(()),
                };
                let bytes = STANDARD.decode(record.data).map_err(|_| ())?;
                if bytes.len() > 65536 {
                    return Err(());
                }
                if let Some(callback) = self.callback {
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        callback(OutputChunk { stream, bytes })
                    }))
                    .map_err(|_| ())?;
                }
                consumed = end + 1;
            }
            self.pending.drain(..consumed);
            if self.pending.len() > 90 * 1024 {
                return Err(());
            }
        } else {
            let stream = match channel {
                "stdout" => OutputStream::Stdout,
                "stderr" => OutputStream::Stderr,
                _ => return Err(()),
            };
            if let Some(callback) = self.callback {
                let bytes = bytes.to_vec();
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    callback(OutputChunk { stream, bytes })
                }))
                .map_err(|_| ())?;
            }
        }
        Ok(())
    }
    fn finish(&self) -> Result<(), ()> {
        if self.pending.is_empty() {
            Ok(())
        } else {
            Err(())
        }
    }
}

impl DaytonaSandbox {
    /// Once POST is attempted every failure is uncertain: the helper might be running.
    async fn run_helper(
        &self,
        mut args: serde_json::Value,
        raw_write: Option<RawWrite>,
        cancel: &CancellationToken,
        callback: Option<&OutputCallback>,
    ) -> Result<PreparedFilesystem, ()> {
        let ledger = &self.client.config.ledger_root;
        let resolved_ledger = self.path(ledger).map_err(|_| ())?;
        let stem = format!(".payload-{}", uuid::Uuid::new_v4());
        let payload_path = self.path(&ledger.join(&stem)).map_err(|_| ())?;
        let raw_path = format!("{payload_path}.bin");
        if raw_write
            .as_ref()
            .is_some_and(|raw| raw.size > MAX_UPLOAD as u64)
        {
            return Err(());
        }

        let fs = self.filesystem(cancel).await.map_err(|_| ())?;
        let toolbox = self.toolbox(cancel).await.map_err(|_| ())?;
        let timeout = self.client.config.timeout;
        sdk_call(
            timeout,
            cancel,
            fs.mkdir_with_mode(&resolved_ledger, "0700"),
        )
        .await
        .map_err(|_| ())?;
        // Verify the directory's identity and private mode before staging content.
        self.run_remote_inner(
            &toolbox,
            LEDGER_BOOTSTRAP,
            json!({"ledger":resolved_ledger}),
            cancel,
            None,
        )
        .await?;
        if let Some(RawWrite {
            size,
            reader,
            digest,
        }) = raw_write
        {
            if size != 0 || digest.is_none() {
                sdk_call(
                    timeout,
                    cancel,
                    fs.upload_stream(&raw_path, reader, size, true),
                )
                .await
                .map_err(|_| ())?;
                args["data_file"] = json!(raw_path);
            }
            if let Some(digest) = digest {
                let digest = digest.lock().map_err(|_| ())?.clone().ok_or(())?;
                args["sha256"] = json!(digest);
            }
        }
        let payload = serde_json::to_vec(&args).map_err(|_| ())?;
        if payload.len() > MAX_UPLOAD {
            return Err(());
        }
        let len = payload.len() as u64;
        sdk_call(
            timeout,
            cancel,
            fs.upload_stream(&payload_path, Cursor::new(payload), len, true),
        )
        .await
        .map_err(|_| ())?;
        self.run_remote_inner(
            &toolbox,
            HELPER,
            json!({"payload":payload_path}),
            cancel,
            callback,
        )
        .await?;
        Ok(fs)
    }
    pub(super) async fn run_remote(
        &self,
        source: &str,
        args: serde_json::Value,
        cancel: &CancellationToken,
        callback: Option<&OutputCallback>,
    ) -> Result<(), ()> {
        tokio::time::timeout(self.client.config.timeout, async {
            let toolbox = self.toolbox(cancel).await.map_err(|_| ())?;
            self.run_remote_inner(&toolbox, source, args, cancel, callback)
                .await
        })
        .await
        .map_err(|_| ())?
    }
    async fn run_remote_inner(
        &self,
        toolbox: &PreparedToolbox,
        source: &str,
        args: serde_json::Value,
        cancel: &CancellationToken,
        callback: Option<&OutputCallback>,
    ) -> Result<(), ()> {
        if cancel.is_cancelled() {
            return Err(());
        }
        let encoded = STANDARD.encode(serde_json::to_vec(&args).map_err(|_| ())?);
        let runner = format!(
            "import base64;exec(base64.b64decode({:?}))",
            STANDARD.encode(source)
        );
        if runner.len().saturating_add(encoded.len()) >= 120 * 1024 {
            return Err(());
        }
        let command = ProcessCommand::Argv(vec!["python3".into(), "-c".into(), runner, encoded]);
        self.run_process(toolbox, command, source == HELPER, cancel, callback)
            .await
    }

    async fn run_process(
        &self,
        toolbox: &PreparedToolbox,
        command: ProcessCommand,
        multiplexed: bool,
        cancel: &CancellationToken,
        callback: Option<&OutputCallback>,
    ) -> Result<(), ()> {
        let timeout = self.client.config.timeout;
        // A lost start acknowledgement is uncertain. Never reissue a start or
        // delete a process that has not been observed to finish.
        let ack = sdk_call(timeout, cancel, toolbox.request_process_start(command))
            .await
            .map_err(|_| ())?;
        let id = ack.process_id();
        let mut decoder = OutputDecoder {
            multiplexed,
            pending: Vec::new(),
            callback,
        };
        let mut cursor = None;
        let mut seen = HashSet::new();
        let mut bytes = 0usize;
        let mut eof = false;
        for _ in 0..MAX_LOG_PAGES {
            if !eof {
                let options = ProcessLogOptions {
                    cursor: cursor.clone(),
                    limit: 1,
                };
                let page = sdk_call(timeout, cancel, toolbox.get_process_logs(id, options))
                    .await
                    .map_err(|_| ())?;
                if page.truncated_head() {
                    return Err(());
                }
                eof = page.eof();
                let next = page.next_cursor();
                let advanced = !next.is_empty() && cursor.as_deref() != Some(next);
                if next.len() > 4096 || (!eof && !page.frames().is_empty() && !advanced) {
                    return Err(());
                }
                if advanced {
                    if !seen.insert(Sha256::digest(next.as_bytes())) {
                        return Err(());
                    }
                    cursor = Some(next.to_owned());
                }
                for frame in page.frames() {
                    bytes = bytes.checked_add(frame.data().len()).ok_or(())?;
                    if bytes > MAX_PROCESS_LOGS {
                        return Err(());
                    }
                    decoder.emit(frame.channel(), frame.data())?;
                }
                if !eof && advanced && !page.frames().is_empty() {
                    continue;
                }
            }
            if eof {
                let status = sdk_call(timeout, cancel, toolbox.get_process_status(id))
                    .await
                    .map_err(|_| ())?;
                if let Some(done) = status.completion() {
                    decoder.finish()?;
                    let _ = sdk_call(
                        Duration::from_millis(250),
                        cancel,
                        toolbox.request_process_delete(id),
                    )
                    .await;
                    return match (done.exit_code, done.reason) {
                        (Some(0), None | Some(ProcessTerminalReason::Exited)) => Ok(()),
                        _ => Err(()),
                    };
                }
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(()),
                _ = tokio::time::sleep(Duration::from_millis(100)) => {},
            }
        }
        Err(())
    }

    pub(super) async fn durable_write(
        &self,
        path: &Path,
        data: Vec<u8>,
        key: &str,
        cancel: CancellationToken,
    ) -> Result<(), FileError> {
        tokio::time::timeout(
            self.client.config.timeout,
            self.durable_write_inner(path, data, key, cancel),
        )
        .await
        .unwrap_or_else(|_| Err(file_err(FileErrorCode::Unknown, path)))
    }
    async fn durable_write_inner(
        &self,
        path: &Path,
        data: Vec<u8>,
        key: &str,
        cancel: CancellationToken,
    ) -> Result<(), FileError> {
        let resolved = self.path(path)?;
        if key.is_empty() || key.contains('\0') || key.len() > 4096 || data.len() > MAX_UPLOAD {
            return Err(file_err(FileErrorCode::Invalid, path));
        }
        if cancel.is_cancelled() {
            return Err(file_err(FileErrorCode::Aborted, path));
        }
        let ledger = &self.client.config.ledger_root;
        let args = json!({"op":"write", "path":resolved, "key":key, "ledger":ledger});
        let fs = self
            .run_helper(
                args,
                Some(RawWrite {
                    size: data.len() as u64,
                    reader: Box::new(Cursor::new(data)),
                    digest: None,
                }),
                &cancel,
                None,
            )
            .await
            .map_err(|_| file_err(FileErrorCode::Unknown, path))?;
        let result = self
            .fetch_result(&fs, key, &cancel)
            .await
            .map_err(|_| file_err(FileErrorCode::Unknown, path))?;
        if result.pointer("/result/kind").and_then(|v| v.as_str()) != Some("write") {
            return Err(file_err(FileErrorCode::Unknown, path));
        }
        Ok(())
    }
    pub(super) async fn durable_stream_write(
        &self,
        path: &Path,
        size: u64,
        chunks: FileByteStream,
        key: &str,
        cancel: CancellationToken,
    ) -> Result<(), FileError> {
        if size > MAX_UPLOAD as u64 || key.is_empty() || key.contains('\0') || key.len() > 4096 {
            return Err(file_err(FileErrorCode::Invalid, path));
        }
        let resolved = self.path(path)?;
        let ledger = &self.client.config.ledger_root;
        if Path::new(&resolved).starts_with(ledger) {
            return Err(file_err(FileErrorCode::Invalid, path));
        }
        let unknown = || file_err(FileErrorCode::Unknown, path);
        let digest = StreamDigest::default();
        let reader = exact_upload(chunks, size, cancel.clone(), digest.clone());
        let args =
            json!({"op":"write_stream", "path":resolved, "key":key, "ledger":ledger, "size":size});
        let write = async {
            // The SDK doesn't poll a zero-length reader. Validate EOF before
            // publishing an empty file as well.
            let mut reader = reader;
            if size == 0 {
                use tokio::io::AsyncReadExt;
                if reader
                    .read(&mut [0])
                    .await
                    .map_err(|_| file_err(FileErrorCode::Invalid, path))?
                    != 0
                {
                    return Err(file_err(FileErrorCode::Invalid, path));
                }
            }
            let raw = RawWrite {
                size,
                reader: Box::new(reader),
                digest: Some(digest.clone()),
            };
            let fs = self
                .run_helper(args, Some(raw), &cancel, None)
                .await
                .map_err(|_| unknown())?;
            let result = self
                .fetch_result(&fs, key, &cancel)
                .await
                .map_err(|_| unknown())?;
            let expected = digest
                .lock()
                .map_err(|_| unknown())?
                .clone()
                .ok_or_else(unknown)?;
            if result.pointer("/result/kind").and_then(|v| v.as_str()) != Some("write_stream")
                || result.pointer("/result/size").and_then(|v| v.as_u64()) != Some(size)
                || result.pointer("/result/sha256").and_then(|v| v.as_str())
                    != Some(expected.as_str())
            {
                return Err(unknown());
            }
            Ok(())
        };
        tokio::time::timeout(self.client.config.timeout, write)
            .await
            .unwrap_or_else(|_| Err(unknown()))
    }

    async fn fetch_result(
        &self,
        fs: &PreparedFilesystem,
        key: &str,
        cancel: &CancellationToken,
    ) -> Result<serde_json::Value, ()> {
        let hash = format!("{:x}", Sha256::digest(key.as_bytes()));
        let result_path = self.client.config.ledger_root.join(format!("{hash}.json"));
        let resolved = self.path(&result_path).map_err(|_| ())?;
        let timeout = self.client.config.timeout;
        let mut stream = sdk_call(
            timeout,
            cancel,
            fs.open_download_stream_with_timeout(&resolved, MAX_METADATA, timeout),
        )
        .await
        .map_err(|_| ())?;
        let mut bytes = Vec::new();
        while let Some(chunk) = sdk_call(timeout, cancel, stream.next_chunk())
            .await
            .map_err(|_| ())?
        {
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&bytes).map_err(|_| ())
    }
    pub(super) async fn durable_exec(
        &self,
        spec: CommandSpec,
        options: ExecOptions,
        cancel: CancellationToken,
    ) -> Result<ShellExecResult, ExecutionError> {
        tokio::time::timeout(
            self.client.config.timeout,
            self.durable_exec_inner(spec, options, cancel),
        )
        .await
        .unwrap_or_else(|_| {
            Err(ExecutionError::new(
                ExecutionErrorCode::Unknown,
                "remote execution outcome uncertain",
            ))
        })
    }
    async fn durable_exec_inner(
        &self,
        spec: CommandSpec,
        options: ExecOptions,
        cancel: CancellationToken,
    ) -> Result<ShellExecResult, ExecutionError> {
        let refuse = || {
            ExecutionError::new(
                ExecutionErrorCode::ShellUnavailable,
                "unsupported execution options",
            )
        };
        let unknown = || {
            ExecutionError::new(
                ExecutionErrorCode::Unknown,
                "remote execution outcome uncertain",
            )
        };
        let generated_key = uuid::Uuid::new_v4().to_string();
        let key = options.idempotency_key.as_deref().unwrap_or(&generated_key);
        if key.is_empty() || key.len() > 4096 || key.contains('\0') {
            return Err(refuse());
        }
        if options.spill.max_bytes == 0
            || options.spill.max_bytes > 512 * 1024
            || options.spill.max_lines == 0
            || options.spill.max_lines > 100_000
        {
            return Err(refuse());
        }
        let cwd = options
            .cwd
            .as_ref()
            .map(|p| self.path(p))
            .transpose()
            .map_err(|_| refuse())?;
        let spill = options
            .spill
            .dir
            .as_ref()
            .unwrap_or(&self.client.config.ledger_root);
        let spill = self.path(spill).map_err(|_| refuse())?;
        let timeout = options
            .timeout
            .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        if timeout == Some(0) {
            return Err(refuse());
        }
        let (command, shell) = match spec {
            CommandSpec::Shell { command } => (serde_json::json!(command), true),
            CommandSpec::Argv { program, args } => {
                if program.is_empty() {
                    return Err(refuse());
                }
                let mut argv = vec![program];
                argv.extend(args);
                (serde_json::json!(argv), false)
            }
        };
        if cancel.is_cancelled() {
            return Err(ExecutionError::new(
                ExecutionErrorCode::Aborted,
                "cancelled before dispatch",
            ));
        }
        let args = json!({"op":"exec", "command":command, "shell":shell, "cwd":cwd, "env":options.env, "inherit_env":options.inherit_env, "timeout_ms":timeout, "max_bytes":options.spill.max_bytes, "max_lines":options.spill.max_lines, "spill_dir":spill, "key":key, "ledger":self.client.config.ledger_root});
        fn has_nul(v: &serde_json::Value) -> bool {
            match v {
                serde_json::Value::String(s) => s.contains('\0'),
                serde_json::Value::Array(a) => a.iter().any(has_nul),
                serde_json::Value::Object(o) => {
                    o.iter().any(|(k, v)| k.contains('\0') || has_nul(v))
                }
                _ => false,
            }
        }
        if has_nul(&args) {
            return Err(refuse());
        }
        let callback = match &options.output {
            OutputMode::Buffer => None,
            OutputMode::Stream(cb) => Some(cb),
        };
        let fs = self
            .run_helper(args, None, &cancel, callback)
            .await
            .map_err(|_| unknown())?;
        let value = self
            .fetch_result(&fs, key, &cancel)
            .await
            .map_err(|_| unknown())?;
        let result = value.get("result").ok_or_else(unknown)?;
        if result.get("kind").and_then(|v| v.as_str()) != Some("exec") {
            return Err(unknown());
        }
        if result.get("timed_out").and_then(|v| v.as_bool()) == Some(true) {
            return Err(unknown());
        }
        let text = |field: &str| -> Result<String, ExecutionError> {
            let raw = result
                .get(field)
                .and_then(|v| v.as_str())
                .ok_or_else(unknown)?;
            let bytes = STANDARD.decode(raw).map_err(|_| unknown())?;
            Ok(String::from_utf8_lossy(&bytes).into_owned())
        };
        let truncated = result
            .get("truncated")
            .and_then(|v| v.as_bool())
            .ok_or_else(unknown)?;
        let truncation = match result.get("truncation") {
            Some(v) if v.is_object() && truncated => Some(v.clone()),
            Some(v) if v.is_null() && !truncated => None,
            None if !truncated => None, // Older completed ledger entries.
            _ => return Err(unknown()),
        };
        let mut stdout = text("stdout")?;
        let last_line_bytes = match result.get("last_line_bytes") {
            Some(v) => v
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(unknown)?,
            None if !truncated => stdout.rsplit('\n').next().unwrap_or("").len(),
            None => return Err(unknown()),
        };
        if truncated {
            let path = result
                .get("spill_path")
                .and_then(|v| v.as_str())
                .ok_or_else(unknown)?;
            // A truncated byte tail may start within a UTF-8 sequence. The helper
            // also provides a separately normalized Pi-compatible content tail.
            stdout = format!("\n... [truncated: full output at {path}] ...\n{stdout}");
        }
        Ok(ShellExecResult {
            exit_code: result
                .get("exit_code")
                .and_then(|v| v.as_i64())
                .and_then(|v| i32::try_from(v).ok()),
            signal: result
                .get("signal")
                .and_then(|v| v.as_i64())
                .and_then(|v| i32::try_from(v).ok()),
            total_bytes: result
                .get("total_bytes")
                .and_then(|v| v.as_u64())
                .and_then(|v| usize::try_from(v).ok())
                .ok_or_else(unknown)?,
            full_output: None,
            stdout,
            stderr: text("stderr")?,
            truncated,
            spill_path: result
                .get("spill_path")
                .and_then(|v| v.as_str())
                .map(PathBuf::from),
            duration_ms: result
                .get("duration_ms")
                .and_then(|v| v.as_u64())
                .ok_or_else(unknown)?,
            truncation,
            last_line_bytes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{fixture, grant, sandbox as fixture_sandbox, Request, Step};

    #[tokio::test]
    async fn lost_start_acknowledgement_is_not_retried() {
        let (base, task) = fixture(|url| {
            let mut steps = Vec::from(grant(url, "exec"));
            steps.push(Step::new("POST /tool/box/processes", 0, vec![]));
            steps
        })
        .await;
        assert!(fixture_sandbox(base, Duration::from_secs(2))
            .run_remote("print(1)", json!({}), &CancellationToken::new(), None)
            .await
            .is_err());
        assert_eq!(task.await.unwrap().len(), 3);
    }

    #[test]
    fn python_ledger_claim_replay_conflict_and_pending() {
        use std::{fs, process::Command};
        let root = std::env::temp_dir().join(format!(
            "daytona-helper-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&root).unwrap();
        let ledger = root.join("ledger");
        let target = root.join("target");
        let run = |v: serde_json::Value| {
            Command::new("python3")
                .args([
                    "-c",
                    HELPER,
                    &STANDARD.encode(serde_json::to_vec(&v).unwrap()),
                ])
                .output()
                .unwrap()
        };
        let args = json!({"op":"write", "path":target, "data":STANDARD.encode(b"first"), "key":"id", "ledger":ledger});
        assert!(run(args.clone()).status.success());
        assert_eq!(fs::read(&target).unwrap(), b"first");
        fs::write(&target, b"external").unwrap();
        assert!(run(args.clone()).status.success());
        assert_eq!(fs::read(&target).unwrap(), b"external");
        let mut changed = args.clone();
        changed["data"] = json!(STANDARD.encode(b"different"));
        assert_eq!(run(changed).status.code(), Some(71));
        let keyhash = format!("{:x}", Sha256::digest(b"id"));
        fs::remove_file(ledger.join(format!("{keyhash}.json"))).unwrap();
        assert_eq!(run(args).status.code(), Some(72));
        assert_eq!(fs::read(&target).unwrap(), b"external");
        let exec = json!({"op":"exec", "command":["python3", "-c", "import sys;sys.stdout.write('abcdefgh');sys.stderr.write('err')"], "shell":false, "cwd":null, "env":{}, "inherit_env":true, "timeout_ms":null, "max_bytes":4, "max_lines":10, "spill_dir":ledger, "key":"exec", "ledger":ledger});
        let completed = run(exec.clone());
        assert!(completed.status.success());
        assert!(completed.stderr.is_empty());
        let frames: Vec<Frame> = completed
            .stdout
            .split(|b| *b == b'\n')
            .filter(|b| !b.is_empty())
            .map(|b| serde_json::from_slice(b).unwrap())
            .collect();
        let combined: Vec<u8> = frames
            .iter()
            .flat_map(|f| STANDARD.decode(&f.data).unwrap())
            .collect();
        assert_eq!(combined.len(), 11);
        let keyhash = format!("{:x}", Sha256::digest(b"exec"));
        let result: serde_json::Value =
            serde_json::from_slice(&fs::read(ledger.join(format!("{keyhash}.json"))).unwrap())
                .unwrap();
        assert_eq!(
            result["result"]["stdout"],
            STANDARD.encode(&combined[combined.len() - 4..])
        );
        assert_eq!(result["result"]["stderr"], "");
        assert_eq!(result["result"]["truncated"], true);
        assert!(std::path::Path::new(result["result"]["spill_path"].as_str().unwrap()).exists());
        assert!(run(exec).stdout.is_empty());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn helper_times_out_when_escaped_descendant_holds_pipe() {
        use std::{fs, process::Command};
        let root = std::env::temp_dir().join(format!("daytona-drain-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let command = "import os,time; p=os.fork();\nif p == 0: os.setsid(); time.sleep(2); os._exit(0)\ntime.sleep(2)";
        let args = json!({"op":"exec", "command":["python3", "-c", command], "shell":false, "cwd":null, "env":{}, "inherit_env":true, "timeout_ms":100, "max_bytes":1024, "max_lines":10, "spill_dir":root, "key":"escaped", "ledger":root});
        let started = std::time::Instant::now();
        let out = Command::new("python3")
            .args([
                "-c",
                HELPER,
                &STANDARD.encode(serde_json::to_vec(&args).unwrap()),
            ])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(74));
        assert!(started.elapsed() < Duration::from_secs(3));
        let hash = format!("{:x}", Sha256::digest(b"escaped"));
        assert!(!root.join(format!("{hash}.json")).exists());
        fs::remove_dir_all(root).unwrap();
    }

    fn process_record(state: &str) -> serde_json::Value {
        json!({"id":"cmd","kind":"exec","cwd":"/","stdin":"closed","keepLogs":"on_exit_ttl",
            "state":state,"createdAt":"2099-01-01T00:00:00Z","truncatedHead":false})
    }

    fn launch() -> Step {
        Step::json("POST /tool/box/processes", process_record("running"))
    }

    fn page(cursor: usize, data: &[u8], eof: bool) -> Step {
        let frames = if data.is_empty() {
            vec![]
        } else {
            vec![
                json!({"cursor":cursor.to_string(),"channel":"stdout","timestamp":0,"data":STANDARD.encode(data)}),
            ]
        };
        Step::json(
            "GET /tool/box/processes/cmd/logs?encoding=base64&limit=1",
            json!({"frames":frames,"nextCursor":cursor.to_string(),"truncatedHead":false,"eof":eof}),
        )
    }

    fn status(code: i32) -> Step {
        let mut result = process_record("terminal");
        result["exitCode"] = json!(code);
        result["reason"] = json!("exited");
        Step::json("GET /tool/box/processes/cmd", result)
    }

    fn cleanup() -> Step {
        Step::new("DELETE /tool/box/processes/cmd", 204, vec![])
    }

    fn ledger_setup(url: &Url, code: i32) -> Vec<Step> {
        let mut steps = Vec::from(grant(url, "fs"));
        steps.extend(grant(url, "exec"));
        steps.extend([
            Step::new(
                "POST /tool/box/files/folder?path=%2Fledger&mode=0700",
                204,
                vec![],
            ),
            launch(),
            page(0, b"", true),
            status(code),
            cleanup(),
        ]);
        steps
    }

    async fn process_fixture(
        snapshots: Vec<(bool, &str)>,
        result: Option<String>,
        stage: bool,
    ) -> (Url, tokio::task::JoinHandle<Vec<Request>>) {
        fixture(|url| {
            let mut steps = if stage {
                let mut steps = ledger_setup(url, 0);
                steps.push(Step::new("POST /tool/box/files/upload?", 204, vec![]));
                steps
            } else {
                Vec::from(grant(url, "exec"))
            };
            steps.push(launch());
            let mut cursor = 0;
            for (eof, bytes) in snapshots {
                if bytes.is_empty() {
                    steps.push(page(cursor, &[], eof));
                }
                let mut chunks = bytes.as_bytes().chunks(24 * 1024).peekable();
                while let Some(bytes) = chunks.next() {
                    cursor += 1;
                    let mut step = page(cursor, bytes, eof && chunks.peek().is_none());
                    if cursor > 1 {
                        step.method_path
                            .push_str(&format!("&cursor={}", cursor - 1));
                    }
                    steps.push(step);
                }
                if eof {
                    steps.extend([status(0), cleanup()]);
                }
            }
            if let Some(result) = result {
                steps.push(Step::binary(
                    "GET /tool/box/files/download?",
                    result.into_bytes(),
                ));
            }
            steps
        })
        .await
    }

    #[tokio::test]
    async fn incomplete_logs_are_uncertain_and_never_cleaned_up() {
        for body in [
            None,
            Some("not-json"),
            Some(r#"{"frames":[],"nextCursor":"next","truncatedHead":true,"eof":true}"#),
        ] {
            let (base, task) = fixture(|url| {
                let mut steps = Vec::from(grant(url, "exec"));
                steps.push(launch());
                steps.push(Step::new(
                    "GET /tool/box/processes/cmd/logs?",
                    if body.is_some() { 200 } else { 0 },
                    body.unwrap_or("").as_bytes().to_vec(),
                ));
                steps
            })
            .await;
            assert!(fixture_sandbox(base, Duration::from_secs(2))
                .run_remote("print(1)", json!({}), &CancellationToken::new(), None)
                .await
                .is_err());
            assert_eq!(task.await.unwrap().len(), 4);
        }
    }

    #[tokio::test]
    async fn cancellation_after_dispatch_stops_polling() {
        let (base, task) = process_fixture(vec![(false, ""); 20], None, false).await;
        let sandbox = fixture_sandbox(base, Duration::from_secs(3));
        let cancel = CancellationToken::new();
        let trigger = cancel.clone();
        let operation = tokio::spawn(async move {
            sandbox
                .run_remote("print(1)", json!({}), &cancel, None)
                .await
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        trigger.cancel();
        assert!(operation.await.unwrap().is_err());
        task.abort();
    }

    #[tokio::test]
    async fn whole_deadline_stops_empty_log_polling() {
        let (base, task) = process_fixture(vec![(false, ""); 20], None, false).await;
        let sandbox = fixture_sandbox(base, Duration::from_millis(280));
        let now = std::time::Instant::now();
        assert!(sandbox
            .run_remote("print(1)", json!({}), &CancellationToken::new(), None)
            .await
            .is_err());
        assert!(now.elapsed() < Duration::from_secs(2));
        task.abort();
    }

    #[tokio::test]
    async fn basic_execute_separates_channels_across_fragmented_records() {
        let stdout = vec![0xff; 65_536];
        let stderr = b"stderr\0bytes\n".to_vec();
        let records = format!(
            "{}\n{}\n",
            json!({"channel":"stdout","data":STANDARD.encode(&stdout)}),
            json!({"channel":"stderr","data":STANDARD.encode(&stderr)})
        );
        assert!(records.len() > 65_536);
        let mut combined = stdout.clone();
        combined.extend_from_slice(&stderr);
        let result = json!({"result":{"kind":"exec", "exit_code":7, "signal":null,
            "total_bytes":combined.len(), "stdout":STANDARD.encode(&combined), "stderr":"",
            "truncated":false, "spill_path":null, "duration_ms":1}})
        .to_string();
        let (base, task) = process_fixture(
            vec![(false, &records[..65_536]), (true, &records[65_536..])],
            Some(result),
            true,
        )
        .await;
        let sandbox = fixture_sandbox(base, Duration::from_secs(3));
        let output = sandbox
            .execute("fixture command", combined.len(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(output.exit_code, 7);
        assert_eq!(output.stdout, stdout);
        assert_eq!(output.stderr, stderr);
        let requests = task.await.unwrap();
        assert!(requests[4].line.contains("mode=0700"));
        assert!(requests[9].line.contains("/files/upload?"));
        assert_eq!(requests[10].line, "POST /tool/box/processes");
        assert!(requests.last().unwrap().line.contains("/files/download?"));
    }

    #[tokio::test]
    async fn basic_execute_uses_raw_limit_with_real_helper_results() {
        use std::{fs, process::Command};
        for (script, cap, expected_stdout, expected_stderr, refused) in [
            (
                "import os;os.write(1,b'x\\n'*2001);os.write(2,b'err')",
                4005,
                b"x\n".repeat(2001),
                b"err".to_vec(),
                false,
            ),
            (
                "import os;os.write(1,b'\\xff');os.write(2,b'\\xfe')",
                2,
                vec![0xff],
                vec![0xfe],
                false,
            ),
            (
                "import os;os.write(1,b'ab');os.write(2,b'c')",
                2,
                b"ab".to_vec(),
                b"c".to_vec(),
                true,
            ),
        ] {
            let root = std::env::temp_dir().join(format!("daytona-basic-{}", uuid::Uuid::new_v4()));
            fs::create_dir(&root).unwrap();
            let args = json!({"op":"exec", "command":["python3", "-c", script], "shell":false, "cwd":null, "env":{}, "inherit_env":true, "timeout_ms":null, "max_bytes":cap, "max_lines":2000, "spill_dir":root, "key":"exec", "ledger":root});
            let helper = Command::new("python3")
                .args([
                    "-c",
                    HELPER,
                    &STANDARD.encode(serde_json::to_vec(&args).unwrap()),
                ])
                .output()
                .unwrap();
            assert!(
                helper.status.success(),
                "{}",
                String::from_utf8_lossy(&helper.stderr)
            );
            let result =
                fs::read_to_string(root.join(format!("{:x}.json", Sha256::digest(b"exec"))))
                    .unwrap();
            let parsed: serde_json::Value = serde_json::from_str(&result).unwrap();
            assert_eq!(parsed["result"]["truncated"], true);
            let records = String::from_utf8(helper.stdout).unwrap();
            let (base, task) = process_fixture(vec![(true, &records)], Some(result), true).await;
            let sandbox = fixture_sandbox(base, Duration::from_secs(3));
            let output = sandbox
                .execute("fixture command", cap, CancellationToken::new())
                .await;
            if refused {
                assert!(matches!(output, Err(WorkspaceError::Refused)));
            } else {
                let output = output.unwrap();
                assert_eq!(output.stdout, expected_stdout);
                assert_eq!(output.stderr, expected_stderr);
            }
            task.await.unwrap();
            fs::remove_dir_all(root).unwrap();
        }
    }

    #[tokio::test]
    async fn long_search_query_cursor_is_bounded_bound_and_reusable() {
        let response = |more: bool, next: serde_json::Value, line: &str| {
            json!({
                "lines":[line], "matched":1, "more":more, "truncated_bytes":false,
                "truncated_lines":false, "next":next
            })
            .to_string()
        };
        let first = response(true, json!({"key":1, "row_offset":0}), "first");
        let (base, task) = process_fixture(vec![(true, &first)], None, false).await;
        let sandbox = fixture_sandbox(base, Duration::from_secs(3));
        let mut query = GrepQuery {
            root: "/w".into(),
            pattern: "a".repeat(20000),
            glob: None,
            literal: true,
            ignore_case: false,
            context: 0,
            limit: 1,
            byte_cap: 100,
            cursor: None,
        };
        let page = sandbox
            .search(SearchRequest::Grep(query.clone()), CancellationToken::new())
            .await
            .unwrap();
        task.await.unwrap();
        let cursor = page.next_cursor.unwrap();
        assert!(cursor.len() < 256);
        assert!(!cursor.contains(&query.pattern));
        let (base, task) = process_fixture(vec![(true, &first)], None, false).await;
        let repeated = fixture_sandbox(base, Duration::from_secs(3))
            .search(SearchRequest::Grep(query.clone()), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(repeated.next_cursor.as_deref(), Some(cursor.as_str()));
        task.await.unwrap();
        query.cursor = Some(cursor.clone());
        let second = response(false, serde_json::Value::Null, "second");
        let (base, task) = process_fixture(vec![(true, &second)], None, false).await;
        let sandbox = fixture_sandbox(base, Duration::from_secs(3));
        let page = sandbox
            .search(SearchRequest::Grep(query.clone()), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(page.lines, ["second"]);
        assert!(!page.has_more);
        task.await.unwrap();
        query.pattern.push('b');
        assert!(matches!(
            sandbox
                .search(SearchRequest::Grep(query), CancellationToken::new())
                .await,
            Err(FileError {
                code: FileErrorCode::Invalid,
                ..
            })
        ));
        let cursor_value: serde_json::Value = serde_json::from_str(&cursor).unwrap();
        assert_eq!(cursor_value["query_hash"].as_str().unwrap().len(), 64);
    }

    #[tokio::test]
    async fn cursor_pages_deliver_more_than_four_mib_without_loss() {
        let block = vec![b'x'; 65536];
        let frame = format!(
            "{}\n",
            json!({"channel":"stdout","data":STANDARD.encode(&block)})
        );
        let records = frame.repeat(65);
        let (base, task) = process_fixture(vec![(true, &records)], None, false).await;
        let sandbox = fixture_sandbox(base, Duration::from_secs(15));
        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let output = captured.clone();
        let callback: OutputCallback =
            Arc::new(move |chunk| output.lock().unwrap().extend_from_slice(&chunk.bytes));
        sandbox
            .run_remote(
                HELPER,
                json!({}),
                &CancellationToken::new(),
                Some(&callback),
            )
            .await
            .unwrap();
        assert_eq!(*captured.lock().unwrap(), block.repeat(65));
        task.await.unwrap();
    }

    #[tokio::test]
    async fn max_size_write_stages_raw_bytes_and_uses_small_command() {
        let (base, task) = fixture(|url| {
            let mut steps = ledger_setup(url, 0);
            steps.extend([
                Step::new("POST /tool/box/files/upload?", 204, vec![]),
                Step::new("POST /tool/box/files/upload?", 204, vec![]),
                launch(),
                page(0, b"", true),
                status(0),
                cleanup(),
                Step::binary(
                    "GET /tool/box/files/download?",
                    br#"{"result":{"kind":"write"}}"#.to_vec(),
                ),
            ]);
            steps
        })
        .await;
        let sandbox = fixture_sandbox(base, Duration::from_secs(8));
        sandbox
            .durable_write(
                Path::new("file"),
                vec![b'x'; MAX_UPLOAD],
                "large",
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let requests = task.await.unwrap();
        assert!(requests[9].line.contains(".bin&atomic=true"));
        let (header, body) = requests[9].body.split_at(
            requests[9]
                .body
                .windows(4)
                .position(|w| w == b"\r\n\r\n")
                .unwrap()
                + 4,
        );
        assert!(std::str::from_utf8(header)
            .unwrap()
            .contains("name=\"file\""));
        assert!(body[..MAX_UPLOAD].iter().all(|b| *b == b'x'));
        assert!(requests[10].body.len() < 4096);
        assert!(requests[11].body.len() < 120 * 1024);
        assert!(requests[11].body.windows(4).all(|w| w != b"xxxx"));
    }

    #[tokio::test]
    async fn a_failed_ledger_bootstrap_never_uploads() {
        let (base, task) = fixture(|url| ledger_setup(url, 1)).await;
        assert!(fixture_sandbox(base, Duration::from_secs(3))
            .durable_write(
                Path::new("file"),
                b"sensitive".to_vec(),
                "key",
                CancellationToken::new()
            )
            .await
            .is_err());
        assert_eq!(task.await.unwrap().len(), 9);
    }
}

#[cfg(test)]
#[path = "process_tests.rs"]
mod process_tests;
