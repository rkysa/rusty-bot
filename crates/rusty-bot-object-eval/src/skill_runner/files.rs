use super::{object_error, SkillResult, SkillRunPolicy, E};
use crate::{encode, wasm::GuestBridge, EvalError, MAX_EXCHANGE_BYTES};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use rusty_bot_objects::IoBudget;
use rusty_bot_skills::{
    file_stream, is_script, OutputFile, RunResult, SkillBundle, SkillStream, CHUNK_BYTES,
    MAX_BINDINGS, MAX_RUN_FILE_BYTES,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::Arc,
};
use tokio::{
    io::{AsyncSeekExt, AsyncWriteExt},
    sync::OwnedSemaphorePermit,
};

// Bound bridge chat even when the script uses tiny chunks or reopens resources.
const MAX_REQUESTS: usize = 131_072;

pub(super) struct SkillFiles {
    bundle: Arc<SkillBundle>,
    budget: IoBudget,
    inputs: BTreeMap<String, Reader>,
    resources: BTreeMap<u32, Reader>,
    next_resource: u32,
    outputs: BTreeMap<String, Option<Writer>>,
    code: CodeBudget,
    read_left: u64,
    written_left: u64,
    requests_left: usize,
}

struct CodeBudget {
    per_module: usize,
    bytes_left: usize,
    modules_left: usize,
}

struct Reader {
    stream: SkillStream,
    pending: Bytes,
    open: bool,
    eof: bool,
}

struct Writer {
    file: tokio::fs::File,
    size: u64,
    closed: bool,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    OpenInput { name: String },
    ReadInput { name: String },
    LoadModule { path: String },
    OpenResource { path: String },
    ReadResource { handle: u32 },
    CloseResource { handle: u32 },
    CreateOutput { name: String },
    WriteOutput { name: String, data: String },
    CloseOutput { name: String },
}

impl SkillFiles {
    pub(super) fn new(
        bundle: Arc<SkillBundle>,
        budget: IoBudget,
        inputs: BTreeMap<String, SkillStream>,
        outputs: Vec<String>,
        policy: SkillRunPolicy,
    ) -> SkillResult<Self> {
        if outputs.iter().collect::<BTreeSet<_>>().len() != outputs.len() {
            return Err(E::Duplicate);
        }
        Ok(Self {
            bundle,
            budget,
            inputs: inputs
                .into_iter()
                .map(|(name, stream)| {
                    (
                        name,
                        Reader {
                            stream,
                            pending: Bytes::new(),
                            open: false,
                            eof: false,
                        },
                    )
                })
                .collect(),
            resources: BTreeMap::new(),
            next_resource: 0,
            outputs: outputs.into_iter().map(|name| (name, None)).collect(),
            code: CodeBudget {
                per_module: policy.max_module_bytes,
                bytes_left: policy.max_loaded_module_bytes,
                modules_left: policy.max_modules,
            },
            read_left: MAX_RUN_FILE_BYTES,
            written_left: MAX_RUN_FILE_BYTES,
            requests_left: MAX_REQUESTS,
        })
    }

    async fn dispatch(&mut self, request: Request) -> SkillResult<Value> {
        match request {
            Request::OpenInput { name } => {
                let reader = self.inputs.get_mut(&name).ok_or(E::NotFound)?;
                if reader.open {
                    return Err(E::Invalid);
                }
                reader.open = true;
                Ok(Value::Null)
            }
            Request::ReadInput { name } => {
                let reader = self.inputs.get_mut(&name).ok_or(E::NotFound)?;
                if !reader.open {
                    return Err(E::Invalid);
                }
                let chunk = reader.read(&self.budget).await?;
                encode_chunk(chunk, &mut self.read_left)
            }
            Request::LoadModule { .. } => Err(E::Script),
            Request::OpenResource { path } => {
                if self.resources.len() == MAX_BINDINGS {
                    return Err(E::Limit);
                }
                let stream = self.open(&path, self.read_left).await?;
                let handle = self.next_resource;
                self.next_resource = handle.checked_add(1).ok_or(E::Limit)?;
                self.resources.insert(
                    handle,
                    Reader {
                        stream,
                        pending: Bytes::new(),
                        open: true,
                        eof: false,
                    },
                );
                Ok(json!(handle))
            }
            Request::ReadResource { handle } => {
                let reader = self.resources.get_mut(&handle).ok_or(E::NotFound)?;
                let chunk = reader.read(&self.budget).await?;
                encode_chunk(chunk, &mut self.read_left)
            }
            Request::CloseResource { handle } => {
                self.resources.remove(&handle).ok_or(E::NotFound)?;
                Ok(Value::Null)
            }
            Request::CreateOutput { name } => {
                let slot = self.outputs.get_mut(&name).ok_or(E::Invalid)?;
                if slot.is_some() {
                    return Err(E::Duplicate);
                }
                // Unnamed temporary files are never visible in a workspace and
                // are reclaimed even if the operation is dropped or killed.
                let file = tempfile::tempfile().map_err(|_| E::Unavailable)?;
                *slot = Some(Writer {
                    file: file.into(),
                    size: 0,
                    closed: false,
                });
                Ok(Value::Null)
            }
            Request::WriteOutput { name, data } => {
                if data.len() > CHUNK_BYTES.div_ceil(3) * 4 {
                    return Err(E::Limit);
                }
                let bytes = STANDARD.decode(data).map_err(|_| E::Invalid)?;
                if bytes.len() > CHUNK_BYTES || bytes.len() as u64 > self.written_left {
                    return Err(E::Limit);
                }
                let writer = self
                    .outputs
                    .get_mut(&name)
                    .and_then(Option::as_mut)
                    .filter(|writer| !writer.closed)
                    .ok_or(E::Incomplete)?;
                io(&self.budget, writer.file.write_all(&bytes)).await?;
                writer.size += bytes.len() as u64;
                self.written_left -= bytes.len() as u64;
                Ok(Value::Null)
            }
            Request::CloseOutput { name } => {
                let writer = self
                    .outputs
                    .get_mut(&name)
                    .and_then(Option::as_mut)
                    .filter(|writer| !writer.closed)
                    .ok_or(E::Incomplete)?;
                io(&self.budget, writer.file.flush()).await?;
                writer.closed = true;
                Ok(Value::Null)
            }
        }
    }

    async fn open(&mut self, path: &str, max_bytes: u64) -> SkillResult<SkillStream> {
        let cancel = self.budget.cancellation().clone();
        self.budget
            .read(async { Ok(self.bundle.open_file(path, max_bytes, cancel).await) })
            .await
            .map_err(object_error)?
    }

    async fn load_module(&mut self, path: &str) -> SkillResult<Vec<u8>> {
        if !is_script(path) {
            return Err(E::Script);
        }
        let size = usize::try_from(self.bundle.file_size(path)?).map_err(|_| E::Limit)?;
        self.code.modules_left = self.code.modules_left.checked_sub(1).ok_or(E::Limit)?;
        self.code.bytes_left = self.code.bytes_left.checked_sub(size).ok_or(E::Limit)?;
        let mut stream = self.open(path, self.code.per_module as u64).await?;
        let mut data = Vec::new();
        data.try_reserve_exact(size).map_err(|_| E::Limit)?;
        while let Some(chunk) = self
            .budget
            .read(async { Ok(stream.next().await) })
            .await
            .map_err(object_error)?
        {
            data.extend_from_slice(&chunk?);
        }
        std::str::from_utf8(&data).map_err(|_| E::Script)?;
        Ok(data)
    }

    pub(super) async fn finish(
        self,
        value: Value,
        slot: OwnedSemaphorePermit,
    ) -> SkillResult<RunResult> {
        self.budget.check().map_err(object_error)?;
        let mut files = BTreeMap::new();
        let slot = Arc::new(slot);
        for (name, writer) in self.outputs {
            let Writer { mut file, size, .. } =
                writer.filter(|writer| writer.closed).ok_or(E::Incomplete)?;
            io(&self.budget, file.rewind()).await?;
            let take_slot = slot.clone();
            let stream = file_stream(file, size, self.budget.cancellation().clone());
            // Keep output storage charged to the invocation slot until the
            // caller consumes (or drops) the last returned stream.
            let chunks = Box::pin(stream.map_ok(move |chunk| {
                let _slot = &take_slot;
                chunk
            }));
            files.insert(name, OutputFile { size, chunks });
        }
        self.budget.check().map_err(object_error)?;
        Ok(RunResult { value, files })
    }
}

impl Reader {
    async fn read(&mut self, budget: &IoBudget) -> SkillResult<Option<Bytes>> {
        while self.pending.is_empty() && !self.eof {
            let chunk = budget
                .read(async { Ok(self.stream.next().await) })
                .await
                .map_err(object_error)?;
            match chunk {
                Some(bytes) => self.pending = bytes?,
                None => self.eof = true,
            }
            // An injected source can emit empty chunks indefinitely. Yield
            // rather than losing the async timeout/cancellation boundary.
            if !self.eof && self.pending.is_empty() {
                tokio::task::yield_now().await;
            }
        }
        if self.eof {
            return Ok(None);
        }
        Ok(Some(
            self.pending.split_to(self.pending.len().min(CHUNK_BYTES)),
        ))
    }
}

impl GuestBridge for SkillFiles {
    fn check(&self) -> Result<(), EvalError> {
        Ok(self.budget.check()?)
    }

    async fn request(&mut self, data: &[u8], large_messages: bool) -> Result<Vec<u8>, EvalError> {
        self.check()?;
        if data.len() > MAX_EXCHANGE_BYTES || self.requests_left == 0 {
            return Err(EvalError::BridgeLimit);
        }
        self.requests_left -= 1;
        let request = serde_json::from_slice(data).map_err(|_| E::Script)?;
        // Module loaders are trusted guest code. A module reply is raw UTF-8,
        // transferred once by the v3 bridge, not JSON-escaped or base64.
        if let Request::LoadModule { path } = request {
            if !large_messages {
                return Err(EvalError::BridgeLimit);
            }
            let code = self.load_module(&path).await?;
            self.check()?;
            return Ok(code);
        }
        // Failed input/output streams cannot be turned into success by JS.
        let value = self.dispatch(request).await?;
        self.check()?;
        encode(&json!({"value":value}), MAX_EXCHANGE_BYTES).ok_or(EvalError::BridgeLimit)
    }
}

fn encode_chunk(chunk: Option<Bytes>, remaining: &mut u64) -> SkillResult<Value> {
    let Some(chunk) = chunk else {
        return Ok(Value::Null);
    };
    *remaining = remaining.checked_sub(chunk.len() as u64).ok_or(E::Limit)?;
    Ok(Value::String(STANDARD.encode(chunk)))
}

async fn io<T>(
    budget: &IoBudget,
    future: impl Future<Output = std::io::Result<T>>,
) -> SkillResult<T> {
    budget
        .read(async { Ok(future.await) })
        .await
        .map_err(object_error)?
        .map_err(|_| E::Unavailable)
}
