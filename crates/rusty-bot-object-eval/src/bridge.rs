use super::{
    encode, functions::FunctionRegistry, EvalError, EvalFunctionContext, EvalFunctionError,
    SkillExecution, MAX_EXCHANGE_BYTES, MAX_RESULT_BYTES,
};
use bytes::Bytes;
use futures::{FutureExt, StreamExt};
use rusty_bot_objects::{
    ArtifactIo, IoBudget, ObjectError, ObjectMetadata, ObjectResult, ObjectStream,
    ObjectWriteCondition, Objects, ScratchFile, MAX_OBJECT_BYTES,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::HashMap, panic::AssertUnwindSafe, sync::Arc};

mod fs;

const MAX_HANDLES: usize = 8;
const MAX_SCRATCH_FILES: usize = 64;
const CHUNK_BYTES: usize = 8 * 1024;

pub(crate) struct Bridge {
    io: ArtifactIo,
    budget: IoBudget,
    handles: HashMap<u32, fs::Handle>,
    next_handle: u32,
    fs: fs::Tree,
    allow_publish: bool,
    pending: Option<Publish>,
    functions: Arc<FunctionRegistry>,
    skills: Option<Arc<SkillExecution>>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Request {
    File(fs::Request),
    Function(FunctionRequest),
    Skill(SkillRequest),
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum SkillRequest {
    RunSkill {
        request: rusty_bot_skills::RunRequest<String, String>,
    },
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum FunctionRequest {
    CallFunction { name: String, args: Vec<Value> },
}

#[derive(Serialize)]
#[serde(untagged)]
enum Reply {
    Value { value: Value },
    Error { error: String, code: &'static str },
}

impl Reply {
    fn from_result<E>(
        result: Result<Value, E>,
        code: impl FnOnce(&E) -> &'static str,
        message: impl FnOnce(&E) -> String,
    ) -> Self {
        match result {
            Ok(value) => Self::Value { value },
            Err(error) => Self::Error {
                error: message(&error),
                code: code(&error),
            },
        }
    }
}

impl crate::wasm::GuestBridge for Bridge {
    fn check(&self) -> Result<(), EvalError> {
        Bridge::check(self)
    }
    async fn request(&mut self, data: &[u8], large_messages: bool) -> Result<Vec<u8>, EvalError> {
        Bridge::request(self, data, large_messages).await
    }
}

struct Publish {
    file: ScratchFile,
    key: String,
    condition: ObjectWriteCondition,
}

struct ByteReader {
    chunks: ObjectStream,
    pending: Bytes,
    terminal: Option<ObjectResult<()>>,
}

impl ByteReader {
    fn new(chunks: ObjectStream) -> Self {
        Self {
            chunks,
            pending: Bytes::new(),
            terminal: None,
        }
    }

    async fn read(&mut self, limit: usize) -> ObjectResult<Option<Bytes>> {
        if let Some(status) = &self.terminal {
            return status.clone().map(|()| None);
        }
        if limit == 0 {
            return Ok(Some(Bytes::new()));
        }
        if self.pending.is_empty() {
            match self.chunks.next().await {
                Some(Ok(chunk)) => self.pending = chunk,
                Some(Err(error)) => {
                    self.terminal = Some(Err(error.clone()));
                    return Err(error);
                }
                None => {
                    self.terminal = Some(Ok(()));
                    return Ok(None);
                }
            }
        }
        Ok(Some(self.pending.split_to(self.pending.len().min(limit))))
    }
}

impl Bridge {
    pub(crate) fn new(
        objects: Objects,
        budget: IoBudget,
        allow_publish: bool,
        functions: Arc<FunctionRegistry>,
    ) -> ObjectResult<Self> {
        Ok(Self {
            io: ArtifactIo::new(objects, MAX_OBJECT_BYTES as usize, MAX_SCRATCH_FILES)?,
            budget,
            handles: HashMap::new(),
            next_handle: 0,
            fs: fs::Tree::default(),
            allow_publish,
            pending: None,
            functions,
            skills: None,
        })
    }

    pub(crate) fn set_skills(&mut self, skills: Option<Arc<SkillExecution>>) {
        self.skills = skills;
    }

    pub(crate) fn check(&self) -> Result<(), EvalError> {
        Ok(self.budget.check()?)
    }

    pub(crate) async fn request(
        &mut self,
        data: &[u8],
        large_messages: bool,
    ) -> Result<Vec<u8>, EvalError> {
        self.check()?;
        let message_limit = if large_messages {
            MAX_RESULT_BYTES
        } else {
            MAX_EXCHANGE_BYTES
        };
        if data.len() > message_limit {
            return Err(EvalError::BridgeLimit);
        }
        let (reply, limit) = match serde_json::from_slice::<Request>(data) {
            Ok(Request::File(request)) if data.len() <= MAX_EXCHANGE_BYTES => (
                Reply::from_result(
                    self.dispatch_fs(request).await,
                    fs::FsError::code,
                    fs::FsError::message,
                ),
                MAX_EXCHANGE_BYTES,
            ),
            Ok(Request::Function(FunctionRequest::CallFunction { name, args })) => {
                (self.call_function(&name, args).await?, message_limit)
            }
            Ok(Request::Skill(SkillRequest::RunSkill { request }))
                if data.len() <= MAX_EXCHANGE_BYTES =>
            {
                (
                    Reply::from_result(
                        self.run_skill(request).await,
                        |_| "ERR_SKILL_RUN",
                        ToString::to_string,
                    ),
                    MAX_EXCHANGE_BYTES,
                )
            }
            _ => (
                Reply::Error {
                    error: fs::FsError::Invalid.message(),
                    code: fs::FsError::Invalid.code(),
                },
                MAX_EXCHANGE_BYTES,
            ),
        };
        self.check()?;
        encode(&reply, limit).ok_or(EvalError::BridgeLimit)
    }

    async fn call_function(&mut self, name: &str, args: Vec<Value>) -> Result<Reply, EvalError> {
        let Some(function) = self.functions.get(name) else {
            return Ok(Reply::Error {
                error: "eval function is not registered".into(),
                code: "ERR_EVAL_FUNCTION_NOT_FOUND",
            });
        };
        let budget = self.budget.clone();
        let result = budget
            .read(async {
                let call = async {
                    let mut context = EvalFunctionContext::new(self);
                    function.call(args, &mut context).await
                };
                Ok(AssertUnwindSafe(call).catch_unwind().await)
            })
            .await?
            .map_err(|_| EvalError::FunctionPanicked)?;
        Ok(Reply::from_result(
            result,
            EvalFunctionError::code,
            ToString::to_string,
        ))
    }

    pub(crate) async fn publish(&mut self) -> ObjectResult<Option<ObjectMetadata>> {
        self.budget.check()?;
        let Some(pending) = self.pending.take() else {
            return Ok(None);
        };
        self.io
            .publish_file(
                &pending.file,
                &pending.key,
                None,
                pending.condition,
                &self.budget,
            )
            .await
            .map(Some)
    }

    async fn metadata(&mut self, key: &str) -> ObjectResult<ObjectMetadata> {
        self.io.objects().metadata(key, &self.budget).await
    }

    fn queue_publish(
        &mut self,
        file: ScratchFile,
        key: String,
        if_version: Option<String>,
    ) -> ObjectResult<()> {
        if self.pending.is_some() {
            return Err(ObjectError::Invalid("only one publication per eval"));
        }
        let condition = if_version.map_or(ObjectWriteCondition::Create, |version| {
            ObjectWriteCondition::Replace { version }
        });
        self.pending = Some(Publish {
            file,
            key,
            condition,
        });
        Ok(())
    }

    fn check_handle_capacity(&self) -> ObjectResult<()> {
        if self.handles.len() >= MAX_HANDLES {
            Err(ObjectError::Limit)
        } else {
            Ok(())
        }
    }

    fn insert(&mut self, handle: fs::Handle) -> ObjectResult<Value> {
        // Handle identity is independent of calls (and never reuses closed IDs).
        self.next_handle = self.next_handle.checked_add(1).ok_or(ObjectError::Limit)?;
        self.handles.insert(self.next_handle, handle);
        Ok(Value::from(self.next_handle))
    }
}

fn json_value(value: impl serde::Serialize) -> ObjectResult<Value> {
    serde_json::to_value(value).map_err(|_| ObjectError::Unavailable)
}

#[cfg(test)]
#[path = "bridge_tests.rs"]
mod tests;
