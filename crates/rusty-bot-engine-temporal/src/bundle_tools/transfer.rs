use super::*;
use futures::{StreamExt, TryStreamExt};
use rusty_bot_objects::{IoBudget, MAX_OBJECT_BYTES, Objects};
use rusty_bot_skills::{
    RUNNER_PROTOCOL, RunSpec, SkillBundle, SkillStream, stage_bundle, valid_binding,
};
use rusty_bot_workspace::{
    CommandSpec, ExecOptions, FileError, FileErrorCode, ObjectError, ObjectMetadata, ObjectWrite,
    ObjectWriteCondition, Sandbox, SpillPolicy,
};
use std::{collections::BTreeSet, path::Path, sync::Mutex, time::Duration};

// Bound a single tool call independently of backend limits.
const MAX_TRANSFER_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_BUFFERED_SANDBOX_OUTPUT: u64 = 16 * 1024 * 1024;
const TRANSFER_TIME: Duration = Duration::from_secs(300);

#[derive(Deserialize)]
#[serde(untagged)]
pub(super) enum Input {
    Path(String),
    Versioned(Versioned),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Versioned {
    path: String,
    version: String,
}

enum Destination {
    Sandbox(Arc<dyn Sandbox>),
    Objects(Objects),
}

impl Destination {
    fn get(context: &ToolContext) -> SkillResult<Self> {
        let workspace = context.workspace.as_ref().ok_or(E::Unsupported)?;
        if let Some(sandbox) = workspace.sandbox() {
            Ok(Self::Sandbox(sandbox))
        } else if let Some(objects) = workspace.object_storage() {
            Ok(Self::Objects(Objects::new(objects)))
        } else {
            Err(E::Unsupported)
        }
    }

    async fn input(&self, input: Input, budget: &IoBudget) -> SkillResult<SkillStream> {
        let (path, version) = match input {
            Input::Path(path) => (path, None),
            Input::Versioned(Versioned { path, version }) => (path, Some(version)),
        };
        if !valid_relative_path(&path) {
            return Err(E::Invalid);
        }
        match self {
            Self::Objects(objects) => {
                let read = objects
                    .open(&path, MAX_OBJECT_BYTES, budget)
                    .await
                    .map_err(map_object)?;
                if version.is_some() && version != read.metadata.version {
                    return Err(E::Invalid);
                }
                Ok(Box::pin(read.chunks.map_err(map_object)))
            }
            Self::Sandbox(sandbox) if version.is_none() => {
                let read = sandbox
                    .open_read(Path::new(&path), budget.cancellation().clone())
                    .await
                    .map_err(|e| map_file(e.code, false))?;
                Ok(Box::pin(read.map_err(|e| map_file(e.code, false))))
            }
            Self::Sandbox(_) => Err(E::Invalid),
        }
    }

    async fn write(
        &self,
        path: &str,
        size: u64,
        stream: SkillStream,
        context: &ToolContext,
        budget: &IoBudget,
    ) -> SkillResult<Value> {
        if !valid_relative_path(path) {
            return Err(E::Invalid);
        }
        if size > self.write_limit()? {
            return Err(E::Limit);
        }
        // Keep source errors distinct from destination conflicts. Never
        // substitute one when the destination reports a possible effect.
        let source_error = Arc::new(Mutex::new(None));
        let recorded = source_error.clone();
        let stream = Box::pin(stream.map_err(move |error| {
            if let Ok(mut slot) = recorded.lock() {
                slot.get_or_insert(error);
            }
            map_stream(error)
        }));
        let result = match self {
            Self::Objects(objects) => {
                let object = objects
                    .write_stream(
                        ObjectWrite {
                            key: path.into(),
                            size,
                            content_type: None,
                            condition: ObjectWriteCondition::Create,
                        },
                        stream,
                        budget,
                    )
                    .await
                    .map_err(map_object);
                object.map(object_ref)
            }
            Self::Sandbox(sandbox) => {
                let budget = budget.clone();
                let cap_stream =
                    rusty_bot_objects::adapter::checked_stream(stream, size, budget.clone());
                let stream = Box::pin(cap_stream.map_err(|error| {
                    FileError::new(
                        if error == ObjectError::Cancelled {
                            FileErrorCode::Aborted
                        } else {
                            FileErrorCode::Invalid
                        },
                        None,
                        "skill source stream failed",
                    )
                }));
                let real_path = Path::new(path);
                if let Some(parent) = real_path.parent().filter(|p| !p.as_os_str().is_empty()) {
                    budget
                        .commit(async {
                            Ok(sandbox
                                .create_dir(parent, true, budget.cancellation().clone())
                                .await)
                        })
                        .await
                        .map_err(map_object)?
                        .map_err(|e| map_file(e.code, true))?;
                }
                let key = delivery_key(context, path);
                budget
                    .commit(async {
                        Ok(sandbox
                            .write_stream(
                                real_path,
                                size,
                                stream,
                                &key,
                                budget.cancellation().clone(),
                            )
                            .await)
                    })
                    .await
                    .map_err(map_object)
                    .and_then(|result| result.map_err(|e| map_file(e.code, true)))
                    .map(|()| json!({"path":path, "bytes":size}))
            }
        };
        result.map_err(|error| {
            if error == E::Uncertain {
                error
            } else {
                source_error
                    .lock()
                    .ok()
                    .and_then(|slot| *slot)
                    .unwrap_or(error)
            }
        })
    }

    // Existing bounded output bindings remain usable even on destinations
    // that don't implement large-file transfer. Copy and stage never use it.
    fn output_limit(&self) -> u64 {
        self.write_limit().unwrap_or(match self {
            Self::Objects(_) => MAX_OBJECT_BYTES,
            Self::Sandbox(_) => MAX_BUFFERED_SANDBOX_OUTPUT,
        })
    }

    async fn write_output(
        &self,
        path: &str,
        size: u64,
        mut chunks: SkillStream,
        context: &ToolContext,
        budget: &IoBudget,
    ) -> SkillResult<Value> {
        if self.write_limit().is_ok() {
            return self.write(path, size, chunks, context, budget).await;
        }
        if !valid_relative_path(path) {
            return Err(E::Invalid);
        }
        if size > self.output_limit() {
            return Err(E::Limit);
        }
        match self {
            Self::Objects(objects) => {
                let object = objects
                    .write(
                        ObjectWrite {
                            key: path.into(),
                            size,
                            content_type: None,
                            condition: ObjectWriteCondition::Create,
                        },
                        Box::pin(chunks.map_err(map_stream)),
                        budget,
                    )
                    .await
                    .map_err(map_object)?;
                Ok(object_ref(object))
            }
            Self::Sandbox(sandbox) => {
                let mut data = Vec::with_capacity(size as usize);
                while let Some(chunk) = budget
                    .read(async { Ok(chunks.next().await) })
                    .await
                    .map_err(map_object)?
                {
                    let chunk = chunk?;
                    if chunk.len() > size as usize - data.len() {
                        return Err(E::Unavailable);
                    }
                    data.extend_from_slice(&chunk);
                }
                if data.len() as u64 != size {
                    return Err(E::Unavailable);
                }
                let path_ref = Path::new(path);
                if let Some(parent) = path_ref.parent().filter(|p| !p.as_os_str().is_empty()) {
                    budget
                        .commit(async {
                            Ok(sandbox
                                .create_dir(parent, true, budget.cancellation().clone())
                                .await)
                        })
                        .await
                        .map_err(map_object)?
                        .map_err(|error| map_file(error.code, true))?;
                }
                budget
                    .commit(async {
                        Ok(sandbox
                            .write_file(
                                path_ref,
                                data,
                                &delivery_key(context, path),
                                budget.cancellation().clone(),
                            )
                            .await)
                    })
                    .await
                    .map_err(map_object)?
                    .map_err(|error| map_file(error.code, true))?;
                Ok(json!({"path":path, "bytes":size}))
            }
        }
    }

    fn write_limit(&self) -> SkillResult<u64> {
        match self {
            Self::Sandbox(sandbox) => sandbox.stream_write_limit(),
            Self::Objects(objects) => objects.stream_write_limit(),
        }
        .map(|cap| cap.min(MAX_TRANSFER_BYTES))
        .ok_or(E::Unsupported)
    }
}

fn delivery_key(context: &ToolContext, path: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(context.idempotency_key.as_bytes());
    hash.update(b"\0skills\0");
    hash.update(path.as_bytes());
    format!("skills-{:x}", hash.finalize())
}

pub(super) async fn stage_runner_bundle(
    bundle: &SkillBundle,
    assets: &[String],
    destination: &str,
    context: &ToolContext,
    command: &str,
) -> SkillResult<Value> {
    if !valid_relative_path(destination) {
        return Err(E::Invalid);
    }
    let workspace = Destination::get(context)?;
    let Destination::Sandbox(sandbox) = &workspace else {
        return Err(E::Unsupported);
    };
    let budget = IoBudget::new(TRANSFER_TIME, context.cancellation.clone()).map_err(map_object)?;
    let archive = stage_bundle(
        bundle,
        assets,
        workspace.write_limit()?,
        budget.cancellation().clone(),
    )?;
    let digest = archive.digest();
    let probe = sandbox
        .exec(
            CommandSpec::Argv {
                program: command.into(),
                args: vec!["--protocol-version".into()],
            },
            ExecOptions {
                inherit_env: false,
                timeout: Some(Duration::from_secs(10)),
                spill: SpillPolicy {
                    max_bytes: 1024,
                    max_lines: 4,
                    dir: None,
                },
                ..ExecOptions::default()
            },
            context.cancellation.clone(),
        )
        .await
        .map_err(|_| E::Unsupported)?;
    if probe.exit_code != Some(0)
        || probe.truncated
        || probe.stdout.trim() != RUNNER_PROTOCOL
        || !probe.stderr.is_empty()
    {
        return Err(E::Unsupported);
    }
    let file = workspace
        .write(destination, archive.size, archive.chunks, context, &budget)
        .await?;
    let sha256 = digest.finished().map_err(|_| E::Uncertain)?;
    Ok(
        json!({"archive":file, "sha256":sha256, "skill":bundle.descriptor().name,
        "revision":bundle.descriptor().revision, "command":command, "protocol":RUNNER_PROTOCOL}),
    )
}

fn object_ref(object: ObjectMetadata) -> Value {
    json!({"path":object.key, "bytes":object.size, "version":object.version})
}

pub(super) async fn copy_files(
    bundle: &SkillBundle,
    paths: &[String],
    destination: &str,
    context: &ToolContext,
) -> SkillResult<Value> {
    if !valid_relative_path(destination) || paths.is_empty() || paths.len() > MAX_BINDINGS {
        return Err(E::Invalid);
    }
    let workspace = Destination::get(context)?;
    let cap = workspace.write_limit()?;
    let mut total = 0u64;
    let mut seen = BTreeSet::new();
    let mut files = Vec::new();
    for path in paths {
        if !seen.insert(path) {
            return Err(E::Duplicate);
        }
        let size = bundle.file_size(path)?;
        if size > cap {
            return Err(E::Limit);
        }
        total = total
            .checked_add(size)
            .filter(|total| *total <= MAX_TRANSFER_BYTES)
            .ok_or(E::Limit)?;
        let target = format!("{destination}/{path}");
        if !valid_relative_path(&target) {
            return Err(E::Invalid);
        }
        files.push((path, target, size));
    }
    let budget = IoBudget::new(TRANSFER_TIME, context.cancellation.clone()).map_err(map_object)?;
    let mut result = BTreeMap::new();
    for (path, target, size) in files {
        let stream = budget
            .read(async {
                Ok(bundle
                    .open_file(path, size, budget.cancellation().clone())
                    .await)
            })
            .await
            .map_err(map_object)
            .and_then(|result| result)
            .map_err(|e| after_partial(e, !result.is_empty()))?;
        let entry = workspace
            .write(&target, size, stream, context, &budget)
            .await
            .map_err(|e| after_partial(e, !result.is_empty()))?;
        result.insert(path, entry);
    }
    Ok(json!({ "revision":bundle.descriptor().revision, "files":result }))
}

pub(super) async fn run(
    runner: &dyn SkillRunner,
    bundle: Arc<SkillBundle>,
    entry: String,
    input: Value,
    inputs: BTreeMap<String, Input>,
    outputs: BTreeMap<String, String>,
    context: &ToolContext,
) -> SkillResult<Value> {
    if inputs.len() > MAX_BINDINGS
        || outputs.len() > MAX_BINDINGS
        || inputs
            .keys()
            .chain(outputs.keys())
            .any(|k| !valid_binding(k))
        || outputs.values().any(|p| !valid_relative_path(p))
        || outputs.values().collect::<BTreeSet<_>>().len() != outputs.len()
    {
        return Err(E::Invalid);
    }
    let budget = IoBudget::new(Duration::from_secs(120), context.cancellation.clone())
        .map_err(map_object)?;
    let destination = if inputs.is_empty() && outputs.is_empty() {
        None
    } else {
        Some(Destination::get(context)?)
    };
    let mut files = BTreeMap::new();
    if let Some(workspace) = &destination {
        for (name, file) in inputs {
            files.insert(name, workspace.input(file, &budget).await?);
        }
    }
    let revision = bundle.descriptor().revision.clone();
    let result = runner
        .run(
            bundle,
            RunSpec {
                entry,
                input,
                inputs: files,
                outputs: outputs.keys().cloned().collect(),
            },
            context.cancellation.clone(),
        )
        .await?;
    if result.files.keys().ne(outputs.keys()) {
        return Err(E::Incomplete);
    }
    let mut refs = BTreeMap::new();
    if let Some(workspace) = &destination
        && !result.files.is_empty()
    {
        if result
            .files
            .values()
            .any(|file| file.size > workspace.output_limit())
        {
            return Err(E::Limit);
        }
        for (name, file) in result.files {
            let reference = workspace
                .write_output(&outputs[&name], file.size, file.chunks, context, &budget)
                .await
                .map_err(|e| after_partial(e, !refs.is_empty()))?;
            refs.insert(name, reference);
        }
    }
    Ok(json!({"revision":revision, "value":result.value, "files":refs}))
}

fn after_partial(error: E, already_written: bool) -> E {
    if already_written { E::Uncertain } else { error }
}

fn map_stream(error: E) -> ObjectError {
    match error {
        E::Cancelled => ObjectError::Cancelled,
        E::Timeout => ObjectError::Timeout,
        E::Limit => ObjectError::Limit,
        _ => ObjectError::Unavailable,
    }
}

fn map_object(error: ObjectError) -> E {
    match error {
        ObjectError::Timeout => E::Timeout,
        ObjectError::Cancelled => E::Cancelled,
        ObjectError::Invalid(_) | ObjectError::Conflict => E::Invalid,
        ObjectError::Limit => E::Limit,
        ObjectError::NotFound => E::NotFound,
        ObjectError::Uncertain => E::Uncertain,
        ObjectError::Unsupported => E::Unsupported,
        ObjectError::Unavailable => E::Unavailable,
    }
}

fn map_file(error: FileErrorCode, write: bool) -> E {
    match error {
        FileErrorCode::Unknown | FileErrorCode::Aborted if write => E::Uncertain,
        FileErrorCode::Aborted => E::Cancelled,
        FileErrorCode::NotFound => E::NotFound,
        FileErrorCode::NotSupported => E::Unsupported,
        FileErrorCode::Invalid | FileErrorCode::IsDirectory | FileErrorCode::NotDirectory => {
            E::Invalid
        }
        _ => E::Unavailable,
    }
}
