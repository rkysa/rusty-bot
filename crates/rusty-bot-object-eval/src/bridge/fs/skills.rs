use super::{Path, MAX_OBJECT_BYTES};
use crate::{encode, skill_runner::object_error, Bridge};
use futures::{FutureExt, StreamExt};
use rusty_bot_objects::{ObjectError, MAX_CHUNK_BYTES};
use rusty_bot_skills::{
    valid_binding, RunRequest, RunSpec, SkillError as E, SkillResult, MAX_BINDINGS,
    MAX_CONTROL_BYTES,
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    panic::AssertUnwindSafe,
};

impl Bridge {
    pub(in crate::bridge) async fn run_skill(
        &mut self,
        request: RunRequest<String, String>,
    ) -> SkillResult<Value> {
        let skills = self.skills.clone().ok_or(E::Unsupported)?;
        let bundle = skills.catalog.get(&request.skill)?;
        if request.inputs.len() > MAX_BINDINGS
            || request.outputs.len() > MAX_BINDINGS
            || request
                .inputs
                .keys()
                .chain(request.outputs.keys())
                .any(|name| !valid_binding(name))
        {
            return Err(E::Invalid);
        }
        let mut outputs = BTreeMap::new();
        let mut targets = BTreeSet::new();
        for (name, raw) in request.outputs {
            let path = Path::new(&raw).map_err(fs_error)?;
            self.fs_idle(&path.key, true).map_err(fs_error)?;
            if !targets.insert(path.key.clone()) {
                return Err(E::Duplicate);
            }
            self.fs
                .prepare_file(&path, true, self.reserved_names())
                .map_err(fs_error)?;
            outputs.insert(name, path);
        }
        let mut inputs = BTreeMap::new();
        for (name, raw) in request.inputs {
            let read = self
                .fs_open_read(&Path::new(&raw).map_err(fs_error)?)
                .await
                .map_err(fs_error)?;
            inputs.insert(
                name,
                Box::pin(read.chunks.map(|chunk| chunk.map_err(object_error))) as _,
            );
        }
        let budget = self.budget.clone();
        let cancel = budget.cancellation().child_token();
        let _cancel = cancel.clone().drop_guard();
        let spec = RunSpec {
            entry: request.entry,
            input: request.input,
            inputs,
            outputs: outputs.keys().cloned().collect(),
        };
        let mut result = budget
            .read(async {
                Ok(AssertUnwindSafe(skills.runner.run(bundle, spec, cancel))
                    .catch_unwind()
                    .await)
            })
            .await
            .map_err(object_error)?
            .map_err(|_| E::Unavailable)??;
        if result.files.len() != outputs.len() || encode(&result.value, MAX_CONTROL_BYTES).is_none()
        {
            return Err(E::Incomplete);
        }
        // Install into a new private scratch tree only after every stream is
        // complete. A caught JS error cannot leave any new path behind.
        let mut next = self.fs.clone();
        let mut refs = BTreeMap::new();
        for (name, path) in outputs {
            next.prepare_file(&path, true, self.reserved_names())
                .map_err(fs_error)?;
            let file = result.files.remove(&name).ok_or(E::Incomplete)?;
            if file.size > MAX_OBJECT_BYTES {
                return Err(E::Limit);
            }
            let mut writer = self
                .io
                .create_scratch(budget.clone())
                .map_err(object_error)?;
            let mut size = 0u64;
            let mut chunks = file.chunks;
            while let Some(chunk) = budget
                .read(async { Ok(chunks.next().await) })
                .await
                .map_err(object_error)?
            {
                let chunk = chunk?;
                if chunk.is_empty() {
                    return Err(E::Invalid);
                }
                size = size
                    .checked_add(chunk.len() as u64)
                    .filter(|size| *size <= file.size)
                    .ok_or(E::Limit)?;
                for chunk in chunk.chunks(MAX_CHUNK_BYTES) {
                    writer.write_chunk(chunk).map_err(object_error)?;
                }
            }
            if size != file.size {
                return Err(E::Incomplete);
            }
            next.finish_file(
                path.key.clone(),
                writer.finish_file().map_err(object_error)?,
            );
            refs.insert(
                name,
                json!({"path": format!("/{}", path.key), "size": size}),
            );
        }
        budget.check().map_err(object_error)?;
        let reply = json!({"value": result.value, "files": refs});
        // JSON escaping can expand paths; don't commit scratch if the reply
        // won't fit in the existing eval bridge.
        if encode(&reply, crate::MAX_EXCHANGE_BYTES - 32).is_none() {
            return Err(E::Limit);
        }
        self.fs = next;
        Ok(reply)
    }
}

fn fs_error(error: super::FsError) -> E {
    use super::FsError;
    match error {
        FsError::Object(error) => object_error(error),
        FsError::Missing => E::NotFound,
        FsError::Limit => object_error(ObjectError::Limit),
        FsError::Exists => E::Duplicate,
        _ => E::Invalid,
    }
}
