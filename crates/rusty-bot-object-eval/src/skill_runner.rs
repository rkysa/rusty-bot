//! The dedicated guest entry and bridge for untrusted skill modules.
//! The bridge never has an object registry, a workspace path, or eval callbacks.
mod files;

use crate::{encode, wasm::Guest, EvalError, MAX_MODULE_BYTES};
use rusty_bot_objects::{IoBudget, ObjectError};
use rusty_bot_skills::{
    is_script, valid_binding, RunResult, RunSpec, SkillBundle, SkillError as E, SkillResult,
    SkillRunner, MAX_BINDINGS, MAX_CONTROL_BYTES, RUNNER_PROTOCOL,
};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};

const MIB: usize = 1024 * 1024;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

/// Limits shared by the SDK and the provisioned shell command. Unlike ordinary
/// eval, a skill must have finite CPU, wall-time, and concurrency budgets.
#[derive(Clone, Copy, Debug)]
pub struct SkillRunPolicy {
    pub wall_time: Duration,
    pub fuel: u64,
    pub concurrent_calls: usize,
    /// Maximum source bytes for one JavaScript module.
    pub max_module_bytes: usize,
    /// Cumulative bytes across modules actually imported by one run.
    pub max_loaded_module_bytes: usize,
    /// Also bounds the metadata/compile cost of very small modules.
    pub max_modules: usize,
}

impl Default for SkillRunPolicy {
    fn default() -> Self {
        Self {
            wall_time: Duration::from_secs(120),
            fuel: 64_000_000_000,
            concurrent_calls: 2,
            max_module_bytes: 4 * MIB,
            max_loaded_module_bytes: 16 * MIB,
            max_modules: 256,
        }
    }
}

pub struct WasmSkillRunner {
    guest: Guest,
    policy: SkillRunPolicy,
    slots: Arc<Semaphore>,
    revision: String,
}

impl WasmSkillRunner {
    /// `guest` is trusted deployment input built from `guests/object-eval`,
    /// never a skill's file. Every invocation gets new Wasm and QuickJS state.
    pub fn new(guest: &[u8], policy: SkillRunPolicy) -> SkillResult<Self> {
        if guest.is_empty() || guest.len() > MAX_MODULE_BYTES {
            return Err(E::Unsupported);
        }
        if policy.fuel == 0
            || !(1..=16).contains(&policy.concurrent_calls)
            || policy.wall_time.is_zero()
            || policy.wall_time > Duration::from_secs(300)
            || !(1..=8 * MIB).contains(&policy.max_module_bytes)
            || !(policy.max_module_bytes..=32 * MIB).contains(&policy.max_loaded_module_bytes)
            || !(1..=1024).contains(&policy.max_modules)
        {
            return Err(E::Invalid);
        }
        let mut hash = Sha256::new();
        hash.update(b"rusty-bot/skill-wasm-host/v2\0");
        hash.update(RUNNER_PROTOCOL);
        hash.update(policy.wall_time.as_nanos().to_le_bytes());
        hash.update(policy.fuel.to_le_bytes());
        for bound in [
            policy.concurrent_calls,
            policy.max_module_bytes,
            policy.max_loaded_module_bytes,
            policy.max_modules,
        ] {
            hash.update((bound as u64).to_le_bytes());
        }
        hash.update(guest);
        Ok(Self {
            guest: Guest::for_skills(guest).map_err(|_| E::Unsupported)?,
            policy,
            slots: Arc::new(Semaphore::new(policy.concurrent_calls)),
            revision: format!("skill-wasm-v2-{:x}", hash.finalize()),
        })
    }
}

#[async_trait::async_trait]
impl SkillRunner for WasmSkillRunner {
    fn revision(&self) -> &str {
        &self.revision
    }

    async fn run(
        &self,
        bundle: Arc<SkillBundle>,
        spec: RunSpec,
        cancel: CancellationToken,
    ) -> SkillResult<RunResult> {
        let budget = IoBudget::new(self.policy.wall_time, cancel).map_err(object_error)?;
        budget.check().map_err(object_error)?;
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| E::Busy)?;
        if !is_script(&spec.entry)
            || spec.outputs.len() > MAX_BINDINGS
            || spec.inputs.len() > MAX_BINDINGS
            || spec
                .outputs
                .iter()
                .chain(spec.inputs.keys())
                .any(|name| !valid_binding(name))
        {
            return Err(E::Invalid);
        }
        let _ = bundle.file_size(&spec.entry)?;
        let arguments = guest_arguments(&spec.entry, &spec.input)?;
        let mut bridge =
            files::SkillFiles::new(bundle, budget, spec.inputs, spec.outputs, self.policy)?;
        let value = self
            .guest
            .run(arguments, Some(self.policy.fuel), &mut bridge)
            .await
            .map_err(eval_error)?;
        if encode(&value, MAX_CONTROL_BYTES).is_none() {
            return Err(E::Limit);
        }
        bridge.finish(value, slot).await
    }
}

fn guest_arguments(entry: &str, input: &Value) -> SkillResult<Vec<u8>> {
    #[derive(Serialize)]
    struct Arguments<'a> {
        entry: &'a str,
        input: &'a Value,
    }
    if encode(input, MAX_CONTROL_BYTES).is_none() {
        return Err(E::Limit);
    }
    encode(&Arguments { entry, input }, MAX_CONTROL_BYTES * 2).ok_or(E::Limit)
}

fn eval_error(error: EvalError) -> E {
    match error {
        EvalError::Skill(error) => error,
        EvalError::Object(error) => object_error(error),
        EvalError::Fuel | EvalError::OutputLimit | EvalError::BridgeLimit => E::Limit,
        EvalError::Busy => E::Busy,
        EvalError::Configuration => E::Unsupported,
        _ => E::Script,
    }
}

pub(crate) fn object_error(error: ObjectError) -> E {
    match error {
        ObjectError::Timeout => E::Timeout,
        ObjectError::Cancelled => E::Cancelled,
        ObjectError::Invalid(_) | ObjectError::Conflict => E::Invalid,
        ObjectError::Limit => E::Limit,
        ObjectError::NotFound => E::NotFound,
        ObjectError::Unsupported => E::Unsupported,
        ObjectError::Uncertain => E::Uncertain,
        ObjectError::Unavailable => E::Unavailable,
    }
}
