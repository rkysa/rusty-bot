//! Disposable QuickJS-in-Wasm evaluation over bounded object capabilities.
//! A guest module is trusted deployment input, not model-supplied code.
mod bridge;
mod functions;
mod skill_runner;
mod wasm;

pub use skill_runner::{SkillRunPolicy, WasmSkillRunner};

pub use functions::{
    EvalFunction, EvalFunctionContext, EvalFunctionError, EvalFunctionFileError,
    EvalFunctionRegistrationError, EvalFunctionSpec,
};

use bridge::Bridge;
use functions::FunctionRegistry;
use rusty_bot_objects::{IoBudget, ObjectError, ObjectMetadata, Objects};
use rusty_bot_skills::{SkillCatalog, SkillRunner};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{io, sync::Arc, time::Duration};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

/// Maximum source size in the new guest ABI; JSON encoding shares this budget.
pub const MAX_SOURCE_BYTES: usize = MAX_INPUT_BYTES;
const MAX_INPUT_BYTES: usize = 16 * 1024 * 1024;
const MAX_RESULT_BYTES: usize = 16 * 1024 * 1024;
const LEGACY_SOURCE_BYTES: usize = 16 * 1024;
const LEGACY_INPUT_BYTES: usize = 32 * 1024;
const LEGACY_RESULT_BYTES: usize = 16 * 1024;
const MAX_EXCHANGE_BYTES: usize = 64 * 1024;
const MAX_MODULE_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum EvalError {
    #[error("invalid eval guest or policy")]
    Configuration,
    #[error("eval is at its concurrency limit")]
    Busy,
    #[error("invalid or oversized eval input")]
    Input,
    #[error("eval exceeded its CPU budget")]
    Fuel,
    #[error("eval exceeded its bridge limit")]
    BridgeLimit,
    #[error("eval result exceeded its byte limit")]
    OutputLimit,
    #[error("eval script failed; expected a valid script returning JSON")]
    Script,
    #[error("a registered eval function panicked")]
    FunctionPanicked,
    #[error("eval guest trapped or returned an invalid result")]
    Guest,
    #[error(transparent)]
    Object(#[from] ObjectError),
    #[error(transparent)]
    Skill(#[from] rusty_bot_skills::SkillError),
}

#[derive(Clone, Copy, Debug)]
pub struct EvalPolicy {
    /// Expose one explicit conditional publication, only after the script succeeds.
    pub allow_publish: bool,
    /// Optional elapsed-time limit; zero means only cancellation stops execution.
    pub wall_time: Duration,
    /// Optional total instruction fuel; zero still yields in cancellable slices.
    pub fuel: u64,
    /// Number of isolated evaluations that may hold memory and handles at once.
    pub concurrent_calls: usize,
}
impl Default for EvalPolicy {
    fn default() -> Self {
        Self {
            allow_publish: false,
            wall_time: Duration::ZERO,
            fuel: 0,
            concurrent_calls: 2,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct EvalOutput {
    pub value: Value,
    pub published: Option<ObjectMetadata>,
}

pub struct JsEvaluator {
    guest: wasm::Guest,
    policy: EvalPolicy,
    slots: Semaphore,
    baseline: [u8; 32],
    functions: Arc<FunctionRegistry>,
    skills: Option<Arc<SkillExecution>>,
    version: String,
}
struct SkillExecution {
    catalog: Arc<SkillCatalog>,
    runner: Arc<dyn SkillRunner>,
}

impl JsEvaluator {
    /// Compile the trusted guest once. Each `eval` gets fresh Wasm/JS state,
    /// workspace-scoped handles, cancellation, and optional app budgets.
    pub fn new(guest: &[u8], policy: EvalPolicy) -> Result<Self, EvalError> {
        if guest.len() > MAX_MODULE_BYTES
            || !(1..=Semaphore::MAX_PERMITS).contains(&policy.concurrent_calls)
            || tokio::time::Instant::now()
                .checked_add(policy.wall_time)
                .is_none()
        {
            return Err(EvalError::Configuration);
        }
        let mut hash = Sha256::new();
        // Include the host contract as well as the guest binary and policy.
        hash.update(b"rusty-bot/eval-host/v3\0");
        hash.update(guest);
        hash.update(policy.wall_time.as_nanos().to_le_bytes());
        hash.update(policy.fuel.to_le_bytes());
        hash.update([u8::from(policy.allow_publish)]);
        hash.update((policy.concurrent_calls as u64).to_le_bytes());
        let baseline = hash.finalize().into();
        let functions = Arc::new(FunctionRegistry::default());
        Ok(Self {
            guest: wasm::Guest::new(guest)?,
            policy,
            slots: Semaphore::new(policy.concurrent_calls),
            version: functions.version(&baseline),
            baseline,
            functions,
            skills: None,
        })
    }

    /// Replace the opt-in registry for this evaluator. Names are unique and
    /// advertised in deterministic order; an empty list disables the namespace.
    pub fn with_functions(
        mut self,
        functions: Vec<Arc<dyn EvalFunction>>,
    ) -> Result<Self, EvalFunctionRegistrationError> {
        if !functions.is_empty() && !self.guest.supports_functions() {
            return Err(EvalFunctionRegistrationError::UnsupportedGuest);
        }
        self.functions = Arc::new(FunctionRegistry::new(functions)?);
        self.refresh_version();
        Ok(self)
    }

    /// Allow eval to invoke an isolated runner over the same pinned catalog as
    /// the SDK's `skills` tool. Ordinary evals have no `skills` binding.
    pub fn with_skills(
        mut self,
        catalog: Arc<SkillCatalog>,
        runner: Arc<dyn SkillRunner>,
    ) -> Result<Self, EvalError> {
        if !self.guest.supports_skills() {
            return Err(EvalError::Configuration);
        }
        self.skills = Some(Arc::new(SkillExecution { catalog, runner }));
        self.refresh_version();
        Ok(self)
    }

    pub fn allows_skills(&self) -> bool {
        self.skills.is_some()
    }

    fn refresh_version(&mut self) {
        let baseline = self.functions.version(&self.baseline);
        self.version = match &self.skills {
            None => baseline,
            Some(skills) => {
                let mut hash = Sha256::new();
                hash.update(b"rusty-bot/eval-skills/v1\0");
                hash.update(baseline);
                hash.update(skills.catalog.revision());
                hash.update(skills.runner.revision());
                format!("eval-skills-v1-{:x}", hash.finalize())
            }
        };
    }

    pub fn function_specs(&self) -> impl ExactSizeIterator<Item = &EvalFunctionSpec> {
        self.functions.specs()
    }

    pub fn version(&self) -> &str {
        &self.version
    }
    pub fn allows_publication(&self) -> bool {
        self.policy.allow_publish
    }

    pub fn max_source_bytes(&self) -> usize {
        self.guest.source_bytes()
    }

    pub async fn eval(
        &self,
        source: &str,
        input: &Value,
        objects: Objects,
        cancel: CancellationToken,
    ) -> Result<EvalOutput, EvalError> {
        let deadline = if self.policy.wall_time.is_zero() {
            None
        } else {
            Some(
                tokio::time::Instant::now()
                    .checked_add(self.policy.wall_time)
                    .ok_or(EvalError::Configuration)?,
            )
        };
        let budget = IoBudget::with_deadline(deadline, cancel);
        budget.check()?;
        let _slot = self.slots.try_acquire().map_err(|_| EvalError::Busy)?;
        if source.trim().is_empty() || source.len() > self.max_source_bytes() {
            return Err(EvalError::Input);
        }
        #[derive(Serialize)]
        struct Args<'a> {
            source: &'a str,
            input: &'a Value,
            allow_publish: bool,
            #[serde(skip_serializing_if = "Option::is_none")]
            functions: Option<Vec<&'a str>>,
            #[serde(skip_serializing_if = "Option::is_none")]
            skills: Option<bool>,
        }
        let args = Args {
            source,
            input,
            allow_publish: self.policy.allow_publish,
            functions: (!self.functions.is_empty()).then(|| {
                self.function_specs()
                    .map(|spec| spec.name.as_str())
                    .collect()
            }),
            skills: self.allows_skills().then_some(true),
        };
        let input = encode(&args, self.guest.input_bytes()).ok_or(EvalError::Input)?;
        let mut bridge = Bridge::new(
            objects,
            budget,
            self.policy.allow_publish,
            self.functions.clone(),
        )?;
        bridge.set_skills(self.skills.clone());
        let fuel = (self.policy.fuel != 0).then_some(self.policy.fuel);
        let value = self.guest.run(input, fuel, &mut bridge).await?;
        let published = bridge.publish().await?;
        Ok(EvalOutput { value, published })
    }
}

pub(crate) fn encode(value: &impl Serialize, cap: usize) -> Option<Vec<u8>> {
    struct Bounded {
        data: Vec<u8>,
        cap: usize,
    }
    impl io::Write for Bounded {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            if data.len() > self.cap - self.data.len() {
                return Err(io::Error::other("JSON exceeds output limit"));
            }
            self.data.extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut buffer = Bounded {
        data: Vec::new(),
        cap,
    };
    serde_json::to_writer(&mut buffer, value).ok()?;
    Some(buffer.data)
}

#[cfg(test)]
mod tests;
