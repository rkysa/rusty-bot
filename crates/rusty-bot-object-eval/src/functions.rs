use crate::Bridge;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};

const MAX_NAME_BYTES: usize = 64;
const MAX_REVISION_BYTES: usize = 64;

/// Registration metadata. Update `revision` whenever implementation behavior
/// changes so workers can detect incompatible registrations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EvalFunctionSpec {
    pub name: String,
    pub description: String,
    pub revision: String,
}

/// A trusted application callback exposed only under the eval `functions`
/// namespace. Inputs are positional JSON arguments; the result is JSON.
/// Callbacks should be cooperative and not perform external mutations. The
/// Wasm isolation and the optional instruction budget constrain the script, not native Rust.
#[async_trait::async_trait]
pub trait EvalFunction: Send + Sync {
    fn spec(&self) -> EvalFunctionSpec;

    async fn call(
        &self,
        args: Vec<Value>,
        context: &mut EvalFunctionContext<'_>,
    ) -> Result<Value, EvalFunctionError>;
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum EvalFunctionRegistrationError {
    #[error("rebuild the eval guest with function registration support")]
    UnsupportedGuest,
    /// Historical registry limit; no longer returned by the evaluator.
    #[error("too many eval functions")]
    TooMany,
    #[error("invalid or reserved eval function name")]
    InvalidName,
    #[error("duplicate eval function name: {0}")]
    DuplicateName(String),
    #[error("invalid description or revision for eval function: {0}")]
    InvalidMetadata(String),
}

/// Only stable, content-free errors travel back to the script.
#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
pub enum EvalFunctionError {
    #[error("invalid eval function arguments")]
    InvalidArguments,
    #[error("eval function failed")]
    Failed,
    #[error(transparent)]
    File(#[from] EvalFunctionFileError),
}

#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
#[error("eval function file operation failed ({code})")]
pub struct EvalFunctionFileError {
    code: &'static str,
}

impl EvalFunctionFileError {
    pub(crate) fn new(code: &'static str) -> Self {
        Self { code }
    }

    pub fn code(&self) -> &'static str {
        self.code
    }
}

impl EvalFunctionError {
    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::InvalidArguments => "EINVAL",
            Self::Failed => "ERR_EVAL_FUNCTION",
            Self::File(error) => error.code(),
        }
    }
}

/// Access to the same logical paths, private scratch, and I/O budget as the
/// calling script. It does not provide a backend handle or publication API.
pub struct EvalFunctionContext<'a> {
    bridge: &'a mut Bridge,
}

impl<'a> EvalFunctionContext<'a> {
    pub(crate) fn new(bridge: &'a mut Bridge) -> Self {
        Self { bridge }
    }

    /// Read bytes from a stored or closed scratch file. The shared backend's
    /// single-object transfer ceiling applies.
    pub async fn read_file(&mut self, path: &str) -> Result<Vec<u8>, EvalFunctionFileError> {
        self.bridge.read_function_file(path).await
    }

    /// Replace a scratch file on success. Parent directories must exist.
    /// An error preserves the previous file; the eval's scratch quota applies.
    pub async fn write_scratch_file(
        &mut self,
        path: &str,
        bytes: &[u8],
    ) -> Result<(), EvalFunctionFileError> {
        self.bridge.write_function_file(path, bytes).await
    }
}

#[derive(Default)]
pub(crate) struct FunctionRegistry(BTreeMap<String, Registered>);

struct Registered {
    spec: EvalFunctionSpec,
    function: Arc<dyn EvalFunction>,
}

impl FunctionRegistry {
    pub(crate) fn new(
        functions: Vec<Arc<dyn EvalFunction>>,
    ) -> Result<Self, EvalFunctionRegistrationError> {
        use EvalFunctionRegistrationError as Error;
        let mut entries = BTreeMap::new();
        for function in functions {
            let spec = function.spec();
            if !valid_name(&spec.name) {
                return Err(Error::InvalidName);
            }
            if spec.description.trim().is_empty()
                || spec.description.chars().any(char::is_control)
                || spec.revision.is_empty()
                || spec.revision.len() > MAX_REVISION_BYTES
                || !spec
                    .revision
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            {
                return Err(Error::InvalidMetadata(spec.name));
            }
            let name = spec.name.clone();
            if entries
                .insert(name.clone(), Registered { spec, function })
                .is_some()
            {
                return Err(Error::DuplicateName(name));
            }
        }
        Ok(Self(entries))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn specs(&self) -> impl ExactSizeIterator<Item = &EvalFunctionSpec> {
        self.0.values().map(|entry| &entry.spec)
    }

    pub(crate) fn get(&self, name: &str) -> Option<Arc<dyn EvalFunction>> {
        self.0.get(name).map(|entry| entry.function.clone())
    }

    pub(crate) fn version(&self, baseline: &[u8; 32]) -> String {
        if self.is_empty() {
            return format!(
                "object-eval-v2-{:x}",
                sha2::digest::Output::<Sha256>::from(*baseline)
            );
        }
        let mut hash = Sha256::new();
        hash.update(b"object-eval-functions-v1\0");
        hash.update(baseline);
        for spec in self.specs() {
            for field in [&spec.name, &spec.description, &spec.revision] {
                // Validated fields are all at most 256 bytes. Frame each field
                // so no two different registrations have the same hash input.
                hash.update((field.len() as u16).to_le_bytes());
                hash.update(field);
            }
        }
        format!("object-eval-v2-{:x}", hash.finalize())
    }
}

fn valid_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= MAX_NAME_BYTES
        && !matches!(name, "then" | "__proto__" | "prototype" | "constructor")
        && bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}
