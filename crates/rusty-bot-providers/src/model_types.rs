/// Maximum bytes persisted for a single image regardless of caller limits.
pub const MAX_TOOL_IMAGE_BYTES: usize = 5 * 1024 * 1024;

/// Explicit image input capability supplied by the caller, never inferred from a model name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImageLimits {
    pub max_bytes: usize,
    pub max_width: u32,
    pub max_height: u32,
}
