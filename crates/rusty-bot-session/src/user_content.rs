//! Bounded user input for one multimodal turn; provider encoding is separate.
use crate::{ContentBlock, MediaSource};
use serde::{Deserialize, Serialize};

/// Direct Temporal Update payload ceiling, leaving 4 KiB for the envelope
/// (including the worst-case escaped request ID) below the default 2 MiB blob limit.
pub const MAX_USER_CONTENT_BYTES: usize = 2 * 1024 * 1024 - 4 * 1024;
/// Historical block-count limit, no longer enforced.
pub const MAX_USER_CONTENT_BLOCKS: usize = 16;
/// Historical image-count limit, no longer enforced.
pub const MAX_USER_IMAGES: usize = 4;
pub const MAX_USER_CONTENT_REQUEST_ID_BYTES: usize = 256;
const MAX_IMAGE_URL_BYTES: usize = 4096;

#[doc(hidden)]
pub fn valid_content_request_id(id: &str) -> bool {
    id.len() <= MAX_USER_CONTENT_REQUEST_ID_BYTES && !id.trim().is_empty()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum UserContentError {
    #[error("user content needs nonblank text or an image")]
    Empty,
    #[error("too many user content blocks or images")]
    TooManyBlocks,
    #[error("user content exceeds the serialized size limit")]
    TooLarge,
    #[error("only plain text and inline or HTTPS images are supported in user turns")]
    Unsupported,
    #[error("invalid image source")]
    InvalidImage,
}

/// Ordered text and images for one user turn. This is a provider-neutral input,
/// not permission to fetch a URL, resolve a reference or decode an attachment.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Vec<ContentBlock>")]
pub struct UserContent(Vec<ContentBlock>);

impl std::fmt::Debug for UserContent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UserContent")
            .field("blocks", &self.0.len())
            .finish_non_exhaustive()
    }
}

impl UserContent {
    pub fn new(blocks: Vec<ContentBlock>) -> Result<Self, UserContentError> {
        let content = Self::for_storage(blocks)?;
        if !content.fits_direct() {
            return Err(UserContentError::TooLarge);
        }
        Ok(content)
    }
    /// Validate an input for a storage-backed turn without applying the Temporal wire limit.
    pub fn for_storage(blocks: Vec<ContentBlock>) -> Result<Self, UserContentError> {
        blocks.try_into()
    }
    pub fn fits_direct(&self) -> bool {
        serde_json::to_writer(SizeLimit(0), &self.0).is_ok()
    }

    pub fn blocks(&self) -> &[ContentBlock] {
        &self.0
    }

    pub fn into_blocks(self) -> Vec<ContentBlock> {
        self.0
    }

    /// Display only. The transcript and model use the original blocks instead.
    pub fn display_text(&self) -> String {
        let text: String = self
            .0
            .iter()
            .filter_map(|block| match block {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        if text.trim().is_empty() {
            "[Image attachment]".into()
        } else {
            text
        }
    }

    pub(crate) fn is_exact_text(&self, text: &str) -> bool {
        matches!(self.blocks(), [ContentBlock::Text { text: content }] if content == text)
    }
}

impl TryFrom<Vec<ContentBlock>> for UserContent {
    type Error = UserContentError;

    fn try_from(blocks: Vec<ContentBlock>) -> Result<Self, Self::Error> {
        let mut has_text = false;
        let mut has_image = false;
        for block in &blocks {
            match block {
                ContentBlock::Text { text } => {
                    has_text |= !text.trim().is_empty();
                }
                ContentBlock::Image { source } => {
                    has_image = true;
                    let (mime_type, value) = match source {
                        MediaSource::Inline { mime_type, base64 } => (mime_type, base64),
                        MediaSource::Url { mime_type, url } => (mime_type, url),
                        MediaSource::Reference { .. } => return Err(UserContentError::Unsupported),
                    };
                    if !matches!(
                        mime_type.as_str(),
                        "image/png" | "image/jpeg" | "image/webp" | "image/gif"
                    ) {
                        return Err(UserContentError::Unsupported);
                    }
                    // Protocol adapters validate inline encoding, MIME, decoded
                    // bytes, dimensions and animation before sending to a model.
                    if value.trim().is_empty()
                        || matches!(source, MediaSource::Url { url, .. } if !valid_url(url))
                    {
                        return Err(UserContentError::InvalidImage);
                    }
                }
                _ => return Err(UserContentError::Unsupported),
            }
        }
        if !has_text && !has_image {
            return Err(UserContentError::Empty);
        }
        Ok(Self(blocks))
    }
}

fn valid_url(url: &str) -> bool {
    let Some(tail) = url.strip_prefix("https://") else {
        return false;
    };
    let authority = tail.split(['/', '?', '#']).next().unwrap_or_default();
    url.len() <= MAX_IMAGE_URL_BYTES
        && !authority.is_empty()
        && !authority.contains('@')
        && !url
            .chars()
            .any(|ch| ch.is_control() || ch.is_whitespace() || ch == '\\')
        && url::Url::parse(url).is_ok_and(|parsed| {
            parsed.host().is_some()
                && parsed.username().is_empty()
                && parsed.password().is_none()
                && parsed.fragment().is_none()
        })
}

fn charge(total: &mut usize, bytes: usize) -> Result<(), UserContentError> {
    *total = total.saturating_add(bytes);
    if *total > MAX_USER_CONTENT_BYTES {
        return Err(UserContentError::TooLarge);
    }
    Ok(())
}

struct SizeLimit(usize);
impl std::io::Write for SizeLimit {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        charge(&mut self.0, data.len()).map_err(std::io::Error::other)?;
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
