//! Presentation adapter for the shared image decoder.
use crate::{ContentPart, ToolOutput};
use base64::Engine as _;
use image::ImageFormat;
pub use rusty_bot_providers::image_normalize::{sniff, MAX_INPUT};
use rusty_bot_providers::ImageLimits;
use tokio_util::sync::CancellationToken;

#[cfg(test)]
#[path = "image_read_tests.rs"]
mod tests;

pub fn process(
    bytes: Vec<u8>,
    format: ImageFormat,
    limits: ImageLimits,
    cancel: CancellationToken,
) -> Result<ToolOutput, &'static str> {
    let (mime, data) =
        rusty_bot_providers::image_normalize::process(bytes, format, limits, cancel)?;
    Ok(ToolOutput {
        content: vec![
            ContentPart::Text {
                text: format!("Read image file [{mime}]"),
            },
            ContentPart::Image {
                mime_type: mime.into(),
                data_base64: base64::engine::general_purpose::STANDARD.encode(data),
            },
        ],
        details: None,
        is_error: false,
    })
}
