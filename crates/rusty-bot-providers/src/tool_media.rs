//! Project a run of canonical tool results onto a provider's wire format. In
//! particular, never put a synthetic user attachment between sibling tool IDs.
use crate::{image_normalize, unsupported, Api, ImageLimits, ModelError};
use base64::{engine::general_purpose::STANDARD, Engine};
use rusty_bot_messages::{ContentBlock, MediaSource};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ToolImagePolicy {
    /// Pi-style fallback: 2000×2000, 4.5 MiB **encoded**, text only for DeepSeek.
    #[default]
    Auto,
    TextOnly,
    Vision(ImageLimits),
}

impl ToolImagePolicy {
    const FALLBACK: ImageLimits = ImageLimits {
        max_width: 2000,
        max_height: 2000,
        max_bytes: 3_538_944,
    };

    /// Use already-discovered model capabilities (no network or model-name guesses).
    /// Explicit dimensions/bytes come from the host's profile for this model.
    pub fn for_model(model: &crate::DiscoveredModel, profile: Option<ImageLimits>) -> Self {
        match (model.capabilities().image_input, profile) {
            (Some(false), _) => Self::TextOnly,
            (_, Some(limits)) => Self::Vision(limits),
            (Some(true), None) => Self::Vision(Self::FALLBACK),
            (None, None) => Self::Auto,
        }
    }
    fn limits(&self, api: Api) -> Option<ImageLimits> {
        match (api, self) {
            (Api::Deepseek, Self::Auto) | (_, Self::TextOnly) => None,
            (_, Self::Vision(limits)) => Some(limits.clone()),
            (_, Self::Auto) => Some(Self::FALLBACK),
        }
    }
}

#[derive(Default)]
pub(crate) struct Group {
    results: Vec<Value>,
    attachments: Vec<Value>,
}
impl Group {
    pub fn flush(&mut self, api: Api, out: &mut Vec<Value>) {
        if self.results.is_empty() {
            return;
        }
        if api == Api::Anthropic {
            self.results.append(&mut self.attachments);
            out.push(json!({"role":"user", "content":std::mem::take(&mut self.results)}));
        } else {
            out.append(&mut self.results);
            if !self.attachments.is_empty() {
                out.push(json!({"role":"user", "content":std::mem::take(&mut self.attachments)}));
            }
        }
    }

    pub fn push(
        &mut self,
        api: Api,
        policy: &ToolImagePolicy,
        call_id: &str,
        content: &[ContentBlock],
        error: bool,
    ) -> Result<(), ModelError> {
        let mut plain = Vec::new();
        let mut rich = Vec::new();
        let mut has_image = false;
        let text_type = if api == Api::Responses {
            "input_text"
        } else {
            "text"
        };
        for block in content {
            let text = match block {
                ContentBlock::Text { text } => text.as_str(),
                ContentBlock::Image { source } => match policy.limits(api) {
                    None => "[Image omitted: this model is configured for text-only tool results.]",
                    Some(limits) => match wire_image(api, source, limits) {
                        Some(image) => {
                            has_image = true;
                            if matches!(api, Api::Chat | Api::Deepseek) || (api == Api::Anthropic && error) {
                                self.attachments.push(json!({"type":"text","text":format!("Image returned by tool call {call_id}:")}));
                                self.attachments.push(image);
                            } else { rich.push(image); }
                            continue;
                        }
                        None => "[Image omitted: not a valid inline image within the configured decode and model limits.]",
                    }
                },
                _ => return Err(unsupported()),
            };
            rich.push(json!({"type":text_type,"text":text}));
            plain.push(text);
        }
        let mut text = plain.join("\n");
        if text.is_empty() && has_image {
            text = "(see attached image)".into();
        }
        if error && api != Api::Anthropic {
            text.insert_str(0, "Tool error: ");
            rich.insert(0, json!({"type":text_type,"text":"Tool error:"}));
        }
        self.results.push(match api {
            Api::Responses => json!({"type":"function_call_output", "call_id":call_id, "output":if has_image {Value::Array(rich)} else {Value::String(text)}}),
            Api::Anthropic => json!({"type":"tool_result", "tool_use_id":call_id,"is_error":error,"content":if has_image && !error {Value::Array(rich)} else {Value::String(text)}}),
            _ => json!({"role":"tool", "tool_call_id":call_id, "content":text}),
        });
        Ok(())
    }
}
fn wire_image(api: Api, source: &MediaSource, limits: ImageLimits) -> Option<Value> {
    let MediaSource::Inline { mime_type, base64 } = source else {
        return None;
    };
    if base64.len() > image_normalize::MAX_INPUT.div_ceil(3) * 4 {
        return None;
    }
    let bytes = STANDARD.decode(base64).ok()?;
    let format = image_normalize::sniff(&bytes)?;
    if format.to_mime_type() != mime_type {
        return None;
    }
    let (mime, bytes) =
        image_normalize::process(bytes, format, limits, CancellationToken::new()).ok()?;
    let data = STANDARD.encode(bytes);
    Some(match api {
        Api::Anthropic => {
            json!({"type":"image","source":{"type":"base64","media_type":mime,"data":data}})
        }
        Api::Responses => {
            json!({"type":"input_image", "image_url":format!("data:{mime};base64,{data}"),"detail":"auto"})
        }
        _ => json!({"type":"image_url","image_url":{"url":format!("data:{mime};base64,{data}")}}),
    })
}
