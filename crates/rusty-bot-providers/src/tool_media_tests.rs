use super::*;
use crate::{
    request::build,
    tests::{config, request},
};
use base64::{engine::general_purpose::STANDARD, Engine};
use image::GenericImageView;
use rusty_bot_messages::{
    ContentBlock as B, ConversationMessage as M, MediaSource, ToolInvocation,
};
use serde_json::json;
use std::io::Cursor;

#[test]
fn mixed_sibling_results_preserve_pairing_and_resize_only_the_projection() {
    let mut png = Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(10, 20)
        .write_to(&mut png, image::ImageFormat::Png)
        .unwrap();
    let b64 = STANDARD.encode(png.into_inner());
    let call = |id: &str| B::ToolCall {
        call: ToolInvocation {
            id: id.into(),
            name: "read".into(),
            arguments: json!({}),
        },
    };
    let result = |id: &str, error| M::Tool {
        call_id: id.into(),
        name: "read".into(),
        content: vec![
            B::text("screenshot"),
            B::Image {
                source: MediaSource::Inline {
                    mime_type: "image/png".into(),
                    base64: b64.clone(),
                },
            },
        ],
        is_error: error,
    };
    let req = request(vec![
        M::user("inspect"),
        M::Assistant {
            content: vec![call("a"), call("b")],
        },
        result("a", false),
        result("b", true),
    ]);
    let before = req.history.clone();
    let mut cfg = config();
    cfg.tool_images = ToolImagePolicy::Vision(ImageLimits {
        max_width: 5,
        max_height: 5,
        max_bytes: 4096,
    });
    for api in [Api::Chat, Api::Responses, Api::Anthropic, Api::Deepseek] {
        let body = build(api, &cfg, &req).unwrap();
        let data = match api {
            Api::Chat | Api::Deepseek => {
                let m = &body["messages"];
                assert_eq!(m[2]["tool_call_id"], "a");
                assert_eq!(m[3]["tool_call_id"], "b");
                assert_eq!(m[4]["role"], "user");
                assert_eq!(m[4]["content"].as_array().unwrap().len(), 4);
                m[4]["content"][1]["image_url"]["url"]
                    .as_str()
                    .unwrap()
                    .split_once(',')
                    .unwrap()
                    .1
            }
            Api::Responses => {
                let output = &body["input"][3];
                assert_eq!(output["call_id"], "a");
                output["output"][1]["image_url"]
                    .as_str()
                    .unwrap()
                    .split_once(',')
                    .unwrap()
                    .1
            }
            Api::Anthropic => {
                let c = &body["messages"][2]["content"];
                assert_eq!(c[0]["tool_use_id"], "a");
                assert_eq!(c[1]["tool_use_id"], "b");
                assert_eq!(c[3]["type"], "image");
                c[0]["content"][1]["source"]["data"].as_str().unwrap()
            }
        };
        assert_eq!(
            image::load_from_memory(&STANDARD.decode(data).unwrap())
                .unwrap()
                .dimensions(),
            (3, 5)
        );
    }
    let mut model = crate::DiscoveredModel {
        id: cfg.model.clone(),
        display_name: None,
        max_input_tokens: None,
        max_output_tokens: None,
        raw: json!({}),
    };
    cfg.tool_images = ToolImagePolicy::for_model(&model, None);
    assert_eq!(cfg.tool_images, ToolImagePolicy::Auto);
    assert!(build(Api::Deepseek, &cfg, &req)
        .unwrap()
        .to_string()
        .contains("text-only"));
    model.raw = json!({"capabilities":{"image_input":{"supported":false}}});
    cfg.tool_images = ToolImagePolicy::for_model(&model, None);
    for api in [Api::Chat, Api::Responses, Api::Anthropic, Api::Deepseek] {
        let body = build(api, &cfg, &req).unwrap().to_string();
        assert!(body.contains("text-only") && !body.contains(&b64));
    }
    assert_eq!(req.history, before);
}
