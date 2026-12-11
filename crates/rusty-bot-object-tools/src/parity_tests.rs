use super::*;
use rusty_bot_objects::{MemoryObjects, ObjectStorage};
use rusty_bot_sandbox_tools as sandbox;
use rusty_bot_workspace::{
    FileByteStream, FileError, FileErrorCode, ObjectWorkspace, Sandbox, SearchPage, SearchRequest,
    ShellOutput, ShellWorkspace, WorkspaceRef, WorkspaceResult,
};
use std::{collections::BTreeMap, path::Path, sync::Mutex};
use tokio_util::sync::CancellationToken;

mod vision_turn;

fn pairs() -> [(ObjectTool, &'static dyn Tool); 6] {
    [
        (ObjectTool::Read, &sandbox::ReadTool),
        (ObjectTool::Write, &sandbox::WriteTool),
        (ObjectTool::Edit, &sandbox::EditTool),
        (ObjectTool::Ls, &sandbox::LsTool),
        (ObjectTool::Find, &sandbox::FindTool),
        (ObjectTool::Grep, &sandbox::GrepTool),
    ]
}

#[test]
fn all_six_public_specs_match_byte_for_byte() {
    for (objects, sandbox) in pairs() {
        assert_eq!(
            serde_json::to_vec(&objects.spec()).unwrap(),
            serde_json::to_vec(&sandbox.spec()).unwrap(),
            "{}",
            sandbox.spec().name
        );
    }
}

// Independent expectations for the sandbox side. Its file bytes and search
// rows are fixtures, not outputs computed using the object implementation.
#[derive(Default)]
struct FixtureSandbox(Mutex<BTreeMap<String, Vec<u8>>>);

#[async_trait::async_trait]
impl Sandbox for FixtureSandbox {
    async fn read(&self, _: &str, _: usize, _: CancellationToken) -> WorkspaceResult<Vec<u8>> {
        panic!("expected stream")
    }
    async fn write(&self, _: &str, _: Vec<u8>, _: CancellationToken) -> WorkspaceResult<()> {
        panic!("expected rich write")
    }
    async fn list(&self, _: &str, _: usize, _: CancellationToken) -> WorkspaceResult<Vec<String>> {
        panic!("expected structured search")
    }
    async fn execute(
        &self,
        _: &str,
        _: usize,
        _: CancellationToken,
    ) -> WorkspaceResult<ShellOutput> {
        panic!("file tools must not execute commands")
    }
    async fn open_read(
        &self,
        path: &Path,
        _: CancellationToken,
    ) -> Result<FileByteStream, FileError> {
        let chunks = self
            .0
            .lock()
            .unwrap()
            .get(path.to_str().unwrap())
            .ok_or_else(|| FileError::new(FileErrorCode::NotFound, Some(path.into()), "not found"))?
            .chunks(17)
            .map(|data| Ok(bytes::Bytes::copy_from_slice(data)))
            .collect::<Vec<_>>();
        Ok(Box::pin(futures::stream::iter(chunks)))
    }
    async fn write_file(
        &self,
        path: &Path,
        bytes: Vec<u8>,
        _: &str,
        _: CancellationToken,
    ) -> Result<(), FileError> {
        self.0
            .lock()
            .unwrap()
            .insert(path.to_str().unwrap().into(), bytes);
        Ok(())
    }
    async fn create_dir(&self, _: &Path, _: bool, _: CancellationToken) -> Result<(), FileError> {
        Ok(())
    }
    async fn search(
        &self,
        request: SearchRequest,
        _: CancellationToken,
    ) -> Result<SearchPage, FileError> {
        let (lines, matched) = match request {
            SearchRequest::List(q) => {
                assert_eq!(q.root, Path::new("notes"));
                assert!(!q.include_hidden);
                (vec!["cedar.txt", "deep/"], 2)
            }
            SearchRequest::Find(q) => {
                assert_eq!(q.root, Path::new("notes"));
                assert_eq!(q.pattern, "*.txt");
                (vec!["cedar.txt", "deep/elm.txt"], 2)
            }
            SearchRequest::Grep(q) => {
                assert_eq!(q.root, Path::new("notes"));
                assert_eq!(q.pattern, "cedAR");
                assert_eq!(q.glob.as_deref(), Some("*.txt"));
                assert_eq!(q.context, 1);
                assert!(q.literal && q.ignore_case);
                (
                    vec![
                        "cedar.txt-1- before",
                        "cedar.txt:2: cedar",
                        "cedar.txt-3- after",
                    ],
                    1,
                )
            }
        };
        Ok(SearchPage {
            next_cursor: None,
            lines: lines.into_iter().map(str::to_owned).collect(),
            matched,
            has_more: false,
            truncated_bytes: false,
            truncated_lines: false,
            output_totals: None,
        })
    }
}

fn tiny_bmp() -> Vec<u8> {
    // One 24-bit BGR pixel, padded to a four-byte row.
    let mut data = vec![0; 58];
    data[..2].copy_from_slice(b"BM");
    data[2..6].copy_from_slice(&58u32.to_le_bytes());
    data[10..14].copy_from_slice(&54u32.to_le_bytes());
    data[14..18].copy_from_slice(&40u32.to_le_bytes());
    data[18..22].copy_from_slice(&1u32.to_le_bytes());
    data[22..26].copy_from_slice(&1u32.to_le_bytes());
    data[26..28].copy_from_slice(&1u16.to_le_bytes());
    data[28..30].copy_from_slice(&24u16.to_le_bytes());
    data[54..58].copy_from_slice(&[0, 127, 255, 0]);
    data
}

async fn equivalent_workspaces() -> (
    Arc<MemoryObjects>,
    Arc<FixtureSandbox>,
    ToolContext,
    ToolContext,
) {
    let files: BTreeMap<String, Vec<u8>> = BTreeMap::from([
        (
            "notes/cedar.txt".into(),
            b"before\r\ncedar\r\nafter\r\n".to_vec(),
        ),
        ("notes/deep/elm.txt".into(), b"elm\n".to_vec()),
        ("notes/.hidden".into(), b"hidden".to_vec()),
        ("pixel.bmp".into(), tiny_bmp()),
        (
            "wide.txt".into(),
            format!("line one\n{}\nthree\n", "🌲".repeat(17_000)).into_bytes(),
        ),
    ]);
    let memory = Arc::new(MemoryObjects::new(32, 2 * 1024 * 1024).unwrap());
    let cancel = CancellationToken::new();
    for (key, bytes) in &files {
        memory
            .put(key, bytes.clone(), cancel.clone())
            .await
            .unwrap();
    }
    let sandbox = Arc::new(FixtureSandbox(Mutex::new(files)));
    let object_ctx = ToolContext {
        session_id: "s".into(),
        turn_id: 1,
        call_id: "c".into(),
        idempotency_key: "k".into(),
        workspace: Some(Arc::new(
            ObjectWorkspace::new(
                WorkspaceRef::new("memory", "parity").unwrap(),
                memory.clone(),
            )
            .unwrap(),
        )),
        cancellation: cancel,
        progress: None,
    };
    let sandbox_ctx = ToolContext {
        workspace: Some(Arc::new(
            ShellWorkspace::new(
                WorkspaceRef::new("sandbox", "parity").unwrap(),
                sandbox.clone(),
            )
            .unwrap(),
        )),
        ..object_ctx.clone()
    };
    (memory, sandbox, object_ctx, sandbox_ctx)
}

#[tokio::test]
async fn both_read_backends_deliver_the_original_pixel_to_a_vision_request() {
    use rusty_bot_engine_temporal::{
        ChatHistory, ConversationMessage as M, HistoryEntry, ToolInvocation,
    };
    use rusty_bot_providers::{
        GenerationRequest, OpenAIProvider, Provider, ProviderConfig, ProviderCredential,
    };
    let (memory, fixture, objects, sandbox) = equivalent_workspaces().await;
    let provider = OpenAIProvider::with_api_key(
        ProviderConfig::new("http://127.0.0.1:1/v1/responses", "vision-fixture"),
        ProviderCredential::new("unused"),
    )
    .unwrap();
    let (object_tool, sandbox_tool) = pairs()[0];
    let args = json!({"path":"pixel.bmp"});
    for (tool, ctx) in [
        (&object_tool as &dyn Tool, &objects),
        (sandbox_tool, &sandbox),
    ] {
        let result = tool.execute(args.clone(), ctx).await.unwrap();
        let history = ChatHistory {
            entries: vec![
                HistoryEntry::completed("u", M::user("What color is the pixel?")),
                HistoryEntry::completed(
                    "a",
                    M::Assistant {
                        content: vec![ContentBlock::ToolCall {
                            call: ToolInvocation {
                                id: "c".into(),
                                name: "read".into(),
                                arguments: args.clone(),
                            },
                        }],
                    },
                ),
                HistoryEntry::completed(
                    "t",
                    M::Tool {
                        call_id: "c".into(),
                        name: "read".into(),
                        content: result.content,
                        is_error: false,
                    },
                ),
            ],
            ..Default::default()
        };
        let body = provider
            .build_request(&GenerationRequest {
                message_id: "answer".into(),
                history,
                tools: vec![tool.spec()],
            })
            .unwrap();
        let uri = body["input"][2]["output"][1]["image_url"].as_str().unwrap();
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        let bytes = STANDARD
            .decode(uri.strip_prefix("data:image/png;base64,").unwrap())
            .unwrap();
        let pixels = image::load_from_memory_with_format(&bytes, image::ImageFormat::Png)
            .unwrap()
            .to_rgb8();
        assert_eq!(pixels.dimensions(), (1, 1));
        assert_eq!(pixels.get_pixel(0, 0).0, [255, 127, 0]);
    }
    assert_eq!(
        memory
            .get("pixel.bmp", 128, CancellationToken::new())
            .await
            .unwrap(),
        tiny_bmp()
    );
    assert_eq!(fixture.0.lock().unwrap()["pixel.bmp"], tiny_bmp());
}

#[tokio::test]
async fn equivalent_files_have_identical_responses_including_details_and_errors() {
    let (memory, fixture, objects, sandbox) = equivalent_workspaces().await;
    for (tool, input) in [
        (0, json!({"path":"notes/cedar.txt", "offset":2, "limit":1})),
        (0, json!({"path":"wide.txt", "offset":2})),
        (0, json!({"path":"pixel.bmp"})),
        (0, json!({"path":"missing.txt"})),
        (0, json!({"path":"notes/cedar.txt", "offset":0})),
        (3, json!({"path":"notes", "all":false, "cursor":"  "})),
        (4, json!({"path":"notes", "pattern":"*.txt"})),
        (
            5,
            json!({"path":"notes", "pattern":"cedAR", "ignoreCase":true,"literal":true,"glob":"*.txt","context":1}),
        ),
        (
            2,
            json!({"path":"notes/cedar.txt", "edits":[{"oldText":"before","newText":"first"},{"oldText":"after","newText":"last"}]}),
        ),
        (
            2,
            json!({"path":"notes/cedar.txt", "oldText":"not present", "newText":"end"}),
        ),
        (
            1,
            json!({"path":"added/folder/file.txt", "content":"first write\n"}),
        ),
        (
            1,
            json!({"path":"added/folder/file.txt", "content":"overwrite\n"}),
        ),
        (1, json!({"path":"added/folder/file.txt", "content":false})),
    ] {
        let (object_tool, sandbox_tool) = pairs()[tool];
        let sandbox_result = sandbox_tool.execute(input.clone(), &sandbox).await.unwrap();
        let object_result = object_tool.execute(input.clone(), &objects).await.unwrap();
        if input["path"] == "pixel.bmp" {
            assert!(!object_result.is_error);
            assert!(object_result
                .content
                .iter()
                .any(|part| matches!(part, ContentBlock::Image { .. })));
        }
        assert!(
            serde_json::to_vec(&object_result).unwrap()
                == serde_json::to_vec(&sandbox_result).unwrap(),
            "{} {input}",
            sandbox_tool.spec().name,
        );
    }
    for (path, expected) in [
        ("notes/cedar.txt", &b"first\r\ncedar\r\nlast\r\n"[..]),
        ("added/folder/file.txt", &b"overwrite\n"[..]),
    ] {
        assert_eq!(fixture.0.lock().unwrap()[path], expected);
        assert_eq!(
            memory
                .get(path, 128, CancellationToken::new())
                .await
                .unwrap(),
            expected
        );
    }
}
