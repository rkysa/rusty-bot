//! Real provider HTTP + Temporal Activities, no networked model or workspace.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use rusty_bot_engine_temporal::{
    AgentRuntime, Engine, EngineOptions, TurnResult, WorkspaceBinding,
};
use rusty_bot_providers::{OpenAIProtocol, OpenAIProvider, ProviderConfig, ProviderCredential};
use rusty_bot_session::MemorySessionStorage;
use rusty_bot_workspace::{Workspace, WorkspaceError, WorkspaceResolver};
use std::{net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

struct Bound(Arc<dyn Workspace>);
#[async_trait::async_trait]
impl WorkspaceResolver for Bound {
    async fn resolve(
        &self,
        r: &WorkspaceRef,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Arc<dyn Workspace>> {
        if cancel.is_cancelled() {
            return Err(WorkspaceError::Cancelled);
        }
        if self.0.reference() != r {
            return Err(WorkspaceError::NotFound);
        }
        Ok(self.0.clone())
    }
}

// First ask for the BMP. Generate the second reply from the actual pixels in the
// HTTP request, not from tool text, source files, or a hard-coded model answer.
async fn vision_server(listener: TcpListener) {
    for round in 0..2 {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut http = BufReader::new(&mut socket);
        let mut line = String::new();
        let mut length = None;
        loop {
            line.clear();
            assert!(http.read_line(&mut line).await.unwrap() > 0);
            if line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    length = Some(value.trim().parse::<usize>().unwrap());
                }
            }
        }
        let n = length.unwrap();
        assert!(n < 128 * 1024);
        let mut body = vec![0; n];
        http.read_exact(&mut body).await.unwrap();
        let request: Value = serde_json::from_slice(&body).unwrap();
        let msgs = request["messages"].as_array().unwrap();
        let (delta, finish) = if round == 0 {
            assert_eq!(msgs.len(), 1);
            assert_eq!(request["tools"][0]["function"]["name"], "read");
            (
                json!({"role":"assistant","tool_calls":[{"index":0,"id":"pixel-call","type":"function","function":{"name":"read","arguments":"{\"path\":\"pixel.bmp\"}"}}]}),
                "tool_calls",
            )
        } else {
            assert_eq!(msgs.len(), 4);
            assert_eq!(msgs[2]["tool_call_id"], "pixel-call");
            assert_eq!(msgs[3]["role"], "user");
            let parts = msgs[3]["content"].as_array().unwrap();
            let uri = parts
                .iter()
                .find_map(|p| p["image_url"]["url"].as_str())
                .unwrap();
            let bytes = STANDARD
                .decode(uri.strip_prefix("data:image/png;base64,").unwrap())
                .unwrap();
            let image = image::load_from_memory_with_format(&bytes, image::ImageFormat::Png)
                .unwrap()
                .to_rgb8();
            assert_eq!(image.dimensions(), (1, 1));
            let [r, g, b] = image.get_pixel(0, 0).0;
            (
                json!({"role":"assistant","content":format!("#{r:02x}{g:02x}{b:02x}")}),
                "stop",
            )
        };
        let frame = json!({"id":format!("response-{round}"),"model":"vision-fixture","choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
        let body = format!("data: {frame}\n\ndata: [DONE]\n\n");
        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
        socket.shutdown().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires loopback TEMPORAL_ADDRESS; both workspaces, model and storage are local fixtures"]
async fn both_workspaces_complete_a_vision_turn_over_temporal_and_http() {
    let address = std::env::var("TEMPORAL_ADDRESS").expect("loopback Temporal address");
    assert!(address
        .strip_prefix("http://")
        .unwrap_or(&address)
        .parse::<SocketAddr>()
        .unwrap()
        .ip()
        .is_loopback());
    let (_, _, objects, shell) = equivalent_workspaces().await;
    let cases: [(Arc<dyn Tool>, ToolContext); 2] = [
        (Arc::new(ObjectTool::Read), objects),
        (Arc::new(sandbox::ReadTool), shell),
    ];
    for (tool, ctx) in cases {
        tokio::time::timeout(Duration::from_secs(40), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http = listener.local_addr().unwrap();
            let serving = tokio::spawn(vision_server(listener));
            let ws = ctx.workspace.unwrap();
            let queue = format!("vision-{}-{}", ws.reference().resolver, http.port());
            let binding =
                WorkspaceBinding::new(ws.reference().clone(), Arc::new(Bound(ws))).unwrap();
            let provider = OpenAIProvider::with_protocol_and_api_key(
                ProviderConfig::new(format!("http://{http}/chat/completions"), "vision-fixture"),
                OpenAIProtocol::ChatCompletions,
                ProviderCredential::new("fixture-only"),
            )
            .unwrap();
            let engine = Engine::connect(
                EngineOptions {
                    address: address.clone(),
                    namespace: "default".into(),
                    task_queue: queue.clone(),
                    idle_timeout: Duration::from_secs(30),
                },
                Arc::new(provider),
                Arc::new(MemorySessionStorage::default()),
            )
            .await
            .unwrap()
            .with_workspace(binding)
            .unwrap()
            .with_tools(vec![tool])
            .unwrap()
            .with_agent_runtime(AgentRuntime::default())
            .unwrap();
            let s = engine
                .start_session(queue, "vision-fixture".into())
                .await
                .unwrap();
            engine
                .run_until(async {
                    assert_eq!(
                        s.send_message("Read pixel.bmp and report its RGB color".into())
                            .await
                            .unwrap(),
                        TurnResult::Completed("#ff7f00".into())
                    );
                    s.close().await.unwrap();
                })
                .await
                .unwrap();
            serving.await.unwrap();
            let history = s.history().await.unwrap();
            assert_eq!(history.entries.len(), 4);
            assert!(history.entries[2]
                .message
                .content()
                .iter()
                .any(|p| matches!(p, ContentBlock::Image { .. })));
        })
        .await
        .expect("loopback vision turn timed out");
    }
}
