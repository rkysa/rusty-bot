use super::*;
use rmcp::ServiceExt;
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn paged_registration_only_calls_selected_name_and_never_retries_disconnect() {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let server = tokio::spawn(async move {
        let (r, mut w) = tokio::io::split(b);
        let mut lines = BufReader::new(r).lines();
        let mut calls = 0;
        while let Some(line) = lines.next_line().await.unwrap() {
            let req: Value = serde_json::from_str(&line).unwrap();
            let result = match req["method"].as_str().unwrap() {
                "initialize" => {
                    json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"fixture","version":"1"}})
                }
                "notifications/initialized" => continue,
                "tools/list" if req["params"]["cursor"].is_null() => {
                    json!({"tools":[{"name":"unselected","inputSchema":{"type":"object"}}],"nextCursor":"two"})
                }
                "tools/list" => {
                    assert_eq!(req["params"]["cursor"], "two");
                    json!({"tools":[{"name":"demo.read","description":"read","inputSchema":{"type":"object"},"outputSchema":{"type":"object"}}]})
                }
                "tools/call" => {
                    calls += 1;
                    assert_eq!(req["params"]["name"], "demo.read");
                    if calls == 2 {
                        break;
                    }
                    json!({"content":[{"type":"text","text":"ok"}],"structuredContent":{"answer":42}})
                }
                s => panic!("unexpected MCP method {s}"),
            };
            let frame = json!({"jsonrpc":"2.0","id":req["id"],"result":result}).to_string() + "\n";
            w.write_all(frame.as_bytes()).await.unwrap();
        }
        calls
    });
    let client = ().serve(a).await.unwrap();
    let registration = |remote: &str| Registration {
        remote: remote.into(),
        local: "read_demo".into(),
        revision: "server-v1".into(),
    };
    let registered = |r| registered_tools(client.peer().clone(), r, Duration::from_secs(5));
    assert!(matches!(
        registered(vec![registration("demo.read"), registration("other")]).await,
        Err(RegistrationError::Invalid)
    ));
    assert!(matches!(
        registered(vec![registration("absent")]).await,
        Err(RegistrationError::Missing)
    ));
    let tools = registered(vec![registration("demo.read")]).await.unwrap();
    assert_eq!(tools.len(), 1);
    let tool = &tools[0];
    assert_eq!(tool.spec().name, "read_demo");
    assert_eq!(tool.output_schema(), Some(json!({"type":"object"})));
    let ctx = ToolContext {
        session_id: "s".into(),
        turn_id: 1,
        call_id: "c".into(),
        idempotency_key: "key".into(),
        cancellation: CancellationToken::new(),
        workspace: None,
        progress: None,
    };
    let out = tool.execute(json!({}), &ctx).await.unwrap();
    assert!(!out.is_error);
    assert_eq!(out.details, Some(json!({"answer":42})));
    assert_eq!(out.content, [ContentBlock::text("ok")]);
    assert!(matches!(
        tool.execute(json!({}), &ctx).await,
        Err(ToolError::Uncertain)
    ));
    assert_eq!(server.await.unwrap(), 2);
}
