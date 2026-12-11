use super::*;
use serde_json::{json, Value};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    task::JoinHandle,
};

pub(crate) struct Step {
    pub method_path: String,
    pub status: u16,
    pub content_type: &'static str,
    pub body: Vec<u8>,
}

impl Step {
    pub fn json(path: &str, body: Value) -> Self {
        Self::new(path, 200, serde_json::to_vec(&body).unwrap())
    }

    pub fn new(path: &str, status: u16, body: Vec<u8>) -> Self {
        Self {
            method_path: path.into(),
            status,
            content_type: "application/json",
            body,
        }
    }

    pub fn binary(path: &str, body: Vec<u8>) -> Self {
        Self {
            content_type: "application/octet-stream",
            ..Self::new(path, 200, body)
        }
    }
}

pub(crate) struct Request {
    pub line: String,
    pub body: Vec<u8>,
}

pub(crate) async fn fixture(
    script: impl FnOnce(&Url) -> Vec<Step>,
) -> (Url, JoinHandle<Vec<Request>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let steps = script(&url);
    let task = tokio::spawn(async move {
        let mut requests = Vec::new();
        for step in steps {
            let (mut socket, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
                .await
                .expect("missing fixture request")
                .unwrap();
            let mut data = Vec::new();
            let (head, end) = loop {
                let mut buf = [0; 16384];
                let n = socket.read(&mut buf).await.unwrap();
                assert_ne!(n, 0);
                data.extend_from_slice(&buf[..n]);
                if let Some(end) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = std::str::from_utf8(&data[..end]).unwrap();
                    let len = head
                        .lines()
                        .filter_map(|line| line.split_once(':'))
                        .find_map(|(name, value)| {
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    if data.len() >= end + 4 + len {
                        break (head, end);
                    }
                }
            };
            let line = head.lines().next().unwrap();
            let (method, rest) = line.split_once(' ').unwrap();
            let path = rest.split_once(' ').unwrap().0;
            let target = format!("{method} {path}");
            assert!(
                target == step.method_path
                    || (step.method_path.contains('?') && target.starts_with(&step.method_path)),
                "expected {}, got {target}",
                step.method_path
            );
            let lower = head.to_ascii_lowercase();
            let token = if path.starts_with("/sandboxes/") {
                "platform-secret"
            } else if path.starts_with("/tool/box/files") {
                "fs-secret"
            } else {
                "exec-secret"
            };
            assert!(lower
                .lines()
                .any(|line| line == format!("authorization: bearer {token}")));
            if method == "GET" && path.starts_with("/tool/box/files?") {
                assert!(lower
                    .lines()
                    .any(|line| line == "x-daytona-source: rusty-bot-daytona"));
            } else {
                assert!(lower
                    .lines()
                    .any(|line| line == "x-daytona-sdk-version: 0.1.1"));
            }
            requests.push(Request {
                line: target,
                body: data[end + 4..].to_vec(),
            });
            if step.status > 0 {
                let header = format!("HTTP/1.1 {} Test\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", step.status, step.content_type, step.body.len());
                socket.write_all(header.as_bytes()).await.unwrap();
                // A deliberately oversized or cancelled response may be dropped by the caller.
                let _ = socket.write_all(&step.body).await;
            }
        }
        requests
    });
    (url, task)
}

pub(crate) fn detail(url: &Url, id: &str) -> Step {
    detail_with_status(url, id, "running")
}

pub(crate) fn detail_with_status(url: &Url, id: &str, status: &str) -> Step {
    Step::json(
        "GET /sandboxes/box",
        json!({"id":id,"name":"fixture","status":status,"class":"linux","region_id":"","cpu":1,"cores_max":2,"memory_mib":1024,"disk_mib":4096,"port_map":[],"toolbox_proxy_url":url.join("tool").unwrap().to_string()}),
    )
}

pub(crate) fn grant(url: &Url, kind: &str) -> [Step; 2] {
    [
        detail(url, "box"),
        Step::json(
            "POST /sandboxes/box/access-token",
            json!({"access_token":format!("{kind}-secret"),"token_type":"Bearer","expires_at":"2099-01-01T00:00:00Z","operations":[format!("toolbox:{kind}")],"ports":[]}),
        ),
    ]
}

pub(crate) fn client(base: Url, timeout: Duration, ledger_root: PathBuf) -> DaytonaClient {
    DaytonaClient::new(DaytonaConfig {
        api_key: "platform-secret".into(),
        control_plane: base.clone(),
        trusted_toolbox_origins: vec![base],
        root: "/w".into(),
        ledger_root,
        timeout,
    })
    .unwrap()
}

pub(crate) fn sandbox(base: Url, timeout: Duration) -> DaytonaSandbox {
    DaytonaSandbox {
        client: client(base, timeout, "/ledger".into()),
        id: "box".into(),
    }
}
