use super::*;
use rusty_bot_objects::chunks_from_bytes;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    time::timeout,
};

async fn fixture() -> (TcpListener, S3Objects) {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = S3Config {
        bucket: "fixture-bucket".into(),
        prefix: "test/scope".into(),
        region: "us-east-1".into(),
        endpoint: Some(
            url::Url::parse(&format!("http://{}", server.local_addr().unwrap())).unwrap(),
        ),
        timeout: Duration::from_secs(2),
    };
    let store = S3Objects::new(
        config,
        Credentials::new("fixture", "fixture-secret", None, None, "test"),
    )
    .unwrap();
    (server, store)
}

async fn reply(server: &TcpListener, status: &str, headers: &str, body: &str) -> (String, Vec<u8>) {
    timeout(Duration::from_secs(3), async {
        let (mut socket, _) = server.accept().await.unwrap();
        let mut input = BufReader::new(&mut socket);
        let mut request = String::new();
        loop {
            let count = input.read_line(&mut request).await.unwrap();
            if request.ends_with("\r\n\r\n") {
                break;
            }
            assert!(count != 0 && request.len() < 16 * 1024);
        }
        let length: usize = request
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse().unwrap())
            })
            .unwrap_or(0);
        assert!(length < 1024);
        let mut data = vec![0; length];
        input.read_exact(&mut data).await.unwrap();
        let response = format!("HTTP/1.1 {status}\r\nConnection: close\r\n{headers}\r\n{body}");
        socket.write_all(response.as_bytes()).await.unwrap();
        socket.shutdown().await.unwrap();
        (request, data)
    })
    .await
    .expect("local request should be dispatched")
}

fn write(condition: ObjectWriteCondition) -> ObjectWrite {
    ObjectWrite {
        key: "notes.txt".into(),
        size: 3,
        content_type: Some("text/plain".into()),
        condition,
    }
}

#[tokio::test]
async fn conditional_put_transmits_the_same_bytes_and_exact_etag() {
    let (server, store) = fixture().await;
    let (result, (request, data)) = tokio::join!(
        store.commit_object(
            write(ObjectWriteCondition::Replace {
                version: "\"original\"".into()
            }),
            chunks_from_bytes(Bytes::from_static(b"new")),
            CancellationToken::new()
        ),
        reply(
            &server,
            "200 OK",
            "Content-Length: 0\r\nETag: \"updated\"\r\n",
            ""
        ),
    );
    let receipt = result.unwrap();
    assert_eq!(receipt.key, "notes.txt");
    assert_eq!(receipt.version.as_deref(), Some("\"updated\""));
    let mut line = request.lines().next().unwrap().split_ascii_whitespace();
    assert_eq!(line.next(), Some("PUT"));
    assert_eq!(
        line.next().unwrap().split('?').next(),
        Some("/fixture-bucket/test/scope/notes.txt")
    );
    assert!(request
        .to_ascii_lowercase()
        .contains("\r\nif-match: \"original\"\r\n"));
    assert_eq!(data, b"new");
}

#[tokio::test]
async fn missing_ack_is_uncertain_and_does_not_send_another_put() {
    let (server, store) = fixture().await;
    let (result, (request, _)) = tokio::join!(
        store.commit_object(
            write(ObjectWriteCondition::Create),
            chunks_from_bytes(Bytes::from_static(b"new")),
            CancellationToken::new()
        ),
        reply(
            &server,
            "503 Service Unavailable",
            "Content-Length: 0\r\n",
            ""
        ),
    );
    assert_eq!(result, Err(ObjectError::Uncertain));
    assert!(request
        .to_ascii_lowercase()
        .contains("\r\nif-none-match: *\r\n"));
    // Any retry would already have connected before the operation settled.
    assert!(timeout(Duration::from_millis(30), server.accept())
        .await
        .is_err());
}

#[tokio::test]
async fn invalid_body_and_wildcard_etag_are_refused_before_sending() {
    let (server, store) = fixture().await;
    assert_eq!(
        store
            .commit_object(
                write(ObjectWriteCondition::Create),
                chunks_from_bytes(Bytes::from_static(b"too long")),
                CancellationToken::new()
            )
            .await,
        Err(ObjectError::Unavailable)
    );
    for version in ["*", "W/\"tag\"", "\"one\",\"two\""] {
        assert!(matches!(
            store
                .commit_object(
                    write(ObjectWriteCondition::Replace {
                        version: version.into()
                    }),
                    chunks_from_bytes(Bytes::from_static(b"new")),
                    CancellationToken::new()
                )
                .await,
            Err(ObjectError::Invalid("S3 version"))
        ));
    }
    assert!(timeout(Duration::from_millis(30), server.accept())
        .await
        .is_err());
}

#[tokio::test]
async fn partial_body_is_an_error_rather_than_successful_eof() {
    let (server, store) = fixture().await;
    let (read, _) = tokio::join!(
        store.open_read("notes.txt", 10, CancellationToken::new()),
        reply(
            &server,
            "200 OK",
            "Content-Length: 10\r\nETag: \"revision\"\r\n",
            "cut"
        ),
    );
    let read = read.unwrap();
    assert_eq!(read.metadata.size, 10);
    assert_eq!(
        collect(read.chunks, read.metadata.size).await,
        Err(ObjectError::Unavailable)
    );
}

#[tokio::test]
async fn list_rejects_premature_end_and_out_of_scope_keys() {
    let (server, store) = fixture().await;
    for body in [
        r#"<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>"#,
        r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>test/scoped/other.txt</Key><Size>1</Size></Contents></ListBucketResult>"#,
    ] {
        let headers = format!(
            "Content-Length: {}\r\nContent-Type: application/xml\r\n",
            body.len()
        );
        let (page, _) = tokio::join!(
            store.list_page(
                ObjectList {
                    prefix: "".into(),
                    limit: 1,
                    cursor: None
                },
                CancellationToken::new()
            ),
            reply(&server, "200 OK", &headers, body),
        );
        assert_eq!(page, Err(ObjectError::Unavailable));
    }
}
