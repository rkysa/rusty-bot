use super::{test_support::*, *};
use serde_json::json;

#[tokio::test]
async fn reconnect_read_list_and_mkdir_use_only_scoped_v2_sdk_calls() {
    let content = vec![0xfe; 2 * 1024 * 1024];
    let (base, task) = fixture(|url| {
        let mut steps = vec![detail(url, "box")];
        steps.extend(grant(url, "fs"));
        steps.push(Step::binary("GET /tool/box/files/download?path=%2Fw%2Fa", content.clone()));
        steps.extend(grant(url, "fs"));
        let entry = |name: &str, dir: bool| {
            json!({"name":name,"path":format!("/w/{name}"),"size":1,"isDir":dir,"mode":"0644","permissions":"rw-r--r--","owner":"u","group":"g","modifiedAt":"2099-01-01T00:00:00Z","modTime":""})
        };
        steps.push(Step::json("GET /tool/box/files?path=%2Fw", json!([entry("z", false), entry("a", true)])));
        steps.extend(grant(url, "fs"));
        steps.push(Step::new("POST /tool/box/files/folder?path=%2Fw%2Fnew&mode=0755", 204, vec![]));
        steps
    }).await;
    let cancel = CancellationToken::new();
    let sb = client(base, Duration::from_secs(3), "/ledger".into())
        .connect("box", cancel.clone())
        .await
        .unwrap();
    let mut stream = sb.open_read(Path::new("a"), cancel.clone()).await.unwrap();
    let first = stream.next().await.unwrap().unwrap();
    assert!(!first.is_empty() && first.len() < content.len());
    let mut bytes = first.to_vec();
    while let Some(chunk) = stream.next().await {
        bytes.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(bytes, content);
    assert_eq!(sb.list(".", 2, cancel.clone()).await.unwrap(), ["a", "z"]);
    sb.create_dir(Path::new("new"), true, cancel).await.unwrap();
    let requests = task.await.unwrap();
    for req in requests
        .iter()
        .filter(|req| req.line.ends_with("/access-token"))
    {
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&req.body).unwrap(),
            json!({"operations":["toolbox:fs"],"ports":[]})
        );
    }
}

#[tokio::test]
async fn refused_origin_or_mismatched_id_stops_before_toolbox_io() {
    for id in ["other", "box"] {
        let (base, task) = fixture(|_| {
            vec![detail(
                &Url::parse("https://untrusted.invalid/").unwrap(),
                id,
            )]
        })
        .await;
        let res = client(base, Duration::from_secs(3), "/ledger".into())
            .connect("box", CancellationToken::new())
            .await;
        assert!(matches!(res, Err(WorkspaceError::Refused)));
        assert_eq!(task.await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn refuses_non_running_sandboxes_before_requesting_a_grant() {
    for (status, error) in [
        ("deleted", WorkspaceError::NotFound),
        ("stopped", WorkspaceError::Unavailable),
        ("creating", WorkspaceError::Unavailable),
    ] {
        let (base, task) = fixture(|url| vec![detail_with_status(url, "box", status)]).await;
        let actual = client(base, Duration::from_secs(3), "/ledger".into())
            .connect("box", CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(actual, error, "{status}");
        assert_eq!(task.await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn rechecks_toolbox_origin_after_the_sdk_rediscovers_it() {
    let (base, task) = fixture(|url| {
        let [_, access] = grant(url, "fs");
        vec![
            detail(url, "box"),
            detail(&Url::parse("https://untrusted.invalid/").unwrap(), "box"),
            access,
        ]
    })
    .await;
    let cancel = CancellationToken::new();
    let sb = client(base, Duration::from_secs(3), "/ledger".into())
        .connect("box", cancel.clone())
        .await
        .unwrap();
    let error = sb.read("a", 100, cancel).await.unwrap_err();
    assert_eq!(error, WorkspaceError::Unavailable);
    assert_eq!(task.await.unwrap().len(), 3);
}

#[tokio::test]
async fn a_server_listing_cursor_is_followed_even_when_the_first_page_is_empty() {
    let (base, task) = fixture(|url| {
        let mut steps = Vec::from(grant(url, "fs"));
        steps.push(Step::json(
            "GET /tool/box/files?path=%2Fw",
            json!({"items":[],"nextCursor":"next/+="}),
        ));
        steps.extend(grant(url, "fs"));
        steps.push(Step::json(
            "GET /tool/box/files?path=%2Fw&cursor=next%2F%2B%3D",
            json!({"items":[{"name":"last","path":"/w/last","isDir":false}],"nextCursor":""}),
        ));
        steps
    })
    .await;
    assert_eq!(
        sandbox(base, Duration::from_secs(3))
            .list(".", 500, CancellationToken::new())
            .await
            .unwrap(),
        ["last"]
    );
    task.await.unwrap();
}

#[tokio::test]
async fn cancelling_after_open_ends_the_stream_with_one_error() {
    let (base, task) = fixture(|url| {
        let mut steps = Vec::from(grant(url, "fs"));
        steps.push(Step::binary(
            "GET /tool/box/files/download?",
            b"bytes".to_vec(),
        ));
        steps
    })
    .await;
    let cancel = CancellationToken::new();
    let sb = sandbox(base, Duration::from_secs(3));
    let mut stream = sb.open_read(Path::new("a"), cancel.clone()).await.unwrap();
    cancel.cancel();
    assert!(matches!(
        stream.next().await,
        Some(Err(FileError {
            code: FileErrorCode::Aborted,
            ..
        }))
    ));
    assert!(stream.next().await.is_none());
    task.await.unwrap();
}

#[tokio::test]
async fn precancelled_and_invalid_mutations_do_not_make_requests() {
    let (base, task) = fixture(|_| Vec::new()).await;
    let sb = sandbox(base, Duration::from_secs(1));
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert_eq!(
        sb.create_dir(Path::new("dir"), true, cancel.clone())
            .await
            .unwrap_err()
            .code,
        FileErrorCode::Aborted
    );
    assert_eq!(
        sb.write_file(Path::new("file"), vec![], "key", cancel.clone())
            .await
            .unwrap_err()
            .code,
        FileErrorCode::Aborted
    );
    assert_eq!(
        sb.write_file(Path::new("file"), vec![], "", CancellationToken::new())
            .await
            .unwrap_err()
            .code,
        FileErrorCode::Invalid
    );
    assert_eq!(
        sb.client.connect("box", cancel).await.unwrap_err(),
        WorkspaceError::Cancelled
    );
    assert!(task.await.unwrap().is_empty());
}

#[test]
fn rejects_insecure_urls_and_traversal() {
    assert!(!safe_url(&Url::parse("http://example.invalid/").unwrap()));
    assert!(!safe_url(
        &Url::parse("https://key@example.invalid/").unwrap()
    ));
    assert!(resolve_path(Path::new("/w"), Path::new("../escape")).is_none());
}
