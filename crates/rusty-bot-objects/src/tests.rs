use super::*;
use async_trait::async_trait;
use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use rusty_bot_workspace::{WorkspaceError, WorkspaceResult};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;

fn budget() -> IoBudget {
    IoBudget::new(Duration::from_secs(2), CancellationToken::new()).unwrap()
}
fn memory() -> Arc<MemoryObjects> {
    Arc::new(MemoryObjects::new(32, 1024 * 1024).unwrap())
}
async fn seed(storage: &MemoryObjects, key: &str, data: &[u8]) {
    storage
        .put(key, data.to_vec(), CancellationToken::new())
        .await
        .unwrap();
}
fn list(prefix: &str, cursor: Option<String>) -> ObjectList {
    ObjectList {
        prefix: prefix.into(),
        cursor,
        limit: 1,
    }
}

#[tokio::test]
async fn prefix_pages_bind_cursor_to_resource_and_prefix_without_changing_legacy_listing() {
    let storage = memory();
    for key in ["logs/a.txt", "logs/b.txt", "logs-other/a.txt"] {
        seed(&storage, key, b"").await;
    }
    let io = Objects::new(storage.clone());
    let budget = budget();
    let first = io.list_page(list("logs/", None), &budget).await.unwrap();
    assert_eq!(first.entries[0].key, "logs/a.txt");
    let cursor = first.next_cursor;
    assert!(io
        .list_page(list("logs", cursor.clone()), &budget)
        .await
        .is_err());
    assert!(Objects::new(memory())
        .list_page(list("logs/", cursor.clone()), &budget)
        .await
        .is_err());
    let second = io.list_page(list("logs/", cursor), &budget).await.unwrap();
    assert_eq!(second.entries[0].key, "logs/b.txt");
    assert!(second.next_cursor.is_none());
    assert_eq!(
        storage.list("logs/", 1, CancellationToken::new()).await,
        Err(WorkspaceError::Refused)
    );
}

async fn transform(
    io: &ArtifactIo,
    input: &InputRef,
    edit: impl Fn(&[u8]) -> Vec<u8>,
    budget: &IoBudget,
) -> ArtifactRef {
    let mut reader = io.open(input, 1024, budget).await.unwrap().chunks;
    let mut writer = io.create_scratch(budget.clone()).unwrap();
    while let Some(chunk) = reader.next().await {
        writer.write_chunk(&edit(&chunk.unwrap())).unwrap();
    }
    writer.finish().unwrap()
}

#[tokio::test]
async fn two_workers_reopen_scratch_like_object_and_publish_only_explicitly() {
    let storage = memory();
    seed(&storage, "input", b"cedar").await;
    let objects = Objects::new(storage);
    let io = ArtifactIo::new(objects.clone(), 1024, 3).unwrap();
    let budget = budget();
    let upper = transform(
        &io,
        &InputRef::Object {
            key: "input".into(),
        },
        <[u8]>::to_ascii_uppercase,
        &budget,
    )
    .await;
    let second = transform(
        &io,
        &InputRef::Scratch { artifact: upper },
        |data| [data, b"!"].concat(),
        &budget,
    )
    .await;
    let other_io = ArtifactIo::new(objects.clone(), 1024, 3).unwrap();
    assert!(matches!(
        other_io
            .open(&InputRef::Scratch { artifact: second }, 1024, &budget)
            .await,
        Err(ObjectError::NotFound)
    ));
    assert_eq!(
        objects.metadata("output", &budget).await,
        Err(ObjectError::NotFound)
    );
    io.publish(
        &second,
        "output",
        None,
        ObjectWriteCondition::Create,
        &budget,
    )
    .await
    .unwrap();
    assert_eq!(
        io.publish(
            &second,
            "output",
            None,
            ObjectWriteCondition::Create,
            &budget
        )
        .await,
        Err(ObjectError::Conflict)
    );
    let output: Vec<_> = io
        .open(
            &InputRef::Object {
                key: "output".into(),
            },
            10,
            &budget,
        )
        .await
        .unwrap()
        .chunks
        .try_collect()
        .await
        .unwrap();
    assert_eq!(output, [Bytes::from_static(b"CEDAR!")]);
}

#[tokio::test]
async fn scratch_quota_counts_active_writes_and_drop_returns_quota() {
    let io = ArtifactIo::new(Objects::new(memory()), 4, 2).unwrap();
    let budget = budget();
    let mut abandoned = io.create_scratch(budget.clone()).unwrap();
    let mut second = io.create_scratch(budget.clone()).unwrap();
    assert!(matches!(
        io.create_scratch(budget.clone()),
        Err(ObjectError::Limit)
    ));
    abandoned.write_chunk(b"abcd").unwrap();
    assert_eq!(second.write_chunk(b"!"), Err(ObjectError::Limit));
    drop(abandoned);
    second.write_chunk(b"!").unwrap();
    let artifact = second.finish().unwrap();
    assert!(matches!(
        io.open(&InputRef::Scratch { artifact }, 0, &budget).await,
        Err(ObjectError::Limit)
    ));
}

#[tokio::test]
async fn owned_scratch_chunks_keep_snapshot_quota_until_dropped() {
    let io = ArtifactIo::new(Objects::new(memory()), 4, 1).unwrap();
    let budget = budget();
    let mut writer = io.create_scratch(budget.clone()).unwrap();
    writer.write_chunk(b"abcd").unwrap();
    let file = writer.finish_file().unwrap();
    let mut read = file.open(4, &budget).unwrap();
    drop(file);
    let chunk = read.chunks.next().await.unwrap().unwrap().slice(1..3);
    drop(read);
    assert_eq!(chunk, Bytes::from_static(b"bc"));
    assert!(matches!(
        io.create_scratch(budget.clone()),
        Err(ObjectError::Limit)
    ));
    drop(chunk);
    let mut next = io.create_scratch(budget).unwrap();
    next.write_chunk(b"new!").unwrap();
}

#[tokio::test]
async fn guarded_edit_refuses_stale_version_and_read_is_one_revision() {
    let storage = memory();
    seed(&storage, "key", b"before").await;
    let io = Objects::new(storage.clone());
    let budget = budget();
    let read = io.open("key", 10, &budget).await.unwrap();
    seed(&storage, "key", b"new").await;
    let request = ObjectWrite {
        key: "key".into(),
        size: 1,
        content_type: None,
        condition: ObjectWriteCondition::Replace {
            version: read.metadata.version.unwrap(),
        },
    };
    assert_eq!(
        io.write(
            request,
            chunks_from_bytes(Bytes::from_static(b"!")),
            &budget
        )
        .await,
        Err(ObjectError::Conflict)
    );
    let bytes: Vec<_> = read.chunks.try_collect().await.unwrap();
    assert_eq!(bytes, [Bytes::from_static(b"before")]);
    assert_eq!(
        storage
            .get("key", 10, CancellationToken::new())
            .await
            .unwrap(),
        b"new"
    );
}

#[tokio::test]
async fn short_write_is_not_published_and_cancel_stops_open_stream() {
    let io = Objects::new(memory());
    let budget = budget();
    let mut write = ObjectWrite {
        key: "key".into(),
        size: 2,
        content_type: None,
        condition: ObjectWriteCondition::Create,
    };
    assert!(io
        .write(
            write.clone(),
            chunks_from_bytes(Bytes::from_static(b"!")),
            &budget
        )
        .await
        .is_err());
    assert_eq!(
        io.metadata("key", &budget).await,
        Err(ObjectError::NotFound)
    );
    write.size = 1;
    io.write(write, chunks_from_bytes(Bytes::from_static(b"!")), &budget)
        .await
        .unwrap();
    let mut body = io.open("key", 1, &budget).await.unwrap().chunks;
    budget.cancellation().cancel();
    assert_eq!(body.next().await, Some(Err(ObjectError::Cancelled)));
}

#[tokio::test]
async fn lines_handle_crlf_split_utf8_empty_lines_and_no_final_newline() {
    let parts: &[&[u8]] = &[b"a\r", b"\n\n\xe2\x82", b"\xac"];
    let mut lines = TextLines::new(
        Box::pin(stream::iter(
            parts.iter().map(|b| Ok(Bytes::from_static(b))),
        )),
        budget(),
    );
    for (number, text) in [(1, "a"), (2, ""), (3, "€")] {
        assert_eq!(
            lines.next_line().await.unwrap(),
            Some(TextLine {
                number,
                text: text.into()
            })
        );
    }
    assert_eq!(lines.next_line().await.unwrap(), None);
    let mut lines = TextLines::new(
        chunks_from_bytes(Bytes::from(vec![b'x'; MAX_LINE_BYTES + 1])),
        budget(),
    );
    for _ in 0..2 {
        assert_eq!(lines.next_line().await, Err(ObjectError::Limit));
    }
}

#[test]
fn glob_filters_exact_key_bytes_not_os_path_components() {
    let item = |key: &str| ObjectMetadata {
        key: key.into(),
        size: 0,
        content_type: None,
        version: None,
    };
    let filter = ObjectFilter::new(Some("log/*.txt"), None, None, None).unwrap();
    assert!(filter.matches(&item("log/é.txt")));
    assert!(filter.matches(&item(r"log/a\b.txt")));
    assert!(!filter.matches(&item(r"log\a.txt")));
    assert!(!filter.matches(&item("log/a/b.txt")));
    assert!(ObjectFilter::new(Some("["), None, None, None).is_err());
}

struct Spy {
    memory: Arc<MemoryObjects>,
    opened: Mutex<Vec<String>>,
    active: AtomicUsize,
    peak: AtomicUsize,
}
#[async_trait]
impl ObjectStorage for Spy {
    async fn get(&self, _: &str, _: usize, _: CancellationToken) -> WorkspaceResult<Vec<u8>> {
        panic!("buffered get")
    }
    async fn put(&self, _: &str, _: Vec<u8>, _: CancellationToken) -> WorkspaceResult<()> {
        panic!("unguarded put")
    }
    async fn list(&self, _: &str, _: usize, _: CancellationToken) -> WorkspaceResult<Vec<String>> {
        panic!("unpaged list")
    }
    async fn delete(&self, _: &str, _: CancellationToken) -> WorkspaceResult<()> {
        panic!("delete")
    }
    async fn list_page(
        &self,
        query: ObjectList,
        cancel: CancellationToken,
    ) -> ObjectResult<ObjectPage> {
        self.memory.list_page(query, cancel).await
    }
    async fn open_read(
        &self,
        key: &str,
        max: u64,
        cancel: CancellationToken,
    ) -> ObjectResult<ObjectRead> {
        self.opened.lock().unwrap().push(key.into());
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        tokio::task::yield_now().await;
        self.active.fetch_sub(1, Ordering::SeqCst);
        self.memory.open_read(key, max, cancel).await
    }
}

#[tokio::test]
async fn search_filters_before_get_and_bounds_concurrency_and_bytes() {
    let storage = memory();
    for key in [
        "log/a.txt",
        "log/b.txt",
        "log/c.txt",
        "log/d.bin",
        "other/e.txt",
    ] {
        seed(&storage, key, b"warn\nCEDAR\n").await;
    }
    let spy = Arc::new(Spy {
        memory: storage,
        opened: Mutex::default(),
        active: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
    });
    let filter = ObjectFilter::new(Some("log/*.txt"), Some(1), None, None).unwrap();
    let query = SearchQuery::new(
        "log/".into(),
        filter,
        "cedar",
        true,
        true,
        SearchLimits {
            concurrency: 2,
            max_bytes: 22,
            ..SearchLimits::default()
        },
    )
    .unwrap();
    let report = Objects::new(spy.clone())
        .search_text(&query, &budget())
        .await
        .unwrap();
    assert_eq!(&*spy.opened.lock().unwrap(), &["log/a.txt", "log/b.txt"]);
    assert_eq!(spy.peak.load(Ordering::SeqCst), 2);
    assert_eq!(report.bytes_fetched, 22);
    assert_eq!(
        report
            .matches
            .iter()
            .map(|m| (m.key.as_str(), m.line, m.column))
            .collect::<Vec<_>>(),
        [("log/a.txt", 2, 1), ("log/b.txt", 2, 1)]
    );
    assert!(!report.complete);
    assert!(report.stops.contains(&SearchStop::ByteLimit));
}

#[tokio::test]
async fn search_distinguishes_absence_from_unreadable_or_limited_results() {
    let storage = memory();
    seed(&storage, "no-match", b"not there").await;
    let io = Objects::new(storage.clone());
    let query = SearchQuery::new(
        "".into(),
        ObjectFilter::new(None, None, None, None).unwrap(),
        "cedar",
        true,
        false,
        SearchLimits::default(),
    )
    .unwrap();
    let report = io.search_text(&query, &budget()).await.unwrap();
    assert!(report.complete && report.matches.is_empty());
    seed(&storage, "binary", b"cedar\n\xff\x00").await;
    let report = io.search_text(&query, &budget()).await.unwrap();
    assert!(report.matches.is_empty() && !report.complete);
    assert!(report.stops.contains(&SearchStop::NonText));
    seed(&storage, "text", b"cedar\ncedar\n").await;
    let query = SearchQuery::new(
        "text".into(),
        ObjectFilter::new(None, None, None, None).unwrap(),
        "cedar",
        true,
        false,
        SearchLimits {
            max_matches: 1,
            ..SearchLimits::default()
        },
    )
    .unwrap();
    let report = io.search_text(&query, &budget()).await.unwrap();
    assert_eq!(report.matches.len(), 1);
    assert!(!report.complete && report.stops.contains(&SearchStop::ResultLimit));
}

#[tokio::test]
async fn bounded_listing_reports_page_limit_alongside_other_incompleteness() {
    let storage = Arc::new(MemoryObjects::new(100, 1024).unwrap());
    for i in 0..65 {
        seed(&storage, &format!("log/{i:03}"), b"too large").await;
    }
    let mut limits = SearchLimits {
        max_pages: 1,
        max_object_bytes: 1,
        ..SearchLimits::default()
    };
    let query = |limits| {
        SearchQuery::new(
            "log/".into(),
            ObjectFilter::new(None, None, None, None).unwrap(),
            "cedar",
            true,
            false,
            limits,
        )
        .unwrap()
    };
    let io = Objects::new(storage);
    let report = io.search_text(&query(limits), &budget()).await.unwrap();
    assert!(!report.complete);
    assert_eq!(report.pages_attempted, 1);
    assert_eq!(report.candidates, 64);
    assert_eq!(report.objects_attempted, 0);
    assert_eq!(
        report.stops,
        [SearchStop::PageLimit, SearchStop::ObjectTooLarge].into()
    );

    limits.max_pages = 2;
    limits.max_object_bytes = 20;
    limits.max_objects = 65;
    let report = io.search_text(&query(limits), &budget()).await.unwrap();
    assert!(report.complete);
    assert_eq!(report.pages_attempted, 2);
    assert_eq!(report.objects_attempted, 65);
    assert!(report.matches.is_empty());
}
