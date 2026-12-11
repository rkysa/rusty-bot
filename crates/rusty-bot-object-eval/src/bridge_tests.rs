use super::*;
use crate::{EvalFunction, EvalFunctionSpec};
use rusty_bot_objects::{chunks_from_bytes, ObjectList, ObjectPage, ObjectRead, ObjectStorage};
use rusty_bot_workspace::WorkspaceResult;
use serde_json::json;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct Fixture {
    pages: AtomicUsize,
    opens: AtomicUsize,
    stats: AtomicUsize,
}
impl Fixture {
    fn metadata(key: String) -> ObjectMetadata {
        ObjectMetadata {
            key,
            size: 5,
            content_type: None,
            version: Some("v1".into()),
        }
    }
}

#[async_trait::async_trait]
impl ObjectStorage for Fixture {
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
    async fn list_page(&self, query: ObjectList, _: CancellationToken) -> ObjectResult<ObjectPage> {
        let count = self.pages.fetch_add(1, Ordering::SeqCst);
        if query.prefix == "input/" {
            return Ok(ObjectPage {
                entries: match query.cursor.as_deref() {
                    None => vec![Self::metadata("input/dir/a".into())],
                    Some("next") => vec![
                        Self::metadata("input/dir/b".into()),
                        Self::metadata("input/file".into()),
                    ],
                    _ => panic!("wrong cursor"),
                },
                next_cursor: query.cursor.is_none().then(|| "next".into()),
            });
        }
        if query.prefix == "scan/" {
            if query.cursor.is_some() {
                return Err(ObjectError::Unavailable);
            }
            return Ok(ObjectPage {
                entries: vec![Self::metadata("scan/file".into())],
                next_cursor: Some("second".into()),
            });
        }
        Ok(ObjectPage {
            entries: Vec::new(),
            next_cursor: (query.prefix == "endless/" || count < 140)
                .then(|| format!("empty-{count}")),
        })
    }
    async fn metadata(&self, _: &str, _: CancellationToken) -> ObjectResult<ObjectMetadata> {
        self.stats.fetch_add(1, Ordering::SeqCst);
        Err(ObjectError::NotFound)
    }
    async fn open_read(
        &self,
        key: &str,
        max_bytes: u64,
        _: CancellationToken,
    ) -> ObjectResult<ObjectRead> {
        assert!(max_bytes >= 5);
        self.opens.fetch_add(1, Ordering::SeqCst);
        let content: &'static [u8] = if key == "truncated" {
            b"pine"
        } else {
            b"cedar"
        };
        Ok(ObjectRead {
            metadata: Self::metadata(key.into()),
            chunks: chunks_from_bytes(Bytes::from_static(content)),
        })
    }
}

fn bridge() -> (Arc<Fixture>, Bridge) {
    let backend = Arc::new(Fixture::default());
    let budget = IoBudget::new(Duration::from_secs(2), CancellationToken::new()).unwrap();
    let bridge = Bridge::new(Objects::new(backend.clone()), budget, false, Arc::default()).unwrap();
    (backend, bridge)
}

async fn fs(bridge: &mut Bridge, request: Value) -> Value {
    let reply = bridge
        .request(&serde_json::to_vec(&request).unwrap(), true)
        .await
        .unwrap();
    serde_json::from_slice(&reply).unwrap()
}

struct ReadSize;

#[async_trait::async_trait]
impl EvalFunction for ReadSize {
    fn spec(&self) -> EvalFunctionSpec {
        EvalFunctionSpec {
            name: "readSize".into(),
            description: "Read a file and return its size".into(),
            revision: "1".into(),
        }
    }

    async fn call(
        &self,
        _: Vec<Value>,
        context: &mut EvalFunctionContext<'_>,
    ) -> Result<Value, EvalFunctionError> {
        Ok(json!(context.read_file("sample.txt").await?.len()))
    }
}

#[tokio::test]
async fn repeated_function_io_does_not_spend_a_call_quota() {
    let (backend, mut bridge) = bridge();
    bridge.functions = Arc::new(FunctionRegistry::new(vec![Arc::new(ReadSize)]).unwrap());
    let request = json!({"op":"call_function","name":"readSize","args":[]});
    for _ in 0..300 {
        assert_eq!(fs(&mut bridge, request.clone()).await, json!({"value":5}));
    }
    assert_eq!(backend.opens.load(Ordering::SeqCst), 300);
    assert!(bridge.handles.is_empty());
}

#[tokio::test]
async fn bridge_refuses_legacy_requests_without_touching_storage() {
    let (backend, mut bridge) = bridge();
    for old in [
        json!({"op":"list_page"}),
        json!({"op":"metadata","key":"input/file"}),
        json!({"op":"open","input":{"kind":"object","key":"input/file"}}),
        json!({"op":"open_lines","input":{"kind":"object","key":"input/file"}}),
        json!({"op":"create_scratch"}),
        json!({"op":"search_text","pattern":"cedar"}),
        json!({"op":"publish","input":{"kind":"object","key":"input/file"},"key":"output"}),
        json!({"op":"fs","request":{"op":"stat","path":"input/file"}}),
    ] {
        assert_eq!(fs(&mut bridge, old).await["code"], "EINVAL");
    }
    assert_eq!(backend.stats.load(Ordering::SeqCst), 0);
    assert_eq!(backend.pages.load(Ordering::SeqCst), 0);
    assert_eq!(backend.opens.load(Ordering::SeqCst), 0);
    assert!(bridge.handles.is_empty());
    assert!(bridge.pending.is_none());
}

#[tokio::test]
async fn directory_walks_over_128_pages_and_an_endless_backend_remains_cancellable() {
    let (backend, mut bridge) = bridge();
    assert_eq!(
        fs(&mut bridge, json!({"op":"open_dir","path":"empty"})).await["code"],
        "ENOENT"
    );
    assert_eq!(backend.pages.load(Ordering::SeqCst), 141);
    let cancel = bridge.budget.cancellation().clone();
    let packet = br#"{"op":"open_dir","path":"endless"}"#;
    let mut in_progress = Box::pin(bridge.request(packet, true));
    assert!(futures::poll!(&mut in_progress).is_pending());
    cancel.cancel();
    assert!(matches!(
        in_progress.await,
        Err(EvalError::Object(ObjectError::Cancelled))
    ));
    assert!(bridge.handles.is_empty());
}

#[tokio::test]
async fn directory_page_failure_is_sticky() {
    let (backend, mut bridge) = bridge();
    let dir = fs(&mut bridge, json!({"op":"open_dir","path":"scan"})).await;
    let next = json!({"op":"next_dir","handle":dir["value"]});
    assert_eq!(
        fs(&mut bridge, next.clone()).await["value"],
        json!({"name":"file","directory":false})
    );
    for _ in 0..2 {
        assert_eq!(fs(&mut bridge, next.clone()).await["code"], "EIO");
    }
    assert_eq!(backend.pages.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn truncated_byte_stream_does_not_turn_into_eof_on_retry() {
    let (_, mut bridge) = bridge();
    let opened = fs(
        &mut bridge,
        json!({"op":"open","path":"truncated","flag":"r"}),
    )
    .await;
    let read = json!({"op":"read","handle":opened["value"],"length":8});
    assert_eq!(fs(&mut bridge, read.clone()).await["value"], "cGluZQ==");
    for _ in 0..2 {
        assert_eq!(fs(&mut bridge, read.clone()).await["code"], "EIO");
    }
}

#[tokio::test]
async fn fs_directory_reuses_first_page_and_deduplicates_later_pages() {
    let (backend, mut bridge) = bridge();
    let dir = fs(&mut bridge, json!({"op":"open_dir","path":"/input"})).await;
    let next = json!({"op":"next_dir","handle":dir["value"]});
    assert_eq!(backend.pages.load(Ordering::SeqCst), 1);
    assert_eq!(
        fs(&mut bridge, next.clone()).await["value"],
        json!({"name":"dir","directory":true})
    );
    assert_eq!(backend.pages.load(Ordering::SeqCst), 1);
    assert_eq!(
        fs(&mut bridge, next.clone()).await["value"],
        json!({"name":"file","directory":false})
    );
    assert_eq!(fs(&mut bridge, next).await, json!({"value":null}));
    assert_eq!(backend.pages.load(Ordering::SeqCst), 2);
    assert_eq!(
        fs(&mut bridge, json!({"op":"close_dir","handle":dir["value"]})).await,
        json!({"value":null})
    );
}

#[tokio::test]
async fn fs_copy_failure_and_failed_chunked_writer_preserve_destination() {
    let (_, mut bridge) = bridge();
    let path = "/scratch/destination";
    let write = json!({"op":"write_small","path":path,"flag":"w","data":"b2xk"});
    assert_eq!(fs(&mut bridge, write).await, json!({"value":null}));
    assert_eq!(
        fs(
            &mut bridge,
            json!({"op":"copy","source":"truncated","dest":path,"exclusive":false})
        )
        .await["code"],
        "EIO"
    );
    let writer = fs(&mut bridge, json!({"op":"open","path":path,"flag":"w"})).await;
    let handle = &writer["value"];
    assert_eq!(
        fs(
            &mut bridge,
            json!({"op":"write","handle":handle,"data":"bmV3"})
        )
        .await["value"],
        3
    );
    assert_eq!(
        fs(
            &mut bridge,
            json!({"op":"write","handle":handle,"data":"!"})
        )
        .await["code"],
        "EINVAL"
    );
    assert_eq!(
        fs(&mut bridge, json!({"op":"close","handle":handle})).await["code"],
        "EINVAL"
    );
    for source in [path, "truncated"] {
        let read = fs(&mut bridge, json!({"op":"read_file","path":source})).await;
        if source == path {
            assert_eq!(read, json!({"value":{"data":"b2xk"}}));
        } else {
            assert_eq!(read["code"], "EIO");
        }
    }
    assert!(bridge.handles.is_empty());
}

#[tokio::test]
async fn open_writers_and_closed_files_keep_scratch_reservations() {
    let (backend, mut bridge) = bridge();
    for index in 0..MAX_HANDLES {
        assert!(fs(
            &mut bridge,
            json!({"op":"open","path":format!("scratch/{index}"),"flag":"w"})
        )
        .await["value"]
            .is_number());
    }
    let new = json!({"op":"open","path":"scratch/new","flag":"w"});
    assert_eq!(fs(&mut bridge, new.clone()).await["code"], "ENOSPC");
    assert_eq!(
        fs(&mut bridge, json!({"op":"read_file","path":"unopened"})).await["code"],
        "ENOSPC"
    );
    assert_eq!(backend.opens.load(Ordering::SeqCst), 0);
    for handle in 1..=MAX_HANDLES {
        assert_eq!(
            fs(&mut bridge, json!({"op":"close","handle":handle})).await,
            json!({"value":null})
        );
    }
    // Closing writers releases handle slots, but each live file still
    // consumes scratch memory and a file reservation.
    for index in MAX_HANDLES..MAX_SCRATCH_FILES {
        let write =
            json!({"op":"write_small","path":format!("scratch/{index}"),"flag":"w","data":"YQ=="});
        assert_eq!(fs(&mut bridge, write).await, json!({"value":null}));
    }
    assert_eq!(fs(&mut bridge, new.clone()).await["code"], "ENOSPC");
    assert_eq!(
        fs(&mut bridge, json!({"op":"unlink","path":"scratch/0"})).await,
        json!({"value":null})
    );
    assert!(fs(&mut bridge, new).await["value"].is_number());
}

#[tokio::test]
async fn publication_is_gated_by_the_host() {
    let (_, mut bridge) = bridge();
    assert_eq!(
        fs(
            &mut bridge,
            json!({"op":"write_small","path":"/scratch/a","flag":"w","data":"YQ=="})
        )
        .await,
        json!({"value":null})
    );
    assert_eq!(
        fs(
            &mut bridge,
            json!({"op":"publish","path":"/scratch/a","key":"output"})
        )
        .await["code"],
        "ENOTSUP"
    );
    assert!(bridge.publish().await.unwrap().is_none());
}
