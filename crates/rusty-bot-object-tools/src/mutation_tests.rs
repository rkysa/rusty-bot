use super::*;
use rusty_bot_objects::{
    MemoryObjects, ObjectError, ObjectList, ObjectMetadata, ObjectPage, ObjectRead, ObjectResult,
    ObjectStorage, ObjectStream, ObjectWrite,
};
use rusty_bot_workspace::{ObjectWorkspace, WorkspaceRef, WorkspaceResult};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio_util::sync::CancellationToken;

struct FaultStorage {
    inner: MemoryObjects,
    fault: Fault,
    commits: AtomicUsize,
}
enum Fault {
    ChangeAfterOpen,
    LoseCommitAck,
}

#[async_trait::async_trait]
impl ObjectStorage for FaultStorage {
    async fn metadata(&self, key: &str, cancel: CancellationToken) -> ObjectResult<ObjectMetadata> {
        self.inner.metadata(key, cancel).await
    }
    async fn list_page(
        &self,
        request: ObjectList,
        cancel: CancellationToken,
    ) -> ObjectResult<ObjectPage> {
        self.inner.list_page(request, cancel).await
    }
    async fn open_read(
        &self,
        key: &str,
        max: u64,
        cancel: CancellationToken,
    ) -> ObjectResult<ObjectRead> {
        let snapshot = self.inner.open_read(key, max, cancel.clone()).await?;
        if matches!(self.fault, Fault::ChangeAfterOpen) {
            self.inner
                .put(key, b"concurrent version".to_vec(), cancel)
                .await
                .unwrap();
        }
        Ok(snapshot)
    }
    async fn commit_object(
        &self,
        write: ObjectWrite,
        chunks: ObjectStream,
        cancel: CancellationToken,
    ) -> ObjectResult<ObjectMetadata> {
        self.commits.fetch_add(1, Ordering::SeqCst);
        let receipt = self.inner.commit_object(write, chunks, cancel).await?;
        match self.fault {
            Fault::ChangeAfterOpen => Ok(receipt),
            Fault::LoseCommitAck => Err(ObjectError::Uncertain),
        }
    }
    async fn get(&self, _: &str, _: usize, _: CancellationToken) -> WorkspaceResult<Vec<u8>> {
        panic!("expected rich read")
    }
    async fn put(&self, _: &str, _: Vec<u8>, _: CancellationToken) -> WorkspaceResult<()> {
        panic!("expected conditional write")
    }
    async fn list(&self, _: &str, _: usize, _: CancellationToken) -> WorkspaceResult<Vec<String>> {
        panic!("expected paged list")
    }
    async fn delete(&self, _: &str, _: CancellationToken) -> WorkspaceResult<()> {
        panic!("unexpected delete")
    }
}

async fn fixture(fault: Fault) -> (Arc<FaultStorage>, ToolContext) {
    let backend = Arc::new(FaultStorage {
        inner: MemoryObjects::new(4, 1024).unwrap(),
        fault,
        commits: AtomicUsize::new(0),
    });
    let cancellation = CancellationToken::new();
    backend
        .inner
        .put("cedar.txt", b"old cedar".to_vec(), cancellation.clone())
        .await
        .unwrap();
    let context = ToolContext {
        session_id: "fixture".into(),
        turn_id: 1,
        call_id: "edit".into(),
        idempotency_key: "operation".into(),
        cancellation,
        progress: None,
        workspace: Some(Arc::new(
            ObjectWorkspace::new(
                WorkspaceRef::new("memory", "fault").unwrap(),
                backend.clone(),
            )
            .unwrap(),
        )),
    };
    (backend, context)
}

#[tokio::test]
async fn edit_uses_opened_revision_instead_of_clobbering_a_new_version() {
    let (store, context) = fixture(Fault::ChangeAfterOpen).await;
    let output = ObjectTool::Edit
        .execute(
            json!({"path":"cedar.txt","oldText":"old","newText":"new"}),
            &context,
        )
        .await
        .unwrap();
    assert!(output.is_error);
    assert!(
        matches!(output.content.as_slice(), [ContentBlock::Text { text }] if text.contains("file changed concurrently"))
    );
    assert_eq!(store.commits.load(Ordering::SeqCst), 1);
    assert_eq!(
        store
            .inner
            .get("cedar.txt", 128, context.cancellation)
            .await
            .unwrap(),
        b"concurrent version"
    );
}

#[tokio::test]
async fn uncertain_commit_is_not_retried_or_reported_as_a_known_error() {
    let (store, context) = fixture(Fault::LoseCommitAck).await;
    assert!(matches!(
        ObjectTool::Write
            .execute(json!({"path":"cedar.txt","content":"landed"}), &context)
            .await,
        Err(ToolError::Uncertain),
    ));
    assert_eq!(store.commits.load(Ordering::SeqCst), 1);
    assert_eq!(
        store
            .inner
            .get("cedar.txt", 128, context.cancellation)
            .await
            .unwrap(),
        b"landed"
    );
}
