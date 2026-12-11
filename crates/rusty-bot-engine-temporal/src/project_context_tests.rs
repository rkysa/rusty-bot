use super::MAX_PROJECT_CONTEXT_BYTES as MAX_BYTES;
use super::*;
use crate::{
    ContentBlock, Engine, EngineOptions, SessionStorage, TurnResult, test_support, tests::FakeModel,
};
use rusty_bot_session::{MemorySessionStorage, StorageError};
use rusty_bot_workspace::{
    ObjectStorage, ObjectWorkspace, Sandbox, ShellOutput, ShellWorkspace, WorkspaceRef,
    WorkspaceResult,
};
use std::sync::{Arc, Mutex};

struct FixtureDir(PathBuf);

impl FixtureDir {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("rusty-project-context-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn instruction_file(&self) -> PathBuf {
        self.0.join("AGENTS.md")
    }
}

impl Drop for FixtureDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn registers_exact_text_at_the_start_of_conversation() {
    let directory = FixtureDir::new();
    let file = directory.instruction_file();
    // Register the source before it exists; session setup performs the read.
    let context = ProjectContext::file(&file);
    let instructions = "# Project instructions\r\nUse `cargo test` for café.\r\n";
    std::fs::write(file, instructions).unwrap();
    let app = HistoryEntry::completed("system", ConversationMessage::system("App instructions"));
    let sample = HistoryEntry::completed("example", ConversationMessage::user("An example task"));
    let mut history = ChatHistory {
        entries: vec![app.clone(), sample.clone()],
        ..Default::default()
    };
    context
        .add_to_history("fixture", &mut history, None)
        .await
        .unwrap();
    assert_eq!(
        history.entries,
        [
            app,
            HistoryEntry::completed(ENTRY_ID, ConversationMessage::system(instructions)),
            sample
        ]
    );
    history.validate_complete().unwrap();
}

#[tokio::test]
async fn refuses_invalid_files_and_entry_collisions_without_mutating_history() {
    let directory = FixtureDir::new();
    let file = directory.instruction_file();
    let context = ProjectContext::file(&file);
    let mut history = ChatHistory::default();
    assert!(
        context
            .add_to_history("fixture", &mut history, None)
            .await
            .is_err()
    );
    for bytes in [vec![0xff], b"\0binary".to_vec(), b"  \n".to_vec()] {
        std::fs::write(&file, bytes).unwrap();
        assert!(
            context
                .add_to_history("fixture", &mut history, None)
                .await
                .is_err()
        );
        assert!(history.entries.is_empty());
    }
    assert!(
        ProjectContext::file(&directory.0)
            .add_to_history("fixture", &mut history, None)
            .await
            .is_err()
    );
    let large = "A".repeat(64 * 1024);
    std::fs::write(&file, &large).unwrap();
    context
        .add_to_history("fixture", &mut history, None)
        .await
        .unwrap();
    assert_eq!(history.entries[0].message.text_only().unwrap(), large);
    let saved = history.clone();
    assert!(
        context
            .add_to_history("fixture", &mut history, None)
            .await
            .is_err()
    );
    assert_eq!(history, saved);
}

struct AppContext {
    sessions: Mutex<Vec<String>>,
    text: String,
}

#[async_trait::async_trait]
impl ProjectContextProvider for AppContext {
    async fn load_instructions(
        &self,
        session_id: &str,
        cancellation: CancellationToken,
    ) -> Result<String, ProjectContextProviderError> {
        assert!(!cancellation.is_cancelled());
        self.sessions.lock().unwrap().push(session_id.to_owned());
        Ok(self.text.clone())
    }
}

#[tokio::test]
async fn custom_instructions_are_preserved_without_a_source_size_quota() {
    let source = Arc::new(AppContext {
        sessions: Mutex::default(),
        text: "é".repeat(64 * 1024),
    });
    let context = ProjectContext::from_provider(source.clone());
    let mut history = ChatHistory::default();
    context
        .add_to_history("fixture", &mut history, None)
        .await
        .unwrap();
    assert_eq!(history.entries[0].message.text_only().unwrap(), source.text);
    assert_eq!(*source.sessions.lock().unwrap(), ["fixture"]);
}

#[tokio::test]
async fn inline_project_context_preserves_text_and_refuses_invalid_input() {
    let mut history = ChatHistory::default();
    for text in [" ", "\0", "\u{feff}"] {
        assert!(
            ProjectContext::text(text)
                .add_to_history("fixture", &mut history, None)
                .await
                .is_err()
        );
        assert!(history.entries.is_empty());
    }
    let instructions = "# Project guidelines\r\nCheck the source rows.\r\n";
    ProjectContext::text(instructions)
        .add_to_history("fixture", &mut history, None)
        .await
        .unwrap();
    assert_eq!(
        history.entries,
        [HistoryEntry::completed(
            ENTRY_ID,
            ConversationMessage::system(instructions)
        )]
    );
}

#[cfg(unix)]
#[tokio::test]
async fn refuses_a_final_host_symlink() {
    let directory = FixtureDir::new();
    let target = directory.0.join("target.md");
    std::fs::write(&target, "Trusted content in the fixture").unwrap();
    let link = directory.instruction_file();
    std::os::unix::fs::symlink(&target, &link).unwrap();
    assert!(
        ProjectContext::file(link)
            .add_to_history("fixture", &mut ChatHistory::default(), None)
            .await
            .is_err()
    );
}

struct FixtureBackend {
    bytes: Vec<u8>,
    requests: Mutex<Vec<(&'static str, String, usize)>>,
}

impl FixtureBackend {
    fn read_fixture(
        &self,
        backend: &'static str,
        key: &str,
        cap: usize,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Vec<u8>> {
        assert!(!cancel.is_cancelled());
        self.requests
            .lock()
            .unwrap()
            .push((backend, key.to_owned(), cap));
        // Deliberately allow a nonconforming adapter to return too many bytes.
        Ok(self.bytes.clone())
    }
}

#[async_trait::async_trait]
impl Sandbox for FixtureBackend {
    async fn read(
        &self,
        path: &str,
        cap: usize,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Vec<u8>> {
        self.read_fixture("sandbox", path, cap, cancel)
    }
    async fn write(&self, _: &str, _: Vec<u8>, _: CancellationToken) -> WorkspaceResult<()> {
        panic!("instruction loading must not write")
    }
    async fn list(&self, _: &str, _: usize, _: CancellationToken) -> WorkspaceResult<Vec<String>> {
        panic!("instruction loading must not discover files")
    }
    async fn execute(
        &self,
        _: &str,
        _: usize,
        _: CancellationToken,
    ) -> WorkspaceResult<ShellOutput> {
        panic!("instruction loading must not run commands")
    }
}

#[async_trait::async_trait]
impl ObjectStorage for FixtureBackend {
    async fn get(
        &self,
        key: &str,
        cap: usize,
        cancel: CancellationToken,
    ) -> WorkspaceResult<Vec<u8>> {
        self.read_fixture("object", key, cap, cancel)
    }
    async fn put(&self, _: &str, _: Vec<u8>, _: CancellationToken) -> WorkspaceResult<()> {
        panic!("instruction loading must not write")
    }
    async fn list(&self, _: &str, _: usize, _: CancellationToken) -> WorkspaceResult<Vec<String>> {
        panic!("instruction loading must not discover files")
    }
    async fn delete(&self, _: &str, _: CancellationToken) -> WorkspaceResult<()> {
        panic!("instruction loading must not delete")
    }
}

#[tokio::test]
async fn loads_only_the_named_file_or_object_in_the_configured_workspace() {
    let backend = Arc::new(FixtureBackend {
        bytes: b"Read-only project instructions".to_vec(),
        requests: Default::default(),
    });
    let reference = WorkspaceRef::new("fixture", "project").unwrap();
    let shell = ShellWorkspace::new(reference.clone(), backend.clone()).unwrap();
    let objects = ObjectWorkspace::new(reference, backend.clone()).unwrap();
    for invalid in [
        "../AGENTS.md",
        "/AGENTS.md",
        "src//AGENTS.md",
        "C:/AGENTS.md",
        "src\\AGENTS.md",
    ] {
        assert!(
            ProjectContext::sandbox_file(invalid)
                .add_to_history("fixture", &mut ChatHistory::default(), Some(&shell))
                .await
                .is_err()
        );
    }
    let file = ProjectContext::sandbox_file("docs/AGENTS.md");
    let key = ProjectContext::object_key("docs//AGENTS.md");
    assert!(
        file.add_to_history("fixture", &mut ChatHistory::default(), Some(&objects))
            .await
            .is_err()
    );
    assert!(
        key.add_to_history("fixture", &mut ChatHistory::default(), Some(&shell))
            .await
            .is_err()
    );
    assert!(backend.requests.lock().unwrap().is_empty());
    for (context, workspace) in [
        (file, &shell as &dyn Workspace),
        (key, &objects as &dyn Workspace),
    ] {
        let mut history = ChatHistory::default();
        context
            .add_to_history("fixture", &mut history, Some(workspace))
            .await
            .unwrap();
        assert_eq!(
            history.entries[0].message.content(),
            [ContentBlock::text("Read-only project instructions")]
        );
    }
    assert_eq!(
        *backend.requests.lock().unwrap(),
        [
            ("sandbox", "docs/AGENTS.md".to_owned(), MAX_BYTES),
            ("object", "docs//AGENTS.md".to_owned(), MAX_BYTES),
        ]
    );
}

#[test]
fn verifies_the_workspace_transfer_limit_after_reading() {
    assert!(check_size(MAX_BYTES).is_ok());
    assert_eq!(
        check_size(MAX_BYTES + 1),
        Err(ProjectContextProviderError::TooLarge)
    );
}

#[tokio::test]
#[ignore = "requires a disposable loopback Temporal server; no model API or database"]
async fn session_loads_project_context_once_and_uses_the_saved_instructions_after_resume() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let address =
            std::env::var("TEMPORAL_ADDRESS").expect("set a disposable loopback TEMPORAL_ADDRESS");
        let url = temporalio_client::Url::parse(&address).unwrap();
        assert_eq!(url.scheme(), "http");
        assert_eq!(url.host_str(), Some("127.0.0.1"));
        let server = test_support::TestServer::connect("project-context").await;
        let storage = Arc::new(MemorySessionStorage::default());
        let provider = Arc::new(FakeModel::default());
        let directory = FixtureDir::new();
        let file = directory.instruction_file();
        let engine = Engine::connect(
            EngineOptions {
                address,
                namespace: std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()),
                task_queue: server.task_queue,
                idle_timeout: Duration::from_secs(60),
            },
            provider.clone(),
            storage.clone(),
        )
        .await
        .unwrap()
        .with_project_context(ProjectContext::file(&file));
        let id = server.workflow_id;
        assert!(
            engine
                .start_session(id.clone(), "fixture-model".into())
                .await
                .is_err()
        );
        assert!(matches!(
            storage.read(&id).await,
            Err(StorageError::NotFound)
        ));
        let text = "# AGENTS\nUse the project-specific fixture convention.\n";
        std::fs::write(&file, text).unwrap();
        let expected = HistoryEntry::completed(ENTRY_ID, ConversationMessage::system(text));
        let session = engine
            .start_session(id.clone(), "fixture-model".into())
            .await
            .unwrap();
        assert_eq!(
            session.history().await.unwrap().entries,
            std::slice::from_ref(&expected)
        );
        let attached = engine
            .start_session(id.clone(), "fixture-model".into())
            .await
            .unwrap();
        assert_eq!(attached.run_id(), session.run_id());
        std::fs::write(&file, "Conflicting replacement instructions").unwrap();
        let conflict = engine
            .start_session(id.clone(), "fixture-model".into())
            .await
            .err()
            .expect("existing initial instructions must not be replaced");
        assert!(matches!(
            conflict.downcast_ref::<StorageError>(),
            Some(StorageError::Conflict(_))
        ));
        std::fs::remove_file(&file).unwrap();
        engine
            .run_until(async {
                assert!(matches!(
                    session.send_message("First turn".into()).await.unwrap(),
                    TurnResult::Completed(_)
                ));
                session.close().await.unwrap();
                let restored = engine.resume_session(&id).await.unwrap();
                assert_ne!(restored.run_id(), session.run_id());
                assert!(matches!(
                    restored.send_message("Second turn".into()).await.unwrap(),
                    TurnResult::Completed(_)
                ));
                assert_eq!(restored.history().await.unwrap().entries[0], expected);
                restored.close().await.unwrap();
            })
            .await
            .unwrap();
        let calls = provider.requests.lock().unwrap();
        assert_eq!(calls.len(), 2);
        for request in calls.iter() {
            assert_eq!(request.history.entries[0], expected);
        }
    })
    .await
    .unwrap();
}
