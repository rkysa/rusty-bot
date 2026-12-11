//! Private, single-session file fixture. A lock serializes cross-process writes;
//! the atomic rename keeps the canonical snapshot intact if a worker dies.
use super::*;
use rusty_bot_session::DurableChange;
use std::io;

pub(super) struct FixtureStorage {
    pub(super) root: PathBuf,
}

const BEFORE: &str = "fail-before-receipt";
const AFTER: &str = "fail-after-receipt";
const READ: &str = "fail-read";

fn unavailable(kind: StorageFailureKind) -> StorageError {
    StorageError::BackendFailure {
        kind,
        message: "injected storage fault",
    }
}

fn fixture_failure(_: impl std::error::Error) -> StorageError {
    unavailable(StorageFailureKind::Permanent)
}

impl FixtureStorage {
    pub(super) fn block_receipt(&self, after_commit: bool) {
        fs::File::create(self.root.join(if after_commit { AFTER } else { BEFORE })).unwrap();
    }
    pub(super) fn disable_reads(&self) {
        fs::File::create(self.root.join(READ)).unwrap();
    }
    pub(super) fn restore(&self) {
        for name in [BEFORE, AFTER, READ] {
            match fs::remove_file(self.root.join(name)) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => panic!("fixture restore failed: {e}"),
            }
        }
    }
    fn lock(&self) -> StorageResult<fs::File> {
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(self.root.join("lock"))
            .map_err(fixture_failure)?;
        file.lock().map_err(fixture_failure)?;
        Ok(file)
    }
    fn load(&self, id: &str) -> StorageResult<StoredSession> {
        let bytes = fs::read(self.root.join("session.json")).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                StorageError::NotFound
            } else {
                fixture_failure(error)
            }
        })?;
        let session: StoredSession = serde_json::from_slice(&bytes).map_err(fixture_failure)?;
        if session.config.id != id {
            return Err(StorageError::NotFound);
        }
        Ok(session)
    }
    fn save(&self, session: &StoredSession) -> StorageResult<()> {
        let path = self.root.join("next.json");
        let mut file = fs::File::create(&path).map_err(fixture_failure)?;
        let bytes = serde_json::to_vec(session).map_err(fixture_failure)?;
        file.write_all(&bytes).map_err(fixture_failure)?;
        file.sync_all().map_err(fixture_failure)?;
        fs::rename(path, self.root.join("session.json")).map_err(fixture_failure)
    }
}

#[async_trait::async_trait]
impl SessionStorage for FixtureStorage {
    async fn create(&self, session: StoredSession) -> StorageResult<StoredSession> {
        session.validate_config()?;
        let _lock = self.lock()?;
        match self.load(&session.config.id) {
            Ok(existing) if existing.same_config(&session) => Ok(existing),
            Ok(_) => Err(StorageError::Conflict(
                "fixture configuration changed".into(),
            )),
            Err(StorageError::NotFound) => {
                self.save(&session)?;
                Ok(session)
            }
            Err(error) => Err(error),
        }
    }
    async fn read(&self, id: &str) -> StorageResult<StoredSession> {
        if self.root.join(READ).exists() {
            return Err(unavailable(StorageFailureKind::Transient));
        }
        let _lock = self.lock()?;
        self.load(id)
    }
    async fn change(&self, id: &str, change: SessionChange) -> StorageResult<StoredSession> {
        let _lock = self.lock()?;
        let receipt = matches!(
            &change,
            SessionChange::Runtime {
                op: DurableChange::Receipt { .. },
                ..
            }
        );
        if receipt && self.root.join(BEFORE).exists() {
            return Err(unavailable(StorageFailureKind::Permanent));
        }
        let mut session = self.load(id)?;
        session.apply(&change)?;
        self.save(&session)?;
        if receipt && self.root.join(AFTER).exists() {
            return Err(unavailable(StorageFailureKind::UnknownCommit));
        }
        Ok(session)
    }
}
