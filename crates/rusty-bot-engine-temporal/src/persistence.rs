use super::*;
use rusty_bot_session::{RequestTurn, SessionChange, SessionStorage, StoredSession, StoredTurn};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChangeInput {
    pub session_id: String,
    pub change: SessionChange,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LookupInput {
    pub session_id: String,
    pub request: TurnInput,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LookupContentInput {
    pub session_id: String,
    pub request_id: String,
    pub content: UserContent,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MultimodalLoadInput {
    pub session_id: String,
    pub settings: Option<ContextSettings>,
    pub tool_authorization: Option<ToolAuthorizationRevision>,
    pub skill_catalog: Option<SkillCatalogRevision>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RecordedLoadInput {
    pub session_id: String,
    pub context: Option<ContextSettings>,
    pub tool_authorization: Option<ToolAuthorizationRevision>,
    pub skill_catalog: Option<SkillCatalogRevision>,
    pub multimodal_input: bool,
}

impl RecordedLoadInput {
    pub(super) fn claim(self, run_id: String) -> SessionChange {
        if self.multimodal_input {
            SessionChange::ClaimWithMultimodalInput {
                run_id,
                tool_authorization: self.tool_authorization,
                skill_catalog: self.skill_catalog,
            }
        } else if let Some(revision) = self.skill_catalog {
            SessionChange::ClaimWithSkillCatalog {
                run_id,
                revision,
                tool_authorization: self.tool_authorization,
            }
        } else if let Some(revision) = self.tool_authorization {
            SessionChange::ClaimWithToolAuthorization { run_id, revision }
        } else {
            SessionChange::Claim { run_id }
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ContextLoadInput {
    pub session_id: String,
    pub settings: rusty_bot_session::ContextSettings,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AuthorizedLoadInput {
    pub session_id: String,
    pub settings: Option<ContextSettings>,
    pub revision: ToolAuthorizationRevision,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AuthorizedLoadResult {
    pub model: String,
    pub snapshot: Option<SessionSnapshot>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SkillLoadInput {
    pub session_id: String,
    pub settings: Option<ContextSettings>,
    pub revision: SkillCatalogRevision,
    pub tool_authorization: Option<ToolAuthorizationRevision>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChangeReceipt {
    pub last_turn_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled: Option<TurnResult>,
}

// A pending request reserves its ID for its original input too.
fn completed_request(
    turn: Option<&StoredTurn>,
    request: &TurnInput,
) -> Result<Option<TurnResult>, rusty_bot_session::StorageError> {
    let Some(turn) = turn else {
        return Ok(None);
    };
    if !turn.matches_text(&request.text) {
        let field = if turn.user_content.is_some() {
            "content"
        } else {
            "text"
        };
        return Err(rusty_bot_session::StorageError::Conflict(format!(
            "request ID reused with different {field}"
        )));
    }
    Ok(settled_turn(turn))
}

fn completed_content(
    request_turn: &RequestTurn,
    content: &UserContent,
) -> Result<Option<TurnResult>, rusty_bot_session::StorageError> {
    if !request_turn.multimodal_input {
        return Err(rusty_bot_session::StorageError::Conflict(
            "multimodal input is not enabled".into(),
        ));
    }
    let Some(turn) = request_turn.turn.as_ref() else {
        return Ok(None);
    };
    if !turn.matches_content(content) {
        return Err(rusty_bot_session::StorageError::Conflict(
            "request ID reused with different content".into(),
        ));
    }
    Ok(settled_turn(turn))
}

pub(super) fn settled_turn(turn: &StoredTurn) -> Option<TurnResult> {
    if let Some(error) = turn
        .durable
        .reliability
        .as_ref()
        .and_then(|r| r.failure.clone())
    {
        return Some(TurnResult::ModelFailed(error));
    }
    turn.result
        .clone()
        .map(|result| settled_result(result, turn.stop.clone()))
}

fn settled_result(result: Result<String, String>, stop: Option<TurnStop>) -> TurnResult {
    match result {
        Ok(reply) => TurnResult::Completed(reply),
        Err(error) => match stop {
            Some(stop) => TurnResult::Stopped(stop),
            None => TurnResult::Rejected(error),
        },
    }
}

async fn lookup_completed_request(
    storage: &dyn SessionStorage,
    input: LookupInput,
) -> Result<Option<TurnResult>, rusty_bot_session::StorageError> {
    let stored = storage
        .read_request(&input.session_id, &input.request.request_id)
        .await?;
    completed_request(stored.turn.as_ref(), &input.request)
}

pub struct SessionActivities {
    pub(crate) storage: Arc<dyn SessionStorage>,
    skill_catalog: Option<SkillCatalogRevision>,
    multimodal_input: bool,
}
impl SessionActivities {
    pub fn new(storage: Arc<dyn SessionStorage>) -> Self {
        Self {
            storage,
            skill_catalog: None,
            multimodal_input: false,
        }
    }
    pub(crate) fn with_skill_catalog(mut self, revision: Option<SkillCatalogRevision>) -> Self {
        self.skill_catalog = revision;
        self
    }
    pub(crate) fn with_multimodal_input(mut self, enabled: bool) -> Self {
        self.multimodal_input = enabled;
        self
    }
    fn require_multimodal_input(&self) -> Result<(), ActivityError> {
        if !self.multimodal_input {
            return Err(storage_error(rusty_bot_session::StorageError::Conflict(
                "worker multimodal input is not enabled".into(),
            )));
        }
        Ok(())
    }

    async fn claim_checked(
        &self,
        session_id: &str,
        settings: Option<&ContextSettings>,
        claim: SessionChange,
    ) -> Result<StoredSession, ActivityError> {
        let stored = self.storage.read(session_id).await.map_err(storage_error)?;
        if stored.context.as_ref() != settings {
            return Err(storage_error(rusty_bot_session::StorageError::Conflict(
                "session context policy mismatch".into(),
            )));
        }
        drop(stored);
        self.storage
            .change(session_id, claim)
            .await
            .map_err(storage_error)
    }

    async fn claim_configured(
        &self,
        session_id: &str,
        settings: Option<ContextSettings>,
        claim: SessionChange,
    ) -> Result<AuthorizedLoadResult, ActivityError> {
        let include_snapshot =
            settings.is_none() && !matches!(claim, SessionChange::ClaimWithMultimodalInput { .. });
        let stored = self
            .claim_checked(session_id, settings.as_ref(), claim)
            .await?;
        let snapshot = include_snapshot.then(|| stored.snapshot());
        Ok(AuthorizedLoadResult {
            model: stored.config.model,
            snapshot,
        })
    }
}
#[activities]
impl SessionActivities {
    #[activity]
    pub async fn load(
        self: Arc<Self>,
        ctx: ActivityContext,
        session_id: String,
    ) -> Result<StoredSession, ActivityError> {
        self.storage
            .change(
                &session_id,
                SessionChange::Claim {
                    run_id: ctx
                        .info()
                        .workflow_run_id
                        .clone()
                        .expect("Workflow Activity"),
                },
            )
            .await
            .map(StoredSession::without_event_journal)
            .map_err(storage_error)
    }
    #[activity]
    pub async fn load_authorized(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: AuthorizedLoadInput,
    ) -> Result<AuthorizedLoadResult, ActivityError> {
        self.claim_configured(
            &input.session_id,
            input.settings,
            SessionChange::ClaimWithToolAuthorization {
                run_id: ctx
                    .info()
                    .workflow_run_id
                    .clone()
                    .expect("Workflow Activity"),
                revision: input.revision,
            },
        )
        .await
    }

    #[activity]
    pub async fn load_with_skills(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: SkillLoadInput,
    ) -> Result<AuthorizedLoadResult, ActivityError> {
        if self.skill_catalog.as_ref() != Some(&input.revision) {
            return Err(storage_error(rusty_bot_session::StorageError::Conflict(
                "worker skill catalog revision mismatch".into(),
            )));
        }
        self.claim_configured(
            &input.session_id,
            input.settings,
            SessionChange::ClaimWithSkillCatalog {
                run_id: ctx
                    .info()
                    .workflow_run_id
                    .clone()
                    .expect("Workflow Activity"),
                revision: input.revision,
                tool_authorization: input.tool_authorization,
            },
        )
        .await
    }

    #[activity]
    pub async fn load_multimodal(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: MultimodalLoadInput,
    ) -> Result<String, ActivityError> {
        self.require_multimodal_input()?;
        if self.skill_catalog != input.skill_catalog {
            return Err(storage_error(rusty_bot_session::StorageError::Conflict(
                "worker skill catalog revision mismatch".into(),
            )));
        }
        let loaded = self
            .claim_configured(
                &input.session_id,
                input.settings,
                SessionChange::ClaimWithMultimodalInput {
                    run_id: ctx
                        .info()
                        .workflow_run_id
                        .clone()
                        .expect("Workflow Activity"),
                    skill_catalog: input.skill_catalog,
                    tool_authorization: input.tool_authorization,
                },
            )
            .await?;
        Ok(loaded.model)
    }

    /// Claim a new-format run without returning its transcript.
    #[activity]
    pub async fn load_recorded(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: RecordedLoadInput,
    ) -> Result<String, ActivityError> {
        if input.multimodal_input != self.multimodal_input
            || input.skill_catalog != self.skill_catalog
        {
            return Err(storage_error(rusty_bot_session::StorageError::Conflict(
                "worker session configuration mismatch".into(),
            )));
        }
        let session_id = input.session_id.clone();
        let settings = input.context.clone();
        let claim = input.claim(
            ctx.info()
                .workflow_run_id
                .clone()
                .expect("Workflow Activity"),
        );
        self.storage
            .claim_model(&session_id, settings.as_ref(), claim)
            .await
            .map_err(storage_error)
    }

    // Do not copy the transcript into Activity results on a context-managed run.
    #[activity]
    pub async fn load_reference(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: ContextLoadInput,
    ) -> Result<String, ActivityError> {
        self.storage
            .claim_model(
                &input.session_id,
                Some(&input.settings),
                SessionChange::Claim {
                    run_id: ctx
                        .info()
                        .workflow_run_id
                        .clone()
                        .expect("Workflow Activity"),
                },
            )
            .await
            .map_err(storage_error)
    }

    #[activity]
    pub async fn change_reference(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: ChangeInput,
    ) -> Result<ChangeReceipt, ActivityError> {
        if matches!(&input.change, SessionChange::BeginContent { .. }) {
            self.require_multimodal_input()?;
        }
        let summary = self
            .storage
            .change_summary(&input.session_id, input.change)
            .await
            .map_err(storage_error)?;
        Ok(ChangeReceipt {
            last_turn_id: summary.last_turn_id,
            settled: summary
                .settled
                .map(|result| settled_result(result, summary.stop)),
        })
    }

    /// Read-only deduplication lookup. This must never claim or mutate the session.
    #[activity]
    pub async fn lookup_completed(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: LookupInput,
    ) -> Result<Option<TurnResult>, ActivityError> {
        lookup_completed_request(self.storage.as_ref(), input)
            .await
            .map_err(storage_error)
    }
    #[activity]
    pub async fn lookup_completed_content(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: LookupContentInput,
    ) -> Result<Option<TurnResult>, ActivityError> {
        self.require_multimodal_input()?;
        let stored = self
            .storage
            .read_request(&input.session_id, &input.request_id)
            .await
            .map_err(storage_error)?;
        completed_content(&stored, &input.content).map_err(storage_error)
    }
    #[activity]
    pub async fn change(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: ChangeInput,
    ) -> Result<StoredSession, ActivityError> {
        self.storage
            .change(&input.session_id, input.change)
            .await
            .map(StoredSession::without_event_journal)
            .map_err(storage_error)
    }
}

pub(super) fn storage_error(error: rusty_bot_session::StorageError) -> ActivityError {
    storage_failure(&error, false)
}

/// Unlike ordinary operations, an already-admitted settlement must stay pending
/// even when an operator has to repair the backend. Only the storage I/O retries.
pub(super) fn settlement_error(error: rusty_bot_session::StorageError) -> ActivityError {
    storage_failure(&error, true)
}

fn storage_failure(error: &rusty_bot_session::StorageError, settling: bool) -> ActivityError {
    use rusty_bot_session::{StorageError, StorageFailureKind};
    let kind = error.backend_kind();
    let name = match (kind, error) {
        (Some(StorageFailureKind::Transient), _) => "storage.transient",
        (Some(StorageFailureKind::UnknownCommit), _) => "storage.unknown_commit",
        (Some(_), _) => "storage.permanent",
        (_, StorageError::NotFound) => "storage.not_found",
        _ => "storage.rejected",
    };
    if settling {
        tracing::warn!(failure_type = name, "session settlement storage operation did not acknowledge");
    }
    // Driver/adapter messages can contain connection strings, SQL, or user data.
    ActivityError::application(
        temporalio_sdk::ApplicationFailure::builder("session storage operation failed")
            .type_name(name.to_owned())
            .non_retryable(!(error.retry_same_change() || settling && kind.is_some()))
            .build(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusty_bot_session::{MemorySessionStorage, SessionConfig};

    fn session() -> StoredSession {
        StoredSession::new(
            SessionConfig {
                id: "session".into(),
                model: "model".into(),
                namespace: "namespace".into(),
                task_queue: "queue".into(),
                idle_timeout_ms: 1_000,
                workspace: None,
                initial_history: ChatHistory::default(),
            },
            "workflow".into(),
        )
    }

    fn check_request(
        stored: &StoredSession,
        request: &TurnInput,
    ) -> Result<Option<TurnResult>, rusty_bot_session::StorageError> {
        completed_request(stored.request_turn(&request.request_id), request)
    }

    fn request(id: &str, text: &str) -> TurnInput {
        TurnInput {
            request_id: id.into(),
            text: text.into(),
        }
    }

    fn begin(stored: &mut StoredSession, id: &str, text: &str) {
        stored
            .apply(&SessionChange::Begin {
                run_id: "run".into(),
                request_id: id.into(),
                text: text.into(),
            })
            .unwrap();
    }

    #[test]
    fn completed_lookup_distinguishes_success_failure_conflict_pending_and_missing() {
        let mut stored = session();
        stored
            .apply(&SessionChange::Claim {
                run_id: "run".into(),
            })
            .unwrap();
        assert_eq!(
            check_request(&stored, &request("missing", "text")).unwrap(),
            None
        );
        begin(&mut stored, "success", "hello");
        assert_eq!(
            check_request(&stored, &request("success", "hello")).unwrap(),
            None
        );
        assert!(matches!(
            check_request(&stored, &request("success", "changed")),
            Err(rusty_bot_session::StorageError::Conflict(_))
        ));
        stored
            .apply(&SessionChange::Finish {
                run_id: "run".into(),
                turn_id: 1,
                result: Ok("answer".into()),
            })
            .unwrap();
        assert_eq!(
            check_request(&stored, &request("success", "hello")).unwrap(),
            Some(TurnResult::Completed("answer".into()))
        );
        assert!(matches!(
            check_request(&stored, &request("success", "changed")),
            Err(rusty_bot_session::StorageError::Conflict(_))
        ));
        begin(&mut stored, "failure", "fail");
        stored
            .apply(&SessionChange::Finish {
                run_id: "run".into(),
                turn_id: 2,
                result: Err("failed".into()),
            })
            .unwrap();
        assert_eq!(
            check_request(&stored, &request("failure", "fail")).unwrap(),
            Some(TurnResult::Rejected("failed".into()))
        );
        assert!(matches!(
            check_request(&stored, &request("failure", "changed")),
            Err(rusty_bot_session::StorageError::Conflict(_))
        ));
    }

    #[tokio::test]
    async fn lookup_helper_reads_without_claiming_or_mutating_on_hit_miss_or_conflict() {
        let storage = Arc::new(MemorySessionStorage::default());
        let mut stored = session();
        stored
            .apply(&SessionChange::Claim {
                run_id: "original-owner".into(),
            })
            .unwrap();
        stored
            .apply(&SessionChange::Begin {
                run_id: "original-owner".into(),
                request_id: "id".into(),
                text: "hello".into(),
            })
            .unwrap();
        stored
            .apply(&SessionChange::Finish {
                run_id: "original-owner".into(),
                turn_id: 1,
                result: Ok("answer".into()),
            })
            .unwrap();
        storage.create(stored.clone()).await.unwrap();
        let lookup = |id, text| LookupInput {
            session_id: "session".into(),
            request: request(id, text),
        };
        assert_eq!(
            lookup_completed_request(storage.as_ref(), lookup("id", "hello"))
                .await
                .unwrap(),
            Some(TurnResult::Completed("answer".into()))
        );
        assert_eq!(
            lookup_completed_request(storage.as_ref(), lookup("new", "hello"))
                .await
                .unwrap(),
            None
        );
        assert!(
            lookup_completed_request(storage.as_ref(), lookup("id", "different"))
                .await
                .is_err()
        );
        assert_eq!(storage.read("session").await.unwrap(), stored);
    }
}
