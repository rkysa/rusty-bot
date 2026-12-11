use super::*;

fn stored() -> StoredSession {
    StoredSession::new(
        SessionConfig {
            id: "session".into(),
            model: "model".into(),
            namespace: "default".into(),
            task_queue: "queue".into(),
            idle_timeout_ms: 1_000,
            workspace: None,
            initial_history: ChatHistory::default(),
        },
        "workflow".into(),
    )
}

#[test]
fn legacy_wire_and_validated_revision_round_trip() {
    let original = stored();
    let wire = serde_json::to_value(&original).unwrap();
    assert!(wire.get("tool_authorization").is_none());
    assert_eq!(
        serde_json::from_value::<StoredSession>(wire.clone()).unwrap(),
        original
    );
    for invalid in ["".to_string(), "a b".into(), "π".into(), "a".repeat(129)] {
        assert!(ToolAuthorizationRevision::try_from(invalid.clone()).is_err());
        let mut malformed = wire.clone();
        malformed["tool_authorization"] = serde_json::json!(invalid);
        assert!(serde_json::from_value::<StoredSession>(malformed).is_err());
    }
    let mut protected = original;
    protected.tool_authorization = Some("account_1:permissions.v2".to_owned().try_into().unwrap());
    let wire = serde_json::to_value(&protected).unwrap();
    assert_eq!(wire["tool_authorization"], "account_1:permissions.v2");
    assert_eq!(
        serde_json::from_value::<StoredSession>(wire).unwrap(),
        protected
    );
}

#[tokio::test]
async fn protected_sessions_cannot_be_claimed_or_recreated_without_the_pinned_revision() {
    let storage = MemorySessionStorage::default();
    let mut protected = stored();
    let revision: ToolAuthorizationRevision = "policy:v1".to_owned().try_into().unwrap();
    let other: ToolAuthorizationRevision = "policy:v2".to_owned().try_into().unwrap();
    protected.tool_authorization = Some(revision.clone());
    storage.create(protected.clone()).await.unwrap();
    let claim = |run_id: &str, revision| SessionChange::ClaimWithToolAuthorization {
        run_id: run_id.into(),
        revision,
    };
    for change in [
        SessionChange::Claim {
            run_id: "old".into(),
        },
        claim("wrong", other.clone()),
    ] {
        assert!(matches!(
            storage.change("session", change).await,
            Err(StorageError::Conflict(_))
        ));
        assert_eq!(storage.read("session").await.unwrap(), protected);
    }
    assert!(matches!(
        storage.create(stored()).await,
        Err(StorageError::Conflict(_))
    ));
    let mut impostor = protected.clone();
    impostor.tool_authorization = Some(other);
    assert!(matches!(
        storage.create(impostor).await,
        Err(StorageError::Conflict(_))
    ));
    assert_eq!(storage.create(protected.clone()).await.unwrap(), protected);
    let claimed = storage
        .change("session", claim("authorized", revision.clone()))
        .await
        .unwrap();
    assert_eq!(claimed.owner_run.as_deref(), Some("authorized"));
    assert_eq!(
        storage
            .change("session", claim("authorized", revision.clone()))
            .await
            .unwrap(),
        claimed
    );
    assert!(storage
        .change(
            "session",
            SessionChange::Claim {
                run_id: "authorized".into()
            }
        )
        .await
        .is_err());
    assert_eq!(storage.read("session").await.unwrap(), claimed);
    let mut legacy = stored();
    assert!(legacy.apply(&claim("wrong", revision)).is_err());
    legacy
        .apply(&SessionChange::Claim {
            run_id: "legacy".into(),
        })
        .unwrap();
    assert_eq!(legacy.owner_run.as_deref(), Some("legacy"));
}
