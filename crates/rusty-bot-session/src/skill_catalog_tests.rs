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

fn revision(digit: &str) -> SkillCatalogRevision {
    format!("skills-v1-{}", digit.repeat(64))
        .try_into()
        .unwrap()
}

#[test]
fn revision_round_trips_and_legacy_documents_omit_it() {
    let mut session = stored();
    let legacy = serde_json::to_value(&session).unwrap();
    assert!(legacy.get("skill_catalog").is_none());
    assert_eq!(
        serde_json::from_value::<StoredSession>(legacy.clone()).unwrap(),
        session
    );
    for invalid in [
        "skills-v1-a".to_owned(),
        format!("skills-v3-{}", "a".repeat(64)),
        format!("skills-v2-{}", "A".repeat(64)),
    ] {
        let mut malformed = legacy.clone();
        malformed["skill_catalog"] = serde_json::json!(invalid);
        assert!(serde_json::from_value::<StoredSession>(malformed).is_err());
    }
    for prefix in ["skills-v1-", "skills-v2-"] {
        let pin = format!("{prefix}{}", "8".repeat(64));
        session.skill_catalog = Some(pin.clone().try_into().unwrap());
        let wire = serde_json::to_value(&session).unwrap();
        assert_eq!(wire["skill_catalog"], pin);
        assert_eq!(
            serde_json::from_value::<StoredSession>(wire).unwrap(),
            session
        );
    }
}

#[tokio::test]
async fn create_and_claim_require_the_pinned_catalog_and_authorizer() {
    let storage = MemorySessionStorage::default();
    let mut session = stored();
    let revision1 = revision("a");
    let auth: ToolAuthorizationRevision = "app-policy-1".to_owned().try_into().unwrap();
    session.skill_catalog = Some(revision1.clone());
    session.tool_authorization = Some(auth.clone());
    assert_eq!(storage.create(session.clone()).await.unwrap(), session);
    let claim = |catalog, policy| SessionChange::ClaimWithSkillCatalog {
        run_id: "run".into(),
        revision: catalog,
        tool_authorization: policy,
    };
    for change in [
        SessionChange::Claim {
            run_id: "run".into(),
        },
        SessionChange::ClaimWithToolAuthorization {
            run_id: "run".into(),
            revision: auth.clone(),
        },
        claim(revision("b"), Some(auth.clone())),
        claim(
            format!("skills-v2-{}", "a".repeat(64)).try_into().unwrap(),
            Some(auth.clone()),
        ),
        claim(revision1.clone(), None),
    ] {
        assert!(matches!(
            storage.change("session", change).await,
            Err(StorageError::Conflict(_))
        ));
        assert_eq!(storage.read("session").await.unwrap(), session);
    }
    for catalog in [None, Some(revision("b"))] {
        let mut other = session.clone();
        other.skill_catalog = catalog;
        assert!(matches!(
            storage.create(other).await,
            Err(StorageError::Conflict(_))
        ));
    }
    assert!(stored().apply(&claim(revision1.clone(), None)).is_err());
    let correct = claim(revision1, Some(auth));
    let claimed = storage.change("session", correct.clone()).await.unwrap();
    assert_eq!(claimed.owner_run.as_deref(), Some("run"));
    assert_eq!(storage.change("session", correct).await.unwrap(), claimed);
}
