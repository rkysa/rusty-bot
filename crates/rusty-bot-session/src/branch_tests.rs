use super::*;

fn source() -> StoredSession {
    let mut session = StoredSession::new(
        SessionConfig {
            id: "parent".into(),
            model: "test-model".into(),
            namespace: "ns".into(),
            task_queue: "q".into(),
            idle_timeout_ms: 1_000,
            workspace: None,
            initial_history: ChatHistory {
                entries: vec![HistoryEntry::completed(
                    "rule",
                    ConversationMessage::system("keep this"),
                )],
                ..ChatHistory::default()
            },
        },
        "parent-workflow".into(),
    );
    session
        .apply(&SessionChange::Claim {
            run_id: "parent-run".into(),
        })
        .unwrap();
    session
}

fn begin(session: &mut StoredSession, run: &str, id: &str, text: &str) {
    session
        .apply(&SessionChange::Begin {
            run_id: run.into(),
            request_id: id.into(),
            text: text.into(),
        })
        .unwrap();
}

fn finish(session: &mut StoredSession, run: &str, id: u64, result: Result<String, String>) {
    session
        .apply(&SessionChange::Finish {
            run_id: run.into(),
            turn_id: id,
            result,
        })
        .unwrap();
}

#[test]
fn branch_preserves_completed_context_but_not_execution_state() {
    let mut parent = source();
    let run = "parent-run";
    begin(&mut parent, run, "same-id", "past question");
    parent
        .apply(&SessionChange::Draft {
            run_id: run.into(),
            turn_id: 1,
            sequence: 1,
            text: "discarded draft".into(),
        })
        .unwrap();
    finish(&mut parent, run, 1, Ok("past answer".into()));
    begin(&mut parent, run, "failed", "failed question");
    finish(&mut parent, run, 2, Err("failed turn".into()));
    begin(&mut parent, run, "third", "last inherited question");
    finish(&mut parent, run, 3, Ok("last inherited answer".into()));
    parent.discovered_tools = BTreeMap::from([("early".into(), 1), ("later".into(), 3)]);
    let expected = parent.generation_history().unwrap();
    begin(&mut parent, run, "pending", "parent pending question");
    parent.context = Some(ContextSettings::AutoCompact {
        budget: ContextBudget::new(10_000),
        keep_recent_turns: 1,
        compactor_revision: "test".into(),
    });
    parent.context_checkpoint = Some(ContextCheckpoint {
        through_turn_id: 1,
        summary: "parent projection".into(),
    });
    parent.multimodal_input = true;
    parent.tool_authorization =
        Some(ToolAuthorizationRevision::try_from("policy-v1".to_owned()).unwrap());
    parent.skill_catalog =
        Some(SkillCatalogRevision::try_from(format!("skills-v1-{}", "0".repeat(64))).unwrap());

    let mut branch = parent
        .clone()
        .into_branch("child".into(), "child-workflow".into(), 3)
        .unwrap();
    assert_ne!(parent.workflow_id, branch.workflow_id);
    assert_eq!(
        branch.branch,
        Some(SessionBranch {
            parent_session_id: "parent".into(),
            through_turn_id: 3
        })
    );
    assert_eq!(branch.generation_history().unwrap(), expected);
    assert_eq!(branch.history(), expected);
    assert_eq!(branch.discovered_tools, parent.discovered_tools);
    assert_eq!(
        branch.turns.iter().map(|turn| turn.id).collect::<Vec<_>>(),
        [1, 3]
    );
    assert_eq!(branch.config.initial_history, parent.config.initial_history);
    assert_eq!(branch.context, parent.context);
    assert_eq!(branch.skill_catalog, parent.skill_catalog);
    assert_eq!(branch.tool_authorization, parent.tool_authorization);
    assert!(branch.multimodal_input);
    assert!(branch.owner_run.is_none() && branch.retired_runs.is_empty() && !branch.closed);
    assert!(branch.context_checkpoint.is_none() && branch.adaptive_checkpoint.is_none());
    assert!(branch.turns[0].draft.is_empty());
    assert!(branch.event_journal.is_empty());
    assert!(branch.request_turn("same-id").is_none());

    let child_run = "child-run";
    branch
        .apply(&SessionChange::ClaimWithMultimodalInput {
            run_id: child_run.into(),
            tool_authorization: branch.tool_authorization.clone(),
            skill_catalog: branch.skill_catalog.clone(),
        })
        .unwrap();
    begin(&mut branch, child_run, "same-id", "new child question");
    assert_eq!(branch.request_turn("same-id").unwrap().id, 4);
    finish(&mut branch, child_run, 4, Ok("new child answer".into()));
    assert_eq!(branch.compaction_boundary(5), Some(3)); // inherited history remains compactable
    assert_eq!(parent.request_turn("same-id").unwrap().id, 1);
    assert!(parent.turns[3].result.is_none());

    let grandchild = branch
        .into_branch("grandchild".into(), "grandchild-workflow".into(), 1)
        .unwrap();
    assert_eq!(grandchild.branch.unwrap().parent_session_id, "child");
    assert_eq!(grandchild.turns.len(), 1);
    assert_eq!(
        grandchild.discovered_tools,
        BTreeMap::from([("early".into(), 1)])
    );
}

#[test]
fn rejects_invalid_branch_points_and_preserves_large_settled_transcripts() {
    let mut session = source();
    let run = "parent-run";
    begin(&mut session, run, "failed", "a");
    finish(&mut session, run, 1, Err("failure".into()));
    begin(&mut session, run, "pending", "b");
    assert!(matches!(
        session.clone().into_branch("child".into(), "c".into(), 0),
        Err(StorageError::NotFound)
    ));
    for invalid in [1, 2] {
        assert!(matches!(
            session
                .clone()
                .into_branch("child".into(), "c".into(), invalid),
            Err(StorageError::Conflict(_))
        ));
    }
    let large = "a".repeat(2 * 1024 * 1024);
    finish(&mut session, run, 2, Ok(large.clone()));
    let child = session
        .clone()
        .into_branch("child".into(), "c".into(), 2)
        .unwrap();
    assert_eq!(child.turns[0].result, Some(Ok(large)));
    assert!(session
        .clone()
        .into_branch("parent".into(), "c".into(), 2)
        .is_err());
    assert!(session
        .into_branch("child".into(), "parent-workflow".into(), 2)
        .is_err());
}

#[tokio::test]
async fn create_retries_never_replace_a_branch_or_adopt_an_unrelated_session() {
    let store = MemorySessionStorage::default();
    let mut parent = source();
    for (id, req) in [(1, "one"), (2, "two")] {
        begin(&mut parent, "parent-run", req, req);
        finish(&mut parent, "parent-run", id, Ok("answer".into()));
    }
    let branch = |workflow: &str, turn| {
        parent
            .clone()
            .into_branch("child".into(), workflow.into(), turn)
            .unwrap()
    };
    let (a, b) = tokio::join!(
        store.create(branch("first", 1)),
        store.create(branch("second", 1))
    );
    let a = a.unwrap();
    assert_eq!(a.workflow_id, b.unwrap().workflow_id);
    assert!(matches!(
        store.create(branch("wrong-cut", 2)).await,
        Err(StorageError::Conflict(_))
    ));
    assert!(matches!(
        store
            .create(StoredSession::new(a.config.clone(), "unrelated".into()))
            .await,
        Err(StorageError::Conflict(_))
    ));
    assert_eq!(store.read("child").await.unwrap(), a);
}
