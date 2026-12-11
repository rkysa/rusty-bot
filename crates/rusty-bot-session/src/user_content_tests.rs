use super::*;
use serde_json::json;

fn inline(data: &str) -> ContentBlock {
    ContentBlock::Image {
        source: MediaSource::Inline {
            mime_type: "image/png".into(),
            base64: data.into(),
        },
    }
}

fn remote(url: &str) -> ContentBlock {
    ContentBlock::Image {
        source: MediaSource::Url {
            mime_type: "image/png".into(),
            url: url.into(),
        },
    }
}

fn content(blocks: Vec<ContentBlock>) -> UserContent {
    UserContent::new(blocks).unwrap()
}

fn session(enabled: bool) -> StoredSession {
    let mut stored = StoredSession::new(
        SessionConfig {
            id: "session".into(),
            model: "model".into(),
            namespace: "default".into(),
            task_queue: "queue".into(),
            idle_timeout_ms: 30_000,
            workspace: None,
            initial_history: ChatHistory::default(),
        },
        "workflow".into(),
    );
    stored.multimodal_input = enabled;
    stored
}

fn claim(stored: &StoredSession, run_id: &str) -> SessionChange {
    SessionChange::ClaimWithMultimodalInput {
        run_id: run_id.into(),
        tool_authorization: stored.tool_authorization.clone(),
        skill_catalog: stored.skill_catalog.clone(),
    }
}

fn begin(id: &str, input: &UserContent) -> SessionChange {
    SessionChange::BeginContent {
        run_id: "run".into(),
        request_id: id.into(),
        content: input.clone(),
    }
}

fn plain(id: &str, text: &str) -> SessionChange {
    SessionChange::Begin {
        run_id: "run".into(),
        request_id: id.into(),
        text: text.into(),
    }
}

fn finish(turn_id: u64, result: Result<String, String>) -> SessionChange {
    SessionChange::Finish {
        run_id: "run".into(),
        turn_id,
        result,
    }
}

#[test]
fn bounds_count_escaped_json_bytes_and_are_enforced_by_serde() {
    use UserContentError as E;
    let json_overhead = serde_json::to_vec(&vec![ContentBlock::text("")])
        .unwrap()
        .len();
    let exact = vec![ContentBlock::text(
        "a".repeat(MAX_USER_CONTENT_BYTES - json_overhead),
    )];
    let accepted = content(exact);
    let serialized = serde_json::to_vec(&accepted).unwrap();
    assert_eq!(serialized.len(), MAX_USER_CONTENT_BYTES);
    assert_eq!(
        serde_json::from_slice::<UserContent>(&serialized).unwrap(),
        accepted
    );

    let escaped = vec![ContentBlock::text("\"".repeat(MAX_USER_CONTENT_BYTES / 2))];
    assert_eq!(UserContent::new(escaped.clone()), Err(E::TooLarge));
    let staged = serde_json::from_value::<UserContent>(json!(escaped)).unwrap();
    assert!(!staged.fits_direct());
    assert_eq!(UserContent::new(vec![]), Err(E::Empty));
    assert_eq!(
        UserContent::new(vec![ContentBlock::text("\n \t")]),
        Err(E::Empty)
    );
    let blocks = [vec![ContentBlock::text("x"); 32], vec![inline("eA=="); 8]].concat();
    let accepted = content(blocks.clone());
    assert_eq!(accepted.into_blocks(), blocks);
    assert!(valid_content_request_id(
        &"x".repeat(MAX_USER_CONTENT_REQUEST_ID_BYTES)
    ));
    assert!(!valid_content_request_id(
        &"x".repeat(MAX_USER_CONTENT_REQUEST_ID_BYTES + 1)
    ));
    assert!(!valid_content_request_id(" \t"));
}

#[test]
fn media_envelope_is_scoped_and_does_not_reveal_sources_in_debug() {
    use UserContentError as E;
    let signed = "https://images.example.test/f.png?signature=private";
    let accepted = content(vec![remote(signed), inline("aW5saW5lLW9ubHk=")]);
    assert_eq!(accepted.display_text(), "[Image attachment]");
    let debug = format!("{accepted:?}");
    assert!(!debug.contains("private"));
    assert!(!debug.contains("aW5saW5l"));
    for url in [
        "http://images.example.test/f.png",
        "https:///images.example.test/f.png",
        "https://@images.example.test/f.png",
        "https://a:b@images.example.test/f.png",
        "https://images.example.test/f.png#fragment",
        "https://images.example.test/f\n.png",
        "https://images.example.test\\f.png",
        "data:image/png;base64,eA==",
    ] {
        assert_eq!(UserContent::new(vec![remote(url)]), Err(E::InvalidImage));
    }
    assert_eq!(
        UserContent::new(vec![remote(&format!("{signed}{}", "x".repeat(4096)))]),
        Err(E::InvalidImage)
    );
    assert_eq!(UserContent::new(vec![inline("")]), Err(E::InvalidImage));
    assert_eq!(
        UserContent::new(vec![ContentBlock::Image {
            source: MediaSource::Reference {
                mime_type: "image/png".into(),
                key: "private/file".into()
            }
        }]),
        Err(E::Unsupported)
    );
    assert_eq!(
        UserContent::new(vec![ContentBlock::Json {
            value: json!({"source":"app"})
        }]),
        Err(E::Unsupported)
    );
    // RGB (or even valid base64) is not checked here. The provider owns decoding.
    assert!(UserContent::new(vec![inline("verify-in-provider")]).is_ok());
}

#[test]
fn dedup_uses_complete_ordered_blocks_and_never_display_text() {
    let mut stored = session(true);
    stored.apply(&claim(&stored, "run")).unwrap();
    let image = inline("ZXhhY3QtbWVkaWE=");
    let original = content(vec![ContentBlock::text("look"), image.clone()]);
    let moved = content(vec![image, ContentBlock::text("look")]);
    let different = content(vec![ContentBlock::text("look"), inline("b3RoZXI=")]);
    let input = begin("one", &original);
    stored.apply(&input).unwrap();
    let before = serde_json::to_value(&stored).unwrap();
    for conflict in [
        begin("one", &moved),
        begin("one", &different),
        plain("one", "look"),
    ] {
        assert!(matches!(
            stored.apply(&conflict),
            Err(StorageError::Conflict(_))
        ));
    }
    stored.apply(&input).unwrap();
    assert_eq!(serde_json::to_value(&stored).unwrap(), before);
    assert!(stored.generation_history().unwrap().entries.is_empty());
    assert_eq!(
        stored.turn_prefix(1).unwrap().entries[0].message.content(),
        original.blocks()
    );

    stored.apply(&finish(1, Ok("answer".into()))).unwrap();
    let settled = serde_json::to_value(&stored).unwrap();
    let mut restored: StoredSession = serde_json::from_value(settled.clone()).unwrap();
    restored.apply(&input).unwrap();
    assert!(restored.apply(&plain("one", "look")).is_err());
    assert_eq!(serde_json::to_value(&restored).unwrap(), settled);
    for history in [restored.history(), restored.generation_history().unwrap()] {
        assert_eq!(history.entries[0].message.content(), original.blocks());
    }
    assert_eq!(
        restored.snapshot().messages[0].message,
        ChatMessage::User("look".into())
    );
    assert!(restored.try_completed_context().is_err());
    assert!(restored.completed_context().is_empty());
    let events = serde_json::to_string(&restored.events(None, 64).unwrap()).unwrap();
    assert!(events.contains("look"));
    assert!(!events.contains("ZXhhY3QtbWVkaWE="));
}

#[test]
fn one_text_block_can_retry_a_plain_turn_but_a_split_message_cannot() {
    let mut stored = session(true);
    stored.apply(&claim(&stored, "run")).unwrap();
    let same = content(vec![ContentBlock::text("hello")]);
    let split = content(vec![ContentBlock::text("hel"), ContentBlock::text("lo")]);
    stored.apply(&plain("legacy-api", "hello")).unwrap();
    stored.apply(&begin("legacy-api", &same)).unwrap();
    assert!(stored.apply(&begin("legacy-api", &split)).is_err());
    stored
        .apply(&finish(1, Err("not completed".into())))
        .unwrap();
    stored.apply(&begin("rich-api", &same)).unwrap();
    stored.apply(&plain("rich-api", "hello")).unwrap();
    assert!(stored.apply(&begin("rich-api", &split)).is_err());
    assert_eq!(stored.turns.len(), 2);
    assert!(stored
        .turn_prefix(2)
        .unwrap()
        .entries
        .iter()
        .all(|entry| entry.turn_id == Some(2)));
}

#[tokio::test]
async fn mode_is_immutable_and_claim_checks_other_pins_without_a_downgrade() {
    let legacy = session(false);
    let encoded = serde_json::to_value(&legacy).unwrap();
    assert!(encoded.get("multimodal_input").is_none());
    let mut decoded: StoredSession = serde_json::from_value(encoded).unwrap();
    decoded
        .apply(&SessionChange::Claim {
            run_id: "run".into(),
        })
        .unwrap();
    let attempt = begin("one", &content(vec![inline("eA==")]));
    assert!(decoded.apply(&attempt).is_err());
    assert!(decoded.turns.is_empty());
    assert!(decoded.apply(&claim(&decoded, "new")).is_err());

    let store = MemorySessionStorage::default();
    let mut rich = session(true);
    assert!(!rich.same_config(&legacy));
    rich.tool_authorization =
        Some(ToolAuthorizationRevision::try_from("policy-v1".to_owned()).unwrap());
    rich.skill_catalog =
        Some(SkillCatalogRevision::try_from(format!("skills-v1-{}", "a".repeat(64))).unwrap());
    store.create(rich.clone()).await.unwrap();
    let mut mismatched_mode = rich.clone();
    mismatched_mode.multimodal_input = false;
    assert!(store.create(mismatched_mode).await.is_err());
    for wrong in [
        SessionChange::Claim {
            run_id: "run".into(),
        },
        SessionChange::ClaimWithSkillCatalog {
            run_id: "run".into(),
            revision: rich.skill_catalog.clone().unwrap(),
            tool_authorization: rich.tool_authorization.clone(),
        },
        SessionChange::ClaimWithMultimodalInput {
            run_id: "run".into(),
            tool_authorization: None,
            skill_catalog: rich.skill_catalog.clone(),
        },
        SessionChange::ClaimWithMultimodalInput {
            run_id: "run".into(),
            tool_authorization: rich.tool_authorization.clone(),
            skill_catalog: None,
        },
    ] {
        assert!(store.change("session", wrong).await.is_err());
    }
    assert!(store.read("session").await.unwrap().owner_run.is_none());
    store.change("session", claim(&rich, "run")).await.unwrap();
    store.change("session", attempt.clone()).await.unwrap();
    let current = store.change("session", claim(&rich, "new")).await.unwrap();
    assert!(store.change("session", attempt).await.is_err());
    assert!(matches!(current.turns[0].result, Some(Err(_))));
    assert!(current.generation_history().unwrap().entries.is_empty());
    assert!(matches!(
        current.history().entries[0].message.content(),
        [ContentBlock::Image { .. }]
    ));
}
