use super::*;
use rusty_bot_messages::{GenerationMetadata, ReplayState};
use serde::Deserialize;
use serde_json::json;

fn entry(text: &str) -> HistoryEntry {
    HistoryEntry::completed("answer", ConversationMessage::assistant(text))
}
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Answer {
    answer: u32,
}

#[test]
fn text_is_exact_and_parser_is_reusable() {
    let p = TextOutputParser::new();
    assert_eq!(p.parse("  hello\n").unwrap(), "  hello\n");
    assert_eq!(p.parse("").unwrap(), "");
    assert_eq!(p.parse_response(&entry("世界")).unwrap(), "世界");
}

#[test]
fn json_accepts_only_complete_json_with_whitespace() {
    let p = JsonOutputParser::new();
    assert_eq!(
        p.parse(" \n{\"answer\":42}\t").unwrap(),
        json!({"answer":42})
    );
    for bad in [
        "```json\n{}\n```",
        "prefix {}",
        "{} suffix",
        "{\"answer\":42",
        "[1,",
        "",
        "{\"a\":1,}",
        "{} {}",
    ] {
        assert_eq!(p.parse(bad), Err(ParseError::InvalidJson), "{bad}");
    }
    for valid in ["[]", "null", "true", "42", "\"hello\""] {
        assert!(p.parse(valid).is_ok());
    }
}

#[test]
fn typed_json_distinguishes_syntax_schema_and_type_errors() {
    let p = TypedJsonOutputParser::<Answer>::new();
    assert_eq!(p.parse(r#"{"answer":42}"#).unwrap(), Answer { answer: 42 });
    assert!(matches!(p.parse("{"), Err(ParseError::InvalidJson)));
    assert!(matches!(
        p.parse(r#"{"answer":"42"}"#),
        Err(ParseError::TypeMismatch)
    ));
    assert!(matches!(
        p.parse(r#"{"answer":-1}"#),
        Err(ParseError::TypeMismatch)
    ));
    assert!(matches!(
        p.parse(r#"{"answer":42,"extra":true}"#),
        Err(ParseError::TypeMismatch)
    ));
    let schema = json!({"type":"object","properties":{"answer":{"type":"integer","maximum":10}},"required":["answer"]});
    let p = p.with_schema(&schema).unwrap();
    assert!(matches!(
        p.parse(r#"{"answer":42}"#),
        Err(ParseError::SchemaMismatch)
    ));
    assert_eq!(
        p.parse_response(&entry(r#"{"answer":7}"#)).unwrap(),
        Answer { answer: 7 }
    );
}

#[test]
fn typed_json_preserves_128_bit_integer_precision() {
    let unsigned = TypedJsonOutputParser::<u128>::new();
    let signed = TypedJsonOutputParser::<i128>::new();
    assert_eq!(unsigned.parse(&u128::MAX.to_string()).unwrap(), u128::MAX);
    assert_eq!(signed.parse(&i128::MIN.to_string()).unwrap(), i128::MIN);
    assert_eq!(
        unsigned.parse("18446744073709551616").unwrap(),
        18446744073709551616
    );
}

#[test]
fn schema_is_not_mutated_and_internal_refs_work() {
    let schema = json!({"$defs":{"answer":{"type":"integer"}},"$ref":"#/$defs/answer"});
    let original = schema.clone();
    let p = JsonOutputParser::new().with_schema(&schema).unwrap();
    assert_eq!(schema, original);
    assert_eq!(p.parse("42").unwrap(), json!(42));
    assert_eq!(p.parse("false"), Err(ParseError::SchemaMismatch));
    assert_eq!(
        JsonOutputParser::new()
            .with_schema(&json!(false))
            .unwrap()
            .parse("null"),
        Err(ParseError::SchemaMismatch)
    );
}

#[test]
fn invalid_and_external_schemas_are_refused_without_io() {
    for schema in [
        json!({"type":"not-a-type"}),
        json!({"$ref":"https://example.invalid/schema"}),
        json!({"$ref":"file:///should-not-be-read"}),
    ] {
        assert!(matches!(
            JsonOutputParser::new().with_schema(&schema),
            Err(ParseError::InvalidSchema)
        ));
    }
    assert!(matches!(
        JsonOutputParser::new().with_schema(&json!({"description":"x".repeat(MAX_SCHEMA_BYTES)})),
        Err(ParseError::SchemaTooLarge)
    ));
}

#[test]
fn byte_limits_are_exact_and_utf8_aware() {
    let text = TextOutputParser::new().with_max_input_bytes(4).unwrap();
    assert_eq!(text.parse("éé").unwrap(), "éé");
    assert_eq!(text.parse("ééx"), Err(ParseError::InputTooLarge));
    let json = JsonOutputParser::new().with_max_input_bytes(4).unwrap();
    assert_eq!(json.parse("null").unwrap(), Value::Null);
    assert_eq!(json.parse(" null"), Err(ParseError::InputTooLarge));
    assert!(matches!(
        TypedJsonOutputParser::<Answer>::new().with_max_input_bytes(0),
        Err(ParseError::InvalidLimit)
    ));
}

#[test]
fn cumulative_message_limit_applies_before_concatenation() {
    let mut e = entry("ab");
    e.message = ConversationMessage::Assistant {
        content: vec![ContentBlock::text("ab"), ContentBlock::text("cd")],
    };
    let p = TextOutputParser::new().with_max_input_bytes(4).unwrap();
    assert_eq!(p.parse_response(&e).unwrap(), "abcd");
    assert_eq!(
        p.with_max_input_bytes(3).unwrap().parse_response(&e),
        Err(ParseError::InputTooLarge)
    );
}

#[test]
fn only_final_successful_responses_are_accepted() {
    let p = JsonOutputParser::new();
    let mut e = entry("{}");
    for status in [MessageStatus::Generating, MessageStatus::Failed] {
        e.status = status;
        assert_eq!(p.parse_response(&e), Err(ParseError::IncompleteResponse));
    }
    e.status = MessageStatus::Completed;
    e.failure = Some("secret failure".into());
    assert_eq!(p.parse_response(&e), Err(ParseError::IncompleteResponse));
    e.failure = None;
    for finish in [
        FinishReason::Length,
        FinishReason::ToolCalls,
        FinishReason::Aborted,
        FinishReason::Error,
        FinishReason::Other,
    ] {
        e.generation = Some(GenerationMetadata {
            finish_reason: Some(finish),
            ..Default::default()
        });
        assert_eq!(p.parse_response(&e), Err(ParseError::IncompleteResponse));
    }
    e.generation = Some(GenerationMetadata {
        finish_reason: Some(FinishReason::Stop),
        ..Default::default()
    });
    assert_eq!(p.parse_response(&e).unwrap(), json!({}));
}

#[test]
fn refusal_is_not_a_json_or_text_answer() {
    let p = TextOutputParser::new();
    let mut e = entry("not an answer");
    e.generation = Some(GenerationMetadata {
        finish_reason: Some(FinishReason::Refusal),
        ..Default::default()
    });
    assert_eq!(p.parse_response(&e), Err(ParseError::Refusal));
    e.generation = None;
    e.message = ConversationMessage::Assistant {
        content: vec![ContentBlock::Refusal {
            text: "private refusal".into(),
        }],
    };
    assert_eq!(p.parse_response(&e), Err(ParseError::Refusal));
}

#[test]
fn visible_text_ignores_reasoning_and_replay_without_mutation() {
    let mut e = entry("{}");
    e.message = ConversationMessage::Assistant {
        content: vec![
            ContentBlock::Reasoning {
                text: "secret reasoning".into(),
            },
            ContentBlock::Annotated {
                id: Some("block".into()),
                block: Box::new(ContentBlock::text("{}")),
                annotations: vec![],
                replay: vec![],
            },
            ContentBlock::Replay {
                state: ReplayState {
                    provider: "test".into(),
                    model: None,
                    format: "test".into(),
                    version: 1,
                    payload: json!({"secret":"opaque"}),
                    required_for_replay: true,
                },
            },
        ],
    };
    let original = e.clone();
    assert_eq!(
        JsonOutputParser::new().parse_response(&e).unwrap(),
        json!({})
    );
    assert_eq!(e, original);
}

#[test]
fn non_text_outputs_are_not_silently_dropped() {
    for block in [
        ContentBlock::Json { value: json!({}) },
        ContentBlock::ToolCall {
            call: rusty_bot_messages::ToolInvocation {
                id: "call".into(),
                name: "tool".into(),
                arguments: json!({}),
            },
        },
        ContentBlock::Extension {
            namespace: "test".into(),
            kind: "special".into(),
            value: Value::Null,
        },
    ] {
        let mut e = entry("hello");
        e.message = ConversationMessage::Assistant {
            content: vec![ContentBlock::text("hello"), block],
        };
        assert_eq!(
            TextOutputParser::new().parse_response(&e),
            Err(ParseError::UnsupportedContent)
        );
    }
}

#[test]
fn wrong_roles_missing_text_and_invalid_identity_are_errors() {
    let p = TextOutputParser::new();
    assert_eq!(
        p.parse_response(&HistoryEntry::completed(
            "id",
            ConversationMessage::user("hello")
        )),
        Err(ParseError::InvalidResponse)
    );
    let mut e = entry("");
    assert_eq!(p.parse_response(&e).unwrap(), "");
    e.id.clear();
    assert_eq!(p.parse_response(&e), Err(ParseError::InvalidResponse));
    e = entry("unused");
    e.message = ConversationMessage::Assistant {
        content: vec![ContentBlock::Reasoning {
            text: "private".into(),
        }],
    };
    assert_eq!(p.parse_response(&e), Err(ParseError::MissingText));
}

#[test]
fn nested_wrappers_are_refused_without_recursive_projection() {
    let mut e = entry("hello");
    let wrap = |block| ContentBlock::Annotated {
        id: None,
        block: Box::new(block),
        annotations: vec![],
        replay: vec![],
    };
    e.message = ConversationMessage::Assistant {
        content: vec![wrap(wrap(ContentBlock::text("hello")))],
    };
    assert_eq!(
        TextOutputParser::new().parse_response(&e),
        Err(ParseError::UnsupportedContent)
    );
}

#[test]
fn errors_and_parser_debug_do_not_disclose_response_or_schema() {
    let secret = "sensitive-example-value";
    let p = TypedJsonOutputParser::<Answer>::new();
    let err = p.parse(&format!(r#"{{"answer":"{secret}"}}"#)).unwrap_err();
    assert!(!format!("{err} {err:?}").contains(secret));
    let p = JsonOutputParser::new()
        .with_schema(&json!({"const":secret}))
        .unwrap();
    assert!(!format!("{p:?}").contains(secret));
    let borrowed = &p as &dyn OutputParser<Output = Value>;
    assert_eq!(borrowed.parse("null"), Err(ParseError::SchemaMismatch));
}
