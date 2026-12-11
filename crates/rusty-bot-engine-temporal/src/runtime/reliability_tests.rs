use super::*;
use decisions::Boundary;
use rusty_bot_session::{MemorySessionStorage, ReliabilityTurn, SessionConfig, StepPolicy};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};

fn session() -> StoredSession {
    let mut s = StoredSession::new(
        SessionConfig {
            id: "s".into(),
            model: "model".into(),
            namespace: "default".into(),
            task_queue: "q".into(),
            workspace: None,
            idle_timeout_ms: 30000,
            initial_history: Default::default(),
        },
        "wf".into(),
    );
    s.apply(&SessionChange::Claim {
        run_id: "run".into(),
    })
    .unwrap();
    s.runtime_revision = Some("agent-v3-test".into());
    s.apply(&SessionChange::Begin {
        run_id: "run".into(),
        request_id: "req".into(),
        text: "check the edited artifact".into(),
    })
    .unwrap();
    s
}
fn boundary<'a>(
    s: &'a StoredSession,
    store: &'a MemorySessionStorage,
    cancel: &'a CancellationToken,
) -> Boundary<'a> {
    Boundary {
        session: "s",
        workflow: "wf",
        store,
        turn: s.turns.last().unwrap(),
        cancel,
    }
}
fn receipt(id: &str, name: &str, rev: &str, executed: bool, success: bool) -> HistoryEntry {
    let mut e = HistoryEntry::completed(
        id,
        ConversationMessage::Tool {
            call_id: id.into(),
            name: name.into(),
            content: vec![
                ContentBlock::text("x".repeat(8192)),
                ContentBlock::text("verified!!!"),
            ],
            is_error: !success,
        },
    );
    e.metadata.insert(
        "rusty_bot.effect".into(),
        json!(if executed { "executed" } else { "not_executed" }),
    );
    e.metadata
        .insert("rusty_bot.success".into(), success.into());
    e.metadata.insert("rusty_bot.revision".into(), rev.into());
    e
}
#[tokio::test]
async fn verification_uses_current_revision_and_ordered_trusted_facts_not_prose() {
    let store = MemorySessionStorage::default();
    let cancel = CancellationToken::new();
    let mut s = session();
    let p = Reliability::default()
        .with_middleware(
            MiddlewareId::new("check", "1", "verify-edit", 1),
            Arc::new(RevisionVerifier {
                mutation_tool: "edit".into(),
                verification_tool: "verify".into(),
            }),
        )
        .unwrap();
    let candidate =
        HistoryEntry::completed("candidate", ConversationMessage::assistant("all verified"));
    let layer = &p.layers[0];
    let batches = vec![
        (
            vec![
                receipt("one", "edit", "r1", true, true),
                receipt("two", "verify", "r1", false, true),
            ],
            false,
        ),
        (vec![receipt("three", "verify", "r1", true, true)], true),
        (
            vec![
                receipt("four", "edit", "r2", true, true),
                receipt("five", "verify", "r1", true, true),
            ],
            false,
        ),
        (vec![receipt("six", "verify", "r2", true, true)], true),
        (vec![receipt("seven", "verify", "r2", true, false)], false),
    ];
    for (receipts, accepted) in batches {
        let b = boundary(&s, &store, &cancel);
        let c = b.context(layer, b.turn.working_set().unwrap());
        let next = layer
            .implementation
            .after_tools(&c, &receipts)
            .await
            .unwrap()
            .value
            .unwrap();
        s.turns[0]
            .durable
            .reliability
            .as_mut()
            .unwrap()
            .state
            .insert("check".into(), next);
        let decision = p
            .terminal(&boundary(&s, &store, &cancel), &candidate)
            .await
            .unwrap();
        assert_eq!(matches!(decision, Completion::Accept), accepted);
    }
}
struct Patch {
    id: &'static str,
    calls: AtomicUsize,
    invalid: bool,
}
#[async_trait::async_trait]
impl AgentMiddleware for Patch {
    async fn before_model(
        &self,
        c: &MiddlewareContext<'_>,
        prior: &str,
        visible: &BTreeSet<String>,
    ) -> Result<ModelPatch, HookError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let _ = c.history_page(Default::default()).await?;
        if self.invalid {
            assert!(prior.contains("first"));
            assert!(!visible.contains("write"));
            panic!("private diagnostic");
        }
        Ok(ModelPatch {
            context: Some(self.id.into()),
            tools: Some(["read".into()].into()),
        })
    }
}
#[tokio::test]
async fn advisory_panic_keeps_narrowed_tools_and_saved_step_skips_callbacks() {
    let store = MemorySessionStorage::default();
    let cancel = CancellationToken::new();
    let mut s = session();
    store.create(s.clone()).await.unwrap();
    let first = Arc::new(Patch {
        id: "first",
        calls: AtomicUsize::new(0),
        invalid: false,
    });
    let second = Arc::new(Patch {
        id: "broken",
        calls: AtomicUsize::new(0),
        invalid: true,
    });
    let p = Reliability::default()
        .with_middleware(MiddlewareId::new("one", "1", "a", 1), first.clone())
        .unwrap()
        .with_middleware(MiddlewareId::new("two", "1", "b", 1), second.clone())
        .unwrap();
    let input = ["read".into(), "write".into()].into();
    let message = s.turns[0].next_draft_id();
    let request = p
        .request(&boundary(&s, &store, &cancel), &message, input)
        .await
        .unwrap();
    assert_eq!(request.tools, BTreeSet::from(["read".into()]));
    assert_eq!(request.context, "first\n");
    assert_eq!(request.reports, ["two:before_model:ignored"]);
    s.turns[0]
        .durable
        .reliability
        .as_mut()
        .unwrap()
        .requests
        .insert(message.clone(), request.clone());
    let s = serde_json::from_value(serde_json::to_value(&s).unwrap()).unwrap();
    assert_eq!(
        p.request(&boundary(&s, &store, &cancel), &message, BTreeSet::new())
            .await
            .unwrap(),
        request
    );
    assert_eq!(
        (
            first.calls.load(Ordering::SeqCst),
            second.calls.load(Ordering::SeqCst)
        ),
        (1, 1)
    );
}
#[tokio::test]
async fn bounded_required_hook_and_cancel_fail_closed() {
    struct Wait;
    #[async_trait::async_trait]
    impl AgentMiddleware for Wait {
        async fn before_settle(
            &self,
            _: &MiddlewareContext<'_>,
            _: &HistoryEntry,
        ) -> Result<Completion, HookError> {
            std::future::pending().await
        }
    }
    let store = MemorySessionStorage::default();
    let cancel = CancellationToken::new();
    let s = session();
    let p = Reliability::new(RunLimits {
        hook_timeout_ms: 5,
        ..Default::default()
    })
    .with_middleware(MiddlewareId::new("gate", "1", "wait", 1), Arc::new(Wait))
    .unwrap();
    let candidate = HistoryEntry::completed("a", ConversationMessage::assistant("done"));
    assert_eq!(
        p.terminal(&boundary(&s, &store, &cancel), &candidate)
            .await
            .unwrap_err()
            .cause,
        Some(Cause::PolicyUnavailable)
    );
    cancel.cancel();
    assert_eq!(
        p.recovery(
            &boundary(&s, &store, &cancel),
            &ModelError::protocol("interrupted"),
            "primary",
            Recovery::RetryStream
        )
        .await,
        Recovery::Stop
    );
}
#[tokio::test]
async fn repair_is_text_only_and_each_repair_is_a_new_tools_disabled_step() {
    let store = MemorySessionStorage::default();
    let cancel = CancellationToken::new();
    let mut s = session();
    let mut candidate = HistoryEntry::completed("a", ConversationMessage::assistant("not JSON"));
    candidate.generation = Some(GenerationMetadata {
        finish_reason: Some(FinishReason::Stop),
        ..Default::default()
    });
    assert!(decisions::repairable(&candidate));
    for reason in [
        FinishReason::Length,
        FinishReason::Refusal,
        FinishReason::ToolCalls,
    ] {
        candidate.generation.as_mut().unwrap().finish_reason = Some(reason);
        assert!(!decisions::repairable(&candidate));
    }
    candidate.generation.as_mut().unwrap().finish_reason = Some(FinishReason::Stop);
    let r = &mut s.turns[0].durable.reliability.as_mut().unwrap();
    r.requests.insert(
        "a".into(),
        StepPolicy {
            tools: ["write".into()].into(),
            context: String::new(),
            state: Default::default(),
            reports: vec![],
            progress: None,
        },
    );
    r.revisions.push(rusty_bot_session::RevisionRequest {
        candidate,
        feedback: "correct the answer".into(),
        repair: true,
        plan: 0,
    });
    let id = s.turns[0].next_draft_id();
    assert_ne!(id, "a");
    let next = Reliability::default()
        .request(&boundary(&s, &store, &cancel), &id, ["write".into()].into())
        .await
        .unwrap();
    assert!(next.tools.is_empty());
}
#[tokio::test]
async fn fresh_call_id_does_not_reset_an_invalid_argument_correction() {
    let store = MemorySessionStorage::default();
    let cancel = CancellationToken::new();
    let policy = Reliability::default();
    let mut session = session();
    for i in 0..2 {
        let draft = session.turns[0].next_draft_id();
        let step = policy
            .request(
                &boundary(&session, &store, &cancel),
                &draft,
                ["read".into()].into(),
            )
            .await
            .unwrap();
        let turn = &mut session.turns[0];
        turn.durable
            .reliability
            .as_mut()
            .unwrap()
            .requests
            .insert(draft.clone(), step);
        let call = ToolInvocation {
            id: format!("call-{i}"),
            name: "read".into(),
            arguments: json!({}),
        };
        let plan = ConversationMessage::Assistant {
            content: vec![ContentBlock::ToolCall { call: call.clone() }],
        };
        turn.steps.push(HistoryEntry::completed(draft, plan));
        let mut denied = receipt(&call.id, "read", "", false, false);
        denied
            .metadata
            .insert("rusty_bot.invalid_arguments".into(), true.into());
        turn.steps.push(denied);
    }
    let draft = session.turns[0].next_draft_id();
    let error = policy
        .request(
            &boundary(&session, &store, &cancel),
            &draft,
            ["read".into()].into(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.cause, Some(Cause::InvalidArguments));
}

#[test]
fn failure_diagnostics_report_reserved_budget_and_unknown_effect_without_guessing_an_attempt() {
    let mut s = session();
    let t = &mut s.turns[0];
    let r = t.durable.reliability.as_mut().unwrap();
    r.reservations.insert("a".into(), 3);
    r.token_reservations.insert("a".into(), 80);
    t.durable.running.insert(4);
    let limits = RunLimits {
        wire_attempts: Some(4),
        token_budget: Some(100),
        ..Default::default()
    };
    let error = diagnostics::describe(
        ModelError::protocol("no receipt").with_cause(Cause::UncertainEffect),
        t,
        2,
        None,
        &limits,
    );
    let context = error.context.as_ref().unwrap();
    assert_eq!(
        (context.phase, context.effect, context.recovery),
        (
            FailurePhase::ToolExecution,
            EffectCertainty::Unknown,
            RecoveryDisposition::Reconcile
        )
    );
    assert_eq!(
        (context.turn_id, context.plan, context.slot),
        (t.id, 2, Some(4))
    );
    assert_eq!(
        (
            context.wire_attempt,
            context.remaining_wire_attempts,
            context.remaining_tokens
        ),
        (None, Some(1), Some(20))
    );
    assert_eq!(
        serde_json::from_value::<ModelError>(serde_json::to_value(&error).unwrap()).unwrap(),
        error
    );
}

#[test]
fn fallback_only_moves_forward_to_an_authorized_cause_and_pins_the_policy() {
    let target: Arc<dyn Provider> = Arc::new(crate::tests::FakeModel::default());
    let make = |cause| {
        Reliability::default()
            .with_fallback_for("first", "v1", target.clone(), 8192, [cause])
            .unwrap()
            .with_fallback_for(
                "second",
                "v1",
                target.clone(),
                4096,
                [FallbackCause::Connection, FallbackCause::RateLimit],
            )
            .unwrap()
    };
    let policy = make(FallbackCause::Server);
    assert_ne!(
        policy.fingerprint(),
        make(FallbackCause::Connection).fingerprint()
    );
    let error = |kind| ModelError::new(kind, "fixture", true);
    assert_eq!(
        policy.next_target(0, &error(ModelErrorKind::Server)),
        Some(1)
    );
    assert_eq!(
        policy.next_target(0, &error(ModelErrorKind::RateLimited)),
        Some(2)
    );
    assert_eq!(
        policy.next_target(1, &error(ModelErrorKind::Network)),
        Some(2)
    );
    assert_eq!(policy.next_target(2, &error(ModelErrorKind::Network)), None);
    for terminal in [
        error(ModelErrorKind::Auth),
        error(ModelErrorKind::Billing),
        ModelError::cancelled(),
        error(ModelErrorKind::Network).with_cause(Cause::MissingAcknowledgment),
        ModelError::interrupted_stream(),
    ] {
        assert_eq!(policy.next_target(0, &terminal), None);
    }
    let runtime = AgentRuntime::default().with_reliability(policy).unwrap();
    assert_eq!(
        runtime.longest_provider_timeout(Duration::from_secs(1)),
        Duration::from_secs(45)
    );
}

#[test]
fn stacks_pin_order_and_limit_configuration_and_legacy_turns_have_no_ledger() {
    struct Identity;
    #[async_trait::async_trait]
    impl AgentMiddleware for Identity {}
    let layer = |name| MiddlewareId::new(name, "1", "test", 1);
    let p = Reliability::default()
        .with_middleware(layer("a"), Arc::new(Identity))
        .unwrap();
    assert!(
        p.clone()
            .with_middleware(layer("a"), Arc::new(Identity))
            .is_err()
    );
    let ab = p.with_middleware(layer("b"), Arc::new(Identity)).unwrap();
    let ba = Reliability::default()
        .with_middleware(layer("b"), Arc::new(Identity))
        .unwrap()
        .with_middleware(layer("a"), Arc::new(Identity))
        .unwrap();
    assert_ne!(ab.fingerprint(), ba.fingerprint());
    let mut tighter = ab.clone();
    tighter.limits.model_steps = 1;
    assert_ne!(ab.fingerprint(), tighter.fingerprint());
    assert_eq!(ReliabilityTurn::default().reserved_tokens(), 0);
}
