//! Bounded production-shape probe; see docs/benchmarks/long-sessions.md.
use super::*;
use futures::TryStreamExt;
use rusty_bot_postgres::PgSessionStorage;
use rusty_bot_providers::{DiscoveryRequest, ModelPage, ToolSpec};
use rusty_bot_session::{
    LatestSession, ModelTranscript, RequestTurn, SessionChangeSummary, StorageResult,
};
use serde_json::{Value, json};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions, PgSslMode};
use std::{
    collections::BTreeMap,
    sync::Mutex,
    sync::atomic::{AtomicUsize, Ordering},
    time::Instant,
};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, Url, WorkflowDescribeOptions,
    WorkflowExecutionInfo, WorkflowFetchHistoryOptions, WorkflowHandle,
};
use temporalio_common::protos::temporal::api::{
    common::v1::Payloads, history::v1::history_event::Attributes, update::v1::outcome,
};

const TURNS: u64 = 240;
const TOOL_EVERY: u64 = 30;
const TOOL_BYTES: usize = 96 * 1024;
const BLOB_LIMIT: usize = 2 * 1024 * 1024;
const TURNS_PER_RUN: u64 = 10;
const REPLY: &str = "Synthetic turn completed.";

struct ProbeProvider {
    calls: Arc<AtomicUsize>,
    first_turn_only: bool,
    off: bool,
    tool_bytes: usize,
}

#[async_trait::async_trait]
impl Provider for ProbeProvider {
    fn operation_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
    }

    fn build_request(&self, request: &GenerationRequest) -> Result<Value, ModelError> {
        Ok(json!({"model": "probe", "messages": request.history.entries, "tools": request.tools}))
    }

    async fn list_models(
        &self,
        _: DiscoveryRequest,
        _: CancellationToken,
    ) -> Result<ModelPage, ModelError> {
        Err(ModelError::unsupported("probe has no remote service"))
    }

    async fn stream(
        &self,
        request: &GenerationRequest,
        events: tokio::sync::mpsc::Sender<MessageStreamEvent>,
        _: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        // Use the canonical step identity, not the presence of the tool result in
        // the model projection: Adaptive may already have summarized that result.
        let parts: Vec<_> = request.message_id.split(':').collect();
        let ["turn", turn, "step", step] = parts.as_slice() else {
            panic!("unexpected synthetic step ID: {}", request.message_id);
        };
        let turn: u64 = turn.parse().unwrap();
        let use_tool = if self.first_turn_only {
            turn == 1
        } else {
            turn.is_multiple_of(TOOL_EVERY)
        };
        if self.off && use_tool && *step == "2" {
            let entry = request.history.entries.last().unwrap();
            assert!(
                matches!(&entry.message, ConversationMessage::Tool { call_id, name, is_error: false, .. }
                if call_id == &format!("probe-{turn}") && name == "ping")
            );
            assert_eq!(
                entry.message.text_only().unwrap(),
                evidence(turn, self.tool_bytes)
            );
        }
        let message = if *step == "0" && use_tool {
            ConversationMessage::Assistant {
                content: vec![ContentBlock::ToolCall {
                    call: ToolInvocation {
                        id: format!("probe-{turn}"),
                        name: "ping".into(),
                        arguments: json!({}),
                    },
                }],
            }
        } else {
            ConversationMessage::assistant(REPLY)
        };
        let response = HistoryEntry::completed(&request.message_id, message);
        // Only emit the terminal event (no draft delta traffic in this baseline).
        test_support::send_event(&events, &request.message_id, 1, MessageStreamPayload::Start)
            .await;
        test_support::send_event(
            &events,
            &request.message_id,
            2,
            MessageStreamPayload::Completed {
                response: Box::new(response.clone()),
            },
        )
        .await;
        Ok(response)
    }
}

struct ProbeTool {
    executions: Arc<Mutex<Vec<u64>>>,
    bytes: usize,
}

#[async_trait::async_trait]
impl Tool for ProbeTool {
    fn spec(&self) -> ToolSpec {
        PingTool.spec()
    }

    async fn execute(&self, _: Value, context: &ToolContext) -> Result<ToolOutput, ToolError> {
        self.executions.lock().unwrap().push(context.turn_id);
        Ok(ToolOutput {
            content: vec![ContentBlock::text(evidence(context.turn_id, self.bytes))],
            details: None,
            is_error: false,
        })
    }
}

fn evidence(turn: u64, bytes: usize) -> String {
    // Exact-length synthetic ASCII that doesn't collapse to a handful of TOAST
    // bytes like a repeated character and doesn't expand under JSON escaping.
    let mut state = turn.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (0..bytes)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            char::from(b'a' + (state % 26) as u8)
        })
        .collect()
}

struct ProbeCompactor(Arc<AtomicUsize>);

#[async_trait::async_trait]
impl Compactor for ProbeCompactor {
    fn revision(&self) -> &str {
        "local-load-probe-v1"
    }

    async fn compact(
        &self,
        _: CompactionInput<'_>,
        _: CancellationToken,
    ) -> Result<String, ModelError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok("Earlier synthetic turns and tool results were recorded.".into())
    }
}

struct TimedStorage {
    inner: PgSessionStorage,
    finish_samples: Mutex<Vec<(u64, Duration)>>,
}

#[async_trait::async_trait]
impl SessionStorage for TimedStorage {
    async fn create(&self, session: StoredSession) -> StorageResult<StoredSession> {
        self.inner.create(session).await
    }
    async fn read(&self, id: &str) -> StorageResult<StoredSession> {
        self.inner.read(id).await
    }
    async fn change(&self, id: &str, change: SessionChange) -> StorageResult<StoredSession> {
        self.inner.change(id, change).await
    }
    async fn read_latest(&self, id: &str) -> StorageResult<LatestSession> {
        self.inner.read_latest(id).await
    }
    async fn read_request(&self, id: &str, request_id: &str) -> StorageResult<RequestTurn> {
        self.inner.read_request(id, request_id).await
    }
    async fn read_model_transcript(&self, id: &str) -> StorageResult<ModelTranscript> {
        self.inner.read_model_transcript(id).await
    }
    async fn has_prior_tool_call(
        &self,
        id: &str,
        turn_id: u64,
        candidate: &HistoryEntry,
    ) -> StorageResult<bool> {
        self.inner.has_prior_tool_call(id, turn_id, candidate).await
    }
    async fn claim_model(
        &self,
        id: &str,
        context: Option<&ContextSettings>,
        claim: SessionChange,
    ) -> StorageResult<String> {
        self.inner.claim_model(id, context, claim).await
    }
    async fn history_page(
        &self,
        id: &str,
        workflow_id: &str,
        options: SessionHistoryOptions,
    ) -> Result<SessionHistoryPage, SessionHistoryPageError> {
        self.inner.history_page(id, workflow_id, options).await
    }
    async fn change_summary(
        &self,
        id: &str,
        change: SessionChange,
    ) -> StorageResult<SessionChangeSummary> {
        let turn = if let SessionChange::FinishResponse { turn_id, .. } = &change {
            Some(*turn_id)
        } else {
            None
        };
        let start = Instant::now();
        let result = self.inner.change_summary(id, change).await;
        if let Some(turn) = turn.filter(|_| result.is_ok()) {
            self.finish_samples
                .lock()
                .unwrap()
                .push((turn, start.elapsed()));
        }
        result
    }
}

struct Fixtures {
    pool: PgPool,
    client: Client,
    address: String,
    incremental: bool,
}

impl Fixtures {
    fn adapter(&self) -> PgSessionStorage {
        let storage = PgSessionStorage::new(self.pool.clone());
        if self.incremental {
            storage.with_incremental_turns()
        } else {
            storage
        }
    }

    fn layout(&self) -> &'static str {
        if self.incremental {
            "per-turn"
        } else {
            "document"
        }
    }
    async fn connect() -> Self {
        let address = std::env::var("RUSTY_LOAD_TEMPORAL_ADDRESS")
            .expect("set disposable Temporal fixture address");
        let url = Url::parse(&address).expect("valid loopback URL");
        assert!(
            url.scheme() == "http"
                && url.host_str() == Some("127.0.0.1")
                && url.port().is_some()
                && url.path() == "/"
                && url.query().is_none()
                && url.fragment().is_none()
                && url.username().is_empty()
                && url.password().is_none(),
            "Temporal must be a dedicated loopback server"
        );
        let pg: PgConnectOptions = std::env::var("RUSTY_LOAD_PG_URL")
            .expect("set disposable PostgreSQL fixture URL")
            .parse()
            .unwrap();
        assert!(
            pg.get_host() == "127.0.0.1"
                && pg.get_socket().is_none()
                && pg.get_database() == Some("rusty_long_session"),
            "PostgreSQL must be a dedicated loopback database"
        );
        let pool = PgPoolOptions::new()
            .max_connections(3)
            .connect_with(pg.ssl_mode(PgSslMode::Disable))
            .await
            .unwrap();
        // Refuse an ordinary database even if it happens to match the configured name.
        let fixture: Option<String> =
            sqlx::query_scalar("SELECT current_setting('rusty_bot.disposable_load_probe', true)")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            fixture.as_deref(),
            Some("on"),
            "expected dedicated throwaway cluster marker"
        );
        let incremental = std::env::var_os("RUSTY_LOAD_INCREMENTAL").is_some();
        let storage = PgSessionStorage::new(pool.clone());
        if incremental {
            storage.with_incremental_turns()
        } else {
            storage
        }
        .migrate()
        .await
        .unwrap();
        let connection = Connection::connect(ConnectionOptions::new(url).build())
            .await
            .unwrap();
        let client = Client::new(connection, ClientOptions::new("default").build()).unwrap();
        Self {
            pool,
            client,
            address,
            incremental,
        }
    }

    fn options(&self, id: &str) -> EngineOptions {
        EngineOptions {
            address: self.address.clone(),
            namespace: "default".into(),
            task_queue: id.into(),
            idle_timeout: Duration::from_secs(45),
        }
    }
}

struct Case {
    label: &'static str,
    tool_bytes: usize,
    edge: bool,
    calls: Arc<AtomicUsize>,
    summaries: Arc<AtomicUsize>,
    tool_turns: Arc<Mutex<Vec<u64>>>,
}

impl Case {
    fn new(label: &'static str, tool_bytes: usize, edge: bool) -> Self {
        Self {
            label,
            tool_bytes,
            edge,
            calls: Arc::default(),
            summaries: Arc::default(),
            tool_turns: Arc::default(),
        }
    }

    async fn worker(&self, options: EngineOptions, storage: Arc<TimedStorage>) -> Engine {
        let off = matches!(self.label, "off" | "edge-off" | "edge-over-cap");
        let provider = Arc::new(ProbeProvider {
            calls: self.calls.clone(),
            first_turn_only: self.edge,
            off,
            tool_bytes: self.tool_bytes,
        });
        let tool = Arc::new(ProbeTool {
            executions: self.tool_turns.clone(),
            bytes: self.tool_bytes,
        });
        let engine = Engine::connect(options, provider, storage)
            .await
            .unwrap()
            .with_tools(vec![tool])
            .unwrap()
            .with_rollover_policy(RolloverPolicy {
                max_turns: TURNS_PER_RUN,
                max_history_events: 8_000,
            })
            .unwrap();
        if off {
            return engine;
        }
        let engine = if self.label == "edge-legacy" {
            engine.with_legacy_activity_payloads()
        } else {
            engine
        };
        engine
            .with_context_policy(ContextPolicy::Adaptive {
                budget: ContextBudget::new(8_192),
                keep_recent_tokens: 4_096,
                compactor: Arc::new(ProbeCompactor(self.summaries.clone())),
            })
            .unwrap()
    }
}

fn percentile_ms(values: &mut [Duration], pct: usize) -> f64 {
    values.sort_unstable();
    values[(values.len() * pct).div_ceil(100) - 1].as_secs_f64() * 1_000.0
}

fn user_text(turn: u64) -> String {
    format!("Turn {turn:03}: {}", "synthetic context ".repeat(8))
}

async fn send(session: &Session, turn: u64) -> TurnResult {
    tokio::time::timeout(
        Duration::from_secs(25),
        session.send_request(format!("request-{turn:03}"), user_text(turn)),
    )
    .await
    .expect("bounded synthetic turn")
    .unwrap()
}

async fn sample(
    case: &Case,
    pool: &PgPool,
    store: &TimedStorage,
    session: &Session,
    turn: u64,
    turns: &[Duration],
) {
    let mut write_times: Vec<_> = store
        .finish_samples
        .lock()
        .unwrap()
        .iter()
        .filter_map(|&(id, elapsed)| ((turn - 19)..=turn).contains(&id).then_some(elapsed))
        .collect();
    assert_eq!(write_times.len(), 20);
    let mut turn_times = turns[turn as usize - 20..turn as usize].to_vec();
    let (json_bytes, column_bytes): (i32, i32) = sqlx::query_as("SELECT octet_length(document::text), pg_column_size(document) FROM rusty_bot_sessions WHERE id = $1").bind(session.id()).fetch_one(pool).await.unwrap();
    let mut history_times = [Duration::ZERO; 7];
    let mut page_times = [Duration::ZERO; 7];
    for duration in &mut page_times {
        let start = Instant::now();
        let page = session
            .history_page(SessionHistoryOptions::default())
            .await
            .unwrap();
        *duration = start.elapsed();
        assert_eq!(page.through_turn_id, turn);
        assert_eq!(
            page.entries.len() as u64,
            50.min(2 * turn + 2 * (turn / TOOL_EVERY))
        );
    }
    let mut history_bytes = 0;
    for duration in &mut history_times {
        let start = Instant::now();
        let history = session.history().await.unwrap();
        *duration = start.elapsed();
        assert_eq!(
            history.entries.len() as u64,
            2 * turn + 2 * (turn / TOOL_EVERY)
        );
        // Exclude measurement serialization from the history-read timer.
        history_bytes = serde_json::to_vec(&history).unwrap().len();
    }
    println!(
        "sample mode={} turns={} pg_finish_p50_ms={:.3} pg_finish_p95_ms={:.3} turn_p50_ms={:.3} turn_p95_ms={:.3} history_read_p50_ms={:.3} history_page_p50_ms={:.3} history_json_bytes={} pg_document_json_bytes={} pg_column_bytes={}",
        case.label,
        turn,
        percentile_ms(&mut write_times, 50),
        percentile_ms(&mut write_times, 95),
        percentile_ms(&mut turn_times, 50),
        percentile_ms(&mut turn_times, 95),
        percentile_ms(&mut history_times, 50),
        percentile_ms(&mut page_times, 50),
        history_bytes,
        json_bytes,
        column_bytes
    );
}

#[derive(Default)]
struct HistoryStats {
    events: u64,
    runs: usize,
    bytes: i64,
    max_run_bytes: i64,
    payload_bytes: usize,
    max_payload: (usize, String),
    recorded_tool_activities: usize,
    blob_rejection: bool,
}

impl HistoryStats {
    fn payload(&mut self, label: String, payloads: Option<Payloads>) {
        for payload in payloads.into_iter().flat_map(|values| values.payloads) {
            // Serialized data field alone, excluding protobuf envelope/metadata.
            let len = payload.data.len();
            self.payload_bytes += len;
            if len > self.max_payload.0 {
                self.max_payload = (len, label.clone());
            }
        }
    }
}

async fn history_stats(fixture: &Fixtures, session: &Session, mode: &str) -> HistoryStats {
    let mut stats = HistoryStats::default();
    let mut run = session.run_id().to_owned();
    loop {
        stats.runs += 1;
        assert!(stats.runs <= 256, "bounded history scan");
        let handle = WorkflowHandle::<_, chat_session_workflow::Run>::new(
            fixture.client.clone(),
            WorkflowExecutionInfo::builder()
                .namespace("default")
                .workflow_id(session.workflow_id())
                .run_id(run)
                .build(),
        );
        let description = handle
            .describe(WorkflowDescribeOptions::default())
            .await
            .unwrap();
        let bytes = description
            .raw()
            .workflow_execution_info
            .as_ref()
            .unwrap()
            .history_size_bytes;
        stats.bytes += bytes;
        stats.max_run_bytes = stats.max_run_bytes.max(bytes);
        let mut history = handle.fetch_history(WorkflowFetchHistoryOptions::default());
        let mut scheduled = BTreeMap::new();
        let mut next = None;
        while let Some(event) = history.try_next().await.unwrap() {
            stats.events += 1;
            assert!(stats.events <= 75_000, "bounded history scan");
            match event.attributes {
                Some(Attributes::ActivityTaskScheduledEventAttributes(a)) => {
                    let name = a.activity_type.unwrap().name;
                    if mode != "edge-legacy" {
                        assert!(
                            name != SessionActivities::load.name()
                                && name != SessionActivities::change.name()
                        );
                        assert_ne!(name, LlmActivities::generate.name());
                    }
                    if name == ToolActivities::execute_recorded.name() {
                        stats.recorded_tool_activities += 1;
                    }
                    stats.payload(format!("{name}:input"), a.input);
                    scheduled.insert(event.event_id, name);
                }
                Some(Attributes::ActivityTaskCompletedEventAttributes(a)) => {
                    stats.payload(
                        format!("{}:result", scheduled[&a.scheduled_event_id]),
                        a.result,
                    );
                }
                Some(Attributes::ActivityTaskFailedEventAttributes(a)) => {
                    let msg = a
                        .failure
                        .as_ref()
                        .map(|f| f.message.as_str())
                        .unwrap_or_default();
                    if mode.starts_with("edge-") {
                        println!(
                            "activity_failure activity={} message={msg}",
                            scheduled[&a.scheduled_event_id]
                        );
                    }
                    stats.blob_rejection |= scheduled[&a.scheduled_event_id].ends_with("::execute")
                        && (msg.starts_with("[TMPRL1103]")
                            || msg == "Complete result exceeds size limit");
                }
                Some(Attributes::WorkflowExecutionStartedEventAttributes(a)) => {
                    stats.payload("workflow:start".into(), a.input)
                }
                Some(Attributes::WorkflowExecutionCompletedEventAttributes(a)) => {
                    stats.payload("workflow:result".into(), a.result)
                }
                Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(a)) => {
                    stats.payload("workflow:continue_as_new".into(), a.input);
                    next = Some(a.new_execution_run_id);
                }
                Some(Attributes::WorkflowExecutionSignaledEventAttributes(a)) => {
                    stats.payload("signal:input".into(), a.input)
                }
                Some(Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(a)) => {
                    stats.payload(
                        "update:input".into(),
                        a.accepted_request
                            .and_then(|req| req.input)
                            .and_then(|input| input.args),
                    );
                }
                Some(Attributes::WorkflowExecutionUpdateCompletedEventAttributes(a)) => {
                    if let Some(outcome::Value::Success(values)) =
                        a.outcome.and_then(|value| value.value)
                    {
                        stats.payload("update:result".into(), Some(values));
                    }
                }
                _ => {}
            }
        }
        match next {
            Some(id) => run = id,
            None => break,
        }
    }
    println!(
        "temporal mode={} runs={} events={} history_bytes={} max_run_history_bytes={} scanned_payload_data_bytes={} max_payload_data_bytes={} max_payload_source={}",
        mode,
        stats.runs,
        stats.events,
        stats.bytes,
        stats.max_run_bytes,
        stats.payload_bytes,
        stats.max_payload.0,
        stats.max_payload.1
    );
    stats
}

async fn run_case(fixture: &Fixtures, case: &Case) -> HistoryStats {
    let label = case.label;
    let lsn: String = sqlx::query_scalar("SELECT pg_current_wal_insert_lsn()::text")
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
    let id = format!("load-{label}-{}", uuid::Uuid::new_v4());
    let store = Arc::new(TimedStorage {
        inner: fixture.adapter(),
        finish_samples: Mutex::default(),
    });
    let options = fixture.options(&id);
    let worker = case.worker(options.clone(), store.clone()).await;
    let session = worker.start_session(id, "probe".into()).await.unwrap();
    let mut turns = Vec::with_capacity(TURNS as usize);
    let start = Instant::now();
    worker
        .run_until(async {
            for turn in 1..=TURNS / 2 {
                let before = Instant::now();
                assert_eq!(
                    send(&session, turn).await,
                    TurnResult::Completed(REPLY.into()),
                    "{label} turn {turn}"
                );
                turns.push(before.elapsed());
                if turn == 20 || turn == TURNS / 2 {
                    sample(case, &fixture.pool, &store, &session, turn, &turns).await;
                }
            }
        })
        .await
        .unwrap();
    drop(worker);
    let fresh = case.worker(options, store.clone()).await;
    fresh
        .run_until(async {
            let resumed = fresh.resume_session(session.id()).await.unwrap();
            assert_eq!(resumed.workflow_id(), session.workflow_id());
            let calls = case.calls.load(Ordering::Relaxed);
            let tool_calls = case.tool_turns.lock().unwrap().len();
            assert_eq!(
                send(&resumed, TURNS / 2).await,
                TurnResult::Completed(REPLY.into())
            );
            assert_eq!(case.calls.load(Ordering::Relaxed), calls);
            assert_eq!(case.tool_turns.lock().unwrap().len(), tool_calls);
            for turn in (TURNS / 2 + 1)..=TURNS {
                let before = Instant::now();
                assert_eq!(
                    send(&resumed, turn).await,
                    TurnResult::Completed(REPLY.into()),
                    "{label} turn {turn}"
                );
                turns.push(before.elapsed());
            }
            sample(case, &fixture.pool, &store, &resumed, TURNS, &turns).await;
            resumed.close().await.unwrap();
        })
        .await
        .unwrap();
    let elapsed = start.elapsed().as_secs_f64();
    let wal: i64 = sqlx::query_scalar(
        "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::text::pg_lsn)::bigint",
    )
    .bind(&lsn)
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    let raw = store.read(session.id()).await.unwrap();
    assert!(raw.closed);
    assert_eq!(raw.turns.len(), TURNS as usize);
    assert_eq!(store.finish_samples.lock().unwrap().len(), TURNS as usize);
    assert_eq!(
        case.calls.load(Ordering::Relaxed) as u64,
        TURNS + TURNS / TOOL_EVERY
    );
    let tool_turns: Vec<_> = (1..=TURNS)
        .filter(|turn| turn.is_multiple_of(TOOL_EVERY))
        .collect();
    assert_eq!(*case.tool_turns.lock().unwrap(), tool_turns);
    let history = session.history().await.unwrap();
    history.validate_complete().unwrap();
    let receipts: Vec<_> = history
        .entries
        .iter()
        .filter(|entry| matches!(entry.message, ConversationMessage::Tool { .. }))
        .collect();
    assert_eq!(receipts.len(), tool_turns.len());
    for (receipt, turn) in receipts.into_iter().zip(tool_turns) {
        assert_eq!(receipt.turn_id, Some(turn));
        assert_eq!(
            receipt.message.text_only().unwrap(),
            evidence(turn, case.tool_bytes)
        );
    }
    let mut options = SessionHistoryOptions::default();
    let mut all = vec![];
    let mut largest_page_entry_bytes = 0;
    for _ in 0..20 {
        let page = session.history_page(options.clone()).await.unwrap();
        assert_eq!(page.through_turn_id, TURNS);
        let bytes: usize = page
            .entries
            .iter()
            .map(|entry| rusty_bot_session::history_entry_bytes(entry).unwrap())
            .sum();
        largest_page_entry_bytes = largest_page_entry_bytes.max(bytes);
        assert!(bytes <= MAX_SESSION_HISTORY_PAGE_BYTES);
        all.extend(page.entries);
        options.cursor = page.next_cursor;
        if options.cursor.is_none() {
            break;
        }
    }
    assert_eq!(all, history.entries);
    let summaries = case.summaries.load(Ordering::Relaxed);
    if label == "off" {
        assert_eq!(summaries, 0);
    } else {
        assert!(summaries > 0);
    }
    println!(
        "case layout={} mode={label} completed_turns={TURNS} tool_calls={} summaries={summaries} elapsed_s={elapsed:.3} isolated_pg_wal_bytes={wal} restart_and_same_request_verified=true exact_tool_receipts_verified=true history_pages_verified=true largest_page_entry_bytes={largest_page_entry_bytes}",
        fixture.layout(),
        TURNS / TOOL_EVERY
    );
    let stats = history_stats(fixture, &session, label).await;
    assert!(stats.runs > 1);
    assert_eq!(stats.recorded_tool_activities as u64, TURNS / TOOL_EVERY);
    stats
}

async fn run_blob_edge(fixture: &Fixtures, label: &'static str, bytes: usize) {
    let case = Case::new(label, bytes, true);
    let id = format!("load-{label}-{}", uuid::Uuid::new_v4());
    let store = Arc::new(TimedStorage {
        inner: fixture.adapter(),
        finish_samples: Mutex::default(),
    });
    let worker = case.worker(fixture.options(&id), store.clone()).await;
    let session = worker.start_session(id, "probe".into()).await.unwrap();
    let error = match label {
        "edge-legacy" => Some("tool Activity failed; outcome uncertain"),
        "edge-off" | "edge-adaptive" | "edge-large-result" => None,
        _ => unreachable!("unknown probe mode"),
    };
    worker
        .run_until(async {
            let result = send(&session, 1).await;
            println!("edge mode={label} tool_raw_bytes={bytes} result={result:?}");
            if let Some(message) = error {
                assert!(matches!(result, TurnResult::ModelFailed(error)
                    if error.kind == ModelErrorKind::Protocol && !error.retryable && error.message == message));
            } else {
                assert_eq!(result, TurnResult::Completed(REPLY.into()));
            }
            assert_eq!(send(&session, 2).await, TurnResult::Completed(REPLY.into()));
            session.close().await.unwrap();
        })
        .await
        .unwrap();
    assert_eq!(*case.tool_turns.lock().unwrap(), vec![1]);
    let stored = store.read(session.id()).await.unwrap();
    assert_eq!(stored.turns.len(), 2);
    let steps = &stored.turns[0].steps;
    if error.is_some() {
        assert_eq!(steps.len(), 1, "must not fabricate a tool result");
        assert_eq!(case.calls.load(Ordering::Relaxed), 2);
    } else {
        assert_eq!(steps.len(), 2);
        assert_eq!(steps[1].message.text_only().unwrap(), evidence(1, bytes));
        let page = session
            .history_page(SessionHistoryOptions::default())
            .await
            .unwrap();
        if label == "edge-large-result" {
            let next = session
                .history_page(SessionHistoryOptions {
                    cursor: Some(
                        page.next_cursor
                            .expect("oversized entry is on the next page"),
                    ),
                    ..Default::default()
                })
                .await
                .unwrap_err();
            assert!(matches!(next,
                SessionHistoryPageError::EntryTooLarge { bytes: size, .. } if size > bytes));
            assert_eq!(session.history().await.unwrap(), stored.history());
        } else {
            assert_eq!(page.entries, stored.history().entries);
        }
        assert_eq!(case.calls.load(Ordering::Relaxed), 3);
    }
    if label == "edge-adaptive" {
        assert!(case.summaries.load(Ordering::Relaxed) > 0);
    }
    let stats = history_stats(fixture, &session, label).await;
    assert_eq!(stats.blob_rejection, label == "edge-legacy");
    if label != "edge-legacy" {
        assert_eq!(stats.recorded_tool_activities, 1);
        assert!(
            stats.max_payload.0 < 32 * 1024,
            "a large payload entered Temporal"
        );
    }
}

#[tokio::test]
#[ignore = "load probe for disposable loopback PostgreSQL and Temporal only (see docs/benchmarks/long-sessions.md)"]
async fn local_long_session_load() {
    tokio::time::timeout(Duration::from_secs(480), async {
        let fixture = Fixtures::connect().await;
        let off = run_case(&fixture, &Case::new("off", TOOL_BYTES, false)).await;
        let adaptive = run_case(&fixture, &Case::new("adaptive", TOOL_BYTES, false)).await;
        assert!(
            off.max_payload.0 < 32 * 1024,
            "Off still copied a transcript or result"
        );
        assert!(
            adaptive.max_payload.0 < 32 * 1024,
            "Adaptive still copied a tool result"
        );
        for label in ["edge-legacy", "edge-off", "edge-adaptive"] {
            run_blob_edge(&fixture, label, BLOB_LIMIT).await;
        }
        run_blob_edge(&fixture, "edge-large-result", 9 * 1024 * 1024).await;
    })
    .await
    .expect("bounded duration for the local load probe");
}
