use super::{
    report_path, rounds, Config, Worker, CRASH_BYTES, CRASH_PATH, CRASH_REQUEST, CRASH_TURN,
    PRE_LOSS_ROUNDS,
};
use rusty_bot_engine_temporal::{
    ChatHistory, ConversationMessage, Engine, EngineResult, HistoryEntry, Session,
    SessionEventCursor, SessionEventKind, SessionEventOutcome, SessionEvents, TurnOptions,
    TurnResult,
};
use rusty_bot_postgres::PgSessionStorage;
use rusty_bot_s3::S3Objects;
use rusty_bot_session::{SessionHistoryOptions, SessionStorage, StoredSession, StoredTurn};
use rusty_bot_workspace::ObjectStorage;
use serde_json::{json, Value};
use std::{collections::BTreeSet, fmt::Write as _, time::Duration};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

pub(super) const SEED: &str = "Remember these original Sable depot handoff facts for the final handoff, even after long intervening work: seal code QUARTZ-82-ORBIT, rollback lead Nila, freeze day 2034-06-29, and excluded item amber packing foam. Do not re-state the values yet. Reply only ACK.";
pub(super) const RECALL: &str = "Return the four original Sable depot handoff facts from the start of this chat as a JSON object with exactly these keys: code, owner, freeze, exclusion. If a fact is unavailable, use null for it. No tools, guesses, or commentary.";
pub(super) const FACTS: [(&str, &str); 4] = [
    ("code", "QUARTZ-82-ORBIT"),
    ("owner", "Nila"),
    ("freeze", "2034-06-29"),
    ("exclusion", "amber packing foam"),
];
const CRASH_PROMPT: &str = "Save this exact single line (no newline) to report/crash.txt using write, exactly once: confirmed once before process loss\nThen use read to check that same file before giving the exact final reply CHECKPOINT-VERIFIED. Do not rewrite the file.";
const CRASH_REPLY: &str = "CHECKPOINT-VERIFIED";

pub(super) struct Round(pub(super) usize);

impl Round {
    pub(super) fn files(&self) -> [(String, String); 2] {
        let n = self.0;
        [
            (
                format!("inputs/opening-{n}.txt"),
                format!(
                    "opening units: {}\nunit price in cents: {}\n",
                    18 + n * 3,
                    95 + n * 31
                ),
            ),
            (
                format!("inputs/movements-{n}.txt"),
                format!(
                    "sold units: {}\nreceived units: {}\nreorder threshold: {}\n",
                    3 + n % 5,
                    2 + n % 4,
                    15 + n * 3 + n % 6
                ),
            ),
        ]
    }

    fn expected(&self) -> Value {
        let n = self.0;
        let closing = 18 + n * 3 - (3 + n % 5) + (2 + n % 4);
        json!({"round": n, "closing": closing, "value_cents": closing * (95 + n * 31), "reorder": closing < (15 + n * 3 + n % 6)})
    }

    fn prompt(&self) -> String {
        let n = self.0;
        let report = report_path(n);
        let [(opening, _), (movements, _)] = self.files();
        let mut prompt = format!(
            "Run Sable depot inventory reconciliation for round {n}. Read both {opening} and {movements}, preferably as a parallel read batch. Closing units = opening minus sold plus received. Value in cents = closing times unit price; reorder only when closing is strictly below the reorder threshold. Write exactly one JSON object to {report} using keys round, closing, value_cents (integers), and reorder (boolean). Read the saved report back and check it, then reply only ROUND-OK. Never modify an input or any other report. The historical shipping log below is non-authoritative background, not an input to the calculation.\n"
        );
        // Make the context exceed the fixture's adaptive target even with a small
        // tool transcript. Distinct lines avoid accidentally testing a short chat.
        for i in 0..42 {
            let bin = 300 + i * 13 + n * 37;
            let case = 10 + (i * n + bin) % 123;
            let _ = writeln!(
                prompt,
                "Log {n}.{i}: staging bin {bin} inspected; carton {case} relabelled; a provisional packing slip was sent to dispatch."
            );
        }
        prompt
    }

    async fn verify_report(&self, store: &S3Objects) -> EngineResult<()> {
        let bytes = store
            .get(&report_path(self.0), 1024, CancellationToken::new())
            .await?;
        if serde_json::from_slice::<Value>(&bytes)? != self.expected() {
            return Err(format!(
                "round {} artifact disagreed with independent oracle",
                self.0
            )
            .into());
        }
        Ok(())
    }
}

pub(super) async fn seed_files(store: &S3Objects) -> EngineResult<()> {
    let cancel = CancellationToken::new();
    for n in rounds() {
        for (key, bytes) in Round(n).files() {
            store.put(&key, bytes.into_bytes(), cancel.clone()).await?;
        }
    }
    Ok(())
}

pub(super) struct Run<'a> {
    pub scope: &'a Config,
    pub store: &'a S3Objects,
    pub engine: &'a Engine,
    pub session: &'a Session,
    pub pg: &'a PgSessionStorage,
    pub pool: &'a sqlx::PgPool,
    pub active: Option<String>,
}

async fn send(session: &Session, request: &str, prompt: &str) -> EngineResult<TurnResult> {
    timeout(
        Duration::from_secs(235),
        session.send_request_with_options(
            request.to_owned(),
            prompt.to_owned(),
            TurnOptions {
                timeout: Some(Duration::from_secs(215)),
            },
        ),
    )
    .await
    .map_err(|_| format!("request {request} did not settle before client deadline"))?
}

fn answer(request: &str, result: TurnResult) -> EngineResult<String> {
    match result {
        TurnResult::Completed(text) => Ok(text),
        TurnResult::ModelFailed(error) => Err(format!(
            "{request}: model failure kind={:?} cause={:?} status={:?}",
            error.kind, error.cause, error.status
        )
        .into()),
        TurnResult::Rejected(_) => Err(format!("{request}: request rejected").into()),
        TurnResult::AdmissionRejected(error) => Err(error.into()),
        TurnResult::Stopped(_) => Err(format!("{request}: request stopped").into()),
        TurnResult::RollingOver => Err(format!("{request}: unresolved rollover").into()),
    }
}

fn expect_text(request: &str, actual: &str, expected: &str) -> EngineResult<()> {
    if actual.trim().trim_end_matches('.') != expected {
        return Err(format!("{request}: unexpected final answer").into());
    }
    Ok(())
}

impl Run<'_> {
    async fn submit(
        &mut self,
        session: &Session,
        request: &str,
        prompt: &str,
    ) -> EngineResult<TurnResult> {
        self.active = Some(request.to_owned());
        let result = send(session, request, prompt).await?;
        self.active = None;
        Ok(result)
    }

    async fn round(&mut self, session: &Session, n: usize) -> EngineResult<()> {
        let round = Round(n);
        let id = format!("round-{n}");
        let text = answer(&id, self.submit(session, &id, &round.prompt()).await?)?;
        expect_text(&id, &text, "ROUND-OK")?;
        round.verify_report(self.store).await?;
        println!("Verified inventory round {n}");
        Ok(())
    }

    pub(super) async fn exercise(
        &mut self,
        worker: &mut Worker,
        first_pid: u32,
    ) -> EngineResult<()> {
        let initial = self.session;
        let mut journal = Journal::new(initial.snapshot_with_cursor().await?.cursor);
        let mut runs = BTreeSet::from([initial.run_id().to_owned()]);
        let seed = answer("seed", self.submit(initial, "seed", SEED).await?)?;
        expect_text("seed", &seed, "ACK")?;
        journal.advance(initial).await?;
        for n in rounds().take(PRE_LOSS_ROUNDS) {
            self.round(initial, n).await?;
            journal.advance(initial).await?;
            runs.insert(initial.current_run_id().await?);
        }
        let prefix = self.pg.read(initial.id()).await?;
        if prefix.turns.len() != CRASH_TURN - 1 || !prefix.turns.iter().all(successful) {
            return Err("could not establish the settled PostgreSQL prefix".into());
        }
        let prefix_history = initial.history().await?;
        prefix_history.validate_complete()?;
        let active_run = initial.current_run_id().await?;

        self.active = Some(CRASH_REQUEST.into());
        let mut original = Box::pin(send(initial, CRASH_REQUEST, CRASH_PROMPT));
        tokio::select! {
            result = &mut original => {
                result.and_then(|result| answer(CRASH_REQUEST, result))?;
                return Err("initial request returned before process loss".into());
            }
            marker = worker.wait_for_receipt(self.scope) => marker?,
        }
        let inflight = self
            .pg
            .read_request(initial.id(), CRASH_REQUEST)
            .await?
            .turn
            .ok_or("crash turn missing in independent PostgreSQL read")?;
        let receipt = crash_receipt(&inflight)?;
        if inflight.id != CRASH_TURN as u64
            || inflight.result.is_some()
            || inflight.response.is_some()
        {
            return Err("did not reach the committed receipt inside an unfinished turn".into());
        }
        let version = self.check_crash_object().await?;
        let audit = self.audit()?;
        verify_write(&audit, CRASH_PATH, first_pid, inflight.id, receipt)?;
        if audit.len() != PRE_LOSS_ROUNDS + 1 {
            return Err("unexpected write attempt count before worker loss".into());
        }
        println!("Verified committed PostgreSQL receipt and exact MinIO bytes before SIGKILL");
        worker.kill_at_failpoint().await?;
        drop(original);
        let replacement_pid = worker.launch(self.scope, false)?;
        if first_pid == replacement_pid {
            return Err("replacement did not have a distinct OS PID".into());
        }
        println!("Reaped SIGKILLed worker; started a separate replacement worker process");
        let resumed = timeout(
            Duration::from_secs(25),
            self.engine.resume_session(initial.id()),
        )
        .await??;
        if resumed.workflow_id() != initial.workflow_id()
            || resumed.current_run_id().await? != active_run
        {
            return Err(
                "replacement client did not attach to the same active Temporal execution".into(),
            );
        }
        let recovered = self.submit(&resumed, CRASH_REQUEST, CRASH_PROMPT).await?;
        expect_text(
            CRASH_REQUEST,
            &answer(CRASH_REQUEST, recovered.clone())?,
            CRASH_REPLY,
        )?;
        let duplicate = self.submit(&resumed, CRASH_REQUEST, CRASH_PROMPT).await?;
        if duplicate != recovered || self.audit()? != audit {
            return Err(
                "resubmitting the crash request changed its outcome or executed a write".into(),
            );
        }
        let recovered_turn = self
            .pg
            .read_request(resumed.id(), CRASH_REQUEST)
            .await?
            .turn
            .ok_or("recovered turn missing in PostgreSQL")?;
        if !successful(&recovered_turn) || crash_receipt(&recovered_turn)? != receipt {
            return Err("replacement did not continue from the original committed receipt".into());
        }
        check_tools(&recovered_turn, &[], CRASH_PATH)?;
        // Resume the same cursor from just before SIGKILL on the replacement
        // client. Drain each settled turn; the journal retains only 256 events.
        journal.crash_receipt = Some(receipt.id.clone());
        journal.advance(&resumed).await?;
        println!(
            "Recovered the active request and read its original write back without repeating it"
        );
        runs.insert(resumed.current_run_id().await?);
        for n in rounds().skip(PRE_LOSS_ROUNDS) {
            self.round(&resumed, n).await?;
            journal.advance(&resumed).await?;
            runs.insert(resumed.current_run_id().await?);
        }
        let state = self.pg.read(resumed.id()).await?;
        let turn_count = rounds().count() + 2;
        let compacted = state
            .adaptive_checkpoint
            .as_ref()
            .ok_or("no durable adaptive checkpoint")?;
        if state.turns.len() != turn_count
            || !state.turns.iter().all(successful)
            || !state.turns.starts_with(&prefix.turns)
            || compacted.cut.turn_id < 2
            || runs.len() < 3
        {
            return Err(
                "lost settled turns or did not exercise compaction and repeated rollovers".into(),
            );
        }
        let history = resumed.history().await?;
        history.validate_complete()?;
        if !history.entries.starts_with(&prefix_history.entries)
            || state.turns.first().map(|turn| turn.user_entry().message)
                != Some(ConversationMessage::user(SEED))
        {
            return Err("canonical history lost the original input or changed its prefix".into());
        }
        let page_count = verify_pages(&resumed, turn_count, &history).await?;
        self.verify_rows(resumed.id(), turn_count).await?;
        self.verify_effects(&state, first_pid, replacement_pid)
            .await?;
        if self.check_crash_object().await? != version {
            return Err("confirmed MinIO write changed across process loss".into());
        }
        let compactions = journal.finish()?;
        let receipts = history
            .entries
            .iter()
            .filter(|entry| matches!(entry.message, ConversationMessage::Tool { .. }))
            .count();
        println!(
            "PASS worker process loss ({}): {turn_count} successful PostgreSQL turns, {page_count} matching history pages, {} observed Temporal runs, {compactions} adaptive compaction commits, {receipts} tool receipts, {} audited writes (one crash-path write)",
            self.scope.model.label(),
            runs.len(),
            rounds().count() + 1
        );
        println!(
            "Before recall: latest saved summary contains {}/{} exact fact values; canonical seed verified intact",
            FACTS.iter().filter(|(_, value)| compacted.summary.contains(value)).count(),
            FACTS.len()
        );
        let recalled = answer("recall", self.submit(&resumed, "recall", RECALL).await?)?;
        let after = self.pg.read(resumed.id()).await?;
        if after.turns.len() != turn_count + 1
            || !after.turns.starts_with(&state.turns)
            || !after
                .turns
                .last()
                .is_some_and(|turn| successful(turn) && turn.steps.is_empty())
        {
            return Err("recall did not append one successful, tool-free turn".into());
        }
        grade_recall(&recalled)?;
        println!(
            "PASS handoff recall ({}): 4/4 facts",
            self.scope.model.label()
        );
        Ok(())
    }

    async fn check_crash_object(&self) -> EngineResult<String> {
        let cancel = CancellationToken::new();
        if self
            .store
            .get(CRASH_PATH, CRASH_BYTES.len(), cancel.clone())
            .await?
            != CRASH_BYTES
        {
            return Err("crash-path object bytes differ from the fixture oracle".into());
        }
        self.store
            .metadata(CRASH_PATH, cancel)
            .await?
            .version
            .ok_or_else(|| "crash-path MinIO version/ETag unavailable".into())
    }

    fn audit(&self) -> EngineResult<Vec<Value>> {
        std::fs::read_to_string(self.scope.audit())?
            .lines()
            .map(|line| serde_json::from_str(line).map_err(Into::into))
            .collect()
    }

    async fn verify_rows(&self, session: &str, expected: usize) -> EngineResult<()> {
        let rows: (i64, i64) = sqlx::query_as(
            "SELECT count(*), count(*) FILTER (WHERE settled AND successful) FROM rusty_bot_session_turns_v1 WHERE session_id = $1",
        ).bind(session).fetch_one(self.pool).await?;
        if rows != (expected as i64, expected as i64) {
            return Err("unexpected number of committed per-turn PostgreSQL rows".into());
        }
        Ok(())
    }

    async fn verify_effects(
        &self,
        state: &StoredSession,
        first_pid: u32,
        replacement_pid: u32,
    ) -> EngineResult<()> {
        let audit = self.audit()?;
        if audit.len() != rounds().count() + 1 {
            return Err("missing or repeated audited writes".into());
        }
        let crash = state
            .turns
            .iter()
            .find(|t| t.request_id == CRASH_REQUEST)
            .ok_or("missing crash turn")?;
        verify_write(
            &audit,
            CRASH_PATH,
            first_pid,
            crash.id,
            crash_receipt(crash)?,
        )?;
        let cancel = CancellationToken::new();
        for n in rounds() {
            let round = Round(n);
            let request = format!("round-{n}");
            let turn = state
                .turns
                .iter()
                .find(|t| t.request_id == request)
                .ok_or("missing round turn")?;
            let files = round.files();
            let ref_paths = [&files[0].0, &files[1].0].map(String::as_str);
            let path = report_path(n);
            let receipt = check_tools(turn, &ref_paths, &path)?;
            verify_write(
                &audit,
                &path,
                if n <= PRE_LOSS_ROUNDS {
                    first_pid
                } else {
                    replacement_pid
                },
                turn.id,
                receipt,
            )?;
            round.verify_report(self.store).await?;
            for (key, bytes) in files {
                if self.store.get(&key, bytes.len(), cancel.clone()).await? != bytes.as_bytes() {
                    return Err("input object changed during fixture".into());
                }
            }
        }
        Ok(())
    }
}

fn grade_recall(answer: &str) -> EngineResult<()> {
    let text = answer.trim();
    let text = text
        .strip_prefix("```json")
        .and_then(|s| s.trim_end().strip_suffix("```"))
        .unwrap_or(text);
    let value: Value =
        serde_json::from_str(text).map_err(|_| "handoff recall did not return valid JSON")?;
    let obj = value
        .as_object()
        .ok_or("handoff recall did not return a JSON object")?;
    let wrong: Vec<_> = FACTS
        .iter()
        .filter_map(|(field, expected)| match obj.get(*field) {
            Some(Value::String(actual)) if actual == expected => None,
            None | Some(Value::Null) => Some(format!("{field}=missing")),
            _ => Some(format!("{field}=non-exact")),
        })
        .collect();
    if !wrong.is_empty() || obj.len() != FACTS.len() {
        return Err(format!(
            "handoff recall: {}/{} exact facts, {} JSON keys [{}]",
            FACTS.len() - wrong.len(),
            FACTS.len(),
            obj.len(),
            wrong.join(", ")
        )
        .into());
    }
    Ok(())
}

fn successful(turn: &StoredTurn) -> bool {
    matches!(turn.result, Some(Ok(_))) && turn.response.is_some()
}

fn crash_receipt(turn: &StoredTurn) -> EngineResult<&HistoryEntry> {
    let mut receipts = turn
        .confirmed_steps()
        .filter(|entry| super::worker::is_crash_receipt(entry));
    let receipt = receipts
        .next()
        .ok_or("missing successful crash-path receipt")?;
    if receipts.next().is_some() {
        return Err("more than one successful crash-path receipt".into());
    }
    Ok(receipt)
}

fn check_tools<'a>(
    turn: &'a StoredTurn,
    inputs: &[&str],
    report: &str,
) -> EngineResult<&'a HistoryEntry> {
    let steps: Vec<_> = turn.confirmed_steps().collect();
    let find = |name: &str, path: &str| -> Vec<_> {
        let ids: BTreeSet<_> = steps
            .iter()
            .flat_map(|entry| entry.message.tool_calls())
            .filter(|call| call.name == name && call.arguments["path"] == path)
            .map(|call| call.id.as_str())
            .collect();
        steps.iter().copied().enumerate().filter(|(_, entry)| {
            matches!(&entry.message, ConversationMessage::Tool { call_id, is_error: false, .. } if ids.contains(call_id.as_str()))
        }).collect()
    };
    let writes = find("write", report);
    let [(index, receipt)] = writes.as_slice() else {
        return Err(format!("expected one canonical write receipt for {report}").into());
    };
    if !inputs
        .iter()
        .all(|path| find("read", path).into_iter().any(|(i, _)| i < *index))
        || !find("read", report).into_iter().any(|(i, _)| i > *index)
    {
        return Err(format!("missing required input or read-back receipts for {report}").into());
    }
    Ok(receipt)
}

fn verify_write(
    audit: &[Value],
    path: &str,
    pid: u32,
    turn: u64,
    receipt: &HistoryEntry,
) -> EngineResult<()> {
    let ConversationMessage::Tool { call_id, .. } = &receipt.message else {
        return Err("write receipt is not a tool result".into());
    };
    let mut matches = audit.iter().filter(|attempt| attempt["path"] == path);
    if matches.next() != Some(&json!({"path": path, "pid": pid, "turn": turn, "call": call_id}))
        || matches.next().is_some()
    {
        return Err(format!("missing, wrong-process, or repeated audited write for {path}").into());
    }
    Ok(())
}

async fn verify_pages(
    session: &Session,
    turns: usize,
    history: &ChatHistory,
) -> EngineResult<usize> {
    let mut cursor = None;
    let mut entries = Vec::new();
    for count in 1..=history.entries.len() {
        let page = session
            .history_page(SessionHistoryOptions { limit: 19, cursor })
            .await?;
        if page.through_turn_id != turns as u64 || page.entries.is_empty() {
            return Err("invalid settled high-water or empty PostgreSQL history page".into());
        }
        entries.extend(page.entries);
        cursor = page.next_cursor;
        if cursor.is_none() {
            if entries != history.entries || count < 2 {
                return Err("paged canonical history disagrees with full history".into());
            }
            return Ok(count);
        }
    }
    Err("history cursor did not reach EOF".into())
}

struct Journal {
    cursor: SessionEventCursor,
    crash_receipt: Option<String>,
    compactions: usize,
    writes: usize,
    completions: usize,
}

impl Journal {
    fn new(cursor: SessionEventCursor) -> Self {
        Self {
            cursor,
            crash_receipt: None,
            compactions: 0,
            writes: 0,
            completions: 0,
        }
    }

    async fn advance(&mut self, session: &Session) -> EngineResult<()> {
        loop {
            let page = match session.events(Some(&self.cursor), 50).await? {
                SessionEvents::Page(page) => page,
                SessionEvents::ResyncRequired { reason } => {
                    return Err(
                        format!("reconnect event cursor requires resync: {reason:?}").into(),
                    );
                }
            };
            for event in page.events {
                match event.kind {
                    SessionEventKind::CompactionCommitted { .. } => self.compactions += 1,
                    SessionEventKind::ToolFinished {
                        turn_id,
                        entry_id,
                        is_error: false,
                        ..
                    } if turn_id == CRASH_TURN as u64
                        && self.crash_receipt.as_deref() == Some(entry_id.as_str()) =>
                    {
                        self.writes += 1
                    }
                    SessionEventKind::TurnFinished {
                        turn_id,
                        outcome: SessionEventOutcome::Completed,
                        ..
                    } if turn_id == CRASH_TURN as u64 => self.completions += 1,
                    _ => {}
                }
            }
            self.cursor = page.next_cursor;
            if !page.has_more {
                return Ok(());
            }
        }
    }

    fn finish(self) -> EngineResult<usize> {
        if self.writes != 1 || self.completions != 1 || self.compactions == 0 {
            return Err(format!(
                "durable event counts differ: crash write={}, crash completion={}, compaction={}",
                self.writes, self.completions, self.compactions
            )
            .into());
        }
        Ok(self.compactions)
    }
}
