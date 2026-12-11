# rusty-bot-session

Session identity, lifecycle, and storage contracts. Provider-neutral messages,
history, generation metadata, stream events, and prompt templates now live in
`rusty-bot-messages` and are re-exported here for compatibility. Applications that
only need LLM messages should depend on that crate (or the messages re-export in
`rusty-bot-providers`), not session persistence.

SDK-owned application session contract, independent of Temporal and PostgreSQL.

The host injects `Arc<dyn SessionStorage>` into the Temporal engine. Implementations provide atomic `create`, `read` and `change` operations. `StoredSession::apply` defines the shared transitions for run ownership, request deduplication, ordered drafts, final results and graceful closure. Adapters must serialize changes to a session and persist the entire validated transition or nothing.

`MemorySessionStorage` is only process-local; use a shared adapter for distributed workers. `rusty-bot-postgres::PgSessionStorage` is the included PostgreSQL implementation. The application constructs its connection pool and explicitly initializes its schema. This crate has no credentials or database defaults.

Use `storage_conformance::verify(first, second, id)` on two handles to the same disposable keyspace. The fixture checks racing creation/admission, insert-only starts, repeatable receipt writes, owner fencing, and coherent read projections. The caller removes the fixture. Backend persistence and failover need separate tests. Implement `SessionStorage::capabilities` and `capabilities_for` only for indexed paths actually supported by a new or existing record, respectively; older layouts can report weaker guarantees.

Use `StorageError::BackendFailure` to distinguish `Transient`, `UnknownCommit`, and `Permanent` backend failures. `UnknownCommit` means the write may be durable even if its reply was lost. The caller may retry an identical atomic transition where appropriate; the classification does not authorize another external effect. Reserve `Conflict` and `NotFound` for semantic rejections, not backend outages.

`StoredSession::snapshot()` includes completed, generating and failed messages as a legacy text display. Use `history()` for the canonical transcript and `try_completed_context()` for a checked legacy text projection: it refuses rich initial history, multimodal user content or canonical responses rather than dropping data. `completed_context()` is retained only for legacy text turns. Application session ID, assigned Workflow ID and owning Run ID are separate identities. Reopening an ended execution preserves the application session and its completed transcript.

Request IDs are application-provided idempotency keys. Retrying an ID with identical input returns its existing result; reusing it with different input is a conflict. A new run claims ownership and retires the previous owner, rejecting stale writers. Incomplete turns from the previous execution become failed, not silently replayed LLM calls.

Opt-in multimodal sessions pin `StoredSession::multimodal_input` and keep it
in `same_config()` checks. `ClaimWithMultimodalInput` checks ownership, mode
and any authorizer/skill pins together; older records default to text-only.
`BeginContent` compares exact ordered `UserContent` blocks for deduplication,
not their display string. It saves the original blocks in `StoredTurn::user_content`.
A single identical text block can retry a plain-text turn. Adapters must retain
these fields unchanged. Rich content may be sensitive; it appears in canonical
history, not in the plain-text progress feed.

`SessionChange::FinishStopped` records a typed cancellation or deadline outcome in
`StoredTurn::stop`, optionally identifying the next unresolved tool call when
its outcome is uncertain. It is owner-fenced, immutable once settled, and
idempotent on identical retries. It preserves saved drafts and recorded tool
results. Like other unsuccessful turns, a stopped turn remains visible but is
excluded from model context. `FinishStoppedWithToolReceipt` checks for the
matching committed tool result under the same lock before recording an
uncertain outcome. This covers a result whose Activity acknowledgement was
lost. Older records have no `stop` value.

New Temporal execution chains commit canonical tool results with `AppendStep`
inside the tool Activity, before acknowledging the result to the Workflow.
This uses the existing storage contract: keep the run and step fences and
allow identical step retries, without duplicating the step or its progress
event. Adapters must durably retain the full entry and metadata; the Workflow's
small receipt is not a substitute for the stored entry.

A protected session stores an immutable `StoredSession::tool_authorization`
revision (a non-secret label, not the policy or its credentials). Keep it in
`same_config()` checks on create. `ClaimWithToolAuthorization` checks the pinned
revision atomically with run ownership; a plain `Claim` cannot claim a protected
record. Older records without the field remain unprotected. The policy decision
itself lives in Temporal history, not in the storage adapter.

Sessions using developer-registered skills also pin `StoredSession::skill_catalog`.
It is a revision fingerprint, not the catalog bodies. Preserve it in
`same_config()` and use `ClaimWithSkillCatalog` to check it and the optional
`tool_authorization` revision in the same atomic claim. Loaded instructions
are stored as ordinary tool results. Older records have no skill revision.

## Listing and branches

`SessionStorage::list(SessionListRequest)` is optional. The request validates
its namespace, task queue, page size, and cursor. An adapter uses that scope
inside the application's keyspace, selects metadata in ascending UTF-8 ID
order, and passes at most `fetch_limit()` rows to `request.finish(rows)`.
Keep the metadata consistent with committed writes. Don't reconstruct pages
by loading full session documents. The default returns `SessionListError::Unsupported`.

`StoredSession::into_branch` builds a new record from a coherent source read.
The inherited successful turns keep their IDs and canonical tool evidence, but
request deduplication matches only turns after the branch point (`request_turn`).
Persist `branch` as immutable lineage and use `same_config()` on create. The
existing atomic-create contract then gives concurrent branch retries one
Workflow ID without overwriting existing work. No new mutation or separate
branch transaction is required from adapters.

## Provider-neutral history

`SessionStorage::history_page` returns the settled prefix (including initial
history), not pending drafts. The session-scoped keyset pins the first page's
settled high-water. `SessionHistoryScan` shares count, byte and cursor rules
with indexed adapters. The default pages from a full read; only an indexed
adapter bounds the bodies read from storage. `history()` remains the explicit
full transcript, including the current turn.

Storage adapters with partitioned records can override the smaller
`change_summary`, claim, request, latest, and model-projection operations.
They must preserve the same transition, scope and idempotency; a smaller
reply is not permission to weaken validation. An adapter using
`apply_partitioned` must gather the target turn and earlier validation facts
while holding the session lock, then commit the turn, head, and indexes together.

`ChatHistory { schema_version: 1, entries }` is the client-facing typed transcript. `HistoryEntry` separates stable identity, optional turn ID, message, lifecycle status/failure and application metadata from optional generation facts: provider/model/response ID, finish reason, token usage and duration. An optional timestamp and application `artifact` are also preserved. Artifacts are not model content; a generation finish reason is not the same as transcript lifecycle status.

`ConversationMessage` supports system, developer, user, assistant and tool-result roles. Assistant content is **one ordered block list**: text, reasoning, tool calls, refusal, media and provider extensions retain their original order. `tool_calls()` is a derived view, not a second authority. Older serialized assistant messages with separate `tool_calls` are read by appending those calls after their content (their original interleaving cannot be recovered); mixed old/new call representations are rejected. New serialization writes only the ordered list.

Blocks support text, image, audio, video, file, JSON, displayable reasoning, tool calls, malformed non-executable tool calls, refusals and namespaced extensions. `Annotated` attaches an optional block ID, citations/annotations and replay material without duplicating content. `ReplayState` preserves opaque payloads with provider, optional model, format, version and a `required_for_replay` flag. Its debug output redacts the payload, but serialized storage still contains sensitive data. A provider adapter must explicitly check compatibility (`validate_replay_for`); required incompatible replay state is an error, never a silent drop. `text_only()` refuses non-text blocks.

Media uses `MediaSource::Inline` (MIME type/base64), `Url`, or an application-managed `Reference`. The schema does not fetch URLs, open files, decode media or enforce provider capabilities. Treat URLs/references as untrusted application data. `validate()` checks transcript structure and tool identities; `validate_complete()` also requires completed entries and no outstanding tool calls. Neither proves a provider can accept the content.

`SessionConfig::initial_history` stores immutable, rendered initial context. Its default is empty, including when reading older stored JSON. Initial entry IDs cannot use the reserved `turn:` prefix. `StoredSession::history()` appends turns with deterministic `turn:<id>:user/assistant` IDs, draft/failure status and failure details. To use an exported history as initial context for a **new** session, call `history.for_session_import()` explicitly: it replaces every entry ID in order with `import:<index>`, preserving turn IDs and all other entry data, including blocks, replay and generation metadata. The original IDs are not retained; clone the history first if needed. This does not validate the history: initial context must still contain only completed entries with no unresolved tool calls, and the target provider may reject unsupported content. This copies context into a new session; it does not change the model of an existing session. Without this explicit call supplied IDs remain unchanged. `SessionChange::FinishResponse` can atomically commit a complete canonical assistant `HistoryEntry`, preserving blocks and generation metadata; identical retries are idempotent and conflicting overwrites are rejected. Legacy text results remain readable. The existing `snapshot()` remains a legacy text display. The Temporal Activity forwards canonical history to its injected provider; supported content depends on the provider adapter, and the Temporal engine can execute explicitly registered tools; see its README for safety and deployment boundaries.

## Context checkpoints

The optional `StoredSession::context` records the immutable model context policy.
Older documents without this field stay off. Adapters validate with
`StoredSession::validate_config()` and compare `same_config()` during `create`.
`SessionChange::SaveContextCheckpoint` atomically advances the separate
`context_checkpoint` only for the owning run and active model step, against the
expected previous boundary. This whole-turn cutoff cannot cover the current turn
or protected recent turns. `SaveAdaptiveCheckpoint` allows a cutoff after a
fully resolved tool batch, also fenced by run, step and expected boundary.
A cut into the active turn is stored on that turn and promoted to session
context atomically with its successful final response; it is not inherited
from a failed turn. Checkpoints never remove entries from `history()` or
`generation_history()`; they affect only the engine's request projection.

`RecordContextRecovery` records one abandoned model attempt per active step.
It preserves the response or latest saved draft in `StoredTurn::context_recoveries`
(not in model history) and advances the draft sequence into a separate retry
range. Identical acknowledgement retries do not reset retry progress. As with
other mutations, adapters apply these transitions under the session lock and
persist their result atomically.

## Durable progress

`StoredSession::apply` records a bounded journal of display events in the same
mutation as the transcript. Adapters must persist the whole updated document
atomically, including its optional `event_journal`; no new adapter methods are
needed. Identical retries do not add events. Older documents without the
journal begin recording on the next change that emits an event, without
backfilling old turns. Use the same stored Workflow identity and journal across
execution runs. Do not mix older writers that discard the journal field with
writers that support it on the same session.

`events(after, limit)` reads up to 64 events after an opaque session cursor.
The latest 256 events are retained. On `ResyncRequired`, use
`snapshot_with_cursor()` or `history_with_cursor()` to replace the local view
and resume after its matching high-water cursor. Event previews are bounded to
2 KiB each and omit non-display content. The journal is not suitable for
billing, audit retention or exact transcript reconstruction.

For [durable tool interactions](../../docs/site/src/interactions.md), adapters
commit the private record and its open/resolution event atomically. Events
contain only the interaction ID, turn ID, and resolution outcome when available.
Both cursor-bearing views include the current pending IDs. `read_interaction`
can use the default document read or an indexed exact-turn read; it must also
find the winning reply fingerprint on older settled turns. Upgrade readers and
writers before using the new event kinds on a shared session.

## Stream contract

`MessageStreamEvent` is transport-independent: it defines message start, ordered block start/delta/end, completion and failure. Events carry a stable message ID and contiguous sequence number. `MessageAccumulator` rejects invalid ordering/identity without changing its state. Raw partial tool-argument JSON is preview data, never an executable call; a malformed finished call becomes `InvalidToolCall`. A final completed `HistoryEntry` is authoritative, even when its content differs from the preview.

The Temporal model Activity consumes these provider events, persists batched canonical drafts and commits the authoritative rich final response. Incomplete tool arguments and executable calls are not published as drafts. The stream contract is not itself a client-facing live transport: text partial Signals maintain the Workflow view, while `history()` reads persisted rich data. Providers explicitly reject unsupported translations; registered tools execute in separate Temporal Activities.

## Reusable prompts

```rust
use rusty_bot_session::{PromptTemplate, PromptVariables, ConversationMessage};

let base = PromptTemplate::new("You are a {role}. Reply in {language}. {{literal braces}}")?;
let coding = base.partial(PromptVariables::from([
    ("role".into(), "coding assistant".into()),
]))?;
let rendered = coding.render(&PromptVariables::from([
    ("language".into(), "English".into()),
]))?;
let system = ConversationMessage::system(rendered);
# Ok::<(), Box<dyn std::error::Error>>(())
```

Templates use `{identifier}` variables and `{{`/`}}` escaped braces. Missing/unknown variables and unsupported syntax are errors. `partial()` creates an immutable variation; rebinding or explicit render values override earlier bindings. Values are inserted literally, never recursively interpreted. Templates do not evaluate code or protect against prompt injection. `ChatPromptTemplate` combines role-specific text templates with literal typed messages, preserving multimodal examples verbatim. Render in the application before storing history; templates themselves are serializable for reuse.

The contract stores the entire transcript without pagination or retention policy, independently of the bounded progress journal. Applications must control access to both. Structural additions use serde defaults for old text records; other serialization changes still require an explicit migration/versioning plan before production deployment.
