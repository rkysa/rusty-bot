# Operate Temporal workers

## Connect to Temporal

`Engine::connect(EngineOptions, provider, storage)` is the simple constructor. Set the address, namespace, task queue and between-turn idle timeout in your application. Both constructors require the provider to declare a positive, representable `operation_timeout()`.

For TLS, authentication, telemetry, or custom worker options, build a native Temporal Rust SDK 1.2.0 client and pass it to `Engine::from_temporal_client(client, runtime, worker_options, idle_timeout, provider, storage)`. The engine uses **that same client** for worker polls and session RPCs. It does not open a different connection or fall back to plaintext.

- For mTLS, use an `https://` endpoint. Set `TlsOptions` with your CA as needed and configure `ClientTlsOptions` with the client certificate and key supplied by the host.
- For API-key authentication over TLS, set `.api_key(...)` and `.tls_options(TlsOptions::default())` on the native `ConnectionOptions` to use the system trust roots, or pass your private CA. Keep hostname validation enabled.
- Keep credentials in application configuration rather than session records or workflow input. Confirm connection timeouts and TLS/auth behavior with your own deployment before onboarding users.

`Engine::run_until` polls until your shutdown future completes. Use the same namespace, queue, storage domain and compatible provider, tool registry, and policy versions across workers serving a release. Isolate changed provider endpoints/accounts and incompatible releases by queue or pinned build. Stopping workers pauses progress; it does not delete or close sessions.

## Configure bounded sessions

For new logical sessions, configure `Engine::with_agent_runtime` followed by `with_admission_limits`. The default waiting line permits eight staged requests, at most 8 MiB of serialized input per request and 24 MiB total per session, and five minutes of waiting. The turn deadline starts at admission. Expired IDs cannot later start; do not generate a new ID to bypass an uncertain outcome. Admission is not a tenant-wide rate or spend limit.

`AgentRuntime::with_primary_provider_binding` pins a non-secret logical account/endpoint label and revision in addition to the provider's model contract. Rotate keys under that binding; give a different route a new binding or revision. The application owns the actual credentials and its mapping. Use new sessions for incompatible changes.

`Engine` can remain the combined host. Or export its validated `AgentDefinition` to a `SessionClient::from_temporal_client` in the API process; keep the provider, tools and workspace with `engine.worker_host()`. Share session storage across roles. Treat definitions as trusted configuration, and enforce host authentication, authorization, tenant isolation and quotas yourself.

## Recovery and uncertain effects

| Failure | What to do |
|---|---|
| Client loses an RPC response | [Read the same request ticket](turns.md#check-the-same-request-after-disconnect). If resubmitting, use the same ID and input. Already committed results do not regenerate. |
| Session storage is unavailable | Settlement and graceful close may wait for storage repair. The next turn cannot bypass settlement. Receipt and terminal storage operations can retry; an uncertain tool is not run again. |
| Worker restarts | A compatible worker replays Temporal state; recorded results are read or persisted as needed. Stale owners cannot overwrite a successor's storage. |
| Model Activity outcome is unknown | The engine does not automatically rerun it. Wait for its recorded outcome or timeout. A saved failure remains the outcome for that request ID. Stream-level recovery and transport retries are [separate](reliability.md#model-recovery-and-fallback). |
| Tool side effect is uncertain | Inspect stored receipts and `Session::uncertain_tools` on the reference runtime. Reconcile against the external system before requesting another effect. Do not infer rollback from a cancellation, connection loss, or timeout. |
| Execution was terminated | `resume_session` can start a new run from shared saved context, marking unfinished work failed. Termination does not guarantee in-flight remote work stopped. |

`request_health` reports waiting age, unresolved effects, and (with reliability enabled) provider-attempt reservations, not measured network sends. `Session::pending_settlements` works without a session storage read and can show a pending receipt, receipt check or turn commit. Alert on age and the typed failure (`Transient`, `UnknownCommit`, `Permanent`, or `Rejected`), not raw driver messages. No pending observation is not proof of completion.

An Activity's durability is not an exactly-once guarantee for an external API. Expose an idempotency contract at the effect boundary when safe repetition is needed. Treat Temporal histories, backups, and full transcripts as sensitive.

## Rollover and safe upgrades

Continue-As-New runs **between** settled turns. By default the engine rolls over after 100 settled requests, 8,000 history events, or a Temporal server suggestion, whichever occurs first. Override positive thresholds via `with_rollover_policy` before starting the execution. The logical session ID and workflow ID stay stable; each successor gets a new run ID. History, deduplication and the remaining idle time are retained without copying the transcript into successor input. Rollover is not an intra-turn size cap and does not manage your model's context or transcript retention.

For a production upgrade:

1. Replay representative runs with `replay_session_history(&history_json).await`. Use the native SDK's `WorkflowHistory::to_json()` for **each exact run**, not CLI JSON or application history. The offline helper does not run Activities or connect to backends. Include open runs, rollover successors and stopped turns; one passing sample is not a proof for all histories.
2. Upgrade session-storage readers and writers before writing new layouts or policy fields. Configure immutable `WorkerDeployment::new(deployment, build_id)` IDs using `engine.with_worker_deployment`. Requires a Temporal server supporting pinned Worker Deployment Versioning. Clients starting executions and workers serving them must agree on the release.
3. Verify that the new build polls before routing new runs to it. Open runs (including Continue-As-New) stay pinned; a reopened execution can select a new build but must still match its logical session's configuration. Let old runs drain before retiring their build. The SDK does not promote a deployment or migrate unversioned runs for you.

Use a separate task queue where you need hard separation from unversioned or incompatible older workers. Enable `AgentRuntime` and other pinned changes on new session IDs, not by silently switching open ones.
