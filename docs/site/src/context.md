# Long conversations and instructions

A transcript, a model's context window, and a Temporal workflow history are three different things. Context policies change what the model reads. They do not shorten the stored transcript; [workflow rollover](operations.md#rollover-and-safe-upgrades) manages Temporal history separately.

## Choose a context policy

Set `Engine::with_context_policy` before starting a session. Keep matching policies on workers and when reopening it.

| Policy | Behavior before a model call, including after tools |
|---|---|
| `Off` (default) | Use the full successful conversation without a context precheck. |
| `BudgetOnly` | Reject input estimated above the configured budget. |
| `AutoCompact` | Summarize older successful turns and keep a count of recent complete turns. |
| `Adaptive` | Keep a token-sized recent portion, compact earlier resolved tool batches even in the active turn, and allow bounded recovery from a confirmed overflow. |

For a text-mode engine, `engine.with_adaptive_context(None, 100_000)?` uses the configured provider for summaries and a 100,000-token fallback input ceiling, with 10% headroom. Pass `Some(&discovered_model)` to use the model's advertised input limit if known. This call does no discovery on its own. To use a separate summary provider (including for a structured-output agent), use `ContextPolicy::adaptive_for_model` with a `ModelCompactor` or a custom `Compactor`.

The effective input budget is the smallest applicable cap: your input limit, an optional provider input limit, and any context window minus output reserve and safety margin. Estimate the adapter-translated request, including tool definitions. This is not an exact model token count. Set explicit allowances for omitted media or opaque state. A custom provider used with budgets must implement local request sizing. Adaptive can carry forward positive estimation error from normalized usage only when the request configuration still matches.

## What compaction keeps

Initial instructions and the current user input are preserved. Older context becomes a saved summary; the original messages remain available in `Session::history()`. AutoCompact keeps the active turn intact. Adaptive can cut within it only after every result in the tool batch was saved; an active cut is inherited by future turns only if the turn succeeds. Checkpoints are rechecked against the budget and recorded before use. They survive restarts and workflow rollover.

A compactor supplies summary text, not a rewritten conversation or a cut. `ModelCompactor` uses bounded text excerpts; it does not send tools, media, reasoning, opaque replay state, or tool arguments to the summary provider. Summarization is lossy: keep critical facts and revision evidence in structured tool results or application records. The engine gives a compaction attempt up to 30 seconds and accepts up to 16 KiB of summary text. Review [checkpoint middleware](reliability.md#reliability-middleware) if your application must reject summaries that omit critical information.

Adaptive can retry the **model step** once on confirmed overflow, including a narrowly classified tool-free length response when output usage is known to be below its declared cap. It must find a safe cut and recheck that the request is at least 10% smaller. It records recovery before retrying and never repeats already committed tools. It does not treat an interrupted Activity, ordinary output truncation, or malformed plan as overflow. If protected input still cannot fit, the turn fails.

## Add project instructions

Register an explicit trusted source; the engine does not scan the workspace. For an app-selected file:

```rust,ignore
use rusty_bot_engine_temporal::ProjectContext;

let engine = engine.with_project_context(ProjectContext::file(project_root.join("AGENTS.md")));
```

Use `ProjectContext::text` for inline instructions, `sandbox_file` or `object_key` for the attached workspace, or `with_project_context_provider(Arc::new(source))` to implement `ProjectContextProvider` independently of the workspace. A custom source can read from a separate authorized object store without giving the model access to that store. The engine loads one nonblank UTF-8 document on start, with a 10-second deadline, and persists it as a system message. An unreadable source fails the start. Resume and branching reuse saved instructions; create a new session ID to adopt edits.

Do not put secrets into instructions. They are saved and sent to the model. For application-rendered prompts, use [named templates](messages.md#render-reusable-prompts).
