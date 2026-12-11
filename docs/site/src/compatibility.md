# Use the local SDK or terminal host

The [Temporal SDK](quickstart.md) is for durable worker-managed execution. The workspace also includes an in-process compatibility SDK and a separate terminal app. They do not share the same provider, hooks, or storage interfaces.

## Embed the in-process SDK

Use the `rusty-bot` crate and `rusty-bot-model` from the same checkout. It needs no Temporal worker. The compatibility model crate provides OpenAI-compatible Chat Completions, OpenAI Responses, Anthropic Messages, and Gemini GenerateContent adapters. They implement the local `ModelProvider` trait, not the standalone `rusty-bot-providers::Provider` trait.

1. Configure an adapter such as `OpenAiCompatProvider` with a full endpoint, model and any credential from your app, then build `Bot::builder(provider).build()?`.
2. Open a workspace with `LocalWorkspaceProvider`. Set `ExecutionSelection::None` and `ToolFilter::Only` with `read`, `ls`, `grep`, `find` for a read-only tool set. `rg` and `fd` must be on `PATH` for local search. The local adapter is supported on Linux and macOS.
3. `bot.create_session(workspace, config).await?` returns a session. Save its ID and use `session.prompt(request_id, text).await?` or `prompt_content` for structured content on compatible providers. A stable ID retries the *same* submission. Serialize submissions within the session; overlapping use is rejected.
4. Read `RunHandle::next_event` while it runs. `wait` returns submission/status, not the final-answer string; read `session.entries(cursor, limit)` for committed messages. To stop, call `cancel` then `wait`. Dropping an unfinished handle only requests cancellation.
5. Call `session.shutdown().await?` before releasing the workspace. Resume through `bot.resume_session(session_id, workspace)` with compatible provider, extensions and workspace.

Enabling `write`, `edit`, or `bash` is explicit. Shell needs `ExecutionSelection::Local`; commands run with host privileges and absolute paths outside the root are allowed. **This is not a sandbox**, including for read-only tools. A model round can run concurrent calls including writes; the host must coordinate conflicting effects. Tool replay is unsafe by default. Mark a tool replayable only if repetition is genuinely safe.

The default `FileSessionAdapter` is a local JSONL journal (`.rusty-bot/sessions.jsonl` relative to the host process). Use one owner per journal and protect it as sensitive. Inject `MemoryStorage` for ephemeral operation or a custom transactional `SessionAdapter` that also provides the progress log. Temporal PostgreSQL and Redis adapters are not drop-in local adapters.

### Extend the local engine

`BotBuilder::tool` installs an async `Tool`; `extension` installs a Rust `Extension` with a name/version, tools, prompt sections, lifecycle hooks, and optional hook configuration. TypeScript extensions are not executed. `compactor` installs a request-local compaction strategy; none is enabled by default. The local `Hook` trait supports request and provider-payload hooks, response observation, per-tool and post-batch hooks, yielding and run settlement. `hook_reporter`, `hook_yield_limit`, and `hook_job_policy` configure local reporting and bounded hook jobs. These callbacks and jobs run in the host process, not in Temporal; use the [durable runtime hooks and middleware](reliability.md) for the Temporal engine.

## Run the Temporal terminal host

`rusty-bot-cli` wraps the Temporal engine and uses PostgreSQL for session persistence. To inspect flags without connecting to any service:

```sh
cargo run -p rusty-bot-cli -- --help
```

**Before running a turn, review the CLI's deployment configuration and tailor it to your own infrastructure.** It is an example host with deployment-specific defaults, not a local server launcher or a generic endpoint-configured installer. A normal run connects to Temporal, initializes its configured PostgreSQL schema, and makes potentially billable model requests. For a new setup with explicit addresses and credentials, start with the [SDK quickstart](quickstart.md). Keep credentials in local application configuration, never in source or stored prompts.

After configuring your own services, `--provider openai|anthropic|deepseek|router` selects a provider, and `--model <model>` overrides its default. Without `--prompt` it accepts one message per line; `--prompt` runs one turn. `--session <id>` starts or reopens a named conversation with matching configuration. `/quit`, EOF, and Ctrl-C request graceful close. Use a new session and isolated queue for incompatible settings; the CLI does not import transcripts or move sessions across queues.

Without a workspace it registers only `ping`. `--daytona <sandbox-id>` replaces that with the seven sandbox tools on an existing running sandbox; apply the [Daytona prerequisites and boundaries](workspaces.md#attach-an-existing-daytona-sandbox). The CLI neither creates nor installs software in the sandbox.
