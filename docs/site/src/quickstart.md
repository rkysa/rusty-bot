# Installation and first turn

Use a current stable Rust toolchain (1.98 or newer for the full workspace). The **durable engine** needs a Temporal server. It does not need a workspace, database, or JavaScript guest for a simple text turn. The **standalone model libraries** do not need Temporal at all.

## Install the crates

If you only need [messages or model requests](providers.md), use the standalone crates. For example, `cargo add rusty-bot-providers` selects a published version; the workspace guide may describe APIs newer than that release. You only need a direct `rusty-bot-messages` dependency if you want to import it separately from `rusty_bot_providers::messages`.

For the durable engine, check out the SDK source and add path dependencies to your application. In this example, the SDK checkout and application are sibling directories:

```toml
[dependencies]
rusty-bot-engine-temporal = { path = "../rusty-bot/crates/rusty-bot-engine-temporal" }
rusty-bot-providers = { path = "../rusty-bot/crates/rusty-bot-providers" }
rusty-bot-session = { path = "../rusty-bot/crates/rusty-bot-session" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Use crates from the same SDK revision for an engine integration. Add only the adapters you need; for example, `rusty-bot-postgres` for shared session storage or `rusty-bot-object-tools` for object-workspace tools.

## Run a text turn

For local development, install the [Temporal CLI](https://docs.temporal.io/cli) and run this in a separate terminal:

```sh
temporal server start-dev --ip 127.0.0.1 --port 7233 --headless
```

Supply `RUSTY_MODEL_ENDPOINT` as a **full OpenAI Responses POST URL**, `RUSTY_MODEL_ID` as your selected model, and `RUSTY_MODEL_API_KEY` from your application's secret source. This example makes a model request; a hosted provider can charge for it. A test application can instead inject its own deterministic `Provider`.

```rust,no_run
use std::{sync::Arc, time::Duration};
use rusty_bot_engine_temporal::{AgentRuntime, Engine, EngineOptions, EngineResult, TurnResult};
use rusty_bot_providers::{OpenAIProvider, ProviderConfig, ProviderCredential};
use rusty_bot_session::MemorySessionStorage;

#[tokio::main]
async fn main() -> EngineResult<()> {
    let endpoint = std::env::var("RUSTY_MODEL_ENDPOINT")?;
    let model = std::env::var("RUSTY_MODEL_ID")?;
    let key = ProviderCredential::new(std::env::var("RUSTY_MODEL_API_KEY")?);
    let provider = Arc::new(OpenAIProvider::with_api_key(
        ProviderConfig::new(endpoint, model.clone()),
        key,
    )?);
    let engine = Engine::connect(
        EngineOptions {
            address: "http://127.0.0.1:7233".into(),
            namespace: "default".into(),
            task_queue: "rusty-bot-quickstart".into(),
            idle_timeout: Duration::from_secs(300),
        },
        provider,
        Arc::new(MemorySessionStorage::new()),
    ).await?.with_agent_runtime(AgentRuntime::default())?;

    let mut result: EngineResult<()> = Ok(());
    engine.run_until(async {
        result = async {
            let session = engine.start_session("first-session".into(), model).await?;
            let turn = session.send_request(
                "turn-1".into(),
                "Say hello in one sentence.".into(),
            ).await;
            session.close().await?;
            match turn? {
                TurnResult::Completed(text) => println!("{text}"),
                other => return Err(format!("Turn did not complete: {other:?}").into()),
            }
            Ok(())
        }.await;
    }).await?;
    result
}
```

`run_until` polls as a Temporal worker until its supplied future finishes. In an application, drive that worker with your own shutdown signal. Process-local memory is useful for this one-process example, not for reattaching from another process. If reusing a dev server, use a fresh session ID for a new memory-backed demo; open sessions on shared storage should instead be resumed by ID.

## Add capabilities deliberately

1. Use a [shared store](sessions.md#choose-a-session-store) for worker replacements, and configure [secure Temporal connections](operations.md#connect-to-temporal) for remote services.
2. Decide whether your agent needs [file tools, shell, or no workspace](workspaces.md). The application owns permissions and provisioning.
3. Add [context management](context.md) and, if needed, [reliability middleware](reliability.md).
4. Enable new features **before creating the logical session**. Runtime, skills, and other policy revisions can be pinned; existing sessions do not silently opt in to a new protocol.
