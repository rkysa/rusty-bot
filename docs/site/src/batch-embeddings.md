# Use batch jobs and embeddings

These standalone APIs in `rusty-bot-providers` do not run agent turns, execute tools, or require Temporal. Use streaming generation for interactive turns and choose these interfaces only for their respective workloads.

## Submit a native batch job

`BatchProvider` is the async job interface; `BatchTranslator` optionally validates/translates submissions offline. OpenAI Responses, OpenAI Chat Completions, and Anthropic Messages are supported. DeepSeek returns `Unsupported`. Construct the ordinary generation provider with the full POST endpoint. Batch paths are derived from that URL, including a proxy prefix.

```rust,no_run
use rusty_bot_providers::{BatchHandle, BatchProvider, BatchRequest, BatchTranslator, ModelError};
use tokio_util::sync::CancellationToken;

async fn submit(
    provider: &dyn BatchProvider,
    translator: &dyn BatchTranslator,
    items: &[BatchRequest],
) -> Result<BatchHandle, ModelError> {
    translator.build_submission(items)?; // Optional dry-run validation; do not log the body.
    provider.submit(items, CancellationToken::new()).await
}
```

1. Give each item a unique caller ID using ASCII letters, digits, `_` or `-` (at most 256 bytes for OpenAI, 64 for Anthropic). Requests follow the same validation and native replay contract as streaming.
2. Submit once and persist the entire returned `BatchHandle` securely. Restore it using the same provider, generation endpoint, protocol, and model. Keep the same account/project context; the handle does not store credentials or verify that context.
3. Call `status` to poll or `cancel` to request cancellation. After the job is terminal, call `results`. Read successful `BatchOutcome::Success` entries and per-item failures. Check `unreported_ids` before deciding that a terminal job covered the entire input.

Submission is not automatically retried. With OpenAI, upload occurs before job creation; an uncertain submission can leave an upload or a job. Reconcile with the provider before resubmitting. Results reject pending jobs and malformed, duplicate, or unknown items. Completed OpenAI and ended Anthropic jobs require full coverage; other terminal OpenAI jobs can have missing items or no output file. Missing counts are not fabricated. The SDK caps aggregate request or downloaded result data at 16 MiB and submissions at 50,000 items, independent of provider maxima. There is no automatic listing, recovery, or deletion of jobs or uploaded files.

## Embed text

`OpenAIEmbeddingProvider` is a separate client with its own `EmbeddingConfig`; a generation `OpenAIProvider` is not an embedding client. Anthropic and DeepSeek generation adapters return `Unsupported` without resolving credentials. No vector store is needed. Use `EmbeddingProvider::build_embedding_request` for offline validation and `embed` for network I/O.

```rust,no_run
use rusty_bot_providers::{EmbeddingConfig, EmbeddingProvider, EmbeddingRequest,
    OpenAIEmbeddingProvider, ProviderCredential};
use tokio_util::sync::CancellationToken;

async fn embed_example(key: ProviderCredential) -> Result<(), Box<dyn std::error::Error>> {
    let config = EmbeddingConfig::new(
        "https://api.openai.com/v1/embeddings", "text-embedding-3-small",
    );
    let provider = OpenAIEmbeddingProvider::with_api_key(config, key)?;
    let request = EmbeddingRequest { input: vec!["A short report".into()], dimensions: None, user: None };
    let result = provider.embed(&request, CancellationToken::new()).await?;
    assert_eq!(result.embeddings.len(), 1);
    Ok(())
}
```

The adapter accepts 1–2048 nonempty text strings, with a 16 MiB encoded request and response cap. It does not split, normalize, or truncate text. Model-specific token and dimensional limits belong to the service. The response checks indices, finite float values, dimensions, model, and reported usage. Treat serialized inputs and vectors as sensitive even when debug output is redacted.

The embedding request uses a whole-operation timeout and bounded retry (three retries by default). Retries can repeat billed work if the prior response was lost. HTTPS is required except for loopback. Supply a credential explicitly via application configuration or resolver; the embedding client does not read your environment on its own.
