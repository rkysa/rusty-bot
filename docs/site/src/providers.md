# Connect a model provider

`rusty-bot-providers` can be used with the durable engine or as a standalone library. It translates rich messages and streams authoritative results. It does not execute tools or retain sessions.

## Choose a provider

| Adapter | API | Native structured constraints | Model discovery |
|---|---|---|---|
| `OpenAIProvider::new` | OpenAI Responses | JSON object, JSON Schema | One page |
| `OpenAIProvider::with_protocol` (`ChatCompletions`) | OpenAI or compatible Chat Completions | JSON object, JSON Schema | One page |
| `AnthropicProvider::new` | Anthropic Messages | Strict JSON Schema | Paged (`after`, `limit`) |
| `DeepseekProvider::new` | DeepSeek Chat Completions | JSON object | One page |

Configuration does not imply that a particular model supports every API feature. There is no Gemini adapter or automatic protocol fallback. A custom application can implement `Provider` and use `Arc<dyn Provider>`; the engine requires a positive operation budget. See [quickstart](quickstart.md) for credential injection and [batch/embeddings](batch-embeddings.md) for separate interfaces.

`ProviderConfig::new(full_post_url, model)` takes a complete POST endpoint. `from_base_url` constructs the endpoint from a base including its version path; OpenAI has a variant for an explicitly selected protocol. For custom endpoints, set the separate GET `list_models_endpoint` if the URL cannot be derived from a recognized suffix. HTTPS is required outside loopback, redirects are disabled, and URLs with user information, queries, or fragments are refused. Credentials come from an app-supplied `CredentialResolver` per attempt, or a redacted `ProviderCredential` via `with_api_key`; the library itself does not read environment variables.

`build_request(&request)` validates and translates offline before credential resolution or HTTP. `list_models` returns bounded results and capability fields when reported; `None` means unknown, not unsupported. The adapter does not infer vision, limits, or costs from a model ID. Treat raw discovery data as potentially sensitive. Anthropic cursors go back to the same endpoint; other adapters reject pagination options.

## Model and tool controls

Set `max_output_tokens`, optional `temperature` and `top_p`, and the provider's supported `Reasoning` mode (`Default`, `Disabled`, `Enabled`, or `Adaptive`). Validation is API-specific. For example, explicit Anthropic thinking budgets must be at least 1024 and below the output ceiling; DeepSeek requires disabled thinking to use sampling or a named/required tool. OpenAI accepts reasoning effort rather than a thinking budget. The remote model can still reject a supported API option.

Tools are `ToolSpec` declarations with object schemas. `tool_choice` controls auto, none, required, or named choice where supported. `tool_options` can mark declared tools as strict. DeepSeek strict mode requires an explicitly `/beta/chat/completions` endpoint and all declared tools strict; it does not support the explicit parallel control. `parallel_tool_calls` in supporting adapters affects *generation*, not [local execution or retries](tools.md#run-independent-tools-in-parallel). Hosted tools are not supported. Request controls do not grant tool authority or validate a tool implementation's effects.

Use `OutputFormat::JsonObject` or `OutputFormat::JsonSchema { name, schema, strict }` to enable the native format. `Text` is the default. Unsupported combinations fail offline rather than simulating a constraint with a prompt. Model-dependent schema support still applies. `generate_structured::<T>(&provider, &request, cancel)` requires a completed stop, checks JSON or schema locally, and deserializes to `T` without exposing an invalid answer. This is separate from [engine typed turns](turns.md#request-a-typed-answer) and [standalone parsers](messages.md#parse-a-completed-answer).

## Stream and replay history

Use `generate` to drain the stream for you or pass a bounded event channel to `Provider::stream` and drain it concurrently. Only the returned entry and the `Completed` snapshot are authoritative; discard previews on error. Tool fragments are never executable. Native protocol termination and HTTP EOF must both succeed. For an OpenAI Chat compatible router that omits `[DONE]`, set `ChatStreamTermination::FinishReasonAndEof` to accept a successful EOF after a valid finish reason. This is not a fallback and does not accept an interrupted transport.

Generated assistant entries end in a native `Replay` block bound to API, requested model, format, and revision. Compatible replay is checked against visible content and is sent in native form. Responses uses `store: false` and opaque encrypted reasoning; Anthropic preserves thinking/signature and redacted blocks; DeepSeek preserves reasoning across tool continuations. Do not edit a replay block or log its contents. It is not cryptographic authentication or encrypted storage.

Cross-provider, cross-model, or cross-protocol projection can drop foreign replay and reasoning and retain supported text/tool calls. It is lossy and can refuse unsupported order or blocks. This only translates history; choosing a different provider at runtime is the explicit [fallback policy](reliability.md#model-recovery-and-fallback). Version, role ordering, completed status, tool resolution and replay are checked; no silent repair of an incompatible history. OpenAI supports a developer role; the other adapters do not translate it to another role.

## Images in tool results

Supported user images are static PNG, JPEG, WebP and GIF, or valid HTTPS URLs on a vision-capable model. The SDK validates bounded inline bytes; providers fetch user URLs themselves. Aggregate inline decode cap is 6 MiB and dimensions at most 8192, subject to the decoder's work limits. No audio, video, or arbitrary files. See [image inputs](turns.md#send-text-and-images) for the engine's smaller transport limits.

Choose `config.tool_images = ToolImagePolicy::for_model(&discovered, profile)`, `Vision(ImageLimits)`, or `TextOnly`. `Auto` uses a conservative 2000 × 2000 / 4.5 MiB base64 profile; DeepSeek defaults to text-only. Supported image reads from object or shell workspaces become native parts on Responses and successful Anthropic tool replies. Chat-compatible APIs attach them after sibling tool replies; Anthropic error images use the attachment path as well. Resize or a text-only explanation is part of the outbound projection only. Stored tool results are unchanged. Tool-result URLs are not fetched.

## Retries and timeouts

Native generation and discovery retry eligible transient network, server, and rate-limit failures. Defaults: three retries after the initial attempt, exponential backoff from 250 ms to 5 seconds, honoring `Retry-After` even beyond that cap. Disable transport retries with `config.retry.retries = 0`. Authentication, permission, billing, exhausted quota, invalid input, protocol, and cancellation errors are not retried. Generation does not retry after its first event reaches the caller. A retry can repeat billed work even if no event was delivered.

`config.timeout` defaults to 120 seconds for the entire operation, including credential resolution, backoff, reads and event-channel backpressure. `PhaseTimeouts { connect, first_event, stream_idle }` can bound generation phases inside that total. First event includes headers and decode; keepalives do not reset decoded-event idle time. Timed-out or cancelled results are discarded. A bounded CPU validation task already running can finish later but cannot issue HTTP. The synchronous offline builder has no async timeout.

## Diagnostics and observation

- `ModelError` reports a sanitized kind, optional typed cause, and safe HTTP status/request ID when available. It does not expose raw response bodies. Known codes distinguish overflow, missing model, permission, billing and quota; unknown codes fall back to status. A normal output-length cutoff is a finish reason, not a transport error.
- `ObservedProvider` reports operation start, completion/failure, first-event latency and normalized usage to an app observer. Use a fast nonblocking observer. Missing counts are not errors. Dropping an operation can leave no terminal operation callback.
- `config.attempt_tap = Some(AttemptTap::new(alias, sender)?)` reports physical native generation sends, safe response metadata, and finish/abandon outcomes. It drops events if the channel is full or closed. Use a non-secret alias; this is best-effort observation, not a durable receipt or a hook that can alter work. [Runtime observations](reliability.md#runtime-hooks) describe logical agent decisions and recovery separately.

## Prompt caching and token accounting

| Provider | Controls |
|---|---|
| Anthropic | `PromptCache::Anthropic { markers }`: up to four exact system/user text or user-image breakpoints; optional 5-minute or 1-hour TTL, longer-lived first. |
| OpenAI | `PromptCache::OpenAi` for stable key and optional legacy retention. Modern `OpenAiResponsesCache` supports implicit/explicit mode, 30-minute/12-hour request TTL, and up to four explicit markers (three with implicit mode). Do not mix modern and legacy retention. |
| DeepSeek | Implicit prefix caching only; manual controls are rejected. |

Controls do not change stored history, ensure a hit or replace provider-specific minimum prefix lengths. `usage::statistics(&usage)` projects returned input, output, total, reasoning, cached reads/writes, and cold input. Unknown counts stay unknown. Reasoning is not counted twice. Raw reported usage is preserved; no inferred prices or cache hit predictions.

Use `estimate_input_tokens(&provider, &request, EstimationEncoding::Auto)` for approximate sizing before sending. It tokenizes translated request JSON locally, including tool and output schemas. Unknown model IDs use a labelled `o200k_base` proxy; encoding overrides are available. The estimator flags images and opaque replay it omits. This is neither a billed count nor a hard upper bound and does not override actual usage.
