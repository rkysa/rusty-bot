#![doc = include_str!("../README.md")]
mod attempts;
pub use attempts::{AttemptEvent, AttemptStage, AttemptTap, PhaseTimeouts};
mod credentials;
mod embeddings;
pub use embeddings::{
    Embedding, EmbeddingConfig, EmbeddingProvider, EmbeddingRequest, EmbeddingResponse,
    EmbeddingUsage, OpenAIEmbeddingProvider,
};
#[cfg(test)]
mod embedding_tests;
pub mod image_normalize;
pub mod image_validation;
mod tool_media;
#[cfg(test)]
mod tool_media_tests;
pub use tool_media::ToolImagePolicy;
mod model_types;
pub use credentials::{
    CredentialRequest, CredentialResolver, ProviderCredential, StaticCredentialResolver,
};
pub use model_types::{ImageLimits, MAX_TOOL_IMAGE_BYTES};
pub use rusty_bot_messages::ToolSpec;
pub use rusty_bot_messages as messages;
pub use rusty_bot_messages as rusty_bot_session;
pub use rusty_bot_messages::{
    EffectCertainty, FailureContext, FailurePhase, ModelError, ModelErrorCause, ModelErrorKind,
    RecoveryDisposition,
};
mod batch;
pub use batch::{
    BatchCounts, BatchHandle, BatchItemResult, BatchJob, BatchOutcome, BatchProvider, BatchRequest,
    BatchResults, BatchStatus, BatchTranslator,
};
mod capabilities;
mod estimation;
pub use estimation::{estimate_input_tokens, EstimationEncoding, TokenEstimate};
mod discovery;
#[cfg(test)]
mod estimation_tests;
pub use capabilities::ModelCapabilities;
mod convenience;
pub use convenience::{
    generate, generate_structured, parse_structured, Observation, ObservedOperation,
    ObservedProvider, Observer, StructuredResponse,
};
mod cache;
#[cfg(test)]
mod convenience_tests;
mod error;
pub mod usage;
pub use cache::{
    AnthropicCacheTtl, CacheMarker, OpenAiCacheRetention, OpenAiResponsesCache,
    OpenAiResponsesCacheMode, OpenAiResponsesCacheTtl, PromptCache,
};
#[cfg(test)]
mod cache_tests;
#[cfg(test)]
mod discovery_tests;
#[cfg(test)]
mod extra_tests;
#[cfg(test)]
mod http_tests;
#[cfg(test)]
mod image_url_tests;
#[cfg(test)]
mod live_fixture_tests;
#[cfg(test)]
mod portable_tests;
mod request;
mod retry;
#[cfg(test)]
mod retry_tests;
#[cfg(test)]
mod settings_tests;
mod sse;
#[cfg(test)]
mod tests;
mod transport;
mod wire;

use async_trait::async_trait;
pub use discovery::{DiscoveredModel, DiscoveryRequest, ModelPage};
pub use retry::RetryPolicy;
use rusty_bot_messages::{ChatHistory, HistoryEntry, MessageStreamEvent, MessageStreamPayload};
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use transport::{NativeAuth, NativeTransport};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OpenAIProtocol {
    #[default]
    Responses,
    ChatCompletions,
}
/// Completion policy for OpenAI Chat Completions streams.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ChatStreamTermination {
    /// Require the standard `[DONE]` marker.
    #[default]
    RequireDone,
    /// Accept a clean HTTP EOF after a validated finish-reason chunk, even without `[DONE]`.
    FinishReasonAndEof,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Api {
    Responses,
    Chat,
    Anthropic,
    Deepseek,
}
impl Api {
    fn provider(self) -> &'static str {
        match self {
            Self::Responses | Self::Chat => "openai",
            Self::Anthropic => "anthropic",
            Self::Deepseek => "deepseek",
        }
    }
    fn format(self) -> &'static str {
        match self {
            Self::Responses => "responses.output",
            Self::Chat => "chat.message",
            Self::Anthropic => "messages.content",
            Self::Deepseek => "chat.reasoning_message",
        }
    }
}

/// Reasoning controls are model/API dependent and may be rejected remotely.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Reasoning {
    #[default]
    Default,
    Disabled,
    Enabled {
        effort: Option<ReasoningEffort>,
        budget_tokens: Option<u32>,
    },
    Adaptive {
        effort: Option<ReasoningEffort>,
    },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReasoningEffort {
    Minimal,
    Low,
    Medium,
    High,
    XHigh,
    Max,
}
impl ReasoningEffort {
    fn as_str(self) -> &'static str {
        match self {
            Self::Minimal => "minimal",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::XHigh => "xhigh",
            Self::Max => "max",
        }
    }
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ToolChoice {
    #[default]
    Auto,
    None,
    Required,
    Named {
        name: String,
    },
}

/// Per-tool provider request controls. These do not execute tools or validate arguments locally.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolOptions {
    /// Request the provider's strict schema mode; `None` leaves its default unchanged.
    pub strict: Option<bool>,
}

/// Provider-native output constraint. Use `generate_structured` for checked typed output.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "format", rename_all = "snake_case")]
pub enum OutputFormat {
    #[default]
    Text,
    JsonObject,
    JsonSchema {
        name: String,
        schema: Value,
        strict: bool,
    },
}

/// Endpoint is the complete POST URL, not a base URL. Never inferred from credentials.
#[derive(Clone)]
pub struct ProviderConfig {
    pub endpoint: String,
    pub model: String,
    /// Bounds the whole operation, including validation, resolution and downstream backpressure.
    /// A bounded, noninterruptible CPU validation job may finish after timeout or cancellation.
    pub timeout: Duration,
    /// Optional tighter limits within the whole generation deadline.
    pub phase_timeouts: PhaseTimeouts,
    /// Nonblocking diagnostic events for physical native generation attempts.
    pub attempt_tap: Option<AttemptTap>,
    /// Retry settings for transient errors before any event is emitted.
    pub retry: RetryPolicy,
    pub max_output_tokens: u32,
    /// Capabilities of the configured model for images returned by tools.
    pub tool_images: ToolImagePolicy,
    /// Legacy Anthropic thinking budget; mutually exclusive with non-default `reasoning`.
    pub thinking_budget: Option<u32>,
    pub reasoning: Reasoning,
    pub temperature: Option<f64>,
    pub top_p: Option<f64>,
    pub tool_choice: ToolChoice,
    /// Provider request options keyed by declared tool name; unknown names are rejected.
    pub tool_options: BTreeMap<String, ToolOptions>,
    /// Provider request control, not a guarantee about local agent execution.
    pub parallel_tool_calls: Option<bool>,
    /// Native provider output constraint, defaulting to unconstrained text.
    pub output_format: OutputFormat,
    pub prompt_cache: Option<PromptCache>,
    /// Non-default termination is supported only for OpenAI Chat Completions.
    pub chat_stream_termination: ChatStreamTermination,
    /// Explicit GET URL for model discovery; never derived from server responses.
    pub list_models_endpoint: Option<String>,
}
impl std::fmt::Debug for ProviderConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ProviderConfig([REDACTED])")
    }
}
impl ProviderConfig {
    pub fn new(endpoint: impl Into<String>, model: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            model: model.into(),
            timeout: Duration::from_secs(120),
            phase_timeouts: PhaseTimeouts::default(),
            attempt_tap: None,
            retry: RetryPolicy::default(),
            max_output_tokens: 4096,
            tool_images: ToolImagePolicy::default(),
            thinking_budget: None,
            reasoning: Reasoning::Default,
            temperature: None,
            top_p: None,
            tool_choice: ToolChoice::Auto,
            tool_options: BTreeMap::new(),
            parallel_tool_calls: None,
            output_format: OutputFormat::Text,
            prompt_cache: None,
            chat_stream_termination: ChatStreamTermination::RequireDone,
            list_models_endpoint: None,
        }
    }
}

/// Completed, tool-resolved rich context. IDs and timestamps remain caller-owned.
#[derive(Clone, Debug)]
pub struct GenerationRequest {
    pub message_id: String,
    pub history: ChatHistory,
    pub tools: Vec<ToolSpec>,
}

/// No tool execution, persistence, or protocol fallback. Returned entries are authoritative.
/// A failed stream never emits Completed. The caller must discard provisional output on error.
#[async_trait]
pub trait Provider: Send + Sync {
    /// Configured model identity, if known to the provider.
    fn model_id(&self) -> Option<&str> {
        None
    }
    /// Provider API identity, if known; does not identify endpoint or account.
    fn provider_id(&self) -> Option<&str> {
        None
    }
    fn output_format(&self) -> &OutputFormat {
        &OutputFormat::Text
    }
    /// Configured maximum output tokens, if known. This is not the model's
    /// combined input/output context window.
    fn max_output_tokens(&self) -> Option<u32> {
        None
    }
    /// Optional whole-operation budget, also honored by observation wrappers.
    fn operation_timeout(&self) -> Option<Duration> {
        None
    }
    /// Upper bound on physical sends for one stream invocation, including retries.
    /// None means the adapter cannot participate in a hard attempt budget.
    fn max_wire_attempts(&self) -> Option<u32> {
        None
    }
    /// Create an operation-scoped provider with a lower configured output ceiling.
    fn capped(&self, _cap: u32) -> Result<Arc<dyn Provider>, ModelError> {
        Err(ModelError::unsupported(
            "adapter does not support lowering the output ceiling",
        ))
    }
    /// Whether the adapter's offline translation enforces the complete tool catalog and
    /// configured output format. Opaque adapters are not automatic fallback targets.
    fn supports_checked_fallback(&self) -> bool {
        false
    }
    /// Scope tool configuration to a final-answer correction. Returning None means
    /// the adapter has no persistent tool controls: an empty request catalog is sufficient.
    fn for_answer_repair(&self) -> Option<Arc<dyn Provider>> {
        None
    }
    /// Strict offline translation, performed before credential resolution or HTTP.
    fn build_request(&self, request: &GenerationRequest) -> Result<Value, ModelError>;
    async fn list_models(
        &self,
        request: DiscoveryRequest,
        cancel: CancellationToken,
    ) -> Result<ModelPage, ModelError>;
    async fn stream(
        &self,
        request: &GenerationRequest,
        events: mpsc::Sender<MessageStreamEvent>,
        cancel: CancellationToken,
    ) -> Result<HistoryEntry, ModelError>;
}

#[derive(Clone)]
struct Client {
    config: ProviderConfig,
    api: Api,
    transport: NativeTransport,
    discovery: discovery::Discovery,
}
impl Client {
    fn new(
        config: ProviderConfig,
        api: Api,
        resolver: Arc<dyn CredentialResolver>,
    ) -> Result<Self, ModelError> {
        if config.model.trim().is_empty()
            || config.timeout.is_zero()
            || !config.phase_timeouts.valid(config.timeout)
            || config.max_output_tokens == 0
            || (api != Api::Chat
                && config.chat_stream_termination != ChatStreamTermination::RequireDone)
            || config
                .thinking_budget
                .is_some_and(|b| api != Api::Anthropic || b < 1024 || b >= config.max_output_tokens)
        {
            return Err(invalid("invalid provider configuration"));
        }
        let auth = if api == Api::Anthropic {
            NativeAuth::Anthropic
        } else {
            NativeAuth::Bearer
        };
        request::validate_config(api, &config)?;
        let discovery = discovery::Discovery::new(&config, api, resolver.clone())?;
        let transport = NativeTransport::configured(
            &config.endpoint,
            resolver,
            auth,
            config.phase_timeouts.connect,
        )?;
        Ok(Self {
            config,
            api,
            transport,
            discovery,
        })
    }
    async fn stream(
        &self,
        request: &GenerationRequest,
        events: mpsc::Sender<MessageStreamEvent>,
        cancel: CancellationToken,
    ) -> Result<HistoryEntry, ModelError> {
        if cancel.is_cancelled() {
            return Err(ModelError::cancelled());
        }
        let deadline = tokio::time::Instant::now()
            .checked_add(self.config.timeout)
            .ok_or_else(|| invalid("provider timeout is too large"))?;
        let child = cancel.child_token();
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(ModelError::cancelled()),
            result = tokio::time::timeout_at(deadline, async {
                let timed_out = || attempts::timeout_error(ModelErrorCause::Deadline);
                // The borrowed request must be owned before moving it to a 'static worker.
                let owned = request.clone();
                // Cloning borrowed input cannot be preempted, but it must not
                // buy a new validation or HTTP budget after the deadline.
                if tokio::time::Instant::now() >= deadline {
                    return Err(timed_out());
                }
                if child.is_cancelled() {
                    return Err(ModelError::cancelled());
                }
                let config = self.config.clone();
                let api = self.api;
                let body = tokio::task::spawn_blocking(move || request::build(api, &config, &owned))
                    .await
                    .map_err(|_| invalid("request validation failed"))??;
                if tokio::time::Instant::now() >= deadline {
                    return Err(timed_out());
                }
                if child.is_cancelled() {
                    return Err(ModelError::cancelled());
                }
                self.retry_stream(request, &body, &events, child.clone(), deadline).await
            }) =>
                result.unwrap_or_else(|_| Err(attempts::timeout_error(ModelErrorCause::Deadline))),
        };
        child.cancel();
        // Errors are returned, not delivered through a potentially blocked event sink.
        result
    }
    async fn retry_stream(
        &self,
        request: &GenerationRequest,
        body: &Value,
        events: &mpsc::Sender<MessageStreamEvent>,
        cancel: CancellationToken,
        deadline: tokio::time::Instant,
    ) -> Result<HistoryEntry, ModelError> {
        let operation = attempts::operation_id();
        for retry in 0..=self.config.retry.retries {
            if cancel.is_cancelled() {
                return Err(ModelError::cancelled());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(attempts::timeout_error(ModelErrorCause::Deadline));
            }
            let mut emitted = false;
            let mut trace = attempts::Attempt::new(
                self.config.attempt_tap.as_ref(),
                operation,
                retry.saturating_add(1),
                self.config.phase_timeouts.first_event,
            );
            let mut result = self
                .run(
                    request,
                    body,
                    events,
                    cancel.clone(),
                    &mut emitted,
                    &mut trace,
                )
                .await;
            if let Err(err) = &mut result {
                err.error.wire_attempt = trace.sent_ordinal();
            }
            trace.finish(result.as_ref().err().map(|e| e.error.as_ref()), emitted);
            match result {
                Ok(entry) => return Ok(entry),
                Err(error)
                    if !emitted && retry < self.config.retry.retries && error.retryable() =>
                {
                    let delay = self.config.retry.delay(retry, error.retry_after);
                    if delay >= deadline.saturating_duration_since(tokio::time::Instant::now()) {
                        return Err(ModelError {
                            status: error.error.status,
                            provider_request_id: error.error.provider_request_id,
                            retry_after_ms: error.error.retry_after_ms,
                            wire_attempt: error.error.wire_attempt,
                            ..attempts::timeout_error(ModelErrorCause::Deadline)
                        });
                    }
                    retry::sleep(delay).await;
                }
                Err(error) => return Err(*error.error),
            }
        }
        unreachable!()
    }
    async fn run(
        &self,
        request: &GenerationRequest,
        body: &Value,
        events: &mpsc::Sender<MessageStreamEvent>,
        cancel: CancellationToken,
        emitted: &mut bool,
        trace: &mut attempts::Attempt<'_>,
    ) -> Result<HistoryEntry, retry::AttemptError> {
        let mut until = trace.first;
        let mut response = attempts::bounded(
            until,
            ModelErrorCause::FirstEventTimeout,
            self.transport.post(
                self.api.provider(),
                &self.config.model,
                body,
                cancel,
                Some(trace),
            ),
        )
        .await??;
        let mut sse = sse::Sse::default();
        let mut decoder = wire::Decoder::new(self.api, &self.config.model, &request.message_id);
        response.check_value(
            &serde_json::json!({"model": self.config.model, "id": request.message_id}),
        )?;
        let mut sequence = 0;
        let mut suffix = String::new();
        while let Some(chunk) = attempts::bounded(
            until,
            if *emitted {
                ModelErrorCause::IdleTimeout
            } else {
                ModelErrorCause::FirstEventTimeout
            },
            response.next_chunk(),
        )
        .await
        .and_then(|r| r)
        .map_err(|e| stream_error(e, &response))?
        {
            for data in sse.push(&chunk).map_err(|e| stream_error(e, &response))? {
                for event in decoder
                    .push_checked(&data, |value| response.check_value(value))
                    .map_err(|error| stream_error(error, &response))?
                {
                    check_event(&response, &mut suffix, &event)?;
                    start(events, &request.message_id, &mut sequence, emitted).await?;
                    send(events, &request.message_id, &mut sequence, event).await?;
                    until = self
                        .config
                        .phase_timeouts
                        .stream_idle
                        .and_then(|d| tokio::time::Instant::now().checked_add(d));
                }
            }
        }
        if let Some(data) = sse.finish().map_err(|e| stream_error(e, &response))? {
            for event in decoder
                .push_checked(&data, |value| response.check_value(value))
                .map_err(|error| stream_error(error, &response))?
            {
                check_event(&response, &mut suffix, &event)?;
                start(events, &request.message_id, &mut sequence, emitted).await?;
                send(events, &request.message_id, &mut sequence, event).await?;
            }
        }
        for event in decoder.eof(self.config.chat_stream_termination) {
            check_event(&response, &mut suffix, &event)?;
            start(events, &request.message_id, &mut sequence, emitted).await?;
            send(events, &request.message_id, &mut sequence, event).await?;
        }
        let mut entry = decoder.finish().map_err(|e| stream_error(e, &response))?;
        if let Some(id) = response.provider_request_id() {
            entry
                .metadata
                .insert("request_id".into(), Value::String(id.into()));
        }
        response.check_value(&serde_json::to_value(&entry).map_err(|_| protocol())?)?;
        start(events, &request.message_id, &mut sequence, emitted).await?;
        send(
            events,
            &request.message_id,
            &mut sequence,
            MessageStreamPayload::Completed {
                response: Box::new(entry.clone()),
            },
        )
        .await?;
        Ok(entry)
    }
}
fn stream_error(mut error: ModelError, response: &transport::NativeResponse) -> ModelError {
    error.status = Some(200);
    error.provider_request_id = response.provider_request_id().map(str::to_owned);
    error
}
fn check_event(
    response: &transport::NativeResponse,
    suffix: &mut String,
    event: &MessageStreamPayload,
) -> Result<(), ModelError> {
    match event {
        MessageStreamPayload::BlockDelta { delta, .. } => response.check_delta(suffix, delta),
        MessageStreamPayload::BlockStart { block, .. } => {
            response.check_value(&serde_json::to_value(block).map_err(|_| protocol())?)
        }
        _ => Ok(()),
    }
}
async fn start(
    events: &mpsc::Sender<MessageStreamEvent>,
    id: &str,
    sequence: &mut u64,
    emitted: &mut bool,
) -> Result<(), ModelError> {
    if !*emitted {
        send(events, id, sequence, MessageStreamPayload::Start).await?;
        *emitted = true;
    }
    Ok(())
}
async fn send(
    events: &mpsc::Sender<MessageStreamEvent>,
    id: &str,
    sequence: &mut u64,
    event: MessageStreamPayload,
) -> Result<(), ModelError> {
    *sequence += 1;
    events
        .send(MessageStreamEvent {
            message_id: id.into(),
            sequence: *sequence,
            event,
        })
        .await
        .map_err(|_| ModelError::cancelled())
}
fn invalid(message: &'static str) -> ModelError {
    ModelError::new(ModelErrorKind::InvalidRequest, message, false)
}
fn protocol() -> ModelError {
    ModelError::new(
        ModelErrorKind::Protocol,
        "invalid or unsupported provider stream",
        false,
    )
}
fn unsupported() -> ModelError {
    ModelError::unsupported("content is outside this provider's supported subset")
}

pub struct OpenAIProvider(Client);
pub struct AnthropicProvider(Client);
pub struct DeepseekProvider(Client);
fn base_config(
    base: &str,
    model: impl Into<String>,
    suffix: &str,
) -> Result<ProviderConfig, ModelError> {
    let url = discovery::validate_url(base)?;
    let mut prefix = url.to_string();
    while prefix.ends_with('/') {
        prefix.pop();
    }
    let mut config = ProviderConfig::new(format!("{prefix}/{suffix}"), model);
    config.list_models_endpoint = Some(format!("{prefix}/models"));
    Ok(config)
}
fn static_resolver(key: ProviderCredential) -> Arc<dyn CredentialResolver> {
    Arc::new(StaticCredentialResolver::new(key))
}
impl OpenAIProvider {
    pub fn from_base_url(
        base: &str,
        model: impl Into<String>,
        resolver: Arc<dyn CredentialResolver>,
    ) -> Result<Self, ModelError> {
        Self::from_base_url_with_protocol(base, model, OpenAIProtocol::Responses, resolver)
    }
    pub fn from_base_url_with_protocol(
        base: &str,
        model: impl Into<String>,
        protocol: OpenAIProtocol,
        resolver: Arc<dyn CredentialResolver>,
    ) -> Result<Self, ModelError> {
        let suffix = match protocol {
            OpenAIProtocol::Responses => "responses",
            OpenAIProtocol::ChatCompletions => "chat/completions",
        };
        Self::with_protocol(base_config(base, model, suffix)?, protocol, resolver)
    }
    pub fn with_api_key(
        config: ProviderConfig,
        key: ProviderCredential,
    ) -> Result<Self, ModelError> {
        Self::new(config, static_resolver(key))
    }
    pub fn with_protocol_and_api_key(
        config: ProviderConfig,
        protocol: OpenAIProtocol,
        key: ProviderCredential,
    ) -> Result<Self, ModelError> {
        Self::with_protocol(config, protocol, static_resolver(key))
    }

    /// Responses is the default. Chat Completions must be selected explicitly.
    pub fn new(
        config: ProviderConfig,
        resolver: Arc<dyn CredentialResolver>,
    ) -> Result<Self, ModelError> {
        Self::with_protocol(config, OpenAIProtocol::default(), resolver)
    }
    pub fn with_protocol(
        config: ProviderConfig,
        protocol: OpenAIProtocol,
        resolver: Arc<dyn CredentialResolver>,
    ) -> Result<Self, ModelError> {
        Ok(Self(Client::new(
            config,
            match protocol {
                OpenAIProtocol::Responses => Api::Responses,
                OpenAIProtocol::ChatCompletions => Api::Chat,
            },
            resolver,
        )?))
    }
}
impl AnthropicProvider {
    pub fn from_base_url(
        base: &str,
        model: impl Into<String>,
        resolver: Arc<dyn CredentialResolver>,
    ) -> Result<Self, ModelError> {
        Self::new(base_config(base, model, "messages")?, resolver)
    }
    pub fn with_api_key(
        config: ProviderConfig,
        key: ProviderCredential,
    ) -> Result<Self, ModelError> {
        Self::new(config, static_resolver(key))
    }

    pub fn new(
        config: ProviderConfig,
        resolver: Arc<dyn CredentialResolver>,
    ) -> Result<Self, ModelError> {
        Ok(Self(Client::new(config, Api::Anthropic, resolver)?))
    }
}
impl DeepseekProvider {
    pub fn from_base_url(
        base: &str,
        model: impl Into<String>,
        resolver: Arc<dyn CredentialResolver>,
    ) -> Result<Self, ModelError> {
        Self::new(base_config(base, model, "chat/completions")?, resolver)
    }
    pub fn with_api_key(
        config: ProviderConfig,
        key: ProviderCredential,
    ) -> Result<Self, ModelError> {
        Self::new(config, static_resolver(key))
    }

    pub fn new(
        config: ProviderConfig,
        resolver: Arc<dyn CredentialResolver>,
    ) -> Result<Self, ModelError> {
        Ok(Self(Client::new(config, Api::Deepseek, resolver)?))
    }
}
macro_rules! provider {
    ($ty:ty) => {
        impl std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(concat!(stringify!($ty), "([REDACTED])"))
            }
        }
        #[async_trait]
        impl Provider for $ty {
            fn model_id(&self) -> Option<&str> {
                Some(&self.0.config.model)
            }
            fn provider_id(&self) -> Option<&str> {
                Some(self.0.api.provider())
            }
            fn max_output_tokens(&self) -> Option<u32> {
                Some(self.0.config.max_output_tokens)
            }
            fn operation_timeout(&self) -> Option<Duration> {
                Some(self.0.config.timeout)
            }
            fn supports_checked_fallback(&self) -> bool {
                true
            }
            fn for_answer_repair(&self) -> Option<Arc<dyn Provider>> {
                let mut client = self.0.clone();
                client.config.tool_choice = ToolChoice::Auto;
                client.config.tool_options.clear();
                client.config.parallel_tool_calls = None;
                Some(Arc::new(Self(client)))
            }
            fn max_wire_attempts(&self) -> Option<u32> {
                self.0.config.retry.retries.checked_add(1)
            }
            fn capped(&self, cap: u32) -> Result<Arc<dyn Provider>, ModelError> {
                if cap == 0
                    || cap > self.0.config.max_output_tokens
                    || self.0.config.thinking_budget.is_some_and(|b| b >= cap)
                {
                    return Err(invalid("invalid output ceiling"));
                }
                let mut client = self.0.clone();
                client.config.max_output_tokens = cap;
                request::validate_config(client.api, &client.config)?;
                Ok(Arc::new(Self(client)))
            }
            fn output_format(&self) -> &OutputFormat {
                &self.0.config.output_format
            }
            fn build_request(&self, request: &GenerationRequest) -> Result<Value, ModelError> {
                request::build(self.0.api, &self.0.config, request)
            }
            async fn list_models(
                &self,
                request: DiscoveryRequest,
                cancel: CancellationToken,
            ) -> Result<ModelPage, ModelError> {
                self.0.discovery.list(request, cancel).await
            }
            async fn stream(
                &self,
                request: &GenerationRequest,
                events: mpsc::Sender<MessageStreamEvent>,
                cancel: CancellationToken,
            ) -> Result<HistoryEntry, ModelError> {
                self.0.stream(request, events, cancel).await
            }
        }
    };
}
provider!(OpenAIProvider);
provider!(AnthropicProvider);
provider!(DeepseekProvider);

#[cfg(test)]
mod tool_options_tests;

#[cfg(test)]
mod batch_tests;

#[cfg(test)]
mod identity_tests {
    use super::*;

    struct NoopObserver;
    impl Observer for NoopObserver {
        fn observe(&self, _: Observation) {}
    }

    #[test]
    fn concrete_and_observed_provider_identity() {
        let config = || ProviderConfig::new("https://example.invalid/v1/messages", "model-α");
        let key = || ProviderCredential::new("offline-fixture".to_string());
        let providers: Vec<(Arc<dyn Provider>, &str)> = vec![
            (
                Arc::new(OpenAIProvider::with_api_key(config(), key()).unwrap()),
                "openai",
            ),
            (
                Arc::new(
                    OpenAIProvider::with_protocol_and_api_key(
                        config(),
                        OpenAIProtocol::ChatCompletions,
                        key(),
                    )
                    .unwrap(),
                ),
                "openai",
            ),
            (
                Arc::new(AnthropicProvider::with_api_key(config(), key()).unwrap()),
                "anthropic",
            ),
            (
                Arc::new(DeepseekProvider::with_api_key(config(), key()).unwrap()),
                "deepseek",
            ),
        ];
        for (provider, expected) in providers {
            assert_eq!(provider.model_id(), Some("model-α"));
            assert_eq!(provider.provider_id(), Some(expected));
            let observed = ObservedProvider::new(provider, Arc::new(NoopObserver));
            assert_eq!(observed.model_id(), Some("model-α"));
            assert_eq!(observed.provider_id(), Some(expected));
        }
    }
}
