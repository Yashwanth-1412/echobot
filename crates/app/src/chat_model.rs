//! OpenAI-compatible HTTPS/SSE `ChatModel` adapter for OpenAI, OpenRouter,
//! Ollama, LM Studio, and custom endpoints.
//!
//! The adapter owns all network I/O and runtime-only authentication header
//! injection. API keys are accepted only as per-call `Option<&str>` references,
//! validated before header construction, marked sensitive on the request
//! header, and never stored in configuration, serialized into payloads,
//! included in debug output, or embedded in errors. API keys are also scrubbed
//! from non-success HTTP error bodies before surfacing as events or errors.
//! Streamed provider text (including HTTP 200 SSE error events) passes through
//! the core reducer unchanged, so `RuntimeHandle` remains responsible for
//! piping all surfaced provider text and error strings through the application
//! `SecretRedactor` before logging or persisting them once that module is
//! integrated.

use std::collections::HashSet;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use core::protocol::{
    Block, Capabilities, CoreError, EventId, EventPayload, ItemKind, StopReason, StopReasonSource,
    ToolCallId, Turn, TurnId, TurnTerminalStatus, Usage, UsageUpdateMode,
};
use core::reducers::ReducedEvent;
use core::reducers::openai_sse::{OpenAiSseConfig, OpenAiSseReducer, SseLimits};
use futures_util::StreamExt;
use futures_util::future::{Either, select};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderName, HeaderValue};
use reqwest::{Client, Url, redirect};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{mpsc, watch};

/// Maximum bytes read from a non-success HTTP error response body.
pub const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;

/// Maximum bytes embedded in provider error details and emitted error events.
pub const MAX_ERROR_DETAIL_BYTES: usize = 4096;

/// Maximum bytes read from a `GET {base}/models` response body.
pub const MAX_MODELS_BODY_BYTES: usize = 512 * 1024;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(300);
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

const HTTP_REFERER_HEADER: &str = "http-referer";
const X_TITLE_HEADER: &str = "x-title";

/// Built-in OpenAI-compatible endpoint profiles.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EndpointPreset {
    /// OpenAI public API.
    OpenAi,
    /// OpenRouter API.
    OpenRouter,
    /// Local Ollama OpenAI-compatible endpoint.
    OllamaLocal,
    /// Local LM Studio OpenAI-compatible endpoint.
    LmStudioLocal,
}

impl EndpointPreset {
    /// Returns the canonical base URL for this preset.
    #[must_use]
    pub const fn base_url(self) -> &'static str {
        match self {
            Self::OpenAi => "https://api.openai.com/v1",
            Self::OpenRouter => "https://openrouter.ai/api/v1",
            Self::OllamaLocal => "http://127.0.0.1:11434/v1",
            Self::LmStudioLocal => "http://127.0.0.1:1234/v1",
        }
    }

    /// Returns a human-readable preset label.
    #[must_use]
    pub const fn display_name(self) -> &'static str {
        match self {
            Self::OpenAi => "OpenAI",
            Self::OpenRouter => "OpenRouter",
            Self::OllamaLocal => "Ollama",
            Self::LmStudioLocal => "LM Studio",
        }
    }
}

/// Errors returned by the OpenAI-compatible `ChatModel` adapter.
///
/// Variants never contain raw endpoint URLs, request headers, or API keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChatModelError {
    /// Base endpoint URL failed validation.
    InvalidEndpoint {
        /// Static reason code that never echoes the raw URL.
        reason: &'static str,
    },
    /// API key cannot be placed in an HTTP header.
    InvalidApiKey {
        /// Static reason code that never echoes the key.
        reason: &'static str,
    },
    /// Configured extra header has an invalid value.
    InvalidHeader {
        /// Header name only.
        header: &'static str,
        /// Static reason code that never echoes the header value.
        reason: &'static str,
    },
    /// Building the underlying TLS-capable HTTP client failed.
    ClientBuild {
        /// Static reason code.
        reason: &'static str,
    },
    /// Request fields failed local validation.
    InvalidRequest {
        /// Static reason code.
        reason: &'static str,
    },
    /// Request serialization failed.
    RequestEncode {
        /// Serialization error detail.
        reason: String,
    },
    /// HTTP transport failed.
    Transport {
        /// Transport failure class without URL or headers.
        message: String,
    },
    /// Provider returned a non-success HTTP status.
    HttpStatus {
        /// Numeric HTTP status code.
        status: u16,
        /// Bounded, redacted provider detail.
        detail: String,
    },
    /// Response body exceeded the configured read cap.
    ResponseTooLarge {
        /// Maximum permitted bytes.
        limit: usize,
    },
    /// Model listing JSON could not be decoded.
    ResponseDecode {
        /// Decode failure detail.
        reason: String,
    },
    /// Event sink closed before terminal event delivery completed.
    SinkClosed,
}

impl fmt::Display for ChatModelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEndpoint { reason } => write!(f, "invalid endpoint: {reason}"),
            Self::InvalidApiKey { reason } => write!(f, "invalid API key: {reason}"),
            Self::InvalidHeader { header, reason } => {
                write!(f, "invalid {header} header: {reason}")
            }
            Self::ClientBuild { reason } => {
                write!(f, "failed to initialize HTTP client: {reason}")
            }
            Self::InvalidRequest { reason } => write!(f, "invalid chat model request: {reason}"),
            Self::RequestEncode { reason } => {
                write!(f, "failed to encode chat model request: {reason}")
            }
            Self::Transport { message } => write!(f, "chat model transport error: {message}"),
            Self::HttpStatus { status, detail } if detail.is_empty() => {
                write!(f, "provider returned HTTP status {status}")
            }
            Self::HttpStatus { status, detail } => {
                write!(f, "provider returned HTTP status {status}: {detail}")
            }
            Self::ResponseTooLarge { limit } => write!(f, "response exceeded {limit} byte limit"),
            Self::ResponseDecode { reason } => {
                write!(f, "failed to decode provider response: {reason}")
            }
            Self::SinkClosed => {
                f.write_str("event sink closed before terminal event was delivered")
            }
        }
    }
}

impl Error for ChatModelError {}

/// Configuration for [`OpenAiCompatChatModel`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenAiCompatConfig {
    /// Whether to send `stream_options: {"include_usage": true}` with streaming
    /// requests. Disable for local servers that reject `stream_options`.
    pub include_usage: bool,
    /// Optional OpenRouter `HTTP-Referer` header value; sent only when set.
    pub http_referer: Option<String>,
    /// Optional OpenRouter `X-Title` header value; sent only when set.
    pub x_title: Option<String>,
}

impl Default for OpenAiCompatConfig {
    fn default() -> Self {
        Self {
            include_usage: true,
            http_referer: None,
            x_title: None,
        }
    }
}

impl OpenAiCompatConfig {
    /// Creates a default configuration with usage streaming enabled.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Toggles `stream_options.include_usage` for streaming requests.
    #[must_use]
    pub fn with_include_usage(mut self, include_usage: bool) -> Self {
        self.include_usage = include_usage;
        self
    }

    /// Configures explicit OpenRouter attribution headers.
    #[must_use]
    pub fn with_openrouter_headers(
        mut self,
        http_referer: impl Into<String>,
        x_title: impl Into<String>,
    ) -> Self {
        self.http_referer = Some(http_referer.into());
        self.x_title = Some(x_title.into());
        self
    }
}

/// Validates and normalizes an OpenAI-compatible base URL.
///
/// Rejects empty values, whitespace/control characters, non-http(s) schemes,
/// embedded userinfo, query strings, fragments, and plaintext `http` endpoints
/// outside loopback hosts (`localhost`, `127.0.0.1`, `[::1]`). Trailing slashes
/// are removed so callers can append `/chat/completions` or `/models`.
///
/// # Errors
///
/// Returns [`ChatModelError::InvalidEndpoint`] without echoing the raw URL.
pub fn validate_base_url(raw: &str) -> Result<String, ChatModelError> {
    if raw.is_empty() {
        return Err(ChatModelError::InvalidEndpoint {
            reason: "endpoint must not be empty",
        });
    }
    if raw
        .chars()
        .any(|character| character.is_whitespace() || character.is_control())
    {
        return Err(ChatModelError::InvalidEndpoint {
            reason: "endpoint must not contain whitespace or control characters",
        });
    }
    let url = Url::parse(raw).map_err(|_| ChatModelError::InvalidEndpoint {
        reason: "endpoint is not a valid absolute URL",
    })?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(ChatModelError::InvalidEndpoint {
            reason: "endpoint scheme must be http or https",
        });
    }
    if !url.username().is_empty() || url.password().is_some() || authority_contains_at(raw) {
        return Err(ChatModelError::InvalidEndpoint {
            reason: "endpoint must not embed userinfo credentials",
        });
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(ChatModelError::InvalidEndpoint {
            reason: "endpoint must not include a query or fragment",
        });
    }
    if url.host_str().is_none() {
        return Err(ChatModelError::InvalidEndpoint {
            reason: "endpoint must include a host",
        });
    }
    if url.scheme() == "http" && !is_loopback_host(&url) {
        return Err(ChatModelError::InvalidEndpoint {
            reason: "plaintext http endpoints are allowed only for loopback hosts",
        });
    }
    let normalized = url.as_str().trim_end_matches('/');
    if normalized.is_empty() {
        return Err(ChatModelError::InvalidEndpoint {
            reason: "endpoint is not a valid absolute URL",
        });
    }
    Ok(normalized.to_owned())
}

/// Validates that an API key can be safely placed into an `Authorization`
/// header as a bearer token.
///
/// # Errors
///
/// Returns [`ChatModelError::InvalidApiKey`] without echoing the key.
pub fn validate_api_key(api_key: &str) -> Result<(), ChatModelError> {
    authorization_header(Some(api_key)).map(|_| ())
}

/// A model descriptor returned by [`OpenAiCompatChatModel::list_models`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelInfo {
    /// Provider-scoped model identifier.
    pub id: String,
    /// Optional human-readable display name when distinct from `id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// Optional owning organization or local server label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owned_by: Option<String>,
    /// Optional creation timestamp reported by the provider.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created: Option<u64>,
}

/// Type tag for OpenAI chat-completions tool calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChatToolCallType {
    /// Function call variant required by Chat Completions.
    Function,
}

/// Function payload inside a [`ChatToolCall`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatFunctionCall {
    /// Function name.
    pub name: String,
    /// Raw JSON argument object string.
    pub arguments: String,
}

/// Assistant tool invocation in OpenAI Chat Completions format.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatToolCall {
    /// Tool call identifier linking to the matching tool result.
    pub id: ToolCallId,
    /// Chat Completions tool call type (`function`).
    #[serde(rename = "type")]
    pub call_type: ChatToolCallType,
    /// Function name and arguments.
    pub function: ChatFunctionCall,
}

impl ChatToolCall {
    /// Creates a function tool call.
    #[must_use]
    pub fn function(id: ToolCallId, name: impl Into<String>, arguments: impl Into<String>) -> Self {
        Self {
            id,
            call_type: ChatToolCallType::Function,
            function: ChatFunctionCall {
                name: name.into(),
                arguments: arguments.into(),
            },
        }
    }
}

/// Tool descriptor supplied to a Chat Completions request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolDefinition {
    /// Function name exposed to the model.
    pub name: String,
    /// Description of the tool for the model.
    #[serde(default)]
    pub description: String,
    /// JSON Schema for the tool arguments.
    #[serde(default)]
    pub parameters: Value,
}

/// One OpenAI Chat Completions message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "snake_case")]
pub enum ChatMessage {
    /// System instructions.
    System {
        /// System prompt text.
        content: String,
    },
    /// User input.
    User {
        /// User message text.
        content: String,
    },
    /// Assistant text and optional tool calls.
    Assistant {
        /// Assistant text content, omitted when a tool-call-only turn.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content: Option<String>,
        /// Tool calls requested by the assistant.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        tool_calls: Vec<ChatToolCall>,
    },
    /// Tool execution result.
    Tool {
        /// Matching assistant tool call identifier.
        tool_call_id: ToolCallId,
        /// Tool output text.
        content: String,
    },
}

/// Inputs for one streamed Chat Completions request.
#[derive(Debug, Clone, PartialEq)]
pub struct ChatModelRequest {
    /// Active turn targeted by every emitted event.
    pub turn_id: TurnId,
    /// Provider model identifier.
    pub model_id: String,
    /// Conversation messages not including system instructions.
    pub messages: Vec<ChatMessage>,
    /// Optional system instructions prepended as a leading system message.
    pub system_instructions: Option<String>,
    /// Optional tool definitions exposed to the model.
    pub tools: Vec<ToolDefinition>,
    /// Optional maximum generated tokens.
    pub max_tokens: Option<u32>,
    /// Optional sampling temperature.
    pub temperature: Option<f64>,
    /// How provider usage updates should be reconciled.
    pub usage_mode: UsageUpdateMode,
}

impl ChatModelRequest {
    /// Creates a request with cumulative usage and no optional parameters.
    #[must_use]
    pub fn new(turn_id: TurnId, model_id: impl Into<String>, messages: Vec<ChatMessage>) -> Self {
        Self {
            turn_id,
            model_id: model_id.into(),
            messages,
            system_instructions: None,
            tools: Vec::new(),
            max_tokens: None,
            temperature: None,
            usage_mode: UsageUpdateMode::Cumulative,
        }
    }

    /// Creates a request by converting canonical turn history into messages.
    #[must_use]
    pub fn from_turns(
        turn_id: TurnId,
        model_id: impl Into<String>,
        turns: &[Turn],
        system_instructions: Option<String>,
    ) -> Self {
        let mut request = Self::new(turn_id, model_id, convert_turns_to_messages(turns));
        request.system_instructions = system_instructions;
        request
    }
}

/// Converts canonical conversation history into Chat Completions messages.
///
/// Preserves user text, assistant text, assistant tool calls, and matching
/// tool results. Thinking traces, approval prompts, redacted output blocks,
/// diff summaries, structured error blocks, and error-only items are skipped
/// so UI-only state never leaks to a provider as assistant text. Assistant
/// text and tool calls belonging to the same response are merged into one
/// assistant message, and tool results whose tool call was omitted are skipped.
#[must_use]
pub fn convert_turns_to_messages(turns: &[Turn]) -> Vec<ChatMessage> {
    let mut messages = Vec::new();
    let mut emitted_tool_call_ids = HashSet::new();
    for turn in turns {
        let mut assistant_text = Vec::new();
        let mut assistant_calls = Vec::new();
        for item in &turn.items {
            match item.kind {
                ItemKind::UserMessage => {
                    flush_assistant(&mut messages, &mut assistant_text, &mut assistant_calls);
                    let text = collect_text_blocks(&item.blocks);
                    if !text.is_empty() {
                        messages.push(ChatMessage::User { content: text });
                    }
                }
                ItemKind::AssistantMessage => {
                    let text = collect_text_blocks(&item.blocks);
                    if !text.is_empty() {
                        assistant_text.push(text);
                    }
                }
                ItemKind::ToolCall => {
                    for block in &item.blocks {
                        if let Block::ToolUse {
                            tool_call_id,
                            name,
                            arguments_json,
                            arguments_complete,
                            ..
                        } = block
                            && *arguments_complete
                            && !name.is_empty()
                        {
                            let arguments = if arguments_json.trim().is_empty() {
                                "{}".to_owned()
                            } else {
                                arguments_json.clone()
                            };
                            emitted_tool_call_ids.insert(tool_call_id.clone());
                            assistant_calls.push(ChatToolCall::function(
                                tool_call_id.clone(),
                                name.clone(),
                                arguments,
                            ));
                        }
                    }
                }
                ItemKind::ToolResult => {
                    flush_assistant(&mut messages, &mut assistant_text, &mut assistant_calls);
                    for block in &item.blocks {
                        if let Block::ToolResult {
                            tool_call_id,
                            output,
                            ..
                        } = block
                            && emitted_tool_call_ids.contains(tool_call_id)
                        {
                            messages.push(ChatMessage::Tool {
                                tool_call_id: tool_call_id.clone(),
                                content: output.clone(),
                            });
                        }
                    }
                }
                ItemKind::Thinking
                | ItemKind::ApprovalPrompt
                | ItemKind::QuestionPrompt
                | ItemKind::Notice
                | ItemKind::Error => {}
            }
        }
        flush_assistant(&mut messages, &mut assistant_text, &mut assistant_calls);
    }
    messages
}

/// Prepends non-empty system instructions to request messages.
#[must_use]
pub fn build_wire_messages(request: &ChatModelRequest) -> Vec<ChatMessage> {
    let mut messages = Vec::with_capacity(request.messages.len() + 1);
    if let Some(system) = &request.system_instructions
        && !system.trim().is_empty()
    {
        messages.push(ChatMessage::System {
            content: system.clone(),
        });
    }
    messages.extend(request.messages.iter().cloned());
    messages
}

/// Boxed future type used by the object-safe [`ChatModel`] seam.
pub type ChatModelFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Lean async adapter seam implemented by real and deterministic fake chat models.
pub trait ChatModel: Send + Sync {
    /// Returns the capabilities advertised by this adapter.
    fn capabilities(&self) -> Capabilities;

    /// Streams one Chat Completions request into `sink`.
    fn stream_turn<'a>(
        &'a self,
        endpoint: &'a str,
        request: ChatModelRequest,
        api_key: Option<&'a str>,
        cancel: watch::Receiver<bool>,
        sink: mpsc::Sender<ReducedEvent>,
    ) -> ChatModelFuture<'a, Result<(), ChatModelError>>;

    /// Lists models exposed by `GET {endpoint}/models`.
    fn list_models<'a>(
        &'a self,
        endpoint: &'a str,
        api_key: Option<&'a str>,
    ) -> ChatModelFuture<'a, Result<Vec<ModelInfo>, ChatModelError>>;
}

/// HTTPS/SSE OpenAI-compatible `ChatModel` adapter.
#[derive(Debug)]
pub struct OpenAiCompatChatModel {
    client: Client,
    config: OpenAiCompatConfig,
    request_seq: AtomicU64,
}

impl OpenAiCompatChatModel {
    /// Creates an adapter with TLS validation, disabled redirects, bounded
    /// connect/request/idle timeouts, and validated optional headers.
    ///
    /// # Errors
    ///
    /// Returns [`ChatModelError::InvalidHeader`] if configured attribution
    /// headers contain invalid values, or [`ChatModelError::ClientBuild`] if
    /// the HTTP client cannot be constructed.
    pub fn new(config: OpenAiCompatConfig) -> Result<Self, ChatModelError> {
        let _ = build_extra_headers(&config)?;
        let client = Client::builder()
            .redirect(redirect::Policy::none())
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .pool_idle_timeout(POOL_IDLE_TIMEOUT)
            .build()
            .map_err(|_| ChatModelError::ClientBuild {
                reason: "failed to build HTTPS client",
            })?;
        Ok(Self {
            client,
            config,
            request_seq: AtomicU64::new(0),
        })
    }

    /// Returns the capabilities advertised by this adapter.
    #[must_use]
    pub fn capabilities(&self) -> Capabilities {
        Capabilities::chat_model_default()
    }

    /// Streams one Chat Completions request into `sink`.
    ///
    /// Returns `Ok(())` once a terminal `TurnCompleted` event has been
    /// delivered, including provider HTTP failures, transport failures, SSE
    /// errors, and local interruption. Returns `Err` only when local
    /// validation/encoding fails before the request is attempted, or when the
    /// event sink closes before terminal delivery.
    ///
    /// # Errors
    ///
    /// Returns [`ChatModelError`] for invalid endpoint, API key, headers,
    /// request fields, client construction, or sink closure.
    pub async fn stream_turn(
        &self,
        endpoint: &str,
        request: ChatModelRequest,
        api_key: Option<&str>,
        mut cancel: watch::Receiver<bool>,
        sink: mpsc::Sender<ReducedEvent>,
    ) -> Result<(), ChatModelError> {
        let base = validate_base_url(endpoint)?;
        if request.model_id.trim().is_empty() {
            return Err(ChatModelError::InvalidRequest {
                reason: "model_id must not be empty",
            });
        }
        if let Some(temperature) = request.temperature
            && !temperature.is_finite()
        {
            return Err(ChatModelError::InvalidRequest {
                reason: "temperature must be finite",
            });
        }
        let auth = authorization_header(api_key)?;
        let extra_headers = build_extra_headers(&self.config)?;
        let payload = serialize_chat_request(&request, self.config.include_usage)?;
        let prefix = self.next_request_prefix(&request.turn_id);
        if *cancel.borrow() {
            return emit_interrupted(&sink, &request, &prefix).await;
        }

        let url = format!("{base}/chat/completions");
        let mut builder = self
            .client
            .post(&url)
            .header(ACCEPT, "text/event-stream")
            .header(CONTENT_TYPE, "application/json")
            .body(payload);
        if let Some(header) = auth {
            builder = builder.header(AUTHORIZATION, header);
        }
        for (name, value) in extra_headers {
            builder = builder.header(name, value);
        }

        let response = match race_cancel(&mut cancel, builder.send()).await {
            Race::Cancelled => return emit_interrupted(&sink, &request, &prefix).await,
            Race::Completed(Ok(response)) => response,
            Race::Completed(Err(error)) => {
                let message = format!("chat request failed: {}", transport_error_class(&error));
                return emit_failure(
                    &sink,
                    &request,
                    &prefix,
                    StopReasonSource::Local,
                    "transport_error",
                    message,
                )
                .await;
            }
        };

        let status = response.status();
        if !status.is_success() {
            let status_code = status.as_u16();
            let detail = http_error_detail(response, api_key).await;
            let error = ChatModelError::HttpStatus {
                status: status_code,
                detail,
            };
            let stop_code = format!("http_{status_code}");
            return emit_failure(
                &sink,
                &request,
                &prefix,
                StopReasonSource::Provider,
                &stop_code,
                error.to_string(),
            )
            .await;
        }

        let mut reducer = OpenAiSseReducer::new(OpenAiSseConfig {
            turn_id: request.turn_id.clone(),
            id_prefix: prefix.clone(),
            usage_mode: request.usage_mode,
            limits: SseLimits::default(),
        });
        let mut stream = response.bytes_stream();
        loop {
            if *cancel.borrow() {
                return emit_interrupted(&sink, &request, &prefix).await;
            }
            match race_cancel(&mut cancel, stream.next()).await {
                Race::Cancelled => return emit_interrupted(&sink, &request, &prefix).await,
                Race::Completed(None) => break,
                Race::Completed(Some(Err(error))) => {
                    let message =
                        format!("chat stream read failed: {}", transport_error_class(&error));
                    return emit_failure(
                        &sink,
                        &request,
                        &prefix,
                        StopReasonSource::Local,
                        "stream_error",
                        message,
                    )
                    .await;
                }
                Race::Completed(Some(Ok(chunk))) => {
                    let events = match reducer.feed(&chunk) {
                        Ok(events) => events,
                        Err(error) => {
                            let message = format!("SSE reducer error: {error}");
                            return emit_failure(
                                &sink,
                                &request,
                                &prefix,
                                StopReasonSource::Local,
                                "sse_reducer_error",
                                message,
                            )
                            .await;
                        }
                    };
                    for event in events {
                        send_event(&sink, event).await?;
                    }
                    if reducer.is_terminated() {
                        return Ok(());
                    }
                }
            }
        }
        for event in reducer.finish() {
            send_event(&sink, event).await?;
        }
        Ok(())
    }

    /// Lists models from `GET {endpoint}/models`.
    ///
    /// Handles OpenAI/OpenRouter/LM Studio `data` arrays, Ollama-style `models`
    /// arrays, and bare top-level arrays, reading at most
    /// [`MAX_MODELS_BODY_BYTES`] bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ChatModelError`] for validation failures, transport errors,
    /// non-success HTTP statuses, oversized bodies, or undecodable JSON.
    pub async fn list_models(
        &self,
        endpoint: &str,
        api_key: Option<&str>,
    ) -> Result<Vec<ModelInfo>, ChatModelError> {
        let base = validate_base_url(endpoint)?;
        let auth = authorization_header(api_key)?;
        let url = format!("{base}/models");
        let mut request = self.client.get(&url).header(ACCEPT, "application/json");
        if let Some(header) = auth {
            request = request.header(AUTHORIZATION, header);
        }
        for (name, value) in build_extra_headers(&self.config)? {
            request = request.header(name, value);
        }
        let response = request
            .send()
            .await
            .map_err(|error| ChatModelError::Transport {
                message: format!("models request failed: {}", transport_error_class(&error)),
            })?;
        let status = response.status();
        if !status.is_success() {
            let detail = http_error_detail(response, api_key).await;
            return Err(ChatModelError::HttpStatus {
                status: status.as_u16(),
                detail,
            });
        }
        let body = read_body_bounded(response, MAX_MODELS_BODY_BYTES)
            .await
            .map_err(|error| ChatModelError::Transport {
                message: format!(
                    "models response read failed: {}",
                    transport_error_class(&error)
                ),
            })?;
        if body.exceeded {
            return Err(ChatModelError::ResponseTooLarge {
                limit: MAX_MODELS_BODY_BYTES,
            });
        }
        parse_models_json(&body.bytes)
    }

    fn next_request_prefix(&self, turn_id: &TurnId) -> String {
        let seq = self.request_seq.fetch_add(1, Ordering::Relaxed);
        format!("{}:req-{seq}", turn_id.as_str())
    }
}

impl ChatModel for OpenAiCompatChatModel {
    fn capabilities(&self) -> Capabilities {
        Capabilities::chat_model_default()
    }

    fn stream_turn<'a>(
        &'a self,
        endpoint: &'a str,
        request: ChatModelRequest,
        api_key: Option<&'a str>,
        cancel: watch::Receiver<bool>,
        sink: mpsc::Sender<ReducedEvent>,
    ) -> ChatModelFuture<'a, Result<(), ChatModelError>> {
        Box::pin(async move {
            OpenAiCompatChatModel::stream_turn(self, endpoint, request, api_key, cancel, sink).await
        })
    }

    fn list_models<'a>(
        &'a self,
        endpoint: &'a str,
        api_key: Option<&'a str>,
    ) -> ChatModelFuture<'a, Result<Vec<ModelInfo>, ChatModelError>> {
        Box::pin(async move { OpenAiCompatChatModel::list_models(self, endpoint, api_key).await })
    }
}

enum Race<T> {
    Completed(T),
    Cancelled,
}

async fn race_cancel<F>(cancel: &mut watch::Receiver<bool>, future: F) -> Race<F::Output>
where
    F: Future,
{
    let future = std::pin::pin!(future);
    let cancel_future = std::pin::pin!(wait_for_cancellation(cancel));
    match select(future, cancel_future).await {
        Either::Left((output, _)) => Race::Completed(output),
        Either::Right(((), _)) => Race::Cancelled,
    }
}

async fn wait_for_cancellation(cancel: &mut watch::Receiver<bool>) {
    loop {
        let cancelled = *cancel.borrow();
        if cancelled {
            return;
        }
        if cancel.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

async fn send_event(
    sink: &mpsc::Sender<ReducedEvent>,
    event: ReducedEvent,
) -> Result<(), ChatModelError> {
    sink.send(event)
        .await
        .map_err(|_| ChatModelError::SinkClosed)
}

async fn emit_interrupted(
    sink: &mpsc::Sender<ReducedEvent>,
    request: &ChatModelRequest,
    prefix: &str,
) -> Result<(), ChatModelError> {
    let event = ReducedEvent {
        id: EventId::new(format!("{prefix}:interrupted")),
        payload: EventPayload::TurnCompleted {
            turn_id: request.turn_id.clone(),
            status: TurnTerminalStatus::Interrupted,
            stop_reason: StopReason::local_interrupted(Some("local_interrupt".to_owned())),
            usage: Usage::default(),
            usage_mode: request.usage_mode,
        },
    };
    send_event(sink, event).await
}

async fn emit_failure(
    sink: &mpsc::Sender<ReducedEvent>,
    request: &ChatModelRequest,
    prefix: &str,
    source: StopReasonSource,
    stop_code: &str,
    reason: String,
) -> Result<(), ChatModelError> {
    let error_event = ReducedEvent {
        id: EventId::new(format!("{prefix}:error")),
        payload: EventPayload::Error {
            turn_id: Some(request.turn_id.clone()),
            error: CoreError::InvalidInput {
                reason: truncate_utf8(&reason, MAX_ERROR_DETAIL_BYTES),
            },
        },
    };
    send_event(sink, error_event).await?;
    let completed_event = ReducedEvent {
        id: EventId::new(format!("{prefix}:turn-completed")),
        payload: EventPayload::TurnCompleted {
            turn_id: request.turn_id.clone(),
            status: TurnTerminalStatus::Failed,
            stop_reason: StopReason::error(source, Some(stop_code.to_owned())),
            usage: Usage::default(),
            usage_mode: request.usage_mode,
        },
    };
    send_event(sink, completed_event).await
}

fn flush_assistant(
    messages: &mut Vec<ChatMessage>,
    text_parts: &mut Vec<String>,
    tool_calls: &mut Vec<ChatToolCall>,
) {
    if text_parts.is_empty() && tool_calls.is_empty() {
        return;
    }
    let content = if text_parts.is_empty() {
        None
    } else {
        Some(text_parts.join("\n"))
    };
    let calls = std::mem::take(tool_calls);
    text_parts.clear();
    messages.push(ChatMessage::Assistant {
        content,
        tool_calls: calls,
    });
}

fn collect_text_blocks(blocks: &[Block]) -> String {
    let mut parts = Vec::new();
    for block in blocks {
        if let Block::Text { text } = block
            && !text.is_empty()
        {
            parts.push(text.as_str());
        }
    }
    parts.join("\n")
}

fn authority_contains_at(raw: &str) -> bool {
    let Some((_, rest)) = raw.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    authority.contains('@')
}

fn is_loopback_host(url: &Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    bare.eq_ignore_ascii_case("localhost") || bare == "127.0.0.1" || bare == "::1"
}

fn authorization_header(api_key: Option<&str>) -> Result<Option<HeaderValue>, ChatModelError> {
    let Some(api_key) = api_key else {
        return Ok(None);
    };
    if api_key.is_empty() {
        return Err(ChatModelError::InvalidApiKey {
            reason: "api key must not be empty",
        });
    }
    if api_key
        .bytes()
        .any(|byte| byte == b'\r' || byte == b'\n' || byte == b'\0')
    {
        return Err(ChatModelError::InvalidApiKey {
            reason: "api key contains forbidden control characters",
        });
    }
    let mut bytes = Vec::with_capacity(7 + api_key.len());
    bytes.extend_from_slice(b"Bearer ");
    bytes.extend_from_slice(api_key.as_bytes());
    let mut header =
        HeaderValue::from_bytes(&bytes).map_err(|_| ChatModelError::InvalidApiKey {
            reason: "api key cannot be encoded as an HTTP header value",
        })?;
    header.set_sensitive(true);
    Ok(Some(header))
}

fn build_extra_headers(
    config: &OpenAiCompatConfig,
) -> Result<Vec<(HeaderName, HeaderValue)>, ChatModelError> {
    let mut headers = Vec::new();
    if let Some(referer) = &config.http_referer {
        headers.push((
            HeaderName::from_static(HTTP_REFERER_HEADER),
            safe_header_value(referer, "HTTP-Referer")?,
        ));
    }
    if let Some(title) = &config.x_title {
        headers.push((
            HeaderName::from_static(X_TITLE_HEADER),
            safe_header_value(title, "X-Title")?,
        ));
    }
    Ok(headers)
}

fn safe_header_value(value: &str, header: &'static str) -> Result<HeaderValue, ChatModelError> {
    if value
        .bytes()
        .any(|byte| byte == b'\r' || byte == b'\n' || byte == b'\0')
    {
        return Err(ChatModelError::InvalidHeader {
            header,
            reason: "value contains forbidden control characters",
        });
    }
    HeaderValue::from_str(value).map_err(|_| ChatModelError::InvalidHeader {
        header,
        reason: "value is not a valid HTTP header value",
    })
}

#[derive(Serialize)]
struct WireRequest<'a> {
    model: &'a str,
    messages: &'a [ChatMessage],
    stream: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    stream_options: Option<StreamOptions>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<Vec<WireTool<'a>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    temperature: Option<f64>,
}

#[derive(Serialize)]
struct StreamOptions {
    include_usage: bool,
}

#[derive(Serialize)]
struct WireTool<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    function: WireToolFunction<'a>,
}

#[derive(Serialize)]
struct WireToolFunction<'a> {
    name: &'a str,
    description: &'a str,
    parameters: &'a Value,
}

fn serialize_chat_request(
    request: &ChatModelRequest,
    include_usage: bool,
) -> Result<Vec<u8>, ChatModelError> {
    let messages = build_wire_messages(request);
    let tools = if request.tools.is_empty() {
        None
    } else {
        Some(
            request
                .tools
                .iter()
                .map(|tool| WireTool {
                    kind: "function",
                    function: WireToolFunction {
                        name: &tool.name,
                        description: &tool.description,
                        parameters: &tool.parameters,
                    },
                })
                .collect(),
        )
    };
    let wire = WireRequest {
        model: &request.model_id,
        messages: &messages,
        stream: true,
        stream_options: include_usage.then_some(StreamOptions {
            include_usage: true,
        }),
        tools,
        max_tokens: request.max_tokens,
        temperature: request.temperature,
    };
    serde_json::to_vec(&wire).map_err(|error| ChatModelError::RequestEncode {
        reason: error.to_string(),
    })
}

struct BoundedBody {
    bytes: Vec<u8>,
    exceeded: bool,
}

async fn read_body_bounded(
    response: reqwest::Response,
    limit: usize,
) -> Result<BoundedBody, reqwest::Error> {
    let mut bytes = Vec::new();
    let mut exceeded = false;
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        let remaining = limit.saturating_sub(bytes.len());
        if chunk.len() > remaining {
            bytes.extend_from_slice(&chunk[..remaining]);
            exceeded = true;
            break;
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(BoundedBody { bytes, exceeded })
}

async fn http_error_detail(response: reqwest::Response, api_key: Option<&str>) -> String {
    match read_body_bounded(response, MAX_ERROR_BODY_BYTES).await {
        Ok(body) => extract_error_message(&body.bytes, api_key),
        Err(_) => String::new(),
    }
}

fn extract_error_message(body: &[u8], api_key: Option<&str>) -> String {
    let text = String::from_utf8_lossy(body);
    let trimmed = text.trim();
    let parsed = serde_json::from_str::<Value>(trimmed).ok();
    let candidate = parsed
        .as_ref()
        .and_then(|value| {
            let error = value.get("error");
            error
                .and_then(|error| error.get("message"))
                .and_then(Value::as_str)
                .or_else(|| error.and_then(Value::as_str))
                .or_else(|| value.get("message").and_then(Value::as_str))
                .or_else(|| value.get("detail").and_then(Value::as_str))
        })
        .unwrap_or(trimmed);
    let sanitized: String = candidate
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect();
    let scrubbed = match api_key {
        Some(key) if !key.is_empty() => sanitized.replace(key, "[redacted]"),
        _ => sanitized,
    };
    truncate_utf8(scrubbed.trim(), MAX_ERROR_DETAIL_BYTES)
}

fn truncate_utf8(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text.get(..end).unwrap_or_default().to_owned()
}

fn transport_error_class(error: &reqwest::Error) -> &'static str {
    if error.is_timeout() {
        "request timed out"
    } else if error.is_connect() {
        "connection failed"
    } else if error.is_body() {
        "response body error"
    } else if error.is_decode() {
        "response decode error"
    } else if error.is_redirect() {
        "redirect policy error"
    } else if error.is_request() {
        "request failed"
    } else {
        "HTTP transport error"
    }
}

fn parse_models_json(body: &[u8]) -> Result<Vec<ModelInfo>, ChatModelError> {
    let text = std::str::from_utf8(body).map_err(|_| ChatModelError::ResponseDecode {
        reason: "models response is not valid UTF-8".to_owned(),
    })?;
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let value: Value = serde_json::from_str(text).map_err(|_| ChatModelError::ResponseDecode {
        reason: "models response is not valid JSON".to_owned(),
    })?;
    let entries = if let Some(array) = value.as_array() {
        array.as_slice()
    } else if let Some(array) = value.get("data").and_then(Value::as_array) {
        array.as_slice()
    } else if let Some(array) = value.get("models").and_then(Value::as_array) {
        array.as_slice()
    } else {
        return Err(ChatModelError::ResponseDecode {
            reason: "models response does not contain a model array".to_owned(),
        });
    };
    let mut models = Vec::new();
    for entry in entries {
        if let Some(model) = parse_model_entry(entry) {
            models.push(model);
        }
    }
    Ok(models)
}

fn parse_model_entry(entry: &Value) -> Option<ModelInfo> {
    if let Some(id) = entry.as_str() {
        let trimmed = id.trim();
        if trimmed.is_empty() {
            return None;
        }
        return Some(ModelInfo {
            id: trimmed.to_owned(),
            display_name: None,
            owned_by: None,
            created: None,
        });
    }
    let object = entry.as_object()?;
    let string_field = |key: &str| {
        object
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
    };
    let id = string_field("id")
        .or_else(|| string_field("model"))
        .or_else(|| string_field("name"))?;
    let display_name = string_field("name")
        .filter(|name| *name != id)
        .map(str::to_owned);
    let owned_by = string_field("owned_by").map(str::to_owned);
    let created = object.get("created").and_then(Value::as_u64);
    Some(ModelInfo {
        id: id.to_owned(),
        display_name,
        owned_by,
        created,
    })
}
