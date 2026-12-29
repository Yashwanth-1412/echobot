//! OpenCode 2 adapter behind [`crate::runtime::RuntimeHandle`].
//!
//! It owns the HTTP client, the shared event stream, the embedded server
//! lifecycle, session setup, and the per-turn driver that feeds `core`'s
//! OpenCode reducer. Only OpenCode 2.x servers are supported: a configured
//! server URL, or an `opencode serve` child on loopback with a generated
//! password.

mod client;
mod events;
mod server;
mod session;
mod turn;

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use core::reducers::opencode::{ClassifiedOpenCodeError, classify_opencode_error};
use serde::{Deserialize, Serialize};

pub(crate) use client::PromptFile;
pub use client::validate_attachment_uri;
pub use server::build_server_env;
pub(crate) use server::{OpenCodeServer, OpenCodeServers};
pub(crate) use session::{SessionSettings, ensure_session};
pub(crate) use turn::{TurnChannels, TurnControl, TurnRequest, TurnSignal, drive_turn};

/// Maximum decoded or declared attachment size accepted for OpenCode prompts (20 MiB).
pub const MAX_ATTACHMENT_BYTES: u64 = 20 * 1024 * 1024;

/// Configuration for an MCP server registered on an OpenCode 2 server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "type")]
pub enum McpServerConfig {
    /// Local stdio MCP server launched by OpenCode.
    Local {
        /// Program and arguments.
        command: Vec<String>,
        /// Optional working directory.
        cwd: Option<String>,
        /// Explicit environment overrides.
        environment: BTreeMap<String, String>,
        /// Whether the server starts disabled.
        disabled: bool,
    },
    /// Remote HTTP/SSE MCP server (for example a loopback orchestration bridge).
    Remote {
        /// Server endpoint URL.
        url: String,
        /// Explicit request headers (never logged).
        headers: BTreeMap<String, String>,
        /// Disable OAuth negotiation (typically `true` for loopback bridges).
        oauth_disabled: bool,
        /// Whether the server starts disabled.
        disabled: bool,
    },
}

/// Connection state reported by `GET /api/mcp`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum McpServerStatus {
    /// Connected and ready.
    Connected,
    /// Connecting or initializing.
    Pending,
    /// Explicitly disabled.
    Disabled,
    /// Failed to connect with bounded detail.
    Failed(String),
    /// Server requires authentication.
    NeedsAuth,
    /// Unknown status tag.
    Unknown(String),
}

/// Public summary of a registered MCP server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpServerInfo {
    /// Server namespace identifier.
    pub name: String,
    /// Current connection status.
    pub status: McpServerStatus,
    /// Optional human-readable title.
    pub title: Option<String>,
}

/// Enriched OpenCode 2 model catalog entry (never holds headers, body, or keys).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OpenCodeModelInfo {
    /// Fully qualified `provider/model` identifier.
    pub id: String,
    /// Provider identifier.
    pub provider_id: String,
    /// Human-readable provider name when available.
    pub provider_name: Option<String>,
    /// Model identifier inside the provider.
    pub model_id: String,
    /// Display name.
    pub display_name: Option<String>,
    /// Optional model family label.
    pub family: Option<String>,
    /// Model lifecycle status (`alpha`, `beta`, `deprecated`, `active`).
    pub status: Option<String>,
    /// Supported variant ids (for example reasoning effort levels).
    pub variants: Vec<String>,
    /// Default variant id when advertised.
    pub default_variant: Option<String>,
    /// Maximum context tokens.
    pub context_limit: Option<u64>,
    /// Maximum input tokens.
    pub input_limit: Option<u64>,
    /// Maximum output tokens.
    pub output_limit: Option<u64>,
    /// Input cost in USD per million tokens from the first pricing tier.
    pub input_cost_per_million: Option<f64>,
    /// Output cost in USD per million tokens from the first pricing tier.
    pub output_cost_per_million: Option<f64>,
    /// Whether the model reports zero input and output cost.
    pub is_free: bool,
    /// Whether the model supports tool calling.
    pub supports_tools: bool,
    /// Supported input modalities (for example `text`, `image`).
    pub input_modalities: Vec<String>,
    /// Supported output modalities.
    pub output_modalities: Vec<String>,
}

/// Public summary of a configured OpenCode provider (no secrets, headers, or settings).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenCodeProviderInfo {
    /// Provider identifier.
    pub id: String,
    /// Human-readable provider name.
    pub name: String,
    /// Activation state (`auto`, `enabled`, `disabled`).
    pub activation: String,
    /// Optional integration identifier.
    pub integration_id: Option<String>,
}

/// Enriched OpenCode catalog returned by `/api/model`, `/api/model/default`, and `/api/provider`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OpenCodeCatalog {
    /// Default `provider/model` identifier when reported.
    pub default_model_id: Option<String>,
    /// Enabled chat models.
    pub models: Vec<OpenCodeModelInfo>,
    /// Known provider summaries.
    pub providers: Vec<OpenCodeProviderInfo>,
}

/// One usage meter window reported by OpenCode usage limits.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UsageMeter {
    /// Percentage consumed (`0.0..=100.0`).
    pub percent: f64,
    /// Whether the limit is currently hit.
    pub limited: bool,
    /// Reset timestamp in milliseconds since Unix epoch.
    pub resets_at_ms: i64,
}

/// Spend budget reported by OpenCode usage limits.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UsageBudget {
    /// Budget identifier.
    pub id: String,
    /// Budget limit in USD.
    pub limit_usd: f64,
    /// Amount spent in USD.
    pub spent_usd: f64,
    /// Scope (`each` or `combined`).
    pub scope: String,
    /// Granularity (`set` or `model`).
    pub per: String,
    /// Coverage (`all` or `models`).
    pub coverage: String,
    /// Covered model ids (`provider/model`).
    pub model_ids: Vec<String>,
    /// Whether this budget is shared.
    pub shared: bool,
    /// Reset timestamp in milliseconds since Unix epoch.
    pub resets_at_ms: i64,
}

/// Usage limits returned by `GET /api/experimental/usage/limits`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OpenCodeUsageLimits {
    /// Workspace identifier.
    pub workspace_id: String,
    /// Optional workspace display name.
    pub workspace_name: Option<String>,
    /// Optional validated HTTP(S) usage dashboard URL.
    pub usage_url: Option<String>,
    /// Optional OpenCode Go rolling window.
    pub go_rolling: Option<UsageMeter>,
    /// Optional OpenCode Go weekly window.
    pub go_weekly: Option<UsageMeter>,
    /// Optional OpenCode Go monthly window.
    pub go_monthly: Option<UsageMeter>,
    /// Configured spend budgets.
    pub budgets: Vec<UsageBudget>,
}

/// One page of OpenCode session message history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMessagesPage {
    /// Decoded message objects.
    pub messages: Vec<serde_json::Value>,
    /// Cursor for the previous page, if any.
    pub previous_cursor: Option<String>,
    /// Cursor for the next page, if any.
    pub next_cursor: Option<String>,
}

/// Settings for the OpenCode adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenCodeOptions {
    /// `opencode` executable for the embedded server; `None` searches `PATH` and
    /// `~/.opencode/bin`.
    pub binary: Option<PathBuf>,
    /// Longest wait for an embedded server to start listening.
    pub startup_timeout: Duration,
    /// Longest wait for one HTTP request.
    pub request_timeout: Duration,
    /// Silence on the event stream after which it is reconnected.
    pub event_idle_timeout: Duration,
    /// How often a quiet turn checks that OpenCode is still running it.
    pub watchdog_interval: Duration,
    /// Longest wait for OpenCode to confirm an interrupt.
    pub interrupt_timeout: Duration,
    /// Longest wait for the execution that delivers a late steer.
    pub steer_timeout: Duration,
    /// Per-session MCP servers registered on OpenCode before prompting.
    pub mcp_servers: Vec<(String, McpServerConfig)>,
    /// Disables background compaction on embedded servers when user config leaves it unset.
    pub disable_background_compaction: bool,
    /// Sets `OPENCODE_DISABLE_CLAUDE_CODE_PROMPT=1` on embedded servers.
    pub disable_claude_code_prompt: bool,
    /// Maximum retries for transient, idempotent prompt failures.
    pub max_prompt_retries: u32,
    /// Base delay for exponential backoff when retrying transient prompt failures.
    pub retry_base_delay: Duration,
    /// Forks and deletes interrupted sessions to stop OpenCode 2.3+ background jobs.
    pub cleanup_background_on_interrupt: bool,
}

impl Default for OpenCodeOptions {
    fn default() -> Self {
        Self {
            binary: None,
            startup_timeout: Duration::from_secs(20),
            request_timeout: Duration::from_secs(30),
            event_idle_timeout: Duration::from_secs(45),
            watchdog_interval: Duration::from_secs(15),
            interrupt_timeout: Duration::from_secs(5),
            steer_timeout: Duration::from_secs(15),
            mcp_servers: Vec::new(),
            disable_background_compaction: true,
            disable_claude_code_prompt: true,
            max_prompt_retries: 2,
            retry_base_delay: Duration::from_millis(250),
            cleanup_background_on_interrupt: true,
        }
    }
}

/// An OpenCode model written as `provider/model`, optionally `#variant`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelSelection {
    /// OpenCode provider id, such as `opencode`.
    pub provider_id: String,
    /// Model id within the provider, which may contain `/`.
    pub model_id: String,
    /// Model variant, such as a reasoning effort.
    pub variant: Option<String>,
}

impl ModelSelection {
    /// Parses `provider/model[#variant]`.
    ///
    /// # Errors
    ///
    /// Returns [`OpenCodeError::InvalidModel`] when a part is missing.
    pub fn parse(raw: &str) -> Result<Self, OpenCodeError> {
        let (provider_id, rest) = raw
            .trim()
            .split_once('/')
            .ok_or(OpenCodeError::InvalidModel)?;
        let (model_id, variant) = match rest.rsplit_once('#') {
            Some((model_id, variant)) => (model_id, Some(variant)),
            None => (rest, None),
        };
        if provider_id.is_empty()
            || provider_id.contains('#')
            || model_id.is_empty()
            || variant.is_some_and(str::is_empty)
        {
            return Err(OpenCodeError::InvalidModel);
        }
        Ok(Self {
            provider_id: provider_id.to_owned(),
            model_id: model_id.to_owned(),
            variant: variant.map(str::to_owned),
        })
    }
}

/// Failures starting or talking to OpenCode. Messages never include passwords.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenCodeError {
    /// The configured server URL is not acceptable.
    InvalidEndpoint(String),
    /// The model id is not in `provider/model` form.
    InvalidModel,
    /// The `opencode` executable could not be found or started.
    Start(String),
    /// The server rejected the password.
    Unauthorized,
    /// The server is not an OpenCode 2 server.
    Unsupported(String),
    /// The request could not be sent or its response read.
    Transport(&'static str),
    /// The server answered with an error status.
    Status {
        /// HTTP status code.
        status: u16,
        /// OpenCode error tag, such as `SessionNotFoundError`, if present.
        tag: String,
        /// Bounded server message.
        message: String,
    },
    /// The response did not have the expected shape.
    Protocol(&'static str),
    /// The runtime is shutting down.
    Shutdown,
}

impl OpenCodeError {
    /// Classifies this error into a normalized category, retryability flag, and friendly text.
    #[must_use]
    pub fn classify(&self) -> ClassifiedOpenCodeError {
        match self {
            Self::Unauthorized => {
                classify_opencode_error("unauthorized", Some(401), "password rejected")
            }
            Self::Status {
                status,
                tag,
                message,
            } => classify_opencode_error(tag, Some(*status), message),
            Self::Transport(reason) => classify_opencode_error("network", None, reason),
            Self::Protocol(reason) => classify_opencode_error("protocol", None, reason),
            Self::InvalidEndpoint(reason) => {
                classify_opencode_error("invalid_request", Some(400), reason)
            }
            Self::InvalidModel => {
                classify_opencode_error("model_unavailable", Some(400), "invalid model format")
            }
            Self::Start(reason) => classify_opencode_error("server_error", None, reason),
            Self::Unsupported(reason) => classify_opencode_error("protocol", None, reason),
            Self::Shutdown => classify_opencode_error("cancelled", None, "runtime shutting down"),
        }
    }

    /// Whether retrying an idempotent request after this error is safe.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Status {
                status: 408 | 429 | 500..=599,
                ..
            } | Self::Transport(_)
        )
    }
}

impl fmt::Display for OpenCodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEndpoint(reason) => write!(f, "invalid OpenCode server URL: {reason}"),
            Self::InvalidModel => f.write_str(
                "OpenCode models use the provider/model format, such as opencode/big-pickle",
            ),
            Self::Start(reason) => write!(f, "could not start OpenCode: {reason}"),
            Self::Unauthorized => f.write_str(
                "the OpenCode server rejected the password; check it in provider settings",
            ),
            Self::Unsupported(reason) => {
                write!(
                    f,
                    "unsupported OpenCode server ({reason}); OpenCode 2.x is required"
                )
            }
            Self::Transport(reason) => write!(f, "could not reach the OpenCode server: {reason}"),
            Self::Status {
                status,
                tag,
                message,
            } => {
                write!(f, "OpenCode returned HTTP {status}")?;
                if !tag.is_empty() {
                    write!(f, " {tag}")?;
                }
                if !message.is_empty() {
                    write!(f, ": {message}")?;
                }
                Ok(())
            }
            Self::Protocol(reason) => write!(f, "unexpected response from OpenCode: {reason}"),
            Self::Shutdown => f.write_str("runtime has been shut down"),
        }
    }
}

impl Error for OpenCodeError {}
