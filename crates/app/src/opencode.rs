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

use std::error::Error;
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

pub(crate) use server::{OpenCodeServer, OpenCodeServers};
pub(crate) use session::{SessionSettings, ensure_session};
pub(crate) use turn::{TurnChannels, TurnControl, TurnRequest, TurnSignal, drive_turn};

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
