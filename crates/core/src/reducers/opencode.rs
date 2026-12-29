//! Pure reducer for one `echobot` turn running on an OpenCode 2 session.
//!
//! The adapter subscribes to the server's `GET /api/event` SSE stream and passes
//! each decoded `data` payload to [`OpenCodeReducer::feed`]. The returned events
//! target one turn the caller has already started, and each [`OpenCodeAction`]
//! names a request the caller must send back to OpenCode.
//!
//! # Correlation
//!
//! Only events for the configured session are reduced, and repeated event ids
//! are ignored. After [`OpenCodeReducer::await_prompt`], session events are
//! dropped until the server announces that prompt, so an earlier execution on
//! the same session cannot leak into this turn.
//!
//! # Items
//!
//! Item ids derive from [`OpenCodeConfig::id_prefix`]; provider ids are kept as
//! `provider_item_id`. Text and reasoning parts become assistant and thinking
//! items, opened by their first non-empty text. A tool call becomes a `ToolCall`
//! item that completes once the call is issued, and a `ToolResult` item once it
//! settles. Provider call ids repeat across model steps, so every [`ToolCallId`]
//! derives from the prefix. All tools run under [`SandboxOwner::Harness`].
//!
//! # Termination
//!
//! The turn ends on `session.execution.succeeded`, `failed`, or `interrupted`.
//! A success that arrives while a prompt or steer is still undelivered is held,
//! because the server runs another execution for it; see
//! [`OpenCodeReducer::is_held`]. Local cancellation, timeouts, and protocol
//! errors end the turn through [`OpenCodeReducer::force_interrupt`] or
//! [`OpenCodeReducer::fail`]. Every terminal path closes open items and cancels
//! pending approvals, and later input is ignored.
//!
//! # Redaction
//!
//! Provider text passes through unredacted. `crates/app` must redact it before
//! logging or persisting events.

use crate::protocol::{
    ApprovalDecisionKind, Block, BlockDelta, CoreError, EventId, EventPayload, ItemId, ItemKind,
    ItemTerminalStatus, QuestionField, QuestionFieldKind, QuestionId, QuestionOption,
    QuestionPromptState, SandboxOwner, StopReason, StopReasonKind, StopReasonSource, ToolCallId,
    TurnId, TurnTerminalStatus, Usage, UsageUpdateMode,
};
use crate::reducers::ReducedEvent;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const MAX_DETAIL_BYTES: usize = 4096;
const MAX_NAME_BYTES: usize = 256;
const MAX_APPROVAL_LIST_ITEMS: usize = 256;
const MAX_FORM_FIELDS: usize = 32;
const MAX_FORM_OPTIONS: usize = 128;
const MAX_NOTICE_METADATA_BYTES: usize = 2048;

/// Normalized error category for OpenCode 2 provider/execution errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpenCodeErrorKind {
    /// Rate limited by provider (HTTP 429 or throttling message).
    RateLimit,
    /// Usage quota, credit, or subscription allowance exhausted.
    QuotaExceeded,
    /// Missing, expired, or rejected credentials (HTTP 401/403).
    Authentication,
    /// Requested model is missing, disabled, or outside plan.
    ModelUnavailable,
    /// Prompt or history exceeded the model context window.
    ContextOverflow,
    /// Network or connection failure.
    Network,
    /// Request or execution timed out.
    Timeout,
    /// Upstream provider or server failure (HTTP 5xx).
    ServerError,
    /// Invalid or malformed request (HTTP 400/422).
    InvalidRequest,
    /// Protocol or unexpected payload shape error.
    Protocol,
    /// Unclassified error.
    Unknown,
}

impl OpenCodeErrorKind {
    /// Machine-readable snake_case label for this error kind.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RateLimit => "rate_limit",
            Self::QuotaExceeded => "quota_exceeded",
            Self::Authentication => "authentication",
            Self::ModelUnavailable => "model_unavailable",
            Self::ContextOverflow => "context_overflow",
            Self::Network => "network",
            Self::Timeout => "timeout",
            Self::ServerError => "server_error",
            Self::InvalidRequest => "invalid_request",
            Self::Protocol => "protocol",
            Self::Unknown => "unknown",
        }
    }
}

/// Structured classification of an OpenCode 2 error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassifiedOpenCodeError {
    /// Normalized category.
    pub kind: OpenCodeErrorKind,
    /// Whether retrying the operation may succeed.
    pub retryable: bool,
    /// User-facing friendly summary (never embeds secrets).
    pub friendly_message: String,
}

/// Classifies an OpenCode 2 structured error into a category, retryability flag,
/// and concise friendly message.
#[must_use]
pub fn classify_opencode_error(
    error_type: &str,
    status: Option<u16>,
    message: &str,
) -> ClassifiedOpenCodeError {
    let lower_type = error_type.to_ascii_lowercase().replace(['-', '_'], " ");
    let lower_msg = message.to_ascii_lowercase().replace(['-', '_'], " ");
    let contains = |needle: &str| lower_type.contains(needle) || lower_msg.contains(needle);
    let kind = if contains("quota")
        || contains("usage limit")
        || contains("free usage")
        || contains("insufficient credit")
        || contains("billing")
        || contains("allowance")
    {
        OpenCodeErrorKind::QuotaExceeded
    } else if status == Some(429) || contains("rate limit") || contains("too many requests") {
        OpenCodeErrorKind::RateLimit
    } else if matches!(status, Some(401 | 403))
        || contains("unauthorized")
        || contains("forbidden")
        || contains("auth")
        || contains("invalid api key")
        || contains("expired token")
    {
        OpenCodeErrorKind::Authentication
    } else if contains("context length")
        || contains("context window")
        || contains("maximum context")
        || contains("too many tokens")
        || contains("prompt is too long")
    {
        OpenCodeErrorKind::ContextOverflow
    } else if contains("model not found")
        || contains("unknown model")
        || contains("model unavailable")
        || contains("not available on your plan")
    {
        OpenCodeErrorKind::ModelUnavailable
    } else if contains("timeout") || contains("timed out") || status == Some(408 | 504) {
        OpenCodeErrorKind::Timeout
    } else if contains("connection")
        || contains("network")
        || contains("econnreset")
        || contains("dns")
        || contains("socket")
    {
        OpenCodeErrorKind::Network
    } else if status.is_some_and(|code| code >= 500) || contains("internal server error") {
        OpenCodeErrorKind::ServerError
    } else if matches!(status, Some(400 | 422)) || contains("invalid request") {
        OpenCodeErrorKind::InvalidRequest
    } else if contains("protocol") {
        OpenCodeErrorKind::Protocol
    } else {
        OpenCodeErrorKind::Unknown
    };
    let retryable = matches!(
        kind,
        OpenCodeErrorKind::RateLimit
            | OpenCodeErrorKind::Timeout
            | OpenCodeErrorKind::Network
            | OpenCodeErrorKind::ServerError
    );
    let prefix = match kind {
        OpenCodeErrorKind::QuotaExceeded => "Usage limit reached",
        OpenCodeErrorKind::RateLimit => "Rate limited by provider",
        OpenCodeErrorKind::Authentication => "Authentication failed",
        OpenCodeErrorKind::ModelUnavailable => "Model unavailable",
        OpenCodeErrorKind::ContextOverflow => "Context window exceeded",
        OpenCodeErrorKind::Timeout => "Request timed out",
        OpenCodeErrorKind::Network => "Network error",
        OpenCodeErrorKind::ServerError => "Provider server error",
        OpenCodeErrorKind::InvalidRequest => "Invalid request",
        OpenCodeErrorKind::Protocol => "Protocol error",
        OpenCodeErrorKind::Unknown => "OpenCode error",
    };
    let status_suffix = status
        .map(|code| format!(" (HTTP {code})"))
        .unwrap_or_default();
    let trimmed = message.trim();
    let friendly_message = if trimmed.is_empty() {
        format!("{prefix}{status_suffix}")
    } else {
        truncate(
            &format!("{prefix}{status_suffix}: {trimmed}"),
            MAX_DETAIL_BYTES,
        )
    };
    ClassifiedOpenCodeError {
        kind,
        retryable,
        friendly_message,
    }
}

/// Resource limits that fail a turn closed instead of growing without bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenCodeLimits {
    /// Most items and approvals one turn may open.
    pub max_items: usize,
    /// Total text, reasoning, and tool input bytes accepted per turn.
    pub max_output_bytes: usize,
    /// Tool output kept per result; longer output is truncated.
    pub max_tool_output_bytes: usize,
    /// Largest approval arguments document; long strings are truncated to fit.
    pub max_approval_bytes: usize,
    /// Event ids remembered for duplicate detection.
    pub max_remembered_events: usize,
}

impl Default for OpenCodeLimits {
    fn default() -> Self {
        Self {
            max_items: 4096,
            max_output_bytes: 16 << 20,
            max_tool_output_bytes: 64 << 10,
            max_approval_bytes: 64 << 10,
            max_remembered_events: 16 << 10,
        }
    }
}

/// Settings for reducing the OpenCode executions behind one turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenCodeConfig {
    /// Active turn that every event targets.
    pub turn_id: TurnId,
    /// Namespace for event, item, and tool call ids.
    pub id_prefix: String,
    /// Native OpenCode session id whose events belong to this turn.
    pub session_id: String,
    /// Resource limits.
    pub limits: OpenCodeLimits,
}

impl OpenCodeConfig {
    /// Default limits with `turn_id` as the id namespace.
    #[must_use]
    pub fn new(turn_id: TurnId, session_id: impl Into<String>) -> Self {
        Self {
            id_prefix: turn_id.as_str().to_owned(),
            turn_id,
            session_id: session_id.into(),
            limits: OpenCodeLimits::default(),
        }
    }
}

/// A request the caller must send to OpenCode; the reducer performs no I/O.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenCodeAction {
    /// Cancel an interactive form so the execution cannot wait on it forever.
    CancelForm {
        /// Native form id.
        form_id: String,
    },
}

/// Output of one reducer step.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OpenCodeReduction {
    /// Canonical events for the turn, in order.
    pub events: Vec<ReducedEvent>,
    /// Requests to send back to OpenCode.
    pub actions: Vec<OpenCodeAction>,
}

/// A permission request waiting for a reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenCodePermission {
    /// Native request id to reply to.
    pub request_id: String,
    /// Canonical id shown on the approval prompt.
    pub tool_call_id: ToolCallId,
    /// Requested permission action, such as `shell` or `edit`.
    pub action: String,
    item_id: ItemId,
}

/// An interactive question/form request waiting for a user reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenCodeForm {
    /// Native form id to reply to or cancel.
    pub form_id: String,
    /// Canonical id shown on the question prompt.
    pub question_id: QuestionId,
    /// Parsed interactive fields.
    pub fields: Vec<QuestionField>,
    item_id: ItemId,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum PartKey {
    Text {
        message: String,
        ordinal: u64,
        thinking: bool,
    },
    Tool {
        message: String,
        call: String,
    },
}

#[derive(Debug, Clone)]
struct Part {
    number: usize,
    provider_id: Option<String>,
    body: Body,
}

#[derive(Debug, Clone)]
enum Body {
    Text {
        text: String,
        thinking: bool,
        done: bool,
    },
    Tool(ToolPart),
}

#[derive(Debug, Clone)]
struct ToolPart {
    name: String,
    input_text: String,
    input: Option<Value>,
    issued: bool,
    settled: bool,
    approvals: u32,
}

/// Deterministic state for one turn on an OpenCode session.
#[derive(Debug, Clone)]
pub struct OpenCodeReducer {
    config: OpenCodeConfig,
    awaiting_prompt: Option<String>,
    pending_inputs: BTreeSet<String>,
    seen_events: BTreeSet<String>,
    seen_event_order: VecDeque<String>,
    seen_requests: BTreeSet<String>,
    parts: Vec<Part>,
    index: BTreeMap<PartKey, usize>,
    permissions: Vec<OpenCodePermission>,
    forms: Vec<OpenCodeForm>,
    usage: Usage,
    finish: Option<(String, Option<String>)>,
    last_message_id: Option<String>,
    output_bytes: usize,
    opened: usize,
    emitted: u64,
    execution_started: bool,
    held: bool,
    terminated: bool,
}

impl OpenCodeReducer {
    /// Creates a reducer for one turn.
    #[must_use]
    pub fn new(config: OpenCodeConfig) -> Self {
        Self {
            config,
            awaiting_prompt: None,
            pending_inputs: BTreeSet::new(),
            seen_events: BTreeSet::new(),
            seen_event_order: VecDeque::new(),
            seen_requests: BTreeSet::new(),
            parts: Vec::new(),
            index: BTreeMap::new(),
            permissions: Vec::new(),
            forms: Vec::new(),
            usage: Usage::default(),
            finish: None,
            last_message_id: None,
            output_bytes: 0,
            opened: 0,
            emitted: 0,
            execution_started: false,
            held: false,
            terminated: false,
        }
    }

    /// Reduces one decoded event payload.
    pub fn feed(&mut self, event: &Value) -> OpenCodeReduction {
        let mut out = OpenCodeReduction::default();
        let Some(kind) = str_field(event, "type") else {
            return out;
        };
        let data = event.get("data").unwrap_or(&Value::Null);
        if self.terminated || event_session(data) != Some(self.config.session_id.as_str()) {
            return out;
        }
        if let Some(id) = str_field(event, "id")
            && !self.remember_event(id)
        {
            return out;
        }
        match kind {
            "session.inbox.enqueued" | "session.inbox.delivered" | "session.inbox.cancelled" => {
                self.on_input(kind, data);
            }
            "session.deleted" => self.fail_into(
                "session_deleted",
                "the OpenCode session was deleted".to_owned(),
                &mut out,
            ),
            _ if self.awaiting_prompt.is_some() => {}
            _ => self.on_session_event(kind, data, &mut out),
        }
        out
    }

    /// Ignores session events until the server announces the inbox entry holding
    /// this turn's prompt, and requires it to be delivered before succeeding.
    pub fn await_prompt(&mut self, inbox_id: impl Into<String>) {
        let inbox_id = inbox_id.into();
        self.pending_inputs.insert(inbox_id.clone());
        self.awaiting_prompt = Some(inbox_id);
    }

    /// Stops waiting for the prompt announcement, for when the event stream had a
    /// gap that may have contained it.
    pub fn stop_awaiting_prompt(&mut self) {
        self.awaiting_prompt = None;
    }

    /// Whether a steer may be sent now: the turn is live and no approval or
    /// question waits.
    #[must_use]
    pub fn can_steer(&self) -> bool {
        !self.terminated && self.permissions.is_empty() && self.forms.is_empty()
    }

    /// Records a steer the server accepted as `inbox_id`.
    pub fn steer_accepted(
        &mut self,
        inbox_id: impl Into<String>,
        text: impl Into<String>,
    ) -> Vec<ReducedEvent> {
        let mut out = OpenCodeReduction::default();
        if self.terminated {
            return out.events;
        }
        let Some(number) = self.allocate(&mut out) else {
            return out.events;
        };
        self.pending_inputs.insert(inbox_id.into());
        let payload = EventPayload::TurnSteered {
            turn_id: self.config.turn_id.clone(),
            item_id: self.item_id("steer", number),
            text: text.into(),
        };
        self.emit(payload, &mut out);
        out.events
    }

    /// The permission request shown as `tool_call_id`, while it waits.
    #[must_use]
    pub fn permission(&self, tool_call_id: &ToolCallId) -> Option<&OpenCodePermission> {
        self.permissions
            .iter()
            .find(|permission| &permission.tool_call_id == tool_call_id)
    }

    /// Whether any approval is waiting for a decision.
    #[must_use]
    pub fn has_pending_permissions(&self) -> bool {
        !self.permissions.is_empty()
    }

    /// The interactive question/form shown as `question_id`, while it waits.
    #[must_use]
    pub fn form(&self, question_id: &QuestionId) -> Option<&OpenCodeForm> {
        self.forms
            .iter()
            .find(|form| &form.question_id == question_id)
    }

    /// Whether any interactive question/form is waiting for an answer.
    #[must_use]
    pub fn has_pending_forms(&self) -> bool {
        !self.forms.is_empty()
    }

    /// Native form ids currently awaiting answers or cancellation.
    #[must_use]
    pub fn pending_form_ids(&self) -> Vec<String> {
        self.forms.iter().map(|form| form.form_id.clone()).collect()
    }

    /// Latest OpenCode assistant message id observed during this turn.
    #[must_use]
    pub fn last_message_id(&self) -> Option<&str> {
        self.last_message_id.as_deref()
    }

    /// Records the resolution sent for a waiting interactive question.
    pub fn resolve_question(
        &mut self,
        question_id: &QuestionId,
        state: QuestionPromptState,
        answer_json: Option<String>,
    ) -> Vec<ReducedEvent> {
        let mut out = OpenCodeReduction::default();
        if let Some(position) = self
            .forms
            .iter()
            .position(|form| &form.question_id == question_id)
        {
            self.resolve_form_at(position, state, answer_json, &mut out);
        }
        out.events
    }

    /// Records the decision sent for a waiting approval.
    pub fn resolve_approval(
        &mut self,
        tool_call_id: &ToolCallId,
        decision: ApprovalDecisionKind,
    ) -> Vec<ReducedEvent> {
        let mut out = OpenCodeReduction::default();
        if let Some(position) = self
            .permissions
            .iter()
            .position(|permission| &permission.tool_call_id == tool_call_id)
        {
            self.resolve_at(position, decision, &mut out);
        }
        out.events
    }

    /// Whether the server has started an execution for this turn.
    #[must_use]
    pub const fn execution_started(&self) -> bool {
        self.execution_started
    }

    /// Whether a success is waiting for another execution to deliver input.
    #[must_use]
    pub const fn is_held(&self) -> bool {
        self.held
    }

    /// Completes a held success when no further execution arrives.
    pub fn finish_held(&mut self) -> Vec<ReducedEvent> {
        let mut out = OpenCodeReduction::default();
        if self.held && !self.terminated {
            self.pending_inputs.clear();
            self.succeed(&mut out);
        }
        out.events
    }

    /// Inbox entries sent for this turn that the server has not delivered.
    #[must_use]
    pub fn undelivered_inputs(&self) -> Vec<String> {
        self.pending_inputs.iter().cloned().collect()
    }

    /// Ends the turn as interrupted by `echobot`.
    pub fn force_interrupt(&mut self, raw: &str) -> Vec<ReducedEvent> {
        let mut out = OpenCodeReduction::default();
        if !self.terminated {
            let stop = StopReason::local_interrupted(Some(raw.to_owned()));
            self.terminate(TurnTerminalStatus::Interrupted, stop, None, &mut out);
        }
        out.events
    }

    /// Ends the turn as failed by `echobot`, such as on a timeout or a protocol
    /// error.
    pub fn fail(&mut self, raw: &str, message: impl Into<String>) -> Vec<ReducedEvent> {
        let mut out = OpenCodeReduction::default();
        if !self.terminated {
            self.fail_into(raw, message.into(), &mut out);
        }
        out.events
    }

    /// Whether the reducer has emitted `TurnCompleted`.
    #[must_use]
    pub const fn is_terminated(&self) -> bool {
        self.terminated
    }

    fn remember_event(&mut self, id: &str) -> bool {
        if !self.seen_events.insert(id.to_owned()) {
            return false;
        }
        self.seen_event_order.push_back(id.to_owned());
        while self.seen_event_order.len() > self.config.limits.max_remembered_events {
            if let Some(oldest) = self.seen_event_order.pop_front() {
                self.seen_events.remove(&oldest);
            }
        }
        true
    }

    fn on_input(&mut self, kind: &str, data: &Value) {
        let Some(inbox_id) = str_field(data, "inboxID") else {
            return;
        };
        if self.awaiting_prompt.as_deref() == Some(inbox_id) {
            self.awaiting_prompt = None;
        }
        if kind != "session.inbox.enqueued" {
            self.pending_inputs.remove(inbox_id);
        }
    }

    fn on_session_event(&mut self, kind: &str, data: &Value, out: &mut OpenCodeReduction) {
        match kind {
            "session.execution.started" => {
                self.execution_started = true;
                self.held = false;
            }
            "session.execution.succeeded" => {
                if self.pending_inputs.is_empty() {
                    self.succeed(out);
                } else {
                    self.held = true;
                }
            }
            "session.execution.interrupted" => self.on_interrupted(data, out),
            "session.execution.failed" => self.on_failed(data, out),
            "session.step.started" => self.on_step_started(data, out),
            "session.step.ended" => {
                if let Some(id) = str_field(data, "assistantMessageID") {
                    self.last_message_id = Some(truncate(id, MAX_NAME_BYTES));
                }
                if let Some(finish) = str_field(data, "finish") {
                    let raw = str_field(data, "rawFinish").map(str::to_owned);
                    self.finish = Some((finish.to_owned(), raw));
                }
                self.add_usage(data, UsageUpdateMode::Delta, out);
            }
            "session.step.failed" => self.add_usage(data, UsageUpdateMode::Delta, out),
            "session.usage.updated" => self.add_usage(data, UsageUpdateMode::Cumulative, out),
            "session.retry.scheduled" => self.on_retry_scheduled(data, out),
            "session.compaction.started" => self.on_compaction_started(data, out),
            "session.compaction.ended" => self.on_compaction_ended(data, out),
            "session.compaction.failed" => self.on_compaction_failed(data, out),
            "session.created" => self.on_session_lifecycle("session_created", data, out),
            "session.updated" => self.on_session_lifecycle("session_updated", data, out),
            "session.revert.staged" => self.on_revert_event("revert_staged", data, out),
            "session.revert.committed" => self.on_revert_event("revert_committed", data, out),
            "session.revert.cleared" => self.on_revert_event("revert_cleared", data, out),
            "session.text.delta" => self.on_text_delta(data, false, out),
            "session.text.ended" => self.on_text_ended(data, false, out),
            "session.reasoning.delta" => self.on_text_delta(data, true, out),
            "session.reasoning.ended" => self.on_text_ended(data, true, out),
            "session.tool.input.started" => self.on_tool_started(data, out),
            "session.tool.input.delta" => self.on_tool_input_delta(data, out),
            "session.tool.input.ended" => self.on_tool_input_ended(data, out),
            "session.tool.called" => self.on_tool_called(data, out),
            "session.tool.progress" => self.on_tool_progress(data, out),
            "session.tool.success" => self.on_tool_settled(data, false, out),
            "session.tool.failed" => self.on_tool_settled(data, true, out),
            "permission.asked" => self.on_permission_asked(data, out),
            "permission.replied" => self.on_permission_replied(data, out),
            "form.created" => self.on_form_created(data, out),
            "form.replied" => self.on_form_replied(data, out),
            "form.cancelled" => self.on_form_cancelled(data, out),
            _ => {}
        }
    }

    fn on_interrupted(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let reason = str_field(data, "reason").unwrap_or("interrupted");
        let source = if reason == "user" {
            StopReasonSource::Local
        } else {
            StopReasonSource::Provider
        };
        let stop = StopReason::new(
            StopReasonKind::Interrupted,
            source,
            Some(truncate(reason, MAX_NAME_BYTES)),
        );
        self.terminate(TurnTerminalStatus::Interrupted, stop, None, out);
    }

    fn on_failed(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let error = data.get("error").unwrap_or(&Value::Null);
        let raw_type = str_field(error, "type").unwrap_or("error");
        let message = str_field(error, "message").unwrap_or("no detail");
        let status = error
            .get("status")
            .and_then(Value::as_u64)
            .and_then(|value| u16::try_from(value).ok());
        let classified = classify_opencode_error(raw_type, status, message);
        let reason = format!(
            "{} [{}]",
            classified.friendly_message,
            classified.kind.as_str()
        );
        let stop = StopReason::error(
            StopReasonSource::Provider,
            Some(truncate(raw_type, MAX_NAME_BYTES)),
        );
        self.terminate(TurnTerminalStatus::Failed, stop, Some(reason), out);
    }

    fn succeed(&mut self, out: &mut OpenCodeReduction) {
        let (kind, raw) = match &self.finish {
            Some((finish, raw)) => {
                let kind = match finish.as_str() {
                    "length" => StopReasonKind::MaxTokens,
                    "content-filter" => StopReasonKind::ContentFilter,
                    _ => StopReasonKind::EndTurn,
                };
                (kind, raw.clone().unwrap_or_else(|| finish.clone()))
            }
            None => (StopReasonKind::EndTurn, "succeeded".to_owned()),
        };
        let stop = StopReason::new(kind, StopReasonSource::Provider, Some(raw));
        self.terminate(TurnTerminalStatus::Completed, stop, None, out);
    }

    fn add_usage(&mut self, data: &Value, mode: UsageUpdateMode, out: &mut OpenCodeReduction) {
        let Some(tokens) = data.get("tokens") else {
            return;
        };
        let count = |value: Option<&Value>| value.map_or(0, token_count);
        let cache = tokens.get("cache");
        let cache_read = count(cache.and_then(|cache| cache.get("read")));
        let cache_write = count(cache.and_then(|cache| cache.get("write")));
        let reasoning = count(tokens.get("reasoning"));
        let input = count(tokens.get("input"))
            .saturating_add(cache_read)
            .saturating_add(cache_write);
        let output = count(tokens.get("output")).saturating_add(reasoning);
        let usage = Usage {
            input_tokens: input,
            output_tokens: output,
            cached_input_tokens: cache_read,
            reasoning_tokens: reasoning,
            total_tokens: input.saturating_add(output),
        };
        if usage == Usage::default() {
            return;
        }
        self.usage.reconcile(usage, mode);
        let payload = EventPayload::UsageUpdated {
            turn_id: self.config.turn_id.clone(),
            usage,
            mode,
        };
        self.emit(payload, out);
    }

    fn emit_notice(
        &mut self,
        kind: &str,
        message: String,
        metadata: Option<Value>,
        out: &mut OpenCodeReduction,
    ) {
        let Some(number) = self.allocate(out) else {
            return;
        };
        let metadata_json = metadata.and_then(|value| {
            let serialized = canonical_json(&value);
            if serialized.len() <= MAX_NOTICE_METADATA_BYTES {
                Some(serialized)
            } else {
                Some(canonical_json(&clip(&value, 256)))
                    .filter(|clipped| clipped.len() <= MAX_NOTICE_METADATA_BYTES)
            }
        });
        let item_id = self.item_id("notice", number);
        let payload = EventPayload::ItemCompleted {
            turn_id: self.config.turn_id.clone(),
            item_id,
            provider_item_id: None,
            kind: ItemKind::Notice,
            status: ItemTerminalStatus::Completed,
            blocks: vec![Block::Notice {
                kind: truncate(kind, MAX_NAME_BYTES),
                message: truncate(&message, MAX_DETAIL_BYTES),
                metadata_json,
            }],
        };
        self.emit(payload, out);
    }

    fn on_step_started(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        if let Some(id) = str_field(data, "assistantMessageID") {
            self.last_message_id = Some(truncate(id, MAX_NAME_BYTES));
        }
        let agent = str_field(data, "agent").unwrap_or("default");
        let model_label = data.get("model").and_then(|model| {
            let provider = str_field(model, "providerID")?;
            let id = str_field(model, "id")?;
            Some(format!("{provider}/{id}"))
        });
        let message = match &model_label {
            Some(model) => format!("Step started ({agent}, {model})"),
            None => format!("Step started ({agent})"),
        };
        let metadata = json!({
            "assistantMessageID": str_field(data, "assistantMessageID"),
            "agent": agent,
            "model": model_label,
        });
        self.emit_notice("step_started", message, Some(metadata), out);
    }

    fn on_retry_scheduled(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let attempt = data.get("attempt").and_then(Value::as_u64).unwrap_or(1);
        let at = data.get("at").and_then(Value::as_u64);
        let error = data.get("error").unwrap_or(&Value::Null);
        let raw_type = str_field(error, "type").unwrap_or("error");
        let raw_message = str_field(error, "message").unwrap_or("");
        let status = error
            .get("status")
            .and_then(Value::as_u64)
            .and_then(|value| u16::try_from(value).ok());
        let retry_after_ms = error.get("retryAfterMs").and_then(Value::as_u64);
        let classified = classify_opencode_error(raw_type, status, raw_message);
        let message = format!(
            "Retry #{attempt} scheduled: {}",
            classified.friendly_message
        );
        let metadata = json!({
            "attempt": attempt,
            "at": at,
            "retryAfterMs": retry_after_ms,
            "errorKind": classified.kind.as_str(),
            "retryable": classified.retryable,
            "status": status,
        });
        self.emit_notice("retry_scheduled", message, Some(metadata), out);
    }

    fn on_compaction_started(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let reason = str_field(data, "reason").unwrap_or("auto");
        let message = format!("Context compaction started ({reason})");
        self.emit_notice(
            "compaction_started",
            message,
            Some(json!({ "reason": reason })),
            out,
        );
    }

    fn on_compaction_ended(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let reason = str_field(data, "reason").unwrap_or("auto");
        let summary = str_field(data, "text").unwrap_or_default().trim();
        let message = if summary.is_empty() {
            format!("Context compaction finished ({reason})")
        } else {
            format!(
                "Context compaction finished ({reason}): {}",
                truncate(summary, 512)
            )
        };
        self.emit_notice(
            "compaction_ended",
            message,
            Some(json!({ "reason": reason })),
            out,
        );
    }

    fn on_compaction_failed(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let reason = str_field(data, "reason").unwrap_or("auto");
        let error = data.get("error").unwrap_or(&Value::Null);
        let raw_type = str_field(error, "type").unwrap_or("error");
        let raw_message = str_field(error, "message").unwrap_or("");
        let status = error
            .get("status")
            .and_then(Value::as_u64)
            .and_then(|value| u16::try_from(value).ok());
        let classified = classify_opencode_error(raw_type, status, raw_message);
        let message = format!(
            "Context compaction failed ({reason}): {}",
            classified.friendly_message
        );
        self.emit_notice(
            "compaction_failed",
            message,
            Some(json!({
                "reason": reason,
                "errorKind": classified.kind.as_str(),
                "retryable": classified.retryable,
            })),
            out,
        );
    }

    fn on_tool_progress(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let call_id = str_field(data, "id").unwrap_or("tool");
        let metadata = data.get("metadata").cloned().unwrap_or(Value::Null);
        let summary = metadata
            .get("title")
            .or_else(|| metadata.get("output"))
            .or_else(|| metadata.get("message"))
            .or_else(|| metadata.get("status"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|text| !text.is_empty());
        let message = match summary {
            Some(text) => format!("Tool {call_id}: {}", truncate(text, 512)),
            None => format!("Tool {call_id} progress update"),
        };
        let meta = json!({
            "callID": call_id,
            "metadata": clip(&metadata, 256),
        });
        self.emit_notice("tool_progress", message, Some(meta), out);
    }

    fn on_session_lifecycle(&mut self, kind: &str, data: &Value, out: &mut OpenCodeReduction) {
        let title = str_field(data, "title")
            .or_else(|| data.get("info").and_then(|info| str_field(info, "title")));
        let outcome = str_field(data, "outcome")
            .or_else(|| data.get("info").and_then(|info| str_field(info, "outcome")));
        let label = if kind == "session_created" {
            "Session created"
        } else {
            "Session updated"
        };
        let message = match (title, outcome) {
            (Some(title), Some(outcome)) => {
                format!("{label}: {} ({outcome})", truncate(title, MAX_NAME_BYTES))
            }
            (Some(title), None) => format!("{label}: {}", truncate(title, MAX_NAME_BYTES)),
            (None, Some(outcome)) => format!("{label} ({outcome})"),
            (None, None) => label.to_owned(),
        };
        let metadata = json!({
            "title": title.map(|value| truncate(value, MAX_NAME_BYTES)),
            "outcome": outcome.map(|value| truncate(value, MAX_NAME_BYTES)),
        });
        self.emit_notice(kind, message, Some(metadata), out);
    }

    fn on_revert_event(&mut self, kind: &str, data: &Value, out: &mut OpenCodeReduction) {
        let target = str_field(data, "to").or_else(|| {
            data.get("revert")
                .and_then(|revert| str_field(revert, "messageID"))
        });
        let label = match kind {
            "revert_staged" => "Session revert staged",
            "revert_committed" => "Session revert committed",
            _ => "Session revert cleared",
        };
        let message = match target {
            Some(id) => format!("{label} ({})", truncate(id, MAX_NAME_BYTES)),
            None => label.to_owned(),
        };
        let metadata = target.map(|id| json!({ "messageID": truncate(id, MAX_NAME_BYTES) }));
        self.emit_notice(kind, message, metadata, out);
    }

    fn on_text_delta(&mut self, data: &Value, thinking: bool, out: &mut OpenCodeReduction) {
        let Some(delta) = str_field(data, "delta").filter(|delta| !delta.is_empty()) else {
            return;
        };
        let Some(key) = text_key(data, thinking) else {
            return;
        };
        if !self.reserve(delta.len(), out) {
            return;
        }
        let Some(at) = self
            .index
            .get(&key)
            .copied()
            .or_else(|| self.open_text(key, data, thinking, out))
        else {
            return;
        };
        let Some(part) = self.parts.get_mut(at) else {
            return;
        };
        let number = part.number;
        let Body::Text {
            text, done: false, ..
        } = &mut part.body
        else {
            return;
        };
        text.push_str(delta);
        let text = delta.to_owned();
        let delta = if thinking {
            BlockDelta::ThinkingDelta { text }
        } else {
            BlockDelta::TextDelta { text }
        };
        let item_id = self.item_id(text_suffix(thinking), number);
        self.emit_delta(item_id, delta, out);
    }

    fn on_text_ended(&mut self, data: &Value, thinking: bool, out: &mut OpenCodeReduction) {
        let Some(key) = text_key(data, thinking) else {
            return;
        };
        let full = str_field(data, "text").unwrap_or_default();
        let existing = self.index.get(&key).copied();
        let Some(at) = existing.or_else(|| {
            if full.is_empty() {
                None
            } else {
                self.open_text(key, data, thinking, out)
            }
        }) else {
            return;
        };
        let Some(part) = self.parts.get(at) else {
            return;
        };
        let Body::Text {
            text, done: false, ..
        } = &part.body
        else {
            return;
        };
        let extra = full.len().saturating_sub(text.len());
        if !self.reserve(extra, out) {
            return;
        }
        let Some(part) = self.parts.get_mut(at) else {
            return;
        };
        if let Body::Text { text, done, .. } = &mut part.body {
            if !full.is_empty() {
                full.clone_into(text);
            }
            *done = true;
        }
        self.complete_part(at, ItemTerminalStatus::Completed, out);
    }

    fn open_text(
        &mut self,
        key: PartKey,
        data: &Value,
        thinking: bool,
        out: &mut OpenCodeReduction,
    ) -> Option<usize> {
        let number = self.allocate(out)?;
        let part = Part {
            number,
            provider_id: str_field(data, "assistantMessageID").map(str::to_owned),
            body: Body::Text {
                text: String::new(),
                thinking,
                done: false,
            },
        };
        let kind = if thinking {
            ItemKind::Thinking
        } else {
            ItemKind::AssistantMessage
        };
        Some(self.open_part(key, part, text_suffix(thinking), kind, out))
    }

    fn open_tool(
        &mut self,
        key: PartKey,
        name: &str,
        data: &Value,
        out: &mut OpenCodeReduction,
    ) -> Option<usize> {
        let number = self.allocate(out)?;
        let part = Part {
            number,
            provider_id: str_field(data, "id").map(str::to_owned),
            body: Body::Tool(ToolPart {
                name: truncate(name, MAX_NAME_BYTES),
                input_text: String::new(),
                input: None,
                issued: false,
                settled: false,
                approvals: 0,
            }),
        };
        Some(self.open_part(key, part, "tool", ItemKind::ToolCall, out))
    }

    fn open_part(
        &mut self,
        key: PartKey,
        part: Part,
        suffix: &str,
        kind: ItemKind,
        out: &mut OpenCodeReduction,
    ) -> usize {
        let payload = EventPayload::ItemStarted {
            turn_id: self.config.turn_id.clone(),
            item_id: self.item_id(suffix, part.number),
            provider_item_id: part.provider_id.clone(),
            kind,
        };
        self.emit(payload, out);
        let at = self.parts.len();
        self.parts.push(part);
        self.index.insert(key, at);
        at
    }

    /// Finds the tool part for a tool event, opening it when the stream started
    /// mid-call.
    fn tool_part(&mut self, data: &Value, out: &mut OpenCodeReduction) -> Option<usize> {
        let key = tool_key(data)?;
        match self.index.get(&key) {
            Some(&at) => Some(at),
            None => self.open_tool(key, "tool", data, out),
        }
    }

    fn tool_mut(&mut self, at: usize) -> Option<&mut ToolPart> {
        match self.parts.get_mut(at) {
            Some(Part {
                body: Body::Tool(tool),
                ..
            }) => Some(tool),
            _ => None,
        }
    }

    fn on_tool_started(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let Some(key) = tool_key(data) else {
            return;
        };
        if self.index.contains_key(&key) {
            return;
        }
        let name = str_field(data, "name").unwrap_or("tool");
        let _ = self.open_tool(key, name, data, out);
    }

    fn on_tool_input_delta(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let Some(delta) = str_field(data, "delta").filter(|delta| !delta.is_empty()) else {
            return;
        };
        let Some(at) = self.tool_part(data, out) else {
            return;
        };
        if !self.reserve(delta.len(), out) {
            return;
        }
        let Some(number) = self.parts.get(at).map(|part| part.number) else {
            return;
        };
        let tool_call_id = self.call_id(number);
        let Some(tool) = self.tool_mut(at) else {
            return;
        };
        if tool.issued {
            return;
        }
        tool.input_text.push_str(delta);
        let block_delta = BlockDelta::ToolArgumentsDelta {
            tool_call_id,
            name: Some(tool.name.clone()),
            sandbox_owner: SandboxOwner::Harness,
            json_fragment: delta.to_owned(),
        };
        let item_id = self.item_id("tool", number);
        self.emit_delta(item_id, block_delta, out);
    }

    fn on_tool_input_ended(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let Some(text) = str_field(data, "text") else {
            return;
        };
        let Some(at) = self.tool_part(data, out) else {
            return;
        };
        let streamed = self.tool_mut(at).map_or(0, |tool| tool.input_text.len());
        if !self.reserve(text.len().saturating_sub(streamed), out) {
            return;
        }
        if let Some(tool) = self.tool_mut(at)
            && !tool.issued
        {
            text.clone_into(&mut tool.input_text);
            tool.input = serde_json::from_str(text).ok();
        }
    }

    fn on_tool_called(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let Some(at) = self.tool_part(data, out) else {
            return;
        };
        let Some(tool) = self.tool_mut(at) else {
            return;
        };
        if tool.issued {
            return;
        }
        if let Some(input) = data.get("input").filter(|input| !input.is_null()) {
            let extra = canonical_json(input)
                .len()
                .saturating_sub(tool.input_text.len());
            tool.input = Some(input.clone());
            if !self.reserve(extra, out) {
                return;
            }
        }
        self.issue_tool(at, ItemTerminalStatus::Completed, out);
    }

    fn issue_tool(&mut self, at: usize, status: ItemTerminalStatus, out: &mut OpenCodeReduction) {
        if let Some(tool) = self.tool_mut(at) {
            tool.issued = true;
        }
        self.complete_part(at, status, out);
    }

    fn on_tool_settled(&mut self, data: &Value, is_error: bool, out: &mut OpenCodeReduction) {
        let Some(at) = self.tool_part(data, out) else {
            return;
        };
        let Some(tool) = self.tool_mut(at) else {
            return;
        };
        if tool.settled {
            return;
        }
        let issued = tool.issued;
        tool.settled = true;
        if !issued {
            self.issue_tool(at, ItemTerminalStatus::Completed, out);
        }
        let Some(part) = self.parts.get(at) else {
            return;
        };
        let (number, provider_item_id) = (part.number, part.provider_id.clone());
        let content = tool_output(data.get("content"));
        let output = if is_error {
            let message = data
                .get("error")
                .and_then(|error| str_field(error, "message"))
                .unwrap_or("tool failed");
            if content.is_empty() {
                message.to_owned()
            } else {
                format!("{message}\n{content}")
            }
        } else {
            content
        };
        let status = if is_error {
            ItemTerminalStatus::Failed
        } else {
            ItemTerminalStatus::Completed
        };
        let payload = EventPayload::ItemCompleted {
            turn_id: self.config.turn_id.clone(),
            item_id: self.item_id("result", number),
            provider_item_id,
            kind: ItemKind::ToolResult,
            status,
            blocks: vec![Block::ToolResult {
                tool_call_id: self.call_id(number),
                output: truncate_output(output, self.config.limits.max_tool_output_bytes),
                is_error,
                redacted: false,
                sandbox_owner: SandboxOwner::Harness,
            }],
        };
        self.emit(payload, out);
    }

    fn complete_part(
        &mut self,
        at: usize,
        status: ItemTerminalStatus,
        out: &mut OpenCodeReduction,
    ) {
        let Some(part) = self.parts.get(at) else {
            return;
        };
        let (number, provider_item_id) = (part.number, part.provider_id.clone());
        let (item_id, kind, block) = match &part.body {
            Body::Text { text, thinking, .. } if *thinking => (
                self.item_id(text_suffix(true), number),
                ItemKind::Thinking,
                Block::Thinking {
                    text: text.clone(),
                    redacted: false,
                },
            ),
            Body::Text { text, .. } => (
                self.item_id(text_suffix(false), number),
                ItemKind::AssistantMessage,
                Block::Text { text: text.clone() },
            ),
            Body::Tool(tool) => (
                self.item_id("tool", number),
                ItemKind::ToolCall,
                Block::ToolUse {
                    tool_call_id: self.call_id(number),
                    name: tool.name.clone(),
                    arguments_json: tool
                        .input
                        .as_ref()
                        .map_or_else(|| tool.input_text.clone(), canonical_json),
                    arguments_complete: tool.input.is_some(),
                    sandbox_owner: SandboxOwner::Harness,
                },
            ),
        };
        let payload = EventPayload::ItemCompleted {
            turn_id: self.config.turn_id.clone(),
            item_id,
            provider_item_id,
            kind,
            status,
            blocks: vec![block],
        };
        self.emit(payload, out);
    }

    fn on_permission_asked(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let (Some(request_id), Some(action)) = (str_field(data, "id"), str_field(data, "action"))
        else {
            self.fail_into(
                "protocol_error",
                "OpenCode sent a permission request without an id or action".to_owned(),
                out,
            );
            return;
        };
        if !self.seen_requests.insert(request_id.to_owned()) {
            return;
        }
        let Some(number) = self.allocate(out) else {
            return;
        };
        let source = data
            .get("source")
            .filter(|source| str_field(source, "type") == Some("tool"))
            .and_then(|source| {
                let key = PartKey::Tool {
                    message: str_field(source, "messageID")?.to_owned(),
                    call: str_field(source, "id")?.to_owned(),
                };
                self.index.get(&key).copied()
            });
        let call_number = source.and_then(|at| self.parts.get(at).map(|part| part.number));
        let mut tool_call_id = None;
        let mut input = None;
        if let Some(call_number) = call_number
            && let Some(at) = source
        {
            let call_id = self.call_id(call_number);
            if let Some(tool) = self.tool_mut(at) {
                tool_call_id = Some(if tool.approvals == 0 {
                    call_id
                } else {
                    ToolCallId::new(format!("{call_id}:approval-{number}"))
                });
                tool.approvals = tool.approvals.saturating_add(1);
                input = tool
                    .input
                    .clone()
                    .or_else(|| serde_json::from_str(&tool.input_text).ok());
            }
        }
        let tool_call_id = tool_call_id.unwrap_or_else(|| {
            ToolCallId::new(format!("{}:request-{number}", self.config.id_prefix))
        });
        let resources: Vec<&str> = data
            .get("resources")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        let arguments_json = approval_arguments(
            action,
            &resources,
            input.as_ref(),
            data.get("metadata"),
            str_field(data, "message"),
            self.config.limits.max_approval_bytes,
        );
        let action = truncate(action, MAX_NAME_BYTES);
        let item_id = self.item_id("approval", number);
        let payload = EventPayload::ApprovalRequested {
            turn_id: self.config.turn_id.clone(),
            item_id: item_id.clone(),
            tool_call_id: tool_call_id.clone(),
            tool_name: action.clone(),
            arguments_json,
            sandbox_owner: SandboxOwner::Harness,
        };
        self.permissions.push(OpenCodePermission {
            request_id: request_id.to_owned(),
            tool_call_id,
            action,
            item_id,
        });
        self.emit(payload, out);
    }

    fn on_permission_replied(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let Some(request_id) = str_field(data, "requestID") else {
            return;
        };
        let decision = if str_field(data, "reply") == Some("reject") {
            ApprovalDecisionKind::Decline
        } else {
            ApprovalDecisionKind::AcceptOnce
        };
        if let Some(position) = self
            .permissions
            .iter()
            .position(|permission| permission.request_id == request_id)
        {
            self.resolve_at(position, decision, out);
        }
    }

    fn resolve_at(
        &mut self,
        position: usize,
        decision: ApprovalDecisionKind,
        out: &mut OpenCodeReduction,
    ) {
        let permission = self.permissions.remove(position);
        let payload = EventPayload::ApprovalResolved {
            turn_id: self.config.turn_id.clone(),
            item_id: permission.item_id,
            tool_call_id: permission.tool_call_id,
            decision,
        };
        self.emit(payload, out);
    }

    fn on_form_created(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let form = data.get("form").unwrap_or(&Value::Null);
        let Some(form_id) = str_field(form, "id").filter(|id| !id.trim().is_empty()) else {
            self.fail_into(
                "protocol_error",
                "OpenCode sent an interactive form without an id".to_owned(),
                out,
            );
            return;
        };
        if !self.seen_requests.insert(form_id.to_owned()) {
            return;
        }
        let Some(number) = self.allocate(out) else {
            return;
        };
        let title = truncate(
            str_field(form, "title").unwrap_or("Question"),
            MAX_NAME_BYTES,
        );
        let fields = match parse_form_fields(form) {
            Ok(fields) => fields,
            Err(reason) => {
                out.actions.push(OpenCodeAction::CancelForm {
                    form_id: form_id.to_owned(),
                });
                let message = format!(
                    "OpenCode asked an unsupported or malformed form ({title}: {reason}), so it was cancelled."
                );
                self.emit_error(message, out);
                return;
            }
        };
        let question_id = QuestionId::new(format!("{}:question-{number}", self.config.id_prefix));
        let item_id = self.item_id("question", number);
        let payload = EventPayload::QuestionRequested {
            turn_id: self.config.turn_id.clone(),
            item_id: item_id.clone(),
            question_id: question_id.clone(),
            title,
            fields: fields.clone(),
        };
        self.forms.push(OpenCodeForm {
            form_id: form_id.to_owned(),
            question_id,
            fields,
            item_id,
        });
        self.emit(payload, out);
    }

    fn on_form_replied(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let Some(form_id) = str_field(data, "id").or_else(|| str_field(data, "formID")) else {
            return;
        };
        let answer_json = data.get("answer").map(|answer| {
            let exact = canonical_json(answer);
            if exact.len() <= self.config.limits.max_approval_bytes {
                exact
            } else {
                canonical_json(&clip(answer, 256))
            }
        });
        if let Some(position) = self.forms.iter().position(|form| form.form_id == form_id) {
            self.resolve_form_at(position, QuestionPromptState::Answered, answer_json, out);
        }
    }

    fn on_form_cancelled(&mut self, data: &Value, out: &mut OpenCodeReduction) {
        let Some(form_id) = str_field(data, "id").or_else(|| str_field(data, "formID")) else {
            return;
        };
        if let Some(position) = self.forms.iter().position(|form| form.form_id == form_id) {
            self.resolve_form_at(position, QuestionPromptState::Cancelled, None, out);
        }
    }

    fn resolve_form_at(
        &mut self,
        position: usize,
        state: QuestionPromptState,
        answer_json: Option<String>,
        out: &mut OpenCodeReduction,
    ) {
        let form = self.forms.remove(position);
        let payload = EventPayload::QuestionResolved {
            turn_id: self.config.turn_id.clone(),
            item_id: form.item_id,
            question_id: form.question_id,
            state,
            answer_json,
        };
        self.emit(payload, out);
    }

    fn fail_into(&mut self, raw: &str, message: String, out: &mut OpenCodeReduction) {
        let stop = StopReason::error(StopReasonSource::Local, Some(raw.to_owned()));
        self.terminate(TurnTerminalStatus::Failed, stop, Some(message), out);
    }

    fn terminate(
        &mut self,
        status: TurnTerminalStatus,
        stop_reason: StopReason,
        failure: Option<String>,
        out: &mut OpenCodeReduction,
    ) {
        if self.terminated {
            return;
        }
        self.terminated = true;
        self.held = false;
        let item_status = match status {
            TurnTerminalStatus::Completed => ItemTerminalStatus::Completed,
            TurnTerminalStatus::Interrupted => ItemTerminalStatus::Interrupted,
            TurnTerminalStatus::Failed => ItemTerminalStatus::Failed,
        };
        for at in 0..self.parts.len() {
            let open = match self.parts.get(at).map(|part| &part.body) {
                Some(Body::Text { done, .. }) => !done,
                Some(Body::Tool(tool)) => !tool.issued,
                None => false,
            };
            if open {
                self.complete_part(at, item_status, out);
            }
        }
        self.parts.clear();
        self.index.clear();
        while !self.permissions.is_empty() {
            self.resolve_at(0, ApprovalDecisionKind::Cancel, out);
        }
        while !self.forms.is_empty() {
            let form_id = self.forms[0].form_id.clone();
            out.actions.push(OpenCodeAction::CancelForm { form_id });
            self.resolve_form_at(0, QuestionPromptState::Cancelled, None, out);
        }
        if let Some(reason) = failure {
            self.emit_error(reason, out);
        }
        let payload = EventPayload::TurnCompleted {
            turn_id: self.config.turn_id.clone(),
            status,
            stop_reason,
            usage: self.usage,
            usage_mode: UsageUpdateMode::Cumulative,
        };
        self.emit(payload, out);
    }

    fn allocate(&mut self, out: &mut OpenCodeReduction) -> Option<usize> {
        let max = self.config.limits.max_items;
        if self.opened >= max {
            self.fail_into(
                "limit_exceeded",
                format!("OpenCode turn exceeds {max} items"),
                out,
            );
            return None;
        }
        let number = self.opened;
        self.opened += 1;
        Some(number)
    }

    fn reserve(&mut self, bytes: usize, out: &mut OpenCodeReduction) -> bool {
        self.output_bytes = self.output_bytes.saturating_add(bytes);
        let max = self.config.limits.max_output_bytes;
        if self.output_bytes > max {
            self.fail_into(
                "limit_exceeded",
                format!("OpenCode output exceeds {max} bytes"),
                out,
            );
            return false;
        }
        true
    }

    fn item_id(&self, suffix: &str, number: usize) -> ItemId {
        ItemId::new(format!("{}:{suffix}-{number}", self.config.id_prefix))
    }

    fn call_id(&self, number: usize) -> ToolCallId {
        ToolCallId::new(format!("{}:call-{number}", self.config.id_prefix))
    }

    fn emit_delta(&mut self, item_id: ItemId, delta: BlockDelta, out: &mut OpenCodeReduction) {
        let payload = EventPayload::BlockDelta {
            turn_id: self.config.turn_id.clone(),
            item_id,
            block_index: 0,
            delta,
        };
        self.emit(payload, out);
    }

    fn emit_error(&mut self, reason: String, out: &mut OpenCodeReduction) {
        let payload = EventPayload::Error {
            turn_id: Some(self.config.turn_id.clone()),
            error: CoreError::InvalidInput {
                reason: truncate(&reason, MAX_DETAIL_BYTES),
            },
        };
        self.emit(payload, out);
    }

    fn emit(&mut self, payload: EventPayload, out: &mut OpenCodeReduction) {
        self.emitted = self.emitted.saturating_add(1);
        out.events.push(ReducedEvent {
            id: EventId::new(format!("{}:oc-{}", self.config.id_prefix, self.emitted)),
            payload,
        });
    }
}

fn str_field<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

fn parse_form_fields(form: &Value) -> Result<Vec<QuestionField>, &'static str> {
    let raw_fields = form
        .get("fields")
        .and_then(Value::as_array)
        .ok_or("missing fields array")?;
    if raw_fields.is_empty() || raw_fields.len() > MAX_FORM_FIELDS {
        return Err("invalid field count");
    }
    let mut keys = BTreeSet::new();
    let mut fields = Vec::new();
    for entry in raw_fields {
        if entry.get("hidden").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        let key = str_field(entry, "key")
            .filter(|key| !key.trim().is_empty() && key.len() <= MAX_NAME_BYTES)
            .ok_or("field missing key")?;
        if !keys.insert(key.to_owned()) {
            return Err("duplicate field key");
        }
        let options = parse_form_options(entry.get("options"))?;
        let raw_type = str_field(entry, "type").ok_or("field missing type")?;
        let kind = match raw_type {
            "string" => {
                if options.is_empty() {
                    QuestionFieldKind::Text
                } else {
                    QuestionFieldKind::Select
                }
            }
            "multiselect" => QuestionFieldKind::MultiSelect,
            "boolean" => QuestionFieldKind::Boolean,
            "number" => QuestionFieldKind::Number,
            "integer" => QuestionFieldKind::Integer,
            _ => return Err("unsupported field type"),
        };
        fields.push(QuestionField {
            key: key.to_owned(),
            title: str_field(entry, "title").map(|value| truncate(value, MAX_NAME_BYTES)),
            description: str_field(entry, "description")
                .map(|value| truncate(value, MAX_DETAIL_BYTES)),
            kind,
            required: entry
                .get("required")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            options,
            allow_custom: entry
                .get("custom")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            placeholder: str_field(entry, "placeholder")
                .map(|value| truncate(value, MAX_NAME_BYTES)),
            default_value: entry.get("default").cloned(),
        });
    }
    if fields.is_empty() {
        return Err("form has no visible fields");
    }
    Ok(fields)
}

fn parse_form_options(raw: Option<&Value>) -> Result<Vec<QuestionOption>, &'static str> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    let entries = raw.as_array().ok_or("options must be an array")?;
    if entries.len() > MAX_FORM_OPTIONS {
        return Err("too many options");
    }
    let mut options = Vec::with_capacity(entries.len());
    for entry in entries {
        let value = str_field(entry, "value")
            .filter(|value| value.len() <= MAX_NAME_BYTES)
            .ok_or("option missing value")?;
        let label = str_field(entry, "label")
            .filter(|label| label.len() <= MAX_NAME_BYTES)
            .ok_or("option missing label")?;
        let description =
            str_field(entry, "description").map(|desc| truncate(desc, MAX_DETAIL_BYTES));
        options.push(QuestionOption {
            value: value.to_owned(),
            label: label.to_owned(),
            description,
        });
    }
    Ok(options)
}

fn event_session(data: &Value) -> Option<&str> {
    str_field(data, "sessionID").or_else(|| {
        data.get("form")
            .and_then(|form| str_field(form, "sessionID"))
    })
}

fn text_key(data: &Value, thinking: bool) -> Option<PartKey> {
    Some(PartKey::Text {
        message: str_field(data, "assistantMessageID")?.to_owned(),
        ordinal: data
            .get("ordinal")
            .and_then(Value::as_u64)
            .unwrap_or_default(),
        thinking,
    })
}

fn tool_key(data: &Value) -> Option<PartKey> {
    Some(PartKey::Tool {
        message: str_field(data, "assistantMessageID")?.to_owned(),
        call: str_field(data, "id")?.to_owned(),
    })
}

const fn text_suffix(thinking: bool) -> &'static str {
    if thinking { "thinking" } else { "message" }
}

fn token_count(value: &Value) -> u64 {
    value.as_u64().unwrap_or_else(|| {
        value
            .as_f64()
            .filter(|count| *count > 0.0)
            .map_or(0, |count| count as u64)
    })
}

fn tool_output(content: Option<&Value>) -> String {
    content
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|part| match str_field(part, "type") {
            Some("text") => str_field(part, "text").map(str::to_owned),
            Some("file") => Some(format!(
                "[file: {}]",
                str_field(part, "name")
                    .or_else(|| str_field(part, "mime"))
                    .unwrap_or("attachment")
            )),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn truncate_output(output: String, max: usize) -> String {
    if output.len() <= max {
        return output;
    }
    format!(
        "{}\n… [output truncated, {} bytes total]",
        truncate(&output, max),
        output.len()
    )
}

/// The arguments shown on an approval prompt: the tool input with the requested
/// permission and resources, so the user reviews exactly what will run.
fn approval_arguments(
    action: &str,
    resources: &[&str],
    input: Option<&Value>,
    metadata: Option<&Value>,
    message: Option<&str>,
    max: usize,
) -> String {
    let mut fields = match input {
        Some(Value::Object(fields))
            if !fields.contains_key("permission") && !fields.contains_key("resources") =>
        {
            fields.clone()
        }
        Some(other) => Map::from_iter([("input".to_owned(), other.clone())]),
        None => Map::new(),
    };
    fields.insert("permission".to_owned(), Value::from(action));
    fields.insert("resources".to_owned(), Value::from(resources.to_vec()));
    if let Some(metadata) = metadata.filter(|metadata| !metadata.is_null()) {
        fields.insert("metadata".to_owned(), metadata.clone());
    }
    if let Some(message) = message {
        fields.insert("message".to_owned(), Value::from(message));
    }
    let document = Value::Object(fields);
    let exact = canonical_json(&document);
    if exact.len() <= max {
        return exact;
    }
    for string_limit in [8192, 1024, 256] {
        let clipped = canonical_json(&clip(&document, string_limit));
        if clipped.len() <= max {
            return clipped;
        }
    }
    let summary = Map::from_iter([
        ("permission".to_owned(), Value::from(truncate(action, 256))),
        ("truncated".to_owned(), Value::Bool(true)),
    ]);
    canonical_json(&Value::Object(summary))
}

fn canonical_json(value: &Value) -> String {
    match value {
        Value::Object(fields) => {
            let mut entries: Vec<(&String, &Value)> = fields.iter().collect();
            entries.sort_by(|left, right| left.0.cmp(right.0));
            let mut out = String::from("{");
            for (index, (key, field)) in entries.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String(key.clone()).to_string());
                out.push(':');
                out.push_str(&canonical_json(field));
            }
            out.push('}');
            out
        }
        Value::Array(items) => {
            let mut out = String::from("[");
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&canonical_json(item));
            }
            out.push(']');
            out
        }
        other => other.to_string(),
    }
}

fn clip(value: &Value, limit: usize) -> Value {
    match value {
        Value::String(text) if text.len() > limit => Value::String(format!(
            "{}… [truncated, {} bytes total]",
            truncate(text, limit),
            text.len()
        )),
        Value::Array(items) => {
            let mut clipped: Vec<Value> = items
                .iter()
                .take(MAX_APPROVAL_LIST_ITEMS)
                .map(|item| clip(item, limit))
                .collect();
            if items.len() > MAX_APPROVAL_LIST_ITEMS {
                clipped.push(Value::String(format!(
                    "… [{} more]",
                    items.len() - MAX_APPROVAL_LIST_ITEMS
                )));
            }
            Value::Array(clipped)
        }
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(key, field)| (key.clone(), clip(field, limit)))
                .collect(),
        ),
        other => other.clone(),
    }
}

fn truncate(text: &str, max_bytes: usize) -> String {
    let mut end = text.len().min(max_bytes);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.get(..end).unwrap_or_default().to_owned()
}
