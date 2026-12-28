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
    ItemTerminalStatus, SandboxOwner, StopReason, StopReasonKind, StopReasonSource, ToolCallId,
    TurnId, TurnTerminalStatus, Usage, UsageUpdateMode,
};
use crate::reducers::ReducedEvent;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const MAX_DETAIL_BYTES: usize = 4096;
const MAX_NAME_BYTES: usize = 256;
const MAX_APPROVAL_LIST_ITEMS: usize = 256;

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
    usage: Usage,
    finish: Option<(String, Option<String>)>,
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
            usage: Usage::default(),
            finish: None,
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

    /// Whether a steer may be sent now: the turn is live and no approval waits.
    #[must_use]
    pub fn can_steer(&self) -> bool {
        !self.terminated && self.permissions.is_empty()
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
            "session.step.ended" => {
                if let Some(finish) = str_field(data, "finish") {
                    let raw = str_field(data, "rawFinish").map(str::to_owned);
                    self.finish = Some((finish.to_owned(), raw));
                }
                self.add_usage(data, out);
            }
            "session.step.failed" => self.add_usage(data, out),
            "session.text.delta" => self.on_text_delta(data, false, out),
            "session.text.ended" => self.on_text_ended(data, false, out),
            "session.reasoning.delta" => self.on_text_delta(data, true, out),
            "session.reasoning.ended" => self.on_text_ended(data, true, out),
            "session.tool.input.started" => self.on_tool_started(data, out),
            "session.tool.input.delta" => self.on_tool_input_delta(data, out),
            "session.tool.input.ended" => self.on_tool_input_ended(data, out),
            "session.tool.called" => self.on_tool_called(data, out),
            "session.tool.success" => self.on_tool_settled(data, false, out),
            "session.tool.failed" => self.on_tool_settled(data, true, out),
            "permission.asked" => self.on_permission_asked(data, out),
            "permission.replied" => self.on_permission_replied(data, out),
            "form.created" => self.on_form_created(data, out),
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
        let kind = truncate(str_field(error, "type").unwrap_or("error"), MAX_NAME_BYTES);
        let message = str_field(error, "message").unwrap_or("no detail");
        let status = error
            .get("status")
            .and_then(Value::as_u64)
            .map(|status| format!(", HTTP {status}"))
            .unwrap_or_default();
        let reason = format!("OpenCode execution failed ({kind}{status}): {message}");
        let stop = StopReason::error(StopReasonSource::Provider, Some(kind));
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

    fn add_usage(&mut self, data: &Value, out: &mut OpenCodeReduction) {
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
        self.usage.reconcile(usage, UsageUpdateMode::Delta);
        let payload = EventPayload::UsageUpdated {
            turn_id: self.config.turn_id.clone(),
            usage,
            mode: UsageUpdateMode::Delta,
        };
        self.emit(payload, out);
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
            let extra = input
                .to_string()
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
                        .map_or_else(|| tool.input_text.clone(), Value::to_string),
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
        let Some(form_id) = str_field(form, "id") else {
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
        if self.allocate(out).is_none() {
            return;
        }
        out.actions.push(OpenCodeAction::CancelForm {
            form_id: form_id.to_owned(),
        });
        let title = str_field(form, "title").unwrap_or("question");
        let question = form
            .get("fields")
            .and_then(Value::as_array)
            .and_then(|fields| fields.first())
            .and_then(|field| {
                str_field(field, "description").or_else(|| str_field(field, "title"))
            });
        let question = question.map_or_else(String::new, |question| format!(": {question}"));
        let reason = format!(
            "OpenCode asked an interactive question ({title}{question}) that echobot cannot answer \
             yet, so it was cancelled. Answer in a new message instead."
        );
        self.emit_error(reason, out);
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
    let exact = document.to_string();
    if exact.len() <= max {
        return exact;
    }
    for string_limit in [8192, 1024, 256] {
        let clipped = clip(&document, string_limit).to_string();
        if clipped.len() <= max {
            return clipped;
        }
    }
    let summary = Map::from_iter([
        ("permission".to_owned(), Value::from(truncate(action, 256))),
        ("truncated".to_owned(), Value::Bool(true)),
    ]);
    Value::Object(summary).to_string()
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
