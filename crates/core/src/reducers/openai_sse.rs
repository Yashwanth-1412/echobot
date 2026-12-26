//! Pure incremental reducer for OpenAI-compatible Chat Completions SSE streams
//! (OpenAI, OpenRouter, Ollama, LM Studio).
//!
//! Feed raw response bytes to [`OpenAiSseReducer::feed`] in any chunking, then
//! call [`OpenAiSseReducer::finish`] once the body ends. The returned events
//! target one turn that the caller has already started.
//!
//! # Framing
//!
//! Lines end with LF, CRLF, or CR. Terminators and UTF-8 sequences may be split
//! across chunks. `data:` lines of one frame are joined with `\n`, comments and
//! blank keepalive frames are ignored, and `data: [DONE]` ends the stream.
//!
//! # Items
//!
//! One response yields at most one thinking item (`reasoning_content` or
//! `reasoning`), one assistant message item (`content` or `refusal`), and one
//! item per tool call, ordered by first appearance. Item ids derive from
//! [`OpenAiSseConfig::id_prefix`], never from the provider. Only choice `index`
//! 0 (or a missing index) is reduced; the first other index is reported once as
//! a non-terminal `Error` event.
//!
//! Tool call deltas are matched by provider `id`, then `index`. A different `id`
//! or `name` on a reused `index` opens a separate call, as does a repeated `name`
//! without an `id` once that call's arguments have closed. A nameless fragment
//! with neither `id` nor `index` joins the only call still streaming, or the
//! latest call if fewer than two calls used `index`; otherwise the stream fails.
//! `ToolCallId` is the provider `id` when present on the first delta and unused,
//! else derived from the prefix.
//!
//! `arguments_complete` is set only for a complete JSON object without duplicate
//! keys. The raw argument string is always preserved. On an otherwise successful
//! turn, a call with invalid arguments or no name becomes a `Failed` item plus a
//! non-terminal `Error` event.
//!
//! # Termination
//!
//! The turn ends at `[DONE]`, at [`OpenAiSseReducer::finish`], or at the first
//! provider error (`error` payload, `event: error`, or a bare JSON error body),
//! malformed frame, or limit violation. Ending without a `finish_reason` fails
//! the turn with a [`StopReasonSource::Local`] reason.
//!
//! A tool loop that keeps the turn open across requests must give each request
//! its own `id_prefix` and drop this reducer's `TurnCompleted`. Cumulative usage
//! is per request, so `Turn::usage` then holds the per-field maximum, not the sum.
//!
//! # Redaction
//!
//! Provider text, including error messages, passes through unredacted (error
//! details are truncated). `crates/app` must redact secrets before logging or
//! persisting events.

use crate::protocol::{
    ArgsDigest, Block, BlockDelta, CoreError, EventId, EventPayload, ItemId, ItemKind,
    ItemTerminalStatus, SandboxOwner, StopReason, StopReasonKind, StopReasonSource, ToolCallId,
    TurnId, TurnTerminalStatus, Usage, UsageUpdateMode,
};
use crate::reducers::ReducedEvent;
use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::Value;

const MAX_ERROR_DETAIL_BYTES: usize = 4096;
const UTF8_BOM: &[u8] = b"\xef\xbb\xbf";

/// Resource limits that fail a stream closed instead of letting it grow without
/// bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SseLimits {
    /// Largest slice accepted by one [`OpenAiSseReducer::feed`] call.
    pub max_chunk_bytes: usize,
    /// Longest SSE line, including a partial line buffered across chunks.
    pub max_line_bytes: usize,
    /// Largest `data` payload joined across the lines of one frame.
    pub max_frame_bytes: usize,
    /// Total text, reasoning, and tool call field bytes accepted per response.
    pub max_output_bytes: usize,
    /// Most tool calls accepted per response.
    pub max_tool_calls: usize,
}

impl Default for SseLimits {
    fn default() -> Self {
        Self {
            max_chunk_bytes: 16 << 20,
            max_line_bytes: 8 << 20,
            max_frame_bytes: 8 << 20,
            max_output_bytes: 16 << 20,
            max_tool_calls: 128,
        }
    }
}

/// Settings for reducing one streamed provider response into one turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenAiSseConfig {
    /// Active turn that every event targets.
    pub turn_id: TurnId,
    /// Namespace for event and item ids. Make it unique per request when one turn
    /// spans several requests or a request is retried.
    pub id_prefix: String,
    /// How the provider reports `usage`: cumulative snapshots (OpenAI,
    /// OpenRouter, Ollama, LM Studio) or per-chunk increments.
    pub usage_mode: UsageUpdateMode,
    /// Resource limits.
    pub limits: SseLimits,
}

impl OpenAiSseConfig {
    /// Cumulative usage, default limits, and `turn_id` as the id namespace.
    #[must_use]
    pub fn new(turn_id: TurnId) -> Self {
        Self {
            id_prefix: turn_id.as_str().to_owned(),
            turn_id,
            usage_mode: UsageUpdateMode::Cumulative,
            limits: SseLimits::default(),
        }
    }
}

/// Deterministic state for one streamed Chat Completions response.
#[derive(Debug, Clone)]
pub struct OpenAiSseReducer {
    config: OpenAiSseConfig,
    decoder: SseDecoder,
    items: Vec<OpenItem>,
    latest_tool: Option<usize>,
    output_bytes: usize,
    usage: Usage,
    finish_reason: Option<String>,
    refused: bool,
    reported_extra_choice: bool,
    emitted: u64,
    terminated: bool,
}

impl OpenAiSseReducer {
    /// Creates a reducer for one provider response.
    #[must_use]
    pub fn new(config: OpenAiSseConfig) -> Self {
        Self {
            config,
            decoder: SseDecoder::default(),
            items: Vec::new(),
            latest_tool: None,
            output_bytes: 0,
            usage: Usage::default(),
            finish_reason: None,
            refused: false,
            reported_extra_choice: false,
            emitted: 0,
            terminated: false,
        }
    }

    /// Consumes a chunk of raw response bytes and returns the events it completes.
    ///
    /// Stream failures (provider errors, malformed data, limits) are returned as
    /// terminal events, not as `Err`. Bytes after the terminal frame in the same
    /// chunk are discarded.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::InvalidTransition`] when a later call passes
    /// non-whitespace input to a terminated reducer; state is unchanged.
    pub fn feed(&mut self, chunk: &[u8]) -> Result<Vec<ReducedEvent>, CoreError> {
        if self.terminated {
            if chunk.iter().all(u8::is_ascii_whitespace) {
                return Ok(Vec::new());
            }
            return Err(CoreError::InvalidTransition {
                entity: "sse_stream".to_owned(),
                from: "terminated".to_owned(),
                action: "feed".to_owned(),
            });
        }
        let mut out = Vec::new();
        if chunk.len() > self.config.limits.max_chunk_bytes {
            let limit = self.config.limits.max_chunk_bytes;
            self.fail(
                Failure::limit(format!("chunk exceeds {limit} bytes")),
                &mut out,
            );
            return Ok(out);
        }
        let mut input = chunk;
        while !self.terminated {
            let result = match self.decoder.next_frame(&mut input, &self.config.limits) {
                Ok(Some(frame)) => self.handle_frame(frame, &mut out),
                Ok(None) => break,
                Err(failure) => Err(failure),
            };
            if let Err(failure) = result {
                self.fail(failure, &mut out);
            }
        }
        Ok(out)
    }

    /// Signals the end of the response body. Calling it again returns no events.
    ///
    /// A complete final frame missing its blank line is processed and a truncated
    /// one is discarded. Without a `finish_reason` the turn fails.
    pub fn finish(&mut self) -> Vec<ReducedEvent> {
        let mut out = Vec::new();
        if self.terminated {
            return out;
        }
        let truncated = match self.decoder.flush(&self.config.limits) {
            Ok(None) => false,
            Ok(Some(frame)) if frame.is_complete() => {
                if let Err(failure) = self.handle_frame(frame, &mut out) {
                    self.fail(failure, &mut out);
                }
                false
            }
            Ok(Some(_)) | Err(_) => true,
        };
        if !self.terminated {
            match self.finish_reason.take() {
                Some(raw) => self.complete(raw, &mut out),
                None => {
                    let mut reason = "stream ended before finish_reason".to_owned();
                    if truncated {
                        reason.push_str("; discarded a truncated final frame");
                    }
                    self.fail(
                        Failure::local("eof_without_finish_reason", reason),
                        &mut out,
                    );
                }
            }
        }
        out
    }

    /// Returns `true` once the reducer has emitted `TurnCompleted`.
    #[must_use]
    pub const fn is_terminated(&self) -> bool {
        self.terminated
    }

    /// Last SSE `id:` field received, if any.
    #[must_use]
    pub fn last_event_id(&self) -> Option<&str> {
        self.decoder.last_event_id.as_deref()
    }

    /// Last SSE `retry:` reconnection delay in milliseconds, if any.
    #[must_use]
    pub const fn retry_ms(&self) -> Option<u64> {
        self.decoder.retry_ms
    }

    fn handle_frame(&mut self, frame: Frame, out: &mut Vec<ReducedEvent>) -> Result<(), Failure> {
        match frame {
            Frame::Unframed(line) => {
                if let Ok(value) = serde_json::from_str::<Value>(&line)
                    && let Some(error) = value.get("error").filter(|error| !error.is_null())
                {
                    return Err(provider_failure(error));
                }
                Ok(())
            }
            Frame::Event { name, data } if name == "error" => Err(error_event_failure(&data)),
            Frame::Event { name, data } => match data.trim() {
                "" => Ok(()),
                "[DONE]" => {
                    self.done(out);
                    Ok(())
                }
                payload => self.apply_payload(&name, payload, out),
            },
        }
    }

    fn apply_payload(
        &mut self,
        name: &str,
        payload: &str,
        out: &mut Vec<ReducedEvent>,
    ) -> Result<(), Failure> {
        let is_message = matches!(name, "" | "message");
        if !payload.starts_with('{') {
            return if is_message {
                Err(Failure::local(
                    "malformed_data",
                    "SSE data is not a JSON object",
                ))
            } else {
                Ok(())
            };
        }
        match serde_json::from_str::<Chunk>(payload) {
            Ok(chunk) => self.apply_chunk(chunk, out),
            Err(error) if is_message => Err(Failure::local(
                "malformed_data",
                format!("malformed SSE data: {error}"),
            )),
            Err(_) => Ok(()),
        }
    }

    fn apply_chunk(&mut self, chunk: Chunk, out: &mut Vec<ReducedEvent>) -> Result<(), Failure> {
        for choice in chunk.choices.into_iter().flatten() {
            let index = choice.index.unwrap_or_default();
            if index != 0 {
                self.report_extra_choice(index, out);
                continue;
            }
            if let Some(delta) = choice.delta {
                self.apply_delta(delta, out)?;
            }
            if self.finish_reason.is_none() {
                self.finish_reason = choice.finish_reason.filter(|reason| !reason.is_empty());
            }
        }
        if let Some(usage) = chunk.usage {
            self.apply_usage(&usage, out);
        }
        match chunk.error {
            Some(error) => Err(provider_failure(&error)),
            None => Ok(()),
        }
    }

    fn apply_delta(
        &mut self,
        delta: WireDelta,
        out: &mut Vec<ReducedEvent>,
    ) -> Result<(), Failure> {
        let reasoning = [&delta.reasoning_content, &delta.reasoning]
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .find(|text| !text.is_empty());
        if let Some(text) = reasoning {
            self.append_text(Channel::Thinking, text, out)?;
        }
        if let Some(text) = &delta.content {
            self.append_text(Channel::Message, text, out)?;
        }
        if let Some(text) = &delta.refusal
            && !text.is_empty()
        {
            self.refused = true;
            self.append_text(Channel::Message, text, out)?;
        }
        for call in delta.tool_calls.into_iter().flatten() {
            self.apply_tool_delta(ToolDelta::from(call), out)?;
        }
        Ok(())
    }

    fn append_text(
        &mut self,
        channel: Channel,
        text: &str,
        out: &mut Vec<ReducedEvent>,
    ) -> Result<(), Failure> {
        if text.is_empty() {
            return Ok(());
        }
        self.reserve(text.len())?;
        let existing = self.items.iter().position(|item| {
            matches!(
                (channel, &item.body),
                (Channel::Thinking, ItemBody::Thinking(_))
                    | (Channel::Message, ItemBody::Message(_))
            )
        });
        let at = match existing {
            Some(at) => at,
            None => {
                let (suffix, kind, body) = match channel {
                    Channel::Thinking => (
                        "thinking",
                        ItemKind::Thinking,
                        ItemBody::Thinking(String::new()),
                    ),
                    Channel::Message => (
                        "message",
                        ItemKind::AssistantMessage,
                        ItemBody::Message(String::new()),
                    ),
                };
                self.open_item(suffix, kind, None, body, out).0
            }
        };
        let Some(item) = self.items.get_mut(at) else {
            return Ok(());
        };
        let delta = match &mut item.body {
            ItemBody::Thinking(buffer) => {
                buffer.push_str(text);
                BlockDelta::ThinkingDelta {
                    text: text.to_owned(),
                }
            }
            ItemBody::Message(buffer) => {
                buffer.push_str(text);
                BlockDelta::TextDelta {
                    text: text.to_owned(),
                }
            }
            ItemBody::ToolCall(_) => return Ok(()),
        };
        let item_id = item.id.clone();
        self.emit_delta(item_id, delta, out);
        Ok(())
    }

    fn apply_tool_delta(
        &mut self,
        delta: ToolDelta,
        out: &mut Vec<ReducedEvent>,
    ) -> Result<(), Failure> {
        self.reserve(delta.byte_len())?;
        match self.route_tool_delta(&delta)? {
            Route::Ignore => Ok(()),
            Route::Open => self.open_tool_call(delta, out),
            Route::Extend(at) => {
                self.extend_tool_call(at, delta, out);
                Ok(())
            }
        }
    }

    fn route_tool_delta(&self, delta: &ToolDelta) -> Result<Route, Failure> {
        let latest_if = |accepts: fn(&ToolCall) -> bool| {
            self.latest_tool
                .filter(|&at| self.tool(at).is_some_and(accepts))
        };
        let candidate = match (&delta.id, delta.index) {
            (Some(id), index) => self
                .last_tool_where(|call| {
                    call.provider_id.as_ref() == Some(id)
                        && (index.is_none() || call.index.is_none() || call.index == index)
                })
                .or_else(|| match index {
                    Some(_) => self
                        .last_tool_where(|call| call.index == index)
                        .filter(|&at| self.tool(at).is_some_and(|call| call.provider_id.is_none()))
                        .or_else(|| {
                            latest_if(|call| call.index.is_none() && call.provider_id.is_none())
                        }),
                    None => latest_if(|call| call.provider_id.is_none()),
                }),
            (None, Some(_)) => self
                .last_tool_where(|call| call.index == delta.index)
                .or_else(|| latest_if(|call| call.index.is_none())),
            (None, None) if delta.name.is_some() => self.latest_tool,
            (None, None) if delta.arguments.is_empty() => return Ok(Route::Ignore),
            (None, None) => Some(self.unaddressed_target()?),
        };
        Ok(match candidate {
            Some(at)
                if self
                    .tool(at)
                    .is_some_and(|call| !call.is_superseded_by(delta)) =>
            {
                Route::Extend(at)
            }
            _ => Route::Open,
        })
    }

    fn unaddressed_target(&self) -> Result<usize, Failure> {
        let mut streaming = self.tools().filter(|(_, call)| !call.boundary.is_closed());
        if let (Some((at, _)), None) = (streaming.next(), streaming.next()) {
            return Ok(at);
        }
        let indexed = self
            .tools()
            .filter(|(_, call)| call.index.is_some())
            .count();
        match self.latest_tool {
            Some(at) if indexed < 2 => Ok(at),
            Some(_) => Err(Failure::local(
                "ambiguous_tool_delta",
                "tool call fragment without id or index matches more than one call",
            )),
            None => Err(Failure::local(
                "orphan_tool_delta",
                "tool call fragment without id or index has no call to join",
            )),
        }
    }

    fn open_tool_call(
        &mut self,
        delta: ToolDelta,
        out: &mut Vec<ReducedEvent>,
    ) -> Result<(), Failure> {
        let ordinal = self.tools().count();
        let max = self.config.limits.max_tool_calls;
        if ordinal >= max {
            return Err(Failure::limit(format!("response exceeds {max} tool calls")));
        }
        let ToolDelta {
            index,
            id,
            name,
            arguments,
        } = delta;
        let tool_call_id = match &id {
            Some(id)
                if self
                    .tools()
                    .all(|(_, call)| call.tool_call_id.as_str() != id) =>
            {
                ToolCallId::new(id.as_str())
            }
            _ => ToolCallId::new(format!("{}:call-{ordinal}", self.config.id_prefix)),
        };
        let mut boundary = JsonBoundary::default();
        boundary.scan(&arguments);
        let call = ToolCall {
            index,
            provider_id: id.clone(),
            tool_call_id: tool_call_id.clone(),
            name: name.clone().unwrap_or_default(),
            arguments: arguments.clone(),
            boundary,
        };
        let (at, item_id) = self.open_item(
            &format!("tool-{ordinal}"),
            ItemKind::ToolCall,
            id,
            ItemBody::ToolCall(call),
            out,
        );
        self.latest_tool = Some(at);
        let delta = BlockDelta::ToolArgumentsDelta {
            tool_call_id,
            name,
            sandbox_owner: SandboxOwner::Echobot,
            json_fragment: arguments,
        };
        self.emit_delta(item_id, delta, out);
        Ok(())
    }

    fn extend_tool_call(&mut self, at: usize, delta: ToolDelta, out: &mut Vec<ReducedEvent>) {
        self.latest_tool = Some(at);
        let Some(item) = self.items.get_mut(at) else {
            return;
        };
        let ItemBody::ToolCall(call) = &mut item.body else {
            return;
        };
        call.index = call.index.or(delta.index);
        if call.provider_id.is_none() {
            call.provider_id = delta.id;
        }
        let late_name = delta.name.filter(|_| call.name.is_empty());
        if let Some(name) = &late_name {
            call.name.clone_from(name);
        }
        if delta.arguments.is_empty() && late_name.is_none() {
            return;
        }
        call.arguments.push_str(&delta.arguments);
        call.boundary.scan(&delta.arguments);
        let block_delta = BlockDelta::ToolArgumentsDelta {
            tool_call_id: call.tool_call_id.clone(),
            name: late_name,
            sandbox_owner: SandboxOwner::Echobot,
            json_fragment: delta.arguments,
        };
        let item_id = item.id.clone();
        self.emit_delta(item_id, block_delta, out);
    }

    fn tools(&self) -> impl DoubleEndedIterator<Item = (usize, &ToolCall)> {
        self.items
            .iter()
            .enumerate()
            .filter_map(|(at, item)| match &item.body {
                ItemBody::ToolCall(call) => Some((at, call)),
                _ => None,
            })
    }

    fn tool(&self, at: usize) -> Option<&ToolCall> {
        match self.items.get(at) {
            Some(OpenItem {
                body: ItemBody::ToolCall(call),
                ..
            }) => Some(call),
            _ => None,
        }
    }

    fn last_tool_where(&self, predicate: impl Fn(&ToolCall) -> bool) -> Option<usize> {
        self.tools()
            .rev()
            .find(|(_, call)| predicate(call))
            .map(|(at, _)| at)
    }

    fn reserve(&mut self, bytes: usize) -> Result<(), Failure> {
        self.output_bytes = self.output_bytes.saturating_add(bytes);
        let max = self.config.limits.max_output_bytes;
        if self.output_bytes > max {
            return Err(Failure::limit(format!(
                "response output exceeds {max} bytes"
            )));
        }
        Ok(())
    }

    fn apply_usage(&mut self, usage: &Value, out: &mut Vec<ReducedEvent>) {
        let incoming = parse_usage(usage);
        let mode = self.config.usage_mode;
        let update = match mode {
            UsageUpdateMode::Delta => incoming,
            UsageUpdateMode::Cumulative => {
                let mut merged = self.usage;
                merged.reconcile(incoming, mode);
                if merged == self.usage {
                    return;
                }
                self.usage = merged;
                merged
            }
        };
        if update != Usage::default() {
            let payload = EventPayload::UsageUpdated {
                turn_id: self.config.turn_id.clone(),
                usage: update,
                mode,
            };
            self.emit(payload, out);
        }
    }

    fn report_extra_choice(&mut self, index: u64, out: &mut Vec<ReducedEvent>) {
        if !std::mem::replace(&mut self.reported_extra_choice, true) {
            self.emit_error(
                format!("ignored choice index {index}; only choice 0 is reduced"),
                out,
            );
        }
    }

    fn done(&mut self, out: &mut Vec<ReducedEvent>) {
        match self.finish_reason.take() {
            Some(raw) => self.complete(raw, out),
            None => self.fail(
                Failure::local(
                    "done_without_finish_reason",
                    "stream sent [DONE] before finish_reason",
                ),
                out,
            ),
        }
    }

    fn complete(&mut self, raw: String, out: &mut Vec<ReducedEvent>) {
        let mut stop_reason = StopReason::from_raw(raw);
        if self.refused && stop_reason.kind == StopReasonKind::EndTurn {
            stop_reason.kind = StopReasonKind::Refusal;
        }
        let (status, failure) = match stop_reason.kind {
            StopReasonKind::Error => {
                let raw = stop_reason.raw.as_deref().unwrap_or_default();
                let failure = format!("provider ended the stream with finish_reason {raw}");
                (TurnTerminalStatus::Failed, Some(failure))
            }
            StopReasonKind::Interrupted | StopReasonKind::Cancelled => {
                (TurnTerminalStatus::Interrupted, None)
            }
            _ => (TurnTerminalStatus::Completed, None),
        };
        self.terminate(status, stop_reason, failure, out);
    }

    fn fail(&mut self, failure: Failure, out: &mut Vec<ReducedEvent>) {
        let stop_reason = StopReason::error(failure.source, Some(failure.raw));
        self.terminate(
            TurnTerminalStatus::Failed,
            stop_reason,
            Some(failure.reason),
            out,
        );
    }

    fn terminate(
        &mut self,
        status: TurnTerminalStatus,
        stop_reason: StopReason,
        failure: Option<String>,
        out: &mut Vec<ReducedEvent>,
    ) {
        self.terminated = true;
        self.decoder.clear();
        let item_status = match status {
            TurnTerminalStatus::Completed => ItemTerminalStatus::Completed,
            TurnTerminalStatus::Interrupted => ItemTerminalStatus::Interrupted,
            TurnTerminalStatus::Failed => ItemTerminalStatus::Failed,
        };
        let mut problems = Vec::new();
        for OpenItem { id, body } in std::mem::take(&mut self.items) {
            let (kind, provider_item_id, status, block) = match body {
                ItemBody::Thinking(text) => (
                    ItemKind::Thinking,
                    None,
                    item_status,
                    Block::Thinking {
                        text,
                        redacted: false,
                    },
                ),
                ItemBody::Message(text) => (
                    ItemKind::AssistantMessage,
                    None,
                    item_status,
                    Block::Text { text },
                ),
                ItemBody::ToolCall(call) => {
                    let invalid = arguments_problem(&call.arguments);
                    let arguments_complete = invalid.is_none();
                    let problem = if call.name.is_empty() {
                        Some(format!(
                            "tool call {} has no function name",
                            call.tool_call_id
                        ))
                    } else {
                        invalid.map(|reason| {
                            format!(
                                "tool call {} ({}) has invalid arguments: {reason}",
                                call.tool_call_id, call.name
                            )
                        })
                    };
                    let mut status = item_status;
                    if status == ItemTerminalStatus::Completed
                        && let Some(problem) = problem
                    {
                        status = ItemTerminalStatus::Failed;
                        problems.push(problem);
                    }
                    let block = Block::ToolUse {
                        tool_call_id: call.tool_call_id,
                        name: call.name,
                        arguments_json: call.arguments,
                        arguments_complete,
                        sandbox_owner: SandboxOwner::Echobot,
                    };
                    (ItemKind::ToolCall, call.provider_id, status, block)
                }
            };
            let payload = EventPayload::ItemCompleted {
                turn_id: self.config.turn_id.clone(),
                item_id: id,
                provider_item_id,
                kind,
                status,
                blocks: vec![block],
            };
            self.emit(payload, out);
        }
        for reason in problems.into_iter().chain(failure) {
            self.emit_error(reason, out);
        }
        let payload = EventPayload::TurnCompleted {
            turn_id: self.config.turn_id.clone(),
            status,
            stop_reason,
            usage: self.usage,
            usage_mode: self.config.usage_mode,
        };
        self.emit(payload, out);
    }

    fn open_item(
        &mut self,
        suffix: &str,
        kind: ItemKind,
        provider_item_id: Option<String>,
        body: ItemBody,
        out: &mut Vec<ReducedEvent>,
    ) -> (usize, ItemId) {
        let id = ItemId::new(format!("{}:{suffix}", self.config.id_prefix));
        let payload = EventPayload::ItemStarted {
            turn_id: self.config.turn_id.clone(),
            item_id: id.clone(),
            provider_item_id,
            kind,
        };
        self.emit(payload, out);
        let at = self.items.len();
        self.items.push(OpenItem {
            id: id.clone(),
            body,
        });
        (at, id)
    }

    fn emit_delta(&mut self, item_id: ItemId, delta: BlockDelta, out: &mut Vec<ReducedEvent>) {
        let payload = EventPayload::BlockDelta {
            turn_id: self.config.turn_id.clone(),
            item_id,
            block_index: 0,
            delta,
        };
        self.emit(payload, out);
    }

    fn emit_error(&mut self, reason: String, out: &mut Vec<ReducedEvent>) {
        let payload = EventPayload::Error {
            turn_id: Some(self.config.turn_id.clone()),
            error: CoreError::InvalidInput {
                reason: truncate_detail(&reason),
            },
        };
        self.emit(payload, out);
    }

    fn emit(&mut self, payload: EventPayload, out: &mut Vec<ReducedEvent>) {
        self.emitted = self.emitted.saturating_add(1);
        out.push(ReducedEvent {
            id: EventId::new(format!("{}:sse-{}", self.config.id_prefix, self.emitted)),
            payload,
        });
    }
}

#[derive(Debug, Clone, Copy)]
enum Channel {
    Thinking,
    Message,
}

enum Route {
    Ignore,
    Open,
    Extend(usize),
}

#[derive(Debug, Clone)]
struct OpenItem {
    id: ItemId,
    body: ItemBody,
}

#[derive(Debug, Clone)]
enum ItemBody {
    Thinking(String),
    Message(String),
    ToolCall(ToolCall),
}

#[derive(Debug, Clone)]
struct ToolCall {
    index: Option<u64>,
    provider_id: Option<String>,
    tool_call_id: ToolCallId,
    name: String,
    arguments: String,
    boundary: JsonBoundary,
}

impl ToolCall {
    /// Whether `delta`, routed here by `id` or `index`, actually starts a new call.
    fn is_superseded_by(&self, delta: &ToolDelta) -> bool {
        let same_id = match (&self.provider_id, &delta.id) {
            (Some(known), Some(incoming)) if known != incoming => return true,
            (Some(_), Some(_)) => true,
            _ => false,
        };
        let Some(name) = delta.name.as_ref().filter(|_| !self.name.is_empty()) else {
            return false;
        };
        let closed = self.boundary.is_closed();
        if *name != self.name {
            !same_id || closed
        } else {
            !same_id && closed && !delta.arguments.is_empty()
        }
    }
}

struct ToolDelta {
    index: Option<u64>,
    id: Option<String>,
    name: Option<String>,
    arguments: String,
}

impl ToolDelta {
    fn byte_len(&self) -> usize {
        self.id
            .as_ref()
            .map_or(0, String::len)
            .saturating_add(self.name.as_ref().map_or(0, String::len))
            .saturating_add(self.arguments.len())
    }
}

impl From<WireToolCall> for ToolDelta {
    fn from(wire: WireToolCall) -> Self {
        let (name, arguments) = wire
            .function
            .map_or((None, None), |function| (function.name, function.arguments));
        Self {
            index: wire.index,
            id: wire.id.filter(|id| !id.is_empty()),
            name: name.filter(|name| !name.is_empty()),
            arguments: arguments.unwrap_or_default(),
        }
    }
}

/// Tracks whether a streamed JSON object or array has closed, without reparsing.
#[derive(Debug, Clone, Default)]
struct JsonBoundary {
    depth: usize,
    opened: bool,
    in_string: bool,
    escaped: bool,
}

impl JsonBoundary {
    fn scan(&mut self, fragment: &str) {
        for byte in fragment.bytes() {
            if self.escaped {
                self.escaped = false;
            } else if self.in_string {
                match byte {
                    b'\\' => self.escaped = true,
                    b'"' => self.in_string = false,
                    _ => {}
                }
            } else {
                match byte {
                    b'"' => self.in_string = true,
                    b'{' | b'[' => {
                        self.depth = self.depth.saturating_add(1);
                        self.opened = true;
                    }
                    b'}' | b']' => self.depth = self.depth.saturating_sub(1),
                    _ => {}
                }
            }
        }
    }

    const fn is_closed(&self) -> bool {
        self.opened && self.depth == 0 && !self.in_string
    }
}

struct Failure {
    source: StopReasonSource,
    raw: String,
    reason: String,
}

impl Failure {
    fn local(raw: &str, reason: impl Into<String>) -> Self {
        Self {
            source: StopReasonSource::Local,
            raw: raw.to_owned(),
            reason: reason.into(),
        }
    }

    fn limit(reason: String) -> Self {
        Self::local("limit_exceeded", reason)
    }
}

enum Frame {
    Event { name: String, data: String },
    Unframed(String),
}

impl Frame {
    fn is_complete(&self) -> bool {
        match self {
            Self::Unframed(line) => serde_json::from_str::<IgnoredAny>(line).is_ok(),
            Self::Event { name, data } => {
                let payload = data.trim();
                name == "error"
                    || payload.is_empty()
                    || payload == "[DONE]"
                    || serde_json::from_str::<IgnoredAny>(payload).is_ok()
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
struct SseDecoder {
    line: Vec<u8>,
    data: Option<String>,
    event: String,
    skip_lf: bool,
    past_first_line: bool,
    last_event_id: Option<String>,
    retry_ms: Option<u64>,
}

impl SseDecoder {
    fn next_frame(
        &mut self,
        input: &mut &[u8],
        limits: &SseLimits,
    ) -> Result<Option<Frame>, Failure> {
        loop {
            if self.skip_lf && !input.is_empty() {
                self.skip_lf = false;
                if let Some(rest) = input.strip_prefix(b"\n") {
                    *input = rest;
                }
            }
            let Some(end) = input
                .iter()
                .position(|&byte| byte == b'\n' || byte == b'\r')
            else {
                self.buffer(input, limits)?;
                *input = &[];
                return Ok(None);
            };
            let (head, tail) = input.split_at(end);
            self.buffer(head, limits)?;
            self.skip_lf = tail.first() == Some(&b'\r');
            *input = tail.get(1..).unwrap_or_default();
            if let Some(frame) = self.end_line(limits)? {
                return Ok(Some(frame));
            }
        }
    }

    fn flush(&mut self, limits: &SseLimits) -> Result<Option<Frame>, Failure> {
        if !self.line.is_empty()
            && let Some(frame) = self.end_line(limits)?
        {
            return Ok(Some(frame));
        }
        Ok(self.dispatch())
    }

    fn clear(&mut self) {
        self.line = Vec::new();
        self.data = None;
        self.event = String::new();
    }

    fn buffer(&mut self, bytes: &[u8], limits: &SseLimits) -> Result<(), Failure> {
        let max = limits.max_line_bytes;
        if self.line.len().saturating_add(bytes.len()) > max {
            return Err(Failure::limit(format!("SSE line exceeds {max} bytes")));
        }
        self.line.extend_from_slice(bytes);
        Ok(())
    }

    fn end_line(&mut self, limits: &SseLimits) -> Result<Option<Frame>, Failure> {
        let mut bytes = std::mem::take(&mut self.line);
        if !std::mem::replace(&mut self.past_first_line, true) && bytes.starts_with(UTF8_BOM) {
            bytes.drain(..UTF8_BOM.len());
        }
        if bytes.is_empty() {
            return Ok(self.dispatch());
        }
        if bytes.starts_with(b":") {
            return Ok(None);
        }
        let line = String::from_utf8(bytes)
            .map_err(|_| Failure::local("invalid_utf8", "SSE line is not valid UTF-8"))?;
        if line.starts_with('{') {
            return Ok(Some(Frame::Unframed(line)));
        }
        let (field, value) = line.split_once(':').map_or((line.as_str(), ""), |(f, v)| {
            (f, v.strip_prefix(' ').unwrap_or(v))
        });
        match field {
            "data" => self.push_data(value, limits)?,
            "event" => value.clone_into(&mut self.event),
            "id" if !value.contains('\0') => self.last_event_id = Some(value.to_owned()),
            "retry" if value.bytes().all(|byte| byte.is_ascii_digit()) => {
                self.retry_ms = value.parse().ok().or(self.retry_ms);
            }
            _ => {}
        }
        Ok(None)
    }

    fn push_data(&mut self, value: &str, limits: &SseLimits) -> Result<(), Failure> {
        let joined = match self.data.as_mut() {
            Some(data) => {
                data.push('\n');
                data
            }
            None => self.data.insert(String::new()),
        };
        let max = limits.max_frame_bytes;
        if joined.len().saturating_add(value.len()) > max {
            return Err(Failure::limit(format!(
                "SSE frame data exceeds {max} bytes"
            )));
        }
        joined.push_str(value);
        Ok(())
    }

    fn dispatch(&mut self) -> Option<Frame> {
        let name = std::mem::take(&mut self.event);
        match self.data.take() {
            Some(data) => Some(Frame::Event { name, data }),
            None if name == "error" => Some(Frame::Event {
                name,
                data: String::new(),
            }),
            None => None,
        }
    }
}

#[derive(Deserialize)]
struct Chunk {
    choices: Option<Vec<WireChoice>>,
    usage: Option<Value>,
    error: Option<Value>,
}

#[derive(Deserialize)]
struct WireChoice {
    index: Option<u64>,
    delta: Option<WireDelta>,
    finish_reason: Option<String>,
}

#[derive(Deserialize)]
struct WireDelta {
    content: Option<String>,
    refusal: Option<String>,
    reasoning_content: Option<Value>,
    reasoning: Option<Value>,
    tool_calls: Option<Vec<WireToolCall>>,
}

#[derive(Deserialize)]
struct WireToolCall {
    index: Option<u64>,
    id: Option<String>,
    function: Option<WireFunction>,
}

#[derive(Deserialize)]
struct WireFunction {
    name: Option<String>,
    arguments: Option<String>,
}

fn arguments_problem(raw: &str) -> Option<String> {
    if !raw.trim_start().starts_with('{') {
        return Some("arguments are not a JSON object".to_owned());
    }
    match ArgsDigest::from_canonical_json_str(raw) {
        Ok(_) => None,
        Err(CoreError::InvalidInput { reason }) => Some(reason),
        Err(error) => Some(error.to_string()),
    }
}

fn parse_usage(usage: &Value) -> Usage {
    let count = |path: &[&str]| {
        path.iter()
            .try_fold(usage, |value, key| value.get(key))
            .and_then(Value::as_u64)
    };
    Usage {
        input_tokens: count(&["prompt_tokens"]).unwrap_or_default(),
        output_tokens: count(&["completion_tokens"]).unwrap_or_default(),
        cached_input_tokens: count(&["prompt_tokens_details", "cached_tokens"])
            .or_else(|| count(&["prompt_cache_hit_tokens"]))
            .unwrap_or_default(),
        reasoning_tokens: count(&["completion_tokens_details", "reasoning_tokens"])
            .unwrap_or_default(),
        total_tokens: count(&["total_tokens"]).unwrap_or_default(),
    }
}

fn provider_failure(error: &Value) -> Failure {
    let field = |key: &str| match error.get(key) {
        Some(Value::String(text)) if !text.is_empty() => Some(text.clone()),
        Some(Value::Number(number)) => Some(number.to_string()),
        _ => None,
    };
    let kind = field("type");
    let code = field("code");
    let message = match error {
        Value::String(message) => message.clone(),
        _ => field("message").unwrap_or_else(|| error.to_string()),
    };
    let labels: Vec<String> = [("type", &kind), ("code", &code)]
        .into_iter()
        .filter_map(|(label, value)| value.as_ref().map(|value| format!("{label}={value}")))
        .collect();
    let reason = if labels.is_empty() {
        format!("provider error: {message}")
    } else {
        format!("provider error ({}): {message}", labels.join(", "))
    };
    Failure {
        source: StopReasonSource::Provider,
        raw: truncate_detail(&code.or(kind).unwrap_or_else(|| "error".to_owned())),
        reason,
    }
}

fn error_event_failure(data: &str) -> Failure {
    let value = match data.trim() {
        "" => Value::String("error event without detail".to_owned()),
        text => serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_owned())),
    };
    provider_failure(
        value
            .get("error")
            .filter(|error| !error.is_null())
            .unwrap_or(&value),
    )
}

fn truncate_detail(detail: &str) -> String {
    let mut end = detail.len().min(MAX_ERROR_DETAIL_BYTES);
    while !detail.is_char_boundary(end) {
        end -= 1;
    }
    detail.get(..end).unwrap_or_default().to_owned()
}
