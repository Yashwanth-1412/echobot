//! Pure view-model projection from canonical `core::protocol` sessions and
//! events into virtualized transcript rows, capability-gated composer states,
//! approval references, and redacted audit entries.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use core::protocol::{
    ApprovalPromptState, Block, Capabilities, CoreError, Cursor, Event, ItemId, ItemKind,
    ItemStatus, QuestionPromptState, SandboxOwner, Session, SessionStatus, Snapshot,
    StopReasonKind, ToolCallId, Turn, TurnId, TurnStatus, Usage,
};
use serde_json::Value;

/// Allowed built-in workspace file tools eligible for narrow `AlwaysAllow`
/// grants in v0.1 (ADR-04). `exec` and unknown tools are never eligible.
const FILE_TOOL_ALWAYS_ALLOW: [&str; 3] = ["read", "write", "edit"];

/// Incremental diff describing how a `MessageScrollerState` should update
/// after applying one or more canonical events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptPatch {
    previous_len: usize,
    new_len: usize,
    remeasure_range: Option<Range<usize>>,
    requires_reset: bool,
}

impl TranscriptPatch {
    /// Returns the row count before the update.
    #[must_use]
    pub const fn previous_len(&self) -> usize {
        self.previous_len
    }

    /// Returns the row count after the update.
    #[must_use]
    pub const fn new_len(&self) -> usize {
        self.new_len
    }

    /// Returns the inclusive-exclusive range of existing rows whose rendered
    /// height may have changed.
    #[must_use]
    pub fn remeasure_range(&self) -> Option<Range<usize>> {
        self.remeasure_range.clone()
    }

    /// Returns `true` when the row list changed structurally beyond simple
    /// tail appends and should reset or splice the virtual scroller.
    #[must_use]
    pub const fn requires_reset(&self) -> bool {
        self.requires_reset
    }
}

/// Visual tone for a compact turn status notice row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoticeTone {
    /// Neutral metadata summary (completed turn usage, etc.).
    Neutral,
    /// Active streaming / thinking indicator.
    Streaming,
    /// Interrupted or cancelled notice.
    Warning,
    /// Error stop notice.
    Danger,
}

/// Pairing summary for a tool call's execution output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCallResultView {
    output: String,
    is_error: bool,
    redacted: bool,
}

impl ToolCallResultView {
    /// Returns the redacted tool output text.
    #[must_use]
    pub fn output(&self) -> &str {
        &self.output
    }

    /// Returns whether the tool returned an error.
    #[must_use]
    pub const fn is_error(&self) -> bool {
        self.is_error
    }

    /// Returns whether secret redaction modified the output.
    #[must_use]
    pub const fn is_redacted(&self) -> bool {
        self.redacted
    }
}

/// Content variant for one virtualized transcript row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TranscriptRowKind {
    /// Outgoing user message (or mid-turn steer prompt).
    UserMessage {
        /// Prompt text.
        text: String,
        /// Whether this prompt was sent mid-turn via `SteerTurn`.
        is_steer: bool,
    },
    /// Assistant prose / markdown content.
    AssistantMessage {
        /// Accumulated markdown text.
        text: String,
        /// Whether the owning item is still streaming.
        streaming: bool,
    },
    /// Collapsible model thinking trace.
    Thinking {
        /// Reasoning text.
        text: String,
        /// Whether reasoning content was redacted by the provider.
        redacted: bool,
        /// Whether the trace is still streaming.
        streaming: bool,
    },
    /// Single-line collapsible tool execution card paired with its result if
    /// present.
    ToolCall {
        /// Stable tool call identifier.
        tool_call_id: ToolCallId,
        /// Tool verb (`read`, `write`, `edit`, `exec`, or MCP tool).
        name: String,
        /// Short target summary extracted from arguments JSON.
        target_summary: String,
        /// Exact arguments JSON string (pretty-printed when valid JSON).
        arguments_json: String,
        /// Whether argument streaming has finished cleanly.
        arguments_complete: bool,
        /// Lifecycle status of the tool call item.
        status: ItemStatus,
        /// Honest sandbox boundary owning this tool execution.
        sandbox_owner: SandboxOwner,
        /// Paired tool execution result when available.
        result: Option<ToolCallResultView>,
    },
    /// Unpaired tool result fallback (e.g. partial resume replay).
    StandaloneToolResult {
        /// Stable tool call identifier.
        tool_call_id: ToolCallId,
        /// Output payload.
        result: ToolCallResultView,
        /// Honest sandbox boundary that executed the tool.
        sandbox_owner: SandboxOwner,
    },
    /// Interactive single-use approval card (or compact receipt once decided).
    ApprovalPrompt {
        /// Stable tool call identifier bound to this approval.
        tool_call_id: ToolCallId,
        /// Tool name requesting approval.
        tool_name: String,
        /// Concise target summary for post-decision receipts.
        target_summary: String,
        /// Plain-language decision heading naming verb and object.
        title: String,
        /// Exact arguments or command string shown verbatim without truncation.
        exact_args: String,
        /// Honest sandbox boundary owning execution.
        sandbox_owner: SandboxOwner,
        /// Current approval resolution state.
        state: ApprovalPromptState,
        /// Whether narrow file-scope `AlwaysAllow` is permitted (never `exec`).
        allow_file_scope: bool,
        /// Optional narrow scope label, e.g. `src/protocol.rs`.
        file_scope_target: Option<String>,
    },
    /// Compact workspace file diff summary card.
    DiffSummary {
        /// Workspace-relative file path.
        path: String,
        /// Lines added.
        added_lines: u32,
        /// Lines removed.
        removed_lines: u32,
        /// Short diff description.
        summary: String,
    },
    /// Placeholder noting redacted or truncated output.
    RedactedOutput {
        /// Summary of the redacted content.
        summary: String,
        /// Original byte count prior to redaction.
        original_bytes: u64,
    },
    /// Recoverable or terminal error notice attached to the turn.
    Error {
        /// Stable error code.
        code: String,
        /// Safe redacted error explanation.
        message: String,
        /// Whether the thread can continue with another turn.
        recoverable: bool,
    },
    /// Compact turn lifecycle summary or live streaming shimmer row.
    TurnNotice {
        /// Short human-readable status line.
        label: String,
        /// Semantic presentation tone.
        tone: NoticeTone,
        /// Optional token usage summary.
        usage: Option<Usage>,
    },
}

/// One stable-identity row rendered by `MessageScroller`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptRow {
    id: String,
    turn_id: TurnId,
    item_id: Option<ItemId>,
    kind: TranscriptRowKind,
}

impl TranscriptRow {
    /// Returns the stable domain-derived row identifier (never a list index).
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Returns the owning turn identifier.
    #[must_use]
    pub fn turn_id(&self) -> &TurnId {
        &self.turn_id
    }

    /// Returns the owning item identifier when this row represents a block.
    #[must_use]
    pub fn item_id(&self) -> Option<&ItemId> {
        self.item_id.as_ref()
    }

    /// Returns the row's semantic content variant.
    #[must_use]
    pub fn kind(&self) -> &TranscriptRowKind {
        &self.kind
    }
}

/// Reference to an active pending approval inside the transcript.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingApprovalRef {
    row_ix: usize,
    turn_id: TurnId,
    tool_call_id: ToolCallId,
    tool_name: String,
    sandbox_owner: SandboxOwner,
}

impl PendingApprovalRef {
    /// Returns the current row index in `TranscriptViewModel::rows()`.
    #[must_use]
    pub const fn row_ix(&self) -> usize {
        self.row_ix
    }

    /// Returns the owning turn identifier.
    #[must_use]
    pub fn turn_id(&self) -> &TurnId {
        &self.turn_id
    }

    /// Returns the pending tool call identifier.
    #[must_use]
    pub fn tool_call_id(&self) -> &ToolCallId {
        &self.tool_call_id
    }

    /// Returns the pending tool name.
    #[must_use]
    pub fn tool_name(&self) -> &str {
        &self.tool_name
    }

    /// Returns the honest sandbox owner for this approval.
    #[must_use]
    pub const fn sandbox_owner(&self) -> SandboxOwner {
        self.sandbox_owner
    }
}

/// Capability-gated composer interaction state derived purely from the
/// active session's status and adapter [`Capabilities`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComposerPolicy {
    can_send: bool,
    can_stop: bool,
    can_steer: bool,
    locked_by_approval: bool,
    placeholder: String,
    capability_note: Option<String>,
}

impl ComposerPolicy {
    /// Whether starting a new turn is permitted right now.
    #[must_use]
    pub const fn is_send_enabled(&self) -> bool {
        self.can_send
    }

    /// Whether interrupting the active turn is permitted right now.
    #[must_use]
    pub const fn is_stop_enabled(&self) -> bool {
        self.can_stop
    }

    /// Whether steering the in-flight turn is permitted right now.
    #[must_use]
    pub const fn is_steer_enabled(&self) -> bool {
        self.can_steer
    }

    /// Whether the composer is locked until a pending approval is answered.
    #[must_use]
    pub const fn is_locked_by_approval(&self) -> bool {
        self.locked_by_approval
    }

    /// Contextual placeholder copy for the composer textarea.
    #[must_use]
    pub fn placeholder(&self) -> &str {
        &self.placeholder
    }

    /// Honest explanation when an adapter capability is unsupported.
    #[must_use]
    pub fn capability_note(&self) -> Option<&str> {
        self.capability_note.as_deref()
    }
}

/// Redacted audit drawer entry projected from canonical session history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditEntry {
    id: String,
    turn_id: TurnId,
    category: String,
    summary: String,
    status: String,
    sandbox_owner: Option<SandboxOwner>,
}

impl AuditEntry {
    /// Stable entry identifier.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Owning turn identifier.
    #[must_use]
    pub fn turn_id(&self) -> &TurnId {
        &self.turn_id
    }

    /// Short category label (`Tool`, `Approval`, `Turn`, `Error`).
    #[must_use]
    pub fn category(&self) -> &str {
        &self.category
    }

    /// Redacted human-readable description.
    #[must_use]
    pub fn summary(&self) -> &str {
        &self.summary
    }

    /// Current outcome label.
    #[must_use]
    pub fn status(&self) -> &str {
        &self.status
    }

    /// Honest sandbox boundary when applicable.
    #[must_use]
    pub const fn sandbox_owner(&self) -> Option<SandboxOwner> {
        self.sandbox_owner
    }
}

/// Pure view-model holding the canonical [`Session`] projection and derived
/// virtualized rows for one thread.
#[derive(Debug, Clone)]
pub struct TranscriptViewModel {
    session: Session,
    rows: Vec<TranscriptRow>,
    expanded_rows: BTreeSet<String>,
    auto_expanded_errors: BTreeSet<String>,
    batches_applied: usize,
    events_applied: usize,
}

impl TranscriptViewModel {
    /// Builds a view-model from an initial [`Snapshot`].
    #[must_use]
    pub fn from_snapshot(snapshot: Snapshot) -> Self {
        let mut model = Self {
            session: snapshot.session,
            rows: Vec::new(),
            expanded_rows: BTreeSet::new(),
            auto_expanded_errors: BTreeSet::new(),
            batches_applied: 0,
            events_applied: 0,
        };
        model.rebuild_rows();
        model
    }

    /// Replaces the entire projection from a fresh [`Snapshot`].
    pub fn apply_snapshot(&mut self, snapshot: Snapshot) -> TranscriptPatch {
        let previous_len = self.rows.len();
        self.session = snapshot.session;
        self.rebuild_rows();
        TranscriptPatch {
            previous_len,
            new_len: self.rows.len(),
            remeasure_range: None,
            requires_reset: true,
        }
    }

    /// Applies a coalesced batch of canonical [`Event`]s idempotently,
    /// skipping events already covered by the current cursor.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError`] if a new event violates protocol sequencing or
    /// lifecycle invariants.
    pub fn apply_events(&mut self, events: &[Event]) -> Result<TranscriptPatch, CoreError> {
        let previous_rows = self.rows.clone();
        let previous_len = previous_rows.len();
        let mut applied_any = false;
        for event in events {
            if event.seq <= self.session.updated_seq {
                continue;
            }
            self.session.apply_event(event)?;
            self.events_applied = self.events_applied.saturating_add(1);
            applied_any = true;
        }
        if applied_any {
            self.batches_applied = self.batches_applied.saturating_add(1);
            self.rebuild_rows();
        }
        Ok(compute_patch(&previous_rows, &self.rows, previous_len))
    }

    /// Returns the underlying canonical [`Session`].
    #[must_use]
    pub fn session(&self) -> &Session {
        &self.session
    }

    /// Returns the acknowledged [`Cursor`] for resume requests.
    #[must_use]
    pub fn cursor(&self) -> Cursor {
        Cursor::new(self.session.updated_seq)
    }

    /// Returns the active adapter [`Capabilities`].
    #[must_use]
    pub fn capabilities(&self) -> Capabilities {
        self.session.capabilities
    }

    /// Returns the current ordered virtualized rows.
    #[must_use]
    pub fn rows(&self) -> &[TranscriptRow] {
        &self.rows
    }

    /// Returns how many non-empty event batches have been applied.
    #[must_use]
    pub const fn batches_applied(&self) -> usize {
        self.batches_applied
    }

    /// Returns how many individual canonical events have been applied.
    #[must_use]
    pub const fn events_applied(&self) -> usize {
        self.events_applied
    }

    /// Returns whether a collapsible row (`ToolCall` or `Thinking`) is expanded.
    #[must_use]
    pub fn is_row_expanded(&self, row_id: &str) -> bool {
        self.expanded_rows.contains(row_id)
    }

    /// Toggles expansion for a collapsible row and returns the new state.
    pub fn toggle_row_expanded(&mut self, row_id: &str) -> bool {
        if self.expanded_rows.remove(row_id) {
            false
        } else {
            self.expanded_rows.insert(row_id.to_owned());
            true
        }
    }

    /// Returns all currently pending approval checkpoints in display order.
    #[must_use]
    pub fn pending_approvals(&self) -> Vec<PendingApprovalRef> {
        self.rows
            .iter()
            .enumerate()
            .filter_map(|(row_ix, row)| match &row.kind {
                TranscriptRowKind::ApprovalPrompt {
                    tool_call_id,
                    tool_name,
                    sandbox_owner,
                    state: ApprovalPromptState::Pending,
                    ..
                } => Some(PendingApprovalRef {
                    row_ix,
                    turn_id: row.turn_id.clone(),
                    tool_call_id: tool_call_id.clone(),
                    tool_name: tool_name.clone(),
                    sandbox_owner: *sandbox_owner,
                }),
                _ => None,
            })
            .collect()
    }

    /// Returns total reconciled token usage across all turns in this session.
    #[must_use]
    pub fn total_usage(&self) -> Usage {
        let mut total = Usage::default();
        for turn in &self.session.turns {
            total.input_tokens = total.input_tokens.saturating_add(turn.usage.input_tokens);
            total.output_tokens = total.output_tokens.saturating_add(turn.usage.output_tokens);
            total.cached_input_tokens = total
                .cached_input_tokens
                .saturating_add(turn.usage.cached_input_tokens);
            total.reasoning_tokens = total
                .reasoning_tokens
                .saturating_add(turn.usage.reasoning_tokens);
            total.total_tokens = total.total_tokens.saturating_add(turn.usage.total_tokens);
        }
        total
    }

    /// Computes honest capability-gated composer controls for `agent_name`.
    #[must_use]
    pub fn composer_policy(&self, agent_name: &str, has_configured_model: bool) -> ComposerPolicy {
        let caps = self.session.capabilities;
        let has_pending_approval = !self.pending_approvals().is_empty();
        if has_pending_approval || self.session.status == SessionStatus::AwaitingApproval {
            return ComposerPolicy {
                can_send: false,
                can_stop: caps.supports_interrupt && self.session.active_turn.is_some(),
                can_steer: false,
                locked_by_approval: true,
                placeholder: "Answer the approval above to continue".to_owned(),
                capability_note: None,
            };
        }
        match self.session.status {
            SessionStatus::Running => {
                let note = if caps.supports_steer {
                    None
                } else {
                    Some("Mid-turn steer is unsupported by this adapter".to_owned())
                };
                ComposerPolicy {
                    can_send: false,
                    can_stop: caps.supports_interrupt,
                    can_steer: caps.supports_steer,
                    locked_by_approval: false,
                    placeholder: if caps.supports_steer {
                        format!("Steer {agent_name} while running…")
                    } else {
                        "Turn in progress… Use Stop to interrupt".to_owned()
                    },
                    capability_note: note,
                }
            }
            SessionStatus::Idle => {
                let placeholder = if has_configured_model {
                    format!("Message {agent_name}…")
                } else {
                    "Configure a provider and model to start chatting".to_owned()
                };
                ComposerPolicy {
                    can_send: has_configured_model,
                    can_stop: false,
                    can_steer: false,
                    locked_by_approval: false,
                    placeholder,
                    capability_note: None,
                }
            }
            SessionStatus::Closed => ComposerPolicy {
                can_send: false,
                can_stop: false,
                can_steer: false,
                locked_by_approval: false,
                placeholder: "This session is closed".to_owned(),
                capability_note: None,
            },
            SessionStatus::AwaitingApproval => ComposerPolicy {
                can_send: false,
                can_stop: caps.supports_interrupt,
                can_steer: false,
                locked_by_approval: true,
                placeholder: "Answer the approval above to continue".to_owned(),
                capability_note: None,
            },
            SessionStatus::AwaitingQuestion => ComposerPolicy {
                can_send: false,
                can_stop: caps.supports_interrupt,
                can_steer: false,
                locked_by_approval: true,
                placeholder: "Answer the question above to continue".to_owned(),
                capability_note: None,
            },
        }
    }

    /// Projects redacted audit rows from the session's turns, tool calls,
    /// approvals, and errors for the audit drawer.
    #[must_use]
    pub fn audit_entries(&self) -> Vec<AuditEntry> {
        let mut entries = Vec::new();
        for turn in &self.session.turns {
            for item in &turn.items {
                for (block_ix, block) in item.blocks.iter().enumerate() {
                    match block {
                        Block::ToolUse {
                            tool_call_id,
                            name,
                            arguments_json,
                            sandbox_owner,
                            ..
                        } => {
                            let target = extract_target_summary(name, arguments_json);
                            entries.push(AuditEntry {
                                id: format!("audit:{}:{}:{block_ix}", turn.id, item.id),
                                turn_id: turn.id.clone(),
                                category: "Tool".to_owned(),
                                summary: format!("{name} {target} ({tool_call_id})"),
                                status: item_status_label(item.status).to_owned(),
                                sandbox_owner: Some(*sandbox_owner),
                            });
                        }
                        Block::ApprovalPrompt {
                            tool_call_id,
                            tool_name,
                            arguments_json,
                            sandbox_owner,
                            state,
                        } => {
                            let target = extract_target_summary(tool_name, arguments_json);
                            entries.push(AuditEntry {
                                id: format!("audit:{}:{}:{block_ix}", turn.id, item.id),
                                turn_id: turn.id.clone(),
                                category: "Approval".to_owned(),
                                summary: format!("{tool_name} {target} ({tool_call_id})"),
                                status: approval_state_label(*state).to_owned(),
                                sandbox_owner: Some(*sandbox_owner),
                            });
                        }
                        Block::Attachment {
                            name,
                            mime_type,
                            size_bytes,
                            ..
                        } => {
                            out.push(TranscriptRow {
                                id: row_id,
                                turn_id: turn.id.clone(),
                                item_id: Some(item.id.clone()),
                                kind: TranscriptRowKind::TurnNotice {
                                    label: format!(
                                        "Attachment: {name} ({mime_type}, {size_bytes} bytes)"
                                    ),
                                    tone: NoticeTone::Neutral,
                                    usage: None,
                                },
                            });
                        }
                        Block::QuestionPrompt {
                            title,
                            fields,
                            answer_json,
                            state,
                            ..
                        } => {
                            let (label, tone) = match state {
                                QuestionPromptState::Pending => {
                                    let summary = fields
                                        .first()
                                        .and_then(|field| {
                                            field.description.as_deref().or(field.title.as_deref())
                                        })
                                        .unwrap_or("awaiting response");
                                    (
                                        format!("Question ({title}): {summary}"),
                                        NoticeTone::Warning,
                                    )
                                }
                                QuestionPromptState::Answered => {
                                    let detail = answer_json.as_deref().unwrap_or("answered");
                                    (
                                        format!("Question answered ({title}): {detail}"),
                                        NoticeTone::Neutral,
                                    )
                                }
                                QuestionPromptState::Cancelled => {
                                    (format!("Question cancelled ({title})"), NoticeTone::Warning)
                                }
                            };
                            out.push(TranscriptRow {
                                id: row_id,
                                turn_id: turn.id.clone(),
                                item_id: Some(item.id.clone()),
                                kind: TranscriptRowKind::TurnNotice {
                                    label,
                                    tone,
                                    usage: None,
                                },
                            });
                        }
                        Block::Notice { kind, message, .. } => {
                            let tone = if kind.contains("failed") || kind.contains("error") {
                                NoticeTone::Danger
                            } else if kind.contains("retry") || kind.contains("skipped") {
                                NoticeTone::Warning
                            } else {
                                NoticeTone::Neutral
                            };
                            out.push(TranscriptRow {
                                id: row_id,
                                turn_id: turn.id.clone(),
                                item_id: Some(item.id.clone()),
                                kind: TranscriptRowKind::TurnNotice {
                                    label: message.clone(),
                                    tone,
                                    usage: None,
                                },
                            });
                        }
                        Block::Error { code, message, .. } => {
                            entries.push(AuditEntry {
                                id: format!("audit:{}:{}:{block_ix}", turn.id, item.id),
                                turn_id: turn.id.clone(),
                                category: "Error".to_owned(),
                                summary: format!("{code}: {message}"),
                                status: "Recorded".to_owned(),
                                sandbox_owner: None,
                            });
                        }
                        _ => {}
                    }
                }
            }
            if let Some(stop) = &turn.stop_reason {
                entries.push(AuditEntry {
                    id: format!("audit:{}:turn-end", turn.id),
                    turn_id: turn.id.clone(),
                    category: "Turn".to_owned(),
                    summary: format!(
                        "{} · {} in / {} out tokens",
                        turn.model.model_id, turn.usage.input_tokens, turn.usage.output_tokens
                    ),
                    status: stop_reason_label(stop.kind).to_owned(),
                    sandbox_owner: Some(self.session.capabilities.sandbox_owner),
                });
            }
        }
        entries
    }

    fn rebuild_rows(&mut self) {
        let mut rows = Vec::new();
        for turn in &self.session.turns {
            project_turn(turn, &mut rows);
        }
        for row in &rows {
            if let TranscriptRowKind::ToolCall {
                result: Some(res), ..
            } = &row.kind
                && res.is_error
                && self.auto_expanded_errors.insert(row.id.clone())
            {
                self.expanded_rows.insert(row.id.clone());
            }
        }
        self.rows = rows;
    }
}

fn project_turn(turn: &Turn, out: &mut Vec<TranscriptRow>) {
    let mut results_by_call: BTreeMap<ToolCallId, ToolCallResultView> = BTreeMap::new();
    for item in &turn.items {
        for block in &item.blocks {
            if let Block::ToolResult {
                tool_call_id,
                output,
                is_error,
                redacted,
                ..
            } = block
            {
                results_by_call.insert(
                    tool_call_id.clone(),
                    ToolCallResultView {
                        output: output.clone(),
                        is_error: *is_error,
                        redacted: *redacted,
                    },
                );
            }
        }
    }

    let mut paired_results: BTreeSet<ToolCallId> = BTreeSet::new();
    let mut has_live_indicator = false;

    for (item_ix, item) in turn.items.iter().enumerate() {
        let is_steer = item.kind == ItemKind::UserMessage && item_ix > 0;
        let streaming = item.status == ItemStatus::InProgress;
        for (block_ix, block) in item.blocks.iter().enumerate() {
            let row_id = format!("{}:{}:{block_ix}", turn.id, item.id);
            match block {
                Block::Text { text } => match item.kind {
                    ItemKind::UserMessage => {
                        out.push(TranscriptRow {
                            id: row_id,
                            turn_id: turn.id.clone(),
                            item_id: Some(item.id.clone()),
                            kind: TranscriptRowKind::UserMessage {
                                text: text.clone(),
                                is_steer,
                            },
                        });
                    }
                    _ => {
                        if streaming {
                            has_live_indicator = true;
                        }
                        out.push(TranscriptRow {
                            id: row_id,
                            turn_id: turn.id.clone(),
                            item_id: Some(item.id.clone()),
                            kind: TranscriptRowKind::AssistantMessage {
                                text: text.clone(),
                                streaming,
                            },
                        });
                    }
                },
                Block::Thinking { text, redacted } => {
                    if streaming {
                        has_live_indicator = true;
                    }
                    out.push(TranscriptRow {
                        id: row_id,
                        turn_id: turn.id.clone(),
                        item_id: Some(item.id.clone()),
                        kind: TranscriptRowKind::Thinking {
                            text: text.clone(),
                            redacted: *redacted,
                            streaming,
                        },
                    });
                }
                Block::ToolUse {
                    tool_call_id,
                    name,
                    arguments_json,
                    arguments_complete,
                    sandbox_owner,
                } => {
                    let result = results_by_call.get(tool_call_id).cloned();
                    if result.is_some() {
                        paired_results.insert(tool_call_id.clone());
                    }
                    out.push(TranscriptRow {
                        id: row_id,
                        turn_id: turn.id.clone(),
                        item_id: Some(item.id.clone()),
                        kind: TranscriptRowKind::ToolCall {
                            tool_call_id: tool_call_id.clone(),
                            name: name.clone(),
                            target_summary: extract_target_summary(name, arguments_json),
                            arguments_json: pretty_json_or_raw(arguments_json),
                            arguments_complete: *arguments_complete,
                            status: item.status,
                            sandbox_owner: *sandbox_owner,
                            result,
                        },
                    });
                }
                Block::ToolResult {
                    tool_call_id,
                    output,
                    is_error,
                    redacted,
                    sandbox_owner,
                } => {
                    if !paired_results.contains(tool_call_id) {
                        out.push(TranscriptRow {
                            id: row_id,
                            turn_id: turn.id.clone(),
                            item_id: Some(item.id.clone()),
                            kind: TranscriptRowKind::StandaloneToolResult {
                                tool_call_id: tool_call_id.clone(),
                                result: ToolCallResultView {
                                    output: output.clone(),
                                    is_error: *is_error,
                                    redacted: *redacted,
                                },
                                sandbox_owner: *sandbox_owner,
                            },
                        });
                    }
                }
                Block::ApprovalPrompt {
                    tool_call_id,
                    tool_name,
                    arguments_json,
                    sandbox_owner,
                    state,
                } => {
                    let allow_file_scope = is_file_tool_always_allow_eligible(tool_name);
                    let file_scope_target = if allow_file_scope {
                        extract_path_arg(arguments_json)
                    } else {
                        None
                    };
                    out.push(TranscriptRow {
                        id: row_id,
                        turn_id: turn.id.clone(),
                        item_id: Some(item.id.clone()),
                        kind: TranscriptRowKind::ApprovalPrompt {
                            tool_call_id: tool_call_id.clone(),
                            tool_name: tool_name.clone(),
                            target_summary: extract_target_summary(tool_name, arguments_json),
                            title: format_approval_title(tool_name, arguments_json),
                            exact_args: format_exact_approval_args(tool_name, arguments_json),
                            sandbox_owner: *sandbox_owner,
                            state: *state,
                            allow_file_scope,
                            file_scope_target,
                        },
                    });
                }
                Block::DiffSummary {
                    path,
                    added_lines,
                    removed_lines,
                    summary,
                } => {
                    out.push(TranscriptRow {
                        id: row_id,
                        turn_id: turn.id.clone(),
                        item_id: Some(item.id.clone()),
                        kind: TranscriptRowKind::DiffSummary {
                            path: path.clone(),
                            added_lines: *added_lines,
                            removed_lines: *removed_lines,
                            summary: summary.clone(),
                        },
                    });
                }
                Block::RedactedOutput {
                    summary,
                    original_bytes,
                } => {
                    out.push(TranscriptRow {
                        id: row_id,
                        turn_id: turn.id.clone(),
                        item_id: Some(item.id.clone()),
                        kind: TranscriptRowKind::RedactedOutput {
                            summary: summary.clone(),
                            original_bytes: *original_bytes,
                        },
                    });
                }
                Block::Attachment {
                    name,
                    mime_type,
                    size_bytes,
                    ..
                } => {
                    out.push(TranscriptRow {
                        id: row_id,
                        turn_id: turn.id.clone(),
                        item_id: Some(item.id.clone()),
                        kind: TranscriptRowKind::TurnNotice {
                            label: format!("Attachment: {name} ({mime_type}, {size_bytes} bytes)"),
                            tone: NoticeTone::Neutral,
                            usage: None,
                        },
                    });
                }
                Block::QuestionPrompt {
                    title,
                    fields,
                    answer_json,
                    state,
                    ..
                } => {
                    let (label, tone) = match state {
                        QuestionPromptState::Pending => {
                            let summary = fields
                                .first()
                                .and_then(|field| {
                                    field.description.as_deref().or(field.title.as_deref())
                                })
                                .unwrap_or("awaiting response");
                            (
                                format!("Question ({title}): {summary}"),
                                NoticeTone::Warning,
                            )
                        }
                        QuestionPromptState::Answered => {
                            let detail = answer_json.as_deref().unwrap_or("answered");
                            (
                                format!("Question answered ({title}): {detail}"),
                                NoticeTone::Neutral,
                            )
                        }
                        QuestionPromptState::Cancelled => {
                            (format!("Question cancelled ({title})"), NoticeTone::Warning)
                        }
                    };
                    out.push(TranscriptRow {
                        id: row_id,
                        turn_id: turn.id.clone(),
                        item_id: Some(item.id.clone()),
                        kind: TranscriptRowKind::TurnNotice {
                            label,
                            tone,
                            usage: None,
                        },
                    });
                }
                Block::Notice { kind, message, .. } => {
                    let tone = if kind.contains("failed") || kind.contains("error") {
                        NoticeTone::Danger
                    } else if kind.contains("retry") || kind.contains("skipped") {
                        NoticeTone::Warning
                    } else {
                        NoticeTone::Neutral
                    };
                    out.push(TranscriptRow {
                        id: row_id,
                        turn_id: turn.id.clone(),
                        item_id: Some(item.id.clone()),
                        kind: TranscriptRowKind::TurnNotice {
                            label: message.clone(),
                            tone,
                            usage: None,
                        },
                    });
                }
                Block::Error {
                    code,
                    message,
                    recoverable,
                } => {
                    out.push(TranscriptRow {
                        id: row_id,
                        turn_id: turn.id.clone(),
                        item_id: Some(item.id.clone()),
                        kind: TranscriptRowKind::Error {
                            code: code.clone(),
                            message: message.clone(),
                            recoverable: *recoverable,
                        },
                    });
                }
            }
        }
    }

    match turn.status {
        TurnStatus::Running if !has_live_indicator => {
            out.push(TranscriptRow {
                id: format!("{}:streaming", turn.id),
                turn_id: turn.id.clone(),
                item_id: None,
                kind: TranscriptRowKind::TurnNotice {
                    label: "Thinking…".to_owned(),
                    tone: NoticeTone::Streaming,
                    usage: None,
                },
            });
        }
        TurnStatus::Interrupted => {
            out.push(TranscriptRow {
                id: format!("{}:status", turn.id),
                turn_id: turn.id.clone(),
                item_id: None,
                kind: TranscriptRowKind::TurnNotice {
                    label: "Stopped by you".to_owned(),
                    tone: NoticeTone::Warning,
                    usage: non_empty_usage(turn.usage),
                },
            });
        }
        TurnStatus::Failed => {
            out.push(TranscriptRow {
                id: format!("{}:status", turn.id),
                turn_id: turn.id.clone(),
                item_id: None,
                kind: TranscriptRowKind::TurnNotice {
                    label: "Turn failed".to_owned(),
                    tone: NoticeTone::Danger,
                    usage: non_empty_usage(turn.usage),
                },
            });
        }
        TurnStatus::Completed => {
            if let Some(usage) = non_empty_usage(turn.usage) {
                out.push(TranscriptRow {
                    id: format!("{}:status", turn.id),
                    turn_id: turn.id.clone(),
                    item_id: None,
                    kind: TranscriptRowKind::TurnNotice {
                        label: format_usage_summary(usage),
                        tone: NoticeTone::Neutral,
                        usage: Some(usage),
                    },
                });
            }
        }
        TurnStatus::Running | TurnStatus::AwaitingApproval | TurnStatus::AwaitingQuestion => {}
    }
}

fn compute_patch(
    previous: &[TranscriptRow],
    current: &[TranscriptRow],
    previous_len: usize,
) -> TranscriptPatch {
    let new_len = current.len();
    if new_len < previous_len {
        return TranscriptPatch {
            previous_len,
            new_len,
            remeasure_range: None,
            requires_reset: true,
        };
    }

    let mut first_changed: Option<usize> = None;
    let mut last_changed: Option<usize> = None;
    for (ix, (old, new)) in previous.iter().zip(current.iter()).enumerate() {
        if old.id != new.id {
            return TranscriptPatch {
                previous_len,
                new_len,
                remeasure_range: None,
                requires_reset: true,
            };
        }
        if old.kind != new.kind {
            if first_changed.is_none() {
                first_changed = Some(ix);
            }
            last_changed = Some(ix);
        }
    }

    let remeasure_range = match (first_changed, last_changed) {
        (Some(start), Some(end)) => Some(start..end + 1),
        _ => None,
    };
    TranscriptPatch {
        previous_len,
        new_len,
        remeasure_range,
        requires_reset: false,
    }
}

/// Returns whether a tool name is eligible for narrow file-scope `AlwaysAllow`
/// grants under ADR-04 (`read`, `write`, `edit` only; never `exec`).
#[must_use]
pub fn is_file_tool_always_allow_eligible(tool_name: &str) -> bool {
    FILE_TOOL_ALWAYS_ALLOW.contains(&tool_name)
}

/// Extracts a concise single-line target summary from tool arguments JSON.
#[must_use]
pub fn extract_target_summary(tool_name: &str, arguments_json: &str) -> String {
    if let Ok(value) = serde_json::from_str::<Value>(arguments_json) {
        if let Some(command) = extract_argv_command(&value) {
            return command;
        }
        if let Some(path) = value.get("path").and_then(Value::as_str) {
            return path.to_owned();
        }
        if let Some(cmd) = value.get("command").and_then(Value::as_str) {
            return cmd.to_owned();
        }
    }
    let trimmed = arguments_json.trim();
    if trimmed.is_empty() || trimmed == "{}" {
        tool_name.to_owned()
    } else {
        trimmed.chars().take(72).collect()
    }
}

/// Formats a plain-language Atelier-inspired approval heading naming verb and
/// exact object.
#[must_use]
pub fn format_approval_title(tool_name: &str, arguments_json: &str) -> String {
    let target = extract_target_summary(tool_name, arguments_json);
    match tool_name {
        "exec" => format!("Run \"{target}\"?"),
        "read" => format!("Read \"{target}\"?"),
        "write" => format!("Write \"{target}\"?"),
        "edit" => format!("Edit \"{target}\"?"),
        other => format!("Run {other} on \"{target}\"?"),
    }
}

/// Formats exact approval arguments without truncation so the user always
/// reviews the full command or JSON payload before approving.
#[must_use]
pub fn format_exact_approval_args(tool_name: &str, arguments_json: &str) -> String {
    if tool_name == "exec"
        && let Ok(value) = serde_json::from_str::<Value>(arguments_json)
        && let Some(command) = extract_argv_command(&value)
    {
        return format!("$ {command}");
    }
    pretty_json_or_raw(arguments_json)
}

fn extract_argv_command(value: &Value) -> Option<String> {
    if let Some(program) = value.get("program").and_then(Value::as_str) {
        let mut parts = vec![program.to_owned()];
        if let Some(args) = value.get("argv").and_then(Value::as_array) {
            for arg in args {
                if let Some(text) = arg.as_str() {
                    parts.push(text.to_owned());
                }
            }
        }
        return Some(parts.join(" "));
    }
    if let Some(args) = value.get("argv").and_then(Value::as_array) {
        let parts: Vec<&str> = args.iter().filter_map(Value::as_str).collect();
        if !parts.is_empty() {
            return Some(parts.join(" "));
        }
    }
    None
}

fn extract_path_arg(arguments_json: &str) -> Option<String> {
    let value = serde_json::from_str::<Value>(arguments_json).ok()?;
    let path = value.get("path")?.as_str()?.trim();
    if path.is_empty() {
        None
    } else {
        Some(path.to_owned())
    }
}

fn pretty_json_or_raw(raw: &str) -> String {
    match serde_json::from_str::<Value>(raw) {
        Ok(value) => serde_json::to_string_pretty(&value).unwrap_or_else(|_| raw.to_owned()),
        Err(_) => raw.to_owned(),
    }
}

fn non_empty_usage(usage: Usage) -> Option<Usage> {
    if usage.input_tokens > 0 || usage.output_tokens > 0 || usage.total_tokens > 0 {
        Some(usage)
    } else {
        None
    }
}

/// Formats a compact token usage summary using tabular-friendly counters.
#[must_use]
pub fn format_usage_summary(usage: Usage) -> String {
    format!(
        "Completed · {} in · {} out tokens",
        usage.input_tokens, usage.output_tokens
    )
}

fn item_status_label(status: ItemStatus) -> &'static str {
    match status {
        ItemStatus::InProgress => "Running",
        ItemStatus::Completed => "Completed",
        ItemStatus::Interrupted => "Interrupted",
        ItemStatus::Failed => "Failed",
    }
}

/// Human-readable status label for an [`ApprovalPromptState`].
#[must_use]
pub const fn approval_state_label(state: ApprovalPromptState) -> &'static str {
    match state {
        ApprovalPromptState::Pending => "Pending",
        ApprovalPromptState::AcceptedOnce => "Approved once",
        ApprovalPromptState::AcceptedAlwaysFileScope => "Always allowed (file scope)",
        ApprovalPromptState::Declined => "Denied",
        ApprovalPromptState::Cancelled => "Cancelled",
    }
}

fn stop_reason_label(kind: StopReasonKind) -> &'static str {
    match kind {
        StopReasonKind::EndTurn => "Completed",
        StopReasonKind::ToolUse => "Tool use",
        StopReasonKind::MaxTokens => "Max tokens",
        StopReasonKind::ContentFilter => "Content filter",
        StopReasonKind::Refusal => "Refusal",
        StopReasonKind::Interrupted => "Interrupted",
        StopReasonKind::Cancelled => "Cancelled",
        StopReasonKind::Error => "Error",
        StopReasonKind::Unknown => "Unknown",
    }
}
