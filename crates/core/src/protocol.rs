//! Pure canonical protocol types and deterministic session/turn/item state
//! transitions shared across `core`, `app`, and `ui`.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;

pub use crate::seq::{AppendOutcome, Cursor, Seq, SeqEntry, SeqError, SeqLog};

macro_rules! define_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(
            Debug,
            Clone,
            PartialEq,
            Eq,
            PartialOrd,
            Ord,
            Hash,
            Serialize,
            Deserialize
        )]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            /// Creates a new identifier from any string-like value.
            #[must_use]
            pub fn new(value: impl Into<String>) -> Self {
                Self(value.into())
            }

            /// Returns the identifier as a string slice.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }

            /// Returns `true` if the identifier is empty.
            #[must_use]
            pub fn is_empty(&self) -> bool {
                self.0.is_empty()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self(value)
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self(value.to_owned())
            }
        }
    };
}

define_id!(
    /// Stable identifier for a local agent profile.
    AgentId
);
define_id!(
    /// Stable identifier for a persistent conversation thread.
    ThreadId
);
define_id!(
    /// Stable identifier for a single turn within a thread.
    TurnId
);
define_id!(
    /// Stable internal identifier for an item within a turn, independent of provider IDs.
    ItemId
);
define_id!(
    /// Stable idempotency key for deduplicating events.
    EventId
);
define_id!(
    /// Stable identifier for a configured provider instance.
    ProviderInstanceId
);
define_id!(
    /// Stable identifier linking a tool call, approval prompt, and tool result.
    ToolCallId
);
define_id!(
    /// Stable identifier linking an interactive question request and its resolution.
    QuestionId
);

/// Deterministic SHA-256 digest of canonical tool arguments or content.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ArgsDigest([u8; 32]);

impl ArgsDigest {
    /// Computes a SHA-256 digest over raw bytes.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Self {
        let digest: [u8; 32] = Sha256::digest(bytes).into();
        Self(digest)
    }

    /// Parses a JSON string strictly (rejecting duplicate object keys and preserving
    /// exact arbitrary-precision numbers), canonicalizes object key order recursively,
    /// and hashes the canonical representation with SHA-256.
    pub fn from_canonical_json_str(raw_json: &str) -> Result<Self, CoreError> {
        let value = parse_strict_canonical_json(raw_json)?;
        let mut canonical = Vec::with_capacity(raw_json.len());
        write_canonical_json(&value, &mut canonical)?;
        Ok(Self::from_bytes(&canonical))
    }

    /// Returns the raw 32-byte digest.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

/// Adapter class backing a configured provider instance in v0.1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind {
    /// Direct OpenAI-compatible HTTP/SSE API (`ChatModel`).
    OpenAiCompatible,
    /// Official OpenAI Codex `app-server` JSON-RPC harness (`AgentRuntime`).
    CodexAppServer,
    /// OpenCode 2 HTTP/SSE agent server (`AgentRuntime`).
    OpenCode,
}

/// Configured provider instance without secrets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderInstance {
    /// Unique identifier for this provider instance.
    pub id: ProviderInstanceId,
    /// Wire/runtime adapter family.
    pub kind: ProviderKind,
    /// Human-readable label displayed in the UI.
    pub display_name: String,
    /// Optional base URL for HTTP endpoints (omitted for CLI harnesses).
    pub endpoint: Option<String>,
}

/// Reference to a specific model offered by a configured provider instance.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ModelRef {
    /// Owning provider instance.
    pub provider: ProviderInstanceId,
    /// Provider-scoped model identifier.
    pub model_id: String,
}

impl ModelRef {
    /// Creates a new `ModelRef`.
    #[must_use]
    pub fn new(provider: ProviderInstanceId, model_id: impl Into<String>) -> Self {
        Self {
            provider,
            model_id: model_id.into(),
        }
    }
}

/// Honest ownership boundary for tool sandboxing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxOwner {
    /// Tool executes inside `echobot`'s fail-closed OS sandbox and policy engine.
    Echobot,
    /// Tool executes inside an external host harness (e.g. Codex native tools).
    Harness,
}

/// Explicit feature flags declared by an adapter; UI and `app` gate behavior strictly on these.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Capabilities {
    /// Adapter supports steering an in-flight turn.
    pub supports_steer: bool,
    /// Adapter supports interrupting an active turn.
    pub supports_interrupt: bool,
    /// Adapter supports resuming an existing thread/session.
    pub supports_resume: bool,
    /// Adapter emits native approval requests.
    pub supports_native_approvals: bool,
    /// Adapter supports attaching stdio MCP tools.
    pub supports_mcp_tools: bool,
    /// Security boundary owning tool execution.
    pub sandbox_owner: SandboxOwner,
}

impl Capabilities {
    /// Default capability set for direct OpenAI-compatible `ChatModel` adapters.
    #[must_use]
    pub const fn chat_model_default() -> Self {
        Self {
            supports_steer: false,
            supports_interrupt: true,
            supports_resume: true,
            supports_native_approvals: false,
            supports_mcp_tools: true,
            sandbox_owner: SandboxOwner::Echobot,
        }
    }

    /// Default capability set for external `AgentRuntime` harnesses (Honest Split).
    #[must_use]
    pub const fn harness_default() -> Self {
        Self {
            supports_steer: true,
            supports_interrupt: true,
            supports_resume: true,
            supports_native_approvals: true,
            supports_mcp_tools: true,
            sandbox_owner: SandboxOwner::Harness,
        }
    }

    /// Capability set for the OpenCode 2 harness, including per-session MCP registration.
    #[must_use]
    pub const fn opencode_default() -> Self {
        Self {
            supports_steer: true,
            supports_interrupt: true,
            supports_resume: true,
            supports_native_approvals: true,
            supports_mcp_tools: true,
            sandbox_owner: SandboxOwner::Harness,
        }
    }
}

/// Normalized terminal stop classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopReasonKind {
    /// Model completed its response normally.
    EndTurn,
    /// Model stopped to request one or more tool calls.
    ToolUse,
    /// Output or context token limit reached.
    MaxTokens,
    /// Provider safety or content filter triggered.
    ContentFilter,
    /// Model explicitly refused the request.
    Refusal,
    /// Turn was interrupted before normal completion.
    Interrupted,
    /// Turn was cancelled.
    Cancelled,
    /// Turn terminated due to an error.
    Error,
    /// Provider returned an unrecognized raw stop reason.
    Unknown,
}

/// Origin of a turn's `StopReason`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopReasonSource {
    /// Reported directly by the model or harness.
    Provider,
    /// Inferred or initiated locally by `echobot` (e.g. user interrupt or EOF).
    Local,
}

/// Canonical turn stop reason preserving both the normalized kind and raw provider value.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct StopReason {
    /// Normalized stop category.
    pub kind: StopReasonKind,
    /// Whether this reason came from the provider or local runtime.
    pub source: StopReasonSource,
    /// Exact raw provider stop string preserved verbatim when present.
    pub raw: Option<String>,
}

impl StopReason {
    /// Constructs a `StopReason` with explicit kind, source, and optional raw value.
    #[must_use]
    pub fn new(kind: StopReasonKind, source: StopReasonSource, raw: Option<String>) -> Self {
        Self { kind, source, raw }
    }

    /// Normalizes a raw provider stop reason while preserving the exact raw string.
    #[must_use]
    pub fn from_raw(raw: impl Into<String>) -> Self {
        let raw_string = raw.into();
        let normalized = raw_string.trim().to_ascii_lowercase();
        let kind = match normalized.as_str() {
            "stop" | "end_turn" | "completed" | "stop_sequence" => StopReasonKind::EndTurn,
            "tool_calls" | "tool_use" | "function_call" => StopReasonKind::ToolUse,
            "length" | "max_tokens" | "max_output_tokens" | "max_turn_requests" => {
                StopReasonKind::MaxTokens
            }
            "content_filter" => StopReasonKind::ContentFilter,
            "refusal" => StopReasonKind::Refusal,
            "interrupted" => StopReasonKind::Interrupted,
            "cancelled" | "canceled" => StopReasonKind::Cancelled,
            "error" | "failed" => StopReasonKind::Error,
            _ => StopReasonKind::Unknown,
        };
        Self {
            kind,
            source: StopReasonSource::Provider,
            raw: Some(raw_string),
        }
    }

    /// Local normal end-of-turn stop reason.
    #[must_use]
    pub fn end_turn(raw: Option<String>) -> Self {
        Self {
            kind: StopReasonKind::EndTurn,
            source: StopReasonSource::Provider,
            raw,
        }
    }

    /// Local user-initiated interrupt stop reason.
    #[must_use]
    pub fn local_interrupted(raw: Option<String>) -> Self {
        Self {
            kind: StopReasonKind::Interrupted,
            source: StopReasonSource::Local,
            raw,
        }
    }

    /// Error stop reason.
    #[must_use]
    pub fn error(source: StopReasonSource, raw: Option<String>) -> Self {
        Self {
            kind: StopReasonKind::Error,
            source,
            raw,
        }
    }
}

/// How an incoming `Usage` measurement should be reconciled against accumulated usage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageUpdateMode {
    /// Incoming counts represent newly consumed tokens since the last update.
    Delta,
    /// Incoming counts represent a cumulative snapshot for the turn.
    Cumulative,
}

/// Token consumption metrics for a turn or step.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Usage {
    /// Prompt / input tokens.
    pub input_tokens: u64,
    /// Generated / output tokens.
    pub output_tokens: u64,
    /// Subset of input tokens served from prompt cache.
    pub cached_input_tokens: u64,
    /// Subset of output tokens consumed by internal reasoning.
    pub reasoning_tokens: u64,
    /// Total tokens reported or computed (`input + output` fallback).
    pub total_tokens: u64,
}

impl Usage {
    /// Reconciles an incoming usage update using either delta addition or monotonic
    /// cumulative replacement so trailing or duplicate chunks never double-count.
    pub fn reconcile(&mut self, incoming: Self, mode: UsageUpdateMode) {
        match mode {
            UsageUpdateMode::Delta => {
                self.input_tokens = self.input_tokens.saturating_add(incoming.input_tokens);
                self.output_tokens = self.output_tokens.saturating_add(incoming.output_tokens);
                self.cached_input_tokens = self
                    .cached_input_tokens
                    .saturating_add(incoming.cached_input_tokens);
                self.reasoning_tokens = self
                    .reasoning_tokens
                    .saturating_add(incoming.reasoning_tokens);
                let delta_total = if incoming.total_tokens > 0 {
                    incoming.total_tokens
                } else {
                    incoming.input_tokens.saturating_add(incoming.output_tokens)
                };
                self.total_tokens = self.total_tokens.saturating_add(delta_total);
            }
            UsageUpdateMode::Cumulative => {
                self.input_tokens = self.input_tokens.max(incoming.input_tokens);
                self.output_tokens = self.output_tokens.max(incoming.output_tokens);
                self.cached_input_tokens =
                    self.cached_input_tokens.max(incoming.cached_input_tokens);
                self.reasoning_tokens = self.reasoning_tokens.max(incoming.reasoning_tokens);
                let candidate_total = if incoming.total_tokens > 0 {
                    incoming.total_tokens
                } else {
                    self.input_tokens.saturating_add(self.output_tokens)
                };
                self.total_tokens = self.total_tokens.max(candidate_total);
            }
        }
    }
}

/// Lifecycle state of a canonical session (in-memory thread projection).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    /// No active turn; ready to start a turn or close.
    Idle,
    /// An active turn is currently streaming or executing.
    Running,
    /// An active turn is paused waiting for one or more user approvals.
    AwaitingApproval,
    /// An active turn is paused waiting for one or more user question responses.
    AwaitingQuestion,
    /// Session is permanently closed.
    Closed,
}

/// Lifecycle state of a single turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnStatus {
    /// Turn is actively running.
    Running,
    /// Turn is paused awaiting user approval.
    AwaitingApproval,
    /// Turn is paused awaiting user question response.
    AwaitingQuestion,
    /// Turn finished normally.
    Completed,
    /// Turn was interrupted before completion.
    Interrupted,
    /// Turn terminated with an error.
    Failed,
}

impl TurnStatus {
    /// Returns `true` if the turn has reached a terminal state.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Interrupted | Self::Failed)
    }
}

/// Terminal states valid for `EventPayload::TurnCompleted`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnTerminalStatus {
    /// Turn completed normally.
    Completed,
    /// Turn was interrupted.
    Interrupted,
    /// Turn failed.
    Failed,
}

impl From<TurnTerminalStatus> for TurnStatus {
    fn from(value: TurnTerminalStatus) -> Self {
        match value {
            TurnTerminalStatus::Completed => Self::Completed,
            TurnTerminalStatus::Interrupted => Self::Interrupted,
            TurnTerminalStatus::Failed => Self::Failed,
        }
    }
}

/// Logical category of an item within a turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemKind {
    /// User prompt or steer message.
    UserMessage,
    /// Assistant response message.
    AssistantMessage,
    /// Assistant reasoning / thinking trace.
    Thinking,
    /// Model-initiated tool invocation.
    ToolCall,
    /// Tool execution output.
    ToolResult,
    /// Interactive approval checkpoint.
    ApprovalPrompt,
    /// Interactive question/form prompt.
    QuestionPrompt,
    /// Structured status or lifecycle notice (retry, compaction, progress, revert).
    Notice,
    /// Error record attached to the turn.
    Error,
}

/// Lifecycle state of an item within a turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemStatus {
    /// Item is still receiving streaming deltas.
    InProgress,
    /// Item finished normally.
    Completed,
    /// Item was interrupted before finishing.
    Interrupted,
    /// Item failed.
    Failed,
}

impl ItemStatus {
    /// Returns `true` if the item is in a terminal state.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Interrupted | Self::Failed)
    }
}

/// Terminal states valid for `EventPayload::ItemCompleted`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemTerminalStatus {
    /// Item completed normally.
    Completed,
    /// Item was interrupted.
    Interrupted,
    /// Item failed.
    Failed,
}

impl From<ItemTerminalStatus> for ItemStatus {
    fn from(value: ItemTerminalStatus) -> Self {
        match value {
            ItemTerminalStatus::Completed => Self::Completed,
            ItemTerminalStatus::Interrupted => Self::Interrupted,
            ItemTerminalStatus::Failed => Self::Failed,
        }
    }
}

/// User decision on an approval prompt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalDecisionKind {
    /// Approve this single tool call once.
    AcceptOnce,
    /// Approve and persist a narrow workspace file-tool grant (`read`/`write`/`edit` only).
    AcceptAlwaysFileScope,
    /// Decline this tool call.
    Decline,
    /// Cancel the approval prompt.
    Cancel,
}

/// Resolution state displayed on an approval prompt block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalPromptState {
    /// Waiting for user input.
    Pending,
    /// Approved once.
    AcceptedOnce,
    /// Approved with a narrow file-scope grant.
    AcceptedAlwaysFileScope,
    /// Declined by user or policy.
    Declined,
    /// Cancelled.
    Cancelled,
}

impl From<ApprovalDecisionKind> for ApprovalPromptState {
    fn from(value: ApprovalDecisionKind) -> Self {
        match value {
            ApprovalDecisionKind::AcceptOnce => Self::AcceptedOnce,
            ApprovalDecisionKind::AcceptAlwaysFileScope => Self::AcceptedAlwaysFileScope,
            ApprovalDecisionKind::Decline => Self::Declined,
            ApprovalDecisionKind::Cancel => Self::Cancelled,
        }
    }
}

/// Supported input types for an interactive question field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuestionFieldKind {
    /// Free-form string input (optionally paired with `options`).
    Text,
    /// Single-choice selection from `options`.
    Select,
    /// Multi-choice selection from `options`.
    MultiSelect,
    /// Yes/no boolean input.
    Boolean,
    /// Floating-point numeric input.
    Number,
    /// Integer numeric input.
    Integer,
}

/// One selectable option inside a [`QuestionField`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuestionOption {
    /// Value submitted in the answer map when selected.
    pub value: String,
    /// Human-readable option label.
    pub label: String,
    /// Optional clarifying description.
    pub description: Option<String>,
}

/// Structured prompt field presented in an interactive question card.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuestionField {
    /// Answer map key submitted when replying.
    pub key: String,
    /// Short field title.
    pub title: Option<String>,
    /// Detailed prompt or question text.
    pub description: Option<String>,
    /// Field input kind.
    pub kind: QuestionFieldKind,
    /// Whether an answer is required for this field.
    pub required: bool,
    /// Predefined options when applicable.
    pub options: Vec<QuestionOption>,
    /// Whether custom free-form input is permitted alongside `options`.
    pub allow_custom: bool,
    /// Optional placeholder hint.
    pub placeholder: Option<String>,
    /// Optional default value.
    pub default_value: Option<serde_json::Value>,
}

/// Resolution state displayed on a question prompt block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuestionPromptState {
    /// Waiting for user response.
    Pending,
    /// Answered by the user or provider confirmation.
    Answered,
    /// Cancelled before being answered.
    Cancelled,
}

/// Typed content segment inside an `Item`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "type")]
pub enum Block {
    /// Plain or markdown text content.
    Text {
        /// Text payload.
        text: String,
    },
    /// Prompt attachment (image or file URI with bounded size metadata).
    Attachment {
        /// Display filename.
        name: String,
        /// Media MIME type (for example `image/png`).
        mime_type: String,
        /// Bounded `data:` or validated `file://` URI.
        uri: String,
        /// Decoded or declared payload size in bytes.
        size_bytes: u64,
    },
    /// Model reasoning / thinking content.
    Thinking {
        /// Reasoning text (empty if redacted).
        text: String,
        /// Whether the provider redacted this reasoning block.
        redacted: bool,
    },
    /// Structured tool invocation arguments.
    ToolUse {
        /// Stable link to approval and tool result.
        tool_call_id: ToolCallId,
        /// Canonical tool name.
        name: String,
        /// Raw or canonical JSON arguments string.
        arguments_json: String,
        /// Whether streaming arguments JSON has closed cleanly.
        arguments_complete: bool,
        /// Sandbox boundary owning this tool call.
        sandbox_owner: SandboxOwner,
    },
    /// Structured tool execution output.
    ToolResult {
        /// Matching `ToolCallId`.
        tool_call_id: ToolCallId,
        /// Tool output text (already redacted if `redacted == true`).
        output: String,
        /// Whether execution returned an error.
        is_error: bool,
        /// Whether secret redaction modified the output.
        redacted: bool,
        /// Sandbox boundary that executed the tool.
        sandbox_owner: SandboxOwner,
    },
    /// Interactive approval checkpoint card.
    ApprovalPrompt {
        /// Matching `ToolCallId`.
        tool_call_id: ToolCallId,
        /// Tool name requesting approval.
        tool_name: String,
        /// Exact arguments JSON shown to the user.
        arguments_json: String,
        /// Sandbox boundary owning execution.
        sandbox_owner: SandboxOwner,
        /// Current resolution state.
        state: ApprovalPromptState,
    },
    /// Interactive question/form prompt card.
    QuestionPrompt {
        /// Matching `QuestionId`.
        question_id: QuestionId,
        /// Form or question title.
        title: String,
        /// Fields requested from the user.
        fields: Vec<QuestionField>,
        /// Serialized answer JSON once answered.
        answer_json: Option<String>,
        /// Current resolution state.
        state: QuestionPromptState,
    },
    /// Structured runtime notice (retry, compaction, tool progress, revert).
    Notice {
        /// Stable machine-readable notice category.
        kind: String,
        /// Human-readable summary.
        message: String,
        /// Optional bounded JSON metadata.
        metadata_json: Option<String>,
    },
    /// Placeholder replacing redacted or truncated output.
    RedactedOutput {
        /// Human-readable summary of what was redacted.
        summary: String,
        /// Original byte length before redaction.
        original_bytes: u64,
    },
    /// Compact summary of a file diff.
    DiffSummary {
        /// Workspace-relative path.
        path: String,
        /// Number of added lines.
        added_lines: u32,
        /// Number of removed lines.
        removed_lines: u32,
        /// Short human-readable diff description.
        summary: String,
    },
    /// Structured error block.
    Error {
        /// Stable machine-readable error code.
        code: String,
        /// Human-readable error message.
        message: String,
        /// Whether the session can continue with a new turn.
        recoverable: bool,
    },
}

/// Streaming delta applied to a block at `block_index` inside an in-progress `Item`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "type")]
pub enum BlockDelta {
    /// Appends text to a `Block::Text` (creating one if absent).
    TextDelta {
        /// Incremental text chunk.
        text: String,
    },
    /// Appends text to a `Block::Thinking` (creating one if absent).
    ThinkingDelta {
        /// Incremental reasoning chunk.
        text: String,
    },
    /// Appends a raw JSON fragment to a `Block::ToolUse` arguments buffer.
    ToolArgumentsDelta {
        /// Matching `ToolCallId`.
        tool_call_id: ToolCallId,
        /// Tool name if needed to initialize the block.
        name: Option<String>,
        /// Sandbox owner if needed to initialize the block.
        sandbox_owner: SandboxOwner,
        /// Incremental JSON argument fragment.
        json_fragment: String,
    },
    /// Replaces (or inserts) the full block at `block_index`.
    ReplaceBlock {
        /// Replacement block value.
        block: Block,
    },
}

/// A logical unit within a `Turn`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Item {
    /// Stable internal item identifier.
    pub id: ItemId,
    /// Optional provider-native item identifier kept strictly separate from `id`.
    pub provider_item_id: Option<String>,
    /// Logical kind of item.
    pub kind: ItemKind,
    /// Current item lifecycle status.
    pub status: ItemStatus,
    /// Ordered typed content blocks.
    pub blocks: Vec<Block>,
}

/// One user prompt plus the resulting assistant/tool lifecycle until a terminal `StopReason`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Turn {
    /// Unique turn identifier.
    pub id: TurnId,
    /// Owning thread identifier.
    pub thread_id: ThreadId,
    /// Model used for this turn.
    pub model: ModelRef,
    /// Current lifecycle state of this turn.
    pub status: TurnStatus,
    /// Ordered items produced during this turn.
    pub items: Vec<Item>,
    /// Reconciled token usage for this turn.
    pub usage: Usage,
    /// Terminal stop reason (always `Some` once terminal, `None` while active).
    pub stop_reason: Option<StopReason>,
    /// Sequence number at which the turn started.
    pub started_seq: Seq,
    /// Sequence number at which the turn reached a terminal state.
    pub completed_seq: Option<Seq>,
}

/// Canonical point-in-time session state for one thread.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Session {
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Owning agent identifier.
    pub agent_id: AgentId,
    /// Currently selected model.
    pub model: ModelRef,
    /// Adapter capabilities active for this session.
    pub capabilities: Capabilities,
    /// Current session lifecycle status.
    pub status: SessionStatus,
    /// Ordered turns in this thread.
    pub turns: Vec<Turn>,
    /// Identifier of the currently active turn (`Some` iff `Running` or `AwaitingApproval`).
    pub active_turn: Option<TurnId>,
    /// Highest `Seq` applied to this session projection.
    pub updated_seq: Seq,
}

impl Session {
    /// Creates a new idle session at `Seq::ZERO`.
    #[must_use]
    pub fn new(
        thread_id: ThreadId,
        agent_id: AgentId,
        model: ModelRef,
        capabilities: Capabilities,
    ) -> Self {
        Self {
            thread_id,
            agent_id,
            model,
            capabilities,
            status: SessionStatus::Idle,
            turns: Vec::new(),
            active_turn: None,
            updated_seq: Seq::ZERO,
        }
    }

    /// Creates a point-in-time `Snapshot` anchored at `self.updated_seq`.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            snapshot_seq: self.updated_seq,
            session: self.clone(),
        }
    }

    /// Validates whether a `Command` is legal in the current session state and capabilities.
    pub fn validate_command(&self, command: &Command) -> Result<(), CoreError> {
        let target_thread = command.thread_id();
        if target_thread != &self.thread_id {
            return Err(CoreError::ThreadMismatch {
                expected: self.thread_id.clone(),
                actual: target_thread.clone(),
            });
        }

        match command {
            Command::StartSession { .. } => {
                if self.status == SessionStatus::Closed {
                    return Err(invalid_session_transition(self.status, "start_session"));
                }
                Ok(())
            }
            Command::ResumeSession { .. } => {
                if !self.capabilities.supports_resume {
                    return Err(CoreError::CapabilityUnsupported {
                        capability: "resume".to_owned(),
                    });
                }
                if self.status == SessionStatus::Closed {
                    return Err(invalid_session_transition(self.status, "resume_session"));
                }
                Ok(())
            }
            Command::CloseSession { .. } => {
                if self.status != SessionStatus::Idle {
                    return Err(invalid_session_transition(self.status, "close_session"));
                }
                Ok(())
            }
            Command::SwitchModel { .. } => {
                if self.status == SessionStatus::Closed {
                    return Err(invalid_session_transition(self.status, "switch_model"));
                }
                Ok(())
            }
            Command::StartTurn { .. } => {
                if let Some(active_turn_id) = &self.active_turn {
                    return Err(CoreError::TurnAlreadyActive {
                        active_turn_id: active_turn_id.clone(),
                    });
                }
                if self.status != SessionStatus::Idle {
                    return Err(invalid_session_transition(self.status, "start_turn"));
                }
                Ok(())
            }
            Command::SteerTurn { turn_id, .. } => {
                if !self.capabilities.supports_steer {
                    return Err(CoreError::CapabilityUnsupported {
                        capability: "steer".to_owned(),
                    });
                }
                if self.status != SessionStatus::Running {
                    return Err(invalid_session_transition(self.status, "steer_turn"));
                }
                self.require_active_turn_id(turn_id)
            }
            Command::InterruptTurn { turn_id, .. } => {
                if !self.capabilities.supports_interrupt {
                    return Err(CoreError::CapabilityUnsupported {
                        capability: "interrupt".to_owned(),
                    });
                }
                if !matches!(
                    self.status,
                    SessionStatus::Running
                        | SessionStatus::AwaitingApproval
                        | SessionStatus::AwaitingQuestion
                ) {
                    return Err(invalid_session_transition(self.status, "interrupt_turn"));
                }
                self.require_active_turn_id(turn_id)
            }
            Command::RespondApproval {
                turn_id,
                tool_call_id,
                ..
            } => {
                if !matches!(
                    self.status,
                    SessionStatus::AwaitingApproval | SessionStatus::AwaitingQuestion
                ) {
                    return Err(invalid_session_transition(self.status, "respond_approval"));
                }
                self.require_active_turn_id(turn_id)?;
                let turn = self.active_turn_ref(turn_id)?;
                let has_pending = turn.items.iter().any(|item| {
                    item.blocks.iter().any(|block| {
                        matches!(
                            block,
                            Block::ApprovalPrompt {
                                tool_call_id: id,
                                state: ApprovalPromptState::Pending,
                                ..
                            } if id == tool_call_id
                        )
                    })
                });
                if !has_pending {
                    return Err(CoreError::ApprovalNotFound {
                        tool_call_id: tool_call_id.clone(),
                    });
                }
                Ok(())
            }
            Command::RespondQuestion {
                turn_id,
                question_id,
                ..
            } => {
                if !matches!(
                    self.status,
                    SessionStatus::AwaitingApproval | SessionStatus::AwaitingQuestion
                ) {
                    return Err(invalid_session_transition(self.status, "respond_question"));
                }
                self.require_active_turn_id(turn_id)?;
                let turn = self.active_turn_ref(turn_id)?;
                let has_pending = turn.items.iter().any(|item| {
                    item.blocks.iter().any(|block| {
                        matches!(
                            block,
                            Block::QuestionPrompt {
                                question_id: id,
                                state: QuestionPromptState::Pending,
                                ..
                            } if id == question_id
                        )
                    })
                });
                if !has_pending {
                    return Err(CoreError::QuestionNotFound {
                        question_id: question_id.clone(),
                    });
                }
                Ok(())
            }
        }
    }

    /// Applies one canonical `Event` deterministically, enforcing strict sequence
    /// progression and all session/turn/item lifecycle invariants.
    pub fn apply_event(&mut self, event: &Event) -> Result<(), CoreError> {
        if event.thread_id != self.thread_id {
            return Err(CoreError::ThreadMismatch {
                expected: self.thread_id.clone(),
                actual: event.thread_id.clone(),
            });
        }
        let expected_seq = self.updated_seq.next()?;
        if event.seq <= self.updated_seq {
            return Err(CoreError::Seq(SeqError::NonMonotonicSeq {
                expected_after: self.updated_seq,
                actual: event.seq,
            }));
        }
        if event.seq != expected_seq {
            return Err(CoreError::Seq(SeqError::SeqGap {
                expected: expected_seq,
                actual: event.seq,
            }));
        }

        match &event.payload {
            EventPayload::SessionOpened {
                agent_id,
                model,
                capabilities,
            } => {
                if !self.updated_seq.is_zero() || self.status != SessionStatus::Idle {
                    return Err(invalid_session_transition(self.status, "session_opened"));
                }
                self.agent_id = agent_id.clone();
                self.model = model.clone();
                self.capabilities = *capabilities;
            }
            EventPayload::SessionModelChanged {
                model,
                capabilities,
            } => {
                if self.status == SessionStatus::Closed {
                    return Err(invalid_session_transition(
                        self.status,
                        "session_model_changed",
                    ));
                }
                self.model = model.clone();
                self.capabilities = *capabilities;
            }
            EventPayload::SessionClosed => {
                if self.status != SessionStatus::Idle || self.active_turn.is_some() {
                    return Err(invalid_session_transition(self.status, "session_closed"));
                }
                self.status = SessionStatus::Closed;
            }
            EventPayload::TurnStarted { turn_id, model } => {
                if let Some(active_turn_id) = &self.active_turn {
                    return Err(CoreError::TurnAlreadyActive {
                        active_turn_id: active_turn_id.clone(),
                    });
                }
                if self.status != SessionStatus::Idle {
                    return Err(invalid_session_transition(self.status, "turn_started"));
                }
                if self.turns.iter().any(|existing| &existing.id == turn_id) {
                    return Err(CoreError::InvalidTransition {
                        entity: "turn".to_owned(),
                        from: "existing".to_owned(),
                        action: "turn_started".to_owned(),
                    });
                }
                self.turns.push(Turn {
                    id: turn_id.clone(),
                    thread_id: self.thread_id.clone(),
                    model: model.clone(),
                    status: TurnStatus::Running,
                    items: Vec::new(),
                    usage: Usage::default(),
                    stop_reason: None,
                    started_seq: event.seq,
                    completed_seq: None,
                });
                self.active_turn = Some(turn_id.clone());
                self.status = SessionStatus::Running;
            }
            EventPayload::TurnSteered {
                turn_id,
                item_id,
                text,
            } => {
                if !self.capabilities.supports_steer {
                    return Err(CoreError::CapabilityUnsupported {
                        capability: "steer".to_owned(),
                    });
                }
                if self.status != SessionStatus::Running {
                    return Err(invalid_session_transition(self.status, "turn_steered"));
                }
                let turn = self.active_turn_mut(turn_id)?;
                if turn.items.iter().any(|existing| &existing.id == item_id) {
                    return Err(CoreError::InvalidTransition {
                        entity: "item".to_owned(),
                        from: "existing".to_owned(),
                        action: "turn_steered".to_owned(),
                    });
                }
                turn.items.push(Item {
                    id: item_id.clone(),
                    provider_item_id: None,
                    kind: ItemKind::UserMessage,
                    status: ItemStatus::Completed,
                    blocks: vec![Block::Text { text: text.clone() }],
                });
            }
            EventPayload::ItemStarted {
                turn_id,
                item_id,
                provider_item_id,
                kind,
            } => {
                if !matches!(
                    self.status,
                    SessionStatus::Running
                        | SessionStatus::AwaitingApproval
                        | SessionStatus::AwaitingQuestion
                ) {
                    return Err(invalid_session_transition(self.status, "item_started"));
                }
                let turn = self.active_turn_mut(turn_id)?;
                if turn.items.iter().any(|existing| &existing.id == item_id) {
                    return Err(CoreError::InvalidTransition {
                        entity: "item".to_owned(),
                        from: "existing".to_owned(),
                        action: "item_started".to_owned(),
                    });
                }
                turn.items.push(Item {
                    id: item_id.clone(),
                    provider_item_id: provider_item_id.clone(),
                    kind: *kind,
                    status: ItemStatus::InProgress,
                    blocks: Vec::new(),
                });
            }
            EventPayload::BlockDelta {
                turn_id,
                item_id,
                block_index,
                delta,
            } => {
                if !matches!(
                    self.status,
                    SessionStatus::Running
                        | SessionStatus::AwaitingApproval
                        | SessionStatus::AwaitingQuestion
                ) {
                    return Err(invalid_session_transition(self.status, "block_delta"));
                }
                let turn = self.active_turn_mut(turn_id)?;
                let Some(item) = turn.items.iter_mut().find(|item| &item.id == item_id) else {
                    return Err(CoreError::ItemNotFound {
                        item_id: item_id.clone(),
                    });
                };
                if item.status != ItemStatus::InProgress {
                    return Err(CoreError::InvalidTransition {
                        entity: "item".to_owned(),
                        from: item_status_label(item.status).to_owned(),
                        action: "block_delta".to_owned(),
                    });
                }
                apply_block_delta(&mut item.blocks, *block_index, delta)?;
            }
            EventPayload::ItemCompleted {
                turn_id,
                item_id,
                provider_item_id,
                kind,
                status,
                blocks,
            } => {
                if !matches!(
                    self.status,
                    SessionStatus::Running
                        | SessionStatus::AwaitingApproval
                        | SessionStatus::AwaitingQuestion
                ) {
                    return Err(invalid_session_transition(self.status, "item_completed"));
                }
                let turn = self.active_turn_mut(turn_id)?;
                let terminal_status = ItemStatus::from(*status);
                if let Some(existing) = turn.items.iter_mut().find(|item| &item.id == item_id) {
                    if existing.status.is_terminal() {
                        return Err(CoreError::InvalidTransition {
                            entity: "item".to_owned(),
                            from: item_status_label(existing.status).to_owned(),
                            action: "item_completed".to_owned(),
                        });
                    }
                    if existing.provider_item_id.is_none() {
                        existing.provider_item_id = provider_item_id.clone();
                    }
                    existing.status = terminal_status;
                    existing.blocks = blocks.clone();
                } else {
                    turn.items.push(Item {
                        id: item_id.clone(),
                        provider_item_id: provider_item_id.clone(),
                        kind: *kind,
                        status: terminal_status,
                        blocks: blocks.clone(),
                    });
                }
            }
            EventPayload::ApprovalRequested {
                turn_id,
                item_id,
                tool_call_id,
                tool_name,
                arguments_json,
                sandbox_owner,
            } => {
                if !matches!(
                    self.status,
                    SessionStatus::Running
                        | SessionStatus::AwaitingApproval
                        | SessionStatus::AwaitingQuestion
                ) {
                    return Err(invalid_session_transition(
                        self.status,
                        "approval_requested",
                    ));
                }
                let turn = self.active_turn_mut(turn_id)?;
                let duplicate_call = turn.items.iter().any(|item| {
                    item.blocks.iter().any(|block| {
                        matches!(
                            block,
                            Block::ApprovalPrompt {
                                tool_call_id: existing_id,
                                ..
                            } if existing_id == tool_call_id
                        )
                    })
                });
                if duplicate_call {
                    return Err(CoreError::InvalidTransition {
                        entity: "approval".to_owned(),
                        from: "existing".to_owned(),
                        action: "approval_requested".to_owned(),
                    });
                }
                let prompt_block = Block::ApprovalPrompt {
                    tool_call_id: tool_call_id.clone(),
                    tool_name: tool_name.clone(),
                    arguments_json: arguments_json.clone(),
                    sandbox_owner: *sandbox_owner,
                    state: ApprovalPromptState::Pending,
                };
                if let Some(existing) = turn.items.iter_mut().find(|item| &item.id == item_id) {
                    if existing.status.is_terminal() {
                        return Err(CoreError::InvalidTransition {
                            entity: "item".to_owned(),
                            from: item_status_label(existing.status).to_owned(),
                            action: "approval_requested".to_owned(),
                        });
                    }
                    existing.blocks.push(prompt_block);
                } else {
                    turn.items.push(Item {
                        id: item_id.clone(),
                        provider_item_id: None,
                        kind: ItemKind::ApprovalPrompt,
                        status: ItemStatus::InProgress,
                        blocks: vec![prompt_block],
                    });
                }
                turn.status = TurnStatus::AwaitingApproval;
                self.status = SessionStatus::AwaitingApproval;
            }
            EventPayload::ApprovalResolved {
                turn_id,
                item_id,
                tool_call_id,
                decision,
            } => {
                if !matches!(
                    self.status,
                    SessionStatus::AwaitingApproval | SessionStatus::AwaitingQuestion
                ) {
                    return Err(invalid_session_transition(self.status, "approval_resolved"));
                }
                let turn = self.active_turn_mut(turn_id)?;
                let mut resolved = false;
                for item in &mut turn.items {
                    if &item.id == item_id {
                        for block in &mut item.blocks {
                            if let Block::ApprovalPrompt {
                                tool_call_id: id,
                                state,
                                ..
                            } = block
                                && id == tool_call_id
                                && *state == ApprovalPromptState::Pending
                            {
                                *state = ApprovalPromptState::from(*decision);
                                resolved = true;
                            }
                        }
                        if resolved
                            && item.kind == ItemKind::ApprovalPrompt
                            && !item.blocks.iter().any(|block| {
                                matches!(
                                    block,
                                    Block::ApprovalPrompt {
                                        state: ApprovalPromptState::Pending,
                                        ..
                                    }
                                )
                            })
                        {
                            item.status = ItemStatus::Completed;
                        }
                    }
                }
                if !resolved {
                    return Err(CoreError::ApprovalNotFound {
                        tool_call_id: tool_call_id.clone(),
                    });
                }
                let (next_session, next_turn) = active_wait_status(turn);
                turn.status = next_turn;
                self.status = next_session;
            }
            EventPayload::QuestionRequested {
                turn_id,
                item_id,
                question_id,
                title,
                fields,
            } => {
                if !matches!(
                    self.status,
                    SessionStatus::Running
                        | SessionStatus::AwaitingApproval
                        | SessionStatus::AwaitingQuestion
                ) {
                    return Err(invalid_session_transition(
                        self.status,
                        "question_requested",
                    ));
                }
                let turn = self.active_turn_mut(turn_id)?;
                let duplicate = turn.items.iter().any(|item| {
                    item.blocks.iter().any(|block| {
                        matches!(
                            block,
                            Block::QuestionPrompt {
                                question_id: existing_id,
                                ..
                            } if existing_id == question_id
                        )
                    })
                });
                if duplicate {
                    return Err(CoreError::InvalidTransition {
                        entity: "question".to_owned(),
                        from: "existing".to_owned(),
                        action: "question_requested".to_owned(),
                    });
                }
                let prompt_block = Block::QuestionPrompt {
                    question_id: question_id.clone(),
                    title: title.clone(),
                    fields: fields.clone(),
                    answer_json: None,
                    state: QuestionPromptState::Pending,
                };
                if let Some(existing) = turn.items.iter_mut().find(|item| &item.id == item_id) {
                    if existing.status.is_terminal() {
                        return Err(CoreError::InvalidTransition {
                            entity: "item".to_owned(),
                            from: item_status_label(existing.status).to_owned(),
                            action: "question_requested".to_owned(),
                        });
                    }
                    existing.blocks.push(prompt_block);
                } else {
                    turn.items.push(Item {
                        id: item_id.clone(),
                        provider_item_id: None,
                        kind: ItemKind::QuestionPrompt,
                        status: ItemStatus::InProgress,
                        blocks: vec![prompt_block],
                    });
                }
                let (next_session, next_turn) = active_wait_status(turn);
                turn.status = next_turn;
                self.status = next_session;
            }
            EventPayload::QuestionResolved {
                turn_id,
                item_id,
                question_id,
                state,
                answer_json,
            } => {
                if !matches!(
                    self.status,
                    SessionStatus::AwaitingApproval | SessionStatus::AwaitingQuestion
                ) {
                    return Err(invalid_session_transition(self.status, "question_resolved"));
                }
                let turn = self.active_turn_mut(turn_id)?;
                let mut resolved = false;
                for item in &mut turn.items {
                    if &item.id == item_id {
                        for block in &mut item.blocks {
                            if let Block::QuestionPrompt {
                                question_id: id,
                                state: block_state,
                                answer_json: block_answer,
                                ..
                            } = block
                                && id == question_id
                                && *block_state == QuestionPromptState::Pending
                            {
                                *block_state = *state;
                                block_answer.clone_from(answer_json);
                                resolved = true;
                            }
                        }
                        if resolved
                            && item.kind == ItemKind::QuestionPrompt
                            && !item.blocks.iter().any(|block| {
                                matches!(
                                    block,
                                    Block::QuestionPrompt {
                                        state: QuestionPromptState::Pending,
                                        ..
                                    }
                                )
                            })
                        {
                            item.status = ItemStatus::Completed;
                        }
                    }
                }
                if !resolved {
                    return Err(CoreError::QuestionNotFound {
                        question_id: question_id.clone(),
                    });
                }
                let (next_session, next_turn) = active_wait_status(turn);
                turn.status = next_turn;
                self.status = next_session;
            }
            EventPayload::UsageUpdated {
                turn_id,
                usage,
                mode,
            } => {
                if !matches!(
                    self.status,
                    SessionStatus::Running
                        | SessionStatus::AwaitingApproval
                        | SessionStatus::AwaitingQuestion
                ) {
                    return Err(invalid_session_transition(self.status, "usage_updated"));
                }
                let turn = self.active_turn_mut(turn_id)?;
                turn.usage.reconcile(*usage, *mode);
            }
            EventPayload::TurnCompleted {
                turn_id,
                status,
                stop_reason,
                usage,
                usage_mode,
            } => {
                match status {
                    TurnTerminalStatus::Completed => {
                        if self.status != SessionStatus::Running {
                            return Err(invalid_session_transition(self.status, "turn_completed"));
                        }
                    }
                    TurnTerminalStatus::Interrupted | TurnTerminalStatus::Failed => {
                        if !matches!(
                            self.status,
                            SessionStatus::Running
                                | SessionStatus::AwaitingApproval
                                | SessionStatus::AwaitingQuestion
                        ) {
                            return Err(invalid_session_transition(self.status, "turn_completed"));
                        }
                    }
                }
                let turn = self.active_turn_mut(turn_id)?;
                if *status == TurnTerminalStatus::Completed
                    && (turn
                        .items
                        .iter()
                        .any(|item| item.status == ItemStatus::InProgress)
                        || has_pending_approval(turn)
                        || has_pending_question(turn))
                {
                    return Err(CoreError::InvalidTransition {
                        entity: "turn".to_owned(),
                        from: "item_in_progress".to_owned(),
                        action: "turn_completed".to_owned(),
                    });
                }
                if matches!(
                    status,
                    TurnTerminalStatus::Interrupted | TurnTerminalStatus::Failed
                ) {
                    let item_terminal = if *status == TurnTerminalStatus::Interrupted {
                        ItemStatus::Interrupted
                    } else {
                        ItemStatus::Failed
                    };
                    for item in &mut turn.items {
                        if item.status == ItemStatus::InProgress {
                            item.status = item_terminal;
                        }
                        for block in &mut item.blocks {
                            match block {
                                Block::ApprovalPrompt { state, .. }
                                    if *state == ApprovalPromptState::Pending =>
                                {
                                    *state = ApprovalPromptState::Cancelled;
                                }
                                Block::QuestionPrompt { state, .. }
                                    if *state == QuestionPromptState::Pending =>
                                {
                                    *state = QuestionPromptState::Cancelled;
                                }
                                _ => {}
                            }
                        }
                    }
                }
                turn.usage.reconcile(*usage, *usage_mode);
                turn.status = TurnStatus::from(*status);
                turn.stop_reason = Some(stop_reason.clone());
                turn.completed_seq = Some(event.seq);
                self.active_turn = None;
                self.status = SessionStatus::Idle;
            }
            EventPayload::Error { turn_id, error } => {
                if self.status == SessionStatus::Closed {
                    return Err(invalid_session_transition(self.status, "error"));
                }
                if let Some(tid) = turn_id {
                    let turn = self.active_turn_mut(tid)?;
                    turn.items.push(Item {
                        id: ItemId::new(format!("error-{}", event.seq)),
                        provider_item_id: None,
                        kind: ItemKind::Error,
                        status: ItemStatus::Failed,
                        blocks: vec![Block::Error {
                            code: "core_error".to_owned(),
                            message: error.to_string(),
                            recoverable: true,
                        }],
                    });
                }
            }
        }

        self.updated_seq = event.seq;
        Ok(())
    }

    fn require_active_turn_id(&self, turn_id: &TurnId) -> Result<(), CoreError> {
        match &self.active_turn {
            Some(active) if active == turn_id => Ok(()),
            _ => Err(CoreError::TurnNotFound {
                turn_id: turn_id.clone(),
            }),
        }
    }

    fn active_turn_ref(&self, turn_id: &TurnId) -> Result<&Turn, CoreError> {
        self.require_active_turn_id(turn_id)?;
        self.turns
            .iter()
            .rev()
            .find(|turn| &turn.id == turn_id)
            .ok_or_else(|| CoreError::TurnNotFound {
                turn_id: turn_id.clone(),
            })
    }

    fn active_turn_mut(&mut self, turn_id: &TurnId) -> Result<&mut Turn, CoreError> {
        self.require_active_turn_id(turn_id)?;
        self.turns
            .iter_mut()
            .rev()
            .find(|turn| &turn.id == turn_id)
            .ok_or_else(|| CoreError::TurnNotFound {
                turn_id: turn_id.clone(),
            })
    }
}

/// Point-in-time thread state at `snapshot_seq` used for reconnect and resume.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    /// Sequence number reflected by `session`.
    pub snapshot_seq: Seq,
    /// Full session projection at `snapshot_seq`.
    pub session: Session,
}

impl Snapshot {
    /// Constructs a `Snapshot` validating that `snapshot_seq == session.updated_seq`.
    pub fn new(session: Session) -> Self {
        let snapshot_seq = session.updated_seq;
        Self {
            snapshot_seq,
            session,
        }
    }

    /// Replays an ordered slice of events with `seq > self.snapshot_seq` into
    /// a resumed `Session`, rejecting gaps, duplicates, or out-of-order sequences.
    pub fn replay_into_session(self, events: &[Event]) -> Result<Session, CoreError> {
        if self.snapshot_seq != self.session.updated_seq {
            return Err(CoreError::Seq(SeqError::InvalidSnapshotSeq {
                current_snapshot: self.session.updated_seq,
                requested: self.snapshot_seq,
                last_seq: self.session.updated_seq,
            }));
        }
        let entries: Vec<SeqEntry<&EventId, &Event>> = events
            .iter()
            .map(|event| SeqEntry {
                seq: event.seq,
                event_id: &event.id,
                payload: event,
            })
            .collect();
        let filtered = crate::seq::filter_replay_slice(
            &entries,
            self.snapshot_seq,
            Cursor::new(self.snapshot_seq),
        )?;
        let mut session = self.session;
        for entry in filtered {
            session.apply_event(entry.payload)?;
        }
        Ok(session)
    }
}

impl Command {
    /// Returns the target `ThreadId` carried by this command.
    #[must_use]
    pub const fn thread_id(&self) -> &ThreadId {
        match self {
            Self::StartSession { thread_id, .. }
            | Self::ResumeSession { thread_id, .. }
            | Self::CloseSession { thread_id }
            | Self::SwitchModel { thread_id, .. }
            | Self::StartTurn { thread_id, .. }
            | Self::SteerTurn { thread_id, .. }
            | Self::InterruptTurn { thread_id, .. }
            | Self::RespondApproval { thread_id, .. }
            | Self::RespondQuestion { thread_id, .. } => thread_id,
        }
    }
}

const MAX_CANONICAL_JSON_DEPTH: usize = 128;

enum CanonicalJson {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Array(Vec<CanonicalJson>),
    Object(BTreeMap<String, CanonicalJson>),
}

struct StrictJsonParser<'a> {
    raw: &'a str,
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> StrictJsonParser<'a> {
    fn new(raw: &'a str) -> Self {
        Self {
            raw,
            bytes: raw.as_bytes(),
            pos: 0,
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while let Some(b' ' | b'\t' | b'\r' | b'\n') = self.peek() {
            self.pos += 1;
        }
    }

    fn consume_literal(&mut self, literal: &[u8]) -> Result<(), CoreError> {
        let end = self.pos.saturating_add(literal.len());
        match self.bytes.get(self.pos..end) {
            Some(slice) if slice == literal => {
                self.pos = end;
                Ok(())
            }
            _ => Err(CoreError::InvalidInput {
                reason: format!("invalid JSON literal at byte {}", self.pos),
            }),
        }
    }

    fn parse_value(&mut self, depth: usize) -> Result<CanonicalJson, CoreError> {
        if depth >= MAX_CANONICAL_JSON_DEPTH {
            return Err(CoreError::InvalidInput {
                reason: "JSON nesting depth exceeded".to_owned(),
            });
        }
        self.skip_ws();
        match self.peek() {
            Some(b'n') => {
                self.consume_literal(b"null")?;
                Ok(CanonicalJson::Null)
            }
            Some(b't') => {
                self.consume_literal(b"true")?;
                Ok(CanonicalJson::Bool(true))
            }
            Some(b'f') => {
                self.consume_literal(b"false")?;
                Ok(CanonicalJson::Bool(false))
            }
            Some(b'"') => self.parse_string().map(CanonicalJson::String),
            Some(b'[') => self.parse_array(depth + 1),
            Some(b'{') => self.parse_object(depth + 1),
            Some(b'-' | b'0'..=b'9') => self.parse_number().map(CanonicalJson::Number),
            _ => Err(CoreError::InvalidInput {
                reason: format!("unexpected JSON token at byte {}", self.pos),
            }),
        }
    }

    fn parse_string(&mut self) -> Result<String, CoreError> {
        let start = self.pos;
        if self.peek() != Some(b'"') {
            return Err(CoreError::InvalidInput {
                reason: format!("expected JSON string at byte {}", self.pos),
            });
        }
        self.pos += 1;
        while let Some(byte) = self.peek() {
            self.pos += 1;
            if byte == b'\\' {
                if self.peek().is_none() {
                    return Err(CoreError::InvalidInput {
                        reason: "unterminated JSON escape sequence".to_owned(),
                    });
                }
                self.pos += 1;
            } else if byte == b'"' {
                let Some(token) = self.raw.get(start..self.pos) else {
                    return Err(CoreError::InvalidInput {
                        reason: "invalid UTF-8 boundary in JSON string".to_owned(),
                    });
                };
                return serde_json::from_str::<String>(token).map_err(|err| {
                    CoreError::InvalidInput {
                        reason: err.to_string(),
                    }
                });
            }
        }
        Err(CoreError::InvalidInput {
            reason: "unterminated JSON string".to_owned(),
        })
    }

    fn parse_number(&mut self) -> Result<String, CoreError> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
            }
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => {
                return Err(CoreError::InvalidInput {
                    reason: format!("invalid JSON number at byte {start}"),
                });
            }
        }
        if self.peek() == Some(b'.') {
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(CoreError::InvalidInput {
                    reason: format!("missing fractional digits in JSON number at byte {start}"),
                });
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(CoreError::InvalidInput {
                    reason: format!("missing exponent digits in JSON number at byte {start}"),
                });
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        let Some(lexeme) = self.raw.get(start..self.pos) else {
            return Err(CoreError::InvalidInput {
                reason: "invalid JSON number slice".to_owned(),
            });
        };
        Ok(lexeme.to_owned())
    }

    fn parse_array(&mut self, depth: usize) -> Result<CanonicalJson, CoreError> {
        self.pos += 1;
        self.skip_ws();
        let mut items = Vec::new();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(CanonicalJson::Array(items));
        }
        loop {
            items.push(self.parse_value(depth)?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b']') => {
                    self.pos += 1;
                    return Ok(CanonicalJson::Array(items));
                }
                _ => {
                    return Err(CoreError::InvalidInput {
                        reason: format!("expected ',' or ']' in JSON array at byte {}", self.pos),
                    });
                }
            }
        }
    }

    fn parse_object(&mut self, depth: usize) -> Result<CanonicalJson, CoreError> {
        self.pos += 1;
        self.skip_ws();
        let mut map = BTreeMap::new();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(CanonicalJson::Object(map));
        }
        loop {
            self.skip_ws();
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(CoreError::InvalidInput {
                    reason: format!("expected ':' after object key at byte {}", self.pos),
                });
            }
            self.pos += 1;
            let value = self.parse_value(depth)?;
            if map.insert(key.clone(), value).is_some() {
                return Err(CoreError::InvalidInput {
                    reason: format!("duplicate JSON object key: {key}"),
                });
            }
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(CanonicalJson::Object(map));
                }
                _ => {
                    return Err(CoreError::InvalidInput {
                        reason: format!("expected ',' or '}}' in JSON object at byte {}", self.pos),
                    });
                }
            }
        }
    }
}

fn parse_strict_canonical_json(raw: &str) -> Result<CanonicalJson, CoreError> {
    let mut parser = StrictJsonParser::new(raw);
    let value = parser.parse_value(0)?;
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(CoreError::InvalidInput {
            reason: format!("trailing characters in JSON at byte {}", parser.pos),
        });
    }
    Ok(value)
}

fn write_canonical_json(value: &CanonicalJson, out: &mut Vec<u8>) -> Result<(), CoreError> {
    match value {
        CanonicalJson::Null => out.extend_from_slice(b"null"),
        CanonicalJson::Bool(true) => out.extend_from_slice(b"true"),
        CanonicalJson::Bool(false) => out.extend_from_slice(b"false"),
        CanonicalJson::Number(lexeme) => out.extend_from_slice(lexeme.as_bytes()),
        CanonicalJson::String(text) => {
            serde_json::to_writer(&mut *out, text).map_err(|err| CoreError::InvalidInput {
                reason: err.to_string(),
            })?;
        }
        CanonicalJson::Array(items) => {
            out.push(b'[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                write_canonical_json(item, out)?;
            }
            out.push(b']');
        }
        CanonicalJson::Object(map) => {
            out.push(b'{');
            for (idx, (key, val)) in map.iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                serde_json::to_writer(&mut *out, key).map_err(|err| CoreError::InvalidInput {
                    reason: err.to_string(),
                })?;
                out.push(b':');
                write_canonical_json(val, out)?;
            }
            out.push(b'}');
        }
    }
    Ok(())
}

fn has_pending_approval(turn: &Turn) -> bool {
    turn.items.iter().any(|item| {
        item.blocks.iter().any(|block| {
            matches!(
                block,
                Block::ApprovalPrompt {
                    state: ApprovalPromptState::Pending,
                    ..
                }
            )
        })
    })
}

fn has_pending_question(turn: &Turn) -> bool {
    turn.items.iter().any(|item| {
        item.blocks.iter().any(|block| {
            matches!(
                block,
                Block::QuestionPrompt {
                    state: QuestionPromptState::Pending,
                    ..
                }
            )
        })
    })
}

fn active_wait_status(turn: &Turn) -> (SessionStatus, TurnStatus) {
    if has_pending_approval(turn) {
        (
            SessionStatus::AwaitingApproval,
            TurnStatus::AwaitingApproval,
        )
    } else if has_pending_question(turn) {
        (
            SessionStatus::AwaitingQuestion,
            TurnStatus::AwaitingQuestion,
        )
    } else {
        (SessionStatus::Running, TurnStatus::Running)
    }
}

fn session_status_label(status: SessionStatus) -> &'static str {
    match status {
        SessionStatus::Idle => "idle",
        SessionStatus::Running => "running",
        SessionStatus::AwaitingApproval => "awaiting_approval",
        SessionStatus::AwaitingQuestion => "awaiting_question",
        SessionStatus::Closed => "closed",
    }
}

fn item_status_label(status: ItemStatus) -> &'static str {
    match status {
        ItemStatus::InProgress => "in_progress",
        ItemStatus::Completed => "completed",
        ItemStatus::Interrupted => "interrupted",
        ItemStatus::Failed => "failed",
    }
}

fn invalid_session_transition(status: SessionStatus, action: &str) -> CoreError {
    CoreError::InvalidTransition {
        entity: "session".to_owned(),
        from: session_status_label(status).to_owned(),
        action: action.to_owned(),
    }
}

fn apply_block_delta(
    blocks: &mut Vec<Block>,
    block_index: u32,
    delta: &BlockDelta,
) -> Result<(), CoreError> {
    let Ok(idx) = usize::try_from(block_index) else {
        return Err(CoreError::InvalidInput {
            reason: "block index out of bounds".to_owned(),
        });
    };
    if idx > blocks.len() {
        return Err(CoreError::InvalidInput {
            reason: format!(
                "block index {idx} skips past current block count {}",
                blocks.len()
            ),
        });
    }
    match delta {
        BlockDelta::TextDelta { text } => {
            if idx == blocks.len() {
                blocks.push(Block::Text { text: text.clone() });
                return Ok(());
            }
            if let Some(Block::Text { text: existing }) = blocks.get_mut(idx) {
                existing.push_str(text);
                Ok(())
            } else {
                Err(CoreError::InvalidTransition {
                    entity: "block".to_owned(),
                    from: "non_text".to_owned(),
                    action: "text_delta".to_owned(),
                })
            }
        }
        BlockDelta::ThinkingDelta { text } => {
            if idx == blocks.len() {
                blocks.push(Block::Thinking {
                    text: text.clone(),
                    redacted: false,
                });
                return Ok(());
            }
            if let Some(Block::Thinking { text: existing, .. }) = blocks.get_mut(idx) {
                existing.push_str(text);
                Ok(())
            } else {
                Err(CoreError::InvalidTransition {
                    entity: "block".to_owned(),
                    from: "non_thinking".to_owned(),
                    action: "thinking_delta".to_owned(),
                })
            }
        }
        BlockDelta::ToolArgumentsDelta {
            tool_call_id,
            name,
            sandbox_owner,
            json_fragment,
        } => {
            if idx == blocks.len() {
                blocks.push(Block::ToolUse {
                    tool_call_id: tool_call_id.clone(),
                    name: name.clone().unwrap_or_default(),
                    arguments_json: json_fragment.clone(),
                    arguments_complete: false,
                    sandbox_owner: *sandbox_owner,
                });
                return Ok(());
            }
            if let Some(Block::ToolUse {
                tool_call_id: existing_id,
                name: existing_name,
                arguments_json,
                ..
            }) = blocks.get_mut(idx)
            {
                if existing_id != tool_call_id {
                    return Err(CoreError::InvalidInput {
                        reason: format!(
                            "tool_call_id mismatch on block {idx}: expected {existing_id}, got {tool_call_id}"
                        ),
                    });
                }
                if existing_name.is_empty()
                    && let Some(new_name) = name
                {
                    existing_name.clone_from(new_name);
                }
                arguments_json.push_str(json_fragment);
                Ok(())
            } else {
                Err(CoreError::InvalidTransition {
                    entity: "block".to_owned(),
                    from: "non_tool_use".to_owned(),
                    action: "tool_arguments_delta".to_owned(),
                })
            }
        }
        BlockDelta::ReplaceBlock { block } => {
            if idx == blocks.len() {
                blocks.push(block.clone());
            } else if let Some(slot) = blocks.get_mut(idx) {
                *slot = block.clone();
            }
            Ok(())
        }
    }
}

/// Commands sent from `ui` or CLI into `app::RuntimeHandle`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "command")]
pub enum Command {
    /// Open or attach a session for a thread.
    StartSession {
        /// Target thread ID.
        thread_id: ThreadId,
        /// Owning agent ID.
        agent_id: AgentId,
        /// Selected model.
        model: ModelRef,
    },
    /// Resume a thread from a client acknowledgment cursor.
    ResumeSession {
        /// Target thread ID.
        thread_id: ThreadId,
        /// Last sequence number acknowledged by the client.
        cursor: Cursor,
    },
    /// Permanently close an idle session.
    CloseSession {
        /// Target thread ID.
        thread_id: ThreadId,
    },
    /// Switch the model bound to a thread.
    SwitchModel {
        /// Target thread ID.
        thread_id: ThreadId,
        /// Replacement model reference.
        model: ModelRef,
    },
    /// Begin a new turn on an idle session.
    StartTurn {
        /// Target thread ID.
        thread_id: ThreadId,
        /// Newly allocated turn ID.
        turn_id: TurnId,
        /// User input content blocks.
        input: Vec<Block>,
    },
    /// Steer an active running turn (requires `capabilities.supports_steer`).
    SteerTurn {
        /// Target thread ID.
        thread_id: ThreadId,
        /// Active turn ID.
        turn_id: TurnId,
        /// Steering text.
        prompt: String,
    },
    /// Interrupt an active turn (requires `capabilities.supports_interrupt`).
    InterruptTurn {
        /// Target thread ID.
        thread_id: ThreadId,
        /// Active turn ID.
        turn_id: TurnId,
    },
    /// Respond to a pending approval prompt.
    RespondApproval {
        /// Target thread ID.
        thread_id: ThreadId,
        /// Active turn ID.
        turn_id: TurnId,
        /// Tool call being decided.
        tool_call_id: ToolCallId,
        /// User decision.
        decision: ApprovalDecisionKind,
    },
    /// Respond to or cancel a pending interactive question prompt.
    RespondQuestion {
        /// Target thread ID.
        thread_id: ThreadId,
        /// Active turn ID.
        turn_id: TurnId,
        /// Question prompt being answered or cancelled.
        question_id: QuestionId,
        /// Field-key to answer map, or `None` to cancel the question.
        answer: Option<BTreeMap<String, serde_json::Value>>,
    },
}

/// Sequenced canonical event emitted by the runtime and persisted per thread.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    /// Strictly monotonic per-thread sequence number.
    pub seq: Seq,
    /// Stable idempotency key for deduplication.
    pub id: EventId,
    /// Owning thread identifier.
    pub thread_id: ThreadId,
    /// Typed event body.
    pub payload: EventPayload,
}

/// Typed body of a canonical `Event`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "event")]
pub enum EventPayload {
    /// Initial session metadata recorded when a thread opens.
    SessionOpened {
        /// Owning agent ID.
        agent_id: AgentId,
        /// Initial model.
        model: ModelRef,
        /// Initial adapter capabilities.
        capabilities: Capabilities,
    },
    /// Model and/or adapter capabilities changed on the session.
    SessionModelChanged {
        /// New model reference.
        model: ModelRef,
        /// Capabilities for the new adapter/model.
        capabilities: Capabilities,
    },
    /// Session transitioned to `Closed`.
    SessionClosed,
    /// A new turn started.
    TurnStarted {
        /// Turn identifier.
        turn_id: TurnId,
        /// Model executing this turn.
        model: ModelRef,
    },
    /// User steered an active turn.
    TurnSteered {
        /// Active turn identifier.
        turn_id: TurnId,
        /// Internal item identifier for the steer message.
        item_id: ItemId,
        /// Steering text.
        text: String,
    },
    /// Active turn reached a terminal state.
    TurnCompleted {
        /// Turn identifier.
        turn_id: TurnId,
        /// Terminal turn status.
        status: TurnTerminalStatus,
        /// Canonical stop reason with raw value preserved.
        stop_reason: StopReason,
        /// Final usage update reconciled with the turn.
        usage: Usage,
        /// How `usage` should be reconciled against accumulated turn usage.
        usage_mode: UsageUpdateMode,
    },
    /// An item started streaming within the active turn.
    ItemStarted {
        /// Active turn identifier.
        turn_id: TurnId,
        /// Stable internal item identifier.
        item_id: ItemId,
        /// Optional provider-native item identifier.
        provider_item_id: Option<String>,
        /// Logical item kind.
        kind: ItemKind,
    },
    /// Incremental streaming delta for an in-progress item block.
    BlockDelta {
        /// Active turn identifier.
        turn_id: TurnId,
        /// Target in-progress item identifier.
        item_id: ItemId,
        /// Target block index within `item.blocks`.
        block_index: u32,
        /// Delta operation.
        delta: BlockDelta,
    },
    /// Item reached a terminal state (supports upsert without prior `ItemStarted`).
    ItemCompleted {
        /// Active turn identifier.
        turn_id: TurnId,
        /// Stable internal item identifier.
        item_id: ItemId,
        /// Optional provider-native item identifier.
        provider_item_id: Option<String>,
        /// Logical item kind.
        kind: ItemKind,
        /// Terminal item status.
        status: ItemTerminalStatus,
        /// Final ordered blocks for the item.
        blocks: Vec<Block>,
    },
    /// Execution paused pending user approval for a tool call.
    ApprovalRequested {
        /// Active turn identifier.
        turn_id: TurnId,
        /// Internal item identifier for the approval card.
        item_id: ItemId,
        /// Tool call awaiting approval.
        tool_call_id: ToolCallId,
        /// Tool name.
        tool_name: String,
        /// Exact arguments JSON shown for approval.
        arguments_json: String,
        /// Sandbox boundary owning execution.
        sandbox_owner: SandboxOwner,
    },
    /// Pending approval prompt was resolved.
    ApprovalResolved {
        /// Active turn identifier.
        turn_id: TurnId,
        /// Internal item identifier for the approval card.
        item_id: ItemId,
        /// Resolved tool call identifier.
        tool_call_id: ToolCallId,
        /// User decision.
        decision: ApprovalDecisionKind,
    },
    /// Execution paused pending user input on an interactive question/form.
    QuestionRequested {
        /// Active turn identifier.
        turn_id: TurnId,
        /// Internal item identifier for the question card.
        item_id: ItemId,
        /// Stable question identifier.
        question_id: QuestionId,
        /// Prompt title.
        title: String,
        /// Parsed interactive fields.
        fields: Vec<QuestionField>,
    },
    /// Pending question prompt was answered or cancelled.
    QuestionResolved {
        /// Active turn identifier.
        turn_id: TurnId,
        /// Internal item identifier for the question card.
        item_id: ItemId,
        /// Resolved question identifier.
        question_id: QuestionId,
        /// Final resolution state.
        state: QuestionPromptState,
        /// Serialized answer JSON when answered.
        answer_json: Option<String>,
    },
    /// Token usage update for an active turn.
    UsageUpdated {
        /// Active turn identifier.
        turn_id: TurnId,
        /// Incoming usage counters.
        usage: Usage,
        /// Reconciliation mode (`Delta` vs `Cumulative`).
        mode: UsageUpdateMode,
    },
    /// Structured error recorded on the session or active turn.
    Error {
        /// Optional active turn identifier.
        turn_id: Option<TurnId>,
        /// Structured error detail.
        error: CoreError,
    },
}

/// Canonical pure domain error shared across `crates/core`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "code")]
pub enum CoreError {
    /// Sequence, snapshot, or replay invariant error.
    Seq(SeqError),
    /// Illegal state transition attempted on a session, turn, or item.
    InvalidTransition {
        /// Entity kind (e.g. `"session"`, `"turn"`, `"item"`).
        entity: String,
        /// Current state label.
        from: String,
        /// Attempted action label.
        action: String,
    },
    /// Command or event required an adapter capability that is unsupported.
    CapabilityUnsupported {
        /// Missing capability name.
        capability: String,
    },
    /// Event or command targeted a different thread than the session.
    ThreadMismatch {
        /// Session thread ID.
        expected: ThreadId,
        /// Incoming thread ID.
        actual: ThreadId,
    },
    /// Referenced turn was not found or is not the active turn.
    TurnNotFound {
        /// Missing or inactive turn ID.
        turn_id: TurnId,
    },
    /// Attempted to start a turn while another turn is already active.
    TurnAlreadyActive {
        /// Currently active turn ID.
        active_turn_id: TurnId,
    },
    /// Referenced item was not found in the active turn.
    ItemNotFound {
        /// Missing item ID.
        item_id: ItemId,
    },
    /// Referenced approval prompt was not found or already resolved.
    ApprovalNotFound {
        /// Missing or resolved tool call ID.
        tool_call_id: ToolCallId,
    },
    /// Referenced question prompt was not found or already resolved.
    QuestionNotFound {
        /// Missing or resolved question ID.
        question_id: QuestionId,
    },
    /// Malformed or invalid canonical input (e.g. invalid JSON for digest).
    InvalidInput {
        /// Human-readable reason.
        reason: String,
    },
}

impl From<SeqError> for CoreError {
    fn from(value: SeqError) -> Self {
        Self::Seq(value)
    }
}

impl fmt::Display for CoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Seq(err) => write!(f, "{err}"),
            Self::InvalidTransition {
                entity,
                from,
                action,
            } => write!(f, "invalid {entity} transition from {from} on {action}"),
            Self::CapabilityUnsupported { capability } => {
                write!(f, "adapter does not support capability: {capability}")
            }
            Self::ThreadMismatch { expected, actual } => {
                write!(f, "thread mismatch: expected {expected}, got {actual}")
            }
            Self::TurnNotFound { turn_id } => write!(f, "turn not found or inactive: {turn_id}"),
            Self::TurnAlreadyActive { active_turn_id } => {
                write!(f, "turn already active: {active_turn_id}")
            }
            Self::ItemNotFound { item_id } => write!(f, "item not found: {item_id}"),
            Self::ApprovalNotFound { tool_call_id } => {
                write!(
                    f,
                    "pending approval not found for tool call: {tool_call_id}"
                )
            }
            Self::QuestionNotFound { question_id } => {
                write!(f, "pending question not found: {question_id}")
            }
            Self::InvalidInput { reason } => write!(f, "invalid input: {reason}"),
        }
    }
}

impl Error for CoreError {}

#[cfg(test)]
mod tests {
    use super::{
        AgentId, ApprovalDecisionKind, ApprovalPromptState, ArgsDigest, Block, BlockDelta,
        Capabilities, Command, CoreError, Cursor, Event, EventId, EventPayload, ItemId, ItemKind,
        ItemStatus, ItemTerminalStatus, ModelRef, ProviderInstance, ProviderInstanceId,
        ProviderKind, SandboxOwner, Seq, Session, SessionStatus, Snapshot, StopReason,
        StopReasonKind, StopReasonSource, ThreadId, ToolCallId, TurnId, TurnStatus,
        TurnTerminalStatus, Usage, UsageUpdateMode,
    };

    fn sample_session(capabilities: Capabilities) -> Session {
        Session::new(
            ThreadId::new("thread-1"),
            AgentId::new("agent-1"),
            ModelRef::new(ProviderInstanceId::new("openai-main"), "gpt-5.4"),
            capabilities,
        )
    }

    fn make_event(seq: u64, id: &str, payload: EventPayload) -> Event {
        Event {
            seq: Seq::new(seq),
            id: EventId::new(id),
            thread_id: ThreadId::new("thread-1"),
            payload,
        }
    }

    #[test]
    fn stop_reason_normalizes_known_and_preserves_raw_strings() {
        let stop = StopReason::from_raw("length");
        assert_eq!(stop.kind, StopReasonKind::MaxTokens);
        assert_eq!(stop.source, StopReasonSource::Provider);
        assert_eq!(stop.raw.as_deref(), Some("length"));

        let tool = StopReason::from_raw("tool_calls");
        assert_eq!(tool.kind, StopReasonKind::ToolUse);
        assert_eq!(tool.raw.as_deref(), Some("tool_calls"));

        let unknown = StopReason::from_raw("custom_provider_pause");
        assert_eq!(unknown.kind, StopReasonKind::Unknown);
        assert_eq!(unknown.raw.as_deref(), Some("custom_provider_pause"));
    }

    #[test]
    fn usage_reconcile_handles_delta_and_monotonic_cumulative() {
        let mut usage = Usage::default();
        usage.reconcile(
            Usage {
                input_tokens: 100,
                output_tokens: 20,
                cached_input_tokens: 10,
                reasoning_tokens: 5,
                total_tokens: 0,
            },
            UsageUpdateMode::Delta,
        );
        assert_eq!(usage.input_tokens, 100);
        assert_eq!(usage.output_tokens, 20);
        assert_eq!(usage.total_tokens, 120);

        usage.reconcile(
            Usage {
                input_tokens: 100,
                output_tokens: 50,
                cached_input_tokens: 10,
                reasoning_tokens: 15,
                total_tokens: 150,
            },
            UsageUpdateMode::Cumulative,
        );
        assert_eq!(usage.output_tokens, 50);
        assert_eq!(usage.total_tokens, 150);

        usage.reconcile(
            Usage {
                input_tokens: 90,
                output_tokens: 30,
                cached_input_tokens: 5,
                reasoning_tokens: 10,
                total_tokens: 120,
            },
            UsageUpdateMode::Cumulative,
        );
        assert_eq!(usage.input_tokens, 100);
        assert_eq!(usage.output_tokens, 50);
        assert_eq!(usage.total_tokens, 150);
    }

    #[test]
    fn canonical_json_digest_is_key_order_invariant_and_rejects_invalid_json() {
        let first = ArgsDigest::from_canonical_json_str(r#"{"b":2,"a":{"y":true,"x":[1,2]}}"#);
        let second = ArgsDigest::from_canonical_json_str(r#"{"a":{"x":[1,2],"y":true},"b":2}"#);
        assert!(first.is_ok());
        assert_eq!(first, second);

        let different = ArgsDigest::from_canonical_json_str(r#"{"a":{"x":[2,1],"y":true},"b":2}"#);
        assert!(different.is_ok());
        assert_ne!(first, different);

        let invalid = ArgsDigest::from_canonical_json_str("{not json");
        assert!(matches!(invalid, Err(CoreError::InvalidInput { .. })));
    }

    #[test]
    fn session_lifecycle_enforces_transitions_approvals_capabilities_and_upsert() {
        let mut session = sample_session(Capabilities::chat_model_default());
        let turn_id = TurnId::new("turn-1");
        let item_id = ItemId::new("item-1");
        let approval_item_id = ItemId::new("item-approval");
        let tool_call_id = ToolCallId::new("call-1");

        assert!(
            session
                .validate_command(&Command::StartTurn {
                    thread_id: ThreadId::new("thread-1"),
                    turn_id: turn_id.clone(),
                    input: vec![Block::Text {
                        text: "hello".to_owned(),
                    }],
                })
                .is_ok()
        );

        let ev1 = make_event(
            1,
            "ev-1",
            EventPayload::TurnStarted {
                turn_id: turn_id.clone(),
                model: session.model.clone(),
            },
        );
        assert_eq!(session.apply_event(&ev1), Ok(()));
        assert_eq!(session.status, SessionStatus::Running);
        assert_eq!(session.active_turn, Some(turn_id.clone()));

        assert!(matches!(
            session.validate_command(&Command::SteerTurn {
                thread_id: ThreadId::new("thread-1"),
                turn_id: turn_id.clone(),
                prompt: "change course".to_owned(),
            }),
            Err(CoreError::CapabilityUnsupported { .. })
        ));

        let ev2 = make_event(
            2,
            "ev-2",
            EventPayload::ItemStarted {
                turn_id: turn_id.clone(),
                item_id: item_id.clone(),
                provider_item_id: Some("prov-msg-1".to_owned()),
                kind: ItemKind::AssistantMessage,
            },
        );
        assert_eq!(session.apply_event(&ev2), Ok(()));

        let ev3 = make_event(
            3,
            "ev-3",
            EventPayload::BlockDelta {
                turn_id: turn_id.clone(),
                item_id: item_id.clone(),
                block_index: 0,
                delta: BlockDelta::TextDelta {
                    text: "Checking file...".to_owned(),
                },
            },
        );
        assert_eq!(session.apply_event(&ev3), Ok(()));

        let ev4 = make_event(
            4,
            "ev-4",
            EventPayload::ApprovalRequested {
                turn_id: turn_id.clone(),
                item_id: approval_item_id.clone(),
                tool_call_id: tool_call_id.clone(),
                tool_name: "read".to_owned(),
                arguments_json: r#"{"path":"README.md"}"#.to_owned(),
                sandbox_owner: SandboxOwner::Echobot,
            },
        );
        assert_eq!(session.apply_event(&ev4), Ok(()));
        assert_eq!(session.status, SessionStatus::AwaitingApproval);

        let ev5 = make_event(
            5,
            "ev-5",
            EventPayload::ApprovalResolved {
                turn_id: turn_id.clone(),
                item_id: approval_item_id.clone(),
                tool_call_id: tool_call_id.clone(),
                decision: ApprovalDecisionKind::AcceptOnce,
            },
        );
        assert_eq!(session.apply_event(&ev5), Ok(()));
        assert_eq!(session.status, SessionStatus::Running);

        let ev6 = make_event(
            6,
            "ev-6",
            EventPayload::ItemCompleted {
                turn_id: turn_id.clone(),
                item_id: ItemId::new("item-resume-upsert"),
                provider_item_id: Some("codex-item-99".to_owned()),
                kind: ItemKind::ToolResult,
                status: ItemTerminalStatus::Completed,
                blocks: vec![Block::ToolResult {
                    tool_call_id: tool_call_id.clone(),
                    output: "ok".to_owned(),
                    is_error: false,
                    redacted: false,
                    sandbox_owner: SandboxOwner::Echobot,
                }],
            },
        );
        assert_eq!(session.apply_event(&ev6), Ok(()));

        let ev7 = make_event(
            7,
            "ev-7",
            EventPayload::ItemCompleted {
                turn_id: turn_id.clone(),
                item_id: item_id.clone(),
                provider_item_id: Some("prov-msg-1".to_owned()),
                kind: ItemKind::AssistantMessage,
                status: ItemTerminalStatus::Completed,
                blocks: vec![Block::Text {
                    text: "Checking file... done.".to_owned(),
                }],
            },
        );
        assert_eq!(session.apply_event(&ev7), Ok(()));

        let snapshot = session.snapshot();
        assert_eq!(snapshot.snapshot_seq, Seq::new(7));

        let ev8 = make_event(
            8,
            "ev-8",
            EventPayload::TurnCompleted {
                turn_id: turn_id.clone(),
                status: TurnTerminalStatus::Completed,
                stop_reason: StopReason::from_raw("stop"),
                usage: Usage {
                    input_tokens: 40,
                    output_tokens: 12,
                    cached_input_tokens: 0,
                    reasoning_tokens: 0,
                    total_tokens: 52,
                },
                usage_mode: UsageUpdateMode::Cumulative,
            },
        );
        let resumed = snapshot.replay_into_session(&[ev7, ev8]);
        assert!(resumed.is_ok());
        if let Ok(resumed_session) = resumed {
            assert_eq!(resumed_session.status, SessionStatus::Idle);
            assert_eq!(resumed_session.active_turn, None);
            assert_eq!(resumed_session.updated_seq, Seq::new(8));
            assert_eq!(resumed_session.turns.len(), 1);
            assert_eq!(resumed_session.turns[0].status, TurnStatus::Completed);
            assert_eq!(
                resumed_session.turns[0].stop_reason,
                Some(StopReason::new(
                    StopReasonKind::EndTurn,
                    StopReasonSource::Provider,
                    Some("stop".to_owned()),
                ))
            );
            assert_eq!(resumed_session.turns[0].items.len(), 3);
            assert_eq!(
                resumed_session.turns[0].items[0].status,
                ItemStatus::Completed
            );
            assert_eq!(
                resumed_session.turns[0].items[1].blocks,
                vec![Block::ApprovalPrompt {
                    tool_call_id,
                    tool_name: "read".to_owned(),
                    arguments_json: r#"{"path":"README.md"}"#.to_owned(),
                    sandbox_owner: SandboxOwner::Echobot,
                    state: ApprovalPromptState::AcceptedOnce,
                }]
            );
        }
    }

    #[test]
    fn protocol_types_round_trip_through_serde_json() {
        let provider = ProviderInstance {
            id: ProviderInstanceId::new("ollama-local"),
            kind: ProviderKind::OpenAiCompatible,
            display_name: "Local Ollama".to_owned(),
            endpoint: Some("http://127.0.0.1:11434/v1".to_owned()),
        };
        let encoded_provider = serde_json::to_string(&provider);
        assert!(encoded_provider.is_ok());
        if let Ok(json) = encoded_provider {
            let decoded: Result<ProviderInstance, _> = serde_json::from_str(&json);
            assert_eq!(decoded.ok(), Some(provider));
        }

        let cmd = Command::ResumeSession {
            thread_id: ThreadId::new("t-1"),
            cursor: Cursor::new(Seq::new(42)),
        };
        let encoded_cmd = serde_json::to_string(&cmd);
        assert!(encoded_cmd.is_ok());
        if let Ok(json) = encoded_cmd {
            let decoded: Result<Command, _> = serde_json::from_str(&json);
            assert_eq!(decoded.ok(), Some(cmd));
        }

        let snap = Snapshot::new(sample_session(Capabilities::harness_default()));
        let encoded_snap = serde_json::to_string(&snap);
        assert!(encoded_snap.is_ok());
        if let Ok(json) = encoded_snap {
            let decoded: Result<Snapshot, _> = serde_json::from_str(&json);
            assert_eq!(decoded.ok(), Some(snap));
        }
    }

    #[test]
    fn interrupted_turn_closes_in_progress_items_and_completed_rejects_them() {
        let mut session = sample_session(Capabilities::harness_default());
        let turn_id = TurnId::new("turn-1");
        let item_id = ItemId::new("item-stream");

        assert_eq!(
            session.apply_event(&make_event(
                1,
                "e1",
                EventPayload::TurnStarted {
                    turn_id: turn_id.clone(),
                    model: session.model.clone(),
                },
            )),
            Ok(())
        );
        assert_eq!(
            session.apply_event(&make_event(
                2,
                "e2",
                EventPayload::ItemStarted {
                    turn_id: turn_id.clone(),
                    item_id: item_id.clone(),
                    provider_item_id: None,
                    kind: ItemKind::AssistantMessage,
                },
            )),
            Ok(())
        );

        assert!(matches!(
            session.apply_event(&make_event(
                3,
                "e3-bad-complete",
                EventPayload::TurnCompleted {
                    turn_id: turn_id.clone(),
                    status: TurnTerminalStatus::Completed,
                    stop_reason: StopReason::end_turn(Some("stop".to_owned())),
                    usage: Usage::default(),
                    usage_mode: UsageUpdateMode::Cumulative,
                },
            )),
            Err(CoreError::InvalidTransition { .. })
        ));

        assert_eq!(
            session.apply_event(&make_event(
                3,
                "e3-interrupt",
                EventPayload::TurnCompleted {
                    turn_id,
                    status: TurnTerminalStatus::Interrupted,
                    stop_reason: StopReason::local_interrupted(None),
                    usage: Usage::default(),
                    usage_mode: UsageUpdateMode::Cumulative,
                },
            )),
            Ok(())
        );
        assert_eq!(session.status, SessionStatus::Idle);
        assert_eq!(session.turns[0].status, TurnStatus::Interrupted);
        assert_eq!(session.turns[0].items[0].status, ItemStatus::Interrupted);

        assert_eq!(
            session.apply_event(&make_event(4, "e4-close", EventPayload::SessionClosed)),
            Ok(())
        );
        assert_eq!(session.status, SessionStatus::Closed);
        assert!(matches!(
            session.validate_command(&Command::StartTurn {
                thread_id: ThreadId::new("thread-1"),
                turn_id: TurnId::new("turn-2"),
                input: Vec::new(),
            }),
            Err(CoreError::InvalidTransition { .. })
        ));
    }

    #[test]
    fn approval_resolved_on_tool_item_keeps_tool_in_progress_until_item_completed() {
        let mut session = sample_session(Capabilities::harness_default());
        let turn_id = TurnId::new("turn-1");
        let tool_item_id = ItemId::new("cmd-1");
        let call_id = ToolCallId::new("call-1");

        assert_eq!(
            session.apply_event(&make_event(
                1,
                "e1",
                EventPayload::TurnStarted {
                    turn_id: turn_id.clone(),
                    model: session.model.clone(),
                },
            )),
            Ok(())
        );
        assert_eq!(
            session.apply_event(&make_event(
                2,
                "e2",
                EventPayload::ItemStarted {
                    turn_id: turn_id.clone(),
                    item_id: tool_item_id.clone(),
                    provider_item_id: None,
                    kind: ItemKind::ToolCall,
                },
            )),
            Ok(())
        );
        assert_eq!(
            session.apply_event(&make_event(
                3,
                "e3",
                EventPayload::ApprovalRequested {
                    turn_id: turn_id.clone(),
                    item_id: tool_item_id.clone(),
                    tool_call_id: call_id.clone(),
                    tool_name: "exec".to_owned(),
                    arguments_json: "{}".to_owned(),
                    sandbox_owner: SandboxOwner::Harness,
                },
            )),
            Ok(())
        );
        assert_eq!(
            session.apply_event(&make_event(
                4,
                "e4",
                EventPayload::ApprovalResolved {
                    turn_id: turn_id.clone(),
                    item_id: tool_item_id.clone(),
                    tool_call_id: call_id,
                    decision: ApprovalDecisionKind::AcceptOnce,
                },
            )),
            Ok(())
        );
        assert_eq!(session.turns[0].items[0].status, ItemStatus::InProgress);
        assert_eq!(
            session.apply_event(&make_event(
                5,
                "e5",
                EventPayload::ItemCompleted {
                    turn_id,
                    item_id: tool_item_id,
                    provider_item_id: None,
                    kind: ItemKind::ToolCall,
                    status: ItemTerminalStatus::Completed,
                    blocks: Vec::new(),
                },
            )),
            Ok(())
        );
        assert_eq!(session.turns[0].items[0].status, ItemStatus::Completed);
    }

    #[test]
    fn parallel_items_can_start_stream_and_complete_while_awaiting_approval() {
        let mut session = sample_session(Capabilities::harness_default());
        let turn_id = TurnId::new("turn-1");

        assert_eq!(
            session.apply_event(&make_event(
                1,
                "e1",
                EventPayload::TurnStarted {
                    turn_id: turn_id.clone(),
                    model: session.model.clone(),
                },
            )),
            Ok(())
        );
        assert_eq!(
            session.apply_event(&make_event(
                2,
                "e2",
                EventPayload::ItemStarted {
                    turn_id: turn_id.clone(),
                    item_id: ItemId::new("other"),
                    provider_item_id: None,
                    kind: ItemKind::ToolCall,
                },
            )),
            Ok(())
        );
        assert_eq!(
            session.apply_event(&make_event(
                3,
                "e3",
                EventPayload::ApprovalRequested {
                    turn_id: turn_id.clone(),
                    item_id: ItemId::new("ap-1"),
                    tool_call_id: ToolCallId::new("c1"),
                    tool_name: "exec".to_owned(),
                    arguments_json: "{}".to_owned(),
                    sandbox_owner: SandboxOwner::Harness,
                },
            )),
            Ok(())
        );
        assert_eq!(session.status, SessionStatus::AwaitingApproval);

        assert_eq!(
            session.apply_event(&make_event(
                4,
                "e4",
                EventPayload::BlockDelta {
                    turn_id: turn_id.clone(),
                    item_id: ItemId::new("other"),
                    block_index: 0,
                    delta: BlockDelta::TextDelta {
                        text: "progress".to_owned(),
                    },
                },
            )),
            Ok(())
        );
        assert_eq!(
            session.apply_event(&make_event(
                5,
                "e5",
                EventPayload::ItemCompleted {
                    turn_id: turn_id.clone(),
                    item_id: ItemId::new("other"),
                    provider_item_id: None,
                    kind: ItemKind::ToolCall,
                    status: ItemTerminalStatus::Completed,
                    blocks: Vec::new(),
                },
            )),
            Ok(())
        );
        assert_eq!(
            session.apply_event(&make_event(
                6,
                "e6",
                EventPayload::ItemStarted {
                    turn_id,
                    item_id: ItemId::new("cmd-2"),
                    provider_item_id: None,
                    kind: ItemKind::ToolCall,
                },
            )),
            Ok(())
        );
        assert_eq!(session.status, SessionStatus::AwaitingApproval);
    }

    #[test]
    fn interrupted_or_failed_turn_cancels_pending_approval_prompts() {
        let mut session = sample_session(Capabilities::harness_default());
        let turn_id = TurnId::new("turn-1");

        assert_eq!(
            session.apply_event(&make_event(
                1,
                "e1",
                EventPayload::TurnStarted {
                    turn_id: turn_id.clone(),
                    model: session.model.clone(),
                },
            )),
            Ok(())
        );
        assert_eq!(
            session.apply_event(&make_event(
                2,
                "e2",
                EventPayload::ApprovalRequested {
                    turn_id: turn_id.clone(),
                    item_id: ItemId::new("ap"),
                    tool_call_id: ToolCallId::new("c1"),
                    tool_name: "exec".to_owned(),
                    arguments_json: "{}".to_owned(),
                    sandbox_owner: SandboxOwner::Harness,
                },
            )),
            Ok(())
        );
        assert_eq!(
            session.apply_event(&make_event(
                3,
                "e3",
                EventPayload::TurnCompleted {
                    turn_id,
                    status: TurnTerminalStatus::Interrupted,
                    stop_reason: StopReason::local_interrupted(None),
                    usage: Usage::default(),
                    usage_mode: UsageUpdateMode::Cumulative,
                },
            )),
            Ok(())
        );
        assert_eq!(
            session.turns[0].items[0].blocks,
            vec![Block::ApprovalPrompt {
                tool_call_id: ToolCallId::new("c1"),
                tool_name: "exec".to_owned(),
                arguments_json: "{}".to_owned(),
                sandbox_owner: SandboxOwner::Harness,
                state: ApprovalPromptState::Cancelled,
            }]
        );
    }

    #[test]
    fn canonical_json_digest_distinguishes_large_integers_and_rejects_duplicate_keys() {
        let big_a = ArgsDigest::from_canonical_json_str(r#"{"n":18446744073709551616}"#);
        let big_b = ArgsDigest::from_canonical_json_str(r#"{"n":18446744073709551617}"#);
        assert!(big_a.is_ok());
        assert!(big_b.is_ok());
        assert_ne!(big_a, big_b);

        let dup = ArgsDigest::from_canonical_json_str(r#"{"path":"/etc/shadow","path":"ok"}"#);
        assert!(matches!(dup, Err(CoreError::InvalidInput { .. })));

        let escaped_dup = ArgsDigest::from_canonical_json_str(r#"{"\u0061":1,"a":2}"#);
        assert!(matches!(escaped_dup, Err(CoreError::InvalidInput { .. })));
    }

    #[test]
    fn duplicate_turn_id_and_steer_item_id_are_rejected() {
        let mut session = sample_session(Capabilities::harness_default());
        let turn_id = TurnId::new("turn-1");

        assert_eq!(
            session.apply_event(&make_event(
                1,
                "e1",
                EventPayload::TurnStarted {
                    turn_id: turn_id.clone(),
                    model: session.model.clone(),
                },
            )),
            Ok(())
        );
        assert_eq!(
            session.apply_event(&make_event(
                2,
                "e2",
                EventPayload::ItemStarted {
                    turn_id: turn_id.clone(),
                    item_id: ItemId::new("x"),
                    provider_item_id: None,
                    kind: ItemKind::AssistantMessage,
                },
            )),
            Ok(())
        );
        assert!(matches!(
            session.apply_event(&make_event(
                3,
                "e3-dup-steer",
                EventPayload::TurnSteered {
                    turn_id: turn_id.clone(),
                    item_id: ItemId::new("x"),
                    text: "steer".to_owned(),
                },
            )),
            Err(CoreError::InvalidTransition { .. })
        ));
        assert_eq!(
            session.apply_event(&make_event(
                3,
                "e3-done",
                EventPayload::TurnCompleted {
                    turn_id: turn_id.clone(),
                    status: TurnTerminalStatus::Interrupted,
                    stop_reason: StopReason::local_interrupted(None),
                    usage: Usage::default(),
                    usage_mode: UsageUpdateMode::Cumulative,
                },
            )),
            Ok(())
        );
        assert!(matches!(
            session.apply_event(&make_event(
                4,
                "e4-dup-turn",
                EventPayload::TurnStarted {
                    turn_id,
                    model: session.model.clone(),
                },
            )),
            Err(CoreError::InvalidTransition { .. })
        ));
    }

    #[test]
    fn usage_delta_mode_never_moves_total_tokens_backwards() {
        let mut usage = Usage::default();
        usage.reconcile(
            Usage {
                input_tokens: 10,
                output_tokens: 10,
                total_tokens: 100,
                ..Usage::default()
            },
            UsageUpdateMode::Delta,
        );
        assert_eq!(usage.total_tokens, 100);
        usage.reconcile(
            Usage {
                input_tokens: 1,
                ..Usage::default()
            },
            UsageUpdateMode::Delta,
        );
        assert_eq!(usage.total_tokens, 101);
    }
}
