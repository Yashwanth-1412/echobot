//! Embedded in-process runtime handle wiring the SQLite store, credential
//! store, secret redactor, and streaming `ChatModel` adapter behind the
//! canonical `core::protocol` command, event, snapshot, and cursor seam.
//!
//! `RuntimeHandle` is `Clone + Send + Sync` and owns the single-threaded
//! SQLite connection behind a mutex plus per-thread session state. Streaming
//! provider deltas are coalesced inside a bounded 16–50 ms window before they
//! are redacted, sequenced, persisted in batches, and broadcast to live
//! subscribers. Each block is redacted as one stream: text is released once
//! later fragments can no longer change its redaction, and every way a turn
//! can end releases what is still held.
//!
//! OpenCode turns run on a harness session instead: a driver task reduces the
//! server's events, and this module persists them through the same processor,
//! forwarding steer and approval commands to the driver.

mod opencode_turn;

use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use core::protocol::{
    AgentId, Block, BlockDelta, Capabilities, Command, CoreError, Cursor, Event, EventId,
    EventPayload, ItemId, ItemKind, ItemTerminalStatus, ModelRef, ProviderInstance,
    ProviderInstanceId, ProviderKind, QuestionField, QuestionId, QuestionOption,
    QuestionPromptState, SandboxOwner, Seq, Session, Snapshot, StopReason, StopReasonSource,
    ThreadId, ToolCallId, TurnId, TurnTerminalStatus, Usage, UsageUpdateMode,
};
use core::reducers::ReducedEvent;
use futures_util::future::{Either, select};
use tokio::sync::{mpsc, oneshot, watch};

use crate::chat_model::{ChatModel, ChatModelRequest, ModelInfo};
use crate::opencode::{OpenCodeError, OpenCodeOptions, OpenCodeServers, TurnControl};
use crate::secrets::redactor::RedactionStream;
use crate::secrets::{
    MaskedSecret, SecretBackendKind, SecretError, SecretKey, SecretRedactor, SecretStore,
    SecretStoreStatus, SecretValue,
};
use crate::store::{
    Agent, AgentSpec, Store, StoreError, StoredProvider, ThreadExport, ThreadRecord,
};

/// Minimum permitted delta coalescing window.
pub const MIN_DELTA_COALESCE_WINDOW: Duration = Duration::from_millis(16);
/// Maximum permitted delta coalescing window.
pub const MAX_DELTA_COALESCE_WINDOW: Duration = Duration::from_millis(50);
/// Default delta coalescing window.
pub const DEFAULT_DELTA_COALESCE_WINDOW: Duration = Duration::from_millis(25);
/// Default maximum events persisted in one batch.
pub const DEFAULT_MAX_BATCH_EVENTS: usize = 256;
/// Default number of events between periodic snapshot compaction checkpoints.
pub const DEFAULT_SNAPSHOT_COMPACTION_THRESHOLD: usize = 256;

const SUBSCRIPTION_CAPACITY: usize = 256;
const MODEL_EVENT_CHANNEL_CAPACITY: usize = 64;
const CONTROL_CHANNEL_CAPACITY: usize = 16;
const MAX_ERROR_DETAIL_BYTES: usize = 4096;

/// Configuration for [`RuntimeHandle`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeConfig {
    /// Window used to coalesce consecutive streaming deltas for one block.
    pub delta_coalesce_window: Duration,
    /// Maximum number of events retained in one persistence batch.
    pub max_batch_events: usize,
    /// Number of events between periodic snapshot compaction checkpoints.
    pub snapshot_compaction_threshold: usize,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            delta_coalesce_window: DEFAULT_DELTA_COALESCE_WINDOW,
            max_batch_events: DEFAULT_MAX_BATCH_EVENTS,
            snapshot_compaction_threshold: DEFAULT_SNAPSHOT_COMPACTION_THRESHOLD,
        }
    }
}

impl RuntimeConfig {
    /// Creates the default runtime configuration.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            delta_coalesce_window: DEFAULT_DELTA_COALESCE_WINDOW,
            max_batch_events: DEFAULT_MAX_BATCH_EVENTS,
            snapshot_compaction_threshold: DEFAULT_SNAPSHOT_COMPACTION_THRESHOLD,
        }
    }

    /// Clamps the delta coalescing window to `16ms..=50ms` and ensures batch
    /// and snapshot thresholds are at least one.
    #[must_use]
    pub fn validated(self) -> Self {
        let window = if self.delta_coalesce_window < MIN_DELTA_COALESCE_WINDOW {
            MIN_DELTA_COALESCE_WINDOW
        } else if self.delta_coalesce_window > MAX_DELTA_COALESCE_WINDOW {
            MAX_DELTA_COALESCE_WINDOW
        } else {
            self.delta_coalesce_window
        };
        Self {
            delta_coalesce_window: window,
            max_batch_events: self.max_batch_events.max(1),
            snapshot_compaction_threshold: self.snapshot_compaction_threshold.max(1),
        }
    }

    /// Sets the delta coalescing window before validation.
    #[must_use]
    pub const fn with_delta_coalesce_window(mut self, window: Duration) -> Self {
        self.delta_coalesce_window = window;
        self
    }

    /// Sets the maximum events per persistence batch before validation.
    #[must_use]
    pub const fn with_max_batch_events(mut self, max_batch_events: usize) -> Self {
        self.max_batch_events = max_batch_events;
        self
    }

    /// Sets the snapshot compaction threshold before validation.
    #[must_use]
    pub const fn with_snapshot_compaction_threshold(mut self, threshold: usize) -> Self {
        self.snapshot_compaction_threshold = threshold;
        self
    }
}

/// Errors returned by [`RuntimeHandle`] operations.
///
/// Dynamic messages are redacted before being stored in an error so runtime
/// errors never carry raw provider credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuntimeError {
    /// SQLite store failure.
    Store(String),
    /// Credential store failure.
    Secret(String),
    /// Chat model adapter failure.
    ChatModel(String),
    /// Canonical protocol transition or validation failure.
    Core(String),
    /// Referenced provider was not found.
    ProviderNotFound(String),
    /// Referenced agent was not found.
    AgentNotFound(String),
    /// Referenced thread was not found.
    ThreadNotFound(String),
    /// No active turn exists for the thread.
    NoActiveTurn(String),
    /// Provider instance has no configured endpoint.
    MissingEndpoint(String),
    /// Provider requires an API key that is not configured.
    MissingCredential(String),
    /// Command is not supported by the runtime surface.
    InvalidCommand(String),
    /// Provider kind is not supported by this runtime path.
    UnsupportedProvider(String),
    /// OpenCode server or adapter failure.
    OpenCode(String),
    /// Runtime has been shut down.
    Shutdown,
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(message) => write!(f, "store error: {message}"),
            Self::Secret(message) => write!(f, "secret store error: {message}"),
            Self::ChatModel(message) => write!(f, "chat model error: {message}"),
            Self::Core(message) => write!(f, "protocol error: {message}"),
            Self::ProviderNotFound(id) => write!(f, "provider not found: {id}"),
            Self::AgentNotFound(id) => write!(f, "agent not found: {id}"),
            Self::ThreadNotFound(id) => write!(f, "thread not found: {id}"),
            Self::NoActiveTurn(id) => write!(f, "thread has no active turn: {id}"),
            Self::MissingEndpoint(id) => write!(f, "provider has no endpoint: {id}"),
            Self::MissingCredential(id) => {
                write!(f, "provider requires an API key but none is stored: {id}")
            }
            Self::InvalidCommand(reason) => write!(f, "invalid runtime command: {reason}"),
            Self::UnsupportedProvider(id) => {
                write!(f, "provider kind is not supported by chat streaming: {id}")
            }
            Self::OpenCode(message) => write!(f, "OpenCode error: {message}"),
            Self::Shutdown => f.write_str("runtime has been shut down"),
        }
    }
}

impl Error for RuntimeError {}

impl RuntimeError {
    fn store(error: StoreError) -> Self {
        match error {
            StoreError::ProviderNotFound(id) => Self::ProviderNotFound(id),
            StoreError::AgentNotFound(id) => Self::AgentNotFound(id),
            StoreError::ThreadNotFound(id) => Self::ThreadNotFound(id),
            other => Self::Store(other.to_string()),
        }
    }

    fn secret(error: SecretError) -> Self {
        Self::Secret(error.to_string())
    }
}

/// Converts runtime-only secret input into a [`SecretValue`].
pub trait IntoSecretValue {
    /// Wraps the input as a zeroizing runtime secret value.
    fn into_secret_value(self) -> SecretValue;
}

impl IntoSecretValue for SecretValue {
    fn into_secret_value(self) -> SecretValue {
        self
    }
}

impl IntoSecretValue for String {
    fn into_secret_value(self) -> SecretValue {
        SecretValue::new(self)
    }
}

impl IntoSecretValue for &str {
    fn into_secret_value(self) -> SecretValue {
        SecretValue::new(self)
    }
}

impl IntoSecretValue for &String {
    fn into_secret_value(self) -> SecretValue {
        SecretValue::new(self.as_str())
    }
}

/// Batch of sequenced canonical events emitted to a live thread subscriber.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventBatch {
    /// Sequenced events in strictly ascending contiguous order.
    pub events: Vec<Event>,
    /// Highest sequence number included in this batch.
    pub last_seq: Seq,
}

impl EventBatch {
    /// Returns the number of events in this batch.
    #[must_use]
    pub fn len(&self) -> usize {
        self.events.len()
    }

    /// Returns `true` when this batch has no events.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }
}

/// Live subscription to coalesced events for one thread.
pub struct ThreadSubscription {
    rx: mpsc::Receiver<EventBatch>,
}

impl ThreadSubscription {
    /// Waits for the next event batch, returning `None` once the thread is
    /// deleted, the runtime shuts down, or this subscriber falls too far behind.
    pub async fn recv(&mut self) -> Option<EventBatch> {
        self.rx.recv().await
    }

    /// Attempts to receive an already delivered event batch without waiting.
    ///
    /// # Errors
    ///
    /// Returns the underlying channel error when the subscription is empty or
    /// disconnected.
    pub fn try_recv(&mut self) -> Result<EventBatch, mpsc::error::TryRecvError> {
        self.rx.try_recv()
    }

    /// Closes the subscription so no further batches are delivered.
    pub fn close(&mut self) {
        self.rx.close();
    }
}

/// Snapshot and replay tail returned when resuming a thread at a client cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumePayload {
    /// Latest persisted snapshot or an initial session snapshot at `Seq::ZERO`.
    pub snapshot: Snapshot,
    /// Validated, contiguous events strictly after the effective replay floor.
    pub events: Vec<Event>,
    /// Highest assigned event sequence number for the thread.
    pub last_seq: Seq,
}

/// Cloneable embedded application handle.
#[derive(Clone)]
pub struct RuntimeHandle {
    inner: Arc<RuntimeInner>,
}

impl fmt::Debug for RuntimeHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeHandle")
            .field("config", &self.inner.config)
            .field("shutdown", &self.is_shutdown())
            .finish_non_exhaustive()
    }
}

struct RuntimeInner {
    store: Mutex<Store>,
    secrets: Arc<dyn SecretStore>,
    chat_model: Arc<dyn ChatModel>,
    config: RuntimeConfig,
    redactor: Arc<SecretRedactor>,
    opencode: OpenCodeServers,
    threads: Mutex<HashMap<ThreadId, ThreadStateHandle>>,
    tasks: Mutex<Vec<watch::Receiver<bool>>>,
    lifecycle: watch::Sender<Lifecycle>,
}

#[derive(Default)]
struct Lifecycle {
    /// Writes in flight, which shutdown waits for.
    admitted: usize,
    shutting_down: bool,
}

/// An admitted write, counted until dropped.
struct Admission<'a>(&'a watch::Sender<Lifecycle>);

impl Drop for Admission<'_> {
    fn drop(&mut self) {
        self.0.send_modify(|lifecycle| lifecycle.admitted -= 1);
    }
}

type ThreadStateHandle = Arc<Mutex<ThreadState>>;

struct ThreadState {
    session: Session,
    subscribers: Vec<mpsc::Sender<EventBatch>>,
    active_turn: Option<ActiveTurn>,
    events_since_snapshot: usize,
    deleted: bool,
}

struct ActiveTurn {
    turn_id: TurnId,
    cancel: watch::Sender<bool>,
    done: watch::Receiver<bool>,
    /// Commands for a harness turn driver.
    control: Option<mpsc::Sender<TurnControl>>,
}

/// A turn that has been persisted and marked active.
struct BegunTurn<T> {
    prepared: T,
    cancel: watch::Receiver<bool>,
    done: DoneSignal,
}

struct DoneSignal {
    tx: Option<watch::Sender<bool>>,
}

impl Drop for DoneSignal {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(true);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DeltaKey {
    item_id: ItemId,
    block_index: u32,
    kind: DeltaKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum DeltaKind {
    Text,
    Thinking,
    ToolArguments(ToolCallId),
}

struct StreamState {
    redaction: RedactionStream,
    name: Option<String>,
    sandbox_owner: SandboxOwner,
    /// Whether a delta has created this stream's block.
    opened: bool,
    finalized: bool,
}

impl StreamState {
    fn new(sandbox_owner: SandboxOwner) -> Self {
        Self {
            redaction: RedactionStream::default(),
            name: None,
            sandbox_owner,
            opened: false,
            finalized: false,
        }
    }

    fn release(&mut self, redactor: &SecretRedactor) -> Result<String, RuntimeError> {
        let fragment = if self.finalized {
            self.redaction.finish(redactor)
        } else {
            self.redaction.release(redactor)
        };
        fragment.map_err(|error| RuntimeError::Core(error.to_string()))
    }

    fn block_delta_payload(
        &self,
        redactor: &SecretRedactor,
        turn_id: &TurnId,
        key: &DeltaKey,
        fragment: String,
    ) -> Outgoing {
        let delta = match &key.kind {
            DeltaKind::Text => BlockDelta::TextDelta { text: fragment },
            DeltaKind::Thinking => BlockDelta::ThinkingDelta { text: fragment },
            DeltaKind::ToolArguments(tool_call_id) => BlockDelta::ToolArgumentsDelta {
                tool_call_id: ToolCallId::new(redactor.redact(tool_call_id.as_str())),
                name: self.name.as_ref().map(|name| redactor.redact(name)),
                sandbox_owner: self.sandbox_owner,
                json_fragment: fragment,
            },
        };
        Outgoing::Streamed(EventPayload::BlockDelta {
            turn_id: turn_id.clone(),
            item_id: key.item_id.clone(),
            block_index: key.block_index,
            delta,
        })
    }
}

enum PendingEvent {
    Delta(DeltaKey),
    Payload(EventPayload),
}

/// A payload on its way into persistence.
enum Outgoing {
    /// Redacted before it is persisted.
    Raw(EventPayload),
    /// A delta already redacted with its whole stream as context. Redacting the
    /// fragment again on its own would mangle text split mid-word.
    Streamed(EventPayload),
}

impl Outgoing {
    fn payload(&self) -> &EventPayload {
        match self {
            Self::Raw(payload) | Self::Streamed(payload) => payload,
        }
    }
}

enum ProcessOutcome {
    Continue,
    Terminal,
}

struct TurnJob {
    thread_id: ThreadId,
    turn_id: TurnId,
    state_handle: ThreadStateHandle,
    request: ChatModelRequest,
    endpoint: String,
    api_key: Option<SecretValue>,
    cancel_rx: watch::Receiver<bool>,
}

struct TurnProcessor<'a> {
    handle: &'a RuntimeHandle,
    thread_id: &'a ThreadId,
    turn_id: &'a TurnId,
    state_handle: &'a ThreadStateHandle,
    pending: Vec<PendingEvent>,
    /// In first-seen order, so finalization emits held text deterministically.
    streams: Vec<(DeltaKey, StreamState)>,
    deadline: Option<tokio::time::Instant>,
}

impl<'a> TurnProcessor<'a> {
    fn new(
        handle: &'a RuntimeHandle,
        thread_id: &'a ThreadId,
        turn_id: &'a TurnId,
        state_handle: &'a ThreadStateHandle,
    ) -> Self {
        Self {
            handle,
            thread_id,
            turn_id,
            state_handle,
            pending: Vec::new(),
            streams: Vec::new(),
            deadline: None,
        }
    }

    fn process(&mut self, reduced: ReducedEvent) -> Result<ProcessOutcome, RuntimeError> {
        match reduced.payload {
            EventPayload::BlockDelta {
                turn_id: _,
                item_id,
                block_index,
                delta,
            } => match delta {
                BlockDelta::TextDelta { text } => {
                    let key = DeltaKey {
                        item_id,
                        block_index,
                        kind: DeltaKind::Text,
                    };
                    self.push_stream_fragment(&key, &text, None, SandboxOwner::Echobot);
                    self.schedule_delta(key)?;
                    Ok(ProcessOutcome::Continue)
                }
                BlockDelta::ThinkingDelta { text } => {
                    let key = DeltaKey {
                        item_id,
                        block_index,
                        kind: DeltaKind::Thinking,
                    };
                    self.push_stream_fragment(&key, &text, None, SandboxOwner::Echobot);
                    self.schedule_delta(key)?;
                    Ok(ProcessOutcome::Continue)
                }
                BlockDelta::ToolArgumentsDelta {
                    tool_call_id,
                    name,
                    sandbox_owner,
                    json_fragment,
                } => {
                    let key = DeltaKey {
                        item_id,
                        block_index,
                        kind: DeltaKind::ToolArguments(tool_call_id),
                    };
                    self.push_stream_fragment(&key, &json_fragment, name, sandbox_owner);
                    self.schedule_delta(key)?;
                    Ok(ProcessOutcome::Continue)
                }
                BlockDelta::ReplaceBlock { block } => {
                    self.supersede_streams(&item_id, block_index, &block);
                    let payload = EventPayload::BlockDelta {
                        turn_id: self.turn_id.clone(),
                        item_id,
                        block_index,
                        delta: BlockDelta::ReplaceBlock { block },
                    };
                    self.pending.push(PendingEvent::Payload(payload));
                    self.flush(false)?;
                    Ok(ProcessOutcome::Continue)
                }
            },
            EventPayload::ItemCompleted {
                turn_id,
                item_id,
                provider_item_id,
                kind,
                status,
                blocks,
            } => {
                self.finalize_streams(|key| key.item_id == item_id);
                self.flush(false)?;
                self.streams.retain(|(key, _)| key.item_id != item_id);
                self.pending
                    .push(PendingEvent::Payload(EventPayload::ItemCompleted {
                        turn_id,
                        item_id,
                        provider_item_id,
                        kind,
                        status,
                        blocks,
                    }));
                self.flush(false)?;
                Ok(ProcessOutcome::Continue)
            }
            other => {
                let terminal = matches!(other, EventPayload::TurnCompleted { .. });
                if terminal {
                    self.flush_held()?;
                }
                self.pending.push(PendingEvent::Payload(other));
                self.flush(terminal)?;
                if terminal {
                    Ok(ProcessOutcome::Terminal)
                } else {
                    Ok(ProcessOutcome::Continue)
                }
            }
        }
    }

    fn push_stream_fragment(
        &mut self,
        key: &DeltaKey,
        fragment: &str,
        name: Option<String>,
        sandbox_owner: SandboxOwner,
    ) {
        let index = match self
            .streams
            .iter()
            .position(|(existing, _)| existing == key)
        {
            Some(index) => index,
            None => {
                self.streams
                    .push((key.clone(), StreamState::new(sandbox_owner)));
                self.streams.len() - 1
            }
        };
        let Some((_, stream)) = self.streams.get_mut(index) else {
            return;
        };
        stream.redaction.push(fragment);
        stream.sandbox_owner = sandbox_owner;
        if stream.name.is_none() && name.is_some() {
            stream.name = name;
        }
    }

    /// Drops text still held for a replaced block, then continues from the
    /// replacement so a secret split across it is still caught.
    fn supersede_streams(&mut self, item_id: &ItemId, block_index: u32, block: &Block) {
        self.streams
            .retain(|(key, _)| &key.item_id != item_id || key.block_index != block_index);
        let (kind, text, name, sandbox_owner) = match block {
            Block::Text { text } => (DeltaKind::Text, text, None, SandboxOwner::Echobot),
            Block::Thinking { text, .. } => {
                (DeltaKind::Thinking, text, None, SandboxOwner::Echobot)
            }
            Block::ToolUse {
                tool_call_id,
                name,
                arguments_json,
                sandbox_owner,
                ..
            } => (
                DeltaKind::ToolArguments(tool_call_id.clone()),
                arguments_json,
                Some(name.clone()),
                *sandbox_owner,
            ),
            _ => return,
        };
        let mut stream = StreamState::new(sandbox_owner);
        stream.redaction.push(text);
        let _ = stream.redaction.finish(self.handle.inner.redactor.as_ref());
        stream.name = name;
        stream.opened = true;
        let key = DeltaKey {
            item_id: item_id.clone(),
            block_index,
            kind,
        };
        self.streams.push((key, stream));
    }

    fn schedule_delta(&mut self, key: DeltaKey) -> Result<(), RuntimeError> {
        let adjacent = matches!(
            self.pending.last(),
            Some(PendingEvent::Delta(existing)) if existing == &key
        );
        if !adjacent {
            self.pending.push(PendingEvent::Delta(key));
        }
        if self.deadline.is_none() {
            self.deadline =
                Some(tokio::time::Instant::now() + self.handle.inner.config.delta_coalesce_window);
        }
        if self.pending.len() >= self.handle.inner.config.max_batch_events {
            self.flush(false)?;
        }
        Ok(())
    }

    fn finalize_streams(&mut self, matches: impl Fn(&DeltaKey) -> bool) {
        for (key, stream) in &mut self.streams {
            if !matches(key) {
                continue;
            }
            stream.finalized = true;
            let already_pending = self
                .pending
                .iter()
                .any(|entry| matches!(entry, PendingEvent::Delta(existing) if existing == key));
            if !already_pending {
                self.pending.push(PendingEvent::Delta(key.clone()));
            }
        }
    }

    /// Persists every held suffix, redacted as the end of its stream, so no
    /// terminal path strands text.
    fn flush_held(&mut self) -> Result<(), RuntimeError> {
        self.finalize_streams(|_| true);
        let flushed = self.flush(false);
        self.streams.clear();
        flushed
    }

    /// Creates any lower block whose text is still held, since the core rejects
    /// a delta that skips past the current block count.
    fn open_lower_blocks(&mut self, item_id: &ItemId, block_index: u32) -> Vec<Outgoing> {
        let redactor = self.handle.inner.redactor.as_ref();
        let mut lower: Vec<&mut (DeltaKey, StreamState)> = self
            .streams
            .iter_mut()
            .filter(|(key, stream)| {
                &key.item_id == item_id && key.block_index < block_index && !stream.opened
            })
            .collect();
        lower.sort_by_key(|(key, _)| key.block_index);
        lower
            .into_iter()
            .map(|(key, stream)| {
                stream.opened = true;
                stream.block_delta_payload(redactor, self.turn_id, key, String::new())
            })
            .collect()
    }

    fn release_delta(
        &mut self,
        key: &DeltaKey,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), RuntimeError> {
        let redactor = self.handle.inner.redactor.as_ref();
        let Some((_, stream)) = self
            .streams
            .iter_mut()
            .find(|(existing, _)| existing == key)
        else {
            return Ok(());
        };
        let fragment = stream.release(redactor)?;
        if fragment.is_empty() {
            return Ok(());
        }
        stream.opened = true;
        outgoing.extend(self.open_lower_blocks(&key.item_id, key.block_index));
        if let Some((_, stream)) = self.streams.iter().find(|(existing, _)| existing == key) {
            outgoing.push(stream.block_delta_payload(redactor, self.turn_id, key, fragment));
        }
        Ok(())
    }

    fn flush(&mut self, force_snapshot: bool) -> Result<(), RuntimeError> {
        if self.pending.is_empty() && !force_snapshot {
            return Ok(());
        }
        self.deadline = None;
        let mut payloads = Vec::new();
        for entry in std::mem::take(&mut self.pending) {
            match entry {
                PendingEvent::Delta(key) => self.release_delta(&key, &mut payloads)?,
                PendingEvent::Payload(payload) => {
                    if let EventPayload::BlockDelta {
                        item_id,
                        block_index,
                        ..
                    } = &payload
                    {
                        payloads.extend(self.open_lower_blocks(item_id, *block_index));
                    }
                    payloads.push(Outgoing::Raw(payload));
                }
            }
        }
        if payloads.is_empty() && !force_snapshot {
            return Ok(());
        }
        let mut state = lock(self.state_handle);
        if state.deleted {
            return Ok(());
        }
        self.handle.persist_payloads_locked(
            self.thread_id,
            &mut state,
            payloads,
            force_snapshot,
        )?;
        Ok(())
    }

    fn finish_interrupted(&mut self) -> Result<(), RuntimeError> {
        let held = self.flush_held();
        self.pending
            .push(PendingEvent::Payload(EventPayload::TurnCompleted {
                turn_id: self.turn_id.clone(),
                status: TurnTerminalStatus::Interrupted,
                stop_reason: StopReason::local_interrupted(Some("local_interrupt".to_owned())),
                usage: Usage::default(),
                usage_mode: UsageUpdateMode::Cumulative,
            }));
        let closed = self.flush(true);
        held.and(closed)
    }

    fn finish_failed(&mut self, code: &str, message: String) -> Result<(), RuntimeError> {
        let held = self.flush_held();
        self.pending
            .push(PendingEvent::Payload(EventPayload::Error {
                turn_id: Some(self.turn_id.clone()),
                error: CoreError::InvalidInput { reason: message },
            }));
        self.pending
            .push(PendingEvent::Payload(EventPayload::TurnCompleted {
                turn_id: self.turn_id.clone(),
                status: TurnTerminalStatus::Failed,
                stop_reason: StopReason::error(StopReasonSource::Local, Some(code.to_owned())),
                usage: Usage::default(),
                usage_mode: UsageUpdateMode::Cumulative,
            }));
        let closed = self.flush(true);
        held.and(closed)
    }
}

enum TurnStep {
    Event(Option<ReducedEvent>),
    Cancelled,
    Timer,
}

impl RuntimeHandle {
    /// Creates a runtime handle owning `store` behind a mutex and delegating
    /// credentials and streaming to the supplied runtime-only adapters.
    #[must_use]
    pub fn new(
        store: Store,
        secrets: Arc<dyn SecretStore>,
        chat_model: Arc<dyn ChatModel>,
        config: RuntimeConfig,
    ) -> Self {
        Self::with_opencode_options(
            store,
            secrets,
            chat_model,
            config,
            OpenCodeOptions::default(),
        )
    }

    /// Like [`RuntimeHandle::new`], with explicit OpenCode adapter settings.
    #[must_use]
    pub fn with_opencode_options(
        store: Store,
        secrets: Arc<dyn SecretStore>,
        chat_model: Arc<dyn ChatModel>,
        config: RuntimeConfig,
        opencode: OpenCodeOptions,
    ) -> Self {
        let redactor = Arc::new(SecretRedactor::new());
        Self {
            inner: Arc::new(RuntimeInner {
                store: Mutex::new(store),
                secrets,
                chat_model,
                config: config.validated(),
                opencode: OpenCodeServers::new(opencode, Arc::clone(&redactor)),
                redactor,
                threads: Mutex::new(HashMap::new()),
                tasks: Mutex::new(Vec::new()),
                lifecycle: watch::Sender::new(Lifecycle::default()),
            }),
        }
    }

    /// Returns the validated runtime configuration.
    #[must_use]
    pub fn config(&self) -> RuntimeConfig {
        self.inner.config
    }

    /// Returns whether the runtime has been shut down.
    #[must_use]
    pub fn is_shutdown(&self) -> bool {
        self.inner.lifecycle.borrow().shutting_down
    }

    /// Returns the current credential store status for UI display.
    #[must_use]
    pub fn secret_store_status(&self) -> SecretStoreStatus {
        self.inner.secrets.status()
    }

    /// Returns the active credential backend kind for UI display.
    #[must_use]
    pub fn secret_store_backend_kind(&self) -> SecretBackendKind {
        self.inner.secrets.backend_kind()
    }

    /// Registers a raw provider-wide metadata row, preserving secret presence
    /// and masked suffix from the credential store without writing secrets to
    /// SQLite.
    ///
    /// # Errors
    ///
    /// Returns a store or credential error when persistence fails.
    pub fn upsert_provider(
        &self,
        provider: &ProviderInstance,
    ) -> Result<StoredProvider, RuntimeError> {
        let _admission = self.admit()?;
        let key = SecretKey::for_provider(&provider.id).map_err(RuntimeError::secret)?;
        let secret = self.inner.secrets.get(&key).map_err(RuntimeError::secret)?;
        let (has_credential, masked_last4) = match secret {
            Some(value) => {
                self.register_secret_value(&value);
                (true, masked_suffix(&value.masked_last4()))
            }
            None => (false, None),
        };
        let clean_provider = ProviderInstance {
            id: provider.id.clone(),
            kind: provider.kind,
            display_name: self.inner.redactor.redact(&provider.display_name),
            endpoint: provider.endpoint.clone(),
        };
        {
            let mut store = lock(&self.inner.store);
            store
                .upsert_provider(&clean_provider, has_credential, masked_last4.as_deref())
                .map_err(RuntimeError::store)?;
        }
        self.get_provider(&provider.id)?
            .ok_or_else(|| RuntimeError::ProviderNotFound(provider.id.to_string()))
    }

    /// Lists provider metadata rows without secrets.
    ///
    /// # Errors
    ///
    /// Returns a store error when the query fails.
    pub fn list_providers(&self) -> Result<Vec<StoredProvider>, RuntimeError> {
        let store = lock(&self.inner.store);
        store.list_providers().map_err(RuntimeError::store)
    }

    /// Returns one provider metadata row, if present.
    ///
    /// # Errors
    ///
    /// Returns a store error when the query fails.
    pub fn get_provider(
        &self,
        id: &ProviderInstanceId,
    ) -> Result<Option<StoredProvider>, RuntimeError> {
        let store = lock(&self.inner.store);
        store.get_provider(id).map_err(RuntimeError::store)
    }

    /// Deletes provider metadata and any stored credential for that provider.
    ///
    /// # Errors
    ///
    /// Returns a store or credential error when deletion fails.
    pub fn delete_provider(&self, id: &ProviderInstanceId) -> Result<bool, RuntimeError> {
        let _admission = self.admit()?;
        let cleanup_bindings = {
            let store = lock(&self.inner.store);
            let provider = store.get_provider(id).map_err(RuntimeError::store)?;
            match provider.filter(|p| p.instance.kind == ProviderKind::OpenCode) {
                Some(provider) => store
                    .list_native_sessions_for_provider(id)
                    .map_err(RuntimeError::store)?
                    .into_iter()
                    .map(|(_, native)| {
                        (
                            provider
                                .instance
                                .endpoint
                                .clone()
                                .filter(|ep| !ep.is_empty()),
                            native.session_id,
                        )
                    })
                    .collect(),
                None => Vec::new(),
            }
        };
        let key = SecretKey::for_provider(id).map_err(RuntimeError::secret)?;
        let secret_deleted = self
            .inner
            .secrets
            .delete(&key)
            .map_err(RuntimeError::secret)?;
        let provider_deleted = {
            let mut store = lock(&self.inner.store);
            store.delete_provider(id).map_err(RuntimeError::store)?
        };
        self.schedule_opencode_cleanup(cleanup_bindings);
        Ok(provider_deleted || secret_deleted)
    }

    /// Stores a provider API key in the credential store, registers it for
    /// redaction, and updates provider metadata with only the masked suffix.
    ///
    /// # Errors
    ///
    /// Returns a credential or store error when the key cannot be stored.
    pub fn set_provider_secret(
        &self,
        provider_id: &ProviderInstanceId,
        secret: impl IntoSecretValue,
    ) -> Result<MaskedSecret, RuntimeError> {
        let _admission = self.admit()?;
        let value = secret.into_secret_value();
        let key = SecretKey::for_provider(provider_id).map_err(RuntimeError::secret)?;
        self.inner
            .secrets
            .set(&key, value.clone())
            .map_err(RuntimeError::secret)?;
        self.register_secret_value(&value);
        let masked = value.masked_last4();
        let suffix = masked_suffix(&masked);
        let mut store = lock(&self.inner.store);
        if let Some(existing) = store
            .get_provider(provider_id)
            .map_err(RuntimeError::store)?
        {
            store
                .upsert_provider(&existing.instance, true, suffix.as_deref())
                .map_err(RuntimeError::store)?;
        }
        Ok(masked)
    }

    /// Deletes a stored provider API key and clears provider credential
    /// metadata while retaining historical redaction needles defensively.
    ///
    /// # Errors
    ///
    /// Returns a credential or store error when deletion fails.
    pub fn delete_provider_secret(
        &self,
        provider_id: &ProviderInstanceId,
    ) -> Result<bool, RuntimeError> {
        let _admission = self.admit()?;
        let key = SecretKey::for_provider(provider_id).map_err(RuntimeError::secret)?;
        let deleted = self
            .inner
            .secrets
            .delete(&key)
            .map_err(RuntimeError::secret)?;
        let mut store = lock(&self.inner.store);
        if let Some(existing) = store
            .get_provider(provider_id)
            .map_err(RuntimeError::store)?
        {
            store
                .upsert_provider(&existing.instance, false, None)
                .map_err(RuntimeError::store)?;
        }
        Ok(deleted)
    }

    /// Describes a stored provider API key as a masked suffix, registering the
    /// active value for redaction without returning plaintext.
    ///
    /// # Errors
    ///
    /// Returns a credential error when the credential store fails.
    pub fn describe_provider_secret(
        &self,
        provider_id: &ProviderInstanceId,
    ) -> Result<Option<MaskedSecret>, RuntimeError> {
        let key = SecretKey::for_provider(provider_id).map_err(RuntimeError::secret)?;
        let value = self.inner.secrets.get(&key).map_err(RuntimeError::secret)?;
        Ok(value.map(|secret| {
            self.register_secret_value(&secret);
            secret.masked_last4()
        }))
    }

    /// Creates a persistent agent profile after redacting variable text.
    ///
    /// # Errors
    ///
    /// Returns a store error when validation or persistence fails.
    pub fn create_agent(&self, id: &AgentId, spec: &AgentSpec) -> Result<Agent, RuntimeError> {
        let _admission = self.admit()?;
        let clean = self.redact_agent_spec(spec);
        let mut store = lock(&self.inner.store);
        store.create_agent(id, &clean).map_err(RuntimeError::store)
    }

    /// Updates an existing agent profile after redacting variable text.
    ///
    /// # Errors
    ///
    /// Returns a store error when validation or persistence fails.
    pub fn update_agent(&self, id: &AgentId, spec: &AgentSpec) -> Result<Agent, RuntimeError> {
        let _admission = self.admit()?;
        let clean = self.redact_agent_spec(spec);
        let mut store = lock(&self.inner.store);
        store.update_agent(id, &clean).map_err(RuntimeError::store)
    }

    /// Returns one agent profile, if present.
    ///
    /// # Errors
    ///
    /// Returns a store error when the query fails.
    pub fn get_agent(&self, id: &AgentId) -> Result<Option<Agent>, RuntimeError> {
        let store = lock(&self.inner.store);
        store.get_agent(id).map_err(RuntimeError::store)
    }

    /// Lists all agent profiles.
    ///
    /// # Errors
    ///
    /// Returns a store error when the query fails.
    pub fn list_agents(&self) -> Result<Vec<Agent>, RuntimeError> {
        let store = lock(&self.inner.store);
        store.list_agents().map_err(RuntimeError::store)
    }

    /// Deletes an agent, cancelling active turns on its threads and cascading
    /// through SQLite rows.
    ///
    /// # Errors
    ///
    /// Returns a store error when deletion fails.
    pub fn delete_agent(&self, id: &AgentId) -> Result<bool, RuntimeError> {
        let _admission = self.admit()?;
        let map = lock(&self.inner.threads);
        let (owned, cleanup_bindings) = {
            let store = lock(&self.inner.store);
            let owned: Vec<ThreadId> = store
                .list_threads_for_agent(id)
                .map_err(RuntimeError::store)?
                .into_iter()
                .map(|thread| thread.id)
                .collect();
            let mut bindings = Vec::new();
            for thread_id in &owned {
                collect_opencode_cleanup_bindings(&store, thread_id, &mut bindings)?;
            }
            (owned, bindings)
        };
        let deleted = self.delete_retiring(map, &owned, |store| store.delete_agent(id))?;
        self.schedule_opencode_cleanup(cleanup_bindings);
        Ok(deleted)
    }

    /// Creates a persistent thread row for an agent and initial model.
    ///
    /// # Errors
    ///
    /// Returns a store error when validation or persistence fails.
    pub fn create_thread(
        &self,
        id: &ThreadId,
        agent_id: &AgentId,
        title: &str,
        model: &ModelRef,
    ) -> Result<ThreadRecord, RuntimeError> {
        let _admission = self.admit()?;
        let clean_title = self.inner.redactor.redact(title);
        let mut store = lock(&self.inner.store);
        store
            .create_thread(id, agent_id, &clean_title, model)
            .map_err(RuntimeError::store)
    }

    /// Returns one thread metadata row, if present.
    ///
    /// # Errors
    ///
    /// Returns a store error when the query fails.
    pub fn get_thread(&self, id: &ThreadId) -> Result<Option<ThreadRecord>, RuntimeError> {
        let store = lock(&self.inner.store);
        store.get_thread(id).map_err(RuntimeError::store)
    }

    /// Lists threads owned by an agent, most recently updated first.
    ///
    /// # Errors
    ///
    /// Returns a store error when the query fails.
    pub fn list_threads_for_agent(
        &self,
        agent_id: &AgentId,
    ) -> Result<Vec<ThreadRecord>, RuntimeError> {
        let store = lock(&self.inner.store);
        store
            .list_threads_for_agent(agent_id)
            .map_err(RuntimeError::store)
    }

    /// Alias for [`RuntimeHandle::list_threads_for_agent`].
    ///
    /// # Errors
    ///
    /// Returns a store error when the query fails.
    pub fn list_threads(&self, agent_id: &AgentId) -> Result<Vec<ThreadRecord>, RuntimeError> {
        self.list_threads_for_agent(agent_id)
    }

    /// Renames a thread title after redacting variable text.
    ///
    /// # Errors
    ///
    /// Returns a store error when the thread does not exist or persistence fails.
    pub fn rename_thread(&self, id: &ThreadId, title: &str) -> Result<ThreadRecord, RuntimeError> {
        let _admission = self.admit()?;
        let clean_title = self.inner.redactor.redact(title);
        let mut store = lock(&self.inner.store);
        store
            .update_thread_title(id, &clean_title)
            .map_err(RuntimeError::store)
    }

    /// Deletes a thread, cancelling any active turn and cascading through all
    /// events, snapshots, turns, and items.
    ///
    /// # Errors
    ///
    /// Returns a store error when deletion fails.
    pub fn delete_thread(&self, id: &ThreadId) -> Result<bool, RuntimeError> {
        let _admission = self.admit()?;
        let map = lock(&self.inner.threads);
        let mut cleanup_bindings = Vec::new();
        {
            let store = lock(&self.inner.store);
            collect_opencode_cleanup_bindings(&store, id, &mut cleanup_bindings)?;
        }
        let deleted = self.delete_retiring(map, std::slice::from_ref(id), |store| {
            store.delete_thread(id)
        })?;
        self.schedule_opencode_cleanup(cleanup_bindings);
        Ok(deleted)
    }

    /// Deletes rows and retires the affected thread states while holding the
    /// thread map, so no concurrent load can resurrect a deleted thread. A
    /// failed delete leaves runtime state untouched.
    fn delete_retiring(
        &self,
        mut map: MutexGuard<'_, HashMap<ThreadId, ThreadStateHandle>>,
        thread_ids: &[ThreadId],
        delete: impl FnOnce(&mut Store) -> Result<bool, StoreError>,
    ) -> Result<bool, RuntimeError> {
        let handles: Vec<ThreadStateHandle> = thread_ids
            .iter()
            .filter_map(|thread_id| map.get(thread_id).cloned())
            .collect();
        let mut states: Vec<MutexGuard<'_, ThreadState>> =
            handles.iter().map(|handle| lock(handle)).collect();
        let deleted = delete(&mut lock(&self.inner.store)).map_err(RuntimeError::store)?;
        for state in &mut states {
            state.retire();
        }
        for thread_id in thread_ids {
            map.remove(thread_id);
        }
        Ok(deleted)
    }

    /// Exports thread metadata, latest snapshot, and retained events.
    ///
    /// # Errors
    ///
    /// Returns a store error when the thread is missing or export fails.
    pub fn export_thread(&self, id: &ThreadId) -> Result<ThreadExport, RuntimeError> {
        let store = lock(&self.inner.store);
        store.export_thread(id).map_err(RuntimeError::store)
    }

    /// Lists models for a provider instance, reading any API key or password
    /// from the credential store at call time. Loopback endpoints may omit a
    /// key; an OpenCode provider without an endpoint starts the local server.
    ///
    /// # Errors
    ///
    /// Returns a provider, credential, or redacted adapter error.
    pub async fn list_models(
        &self,
        provider_id: &ProviderInstanceId,
    ) -> Result<Vec<ModelInfo>, RuntimeError> {
        self.ensure_running()?;
        let stored = {
            let store = lock(&self.inner.store);
            store
                .get_provider(provider_id)
                .map_err(RuntimeError::store)?
                .ok_or_else(|| RuntimeError::ProviderNotFound(provider_id.to_string()))?
        };
        match stored.instance.kind {
            ProviderKind::OpenAiCompatible => {}
            ProviderKind::OpenCode => return self.list_opencode_models(&stored).await,
            ProviderKind::CodexAppServer => {
                return Err(RuntimeError::UnsupportedProvider(provider_id.to_string()));
            }
        }
        let endpoint = stored
            .instance
            .endpoint
            .clone()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| RuntimeError::MissingEndpoint(provider_id.to_string()))?;
        let key = SecretKey::for_provider(provider_id).map_err(RuntimeError::secret)?;
        let secret = self.inner.secrets.get(&key).map_err(RuntimeError::secret)?;
        if let Some(value) = &secret {
            self.register_secret_value(value);
        }
        if secret.is_none() && !is_loopback_endpoint(&endpoint) {
            return Err(RuntimeError::MissingCredential(provider_id.to_string()));
        }
        let api_key = secret.as_ref().map(SecretValue::expose_secret);
        let result = self.inner.chat_model.list_models(&endpoint, api_key).await;
        match result {
            Ok(models) => Ok(models),
            Err(error) => Err(RuntimeError::ChatModel(
                self.inner.redactor.redact(&error.to_string()),
            )),
        }
    }

    /// Loads a thread's resume payload and registers a live subscription for
    /// subsequent coalesced event batches.
    ///
    /// # Errors
    ///
    /// Returns a store, replay, or thread lookup error.
    pub fn open_thread(
        &self,
        thread_id: &ThreadId,
        client_cursor: Cursor,
    ) -> Result<(ResumePayload, ThreadSubscription), RuntimeError> {
        let state_handle = self.thread_state(thread_id)?;
        let mut state = lock(&state_handle);
        if state.deleted {
            return Err(RuntimeError::ThreadNotFound(thread_id.to_string()));
        }
        let payload = {
            let store = lock(&self.inner.store);
            let resume = store
                .load_resume_state(thread_id, client_cursor)
                .map_err(RuntimeError::store)?;
            ResumePayload {
                snapshot: resume.snapshot,
                events: resume.replay_events,
                last_seq: resume.last_seq,
            }
        };
        let (tx, rx) = mpsc::channel(SUBSCRIPTION_CAPACITY);
        state.subscribers.push(tx);
        Ok((payload, ThreadSubscription { rx }))
    }

    /// Loads a resume payload without registering a live subscription.
    ///
    /// # Errors
    ///
    /// Returns a store or replay validation error.
    pub fn resume_thread(
        &self,
        thread_id: &ThreadId,
        client_cursor: Cursor,
    ) -> Result<ResumePayload, RuntimeError> {
        let store = lock(&self.inner.store);
        let resume = store
            .load_resume_state(thread_id, client_cursor)
            .map_err(RuntimeError::store)?;
        Ok(ResumePayload {
            snapshot: resume.snapshot,
            events: resume.replay_events,
            last_seq: resume.last_seq,
        })
    }

    /// Registers a live event subscription for an existing thread.
    ///
    /// # Errors
    ///
    /// Returns a thread lookup error when the thread does not exist.
    pub fn subscribe_thread(
        &self,
        thread_id: &ThreadId,
    ) -> Result<ThreadSubscription, RuntimeError> {
        let state_handle = self.thread_state(thread_id)?;
        let mut state = lock(&state_handle);
        if state.deleted {
            return Err(RuntimeError::ThreadNotFound(thread_id.to_string()));
        }
        let (tx, rx) = mpsc::channel(SUBSCRIPTION_CAPACITY);
        state.subscribers.push(tx);
        Ok(ThreadSubscription { rx })
    }

    /// Dispatches a canonical protocol command against the runtime.
    ///
    /// # Errors
    ///
    /// Returns a protocol validation, store, or runtime error.
    pub async fn send_command(&self, command: Command) -> Result<(), RuntimeError> {
        self.ensure_running()?;
        match command {
            Command::StartTurn {
                thread_id,
                turn_id,
                input,
            } => self.start_turn(&thread_id, turn_id, input).await,
            Command::InterruptTurn { thread_id, turn_id } => {
                let state_handle = self.thread_state(&thread_id)?;
                let session = {
                    let state = lock(&state_handle);
                    state.session.clone()
                };
                let command = Command::InterruptTurn {
                    thread_id: thread_id.clone(),
                    turn_id,
                };
                session
                    .validate_command(&command)
                    .map_err(|error| self.core_error(error))?;
                self.interrupt_turn(&thread_id).await
            }
            Command::ResumeSession { thread_id, .. } => {
                let _ = self.open_thread(&thread_id, Cursor::ZERO)?;
                Ok(())
            }
            Command::CloseSession { thread_id } => self.close_session(&thread_id),
            Command::SwitchModel { thread_id, model } => self.switch_model(&thread_id, model),
            Command::StartSession {
                thread_id,
                agent_id,
                model,
            } => self.start_session(&thread_id, &agent_id, model),
            Command::SteerTurn {
                thread_id,
                turn_id,
                prompt,
            } => {
                let state_handle = self.thread_state(&thread_id)?;
                let (session, control) = {
                    let state = lock(&state_handle);
                    (state.session.clone(), state.control_for(&turn_id))
                };
                let command = Command::SteerTurn {
                    thread_id: thread_id.clone(),
                    turn_id: turn_id.clone(),
                    prompt: prompt.clone(),
                };
                session
                    .validate_command(&command)
                    .map_err(|error| self.core_error(error))?;
                if let Some(control) = control {
                    let text = self.inner.redactor.redact(&prompt);
                    return self
                        .request_turn(control, |reply| TurnControl::Steer { text, reply })
                        .await;
                }
                let state_handle_clone = Arc::clone(&state_handle);
                self.append_single_event(
                    &thread_id,
                    &state_handle_clone,
                    EventPayload::TurnSteered {
                        turn_id,
                        item_id: ItemId::new(format!("steer-{}", prompt.len())),
                        text: prompt,
                    },
                    false,
                )
            }
            Command::RespondApproval {
                thread_id,
                turn_id,
                tool_call_id,
                decision,
            } => {
                let state_handle = self.thread_state(&thread_id)?;
                let (session, item_id) = {
                    let state = lock(&state_handle);
                    let session = state.session.clone();
                    let prompt_item =
                        session
                            .turns
                            .iter()
                            .rev()
                            .find(|turn| turn.id == turn_id)
                            .and_then(|turn| {
                                turn.items.iter().find_map(|item| {
                                    item.blocks.iter().any(|block| {
                                    matches!(
                                        block,
                                        Block::ApprovalPrompt {
                                            tool_call_id: id,
                                            state: core::protocol::ApprovalPromptState::Pending,
                                            ..
                                        } if id == &tool_call_id
                                    )
                                }).then(|| item.id.clone())
                                })
                            })
                            .ok_or_else(|| {
                                RuntimeError::Core(format!(
                                    "pending approval not found for tool call: {tool_call_id}"
                                ))
                            })?;
                    (session, prompt_item)
                };
                let command = Command::RespondApproval {
                    thread_id: thread_id.clone(),
                    turn_id: turn_id.clone(),
                    tool_call_id: tool_call_id.clone(),
                    decision,
                };
                session
                    .validate_command(&command)
                    .map_err(|error| self.core_error(error))?;
                let control = lock(&state_handle).control_for(&turn_id);
                if let Some(control) = control {
                    return self
                        .request_turn(control, |reply| TurnControl::Approve {
                            tool_call_id,
                            decision,
                            reply,
                        })
                        .await;
                }
                self.append_single_event(
                    &thread_id,
                    &state_handle,
                    EventPayload::ApprovalResolved {
                        turn_id,
                        item_id,
                        tool_call_id,
                        decision,
                    },
                    true,
                )
            }
            Command::RespondQuestion {
                thread_id,
                turn_id,
                question_id,
                answer,
            } => {
                let state_handle = self.thread_state(&thread_id)?;
                let (session, item_id) = {
                    let state = lock(&state_handle);
                    let session = state.session.clone();
                    let prompt_item = session
                        .turns
                        .iter()
                        .rev()
                        .find(|turn| turn.id == turn_id)
                        .and_then(|turn| {
                            turn.items.iter().find_map(|item| {
                                item.blocks
                                    .iter()
                                    .any(|block| {
                                        matches!(
                                            block,
                                            Block::QuestionPrompt {
                                                question_id: id,
                                                state: QuestionPromptState::Pending,
                                                ..
                                            } if id == &question_id
                                        )
                                    })
                                    .then(|| item.id.clone())
                            })
                        })
                        .ok_or_else(|| {
                            RuntimeError::Core(format!("pending question not found: {question_id}"))
                        })?;
                    (session, prompt_item)
                };
                let command = Command::RespondQuestion {
                    thread_id: thread_id.clone(),
                    turn_id: turn_id.clone(),
                    question_id: question_id.clone(),
                    answer: answer.clone(),
                };
                session
                    .validate_command(&command)
                    .map_err(|error| self.core_error(error))?;
                let control = lock(&state_handle).control_for(&turn_id);
                if let Some(control) = control {
                    return self
                        .request_turn(control, |reply| TurnControl::AnswerQuestion {
                            question_id,
                            answer,
                            reply,
                        })
                        .await;
                }
                let (state, answer_json) = match answer {
                    Some(map) => (
                        QuestionPromptState::Answered,
                        serde_json::to_string(&map).ok(),
                    ),
                    None => (QuestionPromptState::Cancelled, None),
                };
                self.append_single_event(
                    &thread_id,
                    &state_handle,
                    EventPayload::QuestionResolved {
                        turn_id,
                        item_id,
                        question_id,
                        state,
                        answer_json,
                    },
                    true,
                )
            }
        }
    }

    /// Starts a new turn on an idle thread, validates the command, persists
    /// the turn-start and user-message events, and spawns provider streaming.
    ///
    /// # Errors
    ///
    /// Returns a protocol validation, provider, credential, or store error.
    pub async fn start_turn(
        &self,
        thread_id: &ThreadId,
        turn_id: TurnId,
        input: Vec<Block>,
    ) -> Result<(), RuntimeError> {
        self.ensure_running()?;
        let state_handle = self.thread_state(thread_id)?;
        let (agent_id, model) = {
            let state = lock(&state_handle);
            if state.deleted {
                return Err(RuntimeError::ThreadNotFound(thread_id.to_string()));
            }
            (state.session.agent_id.clone(), state.session.model.clone())
        };
        let agent = {
            let store = lock(&self.inner.store);
            store
                .get_agent(&agent_id)
                .map_err(RuntimeError::store)?
                .ok_or_else(|| RuntimeError::AgentNotFound(agent_id.to_string()))?
        };
        let stored_provider = {
            let store = lock(&self.inner.store);
            store
                .get_provider(&model.provider)
                .map_err(RuntimeError::store)?
                .ok_or_else(|| RuntimeError::ProviderNotFound(model.provider.to_string()))?
        };
        match stored_provider.instance.kind {
            ProviderKind::OpenAiCompatible => {}
            ProviderKind::OpenCode => {
                return self.start_opencode_turn(
                    thread_id,
                    turn_id,
                    input,
                    state_handle,
                    &stored_provider,
                    agent,
                );
            }
            ProviderKind::CodexAppServer => {
                return Err(RuntimeError::UnsupportedProvider(
                    model.provider.to_string(),
                ));
            }
        }
        let endpoint = stored_provider
            .instance
            .endpoint
            .clone()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| RuntimeError::MissingEndpoint(model.provider.to_string()))?;
        let key = SecretKey::for_provider(&model.provider).map_err(RuntimeError::secret)?;
        let secret = self.inner.secrets.get(&key).map_err(RuntimeError::secret)?;
        if let Some(value) = &secret {
            self.register_secret_value(value);
        }
        if secret.is_none() && !is_loopback_endpoint(&endpoint) {
            return Err(RuntimeError::MissingCredential(model.provider.to_string()));
        }
        let _holds_off_shutdown = self.admit()?;
        let begun =
            self.begin_turn(thread_id, &turn_id, input, &state_handle, None, |session| {
                ChatModelRequest::from_turns(
                    turn_id.clone(),
                    session.model.model_id.clone(),
                    &session.turns,
                    Some(agent.instructions.clone()),
                )
            })?;
        let handle = self.clone();
        let thread_for_task = thread_id.clone();
        tokio::spawn(async move {
            let _done = begun.done;
            handle
                .run_turn(TurnJob {
                    thread_id: thread_for_task,
                    turn_id,
                    state_handle,
                    request: begun.prepared,
                    endpoint,
                    api_key: secret,
                    cancel_rx: begun.cancel,
                })
                .await;
        });
        Ok(())
    }

    /// Validates and persists the start of a turn and marks it active, returning
    /// what `prepare` reads from the updated session.
    fn begin_turn<T>(
        &self,
        thread_id: &ThreadId,
        turn_id: &TurnId,
        input: Vec<Block>,
        state_handle: &ThreadStateHandle,
        control: Option<mpsc::Sender<TurnControl>>,
        prepare: impl FnOnce(&Session) -> T,
    ) -> Result<BegunTurn<T>, RuntimeError> {
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (done_tx, done_rx) = watch::channel(false);
        let command = Command::StartTurn {
            thread_id: thread_id.clone(),
            turn_id: turn_id.clone(),
            input: input.clone(),
        };
        let prepared = {
            let mut state = lock(state_handle);
            if state.deleted {
                return Err(RuntimeError::ThreadNotFound(thread_id.to_string()));
            }
            state
                .session
                .validate_command(&command)
                .map_err(|error| self.core_error(error))?;
            if state.active_turn.is_some() {
                return Err(RuntimeError::Core(
                    "thread already has an active turn".to_owned(),
                ));
            }
            let mut initial = Vec::new();
            if state.session.updated_seq.is_zero() {
                initial.push(EventPayload::SessionOpened {
                    agent_id: state.session.agent_id.clone(),
                    model: state.session.model.clone(),
                    capabilities: state.session.capabilities,
                });
            }
            initial.push(EventPayload::TurnStarted {
                turn_id: turn_id.clone(),
                model: state.session.model.clone(),
            });
            initial.push(EventPayload::ItemCompleted {
                turn_id: turn_id.clone(),
                item_id: ItemId::new(format!("{}:user", turn_id.as_str())),
                provider_item_id: None,
                kind: ItemKind::UserMessage,
                status: ItemTerminalStatus::Completed,
                blocks: input,
            });
            self.persist_payloads_locked(
                thread_id,
                &mut state,
                initial.into_iter().map(Outgoing::Raw).collect(),
                false,
            )?;
            let prepared = prepare(&state.session);
            state.active_turn = Some(ActiveTurn {
                turn_id: turn_id.clone(),
                cancel: cancel_tx,
                done: done_rx.clone(),
                control,
            });
            prepared
        };
        {
            let mut tasks = lock(&self.inner.tasks);
            tasks.retain(|receiver| !*receiver.borrow());
            tasks.push(done_rx);
        }
        Ok(BegunTurn {
            prepared,
            cancel: cancel_rx,
            done: DoneSignal { tx: Some(done_tx) },
        })
    }

    /// Sends a request to a running harness turn and waits for its answer.
    async fn request_turn(
        &self,
        control: mpsc::Sender<TurnControl>,
        request: impl FnOnce(oneshot::Sender<Result<(), String>>) -> TurnControl,
    ) -> Result<(), RuntimeError> {
        let finished =
            || RuntimeError::OpenCode("the turn finished before handling the request".to_owned());
        let (reply, answer) = oneshot::channel();
        control.send(request(reply)).await.map_err(|_| finished())?;
        match answer.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(message)) => Err(RuntimeError::OpenCode(self.inner.redactor.redact(&message))),
            Err(_) => Err(finished()),
        }
    }

    fn opencode_error(&self, error: &OpenCodeError) -> RuntimeError {
        RuntimeError::OpenCode(self.inner.redactor.redact(&error.to_string()))
    }

    /// Reads a provider's stored secret, if it has one, and registers it for
    /// redaction.
    fn stored_secret(
        &self,
        provider: &StoredProvider,
    ) -> Result<Option<SecretValue>, RuntimeError> {
        if !provider.has_credential {
            return Ok(None);
        }
        let key = SecretKey::for_provider(&provider.instance.id).map_err(RuntimeError::secret)?;
        let secret = self.inner.secrets.get(&key).map_err(RuntimeError::secret)?;
        if let Some(value) = &secret {
            self.register_secret_value(value);
        }
        Ok(secret)
    }

    /// Interrupts the active turn on a thread, signalling cancellation and
    /// awaiting orderly terminal persistence and snapshot flush.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::NoActiveTurn`] when no turn is active.
    pub async fn interrupt_turn(&self, thread_id: &ThreadId) -> Result<(), RuntimeError> {
        let state_handle = self.thread_state(thread_id)?;
        let (cancel, mut done) = {
            let state = lock(&state_handle);
            let active = state
                .active_turn
                .as_ref()
                .ok_or_else(|| RuntimeError::NoActiveTurn(thread_id.to_string()))?;
            let command = Command::InterruptTurn {
                thread_id: thread_id.clone(),
                turn_id: active.turn_id.clone(),
            };
            state
                .session
                .validate_command(&command)
                .map_err(|error| self.core_error(error))?;
            (active.cancel.clone(), active.done.clone())
        };
        let _ = cancel.send(true);
        if done.wait_for(|finished| *finished).await.is_err() {
            return Err(RuntimeError::Core(
                "active turn task ended without completion signal".to_owned(),
            ));
        }
        Ok(())
    }

    /// Cancels all active turns, flushes their pending batches and terminal
    /// snapshots, waits for background turn tasks, and closes subscriptions.
    ///
    /// Writes in flight when shutdown begins finish first; later ones fail
    /// with [`RuntimeError::Shutdown`]. Concurrent calls all wait.
    ///
    /// # Errors
    ///
    /// Shutdown currently completes cleanly and returns `Ok(())`.
    pub async fn shutdown(&self) -> Result<(), RuntimeError> {
        self.inner
            .lifecycle
            .send_modify(|lifecycle| lifecycle.shutting_down = true);
        let mut lifecycle = self.inner.lifecycle.subscribe();
        let _ = lifecycle
            .wait_for(|lifecycle| lifecycle.admitted == 0)
            .await;
        let states: Vec<ThreadStateHandle> = {
            let map = lock(&self.inner.threads);
            map.values().cloned().collect()
        };
        for state_handle in &states {
            if let Some(active) = lock(state_handle).active_turn.take() {
                let _ = active.cancel.send(true);
            }
        }
        let done_receivers = lock(&self.inner.tasks).clone();
        for mut receiver in done_receivers {
            if receiver.wait_for(|finished| *finished).await.is_err() {
                continue;
            }
        }
        self.inner.opencode.shutdown().await;
        let mut map = lock(&self.inner.threads);
        for state_handle in map.values() {
            lock(state_handle).clear_subscribers();
        }
        map.clear();
        Ok(())
    }

    fn ensure_running(&self) -> Result<(), RuntimeError> {
        if self.is_shutdown() {
            Err(RuntimeError::Shutdown)
        } else {
            Ok(())
        }
    }

    /// Admits a write that shutdown waits for until the guard drops.
    fn admit(&self) -> Result<Admission<'_>, RuntimeError> {
        let admitted = self.inner.lifecycle.send_if_modified(|lifecycle| {
            if !lifecycle.shutting_down {
                lifecycle.admitted += 1;
            }
            !lifecycle.shutting_down
        });
        if admitted {
            Ok(Admission(&self.inner.lifecycle))
        } else {
            Err(RuntimeError::Shutdown)
        }
    }

    fn register_secret_value(&self, value: &SecretValue) {
        let _ = self.inner.redactor.register(value);
    }

    fn redact_agent_spec(&self, spec: &AgentSpec) -> AgentSpec {
        AgentSpec {
            name: self.inner.redactor.redact(&spec.name),
            workspace_root: self.inner.redactor.redact(&spec.workspace_root),
            instructions: self.inner.redactor.redact(&spec.instructions),
            default_provider_id: spec.default_provider_id.clone(),
            default_model_id: spec.default_model_id.clone(),
        }
    }

    fn core_error(&self, error: CoreError) -> RuntimeError {
        RuntimeError::Core(self.inner.redactor.redact(&error.to_string()))
    }

    fn thread_state(&self, thread_id: &ThreadId) -> Result<ThreadStateHandle, RuntimeError> {
        let mut map = lock(&self.inner.threads);
        if let Some(existing) = map.get(thread_id) {
            return Ok(Arc::clone(existing));
        }
        let resume = {
            let store = lock(&self.inner.store);
            store
                .load_resume_state(thread_id, Cursor::ZERO)
                .map_err(RuntimeError::store)?
        };
        let snapshot_seq = resume.snapshot.snapshot_seq;
        let session = resume
            .snapshot
            .replay_into_session(&resume.replay_events)
            .map_err(|error| self.core_error(error))?;
        let events_since_snapshot = usize::try_from(
            resume
                .last_seq
                .as_u64()
                .saturating_sub(snapshot_seq.as_u64()),
        )
        .unwrap_or(usize::MAX);
        let state = Arc::new(Mutex::new(ThreadState {
            session,
            subscribers: Vec::new(),
            active_turn: None,
            events_since_snapshot,
            deleted: false,
        }));
        if !self.is_shutdown() {
            map.insert(thread_id.clone(), Arc::clone(&state));
        }
        Ok(state)
    }

    fn persist_payloads_locked(
        &self,
        thread_id: &ThreadId,
        state: &mut ThreadState,
        payloads: Vec<Outgoing>,
        force_snapshot: bool,
    ) -> Result<Vec<Event>, RuntimeError> {
        if state.deleted {
            return Ok(Vec::new());
        }
        let terminal = payloads
            .iter()
            .any(|outgoing| matches!(outgoing.payload(), EventPayload::TurnCompleted { .. }));
        if payloads.is_empty() && !force_snapshot && !terminal {
            return Ok(Vec::new());
        }
        let mut candidate = state.session.clone();
        let mut events = Vec::with_capacity(payloads.len());
        for outgoing in payloads {
            let seq = candidate
                .updated_seq
                .next()
                .map_err(|error| self.core_error(error.into()))?;
            let clean_payload = match outgoing {
                Outgoing::Raw(payload) => {
                    redact_event_payload(self.inner.redactor.as_ref(), &payload)
                }
                Outgoing::Streamed(payload) => payload,
            };
            let event = Event {
                seq,
                id: EventId::new(format!("ev-{}", seq.as_u64())),
                thread_id: thread_id.clone(),
                payload: clean_payload,
            };
            candidate
                .apply_event(&event)
                .map_err(|error| self.core_error(error))?;
            events.push(event);
        }
        let threshold = self.inner.config.snapshot_compaction_threshold;
        let periodic_due =
            threshold > 0 && state.events_since_snapshot.saturating_add(events.len()) >= threshold;
        let include_snapshot = force_snapshot || terminal || periodic_due;
        let snapshot = include_snapshot.then(|| candidate.snapshot());
        {
            let mut store = lock(&self.inner.store);
            store
                .append_events_batch(thread_id, &events, snapshot.as_ref())
                .map_err(RuntimeError::store)?;
            if periodic_due
                && !terminal
                && let Some(snap) = &snapshot
                && let Err(error) = store.prune_events_through(thread_id, snap.snapshot_seq)
            {
                return Err(RuntimeError::store(error));
            }
        }
        let last_seq = candidate.updated_seq;
        state.session = candidate;
        if include_snapshot {
            state.events_since_snapshot = 0;
        } else {
            state.events_since_snapshot = state.events_since_snapshot.saturating_add(events.len());
        }
        if terminal {
            state.active_turn = None;
        }
        if !events.is_empty() {
            let batch = EventBatch {
                events: events.clone(),
                last_seq,
            };
            state
                .subscribers
                .retain(|sender| sender.try_send(batch.clone()).is_ok());
        }
        Ok(events)
    }

    fn append_single_event(
        &self,
        thread_id: &ThreadId,
        state_handle: &ThreadStateHandle,
        payload: EventPayload,
        snapshot: bool,
    ) -> Result<(), RuntimeError> {
        let _admission = self.admit()?;
        let mut state = lock(state_handle);
        if state.deleted {
            return Err(RuntimeError::ThreadNotFound(thread_id.to_string()));
        }
        self.persist_payloads_locked(
            thread_id,
            &mut state,
            vec![Outgoing::Raw(payload)],
            snapshot,
        )?;
        Ok(())
    }

    fn start_session(
        &self,
        thread_id: &ThreadId,
        agent_id: &AgentId,
        model: ModelRef,
    ) -> Result<(), RuntimeError> {
        let state_handle = self.thread_state(thread_id)?;
        let capabilities = self.capabilities_for_provider(&model.provider)?;
        let payload = {
            let state = lock(&state_handle);
            if state.session.updated_seq.is_zero() {
                EventPayload::SessionOpened {
                    agent_id: agent_id.clone(),
                    model,
                    capabilities,
                }
            } else {
                EventPayload::SessionModelChanged {
                    model,
                    capabilities,
                }
            }
        };
        self.append_single_event(thread_id, &state_handle, payload, true)
    }

    fn close_session(&self, thread_id: &ThreadId) -> Result<(), RuntimeError> {
        let state_handle = self.thread_state(thread_id)?;
        {
            let state = lock(&state_handle);
            state
                .session
                .validate_command(&Command::CloseSession {
                    thread_id: thread_id.clone(),
                })
                .map_err(|error| self.core_error(error))?;
        }
        self.append_single_event(thread_id, &state_handle, EventPayload::SessionClosed, true)
    }

    fn switch_model(&self, thread_id: &ThreadId, model: ModelRef) -> Result<(), RuntimeError> {
        let state_handle = self.thread_state(thread_id)?;
        {
            let state = lock(&state_handle);
            state
                .session
                .validate_command(&Command::SwitchModel {
                    thread_id: thread_id.clone(),
                    model: model.clone(),
                })
                .map_err(|error| self.core_error(error))?;
        }
        let capabilities = self.capabilities_for_provider(&model.provider)?;
        self.append_single_event(
            thread_id,
            &state_handle,
            EventPayload::SessionModelChanged {
                model,
                capabilities,
            },
            true,
        )
    }

    fn capabilities_for_provider(
        &self,
        provider_id: &ProviderInstanceId,
    ) -> Result<Capabilities, RuntimeError> {
        let provider = {
            let store = lock(&self.inner.store);
            store
                .get_provider(provider_id)
                .map_err(RuntimeError::store)?
        };
        Ok(match provider.map(|stored| stored.instance.kind) {
            Some(ProviderKind::CodexAppServer) => Capabilities::harness_default(),
            Some(ProviderKind::OpenCode) => Capabilities::opencode_default(),
            Some(ProviderKind::OpenAiCompatible) | None => Capabilities::chat_model_default(),
        })
    }

    fn clear_active_turn_if_matches(&self, state_handle: &ThreadStateHandle, turn_id: &TurnId) {
        let mut state = lock(state_handle);
        let matches = state
            .active_turn
            .as_ref()
            .is_some_and(|active| &active.turn_id == turn_id);
        if matches {
            state.active_turn = None;
        }
    }

    async fn run_turn(self, job: TurnJob) {
        let TurnJob {
            thread_id,
            turn_id,
            state_handle,
            request,
            endpoint,
            api_key,
            cancel_rx,
        } = job;
        let (sink, mut rx) = mpsc::channel::<ReducedEvent>(MODEL_EVENT_CHANNEL_CAPACITY);
        let cancel_for_model = cancel_rx.clone();
        let chat_model = Arc::clone(&self.inner.chat_model);
        let model_handle = tokio::spawn(async move {
            let endpoint_ref = endpoint.as_str();
            let key_ref = api_key.as_ref().map(SecretValue::expose_secret);
            chat_model
                .stream_turn(endpoint_ref, request, key_ref, cancel_for_model, sink)
                .await
                .map_err(|error| error.to_string())
        });
        let mut processor = TurnProcessor::new(&self, &thread_id, &turn_id, &state_handle);
        let mut cancel_rx = cancel_rx;
        let mut terminal = false;
        let mut closed = false;
        let mut cancelled = *cancel_rx.borrow();
        let mut failure: Option<RuntimeError> = None;
        while !terminal && !cancelled && !closed {
            if *cancel_rx.borrow() {
                cancelled = true;
                break;
            }
            match next_turn_step(&mut rx, &mut cancel_rx, processor.deadline).await {
                TurnStep::Cancelled => cancelled = true,
                TurnStep::Timer => {
                    if let Err(error) = processor.flush(false) {
                        failure = Some(error);
                        break;
                    }
                }
                TurnStep::Event(Some(reduced)) => match processor.process(reduced) {
                    Ok(ProcessOutcome::Terminal) => terminal = true,
                    Ok(ProcessOutcome::Continue) => {}
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                },
                TurnStep::Event(None) => closed = true,
            }
        }
        if let Some(error) = failure {
            model_handle.abort();
            let _ = model_handle.await;
            self.clear_active_turn_if_matches(&state_handle, &turn_id);
            let _ = processor.finish_failed("model_error", error.to_string());
            return;
        }
        if cancelled && !terminal {
            model_handle.abort();
            let _ = model_handle.await;
            if processor.finish_interrupted().is_err() {
                self.clear_active_turn_if_matches(&state_handle, &turn_id);
            }
            return;
        }
        if terminal {
            model_handle.abort();
            let _ = model_handle.await;
            return;
        }
        let model_result = match model_handle.await {
            Ok(result) => result,
            Err(_) => Err("chat model task failed".to_owned()),
        };
        let message = match model_result {
            Ok(()) => "chat model ended stream without a terminal event".to_owned(),
            Err(message) => message,
        };
        if processor.finish_failed("model_error", message).is_err() {
            self.clear_active_turn_if_matches(&state_handle, &turn_id);
        }
    }
}

impl ThreadState {
    fn control_for(&self, turn_id: &TurnId) -> Option<mpsc::Sender<TurnControl>> {
        self.active_turn
            .as_ref()
            .filter(|active| &active.turn_id == turn_id)
            .and_then(|active| active.control.clone())
    }

    fn clear_subscribers(&mut self) {
        self.subscribers.clear();
    }

    fn retire(&mut self) {
        self.deleted = true;
        if let Some(active) = self.active_turn.take() {
            let _ = active.cancel.send(true);
        }
        self.clear_subscribers();
    }
}

async fn next_turn_step(
    rx: &mut mpsc::Receiver<ReducedEvent>,
    cancel: &mut watch::Receiver<bool>,
    deadline: Option<tokio::time::Instant>,
) -> TurnStep {
    let cancel_future = std::pin::pin!(wait_for_cancellation(cancel));
    let event_future = std::pin::pin!(rx.recv());
    let timer_future = std::pin::pin!(wait_for_deadline(deadline));
    let rest = std::pin::pin!(select(timer_future, event_future));
    match select(cancel_future, rest).await {
        Either::Left(((), _)) => TurnStep::Cancelled,
        Either::Right((Either::Left(((), _)), _)) => TurnStep::Timer,
        Either::Right((Either::Right((event, _)), _)) => TurnStep::Event(event),
    }
}

async fn wait_for_cancellation(cancel: &mut watch::Receiver<bool>) {
    loop {
        if *cancel.borrow() {
            return;
        }
        if cancel.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

async fn wait_for_deadline(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(instant) => tokio::time::sleep_until(instant).await,
        None => std::future::pending::<()>().await,
    }
}

fn masked_suffix(masked: &MaskedSecret) -> Option<String> {
    let suffix: String = masked
        .as_str()
        .chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .collect();
    if suffix.is_empty() {
        None
    } else {
        Some(suffix)
    }
}

pub(crate) fn is_loopback_endpoint(endpoint: &str) -> bool {
    let Some((scheme, rest)) = endpoint.split_once("://") else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return false;
    }
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let host = if let Some(stripped) = authority.strip_prefix('[') {
        match stripped.split_once(']') {
            Some((host, _)) => host,
            None => return false,
        }
    } else {
        authority.split(':').next().unwrap_or_default()
    };
    host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "::1"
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

fn redact_block(redactor: &SecretRedactor, block: &Block) -> Block {
    match block {
        Block::Text { text } => Block::Text {
            text: redactor.redact(text),
        },
        Block::Attachment {
            name,
            mime_type,
            uri,
            size_bytes,
        } => Block::Attachment {
            name: redactor.redact(name),
            mime_type: redactor.redact(mime_type),
            uri: if uri.starts_with("data:") {
                uri.clone()
            } else {
                redactor.redact(uri)
            },
            size_bytes: *size_bytes,
        },
        Block::Thinking { text, redacted } => {
            let clean = redactor.redact(text);
            let changed = clean != *text;
            Block::Thinking {
                text: clean,
                redacted: *redacted || changed,
            }
        }
        Block::ToolUse {
            tool_call_id,
            name,
            arguments_json,
            arguments_complete,
            sandbox_owner,
        } => Block::ToolUse {
            tool_call_id: ToolCallId::new(redactor.redact(tool_call_id.as_str())),
            name: redactor.redact(name),
            arguments_json: redactor.redact(arguments_json),
            arguments_complete: *arguments_complete,
            sandbox_owner: *sandbox_owner,
        },
        Block::ToolResult {
            tool_call_id,
            output,
            is_error,
            redacted,
            sandbox_owner,
        } => {
            let clean = redactor.redact(output);
            let changed = clean != *output;
            Block::ToolResult {
                tool_call_id: ToolCallId::new(redactor.redact(tool_call_id.as_str())),
                output: clean,
                is_error: *is_error,
                redacted: *redacted || changed,
                sandbox_owner: *sandbox_owner,
            }
        }
        Block::ApprovalPrompt {
            tool_call_id,
            tool_name,
            arguments_json,
            sandbox_owner,
            state,
        } => Block::ApprovalPrompt {
            tool_call_id: ToolCallId::new(redactor.redact(tool_call_id.as_str())),
            tool_name: redactor.redact(tool_name),
            arguments_json: redactor.redact(arguments_json),
            sandbox_owner: *sandbox_owner,
            state: *state,
        },
        Block::QuestionPrompt {
            question_id,
            title,
            fields,
            answer_json,
            state,
        } => Block::QuestionPrompt {
            question_id: QuestionId::new(redactor.redact(question_id.as_str())),
            title: redactor.redact(title),
            fields: redact_question_fields(redactor, fields),
            answer_json: answer_json.as_ref().map(|json| redactor.redact(json)),
            state: *state,
        },
        Block::Notice {
            kind,
            message,
            metadata_json,
        } => Block::Notice {
            kind: redactor.redact(kind),
            message: redactor.redact(message),
            metadata_json: metadata_json.as_ref().map(|json| redactor.redact(json)),
        },
        Block::RedactedOutput {
            summary,
            original_bytes,
        } => Block::RedactedOutput {
            summary: redactor.redact(summary),
            original_bytes: *original_bytes,
        },
        Block::DiffSummary {
            path,
            added_lines,
            removed_lines,
            summary,
        } => Block::DiffSummary {
            path: redactor.redact(path),
            added_lines: *added_lines,
            removed_lines: *removed_lines,
            summary: redactor.redact(summary),
        },
        Block::Error {
            code,
            message,
            recoverable,
        } => Block::Error {
            code: redactor.redact(code),
            message: redactor.redact(message),
            recoverable: *recoverable,
        },
    }
}

fn redact_core_error(redactor: &SecretRedactor, error: &CoreError) -> CoreError {
    match error {
        CoreError::Seq(error) => CoreError::Seq(*error),
        CoreError::InvalidTransition {
            entity,
            from,
            action,
        } => CoreError::InvalidTransition {
            entity: redactor.redact(entity),
            from: redactor.redact(from),
            action: redactor.redact(action),
        },
        CoreError::CapabilityUnsupported { capability } => CoreError::CapabilityUnsupported {
            capability: redactor.redact(capability),
        },
        CoreError::ThreadMismatch { expected, actual } => CoreError::ThreadMismatch {
            expected: ThreadId::new(redactor.redact(expected.as_str())),
            actual: ThreadId::new(redactor.redact(actual.as_str())),
        },
        CoreError::TurnNotFound { turn_id } => CoreError::TurnNotFound {
            turn_id: TurnId::new(redactor.redact(turn_id.as_str())),
        },
        CoreError::TurnAlreadyActive { active_turn_id } => CoreError::TurnAlreadyActive {
            active_turn_id: TurnId::new(redactor.redact(active_turn_id.as_str())),
        },
        CoreError::ItemNotFound { item_id } => CoreError::ItemNotFound {
            item_id: ItemId::new(redactor.redact(item_id.as_str())),
        },
        CoreError::ApprovalNotFound { tool_call_id } => CoreError::ApprovalNotFound {
            tool_call_id: ToolCallId::new(redactor.redact(tool_call_id.as_str())),
        },
        CoreError::QuestionNotFound { question_id } => CoreError::QuestionNotFound {
            question_id: QuestionId::new(redactor.redact(question_id.as_str())),
        },
        CoreError::InvalidInput { reason } => CoreError::InvalidInput {
            reason: truncate_utf8(&redactor.redact(reason), MAX_ERROR_DETAIL_BYTES),
        },
    }
}

fn redact_model(redactor: &SecretRedactor, model: &ModelRef) -> ModelRef {
    ModelRef {
        provider: model.provider.clone(),
        model_id: redactor.redact(&model.model_id),
    }
}

fn redact_event_payload(redactor: &SecretRedactor, payload: &EventPayload) -> EventPayload {
    match payload {
        EventPayload::SessionOpened {
            agent_id,
            model,
            capabilities,
        } => EventPayload::SessionOpened {
            agent_id: agent_id.clone(),
            model: redact_model(redactor, model),
            capabilities: *capabilities,
        },
        EventPayload::SessionModelChanged {
            model,
            capabilities,
        } => EventPayload::SessionModelChanged {
            model: redact_model(redactor, model),
            capabilities: *capabilities,
        },
        EventPayload::SessionClosed => EventPayload::SessionClosed,
        EventPayload::TurnStarted { turn_id, model } => EventPayload::TurnStarted {
            turn_id: turn_id.clone(),
            model: redact_model(redactor, model),
        },
        EventPayload::TurnSteered {
            turn_id,
            item_id,
            text,
        } => EventPayload::TurnSteered {
            turn_id: turn_id.clone(),
            item_id: item_id.clone(),
            text: redactor.redact(text),
        },
        EventPayload::TurnCompleted {
            turn_id,
            status,
            stop_reason,
            usage,
            usage_mode,
        } => EventPayload::TurnCompleted {
            turn_id: turn_id.clone(),
            status: *status,
            stop_reason: StopReason {
                kind: stop_reason.kind,
                source: stop_reason.source,
                raw: stop_reason.raw.as_ref().map(|raw| redactor.redact(raw)),
            },
            usage: *usage,
            usage_mode: *usage_mode,
        },
        EventPayload::ItemStarted {
            turn_id,
            item_id,
            provider_item_id,
            kind,
        } => EventPayload::ItemStarted {
            turn_id: turn_id.clone(),
            item_id: item_id.clone(),
            provider_item_id: provider_item_id
                .as_ref()
                .map(|value| redactor.redact(value)),
            kind: *kind,
        },
        EventPayload::BlockDelta {
            turn_id,
            item_id,
            block_index,
            delta,
        } => EventPayload::BlockDelta {
            turn_id: turn_id.clone(),
            item_id: item_id.clone(),
            block_index: *block_index,
            delta: match delta {
                BlockDelta::TextDelta { text } => BlockDelta::TextDelta {
                    text: redactor.redact(text),
                },
                BlockDelta::ThinkingDelta { text } => BlockDelta::ThinkingDelta {
                    text: redactor.redact(text),
                },
                BlockDelta::ToolArgumentsDelta {
                    tool_call_id,
                    name,
                    sandbox_owner,
                    json_fragment,
                } => BlockDelta::ToolArgumentsDelta {
                    tool_call_id: ToolCallId::new(redactor.redact(tool_call_id.as_str())),
                    name: name.as_ref().map(|value| redactor.redact(value)),
                    sandbox_owner: *sandbox_owner,
                    json_fragment: redactor.redact(json_fragment),
                },
                BlockDelta::ReplaceBlock { block } => BlockDelta::ReplaceBlock {
                    block: redact_block(redactor, block),
                },
            },
        },
        EventPayload::ItemCompleted {
            turn_id,
            item_id,
            provider_item_id,
            kind,
            status,
            blocks,
        } => EventPayload::ItemCompleted {
            turn_id: turn_id.clone(),
            item_id: item_id.clone(),
            provider_item_id: provider_item_id
                .as_ref()
                .map(|value| redactor.redact(value)),
            kind: *kind,
            status: *status,
            blocks: blocks
                .iter()
                .map(|block| redact_block(redactor, block))
                .collect(),
        },
        EventPayload::ApprovalRequested {
            turn_id,
            item_id,
            tool_call_id,
            tool_name,
            arguments_json,
            sandbox_owner,
        } => EventPayload::ApprovalRequested {
            turn_id: turn_id.clone(),
            item_id: item_id.clone(),
            tool_call_id: ToolCallId::new(redactor.redact(tool_call_id.as_str())),
            tool_name: redactor.redact(tool_name),
            arguments_json: redactor.redact(arguments_json),
            sandbox_owner: *sandbox_owner,
        },
        EventPayload::ApprovalResolved {
            turn_id,
            item_id,
            tool_call_id,
            decision,
        } => EventPayload::ApprovalResolved {
            turn_id: turn_id.clone(),
            item_id: item_id.clone(),
            tool_call_id: ToolCallId::new(redactor.redact(tool_call_id.as_str())),
            decision: *decision,
        },
        EventPayload::QuestionRequested {
            turn_id,
            item_id,
            question_id,
            title,
            fields,
        } => EventPayload::QuestionRequested {
            turn_id: turn_id.clone(),
            item_id: item_id.clone(),
            question_id: QuestionId::new(redactor.redact(question_id.as_str())),
            title: redactor.redact(title),
            fields: redact_question_fields(redactor, fields),
        },
        EventPayload::QuestionResolved {
            turn_id,
            item_id,
            question_id,
            state,
            answer_json,
        } => EventPayload::QuestionResolved {
            turn_id: turn_id.clone(),
            item_id: item_id.clone(),
            question_id: QuestionId::new(redactor.redact(question_id.as_str())),
            state: *state,
            answer_json: answer_json.as_ref().map(|json| redactor.redact(json)),
        },
        EventPayload::UsageUpdated {
            turn_id,
            usage,
            mode,
        } => EventPayload::UsageUpdated {
            turn_id: turn_id.clone(),
            usage: *usage,
            mode: *mode,
        },
        EventPayload::Error { turn_id, error } => EventPayload::Error {
            turn_id: turn_id.clone(),
            error: redact_core_error(redactor, error),
        },
    }
}

fn redact_question_fields(
    redactor: &SecretRedactor,
    fields: &[QuestionField],
) -> Vec<QuestionField> {
    fields
        .iter()
        .map(|field| QuestionField {
            key: redactor.redact(&field.key),
            title: field.title.as_ref().map(|value| redactor.redact(value)),
            description: field
                .description
                .as_ref()
                .map(|value| redactor.redact(value)),
            kind: field.kind,
            required: field.required,
            options: field
                .options
                .iter()
                .map(|option| QuestionOption {
                    value: redactor.redact(&option.value),
                    label: redactor.redact(&option.label),
                    description: option
                        .description
                        .as_ref()
                        .map(|value| redactor.redact(value)),
                })
                .collect(),
            allow_custom: field.allow_custom,
            placeholder: field
                .placeholder
                .as_ref()
                .map(|value| redactor.redact(value)),
            default_value: field.default_value.clone(),
        })
        .collect()
}

fn collect_opencode_cleanup_bindings(
    store: &Store,
    thread_id: &ThreadId,
    out: &mut Vec<(Option<String>, String)>,
) -> Result<(), RuntimeError> {
    let bindings = store
        .list_native_sessions_for_thread(thread_id)
        .map_err(RuntimeError::store)?;
    for (provider_id, native) in bindings {
        if let Some(provider) = store
            .get_provider(&provider_id)
            .map_err(RuntimeError::store)?
            && provider.instance.kind == ProviderKind::OpenCode
        {
            out.push((
                provider
                    .instance
                    .endpoint
                    .filter(|endpoint| !endpoint.is_empty()),
                native.session_id,
            ));
        }
    }
    Ok(())
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
