//! Embedded in-process runtime handle wiring the SQLite store, credential
//! store, secret redactor, and streaming `ChatModel` adapter behind the
//! canonical `core::protocol` command, event, snapshot, and cursor seam.
//!
//! `RuntimeHandle` is `Clone + Send + Sync` and owns the single-threaded
//! SQLite connection behind a mutex plus per-thread session state. Streaming
//! provider deltas are coalesced inside a bounded 16–50 ms window before they
//! are sequenced, redacted, persisted in batches, and broadcast to live
//! subscribers.

use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use core::protocol::{
    AgentId, Block, BlockDelta, Capabilities, Command, CoreError, Cursor, Event, EventId,
    EventPayload, ItemId, ItemKind, ItemTerminalStatus, ModelRef, ProviderInstance,
    ProviderInstanceId, ProviderKind, SandboxOwner, Seq, Session, Snapshot, StopReason,
    StopReasonSource, ThreadId, ToolCallId, TurnId, TurnTerminalStatus, Usage, UsageUpdateMode,
};
use core::reducers::ReducedEvent;
use futures_util::future::{Either, select};
use tokio::sync::{mpsc, watch};
use zeroize::Zeroizing;

use crate::chat_model::{ChatModel, ChatModelRequest, ModelInfo};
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
const MAX_ERROR_DETAIL_BYTES: usize = 4096;
const FIELD_SCAN_BYTES: usize = 256;

const AUTH_SCHEMES: [&str; 4] = ["apikey", "basic", "bearer", "token"];

const KEY_PREFIXES: [&str; 9] = [
    "AIza",
    "gho_",
    "ghp_",
    "ghs_",
    "github_pat_",
    "gsk_",
    "sk-",
    "xoxb-",
    "xoxp-",
];

const CREDENTIAL_FIELD_NAMES: [&str; 24] = [
    "access_token",
    "access-token",
    "accesstoken",
    "api_key",
    "api-key",
    "apikey",
    "auth_token",
    "auth-token",
    "authtoken",
    "authorization",
    "client_secret",
    "client-secret",
    "clientsecret",
    "id_token",
    "id-token",
    "idtoken",
    "passphrase",
    "password",
    "refresh_token",
    "refresh-token",
    "refreshtoken",
    "secret_key",
    "secret-key",
    "secretkey",
];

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
            .field("shutdown", &self.inner.shutdown.load(Ordering::SeqCst))
            .finish_non_exhaustive()
    }
}

struct RuntimeInner {
    store: Mutex<Store>,
    secrets: Arc<dyn SecretStore>,
    chat_model: Arc<dyn ChatModel>,
    config: RuntimeConfig,
    redactor: Arc<SecretRedactor>,
    secret_forms: Mutex<Vec<Zeroizing<String>>>,
    threads: Mutex<HashMap<ThreadId, ThreadStateHandle>>,
    tasks: Mutex<Vec<watch::Receiver<bool>>>,
    shutdown: AtomicBool,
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
    raw: Zeroizing<String>,
    emitted_raw: usize,
    emitted_redacted_len: usize,
    name: Option<String>,
    sandbox_owner: SandboxOwner,
    finalized: bool,
}

impl StreamState {
    fn new(sandbox_owner: SandboxOwner) -> Self {
        Self {
            raw: Zeroizing::new(String::new()),
            emitted_raw: 0,
            emitted_redacted_len: 0,
            name: None,
            sandbox_owner,
            finalized: false,
        }
    }

    fn next_delta(
        &mut self,
        redactor: &SecretRedactor,
        forms: &[Zeroizing<String>],
    ) -> Option<String> {
        let safe_end = if self.finalized {
            self.raw.len()
        } else {
            safe_stream_prefix_end(&self.raw, forms).max(self.emitted_raw)
        };
        if safe_end <= self.emitted_raw {
            return None;
        }
        let prefix = self.raw.get(..safe_end)?;
        let redacted = redactor.redact(prefix);
        let delta = if self.emitted_redacted_len <= redacted.len()
            && redacted.is_char_boundary(self.emitted_redacted_len)
        {
            redacted
                .get(self.emitted_redacted_len..)
                .map(str::to_owned)
                .unwrap_or_default()
        } else {
            String::new()
        };
        self.emitted_raw = safe_end;
        self.emitted_redacted_len = redacted.len();
        if delta.is_empty() { None } else { Some(delta) }
    }

    fn block_delta_payload(
        &self,
        turn_id: &TurnId,
        key: &DeltaKey,
        fragment: String,
    ) -> EventPayload {
        let delta = match &key.kind {
            DeltaKind::Text => BlockDelta::TextDelta { text: fragment },
            DeltaKind::Thinking => BlockDelta::ThinkingDelta { text: fragment },
            DeltaKind::ToolArguments(tool_call_id) => BlockDelta::ToolArgumentsDelta {
                tool_call_id: tool_call_id.clone(),
                name: self.name.clone(),
                sandbox_owner: self.sandbox_owner,
                json_fragment: fragment,
            },
        };
        EventPayload::BlockDelta {
            turn_id: turn_id.clone(),
            item_id: key.item_id.clone(),
            block_index: key.block_index,
            delta,
        }
    }
}

enum PendingEvent {
    Delta(DeltaKey),
    Payload(EventPayload),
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
    streams: HashMap<DeltaKey, StreamState>,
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
            streams: HashMap::new(),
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
                self.finalize_streams_for_item(&item_id);
                self.pending
                    .push(PendingEvent::Payload(EventPayload::ItemCompleted {
                        turn_id,
                        item_id: item_id.clone(),
                        provider_item_id,
                        kind,
                        status,
                        blocks,
                    }));
                self.flush(false)?;
                self.streams.retain(|key, _| key.item_id != item_id);
                Ok(ProcessOutcome::Continue)
            }
            other => {
                let terminal = matches!(other, EventPayload::TurnCompleted { .. });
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
        let stream = self
            .streams
            .entry(key.clone())
            .or_insert_with(|| StreamState::new(sandbox_owner));
        stream.raw.push_str(fragment);
        stream.sandbox_owner = sandbox_owner;
        if stream.name.is_none() && name.is_some() {
            stream.name = name;
        }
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

    fn finalize_streams_for_item(&mut self, item_id: &ItemId) {
        let keys: Vec<DeltaKey> = self
            .streams
            .keys()
            .filter(|key| &key.item_id == item_id)
            .cloned()
            .collect();
        for key in keys {
            if let Some(stream) = self.streams.get_mut(&key) {
                stream.finalized = true;
            }
            let already_pending = self
                .pending
                .iter()
                .any(|entry| matches!(entry, PendingEvent::Delta(existing) if existing == &key));
            if !already_pending {
                self.pending.push(PendingEvent::Delta(key));
            }
        }
    }

    fn flush(&mut self, force_snapshot: bool) -> Result<(), RuntimeError> {
        if self.pending.is_empty() && !force_snapshot {
            return Ok(());
        }
        self.deadline = None;
        let pending = std::mem::take(&mut self.pending);
        if pending.is_empty() && !force_snapshot {
            return Ok(());
        }
        let forms = lock(&self.handle.inner.secret_forms).clone();
        let mut payloads = Vec::new();
        for entry in pending {
            match entry {
                PendingEvent::Delta(key) => {
                    let Some(stream) = self.streams.get_mut(&key) else {
                        continue;
                    };
                    if let Some(fragment) =
                        stream.next_delta(self.handle.inner.redactor.as_ref(), &forms)
                    {
                        payloads.push(stream.block_delta_payload(self.turn_id, &key, fragment));
                    }
                }
                PendingEvent::Payload(payload) => payloads.push(payload),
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
        self.flush(false)?;
        self.pending
            .push(PendingEvent::Payload(EventPayload::TurnCompleted {
                turn_id: self.turn_id.clone(),
                status: TurnTerminalStatus::Interrupted,
                stop_reason: StopReason::local_interrupted(Some("local_interrupt".to_owned())),
                usage: Usage::default(),
                usage_mode: UsageUpdateMode::Cumulative,
            }));
        self.flush(true)
    }

    fn finish_failed(&mut self, message: String) -> Result<(), RuntimeError> {
        self.flush(false)?;
        self.pending
            .push(PendingEvent::Payload(EventPayload::Error {
                turn_id: Some(self.turn_id.clone()),
                error: CoreError::InvalidInput { reason: message },
            }));
        self.pending
            .push(PendingEvent::Payload(EventPayload::TurnCompleted {
                turn_id: self.turn_id.clone(),
                status: TurnTerminalStatus::Failed,
                stop_reason: StopReason::error(
                    StopReasonSource::Local,
                    Some("model_error".to_owned()),
                ),
                usage: Usage::default(),
                usage_mode: UsageUpdateMode::Cumulative,
            }));
        self.flush(true)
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
        Self {
            inner: Arc::new(RuntimeInner {
                store: Mutex::new(store),
                secrets,
                chat_model,
                config: config.validated(),
                redactor: Arc::new(SecretRedactor::new()),
                secret_forms: Mutex::new(Vec::new()),
                threads: Mutex::new(HashMap::new()),
                tasks: Mutex::new(Vec::new()),
                shutdown: AtomicBool::new(false),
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
        self.inner.shutdown.load(Ordering::SeqCst)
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
        self.ensure_running()?;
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
        self.ensure_running()?;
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
        self.ensure_running()?;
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
        self.ensure_running()?;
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
        self.ensure_running()?;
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
        self.ensure_running()?;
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
        self.ensure_running()?;
        let handles: Vec<ThreadStateHandle> = {
            let mut map = lock(&self.inner.threads);
            let keys: Vec<ThreadId> = {
                let mut matched = Vec::new();
                for (thread_id, handle) in map.iter() {
                    let state = lock(handle);
                    if &state.session.agent_id == id {
                        matched.push(thread_id.clone());
                    }
                }
                matched
            };
            keys.into_iter()
                .filter_map(|thread_id| map.remove(&thread_id))
                .collect()
        };
        for handle in handles {
            let mut state = lock(&handle);
            state.deleted = true;
            if let Some(active) = state.active_turn.take() {
                let _ = active.cancel.send(true);
            }
            state.clear_subscribers();
        }
        let mut store = lock(&self.inner.store);
        store.delete_agent(id).map_err(RuntimeError::store)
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
        self.ensure_running()?;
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
        self.ensure_running()?;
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
        self.ensure_running()?;
        let handle = {
            let mut map = lock(&self.inner.threads);
            map.remove(id)
        };
        if let Some(handle) = handle {
            let mut state = lock(&handle);
            state.deleted = true;
            if let Some(active) = state.active_turn.take() {
                let _ = active.cancel.send(true);
            }
            state.clear_subscribers();
        }
        let mut store = lock(&self.inner.store);
        store.delete_thread(id).map_err(RuntimeError::store)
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

    /// Lists models for a provider instance, reading any API key from the
    /// credential store at call time. Loopback endpoints may omit a key.
    ///
    /// # Errors
    ///
    /// Returns a provider, credential, or redacted chat model error.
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
        if stored.instance.kind != ProviderKind::OpenAiCompatible {
            return Err(RuntimeError::UnsupportedProvider(provider_id.to_string()));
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
                let session = {
                    let state = lock(&state_handle);
                    state.session.clone()
                };
                let command = Command::SteerTurn {
                    thread_id: thread_id.clone(),
                    turn_id: turn_id.clone(),
                    prompt: prompt.clone(),
                };
                session
                    .validate_command(&command)
                    .map_err(|error| self.core_error(error))?;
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
        if stored_provider.instance.kind != ProviderKind::OpenAiCompatible {
            return Err(RuntimeError::UnsupportedProvider(
                model.provider.to_string(),
            ));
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
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (done_tx, done_rx) = watch::channel(false);
        let command = Command::StartTurn {
            thread_id: thread_id.clone(),
            turn_id: turn_id.clone(),
            input: input.clone(),
        };
        let request = {
            let mut state = lock(&state_handle);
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
            self.persist_payloads_locked(thread_id, &mut state, initial, false)?;
            let request = ChatModelRequest::from_turns(
                turn_id.clone(),
                state.session.model.model_id.clone(),
                &state.session.turns,
                Some(agent.instructions.clone()),
            );
            state.active_turn = Some(ActiveTurn {
                turn_id: turn_id.clone(),
                cancel: cancel_tx,
                done: done_rx.clone(),
            });
            request
        };
        {
            let mut tasks = lock(&self.inner.tasks);
            tasks.retain(|receiver| !*receiver.borrow());
            tasks.push(done_rx);
        }
        let handle = self.clone();
        let thread_for_task = thread_id.clone();
        let turn_for_task = turn_id;
        tokio::spawn(async move {
            let _done = DoneSignal { tx: Some(done_tx) };
            handle
                .run_turn(TurnJob {
                    thread_id: thread_for_task,
                    turn_id: turn_for_task,
                    state_handle,
                    request,
                    endpoint,
                    api_key: secret,
                    cancel_rx,
                })
                .await;
        });
        Ok(())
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
    /// # Errors
    ///
    /// Shutdown currently completes cleanly and returns `Ok(())`.
    pub async fn shutdown(&self) -> Result<(), RuntimeError> {
        let already_shutdown = self.inner.shutdown.swap(true, Ordering::SeqCst);
        if already_shutdown {
            return Ok(());
        }
        let states: Vec<ThreadStateHandle> = {
            let map = lock(&self.inner.threads);
            map.values().cloned().collect()
        };
        let mut done_receivers = Vec::new();
        for state_handle in states {
            let mut state = lock(&state_handle);
            let active = state.active_turn.take();
            if let Some(active) = active {
                let _ = active.cancel.send(true);
                done_receivers.push(active.done);
            }
        }
        {
            let mut tasks = lock(&self.inner.tasks);
            done_receivers.extend(tasks.drain(..));
        }
        for mut receiver in done_receivers {
            if receiver.wait_for(|finished| *finished).await.is_err() {
                continue;
            }
        }
        {
            let mut map = lock(&self.inner.threads);
            map.clear();
        }
        Ok(())
    }

    fn ensure_running(&self) -> Result<(), RuntimeError> {
        if self.inner.shutdown.load(Ordering::SeqCst) {
            Err(RuntimeError::Shutdown)
        } else {
            Ok(())
        }
    }

    fn register_secret_value(&self, value: &SecretValue) {
        let _ = self.inner.redactor.register(value);
        let forms = secret_value_forms(value);
        let mut registry = lock(&self.inner.secret_forms);
        for form in forms {
            if !registry
                .iter()
                .any(|existing| existing.as_str() == form.as_str())
            {
                registry.push(form);
            }
        }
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
        map.insert(thread_id.clone(), Arc::clone(&state));
        Ok(state)
    }

    fn persist_payloads_locked(
        &self,
        thread_id: &ThreadId,
        state: &mut ThreadState,
        payloads: Vec<EventPayload>,
        force_snapshot: bool,
    ) -> Result<Vec<Event>, RuntimeError> {
        if state.deleted {
            return Ok(Vec::new());
        }
        let terminal = payloads
            .iter()
            .any(|payload| matches!(payload, EventPayload::TurnCompleted { .. }));
        if payloads.is_empty() && !force_snapshot && !terminal {
            return Ok(Vec::new());
        }
        let mut candidate = state.session.clone();
        let mut events = Vec::with_capacity(payloads.len());
        for payload in payloads {
            let seq = candidate
                .updated_seq
                .next()
                .map_err(|error| self.core_error(error.into()))?;
            let clean_payload = redact_event_payload(self.inner.redactor.as_ref(), &payload);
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
        let mut state = lock(state_handle);
        if state.deleted {
            return Err(RuntimeError::ThreadNotFound(thread_id.to_string()));
        }
        self.persist_payloads_locked(thread_id, &mut state, vec![payload], snapshot)?;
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
            let _ = processor.finish_failed(error.to_string());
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
        if processor.finish_failed(message).is_err() {
            self.clear_active_turn_if_matches(&state_handle, &turn_id);
        }
    }
}

impl ThreadState {
    fn clear_subscribers(&mut self) {
        self.subscribers.clear();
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

fn secret_value_forms(value: &SecretValue) -> Vec<Zeroizing<String>> {
    let raw = value.expose_secret();
    let trimmed = raw.trim();
    if trimmed.len() < 4 {
        return Vec::new();
    }
    let mut forms = Vec::new();
    for form in [raw, trimmed] {
        push_unique_form(&mut forms, Zeroizing::new(form.to_owned()));
        if let Ok(quoted) = serde_json::to_string(form) {
            let quoted = Zeroizing::new(quoted);
            if quoted.len() >= 2
                && let Some(inner) = quoted.get(1..quoted.len() - 1)
            {
                push_unique_form(&mut forms, Zeroizing::new(inner.to_owned()));
            }
        }
    }
    forms
}

fn push_unique_form(forms: &mut Vec<Zeroizing<String>>, form: Zeroizing<String>) {
    if !forms
        .iter()
        .any(|existing| existing.as_str() == form.as_str())
    {
        forms.push(form);
    }
}

fn is_loopback_endpoint(endpoint: &str) -> bool {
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

fn is_word_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')
}

fn is_bearer_value_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'~' | b'+' | b'/' | b'=' | b'-')
}

fn ends_value_byte(byte: u8) -> bool {
    byte.is_ascii_whitespace()
        || matches!(
            byte,
            b'"' | b'\''
                | b'`'
                | b'\\'
                | b','
                | b';'
                | b'&'
                | b'|'
                | b'}'
                | b']'
                | b')'
                | b'<'
                | b'>'
        )
}

fn boundary_before(raw: &str, start: usize) -> bool {
    if start == 0 {
        return true;
    }
    match raw.as_bytes().get(start - 1) {
        Some(&byte) => !is_word_byte(byte),
        None => true,
    }
}

fn safe_stream_prefix_end(raw: &str, forms: &[Zeroizing<String>]) -> usize {
    let bytes = raw.as_bytes();
    let len = bytes.len();
    let mut hold = len;
    for form in forms {
        let form_bytes = form.as_bytes();
        let max_k = form_bytes.len().min(len);
        let mut k = max_k;
        while k > 0 {
            let start = len - k;
            if raw.is_char_boundary(start) && bytes.ends_with(&form_bytes[..k]) {
                if start < hold {
                    hold = start;
                }
                break;
            }
            k -= 1;
        }
    }
    hold_credential_suffixes(raw, &mut hold);
    hold_auth_suffixes(raw, &mut hold);
    hold_prefixed_key_suffixes(raw, &mut hold);
    hold_jwt_suffixes(raw, &mut hold);
    while hold > 0 && !raw.is_char_boundary(hold) {
        hold -= 1;
    }
    hold
}

fn hold_auth_suffixes(raw: &str, hold: &mut usize) {
    let bytes = raw.as_bytes();
    let len = bytes.len();
    for scheme in AUTH_SCHEMES {
        let scheme_bytes = scheme.as_bytes();
        let max_k = scheme_bytes.len().min(len);
        let mut k = max_k;
        while k > 0 {
            let start = len - k;
            if raw.is_char_boundary(start)
                && boundary_before(raw, start)
                && bytes[start..].eq_ignore_ascii_case(&scheme_bytes[..k])
            {
                if start < *hold {
                    *hold = start;
                }
                break;
            }
            k -= 1;
        }
    }
    let scan_start = len.saturating_sub(FIELD_SCAN_BYTES);
    let mut pos = scan_start;
    let word = b"bearer";
    while pos + word.len() <= len {
        if bytes[pos..pos + word.len()].eq_ignore_ascii_case(word)
            && raw.is_char_boundary(pos)
            && boundary_before(raw, pos)
        {
            let mut after = pos + word.len();
            while matches!(bytes.get(after), Some(b' ' | b'\t')) {
                after += 1;
            }
            if bytes
                .get(after..)
                .is_some_and(|rest| rest.iter().all(|&byte| is_bearer_value_byte(byte)))
            {
                if pos < *hold {
                    *hold = pos;
                }
                break;
            }
        }
        pos += 1;
    }
}

fn hold_prefixed_key_suffixes(raw: &str, hold: &mut usize) {
    let bytes = raw.as_bytes();
    let len = bytes.len();
    for prefix in KEY_PREFIXES {
        let prefix_bytes = prefix.as_bytes();
        let max_k = prefix_bytes.len().min(len);
        let mut k = max_k;
        while k > 0 {
            let start = len - k;
            if raw.is_char_boundary(start)
                && boundary_before(raw, start)
                && bytes.get(start..) == Some(&prefix_bytes[..k])
            {
                if start < *hold {
                    *hold = start;
                }
                break;
            }
            k -= 1;
        }
        let scan_start = len.saturating_sub(FIELD_SCAN_BYTES);
        let mut pos = scan_start;
        while pos + prefix_bytes.len() <= len {
            if raw.is_char_boundary(pos)
                && boundary_before(raw, pos)
                && bytes.get(pos..pos + prefix_bytes.len()) == Some(prefix_bytes)
            {
                let after = pos + prefix_bytes.len();
                if bytes
                    .get(after..)
                    .is_some_and(|rest| rest.iter().all(|&byte| is_token_byte(byte)))
                {
                    if pos < *hold {
                        *hold = pos;
                    }
                    break;
                }
            }
            pos += 1;
        }
    }
}

fn hold_jwt_suffixes(raw: &str, hold: &mut usize) {
    let bytes = raw.as_bytes();
    let len = bytes.len();
    let marker = b"eyJ";
    let max_k = marker.len().min(len);
    let mut k = max_k;
    while k > 0 {
        let start = len - k;
        if raw.is_char_boundary(start)
            && boundary_before(raw, start)
            && bytes.get(start..) == Some(&marker[..k])
        {
            if start < *hold {
                *hold = start;
            }
            break;
        }
        k -= 1;
    }
    let scan_start = len.saturating_sub(FIELD_SCAN_BYTES);
    let mut pos = scan_start;
    while pos + marker.len() <= len {
        if raw.is_char_boundary(pos)
            && boundary_before(raw, pos)
            && bytes.get(pos..pos + marker.len()) == Some(marker)
        {
            let after = pos + marker.len();
            if bytes
                .get(after..)
                .is_some_and(|rest| rest.iter().all(|&byte| is_token_byte(byte) || byte == b'.'))
            {
                if pos < *hold {
                    *hold = pos;
                }
                break;
            }
        }
        pos += 1;
    }
}

fn normalized_field_name(value: &str) -> String {
    value
        .chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .map(|character| character.to_ascii_lowercase())
        .collect()
}

fn hold_credential_suffixes(raw: &str, hold: &mut usize) {
    let bytes = raw.as_bytes();
    let len = bytes.len();
    let scan_start = len.saturating_sub(FIELD_SCAN_BYTES);
    let canonical: Vec<String> = CREDENTIAL_FIELD_NAMES
        .iter()
        .map(|name| normalized_field_name(name))
        .collect();
    let mut start = scan_start;
    while start < len {
        if !raw.is_char_boundary(start) {
            start += 1;
            continue;
        }
        if !boundary_before(raw, start) {
            start += 1;
            continue;
        }
        let tail = &raw[start..];
        let tail_bytes = tail.as_bytes();
        let partial_name = tail_bytes
            .iter()
            .all(|&byte| is_word_byte(byte) || byte == b'-');
        if partial_name && !tail.is_empty() {
            let normalized = normalized_field_name(tail);
            if !normalized.is_empty()
                && canonical
                    .iter()
                    .any(|name| name.starts_with(normalized.as_str()))
            {
                if start < *hold {
                    *hold = start;
                }
                return;
            }
        }
        for field_name in CREDENTIAL_FIELD_NAMES {
            let field_bytes = field_name.as_bytes();
            if tail_bytes.len() >= field_bytes.len()
                && tail_bytes[..field_bytes.len()].eq_ignore_ascii_case(field_bytes)
                && field_assignment_open(&tail[field_bytes.len()..])
            {
                if start < *hold {
                    *hold = start;
                }
                return;
            }
        }
        start += 1;
    }
}

enum FieldQuote {
    Normal(u8),
    EscapedDouble,
}

fn field_assignment_open(rest: &str) -> bool {
    let bytes = rest.as_bytes();
    let mut pos = 0;
    skip_layout_bytes(bytes, &mut pos);
    if bytes.get(pos) == Some(&b'>') {
        pos += 1;
    }
    skip_layout_bytes(bytes, &mut pos);
    match bytes.get(pos) {
        Some(b':' | b'=') => pos += 1,
        None => return true,
        _ => return false,
    }
    if bytes.get(pos) == Some(&b'>') {
        pos += 1;
    }
    skip_layout_bytes(bytes, &mut pos);
    if bytes
        .get(pos..)
        .is_some_and(|slice| slice.starts_with(b"Some("))
    {
        pos += 5;
    }
    skip_blanks(bytes, &mut pos);
    let quote = match (bytes.get(pos), bytes.get(pos + 1)) {
        (Some(b'\\'), Some(b'"')) => {
            pos += 2;
            Some(FieldQuote::EscapedDouble)
        }
        (Some(b'"'), _) => {
            pos += 1;
            Some(FieldQuote::Normal(b'"'))
        }
        (Some(b'\''), _) => {
            pos += 1;
            Some(FieldQuote::Normal(b'\''))
        }
        _ => None,
    };
    let mut value_start = pos;
    for scheme in AUTH_SCHEMES {
        let scheme_bytes = scheme.as_bytes();
        let matches_scheme = bytes.get(value_start..).is_some_and(|slice| {
            slice.len() > scheme_bytes.len()
                && slice[..scheme_bytes.len()].eq_ignore_ascii_case(scheme_bytes)
                && matches!(slice.get(scheme_bytes.len()), Some(b' ' | b'\t'))
        });
        if matches_scheme {
            let mut updated = value_start + scheme_bytes.len();
            skip_blanks(bytes, &mut updated);
            value_start = updated;
            break;
        }
    }
    if value_start >= bytes.len() {
        return true;
    }
    match quote {
        Some(FieldQuote::Normal(delimiter)) => {
            let mut cursor = value_start;
            while cursor < bytes.len() {
                let byte = bytes[cursor];
                if byte == b'\\' && cursor + 1 < bytes.len() {
                    cursor += 2;
                    continue;
                }
                if byte == delimiter {
                    return false;
                }
                cursor += 1;
            }
            true
        }
        Some(FieldQuote::EscapedDouble) => {
            let mut cursor = value_start;
            while cursor + 1 < bytes.len() {
                if bytes[cursor] == b'\\' && bytes[cursor + 1] == b'"' {
                    return false;
                }
                if bytes[cursor] == b'\\' {
                    cursor += 2;
                } else {
                    cursor += 1;
                }
            }
            true
        }
        None => !bytes[value_start..]
            .iter()
            .any(|&byte| ends_value_byte(byte)),
    }
}

fn skip_blanks(bytes: &[u8], pos: &mut usize) {
    while matches!(bytes.get(*pos), Some(b' ' | b'\t')) {
        *pos += 1;
    }
}

fn skip_layout_bytes(bytes: &[u8], pos: &mut usize) {
    loop {
        match (bytes.get(*pos), bytes.get(*pos + 1)) {
            (Some(byte), _) if byte.is_ascii_whitespace() => *pos += 1,
            (Some(b'\\'), Some(b'n' | b'r' | b't')) => *pos += 2,
            _ => return,
        }
    }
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

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
