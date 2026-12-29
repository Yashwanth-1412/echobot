//! SQLite persistence for providers, agents, threads, snapshots, and events.
//!
//! The store deliberately persists only non-secret metadata and sanitized thread
//! content. Raw API keys, tokens, and passwords are never accepted or stored
//! here; provider rows keep only credential presence and an optional four
//! character display suffix. Writes are batched in explicit transactions at
//! turn, item, or snapshot boundaries so streaming token deltas never issue
//! per-token SQLite writes.
//!
//! `Store` owns a single `rusqlite::Connection`, which is `Send` but not `Sync`.
//! Callers such as `RuntimeHandle` must keep one owner behind a mutex or a
//! dedicated database worker thread.

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use core::protocol::{
    AgentId, Capabilities, Cursor, Event, EventId, EventPayload, ItemKind, ItemStatus, ModelRef,
    ProviderInstance, ProviderInstanceId, ProviderKind, Seq, SeqEntry, SeqError, Session,
    SessionStatus, Snapshot, ThreadId, Turn, TurnStatus,
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

const SCHEMA_VERSION: i64 = 3;

const MIGRATIONS: [(i64, &str); 3] = [(1, SCHEMA_V1_SQL), (2, SCHEMA_V2_SQL), (3, SCHEMA_V3_SQL)];

const SCHEMA_V3_SQL: &str = "
ALTER TABLE native_sessions ADD COLUMN parent_session_id TEXT;
ALTER TABLE native_sessions ADD COLUMN last_message_id TEXT;
ALTER TABLE native_sessions ADD COLUMN mcp_servers_json TEXT;
ALTER TABLE native_sessions ADD COLUMN server_version TEXT;
";

const SCHEMA_V2_SQL: &str = "
CREATE TABLE native_sessions (
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
    provider_id TEXT NOT NULL REFERENCES provider_instances(id) ON DELETE CASCADE,
    session_id TEXT NOT NULL,
    workspace_root TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (thread_id, provider_id)
) STRICT;

CREATE INDEX idx_native_sessions_provider_id ON native_sessions(provider_id);
";

const SCHEMA_V1_SQL: &str = "
CREATE TABLE provider_instances (
    id TEXT PRIMARY KEY NOT NULL,
    kind TEXT NOT NULL,
    display_name TEXT NOT NULL,
    endpoint TEXT,
    has_credential INTEGER NOT NULL DEFAULT 0 CHECK (has_credential IN (0, 1)),
    masked_last4 TEXT CHECK (masked_last4 IS NULL OR length(masked_last4) <= 4)
) STRICT;

CREATE TABLE agents (
    id TEXT PRIMARY KEY NOT NULL,
    name TEXT NOT NULL,
    workspace_root TEXT NOT NULL,
    instructions TEXT NOT NULL,
    default_provider_id TEXT REFERENCES provider_instances(id) ON DELETE SET NULL,
    default_model_id TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
) STRICT;

CREATE TABLE threads (
    id TEXT PRIMARY KEY NOT NULL,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    title TEXT NOT NULL,
    provider_id TEXT NOT NULL,
    model_id TEXT NOT NULL,
    status TEXT NOT NULL,
    last_seq INTEGER NOT NULL CHECK (last_seq >= 0),
    snapshot_seq INTEGER NOT NULL CHECK (snapshot_seq >= 0),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
) STRICT;

CREATE INDEX idx_threads_agent_id ON threads(agent_id);

CREATE TABLE thread_events (
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
    seq INTEGER NOT NULL CHECK (seq > 0),
    event_id TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (thread_id, seq),
    UNIQUE (thread_id, event_id)
) STRICT;

CREATE TABLE thread_snapshots (
    thread_id TEXT PRIMARY KEY NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
    snapshot_seq INTEGER NOT NULL CHECK (snapshot_seq >= 0),
    session_json TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL
) STRICT;

CREATE TABLE turns (
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
    turn_id TEXT NOT NULL,
    model_provider_id TEXT NOT NULL,
    model_id TEXT NOT NULL,
    status TEXT NOT NULL,
    usage_input_count INTEGER NOT NULL CHECK (usage_input_count >= 0),
    usage_output_count INTEGER NOT NULL CHECK (usage_output_count >= 0),
    usage_cached_input_count INTEGER NOT NULL CHECK (usage_cached_input_count >= 0),
    usage_reasoning_count INTEGER NOT NULL CHECK (usage_reasoning_count >= 0),
    usage_total_count INTEGER NOT NULL CHECK (usage_total_count >= 0),
    stop_reason_json TEXT,
    started_seq INTEGER NOT NULL CHECK (started_seq >= 0),
    completed_seq INTEGER CHECK (completed_seq IS NULL OR completed_seq >= 0),
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (thread_id, turn_id)
) STRICT;

CREATE INDEX idx_turns_thread_id ON turns(thread_id);

CREATE TABLE items (
    thread_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    provider_item_id TEXT,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    blocks_json TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (thread_id, turn_id, item_id),
    FOREIGN KEY (thread_id, turn_id) REFERENCES turns(thread_id, turn_id) ON DELETE CASCADE
) STRICT;
";

/// Errors returned by SQLite persistence operations.
#[derive(Debug)]
pub enum StoreError {
    /// Underlying SQLite error.
    Sqlite(rusqlite::Error),
    /// JSON serialization or deserialization error.
    Json(serde_json::Error),
    /// Filesystem error while preparing or securing the database file.
    Io(std::io::Error),
    /// Sequence invariant violation.
    Seq(SeqError),
    /// Database schema version is newer than this binary supports.
    UnsupportedSchemaVersion {
        /// Version found in the database.
        found: i64,
        /// Highest version supported by this binary.
        supported: i64,
    },
    /// Required connection pragma did not take effect.
    PragmaNotApplied {
        /// Pragma name that failed verification.
        pragma: &'static str,
    },
    /// Integer value cannot be represented in SQLite's signed 64-bit integer.
    IntegerOutOfRange {
        /// Column or field that overflowed.
        field: &'static str,
    },
    /// Stored row or snapshot failed an integrity check.
    CorruptData(String),
    /// Filesystem path rejected by storage security checks.
    InvalidPath(String),
    /// Masked credential suffix is not a safe four-character display suffix.
    InvalidMaskedLast4,
    /// System clock is set before the Unix epoch.
    ClockBeforeUnixEpoch,
    /// Agent row was not found.
    AgentNotFound(String),
    /// Agent row already exists.
    AgentAlreadyExists(String),
    /// Provider row was not found.
    ProviderNotFound(String),
    /// Thread row was not found.
    ThreadNotFound(String),
    /// Thread row already exists.
    ThreadAlreadyExists(String),
    /// Event belonged to a different thread than the target batch.
    EventThreadMismatch {
        /// Target thread identifier.
        expected: String,
        /// Thread identifier carried by the event.
        actual: String,
    },
    /// Snapshot belonged to a different thread than the target batch.
    SnapshotThreadMismatch {
        /// Target thread identifier.
        expected: String,
        /// Thread identifier carried by the snapshot.
        actual: String,
    },
    /// Snapshot sequence did not match its session projection sequence.
    SnapshotSeqMismatch {
        /// Declared snapshot sequence.
        snapshot_seq: u64,
        /// Session projection sequence.
        session_seq: u64,
    },
    /// Snapshot attempted to move backwards from the persisted snapshot.
    SnapshotRegression {
        /// Previously persisted snapshot sequence.
        previous: u64,
        /// Requested snapshot sequence.
        requested: u64,
    },
    /// Snapshot sequence exceeded the highest persisted event sequence.
    SnapshotAhead {
        /// Requested snapshot sequence.
        snapshot_seq: u64,
        /// Highest assigned thread sequence.
        last_seq: u64,
    },
    /// Pruning or resume required a persisted snapshot that does not exist.
    SnapshotMissing {
        /// Thread identifier.
        thread_id: String,
        /// Requested snapshot sequence.
        requested: u64,
    },
    /// Event pruning requested beyond the persisted snapshot sequence.
    PruneBeyondSnapshot {
        /// Requested prune sequence.
        requested: u64,
        /// Persisted snapshot sequence.
        persisted: u64,
    },
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sqlite(err) => write!(f, "sqlite error: {err}"),
            Self::Json(err) => write!(f, "json error: {err}"),
            Self::Io(err) => write!(f, "i/o error: {err}"),
            Self::Seq(err) => write!(f, "sequence error: {err}"),
            Self::UnsupportedSchemaVersion { found, supported } => write!(
                f,
                "unsupported schema version {found}; this binary supports up to {supported}"
            ),
            Self::PragmaNotApplied { pragma } => {
                write!(f, "required pragma was not applied: {pragma}")
            }
            Self::IntegerOutOfRange { field } => write!(
                f,
                "value for {field} is outside the supported SQLite integer range"
            ),
            Self::CorruptData(message) => write!(f, "corrupt stored data: {message}"),
            Self::InvalidPath(message) => write!(f, "invalid database path: {message}"),
            Self::InvalidMaskedLast4 => write!(
                f,
                "masked credential suffix must be 1 to 4 ASCII alphanumeric characters"
            ),
            Self::ClockBeforeUnixEpoch => write!(f, "system clock is before the Unix epoch"),
            Self::AgentNotFound(id) => write!(f, "agent not found: {id}"),
            Self::AgentAlreadyExists(id) => write!(f, "agent already exists: {id}"),
            Self::ProviderNotFound(id) => write!(f, "provider not found: {id}"),
            Self::ThreadNotFound(id) => write!(f, "thread not found: {id}"),
            Self::ThreadAlreadyExists(id) => write!(f, "thread already exists: {id}"),
            Self::EventThreadMismatch { expected, actual } => {
                write!(
                    f,
                    "event thread mismatch: expected {expected}, got {actual}"
                )
            }
            Self::SnapshotThreadMismatch { expected, actual } => {
                write!(
                    f,
                    "snapshot thread mismatch: expected {expected}, got {actual}"
                )
            }
            Self::SnapshotSeqMismatch {
                snapshot_seq,
                session_seq,
            } => write!(
                f,
                "snapshot seq {snapshot_seq} does not match session updated seq {session_seq}"
            ),
            Self::SnapshotRegression {
                previous,
                requested,
            } => write!(
                f,
                "snapshot seq regression: persisted {previous}, requested {requested}"
            ),
            Self::SnapshotAhead {
                snapshot_seq,
                last_seq,
            } => write!(
                f,
                "snapshot seq {snapshot_seq} exceeds thread last_seq {last_seq}"
            ),
            Self::SnapshotMissing {
                thread_id,
                requested,
            } => write!(
                f,
                "no persisted snapshot for thread {thread_id} covering requested seq {requested}"
            ),
            Self::PruneBeyondSnapshot {
                requested,
                persisted,
            } => write!(
                f,
                "cannot prune through seq {requested}: persisted snapshot is at seq {persisted}"
            ),
        }
    }
}

impl std::error::Error for StoreError {}

impl From<rusqlite::Error> for StoreError {
    fn from(value: rusqlite::Error) -> Self {
        Self::Sqlite(value)
    }
}

impl From<serde_json::Error> for StoreError {
    fn from(value: serde_json::Error) -> Self {
        Self::Json(value)
    }
}

impl From<std::io::Error> for StoreError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<SeqError> for StoreError {
    fn from(value: SeqError) -> Self {
        Self::Seq(value)
    }
}

/// Provider metadata row stored without any raw secret material.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredProvider {
    /// Provider identity and endpoint metadata.
    pub instance: ProviderInstance,
    /// Whether a credential is stored outside SQLite for this provider.
    pub has_credential: bool,
    /// Optional masked display suffix (at most four characters).
    pub masked_last4: Option<String>,
}

/// Named local agent profile persisted in SQLite.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Agent {
    /// Stable agent identifier.
    pub id: AgentId,
    /// Human-readable agent name.
    pub name: String,
    /// Canonical workspace root path string.
    pub workspace_root: String,
    /// System instructions applied to threads owned by this agent.
    pub instructions: String,
    /// Optional default provider instance identifier.
    pub default_provider_id: Option<ProviderInstanceId>,
    /// Optional default model identifier.
    pub default_model_id: Option<String>,
    /// Creation timestamp in milliseconds since the Unix epoch.
    pub created_at_ms: i64,
    /// Last update timestamp in milliseconds since the Unix epoch.
    pub updated_at_ms: i64,
}

/// Mutable fields supplied when creating or updating an [`Agent`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentSpec {
    /// Human-readable agent name.
    pub name: String,
    /// Canonical workspace root path string.
    pub workspace_root: String,
    /// System instructions applied to threads owned by this agent.
    pub instructions: String,
    /// Optional default provider instance identifier.
    pub default_provider_id: Option<ProviderInstanceId>,
    /// Optional default model identifier.
    pub default_model_id: Option<String>,
}

/// Persistent thread metadata row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadRecord {
    /// Stable thread identifier.
    pub id: ThreadId,
    /// Owning agent identifier.
    pub agent_id: AgentId,
    /// Display title.
    pub title: String,
    /// Currently selected model.
    pub model: ModelRef,
    /// Persisted session lifecycle status.
    pub status: SessionStatus,
    /// Highest assigned event sequence number.
    pub last_seq: Seq,
    /// Sequence number of the latest persisted snapshot.
    pub snapshot_seq: Seq,
    /// Creation timestamp in milliseconds since the Unix epoch.
    pub created_at_ms: i64,
    /// Last update timestamp in milliseconds since the Unix epoch.
    pub updated_at_ms: i64,
}

/// A harness-owned session bound to one thread and provider.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeSession {
    /// Session identifier assigned by the harness.
    pub session_id: String,
    /// Workspace root the session was created for.
    pub workspace_root: String,
    /// Prior native session identifier when this session replaced a forked one.
    pub parent_session_id: Option<String>,
    /// Latest known native message identifier for fork/revert/resume.
    pub last_message_id: Option<String>,
    /// Non-secret MCP server names registered on the session.
    pub mcp_servers: Vec<String>,
    /// Verified server version string (for example `2.6.7`).
    pub server_version: Option<String>,
}

impl NativeSession {
    /// Creates a minimal native session binding with empty optional metadata.
    #[must_use]
    pub fn new(session_id: impl Into<String>, workspace_root: impl Into<String>) -> Self {
        Self {
            session_id: session_id.into(),
            workspace_root: workspace_root.into(),
            parent_session_id: None,
            last_message_id: None,
            mcp_servers: Vec::new(),
            server_version: None,
        }
    }
}

/// Counts returned by a batched event append transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchAppendResult {
    /// Number of newly persisted events.
    pub appended_count: usize,
    /// Number of duplicate events skipped by idempotent `EventId` matching.
    pub deduplicated_count: usize,
    /// Highest assigned sequence number after the transaction.
    pub last_seq: Seq,
}

/// Replay payload returned when resuming a thread from a client cursor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeState {
    /// Latest persisted snapshot or an initial session snapshot at `Seq::ZERO`.
    pub snapshot: Snapshot,
    /// Contiguous, validated events strictly after the effective floor.
    pub replay_events: Vec<Event>,
    /// Highest assigned thread sequence number.
    pub last_seq: Seq,
}

/// Structured sanitized thread export containing metadata, snapshot, and events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadExport {
    /// Thread metadata row.
    pub thread: ThreadRecord,
    /// Owning agent metadata row.
    pub agent: Agent,
    /// Latest persisted snapshot, if any.
    pub snapshot: Option<Snapshot>,
    /// Retained events ordered by ascending sequence number.
    pub events: Vec<Event>,
}

/// Single-owner SQLite persistence handle.
#[derive(Debug)]
pub struct Store {
    conn: Connection,
}

impl Store {
    /// Opens or creates a SQLite database file with hardened permissions.
    ///
    /// Symlink database paths are rejected. On Unix the parent directory is
    /// secured to `0o700` and the database file plus any `-wal`/`-shm` sidecars
    /// are secured to `0o600`. File databases use WAL journaling with
    /// `PRAGMA synchronous = FULL` because writes are already batched at
    /// checkpoint boundaries rather than per token.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        prepare_database_path(path)?;
        let mut conn = Connection::open(path)?;
        configure_connection(&conn, true)?;
        migrate(&mut conn)?;
        secure_database_files(path)?;
        Ok(Self { conn })
    }

    /// Opens an in-memory SQLite database for tests and ephemeral runtimes.
    ///
    /// WAL journaling is skipped for `:memory:` databases; foreign keys,
    /// busy timeout, and synchronous durability settings are still applied.
    pub fn open_in_memory() -> Result<Self, StoreError> {
        let mut conn = Connection::open_in_memory()?;
        configure_connection(&conn, false)?;
        migrate(&mut conn)?;
        Ok(Self { conn })
    }

    /// Inserts or updates provider metadata without accepting raw secret values.
    pub fn upsert_provider(
        &mut self,
        provider: &ProviderInstance,
        has_credential: bool,
        masked_last4: Option<&str>,
    ) -> Result<(), StoreError> {
        if let Some(suffix) = masked_last4 {
            let valid = !suffix.is_empty()
                && suffix.chars().count() <= 4
                && suffix.chars().all(|ch| ch.is_ascii_alphanumeric());
            if !valid {
                return Err(StoreError::InvalidMaskedLast4);
            }
        }
        self.conn.execute(
            "INSERT INTO provider_instances (id, kind, display_name, endpoint, has_credential, masked_last4)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(id) DO UPDATE SET
                 kind = excluded.kind,
                 display_name = excluded.display_name,
                 endpoint = excluded.endpoint,
                 has_credential = excluded.has_credential,
                 masked_last4 = excluded.masked_last4",
            params![
                provider.id.as_str(),
                provider_kind_to_db(provider.kind),
                provider.display_name,
                provider.endpoint.as_deref(),
                i64::from(has_credential),
                masked_last4,
            ],
        )?;
        Ok(())
    }

    /// Returns all stored provider metadata ordered by provider identifier.
    pub fn list_providers(&self) -> Result<Vec<StoredProvider>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, kind, display_name, endpoint, has_credential, masked_last4
             FROM provider_instances ORDER BY id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(RawProviderRow {
                id: row.get(0)?,
                kind: row.get(1)?,
                display_name: row.get(2)?,
                endpoint: row.get(3)?,
                has_credential: row.get(4)?,
                masked_last4: row.get(5)?,
            })
        })?;
        let mut providers = Vec::new();
        for row in rows {
            providers.push(convert_provider_row(row?)?);
        }
        Ok(providers)
    }

    /// Returns one stored provider metadata row, if present.
    pub fn get_provider(
        &self,
        id: &ProviderInstanceId,
    ) -> Result<Option<StoredProvider>, StoreError> {
        let row = load_provider(&self.conn, id)?;
        Ok(row)
    }

    /// Deletes a provider metadata row, returning whether a row was removed.
    pub fn delete_provider(&mut self, id: &ProviderInstanceId) -> Result<bool, StoreError> {
        let deleted = self.conn.execute(
            "DELETE FROM provider_instances WHERE id = ?1",
            params![id.as_str()],
        )?;
        Ok(deleted > 0)
    }

    /// Creates an agent profile row.
    pub fn create_agent(&mut self, id: &AgentId, spec: &AgentSpec) -> Result<Agent, StoreError> {
        if self.get_agent(id)?.is_some() {
            return Err(StoreError::AgentAlreadyExists(id.to_string()));
        }
        if let Some(provider_id) = &spec.default_provider_id
            && self.get_provider(provider_id)?.is_none()
        {
            return Err(StoreError::ProviderNotFound(provider_id.to_string()));
        }
        let now = now_ms()?;
        self.conn.execute(
            "INSERT INTO agents (
                id, name, workspace_root, instructions, default_provider_id,
                default_model_id, created_at_ms, updated_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                id.as_str(),
                spec.name.as_str(),
                spec.workspace_root.as_str(),
                spec.instructions.as_str(),
                spec.default_provider_id
                    .as_ref()
                    .map(ProviderInstanceId::as_str),
                spec.default_model_id.as_deref(),
                now,
                now,
            ],
        )?;
        Ok(Agent {
            id: id.clone(),
            name: spec.name.clone(),
            workspace_root: spec.workspace_root.clone(),
            instructions: spec.instructions.clone(),
            default_provider_id: spec.default_provider_id.clone(),
            default_model_id: spec.default_model_id.clone(),
            created_at_ms: now,
            updated_at_ms: now,
        })
    }

    /// Updates an existing agent profile row and returns the updated record.
    pub fn update_agent(&mut self, id: &AgentId, spec: &AgentSpec) -> Result<Agent, StoreError> {
        let existing = self
            .get_agent(id)?
            .ok_or_else(|| StoreError::AgentNotFound(id.to_string()))?;
        if let Some(provider_id) = &spec.default_provider_id
            && self.get_provider(provider_id)?.is_none()
        {
            return Err(StoreError::ProviderNotFound(provider_id.to_string()));
        }
        let now = now_ms()?;
        self.conn.execute(
            "UPDATE agents SET
                name = ?1,
                workspace_root = ?2,
                instructions = ?3,
                default_provider_id = ?4,
                default_model_id = ?5,
                updated_at_ms = ?6
             WHERE id = ?7",
            params![
                spec.name.as_str(),
                spec.workspace_root.as_str(),
                spec.instructions.as_str(),
                spec.default_provider_id
                    .as_ref()
                    .map(ProviderInstanceId::as_str),
                spec.default_model_id.as_deref(),
                now,
                id.as_str(),
            ],
        )?;
        Ok(Agent {
            id: existing.id,
            name: spec.name.clone(),
            workspace_root: spec.workspace_root.clone(),
            instructions: spec.instructions.clone(),
            default_provider_id: spec.default_provider_id.clone(),
            default_model_id: spec.default_model_id.clone(),
            created_at_ms: existing.created_at_ms,
            updated_at_ms: now,
        })
    }

    /// Returns one agent profile, if present.
    pub fn get_agent(&self, id: &AgentId) -> Result<Option<Agent>, StoreError> {
        load_agent(&self.conn, id)
    }

    /// Returns all agent profiles ordered by creation time then identifier.
    pub fn list_agents(&self) -> Result<Vec<Agent>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, name, workspace_root, instructions, default_provider_id,
                    default_model_id, created_at_ms, updated_at_ms
             FROM agents ORDER BY created_at_ms ASC, id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(RawAgentRow {
                id: row.get(0)?,
                name: row.get(1)?,
                workspace_root: row.get(2)?,
                instructions: row.get(3)?,
                default_provider_id: row.get(4)?,
                default_model_id: row.get(5)?,
                created_at_ms: row.get(6)?,
                updated_at_ms: row.get(7)?,
            })
        })?;
        let mut agents = Vec::new();
        for row in rows {
            agents.push(convert_agent_row(row?));
        }
        Ok(agents)
    }

    /// Deletes an agent and cascades through all owned threads and child rows.
    pub fn delete_agent(&mut self, id: &AgentId) -> Result<bool, StoreError> {
        let deleted = self
            .conn
            .execute("DELETE FROM agents WHERE id = ?1", params![id.as_str()])?;
        Ok(deleted > 0)
    }

    /// Creates a persistent thread row bound to an agent and initial model.
    pub fn create_thread(
        &mut self,
        id: &ThreadId,
        agent_id: &AgentId,
        title: &str,
        model: &ModelRef,
    ) -> Result<ThreadRecord, StoreError> {
        if self.get_agent(agent_id)?.is_none() {
            return Err(StoreError::AgentNotFound(agent_id.to_string()));
        }
        if self.get_thread(id)?.is_some() {
            return Err(StoreError::ThreadAlreadyExists(id.to_string()));
        }
        let now = now_ms()?;
        let zero = seq_to_sql(Seq::ZERO, "threads.last_seq")?;
        self.conn.execute(
            "INSERT INTO threads (
                id, agent_id, title, provider_id, model_id, status,
                last_seq, snapshot_seq, created_at_ms, updated_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                id.as_str(),
                agent_id.as_str(),
                title,
                model.provider.as_str(),
                model.model_id.as_str(),
                session_status_to_db(SessionStatus::Idle),
                zero,
                zero,
                now,
                now,
            ],
        )?;
        Ok(ThreadRecord {
            id: id.clone(),
            agent_id: agent_id.clone(),
            title: title.to_owned(),
            model: model.clone(),
            status: SessionStatus::Idle,
            last_seq: Seq::ZERO,
            snapshot_seq: Seq::ZERO,
            created_at_ms: now,
            updated_at_ms: now,
        })
    }

    /// Returns one thread metadata row, if present.
    pub fn get_thread(&self, id: &ThreadId) -> Result<Option<ThreadRecord>, StoreError> {
        load_thread(&self.conn, id)
    }

    /// Returns all threads owned by an agent, most recently updated first.
    pub fn list_threads_for_agent(
        &self,
        agent_id: &AgentId,
    ) -> Result<Vec<ThreadRecord>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, agent_id, title, provider_id, model_id, status,
                    last_seq, snapshot_seq, created_at_ms, updated_at_ms
             FROM threads WHERE agent_id = ?1
             ORDER BY updated_at_ms DESC, created_at_ms DESC, id ASC",
        )?;
        let rows = stmt.query_map(params![agent_id.as_str()], raw_thread_row)?;
        let mut threads = Vec::new();
        for row in rows {
            threads.push(convert_thread_row(row?)?);
        }
        Ok(threads)
    }

    /// Updates a thread's display title.
    pub fn update_thread_title(
        &mut self,
        id: &ThreadId,
        title: &str,
    ) -> Result<ThreadRecord, StoreError> {
        let existing = self
            .get_thread(id)?
            .ok_or_else(|| StoreError::ThreadNotFound(id.to_string()))?;
        let now = now_ms()?;
        self.conn.execute(
            "UPDATE threads SET title = ?1, updated_at_ms = ?2 WHERE id = ?3",
            params![title, now, id.as_str()],
        )?;
        Ok(ThreadRecord {
            title: title.to_owned(),
            updated_at_ms: now,
            ..existing
        })
    }

    /// Deletes a thread and cascades through all events, snapshots, turns, and items.
    pub fn delete_thread(&mut self, id: &ThreadId) -> Result<bool, StoreError> {
        let deleted = self
            .conn
            .execute("DELETE FROM threads WHERE id = ?1", params![id.as_str()])?;
        Ok(deleted > 0)
    }

    /// Returns the native harness session bound to a thread on a provider.
    pub fn native_session(
        &self,
        thread_id: &ThreadId,
        provider_id: &ProviderInstanceId,
    ) -> Result<Option<NativeSession>, StoreError> {
        let row = self
            .conn
            .query_row(
                "SELECT session_id, workspace_root, parent_session_id, last_message_id,
                        mcp_servers_json, server_version
                 FROM native_sessions
                 WHERE thread_id = ?1 AND provider_id = ?2",
                params![thread_id.as_str(), provider_id.as_str()],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, Option<String>>(4)?,
                        row.get::<_, Option<String>>(5)?,
                    ))
                },
            )
            .optional()?;
        match row {
            Some((
                session_id,
                workspace_root,
                parent_session_id,
                last_message_id,
                mcp_servers_json,
                server_version,
            )) => {
                let mcp_servers = match mcp_servers_json {
                    Some(raw) if !raw.is_empty() => serde_json::from_str(&raw)?,
                    _ => Vec::new(),
                };
                Ok(Some(NativeSession {
                    session_id,
                    workspace_root,
                    parent_session_id,
                    last_message_id,
                    mcp_servers,
                    server_version,
                }))
            }
            None => Ok(None),
        }
    }

    /// Lists every native session binding attached to a thread.
    pub fn list_native_sessions_for_thread(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Vec<(ProviderInstanceId, NativeSession)>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT provider_id, session_id, workspace_root, parent_session_id,
                    last_message_id, mcp_servers_json, server_version
             FROM native_sessions
             WHERE thread_id = ?1",
        )?;
        let rows = stmt.query_map(params![thread_id.as_str()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<String>>(6)?,
            ))
        })?;
        let mut bindings = Vec::new();
        for row in rows {
            let (
                provider_id,
                session_id,
                workspace_root,
                parent_session_id,
                last_message_id,
                mcp_servers_json,
                server_version,
            ) = row?;
            let mcp_servers = match mcp_servers_json {
                Some(raw) if !raw.is_empty() => serde_json::from_str(&raw)?,
                _ => Vec::new(),
            };
            bindings.push((
                ProviderInstanceId::new(provider_id),
                NativeSession {
                    session_id,
                    workspace_root,
                    parent_session_id,
                    last_message_id,
                    mcp_servers,
                    server_version,
                },
            ));
        }
        Ok(bindings)
    }

    /// Lists every native session binding attached to a provider.
    pub fn list_native_sessions_for_provider(
        &self,
        provider_id: &ProviderInstanceId,
    ) -> Result<Vec<(ThreadId, NativeSession)>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT thread_id, session_id, workspace_root, parent_session_id,
                    last_message_id, mcp_servers_json, server_version
             FROM native_sessions
             WHERE provider_id = ?1",
        )?;
        let rows = stmt.query_map(params![provider_id.as_str()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<String>>(6)?,
            ))
        })?;
        let mut bindings = Vec::new();
        for row in rows {
            let (
                thread_id,
                session_id,
                workspace_root,
                parent_session_id,
                last_message_id,
                mcp_servers_json,
                server_version,
            ) = row?;
            let mcp_servers = match mcp_servers_json {
                Some(raw) if !raw.is_empty() => serde_json::from_str(&raw)?,
                _ => Vec::new(),
            };
            bindings.push((
                ThreadId::new(thread_id),
                NativeSession {
                    session_id,
                    workspace_root,
                    parent_session_id,
                    last_message_id,
                    mcp_servers,
                    server_version,
                },
            ));
        }
        Ok(bindings)
    }

    /// Binds a native harness session to a thread on a provider, replacing any
    /// previous binding. Deleting the thread or provider removes it.
    pub fn set_native_session(
        &mut self,
        thread_id: &ThreadId,
        provider_id: &ProviderInstanceId,
        session: &NativeSession,
    ) -> Result<(), StoreError> {
        let mcp_servers_json = if session.mcp_servers.is_empty() {
            None
        } else {
            Some(serde_json::to_string(&session.mcp_servers)?)
        };
        self.conn.execute(
            "INSERT INTO native_sessions (
                thread_id, provider_id, session_id, workspace_root,
                parent_session_id, last_message_id, mcp_servers_json, server_version,
                updated_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(thread_id, provider_id) DO UPDATE SET
                 session_id = excluded.session_id,
                 workspace_root = excluded.workspace_root,
                 parent_session_id = excluded.parent_session_id,
                 last_message_id = excluded.last_message_id,
                 mcp_servers_json = excluded.mcp_servers_json,
                 server_version = excluded.server_version,
                 updated_at_ms = excluded.updated_at_ms",
            params![
                thread_id.as_str(),
                provider_id.as_str(),
                session.session_id,
                session.workspace_root,
                session.parent_session_id,
                session.last_message_id,
                mcp_servers_json,
                session.server_version,
                now_ms()?
            ],
        )?;
        Ok(())
    }

    /// Persists a batch of events and an optional snapshot in one transaction.
    ///
    /// New events must carry strictly contiguous sequence numbers beginning at
    /// the persisted `last_seq + 1`. Duplicate `EventId` values are skipped
    /// idempotently without advancing `last_seq`. Any sequence gap, regression,
    /// thread mismatch, snapshot regression, or integer overflow rolls back the
    /// entire transaction.
    pub fn append_events_batch(
        &mut self,
        thread_id: &ThreadId,
        events: &[Event],
        updated_snapshot: Option<&Snapshot>,
    ) -> Result<BatchAppendResult, StoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let thread = load_thread(&tx, thread_id)?
            .ok_or_else(|| StoreError::ThreadNotFound(thread_id.to_string()))?;
        let now = now_ms()?;
        let mut current_last_seq = thread.last_seq;
        let mut appended_count = 0usize;
        let mut deduplicated_count = 0usize;

        for event in events {
            if event.thread_id != *thread_id {
                return Err(StoreError::EventThreadMismatch {
                    expected: thread_id.to_string(),
                    actual: event.thread_id.to_string(),
                });
            }
            let existing_seq: Option<i64> = tx
                .query_row(
                    "SELECT seq FROM thread_events WHERE thread_id = ?1 AND event_id = ?2",
                    params![thread_id.as_str(), event.id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if existing_seq.is_some() {
                deduplicated_count += 1;
                continue;
            }
            let event_seq_sql = seq_to_sql(event.seq, "thread_events.seq")?;
            if event.seq <= current_last_seq {
                return Err(StoreError::Seq(SeqError::NonMonotonicSeq {
                    expected_after: current_last_seq,
                    actual: event.seq,
                }));
            }
            let expected = current_last_seq.next()?;
            if event.seq != expected {
                return Err(StoreError::Seq(SeqError::SeqGap {
                    expected,
                    actual: event.seq,
                }));
            }
            let payload_json = serde_json::to_string(&event.payload)?;
            tx.execute(
                "INSERT INTO thread_events (
                    thread_id, seq, event_id, payload_json, created_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    thread_id.as_str(),
                    event_seq_sql,
                    event.id.as_str(),
                    payload_json.as_str(),
                    now,
                ],
            )?;
            current_last_seq = event.seq;
            appended_count += 1;
        }

        if let Some(snapshot) = updated_snapshot {
            validate_snapshot_for_batch(thread_id, &thread, snapshot, current_last_seq)?;
            let snapshot_seq_sql =
                seq_to_sql(snapshot.snapshot_seq, "thread_snapshots.snapshot_seq")?;
            let session_json = serde_json::to_string(&snapshot.session)?;
            tx.execute(
                "INSERT INTO thread_snapshots (
                    thread_id, snapshot_seq, session_json, updated_at_ms
                 ) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(thread_id) DO UPDATE SET
                    snapshot_seq = excluded.snapshot_seq,
                    session_json = excluded.session_json,
                    updated_at_ms = excluded.updated_at_ms",
                params![
                    thread_id.as_str(),
                    snapshot_seq_sql,
                    session_json.as_str(),
                    now,
                ],
            )?;
            sync_turns_and_items(&tx, thread_id, &snapshot.session.turns, now)?;
            let last_seq_sql = seq_to_sql(current_last_seq, "threads.last_seq")?;
            tx.execute(
                "UPDATE threads SET
                    last_seq = ?1,
                    snapshot_seq = ?2,
                    status = ?3,
                    updated_at_ms = ?4
                 WHERE id = ?5",
                params![
                    last_seq_sql,
                    snapshot_seq_sql,
                    session_status_to_db(snapshot.session.status),
                    now,
                    thread_id.as_str(),
                ],
            )?;
        } else if appended_count > 0 {
            let last_seq_sql = seq_to_sql(current_last_seq, "threads.last_seq")?;
            tx.execute(
                "UPDATE threads SET last_seq = ?1, updated_at_ms = ?2 WHERE id = ?3",
                params![last_seq_sql, now, thread_id.as_str()],
            )?;
        }

        tx.commit()?;
        Ok(BatchAppendResult {
            appended_count,
            deduplicated_count,
            last_seq: current_last_seq,
        })
    }

    /// Loads the latest snapshot and validated replay tail for a client cursor.
    ///
    /// Replayed events are the persisted rows strictly after
    /// `max(snapshot.snapshot_seq, client_cursor.last_seq())`, validated for
    /// strict ordering, contiguous sequence numbers, and duplicate `EventId`s.
    pub fn load_resume_state(
        &self,
        thread_id: &ThreadId,
        client_cursor: Cursor,
    ) -> Result<ResumeState, StoreError> {
        let thread = load_thread(&self.conn, thread_id)?
            .ok_or_else(|| StoreError::ThreadNotFound(thread_id.to_string()))?;
        let snapshot = match load_snapshot(&self.conn, thread_id)? {
            Some(snapshot) => snapshot,
            None => {
                let capabilities = self.provider_capabilities(&thread.model.provider)?;
                let session = Session::new(
                    thread_id.clone(),
                    thread.agent_id.clone(),
                    thread.model.clone(),
                    capabilities,
                );
                Snapshot::new(session)
            }
        };
        let floor = client_cursor.effective_floor(snapshot.snapshot_seq);
        let floor_sql = seq_to_sql(floor, "replay.floor_seq")?;
        let mut stmt = self.conn.prepare(
            "SELECT seq, event_id, payload_json FROM thread_events
             WHERE thread_id = ?1 AND seq > ?2 ORDER BY seq ASC",
        )?;
        let rows = stmt.query_map(params![thread_id.as_str(), floor_sql], |row| {
            Ok(RawEventRow {
                seq: row.get(0)?,
                event_id: row.get(1)?,
                payload_json: row.get(2)?,
            })
        })?;
        let mut entries: Vec<SeqEntry<EventId, Event>> = Vec::new();
        for row in rows {
            let event = convert_event_row(thread_id, row?)?;
            entries.push(SeqEntry {
                seq: event.seq,
                event_id: event.id.clone(),
                payload: event,
            });
        }
        let filtered =
            core::seq::filter_replay_slice(&entries, snapshot.snapshot_seq, client_cursor)?;
        let mut replay_events = Vec::with_capacity(filtered.len());
        for entry in filtered {
            if entry.payload.seq > thread.last_seq {
                return Err(StoreError::CorruptData(format!(
                    "thread event seq {} exceeds threads.last_seq {}",
                    entry.payload.seq, thread.last_seq
                )));
            }
            replay_events.push(entry.payload.clone());
        }
        Ok(ResumeState {
            snapshot,
            replay_events,
            last_seq: thread.last_seq,
        })
    }

    /// Prunes persisted events at or below `snapshot_seq` once covered by a snapshot.
    ///
    /// Fails closed when no snapshot exists or the requested sequence exceeds
    /// the persisted snapshot sequence.
    pub fn prune_events_through(
        &mut self,
        thread_id: &ThreadId,
        snapshot_seq: Seq,
    ) -> Result<usize, StoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        load_thread(&tx, thread_id)?
            .ok_or_else(|| StoreError::ThreadNotFound(thread_id.to_string()))?;
        let requested_sql = seq_to_sql(snapshot_seq, "prune.snapshot_seq")?;
        let persisted_sql: Option<i64> = tx
            .query_row(
                "SELECT snapshot_seq FROM thread_snapshots WHERE thread_id = ?1",
                params![thread_id.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        let Some(persisted_sql) = persisted_sql else {
            return Err(StoreError::SnapshotMissing {
                thread_id: thread_id.to_string(),
                requested: snapshot_seq.as_u64(),
            });
        };
        let persisted_snapshot_seq = seq_from_sql(persisted_sql, "thread_snapshots.snapshot_seq")?;
        if snapshot_seq > persisted_snapshot_seq {
            return Err(StoreError::PruneBeyondSnapshot {
                requested: snapshot_seq.as_u64(),
                persisted: persisted_snapshot_seq.as_u64(),
            });
        }
        let deleted = tx.execute(
            "DELETE FROM thread_events WHERE thread_id = ?1 AND seq <= ?2",
            params![thread_id.as_str(), requested_sql],
        )?;
        tx.commit()?;
        Ok(deleted)
    }

    /// Exports thread metadata, snapshot, and retained events without secrets.
    pub fn export_thread(&self, thread_id: &ThreadId) -> Result<ThreadExport, StoreError> {
        let thread = load_thread(&self.conn, thread_id)?
            .ok_or_else(|| StoreError::ThreadNotFound(thread_id.to_string()))?;
        let agent = load_agent(&self.conn, &thread.agent_id)?.ok_or_else(|| {
            StoreError::CorruptData(format!(
                "agent {} missing for thread {}",
                thread.agent_id, thread_id
            ))
        })?;
        let snapshot = load_snapshot(&self.conn, thread_id)?;
        let mut stmt = self.conn.prepare(
            "SELECT seq, event_id, payload_json FROM thread_events
             WHERE thread_id = ?1 ORDER BY seq ASC",
        )?;
        let rows = stmt.query_map(params![thread_id.as_str()], |row| {
            Ok(RawEventRow {
                seq: row.get(0)?,
                event_id: row.get(1)?,
                payload_json: row.get(2)?,
            })
        })?;
        let mut events = Vec::new();
        let mut previous_seq = Seq::ZERO;
        for row in rows {
            let event = convert_event_row(thread_id, row?)?;
            if event.seq <= previous_seq {
                return Err(StoreError::CorruptData(format!(
                    "non-ascending event seq {} after {}",
                    event.seq, previous_seq
                )));
            }
            previous_seq = event.seq;
            events.push(event);
        }
        Ok(ThreadExport {
            thread,
            agent,
            snapshot,
            events,
        })
    }

    fn provider_capabilities(
        &self,
        provider_id: &ProviderInstanceId,
    ) -> Result<Capabilities, StoreError> {
        let provider = load_provider(&self.conn, provider_id)?;
        Ok(match provider.map(|stored| stored.instance.kind) {
            Some(ProviderKind::CodexAppServer) => Capabilities::harness_default(),
            Some(ProviderKind::OpenCode) => Capabilities::opencode_default(),
            Some(ProviderKind::OpenAiCompatible) | None => Capabilities::chat_model_default(),
        })
    }
}

struct RawProviderRow {
    id: String,
    kind: String,
    display_name: String,
    endpoint: Option<String>,
    has_credential: i64,
    masked_last4: Option<String>,
}

struct RawAgentRow {
    id: String,
    name: String,
    workspace_root: String,
    instructions: String,
    default_provider_id: Option<String>,
    default_model_id: Option<String>,
    created_at_ms: i64,
    updated_at_ms: i64,
}

struct RawThreadRow {
    id: String,
    agent_id: String,
    title: String,
    provider_id: String,
    model_id: String,
    status: String,
    last_seq: i64,
    snapshot_seq: i64,
    created_at_ms: i64,
    updated_at_ms: i64,
}

struct RawEventRow {
    seq: i64,
    event_id: String,
    payload_json: String,
}

fn configure_connection(conn: &Connection, persistent: bool) -> Result<(), StoreError> {
    conn.execute_batch("PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;")?;
    if persistent {
        conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;")?;
    } else {
        conn.execute_batch("PRAGMA journal_mode = MEMORY; PRAGMA synchronous = FULL;")?;
    }
    let foreign_keys: i64 = conn.query_row("PRAGMA foreign_keys", [], |row| row.get(0))?;
    if foreign_keys != 1 {
        return Err(StoreError::PragmaNotApplied {
            pragma: "foreign_keys",
        });
    }
    Ok(())
}

fn migrate(conn: &mut Connection) -> Result<(), StoreError> {
    let version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    if version > SCHEMA_VERSION {
        return Err(StoreError::UnsupportedSchemaVersion {
            found: version,
            supported: SCHEMA_VERSION,
        });
    }
    for (target, sql) in MIGRATIONS {
        if version < target {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute_batch(sql)?;
            tx.pragma_update(None, "user_version", target)?;
            tx.commit()?;
        }
    }
    Ok(())
}

fn prepare_database_path(path: &Path) -> Result<(), StoreError> {
    let existed = match std::fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() {
                return Err(StoreError::InvalidPath(format!(
                    "refusing symlink database path: {}",
                    path.display()
                )));
            }
            if !metadata.is_file() {
                return Err(StoreError::InvalidPath(format!(
                    "database path is not a regular file: {}",
                    path.display()
                )));
            }
            true
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(err) => return Err(StoreError::Io(err)),
    };

    let parent = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    std::fs::create_dir_all(parent)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let metadata = std::fs::symlink_metadata(parent)?;
        if !metadata.is_dir() {
            return Err(StoreError::InvalidPath(format!(
                "database parent is not a directory: {}",
                parent.display()
            )));
        }
        let mut permissions = metadata.permissions();
        permissions.set_mode(0o700);
        std::fs::set_permissions(parent, permissions)?;
    }

    if !existed {
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true).mode(0o600);
            let file = options.open(path)?;
            drop(file);
        }
        #[cfg(not(unix))]
        {
            let file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)?;
            drop(file);
        }
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let metadata = std::fs::symlink_metadata(path)?;
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(StoreError::InvalidPath(format!(
                "database path is not a regular file: {}",
                path.display()
            )));
        }
        let mut permissions = metadata.permissions();
        permissions.set_mode(0o600);
        std::fs::set_permissions(path, permissions)?;
    }
    Ok(())
}

fn secure_database_files(path: &Path) -> Result<(), StoreError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let candidates = [
            path.to_path_buf(),
            sidecar_path(path, "-wal"),
            sidecar_path(path, "-shm"),
        ];
        for candidate in candidates {
            match std::fs::symlink_metadata(&candidate) {
                Ok(metadata) if metadata.is_file() => {
                    let mut permissions = metadata.permissions();
                    permissions.set_mode(0o600);
                    std::fs::set_permissions(&candidate, permissions)?;
                }
                Ok(_) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(StoreError::Io(err)),
            }
        }
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn sidecar_path(path: &Path, suffix: &str) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

fn now_ms() -> Result<i64, StoreError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| StoreError::ClockBeforeUnixEpoch)?;
    i64::try_from(elapsed.as_millis()).map_err(|_| StoreError::IntegerOutOfRange {
        field: "timestamp_ms",
    })
}

fn seq_to_sql(seq: Seq, field: &'static str) -> Result<i64, StoreError> {
    i64::try_from(seq.as_u64()).map_err(|_| StoreError::IntegerOutOfRange { field })
}

fn seq_from_sql(value: i64, field: &'static str) -> Result<Seq, StoreError> {
    let raw = u64::try_from(value).map_err(|_| StoreError::IntegerOutOfRange { field })?;
    Ok(Seq::new(raw))
}

fn u64_to_sql(value: u64, field: &'static str) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError::IntegerOutOfRange { field })
}

fn provider_kind_to_db(kind: ProviderKind) -> &'static str {
    match kind {
        ProviderKind::OpenAiCompatible => "open_ai_compatible",
        ProviderKind::CodexAppServer => "codex_app_server",
        ProviderKind::OpenCode => "open_code",
    }
}

fn provider_kind_from_db(raw: &str) -> Result<ProviderKind, StoreError> {
    match raw {
        "open_ai_compatible" => Ok(ProviderKind::OpenAiCompatible),
        "codex_app_server" => Ok(ProviderKind::CodexAppServer),
        "open_code" => Ok(ProviderKind::OpenCode),
        other => Err(StoreError::CorruptData(format!(
            "unknown provider kind: {other}"
        ))),
    }
}

fn session_status_to_db(status: SessionStatus) -> &'static str {
    match status {
        SessionStatus::Idle => "idle",
        SessionStatus::Running => "running",
        SessionStatus::AwaitingApproval => "awaiting_approval",
        SessionStatus::AwaitingQuestion => "awaiting_question",
        SessionStatus::Closed => "closed",
    }
}

fn session_status_from_db(raw: &str) -> Result<SessionStatus, StoreError> {
    match raw {
        "idle" => Ok(SessionStatus::Idle),
        "running" => Ok(SessionStatus::Running),
        "awaiting_approval" => Ok(SessionStatus::AwaitingApproval),
        "awaiting_question" => Ok(SessionStatus::AwaitingQuestion),
        "closed" => Ok(SessionStatus::Closed),
        other => Err(StoreError::CorruptData(format!(
            "unknown session status: {other}"
        ))),
    }
}

fn turn_status_to_db(status: TurnStatus) -> &'static str {
    match status {
        TurnStatus::Running => "running",
        TurnStatus::AwaitingApproval => "awaiting_approval",
        TurnStatus::AwaitingQuestion => "awaiting_question",
        TurnStatus::Completed => "completed",
        TurnStatus::Interrupted => "interrupted",
        TurnStatus::Failed => "failed",
    }
}

fn item_kind_to_db(kind: ItemKind) -> &'static str {
    match kind {
        ItemKind::UserMessage => "user_message",
        ItemKind::AssistantMessage => "assistant_message",
        ItemKind::Thinking => "thinking",
        ItemKind::ToolCall => "tool_call",
        ItemKind::ToolResult => "tool_result",
        ItemKind::ApprovalPrompt => "approval_prompt",
        ItemKind::QuestionPrompt => "question_prompt",
        ItemKind::Notice => "notice",
        ItemKind::Error => "error",
    }
}

fn item_status_to_db(status: ItemStatus) -> &'static str {
    match status {
        ItemStatus::InProgress => "in_progress",
        ItemStatus::Completed => "completed",
        ItemStatus::Interrupted => "interrupted",
        ItemStatus::Failed => "failed",
    }
}

fn convert_provider_row(row: RawProviderRow) -> Result<StoredProvider, StoreError> {
    let kind = provider_kind_from_db(&row.kind)?;
    let has_credential = match row.has_credential {
        0 => false,
        1 => true,
        other => {
            return Err(StoreError::CorruptData(format!(
                "invalid has_credential flag: {other}"
            )));
        }
    };
    Ok(StoredProvider {
        instance: ProviderInstance {
            id: ProviderInstanceId::new(row.id),
            kind,
            display_name: row.display_name,
            endpoint: row.endpoint,
        },
        has_credential,
        masked_last4: row.masked_last4,
    })
}

fn convert_agent_row(row: RawAgentRow) -> Agent {
    Agent {
        id: AgentId::new(row.id),
        name: row.name,
        workspace_root: row.workspace_root,
        instructions: row.instructions,
        default_provider_id: row.default_provider_id.map(ProviderInstanceId::new),
        default_model_id: row.default_model_id,
        created_at_ms: row.created_at_ms,
        updated_at_ms: row.updated_at_ms,
    }
}

fn raw_thread_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawThreadRow> {
    Ok(RawThreadRow {
        id: row.get(0)?,
        agent_id: row.get(1)?,
        title: row.get(2)?,
        provider_id: row.get(3)?,
        model_id: row.get(4)?,
        status: row.get(5)?,
        last_seq: row.get(6)?,
        snapshot_seq: row.get(7)?,
        created_at_ms: row.get(8)?,
        updated_at_ms: row.get(9)?,
    })
}

fn convert_thread_row(row: RawThreadRow) -> Result<ThreadRecord, StoreError> {
    let last_seq = seq_from_sql(row.last_seq, "threads.last_seq")?;
    let snapshot_seq = seq_from_sql(row.snapshot_seq, "threads.snapshot_seq")?;
    if snapshot_seq > last_seq {
        return Err(StoreError::CorruptData(format!(
            "thread {} snapshot_seq {} exceeds last_seq {}",
            row.id, snapshot_seq, last_seq
        )));
    }
    Ok(ThreadRecord {
        id: ThreadId::new(row.id),
        agent_id: AgentId::new(row.agent_id),
        title: row.title,
        model: ModelRef::new(ProviderInstanceId::new(row.provider_id), row.model_id),
        status: session_status_from_db(&row.status)?,
        last_seq,
        snapshot_seq,
        created_at_ms: row.created_at_ms,
        updated_at_ms: row.updated_at_ms,
    })
}

fn convert_event_row(thread_id: &ThreadId, row: RawEventRow) -> Result<Event, StoreError> {
    let seq = seq_from_sql(row.seq, "thread_events.seq")?;
    if seq.is_zero() {
        return Err(StoreError::CorruptData(
            "thread_events.seq must be positive".to_owned(),
        ));
    }
    let payload: EventPayload = serde_json::from_str(&row.payload_json)?;
    Ok(Event {
        seq,
        id: EventId::new(row.event_id),
        thread_id: thread_id.clone(),
        payload,
    })
}

fn load_provider(
    conn: &Connection,
    id: &ProviderInstanceId,
) -> Result<Option<StoredProvider>, StoreError> {
    let row = conn
        .query_row(
            "SELECT id, kind, display_name, endpoint, has_credential, masked_last4
             FROM provider_instances WHERE id = ?1",
            params![id.as_str()],
            |row| {
                Ok(RawProviderRow {
                    id: row.get(0)?,
                    kind: row.get(1)?,
                    display_name: row.get(2)?,
                    endpoint: row.get(3)?,
                    has_credential: row.get(4)?,
                    masked_last4: row.get(5)?,
                })
            },
        )
        .optional()?;
    row.map(convert_provider_row).transpose()
}

fn load_agent(conn: &Connection, id: &AgentId) -> Result<Option<Agent>, StoreError> {
    let row = conn
        .query_row(
            "SELECT id, name, workspace_root, instructions, default_provider_id,
                    default_model_id, created_at_ms, updated_at_ms
             FROM agents WHERE id = ?1",
            params![id.as_str()],
            |row| {
                Ok(RawAgentRow {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    workspace_root: row.get(2)?,
                    instructions: row.get(3)?,
                    default_provider_id: row.get(4)?,
                    default_model_id: row.get(5)?,
                    created_at_ms: row.get(6)?,
                    updated_at_ms: row.get(7)?,
                })
            },
        )
        .optional()?;
    Ok(row.map(convert_agent_row))
}

fn load_thread(conn: &Connection, id: &ThreadId) -> Result<Option<ThreadRecord>, StoreError> {
    let row = conn
        .query_row(
            "SELECT id, agent_id, title, provider_id, model_id, status,
                    last_seq, snapshot_seq, created_at_ms, updated_at_ms
             FROM threads WHERE id = ?1",
            params![id.as_str()],
            raw_thread_row,
        )
        .optional()?;
    row.map(convert_thread_row).transpose()
}

fn load_snapshot(conn: &Connection, thread_id: &ThreadId) -> Result<Option<Snapshot>, StoreError> {
    let row: Option<(i64, String)> = conn
        .query_row(
            "SELECT snapshot_seq, session_json FROM thread_snapshots WHERE thread_id = ?1",
            params![thread_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((snapshot_seq_sql, session_json)) = row else {
        return Ok(None);
    };
    let snapshot_seq = seq_from_sql(snapshot_seq_sql, "thread_snapshots.snapshot_seq")?;
    let session: Session = serde_json::from_str(&session_json)?;
    if session.thread_id != *thread_id {
        return Err(StoreError::SnapshotThreadMismatch {
            expected: thread_id.to_string(),
            actual: session.thread_id.to_string(),
        });
    }
    if snapshot_seq != session.updated_seq {
        return Err(StoreError::SnapshotSeqMismatch {
            snapshot_seq: snapshot_seq.as_u64(),
            session_seq: session.updated_seq.as_u64(),
        });
    }
    Ok(Some(Snapshot::new(session)))
}

fn validate_snapshot_for_batch(
    thread_id: &ThreadId,
    thread: &ThreadRecord,
    snapshot: &Snapshot,
    last_seq: Seq,
) -> Result<(), StoreError> {
    if snapshot.session.thread_id != *thread_id {
        return Err(StoreError::SnapshotThreadMismatch {
            expected: thread_id.to_string(),
            actual: snapshot.session.thread_id.to_string(),
        });
    }
    if snapshot.snapshot_seq != snapshot.session.updated_seq {
        return Err(StoreError::SnapshotSeqMismatch {
            snapshot_seq: snapshot.snapshot_seq.as_u64(),
            session_seq: snapshot.session.updated_seq.as_u64(),
        });
    }
    if snapshot.snapshot_seq < thread.snapshot_seq {
        return Err(StoreError::SnapshotRegression {
            previous: thread.snapshot_seq.as_u64(),
            requested: snapshot.snapshot_seq.as_u64(),
        });
    }
    if snapshot.snapshot_seq > last_seq {
        return Err(StoreError::SnapshotAhead {
            snapshot_seq: snapshot.snapshot_seq.as_u64(),
            last_seq: last_seq.as_u64(),
        });
    }
    Ok(())
}

fn sync_turns_and_items(
    tx: &Transaction<'_>,
    thread_id: &ThreadId,
    turns: &[Turn],
    now: i64,
) -> Result<(), StoreError> {
    tx.execute(
        "DELETE FROM items WHERE thread_id = ?1",
        params![thread_id.as_str()],
    )?;
    tx.execute(
        "DELETE FROM turns WHERE thread_id = ?1",
        params![thread_id.as_str()],
    )?;
    for turn in turns {
        if turn.thread_id != *thread_id {
            return Err(StoreError::SnapshotThreadMismatch {
                expected: thread_id.to_string(),
                actual: turn.thread_id.to_string(),
            });
        }
        let stop_reason_json = match &turn.stop_reason {
            Some(reason) => Some(serde_json::to_string(reason)?),
            None => None,
        };
        let completed_seq_sql = match turn.completed_seq {
            Some(completed) => Some(seq_to_sql(completed, "turns.completed_seq")?),
            None => None,
        };
        let started_seq_sql = seq_to_sql(turn.started_seq, "turns.started_seq")?;
        let usage_input_sql = u64_to_sql(turn.usage.input_tokens, "turns.usage_input_count")?;
        let usage_output_sql = u64_to_sql(turn.usage.output_tokens, "turns.usage_output_count")?;
        let usage_cached_sql = u64_to_sql(
            turn.usage.cached_input_tokens,
            "turns.usage_cached_input_count",
        )?;
        let usage_reasoning_sql =
            u64_to_sql(turn.usage.reasoning_tokens, "turns.usage_reasoning_count")?;
        let usage_total_sql = u64_to_sql(turn.usage.total_tokens, "turns.usage_total_count")?;
        tx.execute(
            "INSERT INTO turns (
                thread_id, turn_id, model_provider_id, model_id, status,
                usage_input_count, usage_output_count, usage_cached_input_count,
                usage_reasoning_count, usage_total_count, stop_reason_json,
                started_seq, completed_seq, updated_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
            params![
                thread_id.as_str(),
                turn.id.as_str(),
                turn.model.provider.as_str(),
                turn.model.model_id.as_str(),
                turn_status_to_db(turn.status),
                usage_input_sql,
                usage_output_sql,
                usage_cached_sql,
                usage_reasoning_sql,
                usage_total_sql,
                stop_reason_json.as_deref(),
                started_seq_sql,
                completed_seq_sql,
                now,
            ],
        )?;
        for item in &turn.items {
            let blocks_json = serde_json::to_string(&item.blocks)?;
            tx.execute(
                "INSERT INTO items (
                    thread_id, turn_id, item_id, provider_item_id,
                    kind, status, blocks_json, updated_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    thread_id.as_str(),
                    turn.id.as_str(),
                    item.id.as_str(),
                    item.provider_item_id.as_deref(),
                    item_kind_to_db(item.kind),
                    item_status_to_db(item.status),
                    blocks_json.as_str(),
                    now,
                ],
            )?;
        }
    }
    Ok(())
}
