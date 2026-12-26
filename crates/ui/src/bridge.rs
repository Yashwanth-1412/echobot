//! Bridge between the GPUI foreground event loop and `app::RuntimeHandle`.
//!
//! `app::RuntimeHandle` uses Tokio tasks and timers internally for streaming
//! SSE turns and delta coalescing. `UiBridge` owns a shared Tokio runtime so
//! GPUI views can dispatch commands, list models, and unlock vaults off the
//! main UI thread without blocking frames.

use std::error::Error;
use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use app::chat_model::{OpenAiCompatChatModel, OpenAiCompatConfig};
use app::runtime::{RuntimeConfig, RuntimeError, RuntimeHandle};
use app::secrets::{
    CompositeSecretStore, EncryptedVault, KeyringSecretStore, KeyringTimeouts, SecretError,
    SecretValue,
};
use app::store::Store;
use core::protocol::{AgentId, ProviderInstanceId, ThreadId, TurnId};
use directories::ProjectDirs;

static NEXT_LOCAL_ID: AtomicU64 = AtomicU64::new(1);

/// Error returned when a bridged Tokio background task fails to join.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BridgeJoinError;

impl fmt::Display for BridgeJoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("background runtime task terminated unexpectedly")
    }
}

impl Error for BridgeJoinError {}

/// Failure opening the default persistent desktop workspace runtime.
#[derive(Debug)]
pub enum BootstrapError {
    /// Failed to construct the background Tokio runtime.
    Tokio(std::io::Error),
    /// Failed to open the SQLite store.
    Store(String),
    /// Failed to construct the HTTPS chat model adapter.
    ChatModel(String),
}

impl fmt::Display for BootstrapError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tokio(error) => write!(f, "failed to start background runtime: {error}"),
            Self::Store(message) => write!(f, "failed to open workspace database: {message}"),
            Self::ChatModel(message) => write!(f, "failed to initialize HTTP client: {message}"),
        }
    }
}

impl Error for BootstrapError {}

/// Cloneable UI bridge wrapping [`RuntimeHandle`] and a shared Tokio runtime.
#[derive(Clone)]
pub struct UiBridge {
    runtime: RuntimeHandle,
    tokio_rt: Arc<tokio::runtime::Runtime>,
    composite_secrets: Option<Arc<CompositeSecretStore>>,
    is_playground: bool,
}

impl fmt::Debug for UiBridge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UiBridge")
            .field("runtime", &self.runtime)
            .field("has_vault_controls", &self.composite_secrets.is_some())
            .field("is_playground", &self.is_playground)
            .finish()
    }
}

impl UiBridge {
    /// Wraps an existing [`RuntimeHandle`] and Tokio runtime for tests or
    /// fixture-backed playgrounds.
    #[must_use]
    pub fn from_runtime(
        runtime: RuntimeHandle,
        tokio_rt: Arc<tokio::runtime::Runtime>,
        is_playground: bool,
    ) -> Self {
        Self {
            runtime,
            tokio_rt,
            composite_secrets: None,
            is_playground,
        }
    }

    /// Opens the default local persistent desktop runtime backed by SQLite,
    /// OS keyring with encrypted vault fallback, and the OpenAI-compatible
    /// HTTPS/SSE `ChatModel` adapter.
    ///
    /// # Errors
    ///
    /// Returns [`BootstrapError`] if the Tokio runtime, SQLite database, or
    /// HTTPS client cannot be initialized.
    pub fn open_default_live() -> Result<Self, BootstrapError> {
        let tokio_rt = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .map_err(BootstrapError::Tokio)?,
        );
        let db_path = default_database_path();
        let store = match db_path {
            Some(path) => {
                Store::open(&path).map_err(|error| BootstrapError::Store(error.to_string()))?
            }
            None => {
                Store::open_in_memory().map_err(|error| BootstrapError::Store(error.to_string()))?
            }
        };
        let vault_path = EncryptedVault::default_path()
            .unwrap_or_else(|| std::env::temp_dir().join("echobot-secrets.vault"));
        let keyring = KeyringSecretStore::native(KeyringTimeouts::default());
        let vault = EncryptedVault::new(vault_path);
        let composite = Arc::new(CompositeSecretStore::new(Some(keyring), vault));
        let chat_model = OpenAiCompatChatModel::new(OpenAiCompatConfig::new())
            .map_err(|error| BootstrapError::ChatModel(error.to_string()))?;
        let runtime = RuntimeHandle::new(
            store,
            Arc::clone(&composite) as Arc<dyn app::secrets::SecretStore>,
            Arc::new(chat_model),
            RuntimeConfig::default(),
        );
        Ok(Self {
            runtime,
            tokio_rt,
            composite_secrets: Some(composite),
            is_playground: false,
        })
    }

    /// Returns the underlying embedded [`RuntimeHandle`].
    #[must_use]
    pub fn runtime(&self) -> &RuntimeHandle {
        &self.runtime
    }

    /// Returns whether this bridge runs in fixture-backed Design Playground mode.
    #[must_use]
    pub const fn is_playground(&self) -> bool {
        self.is_playground
    }

    /// Returns whether local encrypted vault unlock/create controls are backed
    /// by a [`CompositeSecretStore`].
    #[must_use]
    pub fn has_vault_controls(&self) -> bool {
        self.composite_secrets.is_some()
    }

    /// Creates the encrypted local vault on a Tokio blocking worker.
    pub fn create_vault(
        &self,
        passphrase: SecretValue,
    ) -> impl Future<Output = Result<(), SecretError>> + Send + 'static {
        let composite = self.composite_secrets.clone();
        let handle = self.tokio_rt.handle().clone();
        async move {
            let Some(composite) = composite else {
                return Err(SecretError::VaultNotFound);
            };
            handle
                .spawn_blocking(move || composite.vault().create(&passphrase))
                .await
                .map_err(|_| SecretError::KeyDerivation)?
        }
    }

    /// Unlocks the encrypted local vault on a Tokio blocking worker.
    pub fn unlock_vault(
        &self,
        passphrase: SecretValue,
    ) -> impl Future<Output = Result<(), SecretError>> + Send + 'static {
        let composite = self.composite_secrets.clone();
        let handle = self.tokio_rt.handle().clone();
        async move {
            let Some(composite) = composite else {
                return Err(SecretError::VaultNotFound);
            };
            handle
                .spawn_blocking(move || composite.vault().unlock(&passphrase))
                .await
                .map_err(|_| SecretError::KeyDerivation)?
        }
    }

    /// Locks the encrypted local vault if present.
    pub fn lock_vault(&self) {
        if let Some(composite) = &self.composite_secrets {
            composite.vault().lock();
        }
    }

    /// Spawns a future onto the owned Tokio runtime so `RuntimeHandle` async
    /// methods always run inside a Tokio reactor context.
    pub fn spawn<T, F>(
        &self,
        future: F,
    ) -> impl Future<Output = Result<T, BridgeJoinError>> + Send + 'static
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        let join = self.tokio_rt.spawn(future);
        async move { join.await.map_err(|_| BridgeJoinError) }
    }

    /// Runs a blocking closure on the Tokio blocking thread pool so keyring or
    /// SQLite I/O never stalls the GPUI UI thread.
    pub fn spawn_blocking<T, F>(
        &self,
        task: F,
    ) -> impl Future<Output = Result<T, BridgeJoinError>> + Send + 'static
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let join = self.tokio_rt.spawn_blocking(task);
        async move { join.await.map_err(|_| BridgeJoinError) }
    }

    /// Shuts down the embedded runtime cleanly.
    pub fn shutdown(&self) -> impl Future<Output = Result<(), RuntimeError>> + Send + 'static {
        let runtime = self.runtime.clone();
        let join = self.tokio_rt.spawn(async move { runtime.shutdown().await });
        async move {
            join.await
                .map_err(|_| RuntimeError::Core("runtime shutdown task failed".to_owned()))?
        }
    }
}

/// Resolves the default local SQLite database path under the user's data dir.
#[must_use]
pub fn default_database_path() -> Option<PathBuf> {
    ProjectDirs::from("dev", "echobot", "echobot")
        .map(|dirs| dirs.data_dir().join("echobot.sqlite"))
}

/// Generates a unique stable identifier with `prefix`.
#[must_use]
pub fn next_id(prefix: &str) -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis());
    let seq = NEXT_LOCAL_ID.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}-{millis}-{seq}")
}

/// Generates a fresh [`AgentId`].
#[must_use]
pub fn next_agent_id() -> AgentId {
    AgentId::new(next_id("agent"))
}

/// Generates a fresh [`ThreadId`].
#[must_use]
pub fn next_thread_id() -> ThreadId {
    ThreadId::new(next_id("thread"))
}

/// Generates a fresh [`TurnId`].
#[must_use]
pub fn next_turn_id() -> TurnId {
    TurnId::new(next_id("turn"))
}

/// Normalizes a display name into a valid [`ProviderInstanceId`] slug suitable
/// for [`app::secrets::SecretKey::for_provider`].
#[must_use]
pub fn slugify_provider_id(name: &str) -> ProviderInstanceId {
    let mut slug = String::new();
    let mut last_dash = false;
    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            last_dash = false;
        } else if !slug.is_empty() && !last_dash {
            slug.push('-');
            last_dash = true;
        }
    }
    let trimmed = slug.trim_matches('-');
    if trimmed.is_empty() {
        ProviderInstanceId::new(next_id("provider"))
    } else {
        let bounded: String = trimmed.chars().take(48).collect();
        ProviderInstanceId::new(bounded)
    }
}
