//! Credential storage for provider API keys (ADR-06).
//!
//! Secrets live in the native OS keyring when it responds, with a
//! passphrase-encrypted local vault as the fallback for headless systems. No
//! backend writes plaintext secret material to disk.
//!
//! - [`SecretValue`] is the only carrier of secret material. It is zeroized on
//!   drop, prints `[REDACTED]`, and must be exposed explicitly with
//!   [`SecretValue::expose_secret`] where it is injected.
//! - [`SecretStore`] is the storage seam, implemented by [`KeyringSecretStore`],
//!   [`EncryptedVault`], [`MemorySecretStore`], and [`CompositeSecretStore`].
//! - [`SecretRedactor`] scrubs secrets from logs, errors, and transcripts.
//!
//! Store calls block (keyring round-trips, Argon2, fsync), so async callers
//! must run them off the executor and UI callers off the main thread.
//!
//! Errors are implemented by hand because this crate's `core` dependency
//! shadows Rust's `core`, which breaks derive macros that emit `::core` paths.

pub mod keyring_store;
pub mod redactor;
pub mod vault;

pub use keyring_store::{KeyringBackend, KeyringFailure, KeyringSecretStore, KeyringTimeouts};
pub use redactor::SecretRedactor;
pub use vault::{EncryptedVault, VaultKdfParams};

use core::protocol::ProviderInstanceId;
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::io;
use std::sync::{Mutex, MutexGuard, PoisonError};
use zeroize::Zeroizing;

const REDACTED: &str = "[REDACTED]";
const MASK: &str = "••••";

/// Largest secret value, in bytes, that any store accepts.
pub const MAX_SECRET_VALUE_BYTES: usize = 8 * 1024;

fn guard<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Runtime-only secret material.
///
/// Never serializable; `Debug` and `Display` print `[REDACTED]`; the buffer is
/// zeroized on drop.
#[derive(Clone)]
pub struct SecretValue(Zeroizing<String>);

impl SecretValue {
    /// Takes ownership of secret material.
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(Zeroizing::new(value.into()))
    }

    /// Returns the plaintext, for runtime-only injection such as an HTTP
    /// `Authorization` header. Never log or persist the result.
    #[must_use]
    pub fn expose_secret(&self) -> &str {
        &self.0
    }

    /// `••••` followed by the last four characters when the secret has at least
    /// eight characters, otherwise just `••••`.
    #[must_use]
    pub fn masked_last4(&self) -> MaskedSecret {
        let length = self.0.chars().count();
        if length < 8 {
            return MaskedSecret(MASK.to_owned());
        }
        let tail: String = self.0.chars().skip(length - 4).collect();
        MaskedSecret(format!("{MASK}{tail}"))
    }

    fn check_storable(&self) -> Result<(), SecretError> {
        if self.0.is_empty() {
            return Err(SecretError::InvalidValue("secret is empty"));
        }
        if self.0.len() > MAX_SECRET_VALUE_BYTES {
            return Err(SecretError::InvalidValue("secret is longer than 8 KiB"));
        }
        if self.0.chars().any(char::is_control) {
            return Err(SecretError::InvalidValue(
                "secret contains control characters",
            ));
        }
        Ok(())
    }
}

impl From<String> for SecretValue {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl From<Zeroizing<String>> for SecretValue {
    fn from(value: Zeroizing<String>) -> Self {
        Self(value)
    }
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretValue([REDACTED])")
    }
}

impl fmt::Display for SecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED)
    }
}

/// Display-safe form of a secret, such as `••••1234`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaskedSecret(String);

impl MaskedSecret {
    /// Returns the masked text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for MaskedSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Non-secret name of a stored credential, restricted to `[A-Za-z0-9._:-]`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SecretKey(String);

impl SecretKey {
    /// Longest accepted key in bytes.
    pub const MAX_BYTES: usize = 128;

    /// Validates a key name. Errors never echo the rejected input, so a secret
    /// passed by mistake is not leaked.
    pub fn new(key: impl Into<String>) -> Result<Self, SecretError> {
        let key = key.into();
        if key.is_empty() {
            return Err(SecretError::InvalidKey("key is empty"));
        }
        if key.len() > Self::MAX_BYTES {
            return Err(SecretError::InvalidKey("key is longer than 128 bytes"));
        }
        if !key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
        {
            return Err(SecretError::InvalidKey(
                "key may only contain ASCII letters, digits, '.', '_', ':' and '-'",
            ));
        }
        Ok(Self(key))
    }

    /// The key under which a provider instance's API key is stored.
    pub fn for_provider(id: &ProviderInstanceId) -> Result<Self, SecretError> {
        Self::new(format!("provider:{id}"))
    }

    /// Returns the key name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SecretKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Typed secret-storage failure. No variant carries secret material or paths.
#[derive(Debug)]
pub enum SecretError {
    /// The key name is not allowed.
    InvalidKey(&'static str),
    /// The secret value cannot be stored.
    InvalidValue(&'static str),
    /// A new vault passphrase has fewer than eight characters.
    WeakPassphrase,
    /// The OS keyring cannot be reached.
    KeyringUnavailable,
    /// The OS keyring did not answer in time. A write or delete that had
    /// already started may still complete.
    Timeout,
    /// The OS keyring rejected the operation.
    Keyring(KeyringFailure),
    /// The vault exists but has not been unlocked.
    VaultLocked,
    /// No vault has been created yet.
    VaultNotFound,
    /// A vault already exists and will not be overwritten.
    VaultAlreadyExists,
    /// Wrong passphrase, or the vault was modified.
    VaultAuthentication,
    /// The vault file is structurally invalid.
    VaultCorrupt(&'static str),
    /// The vault was written by an unknown format version.
    UnsupportedVaultVersion(u16),
    /// Argon2 parameters fall outside the accepted range.
    KdfParamsOutOfBounds,
    /// The vault path is a symlink or is accessible to other users.
    UnsafeVaultPath(&'static str),
    /// The vault would exceed its maximum size.
    VaultFull,
    /// Argon2 key derivation failed, for example for lack of memory.
    KeyDerivation,
    /// Encryption failed.
    Encryption,
    /// The system random number generator failed.
    Rng,
    /// A filesystem operation failed.
    Io(io::Error),
}

impl fmt::Display for SecretError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidKey(reason) => write!(f, "invalid secret key: {reason}"),
            Self::InvalidValue(reason) => write!(f, "invalid secret value: {reason}"),
            Self::WeakPassphrase => f.write_str("passphrase must be at least 8 characters"),
            Self::KeyringUnavailable => f.write_str("OS keyring is unavailable"),
            Self::Timeout => f.write_str("OS keyring did not respond in time"),
            Self::Keyring(failure) => write!(f, "OS keyring operation failed: {failure}"),
            Self::VaultLocked => f.write_str("encrypted vault is locked"),
            Self::VaultNotFound => f.write_str("encrypted vault has not been created"),
            Self::VaultAlreadyExists => f.write_str("encrypted vault already exists"),
            Self::VaultAuthentication => f.write_str("wrong passphrase or tampered vault"),
            Self::VaultCorrupt(reason) => write!(f, "encrypted vault is corrupt: {reason}"),
            Self::UnsupportedVaultVersion(version) => {
                write!(f, "unsupported vault format version {version}")
            }
            Self::KdfParamsOutOfBounds => f.write_str("key derivation parameters out of bounds"),
            Self::UnsafeVaultPath(reason) => write!(f, "unsafe vault path: {reason}"),
            Self::VaultFull => f.write_str("encrypted vault is full"),
            Self::KeyDerivation => f.write_str("key derivation failed"),
            Self::Encryption => f.write_str("vault encryption failed"),
            Self::Rng => f.write_str("system random number generator failed"),
            Self::Io(error) => write!(f, "vault I/O failed: {error}"),
        }
    }
}

impl Error for SecretError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for SecretError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Which mechanism a store writes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SecretBackendKind {
    /// Native OS keyring.
    Keyring,
    /// Passphrase-encrypted local file.
    EncryptedVault,
    /// Process memory only.
    Memory,
}

/// Readiness of a store, for display in the UI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SecretStoreStatus {
    /// Backed by the OS keyring.
    KeyringReady,
    /// Backed by the encrypted vault, which is unlocked.
    VaultUnlocked,
    /// The encrypted vault needs its passphrase.
    VaultLocked,
    /// The encrypted vault must be created before secrets can be saved.
    VaultNotCreated,
    /// Held in memory and lost on exit.
    MemoryReady,
    /// Secrets cannot be read or written.
    Unavailable,
}

/// Storage seam for provider credentials.
pub trait SecretStore: Send + Sync {
    /// Creates or replaces a secret.
    fn set(&self, key: &SecretKey, value: SecretValue) -> Result<(), SecretError>;

    /// Reads a secret, or `None` when nothing is stored under `key`.
    fn get(&self, key: &SecretKey) -> Result<Option<SecretValue>, SecretError>;

    /// Removes a secret, returning `false` when nothing was stored.
    fn delete(&self, key: &SecretKey) -> Result<bool, SecretError>;

    /// Reads the display-safe form of a secret.
    fn describe_masked(&self, key: &SecretKey) -> Result<Option<MaskedSecret>, SecretError> {
        Ok(self.get(key)?.map(|value| value.masked_last4()))
    }

    /// Which mechanism currently holds the secrets.
    fn backend_kind(&self) -> SecretBackendKind;

    /// Whether the store can be used right now.
    fn status(&self) -> SecretStoreStatus;
}

/// Non-persistent store for tests and ephemeral sessions.
#[derive(Default)]
pub struct MemorySecretStore {
    entries: Mutex<BTreeMap<SecretKey, SecretValue>>,
}

impl MemorySecretStore {
    /// Creates an empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl SecretStore for MemorySecretStore {
    fn set(&self, key: &SecretKey, value: SecretValue) -> Result<(), SecretError> {
        value.check_storable()?;
        guard(&self.entries).insert(key.clone(), value);
        Ok(())
    }

    fn get(&self, key: &SecretKey) -> Result<Option<SecretValue>, SecretError> {
        Ok(guard(&self.entries).get(key).cloned())
    }

    fn delete(&self, key: &SecretKey) -> Result<bool, SecretError> {
        Ok(guard(&self.entries).remove(key).is_some())
    }

    fn backend_kind(&self) -> SecretBackendKind {
        SecretBackendKind::Memory
    }

    fn status(&self) -> SecretStoreStatus {
        SecretStoreStatus::MemoryReady
    }
}

/// OS keyring first, encrypted vault when the keyring is disabled or fails its
/// bounded probe.
///
/// The choice is made once per keyring store instance. Operation failures are
/// returned to the caller and never redirected to another backend. Entries are
/// not migrated: a secret saved in one backend is not visible through the other.
pub struct CompositeSecretStore {
    keyring: Option<KeyringSecretStore>,
    vault: EncryptedVault,
}

impl CompositeSecretStore {
    /// Passing `None` for `keyring` disables the OS keyring.
    #[must_use]
    pub fn new(keyring: Option<KeyringSecretStore>, vault: EncryptedVault) -> Self {
        Self { keyring, vault }
    }

    /// The fallback vault, for creating, unlocking and locking it.
    #[must_use]
    pub fn vault(&self) -> &EncryptedVault {
        &self.vault
    }

    /// Why an enabled keyring is not in use, or `None` when it is.
    #[must_use]
    pub fn keyring_error(&self) -> Option<SecretError> {
        self.keyring
            .as_ref()
            .and_then(|keyring| keyring.probe().err())
    }

    fn active(&self) -> &dyn SecretStore {
        match &self.keyring {
            Some(keyring) if keyring.probe().is_ok() => keyring,
            _ => &self.vault,
        }
    }
}

impl SecretStore for CompositeSecretStore {
    fn set(&self, key: &SecretKey, value: SecretValue) -> Result<(), SecretError> {
        self.active().set(key, value)
    }

    fn get(&self, key: &SecretKey) -> Result<Option<SecretValue>, SecretError> {
        self.active().get(key)
    }

    fn delete(&self, key: &SecretKey) -> Result<bool, SecretError> {
        self.active().delete(key)
    }

    fn backend_kind(&self) -> SecretBackendKind {
        self.active().backend_kind()
    }

    fn status(&self) -> SecretStoreStatus {
        self.active().status()
    }
}
