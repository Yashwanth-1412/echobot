//! Native OS keyring backend with bounded, fail-closed calls.
//!
//! The platform keyring can block indefinitely: on Linux a session bus with no
//! Secret Service provider hangs on D-Bus activation, and a locked collection
//! waits for an unlock prompt. Every call therefore runs on one dedicated
//! worker thread while the caller waits with a timeout. A blocked platform call
//! cannot be cancelled, so while one is overdue further calls fail immediately
//! instead of piling up threads, and calls that had not started are dropped.

use super::{
    SecretBackendKind, SecretError, SecretKey, SecretStore, SecretStoreStatus, SecretValue, guard,
};
use std::fmt;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::thread;
use std::time::Duration;
use zeroize::Zeroize;

const SERVICE: &str = "echobot";
/// Contains `/`, which [`SecretKey`] rejects, so it cannot collide with a real entry.
const PROBE_ACCOUNT: &str = "echobot/availability-probe";

const QUEUED: u8 = 0;
const RUNNING: u8 = 1;
const CANCELLED: u8 = 2;

/// Why a keyring call failed, stripped of any payload the platform returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyringFailure {
    /// The store is locked or access was denied or dismissed.
    NoStorageAccess,
    /// The platform service failed.
    Platform,
    /// The stored data is not a UTF-8 secret.
    Encoding,
    /// Several entries match the same key.
    Ambiguous,
    /// The secret exceeds a platform limit.
    TooLong,
    /// The platform rejected a parameter.
    Invalid,
    /// No credential store could be initialized, or it has nowhere to save.
    NoStore,
    /// Any other platform error.
    Other,
}

impl fmt::Display for KeyringFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NoStorageAccess => "storage access denied or locked",
            Self::Platform => "platform failure",
            Self::Encoding => "stored data is not a valid secret",
            Self::Ambiguous => "several entries match",
            Self::TooLong => "secret exceeds a platform limit",
            Self::Invalid => "platform rejected a parameter",
            Self::NoStore => "no credential store",
            Self::Other => "unknown failure",
        })
    }
}

/// Raw keyring operations. They run only on the keyring worker thread and may
/// block; the caller enforces timeouts.
pub trait KeyringBackend: Send + 'static {
    /// Confirms the service answers, without reading any user secret.
    fn probe(&mut self) -> Result<(), KeyringFailure>;

    /// Reads the secret for `account`, or `None` when there is no entry.
    fn read(&mut self, account: &str) -> Result<Option<SecretValue>, KeyringFailure>;

    /// Creates or replaces the secret for `account`.
    fn write(&mut self, account: &str, secret: &SecretValue) -> Result<(), KeyringFailure>;

    /// Removes the entry, returning `false` when there was none.
    fn remove(&mut self, account: &str) -> Result<bool, KeyringFailure>;
}

/// Upper bounds on how long callers wait for the keyring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyringTimeouts {
    /// Bound on the one-time availability probe.
    pub probe: Duration,
    /// Bound on each later operation, which may wait on an unlock prompt.
    pub operation: Duration,
}

impl Default for KeyringTimeouts {
    fn default() -> Self {
        Self {
            probe: Duration::from_secs(2),
            operation: Duration::from_secs(30),
        }
    }
}

/// Secret Service, macOS Keychain or Windows Credential Manager.
struct NativeBackend;

impl NativeBackend {
    fn entry(account: &str) -> Result<keyring::Entry, KeyringFailure> {
        keyring::Entry::new(SERVICE, account).map_err(classify)
    }
}

impl KeyringBackend for NativeBackend {
    fn probe(&mut self) -> Result<(), KeyringFailure> {
        require_default_collection()?;
        if keyring::Entry::store_status().is_err() {
            return Err(KeyringFailure::NoStore);
        }
        self.read(PROBE_ACCOUNT).map(drop)
    }

    fn read(&mut self, account: &str) -> Result<Option<SecretValue>, KeyringFailure> {
        match Self::entry(account)?.get_password() {
            Ok(password) => Ok(Some(SecretValue::new(password))),
            Err(keyring::Error::NoEntry) => Ok(None),
            Err(error) => Err(classify(error)),
        }
    }

    fn write(&mut self, account: &str, secret: &SecretValue) -> Result<(), KeyringFailure> {
        Self::entry(account)?
            .set_password(secret.expose_secret())
            .map_err(classify)
    }

    fn remove(&mut self, account: &str) -> Result<bool, KeyringFailure> {
        match Self::entry(account)?.delete_credential() {
            Ok(()) => Ok(true),
            Err(keyring::Error::NoEntry) => Ok(false),
            Err(error) => Err(classify(error)),
        }
    }
}

/// The Secret Service store saves only into the default collection, so a
/// service without one (common on minimal setups) could never store a secret.
#[cfg(all(
    unix,
    not(any(target_os = "macos", target_os = "ios", target_os = "android"))
))]
fn require_default_collection() -> Result<(), KeyringFailure> {
    use secret_service::{EncryptionType, blocking::SecretService};

    let service =
        SecretService::connect(EncryptionType::Plain).map_err(|_| KeyringFailure::NoStore)?;
    service
        .get_default_collection()
        .map(drop)
        .map_err(|_| KeyringFailure::NoStore)
}

#[cfg(not(all(
    unix,
    not(any(target_os = "macos", target_os = "ios", target_os = "android"))
)))]
fn require_default_collection() -> Result<(), KeyringFailure> {
    Ok(())
}

/// Reduces a platform error to its class. Some variants carry the raw secret
/// bytes, so the error itself is never kept or printed.
fn classify(error: keyring::Error) -> KeyringFailure {
    match error {
        keyring::Error::BadEncoding(mut bytes) | keyring::Error::BadDataFormat(mut bytes, _) => {
            bytes.zeroize();
            KeyringFailure::Encoding
        }
        keyring::Error::NoStorageAccess(_) => KeyringFailure::NoStorageAccess,
        keyring::Error::PlatformFailure(_) => KeyringFailure::Platform,
        keyring::Error::Ambiguous(_) => KeyringFailure::Ambiguous,
        keyring::Error::TooLong(..) => KeyringFailure::TooLong,
        keyring::Error::Invalid(..) => KeyringFailure::Invalid,
        keyring::Error::NoDefaultStore => KeyringFailure::NoStore,
        _ => KeyringFailure::Other,
    }
}

type Job = Box<dyn FnOnce(&mut dyn KeyringBackend) + Send>;

struct Queue {
    issued: u64,
    jobs: mpsc::Sender<(u64, Job)>,
}

struct Worker {
    queue: Mutex<Queue>,
    finished: Arc<AtomicU64>,
    abandoned: AtomicU64,
}

impl Worker {
    fn spawn(mut backend: Box<dyn KeyringBackend>) -> Option<Arc<Self>> {
        let (jobs, inbox) = mpsc::channel::<(u64, Job)>();
        let finished = Arc::new(AtomicU64::new(0));
        let progress = Arc::clone(&finished);
        thread::Builder::new()
            .name("echobot-keyring".to_owned())
            .spawn(move || {
                for (ticket, job) in inbox {
                    job(backend.as_mut());
                    progress.store(ticket, Ordering::SeqCst);
                }
            })
            .ok()?;
        Some(Arc::new(Self {
            queue: Mutex::new(Queue { issued: 0, jobs }),
            finished,
            abandoned: AtomicU64::new(0),
        }))
    }

    /// True while a call whose caller gave up has not yet left the worker.
    fn is_stalled(&self) -> bool {
        self.abandoned.load(Ordering::SeqCst) > self.finished.load(Ordering::SeqCst)
    }

    fn enqueue(&self, job: Job) -> Result<u64, SecretError> {
        let mut queue = guard(&self.queue);
        queue.issued += 1;
        let ticket = queue.issued;
        queue
            .jobs
            .send((ticket, job))
            .map_err(|_| SecretError::KeyringUnavailable)?;
        Ok(ticket)
    }

    fn call<T: Send + 'static>(
        &self,
        timeout: Duration,
        operation: impl FnOnce(&mut dyn KeyringBackend) -> Result<T, KeyringFailure> + Send + 'static,
    ) -> Result<T, SecretError> {
        if self.is_stalled() {
            return Err(SecretError::Timeout);
        }
        let (reply, answer) = mpsc::sync_channel(1);
        let state = Arc::new(AtomicU8::new(QUEUED));
        let claim = Arc::clone(&state);
        let ticket = self.enqueue(Box::new(move |backend| {
            if claim
                .compare_exchange(QUEUED, RUNNING, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                let _ = reply.send(operation(backend));
            }
        }))?;
        match answer.recv_timeout(timeout) {
            Ok(result) => result.map_err(SecretError::Keyring),
            Err(RecvTimeoutError::Timeout) => {
                let _ =
                    state.compare_exchange(QUEUED, CANCELLED, Ordering::SeqCst, Ordering::SeqCst);
                self.abandoned.fetch_max(ticket, Ordering::SeqCst);
                Err(SecretError::Timeout)
            }
            Err(RecvTimeoutError::Disconnected) => Err(SecretError::KeyringUnavailable),
        }
    }
}

/// One worker for the native keyring per process, so retries against a hung
/// service never add threads.
static NATIVE_WORKER: LazyLock<Option<Arc<Worker>>> =
    LazyLock::new(|| Worker::spawn(Box::new(NativeBackend)));

#[derive(Clone, Copy)]
enum Availability {
    Ready,
    TimedOut,
    Unavailable,
}

/// [`SecretStore`] over the OS keyring with bounded calls.
///
/// The availability probe runs once, on first use, and its outcome is latched
/// for the lifetime of the store.
pub struct KeyringSecretStore {
    worker: Option<Arc<Worker>>,
    timeouts: KeyringTimeouts,
    availability: OnceLock<Availability>,
}

impl KeyringSecretStore {
    /// Uses the platform keyring under the `echobot` service name.
    #[must_use]
    pub fn native(timeouts: KeyringTimeouts) -> Self {
        Self::from_worker(NATIVE_WORKER.clone(), timeouts)
    }

    /// Runs a custom backend on its own worker thread.
    #[must_use]
    pub fn with_backend(backend: impl KeyringBackend, timeouts: KeyringTimeouts) -> Self {
        Self::from_worker(Worker::spawn(Box::new(backend)), timeouts)
    }

    fn from_worker(worker: Option<Arc<Worker>>, timeouts: KeyringTimeouts) -> Self {
        Self {
            worker,
            timeouts,
            availability: OnceLock::new(),
        }
    }

    /// Checks, once and within the probe timeout, that the keyring answers.
    pub fn probe(&self) -> Result<(), SecretError> {
        let availability = self.availability.get_or_init(|| {
            match self.call(self.timeouts.probe, |backend| backend.probe()) {
                Ok(()) => Availability::Ready,
                Err(SecretError::Timeout) => Availability::TimedOut,
                Err(_) => Availability::Unavailable,
            }
        });
        match availability {
            Availability::Ready => Ok(()),
            Availability::TimedOut => Err(SecretError::Timeout),
            Availability::Unavailable => Err(SecretError::KeyringUnavailable),
        }
    }

    fn call<T: Send + 'static>(
        &self,
        timeout: Duration,
        operation: impl FnOnce(&mut dyn KeyringBackend) -> Result<T, KeyringFailure> + Send + 'static,
    ) -> Result<T, SecretError> {
        self.worker
            .as_ref()
            .ok_or(SecretError::KeyringUnavailable)?
            .call(timeout, operation)
    }

    fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut dyn KeyringBackend) -> Result<T, KeyringFailure> + Send + 'static,
    ) -> Result<T, SecretError> {
        self.probe()?;
        self.call(self.timeouts.operation, operation)
    }
}

impl SecretStore for KeyringSecretStore {
    fn set(&self, key: &SecretKey, value: SecretValue) -> Result<(), SecretError> {
        value.check_storable()?;
        let account = key.as_str().to_owned();
        self.run(move |backend| backend.write(&account, &value))
    }

    fn get(&self, key: &SecretKey) -> Result<Option<SecretValue>, SecretError> {
        let account = key.as_str().to_owned();
        self.run(move |backend| backend.read(&account))
    }

    fn delete(&self, key: &SecretKey) -> Result<bool, SecretError> {
        let account = key.as_str().to_owned();
        self.run(move |backend| backend.remove(&account))
    }

    fn backend_kind(&self) -> SecretBackendKind {
        SecretBackendKind::Keyring
    }

    fn status(&self) -> SecretStoreStatus {
        let stalled = || {
            self.worker
                .as_ref()
                .is_some_and(|worker| worker.is_stalled())
        };
        if self.probe().is_ok() && !stalled() {
            SecretStoreStatus::KeyringReady
        } else {
            SecretStoreStatus::Unavailable
        }
    }
}
