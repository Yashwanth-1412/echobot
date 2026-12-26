use app::secrets::redactor::{RedactionError, RedactionStream};
use app::secrets::{
    CompositeSecretStore, EncryptedVault, KeyringBackend, KeyringFailure, KeyringSecretStore,
    KeyringTimeouts, MemorySecretStore, SecretBackendKind, SecretError, SecretKey, SecretRedactor,
    SecretStore, SecretStoreStatus, SecretValue, VaultKdfParams,
};
use core::protocol::ProviderInstanceId;
use serde_json::json;
use std::collections::{BTreeSet, HashMap};
use std::error::Error;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

type TestResult = Result<(), Box<dyn Error>>;

const SALT: std::ops::Range<usize> = 24..40;
const NONCE: std::ops::Range<usize> = 40..64;

fn secret(text: &str) -> SecretValue {
    SecretValue::new(text)
}

fn passphrase() -> SecretValue {
    secret("correct horse battery staple")
}

fn exposed(value: Option<SecretValue>) -> Option<String> {
    value.map(|value| value.expose_secret().to_owned())
}

fn contains(haystack: &[u8], needle: &str) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle.as_bytes())
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> std::io::Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "echobot-secrets-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path)?;
        Ok(Self(path))
    }

    fn vault_dir(&self) -> PathBuf {
        self.0.join("vault")
    }

    fn vault_file(&self) -> PathBuf {
        self.vault_dir().join("secrets.vault")
    }

    fn vault(&self) -> Result<EncryptedVault, SecretError> {
        let cheap = VaultKdfParams::new(VaultKdfParams::MIN_MEMORY_KIB, 1, 1)?;
        Ok(EncryptedVault::with_kdf_params(self.vault_file(), cheap))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn secret_value_never_prints_and_masks_only_long_secrets() {
    let value = secret("sk-test-abcdefgh1234");
    assert_eq!(format!("{value:?}"), "SecretValue([REDACTED])");
    assert_eq!(value.to_string(), "[REDACTED]");
    assert_eq!(value.masked_last4().as_str(), "••••1234");
    assert_eq!(secret("12345678").masked_last4().as_str(), "••••5678");
    assert_eq!(
        secret("ключ-секрет-🔑🔑").masked_last4().as_str(),
        "••••т-🔑🔑"
    );
    for short in ["", "1", "1234", "1234567"] {
        assert_eq!(secret(short).masked_last4().as_str(), "••••", "{short}");
    }
}

#[test]
fn memory_store_round_trips_overwrites_and_deletes() -> TestResult {
    let store = MemorySecretStore::new();
    let name = SecretKey::new("provider:openai-main")?;
    assert!(store.get(&name)?.is_none());
    store.set(&name, secret("first-secret-value"))?;
    store.set(&name, secret("second-secret-9876"))?;
    assert_eq!(
        exposed(store.get(&name)?).as_deref(),
        Some("second-secret-9876")
    );
    let masked = store.describe_masked(&name)?.map(|m| m.to_string());
    assert_eq!(masked.as_deref(), Some("••••9876"));
    assert!(store.delete(&name)?);
    assert!(!store.delete(&name)?);
    assert!(store.describe_masked(&name)?.is_none());
    assert_eq!(store.status(), SecretStoreStatus::MemoryReady);
    assert_eq!(store.backend_kind(), SecretBackendKind::Memory);
    Ok(())
}

#[test]
fn keys_and_values_are_strictly_validated() -> TestResult {
    let too_long = "k".repeat(SecretKey::MAX_BYTES + 1);
    for bad in [
        "",
        "a/b",
        "a\\b",
        "nul\0",
        "sp ace",
        "ünicode",
        "new\nline",
        &too_long,
    ] {
        assert!(
            matches!(SecretKey::new(bad), Err(SecretError::InvalidKey(_))),
            "{bad:?}"
        );
    }
    assert!(SecretKey::new("Provider_1.api:key-2").is_ok());
    assert!(SecretKey::new("k".repeat(SecretKey::MAX_BYTES)).is_ok());
    assert_eq!(
        SecretKey::for_provider(&ProviderInstanceId::new("openai-main"))?.as_str(),
        "provider:openai-main"
    );
    assert!(SecretKey::for_provider(&ProviderInstanceId::new("../escape")).is_err());
    let swapped = SecretKey::new("sk-live/SWAPPEDSECRET").err();
    assert!(swapped.is_some_and(|error| !error.to_string().contains("SWAPPEDSECRET")));

    let store = MemorySecretStore::new();
    let name = SecretKey::new("k")?;
    let oversized = "x".repeat(8 * 1024 + 1);
    for bad in ["", "header\r\ninjection", "nul\0", &oversized] {
        assert!(matches!(
            store.set(&name, secret(bad)),
            Err(SecretError::InvalidValue(_))
        ));
    }
    assert!(store.get(&name)?.is_none());
    Ok(())
}

#[test]
fn vault_lifecycle_fails_closed_without_the_passphrase() -> TestResult {
    let dir = TempDir::new()?;
    let vault = dir.vault()?;
    let name = SecretKey::new("provider:openai")?;
    assert_eq!(vault.status(), SecretStoreStatus::VaultNotCreated);
    assert!(matches!(vault.get(&name), Err(SecretError::VaultNotFound)));
    assert!(matches!(
        vault.create(&secret("short")),
        Err(SecretError::WeakPassphrase)
    ));
    vault.create(&passphrase())?;
    vault.set(&name, secret("sk-vault-secret-4321"))?;
    assert_eq!(vault.status(), SecretStoreStatus::VaultUnlocked);

    vault.lock();
    assert!(!vault.is_unlocked());
    assert_eq!(vault.status(), SecretStoreStatus::VaultLocked);
    assert!(matches!(vault.get(&name), Err(SecretError::VaultLocked)));
    assert!(matches!(
        vault.set(&name, secret("replacement-0000")),
        Err(SecretError::VaultLocked)
    ));
    assert!(matches!(
        vault.unlock(&secret("wrong passphrase")),
        Err(SecretError::VaultAuthentication)
    ));
    assert!(!vault.is_unlocked());

    let reopened = dir.vault()?;
    reopened.unlock(&passphrase())?;
    assert_eq!(
        exposed(reopened.get(&name)?).as_deref(),
        Some("sk-vault-secret-4321")
    );
    assert_eq!(
        reopened.list_masked()?,
        [(name.clone(), secret("sk-vault-secret-4321").masked_last4())]
    );
    assert!(matches!(
        dir.vault()?.create(&passphrase()),
        Err(SecretError::VaultAlreadyExists)
    ));
    assert!(reopened.delete(&name)?);
    assert!(!reopened.delete(&name)?);
    assert!(reopened.get(&name)?.is_none());
    Ok(())
}

#[test]
fn vault_file_holds_no_plaintext_and_never_reuses_a_nonce() -> TestResult {
    let dir = TempDir::new()?;
    let vault = dir.vault()?;
    let name = SecretKey::new("provider:canary")?;
    let mut writes = Vec::new();
    vault.create(&passphrase())?;
    writes.push(fs::read(dir.vault_file())?);
    vault.set(&name, secret("PLAINTEXT-CANARY-5150"))?;
    writes.push(fs::read(dir.vault_file())?);
    vault.set(&name, secret("PLAINTEXT-CANARY-5150"))?;
    writes.push(fs::read(dir.vault_file())?);
    for bytes in &writes {
        for leaked in ["PLAINTEXT", "CANARY", "5150", "provider:canary", "horse"] {
            assert!(!contains(bytes, leaked), "{leaked}");
        }
    }
    vault.delete(&name)?;
    writes.push(fs::read(dir.vault_file())?);

    let nonces: BTreeSet<&[u8]> = writes.iter().map(|bytes| &bytes[NONCE]).collect();
    assert_eq!(nonces.len(), writes.len());
    assert!(writes.iter().all(|bytes| bytes[SALT] == writes[0][SALT]));
    let files = fs::read_dir(dir.vault_dir())?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(files, ["secrets.vault"]);
    Ok(())
}

#[test]
fn vault_rejects_tampering_with_any_field() -> TestResult {
    type Expected = fn(&SecretError) -> bool;
    let corrupt: Expected = |error| matches!(error, SecretError::VaultCorrupt(_));
    let version: Expected = |error| matches!(error, SecretError::UnsupportedVaultVersion(3));
    let auth: Expected = |error| matches!(error, SecretError::VaultAuthentication);

    let dir = TempDir::new()?;
    let vault = dir.vault()?;
    let name = SecretKey::new("k")?;
    vault.create(&passphrase())?;
    vault.set(&name, secret("sk-tamper-target-0001"))?;
    let original = fs::read(dir.vault_file())?;
    let last = original.len() - 1;

    for (field, offset, expected) in [
        ("magic", 0, corrupt),
        ("version", 8, version),
        ("kdf id", 10, corrupt),
        ("cipher id", 11, corrupt),
        ("memory cost", 12, auth),
        ("time cost", 16, auth),
        ("parallelism", 20, auth),
        ("salt", SALT.start, auth),
        ("nonce", NONCE.start, auth),
        ("ciphertext", 64, auth),
        ("tag", last, auth),
    ] {
        let mut tampered = original.clone();
        tampered[offset] ^= 0x02;
        fs::write(dir.vault_file(), &tampered)?;
        let result = dir.vault()?.unlock(&passphrase());
        assert!(
            matches!(&result, Err(error) if expected(error)),
            "{field}: {result:?}"
        );
    }

    let appended = [original.as_slice(), &[0]].concat();
    for (label, bytes, expected) in [
        ("short header", &original[..40], corrupt),
        ("short tag", &original[..72], corrupt),
        ("appended byte", appended.as_slice(), auth),
    ] {
        fs::write(dir.vault_file(), bytes)?;
        let result = dir.vault()?.unlock(&passphrase());
        assert!(
            matches!(&result, Err(error) if expected(error)),
            "{label}: {result:?}"
        );
    }
    assert!(matches!(
        vault.get(&name),
        Err(SecretError::VaultAuthentication)
    ));

    fs::write(dir.vault_file(), &original)?;
    dir.vault()?.unlock(&passphrase())?;
    Ok(())
}

#[test]
fn vault_rejects_out_of_bounds_kdf_params_before_deriving() -> TestResult {
    let dir = TempDir::new()?;
    dir.vault()?.create(&passphrase())?;
    let original = fs::read(dir.vault_file())?;
    for (offset, cost) in [
        (12, u32::MAX),
        (12, VaultKdfParams::MAX_MEMORY_KIB + 1),
        (12, 8),
        (16, u32::MAX),
        (16, 0),
        (20, u32::MAX),
    ] {
        let mut tampered = original.clone();
        tampered[offset..offset + 4].copy_from_slice(&cost.to_le_bytes());
        fs::write(dir.vault_file(), &tampered)?;
        let result = dir.vault()?.unlock(&passphrase());
        assert!(
            matches!(result, Err(SecretError::KdfParamsOutOfBounds)),
            "offset {offset} cost {cost}: {result:?}"
        );
    }
    Ok(())
}

#[test]
fn change_passphrase_rekeys_and_preserves_entries() -> TestResult {
    let dir = TempDir::new()?;
    let vault = dir.vault()?;
    let first = SecretKey::new("first")?;
    let second = SecretKey::new("second")?;
    vault.create(&passphrase())?;
    vault.set(&first, secret("first-value-1111"))?;
    vault.set(&second, secret("second-value-2222"))?;
    let stale = dir.vault()?;
    stale.unlock(&passphrase())?;
    let before = fs::read(dir.vault_file())?;
    let replacement = secret("a brand new passphrase");

    assert!(matches!(
        vault.change_passphrase(&secret("wrong passphrase"), &replacement),
        Err(SecretError::VaultAuthentication)
    ));
    assert!(matches!(
        vault.change_passphrase(&passphrase(), &secret("tiny")),
        Err(SecretError::WeakPassphrase)
    ));
    assert_eq!(fs::read(dir.vault_file())?, before);

    vault.change_passphrase(&passphrase(), &replacement)?;
    let after = fs::read(dir.vault_file())?;
    assert_ne!(after[SALT], before[SALT]);
    assert!(matches!(
        dir.vault()?.unlock(&passphrase()),
        Err(SecretError::VaultAuthentication)
    ));
    let reopened = dir.vault()?;
    reopened.unlock(&replacement)?;
    assert_eq!(
        exposed(reopened.get(&first)?).as_deref(),
        Some("first-value-1111")
    );
    assert_eq!(
        exposed(reopened.get(&second)?).as_deref(),
        Some("second-value-2222")
    );

    assert!(matches!(
        stale.set(&first, secret("stale-write-3333")),
        Err(SecretError::VaultLocked)
    ));
    assert!(!stale.is_unlocked());
    assert_eq!(fs::read(dir.vault_file())?, after);
    Ok(())
}

#[cfg(unix)]
#[test]
fn vault_refuses_symlinked_files_and_directories() -> TestResult {
    use std::os::unix::fs::symlink;

    let dir = TempDir::new()?;
    let vault = dir.vault()?;
    let name = SecretKey::new("k")?;
    vault.create(&passphrase())?;
    let real = dir.vault_dir().join("real.vault");
    fs::rename(dir.vault_file(), &real)?;
    symlink(&real, dir.vault_file())?;
    let before = fs::read(&real)?;

    let unsafe_path =
        |result: Result<(), SecretError>| matches!(result, Err(SecretError::UnsafeVaultPath(_)));
    assert!(unsafe_path(dir.vault()?.unlock(&passphrase())));
    assert!(unsafe_path(dir.vault()?.create(&passphrase())));
    assert!(unsafe_path(vault.set(&name, secret("through-link-1234"))));
    assert_eq!(dir.vault()?.status(), SecretStoreStatus::Unavailable);
    assert_eq!(fs::read(&real)?, before);
    assert!(fs::symlink_metadata(dir.vault_file())?.is_symlink());

    let linked_dir = dir.0.join("linked");
    symlink(dir.vault_dir(), &linked_dir)?;
    let through_link = EncryptedVault::new(linked_dir.join("real.vault"));
    assert!(unsafe_path(through_link.unlock(&passphrase())));
    Ok(())
}

#[cfg(unix)]
#[test]
fn vault_requires_private_permissions() -> TestResult {
    use std::os::unix::fs::PermissionsExt;

    let mode = |path: PathBuf| fs::metadata(path).map(|m| m.permissions().mode() & 0o777);
    let chmod =
        |path: PathBuf, mode: u32| fs::set_permissions(path, fs::Permissions::from_mode(mode));
    let dir = TempDir::new()?;
    let vault = dir.vault()?;
    vault.create(&passphrase())?;
    vault.set(&SecretKey::new("k")?, secret("value-123456"))?;
    assert_eq!(mode(dir.vault_dir())?, 0o700);
    assert_eq!(mode(dir.vault_file())?, 0o600);

    chmod(dir.vault_file(), 0o644)?;
    assert!(matches!(
        dir.vault()?.unlock(&passphrase()),
        Err(SecretError::UnsafeVaultPath(_))
    ));
    chmod(dir.vault_file(), 0o600)?;
    chmod(dir.vault_dir(), 0o750)?;
    assert!(matches!(
        dir.vault()?.unlock(&passphrase()),
        Err(SecretError::UnsafeVaultPath(_))
    ));

    let shared = TempDir::new()?;
    fs::create_dir(shared.vault_dir())?;
    chmod(shared.vault_dir(), 0o755)?;
    assert!(matches!(
        shared.vault()?.create(&passphrase()),
        Err(SecretError::UnsafeVaultPath(_))
    ));
    assert_eq!(fs::read_dir(shared.vault_dir())?.count(), 0);
    Ok(())
}

#[derive(Clone, Default)]
struct FakeKeyring {
    entries: Arc<Mutex<HashMap<String, String>>>,
    probes: Arc<AtomicUsize>,
    probe_failure: Option<KeyringFailure>,
}

impl FakeKeyring {
    fn len(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

impl KeyringBackend for FakeKeyring {
    fn probe(&mut self) -> Result<(), KeyringFailure> {
        self.probes.fetch_add(1, Ordering::SeqCst);
        self.probe_failure.map_or(Ok(()), Err)
    }

    fn read(&mut self, account: &str) -> Result<Option<SecretValue>, KeyringFailure> {
        let entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(entries.get(account).map(|value| secret(value)))
    }

    fn write(&mut self, account: &str, value: &SecretValue) -> Result<(), KeyringFailure> {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        entries.insert(account.to_owned(), value.expose_secret().to_owned());
        Ok(())
    }

    fn remove(&mut self, account: &str) -> Result<bool, KeyringFailure> {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(entries.remove(account).is_some())
    }
}

/// Blocks until the test releases it, like an unresponsive Secret Service.
struct HangingKeyring {
    hang_probe: bool,
    release: mpsc::Receiver<()>,
    entered: mpsc::Sender<()>,
    probes: Arc<AtomicUsize>,
    writes: Arc<AtomicUsize>,
}

impl HangingKeyring {
    fn block(&self) {
        let _ = self.entered.send(());
        let _ = self.release.recv();
    }
}

impl KeyringBackend for HangingKeyring {
    fn probe(&mut self) -> Result<(), KeyringFailure> {
        self.probes.fetch_add(1, Ordering::SeqCst);
        if self.hang_probe {
            self.block();
        }
        Ok(())
    }

    fn read(&mut self, _account: &str) -> Result<Option<SecretValue>, KeyringFailure> {
        self.block();
        Ok(None)
    }

    fn write(&mut self, _account: &str, _value: &SecretValue) -> Result<(), KeyringFailure> {
        self.block();
        self.writes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn remove(&mut self, _account: &str) -> Result<bool, KeyringFailure> {
        self.block();
        Ok(false)
    }
}

struct Hang {
    release: mpsc::Sender<()>,
    entered: mpsc::Receiver<()>,
    probes: Arc<AtomicUsize>,
    writes: Arc<AtomicUsize>,
}

fn hanging_store(hang_probe: bool, timeouts: KeyringTimeouts) -> (KeyringSecretStore, Hang) {
    let (release, gate) = mpsc::channel();
    let (notify, entered) = mpsc::channel();
    let probes = Arc::new(AtomicUsize::new(0));
    let writes = Arc::new(AtomicUsize::new(0));
    let backend = HangingKeyring {
        hang_probe,
        release: gate,
        entered: notify,
        probes: Arc::clone(&probes),
        writes: Arc::clone(&writes),
    };
    let hang = Hang {
        release,
        entered,
        probes,
        writes,
    };
    (KeyringSecretStore::with_backend(backend, timeouts), hang)
}

fn timeouts(probe_ms: u64, operation_ms: u64) -> KeyringTimeouts {
    KeyringTimeouts {
        probe: Duration::from_millis(probe_ms),
        operation: Duration::from_millis(operation_ms),
    }
}

fn wait_until(condition: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if condition() {
            return true;
        }
        thread::sleep(Duration::from_millis(5));
    }
    false
}

#[test]
fn keyring_store_round_trips_through_its_backend() -> TestResult {
    let fake = FakeKeyring::default();
    let store = KeyringSecretStore::with_backend(fake.clone(), KeyringTimeouts::default());
    let name = SecretKey::new("provider:openrouter")?;
    assert_eq!(store.status(), SecretStoreStatus::KeyringReady);
    assert!(matches!(
        store.set(&name, secret("")),
        Err(SecretError::InvalidValue(_))
    ));
    assert_eq!(fake.len(), 0);
    store.set(&name, secret("sk-or-keyring-7777"))?;
    assert_eq!(
        exposed(store.get(&name)?).as_deref(),
        Some("sk-or-keyring-7777")
    );
    assert!(store.delete(&name)?);
    assert!(!store.delete(&name)?);
    assert_eq!(fake.probes.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn keyring_probe_failure_is_latched_as_unavailable() -> TestResult {
    let fake = FakeKeyring {
        probe_failure: Some(KeyringFailure::Platform),
        ..FakeKeyring::default()
    };
    let store = KeyringSecretStore::with_backend(fake.clone(), KeyringTimeouts::default());
    let name = SecretKey::new("k")?;
    assert!(matches!(
        store.get(&name),
        Err(SecretError::KeyringUnavailable)
    ));
    assert!(matches!(
        store.set(&name, secret("value-123456")),
        Err(SecretError::KeyringUnavailable)
    ));
    assert_eq!(store.status(), SecretStoreStatus::Unavailable);
    assert_eq!(fake.probes.load(Ordering::SeqCst), 1);
    assert_eq!(fake.len(), 0);
    Ok(())
}

#[test]
fn hung_keyring_probe_times_out_once_and_stays_unavailable() -> TestResult {
    let (store, hang) = hanging_store(true, timeouts(50, 30_000));
    let name = SecretKey::new("k")?;
    let started = Instant::now();
    assert!(matches!(store.get(&name), Err(SecretError::Timeout)));
    assert!(matches!(
        store.set(&name, secret("value-123456")),
        Err(SecretError::Timeout)
    ));
    assert!(matches!(store.delete(&name), Err(SecretError::Timeout)));
    assert_eq!(store.status(), SecretStoreStatus::Unavailable);
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(hang.probes.load(Ordering::SeqCst), 1);
    assert_eq!(hang.writes.load(Ordering::SeqCst), 0);
    Ok(())
}

#[test]
fn overdue_keyring_operation_fails_fast_then_recovers() -> TestResult {
    let (store, hang) = hanging_store(false, timeouts(5_000, 1_000));
    let name = SecretKey::new("k")?;
    assert!(matches!(
        store.set(&name, secret("value-123456")),
        Err(SecretError::Timeout)
    ));
    hang.entered.recv_timeout(Duration::from_secs(5))?;
    let started = Instant::now();
    assert!(matches!(store.get(&name), Err(SecretError::Timeout)));
    assert!(started.elapsed() < Duration::from_millis(500));
    assert_eq!(store.status(), SecretStoreStatus::Unavailable);

    hang.release.send(())?;
    assert!(wait_until(
        || store.status() == SecretStoreStatus::KeyringReady
    ));
    hang.release.send(())?;
    assert!(store.get(&name)?.is_none());
    assert_eq!(hang.writes.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn timed_out_calls_that_never_started_are_cancelled() -> TestResult {
    let (store, hang) = hanging_store(false, timeouts(5_000, 300));
    let store = Arc::new(store);
    let running = {
        let store = Arc::clone(&store);
        let name = SecretKey::new("running")?;
        thread::spawn(move || store.set(&name, secret("value-123456")))
    };
    hang.entered.recv_timeout(Duration::from_secs(5))?;
    let queued = store.set(&SecretKey::new("queued")?, secret("value-654321"));
    assert!(matches!(queued, Err(SecretError::Timeout)));
    let running = running.join().map_err(|_| "writer thread panicked")?;
    assert!(matches!(running, Err(SecretError::Timeout)));

    hang.release.send(())?;
    hang.release.send(())?;
    assert!(wait_until(
        || store.status() == SecretStoreStatus::KeyringReady
    ));
    assert_eq!(hang.writes.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn composite_uses_the_vault_when_the_keyring_is_unavailable() -> TestResult {
    let dir = TempDir::new()?;
    let fake = FakeKeyring {
        probe_failure: Some(KeyringFailure::NoStore),
        ..FakeKeyring::default()
    };
    let keyring = KeyringSecretStore::with_backend(fake.clone(), KeyringTimeouts::default());
    let store = CompositeSecretStore::new(Some(keyring), dir.vault()?);
    let name = SecretKey::new("provider:openai")?;
    assert_eq!(store.backend_kind(), SecretBackendKind::EncryptedVault);
    assert_eq!(store.status(), SecretStoreStatus::VaultNotCreated);
    assert!(matches!(
        store.keyring_error(),
        Some(SecretError::KeyringUnavailable)
    ));
    assert!(matches!(
        store.set(&name, secret("sk-composite-2468")),
        Err(SecretError::VaultNotFound)
    ));

    store.vault().create(&passphrase())?;
    store.set(&name, secret("sk-composite-2468"))?;
    assert_eq!(store.status(), SecretStoreStatus::VaultUnlocked);
    let masked = store.describe_masked(&name)?.map(|m| m.to_string());
    assert_eq!(masked.as_deref(), Some("••••2468"));

    store.vault().lock();
    assert_eq!(store.status(), SecretStoreStatus::VaultLocked);
    assert!(matches!(store.get(&name), Err(SecretError::VaultLocked)));
    assert_eq!(fake.len(), 0);
    Ok(())
}

#[test]
fn composite_falls_back_after_a_hung_probe() -> TestResult {
    let dir = TempDir::new()?;
    let (keyring, hang) = hanging_store(true, timeouts(50, 30_000));
    let store = CompositeSecretStore::new(Some(keyring), dir.vault()?);
    assert_eq!(store.status(), SecretStoreStatus::VaultNotCreated);
    assert!(matches!(store.keyring_error(), Some(SecretError::Timeout)));
    store.vault().create(&passphrase())?;
    store.set(&SecretKey::new("k")?, secret("value-123456"))?;
    assert_eq!(store.backend_kind(), SecretBackendKind::EncryptedVault);
    assert_eq!(hang.writes.load(Ordering::SeqCst), 0);
    Ok(())
}

#[test]
fn composite_prefers_a_ready_keyring_and_honors_disabling_it() -> TestResult {
    let dir = TempDir::new()?;
    let fake = FakeKeyring::default();
    let keyring = KeyringSecretStore::with_backend(fake.clone(), KeyringTimeouts::default());
    let store = CompositeSecretStore::new(Some(keyring), dir.vault()?);
    store.set(&SecretKey::new("k")?, secret("value-123456"))?;
    assert_eq!(store.status(), SecretStoreStatus::KeyringReady);
    assert_eq!(store.backend_kind(), SecretBackendKind::Keyring);
    assert!(store.keyring_error().is_none());
    assert_eq!(fake.len(), 1);
    assert!(!dir.vault_file().exists());

    let disabled = CompositeSecretStore::new(None, dir.vault()?);
    assert_eq!(disabled.status(), SecretStoreStatus::VaultNotCreated);
    assert_eq!(disabled.backend_kind(), SecretBackendKind::EncryptedVault);
    Ok(())
}

#[test]
fn redactor_replaces_registered_secrets_without_leaking_overlaps() {
    let redactor = SecretRedactor::new();
    for value in [
        "zq9-live-token-77",
        "abcd1234",
        "abcd1234-extended-tail",
        "mnopqrst",
        "qrstuvwx",
        "abab",
    ] {
        assert!(redactor.register(&secret(value)));
    }
    assert_eq!(
        redactor.redact("a zq9-live-token-77 b zq9-live-token-77"),
        "a [REDACTED] b [REDACTED]"
    );
    assert_eq!(
        redactor.redact("x abcd1234-extended-tail y abcd1234 z"),
        "x [REDACTED] y [REDACTED] z"
    );
    assert_eq!(redactor.redact("<mnopqrstuvwx>"), "<[REDACTED]>");
    assert_eq!(redactor.redact("xababab y"), "x[REDACTED] y");
    assert!(!format!("{redactor:?}").contains("zq9"));
}

#[test]
fn redactor_lets_no_tail_escape_next_to_a_registered_secret() {
    let redactor = SecretRedactor::new();
    for value in ["team-xsk", "pa\"ss-word"] {
        assert!(redactor.register(&secret(value)));
    }
    assert_eq!(redactor.redact("team-xsk-abcdefgh12345"), "[REDACTED]");
    assert_eq!(redactor.redact("team-xsksk-abcdefgh12345"), "[REDACTED]");
    assert_eq!(
        redactor.redact("password=pa\"ss-word-suffix next"),
        "password=[REDACTED] next"
    );
}

#[test]
fn redactor_ignores_short_secrets_and_matches_trimmed_ones() {
    let redactor = SecretRedactor::new();
    for short in ["", "a", "abc", "    ", " ab  "] {
        assert!(!redactor.register(&secret(short)));
    }
    assert_eq!(redactor.redact("banana    abc"), "banana    abc");
    assert!(redactor.register(&secret("  pasted-key-42  ")));
    assert_eq!(redactor.redact("<pasted-key-42>"), "<[REDACTED]>");
}

#[test]
fn redactor_masks_credential_shapes() {
    let redactor = SecretRedactor::new();
    for (input, expected) in [
        (
            "Authorization: Bearer abc.DEF-123_x\nAccept: json",
            "Authorization: Bearer [REDACTED]\nAccept: json",
        ),
        (
            "authorization: Basic dXNlcjpwYXNz",
            "authorization: Basic [REDACTED]",
        ),
        (
            "Authorization: Digest user=a, nonce=b",
            "Authorization: [REDACTED]",
        ),
        ("sent bearer abcdefgh12345 ok", "sent bearer [REDACTED] ok"),
        ("x-api-key: k-123456\r\n", "x-api-key: [REDACTED]\r\n"),
        (
            r#"{"authorization": "Bearer abc123"}"#,
            r#"{"authorization": "Bearer [REDACTED]"}"#,
        ),
        (
            r#"{"authToken":"tok-1","api_key": "k-2","access_token":"a3","refresh_token":"r4"}"#,
            r#"{"authToken":"[REDACTED]","api_key": "[REDACTED]","access_token":"[REDACTED]","refresh_token":"[REDACTED]"}"#,
        ),
        (
            r#"log {\"authToken\":\"abc-xyz\"} end"#,
            r#"log {\"authToken\":\"[REDACTED]\"} end"#,
        ),
        (
            "OPENAI_API_KEY=plainvalue123 next",
            "OPENAI_API_KEY=[REDACTED] next",
        ),
        (
            "GET /v1?api_key=qwerty&limit=2",
            "GET /v1?api_key=[REDACTED]&limit=2",
        ),
        (
            r#"Config { api_key: Some("hunter22"), id: 1 }"#,
            r#"Config { api_key: Some("[REDACTED]"), id: 1 }"#,
        ),
        (
            r#"{"authToken":"cut-off-mid-va"#,
            r#"{"authToken":"[REDACTED]"#,
        ),
        (
            "{\n  \"api_key\":\n    \"next-line-value\"\n}",
            "{\n  \"api_key\":\n    \"[REDACTED]\"\n}",
        ),
        (r"line\nsk-abcdefgh12345", r"line\n[REDACTED]"),
        (r"q=\u003dsk-abcdefgh12345", r"q=\u003d[REDACTED]"),
        ("q%3Dsk-abcdefgh12345", "q%3D[REDACTED]"),
        (
            "\u{1b}[1;32msk-abcdefgh12345\u{1b}[0m",
            "\u{1b}[1;32m[REDACTED]\u{1b}[0m",
        ),
        (r"\nBearer abcdefgh12345", r"\nBearer [REDACTED]"),
        (
            r"\neyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.sig",
            r"\n[REDACTED]",
        ),
        ("key sk-proj-AbC123_def-456 used", "key [REDACTED] used"),
        ("sk-or-v1-0123456789abcdef.", "[REDACTED]."),
        (
            "jwt eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2lnbmF0dXJl done",
            "jwt [REDACTED] done",
        ),
        (r#"{"api_key": null}"#, r#"{"api_key": null}"#),
        (
            "task-force-members, the bearer of bad news, max_tokens: 4096",
            "task-force-members, the bearer of bad news, max_tokens: 4096",
        ),
    ] {
        let once = redactor.redact(input);
        assert_eq!(once, expected, "{input}");
        assert_eq!(redactor.redact(&once), once, "not idempotent: {input}");
    }
}

#[test]
fn redactor_stays_idempotent_when_a_secret_overlaps_the_placeholder() {
    let redactor = SecretRedactor::new();
    assert!(redactor.register(&secret("REDACT")));
    let once = redactor.redact("REDACT password=REDACT");
    assert_eq!(once, "[REDACTED] password=[REDACTED]");
    assert_eq!(redactor.redact(&once), once);
}

#[test]
fn redactor_scrubs_json_documents() {
    let redactor = SecretRedactor::new();
    assert!(redactor.register(&secret("zq9-live-token-77")));
    let mut document = json!({
        "authToken": "t-1",
        "nested": [{"apiKey": 12345, "note": "use sk-abcdefgh12345 now"}],
        "Authorization": {"scheme": "custom"},
        "max_tokens": 10,
        "password": null,
        "zq9-live-token-77": "as a key",
    });
    redactor.redact_json(&mut document);
    assert_eq!(
        document,
        json!({
            "authToken": "[REDACTED]",
            "nested": [{"apiKey": "[REDACTED]", "note": "use [REDACTED] now"}],
            "Authorization": "[REDACTED]",
            "max_tokens": 10,
            "password": null,
            "[REDACTED]": "as a key",
        })
    );
}

#[test]
fn redactor_matches_json_escaped_registered_secrets() {
    let redactor = SecretRedactor::new();
    assert!(redactor.register(&secret(r#"quo"ted\secret"#)));
    let serialized = json!({"note": r#"quo"ted\secret"#}).to_string();
    assert_eq!(redactor.redact(&serialized), r#"{"note":"[REDACTED]"}"#);
}

#[test]
fn redactor_handles_multibyte_and_invalid_utf8() {
    let redactor = SecretRedactor::new();
    assert!(redactor.register(&secret("pässwörd-🔑-secret")));
    assert_eq!(
        redactor.redact("héllo pässwörd-🔑-secret wörld"),
        "héllo [REDACTED] wörld"
    );
    assert_eq!(
        redactor.redact(r#""password":"ünïcødé…"#),
        r#""password":"[REDACTED]"#
    );
    assert_eq!(
        redactor.redact_bytes(b"\xff\xfe sk-abcdefgh12345 \xe2\x80"),
        b"\xff\xfe [REDACTED] \xe2\x80"
    );
    let split = "note: ключ";
    let partial = &split.as_bytes()[..split.len() - 1];
    assert_eq!(redactor.redact_bytes(partial), partial);
}

fn streaming_redactor() -> SecretRedactor {
    let redactor = SecretRedactor::new();
    for value in [
        "SecretKeyValue_9876543210",
        "pässwörd-🔑-secret",
        "abc;def",
        "ar abc",
        "REDACT",
    ] {
        assert!(redactor.register(&secret(value)));
    }
    redactor
}

/// Every release must already be part of the whole-message redaction, and the
/// releases must add up to it.
fn assert_streams_like_redact(redactor: &SecretRedactor, fragments: &[&str]) -> TestResult {
    let expected = redactor.redact(&fragments.concat());
    let mut stream = RedactionStream::default();
    let mut output = String::new();
    for fragment in fragments {
        stream.push(fragment);
        output.push_str(&stream.release(redactor)?);
        assert!(
            expected.starts_with(&output),
            "released text changed later: {fragments:?} {output:?} {expected:?}"
        );
    }
    output.push_str(&stream.finish(redactor)?);
    assert_eq!(output, expected, "{fragments:?}");
    Ok(())
}

#[test]
fn redaction_stream_matches_whole_message_redaction_at_every_split() -> TestResult {
    let redactor = streaming_redactor();
    for input in [
        "_Bearer abcdefgh ok, the bearer of news",
        "_sk-projABCDefgh1234 risk-assessment-report",
        "_ghp_0123456789abcdef,AIzaSyD012345678.",
        "Authorization: Basic dXNlcjpwYXNz\nAccept: json",
        "x_authorization: Digest a=1, b=2\nnext",
        r#"{"authToken":"tok-1","api_key": null}"#,
        r#"log {\"authToken\":\"abc-xyz\"} end"#,
        r#"Config { api_key: Some("hunter22") } None"#,
        "OPENAI_API_KEY=plain123 apikey=>'q w' secret:nul",
        "password:\\n\"next\" passwd password =\n x",
        "j=eyJhbGciOiJ9.eyJzdWIiOiIxIn0.c2lnbmF0 done",
        "\u{1b}[1;32msk-abcdefgh123\u{1b}[0m%3Dsk-abcdefgh",
        r"\u003dsk-abcdefgh12345 \nBearer abcdefgh",
        "ключ Bearer abcdefghé 🔑 pässwörd-🔑-secret!",
        "SecretKey SecretKeyValue_9876543210 SecretKe",
        "password=abc;def x password=abc;de bear abc",
        "[REDACTED] password=[REDACTED]z [REDA REDACT",
    ] {
        let mut boundaries: Vec<usize> = input.char_indices().map(|(at, _)| at).collect();
        boundaries.push(input.len());
        for (index, &first) in boundaries.iter().enumerate() {
            for &second in &boundaries[index..] {
                let fragments = [&input[..first], &input[first..second], &input[second..]];
                assert_streams_like_redact(&redactor, &fragments)?;
            }
        }
        let chars: Vec<&str> = boundaries
            .windows(2)
            .map(|pair| &input[pair[0]..pair[1]])
            .collect();
        assert_streams_like_redact(&redactor, &chars)?;
    }
    Ok(())
}

#[test]
fn redaction_stream_matches_whole_message_redaction_on_random_fragments() -> TestResult {
    const PIECES: [&str; 68] = [
        "Bearer",
        "bearer ",
        " ",
        "\t",
        "\n",
        "\\n",
        "\\",
        "\\\"",
        "\"",
        "'",
        ":",
        "=",
        ">",
        "_",
        "-",
        ".",
        ",",
        ";",
        "}",
        "]",
        "[",
        "password",
        "api",
        "_key",
        "Key",
        "token",
        "auth",
        "orization",
        "secret",
        "id",
        "sk-",
        "s",
        "ghp_",
        "eyJ",
        "abcdefgh",
        "0123",
        "x",
        "Basic ",
        "Some(",
        "null",
        "nu",
        "ll",
        "None",
        "[REDACTED]",
        "[RED",
        "ACT",
        "é",
        "🔑",
        "ключ",
        "%3D",
        "\\u003d",
        "\u{1b}[1;3",
        "2m",
        "SecretKey",
        "Value_9876543210",
        "pässwörd-",
        "🔑-secret",
        "abc;",
        "def",
        "ar ab",
        "c",
        "AIza",
        "eyJhbGciOiJ9",
        ".eyJzdWIi",
        "sk-abcd",
        "Bearer abcd",
        "\":\"",
        "Authorization: ",
    ];
    let redactor = streaming_redactor();
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut random = move |bound: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        usize::try_from(state % bound as u64).unwrap_or_default()
    };
    for (rounds, max_pieces) in [(30_000, 14), (300, 200)] {
        for _ in 0..rounds {
            let input: String = (0..=random(max_pieces))
                .map(|_| PIECES[random(PIECES.len())])
                .collect();
            let mut fragments = Vec::new();
            let mut rest = input.as_str();
            while !rest.is_empty() {
                let mut end = (1 + random(9)).min(rest.len());
                while !rest.is_char_boundary(end) {
                    end += 1;
                }
                let (fragment, tail) = rest.split_at(end);
                fragments.push(fragment);
                rest = tail;
            }
            assert_streams_like_redact(&redactor, &fragments)?;
        }
    }
    Ok(())
}

#[test]
fn redaction_stream_retains_a_bounded_tail_of_long_streams() -> TestResult {
    let redactor = streaming_redactor();
    let chunks = [
        "the quick brown fox checks its token budget; see sk-1 and the risk docs. ",
        "aGVsbG8gd29ybGQ0123456789",
        "流式输出的中文内容没有空格",
        "password=hunter22 and SecretKeyValue_9876543210\n",
    ];
    let mut stream = RedactionStream::default();
    let mut input = String::new();
    let mut output = String::new();
    let mut peak = 0;
    for chunk in chunks.iter().cycle().take(4_000) {
        input.push_str(chunk);
        stream.push(chunk);
        output.push_str(&stream.release(&redactor)?);
        peak = peak.max(stream.buffered_len());
    }
    output.push_str(&stream.finish(&redactor)?);
    assert_eq!(output, redactor.redact(&input));
    assert!(peak < 512, "buffer grew to {peak} of {} bytes", input.len());
    Ok(())
}

#[test]
fn redaction_stream_hides_the_rest_of_a_secret_registered_mid_stream() -> TestResult {
    let redactor = SecretRedactor::new();
    let mut stream = RedactionStream::default();
    stream.push(&"filler text. ".repeat(100));
    let mut output = stream.release(&redactor)?;
    stream.push("key zq9-live-");
    output.push_str(&stream.release(&redactor)?);
    assert!(redactor.register(&secret("zq9-live-token-77")));
    stream.push("token-77 done");
    output.push_str(&stream.finish(&redactor)?);
    assert!(output.ends_with("key zq9-live-[REDACTED] done"), "{output}");
    Ok(())
}

#[test]
fn redactor_stays_linear_on_large_repetitive_input() {
    let redactor = SecretRedactor::new();
    assert!(redactor.register(&secret(&"a".repeat(64))));
    let started = Instant::now();
    assert_eq!(redactor.redact(&"a".repeat(1 << 20)), "[REDACTED]");
    assert_eq!(
        redactor.redact(&"password=".repeat(100_000)),
        "password=[REDACTED]"
    );
    assert_eq!(redactor.redact(&"sk-".repeat(100_000)), "[REDACTED]");
    for noise in ["bearer=", "-eyJ", "eyJ.", "api_key "] {
        let input = noise.repeat(100_000);
        assert_eq!(redactor.redact(&input), input, "{noise}");
    }
    assert!(started.elapsed() < Duration::from_secs(30));
}

#[test]
fn redaction_stream_fails_closed_past_holdback_limit() -> TestResult {
    let redactor = SecretRedactor::new();
    let chunk = "abcdefgh".repeat(128);
    for prefix in ["Bearer ", "password=\"", "password=", "sk-", "key eyJ"] {
        let mut stream = RedactionStream::default();
        stream.push(prefix);
        let mut failure = None;
        for _ in 0..64 {
            stream.push(&chunk);
            match stream.release(&redactor) {
                Ok(_) => assert!(
                    stream.buffered_len() <= 33 * 1024,
                    "{prefix} buffered {}",
                    stream.buffered_len()
                ),
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        assert_eq!(
            failure,
            Some(RedactionError::HoldbackLimitExceeded),
            "{prefix} never bounded"
        );
    }
    let mut within = RedactionStream::default();
    within.push("password=");
    within.push(&"a".repeat(1024));
    assert_eq!(within.release(&redactor)?, "");
    assert_eq!(within.finish(&redactor)?, "password=[REDACTED]");
    Ok(())
}
