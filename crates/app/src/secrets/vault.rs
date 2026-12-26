//! Passphrase-encrypted local vault used when no OS keyring is available.
//!
//! On-disk layout, integers little-endian:
//!
//! | offset | size | field |
//! |---|---|---|
//! | 0 | 8 | magic `EBVAULT\0` |
//! | 8 | 2 | format version, `1` |
//! | 10 | 1 | KDF, `1` = Argon2id v1.3 |
//! | 11 | 1 | cipher, `1` = `XChaCha20-Poly1305` |
//! | 12 | 4 | Argon2 memory cost in KiB |
//! | 16 | 4 | Argon2 time cost |
//! | 20 | 4 | Argon2 parallelism |
//! | 24 | 16 | salt |
//! | 40 | 24 | nonce, fresh on every write |
//! | 64 | .. | ciphertext followed by its 16-byte tag |
//!
//! All 64 header bytes are AEAD associated data, so editing any of them fails
//! authentication, and KDF parameters are range-checked before Argon2
//! allocates. The plaintext is an entry count followed by length-prefixed
//! key/value pairs, encrypted in place so no unzeroized copy is made.
//!
//! On Unix the directory must be private (`0700`) and the file `0600`;
//! symlinks are refused. Windows relies on the user profile's ACLs. Writers in
//! separate processes are not coordinated.

use super::{
    MaskedSecret, SecretBackendKind, SecretError, SecretKey, SecretStore, SecretStoreStatus,
    SecretValue, guard,
};
use argon2::{Algorithm, Argon2, Block, Params, Version};
use chacha20poly1305::aead::{AeadInOut, KeyInit};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use directories::ProjectDirs;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use zeroize::Zeroizing;

const MAGIC: [u8; 8] = *b"EBVAULT\0";
const FORMAT_VERSION: u16 = 1;
const KDF_ARGON2ID: u8 = 1;
const CIPHER_XCHACHA20_POLY1305: u8 = 1;
const SALT_LEN: usize = 16;
const NONCE_LEN: usize = 24;
const TAG_LEN: usize = 16;
const KEY_LEN: usize = 32;
const HEADER_LEN: usize = 64;
const MAX_FILE_LEN: usize = 1024 * 1024;
const MIN_PASSPHRASE_CHARS: usize = 8;

type Entries = BTreeMap<SecretKey, SecretValue>;

/// Argon2id cost parameters, recorded in the vault header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VaultKdfParams {
    memory_kib: u32,
    iterations: u32,
    parallelism: u32,
}

impl VaultKdfParams {
    /// Smallest accepted memory cost, 8 MiB.
    pub const MIN_MEMORY_KIB: u32 = 8 * 1024;
    /// Largest accepted memory cost, 256 MiB, so a tampered header cannot
    /// exhaust memory.
    pub const MAX_MEMORY_KIB: u32 = 256 * 1024;
    /// Largest accepted time cost.
    pub const MAX_ITERATIONS: u32 = 16;
    /// Largest accepted parallelism.
    pub const MAX_PARALLELISM: u32 = 16;

    /// Validates cost parameters against the accepted bounds.
    pub fn new(memory_kib: u32, iterations: u32, parallelism: u32) -> Result<Self, SecretError> {
        let in_bounds = (Self::MIN_MEMORY_KIB..=Self::MAX_MEMORY_KIB).contains(&memory_kib)
            && (1..=Self::MAX_ITERATIONS).contains(&iterations)
            && (1..=Self::MAX_PARALLELISM).contains(&parallelism);
        if !in_bounds {
            return Err(SecretError::KdfParamsOutOfBounds);
        }
        Ok(Self {
            memory_kib,
            iterations,
            parallelism,
        })
    }
}

impl Default for VaultKdfParams {
    /// 64 MiB, three passes, one lane.
    fn default() -> Self {
        Self {
            memory_kib: 64 * 1024,
            iterations: 3,
            parallelism: 1,
        }
    }
}

struct Envelope<'a> {
    header: &'a [u8; HEADER_LEN],
    kdf: VaultKdfParams,
    salt: [u8; SALT_LEN],
    nonce: [u8; NONCE_LEN],
    body: &'a [u8],
}

impl<'a> Envelope<'a> {
    fn parse(bytes: &'a [u8]) -> Result<Self, SecretError> {
        let Some((header, body)) = bytes.split_first_chunk::<HEADER_LEN>() else {
            return Err(SecretError::VaultCorrupt("truncated header"));
        };
        if header[..MAGIC.len()] != MAGIC {
            return Err(SecretError::VaultCorrupt("not a vault file"));
        }
        let version = u16::from_le_bytes(field(header, 8));
        if version != FORMAT_VERSION {
            return Err(SecretError::UnsupportedVaultVersion(version));
        }
        if header[10] != KDF_ARGON2ID || header[11] != CIPHER_XCHACHA20_POLY1305 {
            return Err(SecretError::VaultCorrupt("unknown algorithm"));
        }
        let kdf = VaultKdfParams::new(
            u32::from_le_bytes(field(header, 12)),
            u32::from_le_bytes(field(header, 16)),
            u32::from_le_bytes(field(header, 20)),
        )?;
        if body.len() < TAG_LEN {
            return Err(SecretError::VaultCorrupt("truncated ciphertext"));
        }
        Ok(Self {
            header,
            kdf,
            salt: field(header, 24),
            nonce: field(header, 40),
            body,
        })
    }
}

fn field<const N: usize>(header: &[u8; HEADER_LEN], offset: usize) -> [u8; N] {
    let mut bytes = [0; N];
    bytes.copy_from_slice(&header[offset..offset + N]);
    bytes
}

fn encode_header(
    kdf: VaultKdfParams,
    salt: &[u8; SALT_LEN],
    nonce: &[u8; NONCE_LEN],
) -> [u8; HEADER_LEN] {
    let mut header = [0; HEADER_LEN];
    header[..8].copy_from_slice(&MAGIC);
    header[8..10].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
    header[10] = KDF_ARGON2ID;
    header[11] = CIPHER_XCHACHA20_POLY1305;
    header[12..16].copy_from_slice(&kdf.memory_kib.to_le_bytes());
    header[16..20].copy_from_slice(&kdf.iterations.to_le_bytes());
    header[20..24].copy_from_slice(&kdf.parallelism.to_le_bytes());
    header[24..40].copy_from_slice(salt);
    header[40..].copy_from_slice(nonce);
    header
}

fn random<const N: usize>() -> Result<[u8; N], SecretError> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|_| SecretError::Rng)?;
    Ok(bytes)
}

struct Session {
    key: Zeroizing<[u8; KEY_LEN]>,
    salt: [u8; SALT_LEN],
    kdf: VaultKdfParams,
}

impl Session {
    fn derive(
        passphrase: &SecretValue,
        salt: [u8; SALT_LEN],
        kdf: VaultKdfParams,
    ) -> Result<Self, SecretError> {
        let params = Params::new(
            kdf.memory_kib,
            kdf.iterations,
            kdf.parallelism,
            Some(KEY_LEN),
        )
        .map_err(|_| SecretError::KdfParamsOutOfBounds)?;
        let blocks = params.block_count();
        let mut memory = Zeroizing::new(Vec::new());
        memory
            .try_reserve_exact(blocks)
            .map_err(|_| SecretError::KeyDerivation)?;
        memory.resize(blocks, Block::new());
        let mut key = Zeroizing::new([0; KEY_LEN]);
        Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
            .hash_password_into_with_memory(
                passphrase.expose_secret().as_bytes(),
                &salt,
                key.as_mut_slice(),
                memory.as_mut_slice(),
            )
            .map_err(|_| SecretError::KeyDerivation)?;
        Ok(Self { key, salt, kdf })
    }

    fn cipher(&self) -> Result<XChaCha20Poly1305, SecretError> {
        XChaCha20Poly1305::new_from_slice(self.key.as_slice()).map_err(|_| SecretError::Encryption)
    }

    fn seal(&self, entries: &Entries) -> Result<Vec<u8>, SecretError> {
        let nonce = random::<NONCE_LEN>()?;
        let header = encode_header(self.kdf, &self.salt, &nonce);
        let mut body = encode_entries(entries)?;
        self.cipher()?
            .encrypt_in_place(&XNonce::from(nonce), &header, &mut *body)
            .map_err(|_| SecretError::Encryption)?;
        Ok([header.as_slice(), body.as_slice()].concat())
    }

    fn open(&self, envelope: &Envelope<'_>) -> Result<Entries, SecretError> {
        let mut body = Zeroizing::new(envelope.body.to_vec());
        self.cipher()?
            .decrypt_in_place(&XNonce::from(envelope.nonce), envelope.header, &mut *body)
            .map_err(|_| SecretError::VaultAuthentication)?;
        decode_entries(&body)
    }
}

/// The buffer is sized up front, including room for the tag, so it never
/// reallocates and leaves plaintext behind.
fn encode_entries(entries: &Entries) -> Result<Zeroizing<Vec<u8>>, SecretError> {
    let length = 4 + entries
        .iter()
        .map(|(key, value)| 2 + key.as_str().len() + 4 + value.expose_secret().len())
        .sum::<usize>();
    if HEADER_LEN + length + TAG_LEN > MAX_FILE_LEN {
        return Err(SecretError::VaultFull);
    }
    let mut payload = Zeroizing::new(Vec::with_capacity(length + TAG_LEN));
    let count = u32::try_from(entries.len()).map_err(|_| SecretError::VaultFull)?;
    payload.extend_from_slice(&count.to_le_bytes());
    for (key, value) in entries {
        let key = key.as_str().as_bytes();
        let value = value.expose_secret().as_bytes();
        let key_length = u16::try_from(key.len()).map_err(|_| SecretError::VaultFull)?;
        let value_length = u32::try_from(value.len()).map_err(|_| SecretError::VaultFull)?;
        payload.extend_from_slice(&key_length.to_le_bytes());
        payload.extend_from_slice(key);
        payload.extend_from_slice(&value_length.to_le_bytes());
        payload.extend_from_slice(value);
    }
    Ok(payload)
}

fn decode_entries(mut payload: &[u8]) -> Result<Entries, SecretError> {
    let count = u32::from_le_bytes(take_array(&mut payload)?);
    let mut entries = Entries::new();
    for _ in 0..count {
        let key_length = usize::from(u16::from_le_bytes(take_array(&mut payload)?));
        let key = SecretKey::new(take_str(&mut payload, key_length)?).map_err(|_| malformed())?;
        let value_length = usize::try_from(u32::from_le_bytes(take_array(&mut payload)?))
            .map_err(|_| malformed())?;
        let value = SecretValue::new(take_str(&mut payload, value_length)?);
        if entries.insert(key, value).is_some() {
            return Err(malformed());
        }
    }
    if !payload.is_empty() {
        return Err(malformed());
    }
    Ok(entries)
}

fn malformed() -> SecretError {
    SecretError::VaultCorrupt("malformed payload")
}

fn take_array<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], SecretError> {
    let (head, tail) = input.split_first_chunk::<N>().ok_or_else(malformed)?;
    *input = tail;
    Ok(*head)
}

fn take_str<'a>(input: &mut &'a [u8], length: usize) -> Result<&'a str, SecretError> {
    let (head, tail) = input.split_at_checked(length).ok_or_else(malformed)?;
    *input = tail;
    std::str::from_utf8(head).map_err(|_| malformed())
}

fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

#[cfg(unix)]
fn check_private(metadata: &Metadata, reason: &'static str) -> Result<(), SecretError> {
    use std::os::unix::fs::PermissionsExt;
    if metadata.permissions().mode() & 0o077 != 0 {
        return Err(SecretError::UnsafeVaultPath(reason));
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_private(_metadata: &Metadata, _reason: &'static str) -> Result<(), SecretError> {
    Ok(())
}

/// Detects a path swapped between inspection and open.
#[cfg(unix)]
fn check_same_file(inspected: &Metadata, opened: &Metadata) -> Result<(), SecretError> {
    use std::os::unix::fs::MetadataExt;
    if (inspected.dev(), inspected.ino()) != (opened.dev(), opened.ino()) {
        return Err(SecretError::UnsafeVaultPath(
            "vault file changed while being opened",
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_same_file(_inspected: &Metadata, _opened: &Metadata) -> Result<(), SecretError> {
    Ok(())
}

fn check_private_dir(dir: &Path) -> Result<(), SecretError> {
    let metadata = fs::symlink_metadata(dir)?;
    if metadata.file_type().is_symlink() {
        return Err(SecretError::UnsafeVaultPath("vault directory is a symlink"));
    }
    if !metadata.is_dir() {
        return Err(SecretError::UnsafeVaultPath(
            "vault directory is not a directory",
        ));
    }
    check_private(&metadata, "vault directory is accessible to other users")
}

fn create_private_dir(dir: &Path) -> Result<(), SecretError> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir)?;
    check_private_dir(dir)
}

/// Metadata of the vault file, or `None` when absent. Refuses symlinks,
/// non-regular files and anything other users can access.
fn inspect_vault_file(path: &Path) -> Result<Option<Metadata>, SecretError> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if metadata.file_type().is_symlink() {
        return Err(SecretError::UnsafeVaultPath("vault file is a symlink"));
    }
    if !metadata.is_file() {
        return Err(SecretError::UnsafeVaultPath(
            "vault path is not a regular file",
        ));
    }
    check_private(&metadata, "vault file is accessible to other users")?;
    check_private_dir(parent_dir(path))?;
    Ok(Some(metadata))
}

fn read_vault(path: &Path) -> Result<Vec<u8>, SecretError> {
    let inspected = inspect_vault_file(path)?.ok_or(SecretError::VaultNotFound)?;
    let file = File::open(path)?;
    check_same_file(&inspected, &file.metadata()?)?;
    let mut bytes = Vec::new();
    file.take(MAX_FILE_LEN as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > MAX_FILE_LEN {
        return Err(SecretError::VaultCorrupt("file is too large"));
    }
    Ok(bytes)
}

fn write_private_file(path: &Path, contents: &[u8]) -> Result<(), SecretError> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(path)?;
    #[cfg(unix)]
    file.set_permissions(<fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o600))?;
    file.write_all(contents)?;
    file.sync_all()?;
    Ok(())
}

#[cfg(unix)]
fn sync_dir(dir: &Path) -> Result<(), SecretError> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

#[cfg(not(unix))]
fn sync_dir(_dir: &Path) -> Result<(), SecretError> {
    Ok(())
}

#[derive(Clone, Copy)]
enum Publish {
    Create,
    Replace,
}

/// Writes a private temporary file, syncs it, then publishes it atomically.
/// Creation uses a hard link so it can never clobber an existing vault.
fn write_vault(path: &Path, contents: &[u8], publish: Publish) -> Result<(), SecretError> {
    let dir = parent_dir(path);
    check_private_dir(dir)?;
    if matches!(publish, Publish::Replace) && inspect_vault_file(path)?.is_none() {
        return Err(SecretError::VaultNotFound);
    }
    let name = path
        .file_name()
        .ok_or(SecretError::UnsafeVaultPath("vault path has no file name"))?;
    let mut temp_name = OsString::from(".");
    temp_name.push(name);
    temp_name.push(format!(".{:016x}.tmp", u64::from_le_bytes(random()?)));
    let temp = dir.join(temp_name);

    let published = write_private_file(&temp, contents).and_then(|()| match publish {
        Publish::Create => fs::hard_link(&temp, path).map_err(|error| {
            if error.kind() == io::ErrorKind::AlreadyExists {
                SecretError::VaultAlreadyExists
            } else {
                error.into()
            }
        }),
        Publish::Replace => fs::rename(&temp, path).map_err(SecretError::from),
    });
    if published.is_err() || matches!(publish, Publish::Create) {
        let _ = fs::remove_file(&temp);
    }
    published?;
    sync_dir(dir)
}

fn check_new_passphrase(passphrase: &SecretValue) -> Result<(), SecretError> {
    if passphrase.expose_secret().chars().count() < MIN_PASSPHRASE_CHARS {
        return Err(SecretError::WeakPassphrase);
    }
    Ok(())
}

fn open_with_passphrase(
    path: &Path,
    passphrase: &SecretValue,
) -> Result<(Session, Entries), SecretError> {
    let bytes = read_vault(path)?;
    let envelope = Envelope::parse(&bytes)?;
    let session = Session::derive(passphrase, envelope.salt, envelope.kdf)?;
    let entries = session.open(&envelope)?;
    Ok((session, entries))
}

/// [`SecretStore`] in an `Argon2id` + `XChaCha20-Poly1305` encrypted file.
///
/// Only the derived key is held in memory, and only while unlocked. The
/// passphrase is never retained and entries are decrypted per operation.
pub struct EncryptedVault {
    path: PathBuf,
    kdf: VaultKdfParams,
    session: Mutex<Option<Session>>,
}

impl EncryptedVault {
    /// A locked vault at `path` with default KDF costs. Touches nothing.
    #[must_use]
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self::with_kdf_params(path, VaultKdfParams::default())
    }

    /// Like [`EncryptedVault::new`], with the costs that
    /// [`create`](Self::create) and
    /// [`change_passphrase`](Self::change_passphrase) will record.
    #[must_use]
    pub fn with_kdf_params(path: impl Into<PathBuf>, kdf: VaultKdfParams) -> Self {
        Self {
            path: path.into(),
            kdf,
            session: Mutex::new(None),
        }
    }

    /// `<data dir>/vault/secrets.vault`, or `None` without a home directory.
    #[must_use]
    pub fn default_path() -> Option<PathBuf> {
        ProjectDirs::from("dev", "echobot", "echobot")
            .map(|dirs| dirs.data_dir().join("vault").join("secrets.vault"))
    }

    /// Whether a derived key is held.
    #[must_use]
    pub fn is_unlocked(&self) -> bool {
        guard(&self.session).is_some()
    }

    /// Creates an empty vault and leaves it unlocked. Never overwrites.
    pub fn create(&self, passphrase: &SecretValue) -> Result<(), SecretError> {
        check_new_passphrase(passphrase)?;
        let mut slot = guard(&self.session);
        create_private_dir(parent_dir(&self.path))?;
        if inspect_vault_file(&self.path)?.is_some() {
            return Err(SecretError::VaultAlreadyExists);
        }
        let session = Session::derive(passphrase, random()?, self.kdf)?;
        write_vault(&self.path, &session.seal(&Entries::new())?, Publish::Create)?;
        *slot = Some(session);
        Ok(())
    }

    /// Verifies the passphrase against the file and keeps the derived key.
    /// Any earlier session is discarded first, so failure leaves it locked.
    pub fn unlock(&self, passphrase: &SecretValue) -> Result<(), SecretError> {
        let mut slot = guard(&self.session);
        *slot = None;
        let (session, _) = open_with_passphrase(&self.path, passphrase)?;
        *slot = Some(session);
        Ok(())
    }

    /// Discards and zeroizes the derived key.
    pub fn lock(&self) {
        *guard(&self.session) = None;
    }

    /// Re-encrypts every entry under `new` with a fresh salt and nonce.
    pub fn change_passphrase(
        &self,
        current: &SecretValue,
        new: &SecretValue,
    ) -> Result<(), SecretError> {
        check_new_passphrase(new)?;
        let mut slot = guard(&self.session);
        let (_, entries) = open_with_passphrase(&self.path, current)?;
        let session = Session::derive(new, random()?, self.kdf)?;
        write_vault(&self.path, &session.seal(&entries)?, Publish::Replace)?;
        *slot = Some(session);
        Ok(())
    }

    /// Key names and masked values of every entry.
    pub fn list_masked(&self) -> Result<Vec<(SecretKey, MaskedSecret)>, SecretError> {
        let entries = self.entries(&mut guard(&self.session))?;
        Ok(entries
            .into_iter()
            .map(|(key, value)| (key, value.masked_last4()))
            .collect())
    }

    /// Decrypts the current file with the cached key. Locks if another writer
    /// has since re-keyed the file.
    fn entries(&self, slot: &mut Option<Session>) -> Result<Entries, SecretError> {
        let Some(session) = slot.as_ref() else {
            return Err(match inspect_vault_file(&self.path)? {
                Some(_) => SecretError::VaultLocked,
                None => SecretError::VaultNotFound,
            });
        };
        let bytes = read_vault(&self.path)?;
        let envelope = Envelope::parse(&bytes)?;
        if envelope.salt != session.salt || envelope.kdf != session.kdf {
            *slot = None;
            return Err(SecretError::VaultLocked);
        }
        session.open(&envelope)
    }

    fn save(&self, slot: &Option<Session>, entries: &Entries) -> Result<(), SecretError> {
        let session = slot.as_ref().ok_or(SecretError::VaultLocked)?;
        write_vault(&self.path, &session.seal(entries)?, Publish::Replace)
    }
}

impl SecretStore for EncryptedVault {
    fn set(&self, key: &SecretKey, value: SecretValue) -> Result<(), SecretError> {
        value.check_storable()?;
        let mut slot = guard(&self.session);
        let mut entries = self.entries(&mut slot)?;
        entries.insert(key.clone(), value);
        self.save(&slot, &entries)
    }

    fn get(&self, key: &SecretKey) -> Result<Option<SecretValue>, SecretError> {
        Ok(self.entries(&mut guard(&self.session))?.remove(key))
    }

    fn delete(&self, key: &SecretKey) -> Result<bool, SecretError> {
        let mut slot = guard(&self.session);
        let mut entries = self.entries(&mut slot)?;
        if entries.remove(key).is_none() {
            return Ok(false);
        }
        self.save(&slot, &entries)?;
        Ok(true)
    }

    fn backend_kind(&self) -> SecretBackendKind {
        SecretBackendKind::EncryptedVault
    }

    fn status(&self) -> SecretStoreStatus {
        let unlocked = self.is_unlocked();
        match inspect_vault_file(&self.path) {
            Ok(Some(_)) if unlocked => SecretStoreStatus::VaultUnlocked,
            Ok(Some(_)) => SecretStoreStatus::VaultLocked,
            Ok(None) => SecretStoreStatus::VaultNotCreated,
            Err(_) => SecretStoreStatus::Unavailable,
        }
    }
}
