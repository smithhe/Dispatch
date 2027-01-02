//! Cryptographic primitives for opaque token generation, domain-separated SHA-256
//! hashing, constant-time digest comparison, and secret-redacted wrappers.

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD as BASE64_STANDARD, URL_SAFE_NO_PAD};
use rand::TryRngCore as _;
use rand::rngs::OsRng;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use ring::hkdf;
use sha2::{Digest as _, Sha256};
use subtle::ConstantTimeEq as _;
use thiserror::Error;
use zeroize::Zeroizing;

pub const WEB_SESSION_TOKEN_PREFIX: &str = "dsp_sess_";
pub const NATIVE_OWNER_TOKEN_PREFIX: &str = "dsp_own_";
pub const WORKER_TOKEN_PREFIX: &str = "dsp_wrk_";
pub const CSRF_TOKEN_PREFIX: &str = "dsp_csrf_";
pub const OIDC_TX_COOKIE_PREFIX: &str = "dsp_tx_";
pub const DESKTOP_FLOW_VERIFIER_PREFIX: &str = "dsp_fv_";

const DOMAIN_WEB_SESSION: &[u8] = b"dispatch:web-session:v1";
const DOMAIN_NATIVE_OWNER: &[u8] = b"dispatch:native-owner-token:v1";
const DOMAIN_WORKER_TOKEN: &[u8] = b"dispatch:worker-token:v1";
const DOMAIN_CSRF_TOKEN: &[u8] = b"dispatch:csrf-token:v1";
const DOMAIN_SESSION_CSRF_DERIVE: &[u8] = b"dispatch:session-csrf-derive:v1";
const DOMAIN_OIDC_STATE: &[u8] = b"dispatch:oidc-state:v1";
const DOMAIN_OIDC_TX: &[u8] = b"dispatch:oidc-tx:v1";
const DOMAIN_DESKTOP_FLOW_VERIFIER: &[u8] = b"dispatch:desktop-flow-verifier:v1";

#[derive(Debug, Error)]
pub enum CryptoError {
    #[error("operating system CSPRNG failed")]
    RngUnavailable,
    #[error("secret encryption failed")]
    EncryptionFailed,
    #[error("secret decryption failed")]
    DecryptionFailed,
    #[error("invalid secret encryption nonce length")]
    InvalidNonce,
    #[error("secret master key could not be persisted or read")]
    KeyPersistenceFailed,
    #[error(
        "secret master key file `{}` has overly permissive permissions (mode {mode:04o}; expected 0600)",
        path.display()
    )]
    InsecureKeyFilePermissions { path: std::path::PathBuf, mode: u32 },
    #[error("secret master key file `{}` rejected: {reason}", path.display())]
    InvalidKeyFile {
        path: std::path::PathBuf,
        reason: &'static str,
    },
}

const MAX_KEY_FILE_BYTES: usize = 1024;

const PROVIDER_SECRET_HKDF_SALT: &[u8] = b"dispatch:provider-secrets-master-key:v1";
const PROVIDER_SECRET_HKDF_INFO: &[u8] = b"dispatch:aes-256-gcm:v1";

/// Authenticated AES-256-GCM cipher for encrypting runtime provider secrets at rest.
///
/// Uses HKDF-SHA256 key derivation, per-write OS CSPRNG 96-bit nonces, and caller-supplied
/// Additional Authenticated Data (AAD) binding every ciphertext to its `(org_id, runtime_kind)`.
#[derive(Clone)]
pub struct SecretCipher {
    key_bytes: Zeroizing<[u8; 32]>,
}

impl fmt::Debug for SecretCipher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecretCipher")
            .field("key", &"[REDACTED]")
            .finish()
    }
}

impl SecretCipher {
    /// Constructs a [`SecretCipher`] from a raw 32-byte key.
    pub fn from_raw_key(key: [u8; 32]) -> Self {
        Self {
            key_bytes: Zeroizing::new(key),
        }
    }

    /// Derives a 32-byte AES-256-GCM key from arbitrary master secret material via HKDF-SHA256.
    pub fn from_master_material(material: &[u8]) -> Self {
        let salt = hkdf::Salt::new(hkdf::HKDF_SHA256, PROVIDER_SECRET_HKDF_SALT);
        let prk = salt.extract(material);
        let info = [PROVIDER_SECRET_HKDF_INFO];
        let mut derived = Zeroizing::new([0u8; 32]);
        let expanded = prk
            .expand(&info, HkdfKeyLen32)
            .ok()
            .and_then(|okm| okm.fill(derived.as_mut()).ok())
            .is_some();
        if !expanded {
            let mut hasher = Sha256::new();
            hasher.update(PROVIDER_SECRET_HKDF_SALT);
            hasher.update(material);
            derived.copy_from_slice(&hasher.finalize());
        }
        Self { key_bytes: derived }
    }

    /// Decodes a configured master key string (accepts standard/URL-safe base64, 64-char hex, or
    /// arbitrary passphrase material derived via HKDF-SHA256).
    pub fn from_env_value(raw: &str) -> Self {
        let trimmed = raw.trim();
        if let Ok(decoded) = BASE64_STANDARD
            .decode(trimmed)
            .or_else(|_| URL_SAFE_NO_PAD.decode(trimmed))
            .map(Zeroizing::new)
            && decoded.len() == 32
        {
            let mut key = Zeroizing::new([0u8; 32]);
            key.copy_from_slice(decoded.as_slice());
            return Self { key_bytes: key };
        }
        if trimmed.len() == 64 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
            let mut key = Zeroizing::new([0u8; 32]);
            let mut ok = true;
            for (idx, chunk) in trimmed.as_bytes().as_chunks::<2>().0.iter().enumerate() {
                if let Ok(s) = std::str::from_utf8(chunk)
                    && let Ok(byte) = u8::from_str_radix(s, 16)
                {
                    key[idx] = byte;
                } else {
                    ok = false;
                    break;
                }
            }
            if ok {
                return Self { key_bytes: key };
            }
        }
        Self::from_master_material(trimmed.as_bytes())
    }

    /// Generates an ephemeral random 256-bit AES-GCM key from the OS CSPRNG.
    pub fn generate_ephemeral() -> Result<Self, CryptoError> {
        let mut key = Zeroizing::new([0u8; 32]);
        OsRng
            .try_fill_bytes(key.as_mut())
            .map_err(|_| CryptoError::RngUnavailable)?;
        Ok(Self { key_bytes: key })
    }

    /// Loads the cipher key from `DISPATCH_SECRETS_MASTER_KEY` when present, or loads/creates a
    /// `0600` key file under `key_file_path` if supplied, failing closed if the key file cannot
    /// be read or persisted. When neither `env_key` nor `key_file_path` is provided, generates an
    /// ephemeral OS CSPRNG key for in-memory/test instances.
    pub fn load_or_generate(
        env_key: Option<&str>,
        key_file_path: Option<&std::path::Path>,
    ) -> Result<Self, CryptoError> {
        if let Some(raw) = env_key.map(str::trim).filter(|s| !s.is_empty()) {
            return Ok(Self::from_env_value(raw));
        }
        if let Some(path) = key_file_path {
            if let Some(existing) = read_restricted_secret_file(path)? {
                return Ok(Self::from_env_value(existing.as_str()));
            }
            let generated = Self::generate_ephemeral()?;
            #[cfg(unix)]
            let expected_euid = rustix::process::geteuid().as_raw();
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                ensure_key_parent_dir(
                    path,
                    parent,
                    #[cfg(unix)]
                    expected_euid,
                )?;
            } else {
                #[cfg(unix)]
                validate_key_parent_dir_on_load(path, expected_euid)?;
            }
            let encoded = Zeroizing::new(URL_SAFE_NO_PAD.encode(generated.key_bytes.as_slice()));
            match write_restricted_secret_file(path, encoded.as_bytes()) {
                Ok(()) => return Ok(generated),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                    let Some(existing) = read_restricted_secret_file(path)? else {
                        return Err(CryptoError::KeyPersistenceFailed);
                    };
                    return Ok(Self::from_env_value(existing.as_str()));
                }
                Err(_) => return Err(CryptoError::KeyPersistenceFailed),
            }
        }
        Self::generate_ephemeral()
    }

    /// Encrypts `plaintext` with a fresh random 96-bit nonce and authenticates `aad`.
    /// Returns `(ciphertext_with_tag, nonce_12_bytes)`.
    pub fn encrypt(&self, aad: &[u8], plaintext: &[u8]) -> Result<(Vec<u8>, Vec<u8>), CryptoError> {
        let mut nonce_bytes = [0u8; NONCE_LEN];
        OsRng
            .try_fill_bytes(&mut nonce_bytes)
            .map_err(|_| CryptoError::RngUnavailable)?;
        let unbound = UnboundKey::new(&AES_256_GCM, self.key_bytes.as_slice())
            .map_err(|_| CryptoError::EncryptionFailed)?;
        let key = LessSafeKey::new(unbound);
        let nonce = Nonce::assume_unique_for_key(nonce_bytes);
        let mut in_out = Zeroizing::new(plaintext.to_vec());
        key.seal_in_place_append_tag(nonce, Aad::from(aad), &mut *in_out)
            .map_err(|_| CryptoError::EncryptionFailed)?;
        Ok((std::mem::take(&mut *in_out), nonce_bytes.to_vec()))
    }

    /// Decrypts and authenticates `ciphertext_with_tag` using `nonce_bytes` and `aad`.
    pub fn decrypt(
        &self,
        aad: &[u8],
        ciphertext_with_tag: &[u8],
        nonce_bytes: &[u8],
    ) -> Result<Zeroizing<Vec<u8>>, CryptoError> {
        let nonce_arr: [u8; NONCE_LEN] = nonce_bytes
            .try_into()
            .map_err(|_| CryptoError::InvalidNonce)?;
        let unbound = UnboundKey::new(&AES_256_GCM, self.key_bytes.as_slice())
            .map_err(|_| CryptoError::DecryptionFailed)?;
        let key = LessSafeKey::new(unbound);
        let nonce = Nonce::assume_unique_for_key(nonce_arr);
        let mut in_out = Zeroizing::new(ciphertext_with_tag.to_vec());
        let plain_len = key
            .open_in_place(nonce, Aad::from(aad), in_out.as_mut_slice())
            .map_err(|_| CryptoError::DecryptionFailed)?
            .len();
        in_out.truncate(plain_len);
        Ok(in_out)
    }

    /// Convenience helper decrypting UTF-8 secret text into a [`SecretToken`].
    pub fn decrypt_token(
        &self,
        aad: &[u8],
        ciphertext_with_tag: &[u8],
        nonce_bytes: &[u8],
    ) -> Result<SecretToken, CryptoError> {
        let mut plain = self.decrypt(aad, ciphertext_with_tag, nonce_bytes)?;
        let text = String::from_utf8(std::mem::take(&mut *plain)).map_err(|err| {
            let _zeroized = Zeroizing::new(err.into_bytes());
            CryptoError::DecryptionFailed
        })?;
        Ok(SecretToken::new(text))
    }
}

struct HkdfKeyLen32;

impl hkdf::KeyType for HkdfKeyLen32 {
    fn len(&self) -> usize {
        32
    }
}

fn normalize_key_parent_dir(parent: &std::path::Path) -> std::path::PathBuf {
    let normalized: std::path::PathBuf = parent.components().collect();
    if normalized.as_os_str().is_empty() {
        std::path::PathBuf::from(".")
    } else {
        normalized
    }
}

#[cfg(unix)]
fn is_trusted_parent_uid(parent_uid: u32, expected_euid: u32) -> bool {
    parent_uid == expected_euid || parent_uid == 0
}

#[cfg(unix)]
fn is_allowed_intermediate_symlink_uid(symlink_uid: u32) -> bool {
    symlink_uid == 0
}

#[cfg(unix)]
fn validate_key_parent_metadata(
    key_path: &std::path::Path,
    parent_meta: &std::fs::Metadata,
    expected_euid: u32,
) -> Result<(), CryptoError> {
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

    if parent_meta.file_type().is_symlink() {
        return Err(CryptoError::InvalidKeyFile {
            path: key_path.to_path_buf(),
            reason: "key file parent directory must not be a symlink",
        });
    }
    if !parent_meta.is_dir() {
        return Err(CryptoError::InvalidKeyFile {
            path: key_path.to_path_buf(),
            reason: "key file parent must be a directory",
        });
    }
    if !is_trusted_parent_uid(parent_meta.uid(), expected_euid) {
        return Err(CryptoError::InvalidKeyFile {
            path: key_path.to_path_buf(),
            reason: "key file parent directory must be owned by the current effective user or root",
        });
    }
    let parent_mode = parent_meta.permissions().mode();
    let is_sticky = (parent_mode & 0o1000) != 0;
    let is_group_or_world_writable = (parent_mode & 0o022) != 0;
    if is_group_or_world_writable && !is_sticky {
        return Err(CryptoError::InvalidKeyFile {
            path: key_path.to_path_buf(),
            reason: "key file parent directory must not be group- or world-writable without the sticky bit",
        });
    }
    Ok(())
}

#[cfg(unix)]
fn validate_key_parent_dir_on_load(
    key_path: &std::path::Path,
    expected_euid: u32,
) -> Result<(), CryptoError> {
    let parent = match key_path.parent() {
        Some(p) if !p.as_os_str().is_empty() => normalize_key_parent_dir(p),
        _ => std::path::PathBuf::from("."),
    };
    let parent = walk_key_parent_ancestors(key_path, &parent, expected_euid, false)?;
    let parent_meta =
        std::fs::symlink_metadata(&parent).map_err(|_| CryptoError::KeyPersistenceFailed)?;
    validate_key_parent_metadata(key_path, &parent_meta, expected_euid)
}

fn read_restricted_secret_file(
    path: &std::path::Path,
) -> Result<Option<Zeroizing<String>>, CryptoError> {
    #[cfg(unix)]
    {
        let expected_euid = rustix::process::geteuid().as_raw();
        read_restricted_secret_file_with_expected_euid(path, expected_euid)
    }
    #[cfg(not(unix))]
    {
        read_restricted_secret_file_inner(path)
    }
}

#[cfg(unix)]
fn read_restricted_secret_file_with_expected_euid(
    path: &std::path::Path,
    expected_euid: u32,
) -> Result<Option<Zeroizing<String>>, CryptoError> {
    read_restricted_secret_file_inner(path, expected_euid)
}

fn read_restricted_secret_file_inner(
    path: &std::path::Path,
    #[cfg(unix)] expected_euid: u32,
) -> Result<Option<Zeroizing<String>>, CryptoError> {
    use std::io::Read as _;

    let sym_meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(CryptoError::KeyPersistenceFailed),
    };
    #[cfg(unix)]
    validate_key_parent_dir_on_load(path, expected_euid)?;

    if sym_meta.file_type().is_symlink() {
        return Err(CryptoError::InvalidKeyFile {
            path: path.to_path_buf(),
            reason: "key file must not be a symlink",
        });
    }
    if !sym_meta.file_type().is_file() {
        return Err(CryptoError::InvalidKeyFile {
            path: path.to_path_buf(),
            reason: "key file must be a regular file",
        });
    }

    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }

    let file = match opts.open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        #[cfg(unix)]
        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => {
            return Err(CryptoError::InvalidKeyFile {
                path: path.to_path_buf(),
                reason: "key file must not be a symlink",
            });
        }
        Err(_) => return Err(CryptoError::KeyPersistenceFailed),
    };

    let fmeta = file
        .metadata()
        .map_err(|_| CryptoError::KeyPersistenceFailed)?;
    if !fmeta.file_type().is_file() {
        return Err(CryptoError::InvalidKeyFile {
            path: path.to_path_buf(),
            reason: "key file must be a regular file",
        });
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
        if fmeta.uid() != expected_euid {
            return Err(CryptoError::InvalidKeyFile {
                path: path.to_path_buf(),
                reason: "key file must be owned by the current effective user",
            });
        }
        let mode = fmeta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(CryptoError::InsecureKeyFilePermissions {
                path: path.to_path_buf(),
                mode,
            });
        }
    }

    let mut buf = Zeroizing::new(Vec::new());
    file.take((MAX_KEY_FILE_BYTES as u64) + 1)
        .read_to_end(&mut buf)
        .map_err(|_| CryptoError::KeyPersistenceFailed)?;
    if buf.len() > MAX_KEY_FILE_BYTES {
        return Err(CryptoError::InvalidKeyFile {
            path: path.to_path_buf(),
            reason: "key file exceeds maximum allowed size (1024 bytes)",
        });
    }

    let text = Zeroizing::new(String::from_utf8(std::mem::take(&mut *buf)).map_err(|err| {
        let _zeroized = Zeroizing::new(err.into_bytes());
        CryptoError::InvalidKeyFile {
            path: path.to_path_buf(),
            reason: "key file is not valid UTF-8",
        }
    })?);
    if text.trim().is_empty() {
        return Err(CryptoError::InvalidKeyFile {
            path: path.to_path_buf(),
            reason: "key file must not be empty",
        });
    }
    Ok(Some(text))
}

#[cfg(unix)]
fn is_shared_system_dir(path: &std::path::Path, meta: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt as _;

    // Sticky-bit directories (for example `/tmp`, `/var/tmp`, `/dev/shm`) are shared.
    if meta.permissions().mode() & 0o1000 != 0 {
        return true;
    }

    let is_known_shared = |p: &std::path::Path| -> bool {
        p.parent().is_none()
            || matches!(
                p.to_str(),
                Some(
                    "/" | "/tmp"
                        | "/private/tmp"
                        | "/var"
                        | "/var/tmp"
                        | "/private/var/tmp"
                        | "/dev"
                        | "/dev/shm"
                        | "/etc"
                        | "/usr"
                        | "/home"
                        | "/Users"
                        | "/run"
                )
            )
    };

    if is_known_shared(path) {
        return true;
    }

    let env_tmp = std::env::temp_dir();
    if path == env_tmp {
        return true;
    }
    if let Ok(canon) = std::fs::canonicalize(path) {
        if is_known_shared(&canon) {
            return true;
        }
        if let Ok(canon_tmp) = std::fs::canonicalize(&env_tmp)
            && canon == canon_tmp
        {
            return true;
        }
    }
    false
}

#[cfg(unix)]
fn open_key_parent_dir_nofollow(
    key_path: &std::path::Path,
    parent: &std::path::Path,
) -> Result<Option<std::fs::File>, CryptoError> {
    use std::os::unix::fs::OpenOptionsExt as _;

    match std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
        .open(parent)
    {
        Ok(file) => Ok(Some(file)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => Err(CryptoError::InvalidKeyFile {
            path: key_path.to_path_buf(),
            reason: "key file parent directory must not be a symlink",
        }),
        Err(err) if err.raw_os_error() == Some(libc::ENOTDIR) => {
            match std::fs::symlink_metadata(parent) {
                Ok(meta) if meta.file_type().is_symlink() => Err(CryptoError::InvalidKeyFile {
                    path: key_path.to_path_buf(),
                    reason: "key file parent directory must not be a symlink",
                }),
                Ok(meta) if !meta.is_dir() => Err(CryptoError::InvalidKeyFile {
                    path: key_path.to_path_buf(),
                    reason: "key file parent must be a directory",
                }),
                _ => Err(CryptoError::KeyPersistenceFailed),
            }
        }
        Err(_) => Err(CryptoError::KeyPersistenceFailed),
    }
}

#[cfg(unix)]
fn create_key_parent_component(
    key_path: &std::path::Path,
    dir: &std::path::Path,
    expected_euid: u32,
) -> Result<(), CryptoError> {
    use std::os::unix::fs::DirBuilderExt as _;

    match std::fs::DirBuilder::new().mode(0o700).create(dir) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            let meta =
                std::fs::symlink_metadata(dir).map_err(|_| CryptoError::KeyPersistenceFailed)?;
            validate_key_parent_metadata(key_path, &meta, expected_euid)
        }
        Err(_) => Err(CryptoError::KeyPersistenceFailed),
    }
}

#[cfg(unix)]
fn walk_key_parent_ancestors(
    key_path: &std::path::Path,
    parent: &std::path::Path,
    expected_euid: u32,
    create_missing: bool,
) -> Result<std::path::PathBuf, CryptoError> {
    use std::os::unix::fs::MetadataExt as _;
    use std::path::{Component, Path, PathBuf};

    const MAX_SYMLINKS: usize = 40;

    // Reject traversal before creating anything, including when `..` is the leaf.
    let check_components = |path: &Path| {
        if path.components().any(|c| c == Component::ParentDir) {
            return Err(CryptoError::InvalidKeyFile {
                path: key_path.to_path_buf(),
                reason: "key file parent directory must not contain `..`",
            });
        }
        Ok(())
    };
    check_components(parent)?;

    // The caller checks the leaf separately and never follows a symlink there.
    let mut components = parent.components();
    let leaf = components
        .next_back()
        .ok_or(CryptoError::KeyPersistenceFailed)?;
    let mut pending: Vec<_> = components
        .rev()
        .map(|c| (c.as_os_str().to_owned(), create_missing))
        .collect();
    // Relative paths with and without an explicit `./` share the same ancestor.
    if matches!(parent.components().next(), Some(Component::Normal(_))) {
        pending.push((".".into(), false));
    }
    let mut current = PathBuf::new();
    let mut symlinks = 0;
    while let Some((component, can_create)) = pending.pop() {
        current.push(component);
        let meta = match std::fs::symlink_metadata(&current) {
            Ok(meta) => meta,
            Err(err) if can_create && err.kind() == std::io::ErrorKind::NotFound => {
                create_key_parent_component(key_path, &current, expected_euid)?;
                continue;
            }
            Err(_) => return Err(CryptoError::KeyPersistenceFailed),
        };
        if !meta.file_type().is_symlink() {
            validate_key_parent_metadata(key_path, &meta, expected_euid)?;
            continue;
        }
        if !is_allowed_intermediate_symlink_uid(meta.uid()) {
            return Err(CryptoError::InvalidKeyFile {
                path: key_path.to_path_buf(),
                reason: "key file parent path must not traverse a non-root-owned symlink",
            });
        }

        // Walk system aliases such as macOS /var -> private/var one component at a time.
        // Never create a missing link target or skip checks on a nested link.
        symlinks += 1;
        if symlinks > MAX_SYMLINKS {
            return Err(CryptoError::KeyPersistenceFailed);
        }
        let target = std::fs::read_link(&current).map_err(|_| CryptoError::KeyPersistenceFailed)?;
        check_components(&target)?;
        current.pop();
        pending.extend(
            target
                .components()
                .rev()
                .map(|c| (c.as_os_str().to_owned(), false)),
        );
    }
    current.push(leaf);
    Ok(current)
}

fn ensure_key_parent_dir(
    key_path: &std::path::Path,
    parent: &std::path::Path,
    #[cfg(unix)] expected_euid: u32,
) -> Result<(), CryptoError> {
    // Strip trailing `/` and `.` segments before `O_NOFOLLOW` / `symlink_metadata` so POSIX
    // path resolution never follows a symlinked parent directory via `/path/link/` or
    // `/path/link/.`.
    let norm_parent = normalize_key_parent_dir(parent);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        let target_dir = walk_key_parent_ancestors(key_path, &norm_parent, expected_euid, true)?;
        let file = match open_key_parent_dir_nofollow(key_path, &target_dir)? {
            Some(file) => file,
            None => {
                create_key_parent_component(key_path, &target_dir, expected_euid)?;
                open_key_parent_dir_nofollow(key_path, &target_dir)?
                    .ok_or(CryptoError::KeyPersistenceFailed)?
            }
        };

        let meta = file
            .metadata()
            .map_err(|_| CryptoError::KeyPersistenceFailed)?;
        validate_key_parent_metadata(key_path, &meta, expected_euid)?;
        if !is_shared_system_dir(&target_dir, &meta) && (meta.permissions().mode() & 0o077 != 0) {
            file.set_permissions(std::fs::Permissions::from_mode(0o700))
                .map_err(|_| CryptoError::KeyPersistenceFailed)?;
        }
        Ok(())
    }

    #[cfg(not(unix))]
    {
        let pre_existing_meta = match std::fs::symlink_metadata(&norm_parent) {
            Ok(meta) => Some(meta),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
            Err(_) => return Err(CryptoError::KeyPersistenceFailed),
        };

        let meta = match pre_existing_meta {
            None => {
                std::fs::create_dir_all(&norm_parent)
                    .map_err(|_| CryptoError::KeyPersistenceFailed)?;
                std::fs::symlink_metadata(&norm_parent)
                    .map_err(|_| CryptoError::KeyPersistenceFailed)?
            }
            Some(meta) => meta,
        };
        if meta.file_type().is_symlink() {
            return Err(CryptoError::InvalidKeyFile {
                path: key_path.to_path_buf(),
                reason: "key file parent directory must not be a symlink",
            });
        }
        if !meta.is_dir() {
            return Err(CryptoError::InvalidKeyFile {
                path: key_path.to_path_buf(),
                reason: "key file parent must be a directory",
            });
        }
        Ok(())
    }
}

fn write_restricted_secret_file(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let mut file = opts.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

/// Wrapper for sensitive bearer tokens, session cookies, and one-time verifiers.
///
/// - Never renders secret bytes in [`fmt::Debug`].
/// - Intentionally omits [`fmt::Display`] so callers cannot accidentally log it with `%`.
/// - Zeroizes backing memory on drop via `zeroize::Zeroizing` (preventing dead-store elimination).
/// - Compares equality in constant time.
#[derive(Clone)]
pub struct SecretToken(Zeroizing<String>);

impl SecretToken {
    pub fn new(value: impl Into<String>) -> Self {
        Self(Zeroizing::new(value.into()))
    }

    pub fn expose(&self) -> &str {
        self.0.as_str()
    }

    pub fn is_empty(&self) -> bool {
        self.0.trim().is_empty()
    }
}

impl PartialEq for SecretToken {
    fn eq(&self, other: &Self) -> bool {
        constant_time_eq_str(self.0.as_str(), other.0.as_str())
    }
}

impl Eq for SecretToken {}

impl fmt::Debug for SecretToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Generates a prefixed opaque secret token containing `random_bytes` of OS CSPRNG entropy,
/// encoded as URL-safe unpadded base64.
pub fn generate_secret_token(
    prefix: &str,
    random_bytes: usize,
) -> Result<SecretToken, CryptoError> {
    let mut buf = Zeroizing::new(vec![0u8; random_bytes]);
    OsRng
        .try_fill_bytes(&mut buf)
        .map_err(|_| CryptoError::RngUnavailable)?;
    let encoded = Zeroizing::new(URL_SAFE_NO_PAD.encode(&*buf));
    let mut combined = Zeroizing::new(String::with_capacity(prefix.len() + encoded.len()));
    combined.push_str(prefix);
    combined.push_str(&encoded);
    Ok(SecretToken(combined))
}

/// Generates a prefixed public identifier (`<prefix><lowercase hex>`) safe for domain IDs
/// such as `CredentialId` and session IDs.
pub fn generate_public_id(prefix: &str, random_bytes: usize) -> Result<String, CryptoError> {
    let mut buf = vec![0u8; random_bytes];
    OsRng
        .try_fill_bytes(&mut buf)
        .map_err(|_| CryptoError::RngUnavailable)?;
    let mut out = String::with_capacity(prefix.len() + random_bytes * 2);
    out.push_str(prefix);
    for byte in &buf {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    Ok(out)
}

/// Computes a domain-separated SHA-256 digest so hashes can never collide across credential types.
pub fn hash_with_domain(domain: &[u8], secret: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(domain);
    hasher.update(b"\x00");
    hasher.update(secret.as_bytes());
    hasher.finalize().into()
}

pub fn hash_web_session_token(raw: &str) -> [u8; 32] {
    hash_with_domain(DOMAIN_WEB_SESSION, raw)
}

pub fn hash_native_owner_token(raw: &str) -> [u8; 32] {
    hash_with_domain(DOMAIN_NATIVE_OWNER, raw)
}

pub fn hash_worker_token(raw: &str) -> [u8; 32] {
    hash_with_domain(DOMAIN_WORKER_TOKEN, raw)
}

pub fn hash_csrf_token(raw: &str) -> [u8; 32] {
    hash_with_domain(DOMAIN_CSRF_TOKEN, raw)
}

/// Deterministically derives a stable, preimage-resistant CSRF token bound to a specific
/// `(session_id, raw_session_token)` pair.
///
/// Because `raw_session_token` is a 256-bit CSPRNG secret held only in the `HttpOnly`
/// session cookie, knowing the derived CSRF token reveals nothing about the session cookie
/// while keeping `GET /api/v1/auth/csrf` completely safe, idempotent, and restart-stable.
pub fn derive_session_csrf_token(session_id: &str, raw_session_token: &str) -> SecretToken {
    let mut hasher = Sha256::new();
    hasher.update(DOMAIN_SESSION_CSRF_DERIVE);
    hasher.update(b"\x00");
    hasher.update(session_id.as_bytes());
    hasher.update(b"\x00");
    hasher.update(raw_session_token.as_bytes());
    let digest = Zeroizing::new(<[u8; 32]>::from(hasher.finalize()));
    let encoded = Zeroizing::new(URL_SAFE_NO_PAD.encode(digest.as_slice()));
    let mut combined = Zeroizing::new(String::with_capacity(
        CSRF_TOKEN_PREFIX.len() + encoded.len(),
    ));
    combined.push_str(CSRF_TOKEN_PREFIX);
    combined.push_str(&encoded);
    SecretToken(combined)
}

pub fn hash_oidc_state(raw: &str) -> [u8; 32] {
    hash_with_domain(DOMAIN_OIDC_STATE, raw)
}

pub fn hash_oidc_tx_cookie(raw: &str) -> [u8; 32] {
    hash_with_domain(DOMAIN_OIDC_TX, raw)
}

pub fn hash_desktop_flow_verifier(raw: &str) -> [u8; 32] {
    hash_with_domain(DOMAIN_DESKTOP_FLOW_VERIFIER, raw)
}

/// Constant-time comparison for fixed-length SHA-256 digests.
pub fn constant_time_eq_digest(lhs: &[u8; 32], rhs: &[u8; 32]) -> bool {
    bool::from(lhs.ct_eq(rhs))
}

/// Constant-time string comparison via SHA-256 digest + byte equality so variable-length
/// values (such as OIDC `sub` claims) do not leak prefix length through timing.
pub fn constant_time_eq_str(lhs: &str, rhs: &str) -> bool {
    let lhs_digest: [u8; 32] = Sha256::digest(lhs.as_bytes()).into();
    let rhs_digest: [u8; 32] = Sha256::digest(rhs.as_bytes()).into();
    bool::from(lhs_digest.ct_eq(&rhs_digest) & lhs.as_bytes().ct_eq(rhs.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_token_redacts_debug_output_and_compares_in_constant_time() {
        let token = SecretToken::new("dsp_wrk_super_secret_token_value");
        let same = SecretToken::new("dsp_wrk_super_secret_token_value");
        let diff = SecretToken::new("dsp_wrk_different_secret_value");
        assert_eq!(token, same);
        assert_ne!(token, diff);

        let rendered = format!("{token:?}");
        assert_eq!(rendered, "[REDACTED]");
        assert!(!rendered.contains("super_secret_token_value"));
    }

    #[test]
    fn domain_separated_hashes_never_collide_across_credential_types() {
        let raw = "same-input-material";
        assert_ne!(hash_web_session_token(raw), hash_native_owner_token(raw));
        assert_ne!(hash_web_session_token(raw), hash_worker_token(raw));
        assert_ne!(hash_native_owner_token(raw), hash_worker_token(raw));
        assert_ne!(hash_csrf_token(raw), hash_oidc_state(raw));
    }

    #[test]
    fn generated_tokens_have_expected_prefix_and_uniqueness() {
        let a = generate_secret_token(WORKER_TOKEN_PREFIX, 32).expect("generate token a");
        let b = generate_secret_token(WORKER_TOKEN_PREFIX, 32).expect("generate token b");
        assert!(a.expose().starts_with(WORKER_TOKEN_PREFIX));
        assert!(a.expose().len() > WORKER_TOKEN_PREFIX.len() + 40);
        assert_ne!(a.expose(), b.expose());
    }

    #[test]
    fn secret_cipher_load_or_generate_persists_reloads_and_fails_closed() {
        let dir = std::env::temp_dir().join(format!(
            "dispatch-crypto-test-{}",
            generate_public_id("", 8).expect("id")
        ));
        let key_path = dir.join("secrets.key");

        let c1 = SecretCipher::load_or_generate(None, Some(&key_path)).expect("create key");
        let c2 = SecretCipher::load_or_generate(None, Some(&key_path)).expect("reload key");
        let (ct, nonce) = c1.encrypt(b"aad", b"hello").expect("encrypt");
        let pt = c2
            .decrypt(b"aad", &ct, &nonce)
            .expect("decrypt with reloaded");
        assert_eq!(pt.as_slice(), b"hello");

        // Unwritable path (file used as parent directory) must fail closed.
        let bad_path = key_path.join("nested.key");
        let err = SecretCipher::load_or_generate(None, Some(&bad_path)).unwrap_err();
        assert!(matches!(err, CryptoError::KeyPersistenceFailed));

        let _ = std::fs::remove_dir_all(&dir);
    }

    fn restricted_tempdir() -> tempfile::TempDir {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            tempfile::Builder::new()
                .permissions(std::fs::Permissions::from_mode(0o700))
                .tempdir()
                .expect("restricted tempdir")
        }
        #[cfg(not(unix))]
        {
            tempfile::tempdir().expect("tempdir")
        }
    }

    #[test]
    fn secret_cipher_load_or_generate_works_in_tempdir_and_rejects_oversized_empty_and_dir() {
        let tmp = restricted_tempdir();
        let key_path = tmp.path().join("secrets.key");

        let c1 = SecretCipher::load_or_generate(None, Some(&key_path)).expect("create in tempdir");
        let c2 = SecretCipher::load_or_generate(None, Some(&key_path)).expect("reload in tempdir");
        let (ct, nonce) = c1.encrypt(b"aad", b"payload").expect("encrypt");
        let pt = c2.decrypt(b"aad", &ct, &nonce).expect("decrypt");
        assert_eq!(pt.as_slice(), b"payload");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let file_mode = std::fs::metadata(&key_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(file_mode, 0o600);
        }

        // Directory path must be rejected as non-regular file.
        let dir_err = SecretCipher::load_or_generate(None, Some(tmp.path())).unwrap_err();
        assert!(matches!(dir_err, CryptoError::InvalidKeyFile { .. }));

        // Oversized (> 1 KiB) key file must be rejected even with 0600 permissions.
        let oversized = tmp.path().join("oversized.key");
        write_restricted_secret_file(&oversized, &vec![b'a'; MAX_KEY_FILE_BYTES + 1])
            .expect("write oversized");
        let over_err = SecretCipher::load_or_generate(None, Some(&oversized)).unwrap_err();
        assert!(matches!(over_err, CryptoError::InvalidKeyFile { .. }));

        // Empty key file must be rejected.
        let empty = tmp.path().join("empty.key");
        write_restricted_secret_file(&empty, b"   \n").expect("write empty");
        let empty_err = SecretCipher::load_or_generate(None, Some(&empty)).unwrap_err();
        assert!(matches!(empty_err, CryptoError::InvalidKeyFile { .. }));
    }

    #[cfg(unix)]
    #[test]
    fn secret_cipher_rejects_symlinks_permissive_modes_and_preserves_symlink_parent_perms() {
        use std::os::unix::fs::PermissionsExt as _;

        let tmp = restricted_tempdir();
        let valid_key = tmp.path().join("valid.key");
        let _ = SecretCipher::load_or_generate(None, Some(&valid_key)).expect("create valid key");

        // 1. Symlink to a valid 0600 key file must be rejected (with path in error message).
        let symlink_key = tmp.path().join("link.key");
        std::os::unix::fs::symlink(&valid_key, &symlink_key).expect("create symlink");
        let sym_err = SecretCipher::load_or_generate(None, Some(&symlink_key)).unwrap_err();
        assert!(
            matches!(sym_err, CryptoError::InvalidKeyFile { ref path, reason } if path == &symlink_key && reason.contains("symlink")),
            "expected symlink rejection, got: {sym_err}"
        );
        assert!(
            sym_err
                .to_string()
                .contains(&symlink_key.display().to_string())
        );

        // 2. Dangling symlink must also be rejected instead of created through the symlink.
        let dangling_link = tmp.path().join("dangling.key");
        std::os::unix::fs::symlink(tmp.path().join("does-not-exist.key"), &dangling_link)
            .expect("create dangling symlink");
        let dangling_err = SecretCipher::load_or_generate(None, Some(&dangling_link)).unwrap_err();
        assert!(
            matches!(dangling_err, CryptoError::InvalidKeyFile { ref path, reason } if path == &dangling_link && reason.contains("symlink")),
            "expected dangling symlink rejection, got: {dangling_err}"
        );

        // 3. Group/world-readable key files (`0644`, `0640`, `0604`) must be rejected with path.
        for bad_mode in [0o644, 0o640, 0o604] {
            let perm_key = tmp.path().join(format!("perm-{bad_mode:o}.key"));
            write_restricted_secret_file(&perm_key, b"0123456789abcdef0123456789abcdef")
                .expect("write key");
            std::fs::set_permissions(&perm_key, std::fs::Permissions::from_mode(bad_mode))
                .expect("chmod");
            let err = SecretCipher::load_or_generate(None, Some(&perm_key)).unwrap_err();
            assert!(
                matches!(err, CryptoError::InsecureKeyFilePermissions { ref path, mode } if path == &perm_key && mode == bad_mode),
                "expected InsecureKeyFilePermissions({bad_mode:o}), got: {err}"
            );
            assert!(err.to_string().contains(&perm_key.display().to_string()));
        }

        // 4. Symlinked parent directory must fail closed on BOTH create and reload (including
        //    with trailing `/` or `/.` components) and never chmod the symlink target or create
        //    a key file through the symlink.
        let real_parent = tmp.path().join("real-parent");
        std::fs::create_dir(&real_parent).expect("mkdir");
        std::fs::set_permissions(&real_parent, std::fs::Permissions::from_mode(0o755))
            .expect("chmod 0755");
        let link_parent = tmp.path().join("link-parent");
        std::os::unix::fs::symlink(&real_parent, &link_parent).expect("symlink parent");
        let through_link = link_parent.join("created.key");
        let create_via_symlink_err =
            SecretCipher::load_or_generate(None, Some(&through_link)).unwrap_err();
        assert!(
            matches!(create_via_symlink_err, CryptoError::InvalidKeyFile { ref path, reason } if path == &through_link && reason.contains("symlink")),
            "creating key via symlinked parent must fail closed, got: {create_via_symlink_err}"
        );
        assert!(
            !real_parent.join("created.key").exists(),
            "key file must not be created through a symlinked parent"
        );
        let parent_mode = std::fs::metadata(&real_parent)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            parent_mode, 0o755,
            "load_or_generate must not chmod through a symlinked parent directory"
        );

        // Trailing `/` and `/.` on a symlinked parent must also be rejected consistently.
        let current_euid = rustix::process::geteuid().as_raw();
        for normalized_candidate in [
            std::path::PathBuf::from(format!("{}/", link_parent.display())),
            std::path::PathBuf::from(format!("{}/.", link_parent.display())),
        ] {
            let err = ensure_key_parent_dir(&through_link, &normalized_candidate, current_euid)
                .unwrap_err();
            assert!(
                matches!(err, CryptoError::InvalidKeyFile { reason, .. } if reason.contains("symlink")),
                "ensure_key_parent_dir must reject symlinked parent `{}`: {err}",
                normalized_candidate.display()
            );
        }
        let dot_through_link =
            std::path::PathBuf::from(format!("{}/./created.key", link_parent.display()));
        let dot_create_err =
            SecretCipher::load_or_generate(None, Some(&dot_through_link)).unwrap_err();
        assert!(
            matches!(dot_create_err, CryptoError::InvalidKeyFile { reason, .. } if reason.contains("symlink")),
            "create via `link/./created.key` must fail closed, got: {dot_create_err}"
        );

        // Creating directly in `real_parent` (0o755) succeeds and tightens it to 0o700, while
        // reloading the existing key via `link_parent` (both directly and with `/.`) still fails
        // closed consistently.
        let direct_key = real_parent.join("existing.key");
        let _ = SecretCipher::load_or_generate(None, Some(&direct_key))
            .expect("create key directly in real parent");
        let tightened_mode = std::fs::metadata(&real_parent)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            tightened_mode, 0o700,
            "direct key creation in a 0o755 parent should tighten it to 0o700"
        );
        for reload_path in [
            link_parent.join("existing.key"),
            std::path::PathBuf::from(format!("{}/./existing.key", link_parent.display())),
        ] {
            let reload_via_symlink_err =
                SecretCipher::load_or_generate(None, Some(&reload_path)).unwrap_err();
            assert!(
                matches!(reload_via_symlink_err, CryptoError::InvalidKeyFile { ref path, reason } if path == &reload_path && reason.contains("symlink")),
                "loading existing key via symlinked parent `{}` must fail closed, got: {reload_via_symlink_err}",
                reload_path.display()
            );
        }

        // 5. Both creating and loading a key in a non-sticky group/world-writable parent must
        //    fail closed without chmodding the parent or creating the file.
        for bad_parent_mode in [0o770, 0o775, 0o777] {
            let unsafe_parent = tmp
                .path()
                .join(format!("unsafe-parent-{bad_parent_mode:o}"));
            std::fs::create_dir(&unsafe_parent).expect("mkdir unsafe parent");
            std::fs::set_permissions(
                &unsafe_parent,
                std::fs::Permissions::from_mode(bad_parent_mode),
            )
            .expect("chmod unsafe parent");
            let unsafe_create_key = unsafe_parent.join("new.key");
            let create_err =
                SecretCipher::load_or_generate(None, Some(&unsafe_create_key)).unwrap_err();
            assert!(
                matches!(create_err, CryptoError::InvalidKeyFile { ref path, reason } if path == &unsafe_create_key && reason.contains("sticky")),
                "expected non-sticky writable parent create rejection for {bad_parent_mode:o}, got: {create_err}"
            );
            assert!(!unsafe_create_key.exists());
            let mode_after_create = std::fs::metadata(&unsafe_parent)
                .expect("metadata after rejected create")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(
                mode_after_create, bad_parent_mode,
                "rejected non-sticky writable parent must not have permissions mutated"
            );

            let unsafe_key = unsafe_parent.join("secrets.key");
            write_restricted_secret_file(&unsafe_key, b"0123456789abcdef0123456789abcdef")
                .expect("write key");
            let err = SecretCipher::load_or_generate(None, Some(&unsafe_key)).unwrap_err();
            assert!(
                matches!(err, CryptoError::InvalidKeyFile { ref path, reason } if path == &unsafe_key && reason.contains("sticky")),
                "expected non-sticky writable parent load rejection for {bad_parent_mode:o}, got: {err}"
            );
            assert!(err.to_string().contains(&unsafe_key.display().to_string()));
        }
    }

    #[cfg(unix)]
    #[test]
    fn secret_cipher_verifies_key_file_owner_uid_and_rejects_invalid_utf8() {
        use std::os::unix::fs::PermissionsExt as _;

        let tmp = restricted_tempdir();
        let sticky_dir = tmp.path().join("sticky-uid-check");
        std::fs::create_dir(&sticky_dir).expect("mkdir sticky dir");
        std::fs::set_permissions(&sticky_dir, std::fs::Permissions::from_mode(0o1777))
            .expect("chmod 0o1777");

        let key_path = sticky_dir.join("secrets.key");
        let _ = SecretCipher::load_or_generate(None, Some(&key_path))
            .expect("create key in sticky dir");

        let current_euid = rustix::process::geteuid().as_raw();
        let loaded = read_restricted_secret_file_with_expected_euid(&key_path, current_euid)
            .expect("owner matching current euid must succeed");
        assert!(loaded.is_some());

        let foreign_euid = current_euid.wrapping_add(1);
        let owner_err = read_restricted_secret_file_with_expected_euid(&key_path, foreign_euid)
            .expect_err("owner UID mismatch must fail closed");
        assert!(
            matches!(owner_err, CryptoError::InvalidKeyFile { ref path, reason } if path == &key_path && reason.contains("owned")),
            "expected InvalidKeyFile on owner UID mismatch, got: {owner_err}"
        );
        assert!(
            owner_err
                .to_string()
                .contains(&key_path.display().to_string())
        );

        // Invalid UTF-8 bytes in a 0600 key file must be rejected cleanly with InvalidKeyFile.
        let invalid_utf8 = tmp.path().join("invalid-utf8.key");
        write_restricted_secret_file(&invalid_utf8, &[0xff, 0xfe, 0xfd, 0x80])
            .expect("write invalid utf8 key");
        let utf8_err = SecretCipher::load_or_generate(None, Some(&invalid_utf8)).unwrap_err();
        assert!(
            matches!(utf8_err, CryptoError::InvalidKeyFile { ref path, reason } if path == &invalid_utf8 && reason.contains("UTF-8")),
            "expected InvalidKeyFile on invalid UTF-8 key file, got: {utf8_err}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn secret_cipher_preserves_sticky_bit_shared_dir_without_chmodding() {
        use std::os::unix::fs::PermissionsExt as _;

        let tmp = restricted_tempdir();
        let sticky_dir = tmp.path().join("sticky-shared");
        std::fs::create_dir(&sticky_dir).expect("mkdir sticky dir");
        std::fs::set_permissions(&sticky_dir, std::fs::Permissions::from_mode(0o1777))
            .expect("chmod 0o1777");

        let sticky_meta = std::fs::symlink_metadata(&sticky_dir).expect("metadata");
        assert!(
            is_shared_system_dir(&sticky_dir, &sticky_meta),
            "sticky-bit 0o1777 directory must be recognized as shared"
        );

        let key_path = sticky_dir.join("secrets.key");
        let c1 = SecretCipher::load_or_generate(None, Some(&key_path))
            .expect("create key in sticky 0o1777 dir");
        let c2 = SecretCipher::load_or_generate(None, Some(&key_path))
            .expect("reload key from sticky 0o1777 dir");
        let (ct, nonce) = c1.encrypt(b"aad", b"sticky-ok").expect("encrypt");
        let pt = c2.decrypt(b"aad", &ct, &nonce).expect("decrypt");
        assert_eq!(pt.as_slice(), b"sticky-ok");

        let mode_after = std::fs::metadata(&sticky_dir)
            .expect("metadata after")
            .permissions()
            .mode()
            & 0o7777;
        assert_eq!(
            mode_after, 0o1777,
            "is_shared_system_dir must preserve 0o1777 sticky directory permissions without chmodding"
        );
    }

    #[cfg(unix)]
    fn assert_key_path_rejected(key: &std::path::Path, expected: &str) {
        let err = SecretCipher::load_or_generate(None, Some(key)).unwrap_err();
        assert!(
            matches!(err, CryptoError::InvalidKeyFile { ref path, reason }
                if path == key && reason.contains(expected)),
            "expected {expected} rejection, got {err}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn secret_cipher_rejects_intermediate_symlinks_and_dot_dot_with_existing_parent() {
        use std::os::unix::fs::{PermissionsExt as _, lchown, symlink};

        let tmp = restricted_tempdir();
        let leaf = tmp.path().join("existing-sub");
        std::fs::create_dir(&leaf).expect("create leaf");
        std::fs::set_permissions(&leaf, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        let link = tmp.path().join("user-link");
        symlink(tmp.path(), &link).expect("create intermediate symlink");
        if rustix::process::geteuid().is_root() {
            validate_key_parent_dir_on_load(&link.join("existing-sub/secrets.key"), 0)
                .expect("allow a root-owned intermediate symlink");
            lchown(&link, Some(1), None).expect("give symlink a non-root owner");
        }

        let direct = leaf.join("secrets.key");
        for (parent, reason) in [
            (link.join("existing-sub"), "symlink"),
            (leaf.join("..").join("existing-sub"), "`..`"),
        ] {
            let key = parent.join("secrets.key");
            assert_key_path_rejected(&key, reason);
            assert!(!direct.exists());
            assert_eq!(
                std::fs::metadata(&leaf).unwrap().permissions().mode() & 0o777,
                0o755
            );
            write_restricted_secret_file(&direct, b"existing key").expect("write key directly");
            assert_key_path_rejected(&key, reason);
            std::fs::remove_file(&direct).expect("remove key");
        }

        let missing = tmp.path().join("missing");
        assert_key_path_rejected(&missing.join("../secrets.key"), "`..`");
        assert!(!missing.exists());
    }

    #[cfg(unix)]
    #[test]
    fn secret_cipher_rejects_writable_ancestors_before_creation_and_on_load() {
        use std::os::unix::fs::PermissionsExt as _;

        let tmp = restricted_tempdir();
        let euid = rustix::process::geteuid().as_raw();
        for mode in [0o775, 0o777] {
            let ancestor = tmp.path().join(format!("writable-{mode:o}"));
            std::fs::create_dir(&ancestor).expect("create ancestor");
            std::fs::set_permissions(&ancestor, std::fs::Permissions::from_mode(mode))
                .expect("chmod ancestor");
            let leaf = ancestor.join("sub");
            let key = leaf.join("secrets.key");
            assert_key_path_rejected(&key, "sticky");
            // An existing directory deterministically exercises the mkdir race branch.
            for err in [
                create_key_parent_component(&key, &ancestor, euid).unwrap_err(),
                validate_key_parent_dir_on_load(&key, euid).unwrap_err(),
            ] {
                assert!(
                    matches!(err, CryptoError::InvalidKeyFile { ref path, reason }
                        if path == &key && reason.contains("sticky")),
                    "expected writable ancestor rejection, got {err}"
                );
            }
            assert!(!leaf.exists());

            std::fs::create_dir(&leaf).expect("create leaf");
            std::fs::set_permissions(&leaf, std::fs::Permissions::from_mode(0o700))
                .expect("chmod leaf");
            write_restricted_secret_file(&key, b"existing key").expect("write key directly");
            assert_key_path_rejected(&key, "sticky");
        }
    }

    #[cfg(unix)]
    #[test]
    fn secret_cipher_rejects_untrusted_parent_uid_and_non_root_intermediate_symlinks() {
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

        // Pure owner/symlink policy predicates work identically regardless of runner UID.
        assert!(is_trusted_parent_uid(1000, 1000));
        assert!(is_trusted_parent_uid(0, 1000));
        assert!(!is_trusted_parent_uid(1001, 1000));
        assert!(!is_trusted_parent_uid(1000, 0));
        assert!(is_allowed_intermediate_symlink_uid(0));
        assert!(!is_allowed_intermediate_symlink_uid(1000));

        let current_euid = rustix::process::geteuid().as_raw();
        let tmp = restricted_tempdir();

        // 1. Multi-segment missing parent under a real directory succeeds and sets 0o700 on leaf.
        let nested_parent = tmp.path().join("nested-a").join("nested-b");
        let nested_key = nested_parent.join("secrets.key");
        let c1 = SecretCipher::load_or_generate(None, Some(&nested_key))
            .expect("multi-segment missing parent must be created cleanly");
        let c2 = SecretCipher::load_or_generate(None, Some(&nested_key))
            .expect("reload from multi-segment parent must succeed");
        let (ct, nonce) = c1.encrypt(b"aad", b"nested-ok").expect("encrypt");
        assert_eq!(
            c2.decrypt(b"aad", &ct, &nonce).expect("decrypt").as_slice(),
            b"nested-ok"
        );
        let nested_mode = std::fs::metadata(&nested_parent)
            .expect("nested parent metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(nested_mode, 0o700);

        // 2. Root-owned sticky system directory (e.g. canonical `/tmp` or `/private/tmp`) stays
        //    accepted even when `expected_euid` is a non-root UID.
        if let Ok(canon_tmp) = std::fs::canonicalize(std::env::temp_dir())
            && let Ok(tmp_meta) = std::fs::symlink_metadata(&canon_tmp)
            && !tmp_meta.file_type().is_symlink()
            && tmp_meta.is_dir()
            && tmp_meta.uid() == 0
            && (tmp_meta.permissions().mode() & 0o1000 != 0)
        {
            let synthetic_key = canon_tmp.join("dispatch-parent-uid-check.key");
            validate_key_parent_metadata(&synthetic_key, &tmp_meta, 12_345)
                .expect("root-owned sticky system dir must remain accepted");
            validate_key_parent_dir_on_load(&synthetic_key, 12_345)
                .expect("root-owned sticky system dir must pass load validation");

            // Also verify file-owner UID check independently of parent UID when parent is root.
            if current_euid != 0 {
                let key_in_tmp = tempfile::Builder::new()
                    .prefix("dispatch-file-uid-test-")
                    .tempfile_in(&canon_tmp)
                    .expect("tempfile in canonical tmp");
                std::fs::write(key_in_tmp.path(), b"0123456789abcdef0123456789abcdef")
                    .expect("write key");
                std::fs::set_permissions(key_in_tmp.path(), std::fs::Permissions::from_mode(0o600))
                    .expect("chmod 0o600");
                let foreign_euid = current_euid.wrapping_add(1).max(1);
                let file_owner_err =
                    read_restricted_secret_file_with_expected_euid(key_in_tmp.path(), foreign_euid)
                        .expect_err("file owned by another UID in root-owned dir must fail closed");
                assert!(
                    matches!(
                        file_owner_err,
                        CryptoError::InvalidKeyFile { ref path, reason }
                        if path == key_in_tmp.path()
                            && reason == "key file must be owned by the current effective user"
                    ),
                    "expected file-owner InvalidKeyFile, got: {file_owner_err}"
                );
            }
        }

        // 3. Untrusted parent directory UID (non-root, != expected_euid) must fail closed on
        //    validate_key_parent_metadata, validate_key_parent_dir_on_load, and
        //    ensure_key_parent_dir without mutating parent permissions.
        if current_euid != 0 {
            let foreign_euid = if current_euid == u32::MAX {
                1
            } else {
                current_euid + 1
            };
            let parent_dir = tmp.path().join("foreign-uid-parent");
            std::fs::create_dir(&parent_dir).expect("mkdir parent_dir");
            std::fs::set_permissions(&parent_dir, std::fs::Permissions::from_mode(0o755))
                .expect("chmod 0o755");
            let key_in_parent = parent_dir.join("secrets.key");
            let parent_meta = std::fs::symlink_metadata(&parent_dir).expect("parent meta");

            let meta_err = validate_key_parent_metadata(&key_in_parent, &parent_meta, foreign_euid)
                .expect_err("untrusted parent UID must fail metadata validation");
            assert!(
                matches!(
                    meta_err,
                    CryptoError::InvalidKeyFile { ref path, reason }
                    if path == &key_in_parent && reason.contains("parent directory") && reason.contains("owned")
                ),
                "expected untrusted parent UID error, got: {meta_err}"
            );

            let load_err = validate_key_parent_dir_on_load(&key_in_parent, foreign_euid)
                .expect_err("untrusted parent UID must fail load validation");
            assert!(
                matches!(
                    load_err,
                    CryptoError::InvalidKeyFile { ref path, reason }
                    if path == &key_in_parent && reason.contains("parent directory") && reason.contains("owned")
                ),
                "expected untrusted parent UID load error, got: {load_err}"
            );

            let ensure_err = ensure_key_parent_dir(&key_in_parent, &parent_dir, foreign_euid)
                .expect_err("untrusted parent UID must fail ensure_key_parent_dir");
            assert!(
                matches!(
                    ensure_err,
                    CryptoError::InvalidKeyFile { ref path, reason }
                    if path == &key_in_parent && reason.contains("parent directory") && reason.contains("owned")
                ),
                "expected untrusted parent UID ensure error, got: {ensure_err}"
            );
            let mode_after = std::fs::metadata(&parent_dir)
                .expect("metadata after rejected ensure")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(
                mode_after, 0o755,
                "rejected untrusted-UID parent must not have permissions mutated"
            );

            let missing = parent_dir.join("missing");
            let key = missing.join("secrets.key");
            for err in [
                ensure_key_parent_dir(&key, &missing, foreign_euid).unwrap_err(),
                validate_key_parent_dir_on_load(&key, foreign_euid).unwrap_err(),
            ] {
                assert!(
                    matches!(err, CryptoError::InvalidKeyFile { ref path, reason }
                    if path == &key && reason.contains("owned"))
                );
            }
            assert!(!missing.exists());

            // 4. Missing multi-segment parent traversing a non-root-owned intermediate symlink
            //    must fail closed without creating subdirectories inside the symlink target.
            let symlink_target = tmp.path().join("intermediate-target");
            std::fs::create_dir(&symlink_target).expect("mkdir intermediate target");
            let intermediate_link = tmp.path().join("user-intermediate-link");
            std::os::unix::fs::symlink(&symlink_target, &intermediate_link)
                .expect("symlink intermediate");
            let missing_via_link = intermediate_link.join("sub-a").join("sub-b");
            let key_via_link = missing_via_link.join("secrets.key");
            let inter_err = ensure_key_parent_dir(&key_via_link, &missing_via_link, current_euid)
                .expect_err("non-root-owned intermediate symlink must be rejected");
            assert!(
                matches!(
                    inter_err,
                    CryptoError::InvalidKeyFile { ref path, reason }
                    if path == &key_via_link && reason.contains("symlink")
                ),
                "expected intermediate symlink rejection, got: {inter_err}"
            );
            assert!(
                !symlink_target.join("sub-a").exists(),
                "must not create missing subdirectories through a non-root-owned intermediate symlink"
            );
        }
    }
}
