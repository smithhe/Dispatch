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
}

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
            match std::fs::read_to_string(path) {
                Ok(existing) => {
                    let existing = Zeroizing::new(existing);
                    if existing.trim().is_empty() {
                        return Err(CryptoError::KeyPersistenceFailed);
                    }
                    return Ok(Self::from_env_value(existing.as_str()));
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(CryptoError::KeyPersistenceFailed),
            }
            let generated = Self::generate_ephemeral()?;
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent).map_err(|_| CryptoError::KeyPersistenceFailed)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt as _;
                    std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))
                        .map_err(|_| CryptoError::KeyPersistenceFailed)?;
                }
            }
            let encoded = Zeroizing::new(URL_SAFE_NO_PAD.encode(generated.key_bytes.as_slice()));
            match write_restricted_secret_file(path, encoded.as_bytes()) {
                Ok(()) => return Ok(generated),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                    let existing = Zeroizing::new(
                        std::fs::read_to_string(path)
                            .map_err(|_| CryptoError::KeyPersistenceFailed)?,
                    );
                    if existing.trim().is_empty() {
                        return Err(CryptoError::KeyPersistenceFailed);
                    }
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
        let text = String::from_utf8(std::mem::take(&mut *plain))
            .map_err(|_| CryptoError::DecryptionFailed)?;
        Ok(SecretToken::new(text))
    }
}

struct HkdfKeyLen32;

impl hkdf::KeyType for HkdfKeyLen32 {
    fn len(&self) -> usize {
        32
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
    }
    let mut file = opts.open(path)?;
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
}
