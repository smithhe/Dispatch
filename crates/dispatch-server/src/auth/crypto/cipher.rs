//! Authenticated AES-256-GCM cipher with HKDF-SHA256 key derivation for provider secrets.

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD as BASE64_STANDARD, URL_SAFE_NO_PAD};
use rand::TryRngCore as _;
use rand::rngs::OsRng;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use ring::hkdf;
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use super::error::CryptoError;
use super::key_file::{read_restricted_secret_file, write_restricted_secret_file};
use super::key_parent::ensure_key_parent_dir;
#[cfg(unix)]
use super::key_parent::validate_key_parent_dir_on_load;
use super::tokens::SecretToken;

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
