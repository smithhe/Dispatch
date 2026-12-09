//! Cryptographic primitives for opaque token generation, domain-separated SHA-256
//! hashing, constant-time digest comparison, and secret-redacted wrappers.

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::TryRngCore as _;
use rand::rngs::OsRng;
use sha2::{Digest as _, Sha256};
use subtle::ConstantTimeEq as _;
use thiserror::Error;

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
const DOMAIN_OIDC_STATE: &[u8] = b"dispatch:oidc-state:v1";
const DOMAIN_OIDC_TX: &[u8] = b"dispatch:oidc-tx:v1";
const DOMAIN_DESKTOP_FLOW_VERIFIER: &[u8] = b"dispatch:desktop-flow-verifier:v1";

#[derive(Debug, Error)]
pub enum CryptoError {
    #[error("operating system CSPRNG failed")]
    RngUnavailable,
}

/// Wrapper for sensitive bearer tokens, session cookies, and one-time verifiers.
///
/// - Never renders secret bytes in [`fmt::Debug`].
/// - Intentionally omits [`fmt::Display`] so callers cannot accidentally log it with `%`.
/// - Overwrites its backing buffer on drop using safe Rust.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretToken(String);

impl SecretToken {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.trim().is_empty()
    }
}

impl fmt::Debug for SecretToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl Drop for SecretToken {
    fn drop(&mut self) {
        let mut bytes = std::mem::take(&mut self.0).into_bytes();
        bytes.fill(0);
    }
}

/// Generates a prefixed opaque secret token containing `random_bytes` of OS CSPRNG entropy,
/// encoded as URL-safe unpadded base64.
pub fn generate_secret_token(
    prefix: &str,
    random_bytes: usize,
) -> Result<SecretToken, CryptoError> {
    let mut buf = vec![0u8; random_bytes];
    OsRng
        .try_fill_bytes(&mut buf)
        .map_err(|_| CryptoError::RngUnavailable)?;
    let encoded = URL_SAFE_NO_PAD.encode(&buf);
    buf.fill(0);
    Ok(SecretToken::new(format!("{prefix}{encoded}")))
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
    fn secret_token_redacts_debug_output() {
        let token = SecretToken::new("dsp_wrk_super_secret_token_value");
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
}
