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
}
