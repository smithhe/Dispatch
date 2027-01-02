//! Secret-redacted token wrappers, CSPRNG token/ID generators, and session CSRF derivation.

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::TryRngCore as _;
use rand::rngs::OsRng;
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use super::error::CryptoError;
use super::hashing::constant_time_eq_str;

pub const WEB_SESSION_TOKEN_PREFIX: &str = "dsp_sess_";
pub const NATIVE_OWNER_TOKEN_PREFIX: &str = "dsp_own_";
pub const WORKER_TOKEN_PREFIX: &str = "dsp_wrk_";
pub const CSRF_TOKEN_PREFIX: &str = "dsp_csrf_";
pub const OIDC_TX_COOKIE_PREFIX: &str = "dsp_tx_";
pub const DESKTOP_FLOW_VERIFIER_PREFIX: &str = "dsp_fv_";

const DOMAIN_SESSION_CSRF_DERIVE: &[u8] = b"dispatch:session-csrf-derive:v1";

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
