//! Domain-separated SHA-256 token hashing and constant-time digest/string comparisons.

use sha2::{Digest as _, Sha256};
use subtle::ConstantTimeEq as _;

const DOMAIN_WEB_SESSION: &[u8] = b"dispatch:web-session:v1";
const DOMAIN_NATIVE_OWNER: &[u8] = b"dispatch:native-owner-token:v1";
const DOMAIN_WORKER_TOKEN: &[u8] = b"dispatch:worker-token:v1";
const DOMAIN_CSRF_TOKEN: &[u8] = b"dispatch:csrf-token:v1";
const DOMAIN_OIDC_STATE: &[u8] = b"dispatch:oidc-state:v1";
const DOMAIN_OIDC_TX: &[u8] = b"dispatch:oidc-tx:v1";
const DOMAIN_DESKTOP_FLOW_VERIFIER: &[u8] = b"dispatch:desktop-flow-verifier:v1";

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
