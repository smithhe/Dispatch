//! Cryptographic primitives for opaque token generation, domain-separated SHA-256
//! hashing, constant-time digest comparison, and secret-redacted wrappers.

mod cipher;
mod error;
mod hashing;
mod key_file;
mod key_parent;
mod tokens;

pub use cipher::SecretCipher;
pub use error::CryptoError;
pub use hashing::{
    constant_time_eq_digest, constant_time_eq_str, hash_csrf_token, hash_desktop_flow_verifier,
    hash_native_owner_token, hash_oidc_state, hash_oidc_tx_cookie, hash_web_session_token,
    hash_with_domain, hash_worker_token,
};
pub use tokens::{
    CSRF_TOKEN_PREFIX, DESKTOP_FLOW_VERIFIER_PREFIX, NATIVE_OWNER_TOKEN_PREFIX,
    OIDC_TX_COOKIE_PREFIX, SecretToken, WEB_SESSION_TOKEN_PREFIX, WORKER_TOKEN_PREFIX,
    derive_session_csrf_token, generate_public_id, generate_secret_token,
};

#[cfg(test)]
mod tests;
