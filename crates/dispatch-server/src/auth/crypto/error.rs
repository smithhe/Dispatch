//! Error types for cryptographic operations and secret key-file persistence.

use thiserror::Error;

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
