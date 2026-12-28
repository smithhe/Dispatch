use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize, Serializer};
use thiserror::Error;
use utoipa::ToSchema;

const MAX_ID_LEN: usize = 128;

/// Validation errors for strongly typed domain identifiers.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum IdError {
    #[error("{kind} must not be empty")]
    Empty { kind: &'static str },
    #[error("{kind} must not have leading or trailing whitespace")]
    SurroundingWhitespace { kind: &'static str },
    #[error(
        "{kind} must contain only ASCII alphanumeric characters, '.', '_', or '-' (no leading/trailing '.' or '..')"
    )]
    InvalidCharacters { kind: &'static str },
    #[error("{kind} exceeds maximum length of {max} characters")]
    TooLong { kind: &'static str, max: usize },
}

/// Validation errors for cryptographic and Git commit digests.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum DigestError {
    #[error("SHA-256 digest must be exactly 64 hexadecimal characters")]
    InvalidSha256,
    #[error("Git commit SHA must be 40 (SHA-1) or 64 (SHA-256) hexadecimal characters")]
    InvalidGitCommitSha,
}

fn validate_id(kind: &'static str, raw: &str) -> Result<(), IdError> {
    if raw.trim().is_empty() {
        return Err(IdError::Empty { kind });
    }
    if raw != raw.trim() {
        return Err(IdError::SurroundingWhitespace { kind });
    }
    if raw == "."
        || raw == ".."
        || raw.starts_with('.')
        || raw.ends_with('.')
        || raw.contains("..")
        || !raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(IdError::InvalidCharacters { kind });
    }
    if raw.len() > MAX_ID_LEN {
        return Err(IdError::TooLong {
            kind,
            max: MAX_ID_LEN,
        });
    }
    Ok(())
}

macro_rules! define_id {
    ($(#[$meta:meta])* $name:ident, $label:literal) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, ToSchema)]
        #[serde(try_from = "String")]
        #[schema(
            value_type = String,
            min_length = 1,
            max_length = 128,
            pattern = "^[A-Za-z0-9_-]+(?:\\.[A-Za-z0-9_-]+)*$"
        )]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
                let raw = value.into();
                validate_id($label, &raw)?;
                Ok(Self(raw))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(&self.0)
            }
        }

        impl TryFrom<String> for $name {
            type Error = IdError;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }

        impl TryFrom<&str> for $name {
            type Error = IdError;

            fn try_from(value: &str) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }

        impl FromStr for $name {
            type Err = IdError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Self::new(s)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

define_id!(
    /// Strongly typed organization identifier.
    OrgId,
    "organization ID"
);
define_id!(
    /// Strongly typed team identifier.
    TeamId,
    "team ID"
);
define_id!(
    /// Strongly typed product identifier.
    ProductId,
    "product ID"
);
define_id!(
    /// Strongly typed persistent agent identifier.
    AgentId,
    "agent ID"
);
define_id!(
    /// Strongly typed project identifier.
    ProjectId,
    "project ID"
);
define_id!(
    /// Strongly typed ticket or subtask identifier.
    TicketId,
    "ticket ID"
);
define_id!(
    /// Strongly typed execution run identifier.
    ExecutionId,
    "execution ID"
);
/// Built-in identifier for the control plane's own Local Host (`dispatch-server`).
pub const LOCAL_HOST_ID: &str = "host_local";

define_id!(
    /// Strongly typed execution host identifier (e.g. a dedicated host bound to an agent).
    HostId,
    "host ID"
);

impl HostId {
    /// Returns the built-in [`HostId`] representing the control plane's Local Host (`host_local`).
    pub fn local() -> Self {
        Self(LOCAL_HOST_ID.to_string())
    }

    /// Returns `true` if this host identifier refers to the built-in Local Host (`host_local`).
    pub fn is_local(&self) -> bool {
        self.0 == LOCAL_HOST_ID
    }
}
define_id!(
    /// Opaque handle referencing a stored credential; never contains raw secret material.
    CredentialId,
    "credential ID"
);
define_id!(
    /// Strongly typed Decision Inbox card identifier.
    DecisionCardId,
    "decision card ID"
);
define_id!(
    /// Strongly typed pull-request review identifier.
    ReviewId,
    "review ID"
);
define_id!(
    /// Strongly typed interactive agent chat session identifier.
    ChatSessionId,
    "chat session ID"
);
define_id!(
    /// Strongly typed interactive agent chat message identifier.
    ChatMessageId,
    "chat message ID"
);
define_id!(
    /// Strongly typed interactive agent chat turn identifier.
    ChatTurnId,
    "chat turn ID"
);
define_id!(
    /// Strongly typed multi-agent communication room identifier (`room_*`).
    RoomId,
    "comms room ID"
);
define_id!(
    /// Strongly typed multi-agent communication room message identifier (`rmsg_*`).
    RoomMessageId,
    "comms message ID"
);
define_id!(
    /// Strongly typed multi-agent communication room turn identifier (`rturn_*`).
    RoomTurnId,
    "comms turn ID"
);

/// Canonical 64-character lowercase hexadecimal SHA-256 digest (used for exact-plan approvals).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, ToSchema)]
#[serde(try_from = "String")]
#[schema(value_type = String, min_length = 64, max_length = 64)]
pub struct Sha256Digest(String);

impl Sha256Digest {
    pub fn parse(raw: impl AsRef<str>) -> Result<Self, DigestError> {
        let s = raw.as_ref();
        if s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(DigestError::InvalidSha256);
        }
        Ok(Self(s.to_ascii_lowercase()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Serialize for Sha256Digest {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl TryFrom<String> for Sha256Digest {
    type Error = DigestError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl TryFrom<&str> for Sha256Digest {
    type Error = DigestError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl AsRef<str> for Sha256Digest {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl FromStr for Sha256Digest {
    type Err = DigestError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl fmt::Display for Sha256Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Canonical lowercase hexadecimal Git commit SHA (40-char SHA-1 or 64-char SHA-256).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, ToSchema)]
#[serde(try_from = "String")]
#[schema(value_type = String, min_length = 40, max_length = 64)]
pub struct GitCommitSha(String);

impl GitCommitSha {
    pub fn parse(raw: impl AsRef<str>) -> Result<Self, DigestError> {
        let s = raw.as_ref();
        if !matches!(s.len(), 40 | 64)
            || !s.bytes().all(|b| b.is_ascii_hexdigit())
            || s.bytes().all(|b| b == b'0')
        {
            return Err(DigestError::InvalidGitCommitSha);
        }
        Ok(Self(s.to_ascii_lowercase()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Serialize for GitCommitSha {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl TryFrom<String> for GitCommitSha {
    type Error = DigestError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl TryFrom<&str> for GitCommitSha {
    type Error = DigestError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl AsRef<str> for GitCommitSha {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl FromStr for GitCommitSha {
    type Err = DigestError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl fmt::Display for GitCommitSha {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_validate_and_roundtrip_json() {
        let org = OrgId::new("org_acme").expect("valid org id");
        let json = serde_json::to_string(&org).expect("serialize");
        assert_eq!(json, r#""org_acme""#);
        let decoded: OrgId = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(decoded, org);

        assert!(OrgId::new("").is_err());
        assert!(OrgId::new("   ").is_err());
        assert!(OrgId::new(" org_acme").is_err());
        assert!(OrgId::new("org acme").is_err());
        assert!(OrgId::new("org\nacme").is_err());
        assert!(OrgId::new("../../etc/passwd").is_err());
        assert!(OrgId::new(".").is_err());
        assert!(OrgId::new("..").is_err());
        assert!(OrgId::new(".hidden").is_err());
        assert!(OrgId::new("org..acme").is_err());
        assert!(OrgId::new("org/acme").is_err());
        assert!(OrgId::new("org?q=1").is_err());
        assert!(OrgId::new("a".repeat(MAX_ID_LEN + 1)).is_err());
        assert!(serde_json::from_str::<AgentId>(r#""""#).is_err());
    }

    #[test]
    fn digests_normalize_lowercase_and_reject_malformed_values() {
        let sha256_upper = "A".repeat(64);
        let digest = Sha256Digest::parse(&sha256_upper).expect("valid sha256");
        assert_eq!(digest.as_str(), "a".repeat(64));
        assert!(Sha256Digest::parse("a".repeat(63)).is_err());
        assert!(Sha256Digest::parse("g".repeat(64)).is_err());

        let commit_sha1 = GitCommitSha::parse("ABCDEF0123456789abcdef0123456789ABCDEF01")
            .expect("valid 40-char git sha");
        assert_eq!(
            commit_sha1.as_str(),
            "abcdef0123456789abcdef0123456789abcdef01"
        );
        let commit_sha256 = GitCommitSha::parse("F".repeat(64)).expect("valid 64-char git sha");
        assert_eq!(commit_sha256.as_str(), "f".repeat(64));

        assert!(GitCommitSha::parse("abc123").is_err());
        assert!(GitCommitSha::parse("0".repeat(40)).is_err());
        assert!(GitCommitSha::parse("0".repeat(64)).is_err());
        assert!(serde_json::from_str::<GitCommitSha>(r#""not-a-sha""#).is_err());
    }
}
