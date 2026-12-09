//! Server-side owner session store abstraction and in-memory reference implementation.
//!
//! Only cryptographic SHA-256 hashes of session credentials and CSRF tokens are stored;
//! raw session secrets are never persisted or rendered in `Debug` output.

use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::RwLock;
use utoipa::ToSchema;

use super::crypto::constant_time_eq_digest;

/// Persistence errors returned by [`SessionStore`] and [`super::WorkerTokenStore`].
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum AuthStoreError {
    #[error("record identifier already exists")]
    DuplicateId,
    #[error("referenced {0} does not exist")]
    InvalidReference(&'static str),
    #[error("auth store unavailable: {0}")]
    Storage(String),
}

/// Error returned when parsing an unrecognized [`SessionKind`] string representation.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("invalid session kind: {0}")]
pub struct ParseSessionKindError(pub String);

/// Transport mechanism used to present an owner session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum SessionKind {
    /// Browser session authenticated via an `HttpOnly` cookie and protected by CSRF checks.
    WebCookie,
    /// Native desktop/mobile session authenticated via an `Authorization: Bearer` header.
    NativeBearer,
}

impl SessionKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WebCookie => "web_cookie",
            Self::NativeBearer => "native_bearer",
        }
    }
}

impl FromStr for SessionKind {
    type Err = ParseSessionKindError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "web_cookie" => Ok(Self::WebCookie),
            "native_bearer" => Ok(Self::NativeBearer),
            other => Err(ParseSessionKindError(other.to_string())),
        }
    }
}

/// Stored server-side owner session record.
///
/// Raw bearer tokens and session cookies are never stored here — only their SHA-256 digests.
#[derive(Clone, PartialEq, Eq)]
pub struct OwnerSession {
    pub session_id: String,
    token_hash: [u8; 32],
    pub kind: SessionKind,
    pub subject: String,
    pub email: Option<String>,
    pub name: Option<String>,
    csrf_token_hash: Option<[u8; 32]>,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub revoked_at: Option<DateTime<Utc>>,
}

impl OwnerSession {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        session_id: String,
        token_hash: [u8; 32],
        kind: SessionKind,
        subject: String,
        email: Option<String>,
        name: Option<String>,
        csrf_token_hash: Option<[u8; 32]>,
        created_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Self {
        Self {
            session_id,
            token_hash,
            kind,
            subject,
            email,
            name,
            csrf_token_hash,
            created_at,
            expires_at,
            revoked_at: None,
        }
    }

    /// Reconstructs an [`OwnerSession`] from persisted storage fields (preserving `revoked_at`,
    /// `token_hash`, and `csrf_token_hash`).
    #[allow(clippy::too_many_arguments)]
    pub fn from_persisted(
        session_id: String,
        token_hash: [u8; 32],
        kind: SessionKind,
        subject: String,
        email: Option<String>,
        name: Option<String>,
        csrf_token_hash: Option<[u8; 32]>,
        created_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
        revoked_at: Option<DateTime<Utc>>,
    ) -> Self {
        Self {
            session_id,
            token_hash,
            kind,
            subject,
            email,
            name,
            csrf_token_hash,
            created_at,
            expires_at,
            revoked_at,
        }
    }

    pub fn token_hash(&self) -> &[u8; 32] {
        &self.token_hash
    }

    pub fn csrf_token_hash(&self) -> Option<&[u8; 32]> {
        self.csrf_token_hash.as_ref()
    }

    pub fn is_active_at(&self, now: DateTime<Utc>) -> bool {
        self.revoked_at.is_none() && now < self.expires_at
    }
}

impl fmt::Debug for OwnerSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnerSession")
            .field("session_id", &self.session_id)
            .field("token_hash", &"[REDACTED]")
            .field("kind", &self.kind)
            .field("subject", &self.subject)
            .field("email", &self.email)
            .field("name", &self.name)
            .field(
                "csrf_token_hash",
                &self.csrf_token_hash.as_ref().map(|_| "[REDACTED]"),
            )
            .field("created_at", &self.created_at)
            .field("expires_at", &self.expires_at)
            .field("revoked_at", &self.revoked_at)
            .finish()
    }
}

/// Async persistence boundary for owner sessions (ready for PostgreSQL/SQLx implementation).
#[async_trait]
pub trait SessionStore: Send + Sync {
    async fn create(&self, session: OwnerSession) -> Result<(), AuthStoreError>;

    async fn find_by_token_hash(
        &self,
        kind: SessionKind,
        token_hash: &[u8; 32],
    ) -> Result<Option<OwnerSession>, AuthStoreError>;

    async fn find_by_id(&self, session_id: &str) -> Result<Option<OwnerSession>, AuthStoreError>;

    async fn revoke(
        &self,
        session_id: &str,
        revoked_at: DateTime<Utc>,
    ) -> Result<bool, AuthStoreError>;

    async fn revoke_all_for_subject(
        &self,
        subject: &str,
        revoked_at: DateTime<Utc>,
    ) -> Result<u64, AuthStoreError>;

    async fn purge_expired(&self, now: DateTime<Utc>) -> Result<u64, AuthStoreError>;
}

#[derive(Default)]
struct InMemorySessionIndex {
    by_id: HashMap<String, OwnerSession>,
    by_hash: HashMap<[u8; 32], String>,
}

/// Reference in-memory [`SessionStore`] for development and offline integration tests.
///
/// Uses an `O(1)` SHA-256 digest index paired with constant-time digest verification, lazily
/// prunes expired entries on insert, and retains unexpired revoked records until `expires_at`.
#[derive(Default)]
pub struct InMemorySessionStore {
    inner: RwLock<InMemorySessionIndex>,
}

impl InMemorySessionStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of stored session records (intended for diagnostics and tests).
    pub async fn len(&self) -> usize {
        self.inner.read().await.by_id.len()
    }

    pub async fn is_empty(&self) -> bool {
        self.inner.read().await.by_id.is_empty()
    }
}

impl fmt::Debug for InMemorySessionStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InMemorySessionStore")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl SessionStore for InMemorySessionStore {
    async fn create(&self, session: OwnerSession) -> Result<(), AuthStoreError> {
        let mut guard = self.inner.write().await;
        let now = session.created_at;
        let mut expired_hashes = Vec::new();
        guard.by_id.retain(|_, existing| {
            let keep = existing.expires_at > now;
            if !keep {
                expired_hashes.push(*existing.token_hash());
            }
            keep
        });
        for hash in expired_hashes {
            guard.by_hash.remove(&hash);
        }

        if guard.by_id.contains_key(&session.session_id)
            || guard.by_hash.contains_key(session.token_hash())
        {
            return Err(AuthStoreError::DuplicateId);
        }
        guard
            .by_hash
            .insert(*session.token_hash(), session.session_id.clone());
        guard.by_id.insert(session.session_id.clone(), session);
        Ok(())
    }

    async fn find_by_token_hash(
        &self,
        kind: SessionKind,
        token_hash: &[u8; 32],
    ) -> Result<Option<OwnerSession>, AuthStoreError> {
        let guard = self.inner.read().await;
        let Some(session_id) = guard.by_hash.get(token_hash) else {
            return Ok(None);
        };
        let Some(session) = guard.by_id.get(session_id) else {
            return Ok(None);
        };
        if session.kind == kind && constant_time_eq_digest(session.token_hash(), token_hash) {
            Ok(Some(session.clone()))
        } else {
            Ok(None)
        }
    }

    async fn find_by_id(&self, session_id: &str) -> Result<Option<OwnerSession>, AuthStoreError> {
        let guard = self.inner.read().await;
        Ok(guard.by_id.get(session_id).cloned())
    }

    async fn revoke(
        &self,
        session_id: &str,
        revoked_at: DateTime<Utc>,
    ) -> Result<bool, AuthStoreError> {
        let mut guard = self.inner.write().await;
        let token_hash = match guard.by_id.get_mut(session_id) {
            Some(session) if session.revoked_at.is_none() => {
                session.revoked_at = Some(revoked_at);
                *session.token_hash()
            }
            _ => return Ok(false),
        };
        guard.by_hash.remove(&token_hash);
        Ok(true)
    }

    async fn revoke_all_for_subject(
        &self,
        subject: &str,
        revoked_at: DateTime<Utc>,
    ) -> Result<u64, AuthStoreError> {
        let mut guard = self.inner.write().await;
        let mut hashes_to_remove = Vec::new();
        for session in guard.by_id.values_mut() {
            if session.subject == subject && session.revoked_at.is_none() {
                session.revoked_at = Some(revoked_at);
                hashes_to_remove.push(*session.token_hash());
            }
        }
        let count = hashes_to_remove.len() as u64;
        for hash in hashes_to_remove {
            guard.by_hash.remove(&hash);
        }
        Ok(count)
    }

    async fn purge_expired(&self, now: DateTime<Utc>) -> Result<u64, AuthStoreError> {
        let mut guard = self.inner.write().await;
        let before = guard.by_id.len();
        let mut expired_hashes = Vec::new();
        guard.by_id.retain(|_, session| {
            let keep = session.expires_at > now;
            if !keep {
                expired_hashes.push(*session.token_hash());
            }
            keep
        });
        for hash in expired_hashes {
            guard.by_hash.remove(&hash);
        }
        Ok((before - guard.by_id.len()) as u64)
    }
}
