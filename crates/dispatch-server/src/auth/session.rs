//! Server-side owner session store abstraction and in-memory reference implementation.
//!
//! Only cryptographic SHA-256 hashes of session credentials and CSRF tokens are stored;
//! raw session secrets are never persisted or rendered in `Debug` output.

use std::collections::HashMap;
use std::fmt;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::RwLock;

use super::crypto::constant_time_eq_digest;

/// Persistence errors returned by [`SessionStore`] and [`super::WorkerTokenStore`].
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum AuthStoreError {
    #[error("record identifier already exists")]
    DuplicateId,
    #[error("auth store unavailable: {0}")]
    Storage(String),
}

/// Transport mechanism used to present an owner session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionKind {
    /// Browser session authenticated via an `HttpOnly` cookie and protected by CSRF checks.
    WebCookie,
    /// Native desktop/mobile session authenticated via an `Authorization: Bearer` header.
    NativeBearer,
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

/// Reference in-memory [`SessionStore`] for development and offline integration tests.
#[derive(Default)]
pub struct InMemorySessionStore {
    sessions: RwLock<HashMap<String, OwnerSession>>,
}

impl InMemorySessionStore {
    pub fn new() -> Self {
        Self::default()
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
        let mut guard = self.sessions.write().await;
        if guard.contains_key(&session.session_id) {
            return Err(AuthStoreError::DuplicateId);
        }
        guard.insert(session.session_id.clone(), session);
        Ok(())
    }

    async fn find_by_token_hash(
        &self,
        kind: SessionKind,
        token_hash: &[u8; 32],
    ) -> Result<Option<OwnerSession>, AuthStoreError> {
        let guard = self.sessions.read().await;
        let mut matched: Option<OwnerSession> = None;
        for session in guard.values() {
            if session.kind == kind && constant_time_eq_digest(session.token_hash(), token_hash) {
                matched = Some(session.clone());
            }
        }
        Ok(matched)
    }

    async fn find_by_id(&self, session_id: &str) -> Result<Option<OwnerSession>, AuthStoreError> {
        let guard = self.sessions.read().await;
        Ok(guard.get(session_id).cloned())
    }

    async fn revoke(
        &self,
        session_id: &str,
        revoked_at: DateTime<Utc>,
    ) -> Result<bool, AuthStoreError> {
        let mut guard = self.sessions.write().await;
        if let Some(session) = guard.get_mut(session_id) {
            if session.revoked_at.is_none() {
                session.revoked_at = Some(revoked_at);
                return Ok(true);
            }
            return Ok(false);
        }
        Ok(false)
    }

    async fn revoke_all_for_subject(
        &self,
        subject: &str,
        revoked_at: DateTime<Utc>,
    ) -> Result<u64, AuthStoreError> {
        let mut guard = self.sessions.write().await;
        let mut count = 0u64;
        for session in guard.values_mut() {
            if session.subject == subject && session.revoked_at.is_none() {
                session.revoked_at = Some(revoked_at);
                count += 1;
            }
        }
        Ok(count)
    }

    async fn purge_expired(&self, now: DateTime<Utc>) -> Result<u64, AuthStoreError> {
        let mut guard = self.sessions.write().await;
        let before = guard.len();
        guard.retain(|_, session| session.expires_at > now);
        Ok((before - guard.len()) as u64)
    }
}
