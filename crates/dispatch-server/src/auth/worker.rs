//! Revocable worker bearer-token store abstraction and in-memory reference implementation.
//!
//! Designed for `dispatch-mcp` worker bridges:
//! - Tokens are bound to a specific `(OrgId, AgentId)` pair.
//! - Only SHA-256 digests are persisted and compared in constant time.
//! - Supports expiration and immediate revocation.

use std::collections::HashMap;
use std::fmt;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, CredentialId, OrgId};
use tokio::sync::RwLock;

use super::crypto::{SecretToken, constant_time_eq_digest};
use super::session::AuthStoreError;

/// Stored metadata and digest for a revocable worker bearer token.
///
/// Never stores raw bearer token material and redacts its digest in [`fmt::Debug`].
#[derive(Clone, PartialEq, Eq)]
pub struct WorkerTokenRecord {
    pub token_id: CredentialId,
    token_hash: [u8; 32],
    pub org_id: OrgId,
    pub agent_id: AgentId,
    pub label: Option<String>,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub revoked_at: Option<DateTime<Utc>>,
}

impl WorkerTokenRecord {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        token_id: CredentialId,
        token_hash: [u8; 32],
        org_id: OrgId,
        agent_id: AgentId,
        label: Option<String>,
        created_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Self {
        Self {
            token_id,
            token_hash,
            org_id,
            agent_id,
            label,
            created_at,
            expires_at,
            revoked_at: None,
        }
    }

    pub fn token_hash(&self) -> &[u8; 32] {
        &self.token_hash
    }

    pub fn is_active_at(&self, now: DateTime<Utc>) -> bool {
        self.revoked_at.is_none() && now < self.expires_at
    }
}

impl fmt::Debug for WorkerTokenRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerTokenRecord")
            .field("token_id", &self.token_id)
            .field("token_hash", &"[REDACTED]")
            .field("org_id", &self.org_id)
            .field("agent_id", &self.agent_id)
            .field("label", &self.label)
            .field("created_at", &self.created_at)
            .field("expires_at", &self.expires_at)
            .field("revoked_at", &self.revoked_at)
            .finish()
    }
}

/// One-time issuance result pairing the stored [`WorkerTokenRecord`] with the raw
/// bearer token to hand off to the worker runtime.
#[derive(Debug, Clone)]
pub struct IssuedWorkerToken {
    pub record: WorkerTokenRecord,
    pub bearer_token: SecretToken,
}

/// Async persistence boundary for worker bearer tokens (ready for PostgreSQL/SQLx implementation).
#[async_trait]
pub trait WorkerTokenStore: Send + Sync {
    async fn insert(&self, record: WorkerTokenRecord) -> Result<(), AuthStoreError>;

    async fn find_by_token_hash(
        &self,
        token_hash: &[u8; 32],
    ) -> Result<Option<WorkerTokenRecord>, AuthStoreError>;

    async fn find_by_id(
        &self,
        token_id: &CredentialId,
    ) -> Result<Option<WorkerTokenRecord>, AuthStoreError>;

    async fn revoke(
        &self,
        token_id: &CredentialId,
        revoked_at: DateTime<Utc>,
    ) -> Result<bool, AuthStoreError>;

    async fn revoke_for_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        revoked_at: DateTime<Utc>,
    ) -> Result<u64, AuthStoreError>;

    async fn list_for_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Vec<WorkerTokenRecord>, AuthStoreError>;

    async fn purge_expired(&self, now: DateTime<Utc>) -> Result<u64, AuthStoreError>;
}

/// Reference in-memory [`WorkerTokenStore`] for development and offline integration tests.
#[derive(Default)]
pub struct InMemoryWorkerTokenStore {
    tokens: RwLock<HashMap<CredentialId, WorkerTokenRecord>>,
}

impl InMemoryWorkerTokenStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl fmt::Debug for InMemoryWorkerTokenStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InMemoryWorkerTokenStore")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl WorkerTokenStore for InMemoryWorkerTokenStore {
    async fn insert(&self, record: WorkerTokenRecord) -> Result<(), AuthStoreError> {
        let mut guard = self.tokens.write().await;
        if guard.contains_key(&record.token_id) {
            return Err(AuthStoreError::DuplicateId);
        }
        guard.insert(record.token_id.clone(), record);
        Ok(())
    }

    async fn find_by_token_hash(
        &self,
        token_hash: &[u8; 32],
    ) -> Result<Option<WorkerTokenRecord>, AuthStoreError> {
        let guard = self.tokens.read().await;
        let mut matched: Option<WorkerTokenRecord> = None;
        for record in guard.values() {
            if constant_time_eq_digest(record.token_hash(), token_hash) {
                matched = Some(record.clone());
            }
        }
        Ok(matched)
    }

    async fn find_by_id(
        &self,
        token_id: &CredentialId,
    ) -> Result<Option<WorkerTokenRecord>, AuthStoreError> {
        let guard = self.tokens.read().await;
        Ok(guard.get(token_id).cloned())
    }

    async fn revoke(
        &self,
        token_id: &CredentialId,
        revoked_at: DateTime<Utc>,
    ) -> Result<bool, AuthStoreError> {
        let mut guard = self.tokens.write().await;
        if let Some(record) = guard.get_mut(token_id) {
            if record.revoked_at.is_none() {
                record.revoked_at = Some(revoked_at);
                return Ok(true);
            }
            return Ok(false);
        }
        Ok(false)
    }

    async fn revoke_for_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        revoked_at: DateTime<Utc>,
    ) -> Result<u64, AuthStoreError> {
        let mut guard = self.tokens.write().await;
        let mut count = 0u64;
        for record in guard.values_mut() {
            if &record.org_id == org_id
                && &record.agent_id == agent_id
                && record.revoked_at.is_none()
            {
                record.revoked_at = Some(revoked_at);
                count += 1;
            }
        }
        Ok(count)
    }

    async fn list_for_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Vec<WorkerTokenRecord>, AuthStoreError> {
        let guard = self.tokens.read().await;
        let mut out: Vec<WorkerTokenRecord> = guard
            .values()
            .filter(|r| &r.org_id == org_id && &r.agent_id == agent_id)
            .cloned()
            .collect();
        out.sort_by_key(|a| a.created_at);
        Ok(out)
    }

    async fn purge_expired(&self, now: DateTime<Utc>) -> Result<u64, AuthStoreError> {
        let mut guard = self.tokens.write().await;
        let before = guard.len();
        guard.retain(|_, record| record.expires_at > now);
        Ok((before - guard.len()) as u64)
    }
}
