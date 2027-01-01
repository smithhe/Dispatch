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
use dispatch_core::{AgentId, ChatSessionId, ChatTurnId, CredentialId, OrgId, RoomId, RoomTurnId};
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
    pub comms_room_id: Option<RoomId>,
    pub comms_turn_id: Option<RoomTurnId>,
    pub chat_session_id: Option<ChatSessionId>,
    pub chat_turn_id: Option<ChatTurnId>,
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
            comms_room_id: None,
            comms_turn_id: None,
            chat_session_id: None,
            chat_turn_id: None,
            created_at,
            expires_at,
            revoked_at: None,
        }
    }

    /// Attaches an explicit room/turn comms scope to this worker token record.
    pub fn with_comms_scope(mut self, room_id: RoomId, turn_id: RoomTurnId) -> Self {
        self.comms_room_id = Some(room_id);
        self.comms_turn_id = Some(turn_id);
        self.chat_session_id = None;
        self.chat_turn_id = None;
        self
    }

    /// Attaches an explicit session/turn `/chat` scope to this worker token record.
    pub fn with_chat_scope(mut self, session_id: ChatSessionId, turn_id: ChatTurnId) -> Self {
        self.chat_session_id = Some(session_id);
        self.chat_turn_id = Some(turn_id);
        self.comms_room_id = None;
        self.comms_turn_id = None;
        self
    }

    /// Reconstructs a [`WorkerTokenRecord`] from persisted storage fields (preserving `revoked_at`,
    /// `token_hash`, and optional comms room/turn or chat session/turn scope).
    #[allow(clippy::too_many_arguments)]
    pub fn from_persisted(
        token_id: CredentialId,
        token_hash: [u8; 32],
        org_id: OrgId,
        agent_id: AgentId,
        label: Option<String>,
        comms_room_id: Option<RoomId>,
        comms_turn_id: Option<RoomTurnId>,
        chat_session_id: Option<ChatSessionId>,
        chat_turn_id: Option<ChatTurnId>,
        created_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
        revoked_at: Option<DateTime<Utc>>,
    ) -> Self {
        Self {
            token_id,
            token_hash,
            org_id,
            agent_id,
            label,
            comms_room_id,
            comms_turn_id,
            chat_session_id,
            chat_turn_id,
            created_at,
            expires_at,
            revoked_at,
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
            .field("comms_room_id", &self.comms_room_id)
            .field("comms_turn_id", &self.comms_turn_id)
            .field("chat_session_id", &self.chat_session_id)
            .field("chat_turn_id", &self.chat_turn_id)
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

    /// Monotonically extends `expires_at` (`GREATEST(expires_at, new_expires_at)`) for an active
    /// (non-revoked) worker token. Returns `Ok(true)` if an active token matched and `Ok(false)`
    /// if the token does not exist or has already been revoked. NEVER un-revokes a revoked token.
    async fn extend_expiry(
        &self,
        token_id: &CredentialId,
        new_expires_at: DateTime<Utc>,
    ) -> Result<bool, AuthStoreError>;

    async fn revoke_for_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        revoked_at: DateTime<Utc>,
    ) -> Result<u64, AuthStoreError>;

    /// Atomically revokes all active worker tokens for `(org_id, agent_id)` and inserts
    /// `replacement` inside a single transaction or write lock so a failed insert never strands
    /// the agent without credentials and concurrent rotations serialize cleanly.
    async fn rotate_for_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        replacement: WorkerTokenRecord,
        revoked_at: DateTime<Utc>,
    ) -> Result<u64, AuthStoreError>;

    async fn list_for_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Vec<WorkerTokenRecord>, AuthStoreError>;

    async fn purge_expired(&self, now: DateTime<Utc>) -> Result<u64, AuthStoreError>;
}

#[derive(Default)]
struct InMemoryWorkerTokenIndex {
    by_id: HashMap<CredentialId, WorkerTokenRecord>,
    by_hash: HashMap<[u8; 32], CredentialId>,
}

/// Reference in-memory [`WorkerTokenStore`] for development and offline integration tests.
///
/// Uses an `O(1)` SHA-256 digest index paired with constant-time digest verification, lazily
/// prunes expired entries on insert, and retains unexpired revoked records until `expires_at`.
#[derive(Default)]
pub struct InMemoryWorkerTokenStore {
    inner: RwLock<InMemoryWorkerTokenIndex>,
}

impl InMemoryWorkerTokenStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of stored worker token records (intended for diagnostics and tests).
    pub async fn len(&self) -> usize {
        self.inner.read().await.by_id.len()
    }

    pub async fn is_empty(&self) -> bool {
        self.inner.read().await.by_id.is_empty()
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
        let mut guard = self.inner.write().await;
        let now = record.created_at;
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

        if guard.by_id.contains_key(&record.token_id)
            || guard.by_hash.contains_key(record.token_hash())
        {
            return Err(AuthStoreError::DuplicateId);
        }
        guard
            .by_hash
            .insert(*record.token_hash(), record.token_id.clone());
        guard.by_id.insert(record.token_id.clone(), record);
        Ok(())
    }

    async fn find_by_token_hash(
        &self,
        token_hash: &[u8; 32],
    ) -> Result<Option<WorkerTokenRecord>, AuthStoreError> {
        let guard = self.inner.read().await;
        let Some(token_id) = guard.by_hash.get(token_hash) else {
            return Ok(None);
        };
        let Some(record) = guard.by_id.get(token_id) else {
            return Ok(None);
        };
        if constant_time_eq_digest(record.token_hash(), token_hash) {
            Ok(Some(record.clone()))
        } else {
            Ok(None)
        }
    }

    async fn find_by_id(
        &self,
        token_id: &CredentialId,
    ) -> Result<Option<WorkerTokenRecord>, AuthStoreError> {
        let guard = self.inner.read().await;
        Ok(guard.by_id.get(token_id).cloned())
    }

    async fn revoke(
        &self,
        token_id: &CredentialId,
        revoked_at: DateTime<Utc>,
    ) -> Result<bool, AuthStoreError> {
        let mut guard = self.inner.write().await;
        let token_hash = match guard.by_id.get_mut(token_id) {
            Some(record) if record.revoked_at.is_none() => {
                record.revoked_at = Some(revoked_at);
                *record.token_hash()
            }
            _ => return Ok(false),
        };
        guard.by_hash.remove(&token_hash);
        Ok(true)
    }

    async fn extend_expiry(
        &self,
        token_id: &CredentialId,
        new_expires_at: DateTime<Utc>,
    ) -> Result<bool, AuthStoreError> {
        let mut guard = self.inner.write().await;
        let Some(record) = guard.by_id.get_mut(token_id) else {
            return Ok(false);
        };
        if record.revoked_at.is_some() {
            return Ok(false);
        }
        if new_expires_at > record.expires_at {
            record.expires_at = new_expires_at;
        }
        Ok(true)
    }

    async fn revoke_for_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        revoked_at: DateTime<Utc>,
    ) -> Result<u64, AuthStoreError> {
        let mut guard = self.inner.write().await;
        let mut hashes_to_remove = Vec::new();
        for record in guard.by_id.values_mut() {
            if &record.org_id == org_id
                && &record.agent_id == agent_id
                && record.revoked_at.is_none()
            {
                record.revoked_at = Some(revoked_at);
                hashes_to_remove.push(*record.token_hash());
            }
        }
        let count = hashes_to_remove.len() as u64;
        for hash in hashes_to_remove {
            guard.by_hash.remove(&hash);
        }
        Ok(count)
    }

    async fn rotate_for_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        replacement: WorkerTokenRecord,
        revoked_at: DateTime<Utc>,
    ) -> Result<u64, AuthStoreError> {
        let mut guard = self.inner.write().await;
        if guard.by_id.contains_key(&replacement.token_id)
            || guard.by_hash.contains_key(replacement.token_hash())
        {
            return Err(AuthStoreError::DuplicateId);
        }

        let now = replacement.created_at;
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

        let mut hashes_to_remove = Vec::new();
        for record in guard.by_id.values_mut() {
            if &record.org_id == org_id
                && &record.agent_id == agent_id
                && record.revoked_at.is_none()
            {
                record.revoked_at = Some(revoked_at);
                hashes_to_remove.push(*record.token_hash());
            }
        }
        let revoked_count = hashes_to_remove.len() as u64;
        for hash in hashes_to_remove {
            guard.by_hash.remove(&hash);
        }

        guard
            .by_hash
            .insert(*replacement.token_hash(), replacement.token_id.clone());
        guard
            .by_id
            .insert(replacement.token_id.clone(), replacement);
        Ok(revoked_count)
    }

    async fn list_for_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Vec<WorkerTokenRecord>, AuthStoreError> {
        let guard = self.inner.read().await;
        let mut out: Vec<WorkerTokenRecord> = guard
            .by_id
            .values()
            .filter(|r| &r.org_id == org_id && &r.agent_id == agent_id)
            .cloned()
            .collect();
        out.sort_by_key(|a| a.created_at);
        Ok(out)
    }

    async fn purge_expired(&self, now: DateTime<Utc>) -> Result<u64, AuthStoreError> {
        let mut guard = self.inner.write().await;
        let before = guard.by_id.len();
        let mut purged_hashes = Vec::new();
        guard.by_id.retain(|_, record| {
            let keep = record.expires_at > now;
            if !keep {
                purged_hashes.push(*record.token_hash());
            }
            keep
        });
        for hash in purged_hashes {
            guard.by_hash.remove(&hash);
        }
        Ok((before - guard.by_id.len()) as u64)
    }
}
