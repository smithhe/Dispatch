//! PostgreSQL/SQLx implementations of [`SessionStore`] and [`WorkerTokenStore`].
//!
//! Expired rows are purged strictly out-of-band via [`SessionStore::purge_expired`] and
//! [`WorkerTokenStore::purge_expired`] (`DELETE ... WHERE expires_at <= $1`), preserving
//! unexpired revoked audit records until their original expiration time.

use std::str::FromStr;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, ChatSessionId, ChatTurnId, CredentialId, OrgId, RoomId, RoomTurnId};
use sqlx::{PgPool, Row};

use crate::auth::crypto::constant_time_eq_digest;
use crate::auth::{
    AuthStoreError, OwnerSession, SessionKind, SessionStore, WorkerTokenRecord, WorkerTokenStore,
};

use super::{is_foreign_key_violation, is_unique_violation};

/// PostgreSQL-backed [`SessionStore`] for browser cookie and native bearer owner sessions.
#[derive(Debug, Clone)]
pub struct PostgresSessionStore {
    pool: PgPool,
}

impl PostgresSessionStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

fn parse_digest_32(bytes: Vec<u8>, field: &'static str) -> Result<[u8; 32], AuthStoreError> {
    bytes
        .try_into()
        .map_err(|_| AuthStoreError::Storage(format!("invalid {field} digest length in database")))
}

fn map_session_row(row: &sqlx::postgres::PgRow) -> Result<OwnerSession, AuthStoreError> {
    let session_id: String = row.try_get("session_id").map_err(storage_err)?;
    let token_hash_bytes: Vec<u8> = row.try_get("token_hash").map_err(storage_err)?;
    let token_hash = parse_digest_32(token_hash_bytes, "token_hash")?;
    let kind_raw: String = row.try_get("kind").map_err(storage_err)?;
    let kind =
        SessionKind::from_str(&kind_raw).map_err(|err| AuthStoreError::Storage(err.to_string()))?;
    let subject: String = row.try_get("subject").map_err(storage_err)?;
    let email: Option<String> = row.try_get("email").map_err(storage_err)?;
    let name: Option<String> = row.try_get("name").map_err(storage_err)?;
    let csrf_bytes: Option<Vec<u8>> = row.try_get("csrf_token_hash").map_err(storage_err)?;
    let csrf_token_hash = csrf_bytes
        .map(|b| parse_digest_32(b, "csrf_token_hash"))
        .transpose()?;
    let created_at: DateTime<Utc> = row.try_get("created_at").map_err(storage_err)?;
    let expires_at: DateTime<Utc> = row.try_get("expires_at").map_err(storage_err)?;
    let revoked_at: Option<DateTime<Utc>> = row.try_get("revoked_at").map_err(storage_err)?;

    Ok(OwnerSession::from_persisted(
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
    ))
}

#[async_trait]
impl SessionStore for PostgresSessionStore {
    async fn create(&self, session: OwnerSession) -> Result<(), AuthStoreError> {
        sqlx::query(
            r#"
            INSERT INTO owner_sessions (
                session_id,
                token_hash,
                kind,
                subject,
                email,
                name,
                csrf_token_hash,
                created_at,
                expires_at,
                revoked_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            "#,
        )
        .bind(&session.session_id)
        .bind(session.token_hash().as_slice())
        .bind(session.kind.as_str())
        .bind(&session.subject)
        .bind(&session.email)
        .bind(&session.name)
        .bind(session.csrf_token_hash().map(|h| h.as_slice()))
        .bind(session.created_at)
        .bind(session.expires_at)
        .bind(session.revoked_at)
        .execute(&self.pool)
        .await
        .map_err(|err| {
            if is_unique_violation(&err) {
                AuthStoreError::DuplicateId
            } else {
                storage_err(err)
            }
        })?;

        Ok(())
    }

    /// Looks up a non-revoked session by `(kind, token_hash)`.
    ///
    /// Note: expiry (`expires_at <= now`) is intentionally NOT filtered in SQL so callers such as
    /// [`crate::auth::AuthService`] evaluate [`OwnerSession::is_active_at`] deterministically
    /// against their own clock.
    async fn find_by_token_hash(
        &self,
        kind: SessionKind,
        token_hash: &[u8; 32],
    ) -> Result<Option<OwnerSession>, AuthStoreError> {
        let row = sqlx::query(
            r#"
            SELECT
                session_id,
                token_hash,
                kind,
                subject,
                email,
                name,
                csrf_token_hash,
                created_at,
                expires_at,
                revoked_at
            FROM owner_sessions
            WHERE kind = $1
              AND token_hash = $2
              AND revoked_at IS NULL
            "#,
        )
        .bind(kind.as_str())
        .bind(token_hash.as_slice())
        .fetch_optional(&self.pool)
        .await
        .map_err(storage_err)?;

        let Some(row) = row else {
            return Ok(None);
        };
        let session = map_session_row(&row)?;
        if session.kind == kind && constant_time_eq_digest(session.token_hash(), token_hash) {
            Ok(Some(session))
        } else {
            Ok(None)
        }
    }

    async fn find_by_id(&self, session_id: &str) -> Result<Option<OwnerSession>, AuthStoreError> {
        let row = sqlx::query(
            r#"
            SELECT
                session_id,
                token_hash,
                kind,
                subject,
                email,
                name,
                csrf_token_hash,
                created_at,
                expires_at,
                revoked_at
            FROM owner_sessions
            WHERE session_id = $1
            "#,
        )
        .bind(session_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(storage_err)?;

        row.as_ref().map(map_session_row).transpose()
    }

    async fn revoke(
        &self,
        session_id: &str,
        revoked_at: DateTime<Utc>,
    ) -> Result<bool, AuthStoreError> {
        let result = sqlx::query(
            r#"
            UPDATE owner_sessions
            SET revoked_at = $2
            WHERE session_id = $1
              AND revoked_at IS NULL
            "#,
        )
        .bind(session_id)
        .bind(revoked_at)
        .execute(&self.pool)
        .await
        .map_err(storage_err)?;

        Ok(result.rows_affected() > 0)
    }

    async fn revoke_all_for_subject(
        &self,
        subject: &str,
        revoked_at: DateTime<Utc>,
    ) -> Result<u64, AuthStoreError> {
        let result = sqlx::query(
            r#"
            UPDATE owner_sessions
            SET revoked_at = $2
            WHERE subject = $1
              AND revoked_at IS NULL
            "#,
        )
        .bind(subject)
        .bind(revoked_at)
        .execute(&self.pool)
        .await
        .map_err(storage_err)?;

        Ok(result.rows_affected())
    }

    async fn purge_expired(&self, now: DateTime<Utc>) -> Result<u64, AuthStoreError> {
        let result = sqlx::query(
            r#"
            DELETE FROM owner_sessions
            WHERE expires_at <= $1
            "#,
        )
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(storage_err)?;

        Ok(result.rows_affected())
    }
}

/// PostgreSQL-backed [`WorkerTokenStore`] for revocable `(OrgId, AgentId)` worker bearer tokens.
#[derive(Debug, Clone)]
pub struct PostgresWorkerTokenStore {
    pool: PgPool,
}

impl PostgresWorkerTokenStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

fn map_worker_token_row(row: &sqlx::postgres::PgRow) -> Result<WorkerTokenRecord, AuthStoreError> {
    let token_id_raw: String = row.try_get("token_id").map_err(storage_err)?;
    let token_id =
        CredentialId::new(token_id_raw).map_err(|err| AuthStoreError::Storage(err.to_string()))?;
    let token_hash_bytes: Vec<u8> = row.try_get("token_hash").map_err(storage_err)?;
    let token_hash = parse_digest_32(token_hash_bytes, "token_hash")?;
    let org_id_raw: String = row.try_get("org_id").map_err(storage_err)?;
    let org_id = OrgId::new(org_id_raw).map_err(|err| AuthStoreError::Storage(err.to_string()))?;
    let agent_id_raw: String = row.try_get("agent_id").map_err(storage_err)?;
    let agent_id =
        AgentId::new(agent_id_raw).map_err(|err| AuthStoreError::Storage(err.to_string()))?;
    let label: Option<String> = row.try_get("label").map_err(storage_err)?;
    let comms_room_id = row
        .try_get::<Option<String>, _>("comms_room_id")
        .map_err(storage_err)?
        .map(RoomId::new)
        .transpose()
        .map_err(|err| AuthStoreError::Storage(err.to_string()))?;
    let comms_turn_id = row
        .try_get::<Option<String>, _>("comms_turn_id")
        .map_err(storage_err)?
        .map(RoomTurnId::new)
        .transpose()
        .map_err(|err| AuthStoreError::Storage(err.to_string()))?;
    let chat_session_id = row
        .try_get::<Option<String>, _>("chat_session_id")
        .map_err(storage_err)?
        .map(ChatSessionId::new)
        .transpose()
        .map_err(|err| AuthStoreError::Storage(err.to_string()))?;
    let chat_turn_id = row
        .try_get::<Option<String>, _>("chat_turn_id")
        .map_err(storage_err)?
        .map(ChatTurnId::new)
        .transpose()
        .map_err(|err| AuthStoreError::Storage(err.to_string()))?;
    let created_at: DateTime<Utc> = row.try_get("created_at").map_err(storage_err)?;
    let expires_at: DateTime<Utc> = row.try_get("expires_at").map_err(storage_err)?;
    let revoked_at: Option<DateTime<Utc>> = row.try_get("revoked_at").map_err(storage_err)?;

    Ok(WorkerTokenRecord::from_persisted(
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
    ))
}

#[async_trait]
impl WorkerTokenStore for PostgresWorkerTokenStore {
    async fn insert(&self, record: WorkerTokenRecord) -> Result<(), AuthStoreError> {
        sqlx::query(
            r#"
            INSERT INTO worker_tokens (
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
                revoked_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            "#,
        )
        .bind(record.token_id.as_str())
        .bind(record.token_hash().as_slice())
        .bind(record.org_id.as_str())
        .bind(record.agent_id.as_str())
        .bind(&record.label)
        .bind(record.comms_room_id.as_ref().map(RoomId::as_str))
        .bind(record.comms_turn_id.as_ref().map(RoomTurnId::as_str))
        .bind(record.chat_session_id.as_ref().map(ChatSessionId::as_str))
        .bind(record.chat_turn_id.as_ref().map(ChatTurnId::as_str))
        .bind(record.created_at)
        .bind(record.expires_at)
        .bind(record.revoked_at)
        .execute(&self.pool)
        .await
        .map_err(|err| {
            if is_unique_violation(&err) {
                AuthStoreError::DuplicateId
            } else if is_foreign_key_violation(&err) {
                AuthStoreError::InvalidReference("agent")
            } else {
                storage_err(err)
            }
        })?;

        Ok(())
    }

    /// Looks up a non-revoked worker token by `token_hash`.
    ///
    /// Note: expiry (`expires_at <= now`) is intentionally NOT filtered in SQL so callers such as
    /// [`crate::auth::AuthService`] evaluate [`WorkerTokenRecord::is_active_at`] deterministically
    /// against their own clock.
    async fn find_by_token_hash(
        &self,
        token_hash: &[u8; 32],
    ) -> Result<Option<WorkerTokenRecord>, AuthStoreError> {
        let row = sqlx::query(
            r#"
            SELECT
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
                revoked_at
            FROM worker_tokens
            WHERE token_hash = $1
              AND revoked_at IS NULL
            "#,
        )
        .bind(token_hash.as_slice())
        .fetch_optional(&self.pool)
        .await
        .map_err(storage_err)?;

        let Some(row) = row else {
            return Ok(None);
        };
        let record = map_worker_token_row(&row)?;
        if constant_time_eq_digest(record.token_hash(), token_hash) {
            Ok(Some(record))
        } else {
            Ok(None)
        }
    }

    async fn find_by_id(
        &self,
        token_id: &CredentialId,
    ) -> Result<Option<WorkerTokenRecord>, AuthStoreError> {
        let row = sqlx::query(
            r#"
            SELECT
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
                revoked_at
            FROM worker_tokens
            WHERE token_id = $1
            "#,
        )
        .bind(token_id.as_str())
        .fetch_optional(&self.pool)
        .await
        .map_err(storage_err)?;

        row.as_ref().map(map_worker_token_row).transpose()
    }

    async fn revoke(
        &self,
        token_id: &CredentialId,
        revoked_at: DateTime<Utc>,
    ) -> Result<bool, AuthStoreError> {
        let result = sqlx::query(
            r#"
            UPDATE worker_tokens
            SET revoked_at = $2
            WHERE token_id = $1
              AND revoked_at IS NULL
            "#,
        )
        .bind(token_id.as_str())
        .bind(revoked_at)
        .execute(&self.pool)
        .await
        .map_err(storage_err)?;

        Ok(result.rows_affected() > 0)
    }

    async fn extend_expiry(
        &self,
        token_id: &CredentialId,
        new_expires_at: DateTime<Utc>,
    ) -> Result<bool, AuthStoreError> {
        let result = sqlx::query(
            r#"
            UPDATE worker_tokens
            SET expires_at = GREATEST(expires_at, $2)
            WHERE token_id = $1
              AND revoked_at IS NULL
            "#,
        )
        .bind(token_id.as_str())
        .bind(new_expires_at)
        .execute(&self.pool)
        .await
        .map_err(storage_err)?;

        Ok(result.rows_affected() > 0)
    }

    async fn revoke_for_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        revoked_at: DateTime<Utc>,
    ) -> Result<u64, AuthStoreError> {
        let result = sqlx::query(
            r#"
            UPDATE worker_tokens
            SET revoked_at = $3
            WHERE org_id = $1
              AND agent_id = $2
              AND revoked_at IS NULL
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .bind(revoked_at)
        .execute(&self.pool)
        .await
        .map_err(storage_err)?;

        Ok(result.rows_affected())
    }

    async fn rotate_for_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        replacement: WorkerTokenRecord,
        revoked_at: DateTime<Utc>,
    ) -> Result<u64, AuthStoreError> {
        let mut tx = self.pool.begin().await.map_err(storage_err)?;

        // Serialize concurrent rotations for the same agent under an explicit row lock while
        // allowing concurrent foreign-key checks (`FOR NO KEY UPDATE`).
        let agent_exists = sqlx::query(
            r#"
            SELECT 1
            FROM agents
            WHERE org_id = $1 AND id = $2
            FOR NO KEY UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(storage_err)?;
        if agent_exists.is_none() {
            return Err(AuthStoreError::InvalidReference("agent"));
        }

        let revoke_res = sqlx::query(
            r#"
            UPDATE worker_tokens
            SET revoked_at = $3
            WHERE org_id = $1
              AND agent_id = $2
              AND revoked_at IS NULL
              AND expires_at > $3
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .bind(revoked_at)
        .execute(&mut *tx)
        .await
        .map_err(storage_err)?;

        sqlx::query(
            r#"
            INSERT INTO worker_tokens (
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
                revoked_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            "#,
        )
        .bind(replacement.token_id.as_str())
        .bind(replacement.token_hash().as_slice())
        .bind(replacement.org_id.as_str())
        .bind(replacement.agent_id.as_str())
        .bind(&replacement.label)
        .bind(replacement.comms_room_id.as_ref().map(RoomId::as_str))
        .bind(replacement.comms_turn_id.as_ref().map(RoomTurnId::as_str))
        .bind(
            replacement
                .chat_session_id
                .as_ref()
                .map(ChatSessionId::as_str),
        )
        .bind(replacement.chat_turn_id.as_ref().map(ChatTurnId::as_str))
        .bind(replacement.created_at)
        .bind(replacement.expires_at)
        .bind(replacement.revoked_at)
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            if is_unique_violation(&err) {
                AuthStoreError::DuplicateId
            } else if is_foreign_key_violation(&err) {
                AuthStoreError::InvalidReference("agent")
            } else {
                storage_err(err)
            }
        })?;

        tx.commit().await.map_err(storage_err)?;
        Ok(revoke_res.rows_affected())
    }

    async fn list_for_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Vec<WorkerTokenRecord>, AuthStoreError> {
        let rows = sqlx::query(
            r#"
            SELECT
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
                revoked_at
            FROM worker_tokens
            WHERE org_id = $1
              AND agent_id = $2
            ORDER BY created_at ASC, token_id ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(storage_err)?;

        rows.iter().map(map_worker_token_row).collect()
    }

    async fn purge_expired(&self, now: DateTime<Utc>) -> Result<u64, AuthStoreError> {
        let result = sqlx::query(
            r#"
            DELETE FROM worker_tokens
            WHERE expires_at <= $1
            "#,
        )
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(storage_err)?;

        Ok(result.rows_affected())
    }
}

fn storage_err(err: sqlx::Error) -> AuthStoreError {
    AuthStoreError::Storage(err.to_string())
}
