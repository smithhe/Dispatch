//! Persistence trait (`LinearIdentityStore`) with PostgreSQL (`0004_linear_agent_identities.sql`)
//! and deterministic in-memory implementations.

use std::collections::{HashMap, HashSet};
use std::sync::RwLock;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, OrgId};
use sqlx::{PgPool, Row};

use crate::db::{DbError, map_write_error};

use super::LinearIdentityError;
use super::registry::{LinearAgentIdentity, normalize_mention_handle};

/// Persistence boundary for non-secret per-agent Linear `actor=app` identity registrations.
#[async_trait]
pub trait LinearIdentityStore: Send + Sync {
    /// Registers or updates an identity for `(identity.org_id, identity.agent_id)`.
    async fn upsert_identity(
        &self,
        identity: &LinearAgentIdentity,
    ) -> Result<LinearAgentIdentity, LinearIdentityError>;

    async fn get_by_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<LinearAgentIdentity>, LinearIdentityError>;

    async fn get_by_actor(
        &self,
        org_id: &OrgId,
        linear_actor_id: &str,
    ) -> Result<Option<LinearAgentIdentity>, LinearIdentityError>;

    async fn get_by_mention_handle(
        &self,
        org_id: &OrgId,
        mention_handle: &str,
    ) -> Result<Option<LinearAgentIdentity>, LinearIdentityError>;

    async fn list_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<LinearAgentIdentity>, LinearIdentityError>;

    async fn set_enabled(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        enabled: bool,
    ) -> Result<bool, LinearIdentityError>;

    async fn delete_by_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<bool, LinearIdentityError>;
}

/// PostgreSQL-backed [`LinearIdentityStore`] operating on `linear_agent_identities`.
#[derive(Debug, Clone)]
pub struct PostgresLinearIdentityStore {
    pool: PgPool,
}

impl PostgresLinearIdentityStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

#[async_trait]
impl LinearIdentityStore for PostgresLinearIdentityStore {
    async fn upsert_identity(
        &self,
        identity: &LinearAgentIdentity,
    ) -> Result<LinearAgentIdentity, LinearIdentityError> {
        let normalized_handle = normalize_mention_handle(&identity.mention_handle)?;
        let mut tx = self.pool.begin().await.map_err(DbError::from)?;

        // Explicitly verify that the target agent exists in this organization's `agents` roster
        // before attempting to persist the Linear OAuth identity.
        let agent_exists = sqlx::query(
            r#"
            SELECT 1
            FROM agents
            WHERE org_id = $1 AND id = $2
            FOR KEY SHARE
            "#,
        )
        .bind(identity.org_id.as_str())
        .bind(identity.agent_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(DbError::from)?;

        if agent_exists.is_none() {
            return Err(LinearIdentityError::AgentNotFound {
                org_id: identity.org_id.clone(),
                agent_id: identity.agent_id.clone(),
            });
        }

        let row = sqlx::query(
            r#"
            INSERT INTO linear_agent_identities (
                org_id,
                agent_id,
                linear_app_id,
                linear_actor_id,
                oauth_client_id,
                mention_handle,
                oauth_scopes,
                enabled,
                created_at,
                updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (org_id, agent_id) DO UPDATE SET
                linear_app_id = EXCLUDED.linear_app_id,
                linear_actor_id = EXCLUDED.linear_actor_id,
                oauth_client_id = EXCLUDED.oauth_client_id,
                mention_handle = EXCLUDED.mention_handle,
                oauth_scopes = EXCLUDED.oauth_scopes,
                enabled = EXCLUDED.enabled,
                updated_at = NOW()
            RETURNING
                org_id,
                agent_id,
                linear_app_id,
                linear_actor_id,
                oauth_client_id,
                mention_handle,
                oauth_scopes,
                enabled,
                created_at,
                updated_at
            "#,
        )
        .bind(identity.org_id.as_str())
        .bind(identity.agent_id.as_str())
        .bind(&identity.linear_app_id)
        .bind(&identity.linear_actor_id)
        .bind(&identity.oauth_client_id)
        .bind(&normalized_handle)
        .bind(&identity.oauth_scopes)
        .bind(identity.enabled)
        .bind(identity.created_at)
        .bind(identity.updated_at)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_pg_write_error)?;

        tx.commit().await.map_err(DbError::from)?;
        map_identity_row(&row)
    }

    async fn get_by_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<LinearAgentIdentity>, LinearIdentityError> {
        let row = sqlx::query(
            r#"
            SELECT
                org_id,
                agent_id,
                linear_app_id,
                linear_actor_id,
                oauth_client_id,
                mention_handle,
                oauth_scopes,
                enabled,
                created_at,
                updated_at
            FROM linear_agent_identities
            WHERE org_id = $1 AND agent_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .fetch_optional(&self.pool)
        .await
        .map_err(DbError::from)?;

        row.as_ref().map(map_identity_row).transpose()
    }

    async fn get_by_actor(
        &self,
        org_id: &OrgId,
        linear_actor_id: &str,
    ) -> Result<Option<LinearAgentIdentity>, LinearIdentityError> {
        let row = sqlx::query(
            r#"
            SELECT
                org_id,
                agent_id,
                linear_app_id,
                linear_actor_id,
                oauth_client_id,
                mention_handle,
                oauth_scopes,
                enabled,
                created_at,
                updated_at
            FROM linear_agent_identities
            WHERE org_id = $1 AND linear_actor_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(linear_actor_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(DbError::from)?;

        row.as_ref().map(map_identity_row).transpose()
    }

    async fn get_by_mention_handle(
        &self,
        org_id: &OrgId,
        mention_handle: &str,
    ) -> Result<Option<LinearAgentIdentity>, LinearIdentityError> {
        let normalized = normalize_mention_handle(mention_handle)?;
        let row = sqlx::query(
            r#"
            SELECT
                org_id,
                agent_id,
                linear_app_id,
                linear_actor_id,
                oauth_client_id,
                mention_handle,
                oauth_scopes,
                enabled,
                created_at,
                updated_at
            FROM linear_agent_identities
            WHERE org_id = $1 AND lower(mention_handle) = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(&normalized)
        .fetch_optional(&self.pool)
        .await
        .map_err(DbError::from)?;

        row.as_ref().map(map_identity_row).transpose()
    }

    async fn list_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<LinearAgentIdentity>, LinearIdentityError> {
        let rows = sqlx::query(
            r#"
            SELECT
                org_id,
                agent_id,
                linear_app_id,
                linear_actor_id,
                oauth_client_id,
                mention_handle,
                oauth_scopes,
                enabled,
                created_at,
                updated_at
            FROM linear_agent_identities
            WHERE org_id = $1
            ORDER BY agent_id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(DbError::from)?;

        rows.iter().map(map_identity_row).collect()
    }

    async fn set_enabled(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        enabled: bool,
    ) -> Result<bool, LinearIdentityError> {
        let result = sqlx::query(
            r#"
            UPDATE linear_agent_identities
            SET enabled = $3, updated_at = NOW()
            WHERE org_id = $1 AND agent_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .bind(enabled)
        .execute(&self.pool)
        .await
        .map_err(map_pg_write_error)?;

        Ok(result.rows_affected() > 0)
    }

    async fn delete_by_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<bool, LinearIdentityError> {
        let result = sqlx::query(
            r#"
            DELETE FROM linear_agent_identities
            WHERE org_id = $1 AND agent_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .execute(&self.pool)
        .await
        .map_err(DbError::from)?;

        Ok(result.rows_affected() > 0)
    }
}

fn map_pg_write_error(err: sqlx::Error) -> LinearIdentityError {
    match map_write_error(err) {
        DbError::Conflict(msg) => LinearIdentityError::Conflict(msg),
        other => LinearIdentityError::Database(other),
    }
}

fn map_identity_row(
    row: &sqlx::postgres::PgRow,
) -> Result<LinearAgentIdentity, LinearIdentityError> {
    let org_id = OrgId::new(row.try_get::<String, _>("org_id").map_err(DbError::from)?)?;
    let agent_id = AgentId::new(
        row.try_get::<String, _>("agent_id")
            .map_err(DbError::from)?,
    )?;
    let linear_app_id: String = row.try_get("linear_app_id").map_err(DbError::from)?;
    let linear_actor_id: String = row.try_get("linear_actor_id").map_err(DbError::from)?;
    let oauth_client_id: String = row.try_get("oauth_client_id").map_err(DbError::from)?;
    let mention_handle: String = row.try_get("mention_handle").map_err(DbError::from)?;
    let oauth_scopes: Vec<String> = row.try_get("oauth_scopes").map_err(DbError::from)?;
    let enabled: bool = row.try_get("enabled").map_err(DbError::from)?;
    let created_at: DateTime<Utc> = row.try_get("created_at").map_err(DbError::from)?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at").map_err(DbError::from)?;

    Ok(LinearAgentIdentity {
        org_id,
        agent_id,
        linear_app_id,
        linear_actor_id,
        oauth_client_id,
        mention_handle,
        oauth_scopes,
        enabled,
        created_at,
        updated_at,
    })
}

#[derive(Debug, Default)]
struct InMemoryState {
    identities: HashMap<(OrgId, AgentId), LinearAgentIdentity>,
    enforce_roster: bool,
    known_agents: HashSet<(OrgId, AgentId)>,
}

/// Deterministic in-memory [`LinearIdentityStore`] enforcing org isolation, actor uniqueness,
/// case-insensitive mention-handle uniqueness, and optional roster existence + cascade delete.
#[derive(Debug, Default)]
pub struct InMemoryLinearIdentityStore {
    state: RwLock<InMemoryState>,
}

impl InMemoryLinearIdentityStore {
    /// Creates an in-memory store without requiring pre-registered roster entries.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an in-memory store that enforces agent existence against registered roster entries
    /// (matching the PostgreSQL foreign-key & existence guard).
    pub fn with_roster_enforcement() -> Self {
        Self {
            state: RwLock::new(InMemoryState {
                enforce_roster: true,
                ..InMemoryState::default()
            }),
        }
    }

    /// Adds an agent to the in-memory roster set (used when roster enforcement is enabled).
    pub fn register_roster_agent(&self, org_id: OrgId, agent_id: AgentId) {
        let mut guard = self.state.write().expect("lock poisoned");
        guard.known_agents.insert((org_id, agent_id));
    }

    /// Removes an agent from the in-memory roster set and cascades deletion of its identity.
    pub fn remove_roster_agent(&self, org_id: &OrgId, agent_id: &AgentId) {
        let mut guard = self.state.write().expect("lock poisoned");
        let key = (org_id.clone(), agent_id.clone());
        guard.known_agents.remove(&key);
        guard.identities.remove(&key);
    }
}

#[async_trait]
impl LinearIdentityStore for InMemoryLinearIdentityStore {
    async fn upsert_identity(
        &self,
        identity: &LinearAgentIdentity,
    ) -> Result<LinearAgentIdentity, LinearIdentityError> {
        let normalized_handle = normalize_mention_handle(&identity.mention_handle)?;
        let mut guard = self.state.write().expect("lock poisoned");
        let key = (identity.org_id.clone(), identity.agent_id.clone());

        if guard.enforce_roster && !guard.known_agents.contains(&key) {
            return Err(LinearIdentityError::AgentNotFound {
                org_id: identity.org_id.clone(),
                agent_id: identity.agent_id.clone(),
            });
        }

        // Enforce `UNIQUE (org_id, linear_actor_id)` and case-insensitive `UNIQUE (org_id, lower(mention_handle))`.
        for ((existing_org, existing_agent), existing) in &guard.identities {
            if existing_org != &identity.org_id || existing_agent == &identity.agent_id {
                continue;
            }
            if existing.linear_actor_id == identity.linear_actor_id {
                return Err(LinearIdentityError::Conflict(format!(
                    "linear_actor_id `{}` is already registered in org `{}`",
                    identity.linear_actor_id, identity.org_id
                )));
            }
            if existing
                .mention_handle
                .eq_ignore_ascii_case(&normalized_handle)
            {
                return Err(LinearIdentityError::Conflict(format!(
                    "mention_handle `{normalized_handle}` is already registered in org `{}`",
                    identity.org_id
                )));
            }
        }

        let mut stored = identity.clone();
        stored.mention_handle = normalized_handle;
        if let Some(prev) = guard.identities.get(&key) {
            stored.created_at = prev.created_at;
        }
        guard.identities.insert(key, stored.clone());
        Ok(stored)
    }

    async fn get_by_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<LinearAgentIdentity>, LinearIdentityError> {
        let guard = self.state.read().expect("lock poisoned");
        Ok(guard
            .identities
            .get(&(org_id.clone(), agent_id.clone()))
            .cloned())
    }

    async fn get_by_actor(
        &self,
        org_id: &OrgId,
        linear_actor_id: &str,
    ) -> Result<Option<LinearAgentIdentity>, LinearIdentityError> {
        let guard = self.state.read().expect("lock poisoned");
        Ok(guard
            .identities
            .values()
            .find(|id| &id.org_id == org_id && id.linear_actor_id == linear_actor_id)
            .cloned())
    }

    async fn get_by_mention_handle(
        &self,
        org_id: &OrgId,
        mention_handle: &str,
    ) -> Result<Option<LinearAgentIdentity>, LinearIdentityError> {
        let normalized = normalize_mention_handle(mention_handle)?;
        let guard = self.state.read().expect("lock poisoned");
        Ok(guard
            .identities
            .values()
            .find(|id| &id.org_id == org_id && id.mention_handle.eq_ignore_ascii_case(&normalized))
            .cloned())
    }

    async fn list_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<LinearAgentIdentity>, LinearIdentityError> {
        let guard = self.state.read().expect("lock poisoned");
        let mut results: Vec<LinearAgentIdentity> = guard
            .identities
            .values()
            .filter(|id| &id.org_id == org_id)
            .cloned()
            .collect();
        results.sort_by(|a, b| a.agent_id.cmp(&b.agent_id));
        Ok(results)
    }

    async fn set_enabled(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        enabled: bool,
    ) -> Result<bool, LinearIdentityError> {
        let mut guard = self.state.write().expect("lock poisoned");
        let Some(entry) = guard
            .identities
            .get_mut(&(org_id.clone(), agent_id.clone()))
        else {
            return Ok(false);
        };
        entry.enabled = enabled;
        entry.updated_at = Utc::now();
        Ok(true)
    }

    async fn delete_by_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<bool, LinearIdentityError> {
        let mut guard = self.state.write().expect("lock poisoned");
        Ok(guard
            .identities
            .remove(&(org_id.clone(), agent_id.clone()))
            .is_some())
    }
}
