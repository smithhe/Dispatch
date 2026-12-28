//! Organization, team, and persistent agent roster repository.

use dispatch_core::{
    Agent, AgentId, AgentStatus, ChatAutonomyMode, CredentialId, HostId, OrgId, OrgRoster,
    Organization, RosterError, Team, TeamId,
};
use sqlx::{PgPool, Row};

use super::{
    DbError, action_type_from_str, action_type_to_str, agent_status_from_str, agent_status_to_str,
    map_write_error, runtime_kind_from_str, runtime_kind_to_str,
};

#[derive(Debug, Clone)]
pub struct RosterRepository {
    pool: PgPool,
}

impl RosterRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn create_organization(&self, org: &Organization) -> Result<(), DbError> {
        sqlx::query(
            r#"
            INSERT INTO organizations (id, name, slug)
            VALUES ($1, $2, $3)
            "#,
        )
        .bind(org.id().as_str())
        .bind(org.name())
        .bind(org.slug())
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;
        Ok(())
    }

    pub async fn get_organization(&self, org_id: &OrgId) -> Result<Option<Organization>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT id, name, slug
            FROM organizations
            WHERE id = $1
            "#,
        )
        .bind(org_id.as_str())
        .fetch_optional(&self.pool)
        .await?;

        row.as_ref().map(map_org_row).transpose()
    }

    pub async fn list_organizations(&self) -> Result<Vec<Organization>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT id, name, slug
            FROM organizations
            ORDER BY id ASC
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_org_row).collect()
    }

    pub async fn create_team(&self, team: &Team) -> Result<(), DbError> {
        sqlx::query(
            r#"
            INSERT INTO teams (id, org_id, name, team_key, lead_agent_id)
            VALUES ($1, $2, $3, $4, $5)
            "#,
        )
        .bind(team.id().as_str())
        .bind(team.org_id().as_str())
        .bind(team.name())
        .bind(team.key())
        .bind(team.lead_agent_id().map(AgentId::as_str))
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;
        Ok(())
    }

    pub async fn get_team(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
    ) -> Result<Option<Team>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT id, org_id, name, team_key, lead_agent_id
            FROM teams
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(team_id.as_str())
        .fetch_optional(&self.pool)
        .await?;

        row.as_ref().map(map_team_row).transpose()
    }

    pub async fn list_teams_for_org(&self, org_id: &OrgId) -> Result<Vec<Team>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT id, org_id, name, team_key, lead_agent_id
            FROM teams
            WHERE org_id = $1
            ORDER BY id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_team_row).collect()
    }

    /// Assigns or clears a team's lead agent inside a transaction, validating via [`OrgRoster`]
    /// that the lead belongs to the same organization and team and is [`AgentStatus::Active`].
    pub async fn set_team_lead(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        lead_agent_id: Option<&AgentId>,
    ) -> Result<(), DbError> {
        let mut tx = self.pool.begin().await?;

        sqlx::query("SELECT id FROM organizations WHERE id = $1 FOR NO KEY UPDATE")
            .bind(org_id.as_str())
            .fetch_optional(&mut *tx)
            .await?;

        let mut roster = load_org_roster_in_tx(&mut tx, org_id, true).await?;
        if roster.team(team_id).is_none() {
            return Err(DbError::NotFound {
                entity: "team",
                id: team_id.to_string(),
            });
        }
        roster.set_team_lead(team_id, lead_agent_id.cloned())?;

        sqlx::query(
            r#"
            UPDATE teams
            SET lead_agent_id = $3, updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(team_id.as_str())
        .bind(lead_agent_id.map(AgentId::as_str))
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)?;

        tx.commit().await?;
        Ok(())
    }

    pub async fn create_agent(&self, agent: &Agent) -> Result<(), DbError> {
        let credentials: Vec<String> = agent
            .credential_grants()
            .iter()
            .map(|c| c.as_str().to_string())
            .collect();
        let permissions: Vec<String> = agent
            .execution_permissions()
            .iter()
            .map(|a| action_type_to_str(*a).to_string())
            .collect();

        sqlx::query(
            r#"
            INSERT INTO agents (
                id,
                org_id,
                team_id,
                name,
                role,
                runtime_kind,
                host_id,
                reports_to,
                credential_grants,
                execution_permissions,
                status,
                chat_autonomy_mode
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            "#,
        )
        .bind(agent.id().as_str())
        .bind(agent.org_id().as_str())
        .bind(agent.team_id().as_str())
        .bind(agent.name())
        .bind(agent.role())
        .bind(runtime_kind_to_str(agent.runtime()))
        .bind(agent.host_id().map(HostId::as_str))
        .bind(agent.reports_to().map(AgentId::as_str))
        .bind(&credentials)
        .bind(&permissions)
        .bind(agent_status_to_str(agent.status()))
        .bind(agent.chat_autonomy_mode().as_str())
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;
        Ok(())
    }

    pub async fn get_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<Agent>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT
                id,
                org_id,
                team_id,
                name,
                role,
                runtime_kind,
                host_id,
                reports_to,
                credential_grants,
                execution_permissions,
                status,
                chat_autonomy_mode
            FROM agents
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .fetch_optional(&self.pool)
        .await?;

        row.as_ref().map(map_agent_row).transpose()
    }

    pub async fn list_agents_for_org(&self, org_id: &OrgId) -> Result<Vec<Agent>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id,
                org_id,
                team_id,
                name,
                role,
                runtime_kind,
                host_id,
                reports_to,
                credential_grants,
                execution_permissions,
                status,
                chat_autonomy_mode
            FROM agents
            WHERE org_id = $1
            ORDER BY id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_agent_row).collect()
    }

    pub async fn update_agent_status(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        status: AgentStatus,
    ) -> Result<bool, DbError> {
        let result = sqlx::query(
            r#"
            UPDATE agents
            SET status = $3, updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .bind(agent_status_to_str(status))
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;

        Ok(result.rows_affected() > 0)
    }

    /// Updates an agent's host binding inside a transaction locking the agent `FOR NO KEY UPDATE`
    /// and rejecting changes while the agent owns an active or held execution (`running`,
    /// `cancelling`, or `unknown_hold`) so startup lock rehydration cannot fail with
    /// [`dispatch_core::ExecutionError::AgentHostMismatch`].
    pub async fn update_agent_host(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        host_id: Option<&HostId>,
    ) -> Result<bool, DbError> {
        let mut tx = self.pool.begin().await?;

        let locked = sqlx::query(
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
        .await?;
        if locked.is_none() {
            return Ok(false);
        }

        let has_active_run = sqlx::query(
            r#"
            SELECT 1
            FROM execution_runs
            WHERE org_id = $1
              AND agent_id = $2
              AND outcome IN ('running', 'cancelling', 'unknown_hold')
            LIMIT 1
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        if has_active_run.is_some() {
            return Err(DbError::Conflict(format!(
                "cannot update host_id for agent `{agent_id}` while an active or held execution exists"
            )));
        }

        let result = sqlx::query(
            r#"
            UPDATE agents
            SET host_id = $3, updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .bind(host_id.map(HostId::as_str))
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)?;

        tx.commit().await?;
        Ok(result.rows_affected() > 0)
    }

    /// Updates an agent's reporting manager inside a transaction, validating same-organization
    /// membership and reporting-tree acyclicity via [`OrgRoster`] before committing.
    pub async fn set_agent_manager(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        manager_id: Option<&AgentId>,
    ) -> Result<(), DbError> {
        let mut tx = self.pool.begin().await?;

        // Check org-scoped existence before locking, then acquire locks strictly in
        // deterministic order (`organizations` -> `agents ORDER BY id ASC`) to prevent deadlocks
        // under concurrent reporting updates within the same organization.
        let exists = sqlx::query("SELECT 1 FROM agents WHERE org_id = $1 AND id = $2")
            .bind(org_id.as_str())
            .bind(agent_id.as_str())
            .fetch_optional(&mut *tx)
            .await?;
        if exists.is_none() {
            return Err(DbError::NotFound {
                entity: "agent",
                id: agent_id.to_string(),
            });
        }

        sqlx::query("SELECT id FROM organizations WHERE id = $1 FOR NO KEY UPDATE")
            .bind(org_id.as_str())
            .fetch_optional(&mut *tx)
            .await?;

        let mut roster = load_org_roster_in_tx(&mut tx, org_id, true).await?;
        if roster.agent(agent_id).is_none() {
            return Err(DbError::NotFound {
                entity: "agent",
                id: agent_id.to_string(),
            });
        }
        roster.set_manager(agent_id, manager_id.cloned())?;

        sqlx::query(
            r#"
            UPDATE agents
            SET reports_to = $3, updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .bind(manager_id.map(AgentId::as_str))
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)?;

        tx.commit().await?;
        Ok(())
    }

    /// Hydrates a complete validated [`OrgRoster`] across all organizations from a consistent
    /// read-only snapshot.
    pub async fn load_roster(&self) -> Result<OrgRoster, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;

        let org_rows = sqlx::query("SELECT id, name, slug FROM organizations ORDER BY id ASC")
            .fetch_all(&mut *tx)
            .await?;
        let team_rows = sqlx::query(
            "SELECT id, org_id, name, team_key, lead_agent_id FROM teams ORDER BY id ASC",
        )
        .fetch_all(&mut *tx)
        .await?;
        let agent_rows = sqlx::query(
            r#"
            SELECT
                id, org_id, team_id, name, role, runtime_kind,
                host_id, reports_to, credential_grants, execution_permissions, status,
                chat_autonomy_mode
            FROM agents
            ORDER BY id ASC
            "#,
        )
        .fetch_all(&mut *tx)
        .await?;

        tx.commit().await?;
        hydrate_roster(&org_rows, &team_rows, &agent_rows)
    }

    /// Hydrates a validated [`OrgRoster`] scoped to a single organization.
    pub async fn load_org_roster(&self, org_id: &OrgId) -> Result<OrgRoster, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let roster = load_org_roster_in_tx(&mut tx, org_id, false).await?;
        tx.commit().await?;
        Ok(roster)
    }
}

async fn load_org_roster_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    for_update: bool,
) -> Result<OrgRoster, DbError> {
    let org_rows = sqlx::query("SELECT id, name, slug FROM organizations WHERE id = $1")
        .bind(org_id.as_str())
        .fetch_all(&mut **tx)
        .await?;
    if org_rows.is_empty() {
        return Err(DbError::NotFound {
            entity: "organization",
            id: org_id.to_string(),
        });
    }
    // Query and lock `agents` before querying `teams`: because `agents (org_id, team_id)`
    // references `teams (org_id, id) ON DELETE RESTRICT`, reading `teams` afterwards guarantees
    // every team referenced by `agent_rows` is visible even under `READ COMMITTED`.
    let agent_sql = if for_update {
        r#"
        SELECT
            id, org_id, team_id, name, role, runtime_kind,
            host_id, reports_to, credential_grants, execution_permissions, status,
            chat_autonomy_mode
        FROM agents
        WHERE org_id = $1
        ORDER BY id ASC
        FOR NO KEY UPDATE
        "#
    } else {
        r#"
        SELECT
            id, org_id, team_id, name, role, runtime_kind,
            host_id, reports_to, credential_grants, execution_permissions, status,
            chat_autonomy_mode
        FROM agents
        WHERE org_id = $1
        ORDER BY id ASC
        "#
    };
    let agent_rows = sqlx::query(agent_sql)
        .bind(org_id.as_str())
        .fetch_all(&mut **tx)
        .await?;

    let team_rows = sqlx::query(
        "SELECT id, org_id, name, team_key, lead_agent_id FROM teams WHERE org_id = $1 ORDER BY id ASC",
    )
    .bind(org_id.as_str())
    .fetch_all(&mut **tx)
    .await?;

    hydrate_roster(&org_rows, &team_rows, &agent_rows)
}

fn hydrate_roster(
    org_rows: &[sqlx::postgres::PgRow],
    team_rows: &[sqlx::postgres::PgRow],
    agent_rows: &[sqlx::postgres::PgRow],
) -> Result<OrgRoster, DbError> {
    let mut roster = OrgRoster::new();
    for row in org_rows {
        roster.register_organization(map_org_row(row)?)?;
    }
    let mut pending_team_leads = Vec::new();
    for row in team_rows {
        let (team, lead) = map_team_row_split_lead(row)?;
        let team_id = team.id().clone();
        roster.register_team(team)?;
        if let Some(lead_id) = lead {
            pending_team_leads.push((team_id, lead_id));
        }
    }

    // Insert all agents first without managers so reporting order in the table does not matter,
    // then attach and validate every reporting link via `OrgRoster::set_manager`.
    let mut pending_managers = Vec::new();
    for row in agent_rows {
        let (agent, manager) = map_agent_row_split_manager(row)?;
        let agent_id = agent.id().clone();
        roster.register_agent(agent)?;
        if let Some(manager_id) = manager {
            pending_managers.push((agent_id, manager_id));
        }
    }
    for (agent_id, manager_id) in pending_managers {
        roster.set_manager(&agent_id, Some(manager_id))?;
    }
    for (team_id, lead_id) in pending_team_leads {
        roster.set_team_lead_hydrated(&team_id, Some(lead_id))?;
    }
    Ok(roster)
}

fn map_org_row(row: &sqlx::postgres::PgRow) -> Result<Organization, DbError> {
    let id = OrgId::new(row.try_get::<String, _>("id")?)?;
    let name: String = row.try_get("name")?;
    let slug: String = row.try_get("slug")?;
    Ok(Organization::new(id, name, slug)?)
}

fn map_team_row(row: &sqlx::postgres::PgRow) -> Result<Team, DbError> {
    let (team, lead) = map_team_row_split_lead(row)?;
    Ok(match lead {
        Some(lead_id) => team.with_lead(lead_id),
        None => team,
    })
}

fn map_team_row_split_lead(
    row: &sqlx::postgres::PgRow,
) -> Result<(Team, Option<AgentId>), DbError> {
    let id = TeamId::new(row.try_get::<String, _>("id")?)?;
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let name: String = row.try_get("name")?;
    let key: String = row.try_get("team_key")?;
    let lead_agent_id = row
        .try_get::<Option<String>, _>("lead_agent_id")?
        .map(AgentId::new)
        .transpose()?;
    Ok((Team::new(id, org_id, name, key)?, lead_agent_id))
}

fn map_agent_row(row: &sqlx::postgres::PgRow) -> Result<Agent, DbError> {
    let (agent, manager) = map_agent_row_split_manager(row)?;
    match manager {
        Some(manager_id) => Ok(agent.with_manager(manager_id)?),
        None => Ok(agent),
    }
}

fn map_agent_row_split_manager(
    row: &sqlx::postgres::PgRow,
) -> Result<(Agent, Option<AgentId>), DbError> {
    let id = AgentId::new(row.try_get::<String, _>("id")?)?;
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let team_id = TeamId::new(row.try_get::<String, _>("team_id")?)?;
    let name: String = row.try_get("name")?;
    let role: String = row.try_get("role")?;
    let runtime = runtime_kind_from_str(&row.try_get::<String, _>("runtime_kind")?)?;
    let host_id = row
        .try_get::<Option<String>, _>("host_id")?
        .map(HostId::new)
        .transpose()?;
    let reports_to = row
        .try_get::<Option<String>, _>("reports_to")?
        .map(AgentId::new)
        .transpose()?;
    let credential_strings: Vec<String> = row.try_get("credential_grants")?;
    let mut credentials = Vec::with_capacity(credential_strings.len());
    for raw in credential_strings {
        credentials.push(CredentialId::new(raw)?);
    }
    let permission_strings: Vec<String> = row.try_get("execution_permissions")?;
    let mut permissions = Vec::with_capacity(permission_strings.len());
    for raw in permission_strings {
        permissions.push(action_type_from_str(&raw)?);
    }
    let status = agent_status_from_str(&row.try_get::<String, _>("status")?)?;
    let chat_autonomy_mode: ChatAutonomyMode = row
        .try_get::<String, _>("chat_autonomy_mode")?
        .parse()
        .map_err(|e: dispatch_core::ChatError| DbError::InvalidData(e.to_string()))?;

    let agent = match host_id {
        Some(host) => Agent::new_with_host(id, org_id, team_id, name, role, runtime, host)?,
        None => Agent::new(id, org_id, team_id, name, role, runtime)?,
    }
    .with_credentials(credentials)
    .with_permissions(permissions)
    .with_status(status)
    .with_chat_autonomy_mode(chat_autonomy_mode);

    if let Some(ref manager_id) = reports_to
        && manager_id == agent.id()
    {
        return Err(RosterError::SelfReporting(agent.id().clone()).into());
    }

    Ok((agent, reports_to))
}
