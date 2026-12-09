//! Project policy, goal scope, and subtask scope repository.
//!
//! Persists explicit `org_id` foreign keys and normalized `(environment_name, environment_tier)`
//! rows (`development`, `staging`, `production`), and validates narrowing chains transactionally
//! on write and on restore.

use std::collections::BTreeSet;

use dispatch_core::{
    ExecutionGuardrails, GoalGuardrails, GoalId, GoalScope, OrgId, PolicyError, PolicyScope,
    ProjectId, ProjectPolicy, RepoIdentifier, SubtaskScope, TargetEnvironment, TicketId,
};
use sqlx::{PgPool, Row};

use super::{
    DbError, action_type_from_str, action_type_to_str, environment_tier_from_str, map_write_error,
};

#[derive(Debug, Clone)]
pub struct PolicyRepository {
    pool: PgPool,
}

impl PolicyRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Inserts or updates a [`ProjectPolicy`] and its normalized environment tier rows atomically.
    pub async fn upsert_project_policy(&self, policy: &ProjectPolicy) -> Result<(), DbError> {
        let repos = encode_repos(&policy.scope);
        let actions = encode_actions(&policy.scope);

        let mut tx = self.pool.begin().await?;

        sqlx::query(
            r#"
            INSERT INTO project_policies (
                project_id,
                org_id,
                allowed_repositories,
                allowed_actions,
                stall_timeout_secs,
                soft_checkpoint_secs,
                hard_ceiling_secs,
                max_active_secs,
                max_attempts,
                max_review_rounds
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (project_id) DO UPDATE SET
                allowed_repositories = EXCLUDED.allowed_repositories,
                allowed_actions = EXCLUDED.allowed_actions,
                stall_timeout_secs = EXCLUDED.stall_timeout_secs,
                soft_checkpoint_secs = EXCLUDED.soft_checkpoint_secs,
                hard_ceiling_secs = EXCLUDED.hard_ceiling_secs,
                max_active_secs = EXCLUDED.max_active_secs,
                max_attempts = EXCLUDED.max_attempts,
                max_review_rounds = EXCLUDED.max_review_rounds,
                updated_at = NOW()
            WHERE project_policies.org_id = EXCLUDED.org_id
            "#,
        )
        .bind(policy.project_id.as_str())
        .bind(policy.org_id.as_str())
        .bind(&repos)
        .bind(&actions)
        .bind(policy.execution_guardrails.stall_timeout_secs())
        .bind(policy.execution_guardrails.soft_checkpoint_secs())
        .bind(policy.execution_guardrails.hard_ceiling_secs())
        .bind(policy.goal_guardrails.max_active_secs())
        .bind(policy.goal_guardrails.max_attempts())
        .bind(policy.goal_guardrails.max_review_rounds())
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)
        .and_then(|res| {
            if res.rows_affected() == 0 {
                Err(DbError::Conflict(format!(
                    "project policy `{}` belongs to a different organization",
                    policy.project_id
                )))
            } else {
                Ok(())
            }
        })?;

        sqlx::query("DELETE FROM project_policy_environments WHERE project_id = $1")
            .bind(policy.project_id.as_str())
            .execute(&mut *tx)
            .await?;

        for env in policy.scope.environments() {
            sqlx::query(
                r#"
                INSERT INTO project_policy_environments (
                    project_id,
                    environment_name,
                    environment_tier
                )
                VALUES ($1, $2, $3)
                "#,
            )
            .bind(policy.project_id.as_str())
            .bind(env.name())
            .bind(env.tier().as_str())
            .execute(&mut *tx)
            .await
            .map_err(map_write_error)?;
        }

        tx.commit().await?;
        Ok(())
    }

    pub async fn get_project_policy(
        &self,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectPolicy>, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let policy = get_project_policy_in_tx(&mut tx, project_id).await?;
        tx.commit().await?;
        Ok(policy)
    }

    /// Inserts or updates a [`GoalScope`] after verifying it narrows its authoritative
    /// [`ProjectPolicy`] inside the same transaction.
    pub async fn upsert_goal_scope(&self, goal_scope: &GoalScope) -> Result<(), DbError> {
        let mut tx = self.pool.begin().await?;

        let project = get_project_policy_in_tx(&mut tx, goal_scope.project_id())
            .await?
            .ok_or_else(|| DbError::NotFound {
                entity: "project_policy",
                id: goal_scope.project_id().to_string(),
            })?;
        goal_scope.validate_against_project(&project)?;

        let repos = encode_repos(goal_scope.scope());
        let actions = encode_actions(goal_scope.scope());

        sqlx::query(
            r#"
            INSERT INTO goal_scopes (
                goal_id,
                org_id,
                project_id,
                allowed_repositories,
                allowed_actions
            )
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (goal_id) DO UPDATE SET
                allowed_repositories = EXCLUDED.allowed_repositories,
                allowed_actions = EXCLUDED.allowed_actions,
                updated_at = NOW()
            WHERE goal_scopes.org_id = EXCLUDED.org_id
              AND goal_scopes.project_id = EXCLUDED.project_id
            "#,
        )
        .bind(goal_scope.goal_id().as_str())
        .bind(goal_scope.org_id().as_str())
        .bind(goal_scope.project_id().as_str())
        .bind(&repos)
        .bind(&actions)
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)
        .and_then(|res| {
            if res.rows_affected() == 0 {
                Err(DbError::Conflict(format!(
                    "goal scope `{}` org/project binding mismatch",
                    goal_scope.goal_id()
                )))
            } else {
                Ok(())
            }
        })?;

        sqlx::query("DELETE FROM goal_scope_environments WHERE goal_id = $1")
            .bind(goal_scope.goal_id().as_str())
            .execute(&mut *tx)
            .await?;

        for env in goal_scope.scope().environments() {
            sqlx::query(
                r#"
                INSERT INTO goal_scope_environments (
                    goal_id,
                    environment_name,
                    environment_tier
                )
                VALUES ($1, $2, $3)
                "#,
            )
            .bind(goal_scope.goal_id().as_str())
            .bind(env.name())
            .bind(env.tier().as_str())
            .execute(&mut *tx)
            .await
            .map_err(map_write_error)?;
        }

        tx.commit().await?;
        Ok(())
    }

    pub async fn get_goal_scope(&self, goal_id: &GoalId) -> Result<Option<GoalScope>, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let scope = get_goal_scope_in_tx(&mut tx, goal_id).await?;
        tx.commit().await?;
        Ok(scope)
    }

    /// Inserts or updates a [`SubtaskScope`] after validating it against its authoritative
    /// [`GoalScope`] and (when nested) full persisted parent [`SubtaskScope`] chain.
    pub async fn upsert_subtask_scope(&self, subtask_scope: &SubtaskScope) -> Result<(), DbError> {
        let mut tx = self.pool.begin().await?;

        let ticket_row = sqlx::query(
            r#"
            SELECT parent_ticket_id
            FROM tickets
            WHERE id = $1 AND org_id = $2 AND project_id = $3 AND goal_id = $4
            FOR SHARE
            "#,
        )
        .bind(subtask_scope.ticket_id().as_str())
        .bind(subtask_scope.org_id().as_str())
        .bind(subtask_scope.project_id().as_str())
        .bind(subtask_scope.goal_id().as_str())
        .fetch_optional(&mut *tx)
        .await?;
        let Some(ticket_row) = ticket_row else {
            return Err(DbError::NotFound {
                entity: "ticket",
                id: subtask_scope.ticket_id().to_string(),
            });
        };
        let persisted_parent = ticket_row
            .try_get::<Option<String>, _>("parent_ticket_id")?
            .map(TicketId::new)
            .transpose()?;
        if persisted_parent.as_ref() != subtask_scope.parent_ticket_id() {
            return Err(PolicyError::ParentSubtaskMismatch {
                ticket_id: subtask_scope.ticket_id().clone(),
                expected: persisted_parent,
                actual: subtask_scope.parent_ticket_id().cloned(),
            }
            .into());
        }

        let goal_scope = get_goal_scope_in_tx(&mut tx, subtask_scope.goal_id())
            .await?
            .ok_or_else(|| DbError::NotFound {
                entity: "goal_scope",
                id: subtask_scope.goal_id().to_string(),
            })?;

        if let Some(parent_id) = subtask_scope.parent_ticket_id() {
            let parent_scope = get_subtask_scope_in_tx(&mut tx, parent_id)
                .await?
                .ok_or_else(|| DbError::NotFound {
                    entity: "subtask_scope",
                    id: parent_id.to_string(),
                })?;
            subtask_scope.validate_against_parent(&parent_scope)?;
        } else {
            subtask_scope.validate_against_goal(&goal_scope)?;
        }

        let ancestors: Vec<String> = subtask_scope
            .ancestor_ticket_ids()
            .iter()
            .map(|id| id.as_str().to_string())
            .collect();
        let repos = encode_repos(subtask_scope.scope());
        let actions = encode_actions(subtask_scope.scope());

        sqlx::query(
            r#"
            INSERT INTO subtask_scopes (
                ticket_id,
                org_id,
                project_id,
                goal_id,
                parent_ticket_id,
                ancestor_ticket_ids,
                allowed_repositories,
                allowed_actions
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            ON CONFLICT (ticket_id) DO UPDATE SET
                parent_ticket_id = EXCLUDED.parent_ticket_id,
                ancestor_ticket_ids = EXCLUDED.ancestor_ticket_ids,
                allowed_repositories = EXCLUDED.allowed_repositories,
                allowed_actions = EXCLUDED.allowed_actions,
                updated_at = NOW()
            WHERE subtask_scopes.org_id = EXCLUDED.org_id
              AND subtask_scopes.project_id = EXCLUDED.project_id
              AND subtask_scopes.goal_id = EXCLUDED.goal_id
            "#,
        )
        .bind(subtask_scope.ticket_id().as_str())
        .bind(subtask_scope.org_id().as_str())
        .bind(subtask_scope.project_id().as_str())
        .bind(subtask_scope.goal_id().as_str())
        .bind(subtask_scope.parent_ticket_id().map(TicketId::as_str))
        .bind(&ancestors)
        .bind(&repos)
        .bind(&actions)
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)
        .and_then(|res| {
            if res.rows_affected() == 0 {
                Err(DbError::Conflict(format!(
                    "subtask scope `{}` org/project/goal binding mismatch",
                    subtask_scope.ticket_id()
                )))
            } else {
                Ok(())
            }
        })?;

        sqlx::query("DELETE FROM subtask_scope_environments WHERE ticket_id = $1")
            .bind(subtask_scope.ticket_id().as_str())
            .execute(&mut *tx)
            .await?;

        for env in subtask_scope.scope().environments() {
            sqlx::query(
                r#"
                INSERT INTO subtask_scope_environments (
                    ticket_id,
                    environment_name,
                    environment_tier
                )
                VALUES ($1, $2, $3)
                "#,
            )
            .bind(subtask_scope.ticket_id().as_str())
            .bind(env.name())
            .bind(env.tier().as_str())
            .execute(&mut *tx)
            .await
            .map_err(map_write_error)?;
        }

        tx.commit().await?;
        Ok(())
    }

    pub async fn get_subtask_scope(
        &self,
        ticket_id: &TicketId,
    ) -> Result<Option<SubtaskScope>, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let scope = get_subtask_scope_in_tx(&mut tx, ticket_id).await?;
        tx.commit().await?;
        Ok(scope)
    }
}

async fn get_project_policy_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    project_id: &ProjectId,
) -> Result<Option<ProjectPolicy>, DbError> {
    let row = sqlx::query(
        r#"
        SELECT
            project_id,
            org_id,
            allowed_repositories,
            allowed_actions,
            stall_timeout_secs,
            soft_checkpoint_secs,
            hard_ceiling_secs,
            max_active_secs,
            max_attempts,
            max_review_rounds
        FROM project_policies
        WHERE project_id = $1
        "#,
    )
    .bind(project_id.as_str())
    .fetch_optional(&mut **tx)
    .await?;

    let Some(row) = row else {
        return Ok(None);
    };

    let env_rows = sqlx::query(
        r#"
        SELECT environment_name, environment_tier
        FROM project_policy_environments
        WHERE project_id = $1
        ORDER BY environment_name ASC
        "#,
    )
    .bind(project_id.as_str())
    .fetch_all(&mut **tx)
    .await?;

    let scope = build_policy_scope(
        row.try_get::<Vec<String>, _>("allowed_repositories")?,
        &env_rows,
        row.try_get::<Vec<String>, _>("allowed_actions")?,
    )?;

    let execution_guardrails = ExecutionGuardrails::new(
        row.try_get("stall_timeout_secs")?,
        row.try_get("soft_checkpoint_secs")?,
        row.try_get("hard_ceiling_secs")?,
    )?;
    let goal_guardrails = GoalGuardrails::new(
        row.try_get("max_active_secs")?,
        row.try_get("max_attempts")?,
        row.try_get("max_review_rounds")?,
    )?;

    Ok(Some(ProjectPolicy {
        org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
        project_id: ProjectId::new(row.try_get::<String, _>("project_id")?)?,
        scope,
        execution_guardrails,
        goal_guardrails,
    }))
}

async fn get_goal_scope_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    goal_id: &GoalId,
) -> Result<Option<GoalScope>, DbError> {
    let row = sqlx::query(
        r#"
        SELECT
            goal_id,
            org_id,
            project_id,
            allowed_repositories,
            allowed_actions
        FROM goal_scopes
        WHERE goal_id = $1
        "#,
    )
    .bind(goal_id.as_str())
    .fetch_optional(&mut **tx)
    .await?;

    let Some(row) = row else {
        return Ok(None);
    };

    let env_rows = sqlx::query(
        r#"
        SELECT environment_name, environment_tier
        FROM goal_scope_environments
        WHERE goal_id = $1
        ORDER BY environment_name ASC
        "#,
    )
    .bind(goal_id.as_str())
    .fetch_all(&mut **tx)
    .await?;

    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let project_id = ProjectId::new(row.try_get::<String, _>("project_id")?)?;
    let project = get_project_policy_in_tx(tx, &project_id)
        .await?
        .ok_or_else(|| DbError::NotFound {
            entity: "project_policy",
            id: project_id.to_string(),
        })?;
    if project.org_id != org_id {
        return Err(PolicyError::OrgMismatch {
            expected: project.org_id,
            actual: org_id,
        }
        .into());
    }

    let policy_scope = build_policy_scope(
        row.try_get::<Vec<String>, _>("allowed_repositories")?,
        &env_rows,
        row.try_get::<Vec<String>, _>("allowed_actions")?,
    )?;

    Ok(Some(GoalScope::derive(
        GoalId::new(row.try_get::<String, _>("goal_id")?)?,
        &project,
        policy_scope,
    )?))
}

struct RawSubtaskRow {
    ticket_id: TicketId,
    org_id: OrgId,
    project_id: ProjectId,
    goal_id: GoalId,
    ancestor_ticket_ids: Vec<TicketId>,
    scope: PolicyScope,
}

async fn get_subtask_scope_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    ticket_id: &TicketId,
) -> Result<Option<SubtaskScope>, DbError> {
    let mut chain_bottom_up: Vec<RawSubtaskRow> = Vec::new();
    let mut visited = BTreeSet::new();
    let mut cursor = Some(ticket_id.clone());

    while let Some(current_id) = cursor {
        if !visited.insert(current_id.clone()) {
            return Err(PolicyError::SelfParentSubtask(current_id).into());
        }
        let row = sqlx::query(
            r#"
            SELECT
                ticket_id,
                org_id,
                project_id,
                goal_id,
                parent_ticket_id,
                ancestor_ticket_ids,
                allowed_repositories,
                allowed_actions
            FROM subtask_scopes
            WHERE ticket_id = $1
            "#,
        )
        .bind(current_id.as_str())
        .fetch_optional(&mut **tx)
        .await?;

        let Some(row) = row else {
            if chain_bottom_up.is_empty() {
                return Ok(None);
            }
            return Err(DbError::NotFound {
                entity: "subtask_scope",
                id: current_id.to_string(),
            });
        };

        let env_rows = sqlx::query(
            r#"
            SELECT environment_name, environment_tier
            FROM subtask_scope_environments
            WHERE ticket_id = $1
            ORDER BY environment_name ASC
            "#,
        )
        .bind(current_id.as_str())
        .fetch_all(&mut **tx)
        .await?;

        let parent_ticket_id = row
            .try_get::<Option<String>, _>("parent_ticket_id")?
            .map(TicketId::new)
            .transpose()?;
        let ancestor_raw: Vec<String> = row.try_get("ancestor_ticket_ids")?;
        let mut ancestor_ticket_ids = Vec::with_capacity(ancestor_raw.len());
        for anc in ancestor_raw {
            ancestor_ticket_ids.push(TicketId::new(anc)?);
        }
        let scope = build_policy_scope(
            row.try_get::<Vec<String>, _>("allowed_repositories")?,
            &env_rows,
            row.try_get::<Vec<String>, _>("allowed_actions")?,
        )?;

        let parsed = RawSubtaskRow {
            ticket_id: TicketId::new(row.try_get::<String, _>("ticket_id")?)?,
            org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
            project_id: ProjectId::new(row.try_get::<String, _>("project_id")?)?,
            goal_id: GoalId::new(row.try_get::<String, _>("goal_id")?)?,
            ancestor_ticket_ids,
            scope,
        };
        chain_bottom_up.push(parsed);
        cursor = parent_ticket_id;
    }

    // Reconstruct top-down from the root subtask against its authoritative `GoalScope`,
    // verifying narrowing and exact ancestor chain agreement at every level.
    chain_bottom_up.reverse();
    let mut iter = chain_bottom_up.into_iter();
    let root = iter.next().expect("non-empty chain");
    let goal_scope = get_goal_scope_in_tx(tx, &root.goal_id)
        .await?
        .ok_or_else(|| DbError::NotFound {
            entity: "goal_scope",
            id: root.goal_id.to_string(),
        })?;
    if root.org_id != *goal_scope.org_id() {
        return Err(PolicyError::OrgMismatch {
            expected: goal_scope.org_id().clone(),
            actual: root.org_id,
        }
        .into());
    }
    if root.project_id != *goal_scope.project_id() {
        return Err(PolicyError::ProjectMismatch {
            expected: goal_scope.project_id().clone(),
            actual: root.project_id,
        }
        .into());
    }
    if !root.ancestor_ticket_ids.is_empty() {
        return Err(DbError::InvalidData(format!(
            "top-level subtask `{}` has non-empty ancestor_ticket_ids",
            root.ticket_id
        )));
    }

    let mut current = SubtaskScope::derive(root.ticket_id, &goal_scope, root.scope)?;
    for child in iter {
        if child.org_id != *current.org_id() {
            return Err(PolicyError::OrgMismatch {
                expected: current.org_id().clone(),
                actual: child.org_id,
            }
            .into());
        }
        if child.project_id != *current.project_id() {
            return Err(PolicyError::ProjectMismatch {
                expected: current.project_id().clone(),
                actual: child.project_id,
            }
            .into());
        }
        if child.goal_id != *current.goal_id() {
            return Err(PolicyError::GoalMismatch {
                expected: current.goal_id().clone(),
                actual: child.goal_id,
            }
            .into());
        }
        let next = current.narrow_child(child.ticket_id.clone(), child.scope)?;
        if next.ancestor_ticket_ids() != child.ancestor_ticket_ids.as_slice() {
            return Err(DbError::InvalidData(format!(
                "persisted ancestor_ticket_ids mismatch for subtask `{}`",
                child.ticket_id
            )));
        }
        current = next;
    }

    Ok(Some(current))
}

fn encode_repos(scope: &PolicyScope) -> Vec<String> {
    scope
        .repositories()
        .iter()
        .map(|r| r.as_str().to_string())
        .collect()
}

fn encode_actions(scope: &PolicyScope) -> Vec<String> {
    scope
        .actions()
        .iter()
        .map(|a| action_type_to_str(*a).to_string())
        .collect()
}

fn build_policy_scope(
    repo_strings: Vec<String>,
    env_rows: &[sqlx::postgres::PgRow],
    action_strings: Vec<String>,
) -> Result<PolicyScope, DbError> {
    let mut repos = Vec::with_capacity(repo_strings.len());
    for raw in repo_strings {
        repos.push(RepoIdentifier::parse(raw)?);
    }

    let mut envs = Vec::with_capacity(env_rows.len());
    for row in env_rows {
        let name: String = row.try_get("environment_name")?;
        let tier = environment_tier_from_str(&row.try_get::<String, _>("environment_tier")?)?;
        envs.push(TargetEnvironment::new(name, tier)?);
    }

    let mut actions = Vec::with_capacity(action_strings.len());
    for raw in action_strings {
        actions.push(action_type_from_str(&raw)?);
    }

    Ok(PolicyScope::new(repos, envs, actions)?)
}
