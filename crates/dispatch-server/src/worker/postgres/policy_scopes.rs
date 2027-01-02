//! Transactional policy scope encoding, locking, and row decoding helpers.

use std::collections::BTreeSet;

use dispatch_core::{
    OrgId, PolicyScope, ProductId, ProjectId, RepoIdentifier, TargetEnvironment, TicketId,
};
use sqlx::Row;

use crate::db::{
    DbError, action_type_from_str, action_type_to_str, environment_tier_from_str, map_write_error,
};
use crate::worker::WorkerError;

use super::errors::map_db_error;

pub(super) fn encode_repos(scope: &PolicyScope) -> Vec<String> {
    scope
        .repositories()
        .iter()
        .map(|r| r.as_str().to_string())
        .collect()
}

pub(super) fn encode_actions(scope: &PolicyScope) -> Vec<String> {
    scope
        .actions()
        .iter()
        .map(|a| action_type_to_str(*a).to_string())
        .collect()
}

pub(super) async fn insert_subtask_scope_environments(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    ticket_id: &TicketId,
    scope: &PolicyScope,
) -> Result<(), WorkerError> {
    for env in scope.environments() {
        sqlx::query(
            r#"
            INSERT INTO subtask_scope_environments (
                ticket_id,
                environment_name,
                environment_tier
            )
            VALUES ($1, $2, $3)
            ON CONFLICT (ticket_id, environment_name) DO NOTHING
            "#,
        )
        .bind(ticket_id.as_str())
        .bind(env.name())
        .bind(env.tier().as_str())
        .execute(&mut **tx)
        .await
        .map_err(|err| map_db_error(map_write_error(err)))?;
    }
    Ok(())
}

pub(super) async fn lock_and_load_project_policy_scope(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    product_id: &ProductId,
    project_id: &ProjectId,
) -> Result<PolicyScope, WorkerError> {
    let row = sqlx::query(
        r#"
        SELECT allowed_repositories, allowed_actions
        FROM project_scopes
        WHERE org_id = $1 AND product_id = $2 AND project_id = $3
        FOR SHARE
        "#,
    )
    .bind(org_id.as_str())
    .bind(product_id.as_str())
    .bind(project_id.as_str())
    .fetch_optional(&mut **tx)
    .await
    .map_err(|err| map_db_error(DbError::from(err)))?
    .ok_or(WorkerError::ScopeViolation(
        "project scope does not exist for child ticket",
    ))?;

    let env_rows = sqlx::query(
        r#"
        SELECT environment_name, environment_tier
        FROM project_scope_environments
        WHERE project_id = $1
        ORDER BY environment_name ASC
        "#,
    )
    .bind(project_id.as_str())
    .fetch_all(&mut **tx)
    .await
    .map_err(|err| map_db_error(DbError::from(err)))?;

    decode_policy_scope(&row, &env_rows)
}

pub(super) async fn lock_and_load_subtask_policy_scope(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    ticket_id: &TicketId,
) -> Result<PolicyScope, WorkerError> {
    let row = sqlx::query(
        r#"
        SELECT allowed_repositories, allowed_actions
        FROM subtask_scopes
        WHERE org_id = $1 AND ticket_id = $2
        FOR SHARE
        "#,
    )
    .bind(org_id.as_str())
    .bind(ticket_id.as_str())
    .fetch_optional(&mut **tx)
    .await
    .map_err(|err| map_db_error(DbError::from(err)))?
    .ok_or(WorkerError::ScopeViolation(
        "authoritative parent subtask scope not found",
    ))?;

    let env_rows = sqlx::query(
        r#"
        SELECT environment_name, environment_tier
        FROM subtask_scope_environments
        WHERE ticket_id = $1
        ORDER BY environment_name ASC
        "#,
    )
    .bind(ticket_id.as_str())
    .fetch_all(&mut **tx)
    .await
    .map_err(|err| map_db_error(DbError::from(err)))?;

    decode_policy_scope(&row, &env_rows)
}

fn decode_policy_scope(
    row: &sqlx::postgres::PgRow,
    env_rows: &[sqlx::postgres::PgRow],
) -> Result<PolicyScope, WorkerError> {
    let raw_repos: Vec<String> = row
        .try_get("allowed_repositories")
        .map_err(|err| map_db_error(DbError::from(err)))?;
    let raw_actions: Vec<String> = row
        .try_get("allowed_actions")
        .map_err(|err| map_db_error(DbError::from(err)))?;

    let mut repos = BTreeSet::new();
    for r in raw_repos {
        repos.insert(RepoIdentifier::parse(r).map_err(|_| WorkerError::Internal)?);
    }
    let mut envs = BTreeSet::new();
    for env_row in env_rows {
        let name: String = env_row
            .try_get("environment_name")
            .map_err(|err| map_db_error(DbError::from(err)))?;
        let tier_raw: String = env_row
            .try_get("environment_tier")
            .map_err(|err| map_db_error(DbError::from(err)))?;
        let tier = environment_tier_from_str(&tier_raw).map_err(map_db_error)?;
        envs.insert(TargetEnvironment::new(name, tier).map_err(|_| WorkerError::Internal)?);
    }
    let mut actions = BTreeSet::new();
    for a in raw_actions {
        actions.insert(action_type_from_str(&a).map_err(map_db_error)?);
    }

    PolicyScope::new(repos, envs, actions).map_err(|_| WorkerError::Internal)
}
