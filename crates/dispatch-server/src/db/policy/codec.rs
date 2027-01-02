//! Encoding and row-decoding helpers for normalized [`PolicyScope`] persistence.

use dispatch_core::{PolicyScope, RepoIdentifier, TargetEnvironment};
use sqlx::Row;

use crate::db::{DbError, action_type_from_str, action_type_to_str, environment_tier_from_str};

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

pub(super) fn build_policy_scope(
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
