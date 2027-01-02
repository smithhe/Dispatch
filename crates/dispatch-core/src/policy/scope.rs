//! Policy scope boundaries, action bitmask helpers, environment tier uniqueness, and intersection.

use std::collections::BTreeSet;

use dispatch_kernels::domain::policy_scope as kernels;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::domain::ActionType;

use super::error::PolicyError;
use super::targets::{EnvironmentTier, RepoIdentifier, TargetEnvironment};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPolicyScope {
    #[serde(default)]
    repositories: BTreeSet<RepoIdentifier>,
    #[serde(default)]
    environments: BTreeSet<TargetEnvironment>,
    #[serde(default)]
    actions: BTreeSet<ActionType>,
}

/// Policy scope boundary governing allowed repositories, target environments, and action types.
///
/// Invariant: every environment `name` inside `environments` maps to a single [`EnvironmentTier`]
/// (conflicting tiers for the same environment name are rejected at construction and
/// deserialization).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(try_from = "RawPolicyScope")]
pub struct PolicyScope {
    pub(super) repositories: BTreeSet<RepoIdentifier>,
    pub(super) environments: BTreeSet<TargetEnvironment>,
    pub(super) actions: BTreeSet<ActionType>,
}

impl TryFrom<RawPolicyScope> for PolicyScope {
    type Error = PolicyError;

    fn try_from(raw: RawPolicyScope) -> Result<Self, Self::Error> {
        Self::new(raw.repositories, raw.environments, raw.actions)
    }
}

fn validate_unique_environment_names(
    environments: &BTreeSet<TargetEnvironment>,
) -> Result<(), PolicyError> {
    let bindings: Vec<kernels::EnvBinding<&str>> = environments
        .iter()
        .map(|env| kernels::EnvBinding {
            key: env.name(),
            tier: env.tier().to_kernel(),
        })
        .collect();
    if let Err((first_idx, second_idx)) = kernels::check_unique_env_tiers(&bindings) {
        return Err(PolicyError::ConflictingEnvironmentTier {
            name: bindings[first_idx].key.to_string(),
            first: EnvironmentTier::from_kernel(bindings[first_idx].tier),
            second: EnvironmentTier::from_kernel(bindings[second_idx].tier),
        });
    }
    Ok(())
}

pub(super) fn actions_to_mask(actions: &BTreeSet<ActionType>) -> u16 {
    let mut mask = 0u16;
    for &action in actions {
        mask |= action.to_kernel().bit();
    }
    mask
}

pub(super) fn actions_from_mask(mask: u16) -> BTreeSet<ActionType> {
    ActionType::ALL
        .iter()
        .copied()
        .filter(|action| (mask & action.to_kernel().bit()) != 0)
        .collect()
}

impl PolicyScope {
    pub fn new(
        repositories: impl IntoIterator<Item = RepoIdentifier>,
        environments: impl IntoIterator<Item = TargetEnvironment>,
        actions: impl IntoIterator<Item = ActionType>,
    ) -> Result<Self, PolicyError> {
        let environments: BTreeSet<TargetEnvironment> = environments.into_iter().collect();
        validate_unique_environment_names(&environments)?;
        Ok(Self {
            repositories: repositories.into_iter().collect(),
            environments,
            actions: actions.into_iter().collect(),
        })
    }

    pub fn repositories(&self) -> &BTreeSet<RepoIdentifier> {
        &self.repositories
    }

    pub fn environments(&self) -> &BTreeSet<TargetEnvironment> {
        &self.environments
    }

    pub fn actions(&self) -> &BTreeSet<ActionType> {
        &self.actions
    }

    /// Returns the intersection of two policy scopes (the tightest shared boundary).
    pub fn intersect(&self, other: &Self) -> Self {
        let other_repos: Vec<&RepoIdentifier> = other.repositories.iter().collect();
        let other_envs: Vec<kernels::EnvBinding<&str>> = other
            .environments
            .iter()
            .map(|env| kernels::EnvBinding {
                key: env.name(),
                tier: env.tier().to_kernel(),
            })
            .collect();
        let shared_actions = kernels::intersect_action_masks(
            actions_to_mask(&self.actions),
            actions_to_mask(&other.actions),
        );
        Self {
            repositories: self
                .repositories
                .iter()
                .filter(|repo| kernels::slice_contains(&other_repos, repo))
                .cloned()
                .collect(),
            environments: self
                .environments
                .iter()
                .filter(|env| {
                    kernels::env_binding_allowed(
                        &kernels::EnvBinding {
                            key: env.name(),
                            tier: env.tier().to_kernel(),
                        },
                        &other_envs,
                    )
                })
                .cloned()
                .collect(),
            actions: actions_from_mask(shared_actions),
        }
    }
}
