//! Policy scope subset checks, narrowing validation, and organization-bound scope narrowing.

use std::collections::BTreeSet;

use dispatch_kernels::domain::policy_scope as kernels;

use crate::ids::OrgId;

use super::error::PolicyError;
use super::scope::{PolicyScope, actions_from_mask, actions_to_mask};
use super::targets::{RepoIdentifier, TargetEnvironment};

fn build_scope_widened_error(
    child: &PolicyScope,
    parent_repos: &[&RepoIdentifier],
    parent_envs: &[kernels::EnvBinding<&str>],
    unauthorized_actions_mask: u16,
) -> PolicyError {
    let unauthorized_repositories: BTreeSet<RepoIdentifier> = child
        .repositories
        .iter()
        .filter(|repo| !kernels::slice_contains(parent_repos, repo))
        .cloned()
        .collect();
    let unauthorized_environments: BTreeSet<TargetEnvironment> = child
        .environments
        .iter()
        .filter(|env| {
            !kernels::env_binding_allowed(
                &kernels::EnvBinding {
                    key: env.name(),
                    tier: env.tier().to_kernel(),
                },
                parent_envs,
            )
        })
        .cloned()
        .collect();
    let unauthorized_actions = actions_from_mask(unauthorized_actions_mask);
    PolicyError::ScopeWidened {
        unauthorized_repositories,
        unauthorized_environments,
        unauthorized_actions,
    }
}

pub(super) fn validate_org_and_scope_narrowing(
    child_org: &OrgId,
    parent_org: &OrgId,
    child_scope: &PolicyScope,
    parent_scope: &PolicyScope,
) -> Result<(), PolicyError> {
    let child_repos: Vec<&RepoIdentifier> = child_scope.repositories.iter().collect();
    let parent_repos: Vec<&RepoIdentifier> = parent_scope.repositories.iter().collect();
    let child_envs: Vec<kernels::EnvBinding<&str>> = child_scope
        .environments
        .iter()
        .map(|env| kernels::EnvBinding {
            key: env.name(),
            tier: env.tier().to_kernel(),
        })
        .collect();
    let parent_envs: Vec<kernels::EnvBinding<&str>> = parent_scope
        .environments
        .iter()
        .map(|env| kernels::EnvBinding {
            key: env.name(),
            tier: env.tier().to_kernel(),
        })
        .collect();

    match kernels::check_scope_narrowing(
        child_org,
        parent_org,
        &child_repos,
        &parent_repos,
        &child_envs,
        &parent_envs,
        actions_to_mask(&child_scope.actions),
        actions_to_mask(&parent_scope.actions),
    ) {
        Ok(()) => Ok(()),
        Err(kernels::ScopeNarrowingError::OrgMismatch) => Err(PolicyError::OrgMismatch {
            expected: parent_org.clone(),
            actual: child_org.clone(),
        }),
        Err(kernels::ScopeNarrowingError::ScopeWidened {
            unauthorized_actions_mask,
            ..
        }) => Err(build_scope_widened_error(
            child_scope,
            &parent_repos,
            &parent_envs,
            unauthorized_actions_mask,
        )),
    }
}

impl PolicyScope {
    /// Returns true when every repository, environment, and action in `self` is permitted by `parent`.
    pub fn is_subset_of(&self, parent: &Self) -> bool {
        let child_repos: Vec<&RepoIdentifier> = self.repositories.iter().collect();
        let parent_repos: Vec<&RepoIdentifier> = parent.repositories.iter().collect();
        let child_envs: Vec<kernels::EnvBinding<&str>> = self
            .environments
            .iter()
            .map(|env| kernels::EnvBinding {
                key: env.name(),
                tier: env.tier().to_kernel(),
            })
            .collect();
        let parent_envs: Vec<kernels::EnvBinding<&str>> = parent
            .environments
            .iter()
            .map(|env| kernels::EnvBinding {
                key: env.name(),
                tier: env.tier().to_kernel(),
            })
            .collect();

        kernels::check_policy_scope_narrowing(
            &child_repos,
            &parent_repos,
            &child_envs,
            &parent_envs,
            actions_to_mask(&self.actions),
            actions_to_mask(&parent.actions),
        )
        .is_ok()
    }

    /// Validates that `self` narrows (or equals) `parent` across all three scope dimensions.
    ///
    /// Fails closed with exact unauthorized entries if any dimension widens beyond `parent`.
    pub fn validate_narrowing(&self, parent: &Self) -> Result<(), PolicyError> {
        let child_repos: Vec<&RepoIdentifier> = self.repositories.iter().collect();
        let parent_repos: Vec<&RepoIdentifier> = parent.repositories.iter().collect();
        let child_envs: Vec<kernels::EnvBinding<&str>> = self
            .environments
            .iter()
            .map(|env| kernels::EnvBinding {
                key: env.name(),
                tier: env.tier().to_kernel(),
            })
            .collect();
        let parent_envs: Vec<kernels::EnvBinding<&str>> = parent
            .environments
            .iter()
            .map(|env| kernels::EnvBinding {
                key: env.name(),
                tier: env.tier().to_kernel(),
            })
            .collect();

        match kernels::check_policy_scope_narrowing(
            &child_repos,
            &parent_repos,
            &child_envs,
            &parent_envs,
            actions_to_mask(&self.actions),
            actions_to_mask(&parent.actions),
        ) {
            Ok(()) => Ok(()),
            Err(kernels::ScopeNarrowingError::ScopeWidened {
                unauthorized_actions_mask,
                ..
            }) => Err(build_scope_widened_error(
                self,
                &parent_repos,
                &parent_envs,
                unauthorized_actions_mask,
            )),
            Err(kernels::ScopeNarrowingError::OrgMismatch) => {
                unreachable!("policy-only narrowing check never returns OrgMismatch")
            }
        }
    }
}
