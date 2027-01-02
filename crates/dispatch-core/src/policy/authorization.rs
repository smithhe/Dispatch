//! Concrete action, repository, and environment authorization checks against policy scopes.

use dispatch_kernels::domain::policy_scope as kernels;

use crate::domain::ActionType;

use super::error::PolicyError;
use super::scope::PolicyScope;
use super::targets::{RepoIdentifier, TargetEnvironment};

/// Concrete operation checked against a [`PolicyScope`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeCheck {
    pub action: ActionType,
    pub repository: Option<RepoIdentifier>,
    pub environment: Option<TargetEnvironment>,
}

impl PolicyScope {
    /// Verifies that a concrete action/repo/environment request lies inside this scope.
    ///
    /// Fails closed when an action requires a repository or target environment that was omitted,
    /// or when a deploy action targets an incompatible environment (e.g. `DeployStaging` targeting
    /// `production`, or `DeployProduction` targeting a non-production environment).
    pub fn authorizes(&self, check: &ScopeCheck) -> Result<(), PolicyError> {
        let ctx = kernels::ScopeAuthorizationContext {
            action: check.action.to_kernel(),
            action_in_scope: self.actions.contains(&check.action),
            has_repository: check.repository.is_some(),
            repository_in_scope: check
                .repository
                .as_ref()
                .is_some_and(|repo| self.repositories.contains(repo)),
            environment_tier: check.environment.as_ref().map(|env| env.tier().to_kernel()),
            environment_in_scope: check
                .environment
                .as_ref()
                .is_some_and(|env| self.environments.contains(env)),
        };

        match kernels::check_scope_authorization(ctx) {
            Ok(()) => Ok(()),
            Err(kernels::ScopeAuthorizationError::ActionNotAllowed) => {
                Err(PolicyError::ActionNotAllowed(check.action))
            }
            Err(kernels::ScopeAuthorizationError::MissingRepositoryTarget) => {
                Err(PolicyError::MissingRepositoryTarget(check.action))
            }
            Err(kernels::ScopeAuthorizationError::RepositoryNotAllowed) => {
                Err(PolicyError::RepositoryNotAllowed(
                    check
                        .repository
                        .clone()
                        .expect("RepositoryNotAllowed implies repository is Some"),
                ))
            }
            Err(kernels::ScopeAuthorizationError::MissingEnvironmentTarget) => {
                Err(PolicyError::MissingEnvironmentTarget(check.action))
            }
            Err(kernels::ScopeAuthorizationError::ActionEnvironmentMismatch) => {
                Err(PolicyError::ActionEnvironmentMismatch {
                    action: check.action,
                    environment: check
                        .environment
                        .clone()
                        .expect("ActionEnvironmentMismatch implies environment is Some"),
                })
            }
            Err(kernels::ScopeAuthorizationError::EnvironmentNotAllowed) => {
                Err(PolicyError::EnvironmentNotAllowed(
                    check
                        .environment
                        .clone()
                        .expect("EnvironmentNotAllowed implies environment is Some"),
                ))
            }
        }
    }
}
