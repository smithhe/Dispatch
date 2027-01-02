//! Error types for repository, environment, and policy scope boundary validation.

use std::collections::BTreeSet;

use thiserror::Error;

use crate::domain::ActionType;
use crate::ids::{OrgId, ProductId, ProjectId, TicketId};

use super::targets::{EnvironmentTier, RepoIdentifier, TargetEnvironment};

/// Errors returned by repository, environment, and policy scope boundary validation.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PolicyError {
    #[error(
        "repository identifier must be formatted as `<owner>/<repo>` with valid ASCII segments"
    )]
    InvalidRepository,
    #[error(
        "target environment must be 1..=64 ASCII alphanumeric, '-', '_', or '.' characters starting and ending with an alphanumeric character"
    )]
    InvalidEnvironment,
    #[error(
        "policy scope contains conflicting environment tiers for `{name}`: {first:?} vs {second:?}"
    )]
    ConflictingEnvironmentTier {
        name: String,
        first: EnvironmentTier,
        second: EnvironmentTier,
    },
    #[error(
        "scope widening rejected (repos: {unauthorized_repositories:?}, envs: {unauthorized_environments:?}, actions: {unauthorized_actions:?})"
    )]
    ScopeWidened {
        unauthorized_repositories: BTreeSet<RepoIdentifier>,
        unauthorized_environments: BTreeSet<TargetEnvironment>,
        unauthorized_actions: BTreeSet<ActionType>,
    },
    #[error("scope belongs to organization {actual}, expected {expected}")]
    OrgMismatch { expected: OrgId, actual: OrgId },
    #[error("scope belongs to product {actual}, expected {expected}")]
    ProductMismatch {
        expected: ProductId,
        actual: ProductId,
    },
    #[error("subtask scope belongs to project {actual}, expected {expected}")]
    ProjectMismatch {
        expected: ProjectId,
        actual: ProjectId,
    },
    #[error("subtask {0} cannot declare itself as its own parent")]
    SelfParentSubtask(TicketId),
    #[error("subtask {ticket_id} expects parent ticket {expected:?}, got {actual:?}")]
    ParentSubtaskMismatch {
        ticket_id: TicketId,
        expected: Option<TicketId>,
        actual: Option<TicketId>,
    },
    #[error(
        "nested subtask {ticket_id} has parent {parent_ticket_id} and must be validated via validate_against_parent()"
    )]
    RequiresParentSubtaskValidation {
        ticket_id: TicketId,
        parent_ticket_id: TicketId,
    },
    #[error("action {0:?} is outside the allowed policy scope")]
    ActionNotAllowed(ActionType),
    #[error("action {0:?} requires an explicit repository target")]
    MissingRepositoryTarget(ActionType),
    #[error("action {0:?} requires an explicit environment target")]
    MissingEnvironmentTarget(ActionType),
    #[error("action {action:?} cannot target environment {environment}")]
    ActionEnvironmentMismatch {
        action: ActionType,
        environment: TargetEnvironment,
    },
    #[error("repository {0} is outside the allowed policy scope")]
    RepositoryNotAllowed(RepoIdentifier),
    #[error("target environment {0} is outside the allowed policy scope")]
    EnvironmentNotAllowed(TargetEnvironment),
}
