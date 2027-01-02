//! Error types and shared text-field validation helpers for Decision Inbox cards.

use thiserror::Error;

use crate::domain::ActionType;
use crate::ids::{DecisionCardId, OrgId, ProductId, Sha256Digest};
use crate::policy::TargetEnvironment;

/// Errors returned by Decision Inbox card construction, resolution, and verification.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum DecisionError {
    #[error("{field} must not be empty")]
    EmptyField { field: &'static str },
    #[error(
        "operator identity must contain only printable ASCII characters without control chars or whitespace"
    )]
    InvalidOperatorId,
    #[error("decision card {0} is already resolved")]
    AlreadyResolved(DecisionCardId),
    #[error("resolution does not match decision card kind")]
    IncompatibleResolution,
    #[error("action {0:?} requires an InfraExactPlanApproval card rather than PlanActionApproval")]
    ExactPlanApprovalRequired(ActionType),
    #[error("plan/action approval for {action:?} requires a {target}")]
    MissingApprovalTarget {
        action: ActionType,
        target: &'static str,
    },
    #[error("plan/action approval for {action:?} cannot target environment {environment}")]
    ActionEnvironmentMismatch {
        action: ActionType,
        environment: TargetEnvironment,
    },
    #[error("operator identity is required for this decision resolution")]
    OperatorApprovalRequired,
    #[error("decision card {card_id} cannot be self-resolved by requester {actor}")]
    SelfResolutionForbidden {
        card_id: DecisionCardId,
        actor: String,
    },
    #[error("infra approval organization mismatch: expected {expected}, got {actual}")]
    OrgMismatch { expected: OrgId, actual: OrgId },
    #[error("infra approval product mismatch: expected {expected}, got {actual}")]
    ProductMismatch {
        expected: ProductId,
        actual: ProductId,
    },
    #[error("infra approval environment mismatch: expected {expected}, got {actual}")]
    EnvironmentMismatch {
        expected: TargetEnvironment,
        actual: TargetEnvironment,
    },
    #[error("infra exact-plan SHA mismatch: expected {expected}, got {actual}")]
    PlanShaMismatch {
        expected: Sha256Digest,
        actual: Sha256Digest,
    },
    #[error("decision card {0} is not an approved infra exact-plan approval")]
    InfraApprovalRequired(DecisionCardId),
    #[error("unknown-outcome hold card requires an execution_id")]
    MissingExecutionIdForHold,
}

pub(super) fn validate_non_empty(field: &'static str, value: &str) -> Result<(), DecisionError> {
    if value.trim().is_empty() {
        return Err(DecisionError::EmptyField { field });
    }
    Ok(())
}

pub(super) fn validate_optional_non_empty(
    field: &'static str,
    value: Option<&str>,
) -> Result<(), DecisionError> {
    if let Some(text) = value {
        validate_non_empty(field, text)?;
    }
    Ok(())
}
