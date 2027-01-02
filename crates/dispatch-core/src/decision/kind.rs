//! Discriminated Decision Inbox card categories and structural payload validation.

use serde::{Deserialize, Serialize};

use crate::domain::ActionType;
use crate::ids::{ExecutionId, Sha256Digest};
use crate::policy::{RepoIdentifier, TargetEnvironment};

use super::error::{DecisionError, validate_non_empty};

/// Discriminated payload for the four canonical Decision Inbox card categories.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DecisionCardKind {
    /// Clarification question raised when an agent needs operator input to proceed.
    ClarificationQuestion {
        question: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        options: Vec<String>,
    },
    /// Approval request for a proposed plan or guarded action (excluding actions that require
    /// exact-plan SHA approval such as [`ActionType::ModifyInfrastructure`]).
    PlanActionApproval {
        summary: String,
        action: ActionType,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_environment: Option<TargetEnvironment>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        repository: Option<RepoIdentifier>,
    },
    /// Exact-plan SHA-256 approval required before applying infrastructure mutations.
    InfraExactPlanApproval {
        summary: String,
        target_environment: TargetEnvironment,
        plan_sha256: Sha256Digest,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        artifact_ref: Option<String>,
    },
    /// Escalation (e.g. guardrail limit reached) or unknown-outcome hold reconciliation.
    EscalationHoldResolution {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        execution_id: Option<ExecutionId>,
        reason: String,
        #[serde(default)]
        is_unknown_outcome_hold: bool,
    },
}

impl DecisionCardKind {
    pub(super) fn validate(&self) -> Result<(), DecisionError> {
        match self {
            Self::ClarificationQuestion { question, options } => {
                validate_non_empty("clarification question", question)?;
                for opt in options {
                    validate_non_empty("clarification option", opt)?;
                }
            }
            Self::PlanActionApproval {
                summary,
                action,
                target_environment,
                repository,
            } => {
                validate_non_empty("plan/action summary", summary)?;
                if action.requires_exact_plan_approval() {
                    return Err(DecisionError::ExactPlanApprovalRequired(*action));
                }
                if action.requires_repository() && repository.is_none() {
                    return Err(DecisionError::MissingApprovalTarget {
                        action: *action,
                        target: "repository",
                    });
                }
                if action.requires_environment() && target_environment.is_none() {
                    return Err(DecisionError::MissingApprovalTarget {
                        action: *action,
                        target: "target_environment",
                    });
                }
                if let Some(env) = target_environment
                    && !env.allows_action(*action)
                {
                    return Err(DecisionError::ActionEnvironmentMismatch {
                        action: *action,
                        environment: env.clone(),
                    });
                }
            }
            Self::InfraExactPlanApproval {
                summary,
                artifact_ref,
                ..
            } => {
                validate_non_empty("infra plan summary", summary)?;
                if let Some(reference) = artifact_ref {
                    validate_non_empty("artifact reference", reference)?;
                }
            }
            Self::EscalationHoldResolution {
                execution_id,
                reason,
                is_unknown_outcome_hold,
            } => {
                validate_non_empty("escalation reason", reason)?;
                if *is_unknown_outcome_hold && execution_id.is_none() {
                    return Err(DecisionError::MissingExecutionIdForHold);
                }
            }
        }
        Ok(())
    }

    pub(super) const fn is_unknown_outcome_hold(&self) -> bool {
        matches!(
            self,
            Self::EscalationHoldResolution {
                is_unknown_outcome_hold: true,
                ..
            }
        )
    }
}
