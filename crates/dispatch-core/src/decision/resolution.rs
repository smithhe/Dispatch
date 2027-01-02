//! Typed Decision Inbox resolutions, resolution records, and resolution validation rules.

use serde::{Deserialize, Serialize};

use crate::domain::TerminalOutcome;
use crate::ids::{AgentId, DecisionCardId, Sha256Digest};

use super::actor::DecisionActor;
use super::error::{DecisionError, validate_non_empty, validate_optional_non_empty};
use super::kind::DecisionCardKind;

/// Typed operator or system resolution recorded on a Decision Inbox card.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DecisionResolution {
    Answered {
        answer: String,
    },
    Approved {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
    },
    ExactPlanApproved {
        approved_plan_sha256: Sha256Digest,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
    },
    HoldReconciled {
        outcome: TerminalOutcome,
        note: String,
    },
    EscalationResolved {
        note: String,
    },
    Rejected {
        reason: String,
    },
    Superseded {
        reason: String,
    },
    Expired,
}

/// Resolution paired with the resolving actor identity (optional only for automatic expiry).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionResolutionRecord {
    #[serde(flatten)]
    pub resolution: DecisionResolution,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_by: Option<DecisionActor>,
}

pub(super) fn validate_resolution_record(
    card_id: &DecisionCardId,
    kind: &DecisionCardKind,
    requested_by: Option<&AgentId>,
    record: &DecisionResolutionRecord,
) -> Result<(), DecisionError> {
    if let Some(ref actor) = record.resolved_by {
        actor.validate()?;
    }

    match &record.resolution {
        DecisionResolution::Expired => {
            if kind.is_unknown_outcome_hold() || record.resolved_by.is_some() {
                return Err(DecisionError::IncompatibleResolution);
            }
            return Ok(());
        }
        DecisionResolution::Superseded { reason } => {
            if kind.is_unknown_outcome_hold() {
                return Err(DecisionError::IncompatibleResolution);
            }
            validate_non_empty("supersede reason", reason)?;
            if record.resolved_by.is_none() {
                return Err(DecisionError::EmptyField {
                    field: "resolved_by",
                });
            }
            return Ok(());
        }
        _ => {
            let actor = record
                .resolved_by
                .as_ref()
                .ok_or(DecisionError::OperatorApprovalRequired)?;
            match actor {
                DecisionActor::Operator(op) => {
                    if let Some(req) = requested_by
                        && req.as_str().eq_ignore_ascii_case(op.as_str())
                    {
                        return Err(DecisionError::SelfResolutionForbidden {
                            card_id: card_id.clone(),
                            actor: op.as_str().to_string(),
                        });
                    }
                }
                DecisionActor::Agent(_) => {
                    return Err(DecisionError::OperatorApprovalRequired);
                }
            }
        }
    }

    match (kind, &record.resolution) {
        (
            DecisionCardKind::ClarificationQuestion { .. },
            DecisionResolution::Answered { answer },
        ) => {
            validate_non_empty("clarification answer", answer)?;
            Ok(())
        }
        (DecisionCardKind::PlanActionApproval { .. }, DecisionResolution::Approved { note }) => {
            validate_optional_non_empty("approval note", note.as_deref())?;
            Ok(())
        }
        (DecisionCardKind::PlanActionApproval { .. }, DecisionResolution::Rejected { reason }) => {
            validate_non_empty("rejection reason", reason)?;
            Ok(())
        }
        (
            DecisionCardKind::InfraExactPlanApproval { plan_sha256, .. },
            DecisionResolution::ExactPlanApproved {
                approved_plan_sha256,
                note,
            },
        ) => {
            validate_optional_non_empty("approval note", note.as_deref())?;
            if approved_plan_sha256 != plan_sha256 {
                return Err(DecisionError::PlanShaMismatch {
                    expected: plan_sha256.clone(),
                    actual: approved_plan_sha256.clone(),
                });
            }
            Ok(())
        }
        (
            DecisionCardKind::InfraExactPlanApproval { .. },
            DecisionResolution::Rejected { reason },
        ) => {
            validate_non_empty("rejection reason", reason)?;
            Ok(())
        }
        (
            DecisionCardKind::EscalationHoldResolution {
                is_unknown_outcome_hold: true,
                ..
            },
            DecisionResolution::HoldReconciled { note, .. },
        ) => {
            validate_non_empty("reconciliation note", note)?;
            Ok(())
        }
        (
            DecisionCardKind::EscalationHoldResolution {
                is_unknown_outcome_hold: false,
                ..
            },
            DecisionResolution::EscalationResolved { note },
        ) => {
            validate_non_empty("escalation resolution note", note)?;
            Ok(())
        }
        (
            DecisionCardKind::EscalationHoldResolution {
                is_unknown_outcome_hold: false,
                ..
            },
            DecisionResolution::Rejected { reason },
        ) => {
            validate_non_empty("rejection reason", reason)?;
            Ok(())
        }
        _ => Err(DecisionError::IncompatibleResolution),
    }
}
