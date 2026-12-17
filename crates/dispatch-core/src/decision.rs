use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::domain::{ActionType, TerminalOutcome};
use crate::ids::{
    AgentId, DecisionCardId, ExecutionId, OrgId, ProductId, ProjectId, Sha256Digest, TicketId,
};
use crate::policy::{RepoIdentifier, TargetEnvironment};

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

/// Validated, trimmed human operator identifier (printable ASCII without control characters,
/// interior whitespace, or non-ASCII characters).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct OperatorId(String);

impl OperatorId {
    pub fn new(raw: impl Into<String>) -> Result<Self, DecisionError> {
        let raw = raw.into();
        if raw.bytes().any(|b| b.is_ascii_control() || !b.is_ascii()) {
            return Err(DecisionError::InvalidOperatorId);
        }
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(DecisionError::EmptyField {
                field: "resolved_by",
            });
        }
        if !trimmed.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(DecisionError::InvalidOperatorId);
        }
        Ok(Self(trimmed.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for OperatorId {
    type Error = DecisionError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl std::fmt::Display for OperatorId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Deserialize)]
#[serde(
    tag = "actor_kind",
    content = "id",
    rename_all = "snake_case",
    deny_unknown_fields
)]
enum RawDecisionActor {
    Operator(OperatorId),
    Agent(AgentId),
}

/// Typed actor resolving a Decision Inbox card.
///
/// Approvals, clarifications, rejections, and unknown-outcome hold reconciliations strictly
/// require a human [`DecisionActor::Operator`]; agents cannot approve or reconcile cards.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "actor_kind",
    content = "id",
    rename_all = "snake_case",
    try_from = "RawDecisionActor"
)]
pub enum DecisionActor {
    Operator(OperatorId),
    Agent(AgentId),
}

impl TryFrom<RawDecisionActor> for DecisionActor {
    type Error = DecisionError;

    fn try_from(raw: RawDecisionActor) -> Result<Self, Self::Error> {
        match raw {
            RawDecisionActor::Operator(id) => Ok(Self::Operator(id)),
            RawDecisionActor::Agent(id) => Ok(Self::Agent(id)),
        }
    }
}

impl DecisionActor {
    pub fn operator(id: impl Into<String>) -> Result<Self, DecisionError> {
        Ok(Self::Operator(OperatorId::new(id)?))
    }

    pub fn agent(id: AgentId) -> Self {
        Self::Agent(id)
    }

    fn validate(&self) -> Result<(), DecisionError> {
        match self {
            Self::Operator(_) | Self::Agent(_) => Ok(()),
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Operator(id) => id.as_str(),
            Self::Agent(id) => id.as_str(),
        }
    }
}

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
    fn validate(&self) -> Result<(), DecisionError> {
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

    const fn is_unknown_outcome_hold(&self) -> bool {
        matches!(
            self,
            Self::EscalationHoldResolution {
                is_unknown_outcome_hold: true,
                ..
            }
        )
    }
}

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

#[derive(Deserialize)]
struct RawDecisionCard {
    id: DecisionCardId,
    org_id: OrgId,
    product_id: ProductId,
    #[serde(default)]
    project_id: Option<ProjectId>,
    #[serde(default)]
    ticket_id: Option<TicketId>,
    #[serde(default)]
    requested_by: Option<AgentId>,
    title: String,
    kind: DecisionCardKind,
    #[serde(default)]
    resolution: Option<DecisionResolutionRecord>,
}

/// Decision Inbox card enforcing kind-safe operator resolutions and exact-plan SHA verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawDecisionCard")]
pub struct DecisionCard {
    id: DecisionCardId,
    org_id: OrgId,
    product_id: ProductId,
    project_id: Option<ProjectId>,
    ticket_id: Option<TicketId>,
    requested_by: Option<AgentId>,
    title: String,
    kind: DecisionCardKind,
    resolution: Option<DecisionResolutionRecord>,
}

impl TryFrom<RawDecisionCard> for DecisionCard {
    type Error = DecisionError;

    fn try_from(raw: RawDecisionCard) -> Result<Self, Self::Error> {
        let mut card = Self::new(raw.id, raw.org_id, raw.product_id, raw.title, raw.kind)?;
        card.project_id = raw.project_id;
        card.ticket_id = raw.ticket_id;
        card.requested_by = raw.requested_by;
        if let Some(record) = raw.resolution {
            card.validate_resolution_record(&record)?;
            card.resolution = Some(record);
        }
        Ok(card)
    }
}

impl DecisionCard {
    pub fn new(
        id: DecisionCardId,
        org_id: OrgId,
        product_id: ProductId,
        title: impl Into<String>,
        kind: DecisionCardKind,
    ) -> Result<Self, DecisionError> {
        let title = title.into();
        validate_non_empty("decision card title", &title)?;
        kind.validate()?;
        Ok(Self {
            id,
            org_id,
            product_id,
            project_id: None,
            ticket_id: None,
            requested_by: None,
            title,
            kind,
            resolution: None,
        })
    }

    /// Attaches project, ticket, and requesting-agent context to a pending card.
    ///
    /// Returns [`DecisionError::AlreadyResolved`] if called after resolution so requester
    /// attribution cannot be altered post-approval.
    pub fn with_context(
        mut self,
        project_id: Option<ProjectId>,
        ticket_id: Option<TicketId>,
        requested_by: Option<AgentId>,
    ) -> Result<Self, DecisionError> {
        if self.resolution.is_some() {
            return Err(DecisionError::AlreadyResolved(self.id));
        }
        self.project_id = project_id;
        self.ticket_id = ticket_id;
        self.requested_by = requested_by;
        Ok(self)
    }

    pub fn id(&self) -> &DecisionCardId {
        &self.id
    }

    pub fn org_id(&self) -> &OrgId {
        &self.org_id
    }

    pub fn product_id(&self) -> &ProductId {
        &self.product_id
    }

    pub fn project_id(&self) -> Option<&ProjectId> {
        self.project_id.as_ref()
    }

    pub fn ticket_id(&self) -> Option<&TicketId> {
        self.ticket_id.as_ref()
    }

    pub fn requested_by(&self) -> Option<&AgentId> {
        self.requested_by.as_ref()
    }

    pub fn title(&self) -> &str {
        &self.title
    }

    pub fn kind(&self) -> &DecisionCardKind {
        &self.kind
    }

    pub fn resolution(&self) -> Option<&DecisionResolutionRecord> {
        self.resolution.as_ref()
    }

    pub const fn is_pending(&self) -> bool {
        self.resolution.is_none()
    }

    /// Resolves a [`DecisionCardKind::ClarificationQuestion`] card with an operator answer.
    pub fn answer_clarification(
        &mut self,
        answer: impl Into<String>,
        resolved_by: impl Into<String>,
    ) -> Result<(), DecisionError> {
        let actor = DecisionActor::operator(resolved_by)?;
        self.apply_resolution(DecisionResolutionRecord {
            resolution: DecisionResolution::Answered {
                answer: answer.into(),
            },
            resolved_by: Some(actor),
        })
    }

    /// Approves a [`DecisionCardKind::PlanActionApproval`] card as a human operator.
    pub fn approve_plan_action(
        &mut self,
        note: Option<String>,
        resolved_by: impl Into<String>,
    ) -> Result<(), DecisionError> {
        let actor = DecisionActor::operator(resolved_by)?;
        self.apply_resolution(DecisionResolutionRecord {
            resolution: DecisionResolution::Approved { note },
            resolved_by: Some(actor),
        })
    }

    /// Approves a [`DecisionCardKind::InfraExactPlanApproval`] card bound strictly to the exact
    /// SHA-256 digest of the reviewed infrastructure plan.
    pub fn approve_infra_exact_plan(
        &mut self,
        approved_plan_sha256: Sha256Digest,
        note: Option<String>,
        resolved_by: impl Into<String>,
    ) -> Result<(), DecisionError> {
        let actor = DecisionActor::operator(resolved_by)?;
        self.apply_resolution(DecisionResolutionRecord {
            resolution: DecisionResolution::ExactPlanApproved {
                approved_plan_sha256,
                note,
            },
            resolved_by: Some(actor),
        })
    }

    /// Reconciles an unknown-outcome hold card with a confirmed terminal outcome.
    pub fn reconcile_unknown_hold(
        &mut self,
        outcome: TerminalOutcome,
        note: impl Into<String>,
        resolved_by: impl Into<String>,
    ) -> Result<(), DecisionError> {
        let actor = DecisionActor::operator(resolved_by)?;
        self.apply_resolution(DecisionResolutionRecord {
            resolution: DecisionResolution::HoldReconciled {
                outcome,
                note: note.into(),
            },
            resolved_by: Some(actor),
        })
    }

    /// Resolves a non-unknown-hold escalation card (e.g. guardrail pause).
    pub fn resolve_escalation(
        &mut self,
        note: impl Into<String>,
        resolved_by: impl Into<String>,
    ) -> Result<(), DecisionError> {
        let actor = DecisionActor::operator(resolved_by)?;
        self.apply_resolution(DecisionResolutionRecord {
            resolution: DecisionResolution::EscalationResolved { note: note.into() },
            resolved_by: Some(actor),
        })
    }

    /// Rejects a plan/action approval, infra plan approval, or non-hold escalation card.
    pub fn reject(
        &mut self,
        reason: impl Into<String>,
        resolved_by: impl Into<String>,
    ) -> Result<(), DecisionError> {
        let actor = DecisionActor::operator(resolved_by)?;
        self.apply_resolution(DecisionResolutionRecord {
            resolution: DecisionResolution::Rejected {
                reason: reason.into(),
            },
            resolved_by: Some(actor),
        })
    }

    /// Supersedes a pending non-hold card (e.g. when a new plan replaces an older pending card).
    /// Unknown-outcome hold cards cannot be superseded and must be explicitly reconciled.
    pub fn supersede(
        &mut self,
        reason: impl Into<String>,
        resolved_by: DecisionActor,
    ) -> Result<(), DecisionError> {
        self.apply_resolution(DecisionResolutionRecord {
            resolution: DecisionResolution::Superseded {
                reason: reason.into(),
            },
            resolved_by: Some(resolved_by),
        })
    }

    /// Expires a pending non-hold card without requiring an operator identity.
    /// Unknown-outcome hold cards cannot expire and must be explicitly reconciled.
    pub fn expire(&mut self) -> Result<(), DecisionError> {
        self.apply_resolution(DecisionResolutionRecord {
            resolution: DecisionResolution::Expired,
            resolved_by: None,
        })
    }

    /// Verifies at execution time that this card grants exact-plan approval for the exact
    /// `expected_org_id`, `expected_product_id`, `expected_environment`, and `actual_plan_sha256`.
    pub fn verify_infra_plan_approval(
        &self,
        expected_org_id: &OrgId,
        expected_product_id: &ProductId,
        expected_environment: &TargetEnvironment,
        actual_plan_sha256: &Sha256Digest,
    ) -> Result<(), DecisionError> {
        let DecisionCardKind::InfraExactPlanApproval {
            target_environment,
            plan_sha256,
            ..
        } = &self.kind
        else {
            return Err(DecisionError::InfraApprovalRequired(self.id.clone()));
        };
        let Some(DecisionResolutionRecord {
            resolution:
                DecisionResolution::ExactPlanApproved {
                    approved_plan_sha256,
                    ..
                },
            resolved_by: Some(DecisionActor::Operator(_)),
        }) = &self.resolution
        else {
            return Err(DecisionError::InfraApprovalRequired(self.id.clone()));
        };
        if &self.org_id != expected_org_id {
            return Err(DecisionError::OrgMismatch {
                expected: expected_org_id.clone(),
                actual: self.org_id.clone(),
            });
        }
        if &self.product_id != expected_product_id {
            return Err(DecisionError::ProductMismatch {
                expected: expected_product_id.clone(),
                actual: self.product_id.clone(),
            });
        }
        if target_environment != expected_environment {
            return Err(DecisionError::EnvironmentMismatch {
                expected: expected_environment.clone(),
                actual: target_environment.clone(),
            });
        }
        if approved_plan_sha256 != plan_sha256 || approved_plan_sha256 != actual_plan_sha256 {
            return Err(DecisionError::PlanShaMismatch {
                expected: plan_sha256.clone(),
                actual: actual_plan_sha256.clone(),
            });
        }
        Ok(())
    }

    fn apply_resolution(&mut self, record: DecisionResolutionRecord) -> Result<(), DecisionError> {
        if self.resolution.is_some() {
            return Err(DecisionError::AlreadyResolved(self.id.clone()));
        }
        self.validate_resolution_record(&record)?;
        self.resolution = Some(record);
        Ok(())
    }

    fn validate_resolution_record(
        &self,
        record: &DecisionResolutionRecord,
    ) -> Result<(), DecisionError> {
        if let Some(ref actor) = record.resolved_by {
            actor.validate()?;
        }

        match &record.resolution {
            DecisionResolution::Expired => {
                if self.kind.is_unknown_outcome_hold() || record.resolved_by.is_some() {
                    return Err(DecisionError::IncompatibleResolution);
                }
                return Ok(());
            }
            DecisionResolution::Superseded { reason } => {
                if self.kind.is_unknown_outcome_hold() {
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
                        if let Some(ref req) = self.requested_by
                            && req.as_str().eq_ignore_ascii_case(op.as_str())
                        {
                            return Err(DecisionError::SelfResolutionForbidden {
                                card_id: self.id.clone(),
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

        match (&self.kind, &record.resolution) {
            (
                DecisionCardKind::ClarificationQuestion { .. },
                DecisionResolution::Answered { answer },
            ) => {
                validate_non_empty("clarification answer", answer)?;
                Ok(())
            }
            (
                DecisionCardKind::PlanActionApproval { .. },
                DecisionResolution::Approved { note },
            ) => {
                validate_optional_non_empty("approval note", note.as_deref())?;
                Ok(())
            }
            (
                DecisionCardKind::PlanActionApproval { .. },
                DecisionResolution::Rejected { reason },
            ) => {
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
}

fn validate_non_empty(field: &'static str, value: &str) -> Result<(), DecisionError> {
    if value.trim().is_empty() {
        return Err(DecisionError::EmptyField { field });
    }
    Ok(())
}

fn validate_optional_non_empty(
    field: &'static str,
    value: Option<&str>,
) -> Result<(), DecisionError> {
    if let Some(text) = value {
        validate_non_empty(field, text)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_ids() -> (DecisionCardId, OrgId, ProductId) {
        (
            DecisionCardId::new("card_1").unwrap(),
            OrgId::new("org_1").unwrap(),
            ProductId::new("prod_1").unwrap(),
        )
    }

    #[test]
    fn infra_exact_plan_approval_enforces_product_environment_and_sha_binding() {
        let (id, org, prod) = base_ids();
        let other_org = OrgId::new("org_other").unwrap();
        let other_proj = ProductId::new("prod_other").unwrap();
        let expected_sha = Sha256Digest::parse("a".repeat(64)).unwrap();
        let wrong_sha = Sha256Digest::parse("b".repeat(64)).unwrap();

        // Plain PlanActionApproval refuses ModifyInfrastructure.
        assert_eq!(
            DecisionCard::new(
                DecisionCardId::new("card_bypass").unwrap(),
                org.clone(),
                prod.clone(),
                "Attempt plain infra approval",
                DecisionCardKind::PlanActionApproval {
                    summary: "apply terraform".into(),
                    action: ActionType::ModifyInfrastructure,
                    target_environment: Some(TargetEnvironment::staging()),
                    repository: None,
                },
            ),
            Err(DecisionError::ExactPlanApprovalRequired(
                ActionType::ModifyInfrastructure
            ))
        );

        let mut card = DecisionCard::new(
            id.clone(),
            org.clone(),
            prod.clone(),
            "Apply staging network plan",
            DecisionCardKind::InfraExactPlanApproval {
                summary: "Add private subnet route table".into(),
                target_environment: TargetEnvironment::staging(),
                plan_sha256: expected_sha.clone(),
                artifact_ref: Some("artifacts/plans/plan-1.json".into()),
            },
        )
        .unwrap()
        .with_context(None, None, Some(AgentId::new("agent_infra").unwrap()))
        .unwrap();

        // Pending card cannot pass execution-time verification.
        assert_eq!(
            card.verify_infra_plan_approval(
                &org,
                &prod,
                &TargetEnvironment::staging(),
                &expected_sha
            ),
            Err(DecisionError::InfraApprovalRequired(id.clone()))
        );

        // Approving with mismatched SHA fails closed.
        assert_eq!(
            card.approve_infra_exact_plan(wrong_sha.clone(), None, "owner"),
            Err(DecisionError::PlanShaMismatch {
                expected: expected_sha.clone(),
                actual: wrong_sha.clone(),
            })
        );
        assert!(card.is_pending());

        // Whitespace-only optional note is rejected.
        assert_eq!(
            card.approve_infra_exact_plan(expected_sha.clone(), Some("   ".into()), "owner"),
            Err(DecisionError::EmptyField {
                field: "approval note"
            })
        );

        // Requester self-approval is rejected.
        assert_eq!(
            card.approve_infra_exact_plan(expected_sha.clone(), None, "agent_infra"),
            Err(DecisionError::SelfResolutionForbidden {
                card_id: id.clone(),
                actor: "agent_infra".to_string(),
            })
        );

        // Plain plan approval is incompatible with infra exact-plan cards.
        assert_eq!(
            card.approve_plan_action(None, "owner"),
            Err(DecisionError::IncompatibleResolution)
        );

        // Approving with exact SHA succeeds.
        card.approve_infra_exact_plan(expected_sha.clone(), Some("LGTM".into()), "owner")
            .unwrap();
        assert!(!card.is_pending());

        // Execution-time check succeeds only for matching org, product, environment, AND exact SHA.
        card.verify_infra_plan_approval(&org, &prod, &TargetEnvironment::staging(), &expected_sha)
            .expect("exact org + product + env + sha passes");
        assert_eq!(
            card.verify_infra_plan_approval(
                &other_org,
                &prod,
                &TargetEnvironment::staging(),
                &expected_sha
            ),
            Err(DecisionError::OrgMismatch {
                expected: other_org,
                actual: org.clone(),
            })
        );
        assert_eq!(
            card.verify_infra_plan_approval(
                &org,
                &prod,
                &TargetEnvironment::production(),
                &expected_sha
            ),
            Err(DecisionError::EnvironmentMismatch {
                expected: TargetEnvironment::production(),
                actual: TargetEnvironment::staging(),
            })
        );
        assert_eq!(
            card.verify_infra_plan_approval(
                &org,
                &other_proj,
                &TargetEnvironment::staging(),
                &expected_sha
            ),
            Err(DecisionError::ProductMismatch {
                expected: other_proj,
                actual: prod.clone(),
            })
        );
        assert_eq!(
            card.verify_infra_plan_approval(&org, &prod, &TargetEnvironment::staging(), &wrong_sha),
            Err(DecisionError::PlanShaMismatch {
                expected: expected_sha,
                actual: wrong_sha,
            })
        );

        // Once resolved, card is immutable (including context metadata).
        assert_eq!(
            card.reject("too late", "owner"),
            Err(DecisionError::AlreadyResolved(id.clone()))
        );
        assert_eq!(
            card.with_context(None, None, Some(AgentId::new("owner").unwrap())),
            Err(DecisionError::AlreadyResolved(id))
        );
    }

    #[test]
    fn clarification_plan_and_unknown_hold_cards_enforce_kind_specific_resolutions() {
        let (id, org, prod) = base_ids();

        // Clarification card
        let mut clar = DecisionCard::new(
            id.clone(),
            org.clone(),
            prod.clone(),
            "Choose API pagination style",
            DecisionCardKind::ClarificationQuestion {
                question: "Cursor or offset pagination?".into(),
                options: vec!["cursor".into(), "offset".into()],
            },
        )
        .unwrap();
        assert_eq!(
            clar.approve_plan_action(None, "owner"),
            Err(DecisionError::IncompatibleResolution)
        );
        clar.answer_clarification("cursor", "owner").unwrap();

        // Plan/action approval card
        let mut plan = DecisionCard::new(
            DecisionCardId::new("card_2").unwrap(),
            org.clone(),
            prod.clone(),
            "Deploy staging build",
            DecisionCardKind::PlanActionApproval {
                summary: "Deploy commit abc123 to staging".into(),
                action: ActionType::DeployStaging,
                target_environment: Some(TargetEnvironment::staging()),
                repository: Some(RepoIdentifier::parse("acme/dispatch").unwrap()),
            },
        )
        .unwrap();
        plan.approve_plan_action(Some("approved".into()), "owner")
            .unwrap();

        // Unknown-outcome hold requires execution_id and HoldReconciled resolution (cannot
        // reject, expire, or supersede).
        assert_eq!(
            DecisionCard::new(
                DecisionCardId::new("card_bad").unwrap(),
                org.clone(),
                prod.clone(),
                "Hold without exec id",
                DecisionCardKind::EscalationHoldResolution {
                    execution_id: None,
                    reason: "Lost heartbeat".into(),
                    is_unknown_outcome_hold: true,
                },
            ),
            Err(DecisionError::MissingExecutionIdForHold)
        );

        let mut hold = DecisionCard::new(
            DecisionCardId::new("card_3").unwrap(),
            org,
            prod,
            "Reconcile lost worker execution",
            DecisionCardKind::EscalationHoldResolution {
                execution_id: Some(ExecutionId::new("run_9").unwrap()),
                reason: "Worker disconnected mid-run".into(),
                is_unknown_outcome_hold: true,
            },
        )
        .unwrap();
        assert_eq!(
            hold.reject("cannot blindly reject unknown hold", "owner"),
            Err(DecisionError::IncompatibleResolution)
        );
        assert_eq!(hold.expire(), Err(DecisionError::IncompatibleResolution));
        assert_eq!(
            hold.supersede(
                "new card",
                DecisionActor::operator("owner").expect("operator")
            ),
            Err(DecisionError::IncompatibleResolution)
        );
        hold.reconcile_unknown_hold(
            TerminalOutcome::Cancelled,
            "confirmed remote process terminated",
            "owner",
        )
        .unwrap();
    }

    #[test]
    fn deserialization_rejects_mismatched_sha_agent_approvals_and_roundtrips_clean_json() {
        let bad_sha_json = format!(
            r#"{{
                "id": "card_x",
                "org_id": "org_1",
                "product_id": "prod_1",
                "title": "Apply infra",
                "kind": {{
                    "kind": "infra_exact_plan_approval",
                    "summary": "apply",
                    "target_environment": {{"name": "production", "tier": "production"}},
                    "plan_sha256": "{}"
                }},
                "resolution": {{
                    "kind": "exact_plan_approved",
                    "approved_plan_sha256": "{}",
                    "resolved_by": {{"actor_kind": "operator", "id": "owner"}}
                }}
            }}"#,
            "a".repeat(64),
            "b".repeat(64)
        );
        assert!(serde_json::from_str::<DecisionCard>(&bad_sha_json).is_err());

        // Agent actor cannot approve an infra plan via deserialization either.
        let agent_approved_json = format!(
            r#"{{
                "id": "card_y",
                "org_id": "org_1",
                "product_id": "prod_1",
                "title": "Apply infra",
                "kind": {{
                    "kind": "infra_exact_plan_approval",
                    "summary": "apply",
                    "target_environment": {{"name": "production", "tier": "production"}},
                    "plan_sha256": "{0}"
                }},
                "resolution": {{
                    "kind": "exact_plan_approved",
                    "approved_plan_sha256": "{0}",
                    "resolved_by": {{"actor_kind": "agent", "id": "agent_1"}}
                }}
            }}"#,
            "a".repeat(64)
        );
        assert!(serde_json::from_str::<DecisionCard>(&agent_approved_json).is_err());

        // Whitespace-padded operator ID matching requested_by is normalized and rejected on deserialize.
        let padded_self_json = format!(
            r#"{{
                "id": "card_z",
                "org_id": "org_1",
                "product_id": "prod_1",
                "requested_by": "agent_infra",
                "title": "Apply infra",
                "kind": {{
                    "kind": "infra_exact_plan_approval",
                    "summary": "apply",
                    "target_environment": {{"name": "staging", "tier": "staging"}},
                    "plan_sha256": "{0}"
                }},
                "resolution": {{
                    "kind": "exact_plan_approved",
                    "approved_plan_sha256": "{0}",
                    "resolved_by": {{"actor_kind": "operator", "id": "  agent_infra  "}}
                }}
            }}"#,
            "a".repeat(64)
        );
        assert!(serde_json::from_str::<DecisionCard>(&padded_self_json).is_err());

        // PlanActionApproval enforces required targets AND deploy-environment compatibility.
        let (id, org, prod) = base_ids();
        assert_eq!(
            DecisionCard::new(
                id.clone(),
                org.clone(),
                prod.clone(),
                "Deploy without env",
                DecisionCardKind::PlanActionApproval {
                    summary: "deploy".into(),
                    action: ActionType::DeployProduction,
                    target_environment: None,
                    repository: None,
                },
            ),
            Err(DecisionError::MissingApprovalTarget {
                action: ActionType::DeployProduction,
                target: "target_environment",
            })
        );
        assert_eq!(
            DecisionCard::new(
                id.clone(),
                org.clone(),
                prod.clone(),
                "Staging deploy to prod",
                DecisionCardKind::PlanActionApproval {
                    summary: "deploy".into(),
                    action: ActionType::DeployStaging,
                    target_environment: Some(TargetEnvironment::production()),
                    repository: None,
                },
            ),
            Err(DecisionError::ActionEnvironmentMismatch {
                action: ActionType::DeployStaging,
                environment: TargetEnvironment::production(),
            })
        );
        assert_eq!(
            DecisionCard::new(
                id.clone(),
                org.clone(),
                prod.clone(),
                "Prod deploy to staging",
                DecisionCardKind::PlanActionApproval {
                    summary: "deploy".into(),
                    action: ActionType::DeployProduction,
                    target_environment: Some(TargetEnvironment::staging()),
                    repository: None,
                },
            ),
            Err(DecisionError::ActionEnvironmentMismatch {
                action: ActionType::DeployProduction,
                environment: TargetEnvironment::staging(),
            })
        );

        // Explicit EnvironmentTier governs non-standard names like `prd-us-east` or `live`.
        let live_prod =
            TargetEnvironment::new("live", crate::policy::EnvironmentTier::Production).unwrap();
        assert_eq!(
            DecisionCard::new(
                id.clone(),
                org.clone(),
                prod.clone(),
                "Staging deploy to live production tier",
                DecisionCardKind::PlanActionApproval {
                    summary: "deploy".into(),
                    action: ActionType::DeployStaging,
                    target_environment: Some(live_prod.clone()),
                    repository: None,
                },
            ),
            Err(DecisionError::ActionEnvironmentMismatch {
                action: ActionType::DeployStaging,
                environment: live_prod,
            })
        );

        // Legacy bare-string target_environment fails closed on deserialization.
        let bare_env_json = format!(
            r#"{{
                "id": "card_bare_env",
                "org_id": "org_1",
                "product_id": "prod_1",
                "title": "Apply infra",
                "kind": {{
                    "kind": "infra_exact_plan_approval",
                    "summary": "apply",
                    "target_environment": "production",
                    "plan_sha256": "{}"
                }}
            }}"#,
            "a".repeat(64)
        );
        assert!(serde_json::from_str::<DecisionCard>(&bare_env_json).is_err());

        // Valid infra card round-trips cleanly with flat resolution JSON.
        let (id, org, prod) = base_ids();
        let sha = Sha256Digest::parse("c".repeat(64)).unwrap();
        let mut card = DecisionCard::new(
            id,
            org,
            prod,
            "Apply prod plan",
            DecisionCardKind::InfraExactPlanApproval {
                summary: "Rotate TLS cert".into(),
                target_environment: TargetEnvironment::production(),
                plan_sha256: sha.clone(),
                artifact_ref: None,
            },
        )
        .unwrap();
        card.approve_infra_exact_plan(sha, None, "owner").unwrap();
        let serialized = serde_json::to_string(&card).expect("serialize card");
        assert!(serialized.contains(r#""kind":"exact_plan_approved""#));
        let roundtripped: DecisionCard = serde_json::from_str(&serialized).expect("roundtrip card");
        assert_eq!(roundtripped, card);

        // Case-insensitive self-resolution bypass must be rejected.
        let (id2, org2, proj2) = base_ids();
        let sha2 = Sha256Digest::parse("d".repeat(64)).unwrap();
        let mut self_card = DecisionCard::new(
            id2.clone(),
            org2,
            proj2,
            "Apply prod plan",
            DecisionCardKind::InfraExactPlanApproval {
                summary: "Rotate cert".into(),
                target_environment: TargetEnvironment::production(),
                plan_sha256: sha2.clone(),
                artifact_ref: None,
            },
        )
        .unwrap()
        .with_context(None, None, Some(AgentId::new("agent_infra").unwrap()))
        .unwrap();
        assert_eq!(
            self_card.approve_infra_exact_plan(sha2, None, "AGENT_INFRA"),
            Err(DecisionError::SelfResolutionForbidden {
                card_id: id2,
                actor: "AGENT_INFRA".to_string(),
            })
        );

        // OperatorId trims whitespace on construction and rejects control/non-ASCII/format chars.
        let op = DecisionActor::operator("  alice  ").unwrap();
        assert_eq!(op.as_str(), "alice");
        let op_json = serde_json::to_string(&op).unwrap();
        assert_eq!(serde_json::from_str::<DecisionActor>(&op_json).unwrap(), op);
        for bad_op in [
            "alice\n",
            "agent_infra\u{200b}",
            "\u{feff}agent_infra",
            "agent\u{202e}infra",
            "alice bob",
        ] {
            assert_eq!(
                DecisionActor::operator(bad_op),
                Err(DecisionError::InvalidOperatorId),
                "expected operator {bad_op:?} to be rejected"
            );
        }

        // Expired resolution carrying `resolved_by` must be rejected on deserialization.
        let expired_with_actor = r#"{
            "id": "card_exp",
            "org_id": "org_1",
            "product_id": "prod_1",
            "title": "Clarify",
            "kind": { "kind": "clarification_question", "question": "Which branch?" },
            "resolution": {
                "kind": "expired",
                "resolved_by": { "actor_kind": "operator", "id": "owner" }
            }
        }"#;
        assert!(serde_json::from_str::<DecisionCard>(expired_with_actor).is_err());
    }
}
