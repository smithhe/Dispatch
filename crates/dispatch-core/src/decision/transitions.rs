//! Operator and system resolution transitions on Decision Inbox cards.

use crate::domain::TerminalOutcome;
use crate::ids::Sha256Digest;

use super::actor::DecisionActor;
use super::card::DecisionCard;
use super::error::DecisionError;
use super::resolution::{DecisionResolution, DecisionResolutionRecord};

impl DecisionCard {
    /// Resolves a [`DecisionCardKind::ClarificationQuestion`](super::kind::DecisionCardKind::ClarificationQuestion) card with an operator answer.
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

    /// Approves a [`DecisionCardKind::PlanActionApproval`](super::kind::DecisionCardKind::PlanActionApproval) card as a human operator.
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

    /// Approves a [`DecisionCardKind::InfraExactPlanApproval`](super::kind::DecisionCardKind::InfraExactPlanApproval) card bound strictly to the exact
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
}
