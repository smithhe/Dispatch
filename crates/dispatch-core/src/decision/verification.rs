//! Execution-time verification of exact-plan infrastructure approvals.

use crate::ids::{OrgId, ProductId, Sha256Digest};
use crate::policy::TargetEnvironment;

use super::actor::DecisionActor;
use super::card::DecisionCard;
use super::error::DecisionError;
use super::kind::DecisionCardKind;
use super::resolution::{DecisionResolution, DecisionResolutionRecord};

impl DecisionCard {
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
}
