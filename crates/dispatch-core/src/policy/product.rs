//! Product-level policy ceilings pairing scope boundaries with execution and project guardrails.

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::guardrails::{ExecutionGuardrails, ProjectGuardrails};
use crate::ids::{OrgId, ProductId};

use super::scope::PolicyScope;

/// Top-level policy ceiling configured for a product within an organization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ProductPolicy {
    pub org_id: OrgId,
    pub product_id: ProductId,
    pub scope: PolicyScope,
    #[serde(default)]
    pub execution_guardrails: ExecutionGuardrails,
    #[serde(default)]
    pub project_guardrails: ProjectGuardrails,
}

impl ProductPolicy {
    pub fn new(org_id: OrgId, product_id: ProductId, scope: PolicyScope) -> Self {
        Self {
            org_id,
            product_id,
            scope,
            execution_guardrails: ExecutionGuardrails::default(),
            project_guardrails: ProjectGuardrails::default(),
        }
    }
}
