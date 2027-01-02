//! Project-level policy scopes derived from and validated against a product policy ceiling.

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::ids::{OrgId, ProductId, ProjectId};

use super::error::PolicyError;
use super::narrowing::validate_org_and_scope_narrowing;
use super::product::ProductPolicy;
use super::scope::PolicyScope;

/// Policy scope derived for a project under a [`ProductPolicy`].
///
/// Invariant: a project's scope must always belong to the same organization and product and be a
/// subset of (or equal to) its parent product's scope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ProjectScope {
    pub(super) org_id: OrgId,
    pub(super) project_id: ProjectId,
    pub(super) product_id: ProductId,
    pub(super) scope: PolicyScope,
}

impl ProjectScope {
    /// Derives a validated project scope that narrows (or matches) `product.scope`.
    pub fn derive(
        project_id: ProjectId,
        product: &ProductPolicy,
        requested: PolicyScope,
    ) -> Result<Self, PolicyError> {
        requested.validate_narrowing(&product.scope)?;
        Ok(Self {
            org_id: product.org_id.clone(),
            project_id,
            product_id: product.product_id.clone(),
            scope: requested,
        })
    }

    /// Re-validates this project scope against a product policy (e.g. after deserialization or policy edits).
    pub fn validate_against_product(&self, product: &ProductPolicy) -> Result<(), PolicyError> {
        if self.org_id == product.org_id && self.product_id != product.product_id {
            return Err(PolicyError::ProductMismatch {
                expected: product.product_id.clone(),
                actual: self.product_id.clone(),
            });
        }
        validate_org_and_scope_narrowing(&self.org_id, &product.org_id, &self.scope, &product.scope)
    }

    pub fn org_id(&self) -> &OrgId {
        &self.org_id
    }

    pub fn project_id(&self) -> &ProjectId {
        &self.project_id
    }

    pub fn product_id(&self) -> &ProductId {
        &self.product_id
    }

    pub fn scope(&self) -> &PolicyScope {
        &self.scope
    }
}
