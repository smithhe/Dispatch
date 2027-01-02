//! Ticket and nested subtask policy scopes with ancestor chain narrowing validation.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::ids::{OrgId, ProductId, ProjectId, TicketId};

use super::error::PolicyError;
use super::narrowing::validate_org_and_scope_narrowing;
use super::project::ProjectScope;
use super::scope::PolicyScope;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSubtaskScope {
    org_id: OrgId,
    ticket_id: TicketId,
    project_id: ProjectId,
    product_id: ProductId,
    ancestor_ticket_ids: Vec<TicketId>,
    scope: PolicyScope,
}

/// Policy scope derived for a ticket/subtask under a [`ProjectScope`] or parent [`SubtaskScope`].
///
/// Invariant: decomposing work into subtasks preserves organization/product/project binding and may
/// narrow or preserve scope, never widen it. Nested subtasks retain their full
/// `ancestor_ticket_ids` chain (ordered from immediate parent up to the top-level subtask). When
/// restoring persisted subtasks, callers should use [`Self::validate_restored`] /
/// [`Self::validate_chain`] with the authoritative persisted parent chain rather than trusting
/// `ancestor_ticket_ids` in isolation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(try_from = "RawSubtaskScope")]
pub struct SubtaskScope {
    org_id: OrgId,
    ticket_id: TicketId,
    project_id: ProjectId,
    product_id: ProductId,
    ancestor_ticket_ids: Vec<TicketId>,
    scope: PolicyScope,
}

impl TryFrom<RawSubtaskScope> for SubtaskScope {
    type Error = PolicyError;

    fn try_from(raw: RawSubtaskScope) -> Result<Self, Self::Error> {
        let mut seen = BTreeSet::new();
        seen.insert(&raw.ticket_id);
        for ancestor in &raw.ancestor_ticket_ids {
            if !seen.insert(ancestor) {
                return Err(PolicyError::SelfParentSubtask(raw.ticket_id));
            }
        }
        Ok(Self {
            org_id: raw.org_id,
            ticket_id: raw.ticket_id,
            project_id: raw.project_id,
            product_id: raw.product_id,
            ancestor_ticket_ids: raw.ancestor_ticket_ids,
            scope: raw.scope,
        })
    }
}

impl SubtaskScope {
    /// Derives a validated top-level subtask scope that narrows (or matches) `project.scope()`.
    pub fn derive(
        ticket_id: TicketId,
        project: &ProjectScope,
        requested: PolicyScope,
    ) -> Result<Self, PolicyError> {
        requested.validate_narrowing(&project.scope)?;
        Ok(Self {
            org_id: project.org_id.clone(),
            ticket_id,
            project_id: project.project_id.clone(),
            product_id: project.product_id.clone(),
            ancestor_ticket_ids: Vec::new(),
            scope: requested,
        })
    }

    /// Derives a nested child subtask scope from this subtask, preventing widening at any depth
    /// and recording the complete ancestor chain (`[self.ticket_id, ..self.ancestor_ticket_ids]`).
    pub fn narrow_child(
        &self,
        child_ticket_id: TicketId,
        requested: PolicyScope,
    ) -> Result<Self, PolicyError> {
        if child_ticket_id == self.ticket_id || self.ancestor_ticket_ids.contains(&child_ticket_id)
        {
            return Err(PolicyError::SelfParentSubtask(child_ticket_id));
        }
        requested.validate_narrowing(&self.scope)?;
        let mut ancestor_ticket_ids = Vec::with_capacity(self.ancestor_ticket_ids.len() + 1);
        ancestor_ticket_ids.push(self.ticket_id.clone());
        ancestor_ticket_ids.extend(self.ancestor_ticket_ids.iter().cloned());
        Ok(Self {
            org_id: self.org_id.clone(),
            ticket_id: child_ticket_id,
            project_id: self.project_id.clone(),
            product_id: self.product_id.clone(),
            ancestor_ticket_ids,
            scope: requested,
        })
    }

    /// Re-validates a top-level (non-nested) subtask scope against its parent project scope.
    ///
    /// Nested subtasks with `parent_ticket_id().is_some()` are rejected here so callers cannot
    /// skip immediate-parent narrowing validation; use [`Self::validate_against_parent`],
    /// [`Self::validate_against_parent_and_project`], or [`Self::validate_chain`].
    pub fn validate_against_project(&self, project: &ProjectScope) -> Result<(), PolicyError> {
        if let Some(parent_ticket_id) = self.parent_ticket_id() {
            return Err(PolicyError::RequiresParentSubtaskValidation {
                ticket_id: self.ticket_id.clone(),
                parent_ticket_id: parent_ticket_id.clone(),
            });
        }
        self.validate_project_binding(project)
    }

    /// Re-validates a nested subtask scope against its immediate parent [`SubtaskScope`].
    pub fn validate_against_parent(&self, parent: &SubtaskScope) -> Result<(), PolicyError> {
        if self.org_id == parent.org_id {
            if self.product_id != parent.product_id {
                return Err(PolicyError::ProductMismatch {
                    expected: parent.product_id.clone(),
                    actual: self.product_id.clone(),
                });
            }
            if self.project_id != parent.project_id {
                return Err(PolicyError::ProjectMismatch {
                    expected: parent.project_id.clone(),
                    actual: self.project_id.clone(),
                });
            }
            let mut expected_ancestors = Vec::with_capacity(parent.ancestor_ticket_ids.len() + 1);
            expected_ancestors.push(parent.ticket_id.clone());
            expected_ancestors.extend(parent.ancestor_ticket_ids.iter().cloned());
            if self.ancestor_ticket_ids != expected_ancestors {
                return Err(PolicyError::ParentSubtaskMismatch {
                    ticket_id: self.ticket_id.clone(),
                    expected: Some(parent.ticket_id.clone()),
                    actual: self.parent_ticket_id().cloned(),
                });
            }
        }
        validate_org_and_scope_narrowing(&self.org_id, &parent.org_id, &self.scope, &parent.scope)
    }

    /// Re-validates a direct child subtask against both its top-level parent subtask and root project.
    ///
    /// For multi-level nesting (depth >= 2), use [`Self::validate_chain`] so every ancestor edge
    /// up to `project` is verified.
    pub fn validate_against_parent_and_project(
        &self,
        parent: &SubtaskScope,
        project: &ProjectScope,
    ) -> Result<(), PolicyError> {
        self.validate_against_parent(parent)?;
        parent.validate_against_project(project)?;
        self.validate_project_binding(project)
    }

    /// Re-validates a restored subtask against its authoritative persisted ancestor chain
    /// (ordered from immediate parent up to the top-level subtask; pass `&[]` only when the
    /// authoritative ticket hierarchy confirms this ticket is top-level) and root [`ProjectScope`].
    ///
    /// Fails closed if a persisted payload tampered with `ancestor_ticket_ids` (including trying
    /// to clear `ancestor_ticket_ids` to `[]` for a nested ticket).
    pub fn validate_restored(
        &self,
        authoritative_ancestors: &[&SubtaskScope],
        project: &ProjectScope,
    ) -> Result<(), PolicyError> {
        self.validate_chain(authoritative_ancestors, project)
    }

    /// Re-validates a nested subtask across its full ancestor chain (ordered from immediate parent
    /// up to the top-level subtask) and root [`ProjectScope`], verifying narrowing on every edge.
    pub fn validate_chain(
        &self,
        ancestors: &[&SubtaskScope],
        project: &ProjectScope,
    ) -> Result<(), PolicyError> {
        if ancestors.is_empty() {
            return self.validate_against_project(project);
        }
        let mut current = self;
        for &parent in ancestors {
            current.validate_against_parent(parent)?;
            current = parent;
        }
        current.validate_against_project(project)
    }

    fn validate_project_binding(&self, project: &ProjectScope) -> Result<(), PolicyError> {
        if self.org_id == project.org_id {
            if self.product_id != project.product_id {
                return Err(PolicyError::ProductMismatch {
                    expected: project.product_id.clone(),
                    actual: self.product_id.clone(),
                });
            }
            if self.project_id != project.project_id {
                return Err(PolicyError::ProjectMismatch {
                    expected: project.project_id.clone(),
                    actual: self.project_id.clone(),
                });
            }
        }
        validate_org_and_scope_narrowing(&self.org_id, &project.org_id, &self.scope, &project.scope)
    }

    pub fn org_id(&self) -> &OrgId {
        &self.org_id
    }

    pub fn ticket_id(&self) -> &TicketId {
        &self.ticket_id
    }

    pub fn parent_ticket_id(&self) -> Option<&TicketId> {
        self.ancestor_ticket_ids.first()
    }

    /// Returns the full ancestor ticket chain ordered from immediate parent up to the root subtask.
    pub fn ancestor_ticket_ids(&self) -> &[TicketId] {
        &self.ancestor_ticket_ids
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
