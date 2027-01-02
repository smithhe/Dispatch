//! Ticket and project bindings, ancestry validation, and stop propagation on new links.

use std::collections::BTreeSet;

use crate::domain::StopScope;
use crate::ids::{OrgId, ProjectId, TicketId};

use super::control::StopReport;
use super::error::ExecutionError;
use super::locks::ExecutionLocks;

impl ExecutionLocks {
    /// Registers the authoritative `ticket_id -> project_id` mapping ahead of dispatch so a ticket
    /// cannot be routed under a different `project_id` to bypass `Stop Project`.
    pub fn bind_ticket_to_project(
        &mut self,
        ticket_id: TicketId,
        project_id: ProjectId,
    ) -> Result<(), ExecutionError> {
        let project_org = self.project_orgs.get(&project_id);
        if let (Some(project_org), Some(ticket_org)) =
            (project_org, self.resolved_ticket_org(&ticket_id))
            && project_org != ticket_org
        {
            return Err(ExecutionError::TicketOrgMismatch {
                ticket_id,
                expected_org_id: ticket_org.clone(),
                actual_org_id: project_org.clone(),
            });
        }
        self.validate_binding_against_stopped_trees(&project_id, project_org, &[&ticket_id])?;
        if let Some(existing) = self.ticket_projects.get(&ticket_id) {
            if existing != &project_id {
                return Err(ExecutionError::TicketProjectMismatch {
                    ticket_id,
                    expected_project_id: existing.clone(),
                    actual_project_id: project_id,
                });
            }
            if let Some(project_org) = self.project_orgs.get(&project_id).cloned() {
                self.ticket_orgs.entry(ticket_id).or_insert(project_org);
            }
            return Ok(());
        }
        if let Some(project_org) = self.project_orgs.get(&project_id).cloned() {
            self.ticket_orgs
                .entry(ticket_id.clone())
                .or_insert(project_org);
        }
        self.ticket_projects.insert(ticket_id, project_id);
        Ok(())
    }

    /// Registers the authoritative ticket ancestry chain (`ticket_id -> ancestor_ticket_ids[0] -> ...`)
    /// bound to `project_id`, validating project bindings, parent consistency, and acyclicity.
    ///
    /// If any ticket in the newly linked chain (or any of its existing ancestors) is already stopped,
    /// active runs in the newly linked descendant subtree are immediately transitioned to `Cancelling`
    /// and reported in the returned [`StopReport`].
    pub fn bind_ticket_hierarchy(
        &mut self,
        project_id: ProjectId,
        ticket_id: TicketId,
        ancestor_ticket_ids: Vec<TicketId>,
    ) -> Result<StopReport, ExecutionError> {
        self.validate_hierarchy(&project_id, None, &ticket_id, &ancestor_ticket_ids)?;
        Ok(self.commit_validated_hierarchy(&project_id, &ticket_id, &ancestor_ticket_ids))
    }

    fn validate_binding_against_stopped_trees(
        &self,
        project_id: &ProjectId,
        binding_org: Option<&OrgId>,
        chain: &[&TicketId],
    ) -> Result<(), ExecutionError> {
        let effective_org = binding_org.or_else(|| self.project_orgs.get(project_id));

        for (idx, &ticket) in chain.iter().enumerate() {
            for (root, descendants) in &self.stopped_ticket_trees {
                if !descendants.contains(ticket) {
                    continue;
                }
                if let (Some(r_org), Some(b_org)) = (self.resolved_ticket_org(root), effective_org)
                    && r_org != b_org
                {
                    return Err(ExecutionError::TicketOrgMismatch {
                        ticket_id: ticket.clone(),
                        expected_org_id: r_org.clone(),
                        actual_org_id: b_org.clone(),
                    });
                }
                if let Some(r_project) = self.ticket_projects.get(root)
                    && r_project != project_id
                {
                    return Err(ExecutionError::TicketProjectMismatch {
                        ticket_id: ticket.clone(),
                        expected_project_id: r_project.clone(),
                        actual_project_id: project_id.clone(),
                    });
                }
                // If `chain` assigns an explicit parent to `ticket`, that parent chain must
                // pass through `root` so durable `ticket_parents` writes always preserve
                // `has_recorded_ancestor(ticket, root)` without relying on ephemeral
                // `stopped_ticket_trees` memberships.
                if idx + 1 < chain.len() && !chain[idx + 1..].contains(&root) {
                    return Err(ExecutionError::InvalidTreeDescendant {
                        root_ticket_id: root.clone(),
                        ticket_id: ticket.clone(),
                    });
                }
            }
        }

        // Only multi-element chains introduce new edges that could invert a stored descendant
        // of `root` into an ancestor of `root` or assert a stopped descendant as a terminal root.
        if chain.len() > 1 {
            for (root, descendants) in &self.stopped_ticket_trees {
                let reachable = self.combined_ancestors(root, chain);
                for desc in descendants {
                    if reachable.contains(desc) {
                        return Err(ExecutionError::InvalidTreeDescendant {
                            root_ticket_id: root.clone(),
                            ticket_id: desc.clone(),
                        });
                    }
                }
            }

            if let Some(&terminal) = chain.last() {
                for (root, descendants) in &self.stopped_ticket_trees {
                    if descendants.contains(terminal) {
                        return Err(ExecutionError::InvalidTreeDescendant {
                            root_ticket_id: root.clone(),
                            ticket_id: terminal.clone(),
                        });
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn validate_hierarchy(
        &self,
        project_id: &ProjectId,
        explicit_org: Option<&OrgId>,
        ticket_id: &TicketId,
        ancestor_ticket_ids: &[TicketId],
    ) -> Result<(), ExecutionError> {
        // Reject self-references and duplicate ancestors.
        let mut seen = BTreeSet::new();
        seen.insert(ticket_id);
        for ancestor in ancestor_ticket_ids {
            if !seen.insert(ancestor) {
                return Err(ExecutionError::InvalidAncestorChain(ticket_id.clone()));
            }
        }

        // Validate organization binding consistency across project and every ticket in the chain.
        let mut chain_org = explicit_org.or_else(|| self.project_orgs.get(project_id));
        for ticket in std::iter::once(ticket_id).chain(ancestor_ticket_ids.iter()) {
            if let Some(ticket_org) = self.resolved_ticket_org(ticket) {
                if let Some(expected_org) = chain_org {
                    if ticket_org != expected_org {
                        return Err(ExecutionError::TicketOrgMismatch {
                            ticket_id: ticket.clone(),
                            expected_org_id: ticket_org.clone(),
                            actual_org_id: expected_org.clone(),
                        });
                    }
                } else {
                    chain_org = Some(ticket_org);
                }
            }
        }

        // Validate project binding for the ticket and every ticket in its ancestor chain.
        for ticket in std::iter::once(ticket_id).chain(ancestor_ticket_ids.iter()) {
            if let Some(bound_project) = self.ticket_projects.get(ticket)
                && bound_project != project_id
            {
                return Err(ExecutionError::TicketProjectMismatch {
                    ticket_id: ticket.clone(),
                    expected_project_id: bound_project.clone(),
                    actual_project_id: project_id.clone(),
                });
            }
        }

        // Validate every edge in the supplied ancestry chain against `ticket_parents`, reject
        // cycles via an explicit upward walk, and require the terminal ticket (asserted root)
        // to have no existing parent so truncated chains cannot diverge from recorded hierarchy
        // while previously terminal tickets can still learn a newly observed parent edge.
        let mut child_cursor = ticket_id;
        for ancestor in ancestor_ticket_ids {
            if let Some(existing_parent) = self.ticket_parents.get(child_cursor)
                && existing_parent != ancestor
            {
                return Err(ExecutionError::TicketParentMismatch {
                    ticket_id: child_cursor.clone(),
                    expected_parent_id: existing_parent.clone(),
                    actual_parent_id: Some(ancestor.clone()),
                });
            }
            if self.has_recorded_ancestor(ancestor, child_cursor) {
                return Err(ExecutionError::TicketParentCycle {
                    ticket_id: child_cursor.clone(),
                    ancestor_ticket_id: ancestor.clone(),
                });
            }
            child_cursor = ancestor;
        }
        if let Some(existing_parent) = self.ticket_parents.get(child_cursor) {
            return Err(ExecutionError::TicketParentMismatch {
                ticket_id: child_cursor.clone(),
                expected_parent_id: existing_parent.clone(),
                actual_parent_id: None,
            });
        }

        let chain: Vec<&TicketId> = std::iter::once(ticket_id)
            .chain(ancestor_ticket_ids.iter())
            .collect();
        self.validate_binding_against_stopped_trees(project_id, chain_org, &chain)?;
        Ok(())
    }

    fn commit_validated_hierarchy(
        &mut self,
        project_id: &ProjectId,
        ticket_id: &TicketId,
        ancestor_ticket_ids: &[TicketId],
    ) -> StopReport {
        // Commit validated project bindings and parent edges, recording the child endpoints of
        // newly added parent edges so stop propagation targets only newly linked subtrees.
        let inferred_org = self.project_orgs.get(project_id).cloned().or_else(|| {
            std::iter::once(ticket_id)
                .chain(ancestor_ticket_ids.iter())
                .find_map(|ticket| self.resolved_ticket_org(ticket).cloned())
        });
        if let Some(ref org_id) = inferred_org {
            self.project_orgs
                .entry(project_id.clone())
                .or_insert_with(|| org_id.clone());
        }
        for ticket in std::iter::once(ticket_id).chain(ancestor_ticket_ids.iter()) {
            if let Some(ref org_id) = inferred_org {
                self.ticket_orgs
                    .entry(ticket.clone())
                    .or_insert_with(|| org_id.clone());
            }
            self.ticket_projects
                .entry(ticket.clone())
                .or_insert_with(|| project_id.clone());
        }
        let mut newly_added_children = BTreeSet::new();
        let mut child_cursor = ticket_id;
        for ancestor in ancestor_ticket_ids {
            if !self.ticket_parents.contains_key(child_cursor) {
                self.ticket_parents
                    .insert(child_cursor.clone(), ancestor.clone());
                newly_added_children.insert(child_cursor.clone());
            }
            child_cursor = ancestor;
        }

        // Walk top-down from the terminal root: because the terminal ticket has no parent in
        // `ticket_parents`, every ancestor of every ticket in the chain is already in `chain`.
        // Seed stop propagation only with newly linked child endpoints beneath a stopped ancestor
        // so unrelated pre-existing sibling branches under that ancestor are not re-reported.
        let chain: Vec<&TicketId> = std::iter::once(ticket_id)
            .chain(ancestor_ticket_ids.iter())
            .collect();
        let mut newly_stopped_roots = BTreeSet::new();
        let mut stopped_above = false;
        for &ticket in chain.iter().rev() {
            if stopped_above && newly_added_children.contains(ticket) {
                newly_stopped_roots.insert(ticket.clone());
            }
            if self.is_ticket_explicitly_stopped(ticket) {
                stopped_above = true;
            }
        }
        if newly_stopped_roots.is_empty() {
            StopReport {
                scope: StopScope::Ticket,
                transitioned_to_cancelling: Vec::new(),
                already_cancelling: Vec::new(),
                held_in_unknown: Vec::new(),
            }
        } else {
            self.propagate_ticket_stop_to_executions(newly_stopped_roots)
        }
    }
}
