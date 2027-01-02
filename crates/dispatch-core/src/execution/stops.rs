//! Stopping and resuming projects, tickets, and ticket trees.

use std::collections::BTreeSet;

use dispatch_kernels::domain::execution_locks as kernels;

use crate::domain::{ExecutionOutcome, StopScope};
use crate::ids::{ProjectId, TicketId};

use super::control::{StopControl, StopReport};
use super::error::ExecutionError;
use super::locks::ExecutionLocks;

impl ExecutionLocks {
    /// Activates `Stop Ticket` for `ticket_id` (and automatically blocks any existing or future
    /// descendant subtasks whose parent chain passes through `ticket_id`).
    pub fn stop_ticket(
        &mut self,
        ticket_id: TicketId,
        reason: impl Into<String>,
    ) -> Result<StopReport, ExecutionError> {
        self.stop_ticket_tree(ticket_id, std::iter::empty(), reason)
    }

    fn validate_tree_descendants(
        &self,
        root_ticket_id: &TicketId,
        descendants: &BTreeSet<TicketId>,
        is_resume: bool,
    ) -> Result<(), ExecutionError> {
        let root_org = self.resolved_ticket_org(root_ticket_id);
        let root_project = self.ticket_projects.get(root_ticket_id);
        let root_ancestors = self.combined_ancestors(root_ticket_id, &[]);

        for descendant in descendants {
            if descendant == root_ticket_id {
                continue;
            }
            // Non-empty tree descendant operations require `root_ticket_id` to already be bound
            // to a project so tree-stop memberships are always anchored to a validated project/org
            // boundary and cannot later diverge on resume or subsequent bindings.
            let Some(r_project) = root_project else {
                return Err(ExecutionError::InvalidTreeDescendant {
                    root_ticket_id: root_ticket_id.clone(),
                    ticket_id: descendant.clone(),
                });
            };
            // Reject cycles across the combined `ticket_parents` + `stopped_ticket_trees` graph.
            if root_ancestors.contains(descendant) {
                return Err(ExecutionError::InvalidTreeDescendant {
                    root_ticket_id: root_ticket_id.clone(),
                    ticket_id: descendant.clone(),
                });
            }
            if let Some(d_org) = self.resolved_ticket_org(descendant) {
                match root_org {
                    Some(r_org) if r_org != d_org => {
                        return Err(ExecutionError::TicketOrgMismatch {
                            ticket_id: descendant.clone(),
                            expected_org_id: d_org.clone(),
                            actual_org_id: r_org.clone(),
                        });
                    }
                    None => {
                        return Err(ExecutionError::InvalidTreeDescendant {
                            root_ticket_id: root_ticket_id.clone(),
                            ticket_id: descendant.clone(),
                        });
                    }
                    Some(_) => {}
                }
            }
            if let Some(d_project) = self.ticket_projects.get(descendant)
                && r_project != d_project
            {
                return Err(ExecutionError::TicketProjectMismatch {
                    ticket_id: descendant.clone(),
                    expected_project_id: d_project.clone(),
                    actual_project_id: r_project.clone(),
                });
            }
            if self.ticket_parents.contains_key(descendant)
                && !self.has_recorded_ancestor(descendant, root_ticket_id)
            {
                return Err(ExecutionError::InvalidTreeDescendant {
                    root_ticket_id: root_ticket_id.clone(),
                    ticket_id: descendant.clone(),
                });
            }

            // True iff `descendant` is durably beneath `root_ticket_id` or already owned by
            // `root_ticket_id` or an active tree-stop root durably beneath it
            // (`has_recorded_ancestor(x, x)` is `true`, so this includes `owner == root_ticket_id`).
            let descendant_in_root_subtree = self.has_recorded_ancestor(descendant, root_ticket_id)
                || self.stopped_ticket_trees.iter().any(|(owner, owned)| {
                    owned.contains(descendant) && self.has_recorded_ancestor(owner, root_ticket_id)
                });

            // Validate against every other active tree stop that already owns `descendant`:
            // enforce org/project compatibility and require durable, directional nested subtrees.
            for (other_root, other_descendants) in &self.stopped_ticket_trees {
                if other_root == root_ticket_id || !other_descendants.contains(descendant) {
                    continue;
                }
                if let Some(other_org) = self.resolved_ticket_org(other_root) {
                    match root_org {
                        Some(r_org) if r_org != other_org => {
                            return Err(ExecutionError::TicketOrgMismatch {
                                ticket_id: descendant.clone(),
                                expected_org_id: other_org.clone(),
                                actual_org_id: r_org.clone(),
                            });
                        }
                        None => {
                            return Err(ExecutionError::InvalidTreeDescendant {
                                root_ticket_id: root_ticket_id.clone(),
                                ticket_id: descendant.clone(),
                            });
                        }
                        Some(_) => {}
                    }
                }
                if let Some(other_project) = self.ticket_projects.get(other_root)
                    && r_project != other_project
                {
                    return Err(ExecutionError::TicketProjectMismatch {
                        ticket_id: descendant.clone(),
                        expected_project_id: other_project.clone(),
                        actual_project_id: r_project.clone(),
                    });
                }
                // Co-ownership of `descendant` across two active tree stops requires a durable
                // `ticket_parents` nesting relationship and directionality: an outer root may
                // co-own an inner root's descendant, and an inner root may co-own an outer root's
                // descendant only if `descendant` is already anchored inside its durable subtree
                // (or during idempotent `resume_ticket_tree` retries where no new ownership is
                // claimed and `other_root` is a durable ancestor of `root_ticket_id`).
                let root_is_outer = self.has_recorded_ancestor(other_root, root_ticket_id);
                let root_is_inner_with_descendant = self
                    .has_recorded_ancestor(root_ticket_id, other_root)
                    && (descendant_in_root_subtree || is_resume);
                if !(root_is_outer || root_is_inner_with_descendant) {
                    return Err(ExecutionError::InvalidTreeDescendant {
                        root_ticket_id: root_ticket_id.clone(),
                        ticket_id: descendant.clone(),
                    });
                }
            }
        }
        Ok(())
    }

    /// Activates `Stop Ticket` atomically for `root_ticket_id`, all validated descendant subtask
    /// ticket IDs, and any already-tracked descendants in `ticket_parents`.
    ///
    /// Fail-closed invariants:
    /// - Rejects blank stop reasons and invalid `descendant_ticket_ids` (recorded ancestors of
    ///   `root_ticket_id`, cross-org/cross-project tickets, bound tickets under an unbound root, or
    ///   tracked tickets outside `root_ticket_id`'s subtree) before mutating any state.
    /// - Records descendant stops under `root_ticket_id`'s tree-stop provenance so independent
    ///   direct stops placed via [`Self::stop_ticket`] are never overwritten.
    pub fn stop_ticket_tree(
        &mut self,
        root_ticket_id: TicketId,
        descendant_ticket_ids: impl IntoIterator<Item = TicketId>,
        reason: impl Into<String>,
    ) -> Result<StopReport, ExecutionError> {
        let control = StopControl::new(StopScope::Ticket, reason)?;

        let supplied_descendants: BTreeSet<TicketId> = descendant_ticket_ids
            .into_iter()
            .filter(|ticket_id| ticket_id != &root_ticket_id)
            .collect();
        self.validate_tree_descendants(&root_ticket_id, &supplied_descendants, false)?;

        self.stopped_tickets.insert(root_ticket_id.clone(), control);
        if !supplied_descendants.is_empty() {
            self.stopped_ticket_trees
                .entry(root_ticket_id.clone())
                .or_default()
                .extend(supplied_descendants);
        }

        let mut propagation_roots = self
            .stopped_ticket_trees
            .get(&root_ticket_id)
            .cloned()
            .unwrap_or_default();
        propagation_roots.insert(root_ticket_id);
        Ok(self.propagate_ticket_stop_to_executions(propagation_roots))
    }

    pub(super) fn collect_tracked_descendants(
        &self,
        mut roots: BTreeSet<TicketId>,
    ) -> BTreeSet<TicketId> {
        loop {
            let mut added = false;
            for (child, parent) in &self.ticket_parents {
                if roots.contains(parent) && roots.insert(child.clone()) {
                    added = true;
                }
            }
            for (tree_root, descendants) in &self.stopped_ticket_trees {
                if roots.contains(tree_root) {
                    for desc in descendants {
                        if roots.insert(desc.clone()) {
                            added = true;
                        }
                    }
                }
            }
            if !added {
                break;
            }
        }
        roots
    }

    pub(super) fn propagate_ticket_stop_to_executions(
        &mut self,
        stopped_roots: BTreeSet<TicketId>,
    ) -> StopReport {
        // Compute the full transitive set of affected tickets (including tracked descendants)
        // to transition all active runs in the subtree to Cancelling.
        let affected_tickets = self.collect_tracked_descendants(stopped_roots);

        let mut transitioned_to_cancelling = Vec::new();
        let mut already_cancelling = Vec::new();
        let mut held_in_unknown = Vec::new();

        for record in self.executions.values_mut() {
            let matches_tree = affected_tickets.contains(&record.ticket_id)
                || record
                    .ancestor_ticket_ids
                    .iter()
                    .any(|ancestor| affected_tickets.contains(ancestor));
            if !matches_tree {
                continue;
            }
            let prev_outcome = record.outcome;
            let current = kernels::OutcomeState {
                outcome: prev_outcome.to_kernel(),
                stop_requested: record.stop_requested.map(StopScope::to_kernel),
            };
            if let Ok(result) = kernels::transition_outcome(
                current,
                kernels::ExecutionTransition::RequestCancel(kernels::StopScope::Ticket),
            ) {
                record.outcome = ExecutionOutcome::from_kernel(result.next.outcome);
                record.stop_requested = result.next.stop_requested.map(StopScope::from_kernel);
                match prev_outcome {
                    ExecutionOutcome::Running => {
                        transitioned_to_cancelling.push(record.execution_id.clone());
                    }
                    ExecutionOutcome::Cancelling => {
                        already_cancelling.push(record.execution_id.clone());
                    }
                    ExecutionOutcome::UnknownHold => {
                        held_in_unknown.push(record.execution_id.clone());
                    }
                    ExecutionOutcome::Completed
                    | ExecutionOutcome::Failed
                    | ExecutionOutcome::Cancelled => {}
                }
            }
        }

        StopReport {
            scope: StopScope::Ticket,
            transitioned_to_cancelling,
            already_cancelling,
            held_in_unknown,
        }
    }

    /// Activates `Stop Project`: blocks all future child/subtask dispatches under `project_id` and
    /// transitions all `Running` executions belonging to that project to `Cancelling` without
    /// prematurely releasing locks.
    pub fn stop_project(
        &mut self,
        project_id: ProjectId,
        reason: impl Into<String>,
    ) -> Result<StopReport, ExecutionError> {
        let control = StopControl::new(StopScope::Project, reason)?;

        self.stopped_projects.insert(project_id.clone(), control);

        let mut transitioned_to_cancelling = Vec::new();
        let mut already_cancelling = Vec::new();
        let mut held_in_unknown = Vec::new();

        for record in self.executions.values_mut() {
            if record.project_id != project_id {
                continue;
            }
            let prev_outcome = record.outcome;
            let current = kernels::OutcomeState {
                outcome: prev_outcome.to_kernel(),
                stop_requested: record.stop_requested.map(StopScope::to_kernel),
            };
            if let Ok(result) = kernels::transition_outcome(
                current,
                kernels::ExecutionTransition::RequestCancel(kernels::StopScope::Project),
            ) {
                record.outcome = ExecutionOutcome::from_kernel(result.next.outcome);
                record.stop_requested = result.next.stop_requested.map(StopScope::from_kernel);
                match prev_outcome {
                    ExecutionOutcome::Running => {
                        transitioned_to_cancelling.push(record.execution_id.clone());
                    }
                    ExecutionOutcome::Cancelling => {
                        already_cancelling.push(record.execution_id.clone());
                    }
                    ExecutionOutcome::UnknownHold => {
                        held_in_unknown.push(record.execution_id.clone());
                    }
                    ExecutionOutcome::Completed
                    | ExecutionOutcome::Failed
                    | ExecutionOutcome::Cancelled => {}
                }
            }
        }

        Ok(StopReport {
            scope: StopScope::Project,
            transitioned_to_cancelling,
            already_cancelling,
            held_in_unknown,
        })
    }

    /// Clears a `Stop Ticket` block (including any tree-stop descendant memberships owned by
    /// `ticket_id`, while preserving independent direct stops on descendants and stops owned by
    /// other roots) so future dispatches may proceed (never releases held locks).
    pub fn resume_ticket(&mut self, ticket_id: &TicketId) -> bool {
        let removed_direct = self.stopped_tickets.remove(ticket_id).is_some();
        let removed_tree = self.stopped_ticket_trees.remove(ticket_id).is_some();
        removed_direct || removed_tree
    }

    /// Symmetrically clears the `Stop Ticket` block and descendant stop memberships created by
    /// [`Self::stop_ticket_tree`] for `root_ticket_id` (never releases held locks).
    ///
    /// Fail-closed invariants:
    /// - Validates caller-supplied `descendant_ticket_ids` with the exact same org/project/hierarchy
    ///   rules as [`Self::stop_ticket_tree`] before mutating any state.
    /// - Only clears `root_ticket_id`'s direct stop and tree-stop descendant memberships owned by
    ///   `root_ticket_id`; independent direct stops placed on descendants (even with an identical
    ///   reason string) and stops owned by other tree roots or unrelated tickets are never cleared.
    ///
    /// Returns the deterministically sorted list of ticket IDs whose explicit stop state was
    /// fully cleared by this call.
    pub fn resume_ticket_tree(
        &mut self,
        root_ticket_id: &TicketId,
        descendant_ticket_ids: impl IntoIterator<Item = TicketId>,
    ) -> Result<Vec<TicketId>, ExecutionError> {
        let supplied: BTreeSet<TicketId> = descendant_ticket_ids.into_iter().collect();
        self.validate_tree_descendants(root_ticket_id, &supplied, true)?;

        let mut cleared_candidates = BTreeSet::new();
        if self.stopped_tickets.remove(root_ticket_id).is_some() {
            cleared_candidates.insert(root_ticket_id.clone());
        }
        if let Some(tree_descendants) = self.stopped_ticket_trees.remove(root_ticket_id) {
            cleared_candidates.extend(tree_descendants);
        }

        let resumed = cleared_candidates
            .into_iter()
            .filter(|ticket_id| !self.is_ticket_explicitly_stopped(ticket_id))
            .collect();
        Ok(resumed)
    }

    /// Clears a `Stop Project` block so future dispatches may proceed (never releases held locks).
    pub fn resume_project(&mut self, project_id: &ProjectId) -> bool {
        self.stopped_projects.remove(project_id).is_some()
    }
}
