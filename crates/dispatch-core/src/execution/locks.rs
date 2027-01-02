//! Ownership tables and queries for executions, ticket ancestry, and active stops.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::domain::ExecutionOutcome;
use crate::ids::{AgentId, ExecutionId, OrgId, ProjectId, TicketId};

use super::control::StopControl;
use super::record::ExecutionRecord;

/// Pure domain state machine enforcing execution ownership locks, `Stop Ticket` / `Stop Project`
/// controls, and honest outcome transitions.
///
/// Core safety invariants:
/// - At most one active/held execution per `AgentId`.
/// - At most one active/held execution per `TicketId` (preventing concurrent or unconfirmed
///   redispatch on another agent while a prior run is `Running`, `Cancelling`, or `UnknownHold`).
/// - `Cancelling` and `UnknownHold` NEVER release agent or ticket ownership locks and NEVER
///   auto-replay.
/// - Only confirmed terminal outcomes (`Completed`, `Failed`, `Cancelled`) release locks.
/// - `Stop Project` blocks all child/subtask dispatches under that project and transitions `Running`
///   work cleanly to `Cancelling`.
/// - Stopping a parent ticket blocks both existing and newly derived descendant subtasks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecutionLocks {
    pub(super) executions: BTreeMap<ExecutionId, ExecutionRecord>,
    pub(super) agent_locks: BTreeMap<AgentId, ExecutionId>,
    pub(super) ticket_locks: BTreeMap<TicketId, ExecutionId>,
    pub(super) project_orgs: BTreeMap<ProjectId, OrgId>,
    pub(super) ticket_orgs: BTreeMap<TicketId, OrgId>,
    pub(super) ticket_projects: BTreeMap<TicketId, ProjectId>,
    pub(super) ticket_parents: BTreeMap<TicketId, TicketId>,
    pub(super) stopped_projects: BTreeMap<ProjectId, StopControl>,
    pub(super) stopped_tickets: BTreeMap<TicketId, StopControl>,
    /// Explicit descendant stop memberships keyed by `stop_ticket_tree` root ticket ID so tree
    /// stops never overwrite or clear independent direct `stopped_tickets` entries.
    pub(super) stopped_ticket_trees: BTreeMap<TicketId, BTreeSet<TicketId>>,
}

impl ExecutionLocks {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn execution(&self, execution_id: &ExecutionId) -> Option<&ExecutionRecord> {
        self.executions.get(execution_id)
    }

    /// Iterates over all tracked execution records ordered deterministically by [`ExecutionId`].
    pub fn executions(&self) -> impl Iterator<Item = &ExecutionRecord> {
        self.executions.values()
    }

    /// Returns all executions currently holding ownership locks (`Running`, `Cancelling`, or
    /// `UnknownHold`), ordered deterministically by [`ExecutionId`].
    pub fn active_executions(&self) -> Vec<&ExecutionRecord> {
        self.executions
            .values()
            .filter(|record| record.outcome.holds_ownership_lock())
            .collect()
    }

    pub fn agent_locks(&self) -> &BTreeMap<AgentId, ExecutionId> {
        &self.agent_locks
    }

    pub fn ticket_locks(&self) -> &BTreeMap<TicketId, ExecutionId> {
        &self.ticket_locks
    }

    pub fn project_orgs(&self) -> &BTreeMap<ProjectId, OrgId> {
        &self.project_orgs
    }

    pub fn ticket_orgs(&self) -> &BTreeMap<TicketId, OrgId> {
        &self.ticket_orgs
    }

    pub fn ticket_projects(&self) -> &BTreeMap<TicketId, ProjectId> {
        &self.ticket_projects
    }

    pub fn ticket_parents(&self) -> &BTreeMap<TicketId, TicketId> {
        &self.ticket_parents
    }

    pub fn stopped_projects(&self) -> &BTreeMap<ProjectId, StopControl> {
        &self.stopped_projects
    }

    pub fn stopped_tickets(&self) -> &BTreeMap<TicketId, StopControl> {
        &self.stopped_tickets
    }

    pub fn active_execution_for_agent(&self, agent_id: &AgentId) -> Option<&ExecutionId> {
        self.agent_locks.get(agent_id)
    }

    pub fn active_execution_for_ticket(&self, ticket_id: &TicketId) -> Option<&ExecutionId> {
        self.ticket_locks.get(ticket_id)
    }

    pub fn is_agent_locked(&self, agent_id: &AgentId) -> bool {
        self.agent_locks.contains_key(agent_id)
    }

    pub fn is_ticket_locked(&self, ticket_id: &TicketId) -> bool {
        self.ticket_locks.contains_key(ticket_id)
    }

    pub fn is_project_stopped(&self, project_id: &ProjectId) -> bool {
        self.stopped_projects.contains_key(project_id)
    }

    pub fn is_ticket_stopped(&self, ticket_id: &TicketId) -> bool {
        self.is_ticket_explicitly_stopped(ticket_id)
            || self.find_stopped_ancestor(ticket_id, &[]).is_some()
    }

    /// Returns all executions currently in `Cancelling` (awaiting confirmed remote cancellation),
    /// ordered deterministically by `ExecutionId`.
    pub fn cancelling_executions(&self) -> Vec<&ExecutionRecord> {
        self.executions
            .values()
            .filter(|record| record.outcome == ExecutionOutcome::Cancelling)
            .collect()
    }

    /// Returns all executions currently in `UnknownHold` (awaiting explicit operator
    /// reconciliation), ordered deterministically by `ExecutionId`.
    pub fn held_executions(&self) -> Vec<&ExecutionRecord> {
        self.executions
            .values()
            .filter(|record| record.outcome == ExecutionOutcome::UnknownHold)
            .collect()
    }

    /// Returns true if an execution may be automatically replayed.
    ///
    /// Always returns `false`, guaranteeing `Cancelling` and `UnknownHold` never auto-replay.
    pub fn can_auto_replay(&self, execution_id: &ExecutionId) -> bool {
        self.executions
            .get(execution_id)
            .is_some_and(|record| record.outcome.allows_auto_replay())
    }

    pub(super) fn resolved_ticket_org(&self, ticket_id: &TicketId) -> Option<&OrgId> {
        self.ticket_orgs.get(ticket_id).or_else(|| {
            self.ticket_projects
                .get(ticket_id)
                .and_then(|project_id| self.project_orgs.get(project_id))
        })
    }

    pub(super) fn is_ticket_explicitly_stopped(&self, ticket_id: &TicketId) -> bool {
        self.stopped_tickets.contains_key(ticket_id)
            || self
                .stopped_ticket_trees
                .values()
                .any(|descendants| descendants.contains(ticket_id))
    }

    pub(super) fn find_stopped_ancestor(
        &self,
        ticket_id: &TicketId,
        ancestors: &[TicketId],
    ) -> Option<TicketId> {
        let mut visited = BTreeSet::new();
        let starts = self
            .ticket_parents
            .get(ticket_id)
            .into_iter()
            .chain(ancestors.iter());
        for start in starts {
            let mut cursor = Some(start);
            while let Some(current) = cursor {
                if !visited.insert(current) {
                    break;
                }
                if self.is_ticket_explicitly_stopped(current) {
                    return Some(current.clone());
                }
                cursor = self.ticket_parents.get(current);
            }
        }
        None
    }

    pub(super) fn has_recorded_ancestor(&self, start: &TicketId, target: &TicketId) -> bool {
        let mut cursor = Some(start);
        let mut visited = BTreeSet::new();
        while let Some(current) = cursor {
            if current == target {
                return true;
            }
            if !visited.insert(current) {
                break;
            }
            cursor = self.ticket_parents.get(current);
        }
        false
    }

    /// Computes all tickets reachable from `start` in one or more upward steps across the
    /// combined ancestor graph (`ticket_parents`, active `stopped_ticket_trees` memberships
    /// `descendant -> root`, and proposed `proposed_chain` edges `chain[i] -> chain[i + 1]`).
    pub(super) fn combined_ancestors<'a>(
        &'a self,
        start: &'a TicketId,
        proposed_chain: &[&'a TicketId],
    ) -> BTreeSet<&'a TicketId> {
        let mut queue = VecDeque::new();
        let mut reachable = BTreeSet::new();
        queue.push_back(start);

        while let Some(current) = queue.pop_front() {
            if let Some(parent) = self.ticket_parents.get(current)
                && reachable.insert(parent)
            {
                queue.push_back(parent);
            }
            for (tree_root, descendants) in &self.stopped_ticket_trees {
                if descendants.contains(current) && reachable.insert(tree_root) {
                    queue.push_back(tree_root);
                }
            }
            if let Some(pos) = proposed_chain.iter().position(|&t| t == current)
                && let Some(&next) = proposed_chain.get(pos + 1)
                && reachable.insert(next)
            {
                queue.push_back(next);
            }
        }
        reachable
    }
}
