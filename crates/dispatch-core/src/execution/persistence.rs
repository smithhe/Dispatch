//! Durable execution bindings and reconstruction of ownership locks at startup.

use std::collections::{BTreeMap, BTreeSet};

use dispatch_kernels::domain::execution_locks as kernels;

use crate::domain::{ExecutionOutcome, RuntimeKind, StopScope};
use crate::ids::{AgentId, HostId, OrgId, ProjectId, TicketId};

use super::control::StopControl;
use super::error::ExecutionError;
use super::locks::ExecutionLocks;
use super::record::ExecutionRecord;

/// Persisted durable agent identity, runtime, and optional host binding used to validate
/// [`ExecutionLocks::from_persisted`] against host-binding and org-isolation rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedAgentBinding {
    pub agent_id: AgentId,
    pub org_id: OrgId,
    pub runtime: RuntimeKind,
    pub host_id: Option<HostId>,
}

/// Persisted durable ticket-to-project/org/parent binding used to rehydrate [`ExecutionLocks`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedTicketBinding {
    pub ticket_id: TicketId,
    pub org_id: OrgId,
    pub project_id: ProjectId,
    pub parent_ticket_id: Option<TicketId>,
}

/// Snapshot of durable execution, agent, ticket-hierarchy, and stop-control rows loaded from
/// storage to rehydrate [`ExecutionLocks`] on coordinator startup.
///
/// Ephemeral `stopped_ticket_trees` co-ownership sets are intentionally omitted because durable
/// `parent_ticket_id` rows already encode the authoritative hierarchy in storage.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PersistedExecutionState {
    pub agents: Vec<PersistedAgentBinding>,
    pub project_orgs: Vec<(ProjectId, OrgId)>,
    pub tickets: Vec<PersistedTicketBinding>,
    pub executions: Vec<ExecutionRecord>,
    pub stopped_projects: Vec<(ProjectId, StopControl)>,
    pub stopped_tickets: Vec<(TicketId, StopControl)>,
}

impl ExecutionLocks {
    /// Rehydrates [`ExecutionLocks`] from durable storage rows while validating all ownership,
    /// hierarchy, acyclicity, and stop-control invariants.
    ///
    /// - Reconstructs `project_orgs`, `ticket_orgs`, `ticket_projects`, `ticket_parents`,
    ///   `stopped_projects`, and `stopped_tickets` (leaving ephemeral `stopped_ticket_trees` empty).
    /// - Indexes `agent_locks` and `ticket_locks` strictly for non-terminal
    ///   (`Running`, `Cancelling`, `UnknownHold`) executions while retaining any archived
    ///   terminal execution records in `executions` without blocking active slots.
    /// - Fails closed on duplicate execution IDs, duplicate active agent/ticket locks,
    ///   cross-org or cross-project conflicts, parent mismatches, parent cycles, or mismatched
    ///   stop-control scopes.
    pub fn from_persisted(state: PersistedExecutionState) -> Result<Self, ExecutionError> {
        let mut locks = Self::new();
        let mut agent_bindings: BTreeMap<AgentId, PersistedAgentBinding> = BTreeMap::new();
        let mut agent_orgs: BTreeMap<AgentId, OrgId> = BTreeMap::new();

        for binding in state.agents {
            if let Some(existing) = agent_bindings.get(&binding.agent_id) {
                if existing.org_id != binding.org_id {
                    return Err(ExecutionError::AgentOrgMismatch {
                        agent_id: binding.agent_id,
                        expected_org_id: existing.org_id.clone(),
                        actual_org_id: binding.org_id,
                    });
                }
                if existing.host_id != binding.host_id {
                    return Err(ExecutionError::AgentHostMismatch {
                        agent_id: binding.agent_id,
                        expected_host_id: existing.host_id.clone(),
                        actual_host_id: binding.host_id,
                    });
                }
                if existing.runtime != binding.runtime {
                    return Err(ExecutionError::AgentRuntimeMismatch {
                        agent_id: binding.agent_id,
                        expected_runtime: existing.runtime,
                        actual_runtime: binding.runtime,
                    });
                }
            } else {
                agent_orgs.insert(binding.agent_id.clone(), binding.org_id.clone());
                agent_bindings.insert(binding.agent_id.clone(), binding);
            }
        }

        for (project_id, org_id) in state.project_orgs {
            if let Some(existing) = locks.project_orgs.get(&project_id) {
                if existing != &org_id {
                    return Err(ExecutionError::ProjectOrgMismatch {
                        project_id,
                        expected_org_id: existing.clone(),
                        actual_org_id: org_id,
                    });
                }
            } else {
                locks.project_orgs.insert(project_id, org_id);
            }
        }

        let mut known_roots: BTreeSet<TicketId> = BTreeSet::new();

        for binding in state.tickets {
            if let Some(ref parent) = binding.parent_ticket_id
                && parent == &binding.ticket_id
            {
                return Err(ExecutionError::TicketParentCycle {
                    ticket_id: binding.ticket_id,
                    ancestor_ticket_id: parent.clone(),
                });
            }
            if let Some(existing_project_org) = locks.project_orgs.get(&binding.project_id) {
                if existing_project_org != &binding.org_id {
                    return Err(ExecutionError::ProjectOrgMismatch {
                        project_id: binding.project_id,
                        expected_org_id: existing_project_org.clone(),
                        actual_org_id: binding.org_id,
                    });
                }
            } else {
                locks
                    .project_orgs
                    .insert(binding.project_id.clone(), binding.org_id.clone());
            }
            if let Some(existing_org) = locks.ticket_orgs.get(&binding.ticket_id)
                && existing_org != &binding.org_id
            {
                return Err(ExecutionError::TicketOrgMismatch {
                    ticket_id: binding.ticket_id,
                    expected_org_id: existing_org.clone(),
                    actual_org_id: binding.org_id,
                });
            }
            if let Some(existing_project) = locks.ticket_projects.get(&binding.ticket_id)
                && existing_project != &binding.project_id
            {
                return Err(ExecutionError::TicketProjectMismatch {
                    ticket_id: binding.ticket_id,
                    expected_project_id: existing_project.clone(),
                    actual_project_id: binding.project_id,
                });
            }
            if let Some(existing_parent) = locks.ticket_parents.get(&binding.ticket_id)
                && binding.parent_ticket_id.as_ref() != Some(existing_parent)
            {
                return Err(ExecutionError::TicketParentMismatch {
                    ticket_id: binding.ticket_id,
                    expected_parent_id: existing_parent.clone(),
                    actual_parent_id: binding.parent_ticket_id,
                });
            }
            if let Some(ref parent_id) = binding.parent_ticket_id
                && known_roots.contains(&binding.ticket_id)
            {
                return Err(ExecutionError::UnexpectedTicketParent {
                    ticket_id: binding.ticket_id,
                    actual_parent_id: parent_id.clone(),
                });
            }

            locks
                .ticket_orgs
                .insert(binding.ticket_id.clone(), binding.org_id);
            locks
                .ticket_projects
                .insert(binding.ticket_id.clone(), binding.project_id);
            if let Some(parent_id) = binding.parent_ticket_id {
                locks.ticket_parents.insert(binding.ticket_id, parent_id);
            } else {
                known_roots.insert(binding.ticket_id);
            }
        }

        // Validate parent-child org/project consistency and reject any cycles across persisted edges.
        let parent_edges: Vec<(TicketId, TicketId)> = locks
            .ticket_parents
            .iter()
            .map(|(child, parent)| (child.clone(), parent.clone()))
            .collect();
        for (child, parent) in parent_edges {
            if let Some(child_org) = locks.ticket_orgs.get(&child).cloned() {
                if let Some(parent_org) = locks.ticket_orgs.get(&parent) {
                    if parent_org != &child_org {
                        return Err(ExecutionError::TicketOrgMismatch {
                            ticket_id: child,
                            expected_org_id: parent_org.clone(),
                            actual_org_id: child_org,
                        });
                    }
                } else {
                    locks.ticket_orgs.insert(parent.clone(), child_org);
                }
            }
            if let Some(child_project) = locks.ticket_projects.get(&child).cloned() {
                if let Some(parent_project) = locks.ticket_projects.get(&parent) {
                    if parent_project != &child_project {
                        return Err(ExecutionError::TicketProjectMismatch {
                            ticket_id: child,
                            expected_project_id: parent_project.clone(),
                            actual_project_id: child_project,
                        });
                    }
                } else {
                    locks.ticket_projects.insert(parent.clone(), child_project);
                }
            }

            let mut visited = BTreeSet::new();
            visited.insert(&child);
            let mut cursor = Some(&parent);
            while let Some(current) = cursor {
                if !visited.insert(current) {
                    return Err(ExecutionError::TicketParentCycle {
                        ticket_id: child,
                        ancestor_ticket_id: parent,
                    });
                }
                cursor = locks.ticket_parents.get(current);
            }
        }

        for (project_id, control) in state.stopped_projects {
            if control.scope() != StopScope::Project {
                return Err(ExecutionError::InvalidStopScope {
                    expected: StopScope::Project,
                    actual: control.scope(),
                });
            }
            if let Some(existing) = locks.stopped_projects.get(&project_id)
                && existing != &control
            {
                return Err(ExecutionError::ConflictingStopControl {
                    scope: StopScope::Project,
                    target_id: project_id.to_string(),
                });
            }
            locks.stopped_projects.insert(project_id, control);
        }

        for (ticket_id, control) in state.stopped_tickets {
            if control.scope() != StopScope::Ticket {
                return Err(ExecutionError::InvalidStopScope {
                    expected: StopScope::Ticket,
                    actual: control.scope(),
                });
            }
            if let Some(existing) = locks.stopped_tickets.get(&ticket_id)
                && existing != &control
            {
                return Err(ExecutionError::ConflictingStopControl {
                    scope: StopScope::Ticket,
                    target_id: ticket_id.to_string(),
                });
            }
            locks.stopped_tickets.insert(ticket_id, control);
        }

        for record in state.executions {
            if locks.executions.contains_key(&record.execution_id) {
                return Err(ExecutionError::DuplicateExecutionId(record.execution_id));
            }
            if let Some(expected_agent_org) = agent_orgs.get(&record.agent_id)
                && expected_agent_org != &record.org_id
            {
                return Err(ExecutionError::AgentOrgMismatch {
                    agent_id: record.agent_id,
                    expected_org_id: expected_agent_org.clone(),
                    actual_org_id: record.org_id,
                });
            }
            if let Some(agent) = agent_bindings.get(&record.agent_id)
                && record.outcome.holds_ownership_lock()
                && record.host_id != agent.host_id
            {
                return Err(ExecutionError::AgentHostMismatch {
                    agent_id: record.agent_id,
                    expected_host_id: agent.host_id.clone(),
                    actual_host_id: record.host_id,
                });
            }
            if let Some(existing_project_org) = locks.project_orgs.get(&record.project_id)
                && existing_project_org != &record.org_id
            {
                return Err(ExecutionError::ProjectOrgMismatch {
                    project_id: record.project_id,
                    expected_org_id: existing_project_org.clone(),
                    actual_org_id: record.org_id,
                });
            }
            for ticket in
                std::iter::once(&record.ticket_id).chain(record.ancestor_ticket_ids.iter())
            {
                if let Some(existing_org) = locks.resolved_ticket_org(ticket)
                    && existing_org != &record.org_id
                {
                    return Err(ExecutionError::TicketOrgMismatch {
                        ticket_id: ticket.clone(),
                        expected_org_id: existing_org.clone(),
                        actual_org_id: record.org_id,
                    });
                }
                if let Some(existing_project) = locks.ticket_projects.get(ticket)
                    && existing_project != &record.project_id
                {
                    return Err(ExecutionError::TicketProjectMismatch {
                        ticket_id: ticket.clone(),
                        expected_project_id: existing_project.clone(),
                        actual_project_id: record.project_id,
                    });
                }
            }

            let mut child_cursor = &record.ticket_id;
            for ancestor in &record.ancestor_ticket_ids {
                if known_roots.contains(child_cursor) {
                    return Err(ExecutionError::UnexpectedTicketParent {
                        ticket_id: child_cursor.clone(),
                        actual_parent_id: ancestor.clone(),
                    });
                }
                if let Some(existing_parent) = locks.ticket_parents.get(child_cursor)
                    && existing_parent != ancestor
                {
                    return Err(ExecutionError::TicketParentMismatch {
                        ticket_id: child_cursor.clone(),
                        expected_parent_id: existing_parent.clone(),
                        actual_parent_id: Some(ancestor.clone()),
                    });
                }
                if locks.has_recorded_ancestor(ancestor, child_cursor) {
                    return Err(ExecutionError::TicketParentCycle {
                        ticket_id: child_cursor.clone(),
                        ancestor_ticket_id: ancestor.clone(),
                    });
                }
                child_cursor = ancestor;
            }
            if let Some(existing_parent) = locks.ticket_parents.get(child_cursor) {
                let forms_cycle = std::iter::once(&record.ticket_id)
                    .chain(record.ancestor_ticket_ids.iter())
                    .any(|ticket| locks.has_recorded_ancestor(existing_parent, ticket));
                if forms_cycle {
                    return Err(ExecutionError::TicketParentCycle {
                        ticket_id: child_cursor.clone(),
                        ancestor_ticket_id: existing_parent.clone(),
                    });
                }
                return Err(ExecutionError::TicketParentMismatch {
                    ticket_id: child_cursor.clone(),
                    expected_parent_id: existing_parent.clone(),
                    actual_parent_id: None,
                });
            }

            if record.outcome.holds_ownership_lock() {
                let ticket_held_by = locks.ticket_locks.get(&record.ticket_id);
                let agent_held_by = locks.agent_locks.get(&record.agent_id);
                if let Err(rejection) = kernels::check_acquire_slot(kernels::SlotAcquireContext {
                    duplicate_exec_id: false,
                    project_stopped: false,
                    ticket_stopped: false,
                    ancestor_ticket_stopped: false,
                    ticket_slot_occupied: ticket_held_by.is_some(),
                    agent_slot_occupied: agent_held_by.is_some(),
                }) {
                    return Err(match rejection {
                        kernels::SlotAcquireRejection::TicketSlotOccupied => {
                            ExecutionError::TicketSlotOccupied {
                                ticket_id: record.ticket_id,
                                held_by: ticket_held_by
                                    .cloned()
                                    .expect("TicketSlotOccupied implies lock exists"),
                            }
                        }
                        kernels::SlotAcquireRejection::AgentSlotOccupied => {
                            ExecutionError::AgentSlotOccupied {
                                agent_id: record.agent_id,
                                held_by: agent_held_by
                                    .cloned()
                                    .expect("AgentSlotOccupied implies lock exists"),
                            }
                        }
                        _ => unreachable!("only slot occupation flags are enabled here"),
                    });
                }
            }

            locks
                .project_orgs
                .entry(record.project_id.clone())
                .or_insert_with(|| record.org_id.clone());
            for ticket in
                std::iter::once(&record.ticket_id).chain(record.ancestor_ticket_ids.iter())
            {
                locks
                    .ticket_orgs
                    .entry(ticket.clone())
                    .or_insert_with(|| record.org_id.clone());
                locks
                    .ticket_projects
                    .entry(ticket.clone())
                    .or_insert_with(|| record.project_id.clone());
            }
            let mut child_cursor = &record.ticket_id;
            for ancestor in &record.ancestor_ticket_ids {
                locks
                    .ticket_parents
                    .entry(child_cursor.clone())
                    .or_insert_with(|| ancestor.clone());
                child_cursor = ancestor;
            }
            known_roots.insert(child_cursor.clone());

            if record.outcome.holds_ownership_lock() {
                locks
                    .ticket_locks
                    .insert(record.ticket_id.clone(), record.execution_id.clone());
                locks
                    .agent_locks
                    .insert(record.agent_id.clone(), record.execution_id.clone());
            }

            agent_orgs
                .entry(record.agent_id.clone())
                .or_insert_with(|| record.org_id.clone());
            locks.executions.insert(record.execution_id.clone(), record);
        }

        // Fail closed if any persisted execution remains `Running` beneath an active project stop
        // or ticket stop (including ancestors via durable `ticket_parents`), preventing silent
        // stop bypasses after crash/restart.
        for record in locks.executions.values() {
            if record.outcome == ExecutionOutcome::Running {
                if locks.is_project_stopped(&record.project_id) {
                    return Err(ExecutionError::RunningExecutionUnderStop {
                        execution_id: record.execution_id.clone(),
                        scope: StopScope::Project,
                    });
                }
                if locks.is_ticket_stopped(&record.ticket_id) {
                    return Err(ExecutionError::RunningExecutionUnderStop {
                        execution_id: record.execution_id.clone(),
                        scope: StopScope::Ticket,
                    });
                }
            }
        }

        Ok(locks)
    }
}
