//! Authoritative execution requests and acquisition of agent and ticket slots.

use dispatch_kernels::domain::execution_locks as kernels;
use serde::Serialize;

use crate::domain::ExecutionOutcome;
use crate::ids::{AgentId, ExecutionId, HostId, OrgId, ProjectId, TicketId};
use crate::org::{Agent, AgentStatus, OrgRoster};
use crate::policy::SubtaskScope;

#[cfg(doc)]
use super::control::StopReport;
use super::error::ExecutionError;
use super::locks::ExecutionLocks;
use super::record::ExecutionRecord;

/// Authoritative request to acquire execution ownership for a ticket run.
///
/// Fields are private and constructible only via [`Self::for_subtask_and_agent`], guaranteeing
/// that `project_id`, `ticket_id`, `ancestor_ticket_ids`, `agent_id`, and `host_id` always come
/// from authoritative domain objects rather than untrusted caller inputs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ExecutionRequest {
    execution_id: ExecutionId,
    org_id: OrgId,
    project_id: ProjectId,
    ticket_id: TicketId,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    ancestor_ticket_ids: Vec<TicketId>,
    agent_id: AgentId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    host_id: Option<HostId>,
}

impl ExecutionRequest {
    /// Builds an authoritative execution request from a validated [`SubtaskScope`] and roster
    /// [`Agent`], enforcing same-organization binding and active agent status while deriving all
    /// identifiers directly from domain state.
    pub fn for_subtask_and_agent(
        execution_id: ExecutionId,
        subtask: &SubtaskScope,
        agent: &Agent,
    ) -> Result<Self, ExecutionError> {
        kernels::check_execution_request_eligibility(
            subtask.org_id() == agent.org_id(),
            agent.status() == AgentStatus::Active,
        )
        .map_err(|err| match err {
            kernels::ExecutionRequestEligibilityError::CrossOrgDispatch => {
                ExecutionError::CrossOrgDispatch {
                    agent_id: agent.id().clone(),
                    agent_org_id: agent.org_id().clone(),
                    ticket_id: subtask.ticket_id().clone(),
                    subtask_org_id: subtask.org_id().clone(),
                }
            }
            kernels::ExecutionRequestEligibilityError::AgentNotActive => {
                ExecutionError::AgentNotActive {
                    agent_id: agent.id().clone(),
                    status: agent.status(),
                }
            }
        })?;
        Ok(Self {
            execution_id,
            org_id: subtask.org_id().clone(),
            project_id: subtask.project_id().clone(),
            ticket_id: subtask.ticket_id().clone(),
            ancestor_ticket_ids: subtask.ancestor_ticket_ids().to_vec(),
            agent_id: agent.id().clone(),
            host_id: agent.host_id().cloned(),
        })
    }

    pub fn execution_id(&self) -> &ExecutionId {
        &self.execution_id
    }

    pub fn org_id(&self) -> &OrgId {
        &self.org_id
    }

    pub fn project_id(&self) -> &ProjectId {
        &self.project_id
    }

    pub fn ticket_id(&self) -> &TicketId {
        &self.ticket_id
    }

    pub fn parent_ticket_id(&self) -> Option<&TicketId> {
        self.ancestor_ticket_ids.first()
    }

    pub fn ancestor_ticket_ids(&self) -> &[TicketId] {
        &self.ancestor_ticket_ids
    }

    pub fn agent_id(&self) -> &AgentId {
        &self.agent_id
    }

    pub fn host_id(&self) -> Option<&HostId> {
        self.host_id.as_ref()
    }
}

impl ExecutionLocks {
    /// Resolves the agent authoritatively from `roster`, validates same-organization binding,
    /// active status, hierarchy consistency, active stop controls, and ownership lock availability
    /// before acquiring agent and ticket locks.
    ///
    /// Side-effect-free on error: if this method returns `Err(...)`, no lock table,
    /// `ticket_projects`, `ticket_parents`, or existing execution record is mutated. Callers that
    /// want to persist a newly learned ticket hierarchy edge under an already-stopped ancestor
    /// (and receive the resulting [`StopReport`] for remote cancellation) should call
    /// [`Self::bind_ticket_hierarchy`] explicitly.
    pub fn acquire_slot_verified(
        &mut self,
        execution_id: ExecutionId,
        subtask: &SubtaskScope,
        agent_id: &AgentId,
        roster: &OrgRoster,
    ) -> Result<&ExecutionRecord, ExecutionError> {
        let agent = roster
            .agent(agent_id)
            .ok_or_else(|| ExecutionError::AgentNotFound(agent_id.clone()))?;
        let request = ExecutionRequest::for_subtask_and_agent(execution_id, subtask, agent)?;
        self.acquire_slot(request)
    }

    fn acquire_slot(
        &mut self,
        request: ExecutionRequest,
    ) -> Result<&ExecutionRecord, ExecutionError> {
        if let Err(kernels::SlotAcquireRejection::DuplicateExecutionId) =
            kernels::check_acquire_slot(kernels::SlotAcquireContext {
                duplicate_exec_id: self.executions.contains_key(&request.execution_id),
                project_stopped: false,
                ticket_stopped: false,
                ancestor_ticket_stopped: false,
                ticket_slot_occupied: false,
                agent_slot_occupied: false,
            })
        {
            return Err(ExecutionError::DuplicateExecutionId(request.execution_id));
        }

        // Validate org bindings, hierarchy, stop controls, and lock availability completely before
        // mutating any state so rejected calls are strictly side-effect-free and never discard a
        // StopReport.
        if let Some(expected_org) = self.project_orgs.get(&request.project_id)
            && expected_org != &request.org_id
        {
            return Err(ExecutionError::ProjectOrgMismatch {
                project_id: request.project_id,
                expected_org_id: expected_org.clone(),
                actual_org_id: request.org_id,
            });
        }
        for ticket in std::iter::once(&request.ticket_id).chain(request.ancestor_ticket_ids.iter())
        {
            if let Some(expected_org) = self.resolved_ticket_org(ticket)
                && expected_org != &request.org_id
            {
                return Err(ExecutionError::TicketOrgMismatch {
                    ticket_id: ticket.clone(),
                    expected_org_id: expected_org.clone(),
                    actual_org_id: request.org_id,
                });
            }
        }
        self.validate_hierarchy(
            &request.project_id,
            Some(&request.org_id),
            &request.ticket_id,
            &request.ancestor_ticket_ids,
        )?;

        let stopped_ancestor =
            self.find_stopped_ancestor(&request.ticket_id, &request.ancestor_ticket_ids);
        let ticket_held_by = self.ticket_locks.get(&request.ticket_id);
        let agent_held_by = self.agent_locks.get(&request.agent_id);
        if let Err(rejection) = kernels::check_acquire_slot(kernels::SlotAcquireContext {
            duplicate_exec_id: self.executions.contains_key(&request.execution_id),
            project_stopped: self.stopped_projects.contains_key(&request.project_id),
            ticket_stopped: self.is_ticket_explicitly_stopped(&request.ticket_id),
            ancestor_ticket_stopped: stopped_ancestor.is_some(),
            ticket_slot_occupied: ticket_held_by.is_some(),
            agent_slot_occupied: agent_held_by.is_some(),
        }) {
            return Err(match rejection {
                kernels::SlotAcquireRejection::DuplicateExecutionId => {
                    ExecutionError::DuplicateExecutionId(request.execution_id)
                }
                kernels::SlotAcquireRejection::ProjectStopped => {
                    ExecutionError::ProjectStopped(request.project_id)
                }
                kernels::SlotAcquireRejection::TicketStopped => {
                    ExecutionError::TicketStopped(request.ticket_id)
                }
                kernels::SlotAcquireRejection::AncestorTicketStopped => {
                    ExecutionError::TicketStopped(stopped_ancestor.unwrap_or(request.ticket_id))
                }
                kernels::SlotAcquireRejection::TicketSlotOccupied => {
                    ExecutionError::TicketSlotOccupied {
                        ticket_id: request.ticket_id,
                        held_by: ticket_held_by
                            .cloned()
                            .expect("TicketSlotOccupied implies lock exists"),
                    }
                }
                kernels::SlotAcquireRejection::AgentSlotOccupied => {
                    ExecutionError::AgentSlotOccupied {
                        agent_id: request.agent_id,
                        held_by: agent_held_by
                            .cloned()
                            .expect("AgentSlotOccupied implies lock exists"),
                    }
                }
            });
        }

        // All preconditions passed (including verifying org bindings and that neither the ticket
        // nor any ancestor is stopped), so committing bindings/edges cannot trigger stop
        // propagation or cancel runs.
        self.project_orgs
            .entry(request.project_id.clone())
            .or_insert_with(|| request.org_id.clone());
        for ticket in std::iter::once(&request.ticket_id).chain(request.ancestor_ticket_ids.iter())
        {
            self.ticket_orgs
                .entry(ticket.clone())
                .or_insert_with(|| request.org_id.clone());
            self.ticket_projects
                .entry(ticket.clone())
                .or_insert_with(|| request.project_id.clone());
        }
        let mut child_cursor = &request.ticket_id;
        for ancestor in &request.ancestor_ticket_ids {
            self.ticket_parents
                .entry(child_cursor.clone())
                .or_insert_with(|| ancestor.clone());
            child_cursor = ancestor;
        }

        let exec_id = request.execution_id.clone();

        self.ticket_locks
            .insert(request.ticket_id.clone(), exec_id.clone());
        self.agent_locks
            .insert(request.agent_id.clone(), exec_id.clone());

        let record = ExecutionRecord {
            execution_id: exec_id.clone(),
            org_id: request.org_id,
            project_id: request.project_id,
            ticket_id: request.ticket_id,
            ancestor_ticket_ids: request.ancestor_ticket_ids,
            agent_id: request.agent_id,
            host_id: request.host_id,
            outcome: ExecutionOutcome::Running,
            stop_requested: None,
            hold_reason: None,
            reconciliation_note: None,
        };
        self.executions.insert(exec_id.clone(), record);
        Ok(&self.executions[&exec_id])
    }
}
