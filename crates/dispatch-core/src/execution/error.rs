//! Errors for execution requests, ownership, and lifecycle transitions.

use thiserror::Error;

use crate::domain::{ExecutionOutcome, RuntimeKind, StopScope};
use crate::ids::{AgentId, ExecutionId, HostId, OrgId, ProjectId, TicketId};
use crate::org::AgentStatus;

/// Errors produced by execution ownership lock and lifecycle transitions.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ExecutionError {
    #[error("execution ID already exists: {0}")]
    DuplicateExecutionId(ExecutionId),
    #[error("execution not found: {0}")]
    ExecutionNotFound(ExecutionId),
    #[error("agent not found in roster: {0}")]
    AgentNotFound(AgentId),
    #[error(
        "cross-organization dispatch rejected: agent {agent_id} belongs to organization {agent_org_id}, subtask {ticket_id} belongs to organization {subtask_org_id}"
    )]
    CrossOrgDispatch {
        agent_id: AgentId,
        agent_org_id: OrgId,
        ticket_id: TicketId,
        subtask_org_id: OrgId,
    },
    #[error(
        "project {project_id} is already bound to organization {expected_org_id}, not {actual_org_id}"
    )]
    ProjectOrgMismatch {
        project_id: ProjectId,
        expected_org_id: OrgId,
        actual_org_id: OrgId,
    },
    #[error(
        "ticket {ticket_id} is already bound to organization {expected_org_id}, not {actual_org_id}"
    )]
    TicketOrgMismatch {
        ticket_id: TicketId,
        expected_org_id: OrgId,
        actual_org_id: OrgId,
    },
    #[error(
        "ticket {ticket_id} is not a valid descendant of {root_ticket_id} (conflicts with recorded hierarchy)"
    )]
    InvalidTreeDescendant {
        root_ticket_id: TicketId,
        ticket_id: TicketId,
    },
    #[error("agent {agent_id} is not active (status: {status:?})")]
    AgentNotActive {
        agent_id: AgentId,
        status: AgentStatus,
    },
    #[error(
        "ticket {ticket_id} is already bound to project {expected_project_id}, not {actual_project_id}"
    )]
    TicketProjectMismatch {
        ticket_id: TicketId,
        expected_project_id: ProjectId,
        actual_project_id: ProjectId,
    },
    #[error(
        "ticket {ticket_id} is already bound to parent {expected_parent_id}, not {actual_parent_id:?}"
    )]
    TicketParentMismatch {
        ticket_id: TicketId,
        expected_parent_id: TicketId,
        actual_parent_id: Option<TicketId>,
    },
    #[error(
        "ticket {ticket_id} cannot declare ancestor {ancestor_ticket_id} because it would form a cycle"
    )]
    TicketParentCycle {
        ticket_id: TicketId,
        ancestor_ticket_id: TicketId,
    },
    #[error("dispatch blocked because project {0} is stopped")]
    ProjectStopped(ProjectId),
    #[error("dispatch blocked because ticket {0} is stopped")]
    TicketStopped(TicketId),
    #[error("ticket {ticket_id} already has an active or held execution: {held_by}")]
    TicketSlotOccupied {
        ticket_id: TicketId,
        held_by: ExecutionId,
    },
    #[error("agent {agent_id} already holds an active or held execution slot: {held_by}")]
    AgentSlotOccupied {
        agent_id: AgentId,
        held_by: ExecutionId,
    },
    #[error("invalid execution transition for {execution_id}: cannot move from {from:?} to {to:?}")]
    InvalidTransition {
        execution_id: ExecutionId,
        from: ExecutionOutcome,
        to: ExecutionOutcome,
    },
    #[error(
        "execution {0} is in UnknownHold and requires explicit reconciliation via reconcile_hold()"
    )]
    RequiresExplicitReconciliation(ExecutionId),
    #[error("execution {0} is not in UnknownHold (current outcome: {1:?})")]
    NotInUnknownHold(ExecutionId, ExecutionOutcome),
    #[error("{field} must not be empty")]
    EmptyReason { field: &'static str },
    #[error("execution record in UnknownHold requires a non-empty hold_reason")]
    MissingHoldReason,
    #[error("execution record in Running or Cancelling cannot carry a hold_reason")]
    UnexpectedHoldReason,
    #[error("execution record in Running cannot carry stop_requested")]
    UnexpectedStopRequested,
    #[error("execution record in Cancelling requires stop_requested")]
    MissingStopRequested,
    #[error("non-terminal execution record cannot carry a reconciliation_note")]
    UnexpectedReconciliationNote,
    #[error(
        "terminal execution record must provide both hold_reason and reconciliation_note or neither"
    )]
    InconsistentHoldReconciliation,
    #[error("execution record for {0} has self-referencing or duplicate ancestor ticket IDs")]
    InvalidAncestorChain(TicketId),
    #[error("stop control has scope {actual:?}, expected {expected:?}")]
    InvalidStopScope {
        expected: StopScope,
        actual: StopScope,
    },
    #[error(
        "ticket {ticket_id} is persisted as a root ticket and cannot be assigned parent {actual_parent_id}"
    )]
    UnexpectedTicketParent {
        ticket_id: TicketId,
        actual_parent_id: TicketId,
    },
    #[error(
        "agent {agent_id} is already bound to organization {expected_org_id}, not {actual_org_id}"
    )]
    AgentOrgMismatch {
        agent_id: AgentId,
        expected_org_id: OrgId,
        actual_org_id: OrgId,
    },
    #[error("agent {agent_id} is bound to host {expected_host_id:?}, not {actual_host_id:?}")]
    AgentHostMismatch {
        agent_id: AgentId,
        expected_host_id: Option<HostId>,
        actual_host_id: Option<HostId>,
    },
    #[error("agent {agent_id} is bound to runtime {expected_runtime:?}, not {actual_runtime:?}")]
    AgentRuntimeMismatch {
        agent_id: AgentId,
        expected_runtime: RuntimeKind,
        actual_runtime: RuntimeKind,
    },
    #[error("conflicting duplicate {scope:?} stop control for `{target_id}`")]
    ConflictingStopControl { scope: StopScope, target_id: String },
    #[error(
        "persisted execution {execution_id} cannot remain Running under an active {scope:?} stop control"
    )]
    RunningExecutionUnderStop {
        execution_id: ExecutionId,
        scope: StopScope,
    },
}
