use std::collections::{BTreeMap, BTreeSet, VecDeque};

use dispatch_kernels::domain::execution_locks as kernels;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::domain::{ExecutionOutcome, RuntimeKind, StopScope, TerminalOutcome};
use crate::ids::{AgentId, ExecutionId, HostId, OrgId, ProjectId, TicketId};
use crate::org::{Agent, AgentStatus, OrgRoster};
use crate::policy::SubtaskScope;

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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStopControl {
    scope: StopScope,
    reason: String,
}

/// Recorded stop control blocking future dispatches for a project or ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawStopControl")]
pub struct StopControl {
    scope: StopScope,
    reason: String,
}

impl TryFrom<RawStopControl> for StopControl {
    type Error = ExecutionError;

    fn try_from(raw: RawStopControl) -> Result<Self, Self::Error> {
        Self::new(raw.scope, raw.reason)
    }
}

impl StopControl {
    pub fn new(scope: StopScope, reason: impl Into<String>) -> Result<Self, ExecutionError> {
        let reason = reason.into();
        if reason.trim().is_empty() {
            return Err(ExecutionError::EmptyReason {
                field: "stop reason",
            });
        }
        Ok(Self { scope, reason })
    }

    pub const fn scope(&self) -> StopScope {
        self.scope
    }

    pub fn reason(&self) -> &str {
        &self.reason
    }
}

/// Summary of active executions affected by a `Stop Ticket` or `Stop Project` operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StopReport {
    pub scope: StopScope,
    pub transitioned_to_cancelling: Vec<ExecutionId>,
    pub already_cancelling: Vec<ExecutionId>,
    pub held_in_unknown: Vec<ExecutionId>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawExecutionRecord {
    execution_id: ExecutionId,
    org_id: OrgId,
    project_id: ProjectId,
    ticket_id: TicketId,
    #[serde(default)]
    ancestor_ticket_ids: Vec<TicketId>,
    agent_id: AgentId,
    #[serde(default)]
    host_id: Option<HostId>,
    outcome: ExecutionOutcome,
    #[serde(default)]
    stop_requested: Option<StopScope>,
    #[serde(default)]
    hold_reason: Option<String>,
    #[serde(default)]
    reconciliation_note: Option<String>,
}

/// Tracked state of a single execution attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawExecutionRecord")]
pub struct ExecutionRecord {
    execution_id: ExecutionId,
    org_id: OrgId,
    project_id: ProjectId,
    ticket_id: TicketId,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    ancestor_ticket_ids: Vec<TicketId>,
    agent_id: AgentId,
    host_id: Option<HostId>,
    outcome: ExecutionOutcome,
    stop_requested: Option<StopScope>,
    hold_reason: Option<String>,
    reconciliation_note: Option<String>,
}

impl TryFrom<RawExecutionRecord> for ExecutionRecord {
    type Error = ExecutionError;

    fn try_from(raw: RawExecutionRecord) -> Result<Self, Self::Error> {
        let mut seen_ancestors = BTreeSet::new();
        seen_ancestors.insert(&raw.ticket_id);
        for ancestor in &raw.ancestor_ticket_ids {
            if !seen_ancestors.insert(ancestor) {
                return Err(ExecutionError::InvalidAncestorChain(raw.ticket_id));
            }
        }
        kernels::validate_persisted_outcome_state(
            raw.outcome.to_kernel(),
            raw.stop_requested.map(StopScope::to_kernel),
            raw.hold_reason.is_some(),
            raw.hold_reason
                .as_deref()
                .is_some_and(|reason| reason.trim().is_empty()),
            raw.reconciliation_note.is_some(),
            raw.reconciliation_note
                .as_deref()
                .is_some_and(|note| note.trim().is_empty()),
        )
        .map_err(|err| match err {
            kernels::PersistedOutcomeError::UnexpectedStopRequested => {
                ExecutionError::UnexpectedStopRequested
            }
            kernels::PersistedOutcomeError::MissingStopRequested => {
                ExecutionError::MissingStopRequested
            }
            kernels::PersistedOutcomeError::EmptyHoldReason => ExecutionError::EmptyReason {
                field: "hold reason",
            },
            kernels::PersistedOutcomeError::MissingHoldReason => ExecutionError::MissingHoldReason,
            kernels::PersistedOutcomeError::UnexpectedHoldReason => {
                ExecutionError::UnexpectedHoldReason
            }
            kernels::PersistedOutcomeError::EmptyReconciliationNote => {
                ExecutionError::EmptyReason {
                    field: "reconciliation note",
                }
            }
            kernels::PersistedOutcomeError::UnexpectedReconciliationNote => {
                ExecutionError::UnexpectedReconciliationNote
            }
            kernels::PersistedOutcomeError::InconsistentHoldReconciliation => {
                ExecutionError::InconsistentHoldReconciliation
            }
        })?;
        Ok(Self {
            execution_id: raw.execution_id,
            org_id: raw.org_id,
            project_id: raw.project_id,
            ticket_id: raw.ticket_id,
            ancestor_ticket_ids: raw.ancestor_ticket_ids,
            agent_id: raw.agent_id,
            host_id: raw.host_id,
            outcome: raw.outcome,
            stop_requested: raw.stop_requested,
            hold_reason: raw.hold_reason,
            reconciliation_note: raw.reconciliation_note,
        })
    }
}

impl ExecutionRecord {
    /// Constructs and validates an [`ExecutionRecord`] from persisted storage fields.
    #[allow(clippy::too_many_arguments)]
    pub fn from_persisted(
        execution_id: ExecutionId,
        org_id: OrgId,
        project_id: ProjectId,
        ticket_id: TicketId,
        ancestor_ticket_ids: Vec<TicketId>,
        agent_id: AgentId,
        host_id: Option<HostId>,
        outcome: ExecutionOutcome,
        stop_requested: Option<StopScope>,
        hold_reason: Option<String>,
        reconciliation_note: Option<String>,
    ) -> Result<Self, ExecutionError> {
        Self::try_from(RawExecutionRecord {
            execution_id,
            org_id,
            project_id,
            ticket_id,
            ancestor_ticket_ids,
            agent_id,
            host_id,
            outcome,
            stop_requested,
            hold_reason,
            reconciliation_note,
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

    pub fn ancestor_ticket_ids(&self) -> &[TicketId] {
        &self.ancestor_ticket_ids
    }

    pub fn agent_id(&self) -> &AgentId {
        &self.agent_id
    }

    pub fn host_id(&self) -> Option<&HostId> {
        self.host_id.as_ref()
    }

    pub const fn outcome(&self) -> ExecutionOutcome {
        self.outcome
    }

    pub const fn stop_requested(&self) -> Option<StopScope> {
        self.stop_requested
    }

    pub fn hold_reason(&self) -> Option<&str> {
        self.hold_reason.as_deref()
    }

    pub fn reconciliation_note(&self) -> Option<&str> {
        self.reconciliation_note.as_deref()
    }
}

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
    executions: BTreeMap<ExecutionId, ExecutionRecord>,
    agent_locks: BTreeMap<AgentId, ExecutionId>,
    ticket_locks: BTreeMap<TicketId, ExecutionId>,
    project_orgs: BTreeMap<ProjectId, OrgId>,
    ticket_orgs: BTreeMap<TicketId, OrgId>,
    ticket_projects: BTreeMap<TicketId, ProjectId>,
    ticket_parents: BTreeMap<TicketId, TicketId>,
    stopped_projects: BTreeMap<ProjectId, StopControl>,
    stopped_tickets: BTreeMap<TicketId, StopControl>,
    /// Explicit descendant stop memberships keyed by `stop_ticket_tree` root ticket ID so tree
    /// stops never overwrite or clear independent direct `stopped_tickets` entries.
    stopped_ticket_trees: BTreeMap<TicketId, BTreeSet<TicketId>>,
}

impl ExecutionLocks {
    pub fn new() -> Self {
        Self::default()
    }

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

    fn resolved_ticket_org(&self, ticket_id: &TicketId) -> Option<&OrgId> {
        self.ticket_orgs.get(ticket_id).or_else(|| {
            self.ticket_projects
                .get(ticket_id)
                .and_then(|project_id| self.project_orgs.get(project_id))
        })
    }

    fn is_ticket_explicitly_stopped(&self, ticket_id: &TicketId) -> bool {
        self.stopped_tickets.contains_key(ticket_id)
            || self
                .stopped_ticket_trees
                .values()
                .any(|descendants| descendants.contains(ticket_id))
    }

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

    /// Computes all tickets reachable from `start` in one or more upward steps across the
    /// combined ancestor graph (`ticket_parents`, active `stopped_ticket_trees` memberships
    /// `descendant -> root`, and proposed `proposed_chain` edges `chain[i] -> chain[i + 1]`).
    fn combined_ancestors<'a>(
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

    fn validate_hierarchy(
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

    fn find_stopped_ancestor(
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

    /// Transitions a `Running` execution into `Cancelling` while retaining all ownership locks.
    ///
    /// For `UnknownHold` executions, preserves `UnknownHold` (never releasing locks) while
    /// recording or upgrading `stop_requested` (`None -> Some(scope)`, `Ticket -> Project`), matching
    /// `stop_project` and `stop_ticket`.
    pub fn request_cancel(
        &mut self,
        execution_id: &ExecutionId,
        scope: StopScope,
    ) -> Result<ExecutionOutcome, ExecutionError> {
        let record = self
            .executions
            .get_mut(execution_id)
            .ok_or_else(|| ExecutionError::ExecutionNotFound(execution_id.clone()))?;

        let current = kernels::OutcomeState {
            outcome: record.outcome.to_kernel(),
            stop_requested: record.stop_requested.map(StopScope::to_kernel),
        };
        let result = kernels::transition_outcome(
            current,
            kernels::ExecutionTransition::RequestCancel(scope.to_kernel()),
        )
        .map_err(|err| match err {
            kernels::TransitionError::InvalidTransition { from, to } => {
                ExecutionError::InvalidTransition {
                    execution_id: execution_id.clone(),
                    from: ExecutionOutcome::from_kernel(from),
                    to: ExecutionOutcome::from_kernel(to),
                }
            }
            kernels::TransitionError::RequiresExplicitReconciliation => {
                ExecutionError::RequiresExplicitReconciliation(execution_id.clone())
            }
            kernels::TransitionError::NotInUnknownHold(current_outcome) => {
                ExecutionError::NotInUnknownHold(
                    execution_id.clone(),
                    ExecutionOutcome::from_kernel(current_outcome),
                )
            }
        })?;
        record.outcome = ExecutionOutcome::from_kernel(result.next.outcome);
        record.stop_requested = result.next.stop_requested.map(StopScope::from_kernel);
        Ok(record.outcome)
    }

    /// Places a `Running` or `Cancelling` execution into `UnknownHold` when remote status cannot
    /// be confirmed. Ownership locks remain held and auto-replay stays disabled.
    pub fn mark_unknown_hold(
        &mut self,
        execution_id: &ExecutionId,
        reason: impl Into<String>,
    ) -> Result<(), ExecutionError> {
        let reason = reason.into();
        if reason.trim().is_empty() {
            return Err(ExecutionError::EmptyReason {
                field: "hold reason",
            });
        }

        let record = self
            .executions
            .get_mut(execution_id)
            .ok_or_else(|| ExecutionError::ExecutionNotFound(execution_id.clone()))?;

        let current = kernels::OutcomeState {
            outcome: record.outcome.to_kernel(),
            stop_requested: record.stop_requested.map(StopScope::to_kernel),
        };
        let result =
            kernels::transition_outcome(current, kernels::ExecutionTransition::MarkUnknownHold)
                .map_err(|err| match err {
                    kernels::TransitionError::InvalidTransition { from, to } => {
                        ExecutionError::InvalidTransition {
                            execution_id: execution_id.clone(),
                            from: ExecutionOutcome::from_kernel(from),
                            to: ExecutionOutcome::from_kernel(to),
                        }
                    }
                    kernels::TransitionError::RequiresExplicitReconciliation => {
                        ExecutionError::RequiresExplicitReconciliation(execution_id.clone())
                    }
                    kernels::TransitionError::NotInUnknownHold(current_outcome) => {
                        ExecutionError::NotInUnknownHold(
                            execution_id.clone(),
                            ExecutionOutcome::from_kernel(current_outcome),
                        )
                    }
                })?;
        record.outcome = ExecutionOutcome::from_kernel(result.next.outcome);
        record.stop_requested = result.next.stop_requested.map(StopScope::from_kernel);
        record.hold_reason = Some(reason);
        Ok(())
    }

    /// Confirms a terminal outcome (`Completed`, `Failed`, or `Cancelled`) for a `Running` or
    /// `Cancelling` execution, releasing its agent and ticket locks.
    ///
    /// Executions in `UnknownHold` are rejected here and must go through [`Self::reconcile_hold`].
    pub fn finish(
        &mut self,
        execution_id: &ExecutionId,
        terminal: TerminalOutcome,
    ) -> Result<(), ExecutionError> {
        let (agent_id, ticket_id, release_locks) = {
            let record = self
                .executions
                .get_mut(execution_id)
                .ok_or_else(|| ExecutionError::ExecutionNotFound(execution_id.clone()))?;

            let current = kernels::OutcomeState {
                outcome: record.outcome.to_kernel(),
                stop_requested: record.stop_requested.map(StopScope::to_kernel),
            };
            let result = kernels::transition_outcome(
                current,
                kernels::ExecutionTransition::Finish(terminal.to_kernel()),
            )
            .map_err(|err| match err {
                kernels::TransitionError::InvalidTransition { from, to } => {
                    ExecutionError::InvalidTransition {
                        execution_id: execution_id.clone(),
                        from: ExecutionOutcome::from_kernel(from),
                        to: ExecutionOutcome::from_kernel(to),
                    }
                }
                kernels::TransitionError::RequiresExplicitReconciliation => {
                    ExecutionError::RequiresExplicitReconciliation(execution_id.clone())
                }
                kernels::TransitionError::NotInUnknownHold(current_outcome) => {
                    ExecutionError::NotInUnknownHold(
                        execution_id.clone(),
                        ExecutionOutcome::from_kernel(current_outcome),
                    )
                }
            })?;
            record.outcome = ExecutionOutcome::from_kernel(result.next.outcome);
            record.stop_requested = result.next.stop_requested.map(StopScope::from_kernel);
            (
                record.agent_id.clone(),
                record.ticket_id.clone(),
                result.release_locks,
            )
        };

        if release_locks {
            self.release_locks(execution_id, &agent_id, &ticket_id);
        }
        Ok(())
    }

    /// Explicitly reconciles an `UnknownHold` execution to a confirmed terminal outcome and
    /// releases its ownership locks.
    pub fn reconcile_hold(
        &mut self,
        execution_id: &ExecutionId,
        terminal: TerminalOutcome,
        resolution_note: impl Into<String>,
    ) -> Result<(), ExecutionError> {
        let resolution_note = resolution_note.into();
        if resolution_note.trim().is_empty() {
            return Err(ExecutionError::EmptyReason {
                field: "reconciliation note",
            });
        }

        let (agent_id, ticket_id, release_locks) = {
            let record = self
                .executions
                .get_mut(execution_id)
                .ok_or_else(|| ExecutionError::ExecutionNotFound(execution_id.clone()))?;

            let current = kernels::OutcomeState {
                outcome: record.outcome.to_kernel(),
                stop_requested: record.stop_requested.map(StopScope::to_kernel),
            };
            let result = kernels::transition_outcome(
                current,
                kernels::ExecutionTransition::ReconcileHold(terminal.to_kernel()),
            )
            .map_err(|err| match err {
                kernels::TransitionError::NotInUnknownHold(current_outcome) => {
                    ExecutionError::NotInUnknownHold(
                        execution_id.clone(),
                        ExecutionOutcome::from_kernel(current_outcome),
                    )
                }
                kernels::TransitionError::InvalidTransition { from, to } => {
                    ExecutionError::InvalidTransition {
                        execution_id: execution_id.clone(),
                        from: ExecutionOutcome::from_kernel(from),
                        to: ExecutionOutcome::from_kernel(to),
                    }
                }
                kernels::TransitionError::RequiresExplicitReconciliation => {
                    ExecutionError::RequiresExplicitReconciliation(execution_id.clone())
                }
            })?;
            record.outcome = ExecutionOutcome::from_kernel(result.next.outcome);
            record.stop_requested = result.next.stop_requested.map(StopScope::from_kernel);
            record.reconciliation_note = Some(resolution_note);
            (
                record.agent_id.clone(),
                record.ticket_id.clone(),
                result.release_locks,
            )
        };

        if release_locks {
            self.release_locks(execution_id, &agent_id, &ticket_id);
        }
        Ok(())
    }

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

    fn collect_tracked_descendants(&self, mut roots: BTreeSet<TicketId>) -> BTreeSet<TicketId> {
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

    fn propagate_ticket_stop_to_executions(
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

    fn has_recorded_ancestor(&self, start: &TicketId, target: &TicketId) -> bool {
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

    fn release_locks(
        &mut self,
        execution_id: &ExecutionId,
        agent_id: &AgentId,
        ticket_id: &TicketId,
    ) {
        let Some(k_outcome) = self
            .executions
            .get(execution_id)
            .map(|record| record.outcome.to_kernel())
        else {
            return;
        };
        if self.agent_locks.get(agent_id).is_some_and(|held| {
            kernels::should_release_slot_key(agent_id, held, agent_id, execution_id, k_outcome)
        }) {
            self.agent_locks.remove(agent_id);
        }
        if self.ticket_locks.get(ticket_id).is_some_and(|held| {
            kernels::should_release_slot_key(ticket_id, held, ticket_id, execution_id, k_outcome)
        }) {
            self.ticket_locks.remove(ticket_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{ActionType, RuntimeKind};
    use crate::ids::{OrgId, ProductId, TeamId};
    use crate::org::{Organization, Team};
    use crate::policy::{PolicyScope, ProductPolicy, ProjectScope, RepoIdentifier};

    struct TestFixture {
        roster: OrgRoster,
        product: ProductPolicy,
    }

    impl TestFixture {
        fn new() -> Self {
            let mut roster = OrgRoster::new();
            let org = OrgId::new("org_1").unwrap();
            let team = TeamId::new("team_1").unwrap();
            roster
                .register_organization(Organization::new(org.clone(), "Acme", "acme").unwrap())
                .unwrap();
            roster
                .register_team(Team::new(team.clone(), org.clone(), "Core", "CORE").unwrap())
                .unwrap();

            let shared_host = HostId::new("host_worker_1").unwrap();
            for (id, runtime, host) in [
                (
                    "antigravity_a",
                    RuntimeKind::Antigravity,
                    Some(shared_host.clone()),
                ),
                ("antigravity_b", RuntimeKind::Antigravity, Some(shared_host)),
                ("codex_1", RuntimeKind::Codex, None),
                ("codex_free", RuntimeKind::Codex, None),
                ("agent_1", RuntimeKind::Codex, None),
                ("agent_2", RuntimeKind::Codex, None),
                ("agent_3", RuntimeKind::Codex, None),
                ("agent_4", RuntimeKind::Codex, None),
            ] {
                let agent = match host {
                    Some(h) => Agent::new_with_host(
                        AgentId::new(id).unwrap(),
                        org.clone(),
                        team.clone(),
                        id,
                        "eng",
                        runtime,
                        h,
                    )
                    .unwrap(),
                    None => Agent::new(
                        AgentId::new(id).unwrap(),
                        org.clone(),
                        team.clone(),
                        id,
                        "eng",
                        runtime,
                    )
                    .unwrap(),
                };
                roster.register_agent(agent).unwrap();
            }

            let product = ProductPolicy::new(
                org,
                ProductId::new("prod_1").unwrap(),
                PolicyScope::new(
                    [RepoIdentifier::parse("acme/dispatch").unwrap()],
                    [],
                    [ActionType::ReadRepo],
                )
                .unwrap(),
            );
            Self { roster, product }
        }

        fn project(&self, id: &str) -> ProjectScope {
            ProjectScope::derive(
                ProjectId::new(id).unwrap(),
                &self.product,
                self.product.scope.clone(),
            )
            .unwrap()
        }

        fn subtask(&self, project: &ProjectScope, ticket: &str) -> SubtaskScope {
            SubtaskScope::derive(
                TicketId::new(ticket).unwrap(),
                project,
                self.product.scope.clone(),
            )
            .unwrap()
        }
    }

    #[test]
    fn enforces_single_slot_per_agent_and_ticket_while_allowing_concurrent_agents_on_same_host() {
        let fx = TestFixture::new();
        let g1 = fx.project("g1");
        let t1 = fx.subtask(&g1, "t1");
        let t2 = fx.subtask(&g1, "t2");
        let t3 = fx.subtask(&g1, "t3");

        let mut locks = ExecutionLocks::new();
        locks
            .acquire_slot_verified(
                ExecutionId::new("run_1").unwrap(),
                &t1,
                &AgentId::new("antigravity_a").unwrap(),
                &fx.roster,
            )
            .expect("first run acquires agent + ticket slots");

        // Same agent cannot acquire a second concurrent slot.
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_2").unwrap(),
                &t2,
                &AgentId::new("antigravity_a").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::AgentSlotOccupied {
                agent_id: AgentId::new("antigravity_a").unwrap(),
                held_by: ExecutionId::new("run_1").unwrap(),
            })
        );

        // Same ticket cannot be dispatched onto a different agent while `run_1` holds it.
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_dup_ticket").unwrap(),
                &t1,
                &AgentId::new("codex_1").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketSlotOccupied {
                ticket_id: TicketId::new("t1").unwrap(),
                held_by: ExecutionId::new("run_1").unwrap(),
            })
        );

        // Distinct agent bound to the same optional HostId can run concurrently on another ticket.
        locks
            .acquire_slot_verified(
                ExecutionId::new("run_3").unwrap(),
                &t2,
                &AgentId::new("antigravity_b").unwrap(),
                &fx.roster,
            )
            .expect("distinct agent on same host runs concurrently");

        // Agent without a host binding also proceeds concurrently.
        locks
            .acquire_slot_verified(
                ExecutionId::new("run_4").unwrap(),
                &t3,
                &AgentId::new("codex_1").unwrap(),
                &fx.roster,
            )
            .expect("independent agent runs concurrently");

        // Finishing `run_1` as Failed releases agent and ticket locks.
        locks
            .finish(&ExecutionId::new("run_1").unwrap(), TerminalOutcome::Failed)
            .expect("failed releases lock");
        assert!(!locks.is_agent_locked(&AgentId::new("antigravity_a").unwrap()));
        assert!(!locks.is_ticket_locked(&TicketId::new("t1").unwrap()));

        // Now `antigravity_a` can acquire a fresh execution on `t1`.
        locks
            .acquire_slot_verified(
                ExecutionId::new("run_5").unwrap(),
                &t1,
                &AgentId::new("antigravity_a").unwrap(),
                &fx.roster,
            )
            .expect("agent and ticket now available");
    }

    #[test]
    fn cancelling_and_unknown_hold_retain_all_locks_and_never_auto_replay() {
        let fx = TestFixture::new();
        let g1 = fx.project("g1");
        let t1 = fx.subtask(&g1, "t1");
        let t2 = fx.subtask(&g1, "t2");

        let mut locks = ExecutionLocks::new();
        let run1 = ExecutionId::new("run_1").unwrap();
        let agent = AgentId::new("antigravity_a").unwrap();
        let ticket = TicketId::new("t1").unwrap();

        locks
            .acquire_slot_verified(run1.clone(), &t1, &agent, &fx.roster)
            .unwrap();

        // Transition to Cancelling: agent and ticket locks stay held; no auto-replay.
        assert_eq!(
            locks.request_cancel(&run1, StopScope::Ticket).unwrap(),
            ExecutionOutcome::Cancelling
        );
        assert!(locks.is_agent_locked(&agent));
        assert!(locks.is_ticket_locked(&ticket));
        assert!(!locks.can_auto_replay(&run1));

        // Another agent cannot redispatch `t1` while `run_1` is still Cancelling.
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_redispatch").unwrap(),
                &t1,
                &AgentId::new("codex_free").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketSlotOccupied {
                ticket_id: ticket.clone(),
                held_by: run1.clone(),
            })
        );

        // Transition Cancelling -> UnknownHold when cancel ACK times out: locks STILL held.
        locks
            .mark_unknown_hold(&run1, "worker disconnected before cancel acknowledgement")
            .unwrap();
        assert!(locks.is_agent_locked(&agent));
        assert!(locks.is_ticket_locked(&ticket));
        assert!(!locks.can_auto_replay(&run1));

        // Neither the same agent on another ticket nor another agent on `t1` may start.
        assert!(matches!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_2").unwrap(),
                &t2,
                &agent,
                &fx.roster,
            ),
            Err(ExecutionError::AgentSlotOccupied { .. })
        ));
        assert!(matches!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_3").unwrap(),
                &t1,
                &AgentId::new("codex_free").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketSlotOccupied { .. })
        ));

        // Normal `finish` refuses UnknownHold; must use explicit `reconcile_hold`.
        assert_eq!(
            locks.finish(&run1, TerminalOutcome::Cancelled),
            Err(ExecutionError::RequiresExplicitReconciliation(run1.clone()))
        );
        assert!(locks.is_agent_locked(&agent));

        // Explicit reconciliation confirms Cancelled and releases all locks.
        locks
            .reconcile_hold(
                &run1,
                TerminalOutcome::Cancelled,
                "verified process exited cleanly on host",
            )
            .unwrap();
        assert_eq!(
            locks.execution(&run1).unwrap().outcome(),
            ExecutionOutcome::Cancelled
        );
        assert!(!locks.is_agent_locked(&agent));
        assert!(!locks.is_ticket_locked(&ticket));
    }

    #[test]
    fn stop_project_blocks_all_child_subtask_dispatches_and_transitions_active_work() {
        let fx = TestFixture::new();
        let g1 = fx.project("proj_1");
        let g2 = fx.project("proj_2");
        let sub1 = fx.subtask(&g1, "sub_1");
        let sub2 = fx.subtask(&g1, "sub_2");
        let sub3 = fx.subtask(&g1, "sub_3");
        let sub4 = fx.subtask(&g1, "sub_4");
        let sub9 = fx.subtask(&g2, "sub_9");
        let sub1_wrong_project = fx.subtask(&g2, "sub_1");

        let mut locks = ExecutionLocks::new();
        locks
            .acquire_slot_verified(
                ExecutionId::new("run_a").unwrap(),
                &sub1,
                &AgentId::new("agent_1").unwrap(),
                &fx.roster,
            )
            .unwrap();
        locks
            .acquire_slot_verified(
                ExecutionId::new("run_b").unwrap(),
                &sub2,
                &AgentId::new("agent_2").unwrap(),
                &fx.roster,
            )
            .unwrap();
        locks
            .acquire_slot_verified(
                ExecutionId::new("run_other").unwrap(),
                &sub9,
                &AgentId::new("agent_3").unwrap(),
                &fx.roster,
            )
            .unwrap();

        locks
            .mark_unknown_hold(&ExecutionId::new("run_b").unwrap(), "network partition")
            .unwrap();

        let report = locks
            .stop_project(ProjectId::new("proj_1").unwrap(), "operator requested halt")
            .unwrap();
        assert_eq!(report.scope, StopScope::Project);
        assert_eq!(
            report.transitioned_to_cancelling,
            vec![ExecutionId::new("run_a").unwrap()]
        );
        assert_eq!(
            report.held_in_unknown,
            vec![ExecutionId::new("run_b").unwrap()]
        );

        // Audit trail records StopScope::Project even on UnknownHold executions.
        assert_eq!(
            locks
                .execution(&ExecutionId::new("run_b").unwrap())
                .unwrap()
                .stop_requested(),
            Some(StopScope::Project)
        );

        // Unrelated proj_2 execution stays Running untouched.
        assert_eq!(
            locks
                .execution(&ExecutionId::new("run_other").unwrap())
                .unwrap()
                .outcome(),
            ExecutionOutcome::Running
        );

        // Any new subtask dispatch under proj_1 is blocked immediately.
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_c").unwrap(),
                &sub3,
                &AgentId::new("agent_4").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::ProjectStopped(
                ProjectId::new("proj_1").unwrap()
            ))
        );

        // Smuggling `sub_1` under a different project_id is rejected by ticket-project binding.
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_smuggle").unwrap(),
                &sub1_wrong_project,
                &AgentId::new("agent_4").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketProjectMismatch {
                ticket_id: TicketId::new("sub_1").unwrap(),
                expected_project_id: ProjectId::new("proj_1").unwrap(),
                actual_project_id: ProjectId::new("proj_2").unwrap(),
            })
        );

        // Locks for `run_a` (Cancelling) and `run_b` (UnknownHold) remain held even if project resumes.
        assert!(locks.resume_project(&ProjectId::new("proj_1").unwrap()));
        assert!(locks.is_agent_locked(&AgentId::new("agent_1").unwrap()));
        assert!(locks.is_agent_locked(&AgentId::new("agent_2").unwrap()));
        assert!(matches!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_d").unwrap(),
                &sub4,
                &AgentId::new("agent_1").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::AgentSlotOccupied { .. })
        ));
        assert!(matches!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_e").unwrap(),
                &sub1,
                &AgentId::new("agent_4").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketSlotOccupied { .. })
        ));

        // Confirm cancellation of `run_a` releases `agent_1` and `sub_1`.
        locks
            .finish(
                &ExecutionId::new("run_a").unwrap(),
                TerminalOutcome::Cancelled,
            )
            .unwrap();
        assert!(!locks.is_agent_locked(&AgentId::new("agent_1").unwrap()));
        assert!(!locks.is_ticket_locked(&TicketId::new("sub_1").unwrap()));
    }

    #[test]
    fn stop_ticket_blocks_existing_and_newly_derived_descendant_subtasks() {
        let fx = TestFixture::new();
        let g1 = fx.project("proj_1");
        let parent_subtask = fx.subtask(&g1, "t_parent");
        let child_subtask = parent_subtask
            .narrow_child(TicketId::new("t_child").unwrap(), fx.product.scope.clone())
            .unwrap();

        let mut locks = ExecutionLocks::new();
        locks
            .acquire_slot_verified(
                ExecutionId::new("run_1").unwrap(),
                &parent_subtask,
                &AgentId::new("agent_1").unwrap(),
                &fx.roster,
            )
            .unwrap();

        // Stop `t_parent` before `t_child_late` is even derived.
        let report = locks
            .stop_ticket(
                TicketId::new("t_parent").unwrap(),
                "parent ticket cancelled",
            )
            .unwrap();
        assert_eq!(
            report.transitioned_to_cancelling,
            vec![ExecutionId::new("run_1").unwrap()]
        );

        // Both pre-existing child AND newly derived child of stopped `t_parent` are blocked.
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_2").unwrap(),
                &child_subtask,
                &AgentId::new("agent_2").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketStopped(
                TicketId::new("t_parent").unwrap()
            ))
        );

        // Grandchild derived through an undispatched middle ticket is also blocked by Stop Ticket.
        let t_gp = fx.subtask(&g1, "t_gp");
        let t_mid = t_gp
            .narrow_child(TicketId::new("t_mid").unwrap(), fx.product.scope.clone())
            .unwrap();
        let t_leaf_running = t_mid
            .narrow_child(
                TicketId::new("t_leaf_running").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let t_leaf_late = t_mid
            .narrow_child(
                TicketId::new("t_leaf_late").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();

        // Dispatch `t_leaf_running` even though `t_mid` never ran.
        locks
            .acquire_slot_verified(
                ExecutionId::new("run_leaf").unwrap(),
                &t_leaf_running,
                &AgentId::new("agent_3").unwrap(),
                &fx.roster,
            )
            .unwrap();

        // Stopping `t_gp` transitions already-running `t_leaf_running`, reports `t_mid` and
        // `t_leaf_running` as stopped via ancestor walk, and blocks `t_leaf_late`.
        let gp_report = locks
            .stop_ticket(
                TicketId::new("t_gp").unwrap(),
                "grandparent ticket cancelled",
            )
            .unwrap();
        assert_eq!(
            gp_report.transitioned_to_cancelling,
            vec![ExecutionId::new("run_leaf").unwrap()]
        );
        assert!(locks.is_ticket_stopped(&TicketId::new("t_mid").unwrap()));
        assert!(locks.is_ticket_stopped(&TicketId::new("t_leaf_running").unwrap()));
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_leaf_late").unwrap(),
                &t_leaf_late,
                &AgentId::new("agent_4").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketStopped(
                TicketId::new("t_gp").unwrap()
            ))
        );

        // Resuming `t_gp` symmetrically clears the inherited stop on `t_mid` and `t_leaf_late`.
        assert!(locks.resume_ticket(&TicketId::new("t_gp").unwrap()));
        assert!(!locks.is_ticket_stopped(&TicketId::new("t_gp").unwrap()));
        assert!(!locks.is_ticket_stopped(&TicketId::new("t_mid").unwrap()));
        locks
            .acquire_slot_verified(
                ExecutionId::new("run_leaf_resumed").unwrap(),
                &t_leaf_late,
                &AgentId::new("agent_4").unwrap(),
                &fx.roster,
            )
            .expect("resuming root ticket symmetrically unblocks descendants");

        // Ancestor project consistency: `t_gp` is bound to `proj_1`, so a child claiming `proj_2`
        // with `t_gp` in its ancestor chain is rejected.
        let g2 = fx.project("proj_2");
        let t_gp_g2 = fx.subtask(&g2, "t_gp");
        let t_child_wrong_project = t_gp_g2
            .narrow_child(
                TicketId::new("t_child_wrong_project").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_wrong_project").unwrap(),
                &t_child_wrong_project,
                &AgentId::new("codex_1").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketProjectMismatch {
                ticket_id: TicketId::new("t_gp").unwrap(),
                expected_project_id: ProjectId::new("proj_1").unwrap(),
                actual_project_id: ProjectId::new("proj_2").unwrap(),
            })
        );

        // Conflicting parent edge (e.g. dispatching tracked `t_leaf_late` with stripped ancestry)
        // is rejected with TicketParentMismatch.
        let t_leaf_late_top = fx.subtask(&g1, "t_leaf_late");
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_stripped_parent").unwrap(),
                &t_leaf_late_top,
                &AgentId::new("codex_free").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketParentMismatch {
                ticket_id: TicketId::new("t_leaf_late").unwrap(),
                expected_parent_id: TicketId::new("t_mid").unwrap(),
                actual_parent_id: None,
            })
        );

        // Truncated ancestry (`t_leaf_late -> [t_mid]` omitting `t_gp`) is rejected because
        // `t_mid` already has recorded parent `t_gp`.
        let t_mid_fake_root = fx.subtask(&g1, "t_mid");
        let t_leaf_truncated = t_mid_fake_root
            .narrow_child(
                TicketId::new("t_leaf_late").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_truncated_parent").unwrap(),
                &t_leaf_truncated,
                &AgentId::new("codex_free").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketParentMismatch {
                ticket_id: TicketId::new("t_mid").unwrap(),
                expected_parent_id: TicketId::new("t_gp").unwrap(),
                actual_parent_id: None,
            })
        );

        // Cyclic parent inversion (`t_gp` claiming parent `t_mid` when `t_mid -> t_gp`) is rejected.
        let t_gp_inverted = t_mid_fake_root
            .narrow_child(TicketId::new("t_gp").unwrap(), fx.product.scope.clone())
            .unwrap();
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_cyclic_parent").unwrap(),
                &t_gp_inverted,
                &AgentId::new("codex_free").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketParentCycle {
                ticket_id: TicketId::new("t_gp").unwrap(),
                ancestor_ticket_id: TicketId::new("t_mid").unwrap(),
            })
        );

        // A first-seen truncated chain does NOT freeze `t_mid_learn` as an immutable root: a later
        // full chain `[t_mid_learn, t_gp_learn]` is accepted, records `t_mid_learn -> t_gp_learn`,
        // rejects subsequent truncated chains, and propagates `stop_ticket(t_gp_learn)`.
        let t_mid_learn_trunc = fx.subtask(&g1, "t_mid_learn");
        let t_leaf_learn_1 = t_mid_learn_trunc
            .narrow_child(
                TicketId::new("t_leaf_learn_1").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let run_learn_1 = ExecutionId::new("run_learn_1").unwrap();
        locks
            .acquire_slot_verified(
                run_learn_1.clone(),
                &t_leaf_learn_1,
                &AgentId::new("codex_free").unwrap(),
                &fx.roster,
            )
            .unwrap();
        locks
            .finish(&run_learn_1, TerminalOutcome::Completed)
            .unwrap();

        let t_gp_learn = fx.subtask(&g1, "t_gp_learn");
        let t_mid_learn_full = t_gp_learn
            .narrow_child(
                TicketId::new("t_mid_learn").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let t_leaf_learn_2 = t_mid_learn_full
            .narrow_child(
                TicketId::new("t_leaf_learn_2").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let run_learn_2 = ExecutionId::new("run_learn_2").unwrap();
        locks
            .acquire_slot_verified(
                run_learn_2.clone(),
                &t_leaf_learn_2,
                &AgentId::new("codex_free").unwrap(),
                &fx.roster,
            )
            .unwrap();
        locks
            .finish(&run_learn_2, TerminalOutcome::Completed)
            .unwrap();

        // Now that `t_mid_learn -> t_gp_learn` is learned, truncated `[t_mid_learn]` is rejected
        // and stopping `t_gp_learn` blocks `t_mid_learn` and its children.
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_learn_trunc_after").unwrap(),
                &t_leaf_learn_1,
                &AgentId::new("codex_free").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketParentMismatch {
                ticket_id: TicketId::new("t_mid_learn").unwrap(),
                expected_parent_id: TicketId::new("t_gp_learn").unwrap(),
                actual_parent_id: None,
            })
        );
        locks
            .stop_ticket(TicketId::new("t_gp_learn").unwrap(), "stop learned gp")
            .unwrap();
        assert!(locks.is_ticket_stopped(&TicketId::new("t_mid_learn").unwrap()));
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_learn_stopped").unwrap(),
                &t_leaf_learn_2,
                &AgentId::new("codex_free").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketStopped(
                TicketId::new("t_gp_learn").unwrap()
            ))
        );

        // Stop-then-learn order: when `stop_ticket(t_gp_stl)` is active BEFORE `t_mid_stl ->
        // t_gp_stl` is learned, a rejected fuller dispatch `[t_mid_stl, t_gp_stl]` MUST remain
        // strictly side-effect-free (never mutating `ticket_parents`, `ticket_projects`, or silently
        // cancelling `run_stl_1` while discarding a `StopReport`). Explicitly calling
        // `bind_ticket_hierarchy` commits the edge, transitions `run_stl_1` to `Cancelling`, and
        // returns the `StopReport` directly.
        let t_mid_stl_trunc = fx.subtask(&g1, "t_mid_stl");
        let t_leaf_stl_1 = t_mid_stl_trunc
            .narrow_child(
                TicketId::new("t_leaf_stl_1").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let run_stl_1 = ExecutionId::new("run_stl_1").unwrap();
        locks
            .acquire_slot_verified(
                run_stl_1.clone(),
                &t_leaf_stl_1,
                &AgentId::new("codex_free").unwrap(),
                &fx.roster,
            )
            .unwrap();
        locks
            .stop_ticket(
                TicketId::new("t_gp_stl").unwrap(),
                "stop gp before parent link learned",
            )
            .unwrap();
        assert_eq!(
            locks.execution(&run_stl_1).unwrap().outcome,
            ExecutionOutcome::Running
        );

        let t_gp_stl = fx.subtask(&g1, "t_gp_stl");
        let t_mid_stl_full = t_gp_stl
            .narrow_child(
                TicketId::new("t_mid_stl").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let t_leaf_stl_2 = t_mid_stl_full
            .narrow_child(
                TicketId::new("t_leaf_stl_2").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let snapshot_before_rejected_stl = locks.clone();
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_stl_2").unwrap(),
                &t_leaf_stl_2,
                &AgentId::new("codex_1").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketStopped(
                TicketId::new("t_gp_stl").unwrap()
            ))
        );
        // Zero silent mutations on error: state is bit-for-bit identical and `run_stl_1` stays Running.
        assert_eq!(locks, snapshot_before_rejected_stl);
        assert_eq!(
            locks.execution(&run_stl_1).unwrap().outcome,
            ExecutionOutcome::Running
        );
        assert!(!locks.is_ticket_stopped(&TicketId::new("t_mid_stl").unwrap()));

        // Explicit `bind_ticket_hierarchy` commits `t_mid_stl -> t_gp_stl` and returns the
        // `StopReport` containing `run_stl_1` without losing remote cancel visibility.
        let stl_report = locks
            .bind_ticket_hierarchy(
                g1.project_id().clone(),
                TicketId::new("t_mid_stl").unwrap(),
                vec![TicketId::new("t_gp_stl").unwrap()],
            )
            .unwrap();
        assert_eq!(
            stl_report.transitioned_to_cancelling,
            vec![run_stl_1.clone()]
        );
        assert_eq!(
            locks.execution(&run_stl_1).unwrap().outcome,
            ExecutionOutcome::Cancelling
        );
        assert!(
            locks
                .cancelling_executions()
                .iter()
                .any(|record| record.execution_id == run_stl_1)
        );
        assert!(locks.is_ticket_stopped(&TicketId::new("t_mid_stl").unwrap()));
        // A subsequent truncated dispatch under `t_mid_stl` is now rejected.
        let t_leaf_stl_3 = t_mid_stl_trunc
            .narrow_child(
                TicketId::new("t_leaf_stl_3").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_stl_3").unwrap(),
                &t_leaf_stl_3,
                &AgentId::new("codex_1").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketParentMismatch {
                ticket_id: TicketId::new("t_mid_stl").unwrap(),
                expected_parent_id: TicketId::new("t_gp_stl").unwrap(),
                actual_parent_id: None,
            })
        );
        locks
            .finish(&run_stl_1, TerminalOutcome::Cancelled)
            .unwrap();

        // Independent authoritative registration via `bind_ticket_hierarchy` propagates stops
        // strictly to the newly linked descendant subtree (not pre-existing already-cancelling
        // sibling branches under the same stopped ancestor) and returns a StopReport directly.
        let t_gp_bind = fx.subtask(&g1, "t_gp_bind");
        let t_sib_bind = t_gp_bind
            .narrow_child(
                TicketId::new("t_sib_bind").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let run_sib_bind = ExecutionId::new("run_sib_bind").unwrap();
        locks
            .acquire_slot_verified(
                run_sib_bind.clone(),
                &t_sib_bind,
                &AgentId::new("codex_1").unwrap(),
                &fx.roster,
            )
            .unwrap();

        let t_mid_bind_trunc = fx.subtask(&g1, "t_mid_bind");
        let t_leaf_bind = t_mid_bind_trunc
            .narrow_child(
                TicketId::new("t_leaf_bind").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let run_bind = ExecutionId::new("run_bind").unwrap();
        locks
            .acquire_slot_verified(
                run_bind.clone(),
                &t_leaf_bind,
                &AgentId::new("codex_free").unwrap(),
                &fx.roster,
            )
            .unwrap();
        let stop_gp_report = locks
            .stop_ticket(TicketId::new("t_gp_bind").unwrap(), "stop gp for bind")
            .unwrap();
        assert_eq!(
            stop_gp_report.transitioned_to_cancelling,
            vec![run_sib_bind.clone()]
        );
        let report = locks
            .bind_ticket_hierarchy(
                g1.project_id().clone(),
                TicketId::new("t_mid_bind").unwrap(),
                vec![TicketId::new("t_gp_bind").unwrap()],
            )
            .unwrap();
        assert_eq!(report.transitioned_to_cancelling, vec![run_bind.clone()]);
        assert!(
            report.already_cancelling.is_empty(),
            "unrelated pre-existing sibling run should not be re-reported"
        );
        assert_eq!(
            locks.execution(&run_bind).unwrap().outcome,
            ExecutionOutcome::Cancelling
        );
        locks.finish(&run_bind, TerminalOutcome::Cancelled).unwrap();
        locks
            .finish(&run_sib_bind, TerminalOutcome::Cancelled)
            .unwrap();

        // Even when NEITHER `t_mid_fresh` nor any sibling ever ran before `stop_ticket(t_gp_fresh)`,
        // `t_leaf_fresh` carries the full ancestor chain `[t_mid_fresh, t_gp_fresh]` and is blocked!
        let t_gp_fresh = fx.subtask(&g1, "t_gp_fresh");
        locks
            .stop_ticket(
                TicketId::new("t_gp_fresh").unwrap(),
                "stopped before decomposition",
            )
            .unwrap();
        let t_mid_fresh = t_gp_fresh
            .narrow_child(
                TicketId::new("t_mid_fresh").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let t_leaf_fresh = t_mid_fresh
            .narrow_child(
                TicketId::new("t_leaf_fresh").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_leaf_fresh").unwrap(),
                &t_leaf_fresh,
                &AgentId::new("codex_1").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketStopped(
                TicketId::new("t_gp_fresh").unwrap()
            ))
        );
    }

    #[test]
    fn execution_record_deserialize_enforces_hold_and_reconciliation_invariants() {
        let missing_org = r#"{
            "execution_id": "run_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "running"
        }"#;
        assert!(serde_json::from_str::<ExecutionRecord>(missing_org).is_err());

        let missing_reason = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "unknown_hold"
        }"#;
        assert!(serde_json::from_str::<ExecutionRecord>(missing_reason).is_err());

        let running_with_hold = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "running",
            "hold_reason": "stale reason"
        }"#;
        assert!(serde_json::from_str::<ExecutionRecord>(running_with_hold).is_err());

        let cancelling_with_reconciliation = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "cancelling",
            "reconciliation_note": "premature note"
        }"#;
        assert!(serde_json::from_str::<ExecutionRecord>(cancelling_with_reconciliation).is_err());

        let running_with_stop = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "running",
            "stop_requested": "ticket"
        }"#;
        assert!(serde_json::from_str::<ExecutionRecord>(running_with_stop).is_err());

        let terminal_hold_without_note = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "cancelled",
            "hold_reason": "lost worker"
        }"#;
        assert!(serde_json::from_str::<ExecutionRecord>(terminal_hold_without_note).is_err());

        let terminal_note_without_hold = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "completed",
            "reconciliation_note": "verified"
        }"#;
        assert!(serde_json::from_str::<ExecutionRecord>(terminal_note_without_hold).is_err());

        let duplicate_ancestors = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "ancestor_ticket_ids": ["t0", "t0"],
            "agent_id": "a1",
            "outcome": "running"
        }"#;
        assert!(serde_json::from_str::<ExecutionRecord>(duplicate_ancestors).is_err());

        // Cancelling without stop_requested and unknown fields must be rejected.
        let cancelling_without_stop = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "cancelling"
        }"#;
        assert!(serde_json::from_str::<ExecutionRecord>(cancelling_without_stop).is_err());

        let unknown_field = r#"{
            "execution_id": "run_1",
            "org_id": "org_1",
            "project_id": "proj_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "running",
            "extra": true
        }"#;
        assert!(serde_json::from_str::<ExecutionRecord>(unknown_field).is_err());
    }

    #[test]
    fn request_cancel_on_unknown_hold_preserves_hold_and_records_stop_scope() {
        let fx = TestFixture::new();
        let g1 = fx.project("proj_hold_cancel");
        let t1 = fx.subtask(&g1, "t_hold_cancel");
        let mut locks = ExecutionLocks::new();

        let run_id = ExecutionId::new("run_hold_cancel").unwrap();
        locks
            .acquire_slot_verified(
                run_id.clone(),
                &t1,
                &AgentId::new("antigravity_a").unwrap(),
                &fx.roster,
            )
            .unwrap();
        locks
            .mark_unknown_hold(&run_id, "worker heartbeat lost")
            .unwrap();
        assert_eq!(locks.execution(&run_id).unwrap().stop_requested(), None);

        // Requesting ticket cancel on UnknownHold keeps UnknownHold + locks and sets Ticket scope.
        assert_eq!(
            locks.request_cancel(&run_id, StopScope::Ticket),
            Ok(ExecutionOutcome::UnknownHold)
        );
        assert_eq!(
            locks.execution(&run_id).unwrap().outcome(),
            ExecutionOutcome::UnknownHold
        );
        assert_eq!(
            locks.execution(&run_id).unwrap().stop_requested(),
            Some(StopScope::Ticket)
        );
        assert!(locks.is_agent_locked(&AgentId::new("antigravity_a").unwrap()));
        assert!(locks.is_ticket_locked(&TicketId::new("t_hold_cancel").unwrap()));

        // Upgrading to Project scope upgrades stop_requested; subsequent Ticket does not downgrade.
        assert_eq!(
            locks.request_cancel(&run_id, StopScope::Project),
            Ok(ExecutionOutcome::UnknownHold)
        );
        assert_eq!(
            locks.execution(&run_id).unwrap().stop_requested(),
            Some(StopScope::Project)
        );
        assert_eq!(
            locks.request_cancel(&run_id, StopScope::Ticket),
            Ok(ExecutionOutcome::UnknownHold)
        );
        assert_eq!(
            locks.execution(&run_id).unwrap().stop_requested(),
            Some(StopScope::Project)
        );
    }

    #[test]
    fn acquire_slot_verified_is_side_effect_free_on_errors_and_blocks_cross_org_dispatch() {
        let mut fx = TestFixture::new();
        let org_2 = OrgId::new("org_2").unwrap();
        let team_2 = TeamId::new("team_2").unwrap();
        fx.roster
            .register_organization(Organization::new(org_2.clone(), "Beta", "beta").unwrap())
            .unwrap();
        fx.roster
            .register_team(Team::new(team_2.clone(), org_2.clone(), "Beta Team", "BETA").unwrap())
            .unwrap();
        let foreign_agent = AgentId::new("agent_org2").unwrap();
        fx.roster
            .register_agent(
                Agent::new(
                    foreign_agent.clone(),
                    org_2.clone(),
                    team_2,
                    "Foreign Agent",
                    "engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .unwrap();

        let g1 = fx.project("proj_side_effect");
        let parent = fx.subtask(&g1, "t_se_parent");
        let child = parent
            .narrow_child(
                TicketId::new("t_se_child").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();

        let mut locks = ExecutionLocks::new();
        let live_record = locks
            .acquire_slot_verified(
                ExecutionId::new("run_live").unwrap(),
                &fx.subtask(&g1, "t_busy"),
                &AgentId::new("antigravity_a").unwrap(),
                &fx.roster,
            )
            .unwrap();
        assert_eq!(live_record.org_id(), &OrgId::new("org_1").unwrap());

        // 1. Cross-org dispatch is rejected without mutating ExecutionLocks.
        let snap = locks.clone();
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_cross_org").unwrap(),
                &child,
                &foreign_agent,
                &fx.roster,
            ),
            Err(ExecutionError::CrossOrgDispatch {
                agent_id: foreign_agent.clone(),
                agent_org_id: org_2.clone(),
                ticket_id: TicketId::new("t_se_child").unwrap(),
                subtask_org_id: OrgId::new("org_1").unwrap(),
            })
        );
        assert_eq!(locks, snap);

        // 1b. Multi-org collision protection: an org_2 subtask + org_2 agent cannot reuse
        //     org_1's bound project_id or ticket_id (directly or as an ancestor).
        let org2_project = ProductPolicy::new(
            org_2.clone(),
            ProductId::new("proj_org2").unwrap(),
            fx.product.scope.clone(),
        );
        let org2_same_project = ProjectScope::derive(
            g1.project_id().clone(),
            &org2_project,
            org2_project.scope.clone(),
        )
        .unwrap();
        let org2_project_collision = SubtaskScope::derive(
            TicketId::new("t_org2_new").unwrap(),
            &org2_same_project,
            org2_project.scope.clone(),
        )
        .unwrap();
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_project_org_collision").unwrap(),
                &org2_project_collision,
                &foreign_agent,
                &fx.roster,
            ),
            Err(ExecutionError::ProjectOrgMismatch {
                project_id: g1.project_id().clone(),
                expected_org_id: OrgId::new("org_1").unwrap(),
                actual_org_id: org_2.clone(),
            })
        );
        assert_eq!(locks, snap);

        let org2_distinct_project = ProjectScope::derive(
            ProjectId::new("project_org2").unwrap(),
            &org2_project,
            org2_project.scope.clone(),
        )
        .unwrap();
        let org2_ticket_collision = SubtaskScope::derive(
            TicketId::new("t_busy").unwrap(),
            &org2_distinct_project,
            org2_project.scope.clone(),
        )
        .unwrap();
        let org2_ancestor_collision = org2_ticket_collision
            .narrow_child(
                TicketId::new("t_org2_child").unwrap(),
                org2_project.scope.clone(),
            )
            .unwrap();
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_ticket_org_collision").unwrap(),
                &org2_ancestor_collision,
                &foreign_agent,
                &fx.roster,
            ),
            Err(ExecutionError::TicketOrgMismatch {
                ticket_id: TicketId::new("t_busy").unwrap(),
                expected_org_id: OrgId::new("org_1").unwrap(),
                actual_org_id: org_2.clone(),
            })
        );
        assert_eq!(locks, snap);

        // 1c. Pre-bound ticket (`bind_ticket_to_project` before any dispatch populates `project_orgs`)
        //     still resolves its org through `project_orgs` once another ticket in that project runs,
        //     surfacing `TicketOrgMismatch` instead of `TicketProjectMismatch` on cross-org collision.
        let mut order_locks = ExecutionLocks::new();
        let g_pre = fx.project("proj_prebound");
        let t_pre = TicketId::new("t_prebound").unwrap();
        order_locks
            .bind_ticket_to_project(t_pre.clone(), g_pre.project_id().clone())
            .unwrap();
        order_locks
            .acquire_slot_verified(
                ExecutionId::new("run_prebound_sibling").unwrap(),
                &fx.subtask(&g_pre, "t_prebound_sibling"),
                &AgentId::new("agent_1").unwrap(),
                &fx.roster,
            )
            .unwrap();
        let org2_pre_collision = SubtaskScope::derive(
            t_pre.clone(),
            &org2_distinct_project,
            org2_project.scope.clone(),
        )
        .unwrap();
        assert_eq!(
            order_locks.acquire_slot_verified(
                ExecutionId::new("run_prebound_org2").unwrap(),
                &org2_pre_collision,
                &foreign_agent,
                &fx.roster,
            ),
            Err(ExecutionError::TicketOrgMismatch {
                ticket_id: t_pre.clone(),
                expected_org_id: OrgId::new("org_1").unwrap(),
                actual_org_id: org_2,
            })
        );
        // Repeating `bind_ticket_to_project` idempotently backfills `ticket_orgs`.
        order_locks
            .bind_ticket_to_project(t_pre.clone(), g_pre.project_id().clone())
            .unwrap();
        assert_eq!(
            order_locks.ticket_orgs.get(&t_pre),
            Some(&OrgId::new("org_1").unwrap())
        );

        // 2. Agent slot occupied leaves new ticket's `ticket_projects` and `ticket_parents` untouched.
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_agent_busy").unwrap(),
                &child,
                &AgentId::new("antigravity_a").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::AgentSlotOccupied {
                agent_id: AgentId::new("antigravity_a").unwrap(),
                held_by: ExecutionId::new("run_live").unwrap(),
            })
        );
        assert_eq!(locks, snap);

        // 3. Project stopped leaves new ticket's `ticket_projects` and `ticket_parents` untouched.
        locks
            .stop_project(g1.project_id().clone(), "halt project for test")
            .unwrap();
        let snap_stopped = locks.clone();
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_project_stopped").unwrap(),
                &child,
                &AgentId::new("codex_1").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::ProjectStopped(g1.project_id().clone()))
        );
        assert_eq!(locks, snap_stopped);
        assert!(
            !locks
                .ticket_projects
                .contains_key(&TicketId::new("t_se_child").unwrap())
        );
        assert!(
            !locks
                .ticket_parents
                .contains_key(&TicketId::new("t_se_child").unwrap())
        );
    }

    #[test]
    fn stop_control_serde_validation_and_resume_ticket_tree_symmetry() {
        // StopControl validates non-empty reasons and denies unknown fields.
        let control = StopControl::new(StopScope::Ticket, "operator pause").unwrap();
        assert_eq!(control.scope(), StopScope::Ticket);
        assert_eq!(control.reason(), "operator pause");
        let encoded = serde_json::to_string(&control).unwrap();
        let decoded: StopControl = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, control);

        for blank in ["", "   ", "\t\n"] {
            assert_eq!(
                StopControl::new(StopScope::Project, blank),
                Err(ExecutionError::EmptyReason {
                    field: "stop reason",
                })
            );
            let bad_json = format!(r#"{{"scope":"project","reason":{:?}}}"#, blank);
            assert!(serde_json::from_str::<StopControl>(&bad_json).is_err());
        }
        assert!(
            serde_json::from_str::<StopControl>(
                r#"{"scope":"ticket","reason":"halt","extra":true}"#
            )
            .is_err()
        );

        // `resume_ticket_tree` is symmetric with `stop_ticket_tree`, clears both explicitly
        // supplied descendants and tracked descendants, preserves stopped ancestors/siblings,
        // and never releases held locks.
        let fx = TestFixture::new();
        let g1 = fx.project("proj_tree");
        let t_anc = fx.subtask(&g1, "t_anc");
        let t_root = t_anc
            .narrow_child(TicketId::new("t_root").unwrap(), fx.product.scope.clone())
            .unwrap();
        let t_tracked_child = t_root
            .narrow_child(
                TicketId::new("t_tracked_child").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let t_untracked_child = t_root
            .narrow_child(
                TicketId::new("t_untracked_child").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let t_sibling = t_anc
            .narrow_child(
                TicketId::new("t_sibling").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let t_independent_child = t_root
            .narrow_child(
                TicketId::new("t_independent_child").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let g2 = fx.project("proj_other_tree");
        let t_other_project = fx.subtask(&g2, "t_other_project");

        let mut locks = ExecutionLocks::new();
        let run_child = ExecutionId::new("run_tracked_child").unwrap();
        locks
            .acquire_slot_verified(
                run_child.clone(),
                &t_tracked_child,
                &AgentId::new("agent_1").unwrap(),
                &fx.roster,
            )
            .unwrap();
        // Register sibling, independent child, and other-project ticket hierarchy.
        locks
            .bind_ticket_hierarchy(
                g1.project_id().clone(),
                t_sibling.ticket_id().clone(),
                t_sibling.ancestor_ticket_ids().to_vec(),
            )
            .unwrap();
        locks
            .bind_ticket_hierarchy(
                g1.project_id().clone(),
                t_independent_child.ticket_id().clone(),
                t_independent_child.ancestor_ticket_ids().to_vec(),
            )
            .unwrap();
        locks
            .bind_ticket_to_project(t_other_project.ticket_id().clone(), g2.project_id().clone())
            .unwrap();

        // Calling `resume_ticket_tree` on a non-stopped root does NOT clear an independent child stop,
        // and even an identical reason string or overlapping `stop_ticket_tree` preserves it.
        locks
            .stop_ticket(
                TicketId::new("t_independent_child").unwrap(),
                "halt subtree",
            )
            .unwrap();
        assert_eq!(
            locks
                .resume_ticket_tree(&TicketId::new("t_root").unwrap(), [])
                .unwrap(),
            Vec::<TicketId>::new()
        );
        assert!(locks.is_ticket_stopped(&TicketId::new("t_independent_child").unwrap()));

        // `stop_ticket_tree` rejects ancestors, siblings, cross-project, and cross-org tickets
        // before mutating any state (mirroring `resume_ticket_tree`).
        let mut fx_org2 = TestFixture::new();
        let org_2 = OrgId::new("org_2").unwrap();
        let team_2 = TeamId::new("team_2").unwrap();
        fx_org2
            .roster
            .register_organization(Organization::new(org_2.clone(), "Beta", "beta").unwrap())
            .unwrap();
        fx_org2
            .roster
            .register_team(Team::new(team_2.clone(), org_2.clone(), "Beta Team", "BETA").unwrap())
            .unwrap();
        let agent_org2 = AgentId::new("agent_org2").unwrap();
        fx_org2
            .roster
            .register_agent(
                Agent::new(
                    agent_org2.clone(),
                    org_2.clone(),
                    team_2,
                    "Beta Agent",
                    "engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .unwrap();
        let org2_project = ProductPolicy::new(
            org_2.clone(),
            ProductId::new("proj_org2").unwrap(),
            fx.product.scope.clone(),
        );
        let g_org2 = ProjectScope::derive(
            ProjectId::new("project_org2_tree").unwrap(),
            &org2_project,
            org2_project.scope.clone(),
        )
        .unwrap();
        let t_other_org = SubtaskScope::derive(
            TicketId::new("t_other_org").unwrap(),
            &g_org2,
            org2_project.scope.clone(),
        )
        .unwrap();
        locks
            .acquire_slot_verified(
                ExecutionId::new("run_other_org").unwrap(),
                &t_other_org,
                &agent_org2,
                &fx_org2.roster,
            )
            .unwrap();

        let snap_before_bad_stop = locks.clone();
        assert_eq!(
            locks.stop_ticket_tree(
                TicketId::new("t_root").unwrap(),
                [TicketId::new("t_anc").unwrap()],
                "bad ancestor stop",
            ),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: TicketId::new("t_root").unwrap(),
                ticket_id: TicketId::new("t_anc").unwrap(),
            })
        );
        assert_eq!(
            locks.stop_ticket_tree(
                TicketId::new("t_root").unwrap(),
                [TicketId::new("t_sibling").unwrap()],
                "bad sibling stop",
            ),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: TicketId::new("t_root").unwrap(),
                ticket_id: TicketId::new("t_sibling").unwrap(),
            })
        );
        assert_eq!(
            locks.stop_ticket_tree(
                TicketId::new("t_root").unwrap(),
                [TicketId::new("t_other_project").unwrap()],
                "bad project stop",
            ),
            Err(ExecutionError::TicketProjectMismatch {
                ticket_id: TicketId::new("t_other_project").unwrap(),
                expected_project_id: g2.project_id().clone(),
                actual_project_id: g1.project_id().clone(),
            })
        );
        assert_eq!(
            locks.stop_ticket_tree(
                TicketId::new("t_root").unwrap(),
                [TicketId::new("t_other_org").unwrap()],
                "bad org stop",
            ),
            Err(ExecutionError::TicketOrgMismatch {
                ticket_id: TicketId::new("t_other_org").unwrap(),
                expected_org_id: org_2.clone(),
                actual_org_id: OrgId::new("org_1").unwrap(),
            })
        );
        assert_eq!(locks, snap_before_bad_stop);

        // Even when `stop_ticket_tree` includes `t_independent_child` with the EXACT SAME reason
        // as `t_independent_child`'s direct stop, provenance separation preserves the direct stop.
        locks
            .stop_ticket_tree(
                TicketId::new("t_root").unwrap(),
                [
                    TicketId::new("t_tracked_child").unwrap(),
                    TicketId::new("t_untracked_child").unwrap(),
                    TicketId::new("t_independent_child").unwrap(),
                ],
                "halt subtree",
            )
            .unwrap();
        locks
            .stop_ticket(TicketId::new("t_anc").unwrap(), "halt ancestor")
            .unwrap();
        locks
            .stop_ticket(TicketId::new("t_sibling").unwrap(), "halt sibling")
            .unwrap();
        locks
            .stop_ticket(
                TicketId::new("t_other_project").unwrap(),
                "halt other project",
            )
            .unwrap();
        locks
            .stop_ticket(TicketId::new("t_other_org").unwrap(), "halt subtree")
            .unwrap();
        assert!(locks.is_ticket_stopped(&TicketId::new("t_root").unwrap()));
        assert!(locks.is_ticket_stopped(&TicketId::new("t_tracked_child").unwrap()));
        assert!(locks.is_ticket_stopped(&TicketId::new("t_untracked_child").unwrap()));
        assert!(locks.is_ticket_stopped(&TicketId::new("t_sibling").unwrap()));
        assert!(locks.is_ticket_locked(&TicketId::new("t_tracked_child").unwrap()));

        // Passing an ancestor, sibling, cross-project, or cross-org ticket in `descendant_ticket_ids`
        // fails closed without mutating any stop state.
        let snap_before_bad_resume = locks.clone();
        assert_eq!(
            locks.resume_ticket_tree(
                &TicketId::new("t_root").unwrap(),
                [TicketId::new("t_anc").unwrap()],
            ),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: TicketId::new("t_root").unwrap(),
                ticket_id: TicketId::new("t_anc").unwrap(),
            })
        );
        assert_eq!(
            locks.resume_ticket_tree(
                &TicketId::new("t_root").unwrap(),
                [TicketId::new("t_sibling").unwrap()],
            ),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: TicketId::new("t_root").unwrap(),
                ticket_id: TicketId::new("t_sibling").unwrap(),
            })
        );
        assert_eq!(
            locks.resume_ticket_tree(
                &TicketId::new("t_root").unwrap(),
                [TicketId::new("t_other_project").unwrap()],
            ),
            Err(ExecutionError::TicketProjectMismatch {
                ticket_id: TicketId::new("t_other_project").unwrap(),
                expected_project_id: g2.project_id().clone(),
                actual_project_id: g1.project_id().clone(),
            })
        );
        assert_eq!(
            locks.resume_ticket_tree(
                &TicketId::new("t_root").unwrap(),
                [TicketId::new("t_other_org").unwrap()],
            ),
            Err(ExecutionError::TicketOrgMismatch {
                ticket_id: TicketId::new("t_other_org").unwrap(),
                expected_org_id: org_2,
                actual_org_id: OrgId::new("org_1").unwrap(),
            })
        );
        assert_eq!(locks, snap_before_bad_resume);

        // An unbound root rejects ANY non-empty descendant list in both `stop_ticket_tree` and
        // `resume_ticket_tree`, while single-ticket `stop_ticket` / `resume_ticket_tree(&root, [])`
        // still works cleanly without touching unrelated tickets.
        let t_unbound_root = TicketId::new("t_unbound_root").unwrap();
        let t_other_unbound = TicketId::new("t_other_unbound").unwrap();
        let snap_unbound = locks.clone();
        assert_eq!(
            locks.stop_ticket_tree(
                t_unbound_root.clone(),
                [t_other_unbound.clone()],
                "halt subtree",
            ),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: t_unbound_root.clone(),
                ticket_id: t_other_unbound.clone(),
            })
        );
        assert_eq!(
            locks.stop_ticket_tree(
                t_unbound_root.clone(),
                [TicketId::new("t_other_org").unwrap()],
                "halt subtree",
            ),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: t_unbound_root.clone(),
                ticket_id: TicketId::new("t_other_org").unwrap(),
            })
        );
        assert_eq!(locks, snap_unbound);
        locks
            .stop_ticket(t_unbound_root.clone(), "halt subtree")
            .unwrap();
        locks
            .stop_ticket(t_other_unbound.clone(), "halt subtree")
            .unwrap();
        assert_eq!(
            locks.resume_ticket_tree(&t_unbound_root, [TicketId::new("t_other_org").unwrap()]),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: t_unbound_root.clone(),
                ticket_id: TicketId::new("t_other_org").unwrap(),
            })
        );
        assert_eq!(
            locks.resume_ticket_tree(&t_unbound_root, [t_other_unbound.clone()]),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: t_unbound_root.clone(),
                ticket_id: t_other_unbound.clone(),
            })
        );
        assert_eq!(
            locks.resume_ticket_tree(&t_unbound_root, []).unwrap(),
            vec![t_unbound_root]
        );
        assert!(locks.is_ticket_stopped(&t_other_unbound));
        assert!(locks.is_ticket_stopped(&TicketId::new("t_other_org").unwrap()));

        // Stop-then-bind consistency: while `t_untracked_child` is an active member of
        // `stopped_ticket_trees[t_root]` (`org_1`/`g1`), later `bind_ticket_to_project` or
        // `bind_ticket_hierarchy` calls cannot bind it to another org/project, invert it into an
        // ancestor of `t_root` (even transitively via `t_anc`), or reparent it outside `t_root`.
        let snap_stop_then_bind = locks.clone();
        assert_eq!(
            locks.bind_ticket_to_project(
                TicketId::new("t_untracked_child").unwrap(),
                g_org2.project_id().clone(),
            ),
            Err(ExecutionError::TicketOrgMismatch {
                ticket_id: TicketId::new("t_untracked_child").unwrap(),
                expected_org_id: OrgId::new("org_1").unwrap(),
                actual_org_id: OrgId::new("org_2").unwrap(),
            })
        );
        assert_eq!(
            locks.bind_ticket_hierarchy(
                g_org2.project_id().clone(),
                TicketId::new("t_leaf_org2").unwrap(),
                vec![TicketId::new("t_untracked_child").unwrap()],
            ),
            Err(ExecutionError::TicketOrgMismatch {
                ticket_id: TicketId::new("t_untracked_child").unwrap(),
                expected_org_id: OrgId::new("org_1").unwrap(),
                actual_org_id: OrgId::new("org_2").unwrap(),
            })
        );
        assert_eq!(
            locks.bind_ticket_hierarchy(
                g1.project_id().clone(),
                TicketId::new("t_anc").unwrap(),
                vec![TicketId::new("t_untracked_child").unwrap()],
            ),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: TicketId::new("t_root").unwrap(),
                ticket_id: TicketId::new("t_untracked_child").unwrap(),
            })
        );
        assert_eq!(
            locks.bind_ticket_hierarchy(
                g1.project_id().clone(),
                TicketId::new("t_untracked_child").unwrap(),
                vec![
                    TicketId::new("t_sibling").unwrap(),
                    TicketId::new("t_anc").unwrap()
                ],
            ),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: TicketId::new("t_root").unwrap(),
                ticket_id: TicketId::new("t_untracked_child").unwrap(),
            })
        );
        assert_eq!(locks, snap_stop_then_bind);

        // Re-stopping `t_root` via `stop_ticket` still reports executions on previously recorded
        // tree descendants in `already_cancelling`, and calling `resume_ticket(&t_root)` clears
        // `t_root`'s tree-owned memberships without stranding descendants or clearing independent stops.
        let retry_report = locks
            .stop_ticket(TicketId::new("t_root").unwrap(), "retry halt")
            .unwrap();
        assert_eq!(retry_report.already_cancelling, vec![run_child.clone()]);

        // Clear the ancestor stop first so `t_root` and its descendants are governed by `t_root`.
        assert!(locks.resume_ticket(&TicketId::new("t_anc").unwrap()));

        // Resuming the tree clears root and descendant memberships owned by `t_root`, while
        // preserving `t_independent_child`'s independent direct stop (despite identical reason),
        // `t_sibling`, `t_other_project`, `t_other_org`, and `run_child`'s locks.
        let resumed = locks
            .resume_ticket_tree(
                &TicketId::new("t_root").unwrap(),
                [TicketId::new("t_untracked_child").unwrap()],
            )
            .unwrap();
        assert_eq!(
            resumed,
            vec![
                TicketId::new("t_root").unwrap(),
                TicketId::new("t_tracked_child").unwrap(),
                TicketId::new("t_untracked_child").unwrap(),
            ]
        );
        assert!(!locks.is_ticket_stopped(&TicketId::new("t_root").unwrap()));
        assert!(!locks.is_ticket_stopped(&TicketId::new("t_tracked_child").unwrap()));
        assert!(!locks.is_ticket_stopped(&TicketId::new("t_untracked_child").unwrap()));
        assert!(locks.is_ticket_stopped(&TicketId::new("t_independent_child").unwrap()));
        assert!(locks.is_ticket_stopped(&TicketId::new("t_sibling").unwrap()));
        assert!(locks.is_ticket_stopped(&TicketId::new("t_other_project").unwrap()));
        assert!(locks.is_ticket_stopped(&TicketId::new("t_other_org").unwrap()));
        assert!(locks.is_ticket_locked(&TicketId::new("t_tracked_child").unwrap()));

        // Calling `resume_ticket(&t_root)` after `stop_ticket_tree` also clears tree-owned
        // descendants without stranding `t_untracked_child` or clearing `t_independent_child`,
        // and a follow-up `stop_ticket(t_root, ...)` still reports previously recorded untracked
        // tree descendants in `already_cancelling`.
        let t_untracked_running = fx.subtask(&g1, "t_untracked_running");
        let run_untracked_running = ExecutionId::new("run_untracked_running").unwrap();
        locks
            .acquire_slot_verified(
                run_untracked_running.clone(),
                &t_untracked_running,
                &AgentId::new("agent_4").unwrap(),
                &fx.roster,
            )
            .unwrap();
        let first_tree_report = locks
            .stop_ticket_tree(
                TicketId::new("t_root").unwrap(),
                [
                    TicketId::new("t_untracked_child").unwrap(),
                    t_untracked_running.ticket_id().clone(),
                ],
                "second tree halt",
            )
            .unwrap();
        assert_eq!(
            first_tree_report.transitioned_to_cancelling,
            vec![run_untracked_running.clone()]
        );
        let retry_untracked_report = locks
            .stop_ticket(TicketId::new("t_root").unwrap(), "retry second tree halt")
            .unwrap();
        assert!(
            retry_untracked_report
                .already_cancelling
                .contains(&run_untracked_running)
        );
        assert!(locks.is_ticket_stopped(&TicketId::new("t_untracked_child").unwrap()));
        assert!(locks.resume_ticket(&TicketId::new("t_root").unwrap()));
        assert!(!locks.is_ticket_stopped(&TicketId::new("t_root").unwrap()));
        assert!(!locks.is_ticket_stopped(&TicketId::new("t_untracked_child").unwrap()));
        assert!(!locks.is_ticket_stopped(t_untracked_running.ticket_id()));
        assert!(locks.is_ticket_stopped(&TicketId::new("t_independent_child").unwrap()));

        // Untracked child can now dispatch cleanly.
        locks
            .acquire_slot_verified(
                ExecutionId::new("run_untracked_resumed").unwrap(),
                &t_untracked_child,
                &AgentId::new("agent_2").unwrap(),
                &fx.roster,
            )
            .expect("resumed tree permits dispatch");
        // Sibling remains stopped.
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_sibling_blocked").unwrap(),
                &t_sibling,
                &AgentId::new("agent_3").unwrap(),
                &fx.roster,
            ),
            Err(ExecutionError::TicketStopped(
                TicketId::new("t_sibling").unwrap()
            ))
        );
        let _ = run_child;
    }

    #[test]
    fn stopped_ticket_trees_enforce_cross_tree_isolation_and_combined_acyclicity() {
        let mut fx = TestFixture::new();
        let org_2 = OrgId::new("org_2").unwrap();
        let team_2 = TeamId::new("team_2").unwrap();
        fx.roster
            .register_organization(Organization::new(org_2.clone(), "Beta", "beta").unwrap())
            .unwrap();
        fx.roster
            .register_team(Team::new(team_2.clone(), org_2.clone(), "Beta Team", "BETA").unwrap())
            .unwrap();
        let agent_org2 = AgentId::new("agent_org2").unwrap();
        fx.roster
            .register_agent(
                Agent::new(
                    agent_org2.clone(),
                    org_2.clone(),
                    team_2,
                    "Beta Agent",
                    "engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .unwrap();
        let org2_project = ProductPolicy::new(
            org_2.clone(),
            ProductId::new("proj_org2").unwrap(),
            fx.product.scope.clone(),
        );
        let g1 = fx.project("proj_comb_1");
        let g2 = ProjectScope::derive(
            ProjectId::new("proj_comb_2").unwrap(),
            &org2_project,
            org2_project.scope.clone(),
        )
        .unwrap();

        let t_anc = fx.subtask(&g1, "t_comb_anc");
        let t_root_1 = t_anc
            .narrow_child(
                TicketId::new("t_comb_root_1").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let t_root_2 = t_anc
            .narrow_child(
                TicketId::new("t_comb_root_2").unwrap(),
                fx.product.scope.clone(),
            )
            .unwrap();
        let t_org2_root = SubtaskScope::derive(
            TicketId::new("t_comb_org2").unwrap(),
            &g2,
            org2_project.scope.clone(),
        )
        .unwrap();

        let mut locks = ExecutionLocks::new();
        locks
            .acquire_slot_verified(
                ExecutionId::new("run_comb_1").unwrap(),
                &t_root_1,
                &AgentId::new("agent_1").unwrap(),
                &fx.roster,
            )
            .unwrap();
        locks
            .bind_ticket_hierarchy(
                g1.project_id().clone(),
                t_root_2.ticket_id().clone(),
                t_root_2.ancestor_ticket_ids().to_vec(),
            )
            .unwrap();
        locks
            .acquire_slot_verified(
                ExecutionId::new("run_comb_org2").unwrap(),
                &t_org2_root,
                &agent_org2,
                &fx.roster,
            )
            .unwrap();

        // 1. Cross-org stop/resume hijacking on an untracked descendant is rejected.
        let t_untracked = TicketId::new("t_comb_untracked").unwrap();
        locks
            .stop_ticket_tree(
                t_root_1.ticket_id().clone(),
                [t_untracked.clone()],
                "org1 halt",
            )
            .unwrap();
        let snap = locks.clone();
        assert_eq!(
            locks.stop_ticket_tree(
                t_org2_root.ticket_id().clone(),
                [t_untracked.clone()],
                "org2 hijack",
            ),
            Err(ExecutionError::TicketOrgMismatch {
                ticket_id: t_untracked.clone(),
                expected_org_id: OrgId::new("org_1").unwrap(),
                actual_org_id: org_2.clone(),
            })
        );
        assert_eq!(
            locks.resume_ticket_tree(t_org2_root.ticket_id(), [t_untracked.clone()]),
            Err(ExecutionError::TicketOrgMismatch {
                ticket_id: t_untracked.clone(),
                expected_org_id: OrgId::new("org_1").unwrap(),
                actual_org_id: org_2,
            })
        );

        // 2. Disjoint sibling root (`t_root_2 -> t_anc`) cannot also claim `t_untracked`.
        assert_eq!(
            locks.stop_ticket_tree(
                t_root_2.ticket_id().clone(),
                [t_untracked.clone()],
                "sibling conflict",
            ),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: t_root_2.ticket_id().clone(),
                ticket_id: t_untracked.clone(),
            })
        );
        assert_eq!(locks, snap);

        // 3. Cycles across `stopped_ticket_trees` and `ticket_parents` are rejected.
        let t_a = TicketId::new("t_cyc_a").unwrap();
        let t_b = TicketId::new("t_cyc_b").unwrap();
        locks
            .bind_ticket_to_project(t_a.clone(), g1.project_id().clone())
            .unwrap();
        locks
            .bind_ticket_to_project(t_b.clone(), g1.project_id().clone())
            .unwrap();
        locks
            .stop_ticket_tree(t_a.clone(), [t_b.clone()], "stop a->b")
            .unwrap();
        assert_eq!(
            locks.stop_ticket_tree(t_b.clone(), [t_a.clone()], "cycle b->a"),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: t_b.clone(),
                ticket_id: t_a,
            })
        );

        // Mixed cycle: `t_root_1 -> t_anc`, `t_root_1` stops `[t_untracked]`, then `t_untracked`
        // bound to `g1` cannot stop `[t_anc]`.
        locks
            .bind_ticket_to_project(t_untracked.clone(), g1.project_id().clone())
            .unwrap();
        assert_eq!(
            locks.stop_ticket_tree(
                t_untracked.clone(),
                [t_anc.ticket_id().clone()],
                "mixed cycle",
            ),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: t_untracked.clone(),
                ticket_id: t_anc.ticket_id().clone(),
            })
        );

        // 4. Chained tree stops (`t_root_1 -> t_anc`, `t_root_1` stops `[t_untracked]`,
        //    `t_untracked` stops `[t_grandchild]`) reject `bind_ticket_hierarchy(g1, t_anc, [t_grandchild])`.
        let t_grandchild = TicketId::new("t_comb_grandchild").unwrap();
        locks
            .stop_ticket_tree(
                t_untracked.clone(),
                [t_grandchild.clone()],
                "nested tree stop",
            )
            .unwrap();
        let snap_chained = locks.clone();
        assert_eq!(
            locks.bind_ticket_hierarchy(
                g1.project_id().clone(),
                t_anc.ticket_id().clone(),
                vec![t_grandchild],
            ),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: t_root_1.ticket_id().clone(),
                ticket_id: t_untracked,
            })
        );
        assert_eq!(locks, snap_chained);
    }

    #[test]
    fn stopped_ticket_trees_require_durable_ancestry_for_bindings_and_coownership() {
        let fx = TestFixture::new();
        let g1 = fx.project("proj_durable");
        let mut locks = ExecutionLocks::new();

        // 1. Ephemeral `stopped_ticket_trees` memberships cannot authorize durable `ticket_parents`
        //    edges that omit the tree-stop root: `stop_ticket_tree(r1, [d1, d2])` followed by
        //    `bind_ticket_hierarchy(g1, d1, [d2])` must fail closed so `resume_ticket_tree` stays
        //    symmetric.
        let r1 = TicketId::new("t_dur_r1").unwrap();
        let d1 = TicketId::new("t_dur_d1").unwrap();
        let d2 = TicketId::new("t_dur_d2").unwrap();
        locks
            .bind_ticket_to_project(r1.clone(), g1.project_id().clone())
            .unwrap();
        locks
            .stop_ticket_tree(r1.clone(), [d1.clone(), d2.clone()], "halt r1")
            .unwrap();
        let snap = locks.clone();
        assert_eq!(
            locks.bind_ticket_hierarchy(g1.project_id().clone(), d1.clone(), vec![d2.clone()]),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: r1.clone(),
                ticket_id: d1.clone(),
            })
        );
        assert_eq!(locks, snap);
        let resumed = locks
            .resume_ticket_tree(&r1, [d1.clone(), d2.clone()])
            .unwrap();
        assert_eq!(resumed, vec![d1.clone(), d2.clone(), r1.clone()]);

        // Disjoint sibling corruption guard: `r1 -> anc` and `r2 -> anc`, `r1` stops `[mid, d1]`,
        // `mid` stops `[d2]` -> `bind_ticket_hierarchy(g1, d1, [d2])` must be rejected.
        let anc = TicketId::new("t_dur_anc").unwrap();
        let r2 = TicketId::new("t_dur_r2").unwrap();
        let mid = TicketId::new("t_dur_mid").unwrap();
        locks
            .bind_ticket_hierarchy(g1.project_id().clone(), r1.clone(), vec![anc.clone()])
            .unwrap();
        locks
            .bind_ticket_hierarchy(g1.project_id().clone(), r2.clone(), vec![anc])
            .unwrap();
        locks
            .stop_ticket_tree(r1.clone(), [mid.clone(), d1.clone()], "halt r1")
            .unwrap();
        locks
            .bind_ticket_to_project(mid.clone(), g1.project_id().clone())
            .unwrap();
        locks
            .stop_ticket_tree(mid.clone(), [d2.clone()], "halt mid")
            .unwrap();
        let snap_mid = locks.clone();
        assert_eq!(
            locks.bind_ticket_hierarchy(g1.project_id().clone(), d1.clone(), vec![d2.clone()]),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: r1.clone(),
                ticket_id: d1.clone(),
            })
        );
        assert_eq!(locks, snap_mid);
        locks.resume_ticket(&mid);
        locks.resume_ticket(&r1);

        // 2. Ephemeral nesting cannot authorize co-ownership across roots (prevents 3-root
        //    resume deadlock and eliminates batch-vs-sequential asymmetry).
        let e1 = TicketId::new("t_eph_1").unwrap();
        let e2 = TicketId::new("t_eph_2").unwrap();
        let e3 = TicketId::new("t_eph_3").unwrap();
        let ed = TicketId::new("t_eph_d").unwrap();
        for t in [&e1, &e2, &e3] {
            locks
                .bind_ticket_to_project(t.clone(), g1.project_id().clone())
                .unwrap();
        }
        locks
            .stop_ticket_tree(e1.clone(), [e2.clone(), ed.clone()], "halt e1")
            .unwrap();
        assert_eq!(
            locks.stop_ticket_tree(e2.clone(), [e3.clone(), ed.clone()], "co-own e2"),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: e2.clone(),
                ticket_id: ed.clone(),
            })
        );
        locks.resume_ticket(&e1);

        // Batch vs. sequential symmetry: after `stop_ticket_tree(e2, [ed])`, both batch
        // `stop_ticket_tree(e1, [e2, ed])` and sequential `stop_ticket_tree(e1, [e2])` +
        // `stop_ticket_tree(e1, [ed])` reject `ed`.
        locks
            .stop_ticket_tree(e2.clone(), [ed.clone()], "halt e2")
            .unwrap();
        assert_eq!(
            locks.stop_ticket_tree(e1.clone(), [e2.clone(), ed.clone()], "batch e1"),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: e1.clone(),
                ticket_id: ed.clone(),
            })
        );
        locks
            .stop_ticket_tree(e1.clone(), [e2.clone()], "seq e1->e2")
            .unwrap();
        assert_eq!(
            locks.stop_ticket_tree(e1.clone(), [ed.clone()], "seq e1->ed"),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: e1.clone(),
                ticket_id: ed.clone(),
            })
        );
        locks.resume_ticket(&e1);
        locks.resume_ticket(&e2);

        // 3. Inner nested root cannot pin an outer ancestor's untracked descendant, whereas
        //    durable outer->inner and already-owned inner->outer co-ownership remain symmetric.
        let outer = TicketId::new("t_nest_outer").unwrap();
        let inner = TicketId::new("t_nest_inner").unwrap();
        let untracked = TicketId::new("t_nest_untracked").unwrap();
        let tracked_leaf = TicketId::new("t_nest_leaf").unwrap();
        locks
            .bind_ticket_hierarchy(
                g1.project_id().clone(),
                tracked_leaf.clone(),
                vec![inner.clone(), outer.clone()],
            )
            .unwrap();

        // Outer stops untracked descendant -> inner cannot claim it via stop_ticket_tree,
        // and calling resume_ticket_tree on inner is an idempotent no-op that leaves outer's
        // stop on untracked intact.
        locks
            .stop_ticket_tree(outer.clone(), [untracked.clone()], "outer halt")
            .unwrap();
        assert_eq!(
            locks.stop_ticket_tree(inner.clone(), [untracked.clone()], "inner hijack"),
            Err(ExecutionError::InvalidTreeDescendant {
                root_ticket_id: inner.clone(),
                ticket_id: untracked.clone(),
            })
        );
        assert_eq!(
            locks.resume_ticket_tree(&inner, [untracked.clone()]),
            Ok(vec![])
        );
        assert!(locks.is_ticket_stopped(&untracked));
        locks.resume_ticket(&outer);

        // Durable tracked descendant (`tracked_leaf -> inner -> outer`) allows both outer and
        // inner to co-own it and resume independently in any order.
        locks
            .stop_ticket_tree(outer.clone(), [tracked_leaf.clone()], "outer leaf halt")
            .unwrap();
        locks
            .stop_ticket_tree(inner.clone(), [tracked_leaf.clone()], "inner leaf halt")
            .unwrap();
        let outer_resumed = locks
            .resume_ticket_tree(&outer, [tracked_leaf.clone()])
            .unwrap();
        assert_eq!(outer_resumed, vec![outer.clone()]);
        assert!(locks.is_ticket_stopped(&tracked_leaf));
        let inner_resumed = locks
            .resume_ticket_tree(&inner, [tracked_leaf.clone()])
            .unwrap();
        assert_eq!(inner_resumed, vec![inner.clone(), tracked_leaf]);
        assert!(!locks.is_ticket_stopped(&inner));

        // Inner owns untracked descendant first, then durable outer co-owns it -> both resume
        // cleanly in either order without deadlock.
        locks
            .stop_ticket_tree(inner.clone(), [untracked.clone()], "inner untracked halt")
            .unwrap();
        locks
            .stop_ticket_tree(outer.clone(), [untracked.clone()], "outer untracked halt")
            .unwrap();
        let inner_only = locks
            .resume_ticket_tree(&inner, [untracked.clone()])
            .unwrap();
        assert_eq!(inner_only, vec![inner.clone()]);
        assert!(locks.is_ticket_stopped(&untracked));
        let outer_final = locks
            .resume_ticket_tree(&outer, [untracked.clone()])
            .unwrap();
        assert_eq!(outer_final, vec![outer, untracked.clone()]);
        assert!(!locks.is_ticket_stopped(&untracked));

        // 4. 3-level durable hierarchy (`r3 -> r2 -> r1`) is call-order symmetric for untracked
        //    co-ownership and no-op `resume_ticket_tree` on intermediate roots.
        let l1 = TicketId::new("t_lvl_1").unwrap();
        let l2 = TicketId::new("t_lvl_2").unwrap();
        let l3 = TicketId::new("t_lvl_3").unwrap();
        let ld = TicketId::new("t_lvl_d").unwrap();
        locks
            .bind_ticket_hierarchy(
                g1.project_id().clone(),
                l3.clone(),
                vec![l2.clone(), l1.clone()],
            )
            .unwrap();
        locks
            .stop_ticket_tree(l3.clone(), [ld.clone()], "l3 halt")
            .unwrap();
        assert_eq!(
            locks.resume_ticket_tree(&l2, [ld.clone()]).unwrap(),
            Vec::<TicketId>::new()
        );
        locks
            .stop_ticket_tree(l1.clone(), [ld.clone()], "l1 halt")
            .unwrap();
        // No-op resume on intermediate `l2` stays `Ok(vec![])` even after `l1` co-owns `ld`.
        assert_eq!(
            locks.resume_ticket_tree(&l2, [ld.clone()]).unwrap(),
            Vec::<TicketId>::new()
        );
        // Stopping intermediate `l2` after `l3` and `l1` succeeds symmetrically.
        locks
            .stop_ticket_tree(l2.clone(), [ld.clone()], "l2 halt")
            .unwrap();
        // Resuming in non-monotonic order (`l3`, then `l2`, then `l1`) succeeds cleanly.
        assert_eq!(
            locks.resume_ticket_tree(&l3, [ld.clone()]).unwrap(),
            vec![l3]
        );
        assert!(locks.is_ticket_stopped(&ld));
        assert_eq!(
            locks.resume_ticket_tree(&l2, [ld.clone()]).unwrap(),
            vec![l2]
        );
        assert!(locks.is_ticket_stopped(&ld));
        assert_eq!(
            locks.resume_ticket_tree(&l1, [ld.clone()]).unwrap(),
            vec![l1, ld.clone()]
        );
        assert!(!locks.is_ticket_stopped(&ld));
    }

    #[test]
    fn keyed_exec_id_release_isolation_prevents_stale_eviction() {
        let fx = TestFixture::new();
        let g1 = fx.project("proj_iso");
        let t1 = fx.subtask(&g1, "t_iso_1");
        let mut locks = ExecutionLocks::new();

        let run_stale = ExecutionId::new("run_stale").unwrap();
        let run_live = ExecutionId::new("run_live").unwrap();
        let agent_a = AgentId::new("antigravity_a").unwrap();
        let agent_b = AgentId::new("antigravity_b").unwrap();

        locks
            .acquire_slot_verified(run_stale.clone(), &t1, &agent_a, &fx.roster)
            .unwrap();
        locks
            .finish(&run_stale, TerminalOutcome::Completed)
            .unwrap();

        locks
            .acquire_slot_verified(run_live.clone(), &t1, &agent_b, &fx.roster)
            .unwrap();

        // Duplicate finish or reconcile on `run_stale` is rejected and never evicts `run_live`.
        assert_eq!(
            locks.finish(&run_stale, TerminalOutcome::Cancelled),
            Err(ExecutionError::InvalidTransition {
                execution_id: run_stale.clone(),
                from: ExecutionOutcome::Completed,
                to: ExecutionOutcome::Cancelled,
            })
        );
        assert_eq!(
            locks.reconcile_hold(&run_stale, TerminalOutcome::Failed, "stale reconcile"),
            Err(ExecutionError::NotInUnknownHold(
                run_stale.clone(),
                ExecutionOutcome::Completed,
            ))
        );

        // Even direct internal `release_locks` with a mismatched `exec_id` cannot evict `run_live`.
        locks.release_locks(&run_stale, &agent_b, t1.ticket_id());
        assert_eq!(locks.active_execution_for_agent(&agent_b), Some(&run_live));
        assert_eq!(
            locks.active_execution_for_ticket(t1.ticket_id()),
            Some(&run_live)
        );
    }

    #[test]
    fn stop_requested_is_monotonic_across_cancelling_unknown_hold_and_reconcile_failed() {
        let fx = TestFixture::new();
        let g1 = fx.project("proj_mono");
        let t1 = fx.subtask(&g1, "t_mono");
        let mut locks = ExecutionLocks::new();

        let run_id = ExecutionId::new("run_mono").unwrap();
        let agent_a = AgentId::new("antigravity_a").unwrap();

        locks
            .acquire_slot_verified(run_id.clone(), &t1, &agent_a, &fx.roster)
            .unwrap();
        assert_eq!(locks.execution(&run_id).unwrap().stop_requested(), None);

        // Running -> Cancelling records StopScope::Ticket.
        assert_eq!(
            locks.request_cancel(&run_id, StopScope::Ticket),
            Ok(ExecutionOutcome::Cancelling)
        );
        assert_eq!(
            locks.execution(&run_id).unwrap().stop_requested(),
            Some(StopScope::Ticket)
        );

        // Cancelling -> TransportLost -> UnknownHold preserves StopScope::Ticket and all locks.
        locks
            .mark_unknown_hold(&run_id, "transport lost during cancel")
            .unwrap();
        assert_eq!(
            locks.execution(&run_id).unwrap().outcome(),
            ExecutionOutcome::UnknownHold
        );
        assert_eq!(
            locks.execution(&run_id).unwrap().stop_requested(),
            Some(StopScope::Ticket)
        );
        assert!(locks.is_agent_locked(&agent_a));
        assert!(locks.is_ticket_locked(t1.ticket_id()));
        assert!(!locks.can_auto_replay(&run_id));

        // Project stop upgrades Ticket -> Project while staying UnknownHold; Ticket never downgrades it.
        assert_eq!(
            locks.request_cancel(&run_id, StopScope::Project),
            Ok(ExecutionOutcome::UnknownHold)
        );
        assert_eq!(
            locks.execution(&run_id).unwrap().stop_requested(),
            Some(StopScope::Project)
        );
        assert_eq!(
            locks.request_cancel(&run_id, StopScope::Ticket),
            Ok(ExecutionOutcome::UnknownHold)
        );
        assert_eq!(
            locks.execution(&run_id).unwrap().stop_requested(),
            Some(StopScope::Project)
        );

        // ReconcileFailed transitions to Failed, preserves stop_requested, releases locks, and
        // still forbids auto-replay.
        locks
            .reconcile_hold(
                &run_id,
                TerminalOutcome::Failed,
                "confirmed remote process crashed during cancellation",
            )
            .unwrap();
        let record = locks.execution(&run_id).unwrap();
        assert_eq!(record.outcome(), ExecutionOutcome::Failed);
        assert_eq!(record.stop_requested(), Some(StopScope::Project));
        assert!(!locks.can_auto_replay(&run_id));
        assert!(!locks.is_agent_locked(&agent_a));
        assert!(!locks.is_ticket_locked(t1.ticket_id()));
    }

    #[test]
    fn from_persisted_rehydrates_active_locks_separately_from_terminal_history() {
        let org = OrgId::new("org_1").unwrap();
        let project = ProjectId::new("proj_rehydrate").unwrap();
        let root_ticket = TicketId::new("t_root").unwrap();
        let child_ticket = TicketId::new("t_child").unwrap();
        let stopped_ticket = TicketId::new("t_stopped").unwrap();
        let agent_a = AgentId::new("antigravity_a").unwrap();
        let codex_1 = AgentId::new("codex_1").unwrap();
        let host = HostId::new("host_worker_1").unwrap();

        let completed_run = ExecutionRecord::from_persisted(
            ExecutionId::new("run_archived").unwrap(),
            org.clone(),
            project.clone(),
            root_ticket.clone(),
            vec![],
            agent_a.clone(),
            Some(host.clone()),
            ExecutionOutcome::Completed,
            None,
            None,
            None,
        )
        .unwrap();

        let active_run = ExecutionRecord::from_persisted(
            ExecutionId::new("run_active").unwrap(),
            org.clone(),
            project.clone(),
            child_ticket.clone(),
            vec![root_ticket.clone()],
            agent_a.clone(),
            Some(host),
            ExecutionOutcome::UnknownHold,
            Some(StopScope::Ticket),
            Some("network timeout during worker poll".into()),
            None,
        )
        .unwrap();

        let locks = ExecutionLocks::from_persisted(PersistedExecutionState {
            agents: vec![],
            project_orgs: vec![(project.clone(), org.clone())],
            tickets: vec![
                PersistedTicketBinding {
                    ticket_id: root_ticket.clone(),
                    org_id: org.clone(),
                    project_id: project.clone(),
                    parent_ticket_id: None,
                },
                PersistedTicketBinding {
                    ticket_id: child_ticket.clone(),
                    org_id: org.clone(),
                    project_id: project.clone(),
                    parent_ticket_id: Some(root_ticket.clone()),
                },
                PersistedTicketBinding {
                    ticket_id: stopped_ticket.clone(),
                    org_id: org.clone(),
                    project_id: project.clone(),
                    parent_ticket_id: None,
                },
            ],
            executions: vec![completed_run.clone(), active_run.clone()],
            stopped_projects: vec![],
            stopped_tickets: vec![(
                stopped_ticket.clone(),
                StopControl::new(StopScope::Ticket, "operator pause").unwrap(),
            )],
        })
        .expect("rehydration should succeed");

        assert_eq!(locks.executions().count(), 2);
        assert_eq!(locks.active_executions(), vec![&active_run]);
        assert_eq!(
            locks.execution(completed_run.execution_id()),
            Some(&completed_run)
        );
        // Active run occupies agent and child ticket; archived completed run does NOT lock root_ticket.
        assert_eq!(
            locks.active_execution_for_agent(&agent_a),
            Some(active_run.execution_id())
        );
        assert_eq!(
            locks.active_execution_for_ticket(&child_ticket),
            Some(active_run.execution_id())
        );
        assert!(!locks.is_ticket_locked(&root_ticket));
        assert!(!locks.is_agent_locked(&codex_1));
        assert!(locks.is_ticket_stopped(&stopped_ticket));
        assert_eq!(
            locks.ticket_parents().get(&child_ticket),
            Some(&root_ticket)
        );
        assert_eq!(locks.project_orgs().get(&project), Some(&org));
        assert_eq!(locks.ticket_orgs().get(&child_ticket), Some(&org));
        assert_eq!(locks.ticket_projects().get(&child_ticket), Some(&project));
        assert_eq!(locks.stopped_tickets().len(), 1);
    }

    #[test]
    fn from_persisted_rejects_duplicate_active_locks_cycles_and_bad_scopes() {
        let org = OrgId::new("org_1").unwrap();
        let project = ProjectId::new("proj_bad").unwrap();
        let t1 = TicketId::new("t1").unwrap();
        let t2 = TicketId::new("t2").unwrap();
        let agent_a = AgentId::new("agent_a").unwrap();
        let agent_b = AgentId::new("agent_b").unwrap();
        let host = HostId::new("host_worker_1").unwrap();

        // Cycle in persisted ticket_parents
        let cycle_err = ExecutionLocks::from_persisted(PersistedExecutionState {
            project_orgs: vec![(project.clone(), org.clone())],
            tickets: vec![
                PersistedTicketBinding {
                    ticket_id: t1.clone(),
                    org_id: org.clone(),
                    project_id: project.clone(),
                    parent_ticket_id: Some(t2.clone()),
                },
                PersistedTicketBinding {
                    ticket_id: t2.clone(),
                    org_id: org.clone(),
                    project_id: project.clone(),
                    parent_ticket_id: Some(t1.clone()),
                },
            ],
            ..Default::default()
        })
        .expect_err("persisted parent cycle must fail closed");
        assert!(matches!(
            cycle_err,
            ExecutionError::TicketParentCycle { .. }
        ));

        // Concurrent active runs on the same optional host across two distinct agents/tickets succeed
        let run1 = ExecutionRecord::from_persisted(
            ExecutionId::new("run_1").unwrap(),
            org.clone(),
            project.clone(),
            t1.clone(),
            vec![],
            agent_a.clone(),
            Some(host.clone()),
            ExecutionOutcome::Running,
            None,
            None,
            None,
        )
        .unwrap();
        let run2 = ExecutionRecord::from_persisted(
            ExecutionId::new("run_2").unwrap(),
            org.clone(),
            project.clone(),
            t2.clone(),
            vec![],
            agent_b.clone(),
            Some(host),
            ExecutionOutcome::Cancelling,
            Some(StopScope::Ticket),
            None,
            None,
        )
        .unwrap();
        let concurrent_host_locks = ExecutionLocks::from_persisted(PersistedExecutionState {
            executions: vec![run1, run2],
            ..Default::default()
        })
        .expect("distinct agents on same host may run concurrently");
        assert_eq!(concurrent_host_locks.active_executions().len(), 2);

        // Mismatched stop scope
        let scope_err = ExecutionLocks::from_persisted(PersistedExecutionState {
            stopped_projects: vec![(
                project.clone(),
                StopControl::new(StopScope::Ticket, "wrong scope").unwrap(),
            )],
            ..Default::default()
        })
        .expect_err("mismatched stop scope must fail closed");
        assert_eq!(
            scope_err,
            ExecutionError::InvalidStopScope {
                expected: StopScope::Project,
                actual: StopScope::Ticket,
            }
        );

        // Multi-hop parent cycle: persisted ticket C -> A combined with execution chain A -> B -> C.
        let t_a = TicketId::new("t_cyc_a").unwrap();
        let t_b = TicketId::new("t_cyc_b").unwrap();
        let t_c = TicketId::new("t_cyc_c").unwrap();
        let exec_cycle = ExecutionRecord::from_persisted(
            ExecutionId::new("run_cyc").unwrap(),
            org.clone(),
            project.clone(),
            t_a.clone(),
            vec![t_b, t_c.clone()],
            agent_a.clone(),
            None,
            ExecutionOutcome::Running,
            None,
            None,
            None,
        )
        .unwrap();
        let multi_hop_err = ExecutionLocks::from_persisted(PersistedExecutionState {
            tickets: vec![PersistedTicketBinding {
                ticket_id: t_c.clone(),
                org_id: org.clone(),
                project_id: project.clone(),
                parent_ticket_id: Some(t_a.clone()),
            }],
            executions: vec![exec_cycle],
            ..Default::default()
        })
        .expect_err("multi-hop cycle across tickets and execution ancestors must fail closed");
        assert_eq!(
            multi_hop_err,
            ExecutionError::TicketParentCycle {
                ticket_id: t_c,
                ancestor_ticket_id: t_a,
            }
        );

        // Truncated ancestor chain: persisted ticket child -> parent combined with execution child with [].
        let t_parent = TicketId::new("t_trunc_parent").unwrap();
        let t_child = TicketId::new("t_trunc_child").unwrap();
        let exec_trunc = ExecutionRecord::from_persisted(
            ExecutionId::new("run_trunc").unwrap(),
            org.clone(),
            project.clone(),
            t_child.clone(),
            vec![],
            agent_a,
            None,
            ExecutionOutcome::Running,
            None,
            None,
            None,
        )
        .unwrap();
        let trunc_err = ExecutionLocks::from_persisted(PersistedExecutionState {
            tickets: vec![PersistedTicketBinding {
                ticket_id: t_child.clone(),
                org_id: org.clone(),
                project_id: project.clone(),
                parent_ticket_id: Some(t_parent.clone()),
            }],
            executions: vec![exec_trunc],
            ..Default::default()
        })
        .expect_err("truncated execution ancestor chain must fail closed");
        assert_eq!(
            trunc_err,
            ExecutionError::TicketParentMismatch {
                ticket_id: t_child,
                expected_parent_id: t_parent,
                actual_parent_id: None,
            }
        );

        // Persisted root ticket (`parent_ticket_id: None`) cannot be assigned a parent by an execution.
        let t_root_only = TicketId::new("t_root_only").unwrap();
        let t_fake_parent = TicketId::new("t_fake_parent").unwrap();
        let exec_fake_parent = ExecutionRecord::from_persisted(
            ExecutionId::new("run_fake_parent").unwrap(),
            org.clone(),
            project.clone(),
            t_root_only.clone(),
            vec![t_fake_parent.clone()],
            agent_b.clone(),
            None,
            ExecutionOutcome::Completed,
            None,
            None,
            None,
        )
        .unwrap();
        let root_err = ExecutionLocks::from_persisted(PersistedExecutionState {
            tickets: vec![PersistedTicketBinding {
                ticket_id: t_root_only.clone(),
                org_id: org.clone(),
                project_id: project.clone(),
                parent_ticket_id: None,
            }],
            executions: vec![exec_fake_parent],
            ..Default::default()
        })
        .expect_err("persisted root ticket must reject execution assigning a parent");
        assert_eq!(
            root_err,
            ExecutionError::UnexpectedTicketParent {
                ticket_id: t_root_only,
                actual_parent_id: t_fake_parent,
            }
        );

        // Order-independent truncated chain detection across executions without ticket rows.
        let t_ord_child = TicketId::new("t_ord_child").unwrap();
        let t_ord_parent = TicketId::new("t_ord_parent").unwrap();
        let exec_no_anc = ExecutionRecord::from_persisted(
            ExecutionId::new("run_ord_1").unwrap(),
            org.clone(),
            project.clone(),
            t_ord_child.clone(),
            vec![],
            agent_b.clone(),
            None,
            ExecutionOutcome::Completed,
            None,
            None,
            None,
        )
        .unwrap();
        let exec_with_anc = ExecutionRecord::from_persisted(
            ExecutionId::new("run_ord_2").unwrap(),
            org,
            project,
            t_ord_child.clone(),
            vec![t_ord_parent.clone()],
            agent_b,
            None,
            ExecutionOutcome::Completed,
            None,
            None,
            None,
        )
        .unwrap();
        let order_err = ExecutionLocks::from_persisted(PersistedExecutionState {
            executions: vec![exec_no_anc, exec_with_anc],
            ..Default::default()
        })
        .expect_err("order-independent execution chain contradiction must fail closed");
        assert_eq!(
            order_err,
            ExecutionError::UnexpectedTicketParent {
                ticket_id: t_ord_child,
                actual_parent_id: t_ord_parent,
            }
        );
    }

    #[test]
    fn resume_ticket_tree_retry_is_idempotent_while_outer_root_still_coowns_untracked() {
        let fx = TestFixture::new();
        let g1 = fx.project("proj_retry");
        let outer = fx.subtask(&g1, "t_outer");
        let inner = outer
            .narrow_child(TicketId::new("t_inner").unwrap(), outer.scope().clone())
            .unwrap();
        let sibling = fx.subtask(&g1, "t_sibling");
        let untracked = TicketId::new("t_untracked_leaf").unwrap();
        let mut locks = ExecutionLocks::new();

        locks
            .bind_ticket_hierarchy(
                g1.project_id().clone(),
                inner.ticket_id().clone(),
                vec![outer.ticket_id().clone()],
            )
            .unwrap();
        locks
            .bind_ticket_to_project(sibling.ticket_id().clone(), g1.project_id().clone())
            .unwrap();

        locks
            .stop_ticket_tree(inner.ticket_id().clone(), [untracked.clone()], "inner stop")
            .unwrap();
        locks
            .stop_ticket_tree(outer.ticket_id().clone(), [untracked.clone()], "outer stop")
            .unwrap();

        // First resume of inner clears inner's own stop while outer still holds untracked.
        let first = locks
            .resume_ticket_tree(inner.ticket_id(), [untracked.clone()])
            .expect("first resume succeeds");
        assert_eq!(first, vec![inner.ticket_id().clone()]);
        assert!(locks.is_ticket_stopped(&untracked));

        // Retrying resume_ticket_tree(&inner, [untracked]) while outer still co-owns untracked
        // must be idempotent and return Ok(vec![]).
        let second = locks
            .resume_ticket_tree(inner.ticket_id(), [untracked.clone()])
            .expect("retry resume must be idempotent");
        assert!(second.is_empty());
        assert!(locks.is_ticket_stopped(&untracked));

        // Unrelated sibling root must still be rejected fail-closed.
        let sibling_err = locks
            .resume_ticket_tree(sibling.ticket_id(), [untracked])
            .expect_err("sibling cannot reference outer-owned untracked descendant");
        assert!(matches!(
            sibling_err,
            ExecutionError::InvalidTreeDescendant { .. }
        ));
    }

    #[test]
    fn validate_binding_against_stopped_trees_rejects_terminal_element_omitting_root() {
        let fx = TestFixture::new();
        let g1 = fx.project("proj_term");
        let root = fx.subtask(&g1, "t_root");
        let untracked_desc = TicketId::new("t_untracked_desc").unwrap();
        let child = TicketId::new("t_child_of_desc").unwrap();
        let mut locks = ExecutionLocks::new();

        locks
            .bind_ticket_to_project(root.ticket_id().clone(), g1.project_id().clone())
            .unwrap();
        locks
            .stop_ticket_tree(
                root.ticket_id().clone(),
                [untracked_desc.clone()],
                "stop root tree",
            )
            .unwrap();

        // Single-element bind_ticket_to_project still succeeds for the same project.
        locks
            .bind_ticket_to_project(untracked_desc.clone(), g1.project_id().clone())
            .expect("bind_ticket_to_project on stopped descendant should succeed");

        // Multi-element hierarchy asserting untracked_desc as terminal root (omitting `root`) must fail.
        let err = locks
            .bind_ticket_hierarchy(
                g1.project_id().clone(),
                child.clone(),
                vec![untracked_desc.clone()],
            )
            .expect_err("terminal element in stopped_ticket_trees must include root in chain");
        assert_eq!(
            err,
            ExecutionError::InvalidTreeDescendant {
                root_ticket_id: root.ticket_id().clone(),
                ticket_id: untracked_desc.clone(),
            }
        );

        // Including `root` at the top of the chain succeeds.
        locks
            .bind_ticket_hierarchy(
                g1.project_id().clone(),
                child,
                vec![untracked_desc, root.ticket_id().clone()],
            )
            .expect("complete chain including root should succeed");
    }

    #[test]
    fn collect_tracked_descendants_traverses_stopped_ticket_trees_edges() {
        let fx = TestFixture::new();
        let g1 = fx.project("proj_collect");
        let outer = fx.subtask(&g1, "t_outer");
        let inner = outer
            .narrow_child(TicketId::new("t_inner").unwrap(), outer.scope().clone())
            .unwrap();
        let untracked = TicketId::new("t_untracked").unwrap();
        let mut locks = ExecutionLocks::new();

        locks
            .bind_ticket_hierarchy(
                g1.project_id().clone(),
                inner.ticket_id().clone(),
                vec![outer.ticket_id().clone()],
            )
            .unwrap();
        locks
            .stop_ticket_tree(inner.ticket_id().clone(), [untracked.clone()], "inner stop")
            .unwrap();

        let collected =
            locks.collect_tracked_descendants(BTreeSet::from([outer.ticket_id().clone()]));
        assert!(collected.contains(outer.ticket_id()));
        assert!(collected.contains(inner.ticket_id()));
        assert!(collected.contains(&untracked));
    }

    #[test]
    fn from_persisted_rejects_duplicate_ids_slot_conflicts_org_host_and_running_under_stop() {
        let org_a = OrgId::new("org_fp_a").unwrap();
        let org_b = OrgId::new("org_fp_b").unwrap();
        let proj_a = ProjectId::new("proj_fp_a").unwrap();
        let proj_b = ProjectId::new("proj_fp_b").unwrap();
        let t1 = TicketId::new("t_fp_1").unwrap();
        let t2 = TicketId::new("t_fp_2").unwrap();
        let t_parent = TicketId::new("t_fp_parent").unwrap();
        let t_child = TicketId::new("t_fp_child").unwrap();
        let agent_a = AgentId::new("agent_fp_a").unwrap();
        let agent_b = AgentId::new("agent_fp_b").unwrap();
        let hosted_agent = AgentId::new("antigravity_fp_a").unwrap();
        let host_1 = HostId::new("host_fp_1").unwrap();
        let host_2 = HostId::new("host_fp_2").unwrap();

        let mk_exec = |id: &str,
                       org: &OrgId,
                       project: &ProjectId,
                       ticket: &TicketId,
                       ancestors: Vec<TicketId>,
                       agent: &AgentId,
                       host: Option<HostId>,
                       outcome: ExecutionOutcome| {
            let stop_requested =
                matches!(outcome, ExecutionOutcome::Cancelling).then_some(StopScope::Ticket);
            ExecutionRecord::from_persisted(
                ExecutionId::new(id).unwrap(),
                org.clone(),
                project.clone(),
                ticket.clone(),
                ancestors,
                agent.clone(),
                host,
                outcome,
                stop_requested,
                None,
                None,
            )
            .unwrap()
        };

        // 1. DuplicateExecutionId
        let dup_err = ExecutionLocks::from_persisted(PersistedExecutionState {
            executions: vec![
                mk_exec(
                    "run_dup",
                    &org_a,
                    &proj_a,
                    &t1,
                    vec![],
                    &agent_a,
                    None,
                    ExecutionOutcome::Completed,
                ),
                mk_exec(
                    "run_dup",
                    &org_a,
                    &proj_a,
                    &t2,
                    vec![],
                    &agent_b,
                    None,
                    ExecutionOutcome::Completed,
                ),
            ],
            ..Default::default()
        })
        .expect_err("duplicate execution id must fail");
        assert_eq!(
            dup_err,
            ExecutionError::DuplicateExecutionId(ExecutionId::new("run_dup").unwrap())
        );

        // 2. AgentSlotOccupied
        let agent_slot_err = ExecutionLocks::from_persisted(PersistedExecutionState {
            executions: vec![
                mk_exec(
                    "run_as_1",
                    &org_a,
                    &proj_a,
                    &t1,
                    vec![],
                    &agent_a,
                    None,
                    ExecutionOutcome::Running,
                ),
                mk_exec(
                    "run_as_2",
                    &org_a,
                    &proj_a,
                    &t2,
                    vec![],
                    &agent_a,
                    None,
                    ExecutionOutcome::Running,
                ),
            ],
            ..Default::default()
        })
        .expect_err("duplicate active agent slot must fail");
        assert_eq!(
            agent_slot_err,
            ExecutionError::AgentSlotOccupied {
                agent_id: agent_a.clone(),
                held_by: ExecutionId::new("run_as_1").unwrap(),
            }
        );

        // 3. TicketSlotOccupied
        let ticket_slot_err = ExecutionLocks::from_persisted(PersistedExecutionState {
            executions: vec![
                mk_exec(
                    "run_ts_1",
                    &org_a,
                    &proj_a,
                    &t1,
                    vec![],
                    &agent_a,
                    None,
                    ExecutionOutcome::Running,
                ),
                mk_exec(
                    "run_ts_2",
                    &org_a,
                    &proj_a,
                    &t1,
                    vec![],
                    &agent_b,
                    None,
                    ExecutionOutcome::Running,
                ),
            ],
            ..Default::default()
        })
        .expect_err("duplicate active ticket slot must fail");
        assert_eq!(
            ticket_slot_err,
            ExecutionError::TicketSlotOccupied {
                ticket_id: t1.clone(),
                held_by: ExecutionId::new("run_ts_1").unwrap(),
            }
        );

        // 4. Cross-org agent mismatch (via persisted agent binding & across records)
        let agent_org_err = ExecutionLocks::from_persisted(PersistedExecutionState {
            agents: vec![PersistedAgentBinding {
                agent_id: agent_a.clone(),
                org_id: org_b.clone(),
                runtime: RuntimeKind::Codex,
                host_id: None,
            }],
            executions: vec![mk_exec(
                "run_aorg",
                &org_a,
                &proj_a,
                &t1,
                vec![],
                &agent_a,
                None,
                ExecutionOutcome::Running,
            )],
            ..Default::default()
        })
        .expect_err("cross-org agent binding must fail");
        assert_eq!(
            agent_org_err,
            ExecutionError::AgentOrgMismatch {
                agent_id: agent_a.clone(),
                expected_org_id: org_b.clone(),
                actual_org_id: org_a.clone(),
            }
        );

        // 5. Cross-org project mismatch
        let project_org_err = ExecutionLocks::from_persisted(PersistedExecutionState {
            tickets: vec![PersistedTicketBinding {
                ticket_id: t1.clone(),
                org_id: org_a.clone(),
                project_id: proj_a.clone(),
                parent_ticket_id: None,
            }],
            executions: vec![mk_exec(
                "run_gorg",
                &org_b,
                &proj_a,
                &t2,
                vec![],
                &agent_b,
                None,
                ExecutionOutcome::Completed,
            )],
            ..Default::default()
        })
        .expect_err("cross-org project binding must fail");
        assert_eq!(
            project_org_err,
            ExecutionError::ProjectOrgMismatch {
                project_id: proj_a.clone(),
                expected_org_id: org_a.clone(),
                actual_org_id: org_b.clone(),
            }
        );

        // 6. Cross-org ticket mismatch
        let ticket_org_err = ExecutionLocks::from_persisted(PersistedExecutionState {
            tickets: vec![PersistedTicketBinding {
                ticket_id: t1.clone(),
                org_id: org_a.clone(),
                project_id: proj_a.clone(),
                parent_ticket_id: None,
            }],
            executions: vec![mk_exec(
                "run_torg",
                &org_b,
                &proj_b,
                &t1,
                vec![],
                &agent_b,
                None,
                ExecutionOutcome::Completed,
            )],
            ..Default::default()
        })
        .expect_err("cross-org ticket binding must fail");
        assert_eq!(
            ticket_org_err,
            ExecutionError::TicketOrgMismatch {
                ticket_id: t1.clone(),
                expected_org_id: org_a.clone(),
                actual_org_id: org_b.clone(),
            }
        );

        // 7. Active execution host_id mismatch against persisted agent host_id
        let host_mismatch_err = ExecutionLocks::from_persisted(PersistedExecutionState {
            agents: vec![PersistedAgentBinding {
                agent_id: hosted_agent.clone(),
                org_id: org_a.clone(),
                runtime: RuntimeKind::Antigravity,
                host_id: Some(host_1.clone()),
            }],
            executions: vec![mk_exec(
                "run_agent_wrong_host",
                &org_a,
                &proj_a,
                &t1,
                vec![],
                &hosted_agent,
                Some(host_2.clone()),
                ExecutionOutcome::Running,
            )],
            ..Default::default()
        })
        .expect_err("active execution with mismatched host_id must fail");
        assert_eq!(
            host_mismatch_err,
            ExecutionError::AgentHostMismatch {
                agent_id: hosted_agent,
                expected_host_id: Some(host_1),
                actual_host_id: Some(host_2),
            }
        );

        // 8b. Duplicate PersistedAgentBinding disagreeing on runtime returns AgentRuntimeMismatch.
        let runtime_mismatch_err = ExecutionLocks::from_persisted(PersistedExecutionState {
            agents: vec![
                PersistedAgentBinding {
                    agent_id: agent_a.clone(),
                    org_id: org_a.clone(),
                    runtime: RuntimeKind::Codex,
                    host_id: None,
                },
                PersistedAgentBinding {
                    agent_id: agent_a.clone(),
                    org_id: org_a.clone(),
                    runtime: RuntimeKind::CursorCloud,
                    host_id: None,
                },
            ],
            ..Default::default()
        })
        .expect_err("duplicate agent bindings disagreeing on runtime must fail");
        assert_eq!(
            runtime_mismatch_err,
            ExecutionError::AgentRuntimeMismatch {
                agent_id: agent_a.clone(),
                expected_runtime: RuntimeKind::Codex,
                actual_runtime: RuntimeKind::CursorCloud,
            }
        );

        // 9. Conflicting duplicate stop controls
        let dup_stop_err = ExecutionLocks::from_persisted(PersistedExecutionState {
            stopped_projects: vec![
                (
                    proj_a.clone(),
                    StopControl::new(StopScope::Project, "stop 1").unwrap(),
                ),
                (
                    proj_a.clone(),
                    StopControl::new(StopScope::Project, "stop 2").unwrap(),
                ),
            ],
            ..Default::default()
        })
        .expect_err("conflicting duplicate project stop controls must fail");
        assert_eq!(
            dup_stop_err,
            ExecutionError::ConflictingStopControl {
                scope: StopScope::Project,
                target_id: proj_a.to_string(),
            }
        );

        // 10. Running execution under stopped project
        let running_under_project_stop = ExecutionLocks::from_persisted(PersistedExecutionState {
            executions: vec![mk_exec(
                "run_under_gstop",
                &org_a,
                &proj_a,
                &t1,
                vec![],
                &agent_a,
                None,
                ExecutionOutcome::Running,
            )],
            stopped_projects: vec![(
                proj_a.clone(),
                StopControl::new(StopScope::Project, "halt project").unwrap(),
            )],
            ..Default::default()
        })
        .expect_err("running execution under stopped project must fail");
        assert_eq!(
            running_under_project_stop,
            ExecutionError::RunningExecutionUnderStop {
                execution_id: ExecutionId::new("run_under_gstop").unwrap(),
                scope: StopScope::Project,
            }
        );

        // 11. Running execution under stopped parent ticket (while Cancelling is permitted)
        let running_under_parent_stop = ExecutionLocks::from_persisted(PersistedExecutionState {
            tickets: vec![
                PersistedTicketBinding {
                    ticket_id: t_parent.clone(),
                    org_id: org_a.clone(),
                    project_id: proj_a.clone(),
                    parent_ticket_id: None,
                },
                PersistedTicketBinding {
                    ticket_id: t_child.clone(),
                    org_id: org_a.clone(),
                    project_id: proj_a.clone(),
                    parent_ticket_id: Some(t_parent.clone()),
                },
            ],
            executions: vec![mk_exec(
                "run_under_tstop",
                &org_a,
                &proj_a,
                &t_child,
                vec![t_parent.clone()],
                &agent_a,
                None,
                ExecutionOutcome::Running,
            )],
            stopped_tickets: vec![(
                t_parent.clone(),
                StopControl::new(StopScope::Ticket, "halt parent").unwrap(),
            )],
            ..Default::default()
        })
        .expect_err("running execution under stopped parent ticket must fail");
        assert_eq!(
            running_under_parent_stop,
            ExecutionError::RunningExecutionUnderStop {
                execution_id: ExecutionId::new("run_under_tstop").unwrap(),
                scope: StopScope::Ticket,
            }
        );

        // Cancelling execution under stopped parent ticket restores cleanly.
        let restored_cancelling = ExecutionLocks::from_persisted(PersistedExecutionState {
            tickets: vec![
                PersistedTicketBinding {
                    ticket_id: t_parent.clone(),
                    org_id: org_a.clone(),
                    project_id: proj_a.clone(),
                    parent_ticket_id: None,
                },
                PersistedTicketBinding {
                    ticket_id: t_child.clone(),
                    org_id: org_a.clone(),
                    project_id: proj_a.clone(),
                    parent_ticket_id: Some(t_parent.clone()),
                },
            ],
            executions: vec![mk_exec(
                "run_cancelling_ok",
                &org_a,
                &proj_a,
                &t_child,
                vec![t_parent.clone()],
                &agent_a,
                None,
                ExecutionOutcome::Cancelling,
            )],
            stopped_tickets: vec![(
                t_parent,
                StopControl::new(StopScope::Ticket, "halt parent").unwrap(),
            )],
            ..Default::default()
        })
        .expect("cancelling execution under stopped parent must restore cleanly");
        assert!(restored_cancelling.is_ticket_stopped(&t_child));
        assert!(restored_cancelling.is_agent_locked(&agent_a));
    }

    #[test]
    fn from_persisted_error_precedence_matches_exhaustive_162_combinations() {
        let stop_choices = [None, Some(StopScope::Ticket), Some(StopScope::Project)];
        let hold_choices: [Option<&str>; 3] = [None, Some("   "), Some("transport lost")];
        let note_choices: [Option<&str>; 3] = [None, Some("\t "), Some("verified complete")];

        let mut cases = 0usize;
        for outcome in ExecutionOutcome::ALL {
            for stop_requested in stop_choices {
                for hold_reason in hold_choices {
                    for reconciliation_note in note_choices {
                        cases += 1;
                        let actual = ExecutionRecord::from_persisted(
                            ExecutionId::new("exec_prec").unwrap(),
                            OrgId::new("org_1").unwrap(),
                            ProjectId::new("proj_1").unwrap(),
                            TicketId::new("ticket_1").unwrap(),
                            Vec::new(),
                            AgentId::new("agent_1").unwrap(),
                            None,
                            outcome,
                            stop_requested,
                            hold_reason.map(str::to_string),
                            reconciliation_note.map(str::to_string),
                        )
                        .map(|_| ());

                        let expected = if outcome == ExecutionOutcome::Running
                            && stop_requested.is_some()
                        {
                            Err(ExecutionError::UnexpectedStopRequested)
                        } else if outcome == ExecutionOutcome::Cancelling
                            && stop_requested.is_none()
                        {
                            Err(ExecutionError::MissingStopRequested)
                        } else if hold_reason.is_some_and(|s| s.trim().is_empty()) {
                            Err(ExecutionError::EmptyReason {
                                field: "hold reason",
                            })
                        } else if outcome == ExecutionOutcome::UnknownHold && hold_reason.is_none()
                        {
                            Err(ExecutionError::MissingHoldReason)
                        } else if matches!(
                            outcome,
                            ExecutionOutcome::Running | ExecutionOutcome::Cancelling
                        ) && hold_reason.is_some()
                        {
                            Err(ExecutionError::UnexpectedHoldReason)
                        } else if reconciliation_note.is_some_and(|s| s.trim().is_empty()) {
                            Err(ExecutionError::EmptyReason {
                                field: "reconciliation note",
                            })
                        } else if !outcome.is_terminal() && reconciliation_note.is_some() {
                            Err(ExecutionError::UnexpectedReconciliationNote)
                        } else if outcome.is_terminal()
                            && hold_reason.is_some() != reconciliation_note.is_some()
                        {
                            Err(ExecutionError::InconsistentHoldReconciliation)
                        } else {
                            Ok(())
                        };

                        assert_eq!(
                            actual, expected,
                            "mismatch for outcome={outcome:?} stop={stop_requested:?} hold={hold_reason:?} note={reconciliation_note:?}"
                        );
                    }
                }
            }
        }
        assert_eq!(cases, 162);
    }
}
