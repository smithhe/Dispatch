//! Execution records and validation of persisted outcomes.

use std::collections::BTreeSet;

use dispatch_kernels::domain::execution_locks as kernels;
use serde::{Deserialize, Serialize};

use crate::domain::{ExecutionOutcome, StopScope};
use crate::ids::{AgentId, ExecutionId, HostId, OrgId, ProjectId, TicketId};

use super::error::ExecutionError;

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
    pub(super) execution_id: ExecutionId,
    pub(super) org_id: OrgId,
    pub(super) project_id: ProjectId,
    pub(super) ticket_id: TicketId,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) ancestor_ticket_ids: Vec<TicketId>,
    pub(super) agent_id: AgentId,
    pub(super) host_id: Option<HostId>,
    pub(super) outcome: ExecutionOutcome,
    pub(super) stop_requested: Option<StopScope>,
    pub(super) hold_reason: Option<String>,
    pub(super) reconciliation_note: Option<String>,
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
