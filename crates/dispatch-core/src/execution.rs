use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::domain::{ExecutionOutcome, StopScope, TerminalOutcome};
use crate::ids::{AgentId, ExecutionId, GoalId, HostId, TicketId};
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
    #[error("agent {agent_id} is not active (status: {status:?})")]
    AgentNotActive {
        agent_id: AgentId,
        status: AgentStatus,
    },
    #[error("ticket {ticket_id} is already bound to goal {expected_goal_id}, not {actual_goal_id}")]
    TicketGoalMismatch {
        ticket_id: TicketId,
        expected_goal_id: GoalId,
        actual_goal_id: GoalId,
    },
    #[error("dispatch blocked because goal {0} is stopped")]
    GoalStopped(GoalId),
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
    #[error("shared host {host_id} is currently locked by execution {held_by}")]
    SharedHostLocked {
        host_id: HostId,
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
}

/// Request to acquire execution ownership for a ticket run on an agent (and optional shared host).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionRequest {
    pub execution_id: ExecutionId,
    pub goal_id: GoalId,
    pub ticket_id: TicketId,
    pub agent_id: AgentId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_id: Option<HostId>,
}

impl ExecutionRequest {
    /// Builds an authoritative execution request from a validated [`SubtaskScope`] and roster
    /// [`Agent`], deriving `goal_id`, `ticket_id`, `agent_id`, and `host_id` directly from
    /// domain state so shared-host locking and `Stop Goal` checks cannot be bypassed.
    pub fn for_subtask_and_agent(
        execution_id: ExecutionId,
        subtask: &SubtaskScope,
        agent: &Agent,
    ) -> Result<Self, ExecutionError> {
        if agent.status() != AgentStatus::Active {
            return Err(ExecutionError::AgentNotActive {
                agent_id: agent.id().clone(),
                status: agent.status(),
            });
        }
        Ok(Self {
            execution_id,
            goal_id: subtask.goal_id().clone(),
            ticket_id: subtask.ticket_id().clone(),
            agent_id: agent.id().clone(),
            host_id: agent.host_id().cloned(),
        })
    }
}

/// Recorded stop control blocking future dispatches for a goal or ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StopControl {
    pub scope: StopScope,
    pub reason: String,
}

/// Summary of active executions affected by a `Stop Ticket` or `Stop Goal` operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StopReport {
    pub scope: StopScope,
    pub transitioned_to_cancelling: Vec<ExecutionId>,
    pub already_cancelling: Vec<ExecutionId>,
    pub held_in_unknown: Vec<ExecutionId>,
}

#[derive(Deserialize)]
struct RawExecutionRecord {
    execution_id: ExecutionId,
    goal_id: GoalId,
    ticket_id: TicketId,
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
    goal_id: GoalId,
    ticket_id: TicketId,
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
        if let Some(ref reason) = raw.hold_reason
            && reason.trim().is_empty()
        {
            return Err(ExecutionError::EmptyReason {
                field: "hold reason",
            });
        }
        if raw.outcome == ExecutionOutcome::UnknownHold && raw.hold_reason.is_none() {
            return Err(ExecutionError::MissingHoldReason);
        }
        if let Some(ref note) = raw.reconciliation_note
            && note.trim().is_empty()
        {
            return Err(ExecutionError::EmptyReason {
                field: "reconciliation note",
            });
        }
        Ok(Self {
            execution_id: raw.execution_id,
            goal_id: raw.goal_id,
            ticket_id: raw.ticket_id,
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
    pub fn execution_id(&self) -> &ExecutionId {
        &self.execution_id
    }

    pub fn goal_id(&self) -> &GoalId {
        &self.goal_id
    }

    pub fn ticket_id(&self) -> &TicketId {
        &self.ticket_id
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

/// Pure domain state machine enforcing execution ownership locks, shared-host serialization,
/// `Stop Ticket` / `Stop Goal` controls, and honest outcome transitions.
///
/// Core safety invariants:
/// - At most one active/held execution per `AgentId`.
/// - At most one active/held execution per `TicketId` (preventing concurrent or unconfirmed
///   redispatch on another agent while a prior run is `Running`, `Cancelling`, or `UnknownHold`).
/// - At most one active/held execution per shared `HostId` (e.g. Hermes profiles on one host).
/// - `Cancelling` and `UnknownHold` NEVER release agent, ticket, or host ownership locks and
///   NEVER auto-replay.
/// - Only confirmed terminal outcomes (`Completed`, `Failed`, `Cancelled`) release locks.
/// - `Stop Goal` blocks all child/subtask dispatches under that goal and transitions `Running`
///   work cleanly to `Cancelling`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecutionLocks {
    executions: BTreeMap<ExecutionId, ExecutionRecord>,
    agent_locks: BTreeMap<AgentId, ExecutionId>,
    ticket_locks: BTreeMap<TicketId, ExecutionId>,
    host_locks: BTreeMap<HostId, ExecutionId>,
    ticket_goals: BTreeMap<TicketId, GoalId>,
    stopped_goals: BTreeMap<GoalId, StopControl>,
    stopped_tickets: BTreeMap<TicketId, StopControl>,
}

impl ExecutionLocks {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers the authoritative `ticket_id -> goal_id` mapping ahead of dispatch so a ticket
    /// cannot be routed under a different `goal_id` to bypass `Stop Goal`.
    pub fn bind_ticket_to_goal(
        &mut self,
        ticket_id: TicketId,
        goal_id: GoalId,
    ) -> Result<(), ExecutionError> {
        if let Some(existing) = self.ticket_goals.get(&ticket_id) {
            if existing != &goal_id {
                return Err(ExecutionError::TicketGoalMismatch {
                    ticket_id,
                    expected_goal_id: existing.clone(),
                    actual_goal_id: goal_id,
                });
            }
            return Ok(());
        }
        self.ticket_goals.insert(ticket_id, goal_id);
        Ok(())
    }

    /// Resolves the agent from `roster` and derives authoritative `goal_id`, `ticket_id`,
    /// `agent_id`, and `host_id` from `subtask` and `roster` before acquiring ownership locks.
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

    /// Acquires the agent, ticket, and (when present) shared-host ownership locks for a run.
    pub fn acquire_slot(
        &mut self,
        request: ExecutionRequest,
    ) -> Result<&ExecutionRecord, ExecutionError> {
        if self.executions.contains_key(&request.execution_id) {
            return Err(ExecutionError::DuplicateExecutionId(request.execution_id));
        }
        if let Some(bound_goal) = self.ticket_goals.get(&request.ticket_id)
            && bound_goal != &request.goal_id
        {
            return Err(ExecutionError::TicketGoalMismatch {
                ticket_id: request.ticket_id,
                expected_goal_id: bound_goal.clone(),
                actual_goal_id: request.goal_id,
            });
        }
        if self.stopped_goals.contains_key(&request.goal_id) {
            return Err(ExecutionError::GoalStopped(request.goal_id));
        }
        if self.stopped_tickets.contains_key(&request.ticket_id) {
            return Err(ExecutionError::TicketStopped(request.ticket_id));
        }
        if let Some(held_by) = self.ticket_locks.get(&request.ticket_id) {
            return Err(ExecutionError::TicketSlotOccupied {
                ticket_id: request.ticket_id,
                held_by: held_by.clone(),
            });
        }
        if let Some(held_by) = self.agent_locks.get(&request.agent_id) {
            return Err(ExecutionError::AgentSlotOccupied {
                agent_id: request.agent_id,
                held_by: held_by.clone(),
            });
        }
        if let Some(ref host_id) = request.host_id
            && let Some(held_by) = self.host_locks.get(host_id)
        {
            return Err(ExecutionError::SharedHostLocked {
                host_id: host_id.clone(),
                held_by: held_by.clone(),
            });
        }

        let exec_id = request.execution_id.clone();
        self.ticket_goals
            .entry(request.ticket_id.clone())
            .or_insert_with(|| request.goal_id.clone());
        self.ticket_locks
            .insert(request.ticket_id.clone(), exec_id.clone());
        self.agent_locks
            .insert(request.agent_id.clone(), exec_id.clone());
        if let Some(ref host_id) = request.host_id {
            self.host_locks.insert(host_id.clone(), exec_id.clone());
        }

        let record = ExecutionRecord {
            execution_id: exec_id.clone(),
            goal_id: request.goal_id,
            ticket_id: request.ticket_id,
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

    /// Transitions a `Running` execution into `Cancelling` while retaining all ownership locks.
    pub fn request_cancel(
        &mut self,
        execution_id: &ExecutionId,
        scope: StopScope,
    ) -> Result<ExecutionOutcome, ExecutionError> {
        let record = self
            .executions
            .get_mut(execution_id)
            .ok_or_else(|| ExecutionError::ExecutionNotFound(execution_id.clone()))?;

        match record.outcome {
            ExecutionOutcome::Running => {
                record.outcome = ExecutionOutcome::Cancelling;
                record.stop_requested = Some(scope);
                Ok(ExecutionOutcome::Cancelling)
            }
            ExecutionOutcome::Cancelling => {
                if record.stop_requested.is_none() || scope == StopScope::Goal {
                    record.stop_requested = Some(scope);
                }
                Ok(ExecutionOutcome::Cancelling)
            }
            other => Err(ExecutionError::InvalidTransition {
                execution_id: execution_id.clone(),
                from: other,
                to: ExecutionOutcome::Cancelling,
            }),
        }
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

        match record.outcome {
            ExecutionOutcome::Running | ExecutionOutcome::Cancelling => {
                record.outcome = ExecutionOutcome::UnknownHold;
                record.hold_reason = Some(reason);
                Ok(())
            }
            other => Err(ExecutionError::InvalidTransition {
                execution_id: execution_id.clone(),
                from: other,
                to: ExecutionOutcome::UnknownHold,
            }),
        }
    }

    /// Confirms a terminal outcome (`Completed`, `Failed`, or `Cancelled`) for a `Running` or
    /// `Cancelling` execution, releasing its agent, ticket, and shared-host locks.
    ///
    /// Executions in `UnknownHold` are rejected here and must go through [`Self::reconcile_hold`].
    pub fn finish(
        &mut self,
        execution_id: &ExecutionId,
        terminal: TerminalOutcome,
    ) -> Result<(), ExecutionError> {
        let outcome = ExecutionOutcome::from(terminal);
        let (agent_id, ticket_id, host_id) = {
            let record = self
                .executions
                .get_mut(execution_id)
                .ok_or_else(|| ExecutionError::ExecutionNotFound(execution_id.clone()))?;

            match record.outcome {
                ExecutionOutcome::Running | ExecutionOutcome::Cancelling => {
                    record.outcome = outcome;
                    (
                        record.agent_id.clone(),
                        record.ticket_id.clone(),
                        record.host_id.clone(),
                    )
                }
                ExecutionOutcome::UnknownHold => {
                    return Err(ExecutionError::RequiresExplicitReconciliation(
                        execution_id.clone(),
                    ));
                }
                other => {
                    return Err(ExecutionError::InvalidTransition {
                        execution_id: execution_id.clone(),
                        from: other,
                        to: outcome,
                    });
                }
            }
        };

        self.release_locks(execution_id, &agent_id, &ticket_id, host_id.as_ref());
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

        let outcome = ExecutionOutcome::from(terminal);
        let (agent_id, ticket_id, host_id) = {
            let record = self
                .executions
                .get_mut(execution_id)
                .ok_or_else(|| ExecutionError::ExecutionNotFound(execution_id.clone()))?;

            if record.outcome != ExecutionOutcome::UnknownHold {
                return Err(ExecutionError::NotInUnknownHold(
                    execution_id.clone(),
                    record.outcome,
                ));
            }
            record.outcome = outcome;
            record.reconciliation_note = Some(resolution_note);
            (
                record.agent_id.clone(),
                record.ticket_id.clone(),
                record.host_id.clone(),
            )
        };

        self.release_locks(execution_id, &agent_id, &ticket_id, host_id.as_ref());
        Ok(())
    }

    /// Activates `Stop Ticket` for a single ticket: blocks future dispatches for `ticket_id` and
    /// transitions any `Running` execution for that ticket to `Cancelling` without prematurely
    /// releasing locks.
    ///
    /// To stop a parent ticket together with nested child subtasks, use [`Self::stop_ticket_tree`].
    pub fn stop_ticket(
        &mut self,
        ticket_id: TicketId,
        reason: impl Into<String>,
    ) -> Result<StopReport, ExecutionError> {
        self.stop_ticket_tree(ticket_id, std::iter::empty(), reason)
    }

    /// Activates `Stop Ticket` atomically for `root_ticket_id` and all supplied descendant subtask
    /// ticket IDs.
    pub fn stop_ticket_tree(
        &mut self,
        root_ticket_id: TicketId,
        descendant_ticket_ids: impl IntoIterator<Item = TicketId>,
        reason: impl Into<String>,
    ) -> Result<StopReport, ExecutionError> {
        let reason = reason.into();
        if reason.trim().is_empty() {
            return Err(ExecutionError::EmptyReason {
                field: "stop reason",
            });
        }

        let mut target_tickets = Vec::new();
        target_tickets.push(root_ticket_id);
        target_tickets.extend(descendant_ticket_ids);

        for ticket_id in &target_tickets {
            self.stopped_tickets.insert(
                ticket_id.clone(),
                StopControl {
                    scope: StopScope::Ticket,
                    reason: reason.clone(),
                },
            );
        }

        let mut transitioned_to_cancelling = Vec::new();
        let mut already_cancelling = Vec::new();
        let mut held_in_unknown = Vec::new();

        for record in self.executions.values_mut() {
            if !target_tickets.contains(&record.ticket_id) {
                continue;
            }
            match record.outcome {
                ExecutionOutcome::Running => {
                    record.outcome = ExecutionOutcome::Cancelling;
                    record.stop_requested = Some(StopScope::Ticket);
                    transitioned_to_cancelling.push(record.execution_id.clone());
                }
                ExecutionOutcome::Cancelling => {
                    if record.stop_requested.is_none() {
                        record.stop_requested = Some(StopScope::Ticket);
                    }
                    already_cancelling.push(record.execution_id.clone());
                }
                ExecutionOutcome::UnknownHold => {
                    if record.stop_requested.is_none() {
                        record.stop_requested = Some(StopScope::Ticket);
                    }
                    held_in_unknown.push(record.execution_id.clone());
                }
                ExecutionOutcome::Completed
                | ExecutionOutcome::Failed
                | ExecutionOutcome::Cancelled => {}
            }
        }

        Ok(StopReport {
            scope: StopScope::Ticket,
            transitioned_to_cancelling,
            already_cancelling,
            held_in_unknown,
        })
    }

    /// Activates `Stop Goal`: blocks all future child/subtask dispatches under `goal_id` and
    /// transitions all `Running` executions belonging to that goal to `Cancelling` without
    /// prematurely releasing locks.
    pub fn stop_goal(
        &mut self,
        goal_id: GoalId,
        reason: impl Into<String>,
    ) -> Result<StopReport, ExecutionError> {
        let reason = reason.into();
        if reason.trim().is_empty() {
            return Err(ExecutionError::EmptyReason {
                field: "stop reason",
            });
        }

        self.stopped_goals.insert(
            goal_id.clone(),
            StopControl {
                scope: StopScope::Goal,
                reason,
            },
        );

        let mut transitioned_to_cancelling = Vec::new();
        let mut already_cancelling = Vec::new();
        let mut held_in_unknown = Vec::new();

        for record in self.executions.values_mut() {
            if record.goal_id != goal_id {
                continue;
            }
            match record.outcome {
                ExecutionOutcome::Running => {
                    record.outcome = ExecutionOutcome::Cancelling;
                    record.stop_requested = Some(StopScope::Goal);
                    transitioned_to_cancelling.push(record.execution_id.clone());
                }
                ExecutionOutcome::Cancelling => {
                    record.stop_requested = Some(StopScope::Goal);
                    already_cancelling.push(record.execution_id.clone());
                }
                ExecutionOutcome::UnknownHold => {
                    record.stop_requested = Some(StopScope::Goal);
                    held_in_unknown.push(record.execution_id.clone());
                }
                ExecutionOutcome::Completed
                | ExecutionOutcome::Failed
                | ExecutionOutcome::Cancelled => {}
            }
        }

        Ok(StopReport {
            scope: StopScope::Goal,
            transitioned_to_cancelling,
            already_cancelling,
            held_in_unknown,
        })
    }

    /// Clears a `Stop Ticket` block so future dispatches may proceed (never releases held locks).
    pub fn resume_ticket(&mut self, ticket_id: &TicketId) -> bool {
        self.stopped_tickets.remove(ticket_id).is_some()
    }

    /// Clears a `Stop Goal` block so future dispatches may proceed (never releases held locks).
    pub fn resume_goal(&mut self, goal_id: &GoalId) -> bool {
        self.stopped_goals.remove(goal_id).is_some()
    }

    pub fn execution(&self, execution_id: &ExecutionId) -> Option<&ExecutionRecord> {
        self.executions.get(execution_id)
    }

    pub fn active_execution_for_agent(&self, agent_id: &AgentId) -> Option<&ExecutionId> {
        self.agent_locks.get(agent_id)
    }

    pub fn active_execution_for_ticket(&self, ticket_id: &TicketId) -> Option<&ExecutionId> {
        self.ticket_locks.get(ticket_id)
    }

    pub fn active_execution_for_host(&self, host_id: &HostId) -> Option<&ExecutionId> {
        self.host_locks.get(host_id)
    }

    pub fn is_agent_locked(&self, agent_id: &AgentId) -> bool {
        self.agent_locks.contains_key(agent_id)
    }

    pub fn is_ticket_locked(&self, ticket_id: &TicketId) -> bool {
        self.ticket_locks.contains_key(ticket_id)
    }

    pub fn is_host_locked(&self, host_id: &HostId) -> bool {
        self.host_locks.contains_key(host_id)
    }

    pub fn is_goal_stopped(&self, goal_id: &GoalId) -> bool {
        self.stopped_goals.contains_key(goal_id)
    }

    pub fn is_ticket_stopped(&self, ticket_id: &TicketId) -> bool {
        self.stopped_tickets.contains_key(ticket_id)
    }

    /// Returns true if an execution may be automatically replayed.
    ///
    /// Always returns `false`, guaranteeing `Cancelling` and `UnknownHold` never auto-replay.
    pub fn can_auto_replay(&self, execution_id: &ExecutionId) -> bool {
        self.executions
            .get(execution_id)
            .is_some_and(|record| record.outcome.allows_auto_replay())
    }

    fn release_locks(
        &mut self,
        execution_id: &ExecutionId,
        agent_id: &AgentId,
        ticket_id: &TicketId,
        host_id: Option<&HostId>,
    ) {
        if self.agent_locks.get(agent_id) == Some(execution_id) {
            self.agent_locks.remove(agent_id);
        }
        if self.ticket_locks.get(ticket_id) == Some(execution_id) {
            self.ticket_locks.remove(ticket_id);
        }
        if let Some(host_id) = host_id
            && self.host_locks.get(host_id) == Some(execution_id)
        {
            self.host_locks.remove(host_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{ActionType, RuntimeKind};
    use crate::ids::{OrgId, ProjectId, TeamId};
    use crate::org::{Organization, Team};
    use crate::policy::{GoalScope, PolicyScope, ProjectPolicy, RepoIdentifier};

    fn req(
        exec: &str,
        goal: &str,
        ticket: &str,
        agent: &str,
        host: Option<&str>,
    ) -> ExecutionRequest {
        ExecutionRequest {
            execution_id: ExecutionId::new(exec).unwrap(),
            goal_id: GoalId::new(goal).unwrap(),
            ticket_id: TicketId::new(ticket).unwrap(),
            agent_id: AgentId::new(agent).unwrap(),
            host_id: host.map(|h| HostId::new(h).unwrap()),
        }
    }

    #[test]
    fn enforces_single_slot_per_agent_ticket_and_serialized_shared_host_locks() {
        let mut locks = ExecutionLocks::new();
        locks
            .acquire_slot(req("run_1", "g1", "t1", "hermes_a", Some("host_shared")))
            .expect("first run acquires agent + ticket + shared host");

        // Same agent cannot acquire a second concurrent slot.
        assert_eq!(
            locks.acquire_slot(req("run_2", "g1", "t2", "hermes_a", None)),
            Err(ExecutionError::AgentSlotOccupied {
                agent_id: AgentId::new("hermes_a").unwrap(),
                held_by: ExecutionId::new("run_1").unwrap(),
            })
        );

        // Same ticket cannot be dispatched onto a different agent/host while `run_1` holds it.
        assert_eq!(
            locks.acquire_slot(req("run_dup_ticket", "g1", "t1", "codex_1", None)),
            Err(ExecutionError::TicketSlotOccupied {
                ticket_id: TicketId::new("t1").unwrap(),
                held_by: ExecutionId::new("run_1").unwrap(),
            })
        );

        // Different Hermes profile on the same shared host is serialized behind `run_1`.
        assert_eq!(
            locks.acquire_slot(req("run_3", "g1", "t2", "hermes_b", Some("host_shared"))),
            Err(ExecutionError::SharedHostLocked {
                host_id: HostId::new("host_shared").unwrap(),
                held_by: ExecutionId::new("run_1").unwrap(),
            })
        );

        // Agent on a different host (or cloud without shared host) proceeds concurrently.
        locks
            .acquire_slot(req("run_4", "g1", "t3", "codex_1", None))
            .expect("independent agent runs concurrently");

        // Finishing `run_1` as Failed releases agent, ticket, and host locks.
        locks
            .finish(&ExecutionId::new("run_1").unwrap(), TerminalOutcome::Failed)
            .expect("failed releases lock");
        assert!(!locks.is_agent_locked(&AgentId::new("hermes_a").unwrap()));
        assert!(!locks.is_ticket_locked(&TicketId::new("t1").unwrap()));
        assert!(!locks.is_host_locked(&HostId::new("host_shared").unwrap()));

        // Now `hermes_b` can acquire the shared host lock for `t1`.
        locks
            .acquire_slot(req("run_5", "g1", "t1", "hermes_b", Some("host_shared")))
            .expect("shared host and ticket now available");
    }

    #[test]
    fn cancelling_and_unknown_hold_retain_all_locks_and_never_auto_replay() {
        let mut locks = ExecutionLocks::new();
        let run1 = ExecutionId::new("run_1").unwrap();
        let agent = AgentId::new("hermes_a").unwrap();
        let ticket = TicketId::new("t1").unwrap();
        let host = HostId::new("host_shared").unwrap();

        locks
            .acquire_slot(req("run_1", "g1", "t1", "hermes_a", Some("host_shared")))
            .unwrap();

        // Transition to Cancelling: agent, ticket, and host locks stay held; no auto-replay.
        assert_eq!(
            locks.request_cancel(&run1, StopScope::Ticket).unwrap(),
            ExecutionOutcome::Cancelling
        );
        assert!(locks.is_agent_locked(&agent));
        assert!(locks.is_ticket_locked(&ticket));
        assert!(locks.is_host_locked(&host));
        assert!(!locks.can_auto_replay(&run1));

        // Another agent cannot redispatch `t1` while `run_1` is still Cancelling.
        assert_eq!(
            locks.acquire_slot(req("run_redispatch", "g1", "t1", "codex_free", None)),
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
        assert!(locks.is_host_locked(&host));
        assert!(!locks.can_auto_replay(&run1));

        // Neither sibling Hermes profile on shared host nor another agent for `t1` may start.
        assert!(matches!(
            locks.acquire_slot(req("run_2", "g1", "t2", "hermes_b", Some("host_shared"))),
            Err(ExecutionError::SharedHostLocked { .. })
        ));
        assert!(matches!(
            locks.acquire_slot(req("run_3", "g1", "t1", "codex_free", None)),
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
        assert!(!locks.is_host_locked(&host));
    }

    #[test]
    fn stop_goal_blocks_all_child_subtask_dispatches_and_transitions_active_work() {
        let mut locks = ExecutionLocks::new();
        locks
            .acquire_slot(req("run_a", "goal_1", "sub_1", "agent_1", None))
            .unwrap();
        locks
            .acquire_slot(req("run_b", "goal_1", "sub_2", "agent_2", None))
            .unwrap();
        locks
            .acquire_slot(req("run_other", "goal_2", "sub_9", "agent_3", None))
            .unwrap();

        locks
            .mark_unknown_hold(&ExecutionId::new("run_b").unwrap(), "network partition")
            .unwrap();

        let report = locks
            .stop_goal(GoalId::new("goal_1").unwrap(), "operator requested halt")
            .unwrap();
        assert_eq!(report.scope, StopScope::Goal);
        assert_eq!(
            report.transitioned_to_cancelling,
            vec![ExecutionId::new("run_a").unwrap()]
        );
        assert_eq!(
            report.held_in_unknown,
            vec![ExecutionId::new("run_b").unwrap()]
        );

        // Audit trail records StopScope::Goal even on UnknownHold executions.
        assert_eq!(
            locks
                .execution(&ExecutionId::new("run_b").unwrap())
                .unwrap()
                .stop_requested(),
            Some(StopScope::Goal)
        );

        // Unrelated goal_2 execution stays Running untouched.
        assert_eq!(
            locks
                .execution(&ExecutionId::new("run_other").unwrap())
                .unwrap()
                .outcome(),
            ExecutionOutcome::Running
        );

        // Any new subtask dispatch under goal_1 is blocked immediately.
        assert_eq!(
            locks.acquire_slot(req("run_c", "goal_1", "sub_3", "agent_4", None)),
            Err(ExecutionError::GoalStopped(GoalId::new("goal_1").unwrap()))
        );

        // Smuggling `sub_1` under a different goal_id is rejected by ticket-goal binding.
        assert_eq!(
            locks.acquire_slot(req("run_smuggle", "goal_2", "sub_1", "agent_4", None)),
            Err(ExecutionError::TicketGoalMismatch {
                ticket_id: TicketId::new("sub_1").unwrap(),
                expected_goal_id: GoalId::new("goal_1").unwrap(),
                actual_goal_id: GoalId::new("goal_2").unwrap(),
            })
        );

        // Locks for `run_a` (Cancelling) and `run_b` (UnknownHold) remain held even if goal resumes.
        assert!(locks.resume_goal(&GoalId::new("goal_1").unwrap()));
        assert!(locks.is_agent_locked(&AgentId::new("agent_1").unwrap()));
        assert!(locks.is_agent_locked(&AgentId::new("agent_2").unwrap()));
        assert!(matches!(
            locks.acquire_slot(req("run_d", "goal_1", "sub_4", "agent_1", None)),
            Err(ExecutionError::AgentSlotOccupied { .. })
        ));
        // Even on a free agent, `sub_1` stays locked while `run_a` is Cancelling!
        assert!(matches!(
            locks.acquire_slot(req("run_e", "goal_1", "sub_1", "agent_4", None)),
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
    fn stop_ticket_and_verified_roster_dispatch_enforce_authoritative_host_and_tree() {
        let mut roster = OrgRoster::new();
        let org = OrgId::new("org_1").unwrap();
        let team = TeamId::new("team_1").unwrap();
        roster
            .register_organization(Organization::new(org.clone(), "Acme", "acme").unwrap())
            .unwrap();
        roster
            .register_team(Team::new(team.clone(), org.clone(), "Core", "CORE").unwrap())
            .unwrap();
        let host = HostId::new("host_hermes_1").unwrap();
        let a1 = AgentId::new("hermes_1").unwrap();
        let a2 = AgentId::new("hermes_2").unwrap();
        roster
            .register_agent(
                Agent::new(
                    a1.clone(),
                    org.clone(),
                    team.clone(),
                    "Hermes 1",
                    "eng",
                    RuntimeKind::Hermes,
                )
                .unwrap()
                .with_host(host.clone()),
            )
            .unwrap();
        roster
            .register_agent(
                Agent::new(
                    a2.clone(),
                    org,
                    team,
                    "Hermes 2",
                    "eng",
                    RuntimeKind::Hermes,
                )
                .unwrap()
                .with_host(host.clone()),
            )
            .unwrap();

        let project = ProjectPolicy::new(
            ProjectId::new("proj_1").unwrap(),
            PolicyScope::new(
                [RepoIdentifier::parse("acme/dispatch").unwrap()],
                [],
                [ActionType::ReadRepo],
            ),
        );
        let goal = GoalScope::derive(
            GoalId::new("goal_1").unwrap(),
            &project,
            project.scope.clone(),
        )
        .unwrap();
        let parent_subtask = SubtaskScope::derive(
            TicketId::new("t_parent").unwrap(),
            &goal,
            project.scope.clone(),
        )
        .unwrap();
        let child_subtask = parent_subtask
            .narrow_child(TicketId::new("t_child").unwrap(), project.scope.clone())
            .unwrap();

        let mut locks = ExecutionLocks::new();
        locks
            .acquire_slot_verified(
                ExecutionId::new("run_1").unwrap(),
                &parent_subtask,
                &a1,
                &roster,
            )
            .expect("verified dispatch acquires authoritative shared host lock");

        // Second Hermes profile on the same roster host is serialized automatically.
        assert_eq!(
            locks.acquire_slot_verified(
                ExecutionId::new("run_2").unwrap(),
                &child_subtask,
                &a2,
                &roster,
            ),
            Err(ExecutionError::SharedHostLocked {
                host_id: host,
                held_by: ExecutionId::new("run_1").unwrap(),
            })
        );

        // `stop_ticket_tree` blocks both parent and child subtasks atomically.
        let report = locks
            .stop_ticket_tree(
                TicketId::new("t_parent").unwrap(),
                [TicketId::new("t_child").unwrap()],
                "parent ticket cancelled",
            )
            .unwrap();
        assert_eq!(
            report.transitioned_to_cancelling,
            vec![ExecutionId::new("run_1").unwrap()]
        );
        assert!(locks.is_ticket_stopped(&TicketId::new("t_parent").unwrap()));
        assert!(locks.is_ticket_stopped(&TicketId::new("t_child").unwrap()));
    }

    #[test]
    fn execution_record_deserialize_requires_hold_reason_for_unknown_hold() {
        let missing_reason = r#"{
            "execution_id": "run_1",
            "goal_id": "goal_1",
            "ticket_id": "t1",
            "agent_id": "a1",
            "outcome": "unknown_hold"
        }"#;
        assert!(serde_json::from_str::<ExecutionRecord>(missing_reason).is_err());
    }
}
