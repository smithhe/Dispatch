use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::domain::{ExecutionOutcome, StopScope, TerminalOutcome};
use crate::ids::{AgentId, ExecutionId, GoalId, HostId, TicketId};

/// Errors produced by execution ownership lock and lifecycle transitions.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ExecutionError {
    #[error("execution ID already exists: {0}")]
    DuplicateExecutionId(ExecutionId),
    #[error("execution not found: {0}")]
    ExecutionNotFound(ExecutionId),
    #[error("dispatch blocked because goal {0} is stopped")]
    GoalStopped(GoalId),
    #[error("dispatch blocked because ticket {0} is stopped")]
    TicketStopped(TicketId),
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

/// Tracked state of a single execution attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
/// - At most one active/held execution per shared `HostId` (e.g. Hermes profiles on one host).
/// - `Cancelling` and `UnknownHold` NEVER release agent or host ownership locks and NEVER
///   auto-replay.
/// - Only confirmed terminal outcomes (`Completed`, `Failed`, `Cancelled`) release locks.
/// - `Stop Goal` blocks all child/subtask dispatches under that goal and transitions `Running`
///   work cleanly to `Cancelling`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecutionLocks {
    executions: BTreeMap<ExecutionId, ExecutionRecord>,
    agent_locks: BTreeMap<AgentId, ExecutionId>,
    host_locks: BTreeMap<HostId, ExecutionId>,
    stopped_goals: BTreeMap<GoalId, StopControl>,
    stopped_tickets: BTreeMap<TicketId, StopControl>,
}

impl ExecutionLocks {
    pub fn new() -> Self {
        Self::default()
    }

    /// Acquires the agent slot (and shared-host lock when `host_id` is present) for a new execution.
    pub fn acquire_slot(
        &mut self,
        request: ExecutionRequest,
    ) -> Result<&ExecutionRecord, ExecutionError> {
        if self.executions.contains_key(&request.execution_id) {
            return Err(ExecutionError::DuplicateExecutionId(request.execution_id));
        }
        if self.stopped_goals.contains_key(&request.goal_id) {
            return Err(ExecutionError::GoalStopped(request.goal_id));
        }
        if self.stopped_tickets.contains_key(&request.ticket_id) {
            return Err(ExecutionError::TicketStopped(request.ticket_id));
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
    /// `Cancelling` execution, releasing its agent slot and shared-host lock.
    ///
    /// Executions in `UnknownHold` are rejected here and must go through [`Self::reconcile_hold`].
    pub fn finish(
        &mut self,
        execution_id: &ExecutionId,
        terminal: TerminalOutcome,
    ) -> Result<(), ExecutionError> {
        let outcome = ExecutionOutcome::from(terminal);
        let (agent_id, host_id) = {
            let record = self
                .executions
                .get_mut(execution_id)
                .ok_or_else(|| ExecutionError::ExecutionNotFound(execution_id.clone()))?;

            match record.outcome {
                ExecutionOutcome::Running | ExecutionOutcome::Cancelling => {
                    record.outcome = outcome;
                    (record.agent_id.clone(), record.host_id.clone())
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

        self.release_locks(execution_id, &agent_id, host_id.as_ref());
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
        let (agent_id, host_id) = {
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
            (record.agent_id.clone(), record.host_id.clone())
        };

        self.release_locks(execution_id, &agent_id, host_id.as_ref());
        Ok(())
    }

    /// Activates `Stop Ticket`: blocks future dispatches for `ticket_id` and transitions any
    /// `Running` execution for that ticket to `Cancelling` without prematurely releasing locks.
    pub fn stop_ticket(
        &mut self,
        ticket_id: TicketId,
        reason: impl Into<String>,
    ) -> Result<StopReport, ExecutionError> {
        let reason = reason.into();
        if reason.trim().is_empty() {
            return Err(ExecutionError::EmptyReason {
                field: "stop reason",
            });
        }

        self.stopped_tickets.insert(
            ticket_id.clone(),
            StopControl {
                scope: StopScope::Ticket,
                reason,
            },
        );

        let mut transitioned_to_cancelling = Vec::new();
        let mut already_cancelling = Vec::new();
        let mut held_in_unknown = Vec::new();

        for record in self.executions.values_mut() {
            if record.ticket_id != ticket_id {
                continue;
            }
            match record.outcome {
                ExecutionOutcome::Running => {
                    record.outcome = ExecutionOutcome::Cancelling;
                    record.stop_requested = Some(StopScope::Ticket);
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

    pub fn active_execution_for_host(&self, host_id: &HostId) -> Option<&ExecutionId> {
        self.host_locks.get(host_id)
    }

    pub fn is_agent_locked(&self, agent_id: &AgentId) -> bool {
        self.agent_locks.contains_key(agent_id)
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
        host_id: Option<&HostId>,
    ) {
        if self.agent_locks.get(agent_id) == Some(execution_id) {
            self.agent_locks.remove(agent_id);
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
    fn enforces_single_slot_per_agent_and_serialized_shared_host_locks() {
        let mut locks = ExecutionLocks::new();
        locks
            .acquire_slot(req("run_1", "g1", "t1", "hermes_a", Some("host_shared")))
            .expect("first run acquires agent + shared host");

        // Same agent cannot acquire a second concurrent slot.
        assert_eq!(
            locks.acquire_slot(req("run_2", "g1", "t2", "hermes_a", None)),
            Err(ExecutionError::AgentSlotOccupied {
                agent_id: AgentId::new("hermes_a").unwrap(),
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

        // Finishing `run_1` as Failed releases both agent and host locks.
        locks
            .finish(&ExecutionId::new("run_1").unwrap(), TerminalOutcome::Failed)
            .expect("failed releases lock");
        assert!(!locks.is_agent_locked(&AgentId::new("hermes_a").unwrap()));
        assert!(!locks.is_host_locked(&HostId::new("host_shared").unwrap()));

        // Now `hermes_b` can acquire the shared host lock.
        locks
            .acquire_slot(req("run_5", "g1", "t2", "hermes_b", Some("host_shared")))
            .expect("shared host now available");
    }

    #[test]
    fn cancelling_and_unknown_hold_retain_locks_and_never_auto_replay() {
        let mut locks = ExecutionLocks::new();
        let run1 = ExecutionId::new("run_1").unwrap();
        let agent = AgentId::new("hermes_a").unwrap();
        let host = HostId::new("host_shared").unwrap();

        locks
            .acquire_slot(req("run_1", "g1", "t1", "hermes_a", Some("host_shared")))
            .unwrap();

        // Transition to Cancelling: locks stay held, no auto-replay.
        assert_eq!(
            locks.request_cancel(&run1, StopScope::Ticket).unwrap(),
            ExecutionOutcome::Cancelling
        );
        assert!(locks.is_agent_locked(&agent));
        assert!(locks.is_host_locked(&host));
        assert!(!locks.can_auto_replay(&run1));

        // Transition Cancelling -> UnknownHold when cancel ACK times out: locks STILL held.
        locks
            .mark_unknown_hold(&run1, "worker disconnected before cancel acknowledgement")
            .unwrap();
        assert!(locks.is_agent_locked(&agent));
        assert!(locks.is_host_locked(&host));
        assert!(!locks.can_auto_replay(&run1));

        // Sibling Hermes profile still blocked on shared host while in UnknownHold.
        assert!(matches!(
            locks.acquire_slot(req("run_2", "g1", "t2", "hermes_b", Some("host_shared"))),
            Err(ExecutionError::SharedHostLocked { .. })
        ));

        // Normal `finish` refuses UnknownHold; must use explicit `reconcile_hold`.
        assert_eq!(
            locks.finish(&run1, TerminalOutcome::Cancelled),
            Err(ExecutionError::RequiresExplicitReconciliation(run1.clone()))
        );
        assert!(locks.is_agent_locked(&agent));

        // Explicit reconciliation confirms Cancelled and releases both locks.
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

        // Locks for `run_a` (Cancelling) and `run_b` (UnknownHold) remain held even if goal resumes.
        assert!(locks.resume_goal(&GoalId::new("goal_1").unwrap()));
        assert!(locks.is_agent_locked(&AgentId::new("agent_1").unwrap()));
        assert!(locks.is_agent_locked(&AgentId::new("agent_2").unwrap()));
        assert!(matches!(
            locks.acquire_slot(req("run_d", "goal_1", "sub_4", "agent_1", None)),
            Err(ExecutionError::AgentSlotOccupied { .. })
        ));

        // Confirm cancellation of `run_a` releases `agent_1`.
        locks
            .finish(
                &ExecutionId::new("run_a").unwrap(),
                TerminalOutcome::Cancelled,
            )
            .unwrap();
        assert!(!locks.is_agent_locked(&AgentId::new("agent_1").unwrap()));
    }

    #[test]
    fn stop_ticket_blocks_only_that_ticket_and_preserves_siblings() {
        let mut locks = ExecutionLocks::new();
        locks
            .acquire_slot(req("run_1", "goal_1", "t1", "agent_1", None))
            .unwrap();

        let report = locks
            .stop_ticket(TicketId::new("t1").unwrap(), "ticket superseded")
            .unwrap();
        assert_eq!(
            report.transitioned_to_cancelling,
            vec![ExecutionId::new("run_1").unwrap()]
        );

        assert_eq!(
            locks.acquire_slot(req("run_2", "goal_1", "t1", "agent_2", None)),
            Err(ExecutionError::TicketStopped(TicketId::new("t1").unwrap()))
        );
        // Sibling ticket under the same goal can still dispatch.
        locks
            .acquire_slot(req("run_3", "goal_1", "t2", "agent_2", None))
            .expect("sibling ticket unaffected by Stop Ticket");
    }
}
