//! Cancellation, unknown holds, terminal outcomes, and ownership release.

use dispatch_kernels::domain::execution_locks as kernels;

use crate::domain::{ExecutionOutcome, StopScope, TerminalOutcome};
use crate::ids::{AgentId, ExecutionId, TicketId};

use super::error::ExecutionError;
use super::locks::ExecutionLocks;

impl ExecutionLocks {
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

    pub(super) fn release_locks(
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
