//! Pure, allocation-free execution ownership lock, honest outcome hold,
//! monotonic stop-scope, and keyed slot release decision kernels.

/// First-class agent execution runtimes supported by Dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RuntimeKind {
    Codex,
    CursorCloud,
    Antigravity,
}

impl RuntimeKind {
    pub const ALL: [Self; 3] = [Self::Codex, Self::CursorCloud, Self::Antigravity];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::CursorCloud => "cursor_cloud",
            Self::Antigravity => "antigravity",
        }
    }

    /// Returns `true` when the runtime harness natively supports workspace-scoped `AutoApprove`
    /// execution without prompts (currently Codex only).
    pub const fn supports_auto_approve(self) -> bool {
        matches!(self, Self::Codex)
    }
}

/// Scope of an operator stop request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum StopScope {
    Project,
    Ticket,
}

impl StopScope {
    /// Monotonic severity rank: `None (0) < Ticket (1) < Project (2)`.
    pub const fn rank(stop: Option<Self>) -> u8 {
        match stop {
            None => 0,
            Some(Self::Ticket) => 1,
            Some(Self::Project) => 2,
        }
    }
}

/// Monotonically records or upgrades an execution's `stop_requested` scope
/// (`None -> incoming`, `Ticket -> Project`, never downgrading `Project -> Ticket`).
pub const fn upgrade_stop_scope(current: Option<StopScope>, incoming: StopScope) -> StopScope {
    match (current, incoming) {
        (_, StopScope::Project) | (Some(StopScope::Project), _) => StopScope::Project,
        _ => StopScope::Ticket,
    }
}

/// Confirmed terminal execution outcomes that safely release ownership locks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TerminalOutcome {
    Completed,
    Failed,
    Cancelled,
}

impl TerminalOutcome {
    pub const fn into_execution_outcome(self) -> ExecutionOutcome {
        match self {
            Self::Completed => ExecutionOutcome::Completed,
            Self::Failed => ExecutionOutcome::Failed,
            Self::Cancelled => ExecutionOutcome::Cancelled,
        }
    }
}

impl From<TerminalOutcome> for ExecutionOutcome {
    fn from(value: TerminalOutcome) -> Self {
        value.into_execution_outcome()
    }
}

/// Honest execution outcome state; `Cancelling` and `UnknownHold` retain ownership locks
/// and never auto-replay until reconciled to a confirmed terminal outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ExecutionOutcome {
    Running,
    Cancelling,
    Completed,
    Failed,
    Cancelled,
    UnknownHold,
}

impl ExecutionOutcome {
    pub const ALL: [Self; 6] = [
        Self::Running,
        Self::Cancelling,
        Self::Completed,
        Self::Failed,
        Self::Cancelled,
        Self::UnknownHold,
    ];

    /// Returns true when Dispatch may safely release the agent's active execution slot
    /// and ticket ownership lock.
    pub const fn allows_slot_release(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }

    /// Returns true when the execution still holds its agent and ticket ownership locks.
    pub const fn holds_ownership_lock(self) -> bool {
        !self.allows_slot_release()
    }

    /// Returns true when the execution has reached a confirmed terminal state.
    pub const fn is_terminal(self) -> bool {
        self.allows_slot_release()
    }

    /// Returns true when Dispatch may automatically replay this execution (always `false`).
    pub const fn allows_auto_replay(self) -> bool {
        false
    }

    /// Returns true when explicit reconciliation is required before releasing locks.
    pub const fn requires_reconciliation(self) -> bool {
        matches!(self, Self::UnknownHold)
    }
}

/// Pure `Copy` outcome and stop-scope state of a tracked execution attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutcomeState {
    pub outcome: ExecutionOutcome,
    pub stop_requested: Option<StopScope>,
}

impl OutcomeState {
    pub const fn running() -> Self {
        Self {
            outcome: ExecutionOutcome::Running,
            stop_requested: None,
        }
    }

    pub const fn holds_ownership_lock(self) -> bool {
        self.outcome.holds_ownership_lock()
    }

    pub const fn allows_slot_release(self) -> bool {
        self.outcome.allows_slot_release()
    }

    pub const fn allows_auto_replay(self) -> bool {
        self.outcome.allows_auto_replay()
    }

    /// Checks core state-consistency invariants (`Running` has no `stop_requested`;
    /// `Cancelling` always carries `stop_requested`).
    pub const fn is_consistent(self) -> bool {
        match self.outcome {
            ExecutionOutcome::Running => self.stop_requested.is_none(),
            ExecutionOutcome::Cancelling => self.stop_requested.is_some(),
            ExecutionOutcome::UnknownHold
            | ExecutionOutcome::Completed
            | ExecutionOutcome::Failed
            | ExecutionOutcome::Cancelled => true,
        }
    }
}

/// Failure modes for persisted execution-outcome metadata consistency checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PersistedOutcomeError {
    UnexpectedStopRequested,
    MissingStopRequested,
    EmptyHoldReason,
    MissingHoldReason,
    UnexpectedHoldReason,
    EmptyReconciliationNote,
    UnexpectedReconciliationNote,
    InconsistentHoldReconciliation,
}

/// Validates persisted execution outcome, stop-scope, hold-reason, and reconciliation-note
/// consistency (including blankness checks in exact precedence order) before hydrating an
/// execution record.
pub const fn validate_persisted_outcome_state(
    outcome: ExecutionOutcome,
    stop_requested: Option<StopScope>,
    has_hold_reason: bool,
    hold_reason_blank: bool,
    has_reconciliation_note: bool,
    reconciliation_note_blank: bool,
) -> Result<(), PersistedOutcomeError> {
    if matches!(outcome, ExecutionOutcome::Running) && stop_requested.is_some() {
        return Err(PersistedOutcomeError::UnexpectedStopRequested);
    }
    if matches!(outcome, ExecutionOutcome::Cancelling) && stop_requested.is_none() {
        return Err(PersistedOutcomeError::MissingStopRequested);
    }
    if has_hold_reason && hold_reason_blank {
        return Err(PersistedOutcomeError::EmptyHoldReason);
    }
    if matches!(outcome, ExecutionOutcome::UnknownHold) && !has_hold_reason {
        return Err(PersistedOutcomeError::MissingHoldReason);
    }
    if matches!(
        outcome,
        ExecutionOutcome::Running | ExecutionOutcome::Cancelling
    ) && has_hold_reason
    {
        return Err(PersistedOutcomeError::UnexpectedHoldReason);
    }
    if has_reconciliation_note && reconciliation_note_blank {
        return Err(PersistedOutcomeError::EmptyReconciliationNote);
    }
    if !outcome.is_terminal() && has_reconciliation_note {
        return Err(PersistedOutcomeError::UnexpectedReconciliationNote);
    }
    if outcome.is_terminal() && has_hold_reason != has_reconciliation_note {
        return Err(PersistedOutcomeError::InconsistentHoldReconciliation);
    }
    Ok(())
}

/// Lifecycle transition inputs accepted by [`transition_outcome`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionTransition {
    RequestCancel(StopScope),
    MarkUnknownHold,
    Finish(TerminalOutcome),
    ReconcileHold(TerminalOutcome),
}

/// Validated state update returned by [`transition_outcome`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransitionResult {
    pub next: OutcomeState,
    pub release_locks: bool,
}

/// Rejection reasons returned by [`transition_outcome`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransitionError {
    InvalidTransition {
        from: ExecutionOutcome,
        to: ExecutionOutcome,
    },
    RequiresExplicitReconciliation,
    NotInUnknownHold(ExecutionOutcome),
}

/// Pure execution outcome and stop-scope transition FSM.
///
/// Enforces:
/// - `Running -> Cancelling -> UnknownHold -> Terminal` and direct `Running -> UnknownHold`.
/// - Monotonic `stop_requested` upgrade (`None < Ticket < Project`) across `Running`,
///   `Cancelling`, and `UnknownHold`.
/// - `UnknownHold` never transitions via `Finish`; only explicit `ReconcileHold` releases locks.
/// - Terminal outcomes (`Completed`, `Failed`, `Cancelled`) are absorbing and reject all transitions.
pub const fn transition_outcome(
    current: OutcomeState,
    transition: ExecutionTransition,
) -> Result<TransitionResult, TransitionError> {
    match transition {
        ExecutionTransition::RequestCancel(scope) => match current.outcome {
            ExecutionOutcome::Running => Ok(TransitionResult {
                next: OutcomeState {
                    outcome: ExecutionOutcome::Cancelling,
                    stop_requested: Some(upgrade_stop_scope(current.stop_requested, scope)),
                },
                release_locks: false,
            }),
            ExecutionOutcome::Cancelling => Ok(TransitionResult {
                next: OutcomeState {
                    outcome: ExecutionOutcome::Cancelling,
                    stop_requested: Some(upgrade_stop_scope(current.stop_requested, scope)),
                },
                release_locks: false,
            }),
            ExecutionOutcome::UnknownHold => Ok(TransitionResult {
                next: OutcomeState {
                    outcome: ExecutionOutcome::UnknownHold,
                    stop_requested: Some(upgrade_stop_scope(current.stop_requested, scope)),
                },
                release_locks: false,
            }),
            other => Err(TransitionError::InvalidTransition {
                from: other,
                to: ExecutionOutcome::Cancelling,
            }),
        },
        ExecutionTransition::MarkUnknownHold => match current.outcome {
            ExecutionOutcome::Running | ExecutionOutcome::Cancelling => Ok(TransitionResult {
                next: OutcomeState {
                    outcome: ExecutionOutcome::UnknownHold,
                    stop_requested: current.stop_requested,
                },
                release_locks: false,
            }),
            other => Err(TransitionError::InvalidTransition {
                from: other,
                to: ExecutionOutcome::UnknownHold,
            }),
        },
        ExecutionTransition::Finish(terminal) => {
            let target = terminal.into_execution_outcome();
            match current.outcome {
                ExecutionOutcome::Running | ExecutionOutcome::Cancelling => Ok(TransitionResult {
                    next: OutcomeState {
                        outcome: target,
                        stop_requested: current.stop_requested,
                    },
                    release_locks: true,
                }),
                ExecutionOutcome::UnknownHold => {
                    Err(TransitionError::RequiresExplicitReconciliation)
                }
                other => Err(TransitionError::InvalidTransition {
                    from: other,
                    to: target,
                }),
            }
        }
        ExecutionTransition::ReconcileHold(terminal) => {
            let target = terminal.into_execution_outcome();
            match current.outcome {
                ExecutionOutcome::UnknownHold => Ok(TransitionResult {
                    next: OutcomeState {
                        outcome: target,
                        stop_requested: current.stop_requested,
                    },
                    release_locks: true,
                }),
                other => Err(TransitionError::NotInUnknownHold(other)),
            }
        }
    }
}

/// Rejection reasons for initial execution-request organization and agent-status binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionRequestEligibilityError {
    CrossOrgDispatch,
    AgentNotActive,
}

/// Enforces same-organization binding and active agent status before an execution request
/// may even be constructed.
pub const fn check_execution_request_eligibility(
    same_org: bool,
    agent_active: bool,
) -> Result<(), ExecutionRequestEligibilityError> {
    if !same_org {
        return Err(ExecutionRequestEligibilityError::CrossOrgDispatch);
    }
    if !agent_active {
        return Err(ExecutionRequestEligibilityError::AgentNotActive);
    }
    Ok(())
}

/// Precondition facts evaluated by [`check_acquire_slot`] to decide whether an execution
/// attempt may acquire agent and ticket ownership locks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotAcquireContext {
    pub duplicate_exec_id: bool,
    pub project_stopped: bool,
    pub ticket_stopped: bool,
    pub ancestor_ticket_stopped: bool,
    pub ticket_slot_occupied: bool,
    pub agent_slot_occupied: bool,
}

/// Fail-closed rejection reasons returned by [`check_acquire_slot`] in exact precedence order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotAcquireRejection {
    DuplicateExecutionId,
    ProjectStopped,
    TicketStopped,
    AncestorTicketStopped,
    TicketSlotOccupied,
    AgentSlotOccupied,
}

/// Checks whether a new execution attempt may acquire its ownership slots.
///
/// Enforces exact fail-closed precedence:
/// `DuplicateExecutionId > ProjectStopped > TicketStopped > AncestorTicketStopped > TicketSlotOccupied > AgentSlotOccupied`.
pub const fn check_acquire_slot(ctx: SlotAcquireContext) -> Result<(), SlotAcquireRejection> {
    if ctx.duplicate_exec_id {
        return Err(SlotAcquireRejection::DuplicateExecutionId);
    }
    if ctx.project_stopped {
        return Err(SlotAcquireRejection::ProjectStopped);
    }
    if ctx.ticket_stopped {
        return Err(SlotAcquireRejection::TicketStopped);
    }
    if ctx.ancestor_ticket_stopped {
        return Err(SlotAcquireRejection::AncestorTicketStopped);
    }
    if ctx.ticket_slot_occupied {
        return Err(SlotAcquireRejection::TicketSlotOccupied);
    }
    if ctx.agent_slot_occupied {
        return Err(SlotAcquireRejection::AgentSlotOccupied);
    }
    Ok(())
}

/// Returns `true` iff a lock table entry `(slot_owner, held_exec)` matches the keyed release
/// target `(target_owner, target_exec)` AND the execution's resulting `outcome` permits
/// releasing ownership locks.
pub fn should_release_slot_key<O: PartialEq, E: PartialEq>(
    slot_owner: &O,
    held_exec: &E,
    target_owner: &O,
    target_exec: &E,
    outcome: ExecutionOutcome,
) -> bool {
    outcome.allows_slot_release() && slot_owner == target_owner && held_exec == target_exec
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stop_scope_upgrade_is_monotonic() {
        assert_eq!(
            upgrade_stop_scope(None, StopScope::Ticket),
            StopScope::Ticket
        );
        assert_eq!(
            upgrade_stop_scope(None, StopScope::Project),
            StopScope::Project
        );
        assert_eq!(
            upgrade_stop_scope(Some(StopScope::Ticket), StopScope::Project),
            StopScope::Project
        );
        assert_eq!(
            upgrade_stop_scope(Some(StopScope::Project), StopScope::Ticket),
            StopScope::Project
        );
    }

    #[test]
    fn transition_outcome_enforces_unknown_hold_and_explicit_reconcile() {
        let s0 = OutcomeState::running();
        let s1 = transition_outcome(s0, ExecutionTransition::RequestCancel(StopScope::Ticket))
            .expect("cancel")
            .next;
        assert_eq!(s1.outcome, ExecutionOutcome::Cancelling);
        assert_eq!(s1.stop_requested, Some(StopScope::Ticket));

        let s2 = transition_outcome(s1, ExecutionTransition::MarkUnknownHold)
            .expect("hold")
            .next;
        assert_eq!(s2.outcome, ExecutionOutcome::UnknownHold);
        assert_eq!(s2.stop_requested, Some(StopScope::Ticket));

        assert_eq!(
            transition_outcome(s2, ExecutionTransition::Finish(TerminalOutcome::Cancelled)),
            Err(TransitionError::RequiresExplicitReconciliation)
        );

        let s3 = transition_outcome(s2, ExecutionTransition::RequestCancel(StopScope::Project))
            .expect("upgrade stop on hold")
            .next;
        assert_eq!(s3.outcome, ExecutionOutcome::UnknownHold);
        assert_eq!(s3.stop_requested, Some(StopScope::Project));

        let done = transition_outcome(
            s3,
            ExecutionTransition::ReconcileHold(TerminalOutcome::Cancelled),
        )
        .expect("explicit reconcile");
        assert!(done.release_locks);
        assert_eq!(done.next.outcome, ExecutionOutcome::Cancelled);
        assert_eq!(done.next.stop_requested, Some(StopScope::Project));

        // Running arm preserves monotonicity even if stop_requested was already Project.
        let anomalous_running = OutcomeState {
            outcome: ExecutionOutcome::Running,
            stop_requested: Some(StopScope::Project),
        };
        let cancelled = transition_outcome(
            anomalous_running,
            ExecutionTransition::RequestCancel(StopScope::Ticket),
        )
        .expect("monotonic running cancel");
        assert_eq!(cancelled.next.outcome, ExecutionOutcome::Cancelling);
        assert_eq!(cancelled.next.stop_requested, Some(StopScope::Project));
    }
}
