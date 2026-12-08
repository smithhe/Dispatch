use crate::domain::{ExecutionOutcome, TerminalOutcome};

/// Direct production proof over `crates/dispatch-core/src/domain.rs::ExecutionOutcome`.
#[kani::proof]
fn verify_execution_outcome_predicates_exhaustive() {
    let idx: u8 = kani::any();
    kani::assume((idx as usize) < ExecutionOutcome::ALL.len());
    let outcome = ExecutionOutcome::ALL[idx as usize];

    let is_confirmed_terminal = matches!(
        outcome,
        ExecutionOutcome::Completed | ExecutionOutcome::Failed | ExecutionOutcome::Cancelled
    );
    assert!(outcome.is_terminal() == is_confirmed_terminal);
    assert!(outcome.allows_slot_release() == is_confirmed_terminal);
    assert!(outcome.holds_ownership_lock() == !is_confirmed_terminal);
    assert!(!outcome.allows_auto_replay());
    assert!(outcome.requires_reconciliation() == (outcome == ExecutionOutcome::UnknownHold));

    if matches!(
        outcome,
        ExecutionOutcome::Cancelling | ExecutionOutcome::UnknownHold
    ) {
        assert!(!outcome.allows_slot_release());
        assert!(outcome.holds_ownership_lock());
        assert!(!outcome.allows_auto_replay());
    }
}

/// Direct production proof over `From<TerminalOutcome> for ExecutionOutcome`.
#[kani::proof]
fn verify_terminal_outcome_conversion_releases_slot() {
    let term = any_terminal();
    let outcome = ExecutionOutcome::from(term);
    assert!(outcome.is_terminal());
    assert!(outcome.allows_slot_release());
    assert!(!outcome.holds_ownership_lock());
    assert!(!outcome.allows_auto_replay());
    assert!(!outcome.requires_reconciliation());
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Ownership {
    Held,
    Released,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExecEvent {
    RequestCancel,
    TransportLost,
    AttemptAutoReplay,
    ReconcileFailed,
    ConfirmTerminal(TerminalOutcome),
    ExplicitReconcile(TerminalOutcome),
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct HoldRecord {
    outcome: ExecutionOutcome,
    ownership: Ownership,
    cancel_requested: bool,
    auto_replay_scheduled: bool,
}

impl HoldRecord {
    const fn running() -> Self {
        Self {
            outcome: ExecutionOutcome::Running,
            ownership: Ownership::Held,
            cancel_requested: false,
            auto_replay_scheduled: false,
        }
    }

    const fn is_safe(self) -> bool {
        let ownership_matches = match self.ownership {
            Ownership::Held => self.outcome.holds_ownership_lock(),
            Ownership::Released => self.outcome.allows_slot_release(),
        };
        let replay_safe = !self.auto_replay_scheduled || self.outcome.allows_auto_replay();
        ownership_matches && replay_safe
    }

    fn step(self, ev: ExecEvent) -> Self {
        match (self.outcome, ev) {
            (ExecutionOutcome::Running, ExecEvent::RequestCancel) => Self {
                outcome: ExecutionOutcome::Cancelling,
                ownership: Ownership::Held,
                cancel_requested: true,
                auto_replay_scheduled: false,
            },
            (ExecutionOutcome::Cancelling, ExecEvent::RequestCancel) => Self {
                cancel_requested: true,
                auto_replay_scheduled: false,
                ..self
            },
            (ExecutionOutcome::UnknownHold, ExecEvent::RequestCancel) => Self {
                cancel_requested: true,
                auto_replay_scheduled: false,
                ..self
            },
            (
                ExecutionOutcome::Running | ExecutionOutcome::Cancelling,
                ExecEvent::TransportLost,
            ) => Self {
                outcome: ExecutionOutcome::UnknownHold,
                ownership: Ownership::Held,
                auto_replay_scheduled: false,
                ..self
            },
            (
                ExecutionOutcome::Running | ExecutionOutcome::Cancelling,
                ExecEvent::ConfirmTerminal(term),
            ) => Self {
                outcome: ExecutionOutcome::from(term),
                ownership: Ownership::Released,
                auto_replay_scheduled: false,
                ..self
            },
            (ExecutionOutcome::UnknownHold, ExecEvent::ExplicitReconcile(term)) => Self {
                outcome: ExecutionOutcome::from(term),
                ownership: Ownership::Released,
                auto_replay_scheduled: false,
                ..self
            },
            // Auto-replay and failed reconciliation never release ownership or clear cancel intent.
            // Direct ConfirmTerminal on UnknownHold is also rejected (must use ExplicitReconcile).
            (_, ExecEvent::AttemptAutoReplay)
            | (_, ExecEvent::ReconcileFailed)
            | (ExecutionOutcome::UnknownHold, ExecEvent::ConfirmTerminal(_)) => self,
            // Already terminal: cancel intent stays monotonic and ownership remains released.
            (
                ExecutionOutcome::Completed
                | ExecutionOutcome::Failed
                | ExecutionOutcome::Cancelled,
                ExecEvent::RequestCancel,
            ) => Self {
                cancel_requested: true,
                auto_replay_scheduled: false,
                ..self
            },
            (
                ExecutionOutcome::Completed
                | ExecutionOutcome::Failed
                | ExecutionOutcome::Cancelled,
                _,
            )
            | (_, ExecEvent::TransportLost)
            | (_, ExecEvent::ExplicitReconcile(_)) => self,
        }
    }
}

fn any_terminal() -> TerminalOutcome {
    match kani::any::<u8>() % 3 {
        0 => TerminalOutcome::Completed,
        1 => TerminalOutcome::Failed,
        _ => TerminalOutcome::Cancelled,
    }
}

fn any_event() -> ExecEvent {
    match kani::any::<u8>() % 6 {
        0 => ExecEvent::RequestCancel,
        1 => ExecEvent::TransportLost,
        2 => ExecEvent::AttemptAutoReplay,
        3 => ExecEvent::ReconcileFailed,
        4 => ExecEvent::ConfirmTerminal(any_terminal()),
        _ => ExecEvent::ExplicitReconcile(any_terminal()),
    }
}

#[kani::proof]
#[kani::unwind(6)]
fn verify_cancelling_and_unknown_hold_monotonic_multi_step_trace() {
    let mut rec = HoldRecord::running();
    assert!(rec.is_safe());

    // Arbitrary 4-step symbolic supervisor trace: safety & cancel_requested monotonicity hold at every step.
    let mut step = 0;
    while step < 4 {
        let prev_cancel = rec.cancel_requested;
        let ev = any_event();
        rec = rec.step(ev);

        assert!(rec.is_safe());
        if prev_cancel {
            assert!(rec.cancel_requested);
        }
        if matches!(
            rec.outcome,
            ExecutionOutcome::Cancelling | ExecutionOutcome::UnknownHold
        ) {
            assert!(rec.ownership == Ownership::Held);
            assert!(!rec.auto_replay_scheduled);
        }
        step += 1;
    }

    // Specific critical trace: Running -> Cancelling -> TransportLost -> UnknownHold
    // -> ReconcileFailed -> AttemptAutoReplay stays Held with cancel_requested = true.
    let trace = HoldRecord::running()
        .step(ExecEvent::RequestCancel)
        .step(ExecEvent::TransportLost)
        .step(ExecEvent::ReconcileFailed)
        .step(ExecEvent::AttemptAutoReplay);
    assert!(trace.outcome == ExecutionOutcome::UnknownHold);
    assert!(trace.ownership == Ownership::Held);
    assert!(trace.cancel_requested);
    assert!(!trace.auto_replay_scheduled);
}

#[kani::proof]
fn verify_unknown_hold_requires_explicit_reconciliation() {
    let cancelled_before: bool = kani::any();
    let held = HoldRecord {
        outcome: ExecutionOutcome::UnknownHold,
        ownership: Ownership::Held,
        cancel_requested: cancelled_before,
        auto_replay_scheduled: false,
    };

    // Unreconciled events (including direct ConfirmTerminal) NEVER release UnknownHold.
    let direct_term = any_terminal();
    let after_direct = held.step(ExecEvent::ConfirmTerminal(direct_term));
    assert!(after_direct.outcome == ExecutionOutcome::UnknownHold);
    assert!(after_direct.ownership == Ownership::Held);
    assert!(after_direct.cancel_requested == cancelled_before);

    let after_replay = held.step(ExecEvent::AttemptAutoReplay);
    assert!(after_replay.outcome == ExecutionOutcome::UnknownHold);
    assert!(after_replay.ownership == Ownership::Held);

    let after_fail = held.step(ExecEvent::ReconcileFailed);
    assert!(after_fail.outcome == ExecutionOutcome::UnknownHold);
    assert!(after_fail.ownership == Ownership::Held);

    // Only explicit reconciliation releases ownership to a confirmed terminal outcome.
    let reconciled_term = any_terminal();
    let after_reconcile = held.step(ExecEvent::ExplicitReconcile(reconciled_term));
    assert!(after_reconcile.outcome == ExecutionOutcome::from(reconciled_term));
    assert!(after_reconcile.ownership == Ownership::Released);
    assert!(after_reconcile.cancel_requested == cancelled_before);
    assert!(after_reconcile.is_safe());
}
