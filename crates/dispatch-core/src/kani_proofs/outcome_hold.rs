use crate::domain::{ExecutionOutcome, StopScope, TerminalOutcome};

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
    RequestCancel(StopScope),
    TransportLost,
    AttemptAutoReplay,
    ReconcileFailed,
    ConfirmTerminal(TerminalOutcome),
    ExplicitReconcile(TerminalOutcome),
}

const fn stop_rank(stop: Option<StopScope>) -> u8 {
    match stop {
        None => 0,
        Some(StopScope::Ticket) => 1,
        Some(StopScope::Project) => 2,
    }
}

const fn upgrade_stop(current: Option<StopScope>, incoming: StopScope) -> Option<StopScope> {
    if current.is_none() || matches!(incoming, StopScope::Project) {
        Some(incoming)
    } else {
        current
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct HoldRecord {
    outcome: ExecutionOutcome,
    ownership: Ownership,
    stop_requested: Option<StopScope>,
    auto_replay_scheduled: bool,
}

impl HoldRecord {
    const fn running() -> Self {
        Self {
            outcome: ExecutionOutcome::Running,
            ownership: Ownership::Held,
            stop_requested: None,
            auto_replay_scheduled: false,
        }
    }

    const fn is_safe(self) -> bool {
        let ownership_matches = match self.ownership {
            Ownership::Held => self.outcome.holds_ownership_lock(),
            Ownership::Released => self.outcome.allows_slot_release(),
        };
        let replay_safe = !self.auto_replay_scheduled || self.outcome.allows_auto_replay();
        let stop_consistent = match self.outcome {
            ExecutionOutcome::Running => self.stop_requested.is_none(),
            ExecutionOutcome::Cancelling => self.stop_requested.is_some(),
            _ => true,
        };
        ownership_matches && replay_safe && stop_consistent
    }

    /// Mirrors `ExecutionLocks::{request_cancel, mark_unknown_hold, finish, reconcile_hold}`.
    fn step(self, ev: ExecEvent) -> Self {
        match (self.outcome, ev) {
            (ExecutionOutcome::Running, ExecEvent::RequestCancel(scope)) => Self {
                outcome: ExecutionOutcome::Cancelling,
                ownership: Ownership::Held,
                stop_requested: Some(scope),
                auto_replay_scheduled: false,
            },
            (ExecutionOutcome::Cancelling, ExecEvent::RequestCancel(scope)) => Self {
                stop_requested: upgrade_stop(self.stop_requested, scope),
                auto_replay_scheduled: false,
                ..self
            },
            (ExecutionOutcome::UnknownHold, ExecEvent::RequestCancel(scope)) => Self {
                stop_requested: upgrade_stop(self.stop_requested, scope),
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
            // Auto-replay, failed reconciliation, direct ConfirmTerminal on UnknownHold, and
            // transitions on already-terminal outcomes are rejected without mutating state.
            (_, ExecEvent::AttemptAutoReplay)
            | (_, ExecEvent::ReconcileFailed)
            | (ExecutionOutcome::UnknownHold, ExecEvent::ConfirmTerminal(_))
            | (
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

fn any_stop_scope() -> StopScope {
    if kani::any::<bool>() {
        StopScope::Ticket
    } else {
        StopScope::Project
    }
}

fn any_opt_stop_scope() -> Option<StopScope> {
    match kani::any::<u8>() % 3 {
        0 => None,
        1 => Some(StopScope::Ticket),
        _ => Some(StopScope::Project),
    }
}

fn any_event() -> ExecEvent {
    match kani::any::<u8>() % 6 {
        0 => ExecEvent::RequestCancel(any_stop_scope()),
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

    // Arbitrary 4-step symbolic supervisor trace: safety & `stop_requested` monotonicity
    // (`None <= Ticket <= Project`) hold at every step.
    let mut step = 0;
    while step < 4 {
        let prev = rec;
        let prev_rank = stop_rank(rec.stop_requested);
        let ev = any_event();
        rec = rec.step(ev);

        assert!(rec.is_safe());
        assert!(stop_rank(rec.stop_requested) >= prev_rank);
        if prev.outcome.is_terminal() {
            assert!(rec == prev);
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

    // Critical trace: Running -> Cancelling(Ticket) -> TransportLost -> UnknownHold
    // -> ReconcileFailed -> RequestCancel(Project) -> AttemptAutoReplay stays Held with
    // monotonic stop_requested == Some(StopScope::Project).
    let trace = HoldRecord::running()
        .step(ExecEvent::RequestCancel(StopScope::Ticket))
        .step(ExecEvent::TransportLost)
        .step(ExecEvent::ReconcileFailed)
        .step(ExecEvent::RequestCancel(StopScope::Project))
        .step(ExecEvent::RequestCancel(StopScope::Ticket))
        .step(ExecEvent::AttemptAutoReplay);
    assert!(trace.outcome == ExecutionOutcome::UnknownHold);
    assert!(trace.ownership == Ownership::Held);
    assert!(trace.stop_requested == Some(StopScope::Project));
    assert!(!trace.auto_replay_scheduled);
}

#[kani::proof]
fn verify_unknown_hold_direct_cancel_and_explicit_reconciliation() {
    let stop_before = any_opt_stop_scope();
    let held = HoldRecord {
        outcome: ExecutionOutcome::UnknownHold,
        ownership: Ownership::Held,
        stop_requested: stop_before,
        auto_replay_scheduled: false,
    };

    // Direct `request_cancel` on `UnknownHold` preserves `UnknownHold` + `Held` while
    // monotonically recording or upgrading `stop_requested` (`None -> scope`, `Ticket -> Project`,
    // never downgrading `Project` to `Ticket`).
    let cancel_scope = any_stop_scope();
    let after_cancel = held.step(ExecEvent::RequestCancel(cancel_scope));
    assert!(after_cancel.outcome == ExecutionOutcome::UnknownHold);
    assert!(after_cancel.ownership == Ownership::Held);
    assert!(after_cancel.stop_requested.is_some());
    assert!(stop_rank(after_cancel.stop_requested) >= stop_rank(stop_before));
    if stop_before == Some(StopScope::Project) || cancel_scope == StopScope::Project {
        assert!(after_cancel.stop_requested == Some(StopScope::Project));
    } else {
        assert!(after_cancel.stop_requested == Some(StopScope::Ticket));
    }

    // Unreconciled events (including direct ConfirmTerminal) NEVER release UnknownHold.
    let direct_term = any_terminal();
    let after_direct = held.step(ExecEvent::ConfirmTerminal(direct_term));
    assert!(after_direct.outcome == ExecutionOutcome::UnknownHold);
    assert!(after_direct.ownership == Ownership::Held);
    assert!(after_direct.stop_requested == stop_before);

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
    assert!(after_reconcile.stop_requested == stop_before);
    assert!(after_reconcile.is_safe());
}
