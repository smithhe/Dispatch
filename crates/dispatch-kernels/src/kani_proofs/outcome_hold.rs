use crate::domain::execution_locks::{
    ExecutionOutcome, ExecutionTransition, OutcomeState, PersistedOutcomeError, StopScope,
    TerminalOutcome, TransitionError, transition_outcome, validate_persisted_outcome_state,
};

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

fn any_transition() -> ExecutionTransition {
    match kani::any::<u8>() % 4 {
        0 => ExecutionTransition::RequestCancel(any_stop_scope()),
        1 => ExecutionTransition::MarkUnknownHold,
        2 => ExecutionTransition::Finish(any_terminal()),
        _ => ExecutionTransition::ReconcileHold(any_terminal()),
    }
}

/// Direct production proof over `execution_locks::ExecutionOutcome`.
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

/// Direct production proof over `execution_locks::transition_outcome` across arbitrary
/// multi-step lifecycle traces, verifying lock retention, monotonic `stop_requested`
/// (`None <= Ticket <= Project`), terminal absorption, and no auto-replay.
#[kani::proof]
#[kani::unwind(5)]
fn verify_cancelling_and_unknown_hold_monotonic_multi_step_trace() {
    let mut state = OutcomeState::running();
    assert!(state.is_consistent());
    assert!(state.holds_ownership_lock());
    assert!(!state.allows_auto_replay());

    let mut step = 0;
    while step < 4 {
        let prev = state;
        let prev_rank = StopScope::rank(prev.stop_requested);
        let transition = any_transition();

        match transition_outcome(prev, transition) {
            Ok(result) => {
                assert!(!prev.outcome.is_terminal());
                assert!(result.release_locks == result.next.allows_slot_release());
                assert!(result.next.is_consistent());
                assert!(!result.next.allows_auto_replay());
                assert!(StopScope::rank(result.next.stop_requested) >= prev_rank);
                if matches!(
                    result.next.outcome,
                    ExecutionOutcome::Cancelling | ExecutionOutcome::UnknownHold
                ) {
                    assert!(result.next.holds_ownership_lock());
                    assert!(!result.release_locks);
                }
                state = result.next;
            }
            Err(_) => {
                // Rejected transitions never mutate state.
                assert!(state == prev);
            }
        }
        step += 1;
    }

    // Critical trace directly exercising production `transition_outcome`:
    // Running -> Cancelling(Ticket) -> UnknownHold -> rejected Finish -> RequestCancel(Project)
    // -> RequestCancel(Ticket) keeps UnknownHold, holds lock, and retains Project stop scope.
    let Ok(r1) = transition_outcome(
        OutcomeState::running(),
        ExecutionTransition::RequestCancel(StopScope::Ticket),
    ) else {
        unreachable!()
    };
    let Ok(r2) = transition_outcome(r1.next, ExecutionTransition::MarkUnknownHold) else {
        unreachable!()
    };
    assert!(matches!(
        transition_outcome(
            r2.next,
            ExecutionTransition::Finish(TerminalOutcome::Cancelled)
        ),
        Err(TransitionError::RequiresExplicitReconciliation)
    ));
    let Ok(r3) = transition_outcome(
        r2.next,
        ExecutionTransition::RequestCancel(StopScope::Project),
    ) else {
        unreachable!()
    };
    let Ok(r4) = transition_outcome(
        r3.next,
        ExecutionTransition::RequestCancel(StopScope::Ticket),
    ) else {
        unreachable!()
    };
    let s4 = r4.next;
    assert!(s4.outcome == ExecutionOutcome::UnknownHold);
    assert!(s4.holds_ownership_lock());
    assert!(s4.stop_requested == Some(StopScope::Project));
    assert!(!s4.allows_auto_replay());
}

/// Direct production proof over `execution_locks::transition_outcome` and
/// `validate_persisted_outcome_state` for `UnknownHold` direct cancellation and explicit
/// reconciliation.
#[kani::proof]
fn verify_unknown_hold_direct_cancel_and_explicit_reconciliation() {
    let stop_before = any_opt_stop_scope();
    let held = OutcomeState {
        outcome: ExecutionOutcome::UnknownHold,
        stop_requested: stop_before,
    };

    // Direct `RequestCancel` on `UnknownHold` preserves `UnknownHold` without releasing locks
    // while monotonically recording or upgrading `stop_requested`.
    let cancel_scope = any_stop_scope();
    let Ok(cancel_res) = transition_outcome(held, ExecutionTransition::RequestCancel(cancel_scope))
    else {
        unreachable!()
    };
    assert!(cancel_res.next.outcome == ExecutionOutcome::UnknownHold);
    assert!(!cancel_res.release_locks);
    assert!(cancel_res.next.holds_ownership_lock());
    assert!(cancel_res.next.stop_requested.is_some());
    assert!(StopScope::rank(cancel_res.next.stop_requested) >= StopScope::rank(stop_before));
    if stop_before == Some(StopScope::Project) || cancel_scope == StopScope::Project {
        assert!(cancel_res.next.stop_requested == Some(StopScope::Project));
    } else {
        assert!(cancel_res.next.stop_requested == Some(StopScope::Ticket));
    }

    // Direct `Finish` and duplicate `MarkUnknownHold` NEVER release or transition `UnknownHold`.
    let direct_term = any_terminal();
    assert!(
        transition_outcome(held, ExecutionTransition::Finish(direct_term))
            == Err(TransitionError::RequiresExplicitReconciliation)
    );
    assert!(
        transition_outcome(held, ExecutionTransition::MarkUnknownHold)
            == Err(TransitionError::InvalidTransition {
                from: ExecutionOutcome::UnknownHold,
                to: ExecutionOutcome::UnknownHold,
            })
    );

    // Only explicit `ReconcileHold` transitions `UnknownHold` to a terminal outcome and
    // releases ownership locks.
    let reconciled_term = any_terminal();
    let Ok(reconcile_res) =
        transition_outcome(held, ExecutionTransition::ReconcileHold(reconciled_term))
    else {
        unreachable!()
    };
    assert!(reconcile_res.next.outcome == ExecutionOutcome::from(reconciled_term));
    assert!(reconcile_res.release_locks);
    assert!(reconcile_res.next.allows_slot_release());
    assert!(reconcile_res.next.stop_requested == stop_before);
    assert!(reconcile_res.next.is_consistent());

    // Direct `Running -> UnknownHold` transition preserves `stop_requested == None` and holds lock.
    let Ok(direct_hold) = transition_outcome(
        OutcomeState::running(),
        ExecutionTransition::MarkUnknownHold,
    ) else {
        unreachable!()
    };
    assert!(direct_hold.next.outcome == ExecutionOutcome::UnknownHold);
    assert!(direct_hold.next.stop_requested.is_none());
    assert!(!direct_hold.release_locks);

    // Persisted validation enforces hold-reason & reconciliation-note invariants.
    assert!(
        validate_persisted_outcome_state(ExecutionOutcome::UnknownHold, stop_before, false, false)
            == Err(PersistedOutcomeError::MissingHoldReason)
    );
    assert!(
        validate_persisted_outcome_state(ExecutionOutcome::UnknownHold, stop_before, true, true)
            == Err(PersistedOutcomeError::UnexpectedReconciliationNote)
    );
    assert!(
        validate_persisted_outcome_state(ExecutionOutcome::UnknownHold, stop_before, true, false)
            .is_ok()
    );
}
