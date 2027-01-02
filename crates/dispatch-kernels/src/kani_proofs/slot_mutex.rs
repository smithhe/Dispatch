use crate::domain::execution_locks::{
    ExecutionOutcome, RuntimeKind, SlotAcquireContext, SlotAcquireRejection, TerminalOutcome,
    check_acquire_slot, should_release_slot_key,
};

fn any_runtime() -> RuntimeKind {
    let idx: u8 = kani::any();
    kani::assume((idx as usize) < RuntimeKind::ALL.len());
    RuntimeKind::ALL[idx as usize]
}

fn any_outcome() -> ExecutionOutcome {
    let idx: u8 = kani::any();
    kani::assume((idx as usize) < ExecutionOutcome::ALL.len());
    ExecutionOutcome::ALL[idx as usize]
}

fn any_terminal() -> TerminalOutcome {
    match kani::any::<u8>() % 3 {
        0 => TerminalOutcome::Completed,
        1 => TerminalOutcome::Failed,
        _ => TerminalOutcome::Cancelled,
    }
}

fn any_opt_host() -> Option<u8> {
    if kani::any::<bool>() {
        None
    } else {
        Some(kani::any::<u8>() & 0b11)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct SlotRecord {
    agent_id: u8,
    ticket_id: u8,
    _runtime: RuntimeKind,
    _host_id: Option<u8>,
    exec_id: u8,
}

fn count_agent(slots: &[Option<SlotRecord>; 3], agent_id: u8) -> usize {
    let mut count = 0;
    let mut i = 0;
    while i < 3 {
        if let Some(s) = slots[i]
            && s.agent_id == agent_id
        {
            count += 1;
        }
        i += 1;
    }
    count
}

fn count_ticket(slots: &[Option<SlotRecord>; 3], ticket_id: u8) -> usize {
    let mut count = 0;
    let mut i = 0;
    while i < 3 {
        if let Some(s) = slots[i]
            && s.ticket_id == ticket_id
        {
            count += 1;
        }
        i += 1;
    }
    count
}

fn has_active_exec(slots: &[Option<SlotRecord>; 3], exec_id: u8) -> bool {
    let mut i = 0;
    while i < 3 {
        if let Some(s) = slots[i]
            && s.exec_id == exec_id
        {
            return true;
        }
        i += 1;
    }
    false
}

fn has_seen_exec(seen: &[Option<u8>; 4], exec_id: u8) -> bool {
    let mut i = 0;
    while i < 4 {
        if seen[i] == Some(exec_id) {
            return true;
        }
        i += 1;
    }
    false
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HarnessAcquireError {
    Kernel(SlotAcquireRejection),
    CapacityFull,
}

/// Thin fixed-array driver delegating the entire acquisition decision to production
/// `execution_locks::check_acquire_slot`.
///
/// Fails closed with `HarnessAcquireError::CapacityFull` (without mutating either table)
/// if the bounded harness tables have no free entry.
fn acquire_via_kernel(
    slots: &mut [Option<SlotRecord>; 3],
    seen: &mut [Option<u8>; 4],
    req: SlotRecord,
) -> Result<(), HarnessAcquireError> {
    check_acquire_slot(SlotAcquireContext {
        duplicate_exec_id: has_seen_exec(seen, req.exec_id),
        project_stopped: false,
        ticket_stopped: false,
        ancestor_ticket_stopped: false,
        ticket_slot_occupied: count_ticket(slots, req.ticket_id) > 0,
        agent_slot_occupied: count_agent(slots, req.agent_id) > 0,
    })
    .map_err(HarnessAcquireError::Kernel)?;

    let mut seen_idx = None;
    let mut s = 0;
    while s < 4 {
        if seen[s].is_none() {
            seen_idx = Some(s);
            break;
        }
        s += 1;
    }
    let mut slot_idx = None;
    let mut i = 0;
    while i < 3 {
        if slots[i].is_none() {
            slot_idx = Some(i);
            break;
        }
        i += 1;
    }
    match (seen_idx, slot_idx) {
        (Some(si), Some(li)) => {
            seen[si] = Some(req.exec_id);
            slots[li] = Some(req);
            Ok(())
        }
        _ => Err(HarnessAcquireError::CapacityFull),
    }
}

/// Thin fixed-array driver delegating agent-keyed release to production
/// `execution_locks::should_release_slot_key`.
fn release_agent_via_kernel(
    slots: &mut [Option<SlotRecord>; 3],
    target_agent: u8,
    target_exec: u8,
    outcome: ExecutionOutcome,
) -> bool {
    let mut i = 0;
    while i < 3 {
        if let Some(s) = slots[i]
            && should_release_slot_key(
                &s.agent_id,
                &s.exec_id,
                &target_agent,
                &target_exec,
                outcome,
            )
        {
            slots[i] = None;
            return true;
        }
        i += 1;
    }
    false
}

/// Thin fixed-array driver delegating ticket-keyed release to production
/// `execution_locks::should_release_slot_key`.
fn release_ticket_via_kernel(
    slots: &mut [Option<SlotRecord>; 3],
    target_ticket: u8,
    target_exec: u8,
    outcome: ExecutionOutcome,
) -> bool {
    let mut i = 0;
    while i < 3 {
        if let Some(s) = slots[i]
            && should_release_slot_key(
                &s.ticket_id,
                &s.exec_id,
                &target_ticket,
                &target_exec,
                outcome,
            )
        {
            slots[i] = None;
            return true;
        }
        i += 1;
    }
    false
}

/// Direct production proof over `execution_locks::RuntimeKind::ALL`.
#[kani::proof]
fn verify_runtime_kind_all_variants_exhaustive() {
    assert!(RuntimeKind::ALL.len() == 3);

    let i: u8 = kani::any();
    let j: u8 = kani::any();
    kani::assume((i as usize) < RuntimeKind::ALL.len());
    kani::assume((j as usize) < RuntimeKind::ALL.len());

    let rt = RuntimeKind::ALL[i as usize];
    assert!(matches!(
        rt,
        RuntimeKind::Codex | RuntimeKind::CursorCloud | RuntimeKind::Antigravity
    ));
    assert!(rt.supports_auto_approve() == (rt == RuntimeKind::Codex));

    if i != j {
        assert!(RuntimeKind::ALL[i as usize] != RuntimeKind::ALL[j as usize]);
    }
}

/// Direct production proof over `execution_locks::check_acquire_slot` and
/// `should_release_slot_key` across all three runtimes with optional host bindings.
#[kani::proof]
#[kani::unwind(5)]
fn verify_three_runtime_slot_ownership_and_optional_host() {
    let host_a: u8 = kani::any();
    let rt1 = any_runtime();
    let rt2 = any_runtime();
    let rt3 = any_runtime();
    let term = any_terminal();

    let mut slots = [None; 3];
    let mut seen = [None; 4];
    let e1: u8 = kani::any();
    let e2: u8 = kani::any();
    let e3: u8 = kani::any();
    let e4: u8 = kani::any();
    kani::assume(e1 != e2 && e1 != e3 && e1 != e4 && e2 != e3 && e2 != e4 && e3 != e4);

    // Any of the 3 runtimes may acquire a slot with an explicit optional HostId.
    assert!(
        acquire_via_kernel(
            &mut slots,
            &mut seen,
            SlotRecord {
                agent_id: 1,
                ticket_id: 10,
                _runtime: rt1,
                _host_id: Some(host_a),
                exec_id: e1,
            },
        )
        .is_ok()
    );
    assert!(count_agent(&slots, 1) == 1);
    assert!(count_ticket(&slots, 10) == 1);

    // Same ticket on a different agent MUST fail closed.
    assert!(
        acquire_via_kernel(
            &mut slots,
            &mut seen,
            SlotRecord {
                agent_id: 2,
                ticket_id: 10,
                _runtime: rt2,
                _host_id: Some(host_a),
                exec_id: e2,
            },
        ) == Err(HarnessAcquireError::Kernel(
            SlotAcquireRejection::TicketSlotOccupied
        ))
    );

    // Same agent on a different ticket MUST fail closed.
    assert!(
        acquire_via_kernel(
            &mut slots,
            &mut seen,
            SlotRecord {
                agent_id: 1,
                ticket_id: 11,
                _runtime: rt1,
                _host_id: None,
                exec_id: e2,
            },
        ) == Err(HarnessAcquireError::Kernel(
            SlotAcquireRejection::AgentSlotOccupied
        ))
    );

    // Distinct agent on distinct ticket MAY share the same optional host_id concurrently.
    assert!(
        acquire_via_kernel(
            &mut slots,
            &mut seen,
            SlotRecord {
                agent_id: 2,
                ticket_id: 11,
                _runtime: rt2,
                _host_id: Some(host_a),
                exec_id: e2,
            },
        )
        .is_ok()
    );
    assert!(count_agent(&slots, 2) == 1);
    assert!(count_ticket(&slots, 11) == 1);

    // Any runtime without a host_id runs concurrently on a distinct agent and ticket.
    assert!(
        acquire_via_kernel(
            &mut slots,
            &mut seen,
            SlotRecord {
                agent_id: 3,
                ticket_id: 12,
                _runtime: rt3,
                _host_id: None,
                exec_id: e3,
            },
        )
        .is_ok()
    );
    assert!(count_agent(&slots, 3) == 1);
    assert!(count_ticket(&slots, 12) == 1);

    // Reusing an existing execution ID is rejected fail-closed.
    assert!(
        acquire_via_kernel(
            &mut slots,
            &mut seen,
            SlotRecord {
                agent_id: 4,
                ticket_id: 13,
                _runtime: rt1,
                _host_id: None,
                exec_id: e1,
            },
        ) == Err(HarnessAcquireError::Kernel(
            SlotAcquireRejection::DuplicateExecutionId
        ))
    );

    // Attempting a 4th active slot when the bounded 3-slot harness table is full fails closed
    // with `CapacityFull` without mutating `slots` or `seen`.
    assert!(
        acquire_via_kernel(
            &mut slots,
            &mut seen,
            SlotRecord {
                agent_id: 4,
                ticket_id: 13,
                _runtime: rt1,
                _host_id: None,
                exec_id: e4,
            },
        ) == Err(HarnessAcquireError::CapacityFull)
    );
    assert!(!has_seen_exec(&seen, e4));

    // Non-terminal outcomes NEVER release the slot (under either agent-keyed or ticket-keyed check).
    assert!(!release_agent_via_kernel(
        &mut slots,
        1,
        e1,
        ExecutionOutcome::UnknownHold
    ));
    assert!(!release_agent_via_kernel(
        &mut slots,
        1,
        e1,
        ExecutionOutcome::Cancelling
    ));
    assert!(!release_ticket_via_kernel(
        &mut slots,
        10,
        e1,
        ExecutionOutcome::UnknownHold
    ));
    assert!(!release_ticket_via_kernel(
        &mut slots,
        10,
        e1,
        ExecutionOutcome::Cancelling
    ));
    assert!(count_agent(&slots, 1) == 1);

    // Confirmed terminal release frees agent 1 and ticket 10 without touching slot 2 on host_a.
    let mut ticket_slots = slots;
    assert!(release_agent_via_kernel(
        &mut slots,
        1,
        e1,
        ExecutionOutcome::from(term)
    ));
    assert!(release_ticket_via_kernel(
        &mut ticket_slots,
        10,
        e1,
        ExecutionOutcome::from(term)
    ));
    assert!(count_agent(&slots, 1) == 0);
    assert!(count_ticket(&slots, 10) == 0);
    assert!(count_agent(&slots, 2) == 1);
    assert!(count_ticket(&ticket_slots, 10) == 0);
    assert!(count_ticket(&ticket_slots, 11) == 1);
    assert!(
        acquire_via_kernel(
            &mut slots,
            &mut seen,
            SlotRecord {
                agent_id: 1,
                ticket_id: 10,
                _runtime: rt1,
                _host_id: None,
                exec_id: e4,
            },
        )
        .is_ok()
    );
}

/// Direct production proof over `execution_locks::check_acquire_slot`:
/// verifies exact precedence across all 6 boolean conditions AND <= 1 active slot per agent/ticket.
#[kani::proof]
#[kani::unwind(5)]
fn verify_busy_agent_ticket_and_exec_id_rejected() {
    // 1. Exhaustive symbolic check of `check_acquire_slot` precedence.
    let ctx = SlotAcquireContext {
        duplicate_exec_id: kani::any(),
        project_stopped: kani::any(),
        ticket_stopped: kani::any(),
        ancestor_ticket_stopped: kani::any(),
        ticket_slot_occupied: kani::any(),
        agent_slot_occupied: kani::any(),
    };
    let expected = if ctx.duplicate_exec_id {
        Err(SlotAcquireRejection::DuplicateExecutionId)
    } else if ctx.project_stopped {
        Err(SlotAcquireRejection::ProjectStopped)
    } else if ctx.ticket_stopped {
        Err(SlotAcquireRejection::TicketStopped)
    } else if ctx.ancestor_ticket_stopped {
        Err(SlotAcquireRejection::AncestorTicketStopped)
    } else if ctx.ticket_slot_occupied {
        Err(SlotAcquireRejection::TicketSlotOccupied)
    } else if ctx.agent_slot_occupied {
        Err(SlotAcquireRejection::AgentSlotOccupied)
    } else {
        Ok(())
    };
    assert!(check_acquire_slot(ctx) == expected);

    // 2. Two-slot acquisition sequence governed directly by `check_acquire_slot`.
    let mut slots = [None; 3];
    let mut seen = [None; 4];
    let first = SlotRecord {
        agent_id: kani::any::<u8>() & 0b11,
        ticket_id: kani::any::<u8>() & 0b11,
        _runtime: any_runtime(),
        _host_id: any_opt_host(),
        exec_id: kani::any::<u8>() & 0b111,
    };
    let second = SlotRecord {
        agent_id: kani::any::<u8>() & 0b11,
        ticket_id: kani::any::<u8>() & 0b11,
        _runtime: any_runtime(),
        _host_id: any_opt_host(),
        exec_id: kani::any::<u8>() & 0b111,
    };

    assert!(acquire_via_kernel(&mut slots, &mut seen, first).is_ok());
    let res = acquire_via_kernel(&mut slots, &mut seen, second);

    if second.exec_id == first.exec_id {
        assert!(
            res == Err(HarnessAcquireError::Kernel(
                SlotAcquireRejection::DuplicateExecutionId
            ))
        );
    } else if second.ticket_id == first.ticket_id {
        assert!(
            res == Err(HarnessAcquireError::Kernel(
                SlotAcquireRejection::TicketSlotOccupied
            ))
        );
    } else if second.agent_id == first.agent_id {
        assert!(
            res == Err(HarnessAcquireError::Kernel(
                SlotAcquireRejection::AgentSlotOccupied
            ))
        );
    } else {
        assert!(res.is_ok());
    }

    let probe_id: u8 = kani::any::<u8>() & 0b11;
    assert!(count_agent(&slots, probe_id) <= 1);
    assert!(count_ticket(&slots, probe_id) <= 1);
}

/// Direct production proof over `execution_locks::should_release_slot_key` and
/// `check_acquire_slot`: keyed release requires BOTH exact `(owner, exec_id)` match AND a
/// confirmed terminal outcome, isolating sibling slots and permanently forbidding exec_id reuse.
#[kani::proof]
#[kani::unwind(5)]
fn verify_keyed_release_isolation() {
    let mut slots = [None; 3];
    let mut seen = [None; 4];

    assert!(
        acquire_via_kernel(
            &mut slots,
            &mut seen,
            SlotRecord {
                agent_id: 1,
                ticket_id: 10,
                _runtime: RuntimeKind::Codex,
                _host_id: Some(1),
                exec_id: 100,
            },
        )
        .is_ok()
    );
    assert!(
        acquire_via_kernel(
            &mut slots,
            &mut seen,
            SlotRecord {
                agent_id: 2,
                ticket_id: 20,
                _runtime: RuntimeKind::Antigravity,
                _host_id: Some(1),
                exec_id: 200,
            },
        )
        .is_ok()
    );

    let mut ticket_slots = slots;
    let mut ticket_seen = seen;

    let rel_agent: u8 = kani::any();
    let rel_ticket: u8 = kani::any();
    let rel_exec: u8 = kani::any();
    let rel_outcome = any_outcome();

    // 1. Agent-keyed release via `should_release_slot_key`.
    let released = release_agent_via_kernel(&mut slots, rel_agent, rel_exec, rel_outcome);
    let key_matched = (rel_agent == 1 && rel_exec == 100) || (rel_agent == 2 && rel_exec == 200);
    assert!(released == (rel_outcome.allows_slot_release() && key_matched));

    // If release did not evict slot 2, slot 2 MUST remain completely intact.
    if !(rel_outcome.allows_slot_release() && rel_agent == 2 && rel_exec == 200) {
        assert!(count_agent(&slots, 2) == 1);
        assert!(count_ticket(&slots, 20) == 1);
        assert!(has_active_exec(&slots, 200));
    }
    // If release did not evict slot 1, slot 1 MUST remain completely intact.
    if !(rel_outcome.allows_slot_release() && rel_agent == 1 && rel_exec == 100) {
        assert!(count_agent(&slots, 1) == 1);
        assert!(count_ticket(&slots, 10) == 1);
        assert!(has_active_exec(&slots, 100));
    }

    if released {
        let freed_ticket = if rel_agent == 1 { 10 } else { 20 };
        assert!(count_agent(&slots, rel_agent) == 0);
        assert!(count_ticket(&slots, freed_ticket) == 0);
        assert!(!has_active_exec(&slots, rel_exec));
        assert!(!release_agent_via_kernel(
            &mut slots,
            rel_agent,
            rel_exec,
            rel_outcome
        ));

        // Reusing the released `exec_id` remains permanently rejected by `check_acquire_slot`.
        assert!(
            acquire_via_kernel(
                &mut slots,
                &mut seen,
                SlotRecord {
                    agent_id: rel_agent,
                    ticket_id: 99,
                    _runtime: RuntimeKind::CursorCloud,
                    _host_id: None,
                    exec_id: rel_exec,
                },
            ) == Err(HarnessAcquireError::Kernel(
                SlotAcquireRejection::DuplicateExecutionId
            ))
        );
        // Re-acquiring the freed slot with a fresh `exec_id` succeeds.
        assert!(
            acquire_via_kernel(
                &mut slots,
                &mut seen,
                SlotRecord {
                    agent_id: rel_agent,
                    ticket_id: freed_ticket,
                    _runtime: RuntimeKind::CursorCloud,
                    _host_id: Some(1),
                    exec_id: 250,
                },
            )
            .is_ok()
        );
    }

    // 2. Ticket-keyed release via `should_release_slot_key`.
    let ticket_released =
        release_ticket_via_kernel(&mut ticket_slots, rel_ticket, rel_exec, rel_outcome);
    let ticket_key_matched =
        (rel_ticket == 10 && rel_exec == 100) || (rel_ticket == 20 && rel_exec == 200);
    assert!(ticket_released == (rel_outcome.allows_slot_release() && ticket_key_matched));

    if !(rel_outcome.allows_slot_release() && rel_ticket == 20 && rel_exec == 200) {
        assert!(count_agent(&ticket_slots, 2) == 1);
        assert!(count_ticket(&ticket_slots, 20) == 1);
        assert!(has_active_exec(&ticket_slots, 200));
    }
    if !(rel_outcome.allows_slot_release() && rel_ticket == 10 && rel_exec == 100) {
        assert!(count_agent(&ticket_slots, 1) == 1);
        assert!(count_ticket(&ticket_slots, 10) == 1);
        assert!(has_active_exec(&ticket_slots, 100));
    }

    if ticket_released {
        let freed_agent = if rel_ticket == 10 { 1 } else { 2 };
        assert!(count_ticket(&ticket_slots, rel_ticket) == 0);
        assert!(count_agent(&ticket_slots, freed_agent) == 0);
        assert!(!has_active_exec(&ticket_slots, rel_exec));
        assert!(!release_ticket_via_kernel(
            &mut ticket_slots,
            rel_ticket,
            rel_exec,
            rel_outcome
        ));
        assert!(
            acquire_via_kernel(
                &mut ticket_slots,
                &mut ticket_seen,
                SlotRecord {
                    agent_id: freed_agent,
                    ticket_id: rel_ticket,
                    _runtime: RuntimeKind::Codex,
                    _host_id: Some(1),
                    exec_id: rel_exec,
                },
            ) == Err(HarnessAcquireError::Kernel(
                SlotAcquireRejection::DuplicateExecutionId
            ))
        );
        assert!(
            acquire_via_kernel(
                &mut ticket_slots,
                &mut ticket_seen,
                SlotRecord {
                    agent_id: freed_agent,
                    ticket_id: rel_ticket,
                    _runtime: RuntimeKind::Codex,
                    _host_id: Some(1),
                    exec_id: 251,
                },
            )
            .is_ok()
        );
    }
}
