use crate::domain::{ExecutionOutcome, StopScope, TerminalOutcome};
use crate::ids::{AgentId, ExecutionId, TicketId};

use super::super::error::ExecutionError;
use super::super::locks::ExecutionLocks;
use super::fixture::TestFixture;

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
        locks.acquire_slot_verified(ExecutionId::new("run_2").unwrap(), &t2, &agent, &fx.roster,),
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
