use crate::domain::{ExecutionOutcome, StopScope, TerminalOutcome};
use crate::ids::{AgentId, ExecutionId, ProjectId, TicketId};

use super::super::error::ExecutionError;
use super::super::locks::ExecutionLocks;
use super::fixture::TestFixture;

#[test]
fn stop_project_blocks_all_child_subtask_dispatches_and_transitions_active_work() {
    let fx = TestFixture::new();
    let g1 = fx.project("proj_1");
    let g2 = fx.project("proj_2");
    let sub1 = fx.subtask(&g1, "sub_1");
    let sub2 = fx.subtask(&g1, "sub_2");
    let sub3 = fx.subtask(&g1, "sub_3");
    let sub4 = fx.subtask(&g1, "sub_4");
    let sub9 = fx.subtask(&g2, "sub_9");
    let sub1_wrong_project = fx.subtask(&g2, "sub_1");

    let mut locks = ExecutionLocks::new();
    locks
        .acquire_slot_verified(
            ExecutionId::new("run_a").unwrap(),
            &sub1,
            &AgentId::new("agent_1").unwrap(),
            &fx.roster,
        )
        .unwrap();
    locks
        .acquire_slot_verified(
            ExecutionId::new("run_b").unwrap(),
            &sub2,
            &AgentId::new("agent_2").unwrap(),
            &fx.roster,
        )
        .unwrap();
    locks
        .acquire_slot_verified(
            ExecutionId::new("run_other").unwrap(),
            &sub9,
            &AgentId::new("agent_3").unwrap(),
            &fx.roster,
        )
        .unwrap();

    locks
        .mark_unknown_hold(&ExecutionId::new("run_b").unwrap(), "network partition")
        .unwrap();

    let report = locks
        .stop_project(ProjectId::new("proj_1").unwrap(), "operator requested halt")
        .unwrap();
    assert_eq!(report.scope, StopScope::Project);
    assert_eq!(
        report.transitioned_to_cancelling,
        vec![ExecutionId::new("run_a").unwrap()]
    );
    assert_eq!(
        report.held_in_unknown,
        vec![ExecutionId::new("run_b").unwrap()]
    );

    // Audit trail records StopScope::Project even on UnknownHold executions.
    assert_eq!(
        locks
            .execution(&ExecutionId::new("run_b").unwrap())
            .unwrap()
            .stop_requested(),
        Some(StopScope::Project)
    );

    // Unrelated proj_2 execution stays Running untouched.
    assert_eq!(
        locks
            .execution(&ExecutionId::new("run_other").unwrap())
            .unwrap()
            .outcome(),
        ExecutionOutcome::Running
    );

    // Any new subtask dispatch under proj_1 is blocked immediately.
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_c").unwrap(),
            &sub3,
            &AgentId::new("agent_4").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::ProjectStopped(
            ProjectId::new("proj_1").unwrap()
        ))
    );

    // Smuggling `sub_1` under a different project_id is rejected by ticket-project binding.
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_smuggle").unwrap(),
            &sub1_wrong_project,
            &AgentId::new("agent_4").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::TicketProjectMismatch {
            ticket_id: TicketId::new("sub_1").unwrap(),
            expected_project_id: ProjectId::new("proj_1").unwrap(),
            actual_project_id: ProjectId::new("proj_2").unwrap(),
        })
    );

    // Locks for `run_a` (Cancelling) and `run_b` (UnknownHold) remain held even if project resumes.
    assert!(locks.resume_project(&ProjectId::new("proj_1").unwrap()));
    assert!(locks.is_agent_locked(&AgentId::new("agent_1").unwrap()));
    assert!(locks.is_agent_locked(&AgentId::new("agent_2").unwrap()));
    assert!(matches!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_d").unwrap(),
            &sub4,
            &AgentId::new("agent_1").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::AgentSlotOccupied { .. })
    ));
    assert!(matches!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_e").unwrap(),
            &sub1,
            &AgentId::new("agent_4").unwrap(),
            &fx.roster,
        ),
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
