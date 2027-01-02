use crate::domain::{ExecutionOutcome, TerminalOutcome};
use crate::ids::{AgentId, ExecutionId, ProjectId, TicketId};

use super::super::error::ExecutionError;
use super::super::locks::ExecutionLocks;
use super::fixture::TestFixture;

#[test]
fn stop_ticket_blocks_existing_and_newly_derived_descendant_subtasks() {
    let fx = TestFixture::new();
    let g1 = fx.project("proj_1");
    let parent_subtask = fx.subtask(&g1, "t_parent");
    let child_subtask = parent_subtask
        .narrow_child(TicketId::new("t_child").unwrap(), fx.product.scope.clone())
        .unwrap();

    let mut locks = ExecutionLocks::new();
    locks
        .acquire_slot_verified(
            ExecutionId::new("run_1").unwrap(),
            &parent_subtask,
            &AgentId::new("agent_1").unwrap(),
            &fx.roster,
        )
        .unwrap();

    // Stop `t_parent` before `t_child_late` is even derived.
    let report = locks
        .stop_ticket(
            TicketId::new("t_parent").unwrap(),
            "parent ticket cancelled",
        )
        .unwrap();
    assert_eq!(
        report.transitioned_to_cancelling,
        vec![ExecutionId::new("run_1").unwrap()]
    );

    // Both pre-existing child AND newly derived child of stopped `t_parent` are blocked.
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_2").unwrap(),
            &child_subtask,
            &AgentId::new("agent_2").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::TicketStopped(
            TicketId::new("t_parent").unwrap()
        ))
    );

    // Grandchild derived through an undispatched middle ticket is also blocked by Stop Ticket.
    let t_gp = fx.subtask(&g1, "t_gp");
    let t_mid = t_gp
        .narrow_child(TicketId::new("t_mid").unwrap(), fx.product.scope.clone())
        .unwrap();
    let t_leaf_running = t_mid
        .narrow_child(
            TicketId::new("t_leaf_running").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let t_leaf_late = t_mid
        .narrow_child(
            TicketId::new("t_leaf_late").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();

    // Dispatch `t_leaf_running` even though `t_mid` never ran.
    locks
        .acquire_slot_verified(
            ExecutionId::new("run_leaf").unwrap(),
            &t_leaf_running,
            &AgentId::new("agent_3").unwrap(),
            &fx.roster,
        )
        .unwrap();

    // Stopping `t_gp` transitions already-running `t_leaf_running`, reports `t_mid` and
    // `t_leaf_running` as stopped via ancestor walk, and blocks `t_leaf_late`.
    let gp_report = locks
        .stop_ticket(
            TicketId::new("t_gp").unwrap(),
            "grandparent ticket cancelled",
        )
        .unwrap();
    assert_eq!(
        gp_report.transitioned_to_cancelling,
        vec![ExecutionId::new("run_leaf").unwrap()]
    );
    assert!(locks.is_ticket_stopped(&TicketId::new("t_mid").unwrap()));
    assert!(locks.is_ticket_stopped(&TicketId::new("t_leaf_running").unwrap()));
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_leaf_late").unwrap(),
            &t_leaf_late,
            &AgentId::new("agent_4").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::TicketStopped(
            TicketId::new("t_gp").unwrap()
        ))
    );

    // Resuming `t_gp` symmetrically clears the inherited stop on `t_mid` and `t_leaf_late`.
    assert!(locks.resume_ticket(&TicketId::new("t_gp").unwrap()));
    assert!(!locks.is_ticket_stopped(&TicketId::new("t_gp").unwrap()));
    assert!(!locks.is_ticket_stopped(&TicketId::new("t_mid").unwrap()));
    locks
        .acquire_slot_verified(
            ExecutionId::new("run_leaf_resumed").unwrap(),
            &t_leaf_late,
            &AgentId::new("agent_4").unwrap(),
            &fx.roster,
        )
        .expect("resuming root ticket symmetrically unblocks descendants");

    // Ancestor project consistency: `t_gp` is bound to `proj_1`, so a child claiming `proj_2`
    // with `t_gp` in its ancestor chain is rejected.
    let g2 = fx.project("proj_2");
    let t_gp_g2 = fx.subtask(&g2, "t_gp");
    let t_child_wrong_project = t_gp_g2
        .narrow_child(
            TicketId::new("t_child_wrong_project").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_wrong_project").unwrap(),
            &t_child_wrong_project,
            &AgentId::new("codex_1").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::TicketProjectMismatch {
            ticket_id: TicketId::new("t_gp").unwrap(),
            expected_project_id: ProjectId::new("proj_1").unwrap(),
            actual_project_id: ProjectId::new("proj_2").unwrap(),
        })
    );

    // Conflicting parent edge (e.g. dispatching tracked `t_leaf_late` with stripped ancestry)
    // is rejected with TicketParentMismatch.
    let t_leaf_late_top = fx.subtask(&g1, "t_leaf_late");
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_stripped_parent").unwrap(),
            &t_leaf_late_top,
            &AgentId::new("codex_free").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::TicketParentMismatch {
            ticket_id: TicketId::new("t_leaf_late").unwrap(),
            expected_parent_id: TicketId::new("t_mid").unwrap(),
            actual_parent_id: None,
        })
    );

    // Truncated ancestry (`t_leaf_late -> [t_mid]` omitting `t_gp`) is rejected because
    // `t_mid` already has recorded parent `t_gp`.
    let t_mid_fake_root = fx.subtask(&g1, "t_mid");
    let t_leaf_truncated = t_mid_fake_root
        .narrow_child(
            TicketId::new("t_leaf_late").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_truncated_parent").unwrap(),
            &t_leaf_truncated,
            &AgentId::new("codex_free").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::TicketParentMismatch {
            ticket_id: TicketId::new("t_mid").unwrap(),
            expected_parent_id: TicketId::new("t_gp").unwrap(),
            actual_parent_id: None,
        })
    );

    // Cyclic parent inversion (`t_gp` claiming parent `t_mid` when `t_mid -> t_gp`) is rejected.
    let t_gp_inverted = t_mid_fake_root
        .narrow_child(TicketId::new("t_gp").unwrap(), fx.product.scope.clone())
        .unwrap();
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_cyclic_parent").unwrap(),
            &t_gp_inverted,
            &AgentId::new("codex_free").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::TicketParentCycle {
            ticket_id: TicketId::new("t_gp").unwrap(),
            ancestor_ticket_id: TicketId::new("t_mid").unwrap(),
        })
    );

    // A first-seen truncated chain does NOT freeze `t_mid_learn` as an immutable root: a later
    // full chain `[t_mid_learn, t_gp_learn]` is accepted, records `t_mid_learn -> t_gp_learn`,
    // rejects subsequent truncated chains, and propagates `stop_ticket(t_gp_learn)`.
    let t_mid_learn_trunc = fx.subtask(&g1, "t_mid_learn");
    let t_leaf_learn_1 = t_mid_learn_trunc
        .narrow_child(
            TicketId::new("t_leaf_learn_1").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let run_learn_1 = ExecutionId::new("run_learn_1").unwrap();
    locks
        .acquire_slot_verified(
            run_learn_1.clone(),
            &t_leaf_learn_1,
            &AgentId::new("codex_free").unwrap(),
            &fx.roster,
        )
        .unwrap();
    locks
        .finish(&run_learn_1, TerminalOutcome::Completed)
        .unwrap();

    let t_gp_learn = fx.subtask(&g1, "t_gp_learn");
    let t_mid_learn_full = t_gp_learn
        .narrow_child(
            TicketId::new("t_mid_learn").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let t_leaf_learn_2 = t_mid_learn_full
        .narrow_child(
            TicketId::new("t_leaf_learn_2").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let run_learn_2 = ExecutionId::new("run_learn_2").unwrap();
    locks
        .acquire_slot_verified(
            run_learn_2.clone(),
            &t_leaf_learn_2,
            &AgentId::new("codex_free").unwrap(),
            &fx.roster,
        )
        .unwrap();
    locks
        .finish(&run_learn_2, TerminalOutcome::Completed)
        .unwrap();

    // Now that `t_mid_learn -> t_gp_learn` is learned, truncated `[t_mid_learn]` is rejected
    // and stopping `t_gp_learn` blocks `t_mid_learn` and its children.
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_learn_trunc_after").unwrap(),
            &t_leaf_learn_1,
            &AgentId::new("codex_free").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::TicketParentMismatch {
            ticket_id: TicketId::new("t_mid_learn").unwrap(),
            expected_parent_id: TicketId::new("t_gp_learn").unwrap(),
            actual_parent_id: None,
        })
    );
    locks
        .stop_ticket(TicketId::new("t_gp_learn").unwrap(), "stop learned gp")
        .unwrap();
    assert!(locks.is_ticket_stopped(&TicketId::new("t_mid_learn").unwrap()));
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_learn_stopped").unwrap(),
            &t_leaf_learn_2,
            &AgentId::new("codex_free").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::TicketStopped(
            TicketId::new("t_gp_learn").unwrap()
        ))
    );

    // Stop-then-learn order: when `stop_ticket(t_gp_stl)` is active BEFORE `t_mid_stl ->
    // t_gp_stl` is learned, a rejected fuller dispatch `[t_mid_stl, t_gp_stl]` MUST remain
    // strictly side-effect-free (never mutating `ticket_parents`, `ticket_projects`, or silently
    // cancelling `run_stl_1` while discarding a `StopReport`). Explicitly calling
    // `bind_ticket_hierarchy` commits the edge, transitions `run_stl_1` to `Cancelling`, and
    // returns the `StopReport` directly.
    let t_mid_stl_trunc = fx.subtask(&g1, "t_mid_stl");
    let t_leaf_stl_1 = t_mid_stl_trunc
        .narrow_child(
            TicketId::new("t_leaf_stl_1").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let run_stl_1 = ExecutionId::new("run_stl_1").unwrap();
    locks
        .acquire_slot_verified(
            run_stl_1.clone(),
            &t_leaf_stl_1,
            &AgentId::new("codex_free").unwrap(),
            &fx.roster,
        )
        .unwrap();
    locks
        .stop_ticket(
            TicketId::new("t_gp_stl").unwrap(),
            "stop gp before parent link learned",
        )
        .unwrap();
    assert_eq!(
        locks.execution(&run_stl_1).unwrap().outcome,
        ExecutionOutcome::Running
    );

    let t_gp_stl = fx.subtask(&g1, "t_gp_stl");
    let t_mid_stl_full = t_gp_stl
        .narrow_child(
            TicketId::new("t_mid_stl").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let t_leaf_stl_2 = t_mid_stl_full
        .narrow_child(
            TicketId::new("t_leaf_stl_2").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let snapshot_before_rejected_stl = locks.clone();
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_stl_2").unwrap(),
            &t_leaf_stl_2,
            &AgentId::new("codex_1").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::TicketStopped(
            TicketId::new("t_gp_stl").unwrap()
        ))
    );
    // Zero silent mutations on error: state is bit-for-bit identical and `run_stl_1` stays Running.
    assert_eq!(locks, snapshot_before_rejected_stl);
    assert_eq!(
        locks.execution(&run_stl_1).unwrap().outcome,
        ExecutionOutcome::Running
    );
    assert!(!locks.is_ticket_stopped(&TicketId::new("t_mid_stl").unwrap()));

    // Explicit `bind_ticket_hierarchy` commits `t_mid_stl -> t_gp_stl` and returns the
    // `StopReport` containing `run_stl_1` without losing remote cancel visibility.
    let stl_report = locks
        .bind_ticket_hierarchy(
            g1.project_id().clone(),
            TicketId::new("t_mid_stl").unwrap(),
            vec![TicketId::new("t_gp_stl").unwrap()],
        )
        .unwrap();
    assert_eq!(
        stl_report.transitioned_to_cancelling,
        vec![run_stl_1.clone()]
    );
    assert_eq!(
        locks.execution(&run_stl_1).unwrap().outcome,
        ExecutionOutcome::Cancelling
    );
    assert!(
        locks
            .cancelling_executions()
            .iter()
            .any(|record| record.execution_id == run_stl_1)
    );
    assert!(locks.is_ticket_stopped(&TicketId::new("t_mid_stl").unwrap()));
    // A subsequent truncated dispatch under `t_mid_stl` is now rejected.
    let t_leaf_stl_3 = t_mid_stl_trunc
        .narrow_child(
            TicketId::new("t_leaf_stl_3").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_stl_3").unwrap(),
            &t_leaf_stl_3,
            &AgentId::new("codex_1").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::TicketParentMismatch {
            ticket_id: TicketId::new("t_mid_stl").unwrap(),
            expected_parent_id: TicketId::new("t_gp_stl").unwrap(),
            actual_parent_id: None,
        })
    );
    locks
        .finish(&run_stl_1, TerminalOutcome::Cancelled)
        .unwrap();

    // Independent authoritative registration via `bind_ticket_hierarchy` propagates stops
    // strictly to the newly linked descendant subtree (not pre-existing already-cancelling
    // sibling branches under the same stopped ancestor) and returns a StopReport directly.
    let t_gp_bind = fx.subtask(&g1, "t_gp_bind");
    let t_sib_bind = t_gp_bind
        .narrow_child(
            TicketId::new("t_sib_bind").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let run_sib_bind = ExecutionId::new("run_sib_bind").unwrap();
    locks
        .acquire_slot_verified(
            run_sib_bind.clone(),
            &t_sib_bind,
            &AgentId::new("codex_1").unwrap(),
            &fx.roster,
        )
        .unwrap();

    let t_mid_bind_trunc = fx.subtask(&g1, "t_mid_bind");
    let t_leaf_bind = t_mid_bind_trunc
        .narrow_child(
            TicketId::new("t_leaf_bind").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let run_bind = ExecutionId::new("run_bind").unwrap();
    locks
        .acquire_slot_verified(
            run_bind.clone(),
            &t_leaf_bind,
            &AgentId::new("codex_free").unwrap(),
            &fx.roster,
        )
        .unwrap();
    let stop_gp_report = locks
        .stop_ticket(TicketId::new("t_gp_bind").unwrap(), "stop gp for bind")
        .unwrap();
    assert_eq!(
        stop_gp_report.transitioned_to_cancelling,
        vec![run_sib_bind.clone()]
    );
    let report = locks
        .bind_ticket_hierarchy(
            g1.project_id().clone(),
            TicketId::new("t_mid_bind").unwrap(),
            vec![TicketId::new("t_gp_bind").unwrap()],
        )
        .unwrap();
    assert_eq!(report.transitioned_to_cancelling, vec![run_bind.clone()]);
    assert!(
        report.already_cancelling.is_empty(),
        "unrelated pre-existing sibling run should not be re-reported"
    );
    assert_eq!(
        locks.execution(&run_bind).unwrap().outcome,
        ExecutionOutcome::Cancelling
    );
    locks.finish(&run_bind, TerminalOutcome::Cancelled).unwrap();
    locks
        .finish(&run_sib_bind, TerminalOutcome::Cancelled)
        .unwrap();

    // Even when NEITHER `t_mid_fresh` nor any sibling ever ran before `stop_ticket(t_gp_fresh)`,
    // `t_leaf_fresh` carries the full ancestor chain `[t_mid_fresh, t_gp_fresh]` and is blocked!
    let t_gp_fresh = fx.subtask(&g1, "t_gp_fresh");
    locks
        .stop_ticket(
            TicketId::new("t_gp_fresh").unwrap(),
            "stopped before decomposition",
        )
        .unwrap();
    let t_mid_fresh = t_gp_fresh
        .narrow_child(
            TicketId::new("t_mid_fresh").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let t_leaf_fresh = t_mid_fresh
        .narrow_child(
            TicketId::new("t_leaf_fresh").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_leaf_fresh").unwrap(),
            &t_leaf_fresh,
            &AgentId::new("codex_1").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::TicketStopped(
            TicketId::new("t_gp_fresh").unwrap()
        ))
    );
}
