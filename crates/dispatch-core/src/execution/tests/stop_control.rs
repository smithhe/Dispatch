use crate::domain::{RuntimeKind, StopScope};
use crate::ids::{AgentId, ExecutionId, OrgId, ProductId, ProjectId, TeamId, TicketId};
use crate::org::{Agent, Organization, Team};
use crate::policy::{ProductPolicy, ProjectScope, SubtaskScope};

use super::super::control::StopControl;
use super::super::error::ExecutionError;
use super::super::locks::ExecutionLocks;
use super::fixture::TestFixture;

#[test]
fn stop_control_serde_validation_and_resume_ticket_tree_symmetry() {
    // StopControl validates non-empty reasons and denies unknown fields.
    let control = StopControl::new(StopScope::Ticket, "operator pause").unwrap();
    assert_eq!(control.scope(), StopScope::Ticket);
    assert_eq!(control.reason(), "operator pause");
    let encoded = serde_json::to_string(&control).unwrap();
    let decoded: StopControl = serde_json::from_str(&encoded).unwrap();
    assert_eq!(decoded, control);

    for blank in ["", "   ", "\t\n"] {
        assert_eq!(
            StopControl::new(StopScope::Project, blank),
            Err(ExecutionError::EmptyReason {
                field: "stop reason",
            })
        );
        let bad_json = format!(r#"{{"scope":"project","reason":{:?}}}"#, blank);
        assert!(serde_json::from_str::<StopControl>(&bad_json).is_err());
    }
    assert!(
        serde_json::from_str::<StopControl>(r#"{"scope":"ticket","reason":"halt","extra":true}"#)
            .is_err()
    );

    // `resume_ticket_tree` is symmetric with `stop_ticket_tree`, clears both explicitly
    // supplied descendants and tracked descendants, preserves stopped ancestors/siblings,
    // and never releases held locks.
    let fx = TestFixture::new();
    let g1 = fx.project("proj_tree");
    let t_anc = fx.subtask(&g1, "t_anc");
    let t_root = t_anc
        .narrow_child(TicketId::new("t_root").unwrap(), fx.product.scope.clone())
        .unwrap();
    let t_tracked_child = t_root
        .narrow_child(
            TicketId::new("t_tracked_child").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let t_untracked_child = t_root
        .narrow_child(
            TicketId::new("t_untracked_child").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let t_sibling = t_anc
        .narrow_child(
            TicketId::new("t_sibling").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let t_independent_child = t_root
        .narrow_child(
            TicketId::new("t_independent_child").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let g2 = fx.project("proj_other_tree");
    let t_other_project = fx.subtask(&g2, "t_other_project");

    let mut locks = ExecutionLocks::new();
    let run_child = ExecutionId::new("run_tracked_child").unwrap();
    locks
        .acquire_slot_verified(
            run_child.clone(),
            &t_tracked_child,
            &AgentId::new("agent_1").unwrap(),
            &fx.roster,
        )
        .unwrap();
    // Register sibling, independent child, and other-project ticket hierarchy.
    locks
        .bind_ticket_hierarchy(
            g1.project_id().clone(),
            t_sibling.ticket_id().clone(),
            t_sibling.ancestor_ticket_ids().to_vec(),
        )
        .unwrap();
    locks
        .bind_ticket_hierarchy(
            g1.project_id().clone(),
            t_independent_child.ticket_id().clone(),
            t_independent_child.ancestor_ticket_ids().to_vec(),
        )
        .unwrap();
    locks
        .bind_ticket_to_project(t_other_project.ticket_id().clone(), g2.project_id().clone())
        .unwrap();

    // Calling `resume_ticket_tree` on a non-stopped root does NOT clear an independent child stop,
    // and even an identical reason string or overlapping `stop_ticket_tree` preserves it.
    locks
        .stop_ticket(
            TicketId::new("t_independent_child").unwrap(),
            "halt subtree",
        )
        .unwrap();
    assert_eq!(
        locks
            .resume_ticket_tree(&TicketId::new("t_root").unwrap(), [])
            .unwrap(),
        Vec::<TicketId>::new()
    );
    assert!(locks.is_ticket_stopped(&TicketId::new("t_independent_child").unwrap()));

    // `stop_ticket_tree` rejects ancestors, siblings, cross-project, and cross-org tickets
    // before mutating any state (mirroring `resume_ticket_tree`).
    let mut fx_org2 = TestFixture::new();
    let org_2 = OrgId::new("org_2").unwrap();
    let team_2 = TeamId::new("team_2").unwrap();
    fx_org2
        .roster
        .register_organization(Organization::new(org_2.clone(), "Beta", "beta").unwrap())
        .unwrap();
    fx_org2
        .roster
        .register_team(Team::new(team_2.clone(), org_2.clone(), "Beta Team", "BETA").unwrap())
        .unwrap();
    let agent_org2 = AgentId::new("agent_org2").unwrap();
    fx_org2
        .roster
        .register_agent(
            Agent::new(
                agent_org2.clone(),
                org_2.clone(),
                team_2,
                "Beta Agent",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .unwrap();
    let org2_project = ProductPolicy::new(
        org_2.clone(),
        ProductId::new("proj_org2").unwrap(),
        fx.product.scope.clone(),
    );
    let g_org2 = ProjectScope::derive(
        ProjectId::new("project_org2_tree").unwrap(),
        &org2_project,
        org2_project.scope.clone(),
    )
    .unwrap();
    let t_other_org = SubtaskScope::derive(
        TicketId::new("t_other_org").unwrap(),
        &g_org2,
        org2_project.scope.clone(),
    )
    .unwrap();
    locks
        .acquire_slot_verified(
            ExecutionId::new("run_other_org").unwrap(),
            &t_other_org,
            &agent_org2,
            &fx_org2.roster,
        )
        .unwrap();

    let snap_before_bad_stop = locks.clone();
    assert_eq!(
        locks.stop_ticket_tree(
            TicketId::new("t_root").unwrap(),
            [TicketId::new("t_anc").unwrap()],
            "bad ancestor stop",
        ),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: TicketId::new("t_root").unwrap(),
            ticket_id: TicketId::new("t_anc").unwrap(),
        })
    );
    assert_eq!(
        locks.stop_ticket_tree(
            TicketId::new("t_root").unwrap(),
            [TicketId::new("t_sibling").unwrap()],
            "bad sibling stop",
        ),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: TicketId::new("t_root").unwrap(),
            ticket_id: TicketId::new("t_sibling").unwrap(),
        })
    );
    assert_eq!(
        locks.stop_ticket_tree(
            TicketId::new("t_root").unwrap(),
            [TicketId::new("t_other_project").unwrap()],
            "bad project stop",
        ),
        Err(ExecutionError::TicketProjectMismatch {
            ticket_id: TicketId::new("t_other_project").unwrap(),
            expected_project_id: g2.project_id().clone(),
            actual_project_id: g1.project_id().clone(),
        })
    );
    assert_eq!(
        locks.stop_ticket_tree(
            TicketId::new("t_root").unwrap(),
            [TicketId::new("t_other_org").unwrap()],
            "bad org stop",
        ),
        Err(ExecutionError::TicketOrgMismatch {
            ticket_id: TicketId::new("t_other_org").unwrap(),
            expected_org_id: org_2.clone(),
            actual_org_id: OrgId::new("org_1").unwrap(),
        })
    );
    assert_eq!(locks, snap_before_bad_stop);

    // Even when `stop_ticket_tree` includes `t_independent_child` with the EXACT SAME reason
    // as `t_independent_child`'s direct stop, provenance separation preserves the direct stop.
    locks
        .stop_ticket_tree(
            TicketId::new("t_root").unwrap(),
            [
                TicketId::new("t_tracked_child").unwrap(),
                TicketId::new("t_untracked_child").unwrap(),
                TicketId::new("t_independent_child").unwrap(),
            ],
            "halt subtree",
        )
        .unwrap();
    locks
        .stop_ticket(TicketId::new("t_anc").unwrap(), "halt ancestor")
        .unwrap();
    locks
        .stop_ticket(TicketId::new("t_sibling").unwrap(), "halt sibling")
        .unwrap();
    locks
        .stop_ticket(
            TicketId::new("t_other_project").unwrap(),
            "halt other project",
        )
        .unwrap();
    locks
        .stop_ticket(TicketId::new("t_other_org").unwrap(), "halt subtree")
        .unwrap();
    assert!(locks.is_ticket_stopped(&TicketId::new("t_root").unwrap()));
    assert!(locks.is_ticket_stopped(&TicketId::new("t_tracked_child").unwrap()));
    assert!(locks.is_ticket_stopped(&TicketId::new("t_untracked_child").unwrap()));
    assert!(locks.is_ticket_stopped(&TicketId::new("t_sibling").unwrap()));
    assert!(locks.is_ticket_locked(&TicketId::new("t_tracked_child").unwrap()));

    // Passing an ancestor, sibling, cross-project, or cross-org ticket in `descendant_ticket_ids`
    // fails closed without mutating any stop state.
    let snap_before_bad_resume = locks.clone();
    assert_eq!(
        locks.resume_ticket_tree(
            &TicketId::new("t_root").unwrap(),
            [TicketId::new("t_anc").unwrap()],
        ),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: TicketId::new("t_root").unwrap(),
            ticket_id: TicketId::new("t_anc").unwrap(),
        })
    );
    assert_eq!(
        locks.resume_ticket_tree(
            &TicketId::new("t_root").unwrap(),
            [TicketId::new("t_sibling").unwrap()],
        ),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: TicketId::new("t_root").unwrap(),
            ticket_id: TicketId::new("t_sibling").unwrap(),
        })
    );
    assert_eq!(
        locks.resume_ticket_tree(
            &TicketId::new("t_root").unwrap(),
            [TicketId::new("t_other_project").unwrap()],
        ),
        Err(ExecutionError::TicketProjectMismatch {
            ticket_id: TicketId::new("t_other_project").unwrap(),
            expected_project_id: g2.project_id().clone(),
            actual_project_id: g1.project_id().clone(),
        })
    );
    assert_eq!(
        locks.resume_ticket_tree(
            &TicketId::new("t_root").unwrap(),
            [TicketId::new("t_other_org").unwrap()],
        ),
        Err(ExecutionError::TicketOrgMismatch {
            ticket_id: TicketId::new("t_other_org").unwrap(),
            expected_org_id: org_2,
            actual_org_id: OrgId::new("org_1").unwrap(),
        })
    );
    assert_eq!(locks, snap_before_bad_resume);

    // An unbound root rejects ANY non-empty descendant list in both `stop_ticket_tree` and
    // `resume_ticket_tree`, while single-ticket `stop_ticket` / `resume_ticket_tree(&root, [])`
    // still works cleanly without touching unrelated tickets.
    let t_unbound_root = TicketId::new("t_unbound_root").unwrap();
    let t_other_unbound = TicketId::new("t_other_unbound").unwrap();
    let snap_unbound = locks.clone();
    assert_eq!(
        locks.stop_ticket_tree(
            t_unbound_root.clone(),
            [t_other_unbound.clone()],
            "halt subtree",
        ),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: t_unbound_root.clone(),
            ticket_id: t_other_unbound.clone(),
        })
    );
    assert_eq!(
        locks.stop_ticket_tree(
            t_unbound_root.clone(),
            [TicketId::new("t_other_org").unwrap()],
            "halt subtree",
        ),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: t_unbound_root.clone(),
            ticket_id: TicketId::new("t_other_org").unwrap(),
        })
    );
    assert_eq!(locks, snap_unbound);
    locks
        .stop_ticket(t_unbound_root.clone(), "halt subtree")
        .unwrap();
    locks
        .stop_ticket(t_other_unbound.clone(), "halt subtree")
        .unwrap();
    assert_eq!(
        locks.resume_ticket_tree(&t_unbound_root, [TicketId::new("t_other_org").unwrap()]),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: t_unbound_root.clone(),
            ticket_id: TicketId::new("t_other_org").unwrap(),
        })
    );
    assert_eq!(
        locks.resume_ticket_tree(&t_unbound_root, [t_other_unbound.clone()]),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: t_unbound_root.clone(),
            ticket_id: t_other_unbound.clone(),
        })
    );
    assert_eq!(
        locks.resume_ticket_tree(&t_unbound_root, []).unwrap(),
        vec![t_unbound_root]
    );
    assert!(locks.is_ticket_stopped(&t_other_unbound));
    assert!(locks.is_ticket_stopped(&TicketId::new("t_other_org").unwrap()));

    // Stop-then-bind consistency: while `t_untracked_child` is an active member of
    // `stopped_ticket_trees[t_root]` (`org_1`/`g1`), later `bind_ticket_to_project` or
    // `bind_ticket_hierarchy` calls cannot bind it to another org/project, invert it into an
    // ancestor of `t_root` (even transitively via `t_anc`), or reparent it outside `t_root`.
    let snap_stop_then_bind = locks.clone();
    assert_eq!(
        locks.bind_ticket_to_project(
            TicketId::new("t_untracked_child").unwrap(),
            g_org2.project_id().clone(),
        ),
        Err(ExecutionError::TicketOrgMismatch {
            ticket_id: TicketId::new("t_untracked_child").unwrap(),
            expected_org_id: OrgId::new("org_1").unwrap(),
            actual_org_id: OrgId::new("org_2").unwrap(),
        })
    );
    assert_eq!(
        locks.bind_ticket_hierarchy(
            g_org2.project_id().clone(),
            TicketId::new("t_leaf_org2").unwrap(),
            vec![TicketId::new("t_untracked_child").unwrap()],
        ),
        Err(ExecutionError::TicketOrgMismatch {
            ticket_id: TicketId::new("t_untracked_child").unwrap(),
            expected_org_id: OrgId::new("org_1").unwrap(),
            actual_org_id: OrgId::new("org_2").unwrap(),
        })
    );
    assert_eq!(
        locks.bind_ticket_hierarchy(
            g1.project_id().clone(),
            TicketId::new("t_anc").unwrap(),
            vec![TicketId::new("t_untracked_child").unwrap()],
        ),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: TicketId::new("t_root").unwrap(),
            ticket_id: TicketId::new("t_untracked_child").unwrap(),
        })
    );
    assert_eq!(
        locks.bind_ticket_hierarchy(
            g1.project_id().clone(),
            TicketId::new("t_untracked_child").unwrap(),
            vec![
                TicketId::new("t_sibling").unwrap(),
                TicketId::new("t_anc").unwrap()
            ],
        ),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: TicketId::new("t_root").unwrap(),
            ticket_id: TicketId::new("t_untracked_child").unwrap(),
        })
    );
    assert_eq!(locks, snap_stop_then_bind);

    // Re-stopping `t_root` via `stop_ticket` still reports executions on previously recorded
    // tree descendants in `already_cancelling`, and calling `resume_ticket(&t_root)` clears
    // `t_root`'s tree-owned memberships without stranding descendants or clearing independent stops.
    let retry_report = locks
        .stop_ticket(TicketId::new("t_root").unwrap(), "retry halt")
        .unwrap();
    assert_eq!(retry_report.already_cancelling, vec![run_child.clone()]);

    // Clear the ancestor stop first so `t_root` and its descendants are governed by `t_root`.
    assert!(locks.resume_ticket(&TicketId::new("t_anc").unwrap()));

    // Resuming the tree clears root and descendant memberships owned by `t_root`, while
    // preserving `t_independent_child`'s independent direct stop (despite identical reason),
    // `t_sibling`, `t_other_project`, `t_other_org`, and `run_child`'s locks.
    let resumed = locks
        .resume_ticket_tree(
            &TicketId::new("t_root").unwrap(),
            [TicketId::new("t_untracked_child").unwrap()],
        )
        .unwrap();
    assert_eq!(
        resumed,
        vec![
            TicketId::new("t_root").unwrap(),
            TicketId::new("t_tracked_child").unwrap(),
            TicketId::new("t_untracked_child").unwrap(),
        ]
    );
    assert!(!locks.is_ticket_stopped(&TicketId::new("t_root").unwrap()));
    assert!(!locks.is_ticket_stopped(&TicketId::new("t_tracked_child").unwrap()));
    assert!(!locks.is_ticket_stopped(&TicketId::new("t_untracked_child").unwrap()));
    assert!(locks.is_ticket_stopped(&TicketId::new("t_independent_child").unwrap()));
    assert!(locks.is_ticket_stopped(&TicketId::new("t_sibling").unwrap()));
    assert!(locks.is_ticket_stopped(&TicketId::new("t_other_project").unwrap()));
    assert!(locks.is_ticket_stopped(&TicketId::new("t_other_org").unwrap()));
    assert!(locks.is_ticket_locked(&TicketId::new("t_tracked_child").unwrap()));

    // Calling `resume_ticket(&t_root)` after `stop_ticket_tree` also clears tree-owned
    // descendants without stranding `t_untracked_child` or clearing `t_independent_child`,
    // and a follow-up `stop_ticket(t_root, ...)` still reports previously recorded untracked
    // tree descendants in `already_cancelling`.
    let t_untracked_running = fx.subtask(&g1, "t_untracked_running");
    let run_untracked_running = ExecutionId::new("run_untracked_running").unwrap();
    locks
        .acquire_slot_verified(
            run_untracked_running.clone(),
            &t_untracked_running,
            &AgentId::new("agent_4").unwrap(),
            &fx.roster,
        )
        .unwrap();
    let first_tree_report = locks
        .stop_ticket_tree(
            TicketId::new("t_root").unwrap(),
            [
                TicketId::new("t_untracked_child").unwrap(),
                t_untracked_running.ticket_id().clone(),
            ],
            "second tree halt",
        )
        .unwrap();
    assert_eq!(
        first_tree_report.transitioned_to_cancelling,
        vec![run_untracked_running.clone()]
    );
    let retry_untracked_report = locks
        .stop_ticket(TicketId::new("t_root").unwrap(), "retry second tree halt")
        .unwrap();
    assert!(
        retry_untracked_report
            .already_cancelling
            .contains(&run_untracked_running)
    );
    assert!(locks.is_ticket_stopped(&TicketId::new("t_untracked_child").unwrap()));
    assert!(locks.resume_ticket(&TicketId::new("t_root").unwrap()));
    assert!(!locks.is_ticket_stopped(&TicketId::new("t_root").unwrap()));
    assert!(!locks.is_ticket_stopped(&TicketId::new("t_untracked_child").unwrap()));
    assert!(!locks.is_ticket_stopped(t_untracked_running.ticket_id()));
    assert!(locks.is_ticket_stopped(&TicketId::new("t_independent_child").unwrap()));

    // Untracked child can now dispatch cleanly.
    locks
        .acquire_slot_verified(
            ExecutionId::new("run_untracked_resumed").unwrap(),
            &t_untracked_child,
            &AgentId::new("agent_2").unwrap(),
            &fx.roster,
        )
        .expect("resumed tree permits dispatch");
    // Sibling remains stopped.
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_sibling_blocked").unwrap(),
            &t_sibling,
            &AgentId::new("agent_3").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::TicketStopped(
            TicketId::new("t_sibling").unwrap()
        ))
    );
    let _ = run_child;
}
