use std::collections::BTreeSet;

use crate::domain::RuntimeKind;
use crate::ids::{AgentId, ExecutionId, OrgId, ProductId, ProjectId, TeamId, TicketId};
use crate::org::{Agent, Organization, Team};
use crate::policy::{ProductPolicy, ProjectScope, SubtaskScope};

use super::super::error::ExecutionError;
use super::super::locks::ExecutionLocks;
use super::fixture::TestFixture;

#[test]
fn stopped_ticket_trees_enforce_cross_tree_isolation_and_combined_acyclicity() {
    let mut fx = TestFixture::new();
    let org_2 = OrgId::new("org_2").unwrap();
    let team_2 = TeamId::new("team_2").unwrap();
    fx.roster
        .register_organization(Organization::new(org_2.clone(), "Beta", "beta").unwrap())
        .unwrap();
    fx.roster
        .register_team(Team::new(team_2.clone(), org_2.clone(), "Beta Team", "BETA").unwrap())
        .unwrap();
    let agent_org2 = AgentId::new("agent_org2").unwrap();
    fx.roster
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
    let g1 = fx.project("proj_comb_1");
    let g2 = ProjectScope::derive(
        ProjectId::new("proj_comb_2").unwrap(),
        &org2_project,
        org2_project.scope.clone(),
    )
    .unwrap();

    let t_anc = fx.subtask(&g1, "t_comb_anc");
    let t_root_1 = t_anc
        .narrow_child(
            TicketId::new("t_comb_root_1").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let t_root_2 = t_anc
        .narrow_child(
            TicketId::new("t_comb_root_2").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();
    let t_org2_root = SubtaskScope::derive(
        TicketId::new("t_comb_org2").unwrap(),
        &g2,
        org2_project.scope.clone(),
    )
    .unwrap();

    let mut locks = ExecutionLocks::new();
    locks
        .acquire_slot_verified(
            ExecutionId::new("run_comb_1").unwrap(),
            &t_root_1,
            &AgentId::new("agent_1").unwrap(),
            &fx.roster,
        )
        .unwrap();
    locks
        .bind_ticket_hierarchy(
            g1.project_id().clone(),
            t_root_2.ticket_id().clone(),
            t_root_2.ancestor_ticket_ids().to_vec(),
        )
        .unwrap();
    locks
        .acquire_slot_verified(
            ExecutionId::new("run_comb_org2").unwrap(),
            &t_org2_root,
            &agent_org2,
            &fx.roster,
        )
        .unwrap();

    // 1. Cross-org stop/resume hijacking on an untracked descendant is rejected.
    let t_untracked = TicketId::new("t_comb_untracked").unwrap();
    locks
        .stop_ticket_tree(
            t_root_1.ticket_id().clone(),
            [t_untracked.clone()],
            "org1 halt",
        )
        .unwrap();
    let snap = locks.clone();
    assert_eq!(
        locks.stop_ticket_tree(
            t_org2_root.ticket_id().clone(),
            [t_untracked.clone()],
            "org2 hijack",
        ),
        Err(ExecutionError::TicketOrgMismatch {
            ticket_id: t_untracked.clone(),
            expected_org_id: OrgId::new("org_1").unwrap(),
            actual_org_id: org_2.clone(),
        })
    );
    assert_eq!(
        locks.resume_ticket_tree(t_org2_root.ticket_id(), [t_untracked.clone()]),
        Err(ExecutionError::TicketOrgMismatch {
            ticket_id: t_untracked.clone(),
            expected_org_id: OrgId::new("org_1").unwrap(),
            actual_org_id: org_2,
        })
    );

    // 2. Disjoint sibling root (`t_root_2 -> t_anc`) cannot also claim `t_untracked`.
    assert_eq!(
        locks.stop_ticket_tree(
            t_root_2.ticket_id().clone(),
            [t_untracked.clone()],
            "sibling conflict",
        ),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: t_root_2.ticket_id().clone(),
            ticket_id: t_untracked.clone(),
        })
    );
    assert_eq!(locks, snap);

    // 3. Cycles across `stopped_ticket_trees` and `ticket_parents` are rejected.
    let t_a = TicketId::new("t_cyc_a").unwrap();
    let t_b = TicketId::new("t_cyc_b").unwrap();
    locks
        .bind_ticket_to_project(t_a.clone(), g1.project_id().clone())
        .unwrap();
    locks
        .bind_ticket_to_project(t_b.clone(), g1.project_id().clone())
        .unwrap();
    locks
        .stop_ticket_tree(t_a.clone(), [t_b.clone()], "stop a->b")
        .unwrap();
    assert_eq!(
        locks.stop_ticket_tree(t_b.clone(), [t_a.clone()], "cycle b->a"),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: t_b.clone(),
            ticket_id: t_a,
        })
    );

    // Mixed cycle: `t_root_1 -> t_anc`, `t_root_1` stops `[t_untracked]`, then `t_untracked`
    // bound to `g1` cannot stop `[t_anc]`.
    locks
        .bind_ticket_to_project(t_untracked.clone(), g1.project_id().clone())
        .unwrap();
    assert_eq!(
        locks.stop_ticket_tree(
            t_untracked.clone(),
            [t_anc.ticket_id().clone()],
            "mixed cycle",
        ),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: t_untracked.clone(),
            ticket_id: t_anc.ticket_id().clone(),
        })
    );

    // 4. Chained tree stops (`t_root_1 -> t_anc`, `t_root_1` stops `[t_untracked]`,
    //    `t_untracked` stops `[t_grandchild]`) reject `bind_ticket_hierarchy(g1, t_anc, [t_grandchild])`.
    let t_grandchild = TicketId::new("t_comb_grandchild").unwrap();
    locks
        .stop_ticket_tree(
            t_untracked.clone(),
            [t_grandchild.clone()],
            "nested tree stop",
        )
        .unwrap();
    let snap_chained = locks.clone();
    assert_eq!(
        locks.bind_ticket_hierarchy(
            g1.project_id().clone(),
            t_anc.ticket_id().clone(),
            vec![t_grandchild],
        ),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: t_root_1.ticket_id().clone(),
            ticket_id: t_untracked,
        })
    );
    assert_eq!(locks, snap_chained);
}

#[test]
fn stopped_ticket_trees_require_durable_ancestry_for_bindings_and_coownership() {
    let fx = TestFixture::new();
    let g1 = fx.project("proj_durable");
    let mut locks = ExecutionLocks::new();

    // 1. Ephemeral `stopped_ticket_trees` memberships cannot authorize durable `ticket_parents`
    //    edges that omit the tree-stop root: `stop_ticket_tree(r1, [d1, d2])` followed by
    //    `bind_ticket_hierarchy(g1, d1, [d2])` must fail closed so `resume_ticket_tree` stays
    //    symmetric.
    let r1 = TicketId::new("t_dur_r1").unwrap();
    let d1 = TicketId::new("t_dur_d1").unwrap();
    let d2 = TicketId::new("t_dur_d2").unwrap();
    locks
        .bind_ticket_to_project(r1.clone(), g1.project_id().clone())
        .unwrap();
    locks
        .stop_ticket_tree(r1.clone(), [d1.clone(), d2.clone()], "halt r1")
        .unwrap();
    let snap = locks.clone();
    assert_eq!(
        locks.bind_ticket_hierarchy(g1.project_id().clone(), d1.clone(), vec![d2.clone()]),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: r1.clone(),
            ticket_id: d1.clone(),
        })
    );
    assert_eq!(locks, snap);
    let resumed = locks
        .resume_ticket_tree(&r1, [d1.clone(), d2.clone()])
        .unwrap();
    assert_eq!(resumed, vec![d1.clone(), d2.clone(), r1.clone()]);

    // Disjoint sibling corruption guard: `r1 -> anc` and `r2 -> anc`, `r1` stops `[mid, d1]`,
    // `mid` stops `[d2]` -> `bind_ticket_hierarchy(g1, d1, [d2])` must be rejected.
    let anc = TicketId::new("t_dur_anc").unwrap();
    let r2 = TicketId::new("t_dur_r2").unwrap();
    let mid = TicketId::new("t_dur_mid").unwrap();
    locks
        .bind_ticket_hierarchy(g1.project_id().clone(), r1.clone(), vec![anc.clone()])
        .unwrap();
    locks
        .bind_ticket_hierarchy(g1.project_id().clone(), r2.clone(), vec![anc])
        .unwrap();
    locks
        .stop_ticket_tree(r1.clone(), [mid.clone(), d1.clone()], "halt r1")
        .unwrap();
    locks
        .bind_ticket_to_project(mid.clone(), g1.project_id().clone())
        .unwrap();
    locks
        .stop_ticket_tree(mid.clone(), [d2.clone()], "halt mid")
        .unwrap();
    let snap_mid = locks.clone();
    assert_eq!(
        locks.bind_ticket_hierarchy(g1.project_id().clone(), d1.clone(), vec![d2.clone()]),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: r1.clone(),
            ticket_id: d1.clone(),
        })
    );
    assert_eq!(locks, snap_mid);
    locks.resume_ticket(&mid);
    locks.resume_ticket(&r1);

    // 2. Ephemeral nesting cannot authorize co-ownership across roots (prevents 3-root
    //    resume deadlock and eliminates batch-vs-sequential asymmetry).
    let e1 = TicketId::new("t_eph_1").unwrap();
    let e2 = TicketId::new("t_eph_2").unwrap();
    let e3 = TicketId::new("t_eph_3").unwrap();
    let ed = TicketId::new("t_eph_d").unwrap();
    for t in [&e1, &e2, &e3] {
        locks
            .bind_ticket_to_project(t.clone(), g1.project_id().clone())
            .unwrap();
    }
    locks
        .stop_ticket_tree(e1.clone(), [e2.clone(), ed.clone()], "halt e1")
        .unwrap();
    assert_eq!(
        locks.stop_ticket_tree(e2.clone(), [e3.clone(), ed.clone()], "co-own e2"),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: e2.clone(),
            ticket_id: ed.clone(),
        })
    );
    locks.resume_ticket(&e1);

    // Batch vs. sequential symmetry: after `stop_ticket_tree(e2, [ed])`, both batch
    // `stop_ticket_tree(e1, [e2, ed])` and sequential `stop_ticket_tree(e1, [e2])` +
    // `stop_ticket_tree(e1, [ed])` reject `ed`.
    locks
        .stop_ticket_tree(e2.clone(), [ed.clone()], "halt e2")
        .unwrap();
    assert_eq!(
        locks.stop_ticket_tree(e1.clone(), [e2.clone(), ed.clone()], "batch e1"),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: e1.clone(),
            ticket_id: ed.clone(),
        })
    );
    locks
        .stop_ticket_tree(e1.clone(), [e2.clone()], "seq e1->e2")
        .unwrap();
    assert_eq!(
        locks.stop_ticket_tree(e1.clone(), [ed.clone()], "seq e1->ed"),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: e1.clone(),
            ticket_id: ed.clone(),
        })
    );
    locks.resume_ticket(&e1);
    locks.resume_ticket(&e2);

    // 3. Inner nested root cannot pin an outer ancestor's untracked descendant, whereas
    //    durable outer->inner and already-owned inner->outer co-ownership remain symmetric.
    let outer = TicketId::new("t_nest_outer").unwrap();
    let inner = TicketId::new("t_nest_inner").unwrap();
    let untracked = TicketId::new("t_nest_untracked").unwrap();
    let tracked_leaf = TicketId::new("t_nest_leaf").unwrap();
    locks
        .bind_ticket_hierarchy(
            g1.project_id().clone(),
            tracked_leaf.clone(),
            vec![inner.clone(), outer.clone()],
        )
        .unwrap();

    // Outer stops untracked descendant -> inner cannot claim it via stop_ticket_tree,
    // and calling resume_ticket_tree on inner is an idempotent no-op that leaves outer's
    // stop on untracked intact.
    locks
        .stop_ticket_tree(outer.clone(), [untracked.clone()], "outer halt")
        .unwrap();
    assert_eq!(
        locks.stop_ticket_tree(inner.clone(), [untracked.clone()], "inner hijack"),
        Err(ExecutionError::InvalidTreeDescendant {
            root_ticket_id: inner.clone(),
            ticket_id: untracked.clone(),
        })
    );
    assert_eq!(
        locks.resume_ticket_tree(&inner, [untracked.clone()]),
        Ok(vec![])
    );
    assert!(locks.is_ticket_stopped(&untracked));
    locks.resume_ticket(&outer);

    // Durable tracked descendant (`tracked_leaf -> inner -> outer`) allows both outer and
    // inner to co-own it and resume independently in any order.
    locks
        .stop_ticket_tree(outer.clone(), [tracked_leaf.clone()], "outer leaf halt")
        .unwrap();
    locks
        .stop_ticket_tree(inner.clone(), [tracked_leaf.clone()], "inner leaf halt")
        .unwrap();
    let outer_resumed = locks
        .resume_ticket_tree(&outer, [tracked_leaf.clone()])
        .unwrap();
    assert_eq!(outer_resumed, vec![outer.clone()]);
    assert!(locks.is_ticket_stopped(&tracked_leaf));
    let inner_resumed = locks
        .resume_ticket_tree(&inner, [tracked_leaf.clone()])
        .unwrap();
    assert_eq!(inner_resumed, vec![inner.clone(), tracked_leaf]);
    assert!(!locks.is_ticket_stopped(&inner));

    // Inner owns untracked descendant first, then durable outer co-owns it -> both resume
    // cleanly in either order without deadlock.
    locks
        .stop_ticket_tree(inner.clone(), [untracked.clone()], "inner untracked halt")
        .unwrap();
    locks
        .stop_ticket_tree(outer.clone(), [untracked.clone()], "outer untracked halt")
        .unwrap();
    let inner_only = locks
        .resume_ticket_tree(&inner, [untracked.clone()])
        .unwrap();
    assert_eq!(inner_only, vec![inner.clone()]);
    assert!(locks.is_ticket_stopped(&untracked));
    let outer_final = locks
        .resume_ticket_tree(&outer, [untracked.clone()])
        .unwrap();
    assert_eq!(outer_final, vec![outer, untracked.clone()]);
    assert!(!locks.is_ticket_stopped(&untracked));

    // 4. 3-level durable hierarchy (`r3 -> r2 -> r1`) is call-order symmetric for untracked
    //    co-ownership and no-op `resume_ticket_tree` on intermediate roots.
    let l1 = TicketId::new("t_lvl_1").unwrap();
    let l2 = TicketId::new("t_lvl_2").unwrap();
    let l3 = TicketId::new("t_lvl_3").unwrap();
    let ld = TicketId::new("t_lvl_d").unwrap();
    locks
        .bind_ticket_hierarchy(
            g1.project_id().clone(),
            l3.clone(),
            vec![l2.clone(), l1.clone()],
        )
        .unwrap();
    locks
        .stop_ticket_tree(l3.clone(), [ld.clone()], "l3 halt")
        .unwrap();
    assert_eq!(
        locks.resume_ticket_tree(&l2, [ld.clone()]).unwrap(),
        Vec::<TicketId>::new()
    );
    locks
        .stop_ticket_tree(l1.clone(), [ld.clone()], "l1 halt")
        .unwrap();
    // No-op resume on intermediate `l2` stays `Ok(vec![])` even after `l1` co-owns `ld`.
    assert_eq!(
        locks.resume_ticket_tree(&l2, [ld.clone()]).unwrap(),
        Vec::<TicketId>::new()
    );
    // Stopping intermediate `l2` after `l3` and `l1` succeeds symmetrically.
    locks
        .stop_ticket_tree(l2.clone(), [ld.clone()], "l2 halt")
        .unwrap();
    // Resuming in non-monotonic order (`l3`, then `l2`, then `l1`) succeeds cleanly.
    assert_eq!(
        locks.resume_ticket_tree(&l3, [ld.clone()]).unwrap(),
        vec![l3]
    );
    assert!(locks.is_ticket_stopped(&ld));
    assert_eq!(
        locks.resume_ticket_tree(&l2, [ld.clone()]).unwrap(),
        vec![l2]
    );
    assert!(locks.is_ticket_stopped(&ld));
    assert_eq!(
        locks.resume_ticket_tree(&l1, [ld.clone()]).unwrap(),
        vec![l1, ld.clone()]
    );
    assert!(!locks.is_ticket_stopped(&ld));
}

#[test]
fn resume_ticket_tree_retry_is_idempotent_while_outer_root_still_coowns_untracked() {
    let fx = TestFixture::new();
    let g1 = fx.project("proj_retry");
    let outer = fx.subtask(&g1, "t_outer");
    let inner = outer
        .narrow_child(TicketId::new("t_inner").unwrap(), outer.scope().clone())
        .unwrap();
    let sibling = fx.subtask(&g1, "t_sibling");
    let untracked = TicketId::new("t_untracked_leaf").unwrap();
    let mut locks = ExecutionLocks::new();

    locks
        .bind_ticket_hierarchy(
            g1.project_id().clone(),
            inner.ticket_id().clone(),
            vec![outer.ticket_id().clone()],
        )
        .unwrap();
    locks
        .bind_ticket_to_project(sibling.ticket_id().clone(), g1.project_id().clone())
        .unwrap();

    locks
        .stop_ticket_tree(inner.ticket_id().clone(), [untracked.clone()], "inner stop")
        .unwrap();
    locks
        .stop_ticket_tree(outer.ticket_id().clone(), [untracked.clone()], "outer stop")
        .unwrap();

    // First resume of inner clears inner's own stop while outer still holds untracked.
    let first = locks
        .resume_ticket_tree(inner.ticket_id(), [untracked.clone()])
        .expect("first resume succeeds");
    assert_eq!(first, vec![inner.ticket_id().clone()]);
    assert!(locks.is_ticket_stopped(&untracked));

    // Retrying resume_ticket_tree(&inner, [untracked]) while outer still co-owns untracked
    // must be idempotent and return Ok(vec![]).
    let second = locks
        .resume_ticket_tree(inner.ticket_id(), [untracked.clone()])
        .expect("retry resume must be idempotent");
    assert!(second.is_empty());
    assert!(locks.is_ticket_stopped(&untracked));

    // Unrelated sibling root must still be rejected fail-closed.
    let sibling_err = locks
        .resume_ticket_tree(sibling.ticket_id(), [untracked])
        .expect_err("sibling cannot reference outer-owned untracked descendant");
    assert!(matches!(
        sibling_err,
        ExecutionError::InvalidTreeDescendant { .. }
    ));
}

#[test]
fn validate_binding_against_stopped_trees_rejects_terminal_element_omitting_root() {
    let fx = TestFixture::new();
    let g1 = fx.project("proj_term");
    let root = fx.subtask(&g1, "t_root");
    let untracked_desc = TicketId::new("t_untracked_desc").unwrap();
    let child = TicketId::new("t_child_of_desc").unwrap();
    let mut locks = ExecutionLocks::new();

    locks
        .bind_ticket_to_project(root.ticket_id().clone(), g1.project_id().clone())
        .unwrap();
    locks
        .stop_ticket_tree(
            root.ticket_id().clone(),
            [untracked_desc.clone()],
            "stop root tree",
        )
        .unwrap();

    // Single-element bind_ticket_to_project still succeeds for the same project.
    locks
        .bind_ticket_to_project(untracked_desc.clone(), g1.project_id().clone())
        .expect("bind_ticket_to_project on stopped descendant should succeed");

    // Multi-element hierarchy asserting untracked_desc as terminal root (omitting `root`) must fail.
    let err = locks
        .bind_ticket_hierarchy(
            g1.project_id().clone(),
            child.clone(),
            vec![untracked_desc.clone()],
        )
        .expect_err("terminal element in stopped_ticket_trees must include root in chain");
    assert_eq!(
        err,
        ExecutionError::InvalidTreeDescendant {
            root_ticket_id: root.ticket_id().clone(),
            ticket_id: untracked_desc.clone(),
        }
    );

    // Including `root` at the top of the chain succeeds.
    locks
        .bind_ticket_hierarchy(
            g1.project_id().clone(),
            child,
            vec![untracked_desc, root.ticket_id().clone()],
        )
        .expect("complete chain including root should succeed");
}

#[test]
fn collect_tracked_descendants_traverses_stopped_ticket_trees_edges() {
    let fx = TestFixture::new();
    let g1 = fx.project("proj_collect");
    let outer = fx.subtask(&g1, "t_outer");
    let inner = outer
        .narrow_child(TicketId::new("t_inner").unwrap(), outer.scope().clone())
        .unwrap();
    let untracked = TicketId::new("t_untracked").unwrap();
    let mut locks = ExecutionLocks::new();

    locks
        .bind_ticket_hierarchy(
            g1.project_id().clone(),
            inner.ticket_id().clone(),
            vec![outer.ticket_id().clone()],
        )
        .unwrap();
    locks
        .stop_ticket_tree(inner.ticket_id().clone(), [untracked.clone()], "inner stop")
        .unwrap();

    let collected = locks.collect_tracked_descendants(BTreeSet::from([outer.ticket_id().clone()]));
    assert!(collected.contains(outer.ticket_id()));
    assert!(collected.contains(inner.ticket_id()));
    assert!(collected.contains(&untracked));
}
