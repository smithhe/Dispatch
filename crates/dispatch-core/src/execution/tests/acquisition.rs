use crate::domain::{RuntimeKind, TerminalOutcome};
use crate::ids::{AgentId, ExecutionId, OrgId, ProductId, ProjectId, TeamId, TicketId};
use crate::org::{Agent, Organization, Team};
use crate::policy::{ProductPolicy, ProjectScope, SubtaskScope};

use super::super::error::ExecutionError;
use super::super::locks::ExecutionLocks;
use super::fixture::TestFixture;

#[test]
fn enforces_single_slot_per_agent_and_ticket_while_allowing_concurrent_agents_on_same_host() {
    let fx = TestFixture::new();
    let g1 = fx.project("g1");
    let t1 = fx.subtask(&g1, "t1");
    let t2 = fx.subtask(&g1, "t2");
    let t3 = fx.subtask(&g1, "t3");

    let mut locks = ExecutionLocks::new();
    locks
        .acquire_slot_verified(
            ExecutionId::new("run_1").unwrap(),
            &t1,
            &AgentId::new("antigravity_a").unwrap(),
            &fx.roster,
        )
        .expect("first run acquires agent + ticket slots");

    // Same agent cannot acquire a second concurrent slot.
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_2").unwrap(),
            &t2,
            &AgentId::new("antigravity_a").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::AgentSlotOccupied {
            agent_id: AgentId::new("antigravity_a").unwrap(),
            held_by: ExecutionId::new("run_1").unwrap(),
        })
    );

    // Same ticket cannot be dispatched onto a different agent while `run_1` holds it.
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_dup_ticket").unwrap(),
            &t1,
            &AgentId::new("codex_1").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::TicketSlotOccupied {
            ticket_id: TicketId::new("t1").unwrap(),
            held_by: ExecutionId::new("run_1").unwrap(),
        })
    );

    // Distinct agent bound to the same optional HostId can run concurrently on another ticket.
    locks
        .acquire_slot_verified(
            ExecutionId::new("run_3").unwrap(),
            &t2,
            &AgentId::new("antigravity_b").unwrap(),
            &fx.roster,
        )
        .expect("distinct agent on same host runs concurrently");

    // Agent without a host binding also proceeds concurrently.
    locks
        .acquire_slot_verified(
            ExecutionId::new("run_4").unwrap(),
            &t3,
            &AgentId::new("codex_1").unwrap(),
            &fx.roster,
        )
        .expect("independent agent runs concurrently");

    // Finishing `run_1` as Failed releases agent and ticket locks.
    locks
        .finish(&ExecutionId::new("run_1").unwrap(), TerminalOutcome::Failed)
        .expect("failed releases lock");
    assert!(!locks.is_agent_locked(&AgentId::new("antigravity_a").unwrap()));
    assert!(!locks.is_ticket_locked(&TicketId::new("t1").unwrap()));

    // Now `antigravity_a` can acquire a fresh execution on `t1`.
    locks
        .acquire_slot_verified(
            ExecutionId::new("run_5").unwrap(),
            &t1,
            &AgentId::new("antigravity_a").unwrap(),
            &fx.roster,
        )
        .expect("agent and ticket now available");
}

#[test]
fn acquire_slot_verified_is_side_effect_free_on_errors_and_blocks_cross_org_dispatch() {
    let mut fx = TestFixture::new();
    let org_2 = OrgId::new("org_2").unwrap();
    let team_2 = TeamId::new("team_2").unwrap();
    fx.roster
        .register_organization(Organization::new(org_2.clone(), "Beta", "beta").unwrap())
        .unwrap();
    fx.roster
        .register_team(Team::new(team_2.clone(), org_2.clone(), "Beta Team", "BETA").unwrap())
        .unwrap();
    let foreign_agent = AgentId::new("agent_org2").unwrap();
    fx.roster
        .register_agent(
            Agent::new(
                foreign_agent.clone(),
                org_2.clone(),
                team_2,
                "Foreign Agent",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .unwrap();

    let g1 = fx.project("proj_side_effect");
    let parent = fx.subtask(&g1, "t_se_parent");
    let child = parent
        .narrow_child(
            TicketId::new("t_se_child").unwrap(),
            fx.product.scope.clone(),
        )
        .unwrap();

    let mut locks = ExecutionLocks::new();
    let live_record = locks
        .acquire_slot_verified(
            ExecutionId::new("run_live").unwrap(),
            &fx.subtask(&g1, "t_busy"),
            &AgentId::new("antigravity_a").unwrap(),
            &fx.roster,
        )
        .unwrap();
    assert_eq!(live_record.org_id(), &OrgId::new("org_1").unwrap());

    // 1. Cross-org dispatch is rejected without mutating ExecutionLocks.
    let snap = locks.clone();
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_cross_org").unwrap(),
            &child,
            &foreign_agent,
            &fx.roster,
        ),
        Err(ExecutionError::CrossOrgDispatch {
            agent_id: foreign_agent.clone(),
            agent_org_id: org_2.clone(),
            ticket_id: TicketId::new("t_se_child").unwrap(),
            subtask_org_id: OrgId::new("org_1").unwrap(),
        })
    );
    assert_eq!(locks, snap);

    // 1b. Multi-org collision protection: an org_2 subtask + org_2 agent cannot reuse
    //     org_1's bound project_id or ticket_id (directly or as an ancestor).
    let org2_project = ProductPolicy::new(
        org_2.clone(),
        ProductId::new("proj_org2").unwrap(),
        fx.product.scope.clone(),
    );
    let org2_same_project = ProjectScope::derive(
        g1.project_id().clone(),
        &org2_project,
        org2_project.scope.clone(),
    )
    .unwrap();
    let org2_project_collision = SubtaskScope::derive(
        TicketId::new("t_org2_new").unwrap(),
        &org2_same_project,
        org2_project.scope.clone(),
    )
    .unwrap();
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_project_org_collision").unwrap(),
            &org2_project_collision,
            &foreign_agent,
            &fx.roster,
        ),
        Err(ExecutionError::ProjectOrgMismatch {
            project_id: g1.project_id().clone(),
            expected_org_id: OrgId::new("org_1").unwrap(),
            actual_org_id: org_2.clone(),
        })
    );
    assert_eq!(locks, snap);

    let org2_distinct_project = ProjectScope::derive(
        ProjectId::new("project_org2").unwrap(),
        &org2_project,
        org2_project.scope.clone(),
    )
    .unwrap();
    let org2_ticket_collision = SubtaskScope::derive(
        TicketId::new("t_busy").unwrap(),
        &org2_distinct_project,
        org2_project.scope.clone(),
    )
    .unwrap();
    let org2_ancestor_collision = org2_ticket_collision
        .narrow_child(
            TicketId::new("t_org2_child").unwrap(),
            org2_project.scope.clone(),
        )
        .unwrap();
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_ticket_org_collision").unwrap(),
            &org2_ancestor_collision,
            &foreign_agent,
            &fx.roster,
        ),
        Err(ExecutionError::TicketOrgMismatch {
            ticket_id: TicketId::new("t_busy").unwrap(),
            expected_org_id: OrgId::new("org_1").unwrap(),
            actual_org_id: org_2.clone(),
        })
    );
    assert_eq!(locks, snap);

    // 1c. Pre-bound ticket (`bind_ticket_to_project` before any dispatch populates `project_orgs`)
    //     still resolves its org through `project_orgs` once another ticket in that project runs,
    //     surfacing `TicketOrgMismatch` instead of `TicketProjectMismatch` on cross-org collision.
    let mut order_locks = ExecutionLocks::new();
    let g_pre = fx.project("proj_prebound");
    let t_pre = TicketId::new("t_prebound").unwrap();
    order_locks
        .bind_ticket_to_project(t_pre.clone(), g_pre.project_id().clone())
        .unwrap();
    order_locks
        .acquire_slot_verified(
            ExecutionId::new("run_prebound_sibling").unwrap(),
            &fx.subtask(&g_pre, "t_prebound_sibling"),
            &AgentId::new("agent_1").unwrap(),
            &fx.roster,
        )
        .unwrap();
    let org2_pre_collision = SubtaskScope::derive(
        t_pre.clone(),
        &org2_distinct_project,
        org2_project.scope.clone(),
    )
    .unwrap();
    assert_eq!(
        order_locks.acquire_slot_verified(
            ExecutionId::new("run_prebound_org2").unwrap(),
            &org2_pre_collision,
            &foreign_agent,
            &fx.roster,
        ),
        Err(ExecutionError::TicketOrgMismatch {
            ticket_id: t_pre.clone(),
            expected_org_id: OrgId::new("org_1").unwrap(),
            actual_org_id: org_2,
        })
    );
    // Repeating `bind_ticket_to_project` idempotently backfills `ticket_orgs`.
    order_locks
        .bind_ticket_to_project(t_pre.clone(), g_pre.project_id().clone())
        .unwrap();
    assert_eq!(
        order_locks.ticket_orgs.get(&t_pre),
        Some(&OrgId::new("org_1").unwrap())
    );

    // 2. Agent slot occupied leaves new ticket's `ticket_projects` and `ticket_parents` untouched.
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_agent_busy").unwrap(),
            &child,
            &AgentId::new("antigravity_a").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::AgentSlotOccupied {
            agent_id: AgentId::new("antigravity_a").unwrap(),
            held_by: ExecutionId::new("run_live").unwrap(),
        })
    );
    assert_eq!(locks, snap);

    // 3. Project stopped leaves new ticket's `ticket_projects` and `ticket_parents` untouched.
    locks
        .stop_project(g1.project_id().clone(), "halt project for test")
        .unwrap();
    let snap_stopped = locks.clone();
    assert_eq!(
        locks.acquire_slot_verified(
            ExecutionId::new("run_project_stopped").unwrap(),
            &child,
            &AgentId::new("codex_1").unwrap(),
            &fx.roster,
        ),
        Err(ExecutionError::ProjectStopped(g1.project_id().clone()))
    );
    assert_eq!(locks, snap_stopped);
    assert!(
        !locks
            .ticket_projects
            .contains_key(&TicketId::new("t_se_child").unwrap())
    );
    assert!(
        !locks
            .ticket_parents
            .contains_key(&TicketId::new("t_se_child").unwrap())
    );
}
