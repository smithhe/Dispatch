use std::collections::{BTreeMap, BTreeSet};

use dispatch_core::{
    ActionType, Agent, AgentId, AgentStatus, CredentialId, EnvironmentTier, ExecutionError,
    ExecutionId, ExecutionLocks, ExecutionOutcome, GitCommitSha, GoalId, GoalScope, HostId, OrgId,
    OrgRoster, Organization, PolicyError, PolicyScope, ProjectId, ProjectPolicy, PullRequestRef,
    RepoIdentifier, ReviewGate, ReviewGateDecision, ReviewGateError, ReviewId, ReviewPolicy,
    ReviewRecord, ReviewVerdict, RosterError, RuntimeKind, ScopeCheck, StopScope, SubtaskScope,
    TargetEnvironment, Team, TeamId, TerminalOutcome, TicketId,
};
use proptest::prelude::*;
use proptest::test_runner::Config as ProptestConfig;

fn fast_config(cases: u32) -> ProptestConfig {
    ProptestConfig {
        cases,
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

fn stop_rank(stop: Option<StopScope>) -> u8 {
    match stop {
        None => 0,
        Some(StopScope::Ticket) => 1,
        Some(StopScope::Goal) => 2,
    }
}

fn action_set_from_mask(mask: u16) -> BTreeSet<ActionType> {
    ActionType::ALL
        .iter()
        .enumerate()
        .filter_map(|(idx, &action)| ((mask & (1u16 << idx)) != 0).then_some(action))
        .collect()
}

fn repo_set_from_mask(mask: u8) -> BTreeSet<RepoIdentifier> {
    const REPOS: [&str; 4] = ["acme/core", "acme/web", "acme/infra", "acme/docs"];
    REPOS
        .iter()
        .enumerate()
        .filter(|&(idx, _)| (mask & (1u8 << idx)) != 0)
        .map(|(_, raw)| RepoIdentifier::parse(raw).unwrap())
        .collect()
}

fn tier_from_u8(v: u8) -> EnvironmentTier {
    match v % 3 {
        0 => EnvironmentTier::Development,
        1 => EnvironmentTier::Staging,
        _ => EnvironmentTier::Production,
    }
}

fn env_set_from_slots(slots: [u8; 4]) -> BTreeSet<TargetEnvironment> {
    const NAMES: [&str; 4] = ["local", "staging", "canary", "prod"];
    slots
        .iter()
        .enumerate()
        .filter_map(|(idx, &code)| match code % 4 {
            0 => None,
            1 => Some(TargetEnvironment::new(NAMES[idx], EnvironmentTier::Development).unwrap()),
            2 => Some(TargetEnvironment::new(NAMES[idx], EnvironmentTier::Staging).unwrap()),
            _ => Some(TargetEnvironment::new(NAMES[idx], EnvironmentTier::Production).unwrap()),
        })
        .collect()
}

fn arb_policy_scope() -> impl Strategy<Value = PolicyScope> {
    (
        0u8..16u8,
        prop::array::uniform4(0u8..4u8),
        0u16..(1u16 << 11),
    )
        .prop_map(|(repo_mask, env_slots, action_mask)| {
            PolicyScope::new(
                repo_set_from_mask(repo_mask),
                env_set_from_slots(env_slots),
                action_set_from_mask(action_mask),
            )
            .expect("unique environment names produce valid PolicyScope")
        })
}

fn arb_terminal() -> impl Strategy<Value = TerminalOutcome> {
    prop_oneof![
        Just(TerminalOutcome::Completed),
        Just(TerminalOutcome::Failed),
        Just(TerminalOutcome::Cancelled),
    ]
}

fn arb_stop_scope() -> impl Strategy<Value = StopScope> {
    prop_oneof![Just(StopScope::Ticket), Just(StopScope::Goal)]
}

#[derive(Debug, Clone)]
enum ExecOp {
    Acquire {
        agent_idx: usize,
        ticket_idx: usize,
        cross_org: bool,
        reuse_exec_id: bool,
    },
    RequestCancel {
        exec_idx: usize,
        scope: StopScope,
    },
    MarkUnknownHold {
        exec_idx: usize,
    },
    Finish {
        exec_idx: usize,
        terminal: TerminalOutcome,
    },
    ReconcileHold {
        exec_idx: usize,
        terminal: TerminalOutcome,
    },
    StopGoal {
        goal_idx: usize,
    },
    ResumeGoal {
        goal_idx: usize,
    },
    StopTicket {
        ticket_idx: usize,
    },
    ResumeTicket {
        ticket_idx: usize,
    },
}

fn arb_exec_op() -> impl Strategy<Value = ExecOp> {
    prop_oneof![
        4 => (0usize..4, 0usize..4, prop::bool::weighted(0.15), prop::bool::weighted(0.1)).prop_map(
            |(agent_idx, ticket_idx, cross_org, reuse_exec_id)| ExecOp::Acquire {
                agent_idx,
                ticket_idx,
                cross_org,
                reuse_exec_id,
            }
        ),
        2 => (0usize..8, arb_stop_scope()).prop_map(|(exec_idx, scope)| ExecOp::RequestCancel {
            exec_idx,
            scope,
        }),
        2 => (0usize..8).prop_map(|exec_idx| ExecOp::MarkUnknownHold { exec_idx }),
        2 => (0usize..8, arb_terminal()).prop_map(|(exec_idx, terminal)| ExecOp::Finish {
            exec_idx,
            terminal,
        }),
        2 => (0usize..8, arb_terminal()).prop_map(|(exec_idx, terminal)| ExecOp::ReconcileHold {
            exec_idx,
            terminal,
        }),
        1 => (0usize..2).prop_map(|goal_idx| ExecOp::StopGoal { goal_idx }),
        1 => (0usize..2).prop_map(|goal_idx| ExecOp::ResumeGoal { goal_idx }),
        1 => (0usize..4).prop_map(|ticket_idx| ExecOp::StopTicket { ticket_idx }),
        1 => (0usize..4).prop_map(|ticket_idx| ExecOp::ResumeTicket { ticket_idx }),
    ]
}

struct ExecutionFixture {
    roster: OrgRoster,
    agents: Vec<AgentId>,
    goals: Vec<GoalId>,
    tickets: Vec<TicketId>,
    subtasks: Vec<SubtaskScope>,
    foreign_subtask: SubtaskScope,
    shared_host: HostId,
}

fn build_execution_fixture() -> ExecutionFixture {
    let mut roster = OrgRoster::new();
    let org_a = OrgId::new("org_alpha").unwrap();
    let org_b = OrgId::new("org_beta").unwrap();
    let team_a = TeamId::new("team_alpha").unwrap();
    let team_b = TeamId::new("team_beta").unwrap();
    roster
        .register_organization(Organization::new(org_a.clone(), "Alpha", "alpha").unwrap())
        .unwrap();
    roster
        .register_organization(Organization::new(org_b.clone(), "Beta", "beta").unwrap())
        .unwrap();
    roster
        .register_team(Team::new(team_a.clone(), org_a.clone(), "Alpha Core", "AC").unwrap())
        .unwrap();
    roster
        .register_team(Team::new(team_b.clone(), org_b.clone(), "Beta Core", "BC").unwrap())
        .unwrap();

    let shared_host = HostId::new("host_shared").unwrap();
    let hermes_a = AgentId::new("hermes_a").unwrap();
    let hermes_b = AgentId::new("hermes_b").unwrap();
    let codex_1 = AgentId::new("codex_1").unwrap();
    let codex_2 = AgentId::new("codex_2").unwrap();

    roster
        .register_agent(
            Agent::new_with_host(
                hermes_a.clone(),
                org_a.clone(),
                team_a.clone(),
                "Hermes A",
                "worker",
                RuntimeKind::Hermes,
                shared_host.clone(),
            )
            .unwrap(),
        )
        .unwrap();
    roster
        .register_agent(
            Agent::new_with_host(
                hermes_b.clone(),
                org_a.clone(),
                team_a.clone(),
                "Hermes B",
                "worker",
                RuntimeKind::Hermes,
                shared_host.clone(),
            )
            .unwrap(),
        )
        .unwrap();
    roster
        .register_agent(
            Agent::new(
                codex_1.clone(),
                org_a.clone(),
                team_a.clone(),
                "Codex 1",
                "worker",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .unwrap();
    roster
        .register_agent(
            Agent::new(
                codex_2.clone(),
                org_a.clone(),
                team_a,
                "Codex 2",
                "worker",
                RuntimeKind::CursorCloud,
            )
            .unwrap(),
        )
        .unwrap();

    let base_scope = PolicyScope::new(
        [RepoIdentifier::parse("acme/core").unwrap()],
        [TargetEnvironment::staging()],
        [ActionType::ReadRepo, ActionType::RunTests],
    )
    .unwrap();
    let proj_a = ProjectPolicy::new(org_a, ProjectId::new("proj_a").unwrap(), base_scope.clone());
    let proj_b = ProjectPolicy::new(org_b, ProjectId::new("proj_b").unwrap(), base_scope.clone());

    let goal_0 = GoalId::new("goal_0").unwrap();
    let goal_1 = GoalId::new("goal_1").unwrap();
    let gs_0 = GoalScope::derive(goal_0.clone(), &proj_a, base_scope.clone()).unwrap();
    let gs_1 = GoalScope::derive(goal_1.clone(), &proj_a, base_scope.clone()).unwrap();
    let gs_foreign = GoalScope::derive(
        GoalId::new("goal_foreign").unwrap(),
        &proj_b,
        base_scope.clone(),
    )
    .unwrap();

    let t0 = TicketId::new("ticket_0").unwrap();
    let t1 = TicketId::new("ticket_1").unwrap();
    let t2 = TicketId::new("ticket_2").unwrap();
    let t3 = TicketId::new("ticket_3").unwrap();

    // t1 is a child of t0 under goal_0; t2 and t3 are top-level under goal_1.
    let s0 = SubtaskScope::derive(t0.clone(), &gs_0, base_scope.clone()).unwrap();
    let s1 = s0.narrow_child(t1.clone(), base_scope.clone()).unwrap();
    let s2 = SubtaskScope::derive(t2.clone(), &gs_1, base_scope.clone()).unwrap();
    let s3 = SubtaskScope::derive(t3.clone(), &gs_1, base_scope.clone()).unwrap();
    let s_foreign = SubtaskScope::derive(
        TicketId::new("ticket_foreign").unwrap(),
        &gs_foreign,
        base_scope,
    )
    .unwrap();

    ExecutionFixture {
        roster,
        agents: vec![hermes_a, hermes_b, codex_1, codex_2],
        goals: vec![goal_0, goal_1],
        tickets: vec![t0, t1, t2, t3],
        subtasks: vec![s0, s1, s2, s3],
        foreign_subtask: s_foreign,
        shared_host,
    }
}

fn assert_execution_lock_invariants(
    locks: &ExecutionLocks,
    known_execs: &[ExecutionId],
    agents: &[AgentId],
    tickets: &[TicketId],
    shared_host: &HostId,
    max_stop_rank: &BTreeMap<ExecutionId, u8>,
) {
    let mut active_by_agent: BTreeMap<AgentId, ExecutionId> = BTreeMap::new();
    let mut active_by_ticket: BTreeMap<TicketId, ExecutionId> = BTreeMap::new();
    let mut active_by_host: BTreeMap<HostId, ExecutionId> = BTreeMap::new();

    for exec_id in known_execs {
        if let Some(rec) = locks.execution(exec_id) {
            assert!(!locks.can_auto_replay(exec_id));
            if let Some(&prev_rank) = max_stop_rank.get(exec_id) {
                assert!(
                    stop_rank(rec.stop_requested()) >= prev_rank,
                    "stop_requested regressed for {exec_id}"
                );
            }
            if rec.outcome().holds_ownership_lock() {
                assert!(
                    active_by_agent
                        .insert(rec.agent_id().clone(), exec_id.clone())
                        .is_none(),
                    "duplicate active execution for agent {}",
                    rec.agent_id()
                );
                assert!(
                    active_by_ticket
                        .insert(rec.ticket_id().clone(), exec_id.clone())
                        .is_none(),
                    "duplicate active execution for ticket {}",
                    rec.ticket_id()
                );
                if let Some(host_id) = rec.host_id() {
                    assert!(
                        active_by_host
                            .insert(host_id.clone(), exec_id.clone())
                            .is_none(),
                        "duplicate active execution on shared host {host_id}"
                    );
                }
            }
        }
    }

    for agent_id in agents {
        assert_eq!(
            locks.active_execution_for_agent(agent_id),
            active_by_agent.get(agent_id)
        );
    }
    for ticket_id in tickets {
        assert_eq!(
            locks.active_execution_for_ticket(ticket_id),
            active_by_ticket.get(ticket_id)
        );
    }
    assert_eq!(
        locks.active_execution_for_host(shared_host),
        active_by_host.get(shared_host)
    );
}

proptest! {
    #![proptest_config(fast_config(96))]

    #[test]
    fn proptest_execution_locks_state_machine(ops in prop::collection::vec(arb_exec_op(), 1..40)) {
        let ExecutionFixture {
            roster,
            agents,
            goals,
            tickets,
            subtasks,
            foreign_subtask,
            shared_host,
        } = build_execution_fixture();
        let mut locks = ExecutionLocks::new();
        let mut known_execs: Vec<ExecutionId> = Vec::new();
        let mut max_stop_rank: BTreeMap<ExecutionId, u8> = BTreeMap::new();
        let mut next_exec_num: u64 = 1;

        for op in ops {
            let before = locks.clone();
            match op {
                ExecOp::Acquire {
                    agent_idx,
                    ticket_idx,
                    cross_org,
                    reuse_exec_id,
                } => {
                    let exec_id = if reuse_exec_id && !known_execs.is_empty() {
                        known_execs[0].clone()
                    } else {
                        let id = ExecutionId::new(format!("exec_{next_exec_num}")).unwrap();
                        next_exec_num += 1;
                        id
                    };
                    let agent_id = &agents[agent_idx];
                    let subtask = if cross_org {
                        &foreign_subtask
                    } else {
                        &subtasks[ticket_idx]
                    };

                    let res = locks.acquire_slot_verified(exec_id.clone(), subtask, agent_id, &roster);
                    match res {
                        Ok(rec) => {
                            prop_assert!(!cross_org);
                            prop_assert_eq!(rec.outcome(), ExecutionOutcome::Running);
                            prop_assert_eq!(rec.stop_requested(), None);
                            prop_assert!(!before.is_goal_stopped(subtask.goal_id()));
                            prop_assert!(!before.is_ticket_stopped(subtask.ticket_id()));
                            prop_assert!(!before.is_agent_locked(agent_id));
                            prop_assert!(!before.is_ticket_locked(subtask.ticket_id()));
                            if let Some(host_id) = roster.agent(agent_id).unwrap().host_id() {
                                prop_assert!(!before.is_host_locked(host_id));
                            }
                            let id = rec.execution_id().clone();
                            known_execs.push(id.clone());
                            max_stop_rank.insert(id, 0);
                        }
                        Err(err) => {
                            // Every rejected acquire must be strictly side-effect-free.
                            prop_assert_eq!(&locks, &before);
                            if cross_org {
                                prop_assert!(
                                    matches!(err, ExecutionError::CrossOrgDispatch { .. }),
                                    "expected CrossOrgDispatch, got {err:?}"
                                );
                            }
                        }
                    }
                }
                ExecOp::RequestCancel { exec_idx, scope } => {
                    let exec_id = if known_execs.is_empty() {
                        ExecutionId::new("exec_missing").unwrap()
                    } else {
                        known_execs[exec_idx % known_execs.len()].clone()
                    };
                    let prev_outcome = before.execution(&exec_id).map(|r| r.outcome());
                    let prev_stop = before.execution(&exec_id).and_then(|r| r.stop_requested());

                    match locks.request_cancel(&exec_id, scope) {
                        Ok(new_outcome) => {
                            let rec = locks.execution(&exec_id).unwrap();
                            prop_assert_eq!(rec.outcome(), new_outcome);
                            prop_assert!(rec.outcome().holds_ownership_lock());
                            prop_assert!(stop_rank(rec.stop_requested()) >= stop_rank(prev_stop));
                            prop_assert!(rec.stop_requested().is_some());
                            if prev_outcome == Some(ExecutionOutcome::UnknownHold) {
                                prop_assert_eq!(new_outcome, ExecutionOutcome::UnknownHold);
                            } else {
                                prop_assert_eq!(new_outcome, ExecutionOutcome::Cancelling);
                            }
                            let rank = stop_rank(rec.stop_requested());
                            let entry = max_stop_rank.entry(exec_id).or_insert(0);
                            prop_assert!(rank >= *entry);
                            *entry = (*entry).max(rank);
                        }
                        Err(_) => {
                            prop_assert_eq!(&locks, &before);
                        }
                    }
                }
                ExecOp::MarkUnknownHold { exec_idx } => {
                    let exec_id = if known_execs.is_empty() {
                        ExecutionId::new("exec_missing").unwrap()
                    } else {
                        known_execs[exec_idx % known_execs.len()].clone()
                    };
                    let prev_stop = before.execution(&exec_id).and_then(|r| r.stop_requested());
                    match locks.mark_unknown_hold(&exec_id, "transport lost") {
                        Ok(()) => {
                            let rec = locks.execution(&exec_id).unwrap();
                            prop_assert_eq!(rec.outcome(), ExecutionOutcome::UnknownHold);
                            prop_assert_eq!(rec.stop_requested(), prev_stop);
                            prop_assert!(locks.is_agent_locked(rec.agent_id()));
                            prop_assert!(locks.is_ticket_locked(rec.ticket_id()));
                            if let Some(host_id) = rec.host_id() {
                                prop_assert!(locks.is_host_locked(host_id));
                            }
                        }
                        Err(_) => {
                            prop_assert_eq!(&locks, &before);
                        }
                    }
                }
                ExecOp::Finish { exec_idx, terminal } => {
                    let exec_id = if known_execs.is_empty() {
                        ExecutionId::new("exec_missing").unwrap()
                    } else {
                        known_execs[exec_idx % known_execs.len()].clone()
                    };
                    let prev_outcome = before.execution(&exec_id).map(|r| r.outcome());
                    match locks.finish(&exec_id, terminal) {
                        Ok(()) => {
                            prop_assert!(matches!(
                                prev_outcome,
                                Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling)
                            ));
                            let rec = locks.execution(&exec_id).unwrap();
                            prop_assert_eq!(rec.outcome(), ExecutionOutcome::from(terminal));
                            prop_assert_ne!(locks.active_execution_for_agent(rec.agent_id()), Some(&exec_id));
                            prop_assert_ne!(locks.active_execution_for_ticket(rec.ticket_id()), Some(&exec_id));
                            if let Some(host_id) = rec.host_id() {
                                prop_assert_ne!(locks.active_execution_for_host(host_id), Some(&exec_id));
                            }
                        }
                        Err(err) => {
                            prop_assert_eq!(&locks, &before);
                            if prev_outcome == Some(ExecutionOutcome::UnknownHold) {
                                prop_assert_eq!(err, ExecutionError::RequiresExplicitReconciliation(exec_id));
                            }
                        }
                    }
                }
                ExecOp::ReconcileHold { exec_idx, terminal } => {
                    let exec_id = if known_execs.is_empty() {
                        ExecutionId::new("exec_missing").unwrap()
                    } else {
                        known_execs[exec_idx % known_execs.len()].clone()
                    };
                    let prev_outcome = before.execution(&exec_id).map(|r| r.outcome());
                    match locks.reconcile_hold(&exec_id, terminal, "operator verified remote state") {
                        Ok(()) => {
                            prop_assert_eq!(prev_outcome, Some(ExecutionOutcome::UnknownHold));
                            let rec = locks.execution(&exec_id).unwrap();
                            prop_assert_eq!(rec.outcome(), ExecutionOutcome::from(terminal));
                            prop_assert_ne!(locks.active_execution_for_agent(rec.agent_id()), Some(&exec_id));
                            prop_assert_ne!(locks.active_execution_for_ticket(rec.ticket_id()), Some(&exec_id));
                            if let Some(host_id) = rec.host_id() {
                                prop_assert_ne!(locks.active_execution_for_host(host_id), Some(&exec_id));
                            }
                        }
                        Err(_) => {
                            prop_assert_eq!(&locks, &before);
                        }
                    }
                }
                ExecOp::StopGoal { goal_idx } => {
                    let goal_id = goals[goal_idx].clone();
                    let report = locks.stop_goal(goal_id.clone(), "operator stop").unwrap();
                    prop_assert!(locks.is_goal_stopped(&goal_id));
                    for id in report.transitioned_to_cancelling.iter().chain(&report.already_cancelling).chain(&report.held_in_unknown) {
                        let rec = locks.execution(id).unwrap();
                        prop_assert_eq!(rec.stop_requested(), Some(StopScope::Goal));
                        let rank = stop_rank(rec.stop_requested());
                        let entry = max_stop_rank.entry(id.clone()).or_insert(0);
                        prop_assert!(rank >= *entry);
                        *entry = (*entry).max(rank);
                    }
                }
                ExecOp::ResumeGoal { goal_idx } => {
                    let goal_id = &goals[goal_idx];
                    locks.resume_goal(goal_id);
                    prop_assert!(!locks.is_goal_stopped(goal_id));
                    // Resuming never releases held locks.
                    for agent_id in &agents {
                        prop_assert_eq!(
                            locks.active_execution_for_agent(agent_id),
                            before.active_execution_for_agent(agent_id)
                        );
                    }
                }
                ExecOp::StopTicket { ticket_idx } => {
                    let ticket_id = tickets[ticket_idx].clone();
                    let report = locks.stop_ticket(ticket_id.clone(), "ticket stop").unwrap();
                    prop_assert!(locks.is_ticket_stopped(&ticket_id));
                    for id in report.transitioned_to_cancelling.iter().chain(&report.already_cancelling).chain(&report.held_in_unknown) {
                        let rec = locks.execution(id).unwrap();
                        prop_assert!(rec.stop_requested().is_some());
                        let rank = stop_rank(rec.stop_requested());
                        let entry = max_stop_rank.entry(id.clone()).or_insert(0);
                        prop_assert!(rank >= *entry);
                        *entry = (*entry).max(rank);
                    }
                }
                ExecOp::ResumeTicket { ticket_idx } => {
                    let ticket_id = &tickets[ticket_idx];
                    locks.resume_ticket(ticket_id);
                    for agent_id in &agents {
                        prop_assert_eq!(
                            locks.active_execution_for_agent(agent_id),
                            before.active_execution_for_agent(agent_id)
                        );
                    }
                }
            }

            assert_execution_lock_invariants(
                &locks,
                &known_execs,
                &agents,
                &tickets,
                &shared_host,
                &max_stop_rank,
            );
        }
    }

    #[test]
    fn proptest_policy_scope_narrowing_tier_org_and_serde(
        proj_scope in arb_policy_scope(),
        goal_req in arb_policy_scope(),
        sub_req in arb_policy_scope(),
        child_req in arb_policy_scope(),
        probe_action_idx in 0usize..11,
        probe_tier_a in 0u8..3,
        probe_tier_b in 0u8..3,
    ) {
        let org_a = OrgId::new("org_alpha").unwrap();
        let org_b = OrgId::new("org_beta").unwrap();
        let proj_id = ProjectId::new("proj_1").unwrap();
        let project = ProjectPolicy::new(org_a.clone(), proj_id.clone(), proj_scope.clone());
        let other_org_project = ProjectPolicy::new(org_b.clone(), proj_id, proj_scope.clone());

        // Intersection (clamping) is always a valid subset of both operands.
        let clamped_goal = proj_scope.intersect(&goal_req);
        prop_assert!(clamped_goal.is_subset_of(&proj_scope));
        prop_assert!(clamped_goal.is_subset_of(&goal_req));
        prop_assert!(clamped_goal.validate_narrowing(&proj_scope).is_ok());

        // Direct narrowing check agrees with is_subset_of and reports exact unauthorized items.
        match goal_req.validate_narrowing(&proj_scope) {
            Ok(()) => prop_assert!(goal_req.is_subset_of(&proj_scope)),
            Err(PolicyError::ScopeWidened {
                unauthorized_repositories,
                unauthorized_environments,
                unauthorized_actions,
            }) => {
                prop_assert!(!goal_req.is_subset_of(&proj_scope));
                prop_assert_eq!(
                    unauthorized_repositories,
                    goal_req.repositories().difference(proj_scope.repositories()).cloned().collect()
                );
                prop_assert_eq!(
                    unauthorized_environments,
                    goal_req.environments().difference(proj_scope.environments()).cloned().collect()
                );
                prop_assert_eq!(
                    unauthorized_actions,
                    goal_req.actions().difference(proj_scope.actions()).copied().collect()
                );
            }
            Err(other) => prop_assert!(false, "unexpected error: {other:?}"),
        }

        // Valid multi-level derivation preserves org_id, narrowing transitivity, and serde round-trip.
        let goal = GoalScope::derive(GoalId::new("goal_1").unwrap(), &project, clamped_goal).unwrap();
        let clamped_sub = goal.scope().intersect(&sub_req);
        let parent = SubtaskScope::derive(TicketId::new("t_parent").unwrap(), &goal, clamped_sub).unwrap();
        let clamped_child = parent.scope().intersect(&child_req);
        let child = parent.narrow_child(TicketId::new("t_child").unwrap(), clamped_child).unwrap();

        prop_assert_eq!(goal.org_id(), &org_a);
        prop_assert_eq!(parent.org_id(), &org_a);
        prop_assert_eq!(child.org_id(), &org_a);
        prop_assert!(child.scope().is_subset_of(goal.scope()));
        prop_assert!(child.scope().is_subset_of(&project.scope));
        prop_assert!(goal.validate_against_project(&project).is_ok());
        prop_assert!(parent.validate_against_goal(&goal).is_ok());
        prop_assert!(child.validate_against_parent_and_goal(&parent, &goal).is_ok());
        prop_assert!(child.validate_chain(&[&parent], &goal).is_ok());

        // Cross-org validation fails closed.
        prop_assert_eq!(
            goal.validate_against_project(&other_org_project),
            Err(PolicyError::OrgMismatch {
                expected: org_b,
                actual: org_a,
            })
        );

        // Serde round-trip for ProjectPolicy, GoalScope, SubtaskScope, and PolicyScope.
        let proj_rt: ProjectPolicy = serde_json::from_str(&serde_json::to_string(&project).unwrap()).unwrap();
        prop_assert_eq!(proj_rt, project);
        let goal_rt: GoalScope = serde_json::from_str(&serde_json::to_string(&goal).unwrap()).unwrap();
        prop_assert_eq!(goal_rt, goal);
        let child_rt: SubtaskScope = serde_json::from_str(&serde_json::to_string(&child).unwrap()).unwrap();
        prop_assert_eq!(child_rt, child);

        // Conflicting EnvironmentTier for the same environment name is always rejected.
        let tier_a = tier_from_u8(probe_tier_a);
        let tier_b = tier_from_u8(probe_tier_b);
        let env_a = TargetEnvironment::new("env-check", tier_a).unwrap();
        let env_b = TargetEnvironment::new("env-check", tier_b).unwrap();
        let res = PolicyScope::new([], [env_a.clone(), env_b], []);
        if tier_a != tier_b {
            prop_assert!(
                matches!(res, Err(PolicyError::ConflictingEnvironmentTier { .. })),
                "expected ConflictingEnvironmentTier, got {res:?}"
            );
        } else {
            prop_assert!(res.is_ok());
        }

        // Action/Environment tier compatibility in PolicyScope::authorizes.
        let action = ActionType::ALL[probe_action_idx];
        let single_scope = PolicyScope::new(
            [RepoIdentifier::parse("acme/core").unwrap()],
            [env_a.clone()],
            [action],
        )
        .unwrap();
        let check = ScopeCheck {
            action,
            repository: action.requires_repository().then(|| RepoIdentifier::parse("acme/core").unwrap()),
            environment: action.requires_environment().then_some(env_a.clone()),
        };
        let auth = single_scope.authorizes(&check);
        if action.requires_environment() && !env_a.allows_action(action) {
            prop_assert_eq!(
                auth,
                Err(PolicyError::ActionEnvironmentMismatch {
                    action,
                    environment: env_a,
                })
            );
        } else {
            prop_assert!(auth.is_ok());
        }
    }

    #[test]
    fn proptest_org_roster_delegation_invariants(
        org_bits in prop::array::uniform6(0u8..2),
        team_bits in prop::array::uniform6(0u8..2),
        mgr_choices in prop::array::uniform6(0u8..8),
        status_codes in prop::array::uniform6(0u8..3),
        cred_masks in prop::array::uniform6(0u8..8),
        perm_masks in prop::array::uniform6(0u16..(1u16 << 11)),
        queries in prop::collection::vec((0usize..6, 0usize..6, 0u8..8, 0u16..(1u16 << 11)), 1..20),
    ) {
        let mut roster = OrgRoster::new();
        let orgs = [OrgId::new("org_0").unwrap(), OrgId::new("org_1").unwrap()];
        let teams = [
            [TeamId::new("t_0_0").unwrap(), TeamId::new("t_0_1").unwrap()],
            [TeamId::new("t_1_0").unwrap(), TeamId::new("t_1_1").unwrap()],
        ];
        for (i, org) in orgs.iter().enumerate() {
            roster
                .register_organization(
                    Organization::new(org.clone(), format!("Org {i}"), format!("org-{i}")).unwrap(),
                )
                .unwrap();
            for (j, team) in teams[i].iter().enumerate() {
                roster
                    .register_team(
                        Team::new(team.clone(), org.clone(), format!("Team {i}-{j}"), format!("T{i}{j}"))
                            .unwrap(),
                    )
                    .unwrap();
            }
        }

        let creds = [
            CredentialId::new("cred_0").unwrap(),
            CredentialId::new("cred_1").unwrap(),
            CredentialId::new("cred_2").unwrap(),
        ];
        let agent_ids: Vec<AgentId> = (0..6)
            .map(|i| AgentId::new(format!("agent_{i}")).unwrap())
            .collect();

        for i in 0..6 {
            let o = org_bits[i] as usize;
            let t = team_bits[i] as usize;
            let status = match status_codes[i] {
                0 => AgentStatus::Active,
                1 => AgentStatus::Paused,
                _ => AgentStatus::Disabled,
            };
            let agent_creds: BTreeSet<CredentialId> = (0..3)
                .filter(|&c| (cred_masks[i] & (1u8 << c)) != 0)
                .map(|c| creds[c].clone())
                .collect();
            let agent_perms = action_set_from_mask(perm_masks[i]);

            let mut agent = if i % 2 == 0 {
                Agent::new_with_host(
                    agent_ids[i].clone(),
                    orgs[o].clone(),
                    teams[o][t].clone(),
                    format!("Agent {i}"),
                    "worker",
                    RuntimeKind::Hermes,
                    HostId::new(format!("host_{i}")).unwrap(),
                )
                .unwrap()
            } else {
                Agent::new(
                    agent_ids[i].clone(),
                    orgs[o].clone(),
                    teams[o][t].clone(),
                    format!("Agent {i}"),
                    "worker",
                    RuntimeKind::Codex,
                )
                .unwrap()
            }
            .with_status(status)
            .with_credentials(agent_creds)
            .with_permissions(agent_perms);

            // Acyclic same-org manager selection from strictly earlier agents `0..i`.
            if i > 0 {
                let candidate = (mgr_choices[i] as usize) % (i + 1);
                if candidate < i && org_bits[candidate] == org_bits[i] {
                    agent = agent.with_manager(agent_ids[candidate].clone()).unwrap();
                }
            }
            roster.register_agent(agent).unwrap();
        }

        // Full OrgRoster serde round-trip preserves structure identically.
        let encoded = serde_json::to_string(&roster).unwrap();
        let decoded: OrgRoster = serde_json::from_str(&encoded).unwrap();
        prop_assert_eq!(&decoded, &roster);

        for (req_idx, asg_idx, req_cred_mask, req_action_mask) in queries {
            let req_id = &agent_ids[req_idx];
            let asg_id = &agent_ids[asg_idx];
            let req_creds: BTreeSet<CredentialId> = (0..3)
                .filter(|&c| (req_cred_mask & (1u8 << c)) != 0)
                .map(|c| creds[c].clone())
                .collect();
            let req_actions = action_set_from_mask(req_action_mask);

            let res = roster.authorize_delegated_dispatch(req_id, asg_id, &req_creds, &req_actions);
            let req_agent = roster.agent(req_id).unwrap();
            let asg_agent = roster.agent(asg_id).unwrap();
            let is_mgr = roster.is_manager_of(req_id, asg_id).unwrap();
            let is_upward = roster.is_manager_of(asg_id, req_id).unwrap();
            let is_same_team_peer = req_agent.team_id() == asg_agent.team_id()
                && req_agent.reports_to().is_some()
                && req_agent.reports_to() == asg_agent.reports_to();

            match res {
                Ok(()) => {
                    prop_assert_ne!(req_id, asg_id);
                    prop_assert_eq!(req_agent.org_id(), asg_agent.org_id());
                    prop_assert_eq!(req_agent.status(), AgentStatus::Active);
                    prop_assert_eq!(asg_agent.status(), AgentStatus::Active);
                    prop_assert!(!req_actions.is_empty());
                    prop_assert!(!is_upward);
                    prop_assert!(is_mgr || is_same_team_peer);

                    let can_supervise = is_mgr
                        && req_agent
                            .execution_permissions()
                            .contains(&ActionType::ManageTickets);
                    for &action in &req_actions {
                        let req_holds = req_agent.execution_permissions().contains(&action);
                        if action.is_privileged() || !can_supervise {
                            prop_assert!(req_holds);
                        }
                        prop_assert!(asg_agent.execution_permissions().contains(&action));
                    }
                    for cred in &req_creds {
                        prop_assert!(asg_agent.credential_grants().contains(cred));
                    }
                }
                Err(err) => {
                    // Verify the exact error matches a violated precondition (no false rejections).
                    match err {
                        RosterError::SelfDelegation(_) => prop_assert_eq!(req_id, asg_id),
                        RosterError::CrossOrgDelegation { .. } => {
                            prop_assert_ne!(req_agent.org_id(), asg_agent.org_id());
                        }
                        RosterError::AgentNotActive { .. } => {
                            prop_assert!(
                                req_agent.status() != AgentStatus::Active
                                    || asg_agent.status() != AgentStatus::Active
                            );
                        }
                        RosterError::EmptyDelegationActions => prop_assert!(req_actions.is_empty()),
                        RosterError::UpwardDelegation { .. } => prop_assert!(is_upward),
                        RosterError::UnauthorizedDelegation { .. } => {
                            prop_assert!(!is_mgr && !is_same_team_peer);
                        }
                        RosterError::DelegationPrivilegeEscalation { action, .. } => {
                            let can_supervise = is_mgr
                                && req_agent
                                    .execution_permissions()
                                    .contains(&ActionType::ManageTickets);
                            prop_assert!(!req_agent.execution_permissions().contains(&action));
                            prop_assert!(!can_supervise || action.is_privileged());
                        }
                        RosterError::CredentialNotGranted { credential_id, .. } => {
                            prop_assert!(!asg_agent.credential_grants().contains(&credential_id));
                        }
                        RosterError::PermissionNotGranted { action, .. } => {
                            prop_assert!(!asg_agent.execution_permissions().contains(&action));
                        }
                        other => prop_assert!(false, "unexpected roster error: {other:?}"),
                    }
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
enum ReviewOp {
    AdvanceHead {
        sha_idx: usize,
    },
    SubmitReview {
        reviewer_idx: usize,
        sha_idx: usize,
        gen_delta: i8, // -2..=1 relative to current head_generation
        verdict: ReviewVerdict,
    },
}

fn arb_review_op() -> impl Strategy<Value = ReviewOp> {
    prop_oneof![
        2 => (0usize..3).prop_map(|sha_idx| ReviewOp::AdvanceHead { sha_idx }),
        5 => (
            0usize..4, // 0 = author, 1..4 = reviewers
            0usize..3,
            -2i8..=1i8,
            prop_oneof![
                Just(ReviewVerdict::Approve),
                Just(ReviewVerdict::RequestChanges),
                Just(ReviewVerdict::Comment),
            ],
        ).prop_map(|(reviewer_idx, sha_idx, gen_delta, verdict)| ReviewOp::SubmitReview {
            reviewer_idx,
            sha_idx,
            gen_delta,
            verdict,
        }),
    ]
}

proptest! {
    #![proptest_config(fast_config(96))]

    #[test]
    fn proptest_review_gate_generations_reverts_and_serde(
        required_approvals in 1i32..=2,
        block_on_rc in any::<bool>(),
        ops in prop::collection::vec(arb_review_op(), 1..40),
    ) {
        let shas = [
            GitCommitSha::parse("a".repeat(40)).unwrap(),
            GitCommitSha::parse("b".repeat(40)).unwrap(),
            GitCommitSha::parse("c".repeat(40)).unwrap(),
        ];
        let reviewers = ["author", "Alice", "bob", "CAROL"];
        let pr = PullRequestRef::new(RepoIdentifier::parse("acme/dispatch").unwrap(), 42).unwrap();
        let policy = ReviewPolicy::new(required_approvals, block_on_rc).unwrap();
        let mut gate = ReviewGate::new(pr.clone(), "author", shas[0].clone(), policy).unwrap();

        let mut next_review_id: u64 = 1;
        let mut seq_by_reviewer: [i64; 4] = [0; 4];

        for op in ops {
            let before = gate.clone();
            match op {
                ReviewOp::AdvanceHead { sha_idx } => {
                    let target_sha = shas[sha_idx].clone();
                    let changed = gate.advance_head(target_sha.clone()).unwrap();
                    if target_sha == *before.head_sha() {
                        prop_assert!(!changed);
                        prop_assert_eq!(gate.head_generation(), before.head_generation());
                        prop_assert_eq!(gate.head_history(), before.head_history());
                    } else {
                        prop_assert!(changed);
                        prop_assert_eq!(gate.head_generation(), before.head_generation() + 1);
                        prop_assert_eq!(gate.head_sha(), &target_sha);
                        // Advancing to ANY different SHA (including reverting A -> B -> A) MUST
                        // lock the gate immediately with zero active approvals on the new generation.
                        prop_assert!(gate.active_approvers_for_head().is_empty());
                        prop_assert!(
                            matches!(gate.evaluate(), ReviewGateDecision::Locked { .. }),
                            "expected Locked after advance_head"
                        );
                    }
                }
                ReviewOp::SubmitReview {
                    reviewer_idx,
                    sha_idx,
                    gen_delta,
                    verdict,
                } => {
                    seq_by_reviewer[reviewer_idx] += 1;
                    let review_id = ReviewId::new(format!("rev_{next_review_id}")).unwrap();
                    next_review_id += 1;
                    let record = ReviewRecord::new(
                        review_id,
                        pr.clone(),
                        reviewers[reviewer_idx],
                        shas[sha_idx].clone(),
                        verdict,
                        seq_by_reviewer[reviewer_idx],
                        "proptest review",
                    )
                    .unwrap();
                    let target_gen = gate.head_generation() + i64::from(gen_delta);

                    match gate.record_review_at_generation(record, target_gen) {
                        Ok(()) => {
                            prop_assert!(target_gen >= 0 && target_gen <= before.head_generation());
                            prop_assert!(
                                !(reviewer_idx == 0 && verdict != ReviewVerdict::Comment)
                            );
                        }
                        Err(err) => {
                            // Rejected review submissions are strictly side-effect-free.
                            prop_assert_eq!(&gate, &before);
                            if target_gen < 0 {
                                prop_assert_eq!(err, ReviewGateError::InvalidHeadGeneration);
                            } else if target_gen > before.head_generation() {
                                prop_assert!(
                                    matches!(err, ReviewGateError::FutureHeadGeneration { .. }),
                                    "expected FutureHeadGeneration, got {err:?}"
                                );
                            } else if reviewer_idx == 0 && verdict != ReviewVerdict::Comment {
                                prop_assert!(
                                    matches!(err, ReviewGateError::AuthorCannotReviewOwnPr { .. }),
                                    "expected AuthorCannotReviewOwnPr, got {err:?}"
                                );
                            }
                        }
                    }
                }
            }

            // Structural invariants hold at every step.
            prop_assert_eq!(gate.head_history().len(), (gate.head_generation() + 1) as usize);
            prop_assert_eq!(gate.head_history().last(), Some(gate.head_sha()));
            prop_assert!(!gate.head_history().windows(2).any(|w| w[0] == w[1]));

            // Active approvers are deduplicated and never include the PR author.
            let active = gate.active_approvers_for_head();
            let active_set: BTreeSet<&str> = active.iter().copied().collect();
            prop_assert_eq!(active.len(), active_set.len());
            prop_assert!(!active_set.contains(gate.author()));

            // Evaluate and can_merge agree strictly, and mismatched SHA always fails closed.
            let other_sha = shas
                .iter()
                .find(|s| *s != gate.head_sha())
                .unwrap();
            let other_merge = gate.can_merge(other_sha);
            prop_assert!(
                matches!(other_merge, Err(ReviewGateError::HeadShaMismatch { .. })),
                "expected HeadShaMismatch, got {other_merge:?}"
            );
            match gate.evaluate() {
                ReviewGateDecision::Unlocked {
                    head_sha,
                    valid_approvals,
                } => {
                    prop_assert_eq!(&head_sha, gate.head_sha());
                    prop_assert!(valid_approvals >= required_approvals);
                    prop_assert_eq!(valid_approvals as usize, active.len());
                    prop_assert!(gate.can_merge(gate.head_sha()).is_ok());
                }
                ReviewGateDecision::Locked { head_sha, reasons } => {
                    prop_assert_eq!(&head_sha, gate.head_sha());
                    prop_assert!(!reasons.is_empty());
                    let merge_res = gate.can_merge(gate.head_sha());
                    prop_assert!(
                        matches!(merge_res, Err(ReviewGateError::MergeBlocked { .. })),
                        "expected MergeBlocked, got {merge_res:?}"
                    );
                }
            }

            // Lossless serde_json round-trip at every state.
            let encoded = serde_json::to_string(&gate).unwrap();
            let decoded: ReviewGate = serde_json::from_str(&encoded).unwrap();
            prop_assert_eq!(&decoded, &gate);
        }
    }

    #[test]
    fn proptest_review_gate_revert_cycle_and_rc_recovery_no_deadlock(
        extra_hops in prop::collection::vec(0usize..3, 0..6),
    ) {
        let shas = [
            GitCommitSha::parse("a".repeat(40)).unwrap(),
            GitCommitSha::parse("b".repeat(40)).unwrap(),
            GitCommitSha::parse("c".repeat(40)).unwrap(),
        ];
        let pr = PullRequestRef::new(RepoIdentifier::parse("acme/dispatch").unwrap(), 99).unwrap();
        let policy = ReviewPolicy::new(1, true).unwrap();
        let mut gate = ReviewGate::new(pr.clone(), "author", shas[0].clone(), policy).unwrap();

        // Approve A at gen 0 -> unlocked.
        gate.record_review_for_current_generation(
            ReviewRecord::new(
                ReviewId::new("rev_init").unwrap(),
                pr.clone(),
                "alice",
                shas[0].clone(),
                ReviewVerdict::Approve,
                1,
                "lgtm",
            )
            .unwrap(),
        )
        .unwrap();
        prop_assert!(gate.can_merge(&shas[0]).is_ok());

        // Move to B and have bob RequestChanges on B.
        prop_assert!(gate.advance_head(shas[1].clone()).unwrap());
        gate.record_review_for_current_generation(
            ReviewRecord::new(
                ReviewId::new("rev_rc").unwrap(),
                pr.clone(),
                "bob",
                shas[1].clone(),
                ReviewVerdict::RequestChanges,
                1,
                "needs fix",
            )
            .unwrap(),
        )
        .unwrap();

        // Apply arbitrary extra head hops, then revert explicitly back to A (shas[0]).
        for idx in extra_hops {
            gate.advance_head(shas[idx].clone()).unwrap();
        }
        if gate.head_sha() == &shas[0] {
            gate.advance_head(shas[1].clone()).unwrap();
        }
        prop_assert!(gate.advance_head(shas[0].clone()).unwrap());
        prop_assert!(gate.head_generation() >= 2);
        // Gate MUST stay locked after reverting back to A.
        prop_assert!(
            matches!(gate.evaluate(), ReviewGateDecision::Locked { .. }),
            "expected Locked after reverting back to A"
        );

        // Bob approves A at the current generation with submitted_seq > 1 -> recovers without deadlock!
        gate.record_review_for_current_generation(
            ReviewRecord::new(
                ReviewId::new("rev_recover").unwrap(),
                pr,
                "bob",
                shas[0].clone(),
                ReviewVerdict::Approve,
                2,
                "reverted cleanly",
            )
            .unwrap(),
        )
        .unwrap();
        prop_assert!(gate.can_merge(&shas[0]).is_ok());
    }
}
