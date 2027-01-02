use std::collections::{BTreeMap, BTreeSet};

use dispatch_core::{
    ActionType, Agent, AgentId, AgentStatus, CredentialId, EnvironmentTier, ExecutionError,
    ExecutionId, ExecutionLocks, ExecutionOutcome, GitCommitSha, HostId, OrgId, OrgRoster,
    Organization, PolicyError, PolicyScope, ProductId, ProductPolicy, ProjectId, ProjectScope,
    PullRequestRef, RepoIdentifier, ReviewGate, ReviewGateBlockReason, ReviewGateDecision,
    ReviewGateError, ReviewId, ReviewPolicy, ReviewRecord, ReviewVerdict, RosterError, RuntimeKind,
    ScopeCheck, StopScope, SubtaskScope, TargetEnvironment, Team, TeamId, TerminalOutcome,
    TicketId,
};
use proptest::prelude::*;
use proptest::sample::Index as SampleIndex;
use proptest::test_runner::Config as ProptestConfig;

fn fast_config(default_cases: u32) -> ProptestConfig {
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|raw| raw.parse::<u32>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(default_cases);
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
        Some(StopScope::Project) => 2,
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
        0u16..(1u16 << ActionType::ALL.len()),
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
    prop_oneof![Just(StopScope::Ticket), Just(StopScope::Project)]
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
        exec_idx: SampleIndex,
        scope: StopScope,
    },
    MarkUnknownHold {
        exec_idx: SampleIndex,
    },
    Finish {
        exec_idx: SampleIndex,
        terminal: TerminalOutcome,
    },
    ReconcileHold {
        exec_idx: SampleIndex,
        terminal: TerminalOutcome,
    },
    StopProject {
        project_idx: usize,
    },
    ResumeProject {
        project_idx: usize,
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
        2 => (any::<SampleIndex>(), arb_stop_scope()).prop_map(|(exec_idx, scope)| ExecOp::RequestCancel {
            exec_idx,
            scope,
        }),
        2 => any::<SampleIndex>().prop_map(|exec_idx| ExecOp::MarkUnknownHold { exec_idx }),
        2 => (any::<SampleIndex>(), arb_terminal()).prop_map(|(exec_idx, terminal)| ExecOp::Finish {
            exec_idx,
            terminal,
        }),
        2 => (any::<SampleIndex>(), arb_terminal()).prop_map(|(exec_idx, terminal)| ExecOp::ReconcileHold {
            exec_idx,
            terminal,
        }),
        1 => (0usize..2).prop_map(|project_idx| ExecOp::StopProject { project_idx }),
        1 => (0usize..2).prop_map(|project_idx| ExecOp::ResumeProject { project_idx }),
        1 => (0usize..4).prop_map(|ticket_idx| ExecOp::StopTicket { ticket_idx }),
        1 => (0usize..4).prop_map(|ticket_idx| ExecOp::ResumeTicket { ticket_idx }),
    ]
}

struct ExecutionFixture {
    roster: OrgRoster,
    agents: Vec<AgentId>,
    projects: Vec<ProjectId>,
    tickets: Vec<TicketId>,
    subtasks: Vec<SubtaskScope>,
    foreign_subtask: SubtaskScope,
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

    let worker_host = HostId::new("host_worker_1").unwrap();
    let antigravity_a = AgentId::new("antigravity_a").unwrap();
    let antigravity_b = AgentId::new("antigravity_b").unwrap();
    let codex_1 = AgentId::new("codex_1").unwrap();
    let cursor_1 = AgentId::new("cursor_1").unwrap();

    roster
        .register_agent(
            Agent::new_with_host(
                antigravity_a.clone(),
                org_a.clone(),
                team_a.clone(),
                "Antigravity A",
                "worker",
                RuntimeKind::Antigravity,
                worker_host.clone(),
            )
            .unwrap(),
        )
        .unwrap();
    roster
        .register_agent(
            Agent::new_with_host(
                antigravity_b.clone(),
                org_a.clone(),
                team_a.clone(),
                "Antigravity B",
                "worker",
                RuntimeKind::Antigravity,
                worker_host,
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
                cursor_1.clone(),
                org_a.clone(),
                team_a,
                "Cursor 1",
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
    let prod_a = ProductPolicy::new(org_a, ProductId::new("prod_a").unwrap(), base_scope.clone());
    let prod_b = ProductPolicy::new(org_b, ProductId::new("prod_b").unwrap(), base_scope.clone());

    let proj_0 = ProjectId::new("proj_0").unwrap();
    let proj_1 = ProjectId::new("proj_1").unwrap();
    let ps_0 = ProjectScope::derive(proj_0.clone(), &prod_a, base_scope.clone()).unwrap();
    let ps_1 = ProjectScope::derive(proj_1.clone(), &prod_a, base_scope.clone()).unwrap();
    let ps_foreign = ProjectScope::derive(
        ProjectId::new("proj_foreign").unwrap(),
        &prod_b,
        base_scope.clone(),
    )
    .unwrap();

    let t0 = TicketId::new("ticket_0").unwrap();
    let t1 = TicketId::new("ticket_1").unwrap();
    let t2 = TicketId::new("ticket_2").unwrap();
    let t3 = TicketId::new("ticket_3").unwrap();

    // t1 is a child of t0 under proj_0; t2 and t3 are top-level under proj_1.
    let s0 = SubtaskScope::derive(t0.clone(), &ps_0, base_scope.clone()).unwrap();
    let s1 = s0.narrow_child(t1.clone(), base_scope.clone()).unwrap();
    let s2 = SubtaskScope::derive(t2.clone(), &ps_1, base_scope.clone()).unwrap();
    let s3 = SubtaskScope::derive(t3.clone(), &ps_1, base_scope.clone()).unwrap();
    let s_foreign = SubtaskScope::derive(
        TicketId::new("ticket_foreign").unwrap(),
        &ps_foreign,
        base_scope,
    )
    .unwrap();

    ExecutionFixture {
        roster,
        agents: vec![antigravity_a, antigravity_b, codex_1, cursor_1],
        projects: vec![proj_0, proj_1],
        tickets: vec![t0, t1, t2, t3],
        subtasks: vec![s0, s1, s2, s3],
        foreign_subtask: s_foreign,
    }
}

#[derive(Debug, Clone)]
struct ModelExec {
    project_id: ProjectId,
    ticket_id: TicketId,
    ancestor_ticket_ids: Vec<TicketId>,
    agent_id: AgentId,
    outcome: ExecutionOutcome,
}

#[derive(Debug, Default)]
struct ExecutionModel {
    execs: BTreeMap<ExecutionId, ModelExec>,
    stopped_projects: BTreeSet<ProjectId>,
    stopped_tickets: BTreeSet<TicketId>,
    max_stop_rank: BTreeMap<ExecutionId, u8>,
}

impl ExecutionModel {
    fn is_agent_locked(&self, agent_id: &AgentId) -> bool {
        self.execs
            .values()
            .any(|e| e.outcome.holds_ownership_lock() && &e.agent_id == agent_id)
    }

    fn is_ticket_locked(&self, ticket_id: &TicketId) -> bool {
        self.execs
            .values()
            .any(|e| e.outcome.holds_ownership_lock() && &e.ticket_id == ticket_id)
    }

    fn should_acquire_succeed(
        &self,
        exec_id: &ExecutionId,
        subtask: &SubtaskScope,
        agent: &Agent,
        cross_org: bool,
    ) -> bool {
        if cross_org || self.execs.contains_key(exec_id) {
            return false;
        }
        if self.stopped_projects.contains(subtask.project_id())
            || self.stopped_tickets.contains(subtask.ticket_id())
            || subtask
                .ancestor_ticket_ids()
                .iter()
                .any(|anc| self.stopped_tickets.contains(anc))
        {
            return false;
        }
        if self.is_ticket_locked(subtask.ticket_id()) || self.is_agent_locked(agent.id()) {
            return false;
        }
        true
    }
}

fn assert_execution_lock_invariants(
    locks: &ExecutionLocks,
    known_execs: &[ExecutionId],
    agents: &[AgentId],
    tickets: &[TicketId],
    model: &ExecutionModel,
) {
    let mut active_by_agent: BTreeMap<AgentId, ExecutionId> = BTreeMap::new();
    let mut active_by_ticket: BTreeMap<TicketId, ExecutionId> = BTreeMap::new();

    for exec_id in known_execs {
        let rec = locks
            .execution(exec_id)
            .expect("every known exec_id exists in ExecutionLocks");
        let model_rec = model
            .execs
            .get(exec_id)
            .expect("every known exec_id exists in ExecutionModel");
        assert_eq!(rec.outcome(), model_rec.outcome);
        assert!(!locks.can_auto_replay(exec_id));
        let expected_rank = *model
            .max_stop_rank
            .get(exec_id)
            .expect("every known exec_id exists in model.max_stop_rank");
        assert_eq!(
            stop_rank(rec.stop_requested()),
            expected_rank,
            "stop_requested rank mismatch for {exec_id}"
        );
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
}

fn oracle_scope_is_subset(child: &PolicyScope, parent: &PolicyScope) -> bool {
    child.repositories().is_subset(parent.repositories())
        && child.environments().is_subset(parent.environments())
        && child.actions().is_subset(parent.actions())
}

fn oracle_is_manager_of(parent: &[Option<usize>; 6], mgr: usize, sub: usize) -> bool {
    let mut cursor = parent[sub];
    for _ in 0..parent.len() {
        match cursor {
            Some(p) if p == mgr => return true,
            Some(p) => cursor = parent[p],
            None => return false,
        }
    }
    false
}

fn arb_agent_status() -> impl Strategy<Value = AgentStatus> {
    // Weight Active ~80% so valid delegation paths execute frequently while still exercising
    // Paused and Disabled rejections.
    prop_oneof![
        8 => Just(AgentStatus::Active),
        1 => Just(AgentStatus::Paused),
        1 => Just(AgentStatus::Disabled),
    ]
}

fn arb_small_action_mask() -> impl Strategy<Value = u16> {
    let n = ActionType::ALL.len();
    prop_oneof![
        1 => Just(0u16), // explicit EmptyDelegationActions coverage
        5 => (0usize..n).prop_map(|i| 1u16 << i),
        4 => (0usize..n, 0usize..n).prop_map(|(a, b)| (1u16 << a) | (1u16 << b)),
    ]
}

fn arb_small_cred_mask() -> impl Strategy<Value = u8> {
    prop_oneof![
        3 => Just(0u8),
        4 => (0u8..3).prop_map(|c| 1u8 << c),
        1 => 0u8..8,
    ]
}

proptest! {
    #![proptest_config(fast_config(96))]

    #[test]
    fn proptest_execution_locks_state_machine(ops in prop::collection::vec(arb_exec_op(), 1..40)) {
        let ExecutionFixture {
            roster,
            agents,
            projects,
            tickets,
            subtasks,
            foreign_subtask,
        } = build_execution_fixture();
        let mut locks = ExecutionLocks::new();
        let mut model = ExecutionModel::default();
        let mut known_execs: Vec<ExecutionId> = Vec::new();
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
                    let agent = roster.agent(agent_id).unwrap();
                    let subtask = if cross_org {
                        &foreign_subtask
                    } else {
                        &subtasks[ticket_idx]
                    };
                    let expect_ok = model.should_acquire_succeed(&exec_id, subtask, agent, cross_org);

                    let res = locks.acquire_slot_verified(exec_id.clone(), subtask, agent_id, &roster);
                    match res {
                        Ok(rec) => {
                            prop_assert!(expect_ok, "unexpected Ok acquire for {exec_id}");
                            prop_assert!(!cross_org);
                            prop_assert_eq!(rec.outcome(), ExecutionOutcome::Running);
                            prop_assert_eq!(rec.stop_requested(), None);
                            let id = rec.execution_id().clone();
                            known_execs.push(id.clone());
                            model.execs.insert(
                                id.clone(),
                                ModelExec {
                                    project_id: subtask.project_id().clone(),
                                    ticket_id: subtask.ticket_id().clone(),
                                    ancestor_ticket_ids: subtask.ancestor_ticket_ids().to_vec(),
                                    agent_id: agent_id.clone(),
                                    outcome: ExecutionOutcome::Running,
                                },
                            );
                            model.max_stop_rank.insert(id, 0);
                        }
                        Err(err) => {
                            prop_assert!(!expect_ok, "expected Ok acquire for {exec_id}, got {err:?}");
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
                        known_execs[exec_idx.index(known_execs.len())].clone()
                    };
                    let expected_prev = model.execs.get(&exec_id).map(|e| e.outcome);
                    let expect_ok = matches!(
                        expected_prev,
                        Some(
                            ExecutionOutcome::Running
                                | ExecutionOutcome::Cancelling
                                | ExecutionOutcome::UnknownHold
                        )
                    );

                    match locks.request_cancel(&exec_id, scope) {
                        Ok(new_outcome) => {
                            prop_assert!(expect_ok);
                            let rec = locks.execution(&exec_id).unwrap();
                            prop_assert_eq!(rec.outcome(), new_outcome);
                            prop_assert!(rec.outcome().holds_ownership_lock());
                            prop_assert!(rec.stop_requested().is_some());
                            if expected_prev == Some(ExecutionOutcome::UnknownHold) {
                                prop_assert_eq!(new_outcome, ExecutionOutcome::UnknownHold);
                            } else {
                                prop_assert_eq!(new_outcome, ExecutionOutcome::Cancelling);
                            }
                            model.execs.get_mut(&exec_id).unwrap().outcome = new_outcome;
                            let rank = stop_rank(rec.stop_requested());
                            let entry = model.max_stop_rank.entry(exec_id).or_insert(0);
                            let expected_rank = (*entry).max(stop_rank(Some(scope)));
                            prop_assert_eq!(rank, expected_rank);
                            *entry = expected_rank;
                        }
                        Err(err) => {
                            prop_assert!(!expect_ok, "expected Ok request_cancel, got {err:?}");
                            prop_assert_eq!(&locks, &before);
                        }
                    }
                }
                ExecOp::MarkUnknownHold { exec_idx } => {
                    let exec_id = if known_execs.is_empty() {
                        ExecutionId::new("exec_missing").unwrap()
                    } else {
                        known_execs[exec_idx.index(known_execs.len())].clone()
                    };
                    let expected_prev = model.execs.get(&exec_id).map(|e| e.outcome);
                    let expect_ok = matches!(
                        expected_prev,
                        Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling)
                    );
                    let prev_stop = before.execution(&exec_id).and_then(|r| r.stop_requested());
                    match locks.mark_unknown_hold(&exec_id, "transport lost") {
                        Ok(()) => {
                            prop_assert!(expect_ok);
                            let rec = locks.execution(&exec_id).unwrap();
                            prop_assert_eq!(rec.outcome(), ExecutionOutcome::UnknownHold);
                            prop_assert_eq!(rec.stop_requested(), prev_stop);
                            prop_assert!(locks.is_agent_locked(rec.agent_id()));
                            prop_assert!(locks.is_ticket_locked(rec.ticket_id()));
                            model.execs.get_mut(&exec_id).unwrap().outcome =
                                ExecutionOutcome::UnknownHold;
                        }
                        Err(err) => {
                            prop_assert!(!expect_ok, "expected Ok mark_unknown_hold, got {err:?}");
                            prop_assert_eq!(&locks, &before);
                        }
                    }
                }
                ExecOp::Finish { exec_idx, terminal } => {
                    let exec_id = if known_execs.is_empty() {
                        ExecutionId::new("exec_missing").unwrap()
                    } else {
                        known_execs[exec_idx.index(known_execs.len())].clone()
                    };
                    let expected_prev = model.execs.get(&exec_id).map(|e| e.outcome);
                    let expect_ok = matches!(
                        expected_prev,
                        Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling)
                    );
                    match locks.finish(&exec_id, terminal) {
                        Ok(()) => {
                            prop_assert!(expect_ok);
                            let rec = locks.execution(&exec_id).unwrap();
                            let term_outcome = ExecutionOutcome::from(terminal);
                            prop_assert_eq!(rec.outcome(), term_outcome);
                            prop_assert_ne!(locks.active_execution_for_agent(rec.agent_id()), Some(&exec_id));
                            prop_assert_ne!(locks.active_execution_for_ticket(rec.ticket_id()), Some(&exec_id));
                            model.execs.get_mut(&exec_id).unwrap().outcome = term_outcome;
                        }
                        Err(err) => {
                            prop_assert!(!expect_ok, "expected Ok finish, got {err:?}");
                            prop_assert_eq!(&locks, &before);
                            if expected_prev == Some(ExecutionOutcome::UnknownHold) {
                                prop_assert_eq!(err, ExecutionError::RequiresExplicitReconciliation(exec_id));
                            }
                        }
                    }
                }
                ExecOp::ReconcileHold { exec_idx, terminal } => {
                    let exec_id = if known_execs.is_empty() {
                        ExecutionId::new("exec_missing").unwrap()
                    } else {
                        known_execs[exec_idx.index(known_execs.len())].clone()
                    };
                    let expected_prev = model.execs.get(&exec_id).map(|e| e.outcome);
                    let expect_ok = expected_prev == Some(ExecutionOutcome::UnknownHold);
                    match locks.reconcile_hold(&exec_id, terminal, "operator verified remote state") {
                        Ok(()) => {
                            prop_assert!(expect_ok);
                            let rec = locks.execution(&exec_id).unwrap();
                            let term_outcome = ExecutionOutcome::from(terminal);
                            prop_assert_eq!(rec.outcome(), term_outcome);
                            prop_assert_ne!(locks.active_execution_for_agent(rec.agent_id()), Some(&exec_id));
                            prop_assert_ne!(locks.active_execution_for_ticket(rec.ticket_id()), Some(&exec_id));
                            model.execs.get_mut(&exec_id).unwrap().outcome = term_outcome;
                        }
                        Err(err) => {
                            prop_assert!(!expect_ok, "expected Ok reconcile_hold, got {err:?}");
                            prop_assert_eq!(&locks, &before);
                        }
                    }
                }
                ExecOp::StopProject { project_idx } => {
                    let project_id = projects[project_idx].clone();
                    let expected_running: BTreeSet<ExecutionId> = model
                        .execs
                        .iter()
                        .filter(|(_, e)| e.project_id == project_id && e.outcome == ExecutionOutcome::Running)
                        .map(|(id, _)| id.clone())
                        .collect();
                    let expected_cancelling: BTreeSet<ExecutionId> = model
                        .execs
                        .iter()
                        .filter(|(_, e)| e.project_id == project_id && e.outcome == ExecutionOutcome::Cancelling)
                        .map(|(id, _)| id.clone())
                        .collect();
                    let expected_held: BTreeSet<ExecutionId> = model
                        .execs
                        .iter()
                        .filter(|(_, e)| e.project_id == project_id && e.outcome == ExecutionOutcome::UnknownHold)
                        .map(|(id, _)| id.clone())
                        .collect();

                    let report = locks.stop_project(project_id.clone(), "operator stop").unwrap();
                    model.stopped_projects.insert(project_id.clone());
                    prop_assert!(locks.is_project_stopped(&project_id));
                    prop_assert_eq!(
                        report.transitioned_to_cancelling.iter().cloned().collect::<BTreeSet<_>>(),
                        expected_running
                    );
                    prop_assert_eq!(
                        report.already_cancelling.iter().cloned().collect::<BTreeSet<_>>(),
                        expected_cancelling
                    );
                    prop_assert_eq!(
                        report.held_in_unknown.iter().cloned().collect::<BTreeSet<_>>(),
                        expected_held
                    );

                    for id in &report.transitioned_to_cancelling {
                        model.execs.get_mut(id).unwrap().outcome = ExecutionOutcome::Cancelling;
                    }
                    for id in report.transitioned_to_cancelling.iter().chain(&report.already_cancelling).chain(&report.held_in_unknown) {
                        let rec = locks.execution(id).unwrap();
                        prop_assert_eq!(rec.stop_requested(), Some(StopScope::Project));
                        let rank = stop_rank(rec.stop_requested());
                        let entry = model.max_stop_rank.entry(id.clone()).or_insert(0);
                        let expected_rank = (*entry).max(stop_rank(Some(StopScope::Project)));
                        prop_assert_eq!(rank, expected_rank);
                        *entry = expected_rank;
                    }
                }
                ExecOp::ResumeProject { project_idx } => {
                    let project_id = &projects[project_idx];
                    locks.resume_project(project_id);
                    model.stopped_projects.remove(project_id);
                    prop_assert!(!locks.is_project_stopped(project_id));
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
                    let matches_ticket = |e: &ModelExec| {
                        e.ticket_id == ticket_id || e.ancestor_ticket_ids.contains(&ticket_id)
                    };
                    let expected_running: BTreeSet<ExecutionId> = model
                        .execs
                        .iter()
                        .filter(|(_, e)| matches_ticket(e) && e.outcome == ExecutionOutcome::Running)
                        .map(|(id, _)| id.clone())
                        .collect();
                    let expected_cancelling: BTreeSet<ExecutionId> = model
                        .execs
                        .iter()
                        .filter(|(_, e)| matches_ticket(e) && e.outcome == ExecutionOutcome::Cancelling)
                        .map(|(id, _)| id.clone())
                        .collect();
                    let expected_held: BTreeSet<ExecutionId> = model
                        .execs
                        .iter()
                        .filter(|(_, e)| matches_ticket(e) && e.outcome == ExecutionOutcome::UnknownHold)
                        .map(|(id, _)| id.clone())
                        .collect();

                    let report = locks.stop_ticket(ticket_id.clone(), "ticket stop").unwrap();
                    model.stopped_tickets.insert(ticket_id.clone());
                    prop_assert!(locks.is_ticket_stopped(&ticket_id));
                    prop_assert_eq!(
                        report.transitioned_to_cancelling.iter().cloned().collect::<BTreeSet<_>>(),
                        expected_running
                    );
                    prop_assert_eq!(
                        report.already_cancelling.iter().cloned().collect::<BTreeSet<_>>(),
                        expected_cancelling
                    );
                    prop_assert_eq!(
                        report.held_in_unknown.iter().cloned().collect::<BTreeSet<_>>(),
                        expected_held
                    );

                    for id in &report.transitioned_to_cancelling {
                        model.execs.get_mut(id).unwrap().outcome = ExecutionOutcome::Cancelling;
                    }
                    for id in report.transitioned_to_cancelling.iter().chain(&report.already_cancelling).chain(&report.held_in_unknown) {
                        let rec = locks.execution(id).unwrap();
                        prop_assert!(rec.stop_requested().is_some());
                        let rank = stop_rank(rec.stop_requested());
                        let entry = model.max_stop_rank.entry(id.clone()).or_insert(0);
                        let expected_rank = (*entry).max(stop_rank(Some(StopScope::Ticket)));
                        prop_assert_eq!(rank, expected_rank);
                        *entry = expected_rank;
                    }
                }
                ExecOp::ResumeTicket { ticket_idx } => {
                    let ticket_id = &tickets[ticket_idx];
                    locks.resume_ticket(ticket_id);
                    model.stopped_tickets.remove(ticket_id);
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
                &model,
            );
        }
    }

    #[test]
    fn proptest_policy_scope_narrowing_tier_org_and_serde(
        prod_scope in arb_policy_scope(),
        project_req in arb_policy_scope(),
        sub_req in arb_policy_scope(),
        child_req in arb_policy_scope(),
        probe_action_idx in 0usize..ActionType::ALL.len(),
        probe_tier_a in 0u8..3,
        probe_tier_b in 0u8..3,
    ) {
        let org_a = OrgId::new("org_alpha").unwrap();
        let org_b = OrgId::new("org_beta").unwrap();
        let prod_id = ProductId::new("prod_1").unwrap();
        let product = ProductPolicy::new(org_a.clone(), prod_id.clone(), prod_scope.clone());
        let other_org_product = ProductPolicy::new(org_b.clone(), prod_id, prod_scope.clone());

        // Intersection (clamping) is always a valid subset of both operands (checked against an
        // independent BTreeSet::is_subset oracle, not solely PolicyScope::is_subset_of).
        let clamped_project = prod_scope.intersect(&project_req);
        prop_assert!(oracle_scope_is_subset(&clamped_project, &prod_scope));
        prop_assert!(oracle_scope_is_subset(&clamped_project, &project_req));
        prop_assert!(clamped_project.is_subset_of(&prod_scope));
        prop_assert!(clamped_project.is_subset_of(&project_req));
        prop_assert!(clamped_project.validate_narrowing(&prod_scope).is_ok());

        // Direct narrowing check agrees with independent BTreeSet::is_subset oracle and reports
        // exact unauthorized items.
        let expected_subset = oracle_scope_is_subset(&project_req, &prod_scope);
        prop_assert_eq!(project_req.is_subset_of(&prod_scope), expected_subset);
        match project_req.validate_narrowing(&prod_scope) {
            Ok(()) => prop_assert!(expected_subset),
            Err(PolicyError::ScopeWidened {
                unauthorized_repositories,
                unauthorized_environments,
                unauthorized_actions,
            }) => {
                prop_assert!(!expected_subset);
                prop_assert_eq!(
                    unauthorized_repositories,
                    project_req.repositories().difference(prod_scope.repositories()).cloned().collect()
                );
                prop_assert_eq!(
                    unauthorized_environments,
                    project_req.environments().difference(prod_scope.environments()).cloned().collect()
                );
                prop_assert_eq!(
                    unauthorized_actions,
                    project_req.actions().difference(prod_scope.actions()).copied().collect()
                );
            }
            Err(other) => prop_assert!(false, "unexpected error: {other:?}"),
        }

        // Repository-only widening (identical environments and actions) must always fail closed.
        let extra_repo = RepoIdentifier::parse("acme/extra-unlisted").unwrap();
        let mut widened_repos = prod_scope.repositories().clone();
        widened_repos.insert(extra_repo.clone());
        let repo_widened = PolicyScope::new(
            widened_repos,
            prod_scope.environments().clone(),
            prod_scope.actions().clone(),
        )
        .unwrap();
        prop_assert!(!oracle_scope_is_subset(&repo_widened, &prod_scope));
        prop_assert!(!repo_widened.is_subset_of(&prod_scope));
        prop_assert_eq!(
            repo_widened.validate_narrowing(&prod_scope),
            Err(PolicyError::ScopeWidened {
                unauthorized_repositories: BTreeSet::from([extra_repo]),
                unauthorized_environments: BTreeSet::new(),
                unauthorized_actions: BTreeSet::new(),
            })
        );

        // Environment-only widening (identical repositories and actions) must always fail closed.
        let extra_env =
            TargetEnvironment::new("extra-unlisted", tier_from_u8(probe_tier_a)).unwrap();
        let mut widened_envs = prod_scope.environments().clone();
        widened_envs.insert(extra_env.clone());
        let env_widened = PolicyScope::new(
            prod_scope.repositories().clone(),
            widened_envs,
            prod_scope.actions().clone(),
        )
        .unwrap();
        prop_assert!(!oracle_scope_is_subset(&env_widened, &prod_scope));
        prop_assert!(!env_widened.is_subset_of(&prod_scope));
        prop_assert_eq!(
            env_widened.validate_narrowing(&prod_scope),
            Err(PolicyError::ScopeWidened {
                unauthorized_repositories: BTreeSet::new(),
                unauthorized_environments: BTreeSet::from([extra_env]),
                unauthorized_actions: BTreeSet::new(),
            })
        );

        // Valid multi-level derivation preserves org_id, narrowing transitivity, and serde round-trip.
        let project = ProjectScope::derive(ProjectId::new("proj_1").unwrap(), &product, clamped_project).unwrap();
        let clamped_sub = project.scope().intersect(&sub_req);
        let parent = SubtaskScope::derive(TicketId::new("t_parent").unwrap(), &project, clamped_sub).unwrap();
        let clamped_child = parent.scope().intersect(&child_req);
        let child = parent.narrow_child(TicketId::new("t_child").unwrap(), clamped_child).unwrap();

        prop_assert_eq!(project.org_id(), &org_a);
        prop_assert_eq!(parent.org_id(), &org_a);
        prop_assert_eq!(child.org_id(), &org_a);
        prop_assert!(oracle_scope_is_subset(child.scope(), project.scope()));
        prop_assert!(oracle_scope_is_subset(child.scope(), &product.scope));
        prop_assert!(child.scope().is_subset_of(project.scope()));
        prop_assert!(child.scope().is_subset_of(&product.scope));
        prop_assert!(project.validate_against_product(&product).is_ok());
        prop_assert!(parent.validate_against_project(&project).is_ok());
        prop_assert!(child.validate_against_parent_and_project(&parent, &project).is_ok());
        prop_assert!(child.validate_chain(&[&parent], &project).is_ok());

        // Cross-org validation fails closed.
        prop_assert_eq!(
            project.validate_against_product(&other_org_product),
            Err(PolicyError::OrgMismatch {
                expected: org_b,
                actual: org_a,
            })
        );

        // Serde round-trip for ProductPolicy, ProjectScope, SubtaskScope, and PolicyScope.
        let prod_rt: ProductPolicy = serde_json::from_str(&serde_json::to_string(&product).unwrap()).unwrap();
        prop_assert_eq!(prod_rt, product);
        let project_rt: ProjectScope = serde_json::from_str(&serde_json::to_string(&project).unwrap()).unwrap();
        prop_assert_eq!(project_rt, project);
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

        // Action/Environment tier compatibility checked against an independent tier-rule oracle.
        let action = ActionType::ALL[probe_action_idx];
        let expected_tier_allows = match action {
            ActionType::DeployProduction => matches!(tier_a, EnvironmentTier::Production),
            ActionType::DeployStaging => {
                matches!(tier_a, EnvironmentTier::Development | EnvironmentTier::Staging)
            }
            _ => true,
        };
        prop_assert_eq!(env_a.allows_action(action), expected_tier_allows);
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
        if action.requires_environment() && !expected_tier_allows {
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
        org_bits in prop::array::uniform6(prop_oneof![5 => Just(0u8), 1 => Just(1u8)]),
        team_bits in prop::array::uniform6(prop_oneof![3 => Just(0u8), 1 => Just(1u8)]),
        mgr_choices in prop::array::uniform6(0u8..8),
        statuses in prop::array::uniform6(arb_agent_status()),
        cred_masks in prop::array::uniform6(0u8..8),
        perm_masks in prop::array::uniform6(0u16..(1u16 << ActionType::ALL.len())),
        queries in prop::collection::vec(
            (0usize..6, 0usize..6, arb_small_cred_mask(), arb_small_action_mask()),
            1..24,
        ),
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
        let mut parent: [Option<usize>; 6] = [None; 6];

        for i in 0..6 {
            let o = org_bits[i] as usize;
            let t = team_bits[i] as usize;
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
                    RuntimeKind::Antigravity,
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
            .with_status(statuses[i])
            .with_credentials(agent_creds)
            .with_permissions(agent_perms);

            // Acyclic same-org manager selection from strictly earlier agents `0..i`.
            if i > 0 {
                let candidate = (mgr_choices[i] as usize) % (i + 1);
                if candidate < i && org_bits[candidate] == org_bits[i] {
                    parent[i] = Some(candidate);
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

            // Independent ancestry oracle computed directly from `parent` array.
            let is_mgr = oracle_is_manager_of(&parent, req_idx, asg_idx);
            let is_upward = oracle_is_manager_of(&parent, asg_idx, req_idx);
            prop_assert_eq!(roster.is_manager_of(req_id, asg_id).unwrap(), is_mgr);
            prop_assert_eq!(roster.is_manager_of(asg_id, req_id).unwrap(), is_upward);

            let res = roster.authorize_delegated_dispatch(req_id, asg_id, &req_creds, &req_actions);
            let req_agent = roster.agent(req_id).unwrap();
            let asg_agent = roster.agent(asg_id).unwrap();
            let is_same_team_peer = org_bits[req_idx] == org_bits[asg_idx]
                && team_bits[req_idx] == team_bits[asg_idx]
                && parent[req_idx].is_some()
                && parent[req_idx] == parent[asg_idx];

            // Compute expected Ok vs Err independently from the generated fixture.
            let can_supervise = is_mgr
                && req_agent
                    .execution_permissions()
                    .contains(&ActionType::ManageTickets);
            let expected_ok = req_idx != asg_idx
                && org_bits[req_idx] == org_bits[asg_idx]
                && statuses[req_idx] == AgentStatus::Active
                && statuses[asg_idx] == AgentStatus::Active
                && !req_actions.is_empty()
                && !is_upward
                && (is_mgr || is_same_team_peer)
                && req_actions.iter().all(|&a| {
                    req_agent.execution_permissions().contains(&a)
                        || (can_supervise && !a.is_privileged())
                })
                && req_creds
                    .iter()
                    .all(|c| asg_agent.credential_grants().contains(c))
                && req_actions
                    .iter()
                    .all(|a| asg_agent.execution_permissions().contains(a));

            match res {
                Ok(()) => {
                    prop_assert!(expected_ok, "unexpected Ok delegation from {req_id} to {asg_id}");
                    prop_assert_ne!(req_id, asg_id);
                    prop_assert_eq!(req_agent.org_id(), asg_agent.org_id());
                    prop_assert_eq!(req_agent.status(), AgentStatus::Active);
                    prop_assert_eq!(asg_agent.status(), AgentStatus::Active);
                    prop_assert!(!req_actions.is_empty());
                    prop_assert!(!is_upward);
                    prop_assert!(is_mgr || is_same_team_peer);
                }
                Err(err) => {
                    prop_assert!(
                        !expected_ok,
                        "expected Ok delegation from {req_id} to {asg_id}, got {err:?}"
                    );
                    match err {
                        RosterError::SelfDelegation(_) => prop_assert_eq!(req_id, asg_id),
                        RosterError::CrossOrgDelegation { .. } => {
                            prop_assert_ne!(org_bits[req_idx], org_bits[asg_idx]);
                        }
                        RosterError::AgentNotActive { .. } => {
                            prop_assert!(
                                statuses[req_idx] != AgentStatus::Active
                                    || statuses[asg_idx] != AgentStatus::Active
                            );
                        }
                        RosterError::EmptyDelegationActions => prop_assert!(req_actions.is_empty()),
                        RosterError::UpwardDelegation { .. } => prop_assert!(is_upward),
                        RosterError::UnauthorizedDelegation { .. } => {
                            prop_assert!(!is_mgr && !is_same_team_peer);
                        }
                        RosterError::DelegationPrivilegeEscalation { action, .. } => {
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
        case_variant: usize,
        use_current_head: bool,
        sha_idx: usize,
        gen_delta: i8, // -2..=1 relative to current head_generation
        out_of_order_seq: bool,
        verdict: ReviewVerdict,
    },
    DismissReview {
        review_idx: SampleIndex,
        missing_id: bool,
    },
}

#[derive(Debug, Clone)]
struct OracleReview {
    review_id: ReviewId,
    reviewer_norm: String,
    commit_sha: GitCommitSha,
    head_generation: i64,
    submitted_seq: i64,
    verdict: ReviewVerdict,
    dismissed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OracleStanding {
    ApprovedOnHead,
    StaleApproval,
    ChangesRequested,
}

fn oracle_review_standings(
    author_norm: &str,
    head_sha: &GitCommitSha,
    head_generation: i64,
    head_history: &[GitCommitSha],
    reviews: &[OracleReview],
) -> BTreeMap<String, OracleStanding> {
    let mut max_dismissed_seq: BTreeMap<&str, i64> = BTreeMap::new();
    for r in reviews {
        if r.dismissed {
            max_dismissed_seq
                .entry(r.reviewer_norm.as_str())
                .and_modify(|max_seq| {
                    if r.submitted_seq > *max_seq {
                        *max_seq = r.submitted_seq;
                    }
                })
                .or_insert(r.submitted_seq);
        }
    }

    let mut by_reviewer: BTreeMap<&str, Vec<&OracleReview>> = BTreeMap::new();
    for r in reviews {
        if r.dismissed || r.reviewer_norm == author_norm || r.verdict == ReviewVerdict::Comment {
            continue;
        }
        if r.verdict == ReviewVerdict::Approve
            && max_dismissed_seq
                .get(r.reviewer_norm.as_str())
                .is_some_and(|&dismissed_seq| r.submitted_seq <= dismissed_seq)
        {
            continue;
        }
        by_reviewer
            .entry(r.reviewer_norm.as_str())
            .or_default()
            .push(r);
    }

    let targeted = |r: &OracleReview| -> bool {
        usize::try_from(r.head_generation)
            .ok()
            .and_then(|idx| head_history.get(idx))
            == Some(&r.commit_sha)
    };
    let is_active_approve = |r: &OracleReview| -> bool {
        r.verdict == ReviewVerdict::Approve
            && r.head_generation == head_generation
            && &r.commit_sha == head_sha
            && targeted(r)
    };
    let clears_rc = |approve: &OracleReview, rc: &OracleReview| -> bool {
        targeted(approve)
            && approve.head_generation >= rc.head_generation
            && approve.submitted_seq > rc.submitted_seq
    };

    let mut out = BTreeMap::new();
    for (reviewer, recs) in by_reviewer {
        let rcs: Vec<&OracleReview> = recs
            .iter()
            .copied()
            .filter(|r| r.verdict == ReviewVerdict::RequestChanges)
            .collect();
        if !rcs.is_empty() {
            let has_clearing_active = recs
                .iter()
                .any(|r| is_active_approve(r) && rcs.iter().all(|rc| clears_rc(r, rc)));
            let has_clearing_stale = recs.iter().any(|r| {
                r.verdict == ReviewVerdict::Approve
                    && !is_active_approve(r)
                    && rcs.iter().all(|rc| clears_rc(r, rc))
            });
            if has_clearing_active {
                out.insert(reviewer.to_string(), OracleStanding::ApprovedOnHead);
            } else if has_clearing_stale {
                out.insert(reviewer.to_string(), OracleStanding::StaleApproval);
            } else {
                out.insert(reviewer.to_string(), OracleStanding::ChangesRequested);
            }
        } else if recs.iter().any(|r| is_active_approve(r)) {
            out.insert(reviewer.to_string(), OracleStanding::ApprovedOnHead);
        } else if recs.iter().any(|r| r.verdict == ReviewVerdict::Approve) {
            out.insert(reviewer.to_string(), OracleStanding::StaleApproval);
        }
    }
    out
}

fn arb_review_op() -> impl Strategy<Value = ReviewOp> {
    prop_oneof![
        2 => (0usize..3).prop_map(|sha_idx| ReviewOp::AdvanceHead { sha_idx }),
        6 => (
            // Bias slightly toward non-author reviewers (1..4) while keeping author (0) active.
            prop_oneof![1 => Just(0usize), 3 => 1usize..4],
            0usize..3,
            prop::bool::weighted(0.65),
            0usize..3,
            prop_oneof![5 => Just(0i8), 2 => Just(-1i8), 1 => Just(-2i8), 1 => Just(1i8)],
            prop::bool::weighted(0.35),
            prop_oneof![
                4 => Just(ReviewVerdict::Approve),
                2 => Just(ReviewVerdict::RequestChanges),
                1 => Just(ReviewVerdict::Comment),
            ],
        ).prop_map(
            |(reviewer_idx, case_variant, use_current_head, sha_idx, gen_delta, out_of_order_seq, verdict)| {
                ReviewOp::SubmitReview {
                    reviewer_idx,
                    case_variant,
                    use_current_head,
                    sha_idx,
                    gen_delta,
                    out_of_order_seq,
                    verdict,
                }
            }
        ),
        2 => (any::<SampleIndex>(), prop::bool::weighted(0.15)).prop_map(
            |(review_idx, missing_id)| ReviewOp::DismissReview {
                review_idx,
                missing_id,
            },
        ),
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
        let reviewer_variants: [[&str; 3]; 4] = [
            ["author", "AUTHOR", "Author"],
            ["alice", "Alice", "ALICE"],
            ["bob", "Bob", "BOB"],
            ["carol", "Carol", "CAROL"],
        ];
        let pr = PullRequestRef::new(RepoIdentifier::parse("acme/dispatch").unwrap(), 42).unwrap();
        let policy = ReviewPolicy::new(required_approvals, block_on_rc).unwrap();
        let mut gate = ReviewGate::new(pr.clone(), "author", shas[0].clone(), policy).unwrap();

        let mut oracle_history: Vec<GitCommitSha> = vec![shas[0].clone()];
        let mut oracle_reviews: Vec<OracleReview> = Vec::new();
        let mut next_review_id: u64 = 1;
        // Normal submissions allocate even sequences (2, 4, 6, ...), leaving odd sequences
        // (1, 3, 5, ...) available for genuinely out-of-order delayed deliveries (`gen_delta < 0`).
        let mut next_even_seq: [i64; 4] = [2; 4];
        let mut used_seqs: [BTreeSet<i64>; 4] = std::array::from_fn(|_| BTreeSet::new());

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
                        oracle_history.push(target_sha.clone());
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
                    case_variant,
                    use_current_head,
                    sha_idx,
                    gen_delta,
                    out_of_order_seq,
                    verdict,
                } => {
                    let target_gen = gate.head_generation() + i64::from(gen_delta);
                    let commit_sha = if use_current_head {
                        if target_gen >= 0 && (target_gen as usize) < oracle_history.len() {
                            oracle_history[target_gen as usize].clone()
                        } else {
                            gate.head_sha().clone()
                        }
                    } else {
                        shas[sha_idx].clone()
                    };

                    // Pick an out-of-order lower unused odd sequence when `gen_delta < 0` and
                    // `out_of_order_seq` is set; otherwise use the next monotonic even sequence.
                    let seq = if gen_delta < 0 && out_of_order_seq {
                        (1..next_even_seq[reviewer_idx])
                            .step_by(2)
                            .find(|candidate| !used_seqs[reviewer_idx].contains(candidate))
                            .unwrap_or_else(|| {
                                let s = next_even_seq[reviewer_idx];
                                next_even_seq[reviewer_idx] += 2;
                                s
                            })
                    } else {
                        let s = next_even_seq[reviewer_idx];
                        next_even_seq[reviewer_idx] += 2;
                        s
                    };

                    let review_id = ReviewId::new(format!("rev_{next_review_id}")).unwrap();
                    next_review_id += 1;
                    let reviewer_raw = reviewer_variants[reviewer_idx][case_variant];
                    let reviewer_norm = reviewer_variants[reviewer_idx][0].to_string();
                    let record = ReviewRecord::new(
                        review_id.clone(),
                        pr.clone(),
                        reviewer_raw,
                        commit_sha.clone(),
                        verdict,
                        seq,
                        "proptest review",
                    )
                    .unwrap();

                    match gate.record_review_at_generation(record, target_gen) {
                        Ok(()) => {
                            prop_assert!(target_gen >= 0 && target_gen <= before.head_generation());
                            prop_assert!(
                                !(reviewer_idx == 0 && verdict != ReviewVerdict::Comment)
                            );
                            used_seqs[reviewer_idx].insert(seq);
                            oracle_reviews.push(OracleReview {
                                review_id,
                                reviewer_norm,
                                commit_sha,
                                head_generation: target_gen,
                                submitted_seq: seq,
                                verdict,
                                dismissed: false,
                            });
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
                            } else {
                                prop_assert!(false, "unexpected SubmitReview error: {err:?}");
                            }
                        }
                    }
                }
                ReviewOp::DismissReview {
                    review_idx,
                    missing_id,
                } => {
                    if missing_id || oracle_reviews.is_empty() {
                        let missing = ReviewId::new("rev_missing").unwrap();
                        prop_assert_eq!(
                            gate.dismiss_review(&missing),
                            Err(ReviewGateError::ReviewNotFound(missing))
                        );
                        prop_assert_eq!(&gate, &before);
                    } else {
                        let idx = review_idx.index(oracle_reviews.len());
                        let target_id = oracle_reviews[idx].review_id.clone();
                        let was_dismissed = oracle_reviews[idx].dismissed;
                        let transitioned = gate.dismiss_review(&target_id).unwrap();
                        prop_assert_eq!(transitioned, !was_dismissed);
                        if was_dismissed {
                            prop_assert_eq!(&gate, &before);
                        }
                        oracle_reviews[idx].dismissed = true;
                        prop_assert!(gate.reviews()[idx].is_dismissed());
                    }
                }
            }

            // Structural invariants hold at every step.
            prop_assert_eq!(gate.head_history(), oracle_history.as_slice());
            prop_assert_eq!(gate.head_history().len(), (gate.head_generation() + 1) as usize);
            prop_assert_eq!(gate.head_history().last(), Some(gate.head_sha()));
            prop_assert!(!gate.head_history().windows(2).any(|w| w[0] == w[1]));

            // Independent reviewer-standing oracle check.
            let oracle_standings = oracle_review_standings(
                gate.author(),
                gate.head_sha(),
                gate.head_generation(),
                &oracle_history,
                &oracle_reviews,
            );
            let expected_active: Vec<&str> = oracle_standings
                .iter()
                .filter_map(|(rev, &st)| (st == OracleStanding::ApprovedOnHead).then_some(rev.as_str()))
                .collect();
            let expected_stale: BTreeSet<&str> = oracle_standings
                .iter()
                .filter_map(|(rev, &st)| (st == OracleStanding::StaleApproval).then_some(rev.as_str()))
                .collect();
            let expected_rc: Vec<String> = oracle_standings
                .iter()
                .filter(|&(_, &st)| st == OracleStanding::ChangesRequested)
                .map(|(rev, _)| rev.clone())
                .collect();

            let active = gate.active_approvers_for_head();
            prop_assert_eq!(&active, &expected_active);
            let actual_stale: BTreeSet<&str> =
                gate.stale_approvals().into_iter().map(ReviewRecord::reviewer).collect();
            prop_assert_eq!(actual_stale, expected_stale);

            // Evaluate and can_merge agree strictly with oracle, and mismatched SHA always fails closed.
            let other_sha = shas.iter().find(|s| *s != gate.head_sha()).unwrap();
            let other_merge = gate.can_merge(other_sha);
            prop_assert!(
                matches!(other_merge, Err(ReviewGateError::HeadShaMismatch { .. })),
                "expected HeadShaMismatch, got {other_merge:?}"
            );

            let expect_unlocked = (expected_active.len() as i32) >= required_approvals
                && (!block_on_rc || expected_rc.is_empty());
            match gate.evaluate() {
                ReviewGateDecision::Unlocked {
                    head_sha,
                    valid_approvals,
                } => {
                    prop_assert!(expect_unlocked);
                    prop_assert_eq!(&head_sha, gate.head_sha());
                    prop_assert_eq!(valid_approvals, expected_active.len() as i32);
                    prop_assert!(gate.can_merge(gate.head_sha()).is_ok());
                }
                ReviewGateDecision::Locked { head_sha, reasons } => {
                    prop_assert!(!expect_unlocked);
                    prop_assert_eq!(&head_sha, gate.head_sha());
                    prop_assert!(!reasons.is_empty());
                    if block_on_rc && !expected_rc.is_empty() {
                        let expected_reason = ReviewGateBlockReason::ChangesRequested {
                            reviewers: expected_rc.clone(),
                        };
                        prop_assert!(
                            reasons.contains(&expected_reason),
                            "missing ChangesRequested reason {expected_reason:?} in {reasons:?}"
                        );
                    }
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
                "Bob",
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

        // Even after Alice submits a fresh approval on reverted A, Bob's sticky RequestChanges
        // MUST keep the gate locked with `ChangesRequested { reviewers: ["bob"] }`.
        gate.record_review_for_current_generation(
            ReviewRecord::new(
                ReviewId::new("rev_alice_fresh").unwrap(),
                pr.clone(),
                "ALICE",
                shas[0].clone(),
                ReviewVerdict::Approve,
                2,
                "re-approved after revert",
            )
            .unwrap(),
        )
        .unwrap();
        prop_assert_eq!(
            gate.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: shas[0].clone(),
                reasons: vec![ReviewGateBlockReason::ChangesRequested {
                    reviewers: vec!["bob".to_string()],
                }],
            }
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
