use crate::domain::ActionType;
use crate::guardrails::{
    ExecutionGuardrailStatus, ExecutionGuardrails, GoalGuardrailStatus, GoalGuardrails,
    GoalLimitExceeded, GoalUsage, GuardrailError,
};

const ALL_ACTIONS: [ActionType; 11] = [
    ActionType::ReadRepo,
    ActionType::CreateBranch,
    ActionType::PushCode,
    ActionType::OpenPullRequest,
    ActionType::CommentPullRequest,
    ActionType::MergePullRequest,
    ActionType::RunTests,
    ActionType::DeployStaging,
    ActionType::DeployProduction,
    ActionType::ModifyInfrastructure,
    ActionType::ManageTickets,
];

/// Direct production proof over `crates/dispatch-core/src/domain.rs::ActionType`.
#[kani::proof]
fn verify_action_type_classification_invariants() {
    let idx: u8 = kani::any();
    kani::assume((idx as usize) < ALL_ACTIONS.len());
    let action = ALL_ACTIONS[idx as usize];

    if action.requires_exact_plan_approval() {
        assert!(action == ActionType::ModifyInfrastructure);
        assert!(action.requires_environment());
        assert!(action.is_mutating());
    }
    // Repository actions and environment actions are disjoint in the current action taxonomy.
    assert!(!(action.requires_repository() && action.requires_environment()));
    if action.requires_environment() {
        assert!(action.is_mutating());
    }
}

/// Direct production proof over `crates/dispatch-core/src/guardrails.rs::ExecutionGuardrails`
/// across the ENTIRE 64-bit `i64` domain (zero overflows, zero panics, exact priority order).
#[kani::proof]
fn verify_execution_guardrails_symbolic_i64() {
    let stall: i64 = kani::any();
    let soft: i64 = kani::any();
    let hard: i64 = kani::any();

    match ExecutionGuardrails::new(stall, soft, hard) {
        Ok(g) => {
            assert!(stall > 0 && stall < soft && soft <= hard);
            let idle: i64 = kani::any();
            let active: i64 = kani::any();
            match g.evaluate(idle, active) {
                Err(GuardrailError::NegativeMeasurement) => {
                    assert!(idle < 0 || active < 0);
                }
                Ok(ExecutionGuardrailStatus::HardCeilingReached) => {
                    assert!(idle >= 0 && active >= hard);
                }
                Ok(ExecutionGuardrailStatus::Stalled) => {
                    assert!(idle >= stall && active >= 0 && active < hard);
                }
                Ok(ExecutionGuardrailStatus::SoftCheckpointReached) => {
                    assert!(idle >= 0 && idle < stall && active >= soft && active < hard);
                }
                Ok(ExecutionGuardrailStatus::Healthy) => {
                    assert!(idle >= 0 && idle < stall && active >= 0 && active < soft);
                }
                Err(_) => unreachable!(),
            }
        }
        Err(GuardrailError::InvalidExecutionOrdering) => {
            assert!(stall <= 0 || soft <= 0 || hard <= 0 || stall >= soft || soft > hard);
        }
        Err(_) => unreachable!(),
    }
}

/// Direct production proof over `crates/dispatch-core/src/guardrails.rs::GoalGuardrails`
/// across the full `i64` / `i32` domain.
#[kani::proof]
#[kani::unwind(5)]
fn verify_goal_guardrails_symbolic_i64_i32() {
    let max_active: i64 = kani::any();
    let max_attempts: i32 = kani::any();
    let max_rounds: i32 = kani::any();

    match GoalGuardrails::new(max_active, max_attempts, max_rounds) {
        Ok(gg) => {
            assert!(max_active > 0 && max_attempts > 0 && max_rounds > 0);
            let usage = GoalUsage {
                active_secs: kani::any(),
                attempts: kani::any(),
                review_rounds: kani::any(),
            };
            match gg.evaluate(usage) {
                Err(GuardrailError::NegativeMeasurement) => {
                    assert!(usage.active_secs < 0 || usage.attempts < 0 || usage.review_rounds < 0);
                }
                Ok(GoalGuardrailStatus::WithinAllowance) => {
                    assert!(
                        usage.active_secs >= 0
                            && usage.active_secs < max_active
                            && usage.attempts >= 0
                            && usage.attempts < max_attempts
                            && usage.review_rounds >= 0
                            && usage.review_rounds < max_rounds
                    );
                }
                Ok(GoalGuardrailStatus::Exceeded { reasons }) => {
                    assert!(!reasons.is_empty());
                    assert!(
                        reasons.contains(&GoalLimitExceeded::MaxActiveSecs)
                            == (usage.active_secs >= max_active)
                    );
                    assert!(
                        reasons.contains(&GoalLimitExceeded::MaxAttempts)
                            == (usage.attempts >= max_attempts)
                    );
                    assert!(
                        reasons.contains(&GoalLimitExceeded::MaxReviewRounds)
                            == (usage.review_rounds >= max_rounds)
                    );
                }
                Err(_) => unreachable!(),
            }
        }
        Err(GuardrailError::InvalidGoalAllowances) => {
            assert!(max_active <= 0 || max_attempts <= 0 || max_rounds <= 0);
        }
        Err(_) => unreachable!(),
    }
}

/// Bounded 3-axis bitmask scope mirroring `PolicyScope` (`repos`, `envs`, `actions`)
/// without `BTreeSet` / `driftsort` CBMC overhead.
#[derive(Clone, Copy, PartialEq, Eq)]
struct BitScope {
    repos: u8,
    envs: u8,
    actions: u16,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GoalStatus {
    Active,
    Stopped,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct GoalRecord {
    status: GoalStatus,
    scope: BitScope,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct ChildDispatch {
    scope: BitScope,
}

impl BitScope {
    const fn is_subset_of(self, parent: Self) -> bool {
        (self.repos & !parent.repos) == 0
            && (self.envs & !parent.envs) == 0
            && (self.actions & !parent.actions) == 0
    }

    const fn validate_narrowing(self, parent: Self) -> Result<(), (u8, u8, u16)> {
        let unauth_r = self.repos & !parent.repos;
        let unauth_e = self.envs & !parent.envs;
        let unauth_a = self.actions & !parent.actions;
        if unauth_r != 0 || unauth_e != 0 || unauth_a != 0 {
            Err((unauth_r, unauth_e, unauth_a))
        } else {
            Ok(())
        }
    }

    const fn intersect(self, other: Self) -> Self {
        Self {
            repos: self.repos & other.repos,
            envs: self.envs & other.envs,
            actions: self.actions & other.actions,
        }
    }
}

fn any_scope() -> BitScope {
    BitScope {
        repos: kani::any(),
        envs: kani::any(),
        actions: kani::any::<u16>() & 0x07FF, // 11 canonical ActionType bits
    }
}

fn can_dispatch_child(goal: GoalRecord, child: ChildDispatch) -> bool {
    goal.status == GoalStatus::Active && child.scope.validate_narrowing(goal.scope).is_ok()
}

fn stop_goal(goal: GoalRecord) -> GoalRecord {
    GoalRecord {
        status: GoalStatus::Stopped,
        ..goal
    }
}

#[kani::proof]
#[kani::unwind(5)]
fn verify_stop_goal_blocks_all_child_dispatches() {
    let scope = any_scope();
    let active_goal = GoalRecord {
        status: GoalStatus::Active,
        scope,
    };
    let stopped = stop_goal(active_goal);

    // For ANY queued batch of child subtasks (even narrowed ones), zero dispatches start once stopped.
    let mut started = 0usize;
    let mut i = 0usize;
    while i < 3 {
        let child = ChildDispatch { scope: any_scope() };
        assert!(!can_dispatch_child(stopped, child));
        if can_dispatch_child(stopped, child) {
            started += 1;
        }
        i += 1;
    }
    assert!(started == 0);

    // Non-vacuity witness: a narrowed child under an Active goal IS dispatchable,
    // and stop_goal immediately blocks that same child.
    let narrowed = ChildDispatch {
        scope: scope.intersect(any_scope()),
    };
    assert!(can_dispatch_child(active_goal, narrowed));
    assert!(!can_dispatch_child(stopped, narrowed));
}

#[kani::proof]
fn verify_three_axis_scope_narrowing_monotonic_and_transitive() {
    let project = any_scope();
    let goal_req = any_scope();
    let parent_sub_req = any_scope();
    let child_sub_req = any_scope();

    // Intersection (clamping) NEVER widens either operand.
    let clamped = project.intersect(goal_req);
    assert!(clamped.is_subset_of(project));
    assert!(clamped.is_subset_of(goal_req));
    assert!(clamped.validate_narrowing(project).is_ok());
    assert!(clamped.validate_narrowing(goal_req).is_ok());

    // Widening ANY single axis (repo, env, or action) MUST be rejected with exact unauthorized bits.
    match goal_req.validate_narrowing(project) {
        Ok(()) => {
            assert!(goal_req.is_subset_of(project));
        }
        Err((ur, ue, ua)) => {
            assert!(!goal_req.is_subset_of(project));
            assert!((ur | ue) != 0 || ua != 0);
            assert!(ur == (goal_req.repos & !project.repos));
            assert!(ue == (goal_req.envs & !project.envs));
            assert!(ua == (goal_req.actions & !project.actions));
        }
    }

    // Transitivity across Project -> Goal -> ParentSubtask -> ChildSubtask:
    // if every decomposition edge narrows, leaf is guaranteed within goal and project.
    if goal_req.validate_narrowing(project).is_ok()
        && parent_sub_req.validate_narrowing(goal_req).is_ok()
        && child_sub_req.validate_narrowing(parent_sub_req).is_ok()
    {
        assert!(child_sub_req.is_subset_of(goal_req));
        assert!(child_sub_req.is_subset_of(project));
        assert!(child_sub_req.validate_narrowing(project).is_ok());
    }
}
