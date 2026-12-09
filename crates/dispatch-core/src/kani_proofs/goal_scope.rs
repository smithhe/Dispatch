use crate::domain::ActionType;
use crate::guardrails::{
    ExecutionGuardrailStatus, ExecutionGuardrails, GoalGuardrailStatus, GoalGuardrails,
    GoalLimitExceeded, GoalUsage, GuardrailError,
};
use crate::policy::{EnvironmentTier, TargetEnvironment};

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
        assert!(action.is_privileged());
    }
    // Repository actions and environment actions are disjoint in the current action taxonomy.
    assert!(!(action.requires_repository() && action.requires_environment()));
    if action.requires_environment() {
        assert!(action.is_mutating());
    }
    let expected_privileged = matches!(
        action,
        ActionType::MergePullRequest
            | ActionType::DeployProduction
            | ActionType::ModifyInfrastructure
    );
    assert!(action.is_privileged() == expected_privileged);
    if action.is_privileged() {
        assert!(action.is_mutating());
    }
}

/// Direct production proof over `crates/dispatch-core/src/policy.rs::EnvironmentTier`.
#[kani::proof]
#[kani::unwind(16)]
fn verify_environment_tier_predicates_exhaustive() {
    let idx: u8 = kani::any();
    kani::assume((idx as usize) < EnvironmentTier::ALL.len());
    let tier = EnvironmentTier::ALL[idx as usize];

    assert!(tier.is_production() == (tier == EnvironmentTier::Production));
    let expected: &[u8] = match tier {
        EnvironmentTier::Development => b"development",
        EnvironmentTier::Staging => b"staging",
        EnvironmentTier::Production => b"production",
    };
    let actual = tier.as_str().as_bytes();
    assert!(actual.len() == expected.len());
    let mut i = 0;
    while i < expected.len() {
        assert!(actual[i] == expected[i]);
        i += 1;
    }
}

/// Direct production proof over `TargetEnvironment::allows_action` across all built-in
/// environment constructors and all 11 canonical `ActionType` variants.
#[kani::proof]
#[kani::unwind(4)]
fn verify_target_environment_action_tier_matrix() {
    let env_idx: u8 = kani::any();
    kani::assume(env_idx < 4);
    let env = match env_idx {
        0 => TargetEnvironment::local(),
        1 => TargetEnvironment::development(),
        2 => TargetEnvironment::staging(),
        _ => TargetEnvironment::production(),
    };

    let act_idx: u8 = kani::any();
    kani::assume((act_idx as usize) < ALL_ACTIONS.len());
    let action = ALL_ACTIONS[act_idx as usize];

    let allowed = env.allows_action(action);
    match action {
        ActionType::DeployProduction => {
            assert!(allowed == (env.tier() == EnvironmentTier::Production));
            assert!(allowed == env.is_production());
        }
        ActionType::DeployStaging => {
            assert!(
                allowed
                    == matches!(
                        env.tier(),
                        EnvironmentTier::Development | EnvironmentTier::Staging
                    )
            );
            assert!(allowed == !env.is_production());
        }
        _ => {
            assert!(allowed);
        }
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

const MAX_ENVS: usize = 3;

/// Bounded 3-axis bitmask scope mirroring `PolicyScope` (`repos`, tier-tagged `envs`, `actions`)
/// without `BTreeSet` / `driftsort` CBMC overhead.
///
/// Each environment slot `i` holds `Option<EnvironmentTier>`: `None` means environment `i` is not
/// in the scope, and `Some(tier)` binds environment `i` uniquely to `tier` (mirroring
/// `validate_unique_environment_names`).
#[derive(Clone, Copy, PartialEq, Eq)]
struct BitScope {
    repos: u8,
    env_tiers: [Option<EnvironmentTier>; MAX_ENVS],
    actions: u16,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct OrgBoundScope {
    org_id: u8,
    scope: BitScope,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NarrowError {
    OrgMismatch,
    ScopeWidened {
        unauth_repos: u8,
        unauth_envs_mask: u8,
        unauth_actions: u16,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GoalStatus {
    Active,
    Stopped,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct GoalRecord {
    org_id: u8,
    status: GoalStatus,
    scope: BitScope,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct ChildDispatch {
    org_id: u8,
    scope: BitScope,
}

impl BitScope {
    fn unauth_envs_mask(self, parent: Self) -> u8 {
        let mut mask = 0u8;
        let mut i = 0;
        while i < MAX_ENVS {
            if let Some(child_tier) = self.env_tiers[i] {
                if parent.env_tiers[i] != Some(child_tier) {
                    mask |= 1u8 << i;
                }
            }
            i += 1;
        }
        mask
    }

    fn is_subset_of(self, parent: Self) -> bool {
        (self.repos & !parent.repos) == 0
            && self.unauth_envs_mask(parent) == 0
            && (self.actions & !parent.actions) == 0
    }

    fn validate_narrowing(self, parent: Self) -> Result<(), (u8, u8, u16)> {
        let unauth_r = self.repos & !parent.repos;
        let unauth_e = self.unauth_envs_mask(parent);
        let unauth_a = self.actions & !parent.actions;
        if unauth_r != 0 || unauth_e != 0 || unauth_a != 0 {
            Err((unauth_r, unauth_e, unauth_a))
        } else {
            Ok(())
        }
    }

    fn intersect(self, other: Self) -> Self {
        let mut env_tiers = [None; MAX_ENVS];
        let mut i = 0;
        while i < MAX_ENVS {
            if self.env_tiers[i] == other.env_tiers[i] {
                env_tiers[i] = self.env_tiers[i];
            }
            i += 1;
        }
        Self {
            repos: self.repos & other.repos,
            env_tiers,
            actions: self.actions & other.actions,
        }
    }
}

impl OrgBoundScope {
    fn validate_narrowing(self, parent: Self) -> Result<(), NarrowError> {
        if self.org_id != parent.org_id {
            return Err(NarrowError::OrgMismatch);
        }
        match self.scope.validate_narrowing(parent.scope) {
            Ok(()) => Ok(()),
            Err((unauth_repos, unauth_envs_mask, unauth_actions)) => {
                Err(NarrowError::ScopeWidened {
                    unauth_repos,
                    unauth_envs_mask,
                    unauth_actions,
                })
            }
        }
    }
}

fn any_opt_tier() -> Option<EnvironmentTier> {
    match kani::any::<u8>() & 0b11 {
        0 => None,
        1 => Some(EnvironmentTier::Development),
        2 => Some(EnvironmentTier::Staging),
        _ => Some(EnvironmentTier::Production),
    }
}

fn any_scope() -> BitScope {
    BitScope {
        repos: kani::any(),
        env_tiers: [any_opt_tier(), any_opt_tier(), any_opt_tier()],
        actions: kani::any::<u16>() & 0x07FF, // 11 canonical ActionType bits
    }
}

fn any_org_scope() -> OrgBoundScope {
    OrgBoundScope {
        org_id: kani::any::<u8>() & 0b11,
        scope: any_scope(),
    }
}

fn can_dispatch_child(goal: GoalRecord, child: ChildDispatch) -> bool {
    goal.status == GoalStatus::Active
        && child.org_id == goal.org_id
        && child.scope.validate_narrowing(goal.scope).is_ok()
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
    let org_id: u8 = kani::any::<u8>() & 0b11;
    let scope = any_scope();
    let active_goal = GoalRecord {
        org_id,
        status: GoalStatus::Active,
        scope,
    };
    let stopped = stop_goal(active_goal);

    // For ANY queued batch of child subtasks (even same-org narrowed ones), zero dispatches start once stopped.
    let mut started = 0usize;
    let mut i = 0usize;
    while i < 3 {
        let child = ChildDispatch {
            org_id: kani::any::<u8>() & 0b11,
            scope: any_scope(),
        };
        assert!(!can_dispatch_child(stopped, child));
        if can_dispatch_child(stopped, child) {
            started += 1;
        }
        i += 1;
    }
    assert!(started == 0);

    // Non-vacuity witness: a same-org narrowed child under an Active goal IS dispatchable,
    // stop_goal immediately blocks it, and a cross-org copy is blocked even while Active.
    let narrowed_scope = scope.intersect(any_scope());
    let narrowed = ChildDispatch {
        org_id,
        scope: narrowed_scope,
    };
    assert!(can_dispatch_child(active_goal, narrowed));
    assert!(!can_dispatch_child(stopped, narrowed));

    let other_org = (org_id + 1) & 0b11;
    let cross_org = ChildDispatch {
        org_id: other_org,
        scope: narrowed_scope,
    };
    assert!(!can_dispatch_child(active_goal, cross_org));
}

#[kani::proof]
#[kani::unwind(5)]
fn verify_three_axis_scope_narrowing_org_and_tier_invariants() {
    let project = any_org_scope();
    let goal_req = any_org_scope();
    let parent_sub_req = any_org_scope();
    let child_sub_req = any_org_scope();

    // Intersection (clamping) NEVER widens either operand and preserves matching environment tiers.
    let clamped = project.scope.intersect(goal_req.scope);
    assert!(clamped.is_subset_of(project.scope));
    assert!(clamped.is_subset_of(goal_req.scope));
    assert!(clamped.validate_narrowing(project.scope).is_ok());
    assert!(clamped.validate_narrowing(goal_req.scope).is_ok());

    // Org mismatch or widening ANY axis (including tier spoofing on the same environment slot)
    // MUST be rejected fail-closed.
    match goal_req.validate_narrowing(project) {
        Ok(()) => {
            assert!(goal_req.org_id == project.org_id);
            assert!(goal_req.scope.is_subset_of(project.scope));
        }
        Err(NarrowError::OrgMismatch) => {
            assert!(goal_req.org_id != project.org_id);
        }
        Err(NarrowError::ScopeWidened {
            unauth_repos,
            unauth_envs_mask,
            unauth_actions,
        }) => {
            assert!(goal_req.org_id == project.org_id);
            assert!(!goal_req.scope.is_subset_of(project.scope));
            assert!((unauth_repos | unauth_envs_mask) != 0 || unauth_actions != 0);
            assert!(unauth_repos == (goal_req.scope.repos & !project.scope.repos));
            assert!(unauth_envs_mask == goal_req.scope.unauth_envs_mask(project.scope));
            assert!(unauth_actions == (goal_req.scope.actions & !project.scope.actions));
        }
    }

    // Explicit tier-spoofing guard: same environment slot claimed under a different EnvironmentTier
    // is NEVER permitted by narrowing, even within the same organization.
    let mut spoofed_scope = project.scope;
    if let Some(existing_tier) = project.scope.env_tiers[0] {
        let different_tier = match existing_tier {
            EnvironmentTier::Development => EnvironmentTier::Production,
            EnvironmentTier::Staging => EnvironmentTier::Production,
            EnvironmentTier::Production => EnvironmentTier::Staging,
        };
        spoofed_scope.env_tiers[0] = Some(different_tier);
        let spoofed = OrgBoundScope {
            org_id: project.org_id,
            scope: spoofed_scope,
        };
        assert!(matches!(
            spoofed.validate_narrowing(project),
            Err(NarrowError::ScopeWidened {
                unauth_envs_mask,
                ..
            }) if (unauth_envs_mask & 1) == 1
        ));
    }

    // Transitivity across Project -> Goal -> ParentSubtask -> ChildSubtask:
    // if every decomposition edge narrows, leaf is guaranteed within goal and project with matching org_id.
    if goal_req.validate_narrowing(project).is_ok()
        && parent_sub_req.validate_narrowing(goal_req).is_ok()
        && child_sub_req.validate_narrowing(parent_sub_req).is_ok()
    {
        assert!(child_sub_req.org_id == project.org_id);
        assert!(child_sub_req.scope.is_subset_of(goal_req.scope));
        assert!(child_sub_req.scope.is_subset_of(project.scope));
        assert!(child_sub_req.validate_narrowing(project).is_ok());
    }
}
