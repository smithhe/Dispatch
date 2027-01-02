use crate::domain::execution_locks::{
    ExecutionRequestEligibilityError, SlotAcquireContext, SlotAcquireRejection, check_acquire_slot,
    check_execution_request_eligibility,
};
use crate::domain::guardrails::{
    ExecutionGuardrailStatus, GuardrailKernelError, LIMIT_MAX_ACTIVE_SECS, LIMIT_MAX_ATTEMPTS,
    LIMIT_MAX_REVIEW_ROUNDS, ProjectUsageKernel, evaluate_execution_guardrails,
    evaluate_project_guardrails_mask, validate_execution_guardrails, validate_project_guardrails,
};
use crate::domain::policy_scope::{
    ActionType, EnvBinding, EnvironmentTier, ScopeAuthorizationContext, ScopeAuthorizationError,
    ScopeNarrowingError, check_policy_scope_narrowing, check_scope_authorization,
    check_scope_narrowing, env_binding_allowed, intersect_action_masks, slice_contains,
};

fn any_tier() -> EnvironmentTier {
    let idx: u8 = kani::any();
    kani::assume((idx as usize) < EnvironmentTier::ALL.len());
    EnvironmentTier::ALL[idx as usize]
}

fn any_action() -> ActionType {
    let idx: u8 = kani::any();
    kani::assume((idx as usize) < ActionType::ALL.len());
    ActionType::ALL[idx as usize]
}

/// Direct production proof over `policy_scope::ActionType`.
#[kani::proof]
fn verify_action_type_classification_invariants() {
    let action = any_action();

    assert!(action.bit() != 0);
    assert!((action.bit() & (action.bit() - 1)) == 0);
    assert!((action.bit() & !ActionType::ALL_MASK) == 0);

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

/// Direct production proof over `policy_scope::EnvironmentTier`.
#[kani::proof]
#[kani::unwind(16)]
fn verify_environment_tier_predicates_exhaustive() {
    let tier = any_tier();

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

/// Direct production proof over `EnvironmentTier::allows_action` and
/// `policy_scope::check_scope_authorization` across all tiers and all 11 canonical actions.
#[kani::proof]
fn verify_target_environment_action_tier_matrix() {
    let tier = any_tier();
    let action = any_action();

    let allowed = tier.allows_action(action);
    match action {
        ActionType::DeployProduction => {
            assert!(allowed == (tier == EnvironmentTier::Production));
            assert!(allowed == tier.is_production());
        }
        ActionType::DeployStaging => {
            assert!(
                allowed
                    == matches!(
                        tier,
                        EnvironmentTier::Development | EnvironmentTier::Staging
                    )
            );
            assert!(allowed == !tier.is_production());
        }
        _ => {
            assert!(allowed);
        }
    }

    let auth = check_scope_authorization(ScopeAuthorizationContext {
        action,
        action_in_scope: true,
        has_repository: action.requires_repository(),
        repository_in_scope: true,
        environment_tier: action.requires_environment().then_some(tier),
        environment_in_scope: true,
    });
    if action.requires_environment() && !allowed {
        assert!(auth == Err(ScopeAuthorizationError::ActionEnvironmentMismatch));
    } else {
        assert!(auth.is_ok());
    }
}

/// Direct production proof over `guardrails::{validate_execution_guardrails, evaluate_execution_guardrails}`
/// across the ENTIRE 64-bit `i64` domain (zero overflows, zero panics, exact priority order).
#[kani::proof]
fn verify_execution_guardrails_symbolic_i64() {
    let stall: i64 = kani::any();
    let soft: i64 = kani::any();
    let hard: i64 = kani::any();

    match validate_execution_guardrails(stall, soft, hard) {
        Ok(g) => {
            assert!(stall > 0 && stall < soft && soft <= hard);
            assert!(g.stall_timeout_secs() == stall);
            assert!(g.soft_checkpoint_secs() == soft);
            assert!(g.hard_ceiling_secs() == hard);

            let idle: i64 = kani::any();
            let active: i64 = kani::any();
            match evaluate_execution_guardrails(g, idle, active) {
                Err(GuardrailKernelError::NegativeMeasurement) => {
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
        Err(GuardrailKernelError::InvalidExecutionOrdering) => {
            assert!(stall <= 0 || soft <= 0 || hard <= 0 || stall >= soft || soft > hard);
        }
        Err(_) => unreachable!(),
    }
}

/// Direct production proof over `guardrails::{validate_project_guardrails, evaluate_project_guardrails_mask}`
/// across the full `i64` / `i32` domain with zero heap allocation.
#[kani::proof]
fn verify_project_guardrails_symbolic_i64_i32() {
    let max_active: i64 = kani::any();
    let max_attempts: i32 = kani::any();
    let max_rounds: i32 = kani::any();

    match validate_project_guardrails(max_active, max_attempts, max_rounds) {
        Ok(gg) => {
            assert!(max_active > 0 && max_attempts > 0 && max_rounds > 0);
            let usage = ProjectUsageKernel {
                active_secs: kani::any(),
                attempts: kani::any(),
                review_rounds: kani::any(),
            };
            match evaluate_project_guardrails_mask(gg, usage) {
                Err(GuardrailKernelError::NegativeMeasurement) => {
                    assert!(usage.active_secs < 0 || usage.attempts < 0 || usage.review_rounds < 0);
                }
                Ok(0) => {
                    assert!(
                        usage.active_secs >= 0
                            && usage.active_secs < max_active
                            && usage.attempts >= 0
                            && usage.attempts < max_attempts
                            && usage.review_rounds >= 0
                            && usage.review_rounds < max_rounds
                    );
                }
                Ok(mask) => {
                    assert!(mask != 0);
                    assert!(
                        (mask
                            & !(LIMIT_MAX_ACTIVE_SECS
                                | LIMIT_MAX_ATTEMPTS
                                | LIMIT_MAX_REVIEW_ROUNDS))
                            == 0
                    );
                    assert!(
                        ((mask & LIMIT_MAX_ACTIVE_SECS) != 0) == (usage.active_secs >= max_active)
                    );
                    assert!(((mask & LIMIT_MAX_ATTEMPTS) != 0) == (usage.attempts >= max_attempts));
                    assert!(
                        ((mask & LIMIT_MAX_REVIEW_ROUNDS) != 0)
                            == (usage.review_rounds >= max_rounds)
                    );
                }
                Err(_) => unreachable!(),
            }
        }
        Err(GuardrailKernelError::InvalidProjectAllowances) => {
            assert!(max_active <= 0 || max_attempts <= 0 || max_rounds <= 0);
        }
        Err(_) => unreachable!(),
    }
}

#[derive(Clone, Copy)]
struct FixedScopeInput {
    org_id: u8,
    repos: [u8; 2],
    envs: [EnvBinding<u8>; 2],
    actions: u16,
}

fn any_fixed_scope() -> FixedScopeInput {
    let env0 = EnvBinding {
        key: 0,
        tier: any_tier(),
    };
    let env1 = EnvBinding {
        key: 1,
        tier: any_tier(),
    };
    FixedScopeInput {
        org_id: kani::any::<u8>() & 0b11,
        repos: [kani::any::<u8>() & 0b11, kani::any::<u8>() & 0b11],
        envs: [env0, env1],
        actions: kani::any::<u16>() & ActionType::ALL_MASK,
    }
}

/// Direct production proof over `execution_locks::{check_acquire_slot, check_execution_request_eligibility}`
/// and `policy_scope::check_scope_narrowing`: stopping a project blocks ALL child dispatches,
/// even same-org narrowed ones.
#[kani::proof]
#[kani::unwind(4)]
fn verify_stop_project_blocks_all_child_dispatches() {
    let project = any_fixed_scope();

    // When `project_stopped == true`, ANY batch of child dispatches (even same-org, active-agent,
    // narrowed scope) is rejected fail-closed by production `check_acquire_slot`.
    let mut started = 0usize;
    let mut i = 0usize;
    while i < 3 {
        let child = any_fixed_scope();
        let req_ok =
            check_execution_request_eligibility(child.org_id == project.org_id, true).is_ok();
        let scope_ok = check_scope_narrowing(
            &child.org_id,
            &project.org_id,
            &child.repos,
            &project.repos,
            &child.envs,
            &project.envs,
            child.actions,
            project.actions,
        )
        .is_ok();
        let acquire_res = check_acquire_slot(SlotAcquireContext {
            duplicate_exec_id: false,
            project_stopped: true,
            ticket_stopped: false,
            ancestor_ticket_stopped: false,
            ticket_slot_occupied: false,
            agent_slot_occupied: false,
        });
        assert!(acquire_res == Err(SlotAcquireRejection::ProjectStopped));
        if req_ok && scope_ok && acquire_res.is_ok() {
            started += 1;
        }
        i += 1;
    }
    assert!(started == 0);

    // Non-vacuity witness: a same-org narrowed child under an active project passes all
    // production gates; stopping the project immediately blocks it; cross-org fails even active.
    let narrowed_actions = intersect_action_masks(project.actions, kani::any::<u16>());
    assert!(check_execution_request_eligibility(true, true).is_ok());
    assert!(
        check_scope_narrowing(
            &project.org_id,
            &project.org_id,
            &[project.repos[0]],
            &project.repos,
            &[project.envs[0]],
            &project.envs,
            narrowed_actions,
            project.actions,
        )
        .is_ok()
    );
    assert!(
        check_acquire_slot(SlotAcquireContext {
            duplicate_exec_id: false,
            project_stopped: false,
            ticket_stopped: false,
            ancestor_ticket_stopped: false,
            ticket_slot_occupied: false,
            agent_slot_occupied: false,
        })
        .is_ok()
    );

    let other_org = (project.org_id + 1) & 0b11;
    assert!(
        check_execution_request_eligibility(other_org == project.org_id, true)
            == Err(ExecutionRequestEligibilityError::CrossOrgDispatch)
    );
    assert!(
        check_scope_narrowing(
            &other_org,
            &project.org_id,
            &[project.repos[0]],
            &project.repos,
            &[project.envs[0]],
            &project.envs,
            narrowed_actions,
            project.actions,
        ) == Err(ScopeNarrowingError::OrgMismatch)
    );
}

/// Direct production proof over `policy_scope::{check_scope_narrowing, check_policy_scope_narrowing,
/// intersect_action_masks}` verifying clamping safety, org isolation, tier-spoofing rejection,
/// and 4-level narrowing transitivity.
#[kani::proof]
#[kani::unwind(3)]
fn verify_three_axis_scope_narrowing_org_and_tier_invariants() {
    let product = any_fixed_scope();
    let project_req = any_fixed_scope();
    let parent_sub_req = any_fixed_scope();
    let child_sub_req = any_fixed_scope();

    // 1. Clamping (intersection) NEVER widens either operand (including empty child scope).
    let clamped_actions = intersect_action_masks(product.actions, project_req.actions);
    assert!(
        check_policy_scope_narrowing(
            &[],
            &product.repos,
            &[],
            &product.envs,
            clamped_actions,
            product.actions,
        )
        .is_ok()
    );
    assert!(
        check_policy_scope_narrowing(
            &[],
            &project_req.repos,
            &[],
            &project_req.envs,
            clamped_actions,
            project_req.actions,
        )
        .is_ok()
    );
    if slice_contains(&project_req.repos, &product.repos[0])
        && env_binding_allowed(&product.envs[0], &project_req.envs)
    {
        assert!(
            check_policy_scope_narrowing(
                &[product.repos[0]],
                &product.repos,
                &[product.envs[0]],
                &product.envs,
                clamped_actions,
                product.actions,
            )
            .is_ok()
        );
        assert!(
            check_policy_scope_narrowing(
                &[product.repos[0]],
                &project_req.repos,
                &[product.envs[0]],
                &project_req.envs,
                clamped_actions,
                project_req.actions,
            )
            .is_ok()
        );
    }

    // 2. Org mismatch or widening ANY axis is rejected fail-closed.
    let res = check_scope_narrowing(
        &project_req.org_id,
        &product.org_id,
        &project_req.repos,
        &product.repos,
        &project_req.envs,
        &product.envs,
        project_req.actions,
        product.actions,
    );
    match res {
        Ok(()) => {
            assert!(project_req.org_id == product.org_id);
            assert!((project_req.actions & !product.actions) == 0);
        }
        Err(ScopeNarrowingError::OrgMismatch) => {
            assert!(project_req.org_id != product.org_id);
        }
        Err(ScopeNarrowingError::ScopeWidened {
            has_unauthorized_repos,
            has_unauthorized_envs,
            unauthorized_actions_mask,
        }) => {
            assert!(project_req.org_id == product.org_id);
            assert!(
                has_unauthorized_repos || has_unauthorized_envs || unauthorized_actions_mask != 0
            );
            assert!(unauthorized_actions_mask == (project_req.actions & !product.actions));
        }
    }

    // 3. Explicit tier-spoofing guard: same org and same environment key under a different
    //    `EnvironmentTier` is ALWAYS rejected.
    let mut spoofed_envs = product.envs;
    spoofed_envs[0].tier = match product.envs[0].tier {
        EnvironmentTier::Development => EnvironmentTier::Production,
        EnvironmentTier::Staging => EnvironmentTier::Production,
        EnvironmentTier::Production => EnvironmentTier::Staging,
    };
    assert!(matches!(
        check_scope_narrowing(
            &product.org_id,
            &product.org_id,
            &product.repos,
            &product.repos,
            &spoofed_envs,
            &product.envs,
            product.actions,
            product.actions,
        ),
        Err(ScopeNarrowingError::ScopeWidened {
            has_unauthorized_envs: true,
            ..
        })
    ));

    // 4. Transitivity across Product -> Project -> ParentSubtask -> ChildSubtask.
    let e1 = check_scope_narrowing(
        &project_req.org_id,
        &product.org_id,
        &project_req.repos,
        &product.repos,
        &project_req.envs,
        &product.envs,
        project_req.actions,
        product.actions,
    );
    let e2 = check_scope_narrowing(
        &parent_sub_req.org_id,
        &project_req.org_id,
        &parent_sub_req.repos,
        &project_req.repos,
        &parent_sub_req.envs,
        &project_req.envs,
        parent_sub_req.actions,
        project_req.actions,
    );
    let e3 = check_scope_narrowing(
        &child_sub_req.org_id,
        &parent_sub_req.org_id,
        &child_sub_req.repos,
        &parent_sub_req.repos,
        &child_sub_req.envs,
        &parent_sub_req.envs,
        child_sub_req.actions,
        parent_sub_req.actions,
    );
    if e1.is_ok() && e2.is_ok() && e3.is_ok() {
        assert!(child_sub_req.org_id == product.org_id);
        assert!(
            check_scope_narrowing(
                &child_sub_req.org_id,
                &project_req.org_id,
                &child_sub_req.repos,
                &project_req.repos,
                &child_sub_req.envs,
                &project_req.envs,
                child_sub_req.actions,
                project_req.actions,
            )
            .is_ok()
        );
        assert!(
            check_scope_narrowing(
                &child_sub_req.org_id,
                &product.org_id,
                &child_sub_req.repos,
                &product.repos,
                &child_sub_req.envs,
                &product.envs,
                child_sub_req.actions,
                product.actions,
            )
            .is_ok()
        );
    }
}
