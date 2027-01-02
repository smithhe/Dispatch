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
    check_scope_narrowing, check_unique_env_tiers, env_binding_allowed, intersect_action_masks,
    slice_contains,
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
    let idx: u8 = kani::any();
    kani::assume((idx as usize) < ActionType::ALL.len());
    let action = ActionType::ALL[idx as usize];

    assert!(action.bit() == (1u16 << idx));
    assert!(ActionType::from_lowest_bit(action.bit()) == Some(action));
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
    assert!(((ActionType::PRIVILEGED_MASK & action.bit()) != 0) == action.is_privileged());
    assert!((ActionType::PRIVILEGED_MASK & !ActionType::ALL_MASK) == 0);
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
    let expected_tier_allows = match action {
        ActionType::DeployProduction => {
            assert!(allowed == (tier == EnvironmentTier::Production));
            assert!(allowed == tier.is_production());
            tier == EnvironmentTier::Production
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
            matches!(
                tier,
                EnvironmentTier::Development | EnvironmentTier::Staging
            )
        }
        _ => {
            assert!(allowed);
            true
        }
    };

    let action_in_scope: bool = kani::any();
    let has_repository: bool = kani::any();
    let repository_in_scope: bool = kani::any();
    let has_environment: bool = kani::any();
    let environment_in_scope: bool = kani::any();
    let environment_tier = has_environment.then_some(tier);

    let auth = check_scope_authorization(ScopeAuthorizationContext {
        action,
        action_in_scope,
        has_repository,
        repository_in_scope,
        environment_tier,
        environment_in_scope,
    });
    let expected_auth = if !action_in_scope {
        Err(ScopeAuthorizationError::ActionNotAllowed)
    } else if action.requires_repository() && !has_repository {
        Err(ScopeAuthorizationError::MissingRepositoryTarget)
    } else if has_repository && !repository_in_scope {
        Err(ScopeAuthorizationError::RepositoryNotAllowed)
    } else if action.requires_environment() && !has_environment {
        Err(ScopeAuthorizationError::MissingEnvironmentTarget)
    } else if has_environment && !expected_tier_allows {
        Err(ScopeAuthorizationError::ActionEnvironmentMismatch)
    } else if has_environment && !environment_in_scope {
        Err(ScopeAuthorizationError::EnvironmentNotAllowed)
    } else {
        Ok(())
    };
    assert!(auth == expected_auth);
}

/// Direct production proof over `policy_scope::check_unique_env_tiers`:
/// detects the lexicographically first conflicting `(i, j)` pair sharing a key with
/// differing [`EnvironmentTier`]s and accepts duplicate identical `(key, tier)` entries.
#[kani::proof]
#[kani::unwind(5)]
fn verify_check_unique_env_tiers_conflict_detection() {
    let envs = [
        EnvBinding {
            key: kani::any::<u8>() & 0b11,
            tier: any_tier(),
        },
        EnvBinding {
            key: kani::any::<u8>() & 0b11,
            tier: any_tier(),
        },
        EnvBinding {
            key: kani::any::<u8>() & 0b11,
            tier: any_tier(),
        },
    ];
    let len: usize = kani::any();
    kani::assume(len <= envs.len());
    let slice = &envs[..len];

    let c01 = len > 1 && envs[0].key == envs[1].key && envs[0].tier != envs[1].tier;
    let c02 = len > 2 && envs[0].key == envs[2].key && envs[0].tier != envs[2].tier;
    let c12 = len > 2 && envs[1].key == envs[2].key && envs[1].tier != envs[2].tier;
    let expected = if c01 {
        Err((0, 1))
    } else if c02 {
        Err((0, 2))
    } else if c12 {
        Err((1, 2))
    } else {
        Ok(())
    };
    assert!(check_unique_env_tiers(slice) == expected);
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
    let key0 = kani::any::<u8>() & 0b11;
    let key1 = kani::any::<u8>() & 0b11;
    kani::assume(key0 != key1);
    let env0 = EnvBinding {
        key: key0,
        tier: any_tier(),
    };
    let env1 = EnvBinding {
        key: key1,
        tier: any_tier(),
    };
    FixedScopeInput {
        org_id: kani::any::<u8>() & 0b11,
        repos: [kani::any::<u8>() & 0b11, kani::any::<u8>() & 0b11],
        envs: [env0, env1],
        actions: kani::any::<u16>() & ActionType::ALL_MASK,
    }
}

fn spec_repo_in_slice(repo: u8, parent_repos: &[u8; 2]) -> bool {
    parent_repos[0] == repo || parent_repos[1] == repo
}

fn spec_all_repos_subset(child_repos: &[u8; 2], parent_repos: &[u8; 2]) -> bool {
    spec_repo_in_slice(child_repos[0], parent_repos)
        && spec_repo_in_slice(child_repos[1], parent_repos)
}

fn spec_env_in_slice(env: EnvBinding<u8>, parent_envs: &[EnvBinding<u8>; 2]) -> bool {
    (parent_envs[0].key == env.key && parent_envs[0].tier == env.tier)
        || (parent_envs[1].key == env.key && parent_envs[1].tier == env.tier)
}

fn spec_all_envs_subset(
    child_envs: &[EnvBinding<u8>; 2],
    parent_envs: &[EnvBinding<u8>; 2],
) -> bool {
    spec_env_in_slice(child_envs[0], parent_envs) && spec_env_in_slice(child_envs[1], parent_envs)
}

/// Direct production proof over `execution_locks::{check_acquire_slot, check_execution_request_eligibility}`
/// and `policy_scope::check_scope_narrowing`: stopping a project blocks ALL child dispatches,
/// even same-org narrowed ones, and inactive or cross-org requests are rejected fail-closed.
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
        let same_org = child.org_id == project.org_id;
        let agent_active: bool = kani::any();
        let req_res = check_execution_request_eligibility(same_org, agent_active);
        let expected_req = if !same_org {
            Err(ExecutionRequestEligibilityError::CrossOrgDispatch)
        } else if !agent_active {
            Err(ExecutionRequestEligibilityError::AgentNotActive)
        } else {
            Ok(())
        };
        assert!(req_res == expected_req);
        let req_ok = req_res.is_ok();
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
        let duplicate_exec_id: bool = kani::any();
        let ticket_stopped: bool = kani::any();
        let ancestor_ticket_stopped: bool = kani::any();
        let ticket_slot_occupied: bool = kani::any();
        let agent_slot_occupied: bool = kani::any();
        let acquire_res = check_acquire_slot(SlotAcquireContext {
            duplicate_exec_id,
            project_stopped: true,
            ticket_stopped,
            ancestor_ticket_stopped,
            ticket_slot_occupied,
            agent_slot_occupied,
        });
        let expected_acquire = if duplicate_exec_id {
            Err(SlotAcquireRejection::DuplicateExecutionId)
        } else {
            Err(SlotAcquireRejection::ProjectStopped)
        };
        assert!(acquire_res == expected_acquire);
        if req_ok && scope_ok && acquire_res.is_ok() {
            started += 1;
        }
        i += 1;
    }
    assert!(started == 0);

    // Non-vacuity witness: a same-org narrowed child under an active project passes all
    // production gates iff `agent_active == true`; inactive agents and cross-org requests
    // fail closed even when the project is active.
    let narrowed_actions = intersect_action_masks(project.actions, kani::any::<u16>());
    let witness_active: bool = kani::any();
    let witness_elig = check_execution_request_eligibility(true, witness_active);
    if witness_active {
        assert!(witness_elig.is_ok());
    } else {
        assert!(witness_elig == Err(ExecutionRequestEligibilityError::AgentNotActive));
    }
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
    let cross_org_active: bool = kani::any();
    assert!(
        check_execution_request_eligibility(other_org == project.org_id, cross_org_active)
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
/// intersect_action_masks}` verifying clamping safety, org isolation, independent repo & env
/// membership checks, tier-spoofing rejection, and 4-level narrowing transitivity.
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
    let repo0_in_project = spec_repo_in_slice(product.repos[0], &project_req.repos);
    let env0_in_project = spec_env_in_slice(product.envs[0], &project_req.envs);
    assert!(slice_contains(&project_req.repos, &product.repos[0]) == repo0_in_project);
    assert!(env_binding_allowed(&product.envs[0], &project_req.envs) == env0_in_project);
    if repo0_in_project && env0_in_project {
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

    // 2. Org mismatch or widening ANY axis is rejected fail-closed, verified independently
    //    element-by-element across repositories, environments (keys & tiers), and actions.
    let expected_unauth_repos = !spec_all_repos_subset(&project_req.repos, &product.repos);
    let expected_unauth_envs = !spec_all_envs_subset(&project_req.envs, &product.envs);
    let expected_unauth_actions = project_req.actions & !product.actions;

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
            assert!(!expected_unauth_repos);
            assert!(!expected_unauth_envs);
            assert!(expected_unauth_actions == 0);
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
            assert!(has_unauthorized_repos == expected_unauth_repos);
            assert!(has_unauthorized_envs == expected_unauth_envs);
            assert!(unauthorized_actions_mask == expected_unauth_actions);
            assert!(
                has_unauthorized_repos || has_unauthorized_envs || unauthorized_actions_mask != 0
            );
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
    assert!(
        check_scope_narrowing(
            &product.org_id,
            &product.org_id,
            &product.repos,
            &product.repos,
            &spoofed_envs,
            &product.envs,
            product.actions,
            product.actions,
        ) == Err(ScopeNarrowingError::ScopeWidened {
            has_unauthorized_repos: false,
            has_unauthorized_envs: true,
            unauthorized_actions_mask: 0,
        })
    );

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
        assert!(spec_all_repos_subset(&child_sub_req.repos, &product.repos));
        assert!(spec_all_envs_subset(&child_sub_req.envs, &product.envs));
        assert!((child_sub_req.actions & !product.actions) == 0);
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
