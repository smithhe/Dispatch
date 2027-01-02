//! Unit tests for policy targets, scope narrowing, authorization, and hierarchy validation.

use std::collections::BTreeSet;

use crate::domain::ActionType;
use crate::ids::{OrgId, ProductId, ProjectId, TicketId};

use super::{
    EnvironmentTier, PolicyError, PolicyScope, ProductPolicy, ProjectScope, RepoIdentifier,
    ScopeCheck, SubtaskScope, TargetEnvironment,
};

fn sample_product_policy() -> ProductPolicy {
    let scope = PolicyScope::new(
        [
            RepoIdentifier::parse("Acme/Dispatch").unwrap(),
            RepoIdentifier::parse("acme/docs").unwrap(),
        ],
        [
            TargetEnvironment::development(),
            TargetEnvironment::staging(),
        ],
        [
            ActionType::ReadRepo,
            ActionType::CreateBranch,
            ActionType::PushCode,
            ActionType::OpenPullRequest,
            ActionType::RunTests,
            ActionType::DeployStaging,
        ],
    )
    .unwrap();
    ProductPolicy::new(
        OrgId::new("org_acme").unwrap(),
        ProductId::new("prod_dispatch").unwrap(),
        scope,
    )
}

#[test]
fn repo_and_environment_identifiers_normalize_and_reject_invalid() {
    let repo = RepoIdentifier::parse("ExampleOrg/My-Repo.rs").unwrap();
    assert_eq!(repo.as_str(), "exampleorg/my-repo.rs");
    assert_eq!(repo.owner(), "exampleorg");
    assert_eq!(repo.repo(), "my-repo.rs");

    for bad in [
        "noslash",
        "a/b/c",
        "-bad/repo",
        "owner/..",
        "owner/.",
        "owner/bad repo",
    ] {
        assert_eq!(
            RepoIdentifier::parse(bad),
            Err(PolicyError::InvalidRepository)
        );
    }

    let env = TargetEnvironment::new("Staging-US-1", EnvironmentTier::Staging).unwrap();
    assert_eq!(env.name(), "staging-us-1");
    assert_eq!(env.as_str(), "staging-us-1");
    assert_eq!(env.tier(), EnvironmentTier::Staging);
    assert!(!env.is_production());
    for bad in ["", "-bad", "bad-", "has space", "a/b"] {
        assert_eq!(
            TargetEnvironment::new(bad, EnvironmentTier::Staging),
            Err(PolicyError::InvalidEnvironment)
        );
    }
}

#[test]
fn project_and_subtask_decomposition_allows_narrowing_and_rejects_widening() {
    let product = sample_product_policy();

    // Project narrows product scope to one repo, staging only, and PR actions.
    let project_scope = ProjectScope::derive(
        ProjectId::new("proj_1").unwrap(),
        &product,
        PolicyScope::new(
            [RepoIdentifier::parse("acme/dispatch").unwrap()],
            [TargetEnvironment::staging()],
            [
                ActionType::ReadRepo,
                ActionType::CreateBranch,
                ActionType::PushCode,
                ActionType::RunTests,
            ],
        )
        .unwrap(),
    )
    .expect("narrowed project scope valid");

    // Subtask narrows further to read + tests only.
    let subtask_scope = SubtaskScope::derive(
        TicketId::new("ticket_1").unwrap(),
        &project_scope,
        PolicyScope::new(
            [RepoIdentifier::parse("acme/dispatch").unwrap()],
            [],
            [ActionType::ReadRepo, ActionType::RunTests],
        )
        .unwrap(),
    )
    .expect("narrowed subtask scope valid");

    // Nested child subtask cannot widen back to PushCode (even though project allowed PushCode!).
    let err = subtask_scope
        .narrow_child(
            TicketId::new("ticket_1a").unwrap(),
            PolicyScope::new(
                [RepoIdentifier::parse("acme/dispatch").unwrap()],
                [],
                [ActionType::ReadRepo, ActionType::PushCode],
            )
            .unwrap(),
        )
        .expect_err("child cannot widen beyond parent subtask");
    assert_eq!(
        err,
        PolicyError::ScopeWidened {
            unauthorized_repositories: BTreeSet::new(),
            unauthorized_environments: BTreeSet::new(),
            unauthorized_actions: BTreeSet::from([ActionType::PushCode]),
        }
    );

    // Restored nested subtask must be validated against its immediate parent, not just project.
    let nested_child = subtask_scope
        .narrow_child(
            TicketId::new("ticket_1b").unwrap(),
            PolicyScope::new(
                [RepoIdentifier::parse("acme/dispatch").unwrap()],
                [],
                [ActionType::ReadRepo],
            )
            .unwrap(),
        )
        .expect("valid nested child");
    assert_eq!(
        nested_child.parent_ticket_id(),
        Some(&TicketId::new("ticket_1").unwrap())
    );
    assert_eq!(
        nested_child.validate_against_project(&project_scope),
        Err(PolicyError::RequiresParentSubtaskValidation {
            ticket_id: TicketId::new("ticket_1b").unwrap(),
            parent_ticket_id: TicketId::new("ticket_1").unwrap(),
        })
    );
    nested_child
        .validate_against_parent_and_project(&subtask_scope, &project_scope)
        .expect("parent-aware restore validation passes");

    // Tampered restored child that widens back to PushCode (allowed by project, denied by parent)
    // is caught by validate_against_parent().
    let tampered_json = r#"{
        "org_id": "org_acme",
        "ticket_id": "ticket_1b",
        "project_id": "proj_1",
        "product_id": "prod_dispatch",
        "ancestor_ticket_ids": ["ticket_1"],
        "scope": {
            "repositories": ["acme/dispatch"],
            "environments": [],
            "actions": ["read_repo", "push_code"]
        }
    }"#;
    let restored: SubtaskScope = serde_json::from_str(tampered_json).unwrap();
    assert_eq!(
        restored.validate_against_parent(&subtask_scope),
        Err(PolicyError::ScopeWidened {
            unauthorized_repositories: BTreeSet::new(),
            unauthorized_environments: BTreeSet::new(),
            unauthorized_actions: BTreeSet::from([ActionType::PushCode]),
        })
    );

    // Omitting `ancestor_ticket_ids` or `org_id` fails closed on deserialize.
    let missing_ancestors_json = r#"{
        "org_id": "org_acme",
        "ticket_id": "ticket_1b",
        "project_id": "proj_1",
        "product_id": "prod_dispatch",
        "scope": {
            "repositories": ["acme/dispatch"],
            "environments": [],
            "actions": ["read_repo"]
        }
    }"#;
    assert!(serde_json::from_str::<SubtaskScope>(missing_ancestors_json).is_err());

    let missing_org_subtask_json = r#"{
        "ticket_id": "ticket_1b",
        "project_id": "proj_1",
        "product_id": "prod_dispatch",
        "ancestor_ticket_ids": [],
        "scope": {
            "repositories": ["acme/dispatch"],
            "environments": [],
            "actions": ["read_repo"]
        }
    }"#;
    assert!(serde_json::from_str::<SubtaskScope>(missing_org_subtask_json).is_err());

    let missing_org_project_json = r#"{
        "project_id": "proj_1",
        "product_id": "prod_dispatch",
        "scope": {
            "repositories": ["acme/dispatch"],
            "environments": [],
            "actions": ["read_repo"]
        }
    }"#;
    assert!(serde_json::from_str::<ProjectScope>(missing_org_project_json).is_err());

    let missing_org_product_json = r#"{
        "product_id": "prod_dispatch",
        "scope": {
            "repositories": ["acme/dispatch"],
            "environments": [],
            "actions": ["read_repo"]
        }
    }"#;
    assert!(serde_json::from_str::<ProductPolicy>(missing_org_product_json).is_err());

    // Tampered payload with emptied `ancestor_ticket_ids: []` is caught by `validate_restored`
    // when the caller supplies the authoritative persisted parent chain.
    let emptied_ancestors_json = r#"{
        "org_id": "org_acme",
        "ticket_id": "ticket_1b",
        "project_id": "proj_1",
        "product_id": "prod_dispatch",
        "ancestor_ticket_ids": [],
        "scope": {
            "repositories": ["acme/dispatch"],
            "environments": [],
            "actions": ["read_repo", "push_code"]
        }
    }"#;
    let tampered_top: SubtaskScope = serde_json::from_str(emptied_ancestors_json).unwrap();
    assert_eq!(
        tampered_top.validate_restored(&[&subtask_scope], &project_scope),
        Err(PolicyError::ParentSubtaskMismatch {
            ticket_id: TicketId::new("ticket_1b").unwrap(),
            expected: Some(TicketId::new("ticket_1").unwrap()),
            actual: None,
        })
    );

    // Multi-level ancestor chain validation verifies every edge up to the root project.
    let grandchild = nested_child
        .narrow_child(
            TicketId::new("ticket_1c").unwrap(),
            PolicyScope::new(
                [RepoIdentifier::parse("acme/dispatch").unwrap()],
                [],
                [ActionType::ReadRepo],
            )
            .unwrap(),
        )
        .expect("valid grandchild");
    assert!(matches!(
        grandchild.validate_against_parent_and_project(&nested_child, &project_scope),
        Err(PolicyError::RequiresParentSubtaskValidation { .. })
    ));
    assert_eq!(
        grandchild.ancestor_ticket_ids(),
        &[
            TicketId::new("ticket_1b").unwrap(),
            TicketId::new("ticket_1").unwrap(),
        ]
    );
    grandchild
        .validate_chain(&[&nested_child, &subtask_scope], &project_scope)
        .expect("full ancestor chain validates");

    // Self-parenting subtask is rejected on both narrow_child and deserialization.
    assert_eq!(
        subtask_scope.narrow_child(
            TicketId::new("ticket_1").unwrap(),
            subtask_scope.scope().clone()
        ),
        Err(PolicyError::SelfParentSubtask(
            TicketId::new("ticket_1").unwrap()
        ))
    );

    // Project cannot widen into production, another repo, or ModifyInfrastructure.
    let bad_repo = RepoIdentifier::parse("acme/secrets").unwrap();
    let err = ProjectScope::derive(
        ProjectId::new("proj_2").unwrap(),
        &product,
        PolicyScope::new(
            [bad_repo.clone()],
            [TargetEnvironment::production()],
            [ActionType::ModifyInfrastructure],
        )
        .unwrap(),
    )
    .expect_err("widening across all dimensions must fail");
    assert_eq!(
        err,
        PolicyError::ScopeWidened {
            unauthorized_repositories: BTreeSet::from([bad_repo]),
            unauthorized_environments: BTreeSet::from([TargetEnvironment::production()]),
            unauthorized_actions: BTreeSet::from([ActionType::ModifyInfrastructure]),
        }
    );
}

#[test]
fn scope_authorizes_and_intersects_cleanly() {
    let product = sample_product_policy();
    let allowed_check = ScopeCheck {
        action: ActionType::DeployStaging,
        repository: Some(RepoIdentifier::parse("acme/dispatch").unwrap()),
        environment: Some(TargetEnvironment::staging()),
    };
    product.scope.authorizes(&allowed_check).expect("allowed");

    let denied_env = ScopeCheck {
        action: ActionType::DeployStaging,
        repository: Some(RepoIdentifier::parse("acme/dispatch").unwrap()),
        environment: Some(TargetEnvironment::production()),
    };
    assert_eq!(
        product.scope.authorizes(&denied_env),
        Err(PolicyError::ActionEnvironmentMismatch {
            action: ActionType::DeployStaging,
            environment: TargetEnvironment::production(),
        })
    );

    // Omitting required repository or environment targets fails closed (including RunTests).
    let missing_repo = ScopeCheck {
        action: ActionType::PushCode,
        repository: None,
        environment: None,
    };
    assert_eq!(
        product.scope.authorizes(&missing_repo),
        Err(PolicyError::MissingRepositoryTarget(ActionType::PushCode))
    );
    assert_eq!(
        product.scope.authorizes(&ScopeCheck {
            action: ActionType::RunTests,
            repository: None,
            environment: None,
        }),
        Err(PolicyError::MissingRepositoryTarget(ActionType::RunTests))
    );
    let missing_env = ScopeCheck {
        action: ActionType::DeployStaging,
        repository: Some(RepoIdentifier::parse("acme/dispatch").unwrap()),
        environment: None,
    };
    assert_eq!(
        product.scope.authorizes(&missing_env),
        Err(PolicyError::MissingEnvironmentTarget(
            ActionType::DeployStaging
        ))
    );

    // Explicit `EnvironmentTier` classification handles arbitrary environment names without
    // regex/prefix heuristics (`prd`, `prd-us-east`, `live`, `prodblue`, `pre-prod`, etc.).
    let prd = TargetEnvironment::new("prd", EnvironmentTier::Production).unwrap();
    let prd_us_east = TargetEnvironment::new("prd-us-east", EnvironmentTier::Production).unwrap();
    let live = TargetEnvironment::new("live", EnvironmentTier::Production).unwrap();
    let prodblue = TargetEnvironment::new("prodblue", EnvironmentTier::Production).unwrap();
    let pre_prod = TargetEnvironment::new("pre-prod", EnvironmentTier::Staging).unwrap();
    let staging_eu = TargetEnvironment::new("staging-eu", EnvironmentTier::Staging).unwrap();
    let dev_mirror =
        TargetEnvironment::new("dev-prod-mirror", EnvironmentTier::Development).unwrap();
    let wide_deploy = PolicyScope::new(
        [],
        [
            TargetEnvironment::local(),
            TargetEnvironment::development(),
            TargetEnvironment::staging(),
            TargetEnvironment::production(),
            prd.clone(),
            prd_us_east.clone(),
            live.clone(),
            prodblue.clone(),
            pre_prod.clone(),
            staging_eu.clone(),
            dev_mirror.clone(),
        ],
        [ActionType::DeployStaging, ActionType::DeployProduction],
    )
    .unwrap();
    for prod_env in [
        TargetEnvironment::production(),
        prd,
        prd_us_east,
        live,
        prodblue,
    ] {
        assert!(prod_env.is_production());
        assert_eq!(
            wide_deploy.authorizes(&ScopeCheck {
                action: ActionType::DeployStaging,
                repository: None,
                environment: Some(prod_env.clone()),
            }),
            Err(PolicyError::ActionEnvironmentMismatch {
                action: ActionType::DeployStaging,
                environment: prod_env.clone(),
            })
        );
        wide_deploy
            .authorizes(&ScopeCheck {
                action: ActionType::DeployProduction,
                repository: None,
                environment: Some(prod_env),
            })
            .expect("DeployProduction allowed for Production tier environment");
    }
    for non_prod_env in [
        TargetEnvironment::local(),
        TargetEnvironment::development(),
        TargetEnvironment::staging(),
        pre_prod,
        staging_eu,
        dev_mirror,
    ] {
        assert!(!non_prod_env.is_production());
        wide_deploy
            .authorizes(&ScopeCheck {
                action: ActionType::DeployStaging,
                repository: None,
                environment: Some(non_prod_env.clone()),
            })
            .expect("DeployStaging allowed for Development/Staging tier environment");
        assert_eq!(
            wide_deploy.authorizes(&ScopeCheck {
                action: ActionType::DeployProduction,
                repository: None,
                environment: Some(non_prod_env.clone()),
            }),
            Err(PolicyError::ActionEnvironmentMismatch {
                action: ActionType::DeployProduction,
                environment: non_prod_env,
            })
        );
    }

    // Tier spoofing protection: same environment name with a different tier is NOT allowed,
    // and a single PolicyScope cannot classify the same environment name under two tiers.
    let canary_staging = TargetEnvironment::new("canary", EnvironmentTier::Staging).unwrap();
    let canary_prod = TargetEnvironment::new("canary", EnvironmentTier::Production).unwrap();
    assert_eq!(
        PolicyScope::new([], [canary_staging.clone(), canary_prod.clone()], []),
        Err(PolicyError::ConflictingEnvironmentTier {
            name: "canary".to_string(),
            first: EnvironmentTier::Staging,
            second: EnvironmentTier::Production,
        })
    );
    assert!(
        serde_json::from_str::<PolicyScope>(
            r#"{
                "repositories": [],
                "environments": [
                    {"name": "prod", "tier": "production"},
                    {"name": "prod", "tier": "staging"}
                ],
                "actions": ["deploy_staging"]
            }"#
        )
        .is_err()
    );
    let staging_only = PolicyScope::new(
        [],
        [canary_staging],
        [ActionType::DeployStaging, ActionType::DeployProduction],
    )
    .unwrap();
    assert_eq!(
        staging_only.authorizes(&ScopeCheck {
            action: ActionType::DeployProduction,
            repository: None,
            environment: Some(canary_prod.clone()),
        }),
        Err(PolicyError::EnvironmentNotAllowed(canary_prod.clone()))
    );
    assert!(
        PolicyScope::new([], [canary_prod], [ActionType::DeployProduction])
            .unwrap()
            .validate_narrowing(&staging_only)
            .is_err()
    );

    // TargetEnvironment serde enforces explicit tier, normalizes name, and denies unknown fields.
    let encoded_env = serde_json::to_string(
        &TargetEnvironment::new("Prd-US-East", EnvironmentTier::Production).unwrap(),
    )
    .unwrap();
    assert_eq!(encoded_env, r#"{"name":"prd-us-east","tier":"production"}"#);
    let decoded_env: TargetEnvironment = serde_json::from_str(&encoded_env).unwrap();
    assert_eq!(decoded_env.name(), "prd-us-east");
    assert_eq!(decoded_env.tier(), EnvironmentTier::Production);
    assert!(serde_json::from_str::<TargetEnvironment>(r#""production""#).is_err());
    assert!(serde_json::from_str::<TargetEnvironment>(r#"{"name":"production"}"#).is_err());
    assert!(
        serde_json::from_str::<TargetEnvironment>(
            r#"{"name":"production","tier":"production","extra":true}"#
        )
        .is_err()
    );

    let other = PolicyScope::new(
        [RepoIdentifier::parse("acme/dispatch").unwrap()],
        [
            TargetEnvironment::staging(),
            TargetEnvironment::production(),
        ],
        [ActionType::ReadRepo, ActionType::ModifyInfrastructure],
    )
    .unwrap();
    let intersection = product.scope.intersect(&other);
    assert!(intersection.is_subset_of(&product.scope));
    assert!(intersection.is_subset_of(&other));
    assert_eq!(
        intersection.actions(),
        &BTreeSet::from([ActionType::ReadRepo])
    );

    // PolicyScope, ProductPolicy, and ProjectScope reject unknown fields on deserialization.
    assert!(serde_json::from_str::<PolicyScope>(r#"{"actions":[],"extra":true}"#).is_err());
    assert!(
        serde_json::from_str::<ProductPolicy>(
            r#"{"org_id":"o1","product_id":"p1","scope":{},"extra":1}"#
        )
        .is_err()
    );
    assert!(
        serde_json::from_str::<ProjectScope>(
            r#"{"org_id":"o1","project_id":"g1","product_id":"p1","scope":{},"extra":1}"#
        )
        .is_err()
    );
}

#[test]
fn org_id_binding_propagates_and_rejects_cross_org_narrowing_or_tampering() {
    let product = sample_product_policy();
    let org_acme = OrgId::new("org_acme").unwrap();
    let org_other = OrgId::new("org_other").unwrap();

    let project = ProjectScope::derive(
        ProjectId::new("project_org").unwrap(),
        &product,
        product.scope.clone(),
    )
    .unwrap();
    assert_eq!(project.org_id(), &org_acme);
    project.validate_against_product(&product).unwrap();

    let parent = SubtaskScope::derive(
        TicketId::new("t_parent").unwrap(),
        &project,
        product.scope.clone(),
    )
    .unwrap();
    assert_eq!(parent.org_id(), &org_acme);
    parent.validate_against_project(&project).unwrap();

    let child = parent
        .narrow_child(TicketId::new("t_child").unwrap(), product.scope.clone())
        .unwrap();
    assert_eq!(child.org_id(), &org_acme);
    child.validate_chain(&[&parent], &project).unwrap();

    // Cross-org ProductPolicy rejects ProjectScope belonging to a different org.
    let other_product = ProductPolicy::new(
        org_other.clone(),
        product.product_id.clone(),
        product.scope.clone(),
    );
    assert_eq!(
        project.validate_against_product(&other_product),
        Err(PolicyError::OrgMismatch {
            expected: org_other.clone(),
            actual: org_acme.clone(),
        })
    );

    // Cross-org ProjectScope rejects SubtaskScope belonging to a different org.
    let other_project = ProjectScope::derive(
        ProjectId::new("project_org").unwrap(),
        &other_product,
        other_product.scope.clone(),
    )
    .unwrap();
    assert_eq!(
        parent.validate_against_project(&other_project),
        Err(PolicyError::OrgMismatch {
            expected: org_other.clone(),
            actual: org_acme.clone(),
        })
    );

    // Tampered child SubtaskScope claiming another org fails parent validation.
    let tampered_child_json = r#"{
        "org_id": "org_other",
        "ticket_id": "t_child",
        "project_id": "project_org",
        "product_id": "prod_dispatch",
        "ancestor_ticket_ids": ["t_parent"],
        "scope": {
            "repositories": ["acme/dispatch"],
            "environments": [],
            "actions": ["read_repo"]
        }
    }"#;
    let tampered_child: SubtaskScope = serde_json::from_str(tampered_child_json).unwrap();
    assert_eq!(
        tampered_child.validate_against_parent(&parent),
        Err(PolicyError::OrgMismatch {
            expected: org_acme,
            actual: org_other,
        })
    );
}
