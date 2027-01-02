//! Unit tests for Decision Inbox cards, actor validation, resolutions, and exact-plan checks.

use crate::domain::{ActionType, TerminalOutcome};
use crate::ids::{AgentId, DecisionCardId, ExecutionId, OrgId, ProductId, Sha256Digest};
use crate::policy::{RepoIdentifier, TargetEnvironment};

use super::actor::DecisionActor;
use super::card::DecisionCard;
use super::error::DecisionError;
use super::kind::DecisionCardKind;

fn base_ids() -> (DecisionCardId, OrgId, ProductId) {
    (
        DecisionCardId::new("card_1").unwrap(),
        OrgId::new("org_1").unwrap(),
        ProductId::new("prod_1").unwrap(),
    )
}

#[test]
fn infra_exact_plan_approval_enforces_product_environment_and_sha_binding() {
    let (id, org, prod) = base_ids();
    let other_org = OrgId::new("org_other").unwrap();
    let other_proj = ProductId::new("prod_other").unwrap();
    let expected_sha = Sha256Digest::parse("a".repeat(64)).unwrap();
    let wrong_sha = Sha256Digest::parse("b".repeat(64)).unwrap();

    // Plain PlanActionApproval refuses ModifyInfrastructure.
    assert_eq!(
        DecisionCard::new(
            DecisionCardId::new("card_bypass").unwrap(),
            org.clone(),
            prod.clone(),
            "Attempt plain infra approval",
            DecisionCardKind::PlanActionApproval {
                summary: "apply terraform".into(),
                action: ActionType::ModifyInfrastructure,
                target_environment: Some(TargetEnvironment::staging()),
                repository: None,
            },
        ),
        Err(DecisionError::ExactPlanApprovalRequired(
            ActionType::ModifyInfrastructure
        ))
    );

    let mut card = DecisionCard::new(
        id.clone(),
        org.clone(),
        prod.clone(),
        "Apply staging network plan",
        DecisionCardKind::InfraExactPlanApproval {
            summary: "Add private subnet route table".into(),
            target_environment: TargetEnvironment::staging(),
            plan_sha256: expected_sha.clone(),
            artifact_ref: Some("artifacts/plans/plan-1.json".into()),
        },
    )
    .unwrap()
    .with_context(None, None, Some(AgentId::new("agent_infra").unwrap()))
    .unwrap();

    // Pending card cannot pass execution-time verification.
    assert_eq!(
        card.verify_infra_plan_approval(&org, &prod, &TargetEnvironment::staging(), &expected_sha),
        Err(DecisionError::InfraApprovalRequired(id.clone()))
    );

    // Approving with mismatched SHA fails closed.
    assert_eq!(
        card.approve_infra_exact_plan(wrong_sha.clone(), None, "owner"),
        Err(DecisionError::PlanShaMismatch {
            expected: expected_sha.clone(),
            actual: wrong_sha.clone(),
        })
    );
    assert!(card.is_pending());

    // Whitespace-only optional note is rejected.
    assert_eq!(
        card.approve_infra_exact_plan(expected_sha.clone(), Some("   ".into()), "owner"),
        Err(DecisionError::EmptyField {
            field: "approval note"
        })
    );

    // Requester self-approval is rejected.
    assert_eq!(
        card.approve_infra_exact_plan(expected_sha.clone(), None, "agent_infra"),
        Err(DecisionError::SelfResolutionForbidden {
            card_id: id.clone(),
            actor: "agent_infra".to_string(),
        })
    );

    // Plain plan approval is incompatible with infra exact-plan cards.
    assert_eq!(
        card.approve_plan_action(None, "owner"),
        Err(DecisionError::IncompatibleResolution)
    );

    // Approving with exact SHA succeeds.
    card.approve_infra_exact_plan(expected_sha.clone(), Some("LGTM".into()), "owner")
        .unwrap();
    assert!(!card.is_pending());

    // Execution-time check succeeds only for matching org, product, environment, AND exact SHA.
    card.verify_infra_plan_approval(&org, &prod, &TargetEnvironment::staging(), &expected_sha)
        .expect("exact org + product + env + sha passes");
    assert_eq!(
        card.verify_infra_plan_approval(
            &other_org,
            &prod,
            &TargetEnvironment::staging(),
            &expected_sha
        ),
        Err(DecisionError::OrgMismatch {
            expected: other_org,
            actual: org.clone(),
        })
    );
    assert_eq!(
        card.verify_infra_plan_approval(
            &org,
            &prod,
            &TargetEnvironment::production(),
            &expected_sha
        ),
        Err(DecisionError::EnvironmentMismatch {
            expected: TargetEnvironment::production(),
            actual: TargetEnvironment::staging(),
        })
    );
    assert_eq!(
        card.verify_infra_plan_approval(
            &org,
            &other_proj,
            &TargetEnvironment::staging(),
            &expected_sha
        ),
        Err(DecisionError::ProductMismatch {
            expected: other_proj,
            actual: prod.clone(),
        })
    );
    assert_eq!(
        card.verify_infra_plan_approval(&org, &prod, &TargetEnvironment::staging(), &wrong_sha),
        Err(DecisionError::PlanShaMismatch {
            expected: expected_sha,
            actual: wrong_sha,
        })
    );

    // Once resolved, card is immutable (including context metadata).
    assert_eq!(
        card.reject("too late", "owner"),
        Err(DecisionError::AlreadyResolved(id.clone()))
    );
    assert_eq!(
        card.with_context(None, None, Some(AgentId::new("owner").unwrap())),
        Err(DecisionError::AlreadyResolved(id))
    );
}

#[test]
fn clarification_plan_and_unknown_hold_cards_enforce_kind_specific_resolutions() {
    let (id, org, prod) = base_ids();

    // Clarification card
    let mut clar = DecisionCard::new(
        id.clone(),
        org.clone(),
        prod.clone(),
        "Choose API pagination style",
        DecisionCardKind::ClarificationQuestion {
            question: "Cursor or offset pagination?".into(),
            options: vec!["cursor".into(), "offset".into()],
        },
    )
    .unwrap();
    assert_eq!(
        clar.approve_plan_action(None, "owner"),
        Err(DecisionError::IncompatibleResolution)
    );
    clar.answer_clarification("cursor", "owner").unwrap();

    // Plan/action approval card
    let mut plan = DecisionCard::new(
        DecisionCardId::new("card_2").unwrap(),
        org.clone(),
        prod.clone(),
        "Deploy staging build",
        DecisionCardKind::PlanActionApproval {
            summary: "Deploy commit abc123 to staging".into(),
            action: ActionType::DeployStaging,
            target_environment: Some(TargetEnvironment::staging()),
            repository: Some(RepoIdentifier::parse("acme/dispatch").unwrap()),
        },
    )
    .unwrap();
    plan.approve_plan_action(Some("approved".into()), "owner")
        .unwrap();

    // Unknown-outcome hold requires execution_id and HoldReconciled resolution (cannot
    // reject, expire, or supersede).
    assert_eq!(
        DecisionCard::new(
            DecisionCardId::new("card_bad").unwrap(),
            org.clone(),
            prod.clone(),
            "Hold without exec id",
            DecisionCardKind::EscalationHoldResolution {
                execution_id: None,
                reason: "Lost heartbeat".into(),
                is_unknown_outcome_hold: true,
            },
        ),
        Err(DecisionError::MissingExecutionIdForHold)
    );

    let mut hold = DecisionCard::new(
        DecisionCardId::new("card_3").unwrap(),
        org,
        prod,
        "Reconcile lost worker execution",
        DecisionCardKind::EscalationHoldResolution {
            execution_id: Some(ExecutionId::new("run_9").unwrap()),
            reason: "Worker disconnected mid-run".into(),
            is_unknown_outcome_hold: true,
        },
    )
    .unwrap();
    assert_eq!(
        hold.reject("cannot blindly reject unknown hold", "owner"),
        Err(DecisionError::IncompatibleResolution)
    );
    assert_eq!(hold.expire(), Err(DecisionError::IncompatibleResolution));
    assert_eq!(
        hold.supersede(
            "new card",
            DecisionActor::operator("owner").expect("operator")
        ),
        Err(DecisionError::IncompatibleResolution)
    );
    hold.reconcile_unknown_hold(
        TerminalOutcome::Cancelled,
        "confirmed remote process terminated",
        "owner",
    )
    .unwrap();
}

#[test]
fn deserialization_rejects_mismatched_sha_agent_approvals_and_roundtrips_clean_json() {
    let bad_sha_json = format!(
        r#"{{
            "id": "card_x",
            "org_id": "org_1",
            "product_id": "prod_1",
            "title": "Apply infra",
            "kind": {{
                "kind": "infra_exact_plan_approval",
                "summary": "apply",
                "target_environment": {{"name": "production", "tier": "production"}},
                "plan_sha256": "{}"
            }},
            "resolution": {{
                "kind": "exact_plan_approved",
                "approved_plan_sha256": "{}",
                "resolved_by": {{"actor_kind": "operator", "id": "owner"}}
            }}
        }}"#,
        "a".repeat(64),
        "b".repeat(64)
    );
    assert!(serde_json::from_str::<DecisionCard>(&bad_sha_json).is_err());

    // Agent actor cannot approve an infra plan via deserialization either.
    let agent_approved_json = format!(
        r#"{{
            "id": "card_y",
            "org_id": "org_1",
            "product_id": "prod_1",
            "title": "Apply infra",
            "kind": {{
                "kind": "infra_exact_plan_approval",
                "summary": "apply",
                "target_environment": {{"name": "production", "tier": "production"}},
                "plan_sha256": "{0}"
            }},
            "resolution": {{
                "kind": "exact_plan_approved",
                "approved_plan_sha256": "{0}",
                "resolved_by": {{"actor_kind": "agent", "id": "agent_1"}}
            }}
        }}"#,
        "a".repeat(64)
    );
    assert!(serde_json::from_str::<DecisionCard>(&agent_approved_json).is_err());

    // Whitespace-padded operator ID matching requested_by is normalized and rejected on deserialize.
    let padded_self_json = format!(
        r#"{{
            "id": "card_z",
            "org_id": "org_1",
            "product_id": "prod_1",
            "requested_by": "agent_infra",
            "title": "Apply infra",
            "kind": {{
                "kind": "infra_exact_plan_approval",
                "summary": "apply",
                "target_environment": {{"name": "staging", "tier": "staging"}},
                "plan_sha256": "{0}"
            }},
            "resolution": {{
                "kind": "exact_plan_approved",
                "approved_plan_sha256": "{0}",
                "resolved_by": {{"actor_kind": "operator", "id": "  agent_infra  "}}
            }}
        }}"#,
        "a".repeat(64)
    );
    assert!(serde_json::from_str::<DecisionCard>(&padded_self_json).is_err());

    // PlanActionApproval enforces required targets AND deploy-environment compatibility.
    let (id, org, prod) = base_ids();
    assert_eq!(
        DecisionCard::new(
            id.clone(),
            org.clone(),
            prod.clone(),
            "Deploy without env",
            DecisionCardKind::PlanActionApproval {
                summary: "deploy".into(),
                action: ActionType::DeployProduction,
                target_environment: None,
                repository: None,
            },
        ),
        Err(DecisionError::MissingApprovalTarget {
            action: ActionType::DeployProduction,
            target: "target_environment",
        })
    );
    assert_eq!(
        DecisionCard::new(
            id.clone(),
            org.clone(),
            prod.clone(),
            "Staging deploy to prod",
            DecisionCardKind::PlanActionApproval {
                summary: "deploy".into(),
                action: ActionType::DeployStaging,
                target_environment: Some(TargetEnvironment::production()),
                repository: None,
            },
        ),
        Err(DecisionError::ActionEnvironmentMismatch {
            action: ActionType::DeployStaging,
            environment: TargetEnvironment::production(),
        })
    );
    assert_eq!(
        DecisionCard::new(
            id.clone(),
            org.clone(),
            prod.clone(),
            "Prod deploy to staging",
            DecisionCardKind::PlanActionApproval {
                summary: "deploy".into(),
                action: ActionType::DeployProduction,
                target_environment: Some(TargetEnvironment::staging()),
                repository: None,
            },
        ),
        Err(DecisionError::ActionEnvironmentMismatch {
            action: ActionType::DeployProduction,
            environment: TargetEnvironment::staging(),
        })
    );

    // Explicit EnvironmentTier governs non-standard names like `prd-us-east` or `live`.
    let live_prod =
        TargetEnvironment::new("live", crate::policy::EnvironmentTier::Production).unwrap();
    assert_eq!(
        DecisionCard::new(
            id.clone(),
            org.clone(),
            prod.clone(),
            "Staging deploy to live production tier",
            DecisionCardKind::PlanActionApproval {
                summary: "deploy".into(),
                action: ActionType::DeployStaging,
                target_environment: Some(live_prod.clone()),
                repository: None,
            },
        ),
        Err(DecisionError::ActionEnvironmentMismatch {
            action: ActionType::DeployStaging,
            environment: live_prod,
        })
    );

    // Legacy bare-string target_environment fails closed on deserialization.
    let bare_env_json = format!(
        r#"{{
            "id": "card_bare_env",
            "org_id": "org_1",
            "product_id": "prod_1",
            "title": "Apply infra",
            "kind": {{
                "kind": "infra_exact_plan_approval",
                "summary": "apply",
                "target_environment": "production",
                "plan_sha256": "{}"
            }}
        }}"#,
        "a".repeat(64)
    );
    assert!(serde_json::from_str::<DecisionCard>(&bare_env_json).is_err());

    // Valid infra card round-trips cleanly with flat resolution JSON.
    let (id, org, prod) = base_ids();
    let sha = Sha256Digest::parse("c".repeat(64)).unwrap();
    let mut card = DecisionCard::new(
        id,
        org,
        prod,
        "Apply prod plan",
        DecisionCardKind::InfraExactPlanApproval {
            summary: "Rotate TLS cert".into(),
            target_environment: TargetEnvironment::production(),
            plan_sha256: sha.clone(),
            artifact_ref: None,
        },
    )
    .unwrap();
    card.approve_infra_exact_plan(sha, None, "owner").unwrap();
    let serialized = serde_json::to_string(&card).expect("serialize card");
    assert!(serialized.contains(r#""kind":"exact_plan_approved""#));
    let roundtripped: DecisionCard = serde_json::from_str(&serialized).expect("roundtrip card");
    assert_eq!(roundtripped, card);

    // Case-insensitive self-resolution bypass must be rejected.
    let (id2, org2, proj2) = base_ids();
    let sha2 = Sha256Digest::parse("d".repeat(64)).unwrap();
    let mut self_card = DecisionCard::new(
        id2.clone(),
        org2,
        proj2,
        "Apply prod plan",
        DecisionCardKind::InfraExactPlanApproval {
            summary: "Rotate cert".into(),
            target_environment: TargetEnvironment::production(),
            plan_sha256: sha2.clone(),
            artifact_ref: None,
        },
    )
    .unwrap()
    .with_context(None, None, Some(AgentId::new("agent_infra").unwrap()))
    .unwrap();
    assert_eq!(
        self_card.approve_infra_exact_plan(sha2, None, "AGENT_INFRA"),
        Err(DecisionError::SelfResolutionForbidden {
            card_id: id2,
            actor: "AGENT_INFRA".to_string(),
        })
    );

    // OperatorId trims whitespace on construction and rejects control/non-ASCII/format chars.
    let op = DecisionActor::operator("  alice  ").unwrap();
    assert_eq!(op.as_str(), "alice");
    let op_json = serde_json::to_string(&op).unwrap();
    assert_eq!(serde_json::from_str::<DecisionActor>(&op_json).unwrap(), op);
    for bad_op in [
        "alice\n",
        "agent_infra\u{200b}",
        "\u{feff}agent_infra",
        "agent\u{202e}infra",
        "alice bob",
    ] {
        assert_eq!(
            DecisionActor::operator(bad_op),
            Err(DecisionError::InvalidOperatorId),
            "expected operator {bad_op:?} to be rejected"
        );
    }

    // Expired resolution carrying `resolved_by` must be rejected on deserialization.
    let expired_with_actor = r#"{
        "id": "card_exp",
        "org_id": "org_1",
        "product_id": "prod_1",
        "title": "Clarify",
        "kind": { "kind": "clarification_question", "question": "Which branch?" },
        "resolution": {
            "kind": "expired",
            "resolved_by": { "actor_kind": "operator", "id": "owner" }
        }
    }"#;
    assert!(serde_json::from_str::<DecisionCard>(expired_with_actor).is_err());
}
