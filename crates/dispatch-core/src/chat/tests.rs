//! Unit tests for interactive agent chat enums, autonomy attenuation, and validations.

use std::str::FromStr;

use crate::domain::ActionType;
use crate::ids::{ProductId, ProjectId, TicketId};
use crate::policy::{ProductPolicy, RepoIdentifier};

use super::autonomy::{
    ChatAutonomyMode, clamp_autonomy_for_runtime, compute_effective_chat_autonomy,
};
use super::error::ChatError;
use super::message::{ChatMessageRole, ChatMessageStatus};
use super::session::{ChatScopeKind, ChatSessionStatus};
use super::turn::{ChatTurnEventKind, ChatTurnMode, ChatTurnStatus};
use super::validation::{
    MAX_CHAT_MESSAGE_CONTENT_LEN, MAX_CHAT_SESSION_TITLE_LEN, default_chat_session_title,
    validate_chat_base_ref, validate_chat_message_content, validate_chat_scope_binding,
    validate_chat_session_title, validate_session_autonomy_override,
};

#[test]
fn chat_enums_roundtrip_json_and_from_str() {
    for kind in ChatScopeKind::ALL {
        let s = kind.as_str();
        assert_eq!(ChatScopeKind::from_str(s).unwrap(), kind);
        let json = serde_json::to_string(&kind).unwrap();
        assert_eq!(serde_json::from_str::<ChatScopeKind>(&json).unwrap(), kind);
    }
    assert!(ChatScopeKind::from_str("unknown").is_err());

    for status in ChatSessionStatus::ALL {
        let s = status.as_str();
        assert_eq!(ChatSessionStatus::from_str(s).unwrap(), status);
        let json = serde_json::to_string(&status).unwrap();
        assert_eq!(
            serde_json::from_str::<ChatSessionStatus>(&json).unwrap(),
            status
        );
    }
    assert!(ChatSessionStatus::Archived.is_archived());
    assert!(!ChatSessionStatus::Active.is_archived());
    assert!(ChatSessionStatus::from_str("deleted").is_err());

    for role in ChatMessageRole::ALL {
        let s = role.as_str();
        assert_eq!(ChatMessageRole::from_str(s).unwrap(), role);
        let json = serde_json::to_string(&role).unwrap();
        assert_eq!(
            serde_json::from_str::<ChatMessageRole>(&json).unwrap(),
            role
        );
    }
    assert!(ChatMessageRole::from_str("tool").is_err());

    for status in ChatMessageStatus::ALL {
        let s = status.as_str();
        assert_eq!(ChatMessageStatus::from_str(s).unwrap(), status);
        let json = serde_json::to_string(&status).unwrap();
        assert_eq!(
            serde_json::from_str::<ChatMessageStatus>(&json).unwrap(),
            status
        );
    }
    assert!(ChatMessageStatus::from_str("pending").is_err());
}

#[test]
fn title_content_and_scope_binding_validations_enforce_bounds() {
    assert_eq!(
        validate_chat_session_title("  Release Readiness  ").unwrap(),
        "Release Readiness"
    );
    assert!(matches!(
        validate_chat_session_title("   "),
        Err(ChatError::EmptyField { .. })
    ));
    assert!(matches!(
        validate_chat_session_title(&"a".repeat(MAX_CHAT_SESSION_TITLE_LEN + 1)),
        Err(ChatError::TooLong { .. })
    ));
    assert!(matches!(
        validate_chat_session_title("Bad\0Title"),
        Err(ChatError::InvalidCharacters { .. })
    ));
    assert!(matches!(
        validate_chat_session_title("Line1\nLine2"),
        Err(ChatError::InvalidCharacters { .. })
    ));

    assert_eq!(
        validate_chat_message_content("  Check blockers\nplease  ").unwrap(),
        "Check blockers\nplease"
    );
    assert!(matches!(
        validate_chat_message_content("bad\0body"),
        Err(ChatError::InvalidCharacters { .. })
    ));
    assert!(matches!(
        validate_chat_message_content("\n\t  "),
        Err(ChatError::EmptyField { .. })
    ));
    assert!(matches!(
        validate_chat_message_content(&"x".repeat(MAX_CHAT_MESSAGE_CONTENT_LEN + 1)),
        Err(ChatError::TooLong { .. })
    ));

    let prod = ProductId::new("prod_core").unwrap();
    let proj = ProjectId::new("proj_1").unwrap();
    let tkt = TicketId::new("tkt_1").unwrap();

    assert!(validate_chat_scope_binding(ChatScopeKind::Workspace, None, None, None).is_ok());
    assert!(
        validate_chat_scope_binding(ChatScopeKind::Workspace, Some(&prod), None, None).is_err()
    );
    assert!(validate_chat_scope_binding(ChatScopeKind::Product, Some(&prod), None, None).is_ok());
    assert!(validate_chat_scope_binding(ChatScopeKind::Product, None, None, None).is_err());
    assert!(
        validate_chat_scope_binding(ChatScopeKind::Product, Some(&prod), Some(&proj), None)
            .is_err()
    );
    assert!(
        validate_chat_scope_binding(ChatScopeKind::Project, Some(&prod), Some(&proj), None).is_ok()
    );
    assert!(
        validate_chat_scope_binding(ChatScopeKind::Project, Some(&prod), Some(&proj), Some(&tkt))
            .is_err()
    );
    assert!(
        validate_chat_scope_binding(ChatScopeKind::Ticket, Some(&prod), Some(&proj), Some(&tkt))
            .is_ok()
    );
    assert!(
        validate_chat_scope_binding(ChatScopeKind::Ticket, Some(&prod), None, Some(&tkt)).is_err()
    );

    assert_eq!(
        default_chat_session_title("Codex Builder", None),
        "Chat with Codex Builder"
    );
    assert_eq!(
        default_chat_session_title("Codex Builder", Some("Dispatch Core")),
        "Dispatch Core · Codex Builder"
    );
    let long_title = default_chat_session_title(&"A".repeat(200), Some(&"P".repeat(200)));
    assert!(long_title.chars().count() <= MAX_CHAT_SESSION_TITLE_LEN);
    assert!(validate_chat_session_title(&long_title).is_ok());
}

#[test]
fn autonomy_mode_monotonic_attenuation_and_turn_enums() {
    for mode in ChatAutonomyMode::ALL {
        assert_eq!(ChatAutonomyMode::from_str(mode.as_str()).unwrap(), mode);
        let json = serde_json::to_string(&mode).unwrap();
        assert_eq!(
            serde_json::from_str::<ChatAutonomyMode>(&json).unwrap(),
            mode
        );
    }
    assert_eq!(
        ChatAutonomyMode::default(),
        ChatAutonomyMode::ApprovalRequired
    );
    assert!(ChatAutonomyMode::FullAccess.allows_step_down_to(ChatAutonomyMode::AutoApprove));
    assert!(ChatAutonomyMode::AutoApprove.allows_step_down_to(ChatAutonomyMode::AutoEdit));
    assert!(ChatAutonomyMode::AutoEdit.allows_step_down_to(ChatAutonomyMode::PlanReadOnly));
    assert!(ChatAutonomyMode::ApprovalRequired.allows_step_down_to(ChatAutonomyMode::PlanReadOnly));
    assert!(
        !ChatAutonomyMode::PlanReadOnly.allows_step_down_to(ChatAutonomyMode::ApprovalRequired)
    );
    assert!(!ChatAutonomyMode::ApprovalRequired.allows_step_down_to(ChatAutonomyMode::AutoEdit));
    assert!(!ChatAutonomyMode::AutoEdit.allows_step_down_to(ChatAutonomyMode::AutoApprove));
    assert!(!ChatAutonomyMode::AutoApprove.allows_step_down_to(ChatAutonomyMode::FullAccess));

    // Verify harness-gated AutoApprove capability helpers.
    assert!(crate::RuntimeKind::Codex.supports_auto_approve());
    assert!(!crate::RuntimeKind::Antigravity.supports_auto_approve());
    assert!(!crate::RuntimeKind::CursorCloud.supports_auto_approve());
    assert!(
        crate::RuntimeKind::Codex
            .supported_chat_autonomy_modes()
            .contains(&ChatAutonomyMode::AutoApprove)
    );
    assert!(
        !crate::RuntimeKind::Antigravity
            .supported_chat_autonomy_modes()
            .contains(&ChatAutonomyMode::AutoApprove)
    );
    assert!(
        !crate::RuntimeKind::CursorCloud
            .supported_chat_autonomy_modes()
            .contains(&ChatAutonomyMode::AutoApprove)
    );
    for rt in crate::RuntimeKind::ALL {
        assert!(
            rt.supported_chat_autonomy_modes()
                .contains(&ChatAutonomyMode::FullAccess)
        );
    }

    assert!(
        validate_session_autonomy_override(
            ChatAutonomyMode::PlanReadOnly,
            ChatAutonomyMode::AutoEdit
        )
        .is_err()
    );
    assert_eq!(
        validate_session_autonomy_override(
            ChatAutonomyMode::AutoEdit,
            ChatAutonomyMode::ApprovalRequired
        )
        .unwrap(),
        ChatAutonomyMode::ApprovalRequired
    );

    let org_id = crate::OrgId::new("org_test").unwrap();
    let product_id = ProductId::new("prod_test").unwrap();
    let repo = RepoIdentifier::parse("acme/app").unwrap();
    let other_repo = RepoIdentifier::parse("acme/other").unwrap();
    let read_only_policy = ProductPolicy::new(
        org_id.clone(),
        product_id.clone(),
        crate::PolicyScope::new([repo.clone()], [], [ActionType::ReadRepo]).unwrap(),
    );
    let eff_ro = compute_effective_chat_autonomy(
        ChatAutonomyMode::AutoEdit,
        None,
        Some(&read_only_policy),
        &[],
        Some(&repo),
    );
    assert_eq!(eff_ro.effective_mode, ChatAutonomyMode::PlanReadOnly);
    assert!(eff_ro.capped_by_policy);

    let edit_policy = ProductPolicy::new(
        org_id,
        product_id,
        crate::PolicyScope::new(
            [repo.clone()],
            [],
            [
                ActionType::ReadRepo,
                ActionType::PushCode,
                ActionType::MergePullRequest,
            ],
        )
        .unwrap(),
    );
    let eff_allowed = compute_effective_chat_autonomy(
        ChatAutonomyMode::AutoEdit,
        None,
        Some(&edit_policy),
        &["acme/app".to_string()],
        Some(&repo),
    );
    assert_eq!(eff_allowed.effective_mode, ChatAutonomyMode::AutoEdit);
    assert!(!eff_allowed.capped_by_policy);
    assert!(eff_allowed.can_auto_merge);

    // Under a PushCode-only ProductPolicy, AutoApprove is preserved while FullAccess is
    // monotonically capped below FullAccess (`AutoApprove`, with `capped_by_policy = true`).
    // Unattached workspace sessions (`product_policy = None`) preserve FullAccess.
    let eff_auto_approve = compute_effective_chat_autonomy(
        ChatAutonomyMode::AutoApprove,
        None,
        Some(&edit_policy),
        &["acme/app".to_string()],
        Some(&repo),
    );
    assert_eq!(
        eff_auto_approve.effective_mode,
        ChatAutonomyMode::AutoApprove
    );
    assert!(!eff_auto_approve.capped_by_policy);
    assert!(eff_auto_approve.can_auto_merge);

    let eff_full_access_policy = compute_effective_chat_autonomy(
        ChatAutonomyMode::FullAccess,
        None,
        Some(&edit_policy),
        &["acme/app".to_string()],
        Some(&repo),
    );
    assert_eq!(
        eff_full_access_policy.effective_mode,
        ChatAutonomyMode::AutoApprove
    );
    assert!(eff_full_access_policy.capped_by_policy);
    assert!(eff_full_access_policy.can_auto_merge);
    assert_eq!(
        clamp_autonomy_for_runtime(
            crate::RuntimeKind::Antigravity,
            eff_full_access_policy.effective_mode
        ),
        ChatAutonomyMode::AutoEdit
    );
    assert_eq!(
        clamp_autonomy_for_runtime(
            crate::RuntimeKind::Codex,
            eff_full_access_policy.effective_mode
        ),
        ChatAutonomyMode::AutoApprove
    );

    let eff_full_access_workspace =
        compute_effective_chat_autonomy(ChatAutonomyMode::FullAccess, None, None, &[], None);
    assert_eq!(
        eff_full_access_workspace.effective_mode,
        ChatAutonomyMode::FullAccess
    );
    assert!(!eff_full_access_workspace.capped_by_policy);

    let eff_full_ro = compute_effective_chat_autonomy(
        ChatAutonomyMode::FullAccess,
        None,
        Some(&read_only_policy),
        &["acme/app".to_string()],
        Some(&repo),
    );
    assert_eq!(eff_full_ro.effective_mode, ChatAutonomyMode::PlanReadOnly);
    assert!(eff_full_ro.capped_by_policy);
    assert!(!eff_full_ro.can_auto_merge);

    // Step-down to PlanReadOnly or ApprovalRequired MUST disable auto-merge even when the
    // product policy allows MergePullRequest + auto_merge_repositories.
    let eff_plan_ro = compute_effective_chat_autonomy(
        ChatAutonomyMode::AutoEdit,
        Some(ChatAutonomyMode::PlanReadOnly),
        Some(&edit_policy),
        &["acme/app".to_string()],
        Some(&repo),
    );
    assert_eq!(eff_plan_ro.effective_mode, ChatAutonomyMode::PlanReadOnly);
    assert!(!eff_plan_ro.can_auto_merge);

    let eff_approval = compute_effective_chat_autonomy(
        ChatAutonomyMode::ApprovalRequired,
        None,
        Some(&edit_policy),
        &["acme/app".to_string()],
        Some(&repo),
    );
    assert_eq!(
        eff_approval.effective_mode,
        ChatAutonomyMode::ApprovalRequired
    );
    assert!(!eff_approval.can_auto_merge);

    let eff_disallowed_repo = compute_effective_chat_autonomy(
        ChatAutonomyMode::AutoEdit,
        None,
        Some(&edit_policy),
        &["acme/app".to_string()],
        Some(&other_repo),
    );
    assert_eq!(
        eff_disallowed_repo.effective_mode,
        ChatAutonomyMode::PlanReadOnly
    );
    assert!(eff_disallowed_repo.capped_by_policy);
    assert!(!eff_disallowed_repo.can_auto_merge);

    for mode in ChatTurnMode::ALL {
        assert_eq!(ChatTurnMode::from_str(mode.as_str()).unwrap(), mode);
    }
    for status in ChatTurnStatus::ALL {
        assert_eq!(ChatTurnStatus::from_str(status.as_str()).unwrap(), status);
    }
    for kind in ChatTurnEventKind::ALL {
        assert_eq!(ChatTurnEventKind::from_str(kind.as_str()).unwrap(), kind);
    }

    assert_eq!(validate_chat_base_ref("main").unwrap(), "main");
    assert_eq!(
        validate_chat_base_ref("release/v1.2").unwrap(),
        "release/v1.2"
    );
    assert!(validate_chat_base_ref("../escape").is_err());
    assert!(validate_chat_base_ref("--upload-pack=sh").is_err());
    assert!(validate_chat_base_ref("refs/heads/foo.lock").is_err());
    assert!(validate_chat_base_ref("foo/.bar").is_err());
    assert!(validate_chat_base_ref("foo/bar.").is_err());
    assert!(validate_chat_base_ref("foo.lock/bar").is_err());
    assert!(validate_chat_base_ref("foo//bar").is_err());
}
