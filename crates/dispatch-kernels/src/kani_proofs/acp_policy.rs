use crate::domain::policy_scope::ActionType;
use crate::runtime::acp_policy::{
    AcpAutoAllowReason, AcpAvailableSessionModes, AcpDeclineReason, AcpPermissionDecision,
    AcpSessionMode, AcpToolKindClass, ApprovalDecision, AutonomyMode, LeaseActive, OperationFacts,
    OsSandboxMode, PermissionGrantPolicy, PermissionOptionAvailability, PermissionOptionSelection,
    decide_acp_permission, is_privileged_or_deploy_action, resolve_acp_os_sandbox,
    resolve_desired_acp_session_mode, select_permission_option,
    should_auto_approve_tool_in_auto_edit,
};

fn any_autonomy() -> AutonomyMode {
    let idx: u8 = kani::any();
    kani::assume((idx as usize) < AutonomyMode::ALL.len());
    AutonomyMode::ALL[idx as usize]
}

fn any_action() -> ActionType {
    let idx: u8 = kani::any();
    kani::assume((idx as usize) < ActionType::ALL.len());
    ActionType::ALL[idx as usize]
}

fn any_os_sandbox_mode() -> OsSandboxMode {
    if kani::any::<bool>() {
        OsSandboxMode::Disabled
    } else {
        OsSandboxMode::WorkspaceWrite
    }
}

fn any_session_mode() -> AcpSessionMode {
    match kani::any::<u8>() % 6 {
        0 => AcpSessionMode::Plan,
        1 => AcpSessionMode::AcceptEdits,
        2 => AcpSessionMode::Ask,
        3 => AcpSessionMode::Default,
        4 => AcpSessionMode::Agent,
        _ => AcpSessionMode::Other,
    }
}

fn any_opt_session_mode() -> Option<AcpSessionMode> {
    if kani::any::<bool>() {
        Some(any_session_mode())
    } else {
        None
    }
}

fn any_tool_kind_class() -> AcpToolKindClass {
    match kani::any::<u8>() % 3 {
        0 => AcpToolKindClass::ReadOrSearch,
        1 => AcpToolKindClass::LocalFileEdit,
        _ => AcpToolKindClass::CommandOrOther,
    }
}

fn any_option_availability() -> PermissionOptionAvailability {
    PermissionOptionAvailability {
        has_allow_once: kani::any(),
        has_allow_always: kani::any(),
        has_reject_once: kani::any(),
        has_reject_always: kani::any(),
    }
}

fn any_grant_policy() -> PermissionGrantPolicy {
    if kani::any::<bool>() {
        PermissionGrantPolicy::AllowOnceOnly
    } else {
        PermissionGrantPolicy::Reject
    }
}

fn any_approval_decision() -> ApprovalDecision {
    match kani::any::<u8>() % 4 {
        0 => ApprovalDecision::Pending,
        1 => ApprovalDecision::Approved,
        2 => ApprovalDecision::Rejected,
        _ => ApprovalDecision::Unresolved,
    }
}

fn any_lease() -> LeaseActive {
    if kani::any::<bool>() {
        LeaseActive::Active
    } else {
        LeaseActive::Lost
    }
}

fn any_operation_facts() -> OperationFacts {
    OperationFacts {
        action: any_action(),
        tool_kind: any_tool_kind_class(),
        has_working_dir: kani::any(),
        os_sandbox_active: kani::any(),
        cursor_correlation_rejected: kani::any(),
        is_comms_room_scoped_mcp: kani::any(),
        has_dispatch_chat_mcp_bridge: kani::any(),
        has_malformed_comms_bridge: kani::any(),
        looks_like_mcp: kani::any(),
        verified_comms_room_mcp: kani::any(),
        verified_dispatch_chat_mcp: kani::any(),
        paths_confined: kani::any(),
        safe_read_only_inspection: kani::any(),
        workspace_confined_command: kani::any(),
    }
}

/// Direct exhaustive production proof over `resolve_acp_os_sandbox` and
/// `resolve_desired_acp_session_mode` across all autonomy modes and session-mode states.
#[kani::proof]
fn verify_acp_os_sandbox_and_session_mode_exhaustive() {
    let autonomy = any_autonomy();
    let sandbox = resolve_acp_os_sandbox(autonomy);

    if autonomy == AutonomyMode::FullAccess {
        assert!(sandbox == OsSandboxMode::Disabled);
    } else {
        assert!(sandbox == OsSandboxMode::WorkspaceWrite);
    }

    let active = any_opt_session_mode();
    let available = AcpAvailableSessionModes {
        has_plan: kani::any(),
        has_default: kani::any(),
        has_agent: kani::any(),
    };
    let desired = resolve_desired_acp_session_mode(autonomy, active, available);

    // Dispatch NEVER asks the harness to enter `AcceptEdits`, `Ask`, or `Other`.
    assert!(!matches!(
        desired,
        Some(AcpSessionMode::AcceptEdits | AcpSessionMode::Ask | AcpSessionMode::Other)
    ));

    if autonomy == AutonomyMode::PlanReadOnly {
        let expect_plan = available.has_plan && active != Some(AcpSessionMode::Plan);
        assert!(
            desired
                == if expect_plan {
                    Some(AcpSessionMode::Plan)
                } else {
                    None
                }
        );
    } else {
        assert!(desired != Some(AcpSessionMode::Plan));
        let needs_step_out = matches!(
            active,
            Some(AcpSessionMode::Plan | AcpSessionMode::AcceptEdits | AcpSessionMode::Ask)
        );
        if needs_step_out && available.has_default {
            assert!(desired == Some(AcpSessionMode::Default));
        } else if needs_step_out && available.has_agent {
            assert!(desired == Some(AcpSessionMode::Agent));
        } else {
            assert!(desired.is_none());
        }
    }
}

/// Direct exhaustive production proof over `select_permission_option`: a required one-shot
/// approval (`AllowOnceOnly`) NEVER escalates to `AllowAlways` and fails closed when
/// `allow_once` is unavailable.
#[kani::proof]
fn verify_acp_select_permission_option_never_escalates_allow_once() {
    let avail = any_option_availability();
    let grant = any_grant_policy();
    let selected = select_permission_option(avail, grant);

    // `select_permission_option` NEVER silently selects `AllowAlways`.
    assert!(selected != PermissionOptionSelection::AllowAlways);

    match grant {
        PermissionGrantPolicy::AllowOnceOnly => {
            if avail.has_allow_once {
                assert!(selected == PermissionOptionSelection::AllowOnce);
                assert!(selected.is_allow());
            } else {
                assert!(!selected.is_allow());
                if avail.has_reject_once {
                    assert!(selected == PermissionOptionSelection::RejectOnce);
                } else if avail.has_reject_always {
                    assert!(selected == PermissionOptionSelection::RejectAlways);
                } else {
                    assert!(selected == PermissionOptionSelection::Cancelled);
                }
            }
        }
        PermissionGrantPolicy::Reject => {
            assert!(!selected.is_allow());
            if avail.has_reject_once {
                assert!(selected == PermissionOptionSelection::RejectOnce);
            } else if avail.has_reject_always {
                assert!(selected == PermissionOptionSelection::RejectAlways);
            } else {
                assert!(selected == PermissionOptionSelection::Cancelled);
            }
        }
    }
}

/// Direct exhaustive production proof over `decide_acp_permission` under `PlanReadOnly`:
/// `PlanReadOnly` NEVER auto-allows file edits/writes, non-comms-MCP mutations, or privileged
/// operations, NEVER escalates to `NeedsApproval`, and NEVER honors `ApprovalDecision::Approved`.
#[kani::proof]
fn verify_acp_plan_read_only_never_auto_allows_writes_or_privileged_ops() {
    let os_sandbox_mode = any_os_sandbox_mode();
    let facts = any_operation_facts();
    let options = any_option_availability();
    let approval = any_approval_decision();
    let lease = any_lease();

    let decision = decide_acp_permission(
        AutonomyMode::PlanReadOnly,
        os_sandbox_mode,
        facts,
        options,
        approval,
        lease,
    );

    // PlanReadOnly NEVER consults or honors the human approval bridge.
    assert!(!matches!(
        decision,
        AcpPermissionDecision::NeedsApproval | AcpPermissionDecision::AllowApproved { .. }
    ));

    // Local file edits/writes are NEVER allowed under PlanReadOnly.
    if facts.tool_kind == AcpToolKindClass::LocalFileEdit {
        assert!(!decision.is_allow());
    }

    // Any non-comms-room-MCP operation (including all non-MCP commands, reads, writes,
    // privileged/deploy operations, and unverified/chat MCP tools) MUST decline.
    if !facts.is_comms_room_scoped_mcp || !facts.verified_comms_room_mcp {
        assert!(!decision.is_allow());
        assert!(matches!(decision, AcpPermissionDecision::Decline { .. }));
    }

    // Even when `AutoAllow` triggers, it can ONLY be verified room-scoped comms MCP with
    // active lease, pending pre-bridge check, correlated non-malformed bridge, non-edit kind,
    // and strictly `AllowOnce`.
    if let AcpPermissionDecision::AutoAllow {
        reason,
        wire_option,
    } = decision
    {
        assert!(reason == AcpAutoAllowReason::CommsRoomMcp);
        assert!(wire_option == PermissionOptionSelection::AllowOnce);
        assert!(lease == LeaseActive::Active);
        assert!(approval == ApprovalDecision::Pending);
        assert!(!facts.cursor_correlation_rejected);
        assert!(!facts.has_malformed_comms_bridge);
        assert!(facts.is_comms_room_scoped_mcp && facts.verified_comms_room_mcp);
        assert!(facts.tool_kind != AcpToolKindClass::LocalFileEdit);
        assert!(options.has_allow_once);
    }
}

/// Direct exhaustive production proof over `decide_acp_permission` across ALL autonomy modes,
/// actions, tool kinds, option availabilities, approval outcomes, and lease states: NO
/// combination EVER silently escalates a required one-shot approval into `AllowAlways`.
#[kani::proof]
fn verify_acp_no_silent_escalation_to_allow_always_exhaustive() {
    let autonomy = any_autonomy();
    let os_sandbox_mode = any_os_sandbox_mode();
    let facts = any_operation_facts();
    let options = any_option_availability();
    let approval = any_approval_decision();
    let lease = any_lease();

    let decision =
        decide_acp_permission(autonomy, os_sandbox_mode, facts, options, approval, lease);

    assert!(decision.wire_option() != Some(PermissionOptionSelection::AllowAlways));
    if decision.is_allow() {
        assert!(decision.wire_option() == Some(PermissionOptionSelection::AllowOnce));
        assert!(options.has_allow_once);
        assert!(lease == LeaseActive::Active);
    } else if let AcpPermissionDecision::Decline { wire_option, .. } = decision {
        assert!(!wire_option.is_allow());
    }
}

/// Direct exhaustive production proof over `decide_acp_permission`: lost lease, missing
/// `allow_once`, unresolved/rejected approval, rejected Cursor correlation, and malformed comms
/// bridge ALWAYS fail closed (never produce `Allow` / `AutoAllow`).
#[kani::proof]
fn verify_acp_fail_closed_gates_exhaustive() {
    let autonomy = any_autonomy();
    let os_sandbox_mode = any_os_sandbox_mode();
    let facts = any_operation_facts();
    let options = any_option_availability();
    let approval = any_approval_decision();
    let lease = any_lease();

    let decision =
        decide_acp_permission(autonomy, os_sandbox_mode, facts, options, approval, lease);

    // 1. Lost lease ALWAYS fails closed immediately with `LeaseLost`.
    if lease == LeaseActive::Lost {
        assert!(!decision.is_allow());
        assert!(matches!(
            decision,
            AcpPermissionDecision::Decline {
                reason: AcpDeclineReason::LeaseLost,
                ..
            }
        ));
    }

    // 2. Missing `allow_once` NEVER produces `Allow` (neither AutoAllow nor AllowApproved).
    if !options.has_allow_once {
        assert!(!decision.is_allow());
        if lease == LeaseActive::Active
            && approval == ApprovalDecision::Approved
            && autonomy != AutonomyMode::PlanReadOnly
        {
            assert!(matches!(
                decision,
                AcpPermissionDecision::Decline {
                    reason: AcpDeclineReason::MissingAllowOnce,
                    ..
                }
            ));
        }
    }

    // 3. Unresolved or rejected human approval ALWAYS fails closed as `Decline`.
    if matches!(
        approval,
        ApprovalDecision::Rejected | ApprovalDecision::Unresolved
    ) {
        assert!(!decision.is_allow());
        assert!(matches!(decision, AcpPermissionDecision::Decline { .. }));
    }

    // 4. Rejected Cursor correlation or malformed comms bridge NEVER auto-allows under ANY mode
    //    (including `FullAccess`).
    if approval == ApprovalDecision::Pending
        && (facts.cursor_correlation_rejected || facts.has_malformed_comms_bridge)
    {
        assert!(!decision.is_allow());
        if lease == LeaseActive::Active && autonomy == AutonomyMode::PlanReadOnly {
            assert!(matches!(
                decision,
                AcpPermissionDecision::Decline {
                    reason: AcpDeclineReason::ReadOnly,
                    ..
                }
            ));
        } else if lease == LeaseActive::Active {
            assert!(decision == AcpPermissionDecision::NeedsApproval);
        }
    }
}

/// Independent literal specification of privileged/deploy actions so proofs never rely on
/// production `is_privileged_or_deploy_action` as its own oracle.
const fn spec_is_privileged_or_deploy(action: ActionType) -> bool {
    matches!(
        action,
        ActionType::DeployProduction
            | ActionType::ModifyInfrastructure
            | ActionType::MergePullRequest
            | ActionType::DeployStaging
    )
}

/// Direct exhaustive production proof over `decide_acp_permission` and
/// `should_auto_approve_tool_in_auto_edit`: privileged/deploy actions and unconfined
/// out-of-workspace writes NEVER auto-allow under `ApprovalRequired`, `AutoEdit`, or
/// `AutoApprove` (nor privileged/deploy non-MCP actions under `FullAccess`), and `AutoApprove`
/// requires an active `WorkspaceWrite` OS sandbox for workspace auto-approvals.
#[kani::proof]
fn verify_acp_privileged_and_unconfined_writes_never_auto_allow() {
    let autonomy = any_autonomy();
    let os_sandbox_mode = any_os_sandbox_mode();
    let facts = any_operation_facts();
    let options = any_option_availability();

    // Verify `is_privileged_or_deploy_action` and `should_auto_approve_tool_in_auto_edit`
    // against the independent literal specification.
    let expected_priv_or_deploy = spec_is_privileged_or_deploy(facts.action);
    assert!(is_privileged_or_deploy_action(facts.action) == expected_priv_or_deploy);

    let auto_edit_ok =
        should_auto_approve_tool_in_auto_edit(facts.tool_kind, facts.action, facts.has_working_dir);
    let expected_auto_edit = !expected_priv_or_deploy
        && match facts.tool_kind {
            AcpToolKindClass::ReadOrSearch => true,
            AcpToolKindClass::LocalFileEdit => facts.has_working_dir,
            AcpToolKindClass::CommandOrOther => false,
        };
    assert!(auto_edit_ok == expected_auto_edit);

    let decision = decide_acp_permission(
        autonomy,
        os_sandbox_mode,
        facts,
        options,
        ApprovalDecision::Pending,
        LeaseActive::Active,
    );

    // 1. Privileged/deploy actions NEVER auto-allow on any non-MCP arm under ANY mode.
    if expected_priv_or_deploy && let AcpPermissionDecision::AutoAllow { reason, .. } = decision {
        assert!(matches!(
            reason,
            AcpAutoAllowReason::CommsRoomMcp | AcpAutoAllowReason::DispatchMcp
        ));
    }

    // 2. Unconfined or unbound local file writes NEVER auto-allow under PlanReadOnly,
    //    ApprovalRequired, AutoEdit, or AutoApprove.
    if facts.tool_kind == AcpToolKindClass::LocalFileEdit
        && (!facts.has_working_dir || !facts.paths_confined)
        && autonomy != AutonomyMode::FullAccess
    {
        assert!(!decision.is_allow());
    }

    // 3. ApprovalRequired NEVER auto-allows any local file edit (even confined).
    if autonomy == AutonomyMode::ApprovalRequired
        && facts.tool_kind == AcpToolKindClass::LocalFileEdit
    {
        assert!(!decision.is_allow());
    }

    // 4. AutoApprove NEVER auto-allows workspace edits or commands without an active
    //    `OsSandboxMode::WorkspaceWrite` OS sandbox.
    if autonomy == AutonomyMode::AutoApprove
        && (os_sandbox_mode != OsSandboxMode::WorkspaceWrite || !facts.os_sandbox_active)
        && let AcpPermissionDecision::AutoAllow { reason, .. } = decision
    {
        assert!(matches!(
            reason,
            AcpAutoAllowReason::CommsRoomMcp | AcpAutoAllowReason::DispatchMcp
        ));
    }
}

/// Direct exhaustive production proof over EVERY `AcpAutoAllowReason` variant and owner
/// approval resolution in `decide_acp_permission`:
/// - Every `AutoAllow` reason requires ALL of its mode, sandbox, MCP, confinement,
///   read-only inspection, privileged-action, bridge-integrity, lease, and `allow_once` guards.
/// - Valid single-action human owner approval (`ApprovalDecision::Approved`) with an active
///   lease and `allow_once` available under any non-`PlanReadOnly` mode is honoured with
///   `AllowApproved { wire_option: AllowOnce }`.
#[kani::proof]
fn verify_acp_auto_allow_reason_guards_and_owner_approval_exhaustive() {
    let autonomy = any_autonomy();
    let os_sandbox_mode = any_os_sandbox_mode();
    let facts = any_operation_facts();
    let options = any_option_availability();
    let approval = any_approval_decision();
    let lease = any_lease();

    let decision =
        decide_acp_permission(autonomy, os_sandbox_mode, facts, options, approval, lease);
    let is_priv = spec_is_privileged_or_deploy(facts.action);

    // Valid owner approval with active lease and `allow_once` in non-PlanReadOnly modes MUST be
    // honoured (cannot degenerate into an always-decline policy).
    if lease == LeaseActive::Active
        && approval == ApprovalDecision::Approved
        && autonomy != AutonomyMode::PlanReadOnly
        && options.has_allow_once
    {
        assert!(
            decision
                == AcpPermissionDecision::AllowApproved {
                    wire_option: PermissionOptionSelection::AllowOnce,
                }
        );
    }

    match decision {
        AcpPermissionDecision::AutoAllow {
            reason,
            wire_option,
        } => {
            assert!(wire_option == PermissionOptionSelection::AllowOnce);
            assert!(lease == LeaseActive::Active);
            assert!(approval == ApprovalDecision::Pending);
            assert!(options.has_allow_once);
            assert!(!facts.cursor_correlation_rejected);
            assert!(!facts.has_malformed_comms_bridge);

            match reason {
                AcpAutoAllowReason::CommsRoomMcp => {
                    assert!(facts.is_comms_room_scoped_mcp);
                    assert!(facts.verified_comms_room_mcp);
                    assert!(facts.tool_kind != AcpToolKindClass::LocalFileEdit);
                }
                AcpAutoAllowReason::DispatchMcp => {
                    assert!(autonomy != AutonomyMode::PlanReadOnly);
                    assert!(facts.has_dispatch_chat_mcp_bridge);
                    assert!(!facts.is_comms_room_scoped_mcp);
                    assert!(facts.verified_dispatch_chat_mcp);
                    assert!(facts.tool_kind != AcpToolKindClass::LocalFileEdit);
                }
                AcpAutoAllowReason::ReadOnlyInspection => {
                    assert!(autonomy == AutonomyMode::ApprovalRequired);
                    assert!(!is_priv);
                    assert!(!facts.looks_like_mcp);
                    assert!(facts.tool_kind != AcpToolKindClass::LocalFileEdit);
                    assert!(facts.safe_read_only_inspection);
                }
                AcpAutoAllowReason::FullAccess => {
                    assert!(autonomy == AutonomyMode::FullAccess);
                    assert!(!is_priv);
                    assert!(!(facts.is_comms_room_scoped_mcp && facts.looks_like_mcp));
                }
                AcpAutoAllowReason::AutoEditWorkspace => {
                    assert!(autonomy == AutonomyMode::AutoEdit);
                    assert!(!is_priv);
                    assert!(!facts.looks_like_mcp);
                    assert!(facts.has_working_dir);
                    assert!(facts.paths_confined);
                    assert!(matches!(
                        facts.tool_kind,
                        AcpToolKindClass::ReadOrSearch | AcpToolKindClass::LocalFileEdit
                    ));
                }
                AcpAutoAllowReason::AutoEditWorkspaceCommand => {
                    assert!(autonomy == AutonomyMode::AutoEdit);
                    assert!(!is_priv);
                    assert!(!facts.looks_like_mcp);
                    assert!(facts.tool_kind == AcpToolKindClass::CommandOrOther);
                    assert!(facts.has_working_dir);
                    assert!(facts.workspace_confined_command);
                }
                AcpAutoAllowReason::AutoApproveSandboxedWorkspace => {
                    assert!(autonomy == AutonomyMode::AutoApprove);
                    assert!(os_sandbox_mode == OsSandboxMode::WorkspaceWrite);
                    assert!(facts.os_sandbox_active);
                    assert!(!is_priv);
                    assert!(!facts.looks_like_mcp);
                    assert!(facts.has_working_dir);
                    assert!(facts.paths_confined);
                    assert!(matches!(
                        facts.tool_kind,
                        AcpToolKindClass::ReadOrSearch | AcpToolKindClass::LocalFileEdit
                    ));
                }
                AcpAutoAllowReason::AutoApproveSandboxedWorkspaceCommand => {
                    assert!(autonomy == AutonomyMode::AutoApprove);
                    assert!(os_sandbox_mode == OsSandboxMode::WorkspaceWrite);
                    assert!(facts.os_sandbox_active);
                    assert!(!is_priv);
                    assert!(!facts.looks_like_mcp);
                    assert!(facts.tool_kind == AcpToolKindClass::CommandOrOther);
                    assert!(facts.has_working_dir);
                    assert!(facts.workspace_confined_command);
                }
                AcpAutoAllowReason::UnboundAutoEditReadOnlyInspection => {
                    assert!(autonomy == AutonomyMode::AutoEdit);
                    assert!(!is_priv);
                    assert!(!facts.has_working_dir);
                    assert!(!facts.looks_like_mcp);
                    assert!(facts.tool_kind != AcpToolKindClass::LocalFileEdit);
                    assert!(facts.safe_read_only_inspection);
                }
            }
        }
        AcpPermissionDecision::AllowApproved { wire_option } => {
            assert!(wire_option == PermissionOptionSelection::AllowOnce);
            assert!(lease == LeaseActive::Active);
            assert!(approval == ApprovalDecision::Approved);
            assert!(autonomy != AutonomyMode::PlanReadOnly);
            assert!(options.has_allow_once);
        }
        AcpPermissionDecision::NeedsApproval => {
            assert!(lease == LeaseActive::Active);
            assert!(approval == ApprovalDecision::Pending);
            assert!(autonomy != AutonomyMode::PlanReadOnly);
        }
        AcpPermissionDecision::Decline {
            reason,
            wire_option,
        } => {
            assert!(!wire_option.is_allow());
            match reason {
                AcpDeclineReason::LeaseLost => {
                    assert!(lease == LeaseActive::Lost);
                }
                AcpDeclineReason::ReadOnly => {
                    assert!(lease == LeaseActive::Active);
                    assert!(autonomy == AutonomyMode::PlanReadOnly);
                }
                AcpDeclineReason::ApprovalRejected => {
                    assert!(lease == LeaseActive::Active);
                    assert!(autonomy != AutonomyMode::PlanReadOnly);
                    assert!(approval == ApprovalDecision::Rejected);
                }
                AcpDeclineReason::ApprovalUnresolved => {
                    assert!(lease == LeaseActive::Active);
                    assert!(autonomy != AutonomyMode::PlanReadOnly);
                    assert!(approval == ApprovalDecision::Unresolved);
                }
                AcpDeclineReason::MissingAllowOnce => {
                    assert!(lease == LeaseActive::Active);
                    assert!(autonomy != AutonomyMode::PlanReadOnly);
                    assert!(approval == ApprovalDecision::Approved);
                    assert!(!options.has_allow_once);
                }
            }
        }
    }
}
