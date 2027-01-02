//! Pure `Copy`, allocation-free ACP autonomy, OS-sandbox, session-mode, permission decision
//! matrix, and permission-option selection kernels.

use crate::domain::policy_scope::ActionType;

/// Effective chat autonomy mode for ACP sessions (`PlanReadOnly < ApprovalRequired < AutoEdit < AutoApprove < FullAccess`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AutonomyMode {
    PlanReadOnly,
    ApprovalRequired,
    AutoEdit,
    AutoApprove,
    FullAccess,
}

impl AutonomyMode {
    pub const ALL: [Self; 5] = [
        Self::PlanReadOnly,
        Self::ApprovalRequired,
        Self::AutoEdit,
        Self::AutoApprove,
        Self::FullAccess,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PlanReadOnly => "plan_read_only",
            Self::ApprovalRequired => "approval_required",
            Self::AutoEdit => "auto_edit",
            Self::AutoApprove => "auto_approve",
            Self::FullAccess => "full_access",
        }
    }

    /// Monotonic privilege rank (`0` = read-only, `4` = full-access).
    pub const fn rank(self) -> u8 {
        match self {
            Self::PlanReadOnly => 0,
            Self::ApprovalRequired => 1,
            Self::AutoEdit => 2,
            Self::AutoApprove => 3,
            Self::FullAccess => 4,
        }
    }
}

/// Requested OS-level workspace sandbox confinement mode for an ACP subprocess.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OsSandboxMode {
    Disabled,
    WorkspaceWrite,
}

/// Resolves the required OS-level workspace sandbox mode for an ACP subprocess given `autonomy`.
///
/// Only `FullAccess` disables OS-level workspace write confinement; every other mode
/// (`PlanReadOnly`, `ApprovalRequired`, `AutoEdit`, `AutoApprove`) enforces `WorkspaceWrite`.
pub const fn resolve_acp_os_sandbox(autonomy: AutonomyMode) -> OsSandboxMode {
    match autonomy {
        AutonomyMode::FullAccess => OsSandboxMode::Disabled,
        AutonomyMode::PlanReadOnly
        | AutonomyMode::ApprovalRequired
        | AutonomyMode::AutoEdit
        | AutonomyMode::AutoApprove => OsSandboxMode::WorkspaceWrite,
    }
}

/// Native ACP session mode identifier category negotiated via `session/set_mode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AcpSessionMode {
    Plan,
    AcceptEdits,
    Ask,
    Default,
    Agent,
    Other,
}

impl AcpSessionMode {
    pub const fn as_str(self) -> Option<&'static str> {
        match self {
            Self::Plan => Some("plan"),
            Self::AcceptEdits => Some("accept-edits"),
            Self::Ask => Some("ask"),
            Self::Default => Some("default"),
            Self::Agent => Some("agent"),
            Self::Other => None,
        }
    }
}

/// Advertised native ACP session mode availability.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AcpAvailableSessionModes {
    pub has_plan: bool,
    pub has_default: bool,
    pub has_agent: bool,
}

/// Determines whether Dispatch should send `session/set_mode` to align the ACP harness's
/// native session mode with `autonomy`.
///
/// - `PlanReadOnly` switches into `Plan` when advertised and not already active.
/// - Non-`PlanReadOnly` modes step out of `Plan`, `AcceptEdits`, or `Ask` into `Default`
///   (preferred) or `Agent` — NEVER into harness-level `AcceptEdits` — so Dispatch's
///   `session/request_permission` handling stays authoritative.
pub const fn resolve_desired_acp_session_mode(
    autonomy: AutonomyMode,
    active_mode: Option<AcpSessionMode>,
    available: AcpAvailableSessionModes,
) -> Option<AcpSessionMode> {
    if matches!(autonomy, AutonomyMode::PlanReadOnly) {
        if available.has_plan && !matches!(active_mode, Some(AcpSessionMode::Plan)) {
            return Some(AcpSessionMode::Plan);
        }
        return None;
    }
    if matches!(
        active_mode,
        Some(AcpSessionMode::Plan | AcpSessionMode::AcceptEdits | AcpSessionMode::Ask)
    ) {
        if available.has_default {
            return Some(AcpSessionMode::Default);
        }
        if available.has_agent {
            return Some(AcpSessionMode::Agent);
        }
    }
    None
}

/// Returns `true` when `action` is privileged or targets a deployment/infrastructure
/// environment and therefore MUST always require explicit human approval.
pub const fn is_privileged_or_deploy_action(action: ActionType) -> bool {
    action.is_privileged() || action.requires_environment()
}

/// Classified ACP tool-kind category for `session/request_permission`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AcpToolKindClass {
    /// Native `read` or `search` tool kind.
    ReadOrSearch,
    /// Local workspace file mutation (`edit`, `write`, `patch`, `delete`, `move`, `*filechange*`).
    LocalFileEdit,
    /// Arbitrary shell/command/terminal execution or unknown tool kind.
    CommandOrOther,
}

/// Returns `true` when a classified tool kind and action may be auto-approved under `AutoEdit`
/// workspace-edit rules (never privileged/deploy actions, never arbitrary commands).
pub const fn should_auto_approve_tool_in_auto_edit(
    tool_kind: AcpToolKindClass,
    action: ActionType,
    has_working_dir: bool,
) -> bool {
    if is_privileged_or_deploy_action(action) {
        return false;
    }
    match tool_kind {
        AcpToolKindClass::ReadOrSearch => true,
        AcpToolKindClass::LocalFileEdit => has_working_dir,
        AcpToolKindClass::CommandOrOther => false,
    }
}

/// Advertised permission option kinds present in ACP `session/request_permission` `params.options`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PermissionOptionAvailability {
    pub has_allow_once: bool,
    pub has_allow_always: bool,
    pub has_reject_once: bool,
    pub has_reject_always: bool,
}

/// Desired wire grant policy passed to [`select_permission_option`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionGrantPolicy {
    /// Permit strictly single-use `allow_once`; fail closed when absent (never escalate to `allow_always`).
    AllowOnceOnly,
    /// Decline the permission request (`reject_once` > `reject_always` > `cancelled`).
    Reject,
}

/// Concrete wire outcome kind selected for an ACP `session/request_permission` reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionOptionSelection {
    AllowOnce,
    AllowAlways,
    RejectOnce,
    RejectAlways,
    Cancelled,
}

impl PermissionOptionSelection {
    pub const fn is_allow(self) -> bool {
        matches!(self, Self::AllowOnce | Self::AllowAlways)
    }
}

/// Selects the exact ACP permission wire outcome from advertised option kinds.
///
/// Strictly enforces that `PermissionGrantPolicy::AllowOnceOnly` NEVER escalates to
/// `AllowAlways`; if `has_allow_once` is `false`, it fails closed to `RejectOnce`,
/// `RejectAlways`, or `Cancelled`.
pub const fn select_permission_option(
    availability: PermissionOptionAvailability,
    grant: PermissionGrantPolicy,
) -> PermissionOptionSelection {
    match grant {
        PermissionGrantPolicy::AllowOnceOnly => {
            if availability.has_allow_once {
                PermissionOptionSelection::AllowOnce
            } else if availability.has_reject_once {
                PermissionOptionSelection::RejectOnce
            } else if availability.has_reject_always {
                PermissionOptionSelection::RejectAlways
            } else {
                PermissionOptionSelection::Cancelled
            }
        }
        PermissionGrantPolicy::Reject => {
            if availability.has_reject_once {
                PermissionOptionSelection::RejectOnce
            } else if availability.has_reject_always {
                PermissionOptionSelection::RejectAlways
            } else {
                PermissionOptionSelection::Cancelled
            }
        }
    }
}

/// Human owner approval bridge outcome supplied to [`decide_acp_permission`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalDecision {
    /// Pre-bridge evaluation: no human approval card has been waited on yet.
    Pending,
    /// Human owner explicitly approved the single-action decision card.
    Approved,
    /// Human owner explicitly rejected the decision card.
    Rejected,
    /// Approval bridge was absent, cancelled, timed out, or failed to resolve.
    Unresolved,
}

/// Whether the turn's active ownership lease remained valid when resuming after approval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseActive {
    Active,
    Lost,
}

/// Typed `Copy` facts describing a single ACP `session/request_permission` request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperationFacts {
    pub action: ActionType,
    pub tool_kind: AcpToolKindClass,
    pub has_working_dir: bool,
    pub os_sandbox_active: bool,
    pub cursor_correlation_rejected: bool,
    pub is_comms_room_scoped_mcp: bool,
    pub has_dispatch_chat_mcp_bridge: bool,
    pub has_malformed_comms_bridge: bool,
    pub looks_like_mcp: bool,
    pub verified_comms_room_mcp: bool,
    pub verified_dispatch_chat_mcp: bool,
    pub paths_confined: bool,
    pub safe_read_only_inspection: bool,
    pub workspace_confined_command: bool,
}

/// Specific auto-approval rule that permitted an ACP permission request without human review.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcpAutoAllowReason {
    CommsRoomMcp,
    DispatchMcp,
    ReadOnlyInspection,
    FullAccess,
    AutoEditWorkspace,
    AutoEditWorkspaceCommand,
    AutoApproveSandboxedWorkspace,
    AutoApproveSandboxedWorkspaceCommand,
    UnboundAutoEditReadOnlyInspection,
}

/// Specific fail-closed decline reason returned by [`decide_acp_permission`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcpDeclineReason {
    ReadOnly,
    LeaseLost,
    ApprovalRejected,
    ApprovalUnresolved,
    MissingAllowOnce,
}

/// Decision produced by [`decide_acp_permission`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcpPermissionDecision {
    /// Auto-approved without consulting the human approval bridge (strictly `AllowOnce`).
    AutoAllow {
        reason: AcpAutoAllowReason,
        wire_option: PermissionOptionSelection,
    },
    /// Human owner approved a single-action decision card with an active lease and `allow_once`.
    AllowApproved {
        wire_option: PermissionOptionSelection,
    },
    /// Caller must escalate to the human approval bridge and re-evaluate with the resulting
    /// [`ApprovalDecision`] and [`LeaseActive`].
    NeedsApproval,
    /// Fail-closed decline; caller sends `wire_option` (`RejectOnce` / `RejectAlways` / `Cancelled`).
    Decline {
        reason: AcpDeclineReason,
        wire_option: PermissionOptionSelection,
    },
}

impl AcpPermissionDecision {
    /// Returns `true` iff this decision permits the requested ACP tool operation.
    pub const fn is_allow(self) -> bool {
        matches!(self, Self::AutoAllow { .. } | Self::AllowApproved { .. })
    }

    /// Returns the wire option selection when a concrete reply can be sent immediately.
    pub const fn wire_option(self) -> Option<PermissionOptionSelection> {
        match self {
            Self::AutoAllow { wire_option, .. }
            | Self::AllowApproved { wire_option }
            | Self::Decline { wire_option, .. } => Some(wire_option),
            Self::NeedsApproval => None,
        }
    }
}

/// Pure, exhaustive ACP autonomy and permission decision matrix.
///
/// Enforces:
/// - Lost lease (`LeaseActive::Lost`) ALWAYS fails closed with [`AcpDeclineReason::LeaseLost`].
/// - `PlanReadOnly` ONLY permits verified room-scoped Dispatch comms MCP tools (never file edits,
///   non-comms commands, or privileged/deploy ops; never consults or honors the approval bridge).
/// - Rejected Cursor correlation or malformed comms bridges NEVER auto-allow under ANY mode
///   (including `FullAccess`).
/// - Privileged/deploy actions (`MergePullRequest`, `DeployStaging`, `DeployProduction`,
///   `ModifyInfrastructure`) NEVER auto-allow on any non-MCP arm under ANY mode.
/// - Unconfined out-of-workspace file writes NEVER auto-allow under `PlanReadOnly`,
///   `ApprovalRequired`, `AutoEdit`, or `AutoApprove`.
/// - `AutoApprove` requires BOTH `os_sandbox_mode == WorkspaceWrite` and `os_sandbox_active`
///   to auto-allow workspace edits or workspace-confined commands.
/// - Missing `allow_once` NEVER produces `Allow` and NEVER silently escalates to `AllowAlways`
///   (neither on auto-approval nor after single-action human approval under ANY mode).
pub const fn decide_acp_permission(
    autonomy: AutonomyMode,
    os_sandbox_mode: OsSandboxMode,
    facts: OperationFacts,
    options: PermissionOptionAvailability,
    approval: ApprovalDecision,
    lease: LeaseActive,
) -> AcpPermissionDecision {
    if matches!(lease, LeaseActive::Lost) {
        return AcpPermissionDecision::Decline {
            reason: AcpDeclineReason::LeaseLost,
            wire_option: select_permission_option(options, PermissionGrantPolicy::Reject),
        };
    }

    match approval {
        ApprovalDecision::Pending => {
            // 1. Verified room-scoped Dispatch comms MCP tool (permitted even under PlanReadOnly).
            if !facts.cursor_correlation_rejected
                && !facts.has_malformed_comms_bridge
                && facts.is_comms_room_scoped_mcp
                && facts.verified_comms_room_mcp
                && !matches!(facts.tool_kind, AcpToolKindClass::LocalFileEdit)
                && options.has_allow_once
            {
                return AcpPermissionDecision::AutoAllow {
                    reason: AcpAutoAllowReason::CommsRoomMcp,
                    wire_option: select_permission_option(
                        options,
                        PermissionGrantPolicy::AllowOnceOnly,
                    ),
                };
            }

            // 2. PlanReadOnly declines all other operations immediately without opening a bridge.
            if matches!(autonomy, AutonomyMode::PlanReadOnly) {
                return AcpPermissionDecision::Decline {
                    reason: AcpDeclineReason::ReadOnly,
                    wire_option: select_permission_option(options, PermissionGrantPolicy::Reject),
                };
            }

            // 3. Verified `/chat` Dispatch MCP tool on a non-comms-room-scoped bridge.
            if !facts.cursor_correlation_rejected
                && !facts.has_malformed_comms_bridge
                && facts.has_dispatch_chat_mcp_bridge
                && !facts.is_comms_room_scoped_mcp
                && facts.verified_dispatch_chat_mcp
                && !matches!(facts.tool_kind, AcpToolKindClass::LocalFileEdit)
                && options.has_allow_once
            {
                return AcpPermissionDecision::AutoAllow {
                    reason: AcpAutoAllowReason::DispatchMcp,
                    wire_option: select_permission_option(
                        options,
                        PermissionGrantPolicy::AllowOnceOnly,
                    ),
                };
            }

            // 4-10. Mode-specific auto-allow rules (all fail closed on rejected correlation,
            // malformed comms bridge, privileged/deploy actions, and missing `allow_once`).
            if facts.cursor_correlation_rejected
                || facts.has_malformed_comms_bridge
                || !options.has_allow_once
                || is_privileged_or_deploy_action(facts.action)
            {
                return AcpPermissionDecision::NeedsApproval;
            }

            match autonomy {
                AutonomyMode::PlanReadOnly => AcpPermissionDecision::Decline {
                    reason: AcpDeclineReason::ReadOnly,
                    wire_option: select_permission_option(options, PermissionGrantPolicy::Reject),
                },
                AutonomyMode::ApprovalRequired => {
                    if !facts.looks_like_mcp
                        && !matches!(facts.tool_kind, AcpToolKindClass::LocalFileEdit)
                        && facts.safe_read_only_inspection
                    {
                        AcpPermissionDecision::AutoAllow {
                            reason: AcpAutoAllowReason::ReadOnlyInspection,
                            wire_option: select_permission_option(
                                options,
                                PermissionGrantPolicy::AllowOnceOnly,
                            ),
                        }
                    } else {
                        AcpPermissionDecision::NeedsApproval
                    }
                }
                AutonomyMode::FullAccess => {
                    if !(facts.is_comms_room_scoped_mcp && facts.looks_like_mcp) {
                        AcpPermissionDecision::AutoAllow {
                            reason: AcpAutoAllowReason::FullAccess,
                            wire_option: select_permission_option(
                                options,
                                PermissionGrantPolicy::AllowOnceOnly,
                            ),
                        }
                    } else {
                        AcpPermissionDecision::NeedsApproval
                    }
                }
                AutonomyMode::AutoEdit => {
                    if !facts.looks_like_mcp
                        && facts.has_working_dir
                        && should_auto_approve_tool_in_auto_edit(
                            facts.tool_kind,
                            facts.action,
                            facts.has_working_dir,
                        )
                        && facts.paths_confined
                    {
                        AcpPermissionDecision::AutoAllow {
                            reason: AcpAutoAllowReason::AutoEditWorkspace,
                            wire_option: select_permission_option(
                                options,
                                PermissionGrantPolicy::AllowOnceOnly,
                            ),
                        }
                    } else if !facts.looks_like_mcp
                        && matches!(facts.tool_kind, AcpToolKindClass::CommandOrOther)
                        && facts.has_working_dir
                        && facts.workspace_confined_command
                    {
                        AcpPermissionDecision::AutoAllow {
                            reason: AcpAutoAllowReason::AutoEditWorkspaceCommand,
                            wire_option: select_permission_option(
                                options,
                                PermissionGrantPolicy::AllowOnceOnly,
                            ),
                        }
                    } else if !facts.has_working_dir
                        && !facts.looks_like_mcp
                        && !matches!(facts.tool_kind, AcpToolKindClass::LocalFileEdit)
                        && facts.safe_read_only_inspection
                    {
                        AcpPermissionDecision::AutoAllow {
                            reason: AcpAutoAllowReason::UnboundAutoEditReadOnlyInspection,
                            wire_option: select_permission_option(
                                options,
                                PermissionGrantPolicy::AllowOnceOnly,
                            ),
                        }
                    } else {
                        AcpPermissionDecision::NeedsApproval
                    }
                }
                AutonomyMode::AutoApprove => {
                    let sandbox_enforced = matches!(os_sandbox_mode, OsSandboxMode::WorkspaceWrite)
                        && facts.os_sandbox_active;
                    if !facts.looks_like_mcp
                        && facts.has_working_dir
                        && sandbox_enforced
                        && should_auto_approve_tool_in_auto_edit(
                            facts.tool_kind,
                            facts.action,
                            facts.has_working_dir,
                        )
                        && facts.paths_confined
                    {
                        AcpPermissionDecision::AutoAllow {
                            reason: AcpAutoAllowReason::AutoApproveSandboxedWorkspace,
                            wire_option: select_permission_option(
                                options,
                                PermissionGrantPolicy::AllowOnceOnly,
                            ),
                        }
                    } else if !facts.looks_like_mcp
                        && matches!(facts.tool_kind, AcpToolKindClass::CommandOrOther)
                        && facts.has_working_dir
                        && sandbox_enforced
                        && facts.workspace_confined_command
                    {
                        AcpPermissionDecision::AutoAllow {
                            reason: AcpAutoAllowReason::AutoApproveSandboxedWorkspaceCommand,
                            wire_option: select_permission_option(
                                options,
                                PermissionGrantPolicy::AllowOnceOnly,
                            ),
                        }
                    } else {
                        AcpPermissionDecision::NeedsApproval
                    }
                }
            }
        }
        ApprovalDecision::Rejected => AcpPermissionDecision::Decline {
            reason: if matches!(autonomy, AutonomyMode::PlanReadOnly) {
                AcpDeclineReason::ReadOnly
            } else {
                AcpDeclineReason::ApprovalRejected
            },
            wire_option: select_permission_option(options, PermissionGrantPolicy::Reject),
        },
        ApprovalDecision::Unresolved => AcpPermissionDecision::Decline {
            reason: if matches!(autonomy, AutonomyMode::PlanReadOnly) {
                AcpDeclineReason::ReadOnly
            } else {
                AcpDeclineReason::ApprovalUnresolved
            },
            wire_option: select_permission_option(options, PermissionGrantPolicy::Reject),
        },
        ApprovalDecision::Approved => {
            if matches!(autonomy, AutonomyMode::PlanReadOnly) {
                return AcpPermissionDecision::Decline {
                    reason: AcpDeclineReason::ReadOnly,
                    wire_option: select_permission_option(options, PermissionGrantPolicy::Reject),
                };
            }
            if !options.has_allow_once {
                return AcpPermissionDecision::Decline {
                    reason: AcpDeclineReason::MissingAllowOnce,
                    wire_option: select_permission_option(options, PermissionGrantPolicy::Reject),
                };
            }
            AcpPermissionDecision::AllowApproved {
                wire_option: select_permission_option(
                    options,
                    PermissionGrantPolicy::AllowOnceOnly,
                ),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE_FACTS: OperationFacts = OperationFacts {
        action: ActionType::PushCode,
        tool_kind: AcpToolKindClass::LocalFileEdit,
        has_working_dir: true,
        os_sandbox_active: true,
        cursor_correlation_rejected: false,
        is_comms_room_scoped_mcp: false,
        has_dispatch_chat_mcp_bridge: false,
        has_malformed_comms_bridge: false,
        looks_like_mcp: false,
        verified_comms_room_mcp: false,
        verified_dispatch_chat_mcp: false,
        paths_confined: true,
        safe_read_only_inspection: false,
        workspace_confined_command: false,
    };

    const ALLOW_ALWAYS_ONLY: PermissionOptionAvailability = PermissionOptionAvailability {
        has_allow_once: false,
        has_allow_always: true,
        has_reject_once: true,
        has_reject_always: false,
    };

    #[test]
    fn full_access_malformed_comms_bridge_and_missing_allow_once_fail_closed() {
        let mut malformed = BASE_FACTS;
        malformed.has_malformed_comms_bridge = true;
        let opts = PermissionOptionAvailability {
            has_allow_once: true,
            has_allow_always: true,
            has_reject_once: true,
            has_reject_always: false,
        };
        assert_eq!(
            decide_acp_permission(
                AutonomyMode::FullAccess,
                OsSandboxMode::Disabled,
                malformed,
                opts,
                ApprovalDecision::Pending,
                LeaseActive::Active,
            ),
            AcpPermissionDecision::NeedsApproval
        );

        // Single-action owner approval of a privileged action under FullAccess must fail closed
        // when only `allow_always` is advertised.
        let mut prod = BASE_FACTS;
        prod.action = ActionType::DeployProduction;
        assert_eq!(
            decide_acp_permission(
                AutonomyMode::FullAccess,
                OsSandboxMode::Disabled,
                prod,
                ALLOW_ALWAYS_ONLY,
                ApprovalDecision::Approved,
                LeaseActive::Active,
            ),
            AcpPermissionDecision::Decline {
                reason: AcpDeclineReason::MissingAllowOnce,
                wire_option: PermissionOptionSelection::RejectOnce,
            }
        );
    }
}
