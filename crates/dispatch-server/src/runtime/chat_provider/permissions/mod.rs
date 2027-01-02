//! Permissions engine for ACP and Codex chat harnesses: fact extraction, workspace/path
//! confinement, Dispatch MCP verification, read-only & workspace-confined shell validation,
//! Cursor tool-call correlation, and `acp_policy` kernel decision helpers.

mod cursor_correlation;
mod decision;
mod dispatch_mcp;
mod facts;
mod paths;
mod read_only;
mod shell;
mod workspace_shell;

pub(super) use cursor_correlation::{
    CursorPermissionCorrelation, CursorTrackedToolCalls, correlate_cursor_acp_permission_request,
    record_cursor_acp_tool_call_update, retire_all_cursor_tool_calls,
    retire_cursor_permission_request_tool_calls,
};
pub(super) use decision::{
    action_type_to_kernel, autonomy_to_kernel, build_acp_chat_permission_response,
    build_acp_chat_permission_response_for_selection, classify_acp_permission_request,
    classify_acp_tool_kind_class, classify_codex_approval_request, codex_autonomy_params,
    desired_acp_mode_for_autonomy, extract_acp_permission_options, is_privileged_or_deploy_action,
    is_safe_read_only_acp_permission_for_correlation, os_sandbox_from_kernel,
    redacted_acp_permission_log_fields, should_auto_approve_in_auto_edit,
};
pub(super) use dispatch_mcp::{
    ALLOWED_COMMS_ROOM_MCP_TOOLS, ALLOWED_DISPATCH_CHAT_MCP_TOOLS, acp_permission_looks_like_mcp,
    comms_room_scoped_bridge_room_id, is_verified_comms_room_mcp_permission_request_for_runtime,
    is_verified_dispatch_chat_mcp_permission_request_for_runtime,
    should_accept_codex_mcp_elicitation,
};
pub(super) use paths::{acp_permission_paths_confined, codex_file_change_paths_confined};
pub(super) use read_only::is_safe_read_only_codex_command_approval_for_turn;
pub(super) use workspace_shell::{
    is_workspace_confined_acp_command_permission_request,
    is_workspace_confined_codex_command_approval_for_turn,
};

#[cfg(test)]
pub(crate) use shell::{is_safe_read_only_shell_argv, is_safe_read_only_shell_command};

#[cfg(test)]
pub(super) use cursor_correlation::{
    MAX_RETIRED_CURSOR_TOOL_CALLS, MAX_TRACKED_CURSOR_TOOL_CALLS,
    cursor_permission_has_non_empty_command, parse_cursor_allowlist_descriptor_content,
};
#[cfg(test)]
pub(super) use dispatch_mcp::{
    is_verified_comms_room_mcp_permission_request, is_verified_dispatch_chat_mcp_permission_request,
};
#[cfg(test)]
pub(super) use facts::{extract_changes_value, extract_command_value};
#[cfg(test)]
pub(super) use paths::is_confined_read_only_path;
#[cfg(test)]
pub(super) use read_only::{
    is_safe_read_only_acp_permission_request,
    is_safe_read_only_acp_permission_request_with_git_policy,
    is_safe_read_only_codex_command_approval,
};
#[cfg(test)]
pub(super) use shell::parse_simple_posix_tokens;
#[cfg(test)]
pub(super) use workspace_shell::{
    is_workspace_confined_shell_argv, is_workspace_confined_shell_command,
};
