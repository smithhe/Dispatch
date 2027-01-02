//! Capability-declaring multi-harness chat provider abstraction and first-class runtime
//! implementations (`Codex`, `CursorCloud`, `Antigravity`, plus deterministic `MockHarnessProvider`).
//!
//! Designed so additional chat harnesses (e.g. Claude Code, OpenCode, etc.) can be added as
//! standalone adapter modules implementing [`HarnessProvider`] without modifying turn orchestration.

mod acp;
mod codex;
mod contract;
mod cursor;
mod mock;
mod normalization;
mod permissions;
mod registry;
mod sandbox;
mod types;
mod workspace;

pub use acp::{
    AcpChatConnection, AcpChatProvider, AcpChatTransport, AntigravityChatProvider,
    DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT, DEFAULT_ACP_STEER_CANCEL_TIMEOUT, DEFAULT_CURSOR_ACP_ARGS,
    DEFAULT_CURSOR_ACP_BINARY, MAX_ACP_CHAT_HANDSHAKE_TIMEOUT, StdAcpChatTransport,
};
pub use codex::CodexChatProvider;
pub use contract::HarnessProvider;
pub use cursor::CursorCloudChatProvider;
pub use mock::{
    MockCompactBehavior, MockHarnessProvider, MockTurnBehavior, RecordedMockCompactCall,
    RecordedMockTurnCall,
};
#[allow(unused_imports)]
pub(crate) use normalization::sanitize_provider_text;
pub use normalization::{
    normalize_acp_notification, normalize_acp_notification_with_subagents,
    normalize_codex_notification, sanitize_provider_event,
};
pub use registry::{ChatProviderRegistry, HarnessProviderRegistry};
pub use types::{
    CancelApprovalOutcome, ChatApprovalBridge, ChatApprovalDecision, ChatApprovalRequest,
    ChatProviderError, ChatProviderTurnOutput, ChatProviderTurnRequest, ChatSessionCompactOutput,
    ChatSessionCompactRequest, ChatTurnEvent, HarnessCapabilities, HarnessProviderDescriptor,
    PendingChatApproval,
};

#[cfg(test)]
pub(crate) use permissions::{is_safe_read_only_shell_argv, is_safe_read_only_shell_command};

#[cfg(test)]
use std::collections::{HashMap, VecDeque};
#[cfg(test)]
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(test)]
use std::sync::{Arc, Mutex as StdMutex};
#[cfg(test)]
use std::time::{Duration, Instant};

#[cfg(test)]
use async_trait::async_trait;
#[cfg(test)]
use dispatch_core::{
    ActionType, AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnEventKind, ChatTurnId,
    DecisionCardId, OrgId, RuntimeKind,
};
#[cfg(test)]
use dispatch_kernels::runtime::codex_compact::{CompactErrorId, TurnKey};
#[cfg(test)]
use futures_util::{SinkExt, StreamExt};
#[cfg(test)]
use serde_json::{Value, json};
#[cfg(test)]
use tokio::sync::{mpsc, oneshot};
#[cfg(test)]
use tokio::time::timeout;
#[cfg(test)]
use tokio_tungstenite::tungstenite::Message;

#[cfg(test)]
use crate::writing::config::AcpHarnessConfig;

#[cfg(test)]
use super::codex::CodexAdapterConfig;
#[cfg(test)]
use super::cursor_cloud::CursorCloudAdapterConfig;
#[cfg(test)]
use super::os_sandbox::AcpOsSandboxMode;
#[cfg(test)]
use super::types::{McpBridgeConfig, RuntimeSecret};

#[cfg(test)]
use acp::{
    AcpSteerCmd, classify_acp_set_model_error, is_acp_model_rejection_error,
    is_acp_prompt_cancelled_error, is_acp_set_model_session_expired_error,
    probe_mcp_dynamic_token_file_blocking,
};
#[cfg(test)]
use codex::{
    CodexCompactTracker, CodexControlCmd, CompactEvent, MAX_PRE_ACK_COMPACT_EVENTS,
    MAX_TRACKED_COMPACT_TURNS, build_codex_mcp_config, is_codex_handle_expired_error,
};
#[cfg(test)]
use contract::MAX_PAUSED_BUFFERED_FRAMES;
#[cfg(test)]
use cursor::extract_cursor_conversation_reply;
#[cfg(test)]
use normalization::{
    MAX_TOOL_FAILURE_SUMMARY_CHARS, extract_acp_mcp_tool_name, extract_acp_tool_name,
    extract_explicit_subagent_role, extract_mcp_title_tool_name, extract_subagent_role,
    normalize_acp_notification_with_state, normalize_codex_notification_with_secrets,
    paragraph_break_separator,
};
#[cfg(test)]
use permissions::{
    ALLOWED_COMMS_ROOM_MCP_TOOLS, ALLOWED_DISPATCH_CHAT_MCP_TOOLS, CursorPermissionCorrelation,
    CursorTrackedToolCalls, MAX_RETIRED_CURSOR_TOOL_CALLS, MAX_TRACKED_CURSOR_TOOL_CALLS,
    acp_permission_paths_confined, classify_acp_permission_request,
    classify_codex_approval_request, codex_autonomy_params, codex_file_change_paths_confined,
    comms_room_scoped_bridge_room_id, correlate_cursor_acp_permission_request,
    cursor_permission_has_non_empty_command, extract_changes_value, extract_command_value,
    is_confined_read_only_path, is_privileged_or_deploy_action,
    is_safe_read_only_acp_permission_request,
    is_safe_read_only_acp_permission_request_with_git_policy,
    is_safe_read_only_codex_command_approval, is_safe_read_only_codex_command_approval_for_turn,
    is_verified_comms_room_mcp_permission_request,
    is_verified_comms_room_mcp_permission_request_for_runtime,
    is_verified_dispatch_chat_mcp_permission_request,
    is_verified_dispatch_chat_mcp_permission_request_for_runtime,
    is_workspace_confined_acp_command_permission_request, is_workspace_confined_shell_argv,
    is_workspace_confined_shell_command, parse_cursor_allowlist_descriptor_content,
    parse_simple_posix_tokens, record_cursor_acp_tool_call_update,
    should_accept_codex_mcp_elicitation, should_auto_approve_in_auto_edit,
};
#[cfg(test)]
use workspace::{is_path_strictly_within_workspace, is_workspace_git_config_safe_for_read_only};

#[cfg(test)]
mod tests;
