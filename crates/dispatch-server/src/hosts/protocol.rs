//! Typed multiplexed WebSocket tunnel protocol between `dispatch-server` and `dispatch-host`.
//!
//! Security invariants:
//! - Strict bounded message size ([`MAX_TUNNEL_MESSAGE_BYTES`]) on both ends.
//! - ZERO CLI OAuth tokens ever cross the tunnel; only public official `https://` sign-in URLs,
//!   optional device codes, non-secret account hints, and status snapshots are transmitted.
//! - Secret fields (such as pasted Antigravity auth codes, optional API keys for explicit
//!   `cloud_api`/`external_ws` fallback, and short-lived turn MCP tokens) are redacted in `Debug`.

use std::collections::BTreeMap;
use std::fmt;

use dispatch_core::{
    ActionType, AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnId, DecisionCardId, HostId,
    OrgId, RuntimeKind,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::ToSchema;

use crate::owner::types::ChatSkillsCatalogResponse;
use crate::runtime::{
    CancelApprovalOutcome, ChatProviderTurnOutput, ChatTurnEvent, DEFAULT_CODEX_BINARY,
    DEFAULT_CURSOR_ACP_BINARY, ProviderAuthSessionSnapshot, ProviderCliTransport,
};
use crate::writing::config::DEFAULT_ACP_BINARY;

/// Maximum serialized WebSocket tunnel frame size (2 MiB).
pub const MAX_TUNNEL_MESSAGE_BYTES: usize = 2 * 1024 * 1024;
/// Default WebSocket heartbeat interval advertised in `HelloAck`.
pub const DEFAULT_HEARTBEAT_INTERVAL_SECS: u64 = 25;

/// Detected harness CLI availability reported by a host (local or remote).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct InstalledRuntimesSummary {
    #[serde(default)]
    pub codex: bool,
    #[serde(default)]
    pub antigravity: bool,
    #[serde(default)]
    pub cursor_cloud: bool,
}

impl InstalledRuntimesSummary {
    /// Probes local CLI executables (`codex`, `agy`, `cursor-agent`) via `transport`.
    pub fn detect(transport: &dyn ProviderCliTransport) -> Self {
        Self {
            codex: transport.binary_exists(DEFAULT_CODEX_BINARY),
            antigravity: transport.binary_exists(DEFAULT_ACP_BINARY),
            cursor_cloud: transport.binary_exists(DEFAULT_CURSOR_ACP_BINARY),
        }
    }

    /// Returns whether the CLI for `runtime_kind` is installed on the host.
    pub const fn is_installed(&self, runtime_kind: RuntimeKind) -> bool {
        match runtime_kind {
            RuntimeKind::Codex => self.codex,
            RuntimeKind::Antigravity => self.antigravity,
            RuntimeKind::CursorCloud => self.cursor_cloud,
        }
    }

    /// Serializes into a JSON object for `linked_hosts.installed_runtimes_json`.
    pub fn to_json_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or_else(|_| serde_json::json!({}))
    }

    /// Parses from `linked_hosts.installed_runtimes_json`, defaulting missing fields to `false`.
    pub fn from_json_value(value: &Value) -> Self {
        serde_json::from_value(value.clone()).unwrap_or_default()
    }
}

/// Wire representation of [`CancelApprovalOutcome`] returned from `dispatch-server` to `dispatch-host`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteCancelApprovalOutcome {
    Cancelled,
    AlreadyResolved,
    Failed,
}

impl From<CancelApprovalOutcome> for RemoteCancelApprovalOutcome {
    fn from(value: CancelApprovalOutcome) -> Self {
        match value {
            CancelApprovalOutcome::Cancelled => Self::Cancelled,
            CancelApprovalOutcome::AlreadyResolved => Self::AlreadyResolved,
            CancelApprovalOutcome::Failed => Self::Failed,
        }
    }
}

impl From<RemoteCancelApprovalOutcome> for CancelApprovalOutcome {
    fn from(value: RemoteCancelApprovalOutcome) -> Self {
        match value {
            RemoteCancelApprovalOutcome::Cancelled => Self::Cancelled,
            RemoteCancelApprovalOutcome::AlreadyResolved => Self::AlreadyResolved,
            RemoteCancelApprovalOutcome::Failed => Self::Failed,
        }
    }
}

/// Typed top-level frame exchanged over `/api/v1/hosts/ws`.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TunnelFrame {
    Hello {
        host_id: HostId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        hostname: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        os: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        arch: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        daemon_version: Option<String>,
        #[serde(default)]
        installed_runtimes: InstalledRuntimesSummary,
        #[serde(default)]
        supports_native_compact_rpc: bool,
    },
    HelloAck {
        server_version: String,
        heartbeat_interval_secs: u64,
    },
    Ping {
        ts_ms: i64,
    },
    Pong {
        ts_ms: i64,
    },
    RpcRequest {
        request_id: String,
        payload: HostRpcRequest,
    },
    RpcResponse {
        request_id: String,
        result: HostRpcResult,
    },
    TurnEvent {
        turn_id: ChatTurnId,
        event: ChatTurnEvent,
    },
    TurnApprovalRequest {
        approval_id: String,
        turn_id: ChatTurnId,
        action: ActionType,
        summary: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        repository: Option<String>,
    },
    /// Server acknowledgement returning the real persisted [`DecisionCardId`] (or `None` when
    /// approval registration failed/was blocked) so `dispatch-host` never leaks synthetic IDs.
    TurnApprovalRegistered {
        approval_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        decision_card_id: Option<DecisionCardId>,
    },
    TurnApprovalResponse {
        approval_id: String,
        approved: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        decision_card_id: Option<DecisionCardId>,
        resolution: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    TurnApprovalCancel {
        approval_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        decision_card_id: Option<DecisionCardId>,
        resolution: String,
        reason: String,
    },
    /// Server acknowledgement returning the authoritative storage CAS [`RemoteCancelApprovalOutcome`].
    TurnApprovalCancelAck {
        approval_id: String,
        outcome: RemoteCancelApprovalOutcome,
    },
}

impl fmt::Debug for TunnelFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Hello {
                host_id,
                hostname,
                os,
                arch,
                daemon_version,
                installed_runtimes,
                supports_native_compact_rpc,
            } => f
                .debug_struct("TunnelFrame::Hello")
                .field("host_id", host_id)
                .field("hostname", hostname)
                .field("os", os)
                .field("arch", arch)
                .field("daemon_version", daemon_version)
                .field("installed_runtimes", installed_runtimes)
                .field("supports_native_compact_rpc", supports_native_compact_rpc)
                .finish(),
            Self::HelloAck {
                server_version,
                heartbeat_interval_secs,
            } => f
                .debug_struct("TunnelFrame::HelloAck")
                .field("server_version", server_version)
                .field("heartbeat_interval_secs", heartbeat_interval_secs)
                .finish(),
            Self::Ping { ts_ms } => f
                .debug_struct("TunnelFrame::Ping")
                .field("ts_ms", ts_ms)
                .finish(),
            Self::Pong { ts_ms } => f
                .debug_struct("TunnelFrame::Pong")
                .field("ts_ms", ts_ms)
                .finish(),
            Self::RpcRequest {
                request_id,
                payload,
            } => f
                .debug_struct("TunnelFrame::RpcRequest")
                .field("request_id", request_id)
                .field("payload", payload)
                .finish(),
            Self::RpcResponse { request_id, result } => f
                .debug_struct("TunnelFrame::RpcResponse")
                .field("request_id", request_id)
                .field("result", result)
                .finish(),
            Self::TurnEvent { turn_id, event } => f
                .debug_struct("TunnelFrame::TurnEvent")
                .field("turn_id", turn_id)
                .field("event_kind", &event.kind())
                .finish(),
            Self::TurnApprovalRequest {
                approval_id,
                turn_id,
                action,
                ..
            } => f
                .debug_struct("TunnelFrame::TurnApprovalRequest")
                .field("approval_id", approval_id)
                .field("turn_id", turn_id)
                .field("action", action)
                .finish(),
            Self::TurnApprovalRegistered {
                approval_id,
                decision_card_id,
            } => f
                .debug_struct("TunnelFrame::TurnApprovalRegistered")
                .field("approval_id", approval_id)
                .field("decision_card_id", decision_card_id)
                .finish(),
            Self::TurnApprovalResponse {
                approval_id,
                approved,
                decision_card_id,
                resolution,
                ..
            } => f
                .debug_struct("TunnelFrame::TurnApprovalResponse")
                .field("approval_id", approval_id)
                .field("approved", approved)
                .field("decision_card_id", decision_card_id)
                .field("resolution", resolution)
                .finish(),
            Self::TurnApprovalCancel {
                approval_id,
                decision_card_id,
                resolution,
                ..
            } => f
                .debug_struct("TunnelFrame::TurnApprovalCancel")
                .field("approval_id", approval_id)
                .field("decision_card_id", decision_card_id)
                .field("resolution", resolution)
                .finish(),
            Self::TurnApprovalCancelAck {
                approval_id,
                outcome,
            } => f
                .debug_struct("TunnelFrame::TurnApprovalCancelAck")
                .field("approval_id", approval_id)
                .field("outcome", outcome)
                .finish(),
        }
    }
}

/// RPC requests dispatched from `dispatch-server` to a connected `dispatch-host`.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "method", rename_all = "snake_case")]
pub enum HostRpcRequest {
    AuthProbe {
        agent_id: AgentId,
        runtime_kind: RuntimeKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        binary_path: Option<String>,
    },
    AuthStart {
        agent_id: AgentId,
        runtime_kind: RuntimeKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        binary_path: Option<String>,
    },
    AuthStatus {
        agent_id: AgentId,
        runtime_kind: RuntimeKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        binary_path: Option<String>,
    },
    AuthSubmitCode {
        agent_id: AgentId,
        runtime_kind: RuntimeKind,
        code: String,
    },
    AuthCancel {
        agent_id: AgentId,
        runtime_kind: RuntimeKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    AuthLogout {
        agent_id: AgentId,
        runtime_kind: RuntimeKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        binary_path: Option<String>,
    },
    TurnStart {
        req: Box<RemoteTurnStartPayload>,
    },
    TurnInterrupt {
        session_id: ChatSessionId,
        turn_id: ChatTurnId,
        reason: String,
    },
    TurnSteer {
        session_id: ChatSessionId,
        turn_id: ChatTurnId,
        guidance: String,
    },
    SessionCompact {
        org_id: OrgId,
        session_id: ChatSessionId,
    },
    SessionNativeCompact {
        org_id: OrgId,
        session_id: ChatSessionId,
        agent_id: AgentId,
        runtime_kind: RuntimeKind,
        mode: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        binary_path: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ws_url: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        api_base_url: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        api_secret: Option<String>,
        existing_handle: Value,
        timeout_ms: u64,
    },
    SkillsList {
        agent_id: AgentId,
    },
    ModelsList {
        agent_id: AgentId,
        runtime_kind: RuntimeKind,
        mode: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        binary_path: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ws_url: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        api_base_url: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        api_secret: Option<String>,
    },
}

impl fmt::Debug for HostRpcRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AuthProbe {
                agent_id,
                runtime_kind,
                binary_path,
            } => f
                .debug_struct("AuthProbe")
                .field("agent_id", agent_id)
                .field("runtime_kind", runtime_kind)
                .field("binary_path", binary_path)
                .finish(),
            Self::AuthStart {
                agent_id,
                runtime_kind,
                binary_path,
            } => f
                .debug_struct("AuthStart")
                .field("agent_id", agent_id)
                .field("runtime_kind", runtime_kind)
                .field("binary_path", binary_path)
                .finish(),
            Self::AuthStatus {
                agent_id,
                runtime_kind,
                binary_path,
            } => f
                .debug_struct("AuthStatus")
                .field("agent_id", agent_id)
                .field("runtime_kind", runtime_kind)
                .field("binary_path", binary_path)
                .finish(),
            Self::AuthSubmitCode {
                agent_id,
                runtime_kind,
                ..
            } => f
                .debug_struct("AuthSubmitCode")
                .field("agent_id", agent_id)
                .field("runtime_kind", runtime_kind)
                .field("code", &"[REDACTED]")
                .finish(),
            Self::AuthCancel {
                agent_id,
                runtime_kind,
                session_id,
            } => f
                .debug_struct("AuthCancel")
                .field("agent_id", agent_id)
                .field("runtime_kind", runtime_kind)
                .field("session_id", session_id)
                .finish(),
            Self::AuthLogout {
                agent_id,
                runtime_kind,
                binary_path,
            } => f
                .debug_struct("AuthLogout")
                .field("agent_id", agent_id)
                .field("runtime_kind", runtime_kind)
                .field("binary_path", binary_path)
                .finish(),
            Self::TurnStart { req } => f.debug_struct("TurnStart").field("req", req).finish(),
            Self::TurnInterrupt {
                session_id,
                turn_id,
                reason,
            } => f
                .debug_struct("TurnInterrupt")
                .field("session_id", session_id)
                .field("turn_id", turn_id)
                .field("reason", reason)
                .finish(),
            Self::TurnSteer {
                session_id,
                turn_id,
                ..
            } => f
                .debug_struct("TurnSteer")
                .field("session_id", session_id)
                .field("turn_id", turn_id)
                .finish(),
            Self::SessionCompact { org_id, session_id } => f
                .debug_struct("SessionCompact")
                .field("org_id", org_id)
                .field("session_id", session_id)
                .finish(),
            Self::SessionNativeCompact {
                org_id,
                session_id,
                agent_id,
                runtime_kind,
                mode,
                binary_path,
                ws_url,
                api_base_url,
                api_secret,
                timeout_ms,
                ..
            } => f
                .debug_struct("SessionNativeCompact")
                .field("org_id", org_id)
                .field("session_id", session_id)
                .field("agent_id", agent_id)
                .field("runtime_kind", runtime_kind)
                .field("mode", mode)
                .field("binary_path", binary_path)
                .field("ws_url", ws_url)
                .field("api_base_url", api_base_url)
                .field("has_api_secret", &api_secret.is_some())
                .field("timeout_ms", timeout_ms)
                .finish(),
            Self::SkillsList { agent_id } => f
                .debug_struct("SkillsList")
                .field("agent_id", agent_id)
                .finish(),
            Self::ModelsList {
                agent_id,
                runtime_kind,
                mode,
                binary_path,
                ws_url,
                api_base_url,
                api_secret,
            } => f
                .debug_struct("ModelsList")
                .field("agent_id", agent_id)
                .field("runtime_kind", runtime_kind)
                .field("mode", mode)
                .field("binary_path", binary_path)
                .field("ws_url", ws_url)
                .field("api_base_url", api_base_url)
                .field("has_api_secret", &api_secret.is_some())
                .finish(),
        }
    }
}

/// Wire representation of short-lived per-turn MCP bridge configuration.
#[derive(Clone, Serialize, Deserialize)]
pub struct RemoteMcpBridgePayload {
    pub server_url: String,
    pub worker_token: String,
    #[serde(default)]
    pub extra_env: BTreeMap<String, String>,
    #[serde(default)]
    pub comms_room_scoped: bool,
}

impl fmt::Debug for RemoteMcpBridgePayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteMcpBridgePayload")
            .field("server_url", &self.server_url)
            .field("worker_token", &"[REDACTED]")
            .field("extra_env_keys", &self.extra_env.keys().collect::<Vec<_>>())
            .field("comms_room_scoped", &self.comms_room_scoped)
            .finish()
    }
}

/// Turn start payload sent from `dispatch-server` to `dispatch-host`.
#[derive(Clone, Serialize, Deserialize)]
pub struct RemoteTurnStartPayload {
    pub org_id: OrgId,
    pub session_id: ChatSessionId,
    pub turn_id: ChatTurnId,
    pub turn_seq: i64,
    pub agent_id: AgentId,
    pub agent_name: String,
    pub agent_role: String,
    pub runtime_kind: RuntimeKind,
    pub mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binary_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ws_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_base_url: Option<String>,
    /// Optional explicit API key / external WS bearer token (NEVER a CLI OAuth token).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    pub prompt: String,
    pub workspace_context: String,
    pub history: Vec<(String, String)>,
    pub effective_autonomy: ChatAutonomyMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub existing_handle: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_bridge: Option<RemoteMcpBridgePayload>,
    pub timeout_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_timeout_ms: Option<u64>,
}

impl fmt::Debug for RemoteTurnStartPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteTurnStartPayload")
            .field("org_id", &self.org_id)
            .field("session_id", &self.session_id)
            .field("turn_id", &self.turn_id)
            .field("agent_id", &self.agent_id)
            .field("runtime_kind", &self.runtime_kind)
            .field("mode", &self.mode)
            .field("has_api_secret", &self.api_secret.is_some())
            .field("has_mcp_bridge", &self.mcp_bridge.is_some())
            .field("timeout_ms", &self.timeout_ms)
            .finish()
    }
}

/// Serialized result of a remote `HarnessProvider::run_turn` execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteTurnOutput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_handle: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default)]
    pub interrupted: bool,
}

impl From<ChatProviderTurnOutput> for RemoteTurnOutput {
    fn from(value: ChatProviderTurnOutput) -> Self {
        Self {
            new_handle: value.new_handle,
            final_text: value.final_text,
            model: value.model,
            interrupted: value.interrupted,
        }
    }
}

impl From<RemoteTurnOutput> for ChatProviderTurnOutput {
    fn from(value: RemoteTurnOutput) -> Self {
        Self {
            new_handle: value.new_handle,
            final_text: value.final_text,
            model: value.model,
            interrupted: value.interrupted,
        }
    }
}

/// Typed RPC error codes returned across the tunnel.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostRpcErrorCode {
    BadRequest,
    BinaryMissing,
    SessionAlreadyActive,
    NoActiveSession,
    CodeInputNotSupported,
    Unconfigured,
    UnsupportedCapability,
    HandleExpired,
    TurnNotRunning,
    Interrupted,
    Unavailable,
    Internal,
}

/// Envelope for RPC responses sent from `dispatch-host` back to `dispatch-server`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "ok", rename_all = "snake_case")]
pub enum HostRpcResult {
    Ok {
        payload: HostRpcResponse,
    },
    Err {
        code: HostRpcErrorCode,
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        partial_text: Option<String>,
        #[serde(default)]
        retryable: bool,
    },
}

/// Selectable value for a per-model capability option (e.g. effort level, context window, fast mode).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentModelOptionChoice {
    /// Canonical value sent to the harness (e.g. `high`, `500k`, `true`).
    pub value: String,
    /// Human-friendly display label (e.g. `High`, `500K`, `Fast`).
    pub label: String,
    /// Optional short description for this choice.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub description: Option<String>,
}

/// Structured per-model capability option reported by live harness discovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentModelCapabilityOption {
    /// Exact harness option identifier (e.g. `effort`, `reasoning_effort`, `context`, `fast`).
    pub id: String,
    /// Human-friendly option name (e.g. `Effort`, `Context`, `Fast Mode`).
    pub name: String,
    /// Optional semantic category reported by the harness (e.g. `thought_level`, `fast_mode`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub category: Option<String>,
    /// Optional default choice value for this option.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub default_value: Option<String>,
    /// Selectable choices for this capability option.
    #[serde(default)]
    pub values: Vec<AgentModelOptionChoice>,
}

/// Structured model option returned by live per-agent harness model discovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentModelOption {
    /// Canonical model identifier sent to the harness on turns (e.g. `gpt-5.3-codex`).
    pub id: String,
    /// Human-friendly display label (falls back to `id`).
    pub display_name: String,
    /// Optional short description reported by the harness.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub description: Option<String>,
    /// Whether this model is marked as the harness default or current model.
    #[serde(default)]
    pub is_default: bool,
    /// Structured per-model capability options (effort, context window, fast mode, etc.).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<AgentModelCapabilityOption>,
}

/// Live model discovery status for an agent's single harness on its assigned host.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentModelsStatus {
    Ok,
    AuthRequired,
    BinaryMissing,
    HostOffline,
    Error,
}

/// Wire payload returned by `dispatch-host` for `HostRpcRequest::ModelsList`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteModelsListResult {
    pub status: AgentModelsStatus,
    #[serde(default)]
    pub models: Vec<AgentModelOption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Secret-free RPC responses produced by `dispatch-host`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HostRpcResponse {
    Ack,
    AuthProbe {
        binary_found: bool,
        authenticated: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        account_hint: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    AuthStart {
        snapshot: ProviderAuthSessionSnapshot,
    },
    AuthStatus {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        snapshot: Option<ProviderAuthSessionSnapshot>,
        binary_found: bool,
        authenticated: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        account_hint: Option<String>,
    },
    AuthSubmitCode {
        snapshot: ProviderAuthSessionSnapshot,
    },
    AuthCancel {
        snapshot: ProviderAuthSessionSnapshot,
    },
    AuthLogout {
        signed_out: bool,
        binary_found: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    TurnCompleted {
        output: RemoteTurnOutput,
    },
    SessionNativeCompacted {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        updated_handle: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        used_tokens: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_tokens: Option<u64>,
    },
    SkillsList {
        catalog: ChatSkillsCatalogResponse,
    },
    ModelsList {
        result: RemoteModelsListResult,
    },
}

/// Serializes a [`TunnelFrame`] while enforcing [`MAX_TUNNEL_MESSAGE_BYTES`].
pub fn encode_tunnel_frame(frame: &TunnelFrame) -> Result<String, String> {
    let text = serde_json::to_string(frame).map_err(|e| format!("failed to encode frame: {e}"))?;
    if text.len() > MAX_TUNNEL_MESSAGE_BYTES {
        return Err(format!(
            "tunnel frame exceeds maximum size ({} > {} bytes)",
            text.len(),
            MAX_TUNNEL_MESSAGE_BYTES
        ));
    }
    Ok(text)
}

/// Deserializes a [`TunnelFrame`] while enforcing [`MAX_TUNNEL_MESSAGE_BYTES`].
pub fn decode_tunnel_frame(raw: &str) -> Result<TunnelFrame, String> {
    if raw.len() > MAX_TUNNEL_MESSAGE_BYTES {
        return Err(format!(
            "tunnel frame exceeds maximum size ({} > {} bytes)",
            raw.len(),
            MAX_TUNNEL_MESSAGE_BYTES
        ));
    }
    serde_json::from_str(raw).map_err(|e| format!("invalid tunnel frame JSON: {e}"))
}
