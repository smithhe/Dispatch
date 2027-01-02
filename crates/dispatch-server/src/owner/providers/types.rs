//! Public provider DTOs, mode constants, metadata/capabilities, and internal persisted config schemas.

use std::fmt;

use chrono::{DateTime, Utc};
use dispatch_core::{OrgId, RuntimeKind};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use utoipa::ToSchema;

use crate::runtime::{
    DEFAULT_CODEX_BINARY, DEFAULT_CURSOR_ACP_BINARY, ProviderAuthSessionSnapshot,
};
use crate::writing::config::DEFAULT_ACP_BINARY;

use super::super::OwnerError;
use super::super::backend::RuntimeProviderConfigRecord;

/// Codex provider mode: Dispatch-managed local loopback `codex app-server`.
pub const MODE_MANAGED_LOCAL: &str = "managed_local";
/// Codex provider mode: external `codex app-server` WebSocket endpoint.
pub const MODE_EXTERNAL_WS: &str = "external_ws";
/// Antigravity & Cursor provider mode: local ACP stdio subprocess (`agy acp --stdio`, `cursor-agent acp`).
pub const MODE_LOCAL_ACP: &str = "local_acp";
/// Cursor optional fallback mode: Cursor Cloud REST API (`/v0/agents`).
pub const MODE_CLOUD_API: &str = "cloud_api";

pub(super) const MAX_PROVIDER_SECRET_BYTES: usize = 4096;

/// High-level readiness status for a runtime provider card.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeProviderStatus {
    Connected,
    AuthRequired,
    BinaryMissing,
    Unconfigured,
    Error,
}

impl RuntimeProviderStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Connected => "connected",
            Self::AuthRequired => "auth_required",
            Self::BinaryMissing => "binary_missing",
            Self::Unconfigured => "unconfigured",
            Self::Error => "error",
        }
    }

    pub fn from_db_str(raw: &str) -> Option<Self> {
        match raw.trim() {
            "connected" => Some(Self::Connected),
            "auth_required" => Some(Self::AuthRequired),
            "binary_missing" => Some(Self::BinaryMissing),
            "unconfigured" => Some(Self::Unconfigured),
            "error" => Some(Self::Error),
            _ => None,
        }
    }
}

/// Honest per-mode capabilities exposed by `GET /api/v1/providers`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RuntimeProviderCapabilities {
    pub supports_streaming: bool,
    pub supports_session_resume: bool,
    pub supports_mcp: bool,
    pub supports_steer: bool,
    pub supports_interrupt: bool,
    pub supports_worktree_edits: bool,
    pub supports_live_approvals: bool,
    #[serde(default)]
    pub supports_native_compact: bool,
}

/// Secret-free runtime provider status & configuration summary returned by `/api/v1/providers*`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RuntimeProviderItem {
    pub runtime_kind: RuntimeKind,
    pub display_name: String,
    pub status: RuntimeProviderStatus,
    pub mode: String,
    pub available_modes: Vec<String>,
    pub enabled: bool,
    pub binary_found: bool,
    pub has_saved_secret: bool,
    pub supports_browser_auth: bool,
    pub capabilities: RuntimeProviderCapabilities,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub binary_path: Option<String>,
    pub args: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ws_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_base_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app_data_dir: Option<String>,
    pub inherit_user_home: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account_hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_verified_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_auth_session: Option<ProviderAuthSessionSnapshot>,
}

/// Response payload for `GET /api/v1/providers`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RuntimeProvidersListResponse {
    pub org_id: OrgId,
    pub providers: Vec<RuntimeProviderItem>,
}

/// Request payload for `PUT /api/v1/providers/{runtime_kind}`.
#[derive(Clone, Default, Deserialize, ToSchema)]
pub struct UpdateRuntimeProviderRequest {
    pub mode: Option<String>,
    pub enabled: Option<bool>,
    pub binary_path: Option<String>,
    #[serde(default)]
    pub clear_binary_path: bool,
    pub args: Option<Vec<String>>,
    pub ws_url: Option<String>,
    #[serde(default)]
    pub clear_ws_url: bool,
    pub api_base_url: Option<String>,
    #[serde(default)]
    pub clear_api_base_url: bool,
    pub app_data_dir: Option<String>,
    #[serde(default)]
    pub clear_app_data_dir: bool,
    pub inherit_user_home: Option<bool>,
    /// Optional secret material (e.g. Cursor Cloud API key or Codex external WS auth token).
    /// Encrypted at rest with AES-256-GCM and NEVER returned or logged.
    pub secret: Option<String>,
    #[serde(default)]
    pub clear_secret: bool,
}

impl fmt::Debug for UpdateRuntimeProviderRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UpdateRuntimeProviderRequest")
            .field("mode", &self.mode)
            .field("enabled", &self.enabled)
            .field("binary_path", &self.binary_path)
            .field("ws_url", &self.ws_url)
            .field("api_base_url", &self.api_base_url)
            .field("app_data_dir", &self.app_data_dir)
            .field("inherit_user_home", &self.inherit_user_home)
            .field("has_secret_input", &self.secret.is_some())
            .field("clear_secret", &self.clear_secret)
            .finish()
    }
}

/// Request payload for `POST /api/v1/providers/{runtime_kind}/auth/submit-code`.
#[derive(Clone, Deserialize, ToSchema)]
pub struct SubmitProviderAuthCodeRequest {
    pub code: String,
}

impl fmt::Debug for SubmitProviderAuthCodeRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubmitProviderAuthCodeRequest")
            .field("code", &"[REDACTED]")
            .finish()
    }
}

/// Response payload for `GET /api/v1/providers/{runtime_kind}/auth/status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ProviderAuthStatusResponse {
    pub runtime_kind: RuntimeKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<ProviderAuthSessionSnapshot>,
}

/// Non-secret structured config stored in `runtime_provider_configs.config_json`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct StoredProviderConfigJson {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) binary_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) args: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) ws_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) api_base_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) app_data_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) inherit_user_home: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) account_hint: Option<String>,
}

/// Structural snapshot of concurrency-sensitive provider configuration fields captured before
/// unlocked probes, deletes, or auth callbacks.
///
/// Compares only structural fields (`mode`, `enabled`, `config_json` ignoring volatile
/// `account_hint`, and encrypted secret fields) — NOT `updated_at` — so benign status refreshes
/// (`POST /test`) or double-click disconnects never trigger spurious `409 Conflict` errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ProviderRecordVersion {
    mode: String,
    enabled: bool,
    config_json: Value,
    encrypted_secret_blob: Option<Vec<u8>>,
    secret_nonce: Option<Vec<u8>>,
}

impl ProviderRecordVersion {
    fn normalize_config_json(mut value: Value) -> Value {
        if let Some(obj) = value.as_object_mut() {
            obj.remove("account_hint");
            obj.retain(|_, v| !v.is_null());
        }
        value
    }

    fn from_record(rec: &RuntimeProviderConfigRecord) -> Self {
        Self {
            mode: rec.mode.clone(),
            enabled: rec.enabled,
            config_json: Self::normalize_config_json(rec.config_json.clone()),
            encrypted_secret_blob: rec.encrypted_secret_blob.clone(),
            secret_nonce: rec.secret_nonce.clone(),
        }
    }

    pub(super) fn effective_for(
        runtime_kind: RuntimeKind,
        rec: Option<&RuntimeProviderConfigRecord>,
    ) -> Self {
        match rec {
            Some(record) => Self::from_record(record),
            None => Self {
                mode: default_mode_for(runtime_kind).to_string(),
                enabled: true,
                config_json: json!({}),
                encrypted_secret_blob: None,
                secret_nonce: None,
            },
        }
    }
}

pub(super) fn infer_mode_from_descriptor(
    runtime_kind: RuntimeKind,
    provider_id: &str,
) -> &'static str {
    match (runtime_kind, provider_id) {
        (RuntimeKind::Codex, "codex-app-server") => MODE_EXTERNAL_WS,
        (RuntimeKind::Codex, _) => MODE_MANAGED_LOCAL,
        (RuntimeKind::CursorCloud, "cursor-cloud-agents") => MODE_CLOUD_API,
        (RuntimeKind::CursorCloud, _) => MODE_LOCAL_ACP,
        (RuntimeKind::Antigravity, _) => MODE_LOCAL_ACP,
    }
}

pub const fn display_name_for(runtime_kind: RuntimeKind) -> &'static str {
    match runtime_kind {
        RuntimeKind::Codex => "Codex",
        RuntimeKind::Antigravity => "Antigravity",
        RuntimeKind::CursorCloud => "Cursor",
    }
}

pub const fn default_mode_for(runtime_kind: RuntimeKind) -> &'static str {
    match runtime_kind {
        RuntimeKind::Codex => MODE_MANAGED_LOCAL,
        RuntimeKind::Antigravity => MODE_LOCAL_ACP,
        RuntimeKind::CursorCloud => MODE_LOCAL_ACP,
    }
}

pub const fn available_modes_for(runtime_kind: RuntimeKind) -> &'static [&'static str] {
    match runtime_kind {
        RuntimeKind::Codex => &[MODE_MANAGED_LOCAL, MODE_EXTERNAL_WS],
        RuntimeKind::Antigravity => &[MODE_LOCAL_ACP],
        RuntimeKind::CursorCloud => &[MODE_LOCAL_ACP, MODE_CLOUD_API],
    }
}

pub const fn default_binary_for(runtime_kind: RuntimeKind) -> &'static str {
    match runtime_kind {
        RuntimeKind::Codex => DEFAULT_CODEX_BINARY,
        RuntimeKind::Antigravity => DEFAULT_ACP_BINARY,
        RuntimeKind::CursorCloud => DEFAULT_CURSOR_ACP_BINARY,
    }
}

pub(super) fn validate_provider_mode(
    runtime_kind: RuntimeKind,
    mode: &str,
) -> Result<(), OwnerError> {
    if available_modes_for(runtime_kind).contains(&mode) {
        Ok(())
    } else {
        Err(OwnerError::BadRequest(
            "unsupported mode for the selected runtime provider",
        ))
    }
}

pub(super) fn mode_supports_browser_auth(runtime_kind: RuntimeKind, mode: &str) -> bool {
    matches!(
        (runtime_kind, mode),
        (RuntimeKind::Codex, MODE_MANAGED_LOCAL)
            | (RuntimeKind::Antigravity, MODE_LOCAL_ACP)
            | (RuntimeKind::CursorCloud, MODE_LOCAL_ACP)
    )
}

pub(super) fn mode_uses_local_binary(runtime_kind: RuntimeKind, mode: &str) -> bool {
    mode_supports_browser_auth(runtime_kind, mode)
}

/// Honest capabilities per `(runtime_kind, mode)` pair.
pub const fn capabilities_for_mode(
    runtime_kind: RuntimeKind,
    mode: &str,
) -> RuntimeProviderCapabilities {
    match (runtime_kind, mode.as_bytes()) {
        (RuntimeKind::Codex, _) => RuntimeProviderCapabilities {
            supports_streaming: true,
            supports_session_resume: true,
            supports_mcp: true,
            supports_steer: true,
            supports_interrupt: true,
            supports_worktree_edits: true,
            supports_live_approvals: true,
            supports_native_compact: true,
        },
        (RuntimeKind::Antigravity, _) => RuntimeProviderCapabilities {
            supports_streaming: true,
            supports_session_resume: true,
            supports_mcp: true,
            supports_steer: true,
            supports_interrupt: true,
            supports_worktree_edits: true,
            supports_live_approvals: true,
            supports_native_compact: false,
        },
        (RuntimeKind::CursorCloud, b"cloud_api") => RuntimeProviderCapabilities {
            supports_streaming: false,
            supports_session_resume: true,
            supports_mcp: false,
            supports_steer: false,
            supports_interrupt: true,
            supports_worktree_edits: false,
            supports_live_approvals: false,
            supports_native_compact: false,
        },
        (RuntimeKind::CursorCloud, _) => RuntimeProviderCapabilities {
            supports_streaming: true,
            supports_session_resume: true,
            supports_mcp: true,
            supports_steer: true,
            supports_interrupt: true,
            supports_worktree_edits: true,
            supports_live_approvals: true,
            supports_native_compact: false,
        },
    }
}
