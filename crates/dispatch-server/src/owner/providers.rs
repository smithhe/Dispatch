//! Owner-facing runtime provider setup, encrypted credential management, official CLI browser-OAuth
//! flows, connectivity probes, and live [`ChatRuntimeEngine`] hot-reloading.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use dispatch_core::{OrgId, RuntimeKind};
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use url::{Host, Url};
use utoipa::ToSchema;

use crate::auth::crypto::generate_public_id;
use crate::auth::{CryptoError, SecretCipher, SecretToken};
use crate::db::runtime_kind_to_str;
use crate::runtime::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL;
use crate::runtime::{
    AcpChatProvider, AntigravityChatProvider, CodexAdapterConfig, CodexChatProvider,
    CursorCloudAdapterConfig, CursorCloudChatProvider, DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
    DEFAULT_CODEX_BINARY, DEFAULT_CURSOR_ACP_ARGS, DEFAULT_CURSOR_ACP_BINARY, HarnessProvider,
    ManagedCodexChatProvider, ManagedCodexConfig, ManagedCodexSupervisor, ManagedCodexTransport,
    OnAuthCompletedCallback, ProviderAuthError, ProviderAuthManager, ProviderAuthSessionSnapshot,
    ProviderCliTransport, RuntimeSecret, StdManagedCodexTransport, build_official_login_spec,
    build_official_logout_spec, build_official_status_spec, connect_pinned_ws,
    ensure_persistent_restricted_dir_under, extract_account_hint, is_cli_authenticated,
    is_cli_explicitly_signed_out, is_forbidden_always_ip, is_local_or_private_ip, is_loopback_ip,
    read_redacted_error_snippet, validate_http_endpoint_url, validate_ws_endpoint_url,
};
use crate::storage::Redactor;
use crate::writing::config::{AcpHarnessConfig, DEFAULT_ACP_ARGS, DEFAULT_ACP_BINARY};

use super::OwnerError;
use super::backend::RuntimeProviderConfigRecord;
use super::chat_engine::ChatRuntimeEngine;
use super::service::OwnerService;

/// Codex provider mode: Dispatch-managed local loopback `codex app-server`.
pub const MODE_MANAGED_LOCAL: &str = "managed_local";
/// Codex provider mode: external `codex app-server` WebSocket endpoint.
pub const MODE_EXTERNAL_WS: &str = "external_ws";
/// Antigravity & Cursor provider mode: local ACP stdio subprocess (`agy acp --stdio`, `cursor-agent acp`).
pub const MODE_LOCAL_ACP: &str = "local_acp";
/// Cursor optional fallback mode: Cursor Cloud REST API (`/v0/agents`).
pub const MODE_CLOUD_API: &str = "cloud_api";

const PROBE_WS_TIMEOUT: Duration = Duration::from_secs(10);
const PROBE_HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_PROVIDER_SECRET_BYTES: usize = 4096;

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
struct StoredProviderConfigJson {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binary_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    args: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ws_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    api_base_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    app_data_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inherit_user_home: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    account_hint: Option<String>,
}

/// Server-level security policy flags controlling which privileged runtime provider overrides are
/// permitted via HTTP API calls. All dangerous capabilities default to `false` (fail closed).
#[derive(Debug, Clone, Default)]
struct ProviderSecurityPolicy {
    allow_custom_binaries: bool,
    allow_inherit_user_home: bool,
    allow_insecure_local_urls: bool,
    allow_local_external_ws: bool,
    allowed_cursor_api_hosts: Vec<String>,
    allowed_codex_ws_hosts: Vec<String>,
    env_configured_binaries: HashMap<RuntimeKind, String>,
    env_configured_args: HashMap<RuntimeKind, Vec<String>>,
}

impl ProviderSecurityPolicy {
    fn from_env_map(env: &HashMap<String, String>) -> Self {
        let mut env_configured_binaries = HashMap::new();
        if let Some(bin) = non_empty_env(env, "DISPATCH_CODEX_BINARY") {
            env_configured_binaries.insert(RuntimeKind::Codex, bin);
        }
        if let Some(bin) = non_empty_env(env, "DISPATCH_ANTIGRAVITY_BINARY")
            .or_else(|| non_empty_env(env, "DISPATCH_ANTIGRAVITY_ACP_BIN"))
            .or_else(|| non_empty_env(env, "DISPATCH_WRITING_ACP_BIN"))
        {
            env_configured_binaries.insert(RuntimeKind::Antigravity, bin);
        }
        if let Some(bin) = non_empty_env(env, "DISPATCH_CURSOR_LOCAL_ACP_BIN")
            .or_else(|| non_empty_env(env, "DISPATCH_CURSOR_ACP_BIN"))
        {
            env_configured_binaries.insert(RuntimeKind::CursorCloud, bin);
        }

        let mut env_configured_args = HashMap::new();
        if let Some(raw) = non_empty_env(env, "DISPATCH_ANTIGRAVITY_ACP_ARGS") {
            let parsed = split_env_args(&raw);
            if !parsed.is_empty() {
                env_configured_args.insert(RuntimeKind::Antigravity, parsed);
            }
        }
        if let Some(raw) = non_empty_env(env, "DISPATCH_CURSOR_LOCAL_ACP_ARGS") {
            let parsed = split_env_args(&raw);
            if !parsed.is_empty() {
                env_configured_args.insert(RuntimeKind::CursorCloud, parsed);
            }
        }

        let allowed_cursor_api_hosts = non_empty_env(env, "DISPATCH_ALLOWED_CURSOR_API_HOSTS")
            .map(|raw| {
                raw.split(',')
                    .map(|s| s.trim().trim_end_matches('.').to_ascii_lowercase())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        let allowed_codex_ws_hosts = non_empty_env(env, "DISPATCH_ALLOWED_CODEX_WS_HOSTS")
            .map(|raw| {
                raw.split(',')
                    .map(|s| s.trim().trim_end_matches('.').to_ascii_lowercase())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();

        Self {
            allow_custom_binaries: parse_env_bool(env, "DISPATCH_ALLOW_CUSTOM_PROVIDER_BINARIES"),
            allow_inherit_user_home: parse_env_bool(env, "DISPATCH_ALLOW_INHERIT_USER_HOME"),
            allow_insecure_local_urls: parse_env_bool(
                env,
                "DISPATCH_ALLOW_INSECURE_LOCAL_PROVIDER_URLS",
            ),
            allow_local_external_ws: parse_env_bool(env, "DISPATCH_ALLOW_LOCAL_EXTERNAL_WS"),
            allowed_cursor_api_hosts,
            allowed_codex_ws_hosts,
            env_configured_binaries,
            env_configured_args,
        }
    }
}

fn non_empty_env(env: &HashMap<String, String>, key: &str) -> Option<String> {
    env.get(key)
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn parse_env_bool(env: &HashMap<String, String>, key: &str) -> bool {
    env.get(key)
        .map(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "true" | "1" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

fn split_env_args(raw: &str) -> Vec<String> {
    raw.split_whitespace()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

/// Resolves `path` to an absolute path and canonicalizes its longest existing prefix so OS
/// symlink ancestors (such as macOS `/tmp -> /private/tmp` or `/var -> /private/var` and
/// symlinked Linux mounts) are resolved consistently before any directory confinement or
/// subprocess isolation checks.
fn resolve_abs_dir(path: PathBuf) -> PathBuf {
    let abs = if path.is_absolute() {
        path
    } else {
        match std::env::current_dir() {
            Ok(cwd) => cwd.join(path),
            Err(_) => path,
        }
    };
    let mut existing = abs.clone();
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name() else {
            return abs;
        };
        tail.push(name.to_os_string());
        let Some(parent) = existing.parent() else {
            return abs;
        };
        if parent.as_os_str().is_empty() {
            return abs;
        }
        existing = parent.to_path_buf();
    }
    match std::fs::canonicalize(&existing) {
        Ok(mut canon) => {
            for seg in tail.into_iter().rev() {
                canon.push(seg);
            }
            canon
        }
        Err(_) => abs,
    }
}

/// Structural snapshot of concurrency-sensitive provider configuration fields captured before
/// unlocked probes, deletes, or auth callbacks.
///
/// Compares only structural fields (`mode`, `enabled`, `config_json` ignoring volatile
/// `account_hint`, and encrypted secret fields) — NOT `updated_at` — so benign status refreshes
/// (`POST /test`) or double-click disconnects never trigger spurious `409 Conflict` errors.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ProviderRecordVersion {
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

    fn effective_for(runtime_kind: RuntimeKind, rec: Option<&RuntimeProviderConfigRecord>) -> Self {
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

type ProviderOpLockMap = Arc<StdMutex<HashMap<(OrgId, RuntimeKind), Arc<AsyncMutex<()>>>>>;
type ProviderDeleteEpochMap = Arc<StdMutex<HashMap<(OrgId, RuntimeKind), u64>>>;

/// Optional env-configured external provider credentials captured from process environment so
/// `POST /api/v1/providers/{runtime_kind}/test` can execute live connectivity probes even when
/// no persisted database row exists yet.
#[derive(Clone, Default)]
struct EnvProviderDefaults {
    codex_ws_url: Option<String>,
    codex_auth_token: Option<SecretToken>,
    cursor_api_base_url: Option<String>,
    cursor_api_key: Option<SecretToken>,
}

impl EnvProviderDefaults {
    fn from_env_map(env: &HashMap<String, String>) -> Self {
        Self {
            codex_ws_url: non_empty_env(env, "DISPATCH_CODEX_WS_URL"),
            codex_auth_token: non_empty_env(env, "DISPATCH_CODEX_AUTH_TOKEN").map(SecretToken::new),
            cursor_api_base_url: non_empty_env(env, "DISPATCH_CURSOR_CLOUD_API_URL"),
            cursor_api_key: non_empty_env(env, "DISPATCH_CURSOR_CLOUD_API_KEY")
                .map(SecretToken::new),
        }
    }
}

/// Coordinates runtime provider persistence, AES-256-GCM secret encryption, official CLI
/// browser-OAuth login sessions, managed local `codex app-server` lifecycle, and hot-reloading of
/// [`ChatRuntimeEngine`].
#[derive(Clone)]
pub struct ProviderSetupService {
    cipher: SecretCipher,
    auth_manager: Arc<ProviderAuthManager>,
    codex_transport: Arc<dyn ManagedCodexTransport>,
    data_dir: PathBuf,
    mcp_bin: String,
    policy: ProviderSecurityPolicy,
    env_defaults: EnvProviderDefaults,
    managed_codex: Arc<StdMutex<HashMap<OrgId, Arc<ManagedCodexSupervisor>>>>,
    active_managed_ports: Arc<StdMutex<HashMap<u16, usize>>>,
    op_locks: ProviderOpLockMap,
    delete_epochs: ProviderDeleteEpochMap,
    #[cfg(test)]
    forced_hot_reload_error: Arc<StdMutex<Option<String>>>,
}

impl fmt::Debug for ProviderSetupService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProviderSetupService")
            .field("data_dir", &self.data_dir)
            .field("mcp_bin", &self.mcp_bin)
            .field("auth_manager", &self.auth_manager)
            .finish()
    }
}

impl ProviderSetupService {
    /// Initializes [`ProviderSetupService`] from process environment variables, failing closed if
    /// the master key cannot be loaded or persisted.
    pub fn try_from_env() -> Result<Self, CryptoError> {
        let env: HashMap<String, String> = std::env::vars().collect();
        Self::try_from_env_map(&env)
    }

    /// Initializes [`ProviderSetupService`] deterministically from an environment key/value map,
    /// failing closed if the master key cannot be loaded or persisted.
    pub fn try_from_env_map(env: &HashMap<String, String>) -> Result<Self, CryptoError> {
        let raw_data_dir = non_empty_env(env, "DISPATCH_DATA_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("./.data"));
        let data_dir = resolve_abs_dir(raw_data_dir);
        let mcp_bin =
            non_empty_env(env, "DISPATCH_MCP_BIN").unwrap_or_else(|| "dispatch-mcp".to_string());
        let env_master_key = non_empty_env(env, "DISPATCH_SECRETS_MASTER_KEY");
        let key_path = data_dir.join("provider-secrets.key");
        let cipher = SecretCipher::load_or_generate(env_master_key.as_deref(), Some(&key_path))?;
        let policy = ProviderSecurityPolicy::from_env_map(env);
        let env_defaults = EnvProviderDefaults::from_env_map(env);
        let mut svc = Self::new(
            cipher,
            Arc::new(ProviderAuthManager::new()),
            Arc::new(StdManagedCodexTransport),
            data_dir,
            mcp_bin,
        );
        svc.policy = policy;
        svc.env_defaults = env_defaults;
        Ok(svc)
    }

    /// Initializes an isolated in-memory [`ProviderSetupService`] suitable for tests (using an
    /// ephemeral OS CSPRNG key and a unique per-instance temp data directory).
    pub fn in_memory_default() -> Self {
        let cipher = SecretCipher::generate_ephemeral()
            .expect("OS CSPRNG unavailable for in-memory SecretCipher");
        let suffix = generate_public_id("", 8).expect("OS CSPRNG unavailable for temp dir suffix");
        let data_dir = resolve_abs_dir(
            std::env::temp_dir().join(format!("dispatch-providers-ephemeral-{suffix}")),
        );
        Self::new(
            cipher,
            Arc::new(ProviderAuthManager::new()),
            Arc::new(StdManagedCodexTransport),
            data_dir,
            "dispatch-mcp".to_string(),
        )
    }

    /// Constructs a [`ProviderSetupService`] with explicit dependencies (for deterministic tests).
    pub fn new(
        cipher: SecretCipher,
        auth_manager: Arc<ProviderAuthManager>,
        codex_transport: Arc<dyn ManagedCodexTransport>,
        data_dir: PathBuf,
        mcp_bin: String,
    ) -> Self {
        Self {
            cipher,
            auth_manager,
            codex_transport,
            data_dir: resolve_abs_dir(data_dir),
            mcp_bin,
            policy: ProviderSecurityPolicy::default(),
            env_defaults: EnvProviderDefaults::default(),
            managed_codex: Arc::new(StdMutex::new(HashMap::new())),
            active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
            op_locks: Arc::new(StdMutex::new(HashMap::new())),
            delete_epochs: Arc::new(StdMutex::new(HashMap::new())),
            #[cfg(test)]
            forced_hot_reload_error: Arc::new(StdMutex::new(None)),
        }
    }

    /// Replaces the [`ProviderAuthManager`] (e.g. with a mock CLI transport in integration tests).
    pub fn with_auth_manager(mut self, auth_manager: Arc<ProviderAuthManager>) -> Self {
        self.auth_manager = auth_manager;
        self
    }

    /// Replaces the [`ManagedCodexTransport`] (e.g. with a mock supervisor transport in tests).
    pub fn with_codex_transport(mut self, transport: Arc<dyn ManagedCodexTransport>) -> Self {
        self.codex_transport = transport;
        self
    }

    /// Replaces the [`SecretCipher`] used to encrypt/decrypt persisted secrets.
    pub fn with_cipher(mut self, cipher: SecretCipher) -> Self {
        self.cipher = cipher;
        self
    }

    /// Overrides the Dispatch data directory used for isolated provider state (resolved to an
    /// absolute path so login and ACP/ManagedCodex subprocesses share one directory across CWDs).
    pub fn with_data_dir(mut self, data_dir: PathBuf) -> Self {
        self.data_dir = resolve_abs_dir(data_dir);
        self
    }

    /// Opts into allowing custom provider binaries and args via `PUT /api/v1/providers/{kind}`.
    pub fn with_allow_custom_binaries(mut self, allow: bool) -> Self {
        self.policy.allow_custom_binaries = allow;
        self
    }

    /// Opts into allowing `inherit_user_home: true` via `PUT /api/v1/providers/{kind}`.
    pub fn with_allow_inherit_user_home(mut self, allow: bool) -> Self {
        self.policy.allow_inherit_user_home = allow;
        self
    }

    /// Opts into allowing insecure/loopback `api_base_url` endpoints (for local mock HTTP tests).
    pub fn with_allow_insecure_local_urls(mut self, allow: bool) -> Self {
        self.policy.allow_insecure_local_urls = allow;
        self
    }

    /// Opts into allowing loopback/private `ws_url` endpoints for Codex `external_ws` mode.
    pub fn with_allow_local_external_ws(mut self, allow: bool) -> Self {
        self.policy.allow_local_external_ws = allow;
        self
    }

    /// Configures additional allowlisted hostnames for Cursor Cloud `api_base_url`.
    pub fn with_allowed_cursor_api_hosts(mut self, hosts: Vec<String>) -> Self {
        self.policy.allowed_cursor_api_hosts = hosts
            .into_iter()
            .map(|h| h.trim().trim_end_matches('.').to_ascii_lowercase())
            .filter(|h| !h.is_empty())
            .collect();
        self
    }

    /// Configures allowlisted hostnames for Codex `external_ws` URLs.
    pub fn with_allowed_codex_ws_hosts(mut self, hosts: Vec<String>) -> Self {
        self.policy.allowed_codex_ws_hosts = hosts
            .into_iter()
            .map(|h| h.trim().trim_end_matches('.').to_ascii_lowercase())
            .filter(|h| !h.is_empty())
            .collect();
        self
    }

    /// Configures env-default Codex `external_ws` probe parameters (for deterministic tests).
    pub fn with_env_codex_ws(
        mut self,
        ws_url: impl Into<String>,
        auth_token: Option<SecretToken>,
    ) -> Self {
        self.env_defaults.codex_ws_url = Some(ws_url.into());
        self.env_defaults.codex_auth_token = auth_token;
        self
    }

    /// Configures env-default Cursor Cloud API probe parameters (for deterministic tests).
    pub fn with_env_cursor_cloud(
        mut self,
        api_base_url: Option<String>,
        api_key: SecretToken,
    ) -> Self {
        self.env_defaults.cursor_api_base_url = api_base_url;
        self.env_defaults.cursor_api_key = Some(api_key);
        self
    }

    /// Returns the resolved absolute Dispatch data directory.
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// Returns a reference to the underlying [`SecretCipher`].
    pub fn cipher(&self) -> &SecretCipher {
        &self.cipher
    }

    /// Returns a reference to the underlying [`ManagedCodexTransport`].
    pub fn codex_transport(&self) -> &Arc<dyn ManagedCodexTransport> {
        &self.codex_transport
    }

    /// Returns the configured `dispatch-mcp` binary path.
    pub fn mcp_bin(&self) -> &str {
        &self.mcp_bin
    }

    /// Builds a [`crate::hosts::HostService`] sharing this service's cipher, auth manager,
    /// managed Codex transport, tracked managed loopback ports, data directory, and security policy.
    pub fn build_host_service(&self) -> crate::hosts::HostService {
        crate::hosts::HostService::new(
            self.cipher.clone(),
            Arc::clone(&self.auth_manager),
            Arc::clone(&self.codex_transport),
            self.data_dir.clone(),
            self.mcp_bin.clone(),
        )
        .with_active_managed_ports(Arc::clone(&self.active_managed_ports))
        .with_allow_custom_binaries(self.policy.allow_custom_binaries)
        .with_allow_local_external_ws(self.policy.allow_local_external_ws)
        .with_allow_insecure_local_urls(self.policy.allow_insecure_local_urls)
        .with_allowed_cursor_api_hosts(self.policy.allowed_cursor_api_hosts.clone())
        .with_allowed_codex_ws_hosts(self.policy.allowed_codex_ws_hosts.clone())
    }

    /// Returns a reference to the underlying [`ProviderAuthManager`].
    pub fn auth_manager(&self) -> &Arc<ProviderAuthManager> {
        &self.auth_manager
    }

    /// Returns a reference to the [`ProviderCliTransport`].
    pub fn cli_transport(&self) -> &Arc<dyn ProviderCliTransport> {
        self.auth_manager.transport()
    }

    /// Cleanly terminates all active managed local `codex app-server` supervisors and any
    /// in-flight browser-OAuth CLI login sessions during graceful server shutdown.
    pub async fn shutdown_all(&self) {
        let supervisors: Vec<Arc<ManagedCodexSupervisor>> = {
            let mut map = self.managed_codex.lock().unwrap_or_else(|e| e.into_inner());
            map.drain().map(|(_, sup)| sup).collect()
        };
        for sup in supervisors {
            sup.shutdown().await;
        }
        self.auth_manager.shutdown_all().await;
    }

    fn lock_for(&self, org_id: &OrgId, runtime_kind: RuntimeKind) -> Arc<AsyncMutex<()>> {
        let mut map = self.op_locks.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            map.entry((org_id.clone(), runtime_kind))
                .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
        )
    }

    fn delete_epoch(&self, org_id: &OrgId, runtime_kind: RuntimeKind) -> u64 {
        self.delete_epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(org_id.clone(), runtime_kind))
            .copied()
            .unwrap_or(0)
    }

    fn bump_delete_epoch(&self, org_id: &OrgId, runtime_kind: RuntimeKind) {
        let mut map = self.delete_epochs.lock().unwrap_or_else(|e| e.into_inner());
        let entry = map.entry((org_id.clone(), runtime_kind)).or_insert(0);
        *entry = entry.wrapping_add(1);
    }

    fn active_managed_codex_ports(&self) -> Vec<u16> {
        let mut ports: HashSet<u16> = self
            .active_managed_ports
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .copied()
            .collect();
        let map = self.managed_codex.lock().unwrap_or_else(|e| e.into_inner());
        for sup in map.values() {
            if let Some(p) = sup.current_port() {
                ports.insert(p);
            }
        }
        ports.into_iter().collect()
    }

    /// Hydrates `chat_runtime` from all persisted `runtime_provider_configs` rows on server startup.
    pub async fn hydrate_all(
        &self,
        owner: &OwnerService,
        chat_runtime: &ChatRuntimeEngine,
    ) -> Result<usize, OwnerError> {
        let records = owner.backend().list_all_runtime_provider_configs().await?;
        let mut count = 0usize;
        for record in records {
            match self.hot_reload_from_record(&record, chat_runtime).await {
                Ok(()) => count += 1,
                Err(err_msg) => {
                    tracing::warn!(
                        org_id = %record.org_id,
                        runtime_kind = ?record.runtime_kind,
                        error = %err_msg,
                        "failed to hydrate runtime provider configuration; installed unconfigured provider"
                    );
                }
            }
        }
        Ok(count)
    }

    /// Lists status, capabilities, and secret-free config for all 3 first-class runtimes
    /// (`codex`, `antigravity`, `cursor_cloud` / display name `Cursor`).
    pub async fn list_providers(
        &self,
        owner: &OwnerService,
        chat_runtime: &ChatRuntimeEngine,
        requested_org_id: Option<&str>,
    ) -> Result<RuntimeProvidersListResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("organization not found"));
        };
        let records = owner
            .backend()
            .list_runtime_provider_configs(&org_id)
            .await?;
        let by_kind: HashMap<RuntimeKind, RuntimeProviderConfigRecord> =
            records.into_iter().map(|r| (r.runtime_kind, r)).collect();

        // Present in clean UX order: Codex, Antigravity, Cursor.
        let ordered = [
            RuntimeKind::Codex,
            RuntimeKind::Antigravity,
            RuntimeKind::CursorCloud,
        ];
        let mut providers = Vec::with_capacity(ordered.len());
        for kind in ordered {
            providers.push(self.build_provider_item(
                &org_id,
                kind,
                by_kind.get(&kind),
                chat_runtime,
            ));
        }

        Ok(RuntimeProvidersListResponse { org_id, providers })
    }

    /// Updates mode/config/optional encrypted secret for `(org_id, runtime_kind)`, hot-reloads
    /// `chat_runtime`, and returns the updated secret-free provider status item.
    pub async fn update_provider(
        &self,
        owner: &OwnerService,
        chat_runtime: &ChatRuntimeEngine,
        requested_org_id: Option<&str>,
        runtime_kind: RuntimeKind,
        req: UpdateRuntimeProviderRequest,
    ) -> Result<RuntimeProviderItem, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("organization not found"));
        };
        validate_org_id_path_segment(&org_id)?;

        // Validate stateless request inputs (including SSRF DNS checks) BEFORE acquiring the per-key lock.
        if let Some(ref raw_mode) = req.mode {
            let trimmed = raw_mode.trim();
            if !trimmed.is_empty() {
                validate_provider_mode(runtime_kind, trimmed)?;
            }
        }
        if let Some(ref raw_secret) = req.secret {
            let trimmed = raw_secret.trim();
            if trimmed.len() > MAX_PROVIDER_SECRET_BYTES {
                return Err(OwnerError::BadRequest(
                    "provider secret exceeds maximum allowed length (4096 bytes)",
                ));
            }
            if !trimmed.is_empty() {
                RuntimeSecret::new(trimmed.to_string())
                    .validate_header_safe("secret")
                    .map_err(|_| {
                        OwnerError::BadRequest("secret contains invalid control characters")
                    })?;
            }
        }

        let validated_binary_path = if req.clear_binary_path {
            Some(None)
        } else if let Some(ref bin) = req.binary_path {
            let trimmed = bin.trim();
            if trimmed.is_empty() {
                Some(None)
            } else {
                self.validate_binary_path(runtime_kind, trimmed)?;
                Some(Some(trimmed.to_string()))
            }
        } else {
            None
        };

        let validated_args = if let Some(ref args) = req.args {
            if args.len() > 32
                || args
                    .iter()
                    .any(|a| a.len() > 256 || a.bytes().any(|b| b.is_ascii_control()))
            {
                return Err(OwnerError::BadRequest("invalid provider args"));
            }
            let cleaned: Vec<String> = args
                .iter()
                .map(|a| a.trim().to_string())
                .filter(|a| !a.is_empty())
                .collect();
            if !cleaned.is_empty() && !self.policy.allow_custom_binaries {
                return Err(OwnerError::BadRequest(
                    "custom provider arguments are disabled by server policy",
                ));
            }
            if cleaned.is_empty() {
                Some(None)
            } else {
                Some(Some(cleaned))
            }
        } else {
            None
        };

        let validated_ws_url = if req.clear_ws_url {
            Some(None)
        } else if let Some(ref ws_url) = req.ws_url {
            let trimmed = ws_url.trim();
            if trimmed.is_empty() {
                Some(None)
            } else {
                let _ = self.validate_ws_url(trimmed, false).await?;
                Some(Some(trimmed.to_string()))
            }
        } else {
            None
        };

        let validated_api_base_url = if req.clear_api_base_url {
            Some(None)
        } else if let Some(ref api_url) = req.api_base_url {
            let trimmed = api_url.trim();
            if trimmed.is_empty() {
                Some(None)
            } else {
                let _ = self.validate_api_base_url(trimmed, false).await?;
                Some(Some(trimmed.to_string()))
            }
        } else {
            None
        };

        let validated_app_data_dir = if req.clear_app_data_dir {
            Some(None)
        } else if let Some(ref dir) = req.app_data_dir {
            let trimmed = dir.trim();
            if trimmed.is_empty() {
                Some(None)
            } else {
                let base_dir = self.default_isolated_dir(&org_id, runtime_kind)?;
                let confined = validate_confined_app_data_dir(&self.data_dir, &base_dir, trimmed)?;
                Some(Some(confined.display().to_string()))
            }
        } else {
            None
        };

        if req.inherit_user_home == Some(true) && !self.policy.allow_inherit_user_home {
            return Err(OwnerError::BadRequest(
                "inheriting the host user home directory is disabled by server policy",
            ));
        }

        // Acquire per-(org_id, runtime_kind) lock around DB read -> write -> hot-reload.
        let lock = self.lock_for(&org_id, runtime_kind);
        let _guard = lock.lock().await;

        let existing = owner
            .backend()
            .get_runtime_provider_config(&org_id, runtime_kind)
            .await?;

        let mode = match req.mode.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(m) => m.to_string(),
            None => existing
                .as_ref()
                .map(|r| r.mode.clone())
                .unwrap_or_else(|| default_mode_for(runtime_kind).to_string()),
        };

        let prev_cfg = existing
            .as_ref()
            .and_then(|r| {
                serde_json::from_value::<StoredProviderConfigJson>(r.config_json.clone()).ok()
            })
            .unwrap_or_default();
        let mut cfg = prev_cfg.clone();

        if let Some(next_bin) = validated_binary_path {
            cfg.binary_path = next_bin;
        }
        if let Some(next_args) = validated_args {
            cfg.args = next_args;
        }
        if let Some(next_ws) = validated_ws_url {
            cfg.ws_url = next_ws;
        }
        if let Some(next_api) = validated_api_base_url {
            cfg.api_base_url = next_api;
        }
        if let Some(next_dir) = validated_app_data_dir {
            cfg.app_data_dir = next_dir;
        }
        if let Some(inherit) = req.inherit_user_home {
            cfg.inherit_user_home = Some(inherit);
        }

        let enabled = req
            .enabled
            .or_else(|| existing.as_ref().map(|r| r.enabled))
            .unwrap_or(true);

        // Secret exfiltration guard: if ws_url or api_base_url changes its (scheme, host, port)
        // origin while an existing encrypted secret is stored, require clearing or replacing the
        // secret rather than silently forwarding the old secret to a new destination.
        let existing_has_secret = existing
            .as_ref()
            .is_some_and(|r| r.encrypted_secret_blob.is_some());
        let replacing_secret = req
            .secret
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty());
        let ws_origin_changed =
            endpoint_origin(prev_cfg.ws_url.as_deref()) != endpoint_origin(cfg.ws_url.as_deref());
        let prev_api_effective = prev_cfg.api_base_url.as_deref().or_else(|| {
            (runtime_kind == RuntimeKind::CursorCloud).then_some(DEFAULT_CURSOR_CLOUD_API_URL)
        });
        let next_api_effective = cfg.api_base_url.as_deref().or_else(|| {
            (runtime_kind == RuntimeKind::CursorCloud).then_some(DEFAULT_CURSOR_CLOUD_API_URL)
        });
        let api_origin_changed =
            endpoint_origin(prev_api_effective) != endpoint_origin(next_api_effective);
        if existing_has_secret
            && !req.clear_secret
            && !replacing_secret
            && (ws_origin_changed || api_origin_changed)
        {
            return Err(OwnerError::BadRequest(
                "changing the provider endpoint origin requires clearing or replacing the stored secret",
            ));
        }

        // Encrypt any new secret with AES-256-GCM bound via AAD to (org_id, runtime_kind).
        let (encrypted_secret_blob, secret_nonce) = if req.clear_secret {
            (None, None)
        } else if let Some(raw_secret) = req.secret {
            let trimmed = raw_secret.trim();
            if trimmed.is_empty() {
                (None, None)
            } else {
                let aad = secret_aad(&org_id, runtime_kind);
                let (ct, nonce) = self
                    .cipher
                    .encrypt(&aad, trimmed.as_bytes())
                    .map_err(|_| OwnerError::Internal)?;
                (Some(ct), Some(nonce))
            }
        } else {
            (
                existing
                    .as_ref()
                    .and_then(|r| r.encrypted_secret_blob.clone()),
                existing.as_ref().and_then(|r| r.secret_nonce.clone()),
            )
        };

        // Reset verification status whenever effective mode, binary, args, directory, home
        // isolation, endpoint URLs, secret, or re-enabling (`false -> true`) actually changed.
        // Comparing effective values ensures saving unchanged defaults never wipes `Connected`,
        // `account_hint`, or `last_verified_at`.
        let mode_changed = existing.as_ref().is_some_and(|r| r.mode != mode);
        let re_enabled = existing.as_ref().is_some_and(|r| !r.enabled && enabled);
        let prev_effective_home = self
            .effective_isolated_home(&org_id, runtime_kind, &prev_cfg)
            .ok();
        let next_effective_home = self
            .effective_isolated_home(&org_id, runtime_kind, &cfg)
            .ok();
        let norm_ws_prev = prev_cfg.ws_url.as_deref().map(str::trim);
        let norm_ws_next = cfg.ws_url.as_deref().map(str::trim);
        let norm_api_prev = prev_api_effective.map(|s| s.trim().trim_end_matches('/'));
        let norm_api_next = next_api_effective.map(|s| s.trim().trim_end_matches('/'));
        let config_changed = mode_changed
            || re_enabled
            || self.effective_binary(runtime_kind, &prev_cfg)
                != self.effective_binary(runtime_kind, &cfg)
            || self.effective_args(runtime_kind, &prev_cfg)
                != self.effective_args(runtime_kind, &cfg)
            || prev_effective_home != next_effective_home
            || self.effective_inherit_user_home(&prev_cfg)
                != self.effective_inherit_user_home(&cfg)
            || norm_ws_prev != norm_ws_next
            || norm_api_prev != norm_api_next
            || req.clear_secret
            || replacing_secret;

        if config_changed {
            cfg.account_hint = None;
        }

        let now = Utc::now();
        let mut last_status = if !enabled {
            Some(RuntimeProviderStatus::Unconfigured.as_str().to_string())
        } else if mode == MODE_EXTERNAL_WS {
            if cfg.ws_url.is_some() {
                Some(RuntimeProviderStatus::Connected.as_str().to_string())
            } else {
                Some(RuntimeProviderStatus::Unconfigured.as_str().to_string())
            }
        } else if mode == MODE_CLOUD_API {
            if encrypted_secret_blob.is_some() {
                Some(RuntimeProviderStatus::Connected.as_str().to_string())
            } else {
                Some(RuntimeProviderStatus::Unconfigured.as_str().to_string())
            }
        } else if config_changed {
            None
        } else {
            existing.as_ref().and_then(|r| r.last_status.clone())
        };

        let last_verified_at = if config_changed {
            None
        } else {
            existing.as_ref().and_then(|r| r.last_verified_at)
        };

        let config_json = serde_json::to_value(&cfg).map_err(|_| OwnerError::Internal)?;
        let mut record = RuntimeProviderConfigRecord {
            org_id: org_id.clone(),
            runtime_kind,
            mode,
            config_json,
            encrypted_secret_blob,
            secret_nonce,
            enabled,
            last_verified_at,
            last_status: last_status.clone(),
            last_error: None,
            created_at: existing.as_ref().map(|r| r.created_at).unwrap_or(now),
            updated_at: now,
        };

        let mut saved = owner
            .backend()
            .upsert_runtime_provider_config(&record)
            .await?;
        if let Err(err_msg) = self.hot_reload_from_record(&saved, chat_runtime).await {
            tracing::warn!(
                org_id = %org_id,
                runtime_kind = ?runtime_kind,
                error = %err_msg,
                "runtime provider hot-reload failed after update"
            );
            last_status = Some(RuntimeProviderStatus::Error.as_str().to_string());
            record.last_status = last_status;
            record.last_error = Some(err_msg);
            record.updated_at = Utc::now();
            saved = owner
                .backend()
                .upsert_runtime_provider_config(&record)
                .await?;
        }

        Ok(self.build_provider_item(&org_id, runtime_kind, Some(&saved), chat_runtime))
    }

    /// Starts an official browser-OAuth CLI login session for `(org_id, runtime_kind)`.
    pub async fn start_auth(
        &self,
        owner: &OwnerService,
        chat_runtime: &ChatRuntimeEngine,
        requested_org_id: Option<&str>,
        runtime_kind: RuntimeKind,
    ) -> Result<ProviderAuthSessionSnapshot, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("organization not found"));
        };
        validate_org_id_path_segment(&org_id)?;
        let existing = owner
            .backend()
            .get_runtime_provider_config(&org_id, runtime_kind)
            .await?;
        let mode = existing
            .as_ref()
            .map(|r| r.mode.as_str())
            .unwrap_or_else(|| default_mode_for(runtime_kind));

        if !mode_supports_browser_auth(runtime_kind, mode) {
            return Err(OwnerError::BadRequest(
                "browser OAuth sign-in is only supported in local CLI modes",
            ));
        }

        let cfg = existing
            .as_ref()
            .and_then(|r| {
                serde_json::from_value::<StoredProviderConfigJson>(r.config_json.clone()).ok()
            })
            .unwrap_or_default();
        self.validate_persisted_policy(&org_id, runtime_kind, &cfg)?;
        let binary = self.effective_binary(runtime_kind, &cfg);
        if !self.cli_transport().binary_exists(&binary) {
            return Err(OwnerError::Conflict(
                "CLI binary is not installed on this host",
            ));
        }
        let isolated_home = self.effective_isolated_home(&org_id, runtime_kind, &cfg)?;
        if let Some(ref isolated_dir) = isolated_home {
            ensure_persistent_restricted_dir_under(&self.data_dir, isolated_dir).map_err(|_| {
                OwnerError::BadRequest(
                    "isolated provider directory contains a symlink or cannot be secured",
                )
            })?;
        }
        let spec = build_official_login_spec(runtime_kind, binary, isolated_home);

        // Register automatic completion callback awaited BEFORE `ProviderAuthManager` transitions
        // the session to `Completed`.
        let svc = self.clone();
        let owner_clone = owner.clone();
        let runtime_clone = chat_runtime.clone();
        let pre_version = ProviderRecordVersion::effective_for(runtime_kind, existing.as_ref());
        let pre_delete_epoch = self.delete_epoch(&org_id, runtime_kind);
        let on_completed: OnAuthCompletedCallback = Arc::new(move |done_org, done_kind| {
            let svc = svc.clone();
            let owner_clone = owner_clone.clone();
            let runtime_clone = runtime_clone.clone();
            let expected_version = pre_version.clone();
            Box::pin(async move {
                svc.on_browser_auth_completed(
                    &owner_clone,
                    &runtime_clone,
                    &done_org,
                    done_kind,
                    expected_version,
                    pre_delete_epoch,
                )
                .await
            })
        });

        self.auth_manager
            .start_login(org_id, spec, Some(on_completed))
            .await
            .map_err(map_auth_err)
    }

    /// Polls live auth session state for `(org_id, runtime_kind)`.
    pub async fn get_auth_status(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        runtime_kind: RuntimeKind,
    ) -> Result<ProviderAuthStatusResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("organization not found"));
        };
        let session = self.auth_manager.get_status(&org_id, runtime_kind);
        Ok(ProviderAuthStatusResponse {
            runtime_kind,
            session,
        })
    }

    /// Pipes a user-pasted OAuth authorization code to the active login session's stdin without
    /// logging or storing the code.
    pub async fn submit_auth_code(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        runtime_kind: RuntimeKind,
        code: SecretToken,
    ) -> Result<ProviderAuthSessionSnapshot, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("organization not found"));
        };
        self.auth_manager
            .submit_code(&org_id, runtime_kind, code)
            .map_err(map_auth_err)
    }

    /// Terminates any active login session for `(org_id, runtime_kind)` cleanly.
    ///
    /// When `expected_session_id` is supplied and differs from the active session's ID, the newer
    /// session is left untouched.
    pub async fn cancel_auth(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        runtime_kind: RuntimeKind,
        expected_session_id: Option<&str>,
    ) -> Result<ProviderAuthSessionSnapshot, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("organization not found"));
        };
        self.auth_manager
            .cancel(&org_id, runtime_kind, expected_session_id)
            .await
            .map_err(map_auth_err)
    }

    /// Runs a fast, non-destructive connectivity/auth probe for `(org_id, runtime_kind)`, persists
    /// `last_verified_at` & `last_status` (skipping writeback if a concurrent mutation modified
    /// the row while the probe was in flight), hot-reloads `chat_runtime`, and returns updated status.
    pub async fn test_provider(
        &self,
        owner: &OwnerService,
        chat_runtime: &ChatRuntimeEngine,
        requested_org_id: Option<&str>,
        runtime_kind: RuntimeKind,
    ) -> Result<RuntimeProviderItem, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("organization not found"));
        };
        validate_org_id_path_segment(&org_id)?;
        let existing = owner
            .backend()
            .get_runtime_provider_config(&org_id, runtime_kind)
            .await?;

        // Preserve an active env-configured provider mode (e.g. env `DISPATCH_CURSOR_CLOUD_API_KEY`
        // -> `cloud_api` or env `DISPATCH_CODEX_WS_URL` -> `external_ws`) when no DB row exists
        // yet: run a real live connectivity probe against the env config and return an honest
        // status without persisting an empty-secret DB row that would clobber env credentials.
        if existing.is_none()
            && let Some(env_provider) =
                chat_runtime.configured_provider_for_org(&org_id, runtime_kind)
        {
            let desc = env_provider.descriptor();
            let env_mode = infer_mode_from_descriptor(runtime_kind, &desc.provider_id);
            if matches!(env_mode, MODE_CLOUD_API | MODE_EXTERNAL_WS) {
                let (env_status, env_error) = match (runtime_kind, env_mode) {
                    (RuntimeKind::Codex, MODE_EXTERNAL_WS) => {
                        if let Some(ref ws_url) = self.env_defaults.codex_ws_url {
                            match self.validate_ws_url(ws_url, true).await {
                                Ok(addrs) => match probe_codex_ws(
                                    ws_url,
                                    &addrs,
                                    self.env_defaults.codex_auth_token.as_ref(),
                                )
                                .await
                                {
                                    Ok(()) => (RuntimeProviderStatus::Connected, None),
                                    Err(msg) => (RuntimeProviderStatus::Error, Some(msg)),
                                },
                                Err(err) => (
                                    RuntimeProviderStatus::Error,
                                    Some(sanitize_error(&err.to_string(), &[])),
                                ),
                            }
                        } else {
                            (
                                RuntimeProviderStatus::Error,
                                Some(
                                    "Environment Codex external_ws URL is unavailable to probe."
                                        .to_string(),
                                ),
                            )
                        }
                    }
                    (RuntimeKind::CursorCloud, MODE_CLOUD_API) => {
                        if let Some(ref api_key) = self.env_defaults.cursor_api_key {
                            let base = self
                                .env_defaults
                                .cursor_api_base_url
                                .as_deref()
                                .unwrap_or(DEFAULT_CURSOR_CLOUD_API_URL);
                            match self.validate_api_base_url(base, true).await {
                                Ok(addrs) => {
                                    match probe_cursor_cloud_api(base, &addrs, api_key).await {
                                        Ok(()) => (RuntimeProviderStatus::Connected, None),
                                        Err((st, msg)) => (st, Some(msg)),
                                    }
                                }
                                Err(err) => (
                                    RuntimeProviderStatus::Error,
                                    Some(sanitize_error(&err.to_string(), &[api_key.expose()])),
                                ),
                            }
                        } else {
                            (
                                RuntimeProviderStatus::Error,
                                Some(
                                    "Environment Cursor Cloud API key is unavailable to probe."
                                        .to_string(),
                                ),
                            )
                        }
                    }
                    _ => (RuntimeProviderStatus::Connected, None),
                };
                let mut item = self.build_provider_item(&org_id, runtime_kind, None, chat_runtime);
                item.status = env_status;
                item.last_verified_at = Some(Utc::now());
                item.last_error = env_error;
                return Ok(item);
            }
        }

        let pre_version = ProviderRecordVersion::effective_for(runtime_kind, existing.as_ref());
        let pre_delete_epoch = self.delete_epoch(&org_id, runtime_kind);
        let mode = existing
            .as_ref()
            .map(|r| r.mode.clone())
            .unwrap_or_else(|| default_mode_for(runtime_kind).to_string());
        let mut cfg = existing
            .as_ref()
            .and_then(|r| {
                serde_json::from_value::<StoredProviderConfigJson>(r.config_json.clone()).ok()
            })
            .unwrap_or_default();
        let enabled = existing.as_ref().map(|r| r.enabled).unwrap_or(true);
        let policy_err = self
            .validate_persisted_policy(&org_id, runtime_kind, &cfg)
            .err();

        let secret_result = self.decrypt_record_secret(&org_id, runtime_kind, existing.as_ref());

        // Execute probe WITHOUT holding the per-key DB/reload lock so concurrent deletes/updates
        // never stall behind network/CLI I/O.
        let (mut status, account_hint, mut last_error) = if let Some(err) = policy_err {
            (
                RuntimeProviderStatus::Error,
                None,
                Some(sanitize_error(&err.to_string(), &[])),
            )
        } else {
            match secret_result {
                Err(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        runtime_kind = ?runtime_kind,
                        error = %err,
                        "failed to decrypt persisted runtime provider secret during test probe"
                    );
                    (
                    RuntimeProviderStatus::Error,
                    None,
                    Some(
                        "Stored provider credentials could not be decrypted with the current master key. Re-save or clear credentials."
                            .to_string(),
                    ),
                )
                }
                Ok(decrypted_secret) => match (runtime_kind, mode.as_str()) {
                    (RuntimeKind::Codex, MODE_EXTERNAL_WS) => {
                        if let Some(ref ws_url) = cfg.ws_url {
                            match self.validate_ws_url(ws_url, true).await {
                                Ok(validated_addrs) => {
                                    match probe_codex_ws(
                                        ws_url,
                                        &validated_addrs,
                                        decrypted_secret.as_ref(),
                                    )
                                    .await
                                    {
                                        Ok(()) => (RuntimeProviderStatus::Connected, None, None),
                                        Err(err_msg) => {
                                            (RuntimeProviderStatus::Error, None, Some(err_msg))
                                        }
                                    }
                                }
                                Err(err) => (
                                    RuntimeProviderStatus::Error,
                                    None,
                                    Some(sanitize_error(&err.to_string(), &[])),
                                ),
                            }
                        } else {
                            (
                                RuntimeProviderStatus::Unconfigured,
                                None,
                                Some("External WebSocket URL is not configured.".to_string()),
                            )
                        }
                    }
                    (RuntimeKind::CursorCloud, MODE_CLOUD_API) => {
                        if let Some(ref api_key) = decrypted_secret {
                            let base = cfg
                                .api_base_url
                                .as_deref()
                                .unwrap_or(DEFAULT_CURSOR_CLOUD_API_URL);
                            match self.validate_api_base_url(base, true).await {
                                Ok(validated_addrs) => {
                                    match probe_cursor_cloud_api(base, &validated_addrs, api_key)
                                        .await
                                    {
                                        Ok(()) => (RuntimeProviderStatus::Connected, None, None),
                                        Err((st, msg)) => (st, None, Some(msg)),
                                    }
                                }
                                Err(err) => (
                                    RuntimeProviderStatus::Error,
                                    None,
                                    Some(sanitize_error(&err.to_string(), &[api_key.expose()])),
                                ),
                            }
                        } else {
                            (
                                RuntimeProviderStatus::Unconfigured,
                                None,
                                Some("Cursor Cloud API key is not configured.".to_string()),
                            )
                        }
                    }
                    _ => {
                        // Local CLI OAuth probe (`codex login status`, `agy login --status`, `cursor-agent status --format json`).
                        let binary = self.effective_binary(runtime_kind, &cfg);
                        if !self.cli_transport().binary_exists(&binary) {
                            (
                                RuntimeProviderStatus::BinaryMissing,
                                None,
                                Some(format!("CLI binary `{binary}` was not found on PATH.")),
                            )
                        } else {
                            let isolated_home =
                                self.effective_isolated_home(&org_id, runtime_kind, &cfg)?;
                            if let Some(ref isolated_dir) = isolated_home {
                                ensure_persistent_restricted_dir_under(
                                    &self.data_dir,
                                    isolated_dir,
                                )
                                .map_err(|_| {
                                    OwnerError::BadRequest(
                                        "isolated provider directory contains a symlink or cannot be secured",
                                    )
                                })?;
                            }
                            let spec =
                                build_official_status_spec(runtime_kind, binary, isolated_home);
                            match self.cli_transport().run_command(spec).await {
                                Ok(out) => {
                                    if is_cli_authenticated(runtime_kind, &out) {
                                        let hint = extract_account_hint(runtime_kind, &out);
                                        (RuntimeProviderStatus::Connected, hint, None)
                                    } else {
                                        (RuntimeProviderStatus::AuthRequired, None, None)
                                    }
                                }
                                Err(ProviderAuthError::BinaryNotFound(bin)) => (
                                    RuntimeProviderStatus::BinaryMissing,
                                    None,
                                    Some(format!("CLI binary `{bin}` was not found.")),
                                ),
                                Err(err) => {
                                    let safe = sanitize_error(&err.to_string(), &[]);
                                    (RuntimeProviderStatus::Error, None, Some(safe))
                                }
                            }
                        }
                    }
                },
            }
        };

        // Re-read inside the per-key lock and abort writeback if a concurrent mutation (such as
        // `DELETE /credentials` or `PUT`) modified the row while our probe was in flight.
        let lock = self.lock_for(&org_id, runtime_kind);
        let _guard = lock.lock().await;

        let current = owner
            .backend()
            .get_runtime_provider_config(&org_id, runtime_kind)
            .await?;
        let current_version = ProviderRecordVersion::effective_for(runtime_kind, current.as_ref());
        let current_delete_epoch = self.delete_epoch(&org_id, runtime_kind);
        if current_version != pre_version || current_delete_epoch != pre_delete_epoch {
            tracing::debug!(
                org_id = %org_id,
                runtime_kind = ?runtime_kind,
                "skipping stale provider test writeback because config or credentials changed concurrently"
            );
            return Ok(self.build_provider_item(
                &org_id,
                runtime_kind,
                current.as_ref(),
                chat_runtime,
            ));
        }

        if let Some(hint) = account_hint {
            cfg.account_hint = Some(hint);
        } else if status != RuntimeProviderStatus::Connected {
            cfg.account_hint = None;
        }

        let now = Utc::now();
        let config_json = serde_json::to_value(&cfg).map_err(|_| OwnerError::Internal)?;
        let mut record = RuntimeProviderConfigRecord {
            org_id: org_id.clone(),
            runtime_kind,
            mode,
            config_json,
            encrypted_secret_blob: current
                .as_ref()
                .and_then(|r| r.encrypted_secret_blob.clone()),
            secret_nonce: current.as_ref().and_then(|r| r.secret_nonce.clone()),
            enabled,
            last_verified_at: Some(now),
            last_status: Some(status.as_str().to_string()),
            last_error: last_error.clone(),
            created_at: current.as_ref().map(|r| r.created_at).unwrap_or(now),
            updated_at: now,
        };
        let mut saved = owner
            .backend()
            .upsert_runtime_provider_config(&record)
            .await?;
        if let Err(err_msg) = self.hot_reload_from_record(&saved, chat_runtime).await {
            tracing::warn!(
                org_id = %org_id,
                runtime_kind = ?runtime_kind,
                error = %err_msg,
                "runtime provider hot-reload failed after test probe"
            );
            status = RuntimeProviderStatus::Error;
            last_error = Some(err_msg);
            record.last_status = Some(status.as_str().to_string());
            record.last_error = last_error;
            record.updated_at = Utc::now();
            saved = owner
                .backend()
                .upsert_runtime_provider_config(&record)
                .await?;
        }

        Ok(self.build_provider_item(&org_id, runtime_kind, Some(&saved), chat_runtime))
    }

    /// Clears stored encrypted credentials and/or invokes official CLI logout (strictly scoped to
    /// Dispatch-owned isolated home directories so host `$HOME` CLI logins are never disturbed),
    /// shuts down any managed local harness, hot-reloads `chat_runtime`, and returns updated status.
    pub async fn delete_credentials(
        &self,
        owner: &OwnerService,
        chat_runtime: &ChatRuntimeEngine,
        requested_org_id: Option<&str>,
        runtime_kind: RuntimeKind,
    ) -> Result<RuntimeProviderItem, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("organization not found"));
        };
        validate_org_id_path_segment(&org_id)?;

        // Cancel any in-progress browser auth session first.
        let _ = self.auth_manager.cancel(&org_id, runtime_kind, None).await;

        let existing_snapshot = owner
            .backend()
            .get_runtime_provider_config(&org_id, runtime_kind)
            .await?;
        let mode_snapshot = existing_snapshot
            .as_ref()
            .map(|r| r.mode.clone())
            .unwrap_or_else(|| default_mode_for(runtime_kind).to_string());
        let cfg_snapshot = existing_snapshot
            .as_ref()
            .and_then(|r| {
                serde_json::from_value::<StoredProviderConfigJson>(r.config_json.clone()).ok()
            })
            .unwrap_or_default();

        // Only invoke CLI `logout` when using a Dispatch-owned isolated directory (`isolated_home`
        // is `Some(...)`) AND the persisted config still satisfies current server security policy.
        // Non-browser-auth modes (`external_ws`, `cloud_api`), inherited-home configs, disallowed
        // configs, and missing binaries skip unlocked CLI I/O entirely and proceed directly into
        // the per-(org_id, runtime_kind) lock with zero stale-read conflict window.
        let logout_plan: Option<(String, PathBuf)> = if mode_supports_browser_auth(
            runtime_kind,
            &mode_snapshot,
        ) {
            if let Err(err) = self.validate_persisted_policy(&org_id, runtime_kind, &cfg_snapshot) {
                tracing::warn!(
                    org_id = %org_id,
                    runtime_kind = ?runtime_kind,
                    error = %err,
                    "skipping CLI logout during delete_credentials because persisted provider config violates current server policy"
                );
                None
            } else if let Ok(Some(isolated_dir)) =
                self.effective_isolated_home(&org_id, runtime_kind, &cfg_snapshot)
                && ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_dir).is_ok()
            {
                let binary = self.effective_binary(runtime_kind, &cfg_snapshot);
                if self.cli_transport().binary_exists(&binary) {
                    Some((binary, isolated_dir))
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };

        let pre_version = logout_plan.as_ref().map(|_| {
            ProviderRecordVersion::effective_for(runtime_kind, existing_snapshot.as_ref())
        });

        let mut logout_error: Option<String> = None;
        let mut logged_out_dir: Option<PathBuf> = None;
        if let Some((binary, isolated_dir)) = logout_plan {
            let spec = build_official_logout_spec(
                runtime_kind,
                binary.clone(),
                Some(isolated_dir.clone()),
            );
            match self.cli_transport().run_command(spec).await {
                Ok(out) if out.success() => {}
                Ok(out) => {
                    // Some CLIs (e.g. `agy logout` on headless Linux without D-Bus
                    // `org.freedesktop.secrets`) remove the file-backed token cleanly yet
                    // exit non-zero on a secondary keyring cleanup error. Run a follow-up
                    // status probe against the same isolated directory and treat logout as
                    // succeeded when the CLI itself confirms credentials are gone.
                    let status_spec = build_official_status_spec(
                        runtime_kind,
                        binary,
                        Some(isolated_dir.clone()),
                    );
                    let confirmed_signed_out = matches!(
                        self.cli_transport().run_command(status_spec).await,
                        Ok(status_out) if is_cli_explicitly_signed_out(runtime_kind, &status_out)
                    );
                    if confirmed_signed_out {
                        tracing::debug!(
                            org_id = %org_id,
                            runtime_kind = ?runtime_kind,
                            exit_code = ?out.exit_code,
                            "CLI logout exited non-zero, but follow-up status probe confirmed credentials are removed"
                        );
                    } else {
                        let detail = if !out.stderr.trim().is_empty() {
                            out.stderr.trim()
                        } else if !out.stdout.trim().is_empty() {
                            out.stdout.trim()
                        } else {
                            "logout command returned non-zero exit status"
                        };
                        logout_error = Some(sanitize_error(
                            &format!(
                                "CLI logout failed (exit {}): {detail}",
                                out.exit_code
                                    .map(|c| c.to_string())
                                    .unwrap_or_else(|| "terminated".to_string())
                            ),
                            &[],
                        ));
                    }
                }
                Err(err) => {
                    logout_error = Some(sanitize_error(&format!("CLI logout failed: {err}"), &[]));
                }
            }
            if logout_error.is_none() {
                logged_out_dir = Some(isolated_dir);
            }
        }

        let lock = self.lock_for(&org_id, runtime_kind);
        let _guard = lock.lock().await;

        let existing = owner
            .backend()
            .get_runtime_provider_config(&org_id, runtime_kind)
            .await?;
        if let Some(ref expected) = pre_version {
            let current_version =
                ProviderRecordVersion::effective_for(runtime_kind, existing.as_ref());
            if current_version != *expected {
                // Reconcile half-finished logout: if our unlocked CLI `logout` already wiped
                // credentials in `logged_out_dir` (`logout_error.is_none()`) AND the concurrently
                // updated row still points browser auth at that exact same isolated directory
                // while claiming `connected`, mark it `auth_required` (preserving all new
                // structural fields) and hot-reload before returning `Conflict`. When CLI logout
                // failed, or when the concurrent update switched modes or moved to a different
                // isolated directory, leave its DB row, `delete_epoch`, and any live
                // `ManagedCodexSupervisor` completely untouched.
                if let (Some(wiped_dir), Some(mut current_rec)) = (logged_out_dir, existing)
                    && mode_supports_browser_auth(runtime_kind, &current_rec.mode)
                    && current_rec.last_status.as_deref()
                        == Some(RuntimeProviderStatus::Connected.as_str())
                {
                    let current_cfg = serde_json::from_value::<StoredProviderConfigJson>(
                        current_rec.config_json.clone(),
                    )
                    .unwrap_or_default();
                    if self
                        .effective_isolated_home(&org_id, runtime_kind, &current_cfg)
                        .ok()
                        .flatten()
                        .as_ref()
                        == Some(&wiped_dir)
                    {
                        let mut reconciled_cfg = current_cfg;
                        reconciled_cfg.account_hint = None;
                        if let Ok(cfg_val) = serde_json::to_value(&reconciled_cfg) {
                            let now = Utc::now();
                            current_rec.config_json = cfg_val;
                            current_rec.last_verified_at = Some(now);
                            current_rec.last_status =
                                Some(RuntimeProviderStatus::AuthRequired.as_str().to_string());
                            current_rec.last_error = None;
                            current_rec.updated_at = now;
                            if let Ok(saved_rec) = owner
                                .backend()
                                .upsert_runtime_provider_config(&current_rec)
                                .await
                            {
                                self.bump_delete_epoch(&org_id, runtime_kind);
                                if runtime_kind == RuntimeKind::Codex {
                                    self.shutdown_managed_codex(&org_id).await;
                                }
                                let _ = self.hot_reload_from_record(&saved_rec, chat_runtime).await;
                            }
                        }
                    }
                }
                tracing::debug!(
                    org_id = %org_id,
                    runtime_kind = ?runtime_kind,
                    "aborting stale provider credential deletion because config changed concurrently"
                );
                return Err(OwnerError::Conflict(
                    "provider configuration changed concurrently during credential deletion; please retry",
                ));
            }
        }

        let mode = existing
            .as_ref()
            .map(|r| r.mode.clone())
            .unwrap_or(mode_snapshot);
        let mut cfg = existing
            .as_ref()
            .and_then(|r| {
                serde_json::from_value::<StoredProviderConfigJson>(r.config_json.clone()).ok()
            })
            .unwrap_or(cfg_snapshot);
        let enabled = existing.as_ref().map(|r| r.enabled).unwrap_or(true);

        cfg.account_hint = None;
        let next_status = if logout_error.is_some() {
            RuntimeProviderStatus::Error
        } else if mode_supports_browser_auth(runtime_kind, &mode) {
            let binary = self.effective_binary(runtime_kind, &cfg);
            if self.cli_transport().binary_exists(&binary) {
                RuntimeProviderStatus::AuthRequired
            } else {
                RuntimeProviderStatus::BinaryMissing
            }
        } else {
            RuntimeProviderStatus::Unconfigured
        };

        let now = Utc::now();
        let config_json = serde_json::to_value(&cfg).map_err(|_| OwnerError::Internal)?;
        let mut record = RuntimeProviderConfigRecord {
            org_id: org_id.clone(),
            runtime_kind,
            mode,
            config_json,
            encrypted_secret_blob: None,
            secret_nonce: None,
            enabled,
            last_verified_at: Some(now),
            last_status: Some(next_status.as_str().to_string()),
            last_error: logout_error,
            created_at: existing.as_ref().map(|r| r.created_at).unwrap_or(now),
            updated_at: now,
        };
        let mut saved = owner
            .backend()
            .upsert_runtime_provider_config(&record)
            .await?;
        self.bump_delete_epoch(&org_id, runtime_kind);
        // Tear down any managed local Codex supervisor ONLY after DB persistence succeeds so a
        // transient DB failure never leaves live runtime state diverged from persisted config.
        if runtime_kind == RuntimeKind::Codex {
            self.shutdown_managed_codex(&org_id).await;
        }
        if let Err(err_msg) = self.hot_reload_from_record(&saved, chat_runtime).await {
            tracing::warn!(
                org_id = %org_id,
                runtime_kind = ?runtime_kind,
                error = %err_msg,
                "runtime provider hot-reload failed after credential deletion"
            );
            record.last_status = Some(RuntimeProviderStatus::Error.as_str().to_string());
            record.last_error = Some(match record.last_error.take() {
                Some(existing_err) => format!("{existing_err}; hot-reload failed: {err_msg}"),
                None => err_msg,
            });
            record.updated_at = Utc::now();
            saved = owner
                .backend()
                .upsert_runtime_provider_config(&record)
                .await?;
        }

        Ok(self.build_provider_item(&org_id, runtime_kind, Some(&saved), chat_runtime))
    }

    async fn on_browser_auth_completed(
        &self,
        owner: &OwnerService,
        chat_runtime: &ChatRuntimeEngine,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
        expected_version: ProviderRecordVersion,
        expected_delete_epoch: u64,
    ) -> Result<(), String> {
        let existing = owner
            .backend()
            .get_runtime_provider_config(org_id, runtime_kind)
            .await
            .map_err(|e| format!("failed reading provider config: {e}"))?;
        let mode = existing
            .as_ref()
            .map(|r| r.mode.clone())
            .unwrap_or_else(|| default_mode_for(runtime_kind).to_string());
        let cfg = existing
            .as_ref()
            .and_then(|r| {
                serde_json::from_value::<StoredProviderConfigJson>(r.config_json.clone()).ok()
            })
            .unwrap_or_default();

        // Try a quick non-destructive status probe (unlocked) to populate `account_hint` if available.
        let binary = self.effective_binary(runtime_kind, &cfg);
        let isolated_home = self
            .effective_isolated_home(org_id, runtime_kind, &cfg)
            .map_err(|e| format!("invalid isolated provider home: {e}"))?;
        let status_spec = build_official_status_spec(runtime_kind, binary, isolated_home);
        let probed_hint = match self.cli_transport().run_command(status_spec).await {
            Ok(out) => extract_account_hint(runtime_kind, &out),
            Err(_) => None,
        };

        let lock = self.lock_for(org_id, runtime_kind);
        let _guard = lock.lock().await;

        let current = owner
            .backend()
            .get_runtime_provider_config(org_id, runtime_kind)
            .await
            .map_err(|e| format!("failed re-reading provider config: {e}"))?;
        let current_version = ProviderRecordVersion::effective_for(runtime_kind, current.as_ref());
        let current_delete_epoch = self.delete_epoch(org_id, runtime_kind);
        if current_version != expected_version || current_delete_epoch != expected_delete_epoch {
            // Config was concurrently modified or disconnected while browser login was completing;
            // skip stale writeback so we never resurrect disconnected credentials.
            return Err(
                "provider configuration changed concurrently during sign-in; please retry"
                    .to_string(),
            );
        }

        let mut next_cfg = current
            .as_ref()
            .and_then(|r| {
                serde_json::from_value::<StoredProviderConfigJson>(r.config_json.clone()).ok()
            })
            .unwrap_or(cfg);
        if let Some(hint) = probed_hint {
            next_cfg.account_hint = Some(hint);
        }

        let now = Utc::now();
        let config_json = serde_json::to_value(&next_cfg)
            .map_err(|_| "failed serializing provider config".to_string())?;
        let mut record = RuntimeProviderConfigRecord {
            org_id: org_id.clone(),
            runtime_kind,
            mode: current.as_ref().map(|r| r.mode.clone()).unwrap_or(mode),
            config_json,
            encrypted_secret_blob: current
                .as_ref()
                .and_then(|r| r.encrypted_secret_blob.clone()),
            secret_nonce: current.as_ref().and_then(|r| r.secret_nonce.clone()),
            enabled: current.as_ref().map(|r| r.enabled).unwrap_or(true),
            last_verified_at: Some(now),
            last_status: Some(RuntimeProviderStatus::Connected.as_str().to_string()),
            last_error: None,
            created_at: current.as_ref().map(|r| r.created_at).unwrap_or(now),
            updated_at: now,
        };
        let saved = owner
            .backend()
            .upsert_runtime_provider_config(&record)
            .await
            .map_err(|e| format!("failed persisting connected provider state: {e}"))?;
        if let Err(err_msg) = self.hot_reload_from_record(&saved, chat_runtime).await {
            tracing::warn!(
                org_id = %org_id,
                runtime_kind = ?runtime_kind,
                error = %err_msg,
                "runtime provider hot-reload failed after browser auth completion"
            );
            record.last_status = Some(RuntimeProviderStatus::Error.as_str().to_string());
            record.last_error = Some(err_msg.clone());
            record.updated_at = Utc::now();
            let _ = owner
                .backend()
                .upsert_runtime_provider_config(&record)
                .await;
            return Err(err_msg);
        }
        Ok(())
    }

    /// Rebuilds the live [`HarnessProvider`] for `(record.org_id, record.runtime_kind)` and
    /// hot-reloads it in [`ChatRuntimeEngine`].
    ///
    /// Reuses an existing [`ManagedCodexSupervisor`] when `(Codex, managed_local)` remains
    /// connected with an identical [`ManagedCodexConfig`] so `POST /test` or no-op updates never
    /// tear down active Codex chat turns.
    async fn hot_reload_from_record(
        &self,
        record: &RuntimeProviderConfigRecord,
        chat_runtime: &ChatRuntimeEngine,
    ) -> Result<(), String> {
        #[cfg(test)]
        if let Some(forced) = self
            .forced_hot_reload_error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            return Err(forced);
        }
        let cfg = serde_json::from_value::<StoredProviderConfigJson>(record.config_json.clone())
            .unwrap_or_default();
        let decrypted = match self.decrypt_record_secret(
            &record.org_id,
            record.runtime_kind,
            Some(record),
        ) {
            Ok(secret) => secret,
            Err(err) => {
                tracing::warn!(
                    org_id = %record.org_id,
                    runtime_kind = ?record.runtime_kind,
                    error = %err,
                    "failed to decrypt persisted runtime provider secret during hot-reload"
                );
                if record.runtime_kind == RuntimeKind::Codex {
                    self.shutdown_managed_codex(&record.org_id).await;
                }
                chat_runtime.set_org_provider(
                    &record.org_id,
                    unconfigured_provider_for(record.runtime_kind),
                );
                return Err(
                    "Stored provider credentials could not be decrypted with the current master key."
                        .to_string(),
                );
            }
        };

        let is_connected = record.enabled
            && record.last_status.as_deref() == Some(RuntimeProviderStatus::Connected.as_str());

        // Tear down any previous managed Codex supervisor when switching away or disconnecting.
        if record.runtime_kind == RuntimeKind::Codex
            && (!is_connected || record.mode != MODE_MANAGED_LOCAL)
        {
            self.shutdown_managed_codex(&record.org_id).await;
        }

        // Re-enforce server security policy on persisted DB records (including binary, args,
        // confined directories, inherit_user_home, and persisted endpoint URLs) before activating.
        if is_connected {
            let mut policy_failure: Option<String> = self
                .validate_persisted_policy(&record.org_id, record.runtime_kind, &cfg)
                .err()
                .map(|err| sanitize_error(&err.to_string(), &[]));
            if policy_failure.is_none()
                && record.runtime_kind == RuntimeKind::CursorCloud
                && record.mode == MODE_CLOUD_API
            {
                let base = cfg
                    .api_base_url
                    .as_deref()
                    .unwrap_or(DEFAULT_CURSOR_CLOUD_API_URL);
                if let Err(err) = self.validate_api_base_url(base, false).await {
                    policy_failure = Some(sanitize_error(&err.to_string(), &[]));
                }
            }
            if policy_failure.is_none()
                && record.runtime_kind == RuntimeKind::Codex
                && record.mode == MODE_EXTERNAL_WS
                && let Some(ref ws_url) = cfg.ws_url
                && let Err(err) = self.validate_ws_url(ws_url, false).await
            {
                policy_failure = Some(sanitize_error(&err.to_string(), &[]));
            }
            if policy_failure.is_none()
                && mode_uses_local_binary(record.runtime_kind, &record.mode)
                && let Ok(Some(ref isolated_dir)) =
                    self.effective_isolated_home(&record.org_id, record.runtime_kind, &cfg)
                && let Err(err) =
                    ensure_persistent_restricted_dir_under(&self.data_dir, isolated_dir)
            {
                policy_failure = Some(sanitize_error(&err.to_string(), &[]));
            }
            if let Some(err_msg) = policy_failure {
                if record.runtime_kind == RuntimeKind::Codex {
                    self.shutdown_managed_codex(&record.org_id).await;
                }
                chat_runtime.set_org_provider(
                    &record.org_id,
                    unconfigured_provider_for(record.runtime_kind),
                );
                return Err(err_msg);
            }
        }

        let mut build_error: Option<String> = None;
        let provider: Arc<dyn HarnessProvider> = match (record.runtime_kind, record.mode.as_str()) {
            (RuntimeKind::Codex, MODE_MANAGED_LOCAL) => {
                if is_connected {
                    let binary = self.effective_binary(RuntimeKind::Codex, &cfg);
                    let isolated_home = match self.effective_isolated_home(
                        &record.org_id,
                        RuntimeKind::Codex,
                        &cfg,
                    ) {
                        Ok(dir) => dir,
                        Err(err) => {
                            chat_runtime.set_org_provider(
                                &record.org_id,
                                Arc::new(CodexChatProvider::unconfigured()),
                            );
                            return Err(sanitize_error(&err.to_string(), &[]));
                        }
                    };
                    let sup_cfg = ManagedCodexConfig {
                        binary,
                        isolated_home_dir: isolated_home,
                        mcp_bin: self.mcp_bin.clone(),
                        ..ManagedCodexConfig::default()
                    };

                    // Reuse unchanged supervisor so `POST /test` or no-op updates never interrupt
                    // active Codex chat turns.
                    let (supervisor, prev_sup) = {
                        let mut map = self.managed_codex.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(existing_sup) = map.get(&record.org_id)
                            && existing_sup.config() == &sup_cfg
                        {
                            (Arc::clone(existing_sup), None)
                        } else {
                            let fresh = Arc::new(
                                ManagedCodexSupervisor::with_transport(
                                    sup_cfg,
                                    Arc::clone(&self.codex_transport),
                                )
                                .with_tracked_ports(Arc::clone(&self.active_managed_ports)),
                            );
                            let old = map.insert(record.org_id.clone(), Arc::clone(&fresh));
                            (fresh, old)
                        }
                    };
                    if let Some(old) = prev_sup {
                        old.shutdown().await;
                    }
                    Arc::new(ManagedCodexChatProvider::new(supervisor))
                } else {
                    Arc::new(CodexChatProvider::unconfigured())
                }
            }
            (RuntimeKind::Codex, MODE_EXTERNAL_WS) => {
                if is_connected && let Some(ref ws_url) = cfg.ws_url {
                    let mut adapter_cfg = CodexAdapterConfig::new(ws_url.clone())
                        .with_mcp_bin(&self.mcp_bin)
                        .with_enforce_public_ws_ip(!self.policy.allow_local_external_ws)
                        .with_forbidden_loopback_ports(Arc::clone(&self.active_managed_ports));
                    if let Some(tok) = decrypted {
                        adapter_cfg = adapter_cfg
                            .with_auth_token(RuntimeSecret::new(tok.expose().to_string()));
                    }
                    match CodexChatProvider::new(adapter_cfg) {
                        Ok(p) => Arc::new(p),
                        Err(err) => {
                            let safe = sanitize_error(&err.to_string(), &[]);
                            tracing::warn!(
                                org_id = %record.org_id,
                                error = %safe,
                                "failed to construct CodexChatProvider in external_ws mode"
                            );
                            build_error = Some(safe);
                            Arc::new(CodexChatProvider::unconfigured())
                        }
                    }
                } else {
                    Arc::new(CodexChatProvider::unconfigured())
                }
            }
            (RuntimeKind::Antigravity, MODE_LOCAL_ACP) => {
                if is_connected {
                    match self.build_acp_config(&record.org_id, RuntimeKind::Antigravity, &cfg) {
                        Ok(acp_cfg) => match AntigravityChatProvider::new(acp_cfg) {
                            Ok(p) => Arc::new(p.with_mcp_bin(&self.mcp_bin)),
                            Err(err) => {
                                let safe = sanitize_error(&err.to_string(), &[]);
                                tracing::warn!(
                                    org_id = %record.org_id,
                                    error = %safe,
                                    "failed to construct AntigravityChatProvider"
                                );
                                build_error = Some(safe);
                                Arc::new(AntigravityChatProvider::unconfigured())
                            }
                        },
                        Err(err) => {
                            build_error = Some(sanitize_error(&err.to_string(), &[]));
                            Arc::new(AntigravityChatProvider::unconfigured())
                        }
                    }
                } else {
                    Arc::new(AntigravityChatProvider::unconfigured())
                }
            }
            (RuntimeKind::CursorCloud, MODE_LOCAL_ACP) => {
                if is_connected {
                    match self.build_acp_config(&record.org_id, RuntimeKind::CursorCloud, &cfg) {
                        Ok(acp_cfg) => match AcpChatProvider::cursor_local(acp_cfg) {
                            Ok(p) => Arc::new(p.with_mcp_bin(&self.mcp_bin)),
                            Err(err) => {
                                let safe = sanitize_error(&err.to_string(), &[]);
                                tracing::warn!(
                                    org_id = %record.org_id,
                                    error = %safe,
                                    "failed to construct Cursor Local AcpChatProvider"
                                );
                                build_error = Some(safe);
                                Arc::new(AcpChatProvider::cursor_local_unconfigured())
                            }
                        },
                        Err(err) => {
                            build_error = Some(sanitize_error(&err.to_string(), &[]));
                            Arc::new(AcpChatProvider::cursor_local_unconfigured())
                        }
                    }
                } else {
                    Arc::new(AcpChatProvider::cursor_local_unconfigured())
                }
            }
            (RuntimeKind::CursorCloud, MODE_CLOUD_API) => {
                if is_connected && let Some(api_key) = decrypted {
                    let base = cfg
                        .api_base_url
                        .as_deref()
                        .unwrap_or(DEFAULT_CURSOR_CLOUD_API_URL);
                    let adapter_cfg = CursorCloudAdapterConfig::new(
                        base,
                        RuntimeSecret::new(api_key.expose().to_string()),
                    )
                    .with_enforce_public_api_ip(!self.policy.allow_insecure_local_urls)
                    .with_allowed_api_hosts(self.policy.allowed_cursor_api_hosts.clone());
                    match CursorCloudChatProvider::new(adapter_cfg) {
                        Ok(p) => Arc::new(p),
                        Err(err) => {
                            let safe = sanitize_error(&err.to_string(), &[api_key.expose()]);
                            tracing::warn!(
                                org_id = %record.org_id,
                                error = %safe,
                                "failed to construct CursorCloudChatProvider"
                            );
                            build_error = Some(safe);
                            Arc::new(CursorCloudChatProvider::unconfigured())
                        }
                    }
                } else {
                    Arc::new(CursorCloudChatProvider::unconfigured())
                }
            }
            _ => unconfigured_provider_for(record.runtime_kind),
        };

        chat_runtime.set_org_provider(&record.org_id, provider);
        if let Some(err) = build_error {
            Err(err)
        } else {
            Ok(())
        }
    }

    async fn shutdown_managed_codex(&self, org_id: &OrgId) {
        let removed = {
            let mut map = self.managed_codex.lock().unwrap_or_else(|e| e.into_inner());
            map.remove(org_id)
        };
        if let Some(sup) = removed {
            sup.shutdown().await;
        }
    }

    fn build_acp_config(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
        cfg: &StoredProviderConfigJson,
    ) -> Result<AcpHarnessConfig, OwnerError> {
        let binary = self.effective_binary(runtime_kind, cfg);
        let args = self.effective_args(runtime_kind, cfg);
        let inherit_user_home = self.effective_inherit_user_home(cfg);
        let isolated_home_dir = self.effective_isolated_home(org_id, runtime_kind, cfg)?;

        // NOTE: Do NOT auto-append `--app-data-dir` for Antigravity when isolating via
        // `isolated_home_dir` (`HOME`/`XDG_*`): `agy login --no-browser` / `agy login --status` /
        // `agy logout` do not accept `--app-data-dir` and persist credentials under `$HOME`, so
        // sharing the exact same absolute `isolated_home_dir` keeps login and `agy acp` aligned.
        Ok(AcpHarnessConfig {
            binary,
            args,
            inherit_user_home,
            isolated_home_dir,
            handshake_timeout: DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
            ..AcpHarnessConfig::default()
        })
    }

    fn build_provider_item(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
        record: Option<&RuntimeProviderConfigRecord>,
        chat_runtime: &ChatRuntimeEngine,
    ) -> RuntimeProviderItem {
        let env_configured_desc = chat_runtime
            .configured_provider_for_org(org_id, runtime_kind)
            .map(|p| p.descriptor());

        let decryption_failed = record.is_some_and(|rec| {
            rec.encrypted_secret_blob.is_some()
                && self
                    .decrypt_record_secret(org_id, runtime_kind, Some(rec))
                    .is_err()
        });

        let (mode, cfg, enabled, has_saved_secret, last_verified_at, last_status, last_error) =
            if let Some(rec) = record {
                let parsed =
                    serde_json::from_value::<StoredProviderConfigJson>(rec.config_json.clone())
                        .unwrap_or_default();
                (
                    rec.mode.clone(),
                    parsed,
                    rec.enabled,
                    rec.encrypted_secret_blob.is_some(),
                    rec.last_verified_at,
                    rec.last_status
                        .as_deref()
                        .and_then(RuntimeProviderStatus::from_db_str),
                    rec.last_error.clone(),
                )
            } else if let Some(ref desc) = env_configured_desc {
                let inferred_mode = infer_mode_from_descriptor(runtime_kind, &desc.provider_id);
                (
                    inferred_mode.to_string(),
                    StoredProviderConfigJson::default(),
                    true,
                    inferred_mode == MODE_CLOUD_API,
                    None,
                    Some(RuntimeProviderStatus::Connected),
                    None,
                )
            } else {
                (
                    default_mode_for(runtime_kind).to_string(),
                    StoredProviderConfigJson::default(),
                    true,
                    false,
                    None,
                    None,
                    None,
                )
            };

        let binary = self.effective_binary(runtime_kind, &cfg);
        let binary_found = if mode_uses_local_binary(runtime_kind, &mode) {
            self.cli_transport().binary_exists(&binary)
        } else {
            true
        };

        let (status, effective_error) = if decryption_failed {
            (
                RuntimeProviderStatus::Error,
                Some(
                    "Stored provider credentials could not be decrypted with the current master key. Re-save or clear credentials."
                        .to_string(),
                ),
            )
        } else if !enabled {
            (RuntimeProviderStatus::Unconfigured, last_error)
        } else if mode_uses_local_binary(runtime_kind, &mode) && !binary_found {
            (RuntimeProviderStatus::BinaryMissing, last_error)
        } else if let Some(st) = last_status {
            (st, last_error)
        } else if mode_supports_browser_auth(runtime_kind, &mode) {
            (RuntimeProviderStatus::AuthRequired, last_error)
        } else {
            (RuntimeProviderStatus::Unconfigured, last_error)
        };

        let active_auth_session = self
            .auth_manager
            .get_status(org_id, runtime_kind)
            .filter(|s| s.status.is_active());

        let inherit_user_home = self.effective_inherit_user_home(&cfg);
        let app_data_dir_display = cfg.app_data_dir.clone().or_else(|| {
            if !inherit_user_home && mode_uses_local_binary(runtime_kind, &mode) {
                self.default_isolated_dir(org_id, runtime_kind)
                    .ok()
                    .map(|p| p.display().to_string())
            } else {
                None
            }
        });
        let args = self.effective_args(runtime_kind, &cfg);

        RuntimeProviderItem {
            runtime_kind,
            display_name: display_name_for(runtime_kind).to_string(),
            status,
            mode: mode.clone(),
            available_modes: available_modes_for(runtime_kind)
                .iter()
                .map(|m| (*m).to_string())
                .collect(),
            enabled,
            binary_found,
            has_saved_secret,
            supports_browser_auth: mode_supports_browser_auth(runtime_kind, &mode),
            capabilities: capabilities_for_mode(runtime_kind, &mode),
            binary_path: Some(binary),
            args,
            ws_url: cfg.ws_url,
            api_base_url: cfg.api_base_url.or_else(|| {
                (runtime_kind == RuntimeKind::CursorCloud && mode == MODE_CLOUD_API)
                    .then(|| DEFAULT_CURSOR_CLOUD_API_URL.to_string())
            }),
            app_data_dir: app_data_dir_display,
            inherit_user_home,
            account_hint: cfg.account_hint,
            last_verified_at,
            last_error: effective_error,
            active_auth_session,
        }
    }

    fn effective_binary(
        &self,
        runtime_kind: RuntimeKind,
        cfg: &StoredProviderConfigJson,
    ) -> String {
        if let Some(bin) = cfg
            .binary_path
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return bin.to_string();
        }
        if let Some(env_bin) = self.policy.env_configured_binaries.get(&runtime_kind) {
            return env_bin.clone();
        }
        default_binary_for(runtime_kind).to_string()
    }

    fn effective_args(
        &self,
        runtime_kind: RuntimeKind,
        cfg: &StoredProviderConfigJson,
    ) -> Vec<String> {
        if let Some(ref args) = cfg.args
            && !args.is_empty()
        {
            return args.clone();
        }
        if let Some(env_args) = self.policy.env_configured_args.get(&runtime_kind)
            && !env_args.is_empty()
        {
            return env_args.clone();
        }
        match runtime_kind {
            RuntimeKind::Antigravity => DEFAULT_ACP_ARGS.iter().map(|s| (*s).to_string()).collect(),
            RuntimeKind::CursorCloud => DEFAULT_CURSOR_ACP_ARGS
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            RuntimeKind::Codex => vec!["app-server".to_string()],
        }
    }

    fn effective_inherit_user_home(&self, cfg: &StoredProviderConfigJson) -> bool {
        // Default to `false` across ALL runtimes so multi-org tenants never share host `$HOME`.
        cfg.inherit_user_home.unwrap_or(false)
    }

    fn default_isolated_dir(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
    ) -> Result<PathBuf, OwnerError> {
        validate_org_id_path_segment(org_id)?;
        Ok(self
            .data_dir
            .join("providers")
            .join(org_id.as_str())
            .join(runtime_kind_to_str(runtime_kind)))
    }

    fn effective_isolated_home(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
        cfg: &StoredProviderConfigJson,
    ) -> Result<Option<PathBuf>, OwnerError> {
        if self.effective_inherit_user_home(cfg) {
            return Ok(None);
        }
        let base_dir = self.default_isolated_dir(org_id, runtime_kind)?;
        if let Some(ref custom) = cfg.app_data_dir {
            let confined = validate_confined_app_data_dir(&self.data_dir, &base_dir, custom)?;
            return Ok(Some(confined));
        }
        Ok(Some(base_dir))
    }

    fn decrypt_record_secret(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
        record: Option<&RuntimeProviderConfigRecord>,
    ) -> Result<Option<SecretToken>, CryptoError> {
        let Some(rec) = record else {
            return Ok(None);
        };
        let (Some(ct), Some(nonce)) = (
            rec.encrypted_secret_blob.as_deref(),
            rec.secret_nonce.as_deref(),
        ) else {
            return Ok(None);
        };
        let aad = secret_aad(org_id, runtime_kind);
        self.cipher.decrypt_token(&aad, ct, nonce).map(Some)
    }

    fn validate_persisted_policy(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
        cfg: &StoredProviderConfigJson,
    ) -> Result<(), OwnerError> {
        if let Some(ref bin) = cfg.binary_path {
            let trimmed = bin.trim();
            if !trimmed.is_empty() {
                self.validate_binary_path(runtime_kind, trimmed)?;
            }
        }
        if let Some(ref args) = cfg.args
            && !args.is_empty()
            && !self.policy.allow_custom_binaries
        {
            return Err(OwnerError::BadRequest(
                "persisted custom provider arguments are disabled by server policy",
            ));
        }
        if cfg.inherit_user_home == Some(true) && !self.policy.allow_inherit_user_home {
            return Err(OwnerError::BadRequest(
                "persisted inherit_user_home setting is disabled by server policy",
            ));
        }
        if let Some(ref dir) = cfg.app_data_dir {
            let trimmed = dir.trim();
            if !trimmed.is_empty() {
                let base_dir = self.default_isolated_dir(org_id, runtime_kind)?;
                let _ = validate_confined_app_data_dir(&self.data_dir, &base_dir, trimmed)?;
            }
        }
        Ok(())
    }

    fn validate_binary_path(
        &self,
        runtime_kind: RuntimeKind,
        trimmed: &str,
    ) -> Result<(), OwnerError> {
        if !self.policy.allow_custom_binaries
            && self
                .policy
                .env_configured_binaries
                .get(&runtime_kind)
                .is_some_and(|env_bin| env_bin == trimmed)
        {
            if trimmed.len() > 512 || trimmed.bytes().any(|b| b.is_ascii_control()) {
                return Err(OwnerError::BadRequest("invalid binary_path"));
            }
            if Path::new(trimmed)
                .components()
                .any(|c| matches!(c, Component::ParentDir))
            {
                return Err(OwnerError::BadRequest(
                    "binary_path must not contain parent directory traversal",
                ));
            }
            return Ok(());
        }
        validate_official_binary_path(runtime_kind, trimmed, self.policy.allow_custom_binaries)
            .map_err(OwnerError::BadRequest)
    }

    async fn validate_api_base_url(
        &self,
        raw: &str,
        require_dns_resolution: bool,
    ) -> Result<Vec<SocketAddr>, OwnerError> {
        validate_cursor_api_base_url_for_policy(
            raw,
            self.policy.allow_insecure_local_urls,
            &self.policy.allowed_cursor_api_hosts,
            require_dns_resolution,
        )
        .await
    }

    async fn validate_ws_url(
        &self,
        raw: &str,
        require_dns_resolution: bool,
    ) -> Result<Vec<SocketAddr>, OwnerError> {
        let managed_ports = self.active_managed_codex_ports();
        validate_codex_ws_url_for_policy(
            raw,
            self.policy.allow_local_external_ws,
            &self.policy.allowed_codex_ws_hosts,
            &managed_ports,
            require_dns_resolution,
        )
        .await
    }
}

/// Validates a harness `binary_path` against the official executable allowlist, parent-directory
/// traversal rules, host `PATH` residency, and canonical symlink basename checks.
///
/// Reused by `ProviderSetupService`, `HostService` (Local Host), and `dispatch-host`.
pub fn validate_official_binary_path(
    runtime_kind: RuntimeKind,
    trimmed: &str,
    allow_custom_binaries: bool,
) -> Result<(), &'static str> {
    if trimmed.is_empty() || trimmed.len() > 512 || trimmed.bytes().any(|b| b.is_ascii_control()) {
        return Err("invalid binary_path");
    }
    let path = Path::new(trimmed);
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err("binary_path must not contain parent directory traversal");
    }
    if allow_custom_binaries {
        return Ok(());
    }
    let allowed_names = allowed_binary_names_for(runtime_kind);
    let Some(file_name) = path.file_name().and_then(|n| n.to_str()) else {
        return Err("invalid binary_path");
    };
    if !allowed_names.contains(&file_name) {
        return Err("binary_path is not an allowlisted executable for this runtime provider");
    }
    let is_bare = path.components().count() == 1
        && matches!(path.components().next(), Some(Component::Normal(_)));
    if !is_bare {
        if !path.is_absolute() {
            return Err(
                "binary_path must be an allowlisted executable name or a PATH-resident executable",
            );
        }
        let Some(parent) = path.parent() else {
            return Err("invalid binary_path");
        };
        if !is_dir_on_server_path(parent) {
            return Err("binary_path absolute paths must reside in a directory on PATH");
        }
    }
    let resolved_target: Option<PathBuf> = if is_bare {
        resolve_bare_binary_on_path(file_name)
    } else if std::fs::symlink_metadata(path).is_ok() {
        Some(path.to_path_buf())
    } else {
        None
    };
    if let Some(target) = resolved_target {
        let Ok(canonical) = std::fs::canonicalize(&target) else {
            return Err("binary_path could not be resolved safely");
        };
        let Some(canon_name) = canonical.file_name().and_then(|n| n.to_str()) else {
            return Err("binary_path could not be resolved safely");
        };
        let allowed_canonical = allowed_canonical_binary_names_for(runtime_kind);
        if !allowed_canonical.contains(&canon_name) {
            return Err("binary_path resolves to a non-allowlisted executable");
        }
    }
    Ok(())
}

/// Validates a remote-host `binary_path` saved on `dispatch-server`: when `allow_custom_binaries`
/// is `false`, restricts to bare allowlisted executable names (no path separators) so remote
/// filesystem paths are never accepted from the control plane.
pub fn validate_remote_binary_path(
    runtime_kind: RuntimeKind,
    trimmed: &str,
    allow_custom_binaries: bool,
) -> Result<(), &'static str> {
    if trimmed.is_empty() || trimmed.len() > 512 || trimmed.bytes().any(|b| b.is_ascii_control()) {
        return Err("invalid binary_path");
    }
    let path = Path::new(trimmed);
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err("binary_path must not contain parent directory traversal");
    }
    if allow_custom_binaries {
        return Ok(());
    }
    let is_bare = path.components().count() == 1
        && matches!(path.components().next(), Some(Component::Normal(_)))
        && !trimmed.contains('/')
        && !trimmed.contains('\\');
    if !is_bare {
        return Err("remote host binary_path must be a bare allowlisted executable name");
    }
    let allowed_names = allowed_binary_names_for(runtime_kind);
    if !allowed_names.contains(&trimmed) {
        return Err("binary_path is not an allowlisted executable for this runtime provider");
    }
    Ok(())
}

pub(crate) async fn validate_cursor_api_base_url_for_policy(
    raw: &str,
    allow_insecure_local_urls: bool,
    allowed_cursor_api_hosts: &[String],
    require_dns_resolution: bool,
) -> Result<Vec<SocketAddr>, OwnerError> {
    // Always run clean endpoint validation first so `?query`, `:0`, backslashes, credentials,
    // fragments, and control chars are rejected consistently in BOTH strict and local modes.
    let parsed = validate_http_endpoint_url("api_base_url", raw).map_err(|_| {
        OwnerError::BadRequest(
            "invalid api_base_url (must be a clean https:// URL without query, fragment, credentials, or port 0)",
        )
    })?;
    let Some(host_str) = parsed.host_str() else {
        return Err(OwnerError::BadRequest("api_base_url must include a host"));
    };
    let host_lower = host_str.trim_end_matches('.').to_ascii_lowercase();

    if !allow_insecure_local_urls {
        if parsed.scheme() != "https" {
            return Err(OwnerError::BadRequest("api_base_url must use https://"));
        }
        if is_local_domain_name(&host_lower) {
            return Err(OwnerError::BadRequest(
                "api_base_url must not target local or internal hostnames",
            ));
        }
        let host_allowed = host_lower == "api.cursor.com"
            || host_lower.ends_with(".cursor.com")
            || allowed_cursor_api_hosts
                .iter()
                .any(|allowed| allowed == &host_lower);
        if !host_allowed {
            return Err(OwnerError::BadRequest(
                "api_base_url host is not in the Cursor Cloud API allowlist",
            ));
        }
    }

    let port = parsed
        .port_or_known_default()
        .ok_or(OwnerError::BadRequest(
            "api_base_url has an unsupported scheme",
        ))?;

    let validated_addrs = match parsed.host() {
        Some(Host::Ipv4(v4)) => {
            check_api_ip(IpAddr::V4(v4), allow_insecure_local_urls)?;
            vec![SocketAddr::new(IpAddr::V4(v4), port)]
        }
        Some(Host::Ipv6(v6)) => {
            check_api_ip(IpAddr::V6(v6), allow_insecure_local_urls)?;
            vec![SocketAddr::new(IpAddr::V6(v6), port)]
        }
        Some(Host::Domain(domain)) => match tokio::net::lookup_host((domain, port)).await {
            Ok(addrs) => {
                let mut collected = Vec::new();
                for addr in addrs {
                    check_api_ip(addr.ip(), allow_insecure_local_urls)?;
                    collected.push(addr);
                }
                if require_dns_resolution && collected.is_empty() {
                    return Err(OwnerError::BadRequest(
                        "api_base_url host did not resolve to any IP address",
                    ));
                }
                collected
            }
            Err(_) if require_dns_resolution => {
                return Err(OwnerError::BadRequest(
                    "api_base_url host failed DNS resolution",
                ));
            }
            Err(_) => Vec::new(),
        },
        None => return Err(OwnerError::BadRequest("api_base_url must include a host")),
    };

    Ok(validated_addrs)
}

pub(crate) async fn validate_codex_ws_url_for_policy(
    raw: &str,
    allow_local_external_ws: bool,
    allowed_codex_ws_hosts: &[String],
    managed_ports: &[u16],
    require_dns_resolution: bool,
) -> Result<Vec<SocketAddr>, OwnerError> {
    let parsed = validate_ws_endpoint_url("ws_url", raw)
        .map_err(|_| OwnerError::BadRequest("invalid ws_url (must be wss:// or loopback ws://)"))?;
    let Some(host_str) = parsed.host_str() else {
        return Err(OwnerError::BadRequest("ws_url must include a host"));
    };
    let host_lower = host_str.trim_end_matches('.').to_ascii_lowercase();
    let port = parsed
        .port_or_known_default()
        .ok_or(OwnerError::BadRequest("ws_url has an unsupported scheme"))?;

    if !allow_local_external_ws && is_local_domain_name(&host_lower) {
        return Err(OwnerError::BadRequest(
            "local or loopback external_ws URLs are disabled by server policy",
        ));
    }

    if host_lower == "localhost" && managed_ports.contains(&port) {
        return Err(OwnerError::BadRequest(
            "external_ws URL cannot target an active Dispatch-managed local Codex port",
        ));
    }

    let host_allowlisted = allowed_codex_ws_hosts
        .iter()
        .any(|allowed| allowed == &host_lower);

    let validated_addrs = match parsed.host() {
        Some(Host::Ipv4(v4)) => {
            check_ws_ip(IpAddr::V4(v4), port, allow_local_external_ws, managed_ports)?;
            vec![SocketAddr::new(IpAddr::V4(v4), port)]
        }
        Some(Host::Ipv6(v6)) => {
            check_ws_ip(IpAddr::V6(v6), port, allow_local_external_ws, managed_ports)?;
            vec![SocketAddr::new(IpAddr::V6(v6), port)]
        }
        Some(Host::Domain(domain)) => match tokio::net::lookup_host((domain, port)).await {
            Ok(addrs) => {
                let mut collected = Vec::new();
                for addr in addrs {
                    check_ws_ip(addr.ip(), port, allow_local_external_ws, managed_ports)?;
                    collected.push(addr);
                }
                if collected.is_empty() && (require_dns_resolution || !host_allowlisted) {
                    return Err(OwnerError::BadRequest(
                        "ws_url host did not resolve to any IP address",
                    ));
                }
                collected
            }
            Err(_) => {
                // Fail closed on NXDOMAIN / DNS lookup failure unless explicitly allowlisted
                // via DISPATCH_ALLOWED_CODEX_WS_HOSTS during non-probing config save.
                if require_dns_resolution || !host_allowlisted {
                    return Err(OwnerError::BadRequest("ws_url host failed DNS resolution"));
                }
                Vec::new()
            }
        },
        None => return Err(OwnerError::BadRequest("ws_url must include a host")),
    };

    Ok(validated_addrs)
}

fn unconfigured_provider_for(kind: RuntimeKind) -> Arc<dyn HarnessProvider> {
    match kind {
        RuntimeKind::Codex => Arc::new(CodexChatProvider::unconfigured()),
        RuntimeKind::Antigravity => Arc::new(AntigravityChatProvider::unconfigured()),
        RuntimeKind::CursorCloud => Arc::new(CursorCloudChatProvider::unconfigured()),
    }
}

fn infer_mode_from_descriptor(runtime_kind: RuntimeKind, provider_id: &str) -> &'static str {
    match (runtime_kind, provider_id) {
        (RuntimeKind::Codex, "codex-app-server") => MODE_EXTERNAL_WS,
        (RuntimeKind::Codex, _) => MODE_MANAGED_LOCAL,
        (RuntimeKind::CursorCloud, "cursor-cloud-agents") => MODE_CLOUD_API,
        (RuntimeKind::CursorCloud, _) => MODE_LOCAL_ACP,
        (RuntimeKind::Antigravity, _) => MODE_LOCAL_ACP,
    }
}

fn validate_org_id_path_segment(org_id: &OrgId) -> Result<(), OwnerError> {
    let raw = org_id.as_str();
    if raw.is_empty()
        || raw.contains('/')
        || raw.contains('\\')
        || raw.contains("..")
        || raw.starts_with('-')
        || raw.bytes().any(|b| b.is_ascii_control())
    {
        return Err(OwnerError::BadRequest(
            "invalid organization identifier for isolated provider storage",
        ));
    }
    Ok(())
}

/// Canonicalizes `path` by resolving the longest existing ancestor on disk and appending the
/// remaining normal path segments.
///
/// Mirrors [`ensure_persistent_restricted_dir_under`]:
/// - Allows live directory symlinks strictly *above* `confined_base` (e.g. macOS `/tmp -> /private/tmp`,
///   `/var -> /private/var`, or symlinked data mounts).
/// - Rejects dangling symlinks anywhere along the path and rejects any symlink at or beneath
///   `confined_base` (and rejects `path` itself being a symlink when `confined_base` is `None`).
fn canonicalize_with_nonexistent_tail(
    path: &Path,
    confined_base: Option<(&Path, &Path)>,
) -> Result<PathBuf, OwnerError> {
    let mut existing = path.to_path_buf();
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    loop {
        match std::fs::symlink_metadata(&existing) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    // Reject dangling symlinks and non-directory symlinks unconditionally.
                    let Ok(target_meta) = std::fs::metadata(&existing) else {
                        return Err(OwnerError::BadRequest(
                            "app_data_dir must not contain symbolic links",
                        ));
                    };
                    if !target_meta.is_dir() || tail.is_empty() {
                        return Err(OwnerError::BadRequest(
                            "app_data_dir must not contain symbolic links",
                        ));
                    }
                    // Only permit live directory symlinks strictly *above* the confined base
                    // directory (OS/mount ancestors), never at or inside `confined_base`.
                    if let Some((raw_base, canon_base)) = confined_base {
                        if existing.starts_with(raw_base) || existing.starts_with(canon_base) {
                            return Err(OwnerError::BadRequest(
                                "app_data_dir must not contain symbolic links",
                            ));
                        }
                        let Ok(canon_existing) = std::fs::canonicalize(&existing) else {
                            return Err(OwnerError::BadRequest(
                                "app_data_dir must not contain symbolic links",
                            ));
                        };
                        if !canon_base.starts_with(&canon_existing) || canon_existing == canon_base
                        {
                            return Err(OwnerError::BadRequest(
                                "app_data_dir must not contain symbolic links",
                            ));
                        }
                    }
                }
                break;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let Some(name) = existing.file_name() else {
                    return Err(OwnerError::BadRequest("app_data_dir could not be resolved"));
                };
                tail.push(name.to_os_string());
                let Some(parent) = existing.parent() else {
                    return Err(OwnerError::BadRequest("app_data_dir could not be resolved"));
                };
                existing = parent.to_path_buf();
            }
            Err(_) => {
                return Err(OwnerError::BadRequest("app_data_dir could not be resolved"));
            }
        }
    }
    let mut resolved = std::fs::canonicalize(&existing)
        .map_err(|_| OwnerError::BadRequest("app_data_dir could not be resolved"))?;
    for seg in tail.into_iter().rev() {
        resolved.push(seg);
    }
    Ok(resolved)
}

fn validate_confined_app_data_dir(
    data_dir: &Path,
    base_dir: &Path,
    raw: &str,
) -> Result<PathBuf, OwnerError> {
    if raw.is_empty()
        || raw.len() > 512
        || raw.starts_with('-')
        || raw.bytes().any(|b| b.is_ascii_control())
    {
        return Err(OwnerError::BadRequest("invalid app_data_dir"));
    }
    let candidate = PathBuf::from(raw);
    if !candidate.is_absolute()
        || candidate
            .components()
            .any(|c| matches!(c, Component::ParentDir))
    {
        return Err(OwnerError::BadRequest(
            "app_data_dir must be an absolute path inside the organization's isolated provider directory",
        ));
    }
    // Resolve `data_dir` allowing live OS/mount symlink ancestors strictly above `data_dir`, then
    // reject any symlink from `data_dir` itself all the way down through `providers/<org>/<runtime>`
    // to `candidate`.
    let canon_data_dir = canonicalize_with_nonexistent_tail(data_dir, None)?;
    let canon_base =
        canonicalize_with_nonexistent_tail(base_dir, Some((data_dir, &canon_data_dir)))?;
    let canon_candidate =
        canonicalize_with_nonexistent_tail(&candidate, Some((data_dir, &canon_data_dir)))?;
    if !canon_base.starts_with(&canon_data_dir) || !canon_candidate.starts_with(&canon_base) {
        return Err(OwnerError::BadRequest(
            "app_data_dir must reside strictly inside the organization's isolated provider directory",
        ));
    }
    // Walk both `base_dir` and `candidate` component-by-component: once we reach `data_dir` /
    // `canon_data_dir`, reject any symlink at `data_dir`, `providers`, `<org_id>`, `<runtime>`, or
    // any intermediate/leaf component beneath them (even if the symlink target lies inside
    // `canon_base`, and even if `candidate` entered via an OS/mount symlink ancestor strictly
    // above `data_dir`).
    for target in [base_dir, candidate.as_path()] {
        let mut walk = PathBuf::new();
        let mut inside_root = false;
        for comp in target.components() {
            walk.push(comp.as_os_str());
            if inside_root {
                if let Ok(meta) = std::fs::symlink_metadata(&walk)
                    && meta.file_type().is_symlink()
                {
                    return Err(OwnerError::BadRequest(
                        "app_data_dir must not contain symbolic links",
                    ));
                }
            } else if walk == data_dir
                || walk == canon_data_dir
                || std::fs::canonicalize(&walk)
                    .ok()
                    .is_some_and(|canon_w| canon_w.starts_with(&canon_data_dir))
            {
                if let Ok(meta) = std::fs::symlink_metadata(&walk)
                    && meta.file_type().is_symlink()
                {
                    return Err(OwnerError::BadRequest(
                        "app_data_dir must not contain symbolic links",
                    ));
                }
                inside_root = true;
            }
        }
    }
    Ok(canon_candidate)
}

fn is_executable_file_path(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn resolve_bare_binary_on_path(name: &str) -> Option<PathBuf> {
    let path_env = std::env::var_os("PATH")?;
    resolve_bare_binary_in_path_list(name, &path_env)
}

fn resolve_bare_binary_in_path_list(name: &str, path_env: &std::ffi::OsStr) -> Option<PathBuf> {
    for dir in std::env::split_paths(path_env) {
        if dir.as_os_str().is_empty() || !dir.is_absolute() {
            continue;
        }
        let candidate = dir.join(name);
        if is_executable_file_path(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn allowed_binary_names_for(runtime_kind: RuntimeKind) -> &'static [&'static str] {
    match runtime_kind {
        RuntimeKind::Codex => &["codex"],
        RuntimeKind::Antigravity => &["agy"],
        RuntimeKind::CursorCloud => &["cursor-agent", "agent"],
    }
}

fn allowed_canonical_binary_names_for(runtime_kind: RuntimeKind) -> &'static [&'static str] {
    match runtime_kind {
        RuntimeKind::Codex => &["codex", "codex.js"],
        RuntimeKind::Antigravity => &["agy"],
        RuntimeKind::CursorCloud => &["cursor-agent", "agent"],
    }
}

fn is_dir_on_server_path(parent: &Path) -> bool {
    let Some(path_env) = std::env::var_os("PATH") else {
        return false;
    };
    let canon_parent = std::fs::canonicalize(parent).ok();
    for dir in std::env::split_paths(&path_env) {
        if dir.as_os_str().is_empty() || !dir.is_absolute() {
            continue;
        }
        if dir == parent {
            return true;
        }
        if let (Some(cp), Ok(cd)) = (&canon_parent, std::fs::canonicalize(&dir))
            && cp == &cd
        {
            return true;
        }
    }
    false
}

fn endpoint_origin(raw: Option<&str>) -> Option<(String, String, u16)> {
    let url = Url::parse(raw?.trim()).ok()?;
    let host = url.host_str()?.trim_end_matches('.').to_ascii_lowercase();
    let port = url.port_or_known_default()?;
    Some((url.scheme().to_ascii_lowercase(), host, port))
}

fn is_local_domain_name(lower_host: &str) -> bool {
    lower_host == "localhost"
        || lower_host.ends_with(".localhost")
        || lower_host.ends_with(".local")
        || lower_host.ends_with(".internal")
}

fn check_api_ip(ip: IpAddr, allow_insecure_local_urls: bool) -> Result<(), OwnerError> {
    if is_forbidden_always_ip(ip) {
        return Err(OwnerError::BadRequest(
            "api_base_url must not resolve to link-local, metadata, or unroutable IP addresses",
        ));
    }
    if !allow_insecure_local_urls && is_local_or_private_ip(ip) {
        return Err(OwnerError::BadRequest(
            "api_base_url must not resolve to loopback or private network addresses",
        ));
    }
    Ok(())
}

fn check_ws_ip(
    ip: IpAddr,
    port: u16,
    allow_local_external_ws: bool,
    managed_ports: &[u16],
) -> Result<(), OwnerError> {
    if is_forbidden_always_ip(ip) {
        return Err(OwnerError::BadRequest(
            "ws_url must not resolve to link-local, metadata, or unroutable IP addresses",
        ));
    }
    if is_loopback_ip(ip) && managed_ports.contains(&port) {
        return Err(OwnerError::BadRequest(
            "external_ws URL cannot target an active Dispatch-managed local Codex port",
        ));
    }
    if !allow_local_external_ws && is_local_or_private_ip(ip) {
        return Err(OwnerError::BadRequest(
            "local or private external_ws URLs are disabled by server policy",
        ));
    }
    Ok(())
}

fn secret_aad(org_id: &OrgId, runtime_kind: RuntimeKind) -> Vec<u8> {
    format!(
        "dispatch:provider-secret:v1:{}:{}",
        org_id.as_str(),
        runtime_kind_to_str(runtime_kind)
    )
    .into_bytes()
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

fn validate_provider_mode(runtime_kind: RuntimeKind, mode: &str) -> Result<(), OwnerError> {
    if available_modes_for(runtime_kind).contains(&mode) {
        Ok(())
    } else {
        Err(OwnerError::BadRequest(
            "unsupported mode for the selected runtime provider",
        ))
    }
}

fn mode_supports_browser_auth(runtime_kind: RuntimeKind, mode: &str) -> bool {
    matches!(
        (runtime_kind, mode),
        (RuntimeKind::Codex, MODE_MANAGED_LOCAL)
            | (RuntimeKind::Antigravity, MODE_LOCAL_ACP)
            | (RuntimeKind::CursorCloud, MODE_LOCAL_ACP)
    )
}

fn mode_uses_local_binary(runtime_kind: RuntimeKind, mode: &str) -> bool {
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

fn sanitize_error(raw: &str, extra_secrets: &[&str]) -> String {
    let mut redactor = Redactor::new();
    for s in extra_secrets {
        redactor.push_extra_secret(*s);
    }
    redactor
        .redact_str(raw.trim())
        .redacted_str()
        .unwrap_or("provider check failed")
        .chars()
        .take(256)
        .collect()
}

async fn probe_codex_ws(
    ws_url: &str,
    validated_addrs: &[SocketAddr],
    auth_token: Option<&SecretToken>,
) -> Result<(), String> {
    let secrets: Vec<&str> = auth_token.iter().map(|t| t.expose()).collect();
    let parsed = validate_ws_endpoint_url("codex.ws_url", ws_url)
        .map_err(|e| sanitize_error(&e.to_string(), &secrets))?;
    let mut req = parsed
        .as_str()
        .into_client_request()
        .map_err(|e| sanitize_error(&e.to_string(), &secrets))?;
    if let Some(tok) = auth_token {
        let mut hdr = HeaderValue::from_str(&format!("Bearer {}", tok.expose()))
            .map_err(|_| "invalid auth token header".to_string())?;
        hdr.set_sensitive(true);
        req.headers_mut().insert(AUTHORIZATION, hdr);
    }
    let ws_cfg = WebSocketConfig::default();
    let mut ws = connect_pinned_ws(req, validated_addrs, ws_cfg, PROBE_WS_TIMEOUT)
        .await
        .map_err(|e| sanitize_error(&format!("Codex WebSocket connect failed: {e}"), &secrets))?;

    let init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "clientInfo": {
                "name": "dispatch-server-probe",
                "version": env!("CARGO_PKG_VERSION"),
            }
        }
    });
    timeout(
        PROBE_WS_TIMEOUT,
        ws.send(Message::Text(init.to_string().into())),
    )
    .await
    .map_err(|_| "Codex WebSocket initialize send timed out".to_string())?
    .map_err(|e| sanitize_error(&e.to_string(), &secrets))?;

    let deadline = tokio::time::Instant::now() + PROBE_WS_TIMEOUT;
    while tokio::time::Instant::now() < deadline {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        match timeout(rem, ws.next()).await {
            Ok(Some(Ok(Message::Text(txt)))) => {
                if let Ok(val) = serde_json::from_str::<Value>(txt.as_str())
                    && val.get("id").and_then(Value::as_u64) == Some(1)
                {
                    if let Some(err) = val.get("error").filter(|v| !v.is_null()) {
                        let _ = ws.close(None).await;
                        return Err(sanitize_error(
                            &format!("Codex initialize error: {err}"),
                            &secrets,
                        ));
                    }
                    let _ = ws.close(None).await;
                    return Ok(());
                }
            }
            Ok(Some(Ok(Message::Ping(p)))) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            Ok(Some(Ok(Message::Close(_)))) | Ok(None) => {
                return Err("Codex WebSocket closed before responding to initialize".to_string());
            }
            Ok(Some(Err(e))) => {
                return Err(sanitize_error(&e.to_string(), &secrets));
            }
            Ok(Some(Ok(_))) => {}
            Err(_) => {
                return Err("Codex WebSocket initialize probe timed out".to_string());
            }
        }
    }
    Err("Codex WebSocket initialize probe timed out".to_string())
}

async fn probe_cursor_cloud_api(
    base_url: &str,
    validated_addrs: &[SocketAddr],
    api_key: &SecretToken,
) -> Result<(), (RuntimeProviderStatus, String)> {
    let secrets = [api_key.expose()];
    let mut url =
        validate_http_endpoint_url("cursor_cloud.api_base_url", base_url).map_err(|e| {
            (
                RuntimeProviderStatus::Error,
                sanitize_error(&e.to_string(), &secrets),
            )
        })?;
    {
        let mut segs = url.path_segments_mut().map_err(|_| {
            (
                RuntimeProviderStatus::Error,
                "invalid Cursor Cloud API base URL".to_string(),
            )
        })?;
        segs.pop_if_empty();
        segs.push("v0");
        segs.push("agents");
    }
    url.set_query(Some("limit=1"));

    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(PROBE_HTTP_TIMEOUT)
        .user_agent(crate::runtime::DEFAULT_RUNTIME_USER_AGENT);
    if let Some(Host::Domain(domain)) = url.host() {
        if validated_addrs.is_empty() {
            return Err((
                RuntimeProviderStatus::Error,
                "Cursor Cloud API host did not resolve to any validated IP address".to_string(),
            ));
        }
        builder = builder.resolve_to_addrs(domain, validated_addrs);
    }
    let client = builder.build().map_err(|e| {
        (
            RuntimeProviderStatus::Error,
            sanitize_error(&format!("failed to construct HTTP client: {e}"), &secrets),
        )
    })?;

    let mut auth_hdr =
        HeaderValue::from_str(&format!("Bearer {}", api_key.expose())).map_err(|_| {
            (
                RuntimeProviderStatus::Error,
                "invalid Cursor API key format".to_string(),
            )
        })?;
    auth_hdr.set_sensitive(true);

    let mut resp = client
        .get(url)
        .header(AUTHORIZATION, auth_hdr)
        .send()
        .await
        .map_err(|e| {
            (
                RuntimeProviderStatus::Error,
                sanitize_error(&format!("Cursor Cloud API request failed: {e}"), &secrets),
            )
        })?;

    let code = resp.status();
    if code.is_success() {
        return Ok(());
    }
    let snippet = read_redacted_error_snippet(&mut resp, &secrets).await;
    if code == http::StatusCode::UNAUTHORIZED || code == http::StatusCode::FORBIDDEN {
        return Err((
            RuntimeProviderStatus::AuthRequired,
            if snippet.is_empty() {
                format!(
                    "Cursor Cloud API rejected credentials (HTTP {}).",
                    code.as_u16()
                )
            } else {
                format!(
                    "Cursor Cloud API rejected credentials (HTTP {}): {snippet}",
                    code.as_u16()
                )
            },
        ));
    }
    Err((
        RuntimeProviderStatus::Error,
        if snippet.is_empty() {
            format!("Cursor Cloud API returned HTTP {}.", code.as_u16())
        } else {
            format!(
                "Cursor Cloud API returned HTTP {}: {snippet}",
                code.as_u16()
            )
        },
    ))
}

fn map_auth_err(err: ProviderAuthError) -> OwnerError {
    match err {
        ProviderAuthError::BinaryNotFound(_) => {
            OwnerError::Conflict("CLI binary is not installed on this host")
        }
        ProviderAuthError::SessionAlreadyActive => {
            OwnerError::Conflict("a sign-in session is already in progress for this provider")
        }
        ProviderAuthError::NoActiveSession => {
            OwnerError::NotFound("no active sign-in session for this provider")
        }
        ProviderAuthError::CodeInputNotSupported => {
            OwnerError::BadRequest("this provider sign-in flow does not accept pasted codes")
        }
        ProviderAuthError::InvalidCode(msg) => OwnerError::BadRequest(msg),
        ProviderAuthError::CommandFailed(_) => {
            OwnerError::ServiceUnavailable("provider sign-in CLI failed")
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt as _;

    #[test]
    fn validate_confined_app_data_dir_rejects_org_dir_symlink_under_data_dir() {
        let root = std::env::temp_dir().join(format!(
            "dispatch-r4-confined-{}",
            generate_public_id("", 8).unwrap()
        ));
        let real_mount = root.join("real_mount");
        let link_mount = root.join("link_mount");
        let outside = root.join("outside_org");
        std::fs::create_dir_all(&real_mount).unwrap();
        std::fs::create_dir_all(outside.join("antigravity")).unwrap();
        std::os::unix::fs::symlink(&real_mount, &link_mount).unwrap();

        let data_dir = link_mount.join("data");
        std::fs::create_dir_all(data_dir.join("providers")).unwrap();
        // Place a symlink at `<data_dir>/providers/<org_id>` pointing outside.
        let evil_org = data_dir.join("providers").join("org_evil");
        std::os::unix::fs::symlink(&outside, &evil_org).unwrap();

        let evil_base = evil_org.join("antigravity");
        let evil_candidate = evil_base.join("profile");
        assert!(
            validate_confined_app_data_dir(
                &data_dir,
                &evil_base,
                &evil_candidate.display().to_string(),
            )
            .is_err(),
            "symlink at <data_dir>/providers/<org_id> must be rejected"
        );

        // Legitimate org under the same symlinked mount strictly above `data_dir` must pass.
        let ok_base = data_dir
            .join("providers")
            .join("org_safe")
            .join("antigravity");
        let ok_candidate = ok_base.join("profile");
        assert!(
            validate_confined_app_data_dir(
                &data_dir,
                &ok_base,
                &ok_candidate.display().to_string()
            )
            .is_ok(),
            "live symlink strictly above data_dir must still be allowed"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn resolve_bare_binary_skips_empty_relative_and_non_executable_path_entries() {
        let root = std::env::temp_dir().join(format!(
            "dispatch-r4-path-{}",
            generate_public_id("", 8).unwrap()
        ));
        let non_exec_dir = root.join("non_exec");
        let exec_dir = root.join("exec_bin");
        std::fs::create_dir_all(&non_exec_dir).unwrap();
        std::fs::create_dir_all(&exec_dir).unwrap();

        let non_exec_file = non_exec_dir.join("codex");
        std::fs::write(&non_exec_file, "#!/bin/sh\necho nope\n").unwrap();
        std::fs::set_permissions(&non_exec_file, std::fs::Permissions::from_mode(0o644)).unwrap();

        let exec_file = exec_dir.join("codex");
        std::fs::write(&exec_file, "#!/bin/sh\necho ok\n").unwrap();
        std::fs::set_permissions(&exec_file, std::fs::Permissions::from_mode(0o755)).unwrap();

        let path_list = std::env::join_paths([
            PathBuf::from(""),
            PathBuf::from("."),
            PathBuf::from("relative/bin"),
            non_exec_dir.clone(),
            exec_dir.clone(),
        ])
        .unwrap();

        let resolved = resolve_bare_binary_in_path_list("codex", &path_list);
        assert_eq!(
            resolved.as_deref(),
            Some(exec_file.as_path()),
            "must skip empty, relative, and non-executable PATH entries"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn capabilities_for_mode_reports_steer_for_acp_and_false_for_legacy_cursor_cloud_api() {
        assert!(capabilities_for_mode(RuntimeKind::Codex, MODE_MANAGED_LOCAL).supports_steer);
        assert!(capabilities_for_mode(RuntimeKind::Codex, MODE_EXTERNAL_WS).supports_steer);
        assert!(capabilities_for_mode(RuntimeKind::Antigravity, MODE_LOCAL_ACP).supports_steer);
        assert!(capabilities_for_mode(RuntimeKind::CursorCloud, MODE_LOCAL_ACP).supports_steer);
        assert!(!capabilities_for_mode(RuntimeKind::CursorCloud, MODE_CLOUD_API).supports_steer);

        assert!(
            capabilities_for_mode(RuntimeKind::Codex, MODE_MANAGED_LOCAL).supports_native_compact
        );
        assert!(
            capabilities_for_mode(RuntimeKind::Codex, MODE_EXTERNAL_WS).supports_native_compact
        );
        assert!(
            !capabilities_for_mode(RuntimeKind::Antigravity, MODE_LOCAL_ACP)
                .supports_native_compact
        );
        assert!(
            !capabilities_for_mode(RuntimeKind::CursorCloud, MODE_LOCAL_ACP)
                .supports_native_compact
        );
        assert!(
            !capabilities_for_mode(RuntimeKind::CursorCloud, MODE_CLOUD_API)
                .supports_native_compact
        );
    }

    #[tokio::test]
    async fn delete_credentials_rejects_stale_concurrent_update_and_surfaces_hot_reload_errors() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        use async_trait::async_trait;
        use tokio::sync::Notify;

        use crate::runtime::{
            ChatProviderError, CliCommandOutput, CliCommandSpec, CliLoginSpec, ManagedCodexProcess,
            ProviderAuthProcess,
        };

        struct GatedLogoutCliTransport {
            gate_next_logout: Arc<AtomicBool>,
            logout_entered: Arc<Notify>,
            logout_release: Arc<Notify>,
        }

        #[async_trait]
        impl ProviderCliTransport for GatedLogoutCliTransport {
            fn binary_exists(&self, _binary: &str) -> bool {
                true
            }

            async fn run_command(
                &self,
                spec: CliCommandSpec,
            ) -> Result<CliCommandOutput, ProviderAuthError> {
                if spec.args.first().map(String::as_str) == Some("logout") {
                    if self.gate_next_logout.swap(false, Ordering::SeqCst) {
                        self.logout_entered.notify_one();
                        self.logout_release.notified().await;
                    }
                    return Ok(CliCommandOutput {
                        exit_code: Some(0),
                        stdout: "Logged out".to_string(),
                        stderr: String::new(),
                    });
                }
                Ok(CliCommandOutput {
                    exit_code: Some(0),
                    stdout: "Logged in as dev@example.com".to_string(),
                    stderr: String::new(),
                })
            }

            async fn spawn_login(
                &self,
                _spec: CliLoginSpec,
            ) -> Result<Box<dyn ProviderAuthProcess>, ProviderAuthError> {
                Err(ProviderAuthError::CommandFailed("unused".to_string()))
            }
        }

        struct MockLiveCodexProcess {
            ws_url: String,
            alive: Arc<AtomicBool>,
            terminations: Arc<AtomicUsize>,
        }

        impl ManagedCodexProcess for MockLiveCodexProcess {
            fn ws_url(&self) -> &str {
                &self.ws_url
            }

            fn is_alive(&self) -> bool {
                self.alive.load(Ordering::SeqCst)
            }

            fn terminate(&self) {
                self.alive.store(false, Ordering::SeqCst);
                self.terminations.fetch_add(1, Ordering::SeqCst);
            }
        }

        struct MockManagedCodexTransport {
            next_port: AtomicUsize,
            spawned: StdMutex<Vec<(Arc<AtomicBool>, Arc<AtomicUsize>)>>,
        }

        impl MockManagedCodexTransport {
            fn new() -> Self {
                Self {
                    next_port: AtomicUsize::new(45_900),
                    spawned: StdMutex::new(Vec::new()),
                }
            }

            fn latest_process(&self) -> (Arc<AtomicBool>, Arc<AtomicUsize>) {
                self.spawned
                    .lock()
                    .unwrap()
                    .last()
                    .cloned()
                    .expect("expected at least one spawned mock codex process")
            }
        }

        #[async_trait]
        impl ManagedCodexTransport for MockManagedCodexTransport {
            async fn spawn(
                &self,
                _config: &ManagedCodexConfig,
            ) -> Result<Box<dyn ManagedCodexProcess>, ChatProviderError> {
                let port = self.next_port.fetch_add(1, Ordering::SeqCst);
                let alive = Arc::new(AtomicBool::new(true));
                let terminations = Arc::new(AtomicUsize::new(0));
                self.spawned
                    .lock()
                    .unwrap()
                    .push((Arc::clone(&alive), Arc::clone(&terminations)));
                Ok(Box::new(MockLiveCodexProcess {
                    ws_url: format!("ws://127.0.0.1:{port}"),
                    alive,
                    terminations,
                }))
            }
        }

        let tmp = tempfile::tempdir().expect("temp data dir");
        let backend = Arc::new(crate::InMemoryOwnerBackend::new());
        let org_id = OrgId::new("org_delete_conflict_test").unwrap();
        backend
            .seed_organization(
                dispatch_core::Organization::new(
                    org_id.clone(),
                    "Delete Conflict Org",
                    "delete-conflict",
                )
                .unwrap(),
            )
            .await
            .expect("seed org");
        let server_cfg = Arc::new(dispatch_core::ServerConfig::from_map(&HashMap::new()).unwrap());
        let owner = OwnerService::new(backend, server_cfg);
        let chat_runtime = ChatRuntimeEngine::from_env_map(&HashMap::new());

        let gate_next_logout = Arc::new(AtomicBool::new(false));
        let logout_entered = Arc::new(Notify::new());
        let logout_release = Arc::new(Notify::new());
        let cli_transport = Arc::new(GatedLogoutCliTransport {
            gate_next_logout: Arc::clone(&gate_next_logout),
            logout_entered: Arc::clone(&logout_entered),
            logout_release: Arc::clone(&logout_release),
        });
        let codex_transport = Arc::new(MockManagedCodexTransport::new());
        let svc = ProviderSetupService::in_memory_default()
            .with_data_dir(tmp.path().to_path_buf())
            .with_allow_insecure_local_urls(true)
            .with_allow_local_external_ws(true)
            .with_codex_transport(Arc::clone(&codex_transport) as Arc<dyn ManagedCodexTransport>)
            .with_auth_manager(Arc::new(ProviderAuthManager::with_transport(
                cli_transport,
                Duration::from_secs(30),
            )));

        // 1) Seed Codex `managed_local`, connect it via `test_provider`, and start its live
        //    `ManagedCodexSupervisor`. A concurrent `POST /test` (which only updates `updated_at`
        //    and `account_hint`) or double-click `delete_credentials` MUST NOT trigger spurious
        //    409 Conflicts.
        let _ = svc
            .update_provider(
                &owner,
                &chat_runtime,
                Some(org_id.as_str()),
                RuntimeKind::Codex,
                UpdateRuntimeProviderRequest {
                    mode: Some(MODE_MANAGED_LOCAL.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("seed managed_local codex");
        let tested = svc
            .test_provider(
                &owner,
                &chat_runtime,
                Some(org_id.as_str()),
                RuntimeKind::Codex,
            )
            .await
            .expect("connect managed_local codex");
        assert_eq!(tested.status, RuntimeProviderStatus::Connected);

        gate_next_logout.store(true, Ordering::SeqCst);
        let svc_del_test = svc.clone();
        let owner_del_test = owner.clone();
        let runtime_del_test = chat_runtime.clone();
        let org_del_test = org_id.as_str().to_string();
        let del_during_test = tokio::spawn(async move {
            svc_del_test
                .delete_credentials(
                    &owner_del_test,
                    &runtime_del_test,
                    Some(&org_del_test),
                    RuntimeKind::Codex,
                )
                .await
        });
        logout_entered.notified().await;

        // Run a concurrent status probe updating `updated_at` / `account_hint` while delete is
        // in flight, then also run a double-click delete. Neither may cause a spurious 409.
        let _ = svc
            .test_provider(
                &owner,
                &chat_runtime,
                Some(org_id.as_str()),
                RuntimeKind::Codex,
            )
            .await
            .expect("concurrent test_provider succeeds");
        let _ = svc
            .delete_credentials(
                &owner,
                &chat_runtime,
                Some(org_id.as_str()),
                RuntimeKind::Codex,
            )
            .await
            .expect("double-click delete_credentials succeeds");
        logout_release.notify_one();
        let first_del = del_during_test.await.unwrap().expect(
            "delete_credentials must NOT return spurious Conflict after POST /test or double-click",
        );
        assert_eq!(first_del.status, RuntimeProviderStatus::AuthRequired);

        // 2) True structural conflict with a live `ManagedCodexSupervisor`: start delete on the
        //    default isolated directory, concurrently move Codex `managed_local` to a fresh
        //    `app_data_dir` and start its live `ManagedCodexSupervisor`. The stale delete MUST
        //    return `Conflict` AND leave the live supervisor running untouched!
        let _ = svc
            .test_provider(
                &owner,
                &chat_runtime,
                Some(org_id.as_str()),
                RuntimeKind::Codex,
            )
            .await
            .expect("re-connect managed_local codex");

        gate_next_logout.store(true, Ordering::SeqCst);
        let svc_del_sup = svc.clone();
        let owner_del_sup = owner.clone();
        let runtime_del_sup = chat_runtime.clone();
        let org_del_sup = org_id.as_str().to_string();
        let del_sup_task = tokio::spawn(async move {
            svc_del_sup
                .delete_credentials(
                    &owner_del_sup,
                    &runtime_del_sup,
                    Some(&org_del_sup),
                    RuntimeKind::Codex,
                )
                .await
        });
        logout_entered.notified().await;

        let new_app_dir = svc
            .default_isolated_dir(&org_id, RuntimeKind::Codex)
            .unwrap()
            .join("isolated-v2");
        let _ = svc
            .update_provider(
                &owner,
                &chat_runtime,
                Some(org_id.as_str()),
                RuntimeKind::Codex,
                UpdateRuntimeProviderRequest {
                    mode: Some(MODE_MANAGED_LOCAL.to_string()),
                    app_data_dir: Some(new_app_dir.display().to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("concurrent update to new isolated dir succeeds");
        let reconnected = svc
            .test_provider(
                &owner,
                &chat_runtime,
                Some(org_id.as_str()),
                RuntimeKind::Codex,
            )
            .await
            .expect("connect new managed_local supervisor");
        assert_eq!(reconnected.status, RuntimeProviderStatus::Connected);

        let live_sup = svc
            .managed_codex
            .lock()
            .unwrap()
            .get(&org_id)
            .cloned()
            .expect("live ManagedCodexSupervisor must be registered");
        let _ = live_sup
            .ensure_provider()
            .await
            .expect("start mock live codex process");
        let (proc_alive, proc_terminations) = codex_transport.latest_process();
        assert!(proc_alive.load(Ordering::SeqCst));
        assert_eq!(proc_terminations.load(Ordering::SeqCst), 0);

        logout_release.notify_one();
        let sup_conflict = del_sup_task
            .await
            .unwrap()
            .expect_err("stale delete_credentials must abort with Conflict");
        assert!(
            matches!(sup_conflict, OwnerError::Conflict(_)),
            "expected OwnerError::Conflict on concurrent dir update, got: {sup_conflict:?}"
        );
        assert!(
            svc.managed_codex.lock().unwrap().contains_key(&org_id),
            "stale Conflict delete must NOT remove live ManagedCodexSupervisor"
        );
        assert!(
            proc_alive.load(Ordering::SeqCst),
            "stale Conflict delete must leave live ManagedCodexSupervisor process running"
        );
        assert_eq!(
            proc_terminations.load(Ordering::SeqCst),
            0,
            "stale Conflict delete must NOT terminate live ManagedCodexSupervisor"
        );

        // 3) True structural conflict switching `managed_local` -> `external_ws` with a fresh
        //    secret: stale delete MUST return `Conflict` and preserve the saved secret.
        gate_next_logout.store(true, Ordering::SeqCst);
        let svc_del = svc.clone();
        let owner_del = owner.clone();
        let runtime_del = chat_runtime.clone();
        let org_del = org_id.as_str().to_string();
        let del_task = tokio::spawn(async move {
            svc_del
                .delete_credentials(&owner_del, &runtime_del, Some(&org_del), RuntimeKind::Codex)
                .await
        });
        logout_entered.notified().await;

        let updated = svc
            .update_provider(
                &owner,
                &chat_runtime,
                Some(org_id.as_str()),
                RuntimeKind::Codex,
                UpdateRuntimeProviderRequest {
                    mode: Some(MODE_EXTERNAL_WS.to_string()),
                    ws_url: Some("ws://127.0.0.1:4555".to_string()),
                    secret: Some("fresh_secret_token".to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("concurrent update succeeds");
        assert!(updated.has_saved_secret);

        logout_release.notify_one();
        let del_err = del_task
            .await
            .unwrap()
            .expect_err("stale delete_credentials must abort with Conflict");
        assert!(
            matches!(del_err, OwnerError::Conflict(_)),
            "expected OwnerError::Conflict on version mismatch, got: {del_err:?}"
        );
        let stored_after = owner
            .backend()
            .get_runtime_provider_config(&org_id, RuntimeKind::Codex)
            .await
            .unwrap()
            .expect("config row preserved");
        assert_eq!(stored_after.mode, MODE_EXTERNAL_WS);
        assert!(
            stored_after.encrypted_secret_blob.is_some(),
            "concurrently saved secret must not be wiped by stale delete"
        );

        // 4) Verify `delete_credentials` surfaces hot-reload failures instead of discarding them.
        *svc.forced_hot_reload_error.lock().unwrap() =
            Some("simulated hot-reload failure".to_string());
        let item = svc
            .delete_credentials(
                &owner,
                &chat_runtime,
                Some(org_id.as_str()),
                RuntimeKind::Codex,
            )
            .await
            .expect("delete_credentials returns provider item with surfaced hot-reload error");
        assert_eq!(item.status, RuntimeProviderStatus::Error);
        assert_eq!(
            item.last_error.as_deref(),
            Some("simulated hot-reload failure")
        );
        let persisted = owner
            .backend()
            .get_runtime_provider_config(&org_id, RuntimeKind::Codex)
            .await
            .unwrap()
            .expect("persisted row present");
        assert_eq!(persisted.last_status.as_deref(), Some("error"));
        assert_eq!(
            persisted.last_error.as_deref(),
            Some("simulated hot-reload failure")
        );
    }

    #[tokio::test]
    async fn delete_credentials_failed_logout_conflict_preserves_connected_status_and_live_supervisor()
     {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        use async_trait::async_trait;
        use tokio::sync::Notify;

        use crate::runtime::{
            ChatProviderError, CliCommandOutput, CliCommandSpec, CliLoginSpec, ManagedCodexProcess,
            ProviderAuthProcess,
        };

        struct GatedFailingLogoutCliTransport {
            gate_next_logout: Arc<AtomicBool>,
            logout_entered: Arc<Notify>,
            logout_release: Arc<Notify>,
        }

        #[async_trait]
        impl ProviderCliTransport for GatedFailingLogoutCliTransport {
            fn binary_exists(&self, _binary: &str) -> bool {
                true
            }

            async fn run_command(
                &self,
                spec: CliCommandSpec,
            ) -> Result<CliCommandOutput, ProviderAuthError> {
                if spec.args.first().map(String::as_str) == Some("logout") {
                    if self.gate_next_logout.swap(false, Ordering::SeqCst) {
                        self.logout_entered.notify_one();
                        self.logout_release.notified().await;
                    }
                    return Ok(CliCommandOutput {
                        exit_code: Some(1),
                        stdout: String::new(),
                        stderr: "keyring unavailable; logout failed".to_string(),
                    });
                }
                Ok(CliCommandOutput {
                    exit_code: Some(0),
                    stdout: "Logged in as dev@example.com".to_string(),
                    stderr: String::new(),
                })
            }

            async fn spawn_login(
                &self,
                _spec: CliLoginSpec,
            ) -> Result<Box<dyn ProviderAuthProcess>, ProviderAuthError> {
                Err(ProviderAuthError::CommandFailed("unused".to_string()))
            }
        }

        struct MockLiveCodexProcess {
            ws_url: String,
            alive: Arc<AtomicBool>,
            terminations: Arc<AtomicUsize>,
        }

        impl ManagedCodexProcess for MockLiveCodexProcess {
            fn ws_url(&self) -> &str {
                &self.ws_url
            }

            fn is_alive(&self) -> bool {
                self.alive.load(Ordering::SeqCst)
            }

            fn terminate(&self) {
                self.alive.store(false, Ordering::SeqCst);
                self.terminations.fetch_add(1, Ordering::SeqCst);
            }
        }

        struct MockManagedCodexTransport {
            next_port: AtomicUsize,
            spawned: StdMutex<Vec<(Arc<AtomicBool>, Arc<AtomicUsize>)>>,
        }

        impl MockManagedCodexTransport {
            fn new() -> Self {
                Self {
                    next_port: AtomicUsize::new(46_100),
                    spawned: StdMutex::new(Vec::new()),
                }
            }

            fn latest_process(&self) -> (Arc<AtomicBool>, Arc<AtomicUsize>) {
                self.spawned
                    .lock()
                    .unwrap()
                    .last()
                    .cloned()
                    .expect("expected at least one spawned mock codex process")
            }
        }

        #[async_trait]
        impl ManagedCodexTransport for MockManagedCodexTransport {
            async fn spawn(
                &self,
                _config: &ManagedCodexConfig,
            ) -> Result<Box<dyn ManagedCodexProcess>, ChatProviderError> {
                let port = self.next_port.fetch_add(1, Ordering::SeqCst);
                let alive = Arc::new(AtomicBool::new(true));
                let terminations = Arc::new(AtomicUsize::new(0));
                self.spawned
                    .lock()
                    .unwrap()
                    .push((Arc::clone(&alive), Arc::clone(&terminations)));
                Ok(Box::new(MockLiveCodexProcess {
                    ws_url: format!("ws://127.0.0.1:{port}"),
                    alive,
                    terminations,
                }))
            }
        }

        let tmp = tempfile::tempdir().expect("temp data dir");
        let backend = Arc::new(crate::InMemoryOwnerBackend::new());
        let org_id = OrgId::new("org_failed_logout_conflict").unwrap();
        backend
            .seed_organization(
                dispatch_core::Organization::new(
                    org_id.clone(),
                    "Failed Logout Conflict Org",
                    "failed-logout-conflict",
                )
                .unwrap(),
            )
            .await
            .expect("seed org");
        let server_cfg = Arc::new(dispatch_core::ServerConfig::from_map(&HashMap::new()).unwrap());
        let owner = OwnerService::new(backend, server_cfg);
        let chat_runtime = ChatRuntimeEngine::from_env_map(&HashMap::new());

        let gate_next_logout = Arc::new(AtomicBool::new(false));
        let logout_entered = Arc::new(Notify::new());
        let logout_release = Arc::new(Notify::new());
        let cli_transport = Arc::new(GatedFailingLogoutCliTransport {
            gate_next_logout: Arc::clone(&gate_next_logout),
            logout_entered: Arc::clone(&logout_entered),
            logout_release: Arc::clone(&logout_release),
        });
        let codex_transport = Arc::new(MockManagedCodexTransport::new());
        let svc = ProviderSetupService::in_memory_default()
            .with_data_dir(tmp.path().to_path_buf())
            .with_allow_insecure_local_urls(true)
            .with_codex_transport(Arc::clone(&codex_transport) as Arc<dyn ManagedCodexTransport>)
            .with_auth_manager(Arc::new(ProviderAuthManager::with_transport(
                cli_transport,
                Duration::from_secs(30),
            )));

        let _ = svc
            .update_provider(
                &owner,
                &chat_runtime,
                Some(org_id.as_str()),
                RuntimeKind::Codex,
                UpdateRuntimeProviderRequest {
                    mode: Some(MODE_MANAGED_LOCAL.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("seed managed_local codex");
        let tested = svc
            .test_provider(
                &owner,
                &chat_runtime,
                Some(org_id.as_str()),
                RuntimeKind::Codex,
            )
            .await
            .expect("connect managed_local codex");
        assert_eq!(tested.status, RuntimeProviderStatus::Connected);

        // Start a delete whose CLI logout will fail (and whose follow-up status probe still shows
        // signed-in credentials), pausing while logout is in flight.
        gate_next_logout.store(true, Ordering::SeqCst);
        let svc_del = svc.clone();
        let owner_del = owner.clone();
        let runtime_del = chat_runtime.clone();
        let org_del = org_id.as_str().to_string();
        let del_task = tokio::spawn(async move {
            svc_del
                .delete_credentials(&owner_del, &runtime_del, Some(&org_del), RuntimeKind::Codex)
                .await
        });
        logout_entered.notified().await;

        // Perform a concurrent structural update targeting the EXACT SAME isolated directory
        // (changing `config_json` by explicitly setting `app_data_dir` to the default isolated
        // dir), then reconnect and start a live `ManagedCodexSupervisor`.
        let same_isolated_dir = svc
            .default_isolated_dir(&org_id, RuntimeKind::Codex)
            .expect("default isolated dir");
        let _ = svc
            .update_provider(
                &owner,
                &chat_runtime,
                Some(org_id.as_str()),
                RuntimeKind::Codex,
                UpdateRuntimeProviderRequest {
                    mode: Some(MODE_MANAGED_LOCAL.to_string()),
                    app_data_dir: Some(same_isolated_dir.display().to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("concurrent structural update targeting same isolated dir succeeds");
        let reconnected = svc
            .test_provider(
                &owner,
                &chat_runtime,
                Some(org_id.as_str()),
                RuntimeKind::Codex,
            )
            .await
            .expect("reconnect updated provider");
        assert_eq!(reconnected.status, RuntimeProviderStatus::Connected);
        assert_eq!(
            reconnected.account_hint.as_deref(),
            Some("Logged in as dev@example.com")
        );

        let live_sup = svc
            .managed_codex
            .lock()
            .unwrap()
            .get(&org_id)
            .cloned()
            .expect("live ManagedCodexSupervisor must be registered");
        let _ = live_sup
            .ensure_provider()
            .await
            .expect("start live mock codex process");
        let (proc_alive, proc_terminations) = codex_transport.latest_process();
        assert!(proc_alive.load(Ordering::SeqCst));
        assert_eq!(proc_terminations.load(Ordering::SeqCst), 0);
        let delete_epoch_before = svc.delete_epoch(&org_id, RuntimeKind::Codex);

        // Release the failed logout: delete MUST return Conflict WITHOUT clobbering status,
        // clearing `account_hint`, bumping `delete_epoch`, or shutting down the live supervisor.
        logout_release.notify_one();
        let err = del_task
            .await
            .unwrap()
            .expect_err("stale delete_credentials must return Conflict");
        assert!(
            matches!(err, OwnerError::Conflict(_)),
            "expected OwnerError::Conflict on failed logout race, got: {err:?}"
        );

        let persisted = owner
            .backend()
            .get_runtime_provider_config(&org_id, RuntimeKind::Codex)
            .await
            .unwrap()
            .expect("provider config row preserved");
        assert_eq!(
            persisted.last_status.as_deref(),
            Some(RuntimeProviderStatus::Connected.as_str()),
            "failed logout conflict must NOT overwrite connected status"
        );
        assert_eq!(
            persisted.last_error, None,
            "failed logout conflict must NOT inject logout error onto updated row"
        );
        let stored_cfg: StoredProviderConfigJson =
            serde_json::from_value(persisted.config_json).expect("decode stored config");
        assert_eq!(
            stored_cfg.account_hint.as_deref(),
            Some("Logged in as dev@example.com"),
            "failed logout conflict must NOT clear account_hint"
        );
        assert_eq!(
            svc.delete_epoch(&org_id, RuntimeKind::Codex),
            delete_epoch_before,
            "failed logout conflict must NOT bump delete_epoch"
        );
        assert!(
            svc.managed_codex.lock().unwrap().contains_key(&org_id),
            "failed logout conflict must NOT remove live ManagedCodexSupervisor"
        );
        assert!(
            proc_alive.load(Ordering::SeqCst),
            "failed logout conflict must leave live ManagedCodexSupervisor running"
        );
        assert_eq!(
            proc_terminations.load(Ordering::SeqCst),
            0,
            "failed logout conflict must NOT terminate live ManagedCodexSupervisor"
        );
    }
}
