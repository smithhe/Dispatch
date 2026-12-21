//! Owner-facing runtime provider setup, encrypted credential management, official CLI browser-OAuth
//! flows, connectivity probes, and live [`ChatRuntimeEngine`] hot-reloading.

use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use dispatch_core::{OrgId, RuntimeKind};
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::timeout;
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use utoipa::ToSchema;

use crate::auth::{SecretCipher, SecretToken};
use crate::db::runtime_kind_to_str;
use crate::runtime::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL;
use crate::runtime::{
    AcpChatProvider, AntigravityChatProvider, CodexAdapterConfig, CodexChatProvider,
    CursorCloudAdapterConfig, CursorCloudChatProvider, DEFAULT_CODEX_BINARY,
    DEFAULT_CURSOR_ACP_ARGS, DEFAULT_CURSOR_ACP_BINARY, HarnessProvider, ManagedCodexChatProvider,
    ManagedCodexConfig, ManagedCodexSupervisor, ManagedCodexTransport, OnAuthCompletedCallback,
    ProviderAuthError, ProviderAuthManager, ProviderAuthSessionSnapshot, ProviderCliTransport,
    RuntimeSecret, StdManagedCodexTransport, build_official_login_spec, build_official_logout_spec,
    build_official_status_spec, build_secure_http_client, extract_account_hint,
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
    managed_codex: Arc<StdMutex<HashMap<OrgId, Arc<ManagedCodexSupervisor>>>>,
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
    /// Initializes [`ProviderSetupService`] from process environment variables.
    pub fn from_env() -> Self {
        let env: HashMap<String, String> = std::env::vars().collect();
        Self::from_env_map(&env)
    }

    /// Initializes [`ProviderSetupService`] deterministically from an environment key/value map.
    pub fn from_env_map(env: &HashMap<String, String>) -> Self {
        let data_dir = env
            .get("DISPATCH_DATA_DIR")
            .map(String::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("./.data"));
        let mcp_bin = env
            .get("DISPATCH_MCP_BIN")
            .map(String::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("dispatch-mcp")
            .to_string();
        let env_master_key = env
            .get("DISPATCH_SECRETS_MASTER_KEY")
            .map(String::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let key_path = data_dir.join("provider-secrets.key");
        let cipher = SecretCipher::load_or_generate(env_master_key, Some(&key_path))
            .unwrap_or_else(|_| SecretCipher::from_master_material(b"dispatch-fallback-ephemeral"));
        Self::new(
            cipher,
            Arc::new(ProviderAuthManager::new()),
            Arc::new(StdManagedCodexTransport),
            data_dir,
            mcp_bin,
        )
    }

    /// Initializes an isolated in-memory [`ProviderSetupService`] suitable for tests (using an
    /// ephemeral key and temp-friendly data directory).
    pub fn in_memory_default() -> Self {
        let cipher = SecretCipher::generate_ephemeral()
            .unwrap_or_else(|_| SecretCipher::from_raw_key([0x5a; 32]));
        let data_dir = std::env::temp_dir().join("dispatch-providers-ephemeral");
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
            data_dir,
            mcp_bin,
            managed_codex: Arc::new(StdMutex::new(HashMap::new())),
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

    /// Overrides the Dispatch data directory used for isolated Antigravity state.
    pub fn with_data_dir(mut self, data_dir: PathBuf) -> Self {
        self.data_dir = data_dir;
        self
    }

    /// Returns a reference to the underlying [`ProviderAuthManager`].
    pub fn auth_manager(&self) -> &Arc<ProviderAuthManager> {
        &self.auth_manager
    }

    /// Returns a reference to the [`ProviderCliTransport`].
    pub fn cli_transport(&self) -> &Arc<dyn ProviderCliTransport> {
        self.auth_manager.transport()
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
            if self
                .hot_reload_from_record(&record, chat_runtime)
                .await
                .is_ok()
            {
                count += 1;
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
        let existing = owner
            .backend()
            .get_runtime_provider_config(&org_id, runtime_kind)
            .await?;

        let mode = match req.mode.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(m) => {
                validate_provider_mode(runtime_kind, m)?;
                m.to_string()
            }
            None => existing
                .as_ref()
                .map(|r| r.mode.clone())
                .unwrap_or_else(|| default_mode_for(runtime_kind).to_string()),
        };

        let mut cfg = existing
            .as_ref()
            .and_then(|r| {
                serde_json::from_value::<StoredProviderConfigJson>(r.config_json.clone()).ok()
            })
            .unwrap_or_default();

        if req.clear_binary_path {
            cfg.binary_path = None;
        } else if let Some(bin) = req.binary_path {
            let trimmed = bin.trim();
            if trimmed.is_empty() {
                cfg.binary_path = None;
            } else if trimmed.len() > 512 || trimmed.bytes().any(|b| b.is_ascii_control()) {
                return Err(OwnerError::BadRequest("invalid binary_path"));
            } else {
                cfg.binary_path = Some(trimmed.to_string());
            }
        }

        if let Some(args) = req.args {
            if args.len() > 32
                || args
                    .iter()
                    .any(|a| a.len() > 256 || a.bytes().any(|b| b.is_ascii_control()))
            {
                return Err(OwnerError::BadRequest("invalid provider args"));
            }
            let cleaned: Vec<String> = args
                .into_iter()
                .map(|a| a.trim().to_string())
                .filter(|a| !a.is_empty())
                .collect();
            cfg.args = if cleaned.is_empty() {
                None
            } else {
                Some(cleaned)
            };
        }

        if req.clear_ws_url {
            cfg.ws_url = None;
        } else if let Some(ws_url) = req.ws_url {
            let trimmed = ws_url.trim();
            if trimmed.is_empty() {
                cfg.ws_url = None;
            } else {
                validate_ws_endpoint_url("ws_url", trimmed).map_err(|_| {
                    OwnerError::BadRequest("invalid ws_url (must be wss:// or loopback ws://)")
                })?;
                cfg.ws_url = Some(trimmed.to_string());
            }
        }

        if req.clear_api_base_url {
            cfg.api_base_url = None;
        } else if let Some(api_url) = req.api_base_url {
            let trimmed = api_url.trim();
            if trimmed.is_empty() {
                cfg.api_base_url = None;
            } else {
                validate_http_endpoint_url("api_base_url", trimmed).map_err(|_| {
                    OwnerError::BadRequest(
                        "invalid api_base_url (must be https:// or loopback http://)",
                    )
                })?;
                cfg.api_base_url = Some(trimmed.to_string());
            }
        }

        if req.clear_app_data_dir {
            cfg.app_data_dir = None;
        } else if let Some(dir) = req.app_data_dir {
            let trimmed = dir.trim();
            if trimmed.is_empty() {
                cfg.app_data_dir = None;
            } else if trimmed.len() > 512 || trimmed.bytes().any(|b| b.is_ascii_control()) {
                return Err(OwnerError::BadRequest("invalid app_data_dir"));
            } else {
                cfg.app_data_dir = Some(trimmed.to_string());
            }
        }

        if let Some(inherit) = req.inherit_user_home {
            cfg.inherit_user_home = Some(inherit);
        }

        let enabled = req
            .enabled
            .or_else(|| existing.as_ref().map(|r| r.enabled))
            .unwrap_or(true);

        // Encrypt any new secret with AES-256-GCM bound via AAD to (org_id, runtime_kind).
        let (encrypted_secret_blob, secret_nonce) = if req.clear_secret {
            (None, None)
        } else if let Some(raw_secret) = req.secret {
            let trimmed = raw_secret.trim();
            if trimmed.is_empty() {
                (None, None)
            } else {
                RuntimeSecret::new(trimmed.to_string())
                    .validate_header_safe("secret")
                    .map_err(|_| {
                        OwnerError::BadRequest("secret contains invalid control characters")
                    })?;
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

        // Determine initial status after config update.
        let mode_changed = existing.as_ref().is_some_and(|r| r.mode != mode);
        let now = Utc::now();
        let last_status = if !enabled {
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
        } else if mode_changed {
            None
        } else {
            existing.as_ref().and_then(|r| r.last_status.clone())
        };

        let config_json = serde_json::to_value(&cfg).map_err(|_| OwnerError::Internal)?;
        let record = RuntimeProviderConfigRecord {
            org_id: org_id.clone(),
            runtime_kind,
            mode,
            config_json,
            encrypted_secret_blob,
            secret_nonce,
            enabled,
            last_verified_at: if mode_changed {
                None
            } else {
                existing.as_ref().and_then(|r| r.last_verified_at)
            },
            last_status,
            last_error: None,
            created_at: existing.as_ref().map(|r| r.created_at).unwrap_or(now),
            updated_at: now,
        };

        let saved = owner
            .backend()
            .upsert_runtime_provider_config(&record)
            .await?;
        self.hot_reload_from_record(&saved, chat_runtime).await?;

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
        let binary = self.effective_binary(runtime_kind, &cfg);
        if !self.cli_transport().binary_exists(&binary) {
            return Err(OwnerError::Conflict(
                "CLI binary is not installed on this host",
            ));
        }
        let isolated_home = self.effective_isolated_home(runtime_kind, &cfg);
        let spec = build_official_login_spec(runtime_kind, binary, isolated_home);

        // Register automatic completion callback that refreshes status & hot-reloads the registry.
        let svc = self.clone();
        let owner_clone = owner.clone();
        let runtime_clone = chat_runtime.clone();
        let on_completed: OnAuthCompletedCallback = Arc::new(move |done_org, done_kind| {
            let svc = svc.clone();
            let owner_clone = owner_clone.clone();
            let runtime_clone = runtime_clone.clone();
            Box::pin(async move {
                let _ = svc
                    .on_browser_auth_completed(&owner_clone, &runtime_clone, &done_org, done_kind)
                    .await;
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
    pub async fn cancel_auth(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        runtime_kind: RuntimeKind,
    ) -> Result<ProviderAuthSessionSnapshot, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("organization not found"));
        };
        self.auth_manager
            .cancel(&org_id, runtime_kind)
            .await
            .map_err(map_auth_err)
    }

    /// Runs a fast, non-destructive connectivity/auth probe for `(org_id, runtime_kind)`, persists
    /// `last_verified_at` & `last_status`, hot-reloads `chat_runtime`, and returns updated status.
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
        let existing = owner
            .backend()
            .get_runtime_provider_config(&org_id, runtime_kind)
            .await?;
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
        let decrypted_secret = self.decrypt_record_secret(&org_id, runtime_kind, existing.as_ref());

        let (status, account_hint, last_error) = match (runtime_kind, mode.as_str()) {
            (RuntimeKind::Codex, MODE_EXTERNAL_WS) => {
                if let Some(ref ws_url) = cfg.ws_url {
                    match probe_codex_ws(ws_url, decrypted_secret.as_ref()).await {
                        Ok(()) => (RuntimeProviderStatus::Connected, None, None),
                        Err(err_msg) => (RuntimeProviderStatus::Error, None, Some(err_msg)),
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
                    match probe_cursor_cloud_api(base, api_key).await {
                        Ok(()) => (RuntimeProviderStatus::Connected, None, None),
                        Err((st, msg)) => (st, None, Some(msg)),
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
                    let isolated_home = self.effective_isolated_home(runtime_kind, &cfg);
                    let spec = build_official_status_spec(runtime_kind, binary, isolated_home);
                    match self.cli_transport().run_command(spec).await {
                        Ok(out) => {
                            let is_authed = cli_status_indicates_authenticated(runtime_kind, &out);
                            if is_authed {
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
        };

        if let Some(hint) = account_hint {
            cfg.account_hint = Some(hint);
        } else if status != RuntimeProviderStatus::Connected {
            cfg.account_hint = None;
        }

        let now = Utc::now();
        let config_json = serde_json::to_value(&cfg).map_err(|_| OwnerError::Internal)?;
        let record = RuntimeProviderConfigRecord {
            org_id: org_id.clone(),
            runtime_kind,
            mode,
            config_json,
            encrypted_secret_blob: existing
                .as_ref()
                .and_then(|r| r.encrypted_secret_blob.clone()),
            secret_nonce: existing.as_ref().and_then(|r| r.secret_nonce.clone()),
            enabled,
            last_verified_at: Some(now),
            last_status: Some(status.as_str().to_string()),
            last_error,
            created_at: existing.as_ref().map(|r| r.created_at).unwrap_or(now),
            updated_at: now,
        };
        let saved = owner
            .backend()
            .upsert_runtime_provider_config(&record)
            .await?;
        self.hot_reload_from_record(&saved, chat_runtime).await?;

        Ok(self.build_provider_item(&org_id, runtime_kind, Some(&saved), chat_runtime))
    }

    /// Clears stored encrypted credentials and/or invokes official CLI logout, shuts down any
    /// managed local harness, hot-reloads `chat_runtime`, and returns updated status.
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

        // Cancel any in-progress browser auth session first.
        let _ = self.auth_manager.cancel(&org_id, runtime_kind).await;

        let existing = owner
            .backend()
            .get_runtime_provider_config(&org_id, runtime_kind)
            .await?;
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

        if mode_supports_browser_auth(runtime_kind, &mode) {
            let binary = self.effective_binary(runtime_kind, &cfg);
            if self.cli_transport().binary_exists(&binary) {
                let isolated_home = self.effective_isolated_home(runtime_kind, &cfg);
                let spec = build_official_logout_spec(runtime_kind, binary, isolated_home);
                let _ = self.cli_transport().run_command(spec).await;
            }
        }

        if runtime_kind == RuntimeKind::Codex {
            self.shutdown_managed_codex(&org_id).await;
        }

        cfg.account_hint = None;
        let next_status = if mode_supports_browser_auth(runtime_kind, &mode) {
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
        let record = RuntimeProviderConfigRecord {
            org_id: org_id.clone(),
            runtime_kind,
            mode,
            config_json,
            encrypted_secret_blob: None,
            secret_nonce: None,
            enabled,
            last_verified_at: Some(now),
            last_status: Some(next_status.as_str().to_string()),
            last_error: None,
            created_at: existing.as_ref().map(|r| r.created_at).unwrap_or(now),
            updated_at: now,
        };
        let saved = owner
            .backend()
            .upsert_runtime_provider_config(&record)
            .await?;
        self.hot_reload_from_record(&saved, chat_runtime).await?;

        Ok(self.build_provider_item(&org_id, runtime_kind, Some(&saved), chat_runtime))
    }

    async fn on_browser_auth_completed(
        &self,
        owner: &OwnerService,
        chat_runtime: &ChatRuntimeEngine,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
    ) -> Result<(), OwnerError> {
        let existing = owner
            .backend()
            .get_runtime_provider_config(org_id, runtime_kind)
            .await?;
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

        // Try a quick non-destructive status probe to populate `account_hint` if available.
        let binary = self.effective_binary(runtime_kind, &cfg);
        let isolated_home = self.effective_isolated_home(runtime_kind, &cfg);
        let status_spec = build_official_status_spec(runtime_kind, binary, isolated_home);
        if let Ok(out) = self.cli_transport().run_command(status_spec).await
            && let Some(hint) = extract_account_hint(runtime_kind, &out)
        {
            cfg.account_hint = Some(hint);
        }

        let now = Utc::now();
        let config_json = serde_json::to_value(&cfg).map_err(|_| OwnerError::Internal)?;
        let record = RuntimeProviderConfigRecord {
            org_id: org_id.clone(),
            runtime_kind,
            mode,
            config_json,
            encrypted_secret_blob: existing
                .as_ref()
                .and_then(|r| r.encrypted_secret_blob.clone()),
            secret_nonce: existing.as_ref().and_then(|r| r.secret_nonce.clone()),
            enabled: existing.as_ref().map(|r| r.enabled).unwrap_or(true),
            last_verified_at: Some(now),
            last_status: Some(RuntimeProviderStatus::Connected.as_str().to_string()),
            last_error: None,
            created_at: existing.as_ref().map(|r| r.created_at).unwrap_or(now),
            updated_at: now,
        };
        let saved = owner
            .backend()
            .upsert_runtime_provider_config(&record)
            .await?;
        self.hot_reload_from_record(&saved, chat_runtime).await?;
        Ok(())
    }

    /// Rebuilds the live [`HarnessProvider`] for `(record.org_id, record.runtime_kind)` and
    /// hot-reloads it in [`ChatRuntimeEngine`].
    async fn hot_reload_from_record(
        &self,
        record: &RuntimeProviderConfigRecord,
        chat_runtime: &ChatRuntimeEngine,
    ) -> Result<(), OwnerError> {
        let cfg = serde_json::from_value::<StoredProviderConfigJson>(record.config_json.clone())
            .unwrap_or_default();
        let decrypted =
            self.decrypt_record_secret(&record.org_id, record.runtime_kind, Some(record));
        let is_connected = record.enabled
            && record.last_status.as_deref() == Some(RuntimeProviderStatus::Connected.as_str());

        // Tear down any previous managed Codex supervisor when switching away or disconnecting.
        if record.runtime_kind == RuntimeKind::Codex
            && (!is_connected || record.mode != MODE_MANAGED_LOCAL)
        {
            self.shutdown_managed_codex(&record.org_id).await;
        }

        let provider: Arc<dyn HarnessProvider> = match (record.runtime_kind, record.mode.as_str()) {
            (RuntimeKind::Codex, MODE_MANAGED_LOCAL) => {
                if is_connected {
                    let binary = self.effective_binary(RuntimeKind::Codex, &cfg);
                    let isolated_home = self.effective_isolated_home(RuntimeKind::Codex, &cfg);
                    let sup_cfg = ManagedCodexConfig {
                        binary,
                        isolated_home_dir: isolated_home,
                        mcp_bin: self.mcp_bin.clone(),
                        ..ManagedCodexConfig::default()
                    };
                    let supervisor = Arc::new(ManagedCodexSupervisor::with_transport(
                        sup_cfg,
                        Arc::clone(&self.codex_transport),
                    ));
                    let prev_sup = {
                        let mut map = self.managed_codex.lock().unwrap_or_else(|e| e.into_inner());
                        map.insert(record.org_id.clone(), Arc::clone(&supervisor))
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
                if record.enabled
                    && let Some(ref ws_url) = cfg.ws_url
                {
                    let mut adapter_cfg =
                        CodexAdapterConfig::new(ws_url.clone()).with_mcp_bin(&self.mcp_bin);
                    if let Some(tok) = decrypted {
                        adapter_cfg = adapter_cfg
                            .with_auth_token(RuntimeSecret::new(tok.expose().to_string()));
                    }
                    match CodexChatProvider::new(adapter_cfg) {
                        Ok(p) => Arc::new(p),
                        Err(_) => Arc::new(CodexChatProvider::unconfigured()),
                    }
                } else {
                    Arc::new(CodexChatProvider::unconfigured())
                }
            }
            (RuntimeKind::Antigravity, MODE_LOCAL_ACP) => {
                if is_connected {
                    let acp_cfg = self.build_acp_config(RuntimeKind::Antigravity, &cfg);
                    match AntigravityChatProvider::new(acp_cfg) {
                        Ok(p) => Arc::new(p.with_mcp_bin(&self.mcp_bin)),
                        Err(_) => Arc::new(AntigravityChatProvider::unconfigured()),
                    }
                } else {
                    Arc::new(AntigravityChatProvider::unconfigured())
                }
            }
            (RuntimeKind::CursorCloud, MODE_LOCAL_ACP) => {
                if is_connected {
                    let acp_cfg = self.build_acp_config(RuntimeKind::CursorCloud, &cfg);
                    match AcpChatProvider::cursor_local(acp_cfg) {
                        Ok(p) => Arc::new(p.with_mcp_bin(&self.mcp_bin)),
                        Err(_) => Arc::new(AcpChatProvider::cursor_local_unconfigured()),
                    }
                } else {
                    Arc::new(AcpChatProvider::cursor_local_unconfigured())
                }
            }
            (RuntimeKind::CursorCloud, MODE_CLOUD_API) => {
                if record.enabled
                    && let Some(api_key) = decrypted
                {
                    let base = cfg
                        .api_base_url
                        .as_deref()
                        .unwrap_or(DEFAULT_CURSOR_CLOUD_API_URL);
                    let adapter_cfg = CursorCloudAdapterConfig::new(
                        base,
                        RuntimeSecret::new(api_key.expose().to_string()),
                    );
                    match CursorCloudChatProvider::new(adapter_cfg) {
                        Ok(p) => Arc::new(p),
                        Err(_) => Arc::new(CursorCloudChatProvider::unconfigured()),
                    }
                } else {
                    Arc::new(CursorCloudChatProvider::unconfigured())
                }
            }
            _ => match record.runtime_kind {
                RuntimeKind::Codex => Arc::new(CodexChatProvider::unconfigured()),
                RuntimeKind::Antigravity => Arc::new(AntigravityChatProvider::unconfigured()),
                RuntimeKind::CursorCloud => Arc::new(CursorCloudChatProvider::unconfigured()),
            },
        };

        chat_runtime.set_org_provider(&record.org_id, provider);
        Ok(())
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
        runtime_kind: RuntimeKind,
        cfg: &StoredProviderConfigJson,
    ) -> AcpHarnessConfig {
        let binary = self.effective_binary(runtime_kind, cfg);
        let mut args = self.effective_args(runtime_kind, cfg);
        let inherit_user_home = self.effective_inherit_user_home(runtime_kind, cfg);
        let isolated_home_dir = self.effective_isolated_home(runtime_kind, cfg);

        // Pass `--app-data-dir <dir>` to `agy acp` when explicitly configured and not already in args.
        if runtime_kind == RuntimeKind::Antigravity
            && let Some(ref app_dir) = cfg.app_data_dir
            && !args
                .iter()
                .any(|a| a == "--app-data-dir" || a == "--app_data_dir")
        {
            args.push("--app-data-dir".to_string());
            args.push(app_dir.clone());
        }

        AcpHarnessConfig {
            binary,
            args,
            inherit_user_home,
            isolated_home_dir,
            ..AcpHarnessConfig::default()
        }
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
                let inferred_mode = match (runtime_kind, desc.provider_id.as_str()) {
                    (RuntimeKind::Codex, "codex-app-server") => MODE_EXTERNAL_WS,
                    (RuntimeKind::Codex, _) => MODE_MANAGED_LOCAL,
                    (RuntimeKind::CursorCloud, "cursor-cloud-agents") => MODE_CLOUD_API,
                    (RuntimeKind::CursorCloud, _) => MODE_LOCAL_ACP,
                    (RuntimeKind::Antigravity, _) => MODE_LOCAL_ACP,
                };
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
        let status = if !enabled {
            RuntimeProviderStatus::Unconfigured
        } else if mode_uses_local_binary(runtime_kind, &mode) && !binary_found {
            RuntimeProviderStatus::BinaryMissing
        } else if let Some(st) = last_status {
            st
        } else if mode_supports_browser_auth(runtime_kind, &mode) {
            RuntimeProviderStatus::AuthRequired
        } else {
            RuntimeProviderStatus::Unconfigured
        };

        let active_auth_session = self
            .auth_manager
            .get_status(org_id, runtime_kind)
            .filter(|s| s.status.is_active());

        let inherit_user_home = self.effective_inherit_user_home(runtime_kind, &cfg);
        let app_data_dir_display = cfg.app_data_dir.clone().or_else(|| {
            if runtime_kind == RuntimeKind::Antigravity && !inherit_user_home {
                Some(
                    self.default_isolated_dir(runtime_kind)
                        .display()
                        .to_string(),
                )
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
            last_error,
            active_auth_session,
        }
    }

    fn effective_binary(
        &self,
        runtime_kind: RuntimeKind,
        cfg: &StoredProviderConfigJson,
    ) -> String {
        cfg.binary_path
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| default_binary_for(runtime_kind))
            .to_string()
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
        match runtime_kind {
            RuntimeKind::Antigravity => DEFAULT_ACP_ARGS.iter().map(|s| (*s).to_string()).collect(),
            RuntimeKind::CursorCloud => DEFAULT_CURSOR_ACP_ARGS
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            RuntimeKind::Codex => vec!["app-server".to_string()],
        }
    }

    fn effective_inherit_user_home(
        &self,
        runtime_kind: RuntimeKind,
        cfg: &StoredProviderConfigJson,
    ) -> bool {
        cfg.inherit_user_home.unwrap_or(match runtime_kind {
            // Antigravity defaults to Dispatch-owned isolated directory so it never collides
            // with host IDE/agent harnesses; Codex & Cursor default to host CLI home unless
            // a custom isolated `app_data_dir` is set.
            RuntimeKind::Antigravity => false,
            RuntimeKind::Codex | RuntimeKind::CursorCloud => cfg.app_data_dir.is_none(),
        })
    }

    fn default_isolated_dir(&self, runtime_kind: RuntimeKind) -> PathBuf {
        self.data_dir
            .join("providers")
            .join(runtime_kind_to_str(runtime_kind))
    }

    fn effective_isolated_home(
        &self,
        runtime_kind: RuntimeKind,
        cfg: &StoredProviderConfigJson,
    ) -> Option<PathBuf> {
        if self.effective_inherit_user_home(runtime_kind, cfg) {
            return None;
        }
        if let Some(ref custom) = cfg.app_data_dir {
            return Some(PathBuf::from(custom));
        }
        Some(self.default_isolated_dir(runtime_kind))
    }

    fn decrypt_record_secret(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
        record: Option<&RuntimeProviderConfigRecord>,
    ) -> Option<SecretToken> {
        let rec = record?;
        let (ct, nonce) = (
            rec.encrypted_secret_blob.as_deref()?,
            rec.secret_nonce.as_deref()?,
        );
        let aad = secret_aad(org_id, runtime_kind);
        self.cipher.decrypt_token(&aad, ct, nonce).ok()
    }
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
        },
        (RuntimeKind::Antigravity, _) => RuntimeProviderCapabilities {
            supports_streaming: true,
            supports_session_resume: true,
            supports_mcp: true,
            supports_steer: false,
            supports_interrupt: true,
            supports_worktree_edits: true,
            supports_live_approvals: true,
        },
        (RuntimeKind::CursorCloud, b"cloud_api") => RuntimeProviderCapabilities {
            supports_streaming: false,
            supports_session_resume: true,
            supports_mcp: false,
            supports_steer: false,
            supports_interrupt: true,
            supports_worktree_edits: false,
            supports_live_approvals: false,
        },
        (RuntimeKind::CursorCloud, _) => RuntimeProviderCapabilities {
            supports_streaming: true,
            supports_session_resume: true,
            supports_mcp: true,
            supports_steer: false,
            supports_interrupt: true,
            supports_worktree_edits: true,
            supports_live_approvals: true,
        },
    }
}

fn cli_status_indicates_authenticated(
    runtime_kind: RuntimeKind,
    output: &crate::runtime::CliCommandOutput,
) -> bool {
    if !output.success() {
        return false;
    }
    if runtime_kind == RuntimeKind::CursorCloud
        && let Ok(val) = serde_json::from_str::<Value>(output.stdout.trim())
    {
        for key in ["loggedIn", "logged_in", "authenticated"] {
            if let Some(flag) = val.get(key).and_then(Value::as_bool) {
                return flag;
            }
        }
        if let Some(status) = val.get("status").and_then(Value::as_str) {
            let lower = status.to_ascii_lowercase();
            if lower.contains("not")
                || lower.contains("logged_out")
                || lower.contains("unauthenticated")
            {
                return false;
            }
        }
    }
    let combined = format!("{}\n{}", output.stdout, output.stderr).to_ascii_lowercase();
    !(combined.contains("not logged in")
        || combined.contains("not signed in")
        || combined.contains("unauthenticated"))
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

async fn probe_codex_ws(ws_url: &str, auth_token: Option<&SecretToken>) -> Result<(), String> {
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
    let (mut ws, _) = timeout(
        PROBE_WS_TIMEOUT,
        connect_async_with_config(req, Some(ws_cfg), false),
    )
    .await
    .map_err(|_| "Codex WebSocket probe timed out".to_string())?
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

    let client = build_secure_http_client(
        PROBE_HTTP_TIMEOUT,
        crate::runtime::DEFAULT_RUNTIME_USER_AGENT,
    )
    .map_err(|e| {
        (
            RuntimeProviderStatus::Error,
            sanitize_error(&e.to_string(), &secrets),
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
