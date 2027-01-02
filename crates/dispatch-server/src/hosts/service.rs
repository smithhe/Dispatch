//! Host lifecycle management, pairing token minting/redemption, live tunnel presence,
//! per-agent single-harness authentication (local + remote), and per-agent runtime resolution.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use chrono::Utc;
use dispatch_core::{Agent, AgentId, HostId, LOCAL_HOST_ID, OrgId, RuntimeKind};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use tokio::sync::Mutex as AsyncMutex;

use crate::auth::crypto::{CryptoError, SecretCipher, SecretToken, generate_public_id};
use crate::db::runtime_kind_to_str;
use crate::owner::OwnerError;
use crate::owner::backend::{
    AgentHarnessAuthRecord, ConsumeHostPairingInput, HostPairingTokenRecord, LinkedHostRecord,
    OrgRuntimeModelPolicyRecord, UpdateLinkedHostInput, UpdateLinkedHostPresenceInput,
};
use crate::owner::providers::{
    MODE_CLOUD_API, MODE_EXTERNAL_WS, MODE_LOCAL_ACP, MODE_MANAGED_LOCAL, available_modes_for,
    capabilities_for_mode, default_binary_for, default_mode_for, display_name_for,
};
use crate::owner::service::OwnerService;
use crate::owner::types::ChatSkillsCatalogResponse;
use crate::runtime::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL;
use crate::runtime::{
    AcpChatProvider, AntigravityChatProvider, CodexAdapterConfig, CodexChatProvider,
    CursorCloudAdapterConfig, CursorCloudChatProvider, DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
    DEFAULT_CURSOR_ACP_ARGS, HarnessProvider, ManagedCodexChatProvider, ManagedCodexConfig,
    ManagedCodexSupervisor, ManagedCodexTransport, OnScopedAuthCompletedCallback,
    ProviderAuthError, ProviderAuthManager, ProviderAuthSessionSnapshot, ProviderAuthSessionState,
    ProviderCliTransport, RuntimeSecret, StdManagedCodexTransport, build_official_login_spec,
    build_official_logout_spec, build_official_status_spec, ensure_persistent_restricted_dir_under,
    extract_account_hint, is_cli_authenticated, is_cli_explicitly_signed_out,
};
use crate::storage::Redactor;
use crate::writing::config::{AcpHarnessConfig, DEFAULT_ACP_ARGS};

use super::models::{
    MAX_DISCOVERED_MODELS, MAX_MODEL_ID_LEN, ModelDiscoveryContext, discover_agent_models,
    normalize_and_cap_models, sanitize_model_error,
};
use super::protocol::{
    AgentModelsStatus, HostRpcErrorCode, HostRpcRequest, HostRpcResponse, InstalledRuntimesSummary,
    RemoteModelsListResult,
};
use super::registry::{HostRegistry, HostRegistryError};
use super::remote_provider::{RemoteHostHarnessProvider, RemoteHostProviderConfig};
use super::scheduler::{HostConcurrencyScheduler, MAX_HOST_CONCURRENT_RUNS};
use super::{
    AgentAuthStatusResponse, AgentHarnessAuthItem, AgentHarnessAuthStatus, AgentModelsResponse,
    CreateHostPairingTokenRequest, CreateHostPairingTokenResponse, HostConnectionStatus, HostItem,
    HostKind, HostsListResponse, LinkHostRequest, LinkHostResponse, ModelPolicyResponse,
    OrgRuntimeModelPolicyItem, UnlinkHostResponse, UpdateAgentHarnessAuthRequest,
    UpdateHostRequest, UpdateModelPolicyRequest,
};

/// Prefix for short-lived single-use host pairing tokens (`dpair_...`).
pub const HOST_PAIRING_TOKEN_PREFIX: &str = "dpair_";
/// Prefix for durable linked host bearer tokens (`dhost_...`).
pub const HOST_BEARER_TOKEN_PREFIX: &str = "dhost_";
/// Default TTL for one-time pairing tokens (10 minutes).
pub const DEFAULT_PAIRING_TOKEN_TTL_SECS: i64 = 600;

const REMOTE_AUTH_RPC_TIMEOUT: Duration = Duration::from_secs(20);
const REMOTE_MODELS_RPC_TIMEOUT: Duration = Duration::from_secs(20);
const REMOTE_SKILLS_RPC_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_HOST_NAME_LEN: usize = 80;
const MAX_AGENT_SECRET_BYTES: usize = 4096;

/// Non-secret config stored in `agent_harness_auth.config_json`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StoredAgentHarnessConfigJson {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binary_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ws_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_base_url: Option<String>,
}

/// Computes a domain-separated lowercase hex SHA-256 hash for a host pairing or bearer token.
pub fn hash_host_secret_token(domain: &[u8], raw_token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(domain);
    hasher.update(b":");
    hasher.update(raw_token.as_bytes());
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

pub fn hash_pairing_token(raw_token: &str) -> String {
    hash_host_secret_token(b"dispatch:host-pairing-token:v1", raw_token)
}

pub fn hash_host_bearer_token(raw_token: &str) -> String {
    hash_host_secret_token(b"dispatch:host-bearer-token:v1", raw_token)
}

/// Detects the machine's hostname without `unsafe` code.
pub fn detect_machine_hostname() -> Option<String> {
    if let Ok(val) = std::env::var("HOSTNAME") {
        let trimmed = val.trim();
        if !trimmed.is_empty() && trimmed.len() <= 128 {
            return Some(trimmed.to_string());
        }
    }
    if let Ok(raw) = std::fs::read_to_string("/etc/hostname") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() && trimmed.len() <= 128 {
            return Some(trimmed.to_string());
        }
    }
    None
}

/// Resolves the effective [`HostId`] for an agent (`None` maps cleanly to `host_local`).
pub fn effective_agent_host_id(agent: &Agent) -> HostId {
    agent.host_id().cloned().unwrap_or_else(HostId::local)
}

/// Builds the per-agent isolated `0700` home directory `<data_dir>/agents/<agent_id>/home`.
pub fn agent_isolated_home_dir(data_dir: &Path, agent_id: &AgentId) -> Result<PathBuf, OwnerError> {
    let seg = agent_id.as_str();
    if seg.is_empty()
        || seg == "."
        || seg == ".."
        || seg.contains('/')
        || seg.contains('\\')
        || seg.contains("..")
    {
        return Err(OwnerError::BadRequest("invalid agent_id"));
    }
    Ok(data_dir.join("agents").join(seg).join("home"))
}

/// Runs official CLI logout inside a Dispatch-owned `0700` isolated home directory, with a safe
/// isolated-home cleanup fallback when a headless OS keyring causes `logout` to exit non-zero.
///
/// Strictly confined beneath `data_dir` — NEVER touches the host OS user's `$HOME`.
pub async fn run_isolated_cli_logout(
    transport: &dyn ProviderCliTransport,
    data_dir: &Path,
    isolated_dir: &Path,
    runtime_kind: RuntimeKind,
    binary: &str,
) -> (bool, Option<String>) {
    if !transport.binary_exists(binary) {
        return (false, None);
    }
    if ensure_persistent_restricted_dir_under(data_dir, isolated_dir).is_err() {
        return (
            false,
            Some("isolated agent home directory could not be verified".to_string()),
        );
    }
    let spec = build_official_logout_spec(
        runtime_kind,
        binary.to_string(),
        Some(isolated_dir.to_path_buf()),
    );
    match transport.run_command(spec).await {
        Ok(out) if out.success() => (true, None),
        Ok(out) => {
            let status_spec = build_official_status_spec(
                runtime_kind,
                binary.to_string(),
                Some(isolated_dir.to_path_buf()),
            );
            if matches!(
                transport.run_command(status_spec).await,
                Ok(status_out) if is_cli_explicitly_signed_out(runtime_kind, &status_out)
            ) {
                return (true, None);
            }
            // Headless keyring fallback: clear only the Dispatch-owned isolated agent home
            // directory contents (never touching host `$HOME`) and re-verify sign-out.
            if clear_isolated_home_contents(data_dir, isolated_dir).is_ok() {
                let recheck = build_official_status_spec(
                    runtime_kind,
                    binary.to_string(),
                    Some(isolated_dir.to_path_buf()),
                );
                if matches!(
                    transport.run_command(recheck).await,
                    Ok(status_out) if !is_cli_authenticated(runtime_kind, &status_out)
                ) {
                    return (true, None);
                }
            }
            let detail = if !out.stderr.trim().is_empty() {
                out.stderr.trim()
            } else if !out.stdout.trim().is_empty() {
                out.stdout.trim()
            } else {
                "logout command returned non-zero exit status"
            };
            (
                false,
                Some(sanitize_msg(&format!(
                    "CLI logout failed (exit {}): {detail}",
                    out.exit_code
                        .map(|c| c.to_string())
                        .unwrap_or_else(|| "terminated".to_string())
                ))),
            )
        }
        Err(err) => (
            false,
            Some(sanitize_msg(&format!("CLI logout failed: {err}"))),
        ),
    }
}

pub fn clear_isolated_home_contents(data_dir: &Path, isolated_dir: &Path) -> std::io::Result<()> {
    ensure_persistent_restricted_dir_under(data_dir, isolated_dir)?;
    let canon_root = std::fs::canonicalize(data_dir)?;
    let canon_target = std::fs::canonicalize(isolated_dir)?;
    if !canon_target.starts_with(&canon_root) || canon_target == canon_root {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "isolated directory escapes data_dir",
        ));
    }
    for entry in std::fs::read_dir(&canon_target)? {
        let entry = entry?;
        let path = entry.path();
        let meta = std::fs::symlink_metadata(&path)?;
        if meta.file_type().is_dir() {
            std::fs::remove_dir_all(&path)?;
        } else {
            std::fs::remove_file(&path)?;
        }
    }
    ensure_persistent_restricted_dir_under(data_dir, isolated_dir)?;
    Ok(())
}

/// Result of resolving a live per-agent [`HarnessProvider`] via [`HostService`].
pub enum ResolvedAgentHarness {
    /// Live provider bound to the agent's assigned host and isolated home / credentials.
    Resolved(Arc<dyn HarnessProvider>),
    /// Agent has per-agent harness auth state that is not connected (e.g. signed out,
    /// auth required, or isolated-home/provider initialization failed). Callers MUST fail
    /// closed and NEVER fall back to shared org/env credentials.
    AuthRequired(String),
    /// Unmigrated or mock legacy local agent with no per-agent auth record.
    LegacyFallback,
}

/// Snapshot of an agent's auth config captured when a probe or browser-login session starts,
/// used by [`HostService::persist_agent_auth_probe_status`] to guard against stale-host,
/// stale-mode, stale-config, deleted-row, or post-mutation overwrites without blocking routine
/// probes during an in-flight OAuth flow.
#[derive(Clone)]
struct AgentAuthProbeContext {
    expected_host_id: HostId,
    expected_mode: String,
    expected_config_json: serde_json::Value,
    expected_mutation_epoch: u64,
    expected_probe_epoch: u64,
    had_existing_row: bool,
    is_oauth_completion: bool,
}

impl AgentAuthProbeContext {
    fn from_snapshot(
        expected_host_id: HostId,
        mode: &str,
        cfg: &StoredAgentHarnessConfigJson,
        existing: Option<&AgentHarnessAuthRecord>,
        expected_mutation_epoch: u64,
        expected_probe_epoch: u64,
        is_oauth_completion: bool,
    ) -> Self {
        let expected_config_json = existing
            .map(|r| r.config_json.clone())
            .or_else(|| serde_json::to_value(cfg).ok())
            .unwrap_or_else(|| serde_json::json!({}));
        Self {
            expected_host_id,
            expected_mode: mode.to_string(),
            expected_config_json,
            expected_mutation_epoch,
            expected_probe_epoch,
            had_existing_row: existing.is_some(),
            is_oauth_completion,
        }
    }
}

type HostLockMap = Arc<StdMutex<HashMap<(OrgId, HostId), Arc<AsyncMutex<()>>>>>;

#[derive(Debug, Clone, PartialEq, Eq)]
struct LocalAcpProviderFingerprint {
    runtime_kind: RuntimeKind,
    mode: String,
    binary: String,
    args: Vec<String>,
    isolated_home_dir: PathBuf,
    mcp_bin: String,
}

struct CachedLocalAcpProvider {
    fingerprint: LocalAcpProviderFingerprint,
    provider: Arc<dyn HarnessProvider>,
}

#[derive(Default)]
struct LocalAcpProviderCache {
    entries: HashMap<(OrgId, AgentId), CachedLocalAcpProvider>,
    agent_epochs: HashMap<AgentId, u64>,
    acp_mode_epochs: HashMap<AgentId, u64>,
    codex_mode_epochs: HashMap<AgentId, u64>,
    global_epoch: u64,
    shutting_down: bool,
}

/// Coordinates linked remote hosts, live WebSocket tunnels, per-agent single-harness auth
/// (for both `Local Host` and remote hosts), and per-agent live [`HarnessProvider`] resolution.
#[derive(Clone)]
pub struct HostService {
    registry: HostRegistry,
    scheduler: HostConcurrencyScheduler,
    cipher: SecretCipher,
    auth_manager: Arc<ProviderAuthManager>,
    codex_transport: Arc<dyn ManagedCodexTransport>,
    data_dir: PathBuf,
    mcp_bin: String,
    allow_custom_binaries: bool,
    allow_local_external_ws: bool,
    allow_insecure_local_urls: bool,
    allowed_cursor_api_hosts: Vec<String>,
    allowed_codex_ws_hosts: Vec<String>,
    managed_codex_agents: Arc<StdMutex<HashMap<AgentId, Arc<ManagedCodexSupervisor>>>>,
    local_acp_providers: Arc<StdMutex<LocalAcpProviderCache>>,
    active_managed_ports: Arc<StdMutex<HashMap<u16, usize>>>,
    op_locks: Arc<StdMutex<HashMap<AgentId, Arc<AsyncMutex<()>>>>>,
    host_locks: HostLockMap,
    auth_mutation_epochs: Arc<StdMutex<HashMap<AgentId, u64>>>,
    auth_probe_epochs: Arc<StdMutex<HashMap<AgentId, u64>>>,
}

impl fmt::Debug for HostService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostService")
            .field("registry", &self.registry)
            .field("data_dir", &self.data_dir)
            .field("mcp_bin", &self.mcp_bin)
            .finish()
    }
}

impl HostService {
    pub fn new(
        cipher: SecretCipher,
        auth_manager: Arc<ProviderAuthManager>,
        codex_transport: Arc<dyn ManagedCodexTransport>,
        data_dir: PathBuf,
        mcp_bin: String,
    ) -> Self {
        Self {
            registry: HostRegistry::new(),
            scheduler: HostConcurrencyScheduler::new(),
            cipher,
            auth_manager,
            codex_transport,
            data_dir,
            mcp_bin,
            allow_custom_binaries: false,
            allow_local_external_ws: false,
            allow_insecure_local_urls: false,
            allowed_cursor_api_hosts: Vec::new(),
            allowed_codex_ws_hosts: Vec::new(),
            managed_codex_agents: Arc::new(StdMutex::new(HashMap::new())),
            local_acp_providers: Arc::new(StdMutex::new(LocalAcpProviderCache::default())),
            active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
            op_locks: Arc::new(StdMutex::new(HashMap::new())),
            host_locks: Arc::new(StdMutex::new(HashMap::new())),
            auth_mutation_epochs: Arc::new(StdMutex::new(HashMap::new())),
            auth_probe_epochs: Arc::new(StdMutex::new(HashMap::new())),
        }
    }

    pub fn in_memory_default() -> Self {
        let cipher = SecretCipher::generate_ephemeral()
            .expect("OS CSPRNG unavailable for in-memory HostService");
        let suffix = generate_public_id("", 8).expect("OS CSPRNG unavailable");
        let data_dir = std::env::temp_dir().join(format!("dispatch-hosts-ephemeral-{suffix}"));
        Self::new(
            cipher,
            Arc::new(ProviderAuthManager::new()),
            Arc::new(StdManagedCodexTransport),
            data_dir,
            "dispatch-mcp".to_string(),
        )
    }

    pub fn with_auth_manager(mut self, auth_manager: Arc<ProviderAuthManager>) -> Self {
        self.auth_manager = auth_manager;
        self
    }

    pub fn with_codex_transport(mut self, transport: Arc<dyn ManagedCodexTransport>) -> Self {
        self.codex_transport = transport;
        self
    }

    pub fn with_data_dir(mut self, data_dir: PathBuf) -> Self {
        self.data_dir = data_dir;
        self
    }

    pub fn with_cipher(mut self, cipher: SecretCipher) -> Self {
        self.cipher = cipher;
        self
    }

    pub fn with_allow_custom_binaries(mut self, allow: bool) -> Self {
        self.allow_custom_binaries = allow;
        self
    }

    pub fn with_allow_local_external_ws(mut self, allow: bool) -> Self {
        self.allow_local_external_ws = allow;
        self
    }

    pub fn with_allow_insecure_local_urls(mut self, allow: bool) -> Self {
        self.allow_insecure_local_urls = allow;
        self
    }

    pub fn with_active_managed_ports(mut self, ports: Arc<StdMutex<HashMap<u16, usize>>>) -> Self {
        self.active_managed_ports = ports;
        self
    }

    pub fn with_allowed_cursor_api_hosts(mut self, hosts: Vec<String>) -> Self {
        self.allowed_cursor_api_hosts = hosts
            .into_iter()
            .map(|h| h.trim().trim_end_matches('.').to_ascii_lowercase())
            .filter(|h| !h.is_empty())
            .collect();
        self
    }

    pub fn with_allowed_codex_ws_hosts(mut self, hosts: Vec<String>) -> Self {
        self.allowed_codex_ws_hosts = hosts
            .into_iter()
            .map(|h| h.trim().trim_end_matches('.').to_ascii_lowercase())
            .filter(|h| !h.is_empty())
            .collect();
        self
    }

    pub fn registry(&self) -> &HostRegistry {
        &self.registry
    }

    /// Only a successful lookup may select the unlimited scheduler default.
    pub(crate) async fn execution_limit(
        &self,
        owner: &OwnerService,
        org_id: &OrgId,
        host_id: &HostId,
    ) -> Result<Option<u32>, OwnerError> {
        Ok(owner
            .backend()
            .get_linked_host(org_id, host_id)
            .await?
            .and_then(|host| host.max_concurrent_runs))
    }

    pub fn scheduler(&self) -> &HostConcurrencyScheduler {
        &self.scheduler
    }

    pub fn cli_transport(&self) -> &Arc<dyn ProviderCliTransport> {
        self.auth_manager.transport()
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// Gracefully shuts down per-agent managed Codex supervisors, cached local ACP providers,
    /// active local login sessions, and all connected remote host WebSocket tunnels.
    pub async fn shutdown_all(&self) {
        let (local_acp, supervisors): (
            Vec<CachedLocalAcpProvider>,
            Vec<Arc<ManagedCodexSupervisor>>,
        ) = {
            let mut cache = self
                .local_acp_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cache.shutting_down = true;
            cache.global_epoch = cache.global_epoch.saturating_add(1);
            let local_acp = cache.entries.drain().map(|(_, p)| p).collect();
            let supervisors = self
                .managed_codex_agents
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .drain()
                .map(|(_, s)| s)
                .collect();
            (local_acp, supervisors)
        };
        for entry in local_acp {
            entry.provider.evict_all_sessions().await;
        }
        for sup in supervisors {
            sup.shutdown().await;
        }
        self.auth_manager.shutdown_all().await;
        self.registry.disconnect_all();
    }

    /// Evicts any cached local ACP provider for `(org_id, agent_id)`, bumps the agent's cache
    /// generation epoch, and awaits teardown of its pooled ACP sessions outside the cache lock.
    pub async fn evict_local_acp_provider(&self, org_id: &OrgId, agent_id: &AgentId) {
        let removed = {
            let mut cache = self
                .local_acp_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let epoch = cache.agent_epochs.entry(agent_id.clone()).or_insert(0);
            *epoch = epoch.saturating_add(1);
            cache.entries.remove(&(org_id.clone(), agent_id.clone()))
        };
        if let Some(entry) = removed {
            entry.provider.evict_all_sessions().await;
        }
    }

    async fn evict_local_runtime_caches_inner(
        &self,
        agent_id: &AgentId,
        expected_epochs: Option<(u64, u64)>,
    ) {
        let (removed_acp, removed_codex): (
            Vec<CachedLocalAcpProvider>,
            Option<Arc<ManagedCodexSupervisor>>,
        ) = {
            let mut cache = self
                .local_acp_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some((expected_global, expected_agent)) = expected_epochs {
                let current_agent_epoch = cache.agent_epochs.get(agent_id).copied().unwrap_or(0);
                if cache.shutting_down
                    || cache.global_epoch != expected_global
                    || current_agent_epoch != expected_agent
                {
                    return;
                }
            }
            let epoch = cache.agent_epochs.entry(agent_id.clone()).or_insert(0);
            *epoch = epoch.saturating_add(1);
            let keys: Vec<(OrgId, AgentId)> = cache
                .entries
                .keys()
                .filter(|(_, aid)| aid == agent_id)
                .cloned()
                .collect();
            let removed_acp = keys
                .into_iter()
                .filter_map(|k| cache.entries.remove(&k))
                .collect();
            let removed_codex = self
                .managed_codex_agents
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(agent_id);
            (removed_acp, removed_codex)
        };
        for entry in removed_acp {
            entry.provider.evict_all_sessions().await;
        }
        if let Some(sup) = removed_codex {
            sup.shutdown().await;
        }
    }

    /// Atomically bumps `agent_epochs[agent_id]` and removes all cached local ACP providers and
    /// any managed Codex supervisor for `agent_id` under the strict
    /// `local_acp_providers` -> `managed_codex_agents` lock order, then awaits async teardown
    /// outside both locks.
    pub async fn evict_local_runtime_caches_for_agent(&self, agent_id: &AgentId) {
        self.evict_local_runtime_caches_inner(agent_id, None).await;
    }

    /// Epoch-gated counterpart to [`Self::evict_local_runtime_caches_for_agent`]: returns without
    /// mutating epochs or evicting if `shutting_down` is set or `(global_epoch, agent_epoch)` no
    /// longer matches the caller's snapshot.
    async fn evict_local_runtime_caches_if_epochs_match(
        &self,
        agent_id: &AgentId,
        expected_global: u64,
        expected_agent: u64,
    ) {
        self.evict_local_runtime_caches_inner(agent_id, Some((expected_global, expected_agent)))
            .await;
    }

    /// Evicts all cached local runtime providers (ACP and managed Codex) for `agent_id`, bumps
    /// the agent's cache generation epoch, and awaits teardown outside the cache locks.
    pub async fn evict_local_acp_providers_for_agent(&self, agent_id: &AgentId) {
        self.evict_local_runtime_caches_for_agent(agent_id).await;
    }

    /// Cancels active local auth sessions and shuts down any per-agent managed Codex supervisor
    /// and cached local ACP provider when an agent changes host or harness. Acquires
    /// [`Self::lock_for_agent`] to serialize with concurrent auth mutations and probes.
    pub async fn cleanup_agent_runtime(&self, agent_id: &AgentId) {
        let lock = self.lock_for_agent(agent_id);
        let _guard = lock.lock().await;
        self.cleanup_agent_runtime_locked(agent_id).await;
    }

    /// Cancels active local auth sessions and shuts down any per-agent managed Codex supervisor
    /// and cached local ACP provider while the caller already holds [`Self::lock_for_agent`].
    pub async fn cleanup_agent_runtime_locked(&self, agent_id: &AgentId) {
        self.bump_agent_auth_mutation_epoch(agent_id);
        let scope = agent_auth_scope_key(agent_id);
        for kind in RuntimeKind::ALL {
            let _ = self.auth_manager.cancel_scoped(&scope, kind, None).await;
        }
        self.evict_local_runtime_caches_for_agent(agent_id).await;
    }

    fn agent_auth_mutation_epoch(&self, agent_id: &AgentId) -> u64 {
        self.auth_mutation_epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(agent_id)
            .copied()
            .unwrap_or(0)
    }

    fn bump_agent_auth_mutation_epoch(&self, agent_id: &AgentId) -> u64 {
        let mut map = self
            .auth_mutation_epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(agent_id.clone()).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    fn agent_auth_probe_epoch(&self, agent_id: &AgentId) -> u64 {
        self.auth_probe_epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(agent_id)
            .copied()
            .unwrap_or(0)
    }

    fn bump_agent_auth_probe_epoch(&self, agent_id: &AgentId) -> u64 {
        let mut map = self
            .auth_probe_epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(agent_id.clone()).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    /// Returns the per-agent async mutex used to serialize auth mutations, probes, and
    /// host/runtime reassignment cleanup.
    pub fn lock_for_agent(&self, agent_id: &AgentId) -> Arc<AsyncMutex<()>> {
        let mut map = self.op_locks.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            map.entry(agent_id.clone())
                .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
        )
    }

    /// Returns the per-host async mutex used to serialize concurrent `PATCH`/`DELETE` mutations
    /// across database persistence and in-memory scheduler limit updates.
    pub fn lock_for_host(&self, org_id: &OrgId, host_id: &HostId) -> Arc<AsyncMutex<()>> {
        let mut map = self.host_locks.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            map.entry((org_id.clone(), host_id.clone()))
                .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
        )
    }

    // -----------------------------------------------------------------------
    // Host Management (`/api/v1/hosts*`)
    // -----------------------------------------------------------------------

    /// `GET /api/v1/hosts` — returns built-in `Local Host` + all non-revoked linked remote hosts.
    pub async fn list_hosts(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
    ) -> Result<HostsListResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("organization not found"));
        };

        let persisted_hosts = owner.backend().list_linked_hosts(&org_id).await?;
        let agents = owner.backend().list_agents_for_org(&org_id).await?;

        let mut agent_counts: HashMap<HostId, u64> = HashMap::new();
        for agent in &agents {
            let eff_host = effective_agent_host_id(agent);
            *agent_counts.entry(eff_host).or_default() += 1;
        }

        let mut local_name: Option<String> = None;
        let mut local_max_concurrent_runs: Option<u32> = None;
        let mut remote_hosts = Vec::with_capacity(persisted_hosts.len());
        for rec in persisted_hosts {
            if rec.id.is_local() || rec.kind == "local" {
                let trimmed = rec.name.trim();
                if !trimmed.is_empty() {
                    local_name = Some(trimmed.to_string());
                }
                local_max_concurrent_runs = rec.max_concurrent_runs;
            } else {
                remote_hosts.push(rec);
            }
        }

        let local_runtimes = InstalledRuntimesSummary::detect(self.cli_transport().as_ref());
        let local_id = HostId::local();
        let local_snap = self.scheduler.snapshot(&org_id, &local_id);
        let mut hosts = Vec::with_capacity(remote_hosts.len() + 1);
        hosts.push(HostItem {
            id: local_id.clone(),
            org_id: org_id.clone(),
            name: local_name.unwrap_or_else(|| "Local Host".to_string()),
            kind: HostKind::Local,
            connection_status: HostConnectionStatus::Online,
            hostname: detect_machine_hostname(),
            os: Some(std::env::consts::OS.to_string()),
            arch: Some(std::env::consts::ARCH.to_string()),
            daemon_version: Some(env!("CARGO_PKG_VERSION").to_string()),
            installed_runtimes: local_runtimes,
            assigned_agent_count: agent_counts.get(&local_id).copied().unwrap_or(0),
            max_concurrent_runs: local_max_concurrent_runs,
            active_runs: local_snap.active_runs,
            queued_runs: local_snap.queued_runs,
            last_seen_at: Some(Utc::now()),
            created_at: None,
        });

        for rec in remote_hosts {
            let live = self.registry.live_metadata(&rec.id);
            let connection_status = if live.is_some() {
                HostConnectionStatus::Online
            } else {
                HostConnectionStatus::Offline
            };
            let installed_runtimes = live
                .as_ref()
                .map(|m| m.installed_runtimes.clone())
                .unwrap_or_else(|| {
                    InstalledRuntimesSummary::from_json_value(&rec.installed_runtimes_json)
                });
            let hostname = live
                .as_ref()
                .and_then(|m| m.hostname.clone())
                .or(rec.hostname);
            let os = live.as_ref().and_then(|m| m.os.clone()).or(rec.os);
            let arch = live.as_ref().and_then(|m| m.arch.clone()).or(rec.arch);
            let daemon_version = live
                .as_ref()
                .and_then(|m| m.daemon_version.clone())
                .or(rec.daemon_version);
            let last_seen_at = live.as_ref().map(|m| m.last_seen_at).or(rec.last_seen_at);
            let snap = self.scheduler.snapshot(&rec.org_id, &rec.id);

            hosts.push(HostItem {
                assigned_agent_count: agent_counts.get(&rec.id).copied().unwrap_or(0),
                max_concurrent_runs: rec.max_concurrent_runs,
                active_runs: snap.active_runs,
                queued_runs: snap.queued_runs,
                id: rec.id,
                org_id: rec.org_id,
                name: rec.name,
                kind: HostKind::Remote,
                connection_status,
                hostname,
                os,
                arch,
                daemon_version,
                installed_runtimes,
                last_seen_at,
                created_at: Some(rec.created_at),
            });
        }

        Ok(HostsListResponse { org_id, hosts })
    }

    /// `POST /api/v1/hosts/pairing-tokens` — mints a short-lived (10m) single-use `dpair_...` token.
    pub async fn create_pairing_token(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        req: CreateHostPairingTokenRequest,
    ) -> Result<CreateHostPairingTokenResponse, OwnerError> {
        let org_id = match (req.org_id.as_ref(), requested_org_id) {
            (Some(body_org), _) => owner.resolve_required_org(Some(body_org)).await?,
            (None, Some(q_org)) => {
                let Some((resolved, _)) = owner.resolve_org(Some(q_org)).await? else {
                    return Err(OwnerError::NotFound("organization not found"));
                };
                resolved
            }
            (None, None) => owner.resolve_required_org(None).await?,
        };

        let label = match req.label {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    None
                } else if trimmed.len() > MAX_HOST_NAME_LEN
                    || trimmed.bytes().any(|b| b.is_ascii_control())
                {
                    return Err(OwnerError::BadRequest("invalid host name label"));
                } else {
                    Some(trimmed.to_string())
                }
            }
            None => None,
        };

        let pairing_id = generate_public_id("hpair_", 12).map_err(|_| OwnerError::Internal)?;
        let raw_token =
            generate_public_id(HOST_PAIRING_TOKEN_PREFIX, 24).map_err(|_| OwnerError::Internal)?;
        let token_hash = hash_pairing_token(&raw_token);
        let now = Utc::now();
        let expires_at = now + chrono::Duration::seconds(DEFAULT_PAIRING_TOKEN_TTL_SECS);

        owner
            .backend()
            .create_host_pairing_token(&HostPairingTokenRecord {
                id: pairing_id.clone(),
                org_id,
                token_hash,
                label: label.clone(),
                expires_at,
                consumed_at: None,
                consumed_host_id: None,
                created_at: now,
            })
            .await?;

        let server_url = owner.public_url().trim_end_matches('/');
        let mut command = format!("dispatch-host link --server {server_url} --token {raw_token}");
        if let Some(ref lbl) = label {
            let escaped = lbl.replace('\'', "'\\''");
            command.push_str(&format!(" --name '{escaped}'"));
        }

        Ok(CreateHostPairingTokenResponse {
            pairing_id,
            token: raw_token,
            expires_at,
            command,
        })
    }

    /// `POST /api/v1/hosts/link` — atomically consumes a single-use `dpair_...` token and issues
    /// durable `dhost_...` credentials for a newly linked remote host.
    pub async fn link_host(
        &self,
        owner: &OwnerService,
        req: LinkHostRequest,
    ) -> Result<LinkHostResponse, OwnerError> {
        let trimmed_token = req.token.trim();
        if trimmed_token.is_empty()
            || !trimmed_token.starts_with(HOST_PAIRING_TOKEN_PREFIX)
            || trimmed_token.len() > 256
        {
            return Err(OwnerError::Unauthorized("invalid or expired pairing token"));
        }

        let requested_name = match req.name {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    None
                } else if trimmed.len() > MAX_HOST_NAME_LEN
                    || trimmed.bytes().any(|b| b.is_ascii_control())
                {
                    return Err(OwnerError::BadRequest("invalid host name"));
                } else {
                    Some(trimmed.to_string())
                }
            }
            None => None,
        };

        let host_id =
            HostId::new(generate_public_id("host_", 12).map_err(|_| OwnerError::Internal)?)
                .map_err(|_| OwnerError::Internal)?;
        let raw_host_token =
            generate_public_id(HOST_BEARER_TOKEN_PREFIX, 32).map_err(|_| OwnerError::Internal)?;
        let pairing_token_hash = hash_pairing_token(trimmed_token);
        let host_token_hash = hash_host_bearer_token(&raw_host_token);

        let record = owner
            .backend()
            .consume_host_pairing_token_and_create_host(&ConsumeHostPairingInput {
                pairing_token_hash,
                now: Utc::now(),
                host_id,
                requested_name,
                host_token_hash,
                hostname: sanitize_opt_meta(req.hostname, 128),
                os: sanitize_opt_meta(req.os, 64),
                arch: sanitize_opt_meta(req.arch, 64),
                daemon_version: sanitize_opt_meta(req.daemon_version, 64),
                installed_runtimes_json: req.installed_runtimes.to_json_value(),
            })
            .await?;

        Ok(LinkHostResponse {
            host_id: record.id,
            org_id: record.org_id,
            name: record.name,
            host_token: raw_host_token,
        })
    }

    /// Authenticates a `dispatch-host` bearer token (`Authorization: Bearer dhost_...`) for WS upgrade.
    pub async fn authenticate_host_ws_token(
        &self,
        owner: &OwnerService,
        raw_bearer: &str,
    ) -> Result<LinkedHostRecord, OwnerError> {
        let trimmed = raw_bearer.trim();
        if trimmed.is_empty()
            || !trimmed.starts_with(HOST_BEARER_TOKEN_PREFIX)
            || trimmed.len() > 256
        {
            return Err(OwnerError::Unauthorized("invalid or revoked host token"));
        }
        let hash = hash_host_bearer_token(trimmed);
        let Some(host) = owner
            .backend()
            .find_linked_host_by_token_hash(&hash)
            .await?
        else {
            return Err(OwnerError::Unauthorized("invalid or revoked host token"));
        };
        if host.status != "active" || host.kind != "remote" {
            return Err(OwnerError::Unauthorized("host token has been revoked"));
        }
        Ok(host)
    }

    /// Persists live host metadata & heartbeat timestamp on `Hello`.
    /// Returns `true` if the host row is still `active`, or `false` if revoked/missing.
    pub async fn persist_host_presence(
        &self,
        owner: &OwnerService,
        host_id: &HostId,
        presence: super::registry::HostPresenceUpdate,
    ) -> bool {
        matches!(
            owner
                .backend()
                .update_linked_host_presence(&UpdateLinkedHostPresenceInput {
                    host_id: host_id.clone(),
                    hostname: sanitize_opt_meta(presence.hostname, 128),
                    os: sanitize_opt_meta(presence.os, 64),
                    arch: sanitize_opt_meta(presence.arch, 64),
                    daemon_version: sanitize_opt_meta(presence.daemon_version, 64),
                    installed_runtimes_json: presence.installed_runtimes.to_json_value(),
                    last_seen_at: Utc::now(),
                })
                .await,
            Ok(Some(_))
        )
    }

    /// `PATCH /api/v1/hosts/{host_id}` — updates a host's name (remote hosts only) and/or
    /// per-host concurrency limit (`max_concurrent_runs`, supported on both remote hosts and
    /// `host_local`).
    pub async fn update_host(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        host_id: &HostId,
        req: UpdateHostRequest,
    ) -> Result<HostItem, OwnerError> {
        let clear_limit = req.clear_max_concurrent_runs == Some(true);
        if req.name.is_none() && req.max_concurrent_runs.is_none() && !clear_limit {
            return Err(OwnerError::BadRequest(
                "must specify name, max_concurrent_runs, or clear_max_concurrent_runs",
            ));
        }
        if req.max_concurrent_runs.is_some() && clear_limit {
            return Err(OwnerError::BadRequest(
                "cannot specify both max_concurrent_runs and clear_max_concurrent_runs",
            ));
        }
        if let Some(limit) = req.max_concurrent_runs
            && (limit == 0 || limit > MAX_HOST_CONCURRENT_RUNS)
        {
            return Err(OwnerError::BadRequest(
                "max_concurrent_runs must be between 1 and 64",
            ));
        }
        let validated_name = match req.name {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty()
                    || trimmed.len() > MAX_HOST_NAME_LEN
                    || trimmed.bytes().any(|b| b.is_ascii_control())
                {
                    return Err(OwnerError::BadRequest("invalid host name"));
                }
                Some(trimmed.to_string())
            }
            None => None,
        };
        let max_concurrent_runs_update = if clear_limit {
            Some(None)
        } else {
            req.max_concurrent_runs.map(Some)
        };

        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("organization not found"));
        };
        let host_lock = self.lock_for_host(&org_id, host_id);
        let _host_guard = host_lock.lock().await;
        let Some(updated) = owner
            .backend()
            .update_linked_host(&UpdateLinkedHostInput {
                org_id: org_id.clone(),
                host_id: host_id.clone(),
                name: validated_name,
                max_concurrent_runs: max_concurrent_runs_update,
            })
            .await?
        else {
            return Err(OwnerError::NotFound("linked host not found"));
        };
        if max_concurrent_runs_update.is_some() {
            self.scheduler
                .update_limit(&org_id, host_id, updated.max_concurrent_runs);
        }
        drop(_host_guard);
        let all = self.list_hosts(owner, Some(org_id.as_str())).await?;
        all.hosts
            .into_iter()
            .find(|h| &h.id == host_id)
            .ok_or(OwnerError::NotFound("linked host not found"))
    }

    /// `DELETE /api/v1/hosts/{host_id}` — revokes & unlinks a remote host, forcibly closing its
    /// live WebSocket tunnel immediately. Rejects `host_local` (`400`) and rejects with `409` if
    /// active/paused agents are still assigned.
    pub async fn unlink_host(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        host_id: &HostId,
    ) -> Result<UnlinkHostResponse, OwnerError> {
        if host_id.is_local() {
            return Err(OwnerError::BadRequest(
                "the built-in Local Host cannot be unlinked",
            ));
        }
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("organization not found"));
        };
        let host_lock = self.lock_for_host(&org_id, host_id);
        let _host_guard = host_lock.lock().await;
        let revoked = owner.backend().revoke_linked_host(&org_id, host_id).await?;
        if !revoked {
            return Err(OwnerError::NotFound("linked host not found"));
        }
        self.registry.disconnect_host(host_id);
        self.scheduler.clear_host(&org_id, host_id);
        Ok(UnlinkHostResponse {
            host_id: host_id.clone(),
            unlinked: true,
        })
    }

    // -----------------------------------------------------------------------
    // Per-Agent Single-Harness Auth (`/api/v1/agents/{agent_id}/auth*`)
    // -----------------------------------------------------------------------

    async fn resolve_agent_and_host(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        agent_id: &AgentId,
    ) -> Result<(OrgId, Agent, HostId, String, HostKind, HostConnectionStatus), OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("agent not found"));
        };
        let Some(agent) = owner.backend().get_agent(&org_id, agent_id).await? else {
            return Err(OwnerError::NotFound("agent not found"));
        };
        let host_id = effective_agent_host_id(&agent);
        if host_id.is_local() {
            let linked = owner.backend().get_linked_host(&org_id, &host_id).await?;
            let host_name = linked
                .as_ref()
                .map(|h| h.name.trim())
                .filter(|s| !s.is_empty())
                .unwrap_or("Local Host")
                .to_string();
            return Ok((
                org_id,
                agent,
                host_id,
                host_name,
                HostKind::Local,
                HostConnectionStatus::Online,
            ));
        }
        let linked = owner.backend().get_linked_host(&org_id, &host_id).await?;
        let host_name = linked
            .as_ref()
            .map(|h| h.name.clone())
            .unwrap_or_else(|| host_id.as_str().to_string());
        let host_status = if linked.as_ref().is_some_and(|h| h.status == "active")
            && self.registry.is_online(&host_id)
        {
            HostConnectionStatus::Online
        } else {
            HostConnectionStatus::Offline
        };
        Ok((
            org_id,
            agent,
            host_id,
            host_name,
            HostKind::Remote,
            host_status,
        ))
    }

    /// `GET /api/v1/agents/{agent_id}/auth` — returns live single-harness auth status for an agent.
    pub async fn get_agent_auth(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        agent_id: &AgentId,
    ) -> Result<AgentHarnessAuthItem, OwnerError> {
        let mutation_epoch = self.agent_auth_mutation_epoch(agent_id);
        let probe_epoch = self.agent_auth_probe_epoch(agent_id);
        let (org_id, agent, host_id, host_name, host_kind, host_status) = self
            .resolve_agent_and_host(owner, requested_org_id, agent_id)
            .await?;
        let runtime_kind = agent.runtime();
        let existing = owner
            .backend()
            .get_agent_harness_auth(&org_id, agent_id)
            .await?
            .filter(|r| r.runtime_kind == runtime_kind);
        let cfg = existing
            .as_ref()
            .and_then(|r| {
                serde_json::from_value::<StoredAgentHarnessConfigJson>(r.config_json.clone()).ok()
            })
            .unwrap_or_default();
        let mode = existing
            .as_ref()
            .map(|r| r.mode.clone())
            .unwrap_or_else(|| default_mode_for(runtime_kind).to_string());
        let binary = effective_agent_binary(runtime_kind, &cfg);
        let supports_browser = mode_supports_browser_auth(runtime_kind, &mode);
        let has_saved_secret = existing
            .as_ref()
            .is_some_and(|r| r.encrypted_secret_blob.is_some());

        if host_kind == HostKind::Remote && host_status == HostConnectionStatus::Offline {
            return Ok(AgentHarnessAuthItem {
                agent_id: agent.id().clone(),
                org_id,
                host_id,
                host_name: host_name.clone(),
                host_kind,
                host_status,
                runtime_kind,
                display_name: display_name_for(runtime_kind).to_string(),
                status: AgentHarnessAuthStatus::HostOffline,
                mode: mode.clone(),
                available_modes: available_modes_for(runtime_kind)
                    .iter()
                    .map(|m| (*m).to_string())
                    .collect(),
                binary_found: false,
                has_saved_secret,
                supports_browser_auth: supports_browser,
                capabilities: capabilities_for_mode(runtime_kind, &mode),
                binary_path: Some(binary),
                ws_url: cfg.ws_url,
                api_base_url: cfg.api_base_url.or_else(|| {
                    (runtime_kind == RuntimeKind::CursorCloud && mode == MODE_CLOUD_API)
                        .then(|| DEFAULT_CURSOR_CLOUD_API_URL.to_string())
                }),
                account_hint: existing.as_ref().and_then(|r| r.account_hint.clone()),
                last_verified_at: existing.as_ref().and_then(|r| r.last_verified_at),
                last_error: Some(format!("Host `{host_name}` is currently offline.")),
                active_auth_session: None,
            });
        }

        // For remote hosts that are online and using browser OAuth CLI mode, query live status
        // directly from the remote host (ZERO tokens transmitted!).
        if host_kind == HostKind::Remote && supports_browser {
            let probe_ctx = AgentAuthProbeContext::from_snapshot(
                host_id.clone(),
                &mode,
                &cfg,
                existing.as_ref(),
                mutation_epoch,
                probe_epoch,
                false,
            );
            match self
                .registry
                .call_rpc(
                    &host_id,
                    HostRpcRequest::AuthStatus {
                        agent_id: agent_id.clone(),
                        runtime_kind,
                        binary_path: cfg.binary_path.clone(),
                    },
                    REMOTE_AUTH_RPC_TIMEOUT,
                )
                .await
            {
                Ok(HostRpcResponse::AuthStatus {
                    snapshot,
                    binary_found,
                    authenticated,
                    account_hint,
                }) => {
                    let status = if !binary_found {
                        AgentHarnessAuthStatus::BinaryMissing
                    } else if authenticated {
                        AgentHarnessAuthStatus::Connected
                    } else {
                        AgentHarnessAuthStatus::AuthRequired
                    };
                    let active_session = snapshot.filter(|s| s.status.is_active());
                    let safe_remote_hint = sanitize_opt_meta(account_hint, 200);
                    let final_hint = safe_remote_hint
                        .or_else(|| existing.as_ref().and_then(|r| r.account_hint.clone()));
                    // Persist fresh non-secret status summary when unchanged since probe start.
                    self.persist_agent_auth_probe_status(
                        owner,
                        &org_id,
                        agent_id,
                        runtime_kind,
                        &probe_ctx,
                        status,
                        final_hint.clone(),
                        None,
                    )
                    .await;
                    return Ok(AgentHarnessAuthItem {
                        agent_id: agent.id().clone(),
                        org_id,
                        host_id,
                        host_name,
                        host_kind,
                        host_status,
                        runtime_kind,
                        display_name: display_name_for(runtime_kind).to_string(),
                        status,
                        mode: mode.clone(),
                        available_modes: available_modes_for(runtime_kind)
                            .iter()
                            .map(|m| (*m).to_string())
                            .collect(),
                        binary_found,
                        has_saved_secret,
                        supports_browser_auth: supports_browser,
                        capabilities: capabilities_for_mode(runtime_kind, &mode),
                        binary_path: Some(binary),
                        ws_url: cfg.ws_url,
                        api_base_url: cfg.api_base_url,
                        account_hint: final_hint,
                        last_verified_at: Some(Utc::now()),
                        last_error: None,
                        active_auth_session: active_session,
                    });
                }
                Err(HostRegistryError::HostOffline) => {
                    return Ok(AgentHarnessAuthItem {
                        agent_id: agent.id().clone(),
                        org_id,
                        host_id,
                        host_name: host_name.clone(),
                        host_kind,
                        host_status: HostConnectionStatus::Offline,
                        runtime_kind,
                        display_name: display_name_for(runtime_kind).to_string(),
                        status: AgentHarnessAuthStatus::HostOffline,
                        mode: mode.clone(),
                        available_modes: available_modes_for(runtime_kind)
                            .iter()
                            .map(|m| (*m).to_string())
                            .collect(),
                        binary_found: false,
                        has_saved_secret,
                        supports_browser_auth: supports_browser,
                        capabilities: capabilities_for_mode(runtime_kind, &mode),
                        binary_path: Some(binary),
                        ws_url: cfg.ws_url,
                        api_base_url: cfg.api_base_url,
                        account_hint: existing.as_ref().and_then(|r| r.account_hint.clone()),
                        last_verified_at: existing.as_ref().and_then(|r| r.last_verified_at),
                        last_error: Some(format!("Host `{host_name}` is currently offline.")),
                        active_auth_session: None,
                    });
                }
                Ok(_) | Err(_) => {
                    // Fall through to persisted snapshot on unexpected response or transient timeout.
                }
            }
        }

        // Local host or non-browser mode (`cloud_api` / `external_ws`).
        let binary_found = if supports_browser {
            if host_kind == HostKind::Local {
                self.cli_transport().binary_exists(&binary)
            } else {
                self.registry
                    .live_metadata(&host_id)
                    .map(|m| m.installed_runtimes.is_installed(runtime_kind))
                    .unwrap_or(false)
            }
        } else {
            true
        };

        let active_auth_session = if host_kind == HostKind::Local {
            self.auth_manager
                .get_status_scoped(&agent_auth_scope_key(agent_id), runtime_kind)
                .filter(|s| s.status.is_active())
        } else {
            None
        };

        let saved_status = existing
            .as_ref()
            .and_then(|r| r.last_status.as_deref())
            .and_then(AgentHarnessAuthStatus::from_db_str);
        let status = if supports_browser && !binary_found {
            AgentHarnessAuthStatus::BinaryMissing
        } else if let Some(st) = saved_status {
            st
        } else if supports_browser {
            AgentHarnessAuthStatus::AuthRequired
        } else if (mode == MODE_CLOUD_API && has_saved_secret)
            || (mode == MODE_EXTERNAL_WS && cfg.ws_url.is_some())
        {
            AgentHarnessAuthStatus::Connected
        } else {
            AgentHarnessAuthStatus::Unconfigured
        };

        Ok(AgentHarnessAuthItem {
            agent_id: agent.id().clone(),
            org_id,
            host_id,
            host_name,
            host_kind,
            host_status,
            runtime_kind,
            display_name: display_name_for(runtime_kind).to_string(),
            status,
            mode: mode.clone(),
            available_modes: available_modes_for(runtime_kind)
                .iter()
                .map(|m| (*m).to_string())
                .collect(),
            binary_found,
            has_saved_secret,
            supports_browser_auth: supports_browser,
            capabilities: capabilities_for_mode(runtime_kind, &mode),
            binary_path: Some(binary),
            ws_url: cfg.ws_url,
            api_base_url: cfg.api_base_url.or_else(|| {
                (runtime_kind == RuntimeKind::CursorCloud && mode == MODE_CLOUD_API)
                    .then(|| DEFAULT_CURSOR_CLOUD_API_URL.to_string())
            }),
            account_hint: existing.as_ref().and_then(|r| r.account_hint.clone()),
            last_verified_at: existing.as_ref().and_then(|r| r.last_verified_at),
            last_error: existing.as_ref().and_then(|r| r.last_error.clone()),
            active_auth_session,
        })
    }

    /// `PUT /api/v1/agents/{agent_id}/auth` — saves per-agent mode, non-secret overrides, and
    /// optional encrypted API key/token for `cloud_api` / `external_ws` fallback.
    pub async fn update_agent_auth(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        agent_id: &AgentId,
        req: UpdateAgentHarnessAuthRequest,
    ) -> Result<AgentHarnessAuthItem, OwnerError> {
        let (org_id, agent, host_id, _host_name, host_kind, _host_status) = self
            .resolve_agent_and_host(owner, requested_org_id, agent_id)
            .await?;
        let runtime_kind = agent.runtime();

        if let Some(ref raw_mode) = req.mode {
            let trimmed = raw_mode.trim();
            if !trimmed.is_empty() && !available_modes_for(runtime_kind).contains(&trimmed) {
                return Err(OwnerError::BadRequest(
                    "unsupported mode for this agent's harness",
                ));
            }
        }
        if let Some(ref raw_secret) = req.secret {
            let trimmed = raw_secret.trim();
            if trimmed.len() > MAX_AGENT_SECRET_BYTES {
                return Err(OwnerError::BadRequest(
                    "secret exceeds maximum allowed length (4096 bytes)",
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

        let validated_binary = if req.clear_binary_path {
            Some(None)
        } else if let Some(ref bin) = req.binary_path {
            let trimmed = bin.trim();
            if trimmed.is_empty() {
                Some(None)
            } else {
                self.validate_binary_path(runtime_kind, host_kind, trimmed)?;
                Some(Some(trimmed.to_string()))
            }
        } else {
            None
        };

        let validated_ws_url = if req.clear_ws_url {
            Some(None)
        } else if let Some(ref ws) = req.ws_url {
            let trimmed = ws.trim();
            if trimmed.is_empty() {
                Some(None)
            } else {
                let managed_ports = self.active_managed_codex_ports();
                crate::owner::providers::validate_codex_ws_url_for_policy(
                    trimmed,
                    self.allow_local_external_ws,
                    &self.allowed_codex_ws_hosts,
                    &managed_ports,
                    false,
                )
                .await?;
                Some(Some(trimmed.to_string()))
            }
        } else {
            None
        };

        let validated_api_url = if req.clear_api_base_url {
            Some(None)
        } else if let Some(ref api) = req.api_base_url {
            let trimmed = api.trim();
            if trimmed.is_empty() {
                Some(None)
            } else {
                crate::owner::providers::validate_cursor_api_base_url_for_policy(
                    trimmed,
                    self.allow_insecure_local_urls,
                    &self.allowed_cursor_api_hosts,
                    false,
                )
                .await?;
                Some(Some(trimmed.to_string()))
            }
        } else {
            None
        };

        let lock = self.lock_for_agent(agent_id);
        let _guard = lock.lock().await;

        // Re-read agent under `lock_for_agent` so concurrent host or runtime reassignment fails
        // closed with `409 Conflict` instead of writing auth under a stale binding.
        let current_agent = owner
            .backend()
            .get_agent(&org_id, agent_id)
            .await?
            .ok_or(OwnerError::NotFound("agent not found"))?;
        if current_agent.runtime() != runtime_kind
            || effective_agent_host_id(&current_agent) != host_id
        {
            return Err(OwnerError::Conflict(
                "agent runtime or host assignment changed concurrently; retry",
            ));
        }

        let existing = owner
            .backend()
            .get_agent_harness_auth(&org_id, agent_id)
            .await?
            .filter(|r| r.runtime_kind == runtime_kind);
        let prev_mode = existing
            .as_ref()
            .map(|r| r.mode.as_str())
            .unwrap_or_else(|| default_mode_for(runtime_kind));
        let mode = req
            .mode
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| existing.as_ref().map(|r| r.mode.clone()))
            .unwrap_or_else(|| default_mode_for(runtime_kind).to_string());
        let mode_changed = mode != prev_mode;

        let mut cfg = existing
            .as_ref()
            .and_then(|r| {
                serde_json::from_value::<StoredAgentHarnessConfigJson>(r.config_json.clone()).ok()
            })
            .unwrap_or_default();
        let prev_binary = cfg.binary_path.clone();
        if let Some(bin) = validated_binary {
            cfg.binary_path = bin;
        }
        let binary_changed = cfg.binary_path != prev_binary;
        if let Some(ws) = validated_ws_url {
            cfg.ws_url = ws;
        }
        if let Some(api) = validated_api_url {
            cfg.api_base_url = api;
        }

        let (encrypted_secret_blob, secret_nonce) = if req.clear_secret {
            (None, None)
        } else if let Some(raw_secret) = req.secret {
            let trimmed = raw_secret.trim();
            if trimmed.is_empty() {
                (None, None)
            } else {
                let aad = agent_secret_aad(&org_id, agent_id, runtime_kind);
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

        let now = Utc::now();
        let switched_to_browser_mode =
            mode_changed && mode_supports_browser_auth(runtime_kind, &mode);
        let next_status = if mode == MODE_CLOUD_API {
            if encrypted_secret_blob.is_some() {
                Some(AgentHarnessAuthStatus::Connected.as_str().to_string())
            } else {
                Some(AgentHarnessAuthStatus::Unconfigured.as_str().to_string())
            }
        } else if mode == MODE_EXTERNAL_WS {
            if cfg.ws_url.is_some() {
                Some(AgentHarnessAuthStatus::Connected.as_str().to_string())
            } else {
                Some(AgentHarnessAuthStatus::Unconfigured.as_str().to_string())
            }
        } else if switched_to_browser_mode || binary_changed {
            Some(AgentHarnessAuthStatus::AuthRequired.as_str().to_string())
        } else {
            existing.as_ref().and_then(|r| r.last_status.clone())
        };

        let next_account_hint = if switched_to_browser_mode
            || binary_changed
            || matches!(mode.as_str(), MODE_CLOUD_API | MODE_EXTERNAL_WS)
        {
            None
        } else {
            existing.as_ref().and_then(|r| r.account_hint.clone())
        };

        let config_json = serde_json::to_value(&cfg).map_err(|_| OwnerError::Internal)?;
        let record = AgentHarnessAuthRecord {
            agent_id: agent_id.clone(),
            org_id: org_id.clone(),
            runtime_kind,
            mode,
            config_json,
            encrypted_secret_blob,
            secret_nonce,
            account_hint: next_account_hint,
            last_verified_at: if switched_to_browser_mode || binary_changed {
                None
            } else {
                existing.as_ref().and_then(|r| r.last_verified_at)
            },
            last_status: next_status,
            last_error: None,
            created_at: existing.as_ref().map(|r| r.created_at).unwrap_or(now),
            updated_at: now,
        };
        owner.backend().upsert_agent_harness_auth(&record).await?;
        self.bump_agent_auth_mutation_epoch(agent_id);
        if mode_changed || binary_changed {
            self.cleanup_agent_runtime_locked(agent_id).await;
        } else {
            self.evict_local_runtime_caches_for_agent(agent_id).await;
        }
        drop(_guard);

        self.get_agent_auth(owner, Some(org_id.as_str()), agent_id)
            .await
    }

    /// `POST /api/v1/agents/{agent_id}/auth/start` — starts official CLI browser-OAuth login on
    /// the agent's assigned host inside that agent's isolated `0700` home directory.
    pub async fn start_agent_auth(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        agent_id: &AgentId,
    ) -> Result<ProviderAuthSessionSnapshot, OwnerError> {
        let mutation_epoch = self.agent_auth_mutation_epoch(agent_id);
        let probe_epoch = self.agent_auth_probe_epoch(agent_id);
        let (org_id, agent, host_id, _host_name, host_kind, host_status) = self
            .resolve_agent_and_host(owner, requested_org_id, agent_id)
            .await?;
        let runtime_kind = agent.runtime();
        let existing = owner
            .backend()
            .get_agent_harness_auth(&org_id, agent_id)
            .await?
            .filter(|r| r.runtime_kind == runtime_kind);
        let mode = existing
            .as_ref()
            .map(|r| r.mode.clone())
            .unwrap_or_else(|| default_mode_for(runtime_kind).to_string());
        if !mode_supports_browser_auth(runtime_kind, &mode) {
            return Err(OwnerError::BadRequest(
                "browser OAuth sign-in is only supported in local CLI modes",
            ));
        }
        let cfg = existing
            .as_ref()
            .and_then(|r| {
                serde_json::from_value::<StoredAgentHarnessConfigJson>(r.config_json.clone()).ok()
            })
            .unwrap_or_default();

        if host_kind == HostKind::Remote {
            if host_status == HostConnectionStatus::Offline {
                return Err(OwnerError::Conflict(
                    "assigned remote host is currently offline",
                ));
            }
            let res = self
                .registry
                .call_rpc(
                    &host_id,
                    HostRpcRequest::AuthStart {
                        agent_id: agent_id.clone(),
                        runtime_kind,
                        binary_path: cfg.binary_path,
                    },
                    REMOTE_AUTH_RPC_TIMEOUT,
                )
                .await
                .map_err(map_host_rpc_err)?;
            return match res {
                HostRpcResponse::AuthStart { snapshot } => Ok(snapshot),
                _ => Err(OwnerError::ServiceUnavailable(
                    "unexpected response from remote host",
                )),
            };
        }

        let binary = effective_agent_binary(runtime_kind, &cfg);
        if !self.cli_transport().binary_exists(&binary) {
            return Err(OwnerError::Conflict(
                "CLI binary is not installed on Local Host",
            ));
        }
        let isolated_home = agent_isolated_home_dir(&self.data_dir, agent_id)?;
        ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_home).map_err(|_| {
            OwnerError::BadRequest("isolated agent home directory could not be secured")
        })?;

        let spec =
            build_official_login_spec(runtime_kind, binary.clone(), Some(isolated_home.clone()));
        let scope_key = agent_auth_scope_key(agent_id);
        let svc = self.clone();
        let owner_clone = owner.clone();
        let org_clone = org_id.clone();
        let agent_clone = agent_id.clone();
        let login_probe_ctx = AgentAuthProbeContext::from_snapshot(
            host_id.clone(),
            &mode,
            &cfg,
            existing.as_ref(),
            mutation_epoch,
            probe_epoch,
            true,
        );

        let on_completed: OnScopedAuthCompletedCallback = Arc::new(move |_scope, done_kind| {
            let svc = svc.clone();
            let owner_clone = owner_clone.clone();
            let org_clone = org_clone.clone();
            let agent_clone = agent_clone.clone();
            let login_probe_ctx = login_probe_ctx.clone();
            let binary = binary.clone();
            let isolated_home = isolated_home.clone();
            Box::pin(async move {
                let status_spec =
                    build_official_status_spec(done_kind, binary, Some(isolated_home));
                let account_hint = match svc.cli_transport().run_command(status_spec).await {
                    Ok(out) => extract_account_hint(done_kind, &out),
                    Err(_) => None,
                };
                svc.persist_agent_auth_probe_status(
                    &owner_clone,
                    &org_clone,
                    &agent_clone,
                    done_kind,
                    &login_probe_ctx,
                    AgentHarnessAuthStatus::Connected,
                    account_hint,
                    None,
                )
                .await;
                Ok(())
            })
        });

        self.auth_manager
            .start_login_scoped(scope_key, spec, Some(on_completed))
            .await
            .map_err(map_provider_auth_err)
    }

    /// `GET /api/v1/agents/{agent_id}/auth/status` — polls live browser-OAuth session snapshot.
    pub async fn get_agent_auth_status(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        agent_id: &AgentId,
    ) -> Result<AgentAuthStatusResponse, OwnerError> {
        let mutation_epoch = self.agent_auth_mutation_epoch(agent_id);
        let probe_epoch = self.agent_auth_probe_epoch(agent_id);
        let (org_id, agent, host_id, _host_name, host_kind, host_status) = self
            .resolve_agent_and_host(owner, requested_org_id, agent_id)
            .await?;
        let runtime_kind = agent.runtime();
        let existing = owner
            .backend()
            .get_agent_harness_auth(&org_id, agent_id)
            .await?
            .filter(|r| r.runtime_kind == runtime_kind);
        let cfg = existing
            .as_ref()
            .and_then(|r| {
                serde_json::from_value::<StoredAgentHarnessConfigJson>(r.config_json.clone()).ok()
            })
            .unwrap_or_default();
        let mode = existing
            .as_ref()
            .map(|r| r.mode.clone())
            .unwrap_or_else(|| default_mode_for(runtime_kind).to_string());

        if host_kind == HostKind::Remote {
            if host_status == HostConnectionStatus::Offline {
                return Ok(AgentAuthStatusResponse {
                    agent_id: agent_id.clone(),
                    runtime_kind,
                    host_id,
                    host_status: HostConnectionStatus::Offline,
                    status: AgentHarnessAuthStatus::HostOffline,
                    account_hint: existing.as_ref().and_then(|r| r.account_hint.clone()),
                    session: None,
                });
            }
            let mut status_probe_ctx = AgentAuthProbeContext::from_snapshot(
                host_id.clone(),
                &mode,
                &cfg,
                existing.as_ref(),
                mutation_epoch,
                probe_epoch,
                false,
            );
            let res = self
                .registry
                .call_rpc(
                    &host_id,
                    HostRpcRequest::AuthStatus {
                        agent_id: agent_id.clone(),
                        runtime_kind,
                        binary_path: cfg.binary_path.clone(),
                    },
                    REMOTE_AUTH_RPC_TIMEOUT,
                )
                .await;
            return match res {
                Ok(HostRpcResponse::AuthStatus {
                    snapshot,
                    binary_found,
                    authenticated,
                    account_hint,
                }) => {
                    let oauth_completed = matches!(
                        snapshot,
                        Some(ref s) if s.status == ProviderAuthSessionState::Completed
                    );
                    status_probe_ctx.is_oauth_completion = oauth_completed;
                    let status = if !binary_found {
                        AgentHarnessAuthStatus::BinaryMissing
                    } else if authenticated || oauth_completed {
                        AgentHarnessAuthStatus::Connected
                    } else {
                        AgentHarnessAuthStatus::AuthRequired
                    };
                    let safe_hint = sanitize_opt_meta(account_hint, 200);
                    if status == AgentHarnessAuthStatus::Connected {
                        self.persist_agent_auth_probe_status(
                            owner,
                            &org_id,
                            agent_id,
                            runtime_kind,
                            &status_probe_ctx,
                            AgentHarnessAuthStatus::Connected,
                            safe_hint.clone(),
                            None,
                        )
                        .await;
                    }
                    Ok(AgentAuthStatusResponse {
                        agent_id: agent_id.clone(),
                        runtime_kind,
                        host_id,
                        host_status: HostConnectionStatus::Online,
                        status,
                        account_hint: safe_hint,
                        session: snapshot,
                    })
                }
                Err(HostRegistryError::HostOffline) => Ok(AgentAuthStatusResponse {
                    agent_id: agent_id.clone(),
                    runtime_kind,
                    host_id,
                    host_status: HostConnectionStatus::Offline,
                    status: AgentHarnessAuthStatus::HostOffline,
                    account_hint: existing.as_ref().and_then(|r| r.account_hint.clone()),
                    session: None,
                }),
                Err(err) => Err(map_host_rpc_err(err)),
                Ok(_) => Err(OwnerError::ServiceUnavailable(
                    "unexpected response from remote host",
                )),
            };
        }

        let session = self
            .auth_manager
            .get_status_scoped(&agent_auth_scope_key(agent_id), runtime_kind);
        let refreshed = owner
            .backend()
            .get_agent_harness_auth(&org_id, agent_id)
            .await?
            .filter(|r| r.runtime_kind == runtime_kind);
        let status = refreshed
            .as_ref()
            .and_then(|r| r.last_status.as_deref())
            .and_then(AgentHarnessAuthStatus::from_db_str)
            .unwrap_or(AgentHarnessAuthStatus::AuthRequired);

        Ok(AgentAuthStatusResponse {
            agent_id: agent_id.clone(),
            runtime_kind,
            host_id,
            host_status,
            status,
            account_hint: refreshed.as_ref().and_then(|r| r.account_hint.clone()),
            session,
        })
    }

    /// `POST /api/v1/agents/{agent_id}/auth/submit-code` — forwards user-pasted code (never logged).
    pub async fn submit_agent_auth_code(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        agent_id: &AgentId,
        code: SecretToken,
    ) -> Result<ProviderAuthSessionSnapshot, OwnerError> {
        let (_org_id, agent, host_id, _host_name, host_kind, host_status) = self
            .resolve_agent_and_host(owner, requested_org_id, agent_id)
            .await?;
        let runtime_kind = agent.runtime();

        if host_kind == HostKind::Remote {
            if host_status == HostConnectionStatus::Offline {
                return Err(OwnerError::Conflict(
                    "assigned remote host is currently offline",
                ));
            }
            let res = self
                .registry
                .call_rpc(
                    &host_id,
                    HostRpcRequest::AuthSubmitCode {
                        agent_id: agent_id.clone(),
                        runtime_kind,
                        code: code.expose().to_string(),
                    },
                    REMOTE_AUTH_RPC_TIMEOUT,
                )
                .await
                .map_err(map_host_rpc_err)?;
            return match res {
                HostRpcResponse::AuthSubmitCode { snapshot } => Ok(snapshot),
                _ => Err(OwnerError::ServiceUnavailable(
                    "unexpected response from remote host",
                )),
            };
        }

        self.auth_manager
            .submit_code_scoped(&agent_auth_scope_key(agent_id), runtime_kind, code)
            .map_err(map_provider_auth_err)
    }

    /// `POST /api/v1/agents/{agent_id}/auth/cancel` — cancels active login session on the host.
    pub async fn cancel_agent_auth(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        agent_id: &AgentId,
        expected_session_id: Option<&str>,
    ) -> Result<ProviderAuthSessionSnapshot, OwnerError> {
        let (_org_id, agent, host_id, _host_name, host_kind, host_status) = self
            .resolve_agent_and_host(owner, requested_org_id, agent_id)
            .await?;
        let runtime_kind = agent.runtime();

        if host_kind == HostKind::Remote {
            if host_status == HostConnectionStatus::Offline {
                return Err(OwnerError::Conflict(
                    "assigned remote host is currently offline",
                ));
            }
            let res = self
                .registry
                .call_rpc(
                    &host_id,
                    HostRpcRequest::AuthCancel {
                        agent_id: agent_id.clone(),
                        runtime_kind,
                        session_id: expected_session_id.map(str::to_string),
                    },
                    REMOTE_AUTH_RPC_TIMEOUT,
                )
                .await
                .map_err(map_host_rpc_err)?;
            return match res {
                HostRpcResponse::AuthCancel { snapshot } => Ok(snapshot),
                _ => Err(OwnerError::ServiceUnavailable(
                    "unexpected response from remote host",
                )),
            };
        }

        self.auth_manager
            .cancel_scoped(
                &agent_auth_scope_key(agent_id),
                runtime_kind,
                expected_session_id,
            )
            .await
            .map_err(map_provider_auth_err)
    }

    /// `POST /api/v1/agents/{agent_id}/auth/test` — runs non-destructive connectivity/auth probe.
    pub async fn test_agent_auth(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        agent_id: &AgentId,
    ) -> Result<AgentHarnessAuthItem, OwnerError> {
        let mutation_epoch = self.agent_auth_mutation_epoch(agent_id);
        let probe_epoch = self.agent_auth_probe_epoch(agent_id);
        let (org_id, agent, host_id, host_name, host_kind, host_status) = self
            .resolve_agent_and_host(owner, requested_org_id, agent_id)
            .await?;
        let runtime_kind = agent.runtime();
        let existing = owner
            .backend()
            .get_agent_harness_auth(&org_id, agent_id)
            .await?
            .filter(|r| r.runtime_kind == runtime_kind);
        let cfg = existing
            .as_ref()
            .and_then(|r| {
                serde_json::from_value::<StoredAgentHarnessConfigJson>(r.config_json.clone()).ok()
            })
            .unwrap_or_default();
        let mode = existing
            .as_ref()
            .map(|r| r.mode.clone())
            .unwrap_or_else(|| default_mode_for(runtime_kind).to_string());
        let probe_ctx = AgentAuthProbeContext::from_snapshot(
            host_id.clone(),
            &mode,
            &cfg,
            existing.as_ref(),
            mutation_epoch,
            probe_epoch,
            false,
        );

        if host_kind == HostKind::Remote && host_status == HostConnectionStatus::Offline {
            let offline_err = Some(format!("Host `{host_name}` is currently offline."));
            let persisted = self
                .persist_agent_auth_probe_status(
                    owner,
                    &org_id,
                    agent_id,
                    runtime_kind,
                    &probe_ctx,
                    AgentHarnessAuthStatus::HostOffline,
                    existing.as_ref().and_then(|r| r.account_hint.clone()),
                    offline_err.clone(),
                )
                .await;
            return Ok(self.build_agent_auth_item_from_state(
                agent.id(),
                org_id,
                host_id,
                host_name,
                host_kind,
                HostConnectionStatus::Offline,
                runtime_kind,
                persisted.as_ref(),
                &mode,
                &cfg,
                AgentHarnessAuthStatus::HostOffline,
                false,
                offline_err,
            ));
        }

        let (status, account_hint, last_error) = if mode_supports_browser_auth(runtime_kind, &mode)
        {
            if host_kind == HostKind::Remote {
                match self
                    .registry
                    .call_rpc(
                        &host_id,
                        HostRpcRequest::AuthProbe {
                            agent_id: agent_id.clone(),
                            runtime_kind,
                            binary_path: cfg.binary_path.clone(),
                        },
                        REMOTE_AUTH_RPC_TIMEOUT,
                    )
                    .await
                {
                    Ok(HostRpcResponse::AuthProbe {
                        binary_found,
                        authenticated,
                        account_hint,
                        error,
                    }) => {
                        let safe_hint = sanitize_opt_meta(account_hint, 200);
                        let safe_error = error.map(|e| sanitize_msg(&e));
                        let st = if !binary_found {
                            AgentHarnessAuthStatus::BinaryMissing
                        } else if safe_error.is_some() {
                            AgentHarnessAuthStatus::Error
                        } else if authenticated {
                            AgentHarnessAuthStatus::Connected
                        } else {
                            AgentHarnessAuthStatus::AuthRequired
                        };
                        (st, safe_hint, safe_error)
                    }
                    Err(HostRegistryError::HostOffline) => (
                        AgentHarnessAuthStatus::HostOffline,
                        None,
                        Some(format!("Host `{host_name}` went offline during probe.")),
                    ),
                    Err(err) => (
                        AgentHarnessAuthStatus::Error,
                        None,
                        Some(sanitize_msg(&err.to_string())),
                    ),
                    Ok(_) => (
                        AgentHarnessAuthStatus::Error,
                        None,
                        Some("Unexpected response from remote host.".to_string()),
                    ),
                }
            } else {
                let binary = effective_agent_binary(runtime_kind, &cfg);
                if !self.cli_transport().binary_exists(&binary) {
                    (
                        AgentHarnessAuthStatus::BinaryMissing,
                        None,
                        Some(format!("CLI binary `{binary}` was not found on PATH.")),
                    )
                } else {
                    let isolated_home = agent_isolated_home_dir(&self.data_dir, agent_id)?;
                    ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_home)
                        .map_err(|_| {
                            OwnerError::BadRequest(
                                "isolated agent home directory could not be secured",
                            )
                        })?;
                    let spec =
                        build_official_status_spec(runtime_kind, binary, Some(isolated_home));
                    match self.cli_transport().run_command(spec).await {
                        Ok(out) => {
                            if is_cli_authenticated(runtime_kind, &out) {
                                (
                                    AgentHarnessAuthStatus::Connected,
                                    extract_account_hint(runtime_kind, &out),
                                    None,
                                )
                            } else {
                                (AgentHarnessAuthStatus::AuthRequired, None, None)
                            }
                        }
                        Err(ProviderAuthError::BinaryNotFound(bin)) => (
                            AgentHarnessAuthStatus::BinaryMissing,
                            None,
                            Some(format!("CLI binary `{bin}` was not found.")),
                        ),
                        Err(err) => (
                            AgentHarnessAuthStatus::Error,
                            None,
                            Some(sanitize_msg(&err.to_string())),
                        ),
                    }
                }
            }
        } else if mode == MODE_CLOUD_API {
            if existing
                .as_ref()
                .is_some_and(|r| r.encrypted_secret_blob.is_some())
            {
                (AgentHarnessAuthStatus::Connected, None, None)
            } else {
                (
                    AgentHarnessAuthStatus::Unconfigured,
                    None,
                    Some("Cursor Cloud API key is not configured.".to_string()),
                )
            }
        } else if mode == MODE_EXTERNAL_WS {
            if cfg.ws_url.is_some() {
                (AgentHarnessAuthStatus::Connected, None, None)
            } else {
                (
                    AgentHarnessAuthStatus::Unconfigured,
                    None,
                    Some("External WebSocket URL is not configured.".to_string()),
                )
            }
        } else {
            (AgentHarnessAuthStatus::Unconfigured, None, None)
        };

        let persisted = self
            .persist_agent_auth_probe_status(
                owner,
                &org_id,
                agent_id,
                runtime_kind,
                &probe_ctx,
                status,
                account_hint,
                last_error.clone(),
            )
            .await;

        let binary_found = status != AgentHarnessAuthStatus::BinaryMissing
            && status != AgentHarnessAuthStatus::HostOffline;
        let final_host_status = if status == AgentHarnessAuthStatus::HostOffline {
            HostConnectionStatus::Offline
        } else {
            host_status
        };
        Ok(self.build_agent_auth_item_from_state(
            agent.id(),
            org_id,
            host_id,
            host_name,
            host_kind,
            final_host_status,
            runtime_kind,
            persisted.as_ref(),
            &mode,
            &cfg,
            status,
            binary_found,
            last_error,
        ))
    }

    /// `DELETE /api/v1/agents/{agent_id}/auth` — official CLI **Sign Out** on the agent's host +
    /// clears any saved API key/status.
    pub async fn sign_out_agent_auth(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        agent_id: &AgentId,
    ) -> Result<AgentHarnessAuthItem, OwnerError> {
        let (org_id, agent, host_id, host_name, host_kind, host_status) = self
            .resolve_agent_and_host(owner, requested_org_id, agent_id)
            .await?;
        let runtime_kind = agent.runtime();

        let lock = self.lock_for_agent(agent_id);
        let _guard = lock.lock().await;

        // Re-read agent under `lock_for_agent` so concurrent host or runtime reassignment fails
        // closed with `409 Conflict` instead of signing out under a stale binding.
        let current_agent = owner
            .backend()
            .get_agent(&org_id, agent_id)
            .await?
            .ok_or(OwnerError::NotFound("agent not found"))?;
        if current_agent.runtime() != runtime_kind
            || effective_agent_host_id(&current_agent) != host_id
        {
            return Err(OwnerError::Conflict(
                "agent runtime or host assignment changed concurrently; retry",
            ));
        }

        let existing = owner
            .backend()
            .get_agent_harness_auth(&org_id, agent_id)
            .await?
            .filter(|r| r.runtime_kind == runtime_kind);
        let cfg = existing
            .as_ref()
            .and_then(|r| {
                serde_json::from_value::<StoredAgentHarnessConfigJson>(r.config_json.clone()).ok()
            })
            .unwrap_or_default();
        let mode = existing
            .as_ref()
            .map(|r| r.mode.clone())
            .unwrap_or_else(|| default_mode_for(runtime_kind).to_string());

        let mut logout_error: Option<String> = None;
        let mut binary_found = true;
        if host_kind == HostKind::Remote {
            if mode_supports_browser_auth(runtime_kind, &mode) {
                if host_status == HostConnectionStatus::Offline {
                    return Err(OwnerError::Conflict(
                        "assigned remote host is currently offline; reconnect it to sign out",
                    ));
                }
                match self
                    .registry
                    .call_rpc(
                        &host_id,
                        HostRpcRequest::AuthLogout {
                            agent_id: agent_id.clone(),
                            runtime_kind,
                            binary_path: cfg.binary_path.clone(),
                        },
                        REMOTE_AUTH_RPC_TIMEOUT,
                    )
                    .await
                {
                    Ok(HostRpcResponse::AuthLogout {
                        binary_found: bf,
                        error,
                        ..
                    }) => {
                        binary_found = bf;
                        logout_error = error.map(|e| sanitize_msg(&e));
                    }
                    Err(HostRegistryError::HostOffline) => {
                        return Err(OwnerError::Conflict(
                            "assigned remote host disconnected during sign-out",
                        ));
                    }
                    Err(err) => {
                        logout_error = Some(sanitize_msg(&err.to_string()));
                    }
                    Ok(_) => {}
                }
            }
        } else {
            self.cleanup_agent_runtime_locked(agent_id).await;
            if mode_supports_browser_auth(runtime_kind, &mode) {
                let binary = effective_agent_binary(runtime_kind, &cfg);
                binary_found = self.cli_transport().binary_exists(&binary);
                let isolated_home = agent_isolated_home_dir(&self.data_dir, agent_id)?;
                let (_ok, err) = run_isolated_cli_logout(
                    self.cli_transport().as_ref(),
                    &self.data_dir,
                    &isolated_home,
                    runtime_kind,
                    &binary,
                )
                .await;
                logout_error = err.map(|e| sanitize_msg(&e));
            }
        }

        let next_status = if logout_error.is_some() {
            AgentHarnessAuthStatus::Error
        } else if mode_supports_browser_auth(runtime_kind, &mode) {
            if !binary_found {
                AgentHarnessAuthStatus::BinaryMissing
            } else {
                AgentHarnessAuthStatus::AuthRequired
            }
        } else {
            AgentHarnessAuthStatus::Unconfigured
        };

        let now = Utc::now();
        let config_json = serde_json::to_value(&cfg).map_err(|_| OwnerError::Internal)?;
        let record = AgentHarnessAuthRecord {
            agent_id: agent_id.clone(),
            org_id: org_id.clone(),
            runtime_kind,
            mode: mode.clone(),
            config_json,
            encrypted_secret_blob: None,
            secret_nonce: None,
            account_hint: None,
            last_verified_at: Some(now),
            last_status: Some(next_status.as_str().to_string()),
            last_error: logout_error.clone(),
            created_at: existing.as_ref().map(|r| r.created_at).unwrap_or(now),
            updated_at: now,
        };
        let saved = owner.backend().upsert_agent_harness_auth(&record).await?;
        self.bump_agent_auth_mutation_epoch(agent_id);
        self.evict_local_runtime_caches_for_agent(agent_id).await;
        drop(_guard);

        Ok(self.build_agent_auth_item_from_state(
            agent.id(),
            org_id,
            host_id,
            host_name,
            host_kind,
            host_status,
            runtime_kind,
            Some(&saved),
            &mode,
            &cfg,
            next_status,
            binary_found,
            logout_error,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn build_agent_auth_item_from_state(
        &self,
        agent_id: &AgentId,
        org_id: OrgId,
        host_id: HostId,
        host_name: String,
        host_kind: HostKind,
        host_status: HostConnectionStatus,
        runtime_kind: RuntimeKind,
        record: Option<&AgentHarnessAuthRecord>,
        mode: &str,
        cfg: &StoredAgentHarnessConfigJson,
        status: AgentHarnessAuthStatus,
        binary_found: bool,
        last_error: Option<String>,
    ) -> AgentHarnessAuthItem {
        let supports_browser = mode_supports_browser_auth(runtime_kind, mode);
        let binary = effective_agent_binary(runtime_kind, cfg);
        let has_saved_secret = record.is_some_and(|r| r.encrypted_secret_blob.is_some());
        let active_auth_session = if host_kind == HostKind::Local {
            self.auth_manager
                .get_status_scoped(&agent_auth_scope_key(agent_id), runtime_kind)
                .filter(|s| s.status.is_active())
        } else {
            None
        };
        AgentHarnessAuthItem {
            agent_id: agent_id.clone(),
            org_id,
            host_id,
            host_name,
            host_kind,
            host_status,
            runtime_kind,
            display_name: display_name_for(runtime_kind).to_string(),
            status,
            mode: mode.to_string(),
            available_modes: available_modes_for(runtime_kind)
                .iter()
                .map(|m| (*m).to_string())
                .collect(),
            binary_found,
            has_saved_secret,
            supports_browser_auth: supports_browser,
            capabilities: capabilities_for_mode(runtime_kind, mode),
            binary_path: Some(binary),
            ws_url: cfg.ws_url.clone(),
            api_base_url: cfg.api_base_url.clone().or_else(|| {
                (runtime_kind == RuntimeKind::CursorCloud && mode == MODE_CLOUD_API)
                    .then(|| DEFAULT_CURSOR_CLOUD_API_URL.to_string())
            }),
            account_hint: record.and_then(|r| r.account_hint.clone()),
            last_verified_at: record.and_then(|r| r.last_verified_at),
            last_error: last_error.or_else(|| record.and_then(|r| r.last_error.clone())),
            active_auth_session,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn persist_agent_auth_probe_status(
        &self,
        owner: &OwnerService,
        org_id: &OrgId,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        probe_ctx: &AgentAuthProbeContext,
        status: AgentHarnessAuthStatus,
        account_hint: Option<String>,
        last_error: Option<String>,
    ) -> Option<AgentHarnessAuthRecord> {
        let lock = self.lock_for_agent(agent_id);
        let _guard = lock.lock().await;
        // Verify the agent still exists and has not switched runtime_kind or host_id while probing.
        let current_agent = owner
            .backend()
            .get_agent(org_id, agent_id)
            .await
            .ok()
            .flatten()?;
        if current_agent.runtime() != runtime_kind
            || effective_agent_host_id(&current_agent) != probe_ctx.expected_host_id
        {
            return None;
        }
        // Guard against explicit auth mutations (`PUT /auth`, `DELETE /auth`, or host/runtime
        // reassignment cleanup) without letting routine probes clobber an in-flight OAuth login.
        if self.agent_auth_mutation_epoch(agent_id) != probe_ctx.expected_mutation_epoch {
            return None;
        }
        // Routine probes also check `auth_probe_epochs` so a slower earlier probe (e.g.
        // `AuthRequired`) can never overwrite a completed OAuth `Connected` write or newer probe.
        if !probe_ctx.is_oauth_completion
            && self.agent_auth_probe_epoch(agent_id) != probe_ctx.expected_probe_epoch
        {
            return None;
        }
        let existing = owner
            .backend()
            .get_agent_harness_auth(org_id, agent_id)
            .await
            .ok()
            .flatten()
            .filter(|r| r.runtime_kind == runtime_kind);
        if probe_ctx.had_existing_row && existing.is_none() {
            return None;
        }
        if let Some(ref cur) = existing
            && (cur.mode != probe_ctx.expected_mode
                || cur.config_json != probe_ctx.expected_config_json)
        {
            return None;
        }
        let was_connected = existing.as_ref().and_then(|r| r.last_status.as_deref())
            == Some(AgentHarnessAuthStatus::Connected.as_str());
        let now = Utc::now();
        let effective_cfg_json = existing
            .as_ref()
            .map(|r| r.config_json.clone())
            .unwrap_or_else(|| probe_ctx.expected_config_json.clone());
        let effective_mode = existing
            .as_ref()
            .map(|r| r.mode.clone())
            .unwrap_or_else(|| probe_ctx.expected_mode.clone());
        let safe_hint = sanitize_opt_meta(account_hint, 200);
        let safe_error = last_error.map(|e| sanitize_msg(&e));
        let next_hint = match status {
            AgentHarnessAuthStatus::Connected => {
                safe_hint.or_else(|| existing.as_ref().and_then(|r| r.account_hint.clone()))
            }
            AgentHarnessAuthStatus::HostOffline => existing
                .as_ref()
                .and_then(|r| r.account_hint.clone())
                .or(safe_hint),
            _ => None,
        };
        let record = AgentHarnessAuthRecord {
            agent_id: agent_id.clone(),
            org_id: org_id.clone(),
            runtime_kind,
            mode: effective_mode,
            config_json: effective_cfg_json,
            encrypted_secret_blob: existing
                .as_ref()
                .and_then(|r| r.encrypted_secret_blob.clone()),
            secret_nonce: existing.as_ref().and_then(|r| r.secret_nonce.clone()),
            account_hint: next_hint,
            last_verified_at: Some(now),
            last_status: Some(status.as_str().to_string()),
            last_error: safe_error,
            created_at: existing.as_ref().map(|r| r.created_at).unwrap_or(now),
            updated_at: now,
        };
        let saved = owner
            .backend()
            .upsert_agent_harness_auth(&record)
            .await
            .ok()?;
        self.bump_agent_auth_probe_epoch(agent_id);
        if status != AgentHarnessAuthStatus::Connected {
            self.evict_local_runtime_caches_for_agent(agent_id).await;
        } else if !was_connected || probe_ctx.is_oauth_completion {
            let mut cache = self
                .local_acp_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let epoch = cache.agent_epochs.entry(agent_id.clone()).or_insert(0);
            *epoch = epoch.saturating_add(1);
        }
        Some(saved)
    }

    // -----------------------------------------------------------------------
    // Live Chat Runtime Resolution & Remote Operations
    // -----------------------------------------------------------------------

    fn snapshot_local_acp_cache_epochs(&self, agent_id: &AgentId) -> Option<(u64, u64, u64, u64)> {
        let cache = self
            .local_acp_providers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if cache.shutting_down {
            return None;
        }
        let agent_epoch = cache.agent_epochs.get(agent_id).copied().unwrap_or(0);
        let acp_mode_epoch = cache.acp_mode_epochs.get(agent_id).copied().unwrap_or(0);
        let codex_mode_epoch = cache.codex_mode_epochs.get(agent_id).copied().unwrap_or(0);
        Some((
            cache.global_epoch,
            agent_epoch,
            acp_mode_epoch,
            codex_mode_epoch,
        ))
    }

    fn ensure_local_cache_epochs_current(
        &self,
        agent_id: &AgentId,
        expected_global: u64,
        expected_agent: u64,
        expected_codex_mode: Option<u64>,
    ) -> bool {
        let cache = self
            .local_acp_providers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let current_agent_epoch = cache.agent_epochs.get(agent_id).copied().unwrap_or(0);
        let current_codex_mode_epoch = cache.codex_mode_epochs.get(agent_id).copied().unwrap_or(0);
        !cache.shutting_down
            && cache.global_epoch == expected_global
            && current_agent_epoch == expected_agent
            && expected_codex_mode.is_none_or(|exp| current_codex_mode_epoch == exp)
    }

    /// Evicts any cached local ACP provider (and, when `evict_managed_codex` is set, any managed
    /// Codex supervisor) for `(org_id, agent_id)` when transitioning to a non-ACP mode, bumping
    /// `acp_mode_epochs` (and `codex_mode_epochs` when `evict_managed_codex` is set) so racing
    /// resolutions cannot repopulate stale entries. Fails closed (`false`) without mutating cache
    /// state if `shutting_down` is latched or the checked epochs have already changed.
    async fn evict_local_acp_for_mode_switch(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        expected_global: u64,
        expected_agent: u64,
        expected_codex_mode: Option<u64>,
        evict_managed_codex: bool,
    ) -> bool {
        let (removed, removed_codex) = {
            let mut cache = self
                .local_acp_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let current_agent_epoch = cache.agent_epochs.get(agent_id).copied().unwrap_or(0);
            let current_codex_mode_epoch =
                cache.codex_mode_epochs.get(agent_id).copied().unwrap_or(0);
            if cache.shutting_down
                || cache.global_epoch != expected_global
                || current_agent_epoch != expected_agent
                || expected_codex_mode.is_some_and(|exp| current_codex_mode_epoch != exp)
            {
                return false;
            }
            let acp_mode_epoch = cache.acp_mode_epochs.entry(agent_id.clone()).or_insert(0);
            *acp_mode_epoch = acp_mode_epoch.saturating_add(1);
            let removed = cache.entries.remove(&(org_id.clone(), agent_id.clone()));
            let removed_codex = if evict_managed_codex {
                let codex_mode_epoch = cache.codex_mode_epochs.entry(agent_id.clone()).or_insert(0);
                *codex_mode_epoch = codex_mode_epoch.saturating_add(1);
                self.managed_codex_agents
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(agent_id)
            } else {
                None
            };
            (removed, removed_codex)
        };
        if let Some(entry) = removed {
            entry.provider.evict_all_sessions().await;
        }
        if let Some(sup) = removed_codex {
            sup.shutdown().await;
        }
        true
    }

    async fn lookup_cached_local_acp_provider(
        &self,
        cache_key: &(OrgId, AgentId),
        expected_epochs: (u64, u64, u64),
        fingerprint: &LocalAcpProviderFingerprint,
    ) -> Result<Option<Arc<dyn HarnessProvider>>, ()> {
        let (matched, stale_codex) = {
            let mut cache = self
                .local_acp_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let current_agent_epoch = cache.agent_epochs.get(&cache_key.1).copied().unwrap_or(0);
            let current_acp_mode_epoch = cache
                .acp_mode_epochs
                .get(&cache_key.1)
                .copied()
                .unwrap_or(0);
            if cache.shutting_down
                || cache.global_epoch != expected_epochs.0
                || current_agent_epoch != expected_epochs.1
                || current_acp_mode_epoch != expected_epochs.2
            {
                return Err(());
            }
            let codex_mode_epoch = cache
                .codex_mode_epochs
                .entry(cache_key.1.clone())
                .or_insert(0);
            *codex_mode_epoch = codex_mode_epoch.saturating_add(1);
            let stale_codex = self
                .managed_codex_agents
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&cache_key.1);
            let matched = cache
                .entries
                .get(cache_key)
                .filter(|entry| &entry.fingerprint == fingerprint)
                .map(|entry| Arc::clone(&entry.provider));
            (matched, stale_codex)
        };
        if let Some(sup) = stale_codex {
            sup.shutdown().await;
            let cache = self
                .local_acp_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let current_agent_epoch = cache.agent_epochs.get(&cache_key.1).copied().unwrap_or(0);
            let current_acp_mode_epoch = cache
                .acp_mode_epochs
                .get(&cache_key.1)
                .copied()
                .unwrap_or(0);
            if cache.shutting_down
                || cache.global_epoch != expected_epochs.0
                || current_agent_epoch != expected_epochs.1
                || current_acp_mode_epoch != expected_epochs.2
            {
                return Err(());
            }
        }
        Ok(matched)
    }

    /// Resolves the live [`HarnessProvider`] for an agent based on its assigned host & per-agent
    /// single-harness auth record:
    /// - Remote linked host -> ALWAYS returns [`ResolvedAgentHarness::Resolved`] with
    ///   [`RemoteHostHarnessProvider`] (fails cleanly if offline).
    /// - Local Host with an `agent_harness_auth` row -> returns [`ResolvedAgentHarness::Resolved`]
    ///   when `connected`, or [`ResolvedAgentHarness::AuthRequired`] (fail closed, NEVER falling
    ///   back to shared org/env credentials) when signed out, unauthenticated, or misconfigured.
    /// - Local Host with no `agent_harness_auth` row -> [`ResolvedAgentHarness::LegacyFallback`]
    ///   for unmigrated or mock legacy setups.
    async fn cache_local_acp_provider(
        &self,
        cache_key: (OrgId, AgentId),
        expected_epochs: (u64, u64, u64),
        fingerprint: LocalAcpProviderFingerprint,
        candidate: Arc<dyn HarnessProvider>,
    ) -> Option<Arc<dyn HarnessProvider>> {
        let (resolved, displaced, displaced_codex) = {
            let mut cache = self
                .local_acp_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let current_agent_epoch = cache.agent_epochs.get(&cache_key.1).copied().unwrap_or(0);
            let current_acp_mode_epoch = cache
                .acp_mode_epochs
                .get(&cache_key.1)
                .copied()
                .unwrap_or(0);
            if cache.shutting_down
                || cache.global_epoch != expected_epochs.0
                || current_agent_epoch != expected_epochs.1
                || current_acp_mode_epoch != expected_epochs.2
            {
                // Auth or runtime state changed concurrently (e.g. sign-out, failed auth probe,
                // config update, mode switch, cleanup, or shutdown); skip caching and fail closed.
                (None, None, None)
            } else {
                let codex_mode_epoch = cache
                    .codex_mode_epochs
                    .entry(cache_key.1.clone())
                    .or_insert(0);
                *codex_mode_epoch = codex_mode_epoch.saturating_add(1);
                let displaced_codex = self
                    .managed_codex_agents
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&cache_key.1);
                if let Some(existing) = cache.entries.get(&cache_key)
                    && existing.fingerprint == fingerprint
                {
                    (Some(Arc::clone(&existing.provider)), None, displaced_codex)
                } else {
                    let prev = cache.entries.insert(
                        cache_key.clone(),
                        CachedLocalAcpProvider {
                            fingerprint,
                            provider: Arc::clone(&candidate),
                        },
                    );
                    (
                        Some(candidate),
                        prev.map(|entry| entry.provider),
                        displaced_codex,
                    )
                }
            }
        };
        if displaced.is_some() || displaced_codex.is_some() {
            if let Some(old_provider) = displaced {
                old_provider.evict_all_sessions().await;
            }
            if let Some(old_codex) = displaced_codex {
                old_codex.shutdown().await;
            }
            let cache = self
                .local_acp_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let current_agent_epoch = cache.agent_epochs.get(&cache_key.1).copied().unwrap_or(0);
            let current_acp_mode_epoch = cache
                .acp_mode_epochs
                .get(&cache_key.1)
                .copied()
                .unwrap_or(0);
            if cache.shutting_down
                || cache.global_epoch != expected_epochs.0
                || current_agent_epoch != expected_epochs.1
                || current_acp_mode_epoch != expected_epochs.2
            {
                return None;
            }
        }
        resolved
    }

    pub async fn resolve_harness_provider_for_agent(
        &self,
        owner: &OwnerService,
        org_id: &OrgId,
        agent: &Agent,
    ) -> ResolvedAgentHarness {
        let Some(cache_epochs) = self.snapshot_local_acp_cache_epochs(agent.id()) else {
            return ResolvedAgentHarness::AuthRequired(
                "Host service is shutting down.".to_string(),
            );
        };
        let runtime_kind = agent.runtime();
        let host_id = effective_agent_host_id(agent);
        let auth_rec = match owner
            .backend()
            .get_agent_harness_auth(org_id, agent.id())
            .await
        {
            Ok(record) => record.filter(|r| r.runtime_kind == runtime_kind),
            Err(err) => {
                tracing::warn!(agent_id = %agent.id(), error = ?err, "failed to load harness credentials");
                return ResolvedAgentHarness::AuthRequired(
                    "Unable to verify agent harness configuration. Retry this turn.".into(),
                );
            }
        };
        let cfg = auth_rec
            .as_ref()
            .and_then(|r| {
                serde_json::from_value::<StoredAgentHarnessConfigJson>(r.config_json.clone()).ok()
            })
            .unwrap_or_default();
        let mode = auth_rec
            .as_ref()
            .map(|r| r.mode.clone())
            .unwrap_or_else(|| default_mode_for(runtime_kind).to_string());
        let decrypted_secret = auth_rec.as_ref().and_then(|r| {
            self.decrypt_agent_secret(org_id, agent.id(), runtime_kind, r)
                .ok()
                .flatten()
        });

        if !host_id.is_local() {
            self.evict_local_runtime_caches_if_epochs_match(
                agent.id(),
                cache_epochs.0,
                cache_epochs.1,
            )
            .await;
            let host_name = match owner.backend().get_linked_host(org_id, &host_id).await {
                Ok(record) => record
                    .map(|h| h.name)
                    .unwrap_or_else(|| host_id.as_str().to_string()),
                Err(err) => {
                    tracing::warn!(%host_id, error = ?err, "failed to load assigned host");
                    return ResolvedAgentHarness::AuthRequired(
                        "Unable to verify assigned host. Retry this turn.".into(),
                    );
                }
            };
            let api_secret = if matches!(mode.as_str(), MODE_CLOUD_API | MODE_EXTERNAL_WS) {
                decrypted_secret.map(|s| s.expose().to_string())
            } else {
                None
            };
            return ResolvedAgentHarness::Resolved(Arc::new(RemoteHostHarnessProvider::new(
                RemoteHostProviderConfig {
                    host_id,
                    host_name,
                    agent_id: agent.id().clone(),
                    runtime_kind,
                    mode,
                    binary_path: cfg.binary_path,
                    ws_url: cfg.ws_url,
                    api_base_url: cfg.api_base_url,
                    api_secret,
                },
                self.registry.clone(),
            )));
        }

        // Local Host: fail closed whenever an explicit per-agent harness auth record exists and
        // is not connected (e.g. signed out or auth required), so we NEVER silently fall back to
        // shared org/env credentials. Reserve `LegacyFallback` strictly for unmigrated or mock
        // legacy local agents with no per-agent auth record at all.
        let Some(ref rec) = auth_rec else {
            self.evict_local_runtime_caches_if_epochs_match(
                agent.id(),
                cache_epochs.0,
                cache_epochs.1,
            )
            .await;
            return ResolvedAgentHarness::LegacyFallback;
        };
        if rec.last_status.as_deref() != Some(AgentHarnessAuthStatus::Connected.as_str()) {
            self.evict_local_runtime_caches_if_epochs_match(
                agent.id(),
                cache_epochs.0,
                cache_epochs.1,
            )
            .await;
            let harness_name = display_name_for(runtime_kind);
            return ResolvedAgentHarness::AuthRequired(format!(
                "{harness_name} is not authenticated for {} on Local Host. Open Agent Settings to sign in.",
                agent.name()
            ));
        }

        let isolated_home = match agent_isolated_home_dir(&self.data_dir, agent.id()) {
            Ok(dir) => dir,
            Err(_) => {
                return ResolvedAgentHarness::AuthRequired(
                    "Unable to resolve isolated home directory for this agent on Local Host."
                        .to_string(),
                );
            }
        };
        let binary = effective_agent_binary(runtime_kind, &cfg);

        match (runtime_kind, mode.as_str()) {
            (RuntimeKind::Codex, MODE_MANAGED_LOCAL) => {
                if ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_home).is_err() {
                    return ResolvedAgentHarness::AuthRequired(
                        "Unable to secure isolated home directory for Codex on Local Host."
                            .to_string(),
                    );
                }
                let sup_cfg = ManagedCodexConfig {
                    binary,
                    isolated_home_dir: Some(isolated_home),
                    mcp_bin: self.mcp_bin.clone(),
                    ..ManagedCodexConfig::default()
                };
                if !self
                    .evict_local_acp_for_mode_switch(
                        org_id,
                        agent.id(),
                        cache_epochs.0,
                        cache_epochs.1,
                        Some(cache_epochs.3),
                        false,
                    )
                    .await
                {
                    return ResolvedAgentHarness::AuthRequired(
                        "Agent authentication or runtime state changed; retry the request."
                            .to_string(),
                    );
                }
                let (supervisor, prev) = {
                    let cache = self
                        .local_acp_providers
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    let current_agent_epoch =
                        cache.agent_epochs.get(agent.id()).copied().unwrap_or(0);
                    let current_codex_mode_epoch = cache
                        .codex_mode_epochs
                        .get(agent.id())
                        .copied()
                        .unwrap_or(0);
                    if cache.shutting_down
                        || cache.global_epoch != cache_epochs.0
                        || current_agent_epoch != cache_epochs.1
                        || current_codex_mode_epoch != cache_epochs.3
                    {
                        return ResolvedAgentHarness::AuthRequired(
                            "Agent authentication or runtime state changed; retry the request."
                                .to_string(),
                        );
                    }
                    let mut map = self
                        .managed_codex_agents
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if let Some(existing_sup) = map.get(agent.id())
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
                        let old = map.insert(agent.id().clone(), Arc::clone(&fresh));
                        (fresh, old)
                    }
                };
                if let Some(old) = prev {
                    old.shutdown().await;
                    if !self.ensure_local_cache_epochs_current(
                        agent.id(),
                        cache_epochs.0,
                        cache_epochs.1,
                        Some(cache_epochs.3),
                    ) {
                        return ResolvedAgentHarness::AuthRequired(
                            "Agent authentication or runtime state changed; retry the request."
                                .to_string(),
                        );
                    }
                }
                ResolvedAgentHarness::Resolved(Arc::new(ManagedCodexChatProvider::new(supervisor)))
            }
            (RuntimeKind::Codex, MODE_EXTERNAL_WS) => {
                let Some(ws_url) = cfg.ws_url else {
                    return ResolvedAgentHarness::AuthRequired(
                        "Codex external WebSocket URL is not configured for this agent."
                            .to_string(),
                    );
                };
                let mut adapter_cfg = CodexAdapterConfig::new(ws_url)
                    .with_mcp_bin(&self.mcp_bin)
                    .with_enforce_public_ws_ip(!self.allow_local_external_ws)
                    .with_forbidden_loopback_ports(Arc::clone(&self.active_managed_ports));
                if let Some(tok) = decrypted_secret {
                    adapter_cfg =
                        adapter_cfg.with_auth_token(RuntimeSecret::new(tok.expose().to_string()));
                }
                let provider = match CodexChatProvider::new(adapter_cfg) {
                    Ok(p) => p,
                    Err(err) => {
                        return ResolvedAgentHarness::AuthRequired(sanitize_msg(&err.to_string()));
                    }
                };
                if !self
                    .evict_local_acp_for_mode_switch(
                        org_id,
                        agent.id(),
                        cache_epochs.0,
                        cache_epochs.1,
                        None,
                        true,
                    )
                    .await
                    || !self.ensure_local_cache_epochs_current(
                        agent.id(),
                        cache_epochs.0,
                        cache_epochs.1,
                        None,
                    )
                {
                    return ResolvedAgentHarness::AuthRequired(
                        "Agent authentication or runtime state changed; retry the request."
                            .to_string(),
                    );
                }
                ResolvedAgentHarness::Resolved(Arc::new(provider))
            }
            (RuntimeKind::Antigravity, MODE_LOCAL_ACP) => {
                if ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_home).is_err() {
                    self.evict_local_runtime_caches_if_epochs_match(
                        agent.id(),
                        cache_epochs.0,
                        cache_epochs.1,
                    )
                    .await;
                    return ResolvedAgentHarness::AuthRequired(
                        "Unable to secure isolated home directory for Antigravity on Local Host."
                            .to_string(),
                    );
                }
                let args: Vec<String> = DEFAULT_ACP_ARGS.iter().map(|s| (*s).to_string()).collect();
                let fingerprint = LocalAcpProviderFingerprint {
                    runtime_kind,
                    mode: mode.clone(),
                    binary: binary.clone(),
                    args: args.clone(),
                    isolated_home_dir: isolated_home.clone(),
                    mcp_bin: self.mcp_bin.clone(),
                };
                let cache_key = (org_id.clone(), agent.id().clone());
                let acp_epochs = (cache_epochs.0, cache_epochs.1, cache_epochs.2);
                match self
                    .lookup_cached_local_acp_provider(&cache_key, acp_epochs, &fingerprint)
                    .await
                {
                    Ok(Some(cached)) => return ResolvedAgentHarness::Resolved(cached),
                    Ok(None) => {}
                    Err(()) => {
                        return ResolvedAgentHarness::AuthRequired(
                            "Agent authentication or runtime state changed; retry the request."
                                .to_string(),
                        );
                    }
                }
                let acp_cfg = AcpHarnessConfig {
                    binary,
                    args,
                    inherit_user_home: false,
                    isolated_home_dir: Some(isolated_home),
                    handshake_timeout: DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
                    ..AcpHarnessConfig::default()
                };
                match AntigravityChatProvider::new(acp_cfg) {
                    Ok(p) => {
                        let candidate: Arc<dyn HarnessProvider> =
                            Arc::new(p.with_mcp_bin(&self.mcp_bin));
                        match self
                            .cache_local_acp_provider(cache_key, acp_epochs, fingerprint, candidate)
                            .await
                        {
                            Some(provider) => ResolvedAgentHarness::Resolved(provider),
                            None => ResolvedAgentHarness::AuthRequired(
                                "Agent authentication or runtime state changed; retry the request."
                                    .to_string(),
                            ),
                        }
                    }
                    Err(err) => {
                        self.evict_local_runtime_caches_if_epochs_match(
                            agent.id(),
                            cache_epochs.0,
                            cache_epochs.1,
                        )
                        .await;
                        ResolvedAgentHarness::AuthRequired(sanitize_msg(&err.to_string()))
                    }
                }
            }
            (RuntimeKind::CursorCloud, MODE_LOCAL_ACP) => {
                if ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_home).is_err() {
                    self.evict_local_runtime_caches_if_epochs_match(
                        agent.id(),
                        cache_epochs.0,
                        cache_epochs.1,
                    )
                    .await;
                    return ResolvedAgentHarness::AuthRequired(
                        "Unable to secure isolated home directory for Cursor on Local Host."
                            .to_string(),
                    );
                }
                let args: Vec<String> = DEFAULT_CURSOR_ACP_ARGS
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect();
                let fingerprint = LocalAcpProviderFingerprint {
                    runtime_kind,
                    mode: mode.clone(),
                    binary: binary.clone(),
                    args: args.clone(),
                    isolated_home_dir: isolated_home.clone(),
                    mcp_bin: self.mcp_bin.clone(),
                };
                let cache_key = (org_id.clone(), agent.id().clone());
                let acp_epochs = (cache_epochs.0, cache_epochs.1, cache_epochs.2);
                match self
                    .lookup_cached_local_acp_provider(&cache_key, acp_epochs, &fingerprint)
                    .await
                {
                    Ok(Some(cached)) => return ResolvedAgentHarness::Resolved(cached),
                    Ok(None) => {}
                    Err(()) => {
                        return ResolvedAgentHarness::AuthRequired(
                            "Agent authentication or runtime state changed; retry the request."
                                .to_string(),
                        );
                    }
                }
                let acp_cfg = AcpHarnessConfig {
                    binary,
                    args,
                    inherit_user_home: false,
                    isolated_home_dir: Some(isolated_home),
                    handshake_timeout: DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
                    ..AcpHarnessConfig::default()
                };
                match AcpChatProvider::cursor_local(acp_cfg) {
                    Ok(p) => {
                        let candidate: Arc<dyn HarnessProvider> =
                            Arc::new(p.with_mcp_bin(&self.mcp_bin));
                        match self
                            .cache_local_acp_provider(cache_key, acp_epochs, fingerprint, candidate)
                            .await
                        {
                            Some(provider) => ResolvedAgentHarness::Resolved(provider),
                            None => ResolvedAgentHarness::AuthRequired(
                                "Agent authentication or runtime state changed; retry the request."
                                    .to_string(),
                            ),
                        }
                    }
                    Err(err) => {
                        self.evict_local_runtime_caches_if_epochs_match(
                            agent.id(),
                            cache_epochs.0,
                            cache_epochs.1,
                        )
                        .await;
                        ResolvedAgentHarness::AuthRequired(sanitize_msg(&err.to_string()))
                    }
                }
            }
            (RuntimeKind::CursorCloud, MODE_CLOUD_API) => {
                let Some(api_key) = decrypted_secret else {
                    return ResolvedAgentHarness::AuthRequired(
                        "Cursor Cloud API key is not configured for this agent.".to_string(),
                    );
                };
                let base = cfg
                    .api_base_url
                    .as_deref()
                    .unwrap_or(DEFAULT_CURSOR_CLOUD_API_URL);
                let adapter_cfg = CursorCloudAdapterConfig::new(
                    base,
                    RuntimeSecret::new(api_key.expose().to_string()),
                )
                .with_enforce_public_api_ip(!self.allow_insecure_local_urls)
                .with_allowed_api_hosts(self.allowed_cursor_api_hosts.clone());
                let provider = match CursorCloudChatProvider::new(adapter_cfg) {
                    Ok(p) => p,
                    Err(err) => {
                        return ResolvedAgentHarness::AuthRequired(sanitize_msg(&err.to_string()));
                    }
                };
                if !self
                    .evict_local_acp_for_mode_switch(
                        org_id,
                        agent.id(),
                        cache_epochs.0,
                        cache_epochs.1,
                        None,
                        true,
                    )
                    .await
                    || !self.ensure_local_cache_epochs_current(
                        agent.id(),
                        cache_epochs.0,
                        cache_epochs.1,
                        None,
                    )
                {
                    return ResolvedAgentHarness::AuthRequired(
                        "Agent authentication or runtime state changed; retry the request."
                            .to_string(),
                    );
                }
                ResolvedAgentHarness::Resolved(Arc::new(provider))
            }
            _ => {
                self.evict_local_runtime_caches_if_epochs_match(
                    agent.id(),
                    cache_epochs.0,
                    cache_epochs.1,
                )
                .await;
                ResolvedAgentHarness::AuthRequired(format!(
                    "Unsupported harness mode `{mode}` configured for this agent."
                ))
            }
        }
    }

    /// Evicts any pooled live session for `(org_id, session_id)` on the agent's host:
    /// - If a cached local ACP provider exists for `(org_id, agent_id)`, calls
    ///   `provider.evict_session(org_id, session_id).await`.
    /// - If the agent runs on a linked online remote host, sends `session/compact` over the tunnel.
    pub async fn evict_session_for_agent(
        &self,
        owner: &OwnerService,
        org_id: &OrgId,
        agent_id: &AgentId,
        session_id: &dispatch_core::ChatSessionId,
    ) {
        let local_provider = {
            let cache = self
                .local_acp_providers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cache
                .entries
                .get(&(org_id.clone(), agent_id.clone()))
                .map(|entry| Arc::clone(&entry.provider))
        };
        if let Some(provider) = local_provider {
            provider.evict_session(org_id, session_id).await;
        }
        let Ok(Some(agent)) = owner.backend().get_agent(org_id, agent_id).await else {
            return;
        };
        let host_id = effective_agent_host_id(&agent);
        if !host_id.is_local() && self.registry.is_online(&host_id) {
            let _ = self
                .registry
                .call_rpc(
                    &host_id,
                    HostRpcRequest::SessionCompact {
                        org_id: org_id.clone(),
                        session_id: session_id.clone(),
                    },
                    Duration::from_secs(10),
                )
                .await;
        }
    }

    /// Evicts a pooled session for `(org_id, agent_id, session_id)` across cached local ACP
    /// providers and linked remote hosts.
    pub async fn evict_remote_session_for_agent(
        &self,
        owner: &OwnerService,
        org_id: &OrgId,
        agent_id: &AgentId,
        session_id: &dispatch_core::ChatSessionId,
    ) {
        self.evict_session_for_agent(owner, org_id, agent_id, session_id)
            .await;
    }

    /// Queries available skills on a connected remote host via `skills/list` confined to
    /// that agent's isolated home directory.
    pub async fn list_remote_skills(
        &self,
        host_id: &HostId,
        agent_id: &AgentId,
    ) -> Option<ChatSkillsCatalogResponse> {
        if host_id.is_local() || !self.registry.is_online(host_id) {
            return None;
        }
        match self
            .registry
            .call_rpc(
                host_id,
                HostRpcRequest::SkillsList {
                    agent_id: agent_id.clone(),
                },
                REMOTE_SKILLS_RPC_TIMEOUT,
            )
            .await
        {
            Ok(HostRpcResponse::SkillsList { catalog }) => Some(catalog),
            _ => None,
        }
    }

    // -----------------------------------------------------------------------
    // Live Per-Agent Model Discovery & Organization Model Policy
    // -----------------------------------------------------------------------

    /// `GET /api/v1/agents/{agent_id}/models` — queries live models strictly for the target
    /// agent's single harness on its assigned host (`Local Host` or linked `dispatch-host`),
    /// then applies any non-empty org-level runtime allowlist.
    pub async fn list_agent_models(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        agent_id: &AgentId,
        include_disallowed: bool,
    ) -> Result<AgentModelsResponse, OwnerError> {
        let (org_id, agent, host_id, host_name, host_kind, mut host_status) = self
            .resolve_agent_and_host(owner, requested_org_id, agent_id)
            .await?;
        let runtime_kind = agent.runtime();

        let current_model = owner
            .backend()
            .list_agent_metadata_for_org(&org_id)
            .await?
            .get(agent.id())
            .and_then(|m| m.model.clone());

        let allowed_models = owner
            .backend()
            .get_org_runtime_model_policy(&org_id, runtime_kind)
            .await?
            .map(|p| p.allowed_models)
            .unwrap_or_default();
        let allowlist_active = !allowed_models.is_empty();

        if host_kind == HostKind::Remote && host_status == HostConnectionStatus::Offline {
            return Ok(AgentModelsResponse {
                agent_id: agent.id().clone(),
                runtime_kind,
                host_id,
                host_name: host_name.clone(),
                host_status: HostConnectionStatus::Offline,
                status: AgentModelsStatus::HostOffline,
                models: Vec::new(),
                allowlist_active,
                current_model,
                error: Some(format!("Host `{host_name}` is currently offline.")),
            });
        }

        let existing = owner
            .backend()
            .get_agent_harness_auth(&org_id, agent.id())
            .await?
            .filter(|r| r.runtime_kind == runtime_kind);
        let mode = existing
            .as_ref()
            .map(|r| r.mode.clone())
            .unwrap_or_else(|| default_mode_for(runtime_kind).to_string());
        let cfg: StoredAgentHarnessConfigJson = existing
            .as_ref()
            .and_then(|r| serde_json::from_value(r.config_json.clone()).ok())
            .unwrap_or_default();

        // Only decrypt/transmit an API secret for modes that genuinely authenticate via bearer
        // secret (`cloud_api` / `external_ws`); CLI OAuth tokens stay strictly on the host.
        let needs_secret = matches!(mode.as_str(), MODE_CLOUD_API | MODE_EXTERNAL_WS);
        let api_secret: Option<SecretToken> = if needs_secret {
            if let Some(ref rec) = existing {
                match self.decrypt_agent_secret(&org_id, agent.id(), runtime_kind, rec) {
                    Ok(tok) => tok,
                    Err(_) => {
                        return Ok(AgentModelsResponse {
                            agent_id: agent.id().clone(),
                            runtime_kind,
                            host_id,
                            host_name,
                            host_status,
                            status: AgentModelsStatus::AuthRequired,
                            models: Vec::new(),
                            allowlist_active,
                            current_model,
                            error: Some(
                                "Stored API credentials could not be decrypted; re-save credentials in Agent Settings."
                                    .to_string(),
                            ),
                        });
                    }
                }
            } else {
                None
            }
        } else {
            None
        };

        let secret_for_redaction = api_secret.as_ref().map(|s| s.expose().to_string());
        let secret_refs: Vec<&str> = secret_for_redaction
            .as_deref()
            .filter(|s| !s.is_empty())
            .into_iter()
            .collect();

        let discovery: RemoteModelsListResult = if host_kind == HostKind::Remote {
            match self
                .registry
                .call_rpc(
                    &host_id,
                    HostRpcRequest::ModelsList {
                        agent_id: agent.id().clone(),
                        runtime_kind,
                        mode,
                        binary_path: cfg.binary_path.clone(),
                        ws_url: cfg.ws_url.clone(),
                        api_base_url: cfg.api_base_url.clone(),
                        api_secret: api_secret.map(|s| s.expose().to_string()),
                    },
                    REMOTE_MODELS_RPC_TIMEOUT,
                )
                .await
            {
                Ok(HostRpcResponse::ModelsList { result }) => RemoteModelsListResult {
                    status: result.status,
                    models: normalize_and_cap_models(result.models),
                    error: result.error.map(|e| sanitize_model_error(&e, &secret_refs)),
                },
                Err(HostRegistryError::HostOffline) => {
                    host_status = HostConnectionStatus::Offline;
                    RemoteModelsListResult {
                        status: AgentModelsStatus::HostOffline,
                        models: Vec::new(),
                        error: Some(format!("Host `{host_name}` is currently offline.")),
                    }
                }
                Err(err) => RemoteModelsListResult {
                    status: AgentModelsStatus::Error,
                    models: Vec::new(),
                    error: Some(sanitize_model_error(
                        &format!("Failed querying models from host `{host_name}`: {err}"),
                        &secret_refs,
                    )),
                },
                Ok(_) => RemoteModelsListResult {
                    status: AgentModelsStatus::Error,
                    models: Vec::new(),
                    error: Some("Unexpected RPC response while querying models.".to_string()),
                },
            }
        } else {
            discover_agent_models(ModelDiscoveryContext {
                agent_id: agent.id().clone(),
                runtime_kind,
                mode,
                binary_path: cfg.binary_path,
                ws_url: cfg.ws_url,
                api_base_url: cfg.api_base_url,
                api_secret,
                data_dir: self.data_dir.clone(),
                mcp_bin: self.mcp_bin.clone(),
                allow_custom_binaries: self.allow_custom_binaries,
                allow_local_external_ws: self.allow_local_external_ws,
                allow_insecure_local_urls: self.allow_insecure_local_urls,
                allowed_codex_ws_hosts: self.allowed_codex_ws_hosts.clone(),
                allowed_cursor_api_hosts: self.allowed_cursor_api_hosts.clone(),
                cli_transport: Arc::clone(self.cli_transport()),
                codex_transport: Arc::clone(&self.codex_transport),
                managed_codex_agents: Arc::clone(&self.managed_codex_agents),
                active_managed_ports: Arc::clone(&self.active_managed_ports),
            })
            .await
        };

        let mut models = normalize_and_cap_models(discovery.models);
        if allowlist_active && !include_disallowed {
            models = normalize_and_cap_models(
                crate::hosts::models::filter_discovered_models_by_policy(models, &allowed_models),
            );
        }
        let sanitized_error = discovery
            .error
            .map(|e| sanitize_model_error(&e, &secret_refs));

        Ok(AgentModelsResponse {
            agent_id: agent.id().clone(),
            runtime_kind,
            host_id,
            host_name,
            host_status,
            status: discovery.status,
            models,
            allowlist_active,
            current_model,
            error: sanitized_error,
        })
    }

    /// `GET /api/v1/settings/model-policy` — returns organization-wide runtime model allowlists.
    pub async fn get_model_policy(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
    ) -> Result<ModelPolicyResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("organization not found"));
        };
        let persisted = owner
            .backend()
            .list_org_runtime_model_policies(&org_id)
            .await?;
        let by_runtime: HashMap<RuntimeKind, _> =
            persisted.into_iter().map(|p| (p.runtime_kind, p)).collect();

        let policies = RuntimeKind::ALL
            .iter()
            .map(|&rk| match by_runtime.get(&rk) {
                Some(rec) => OrgRuntimeModelPolicyItem {
                    runtime_kind: rk,
                    allowed_models: rec.allowed_models.clone(),
                    updated_at: Some(rec.updated_at),
                },
                None => OrgRuntimeModelPolicyItem {
                    runtime_kind: rk,
                    allowed_models: Vec::new(),
                    updated_at: None,
                },
            })
            .collect();

        Ok(ModelPolicyResponse { org_id, policies })
    }

    /// `PUT /api/v1/settings/model-policy` — validates and persists the organization-wide
    /// allowed-models allowlist for a single runtime (`[]` allows all models).
    pub async fn update_model_policy(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        req: UpdateModelPolicyRequest,
    ) -> Result<ModelPolicyResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("organization not found"));
        };
        if req.allowed_models.len() > MAX_DISCOVERED_MODELS {
            return Err(OwnerError::BadRequest(
                "allowed_models exceeds maximum length (200 entries)",
            ));
        }

        let mut seen = HashSet::new();
        let mut cleaned = Vec::with_capacity(req.allowed_models.len());
        for raw in req.allowed_models {
            let trimmed = raw.trim();
            if trimmed.is_empty()
                || trimmed.len() > MAX_MODEL_ID_LEN
                || trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
            {
                return Err(OwnerError::BadRequest(
                    "allowed_models entries must be non-empty model IDs without whitespace or control characters",
                ));
            }
            if let Err(msg) = super::models::validate_parameterized_model_params(trimmed) {
                return Err(OwnerError::BadRequest(msg));
            }
            if seen.insert(trimmed.to_string()) {
                cleaned.push(trimmed.to_string());
            }
        }

        let policy_record = OrgRuntimeModelPolicyRecord {
            org_id: org_id.clone(),
            runtime_kind: req.runtime_kind,
            allowed_models: cleaned,
            updated_at: Utc::now(),
        };
        owner
            .backend()
            .upsert_org_runtime_model_policy(&policy_record)
            .await?;

        self.get_model_policy(owner, Some(org_id.as_str())).await
    }

    /// Returns a fast summary of `(host_id, host_name, host_kind, host_status, auth_status, account_hint)`
    /// for all agents in `org_id` to enrich `GET /api/v1/agents`.
    pub async fn build_agent_host_and_auth_summaries(
        &self,
        owner: &OwnerService,
        org_id: &OrgId,
        agents: &[Agent],
    ) -> HashMap<AgentId, AgentHostAuthSummary> {
        let remote_hosts = owner
            .backend()
            .list_linked_hosts(org_id)
            .await
            .unwrap_or_default();
        let hosts_by_id: HashMap<HostId, LinkedHostRecord> = remote_hosts
            .into_iter()
            .map(|h| (h.id.clone(), h))
            .collect();
        let auth_rows = owner
            .backend()
            .list_agent_harness_auth_for_org(org_id)
            .await
            .unwrap_or_default();
        let auth_by_agent: HashMap<AgentId, AgentHarnessAuthRecord> = auth_rows
            .into_iter()
            .map(|r| (r.agent_id.clone(), r))
            .collect();
        let local_runtimes = InstalledRuntimesSummary::detect(self.cli_transport().as_ref());

        let mut out = HashMap::with_capacity(agents.len());
        for agent in agents {
            let host_id = effective_agent_host_id(agent);
            let (host_name, host_kind, host_status, cli_installed) = if host_id.is_local() {
                let local_name = hosts_by_id
                    .get(&host_id)
                    .map(|h| h.name.trim())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("Local Host")
                    .to_string();
                (
                    local_name,
                    HostKind::Local,
                    HostConnectionStatus::Online,
                    local_runtimes.is_installed(agent.runtime()),
                )
            } else {
                let rec = hosts_by_id.get(&host_id);
                let live = self.registry.live_metadata(&host_id);
                let online = rec.is_some_and(|h| h.status == "active") && live.is_some();
                let name = rec
                    .map(|h| h.name.clone())
                    .unwrap_or_else(|| host_id.as_str().to_string());
                let installed = live
                    .as_ref()
                    .map(|m| m.installed_runtimes.is_installed(agent.runtime()))
                    .or_else(|| {
                        rec.map(|h| {
                            InstalledRuntimesSummary::from_json_value(&h.installed_runtimes_json)
                                .is_installed(agent.runtime())
                        })
                    })
                    .unwrap_or(false);
                (
                    name,
                    HostKind::Remote,
                    if online {
                        HostConnectionStatus::Online
                    } else {
                        HostConnectionStatus::Offline
                    },
                    installed,
                )
            };

            let auth_rec = auth_by_agent
                .get(agent.id())
                .filter(|r| r.runtime_kind == agent.runtime());
            let mode = auth_rec
                .map(|r| r.mode.as_str())
                .unwrap_or_else(|| default_mode_for(agent.runtime()));
            let supports_browser = mode_supports_browser_auth(agent.runtime(), mode);

            let harness_auth_status =
                if host_kind == HostKind::Remote && host_status == HostConnectionStatus::Offline {
                    AgentHarnessAuthStatus::HostOffline
                } else if supports_browser && !cli_installed {
                    AgentHarnessAuthStatus::BinaryMissing
                } else if let Some(st) = auth_rec
                    .and_then(|r| r.last_status.as_deref())
                    .and_then(AgentHarnessAuthStatus::from_db_str)
                {
                    st
                } else if supports_browser {
                    AgentHarnessAuthStatus::AuthRequired
                } else {
                    AgentHarnessAuthStatus::Unconfigured
                };

            out.insert(
                agent.id().clone(),
                AgentHostAuthSummary {
                    host_id,
                    host_name,
                    host_kind,
                    host_status,
                    harness_auth_status,
                    harness_account_hint: auth_rec.and_then(|r| r.account_hint.clone()),
                },
            );
        }
        out
    }

    fn decrypt_agent_secret(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        record: &AgentHarnessAuthRecord,
    ) -> Result<Option<SecretToken>, CryptoError> {
        let (Some(ct), Some(nonce)) = (
            record.encrypted_secret_blob.as_deref(),
            record.secret_nonce.as_deref(),
        ) else {
            return Ok(None);
        };
        let aad = agent_secret_aad(org_id, agent_id, runtime_kind);
        self.cipher.decrypt_token(&aad, ct, nonce).map(Some)
    }

    fn validate_binary_path(
        &self,
        runtime_kind: RuntimeKind,
        host_kind: HostKind,
        trimmed: &str,
    ) -> Result<(), OwnerError> {
        match host_kind {
            HostKind::Local => crate::owner::providers::validate_official_binary_path(
                runtime_kind,
                trimmed,
                self.allow_custom_binaries,
            )
            .map_err(OwnerError::BadRequest),
            HostKind::Remote => crate::owner::providers::validate_remote_binary_path(
                runtime_kind,
                trimmed,
                self.allow_custom_binaries,
            )
            .map_err(OwnerError::BadRequest),
        }
    }

    /// Returns currently tracked managed Codex ports across all agents.
    pub fn active_managed_codex_ports(&self) -> Vec<u16> {
        let mut ports: HashSet<u16> = self
            .active_managed_ports
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .copied()
            .collect();
        let map = self
            .managed_codex_agents
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for sup in map.values() {
            if let Some(p) = sup.current_port() {
                ports.insert(p);
            }
        }
        ports.into_iter().collect()
    }
}

/// Summary attached to [`crate::owner::types::OwnerAgentDetail`] in `GET /api/v1/agents`.
#[derive(Debug, Clone)]
pub struct AgentHostAuthSummary {
    pub host_id: HostId,
    pub host_name: String,
    pub host_kind: HostKind,
    pub host_status: HostConnectionStatus,
    pub harness_auth_status: AgentHarnessAuthStatus,
    pub harness_account_hint: Option<String>,
}

pub fn agent_auth_scope_key(agent_id: &AgentId) -> String {
    format!("agent:{}", agent_id.as_str())
}

fn agent_secret_aad(org_id: &OrgId, agent_id: &AgentId, runtime_kind: RuntimeKind) -> Vec<u8> {
    format!(
        "dispatch:agent-harness-auth:v1:{}:{}:{}",
        org_id.as_str(),
        agent_id.as_str(),
        runtime_kind_to_str(runtime_kind)
    )
    .into_bytes()
}

fn effective_agent_binary(runtime_kind: RuntimeKind, cfg: &StoredAgentHarnessConfigJson) -> String {
    cfg.binary_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| default_binary_for(runtime_kind).to_string())
}

fn mode_supports_browser_auth(runtime_kind: RuntimeKind, mode: &str) -> bool {
    matches!(
        (runtime_kind, mode),
        (RuntimeKind::Codex, MODE_MANAGED_LOCAL)
            | (RuntimeKind::Antigravity, MODE_LOCAL_ACP)
            | (RuntimeKind::CursorCloud, MODE_LOCAL_ACP)
    )
}

fn sanitize_opt_meta(val: Option<String>, max_len: usize) -> Option<String> {
    val.and_then(|raw| {
        let clean: String = raw
            .trim()
            .chars()
            .filter(|c| !c.is_control())
            .take(max_len)
            .collect();
        (!clean.is_empty()).then_some(clean)
    })
}

fn sanitize_msg(raw: &str) -> String {
    Redactor::new()
        .redact_str(raw.trim())
        .redacted_str()
        .unwrap_or("host operation failed")
        .chars()
        .take(256)
        .collect()
}

fn map_provider_auth_err(err: ProviderAuthError) -> OwnerError {
    match err {
        ProviderAuthError::BinaryNotFound(_) => {
            OwnerError::Conflict("CLI binary is not installed on this host")
        }
        ProviderAuthError::SessionAlreadyActive => {
            OwnerError::Conflict("a sign-in session is already in progress for this agent")
        }
        ProviderAuthError::NoActiveSession => {
            OwnerError::NotFound("no active sign-in session for this agent")
        }
        ProviderAuthError::CodeInputNotSupported => {
            OwnerError::BadRequest("this harness sign-in flow does not accept pasted codes")
        }
        ProviderAuthError::InvalidCode(msg) => OwnerError::BadRequest(msg),
        ProviderAuthError::CommandFailed(_) => {
            OwnerError::ServiceUnavailable("harness sign-in CLI failed")
        }
    }
}

fn map_host_rpc_err(err: HostRegistryError) -> OwnerError {
    match err {
        HostRegistryError::HostOffline => {
            OwnerError::Conflict("assigned remote host is currently offline")
        }
        HostRegistryError::Timeout => {
            OwnerError::ServiceUnavailable("remote host timed out responding to request")
        }
        HostRegistryError::Transport(_) => {
            OwnerError::ServiceUnavailable("failed communicating with remote host")
        }
        HostRegistryError::Remote { code, .. } => match code {
            HostRpcErrorCode::BadRequest | HostRpcErrorCode::CodeInputNotSupported => {
                OwnerError::BadRequest("invalid request for remote host harness")
            }
            HostRpcErrorCode::BinaryMissing => {
                OwnerError::Conflict("CLI binary is not installed on the assigned remote host")
            }
            HostRpcErrorCode::SessionAlreadyActive => {
                OwnerError::Conflict("a sign-in session is already in progress for this agent")
            }
            HostRpcErrorCode::NoActiveSession => {
                OwnerError::NotFound("no active sign-in session for this agent")
            }
            _ => OwnerError::ServiceUnavailable("remote host operation failed"),
        },
    }
}

#[allow(dead_code)]
fn _local_host_id_const_check() -> &'static str {
    LOCAL_HOST_ID
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::AuthService;
    use crate::owner::memory::InMemoryOwnerBackend;
    use crate::owner::types::UpdateAgentConfigRequest;
    use dispatch_core::{Organization, ServerConfig, Team, TeamId};

    async fn seeded_local_agent() -> (OwnerService, AuthService, HostService, OrgId, AgentId) {
        let backend = Arc::new(InMemoryOwnerBackend::new());
        let org_id = OrgId::new("org_probe_guard").unwrap();
        backend
            .seed_organization(
                Organization::new(org_id.clone(), "Probe Guard Org", "probe-guard-org").unwrap(),
            )
            .await
            .unwrap();
        let team_id = TeamId::new("team_probe_guard").unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Eng", "ENG").unwrap())
            .await
            .unwrap();
        let agent_id = AgentId::new("agent_probe_guard").unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_id.clone(),
                    org_id.clone(),
                    team_id,
                    "Builder",
                    "Engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
        let owner = OwnerService::new(backend, Arc::clone(&cfg));
        let auth = AuthService::in_memory(cfg);
        let hosts = HostService::in_memory_default();
        (owner, auth, hosts, org_id, agent_id)
    }

    #[tokio::test]
    async fn routine_test_probe_does_not_block_in_flight_oauth_while_mutations_and_host_reassignment_do()
     {
        let (owner, auth, hosts, org_id, agent_id) = seeded_local_agent().await;
        let agent = owner
            .backend()
            .get_agent(&org_id, &agent_id)
            .await
            .unwrap()
            .unwrap();
        let runtime_kind = agent.runtime();
        let host_id = effective_agent_host_id(&agent);
        let mode = default_mode_for(runtime_kind).to_string();
        let cfg = StoredAgentHarnessConfigJson::default();

        // Snapshot taken when browser OAuth sign-in starts (no existing row yet).
        let oauth_epoch = hosts.agent_auth_mutation_epoch(&agent_id);
        let oauth_probe_epoch = hosts.agent_auth_probe_epoch(&agent_id);
        let oauth_ctx = AgentAuthProbeContext::from_snapshot(
            host_id.clone(),
            &mode,
            &cfg,
            None,
            oauth_epoch,
            oauth_probe_epoch,
            true,
        );

        // Direction (a): routine `POST /auth/test` runs while browser OAuth is still in flight;
        // this writes a probe row and bumps `auth_probe_epochs` without bumping `auth_mutation_epochs`.
        let _ = hosts
            .test_agent_auth(&owner, Some(org_id.as_str()), &agent_id)
            .await
            .unwrap();

        // Snapshot a slow routine probe BEFORE OAuth completes (same mutation_epoch).
        let slow_routine_probe_ctx = AgentAuthProbeContext::from_snapshot(
            host_id.clone(),
            &mode,
            &cfg,
            owner
                .backend()
                .get_agent_harness_auth(&org_id, &agent_id)
                .await
                .unwrap()
                .as_ref(),
            hosts.agent_auth_mutation_epoch(&agent_id),
            hosts.agent_auth_probe_epoch(&agent_id),
            false,
        );

        // The completing OAuth callback MUST still persist `Connected` despite the intervening probe.
        let persisted = hosts
            .persist_agent_auth_probe_status(
                &owner,
                &org_id,
                &agent_id,
                runtime_kind,
                &oauth_ctx,
                AgentHarnessAuthStatus::Connected,
                Some("dev@example.com".to_string()),
                None,
            )
            .await
            .expect("routine probe must not block completing OAuth login");
        assert_eq!(persisted.last_status.as_deref(), Some("connected"));
        assert_eq!(persisted.account_hint.as_deref(), Some("dev@example.com"));

        // Direction (b): the slower same-mutation-epoch routine probe now finishes with
        // `AuthRequired` — it MUST be rejected by `auth_probe_epochs` and leave `Connected`
        // + `account_hint` intact!
        let blocked_stale_probe = hosts
            .persist_agent_auth_probe_status(
                &owner,
                &org_id,
                &agent_id,
                runtime_kind,
                &slow_routine_probe_ctx,
                AgentHarnessAuthStatus::AuthRequired,
                None,
                None,
            )
            .await;
        assert!(
            blocked_stale_probe.is_none(),
            "stale routine probe started before OAuth completion must not overwrite Connected status"
        );
        let after_stale_probe = owner
            .backend()
            .get_agent_harness_auth(&org_id, &agent_id)
            .await
            .unwrap()
            .expect("auth record must remain persisted");
        assert_eq!(after_stale_probe.last_status.as_deref(), Some("connected"));
        assert_eq!(
            after_stale_probe.account_hint.as_deref(),
            Some("dev@example.com")
        );

        // Now capture a probe snapshot, perform an explicit sign-out mutation, and confirm the
        // stale probe is rejected by the mutation epoch.
        let existing_before_signout = owner
            .backend()
            .get_agent_harness_auth(&org_id, &agent_id)
            .await
            .unwrap();
        let pre_signout_ctx = AgentAuthProbeContext::from_snapshot(
            host_id.clone(),
            &mode,
            &cfg,
            existing_before_signout.as_ref(),
            hosts.agent_auth_mutation_epoch(&agent_id),
            hosts.agent_auth_probe_epoch(&agent_id),
            true,
        );
        let _ = hosts
            .sign_out_agent_auth(&owner, Some(org_id.as_str()), &agent_id)
            .await
            .unwrap();
        let blocked_after_signout = hosts
            .persist_agent_auth_probe_status(
                &owner,
                &org_id,
                &agent_id,
                runtime_kind,
                &pre_signout_ctx,
                AgentHarnessAuthStatus::Connected,
                Some("stale@example.com".to_string()),
                None,
            )
            .await;
        assert!(
            blocked_after_signout.is_none(),
            "stale probe captured before sign-out must not overwrite auth state"
        );

        // Now link a remote host, capture a probe snapshot on Local Host, reassign the agent to
        // the remote host WITHOUT calling `cleanup_agent_runtime`, and verify the `host_id` +
        // deleted-row checks block the stale probe write.
        let pairing = hosts
            .create_pairing_token(
                &owner,
                Some(org_id.as_str()),
                CreateHostPairingTokenRequest {
                    org_id: Some(org_id.clone()),
                    label: Some("Worker A".to_string()),
                },
            )
            .await
            .unwrap();
        let linked = hosts
            .link_host(
                &owner,
                LinkHostRequest {
                    token: pairing.token,
                    name: Some("Worker A".to_string()),
                    hostname: Some("worker-a".to_string()),
                    os: Some("linux".to_string()),
                    arch: Some("x86_64".to_string()),
                    daemon_version: Some("0.1.0".to_string()),
                    installed_runtimes: InstalledRuntimesSummary::default(),
                },
            )
            .await
            .unwrap();
        let existing_before_reassign = owner
            .backend()
            .get_agent_harness_auth(&org_id, &agent_id)
            .await
            .unwrap();
        let pre_reassign_ctx = AgentAuthProbeContext::from_snapshot(
            host_id,
            &mode,
            &cfg,
            existing_before_reassign.as_ref(),
            hosts.agent_auth_mutation_epoch(&agent_id),
            hosts.agent_auth_probe_epoch(&agent_id),
            false,
        );
        owner
            .update_agent_config(
                &auth,
                Some(org_id.as_str()),
                &agent_id,
                UpdateAgentConfigRequest {
                    host_id: Some(linked.host_id.clone()),
                    ..UpdateAgentConfigRequest::default()
                },
            )
            .await
            .unwrap();
        let blocked_after_reassign = hosts
            .persist_agent_auth_probe_status(
                &owner,
                &org_id,
                &agent_id,
                runtime_kind,
                &pre_reassign_ctx,
                AgentHarnessAuthStatus::Connected,
                Some("wrong-host@example.com".to_string()),
                None,
            )
            .await;
        assert!(
            blocked_after_reassign.is_none(),
            "stale Local Host probe must not persist after agent is reassigned to a remote host"
        );
    }

    #[tokio::test]
    async fn remote_models_list_renormalizes_models_and_redacts_api_secret_from_error() {
        use crate::hosts::protocol::{AgentModelOption, HostRpcResult, TunnelFrame};
        use crate::hosts::registry::LiveHostMetadata;
        use crate::owner::types::CreateAgentRequest;

        let (owner, auth, hosts, org_id, _local_agent_id) = seeded_local_agent().await;
        let teams = owner.backend().list_teams_for_org(&org_id).await.unwrap();
        let team_id = teams[0].id().clone();

        let pairing = hosts
            .create_pairing_token(
                &owner,
                Some(org_id.as_str()),
                CreateHostPairingTokenRequest {
                    org_id: Some(org_id.clone()),
                    label: Some("Remote Models Host".to_string()),
                },
            )
            .await
            .unwrap();
        let linked = hosts
            .link_host(
                &owner,
                LinkHostRequest {
                    token: pairing.token,
                    name: Some("Remote Models Host".to_string()),
                    hostname: Some("remote-models".to_string()),
                    os: Some("linux".to_string()),
                    arch: Some("x86_64".to_string()),
                    daemon_version: Some("0.1.0".to_string()),
                    installed_runtimes: InstalledRuntimesSummary::default(),
                },
            )
            .await
            .unwrap();

        let created = owner
            .create_agent(
                &auth,
                CreateAgentRequest {
                    org_id: Some(org_id.clone()),
                    team_id,
                    name: "Remote Cursor Agent".to_string(),
                    role: "Engineer".to_string(),
                    runtime_kind: RuntimeKind::CursorCloud,
                    host_id: Some(linked.host_id.clone()),
                    chat_autonomy_mode: dispatch_core::ChatAutonomyMode::ApprovalRequired,
                    model: None,
                    profile: None,
                    reports_to: None,
                },
            )
            .await
            .unwrap();

        let leaked_secret = "cur_super_secret_token_987654321";
        hosts
            .update_agent_auth(
                &owner,
                Some(org_id.as_str()),
                &created.id,
                UpdateAgentHarnessAuthRequest {
                    mode: Some(MODE_CLOUD_API.to_string()),
                    secret: Some(leaked_secret.to_string()),
                    ..UpdateAgentHarnessAuthRequest::default()
                },
            )
            .await
            .unwrap();

        let now = Utc::now();
        let mut registered = hosts.registry().register_connection(
            linked.host_id.clone(),
            LiveHostMetadata {
                org_id: org_id.clone(),
                hostname: Some("remote-models".to_string()),
                os: Some("linux".to_string()),
                arch: Some("x86_64".to_string()),
                daemon_version: Some("0.1.0".to_string()),
                installed_runtimes: InstalledRuntimesSummary::default(),
                supports_native_compact_rpc: Some(true),
                connected_at: now,
                last_seen_at: now,
            },
        );
        let conn_id = registered.connection_id;
        let host_id_for_task = linked.host_id.clone();
        let registry_clone = hosts.registry().clone();
        let responder = tokio::spawn(async move {
            if let Some(TunnelFrame::RpcRequest { request_id, .. }) =
                registered.outbound_rx.recv().await
            {
                registry_clone
                    .handle_inbound_frame(
                        &host_id_for_task,
                        conn_id,
                        TunnelFrame::RpcResponse {
                            request_id,
                            result: HostRpcResult::Ok {
                                payload: HostRpcResponse::ModelsList {
                                    result: RemoteModelsListResult {
                                        status: AgentModelsStatus::Error,
                                        models: vec![
                                            AgentModelOption {
                                                id: "  claude-4-sonnet  ".to_string(),
                                                display_name: "Claude\n4\tSonnet".to_string(),
                                                description: Some("Primary\x07desc".to_string()),
                                                is_default: true,
                                                options: Vec::new(),
                                            },
                                            AgentModelOption {
                                                id: "claude-4-sonnet".to_string(),
                                                display_name: "Duplicate".to_string(),
                                                description: None,
                                                is_default: false,
                                                options: Vec::new(),
                                            },
                                            AgentModelOption {
                                                id: "bad id with spaces".to_string(),
                                                display_name: "Invalid".to_string(),
                                                description: None,
                                                is_default: false,
                                                options: Vec::new(),
                                            },
                                        ],
                                        error: Some(format!(
                                            "upstream failed using Bearer {leaked_secret} in request"
                                        )),
                                    },
                                },
                            },
                        },
                    )
                    .await;
            }
        });

        let resp = hosts
            .list_agent_models(&owner, Some(org_id.as_str()), &created.id, false)
            .await
            .unwrap();
        let _ = responder.await;
        hosts
            .registry()
            .unregister_connection(&linked.host_id, conn_id);

        assert_eq!(resp.models.len(), 1);
        assert_eq!(resp.models[0].id, "claude-4-sonnet");
        assert_eq!(resp.models[0].display_name, "Claude 4 Sonnet");
        let err_text = resp.error.expect("error present");
        assert!(
            !err_text.contains(leaked_secret),
            "remote model discovery error must never leak api_secret: {err_text}"
        );
    }

    #[tokio::test]
    async fn switching_harness_resets_model_under_active_allowlist_while_same_runtime_clear_model_fails()
     {
        let (owner, auth, hosts, org_id, agent_id) = seeded_local_agent().await;

        // Pin `gpt-5.3-codex` on Codex and configure active allowlists for both Codex & Antigravity.
        hosts
            .update_model_policy(
                &owner,
                Some(org_id.as_str()),
                UpdateModelPolicyRequest {
                    runtime_kind: RuntimeKind::Codex,
                    allowed_models: vec!["gpt-5.3-codex".to_string()],
                },
            )
            .await
            .unwrap();
        hosts
            .update_model_policy(
                &owner,
                Some(org_id.as_str()),
                UpdateModelPolicyRequest {
                    runtime_kind: RuntimeKind::Antigravity,
                    allowed_models: vec!["gemini-2.5-pro".to_string()],
                },
            )
            .await
            .unwrap();

        owner
            .update_agent_config(
                &auth,
                Some(org_id.as_str()),
                &agent_id,
                UpdateAgentConfigRequest {
                    model: Some("gpt-5.3-codex".to_string()),
                    ..UpdateAgentConfigRequest::default()
                },
            )
            .await
            .unwrap();

        // Clearing model on the SAME runtime while an allowlist is active MUST fail with BadRequest.
        let clear_same_runtime = owner
            .update_agent_config(
                &auth,
                Some(org_id.as_str()),
                &agent_id,
                UpdateAgentConfigRequest {
                    clear_model: true,
                    ..UpdateAgentConfigRequest::default()
                },
            )
            .await;
        assert!(matches!(clear_same_runtime, Err(OwnerError::BadRequest(_))));

        // Switching from Codex (pinned `gpt-5.3-codex`) to Antigravity (active allowlist)
        // without specifying a new model MUST succeed and reset `model` to `None`.
        let switched = owner
            .update_agent_config(
                &auth,
                Some(org_id.as_str()),
                &agent_id,
                UpdateAgentConfigRequest {
                    runtime_kind: Some(RuntimeKind::Antigravity),
                    ..UpdateAgentConfigRequest::default()
                },
            )
            .await
            .expect("switching harness under active allowlist must succeed and reset model");
        assert_eq!(switched.runtime, RuntimeKind::Antigravity);
        assert!(
            switched.model.is_none(),
            "switching harness must reset stale model pin to None, got {:?}",
            switched.model
        );
    }

    #[tokio::test]
    async fn lookup_errors_do_not_select_unlimited_capacity_or_legacy_credentials() {
        let (seed, _, hosts, org, id) = seeded_local_agent().await;
        let agent = seed.backend().get_agent(&org, &id).await.unwrap().unwrap();
        let backend = Arc::new(InMemoryOwnerBackend::new());
        let owner = OwnerService::new(
            backend.clone(),
            Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap()),
        );
        let host = HostId::local();
        assert_eq!(
            hosts.execution_limit(&owner, &org, &host).await.unwrap(),
            None
        );
        backend.fail_after("get_linked_host", 0);
        assert!(hosts.execution_limit(&owner, &org, &host).await.is_err());
        assert!(matches!(
            hosts
                .resolve_harness_provider_for_agent(&owner, &org, &agent)
                .await,
            ResolvedAgentHarness::LegacyFallback
        ));
        let remote = agent.clone().with_host(HostId::new("host_remote").unwrap());
        backend.fail_after("get_linked_host", 0);
        assert!(matches!(
            hosts.resolve_harness_provider_for_agent(&owner, &org, &remote).await,
            ResolvedAgentHarness::AuthRequired(reason) if reason.contains("assigned host")
        ));
        backend.fail_after("get_agent_harness_auth", 0);
        assert!(matches!(
            hosts
                .resolve_harness_provider_for_agent(&owner, &org, &agent)
                .await,
            ResolvedAgentHarness::AuthRequired(_)
        ));
    }

    #[tokio::test]
    async fn update_host_validates_concurrency_limits_and_persists_on_local_and_remote() {
        let (owner, _auth, hosts, org_id, _agent_id) = seeded_local_agent().await;

        // Invalid payloads rejected with 400 BadRequest.
        for bad in [
            UpdateHostRequest::default(),
            UpdateHostRequest {
                name: None,
                max_concurrent_runs: Some(0),
                clear_max_concurrent_runs: None,
            },
            UpdateHostRequest {
                name: None,
                max_concurrent_runs: Some(MAX_HOST_CONCURRENT_RUNS + 1),
                clear_max_concurrent_runs: None,
            },
            UpdateHostRequest {
                name: None,
                max_concurrent_runs: Some(2),
                clear_max_concurrent_runs: Some(true),
            },
            UpdateHostRequest {
                name: Some("   ".to_string()),
                max_concurrent_runs: None,
                clear_max_concurrent_runs: None,
            },
        ] {
            let err = hosts
                .update_host(&owner, Some(org_id.as_str()), &HostId::local(), bad)
                .await;
            assert!(
                matches!(err, Err(OwnerError::BadRequest(_))),
                "expected BadRequest, got {err:?}"
            );
        }

        // Renaming and setting/clearing `max_concurrent_runs` on `host_local` persists without
        // duplicating Local Host in `list_hosts`.
        let local_renamed = hosts
            .update_host(
                &owner,
                Some(org_id.as_str()),
                &HostId::local(),
                UpdateHostRequest {
                    name: Some("Primary Server".to_string()),
                    max_concurrent_runs: Some(2),
                    clear_max_concurrent_runs: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(local_renamed.name, "Primary Server");
        assert_eq!(local_renamed.max_concurrent_runs, Some(2));
        let listed = hosts
            .list_hosts(&owner, Some(org_id.as_str()))
            .await
            .unwrap();
        assert_eq!(
            listed.hosts.iter().filter(|h| h.id.is_local()).count(),
            1,
            "persisting host_local must not duplicate Local Host in list_hosts"
        );
        assert_eq!(listed.hosts[0].name, "Primary Server");
        assert_eq!(listed.hosts[0].max_concurrent_runs, Some(2));

        let local_cleared = hosts
            .update_host(
                &owner,
                Some(org_id.as_str()),
                &HostId::local(),
                UpdateHostRequest {
                    name: None,
                    max_concurrent_runs: None,
                    clear_max_concurrent_runs: Some(true),
                },
            )
            .await
            .unwrap();
        assert_eq!(local_cleared.max_concurrent_runs, None);

        // Linked remote host supports updating name + max_concurrent_runs together and clearing.
        let pair = hosts
            .create_pairing_token(
                &owner,
                Some(org_id.as_str()),
                CreateHostPairingTokenRequest {
                    org_id: None,
                    label: Some("Gaming PC".to_string()),
                },
            )
            .await
            .unwrap();
        let linked = hosts
            .link_host(
                &owner,
                LinkHostRequest {
                    token: pair.token,
                    name: None,
                    hostname: Some("gaming-pc.local".to_string()),
                    os: Some("linux".to_string()),
                    arch: Some("x86_64".to_string()),
                    daemon_version: Some("0.1.0".to_string()),
                    installed_runtimes: InstalledRuntimesSummary::default(),
                },
            )
            .await
            .unwrap();

        let remote_updated = hosts
            .update_host(
                &owner,
                Some(org_id.as_str()),
                &linked.host_id,
                UpdateHostRequest {
                    name: Some("Gaming Rig".to_string()),
                    max_concurrent_runs: Some(1),
                    clear_max_concurrent_runs: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(remote_updated.name, "Gaming Rig");
        assert_eq!(remote_updated.max_concurrent_runs, Some(1));

        let remote_cleared = hosts
            .update_host(
                &owner,
                Some(org_id.as_str()),
                &linked.host_id,
                UpdateHostRequest {
                    name: None,
                    max_concurrent_runs: None,
                    clear_max_concurrent_runs: Some(true),
                },
            )
            .await
            .unwrap();
        assert_eq!(remote_cleared.name, "Gaming Rig");
        assert_eq!(remote_cleared.max_concurrent_runs, None);
    }

    #[tokio::test]
    async fn local_acp_provider_cache_reuses_arc_and_evicts_on_config_logout_cleanup_and_session_eviction()
     {
        use crate::owner::backend::OwnerBackend as _;
        use crate::runtime::{
            ChatProviderError, ChatProviderTurnOutput, ChatProviderTurnRequest, ChatTurnEvent,
            HarnessCapabilities, HarnessProviderDescriptor,
        };
        use dispatch_core::{ChatSessionId, ChatTurnId};
        use tokio::sync::mpsc;

        struct SpyLocalAcpProvider {
            runtime_kind: RuntimeKind,
            evicted: Arc<StdMutex<Vec<(OrgId, ChatSessionId)>>>,
            evict_all_calls: Arc<std::sync::atomic::AtomicUsize>,
            on_evict_all: Option<Arc<dyn Fn() + Send + Sync>>,
        }

        #[async_trait::async_trait]
        impl HarnessProvider for SpyLocalAcpProvider {
            fn runtime_kind(&self) -> RuntimeKind {
                self.runtime_kind
            }

            fn descriptor(&self) -> HarnessProviderDescriptor {
                HarnessProviderDescriptor {
                    runtime_kind: self.runtime_kind,
                    provider_id: "spy-acp".to_string(),
                    display_name: "Spy ACP".to_string(),
                    configured: true,
                    models: Vec::new(),
                    capabilities: HarnessCapabilities::default(),
                }
            }

            async fn run_turn(
                &self,
                _req: ChatProviderTurnRequest,
                _event_tx: mpsc::Sender<ChatTurnEvent>,
            ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
                Err(ChatProviderError::Unconfigured)
            }

            async fn steer_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _guidance: &str,
            ) -> Result<(), ChatProviderError> {
                Err(ChatProviderError::TurnNotRunning)
            }

            async fn interrupt_turn(
                &self,
                _session_id: &ChatSessionId,
                _turn_id: &ChatTurnId,
                _reason: &str,
            ) -> Result<(), ChatProviderError> {
                Err(ChatProviderError::TurnNotRunning)
            }

            async fn evict_session(&self, org_id: &OrgId, session_id: &ChatSessionId) {
                self.evicted
                    .lock()
                    .unwrap()
                    .push((org_id.clone(), session_id.clone()));
            }

            async fn evict_all_sessions(&self) {
                self.evict_all_calls
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if let Some(ref hook) = self.on_evict_all {
                    hook();
                }
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let backend = Arc::new(InMemoryOwnerBackend::new());
        let org_id = OrgId::new("org_local_acp_cache").unwrap();
        backend
            .seed_organization(Organization::new(org_id.clone(), "Cache Org", "cache-org").unwrap())
            .await
            .unwrap();
        let team_id = TeamId::new("team_local_acp_cache").unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Eng", "ENG").unwrap())
            .await
            .unwrap();

        let cfg = Arc::new(ServerConfig::from_map(&HashMap::new()).unwrap());
        let owner = OwnerService::new(backend.clone(), cfg);

        for runtime in [RuntimeKind::Antigravity, RuntimeKind::CursorCloud] {
            let hosts = HostService::in_memory_default()
                .with_data_dir(tmp.path().to_path_buf())
                .with_allow_custom_binaries(true);
            let agent_id = AgentId::new(format!("agent_local_{}", runtime.as_str())).unwrap();
            let agent = Agent::new(
                agent_id.clone(),
                org_id.clone(),
                team_id.clone(),
                "Local ACP Agent",
                "Engineer",
                runtime,
            )
            .unwrap();
            backend.seed_agent(agent.clone()).await.unwrap();

            let now = Utc::now();
            let connected_record = |binary_path: Option<&str>| AgentHarnessAuthRecord {
                agent_id: agent_id.clone(),
                org_id: org_id.clone(),
                runtime_kind: runtime,
                mode: MODE_LOCAL_ACP.to_string(),
                config_json: serde_json::to_value(StoredAgentHarnessConfigJson {
                    binary_path: binary_path.map(str::to_string),
                    ..StoredAgentHarnessConfigJson::default()
                })
                .unwrap(),
                encrypted_secret_blob: None,
                secret_nonce: None,
                account_hint: Some("acct@example.test".to_string()),
                last_verified_at: Some(now),
                last_status: Some(AgentHarnessAuthStatus::Connected.as_str().to_string()),
                last_error: None,
                created_at: now,
                updated_at: now,
            };

            backend
                .upsert_agent_harness_auth(&connected_record(None))
                .await
                .unwrap();

            // 1. Two consecutive resolves return the EXACT same Arc (preserving the warm pool).
            let p1 = match hosts
                .resolve_harness_provider_for_agent(&owner, &org_id, &agent)
                .await
            {
                ResolvedAgentHarness::Resolved(p) => p,
                _ => panic!("expected Resolved for {runtime:?}"),
            };
            let p2 = match hosts
                .resolve_harness_provider_for_agent(&owner, &org_id, &agent)
                .await
            {
                ResolvedAgentHarness::Resolved(p) => p,
                _ => panic!("expected Resolved for {runtime:?}"),
            };
            assert!(
                Arc::ptr_eq(&p1, &p2),
                "consecutive resolves for local {runtime:?} ACP agent must reuse the same cached Arc"
            );

            // 2. Fingerprint change (e.g. custom binary path) replaces the cached provider with a new Arc.
            let custom_bin = tmp.path().join(format!("fake-{}-bin", runtime.as_str()));
            std::fs::write(&custom_bin, "#!/bin/sh\nexit 0\n").unwrap();
            let custom_bin_str = custom_bin.to_string_lossy().to_string();
            backend
                .upsert_agent_harness_auth(&connected_record(Some(&custom_bin_str)))
                .await
                .unwrap();
            let p3 = match hosts
                .resolve_harness_provider_for_agent(&owner, &org_id, &agent)
                .await
            {
                ResolvedAgentHarness::Resolved(p) => p,
                _ => panic!("expected Resolved after binary change"),
            };
            assert!(
                !Arc::ptr_eq(&p1, &p3),
                "changing local ACP binary fingerprint must replace cached Arc"
            );

            // 3. Updating provider config via `update_agent_auth` evicts the cached provider.
            hosts
                .update_agent_auth(
                    &owner,
                    Some(org_id.as_str()),
                    &agent_id,
                    UpdateAgentHarnessAuthRequest {
                        mode: Some(MODE_LOCAL_ACP.to_string()),
                        binary_path: None,
                        clear_binary_path: true,
                        ..UpdateAgentHarnessAuthRequest::default()
                    },
                )
                .await
                .unwrap();
            assert!(
                !hosts
                    .local_acp_providers
                    .lock()
                    .unwrap()
                    .entries
                    .contains_key(&(org_id.clone(), agent_id.clone())),
                "updating agent auth config must evict cached local ACP provider"
            );

            // Re-seed connected & populate cache again.
            backend
                .upsert_agent_harness_auth(&connected_record(None))
                .await
                .unwrap();
            let p4 = match hosts
                .resolve_harness_provider_for_agent(&owner, &org_id, &agent)
                .await
            {
                ResolvedAgentHarness::Resolved(p) => p,
                _ => panic!("expected Resolved after re-connect"),
            };
            assert!(!Arc::ptr_eq(&p3, &p4));

            // 4. Logout evicts the cached local ACP provider.
            hosts
                .sign_out_agent_auth(&owner, Some(org_id.as_str()), &agent_id)
                .await
                .unwrap();
            assert!(
                !hosts
                    .local_acp_providers
                    .lock()
                    .unwrap()
                    .entries
                    .contains_key(&(org_id.clone(), agent_id.clone())),
                "logout must evict cached local ACP provider"
            );

            // 5. Cleanup (host reassignment / runtime change / deletion) evicts the cached provider.
            backend
                .upsert_agent_harness_auth(&connected_record(None))
                .await
                .unwrap();
            let _p5 = match hosts
                .resolve_harness_provider_for_agent(&owner, &org_id, &agent)
                .await
            {
                ResolvedAgentHarness::Resolved(p) => p,
                _ => panic!("expected Resolved before cleanup"),
            };
            assert!(
                hosts
                    .local_acp_providers
                    .lock()
                    .unwrap()
                    .entries
                    .contains_key(&(org_id.clone(), agent_id.clone()))
            );
            hosts.cleanup_agent_runtime(&agent_id).await;
            assert!(
                !hosts
                    .local_acp_providers
                    .lock()
                    .unwrap()
                    .entries
                    .contains_key(&(org_id.clone(), agent_id.clone())),
                "cleanup_agent_runtime must evict cached local ACP provider"
            );

            // 6. `evict_session_for_agent` forwards `evict_session(org_id, session_id)` to the
            //    cached local ACP provider, and eviction/replacement/shutdown races await
            //    `evict_all_sessions()` and fail closed on stale cache epochs.
            let evicted_log: Arc<StdMutex<Vec<(OrgId, ChatSessionId)>>> =
                Arc::new(StdMutex::new(Vec::new()));
            let evict_all_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let spy: Arc<dyn HarnessProvider> = Arc::new(SpyLocalAcpProvider {
                runtime_kind: runtime,
                evicted: Arc::clone(&evicted_log),
                evict_all_calls: Arc::clone(&evict_all_calls),
                on_evict_all: None,
            });
            let fp_a = LocalAcpProviderFingerprint {
                runtime_kind: runtime,
                mode: MODE_LOCAL_ACP.to_string(),
                binary: default_binary_for(runtime).to_string(),
                args: Vec::new(),
                isolated_home_dir: tmp.path().to_path_buf(),
                mcp_bin: "dispatch-mcp".to_string(),
            };
            hosts.local_acp_providers.lock().unwrap().entries.insert(
                (org_id.clone(), agent_id.clone()),
                CachedLocalAcpProvider {
                    fingerprint: fp_a.clone(),
                    provider: Arc::clone(&spy),
                },
            );
            let sid = ChatSessionId::new("chat_local_evict_1").unwrap();
            hosts
                .evict_session_for_agent(&owner, &org_id, &agent_id, &sid)
                .await;
            assert_eq!(
                *evicted_log.lock().unwrap(),
                vec![(org_id.clone(), sid)],
                "evict_session_for_agent must invoke evict_session on cached local ACP provider"
            );

            // Concurrent insert with identical fingerprint reuses existing entry without evicting.
            let (ep_g, ep_a, ep_m, _) = hosts
                .snapshot_local_acp_cache_epochs(&agent_id)
                .expect("not shutting down");
            let epochs = (ep_g, ep_a, ep_m);
            let candidate_same: Arc<dyn HarnessProvider> = Arc::new(SpyLocalAcpProvider {
                runtime_kind: runtime,
                evicted: Arc::new(StdMutex::new(Vec::new())),
                evict_all_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                on_evict_all: None,
            });
            let reused = hosts
                .cache_local_acp_provider(
                    (org_id.clone(), agent_id.clone()),
                    epochs,
                    fp_a.clone(),
                    Arc::clone(&candidate_same),
                )
                .await
                .expect("current epoch must resolve cached provider");
            assert!(
                Arc::ptr_eq(&reused, &spy),
                "same-fingerprint concurrent insert must reuse existing cached provider"
            );
            assert_eq!(evict_all_calls.load(std::sync::atomic::Ordering::SeqCst), 0);

            // Fingerprint change displaces existing provider and awaits its `evict_all_sessions`.
            let mut fp_b = fp_a.clone();
            fp_b.binary = "/custom/replacement-bin".to_string();
            let replacement_evict_all = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let candidate_diff: Arc<dyn HarnessProvider> = Arc::new(SpyLocalAcpProvider {
                runtime_kind: runtime,
                evicted: Arc::new(StdMutex::new(Vec::new())),
                evict_all_calls: Arc::clone(&replacement_evict_all),
                on_evict_all: None,
            });
            let replaced = hosts
                .cache_local_acp_provider(
                    (org_id.clone(), agent_id.clone()),
                    epochs,
                    fp_b.clone(),
                    Arc::clone(&candidate_diff),
                )
                .await
                .expect("current epoch replacement must succeed");
            assert!(Arc::ptr_eq(&replaced, &candidate_diff));
            assert_eq!(
                evict_all_calls.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "displaced provider must have evict_all_sessions awaited"
            );

            // Explicit eviction awaits `evict_all_sessions` AND bumps the agent cache epoch so a
            // concurrent stale resolve fails closed (`None`) instead of caching/returning stale.
            let (pe_g, pe_a, pe_m, _) = hosts
                .snapshot_local_acp_cache_epochs(&agent_id)
                .expect("not shutting down");
            let pre_evict_epochs = (pe_g, pe_a, pe_m);
            hosts.evict_local_acp_provider(&org_id, &agent_id).await;
            assert_eq!(
                replacement_evict_all.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "evict_local_acp_provider must await evict_all_sessions"
            );
            let stale_candidate: Arc<dyn HarnessProvider> = Arc::new(SpyLocalAcpProvider {
                runtime_kind: runtime,
                evicted: Arc::new(StdMutex::new(Vec::new())),
                evict_all_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                on_evict_all: None,
            });
            let after_evict = hosts
                .cache_local_acp_provider(
                    (org_id.clone(), agent_id.clone()),
                    pre_evict_epochs,
                    fp_a.clone(),
                    Arc::clone(&stale_candidate),
                )
                .await;
            assert!(
                after_evict.is_none(),
                "evict_local_acp_provider epoch bump must fail closed (return None)"
            );
            assert!(
                !hosts
                    .local_acp_providers
                    .lock()
                    .unwrap()
                    .entries
                    .contains_key(&(org_id.clone(), agent_id.clone())),
                "stale epoch after evict_local_acp_provider must not populate cache"
            );

            // `test_agent_auth` non-connected probe evicts & bumps the agent cache epoch so a
            // concurrent stale resolve fails closed (`None`).
            backend
                .upsert_agent_harness_auth(&connected_record(None))
                .await
                .unwrap();
            let _ = hosts
                .resolve_harness_provider_for_agent(&owner, &org_id, &agent)
                .await;
            let (pt_g, pt_a, pt_m, _) = hosts
                .snapshot_local_acp_cache_epochs(&agent_id)
                .expect("not shutting down");
            let pre_test_auth_epochs = (pt_g, pt_a, pt_m);
            let test_item = hosts
                .test_agent_auth(&owner, Some(org_id.as_str()), &agent_id)
                .await
                .unwrap();
            assert_ne!(test_item.status, AgentHarnessAuthStatus::Connected);
            let after_test_auth = hosts
                .cache_local_acp_provider(
                    (org_id.clone(), agent_id.clone()),
                    pre_test_auth_epochs,
                    fp_a.clone(),
                    Arc::clone(&stale_candidate),
                )
                .await;
            assert!(
                after_test_auth.is_none(),
                "non-connected test_agent_auth eviction must fail closed for concurrent stale resolve"
            );
            assert!(
                !hosts
                    .local_acp_providers
                    .lock()
                    .unwrap()
                    .entries
                    .contains_key(&(org_id.clone(), agent_id.clone()))
            );

            // Epoch bump while awaiting a displaced provider's `evict_all_sessions` must fail
            // closed (`None`) instead of returning an invalidated replacement.
            let (r_g, r_a, r_m, _) = hosts
                .snapshot_local_acp_cache_epochs(&agent_id)
                .expect("not shutting down");
            let race_epochs = (r_g, r_a, r_m);
            let cache_for_race = Arc::clone(&hosts.local_acp_providers);
            let aid_for_race = agent_id.clone();
            let race_old: Arc<dyn HarnessProvider> = Arc::new(SpyLocalAcpProvider {
                runtime_kind: runtime,
                evicted: Arc::new(StdMutex::new(Vec::new())),
                evict_all_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                on_evict_all: Some(Arc::new(move || {
                    let mut cache = cache_for_race.lock().unwrap();
                    let ep = cache.agent_epochs.entry(aid_for_race.clone()).or_insert(0);
                    *ep = ep.saturating_add(1);
                })),
            });
            assert!(
                hosts
                    .cache_local_acp_provider(
                        (org_id.clone(), agent_id.clone()),
                        race_epochs,
                        fp_a.clone(),
                        race_old,
                    )
                    .await
                    .is_some()
            );
            assert!(
                hosts
                    .cache_local_acp_provider(
                        (org_id.clone(), agent_id.clone()),
                        race_epochs,
                        fp_b,
                        Arc::clone(&stale_candidate),
                    )
                    .await
                    .is_none(),
                "epoch change during displacement teardown must fail closed"
            );

            // `shutdown_all` sets sticky `shutting_down` & bumps `global_epoch` so both stale and
            // fresh post-shutdown calls fail closed (`None` / `AuthRequired`).
            let (ps_g, ps_a, ps_m, _) = hosts
                .snapshot_local_acp_cache_epochs(&agent_id)
                .expect("not shutting down");
            let pre_shutdown_epochs = (ps_g, ps_a, ps_m);
            hosts.shutdown_all().await;
            assert!(
                hosts.snapshot_local_acp_cache_epochs(&agent_id).is_none(),
                "snapshot_local_acp_cache_epochs must return None when shutting_down is set"
            );
            let after_shutdown = hosts
                .cache_local_acp_provider(
                    (org_id.clone(), agent_id.clone()),
                    pre_shutdown_epochs,
                    fp_a.clone(),
                    Arc::clone(&stale_candidate),
                )
                .await;
            assert!(
                after_shutdown.is_none(),
                "shutdown_all global_epoch bump must fail closed (return None)"
            );
            let post_shutdown_epochs = {
                let cache = hosts.local_acp_providers.lock().unwrap();
                (
                    cache.global_epoch,
                    cache.agent_epochs.get(&agent_id).copied().unwrap_or(0),
                    cache.acp_mode_epochs.get(&agent_id).copied().unwrap_or(0),
                )
            };
            let after_shutdown_fresh = hosts
                .cache_local_acp_provider(
                    (org_id.clone(), agent_id.clone()),
                    post_shutdown_epochs,
                    fp_a,
                    stale_candidate,
                )
                .await;
            assert!(
                after_shutdown_fresh.is_none(),
                "sticky shutting_down must fail closed even with fresh post-shutdown epochs"
            );
            assert!(
                !hosts
                    .local_acp_providers
                    .lock()
                    .unwrap()
                    .entries
                    .contains_key(&(org_id.clone(), agent_id.clone())),
                "post-shutdown calls must not populate cache"
            );
            backend
                .upsert_agent_harness_auth(&connected_record(None))
                .await
                .unwrap();
            assert!(
                matches!(
                    hosts
                        .resolve_harness_provider_for_agent(&owner, &org_id, &agent)
                        .await,
                    ResolvedAgentHarness::AuthRequired(_)
                ),
                "lookup during/after shutdown_all must fail closed"
            );
        }

        // Codex `MODE_MANAGED_LOCAL` must also fail closed after `shutdown_all()` and must not
        // insert into `managed_codex_agents`.
        let codex_hosts = HostService::in_memory_default()
            .with_data_dir(tmp.path().to_path_buf())
            .with_allow_custom_binaries(true);
        let codex_agent_id = AgentId::new("agent_local_codex_shutdown").unwrap();
        let codex_agent = Agent::new(
            codex_agent_id.clone(),
            org_id.clone(),
            team_id.clone(),
            "Local Codex Agent",
            "Engineer",
            RuntimeKind::Codex,
        )
        .unwrap();
        backend.seed_agent(codex_agent.clone()).await.unwrap();
        let now = Utc::now();
        backend
            .upsert_agent_harness_auth(&AgentHarnessAuthRecord {
                agent_id: codex_agent_id.clone(),
                org_id: org_id.clone(),
                runtime_kind: RuntimeKind::Codex,
                mode: MODE_MANAGED_LOCAL.to_string(),
                config_json: serde_json::to_value(StoredAgentHarnessConfigJson::default()).unwrap(),
                encrypted_secret_blob: None,
                secret_nonce: None,
                account_hint: Some("codex@example.test".to_string()),
                last_verified_at: Some(now),
                last_status: Some(AgentHarnessAuthStatus::Connected.as_str().to_string()),
                last_error: None,
                created_at: now,
                updated_at: now,
            })
            .await
            .unwrap();
        assert!(
            matches!(
                codex_hosts
                    .resolve_harness_provider_for_agent(&owner, &org_id, &codex_agent)
                    .await,
                ResolvedAgentHarness::Resolved(_)
            ),
            "pre-shutdown managed Codex resolution must succeed"
        );
        assert!(
            codex_hosts
                .managed_codex_agents
                .lock()
                .unwrap()
                .contains_key(&codex_agent_id)
        );
        codex_hosts.shutdown_all().await;
        assert!(
            codex_hosts.managed_codex_agents.lock().unwrap().is_empty(),
            "shutdown_all must drain managed_codex_agents"
        );
        assert!(
            matches!(
                codex_hosts
                    .resolve_harness_provider_for_agent(&owner, &org_id, &codex_agent)
                    .await,
                ResolvedAgentHarness::AuthRequired(_)
            ),
            "post-shutdown Codex MODE_MANAGED_LOCAL resolution must fail closed"
        );
        // Concurrent cleanup between auth read and local Codex `MODE_MANAGED_LOCAL` insertion
        // must fail closed without populating `managed_codex_agents`.
        let codex_race_hosts = HostService::in_memory_default()
            .with_data_dir(tmp.path().to_path_buf())
            .with_allow_custom_binaries(true);
        let codex_race_agent_id = AgentId::new("agent_local_codex_cleanup_race").unwrap();
        let codex_race_agent = Agent::new(
            codex_race_agent_id.clone(),
            org_id.clone(),
            team_id.clone(),
            "Local Codex Race Agent",
            "Engineer",
            RuntimeKind::Codex,
        )
        .unwrap();
        backend.seed_agent(codex_race_agent.clone()).await.unwrap();
        backend
            .upsert_agent_harness_auth(&AgentHarnessAuthRecord {
                agent_id: codex_race_agent_id.clone(),
                org_id: org_id.clone(),
                runtime_kind: RuntimeKind::Codex,
                mode: MODE_MANAGED_LOCAL.to_string(),
                config_json: serde_json::to_value(StoredAgentHarnessConfigJson::default()).unwrap(),
                encrypted_secret_blob: None,
                secret_nonce: None,
                account_hint: Some("codex-race@example.test".to_string()),
                last_verified_at: Some(now),
                last_status: Some(AgentHarnessAuthStatus::Connected.as_str().to_string()),
                last_error: None,
                created_at: now,
                updated_at: now,
            })
            .await
            .unwrap();
        let pre_switch_acp_epochs = codex_race_hosts
            .snapshot_local_acp_cache_epochs(&codex_race_agent_id)
            .expect("not shutting down");
        let race_cache = Arc::clone(&codex_race_hosts.local_acp_providers);
        let race_aid = codex_race_agent_id.clone();
        let race_acp_fp = LocalAcpProviderFingerprint {
            runtime_kind: RuntimeKind::Antigravity,
            mode: MODE_LOCAL_ACP.to_string(),
            binary: default_binary_for(RuntimeKind::Antigravity).to_string(),
            args: Vec::new(),
            isolated_home_dir: tmp.path().to_path_buf(),
            mcp_bin: "dispatch-mcp".to_string(),
        };
        let race_acp_spy: Arc<dyn HarnessProvider> = Arc::new(SpyLocalAcpProvider {
            runtime_kind: RuntimeKind::Antigravity,
            evicted: Arc::new(StdMutex::new(Vec::new())),
            evict_all_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            on_evict_all: Some(Arc::new(move || {
                // Simulate concurrent cleanup bumping `agent_epochs` between auth read and
                // `managed_codex_agents` insertion.
                let mut cache = race_cache.lock().unwrap();
                let ep = cache.agent_epochs.entry(race_aid.clone()).or_insert(0);
                *ep = ep.saturating_add(1);
            })),
        });
        codex_race_hosts
            .local_acp_providers
            .lock()
            .unwrap()
            .entries
            .insert(
                (org_id.clone(), codex_race_agent_id.clone()),
                CachedLocalAcpProvider {
                    fingerprint: race_acp_fp.clone(),
                    provider: race_acp_spy,
                },
            );
        assert!(
            matches!(
                codex_race_hosts
                    .resolve_harness_provider_for_agent(&owner, &org_id, &codex_race_agent)
                    .await,
                ResolvedAgentHarness::AuthRequired(_)
            ),
            "concurrent cleanup between auth read and Codex MODE_MANAGED_LOCAL insertion must fail closed"
        );
        assert!(
            codex_race_hosts
                .managed_codex_agents
                .lock()
                .unwrap()
                .is_empty(),
            "failed-closed Codex MODE_MANAGED_LOCAL resolution must not populate managed_codex_agents"
        );
        // Mode switch also bumped `acp_mode_epochs`, so a stale ACP resolution cannot repopulate
        // `local_acp_providers`, and stale `evict_local_acp_for_mode_switch` fails closed without
        // mutating `acp_mode_epochs`.
        let stale_acp_spy: Arc<dyn HarnessProvider> = Arc::new(SpyLocalAcpProvider {
            runtime_kind: RuntimeKind::Antigravity,
            evicted: Arc::new(StdMutex::new(Vec::new())),
            evict_all_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            on_evict_all: None,
        });
        assert!(
            codex_race_hosts
                .cache_local_acp_provider(
                    (org_id.clone(), codex_race_agent_id.clone()),
                    (
                        pre_switch_acp_epochs.0,
                        pre_switch_acp_epochs.1,
                        pre_switch_acp_epochs.2,
                    ),
                    race_acp_fp.clone(),
                    Arc::clone(&stale_acp_spy),
                )
                .await
                .is_none(),
            "racing ACP resolve after mode switch must fail closed"
        );
        let acp_mode_epoch_before = codex_race_hosts
            .local_acp_providers
            .lock()
            .unwrap()
            .acp_mode_epochs
            .get(&codex_race_agent_id)
            .copied()
            .unwrap_or(0);
        assert!(
            !codex_race_hosts
                .evict_local_acp_for_mode_switch(
                    &org_id,
                    &codex_race_agent_id,
                    pre_switch_acp_epochs.0,
                    pre_switch_acp_epochs.1,
                    None,
                    true,
                )
                .await,
            "stale evict_local_acp_for_mode_switch must fail closed"
        );
        assert_eq!(
            codex_race_hosts
                .local_acp_providers
                .lock()
                .unwrap()
                .acp_mode_epochs
                .get(&codex_race_agent_id)
                .copied()
                .unwrap_or(0),
            acp_mode_epoch_before,
            "stale evict_local_acp_for_mode_switch must not mutate acp_mode_epochs"
        );
        // `persist_agent_auth_probe_status(Connected)` bumps `agent_epochs` only on transitions
        // to `Connected` or OAuth completion (never on no-op `Connected` -> `Connected` probes),
        // preventing a stale pre-OAuth `evict_local_runtime_caches_if_epochs_match` from tearing
        // down newly authenticated runtimes, while a non-Connected persist evicts under the lock.
        let pre_same_mode_codex_ep = codex_race_hosts
            .snapshot_local_acp_cache_epochs(&codex_race_agent_id)
            .expect("not shutting down")
            .3;
        assert!(
            matches!(
                codex_race_hosts
                    .resolve_harness_provider_for_agent(&owner, &org_id, &codex_race_agent)
                    .await,
                ResolvedAgentHarness::Resolved(_)
            ),
            "fresh Codex MODE_MANAGED_LOCAL resolution must succeed"
        );
        let pooled_sup = Arc::clone(
            codex_race_hosts
                .managed_codex_agents
                .lock()
                .unwrap()
                .get(&codex_race_agent_id)
                .expect("managed Codex supervisor pooled"),
        );
        assert_eq!(
            codex_race_hosts
                .snapshot_local_acp_cache_epochs(&codex_race_agent_id)
                .expect("not shutting down")
                .3,
            pre_same_mode_codex_ep,
            "MODE_MANAGED_LOCAL resolution must not bump codex_mode_epochs"
        );
        // Non-OAuth no-op `Connected` -> `Connected` probe must NOT bump `agent_epochs`.
        let pre_noop_epochs = codex_race_hosts
            .snapshot_local_acp_cache_epochs(&codex_race_agent_id)
            .expect("not shutting down");
        let existing_codex_auth = owner
            .backend()
            .get_agent_harness_auth(&org_id, &codex_race_agent_id)
            .await
            .unwrap();
        let noop_connected_ctx = AgentAuthProbeContext::from_snapshot(
            HostId::local(),
            MODE_MANAGED_LOCAL,
            &StoredAgentHarnessConfigJson::default(),
            existing_codex_auth.as_ref(),
            codex_race_hosts.agent_auth_mutation_epoch(&codex_race_agent_id),
            codex_race_hosts.agent_auth_probe_epoch(&codex_race_agent_id),
            false,
        );
        assert!(
            codex_race_hosts
                .persist_agent_auth_probe_status(
                    &owner,
                    &org_id,
                    &codex_race_agent_id,
                    RuntimeKind::Codex,
                    &noop_connected_ctx,
                    AgentHarnessAuthStatus::Connected,
                    Some("noop@example.test".to_string()),
                    None,
                )
                .await
                .is_some()
        );
        assert_eq!(
            codex_race_hosts
                .snapshot_local_acp_cache_epochs(&codex_race_agent_id)
                .expect("not shutting down")
                .1,
            pre_noop_epochs.1,
            "no-op Connected -> Connected non-OAuth probe must not bump agent_epochs"
        );
        // OAuth completion `Connected` -> `Connected` probe MUST bump `agent_epochs`.
        let pre_oauth_epochs = codex_race_hosts
            .snapshot_local_acp_cache_epochs(&codex_race_agent_id)
            .expect("not shutting down");
        let existing_codex_auth = owner
            .backend()
            .get_agent_harness_auth(&org_id, &codex_race_agent_id)
            .await
            .unwrap();
        let oauth_connected_ctx = AgentAuthProbeContext::from_snapshot(
            HostId::local(),
            MODE_MANAGED_LOCAL,
            &StoredAgentHarnessConfigJson::default(),
            existing_codex_auth.as_ref(),
            codex_race_hosts.agent_auth_mutation_epoch(&codex_race_agent_id),
            codex_race_hosts.agent_auth_probe_epoch(&codex_race_agent_id),
            true,
        );
        assert!(
            codex_race_hosts
                .persist_agent_auth_probe_status(
                    &owner,
                    &org_id,
                    &codex_race_agent_id,
                    RuntimeKind::Codex,
                    &oauth_connected_ctx,
                    AgentHarnessAuthStatus::Connected,
                    Some("post-oauth@example.test".to_string()),
                    None,
                )
                .await
                .is_some()
        );
        let post_oauth_epochs = codex_race_hosts
            .snapshot_local_acp_cache_epochs(&codex_race_agent_id)
            .expect("not shutting down");
        assert_eq!(
            post_oauth_epochs.1,
            pre_oauth_epochs.1 + 1,
            "OAuth Connected probe persistence must bump agent_epochs without evicting"
        );
        assert!(
            codex_race_hosts
                .managed_codex_agents
                .lock()
                .unwrap()
                .contains_key(&codex_race_agent_id),
            "Connected probe persistence must not evict existing runtime caches"
        );
        // Non-Codex mode switch (`evict_managed_codex = true`), ACP insert/hit, and ACP lookup hit
        // all evict stale `managed_codex_agents` and bump `codex_mode_epochs`.
        assert!(
            codex_race_hosts
                .evict_local_acp_for_mode_switch(
                    &org_id,
                    &codex_race_agent_id,
                    post_oauth_epochs.0,
                    post_oauth_epochs.1,
                    None,
                    true,
                )
                .await
        );
        assert!(
            codex_race_hosts
                .managed_codex_agents
                .lock()
                .unwrap()
                .is_empty(),
            "non-Codex evict_local_acp_for_mode_switch must evict managed_codex_agents"
        );
        let after_non_codex_ep = codex_race_hosts
            .snapshot_local_acp_cache_epochs(&codex_race_agent_id)
            .expect("not shutting down");
        assert_eq!(
            after_non_codex_ep.3,
            post_oauth_epochs.3 + 1,
            "non-Codex evict_local_acp_for_mode_switch must bump codex_mode_epochs"
        );
        assert!(
            !codex_race_hosts
                .evict_local_acp_for_mode_switch(
                    &org_id,
                    &codex_race_agent_id,
                    post_oauth_epochs.0,
                    post_oauth_epochs.1,
                    Some(post_oauth_epochs.3),
                    false,
                )
                .await,
            "stale codex_mode_epoch must fail closed on MODE_MANAGED_LOCAL evict"
        );
        assert_eq!(
            codex_race_hosts
                .snapshot_local_acp_cache_epochs(&codex_race_agent_id)
                .expect("not shutting down")
                .2,
            after_non_codex_ep.2,
            "stale codex_mode_epoch must not bump acp_mode_epochs"
        );
        codex_race_hosts
            .managed_codex_agents
            .lock()
            .unwrap()
            .insert(codex_race_agent_id.clone(), Arc::clone(&pooled_sup));
        let acp_ep = (
            after_non_codex_ep.0,
            after_non_codex_ep.1,
            after_non_codex_ep.2,
        );
        assert!(
            codex_race_hosts
                .cache_local_acp_provider(
                    (org_id.clone(), codex_race_agent_id.clone()),
                    acp_ep,
                    race_acp_fp.clone(),
                    Arc::clone(&stale_acp_spy),
                )
                .await
                .is_some()
        );
        assert!(
            codex_race_hosts
                .managed_codex_agents
                .lock()
                .unwrap()
                .is_empty(),
            "cache_local_acp_provider insert must evict stale managed_codex_agents"
        );
        codex_race_hosts
            .managed_codex_agents
            .lock()
            .unwrap()
            .insert(codex_race_agent_id.clone(), Arc::clone(&pooled_sup));
        assert!(
            codex_race_hosts
                .cache_local_acp_provider(
                    (org_id.clone(), codex_race_agent_id.clone()),
                    acp_ep,
                    race_acp_fp.clone(),
                    Arc::clone(&stale_acp_spy),
                )
                .await
                .is_some()
        );
        assert!(
            codex_race_hosts
                .managed_codex_agents
                .lock()
                .unwrap()
                .is_empty(),
            "cache_local_acp_provider hit must evict stale managed_codex_agents"
        );
        codex_race_hosts
            .managed_codex_agents
            .lock()
            .unwrap()
            .insert(codex_race_agent_id.clone(), Arc::clone(&pooled_sup));
        assert!(
            codex_race_hosts
                .lookup_cached_local_acp_provider(
                    &(org_id.clone(), codex_race_agent_id.clone()),
                    acp_ep,
                    &race_acp_fp,
                )
                .await
                .expect("ACP lookup hit succeeds")
                .is_some()
        );
        assert!(
            codex_race_hosts
                .managed_codex_agents
                .lock()
                .unwrap()
                .is_empty(),
            "lookup_cached_local_acp_provider hit must evict stale managed_codex_agents"
        );
        assert_eq!(
            codex_race_hosts
                .snapshot_local_acp_cache_epochs(&codex_race_agent_id)
                .expect("not shutting down")
                .3,
            after_non_codex_ep.3 + 3,
            "ACP insert, hit, and lookup hit must each bump codex_mode_epochs"
        );
        codex_race_hosts
            .managed_codex_agents
            .lock()
            .unwrap()
            .insert(codex_race_agent_id.clone(), pooled_sup);
        codex_race_hosts
            .evict_local_runtime_caches_if_epochs_match(
                &codex_race_agent_id,
                pre_oauth_epochs.0,
                pre_oauth_epochs.1,
            )
            .await;
        assert!(
            codex_race_hosts
                .managed_codex_agents
                .lock()
                .unwrap()
                .contains_key(&codex_race_agent_id),
            "stale evict_local_runtime_caches_if_epochs_match must not evict post-OAuth runtime"
        );
        assert_eq!(
            codex_race_hosts
                .snapshot_local_acp_cache_epochs(&codex_race_agent_id)
                .expect("not shutting down")
                .1,
            post_oauth_epochs.1,
            "stale evict_local_runtime_caches_if_epochs_match must not mutate agent_epochs"
        );
        codex_race_hosts
            .evict_local_runtime_caches_if_epochs_match(
                &codex_race_agent_id,
                post_oauth_epochs.0,
                post_oauth_epochs.1,
            )
            .await;
        assert!(
            codex_race_hosts
                .managed_codex_agents
                .lock()
                .unwrap()
                .is_empty(),
            "matching evict_local_runtime_caches_if_epochs_match must evict managed Codex supervisor"
        );
        assert!(
            matches!(
                codex_race_hosts
                    .resolve_harness_provider_for_agent(&owner, &org_id, &codex_race_agent)
                    .await,
                ResolvedAgentHarness::Resolved(_)
            ),
            "second Codex MODE_MANAGED_LOCAL resolution must succeed"
        );
        assert!(
            codex_race_hosts
                .managed_codex_agents
                .lock()
                .unwrap()
                .contains_key(&codex_race_agent_id)
        );
        let non_connected_ctx = AgentAuthProbeContext::from_snapshot(
            HostId::local(),
            MODE_MANAGED_LOCAL,
            &StoredAgentHarnessConfigJson::default(),
            owner
                .backend()
                .get_agent_harness_auth(&org_id, &codex_race_agent_id)
                .await
                .unwrap()
                .as_ref(),
            codex_race_hosts.agent_auth_mutation_epoch(&codex_race_agent_id),
            codex_race_hosts.agent_auth_probe_epoch(&codex_race_agent_id),
            false,
        );
        assert!(
            codex_race_hosts
                .persist_agent_auth_probe_status(
                    &owner,
                    &org_id,
                    &codex_race_agent_id,
                    RuntimeKind::Codex,
                    &non_connected_ctx,
                    AgentHarnessAuthStatus::AuthRequired,
                    None,
                    None,
                )
                .await
                .is_some()
        );
        assert!(
            codex_race_hosts
                .managed_codex_agents
                .lock()
                .unwrap()
                .is_empty(),
            "non-Connected persist_agent_auth_probe_status must evict managed Codex supervisor under lock"
        );
        // Non-OAuth `AuthRequired` -> `Connected` transition MUST bump `agent_epochs`.
        let pre_transition_epochs = codex_race_hosts
            .snapshot_local_acp_cache_epochs(&codex_race_agent_id)
            .expect("not shutting down");
        let transition_ctx = AgentAuthProbeContext::from_snapshot(
            HostId::local(),
            MODE_MANAGED_LOCAL,
            &StoredAgentHarnessConfigJson::default(),
            owner
                .backend()
                .get_agent_harness_auth(&org_id, &codex_race_agent_id)
                .await
                .unwrap()
                .as_ref(),
            codex_race_hosts.agent_auth_mutation_epoch(&codex_race_agent_id),
            codex_race_hosts.agent_auth_probe_epoch(&codex_race_agent_id),
            false,
        );
        assert!(
            codex_race_hosts
                .persist_agent_auth_probe_status(
                    &owner,
                    &org_id,
                    &codex_race_agent_id,
                    RuntimeKind::Codex,
                    &transition_ctx,
                    AgentHarnessAuthStatus::Connected,
                    Some("reconnected@example.test".to_string()),
                    None,
                )
                .await
                .is_some()
        );
        assert_eq!(
            codex_race_hosts
                .snapshot_local_acp_cache_epochs(&codex_race_agent_id)
                .expect("not shutting down")
                .1,
            pre_transition_epochs.1 + 1,
            "AuthRequired -> Connected non-OAuth transition must bump agent_epochs"
        );

        assert!(
            codex_hosts.managed_codex_agents.lock().unwrap().is_empty(),
            "post-shutdown Codex MODE_MANAGED_LOCAL resolution must not insert into managed_codex_agents"
        );
    }
}
