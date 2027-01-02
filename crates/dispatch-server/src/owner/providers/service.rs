//! Core [`ProviderSetupService`] definition, constructors, builders, accessors, and lifecycle controls.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};

use dispatch_core::{OrgId, RuntimeKind};
use tokio::sync::Mutex as AsyncMutex;

use crate::auth::crypto::generate_public_id;
use crate::auth::{CryptoError, SecretCipher, SecretToken};
use crate::runtime::{
    ManagedCodexSupervisor, ManagedCodexTransport, ProviderAuthManager, ProviderCliTransport,
    StdManagedCodexTransport,
};

use super::policy::{EnvProviderDefaults, ProviderSecurityPolicy, non_empty_env, resolve_abs_dir};

type ProviderOpLockMap = Arc<StdMutex<HashMap<(OrgId, RuntimeKind), Arc<AsyncMutex<()>>>>>;
type ProviderDeleteEpochMap = Arc<StdMutex<HashMap<(OrgId, RuntimeKind), u64>>>;

/// Coordinates runtime provider persistence, AES-256-GCM secret encryption, official CLI
/// browser-OAuth login sessions, managed local `codex app-server` lifecycle, and hot-reloading of
/// [`ChatRuntimeEngine`](super::super::chat_engine::ChatRuntimeEngine).
#[derive(Clone)]
pub struct ProviderSetupService {
    pub(super) cipher: SecretCipher,
    pub(super) auth_manager: Arc<ProviderAuthManager>,
    pub(super) codex_transport: Arc<dyn ManagedCodexTransport>,
    pub(super) data_dir: PathBuf,
    pub(super) mcp_bin: String,
    pub(super) policy: ProviderSecurityPolicy,
    pub(super) env_defaults: EnvProviderDefaults,
    pub(super) managed_codex: Arc<StdMutex<HashMap<OrgId, Arc<ManagedCodexSupervisor>>>>,
    pub(super) active_managed_ports: Arc<StdMutex<HashMap<u16, usize>>>,
    op_locks: ProviderOpLockMap,
    delete_epochs: ProviderDeleteEpochMap,
    #[cfg(test)]
    pub(super) forced_hot_reload_error: Arc<StdMutex<Option<String>>>,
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

    pub(super) fn lock_for(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
    ) -> Arc<AsyncMutex<()>> {
        let mut map = self.op_locks.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            map.entry((org_id.clone(), runtime_kind))
                .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
        )
    }

    pub(super) fn delete_epoch(&self, org_id: &OrgId, runtime_kind: RuntimeKind) -> u64 {
        self.delete_epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(org_id.clone(), runtime_kind))
            .copied()
            .unwrap_or(0)
    }

    pub(super) fn bump_delete_epoch(&self, org_id: &OrgId, runtime_kind: RuntimeKind) {
        let mut map = self.delete_epochs.lock().unwrap_or_else(|e| e.into_inner());
        let entry = map.entry((org_id.clone(), runtime_kind)).or_insert(0);
        *entry = entry.wrapping_add(1);
    }

    pub(super) fn active_managed_codex_ports(&self) -> Vec<u16> {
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
}
