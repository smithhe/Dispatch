//! Hot-reloadable [`HarnessProviderRegistry`] mapping runtimes and per-org overrides to providers.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, RwLock as StdRwLock};

use dispatch_core::{ChatSessionId, OrgId, RuntimeKind};

use crate::writing::config::{AcpHarnessConfig, DEFAULT_ACP_ARGS, DEFAULT_ACP_BINARY};

use super::super::codex::CodexAdapterConfig;
use super::super::cursor_cloud::CursorCloudAdapterConfig;
use super::super::types::RuntimeSecret;
use super::acp::{
    AcpChatProvider, AntigravityChatProvider, DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
    DEFAULT_CURSOR_ACP_ARGS, DEFAULT_CURSOR_ACP_BINARY,
};
use super::codex::CodexChatProvider;
use super::contract::HarnessProvider;
use super::cursor::CursorCloudChatProvider;
use super::types::HarnessProviderDescriptor;

#[derive(Clone, Default)]
struct HarnessProviderRegistryInner {
    providers: BTreeMap<RuntimeKind, Arc<dyn HarnessProvider>>,
    org_providers: HashMap<OrgId, BTreeMap<RuntimeKind, Arc<dyn HarnessProvider>>>,
}

/// Hot-reloadable registry mapping [`RuntimeKind`] (and optional per-organization overrides) to
/// concrete [`HarnessProvider`] instances.
///
/// Cloning a [`HarnessProviderRegistry`] shares the underlying `Arc<RwLock<...>>` so updates
/// applied through the provider setup API immediately take effect across all cloned [`crate::AppState`]
/// handles without restarting `dispatch-server`.
#[derive(Clone, Default)]
pub struct HarnessProviderRegistry {
    inner: Arc<StdRwLock<HarnessProviderRegistryInner>>,
}

impl fmt::Debug for HarnessProviderRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HarnessProviderRegistry")
            .field("providers", &self.list_descriptors())
            .finish()
    }
}

impl HarnessProviderRegistry {
    /// Creates an empty [`HarnessProviderRegistry`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a deep, independent snapshot clone of this registry (used by builder helpers that
    /// want isolated mutations without mutating other instances).
    pub fn deep_clone(&self) -> Self {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        Self {
            inner: Arc::new(StdRwLock::new(guard.clone())),
        }
    }

    /// Creates a registry populated with all 3 first-class Dispatch runtimes (`Codex`,
    /// `CursorCloud`, `Antigravity`) in an honest unconfigured state.
    pub fn default_unconfigured() -> Self {
        let mut reg = Self::new();
        reg.register(Arc::new(CodexChatProvider::unconfigured()));
        reg.register(Arc::new(CursorCloudChatProvider::unconfigured()));
        reg.register(Arc::new(AntigravityChatProvider::unconfigured()));
        reg
    }

    /// Builds a registry from environment variables, wiring any configured live providers while
    /// keeping unconfigured first-class runtimes registered with `configured: false`.
    pub fn from_env_map(env: &HashMap<String, String>) -> Self {
        let mut reg = Self::default_unconfigured();

        if let Some(ws_url) = non_empty_env(env, "DISPATCH_CODEX_WS_URL") {
            let mut cfg = CodexAdapterConfig::new(ws_url);
            if let Some(tok) = non_empty_env(env, "DISPATCH_CODEX_AUTH_TOKEN") {
                cfg = cfg.with_auth_token(RuntimeSecret::new(tok));
            }
            if let Some(bin) = non_empty_env(env, "DISPATCH_MCP_BIN") {
                cfg = cfg.with_mcp_bin(bin);
            }
            match CodexChatProvider::new(cfg) {
                Ok(provider) => {
                    reg.register(Arc::new(provider));
                }
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "ignoring invalid DISPATCH_CODEX_WS_URL chat provider configuration"
                    );
                }
            }
        }

        let cursor_local_enabled = env
            .get("DISPATCH_CURSOR_LOCAL_ACP_ENABLED")
            .map(|v| {
                matches!(
                    v.trim().to_ascii_lowercase().as_str(),
                    "true" | "1" | "yes" | "on"
                )
            })
            .unwrap_or(false);

        if let Some(api_key) = non_empty_env(env, "DISPATCH_CURSOR_CLOUD_API_KEY") {
            let base = non_empty_env(env, "DISPATCH_CURSOR_CLOUD_API_URL")
                .unwrap_or(super::super::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL);
            let allow_insecure_local =
                non_empty_env(env, "DISPATCH_ALLOW_INSECURE_LOCAL_PROVIDER_URLS")
                    .map(|raw| {
                        matches!(
                            raw.to_ascii_lowercase().as_str(),
                            "true" | "1" | "yes" | "on"
                        )
                    })
                    .unwrap_or(false);
            let allowed_api_hosts: Vec<String> = env
                .get("DISPATCH_ALLOWED_CURSOR_API_HOSTS")
                .map(|raw| {
                    raw.split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(|s| s.trim_end_matches('.').to_ascii_lowercase())
                        .collect()
                })
                .unwrap_or_default();
            let cfg = CursorCloudAdapterConfig::new(base, RuntimeSecret::new(api_key))
                .with_enforce_public_api_ip(!allow_insecure_local)
                .with_allowed_api_hosts(allowed_api_hosts);
            match CursorCloudChatProvider::new(cfg) {
                Ok(provider) => {
                    reg.register(Arc::new(provider));
                }
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "ignoring invalid DISPATCH_CURSOR_CLOUD_API_URL chat provider configuration"
                    );
                }
            }
        } else if cursor_local_enabled {
            let binary = non_empty_env(env, "DISPATCH_CURSOR_ACP_BIN")
                .unwrap_or(DEFAULT_CURSOR_ACP_BINARY)
                .to_string();
            let args = match env.get("DISPATCH_CURSOR_ACP_ARGS") {
                Some(raw) => {
                    let parsed: Vec<String> = raw
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect();
                    if parsed.is_empty() {
                        DEFAULT_CURSOR_ACP_ARGS
                            .iter()
                            .map(|s| (*s).to_string())
                            .collect()
                    } else {
                        parsed
                    }
                }
                None => DEFAULT_CURSOR_ACP_ARGS
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect(),
            };
            let inherit_user_home = non_empty_env(env, "DISPATCH_CURSOR_ACP_INHERIT_HOME")
                .map(|raw| {
                    matches!(
                        raw.to_ascii_lowercase().as_str(),
                        "true" | "1" | "yes" | "on"
                    )
                })
                .unwrap_or(true);
            let cfg = AcpHarnessConfig {
                binary,
                args,
                inherit_user_home,
                handshake_timeout: DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
                ..AcpHarnessConfig::default()
            };
            match AcpChatProvider::cursor_local(cfg) {
                Ok(mut provider) => {
                    if let Some(bin) = non_empty_env(env, "DISPATCH_MCP_BIN") {
                        provider = provider.with_mcp_bin(bin);
                    }
                    reg.register(Arc::new(provider));
                }
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "ignoring invalid Cursor Local ACP chat provider configuration"
                    );
                }
            }
        }

        let agy_enabled = env
            .get("DISPATCH_ANTIGRAVITY_CHAT_ENABLED")
            .map(|v| {
                matches!(
                    v.trim().to_ascii_lowercase().as_str(),
                    "true" | "1" | "yes" | "on"
                )
            })
            .unwrap_or(false);
        if agy_enabled {
            let binary = non_empty_env(env, "DISPATCH_ANTIGRAVITY_BINARY")
                .or_else(|| non_empty_env(env, "DISPATCH_ANTIGRAVITY_ACP_BIN"))
                .or_else(|| non_empty_env(env, "DISPATCH_AI_CHAT_ACP_BIN"))
                .unwrap_or(DEFAULT_ACP_BINARY)
                .to_string();
            let args = match env
                .get("DISPATCH_ANTIGRAVITY_ARGS")
                .or_else(|| env.get("DISPATCH_ANTIGRAVITY_ACP_ARGS"))
                .or_else(|| env.get("DISPATCH_AI_CHAT_ACP_ARGS"))
            {
                Some(raw) => {
                    let parsed: Vec<String> = raw
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect();
                    if parsed.is_empty() {
                        DEFAULT_ACP_ARGS.iter().map(|s| (*s).to_string()).collect()
                    } else {
                        parsed
                    }
                }
                None => DEFAULT_ACP_ARGS.iter().map(|s| (*s).to_string()).collect(),
            };
            let inherit_user_home = non_empty_env(env, "DISPATCH_ANTIGRAVITY_ACP_INHERIT_HOME")
                .or_else(|| non_empty_env(env, "DISPATCH_ANTIGRAVITY_INHERIT_HOME"))
                .map(|raw| {
                    matches!(
                        raw.to_ascii_lowercase().as_str(),
                        "true" | "1" | "yes" | "on"
                    )
                })
                .unwrap_or(false);
            let cfg = AcpHarnessConfig {
                binary,
                args,
                inherit_user_home,
                handshake_timeout: DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
                ..AcpHarnessConfig::default()
            };
            match AntigravityChatProvider::new(cfg) {
                Ok(mut provider) => {
                    if let Some(bin) = non_empty_env(env, "DISPATCH_MCP_BIN") {
                        provider = provider.with_mcp_bin(bin);
                    }
                    reg.register(Arc::new(provider));
                }
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "ignoring invalid Antigravity ACP chat provider configuration"
                    );
                }
            }
        }

        reg
    }

    /// Builds a registry from the current process environment.
    pub fn from_env() -> Self {
        let map: HashMap<String, String> = std::env::vars().collect();
        Self::from_env_map(&map)
    }

    /// Registers (or replaces) a base [`HarnessProvider`] for its declared [`RuntimeKind`].
    pub fn register(&mut self, provider: Arc<dyn HarnessProvider>) -> &mut Self {
        self.register_live(provider);
        self
    }

    /// Hot-reloads a base [`HarnessProvider`] in place without restarting the server.
    /// Drops any replaced provider outside the registry write lock.
    pub fn register_live(&self, provider: Arc<dyn HarnessProvider>) {
        let replaced = {
            let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
            guard.providers.insert(provider.runtime_kind(), provider)
        };
        drop(replaced);
    }

    /// Hot-reloads an organization-scoped [`HarnessProvider`] override, returning the previously
    /// installed org override (if any) so callers can perform async teardown if needed.
    pub fn set_org_provider(
        &self,
        org_id: &OrgId,
        provider: Arc<dyn HarnessProvider>,
    ) -> Option<Arc<dyn HarnessProvider>> {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        guard
            .org_providers
            .entry(org_id.clone())
            .or_default()
            .insert(provider.runtime_kind(), provider)
    }

    /// Removes an organization-scoped [`HarnessProvider`] override so the org falls back to the
    /// base/env-configured provider (or unconfigured default).
    pub fn clear_org_provider(
        &self,
        org_id: &OrgId,
        kind: RuntimeKind,
    ) -> Option<Arc<dyn HarnessProvider>> {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let removed = guard
            .org_providers
            .get_mut(org_id)
            .and_then(|map| map.remove(&kind));
        if guard
            .org_providers
            .get(org_id)
            .is_some_and(BTreeMap::is_empty)
        {
            guard.org_providers.remove(org_id);
        }
        removed
    }

    /// Looks up the base registered provider for `kind`.
    pub fn get(&self, kind: RuntimeKind) -> Option<Arc<dyn HarnessProvider>> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard.providers.get(&kind).cloned()
    }

    /// Looks up the effective provider for `(org_id, kind)`, checking org overrides before base
    /// env/default providers.
    pub fn get_for_org(
        &self,
        org_id: &OrgId,
        kind: RuntimeKind,
    ) -> Option<Arc<dyn HarnessProvider>> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard
            .org_providers
            .get(org_id)
            .and_then(|map| map.get(&kind))
            .or_else(|| guard.providers.get(&kind))
            .cloned()
    }

    /// Returns descriptors for all base registered providers in deterministic [`RuntimeKind`] order.
    pub fn list_descriptors(&self) -> Vec<HarnessProviderDescriptor> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard.providers.values().map(|p| p.descriptor()).collect()
    }

    /// Returns descriptors for all effective providers for `org_id` in deterministic
    /// [`RuntimeKind`] order.
    pub fn list_descriptors_for_org(&self, org_id: &OrgId) -> Vec<HarnessProviderDescriptor> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let mut merged = guard.providers.clone();
        if let Some(overrides) = guard.org_providers.get(org_id) {
            for (kind, provider) in overrides {
                merged.insert(*kind, Arc::clone(provider));
            }
        }
        merged.values().map(|p| p.descriptor()).collect()
    }

    /// Evicts any pooled live session state across all registered base and org-scoped providers
    /// for `(org_id, session_id)`.
    pub async fn evict_session(&self, org_id: &OrgId, session_id: &ChatSessionId) {
        let providers: Vec<Arc<dyn HarnessProvider>> = {
            let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
            let mut list: Vec<Arc<dyn HarnessProvider>> =
                guard.providers.values().cloned().collect();
            if let Some(overrides) = guard.org_providers.get(org_id) {
                list.extend(overrides.values().cloned());
            }
            list
        };
        for provider in providers {
            provider.evict_session(org_id, session_id).await;
        }
    }
}

/// Alias kept for clarity across runtime and owner modules.
pub type ChatProviderRegistry = HarnessProviderRegistry;

fn non_empty_env<'a>(env: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    env.get(key)
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}
