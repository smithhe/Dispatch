//! Runtime selection and provider construction for turns and native compaction.

use std::sync::Arc;

use dispatch_core::RuntimeKind;
use dispatch_kernels::runtime::epoch_fence::ProviderMode;
use dispatch_server::hosts::{HostRpcErrorCode, RemoteTurnStartPayload, agent_isolated_home_dir};
use dispatch_server::owner::providers::{
    MODE_CLOUD_API, MODE_EXTERNAL_WS, MODE_LOCAL_ACP, MODE_MANAGED_LOCAL,
};
use dispatch_server::runtime::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL;
use dispatch_server::runtime::{
    AcpChatProvider, AntigravityChatProvider, CodexAdapterConfig, CodexChatProvider,
    CursorCloudAdapterConfig, CursorCloudChatProvider, DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
    DEFAULT_CURSOR_ACP_ARGS, HarnessProvider, ManagedCodexChatProvider, ManagedCodexConfig,
    ManagedCodexSupervisor, RuntimeSecret, ensure_persistent_restricted_dir_under,
};
use dispatch_server::writing::config::{AcpHarnessConfig, DEFAULT_ACP_ARGS};

use super::cache::Checkout;
use super::errors::ResolveProviderError;
use super::state::{AgentAcpProviderFingerprint, HostRuntimeExecutor};

pub(super) fn provider_mode(req: &RemoteTurnStartPayload) -> ProviderMode {
    match (req.runtime_kind, req.mode.as_str()) {
        (RuntimeKind::Antigravity | RuntimeKind::CursorCloud, MODE_LOCAL_ACP) => ProviderMode::Acp,
        (RuntimeKind::Codex, MODE_MANAGED_LOCAL) => ProviderMode::ManagedCodex,
        _ => ProviderMode::Uncached,
    }
}

impl HostRuntimeExecutor {
    #[cfg(test)]
    pub(super) async fn resolve_provider_for_turn(
        &self,
        req: &RemoteTurnStartPayload,
    ) -> Result<Arc<dyn HarnessProvider>, ResolveProviderError> {
        let mut checkout = self.snapshot_provider_epochs(&req.agent_id)?;
        self.resolve_provider(req, &mut checkout).await
    }

    pub(super) async fn resolve_provider(
        &self,
        req: &RemoteTurnStartPayload,
        checkout: &mut Checkout<'_>,
    ) -> Result<Arc<dyn HarnessProvider>, ResolveProviderError> {
        let mode = provider_mode(req);
        self.ensure_provider_epochs_current(&req.agent_id, *checkout, mode)?;
        if let Some(ref factory) = self.custom_harness_factory
            && let Some(custom) = factory(req)
        {
            if mode == ProviderMode::Acp {
                let fingerprint = AgentAcpProviderFingerprint {
                    runtime_kind: req.runtime_kind,
                    mode: req.mode.clone(),
                    binary: "custom".to_string(),
                };
                return self
                    .cache_agent_acp_provider(&req.agent_id, checkout, fingerprint, custom)
                    .await;
            }
            self.remove_cached_provider_for_agent(&req.agent_id, checkout, mode)
                .await?;
            return Ok(custom);
        }

        let isolated_home = agent_isolated_home_dir(&self.data_dir, &req.agent_id)
            .map_err(|e| ResolveProviderError::new(HostRpcErrorCode::BadRequest, e.to_string()))?;
        let binary = self
            .resolve_binary(req.runtime_kind, req.binary_path.as_deref())
            .map_err(|msg| ResolveProviderError::new(HostRpcErrorCode::BadRequest, msg))?;

        match (req.runtime_kind, req.mode.as_str()) {
            (RuntimeKind::Codex, MODE_MANAGED_LOCAL) => {
                ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_home).map_err(
                    |err| {
                        ResolveProviderError::new(
                            HostRpcErrorCode::Internal,
                            format!("failed securing isolated agent home: {err}"),
                        )
                    },
                )?;
                let sup_cfg = ManagedCodexConfig {
                    binary,
                    isolated_home_dir: Some(isolated_home),
                    mcp_bin: self.mcp_bin.clone(),
                    ..ManagedCodexConfig::default()
                };
                let (supervisor, teardown) = {
                    let mut cache = self
                        .cached_providers
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    let mut map = self
                        .managed_codex_agents
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    let replacing = map
                        .get(&req.agent_id)
                        .is_some_and(|sup| sup.config() != &sup_cfg);
                    let change =
                        self.select_mode(&cache, &req.agent_id, checkout, mode, replacing)?;
                    let teardown =
                        Self::apply_cache_change(&mut cache, &mut map, &req.agent_id, change);
                    let supervisor = map.entry(req.agent_id.clone()).or_insert_with(|| {
                        Arc::new(
                            ManagedCodexSupervisor::with_transport(
                                sup_cfg,
                                Arc::clone(&self.codex_transport),
                            )
                            .with_tracked_ports(Arc::clone(&self.active_managed_ports)),
                        )
                    });
                    (Arc::clone(supervisor), teardown)
                };
                if let Some(teardown) = teardown {
                    teardown.await?;
                    self.ensure_provider_epochs_current(&req.agent_id, *checkout, mode)?;
                }
                Ok(Arc::new(ManagedCodexChatProvider::new(supervisor)))
            }
            (RuntimeKind::Codex, MODE_EXTERNAL_WS) => {
                let Some(ref ws_url) = req.ws_url else {
                    return Err(ResolveProviderError::new(
                        HostRpcErrorCode::Unconfigured,
                        "Codex external_ws URL is not configured",
                    ));
                };
                let mut cfg = CodexAdapterConfig::new(ws_url.clone())
                    .with_mcp_bin(&self.mcp_bin)
                    .with_enforce_public_ws_ip(!self.allow_insecure_local_urls)
                    .with_forbidden_loopback_ports(Arc::clone(&self.active_managed_ports));
                if let Some(ref secret) = req.api_secret {
                    cfg = cfg.with_auth_token(RuntimeSecret::new(secret.clone()));
                }
                let provider: Arc<dyn HarnessProvider> = CodexChatProvider::new(cfg)
                    .map(|p| Arc::new(p) as Arc<dyn HarnessProvider>)
                    .map_err(|err| {
                        ResolveProviderError::new(HostRpcErrorCode::Unavailable, err.to_string())
                    })?;
                self.remove_cached_provider_for_agent(&req.agent_id, checkout, mode)
                    .await?;
                Ok(provider)
            }
            (RuntimeKind::Antigravity, MODE_LOCAL_ACP) => {
                let fingerprint = AgentAcpProviderFingerprint {
                    runtime_kind: req.runtime_kind,
                    mode: req.mode.clone(),
                    binary: binary.clone(),
                };
                if let Some(cached) = self
                    .lookup_cached_agent_acp_provider(&req.agent_id, checkout, &fingerprint)
                    .await?
                {
                    return Ok(cached);
                }
                ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_home).map_err(
                    |err| {
                        ResolveProviderError::new(
                            HostRpcErrorCode::Internal,
                            format!("failed securing isolated agent home: {err}"),
                        )
                    },
                )?;
                let acp_cfg = AcpHarnessConfig {
                    binary,
                    args: DEFAULT_ACP_ARGS.iter().map(|s| (*s).to_string()).collect(),
                    inherit_user_home: false,
                    isolated_home_dir: Some(isolated_home),
                    handshake_timeout: DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
                    ..AcpHarnessConfig::default()
                };
                let provider: Arc<dyn HarnessProvider> = AntigravityChatProvider::new(acp_cfg)
                    .map(|p| Arc::new(p.with_mcp_bin(&self.mcp_bin)) as Arc<dyn HarnessProvider>)
                    .map_err(|err| {
                        ResolveProviderError::new(HostRpcErrorCode::Unavailable, err.to_string())
                    })?;
                self.cache_agent_acp_provider(&req.agent_id, checkout, fingerprint, provider)
                    .await
            }
            (RuntimeKind::CursorCloud, MODE_LOCAL_ACP) => {
                let fingerprint = AgentAcpProviderFingerprint {
                    runtime_kind: req.runtime_kind,
                    mode: req.mode.clone(),
                    binary: binary.clone(),
                };
                if let Some(cached) = self
                    .lookup_cached_agent_acp_provider(&req.agent_id, checkout, &fingerprint)
                    .await?
                {
                    return Ok(cached);
                }
                ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_home).map_err(
                    |err| {
                        ResolveProviderError::new(
                            HostRpcErrorCode::Internal,
                            format!("failed securing isolated agent home: {err}"),
                        )
                    },
                )?;
                let acp_cfg = AcpHarnessConfig {
                    binary,
                    args: DEFAULT_CURSOR_ACP_ARGS
                        .iter()
                        .map(|s| (*s).to_string())
                        .collect(),
                    inherit_user_home: false,
                    isolated_home_dir: Some(isolated_home),
                    handshake_timeout: DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
                    ..AcpHarnessConfig::default()
                };
                let provider: Arc<dyn HarnessProvider> = AcpChatProvider::cursor_local(acp_cfg)
                    .map(|p| Arc::new(p.with_mcp_bin(&self.mcp_bin)) as Arc<dyn HarnessProvider>)
                    .map_err(|err| {
                        ResolveProviderError::new(HostRpcErrorCode::Unavailable, err.to_string())
                    })?;
                self.cache_agent_acp_provider(&req.agent_id, checkout, fingerprint, provider)
                    .await
            }
            (RuntimeKind::CursorCloud, MODE_CLOUD_API) => {
                let Some(ref api_key) = req.api_secret else {
                    return Err(ResolveProviderError::new(
                        HostRpcErrorCode::Unconfigured,
                        "Cursor Cloud API key is not configured",
                    ));
                };
                let base = req
                    .api_base_url
                    .as_deref()
                    .unwrap_or(DEFAULT_CURSOR_CLOUD_API_URL);
                let cfg = CursorCloudAdapterConfig::new(base, RuntimeSecret::new(api_key.clone()))
                    .with_enforce_public_api_ip(!self.allow_insecure_local_urls);
                let provider: Arc<dyn HarnessProvider> = CursorCloudChatProvider::new(cfg)
                    .map(|p| Arc::new(p) as Arc<dyn HarnessProvider>)
                    .map_err(|err| {
                        ResolveProviderError::new(HostRpcErrorCode::Unavailable, err.to_string())
                    })?;
                self.remove_cached_provider_for_agent(&req.agent_id, checkout, mode)
                    .await?;
                Ok(provider)
            }
            _ => Err(ResolveProviderError::new(
                HostRpcErrorCode::Unconfigured,
                format!("unsupported runtime mode `{}`", req.mode),
            )),
        }
    }
}
