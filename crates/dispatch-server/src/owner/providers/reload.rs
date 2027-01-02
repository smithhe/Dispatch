//! Runtime hydration, live [`ChatRuntimeEngine`] hot-reloading, and managed Codex supervisor lifecycle.

use std::sync::Arc;

use dispatch_core::{OrgId, RuntimeKind};

use crate::runtime::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL;
use crate::runtime::{
    AcpChatProvider, AntigravityChatProvider, CodexAdapterConfig, CodexChatProvider,
    CursorCloudAdapterConfig, CursorCloudChatProvider, DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT,
    HarnessProvider, ManagedCodexChatProvider, ManagedCodexConfig, ManagedCodexSupervisor,
    RuntimeSecret, ensure_persistent_restricted_dir_under,
};
use crate::writing::config::AcpHarnessConfig;

use super::super::OwnerError;
use super::super::backend::RuntimeProviderConfigRecord;
use super::super::chat_engine::ChatRuntimeEngine;
use super::super::service::OwnerService;
use super::policy::sanitize_error;
use super::service::ProviderSetupService;
use super::types::{
    MODE_CLOUD_API, MODE_EXTERNAL_WS, MODE_LOCAL_ACP, MODE_MANAGED_LOCAL, RuntimeProviderStatus,
    StoredProviderConfigJson, mode_uses_local_binary,
};

impl ProviderSetupService {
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

    /// Rebuilds the live [`HarnessProvider`] for `(record.org_id, record.runtime_kind)` and
    /// hot-reloads it in [`ChatRuntimeEngine`].
    ///
    /// Reuses an existing [`ManagedCodexSupervisor`] when `(Codex, managed_local)` remains
    /// connected with an identical [`ManagedCodexConfig`] so `POST /test` or no-op updates never
    /// tear down active Codex chat turns.
    pub(super) async fn hot_reload_from_record(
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

    pub(super) async fn shutdown_managed_codex(&self, org_id: &OrgId) {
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
}

fn unconfigured_provider_for(kind: RuntimeKind) -> Arc<dyn HarnessProvider> {
    match kind {
        RuntimeKind::Codex => Arc::new(CodexChatProvider::unconfigured()),
        RuntimeKind::Antigravity => Arc::new(AntigravityChatProvider::unconfigured()),
        RuntimeKind::CursorCloud => Arc::new(CursorCloudChatProvider::unconfigured()),
    }
}
