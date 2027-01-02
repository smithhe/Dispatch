//! Provider item status projection, effective setting resolution, secret decryption, and policy checks.

use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};

use dispatch_core::{OrgId, RuntimeKind};

use crate::auth::{CryptoError, SecretToken};
use crate::db::runtime_kind_to_str;
use crate::runtime::DEFAULT_CURSOR_ACP_ARGS;
use crate::runtime::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL;
use crate::writing::config::DEFAULT_ACP_ARGS;

use super::super::OwnerError;
use super::super::backend::RuntimeProviderConfigRecord;
use super::super::chat_engine::ChatRuntimeEngine;
use super::policy::secret_aad;
use super::service::ProviderSetupService;
use super::types::{
    MODE_CLOUD_API, RuntimeProviderItem, RuntimeProviderStatus, StoredProviderConfigJson,
    available_modes_for, capabilities_for_mode, default_binary_for, default_mode_for,
    display_name_for, infer_mode_from_descriptor, mode_supports_browser_auth,
    mode_uses_local_binary,
};
use super::validation::{
    validate_codex_ws_url_for_policy, validate_confined_app_data_dir,
    validate_cursor_api_base_url_for_policy, validate_official_binary_path,
    validate_org_id_path_segment,
};

impl ProviderSetupService {
    pub(super) fn build_provider_item(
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

    pub(super) fn effective_binary(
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

    pub(super) fn effective_args(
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

    pub(super) fn effective_inherit_user_home(&self, cfg: &StoredProviderConfigJson) -> bool {
        // Default to `false` across ALL runtimes so multi-org tenants never share host `$HOME`.
        cfg.inherit_user_home.unwrap_or(false)
    }

    pub(super) fn default_isolated_dir(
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

    pub(super) fn effective_isolated_home(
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

    pub(super) fn decrypt_record_secret(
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

    pub(super) fn validate_persisted_policy(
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

    pub(super) fn validate_binary_path(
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

    pub(super) async fn validate_api_base_url(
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

    pub(super) async fn validate_ws_url(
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
