//! Provider listing and configuration update operations.

use std::collections::HashMap;

use chrono::Utc;
use dispatch_core::RuntimeKind;

use crate::runtime::RuntimeSecret;
use crate::runtime::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL;

use super::super::OwnerError;
use super::super::backend::RuntimeProviderConfigRecord;
use super::super::chat_engine::ChatRuntimeEngine;
use super::super::service::OwnerService;
use super::policy::secret_aad;
use super::service::ProviderSetupService;
use super::types::{
    MAX_PROVIDER_SECRET_BYTES, MODE_CLOUD_API, MODE_EXTERNAL_WS, RuntimeProviderItem,
    RuntimeProviderStatus, RuntimeProvidersListResponse, StoredProviderConfigJson,
    UpdateRuntimeProviderRequest, default_mode_for, validate_provider_mode,
};
use super::validation::{
    endpoint_origin, validate_confined_app_data_dir, validate_org_id_path_segment,
};

impl ProviderSetupService {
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
}
