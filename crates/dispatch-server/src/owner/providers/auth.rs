//! Official CLI browser-OAuth login lifecycle and credential deletion flows.

use std::path::PathBuf;
use std::sync::Arc;

use chrono::Utc;
use dispatch_core::{OrgId, RuntimeKind};

use crate::auth::SecretToken;
use crate::runtime::{
    OnAuthCompletedCallback, ProviderAuthError, ProviderAuthSessionSnapshot,
    build_official_login_spec, build_official_logout_spec, build_official_status_spec,
    ensure_persistent_restricted_dir_under, extract_account_hint, is_cli_explicitly_signed_out,
};

use super::super::OwnerError;
use super::super::backend::RuntimeProviderConfigRecord;
use super::super::chat_engine::ChatRuntimeEngine;
use super::super::service::OwnerService;
use super::policy::sanitize_error;
use super::service::ProviderSetupService;
use super::types::{
    ProviderAuthStatusResponse, ProviderRecordVersion, RuntimeProviderItem, RuntimeProviderStatus,
    StoredProviderConfigJson, default_mode_for, mode_supports_browser_auth,
};
use super::validation::validate_org_id_path_segment;

impl ProviderSetupService {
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
