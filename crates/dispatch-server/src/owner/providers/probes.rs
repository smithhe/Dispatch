//! Live connectivity and authentication probes for runtime providers.

use std::net::SocketAddr;
use std::time::Duration;

use chrono::Utc;
use dispatch_core::RuntimeKind;
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderValue};
use serde_json::{Value, json};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use url::Host;

use crate::auth::SecretToken;
use crate::runtime::cursor_cloud::DEFAULT_CURSOR_CLOUD_API_URL;
use crate::runtime::{
    ProviderAuthError, build_official_status_spec, connect_pinned_ws,
    ensure_persistent_restricted_dir_under, extract_account_hint, is_cli_authenticated,
    read_redacted_error_snippet, validate_http_endpoint_url, validate_ws_endpoint_url,
};

use super::super::OwnerError;
use super::super::backend::RuntimeProviderConfigRecord;
use super::super::chat_engine::ChatRuntimeEngine;
use super::super::service::OwnerService;
use super::policy::sanitize_error;
use super::service::ProviderSetupService;
use super::types::{
    MODE_CLOUD_API, MODE_EXTERNAL_WS, ProviderRecordVersion, RuntimeProviderItem,
    RuntimeProviderStatus, StoredProviderConfigJson, default_mode_for, infer_mode_from_descriptor,
};
use super::validation::validate_org_id_path_segment;

const PROBE_WS_TIMEOUT: Duration = Duration::from_secs(10);
const PROBE_HTTP_TIMEOUT: Duration = Duration::from_secs(10);

impl ProviderSetupService {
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
