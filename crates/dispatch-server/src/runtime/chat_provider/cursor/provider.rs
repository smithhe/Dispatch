//! Cursor Cloud outbound HTTPS `/v0/agents` [`HarnessProvider`] implementation.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{ChatSessionId, ChatTurnId, RuntimeKind};
use http::header::{AUTHORIZATION, HeaderValue};
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;

use super::super::super::cursor_cloud::{CursorCloudAdapterConfig, normalize_cursor_repository};
use super::super::super::{
    build_secure_http_client, build_session_url, read_bounded_http_body, redact_secrets,
};
use super::super::contract::{ActiveWatchCancels, HarnessProvider, MapEntryGuard};
use super::super::normalization::{build_harness_prompt, sanitize_provider_text};
use super::super::types::{
    ChatProviderError, ChatProviderTurnOutput, ChatProviderTurnRequest, ChatTurnEvent,
    HarnessCapabilities, HarnessProviderDescriptor,
};
use super::conversation::{
    CursorBaselineWatermark, fetch_cursor_conversation, read_bounded_cancellable_error_snippet,
};

/// First-class Cursor Cloud `/v0/agents` chat provider with honest poll-based capabilities.
pub struct CursorCloudChatProvider {
    config: Option<CursorCloudAdapterConfig>,
    base_url: Option<url::Url>,
    models: Vec<String>,
    active_cancels: ActiveWatchCancels,
}

impl fmt::Debug for CursorCloudChatProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CursorCloudChatProvider")
            .field("configured", &self.config.is_some())
            .field("models", &self.models)
            .finish()
    }
}

impl CursorCloudChatProvider {
    pub fn unconfigured() -> Self {
        Self {
            config: None,
            base_url: None,
            models: vec!["cursor-cloud-default".to_string()],
            active_cancels: Arc::new(StdMutex::new(HashMap::new())),
        }
    }

    pub fn new(config: CursorCloudAdapterConfig) -> Result<Self, ChatProviderError> {
        let base_url = config
            .validate()
            .map_err(|err| ChatProviderError::Unavailable {
                reason: err.to_string(),
                retryable: false,
            })?;
        // Validate timeout and user-agent eagerly on construction; each turn builds a freshly
        // DNS-pinned client via `build_pinned_cursor_http_client`.
        let _ = build_secure_http_client(config.request_timeout, &config.user_agent).map_err(
            |err| ChatProviderError::Unavailable {
                reason: err.to_string(),
                retryable: false,
            },
        )?;
        Ok(Self {
            config: Some(config),
            base_url: Some(base_url),
            models: vec!["cursor-cloud-default".to_string()],
            active_cancels: Arc::new(StdMutex::new(HashMap::new())),
        })
    }

    /// Honest capabilities reflecting outbound `/v0/agents` HTTPS dispatch with multi-turn
    /// `/v0/agents/{id}/followup` session resume and `/conversation` retrieval.
    pub const CAPABILITIES: HarnessCapabilities = HarnessCapabilities {
        supports_streaming: false,
        supports_session_resume: true,
        supports_mcp: false,
        supports_steer: false,
        supports_interrupt: true,
        supports_worktree_edits: false,
        supports_native_compact: false,
    };
}

#[async_trait]
impl HarnessProvider for CursorCloudChatProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        RuntimeKind::CursorCloud
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        HarnessProviderDescriptor {
            runtime_kind: RuntimeKind::CursorCloud,
            provider_id: "cursor-cloud-agents".to_string(),
            display_name: "Cursor Cloud".to_string(),
            configured: self.config.is_some(),
            models: self.models.clone(),
            capabilities: Self::CAPABILITIES,
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        let (Some(cfg), Some(base_url)) = (self.config.as_ref(), self.base_url.as_ref()) else {
            return Err(ChatProviderError::Unconfigured);
        };
        let secrets = [cfg.api_key.expose()];
        let pinned_client = super::super::super::build_pinned_cursor_http_client(
            base_url,
            cfg.request_timeout,
            &cfg.user_agent,
            cfg.enforce_public_api_ip,
            &cfg.allowed_api_hosts,
        )
        .await
        .map_err(|reason| ChatProviderError::Unavailable {
            reason: redact_secrets(&reason, &secrets),
            retryable: false,
        })?;
        let client: &reqwest::Client = &pinned_client;
        let mut auth_val =
            HeaderValue::from_str(&cfg.api_key.bearer_header_value()).map_err(|_| {
                ChatProviderError::Unavailable {
                    reason: "invalid cursor cloud API key header".to_string(),
                    retryable: false,
                }
            })?;
        auth_val.set_sensitive(true);

        // Require exact `repository` and `base_ref` equality before resuming a persisted handle.
        let mut existing_handle_match: Option<(String, CursorBaselineWatermark)> = None;
        if let Some(v) = req.existing_handle.as_ref()
            && v.get("provider").and_then(Value::as_str) == Some("cursor_cloud")
            && v.get("repository").and_then(Value::as_str) == req.repository.as_deref()
            && v.get("base_ref").and_then(Value::as_str) == req.base_ref.as_deref()
        {
            match v
                .get("agent_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(agent_id) => {
                    existing_handle_match = Some((
                        agent_id.to_string(),
                        CursorBaselineWatermark::from_handle(v),
                    ));
                }
                None => {
                    return Err(ChatProviderError::HandleExpired {
                        reason: "persisted cursor cloud handle omitted valid agent_id".to_string(),
                    });
                }
            }
        }
        let resumed_session = existing_handle_match.is_some();

        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        let key = (req.session_id.clone(), req.turn_id.clone());
        {
            let mut map = self
                .active_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.insert(key.clone(), cancel_tx);
        }
        let _active_guard = MapEntryGuard {
            map: Arc::clone(&self.active_cancels),
            key,
        };

        let stop_remote = |base_url: &url::Url,
                           remote_id: &str,
                           client: &reqwest::Client,
                           auth_val: &HeaderValue| {
            let stop_url = build_session_url(
                base_url,
                &["v0", "agents"],
                remote_id,
                &["stop"],
                RuntimeKind::CursorCloud,
            )
            .ok();
            let client = client.clone();
            let auth_val = auth_val.clone();
            async move {
                if let Some(url) = stop_url {
                    let _ = timeout(
                        Duration::from_secs(5),
                        client.post(url).header(AUTHORIZATION, auth_val).send(),
                    )
                    .await;
                }
            }
        };

        let deadline = tokio::time::Instant::now() + req.timeout;
        let prompt_text = build_harness_prompt(&req);

        let (remote_id, parsed, baseline) = if let Some((prev_agent_id, baseline)) =
            existing_handle_match
        {
            let followup_url = build_session_url(
                base_url,
                &["v0", "agents"],
                &prev_agent_id,
                &["followup"],
                RuntimeKind::CursorCloud,
            )
            .map_err(|err| ChatProviderError::HandleExpired {
                reason: format!("invalid persisted cursor cloud agent_id: {err}"),
            })?;
            let followup_body = json!({
                "prompt": { "text": prompt_text }
            });
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(ChatProviderError::Unavailable {
                    reason: "cursor cloud followup request timed out".to_string(),
                    retryable: true,
                });
            }
            let send_fut = client
                .post(followup_url)
                .header(AUTHORIZATION, auth_val.clone())
                .json(&followup_body)
                .send();
            let mut resp = tokio::select! {
                _ = cancel_rx.changed() => {
                    stop_remote(base_url, &prev_agent_id, client, &auth_val).await;
                    return Err(ChatProviderError::Interrupted {
                        partial_text: None,
                        reason: "interrupted by owner".to_string(),
                    });
                }
                res = timeout(remaining, send_fut) => match res {
                    Err(_) => {
                        stop_remote(base_url, &prev_agent_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: "cursor cloud followup request timed out".to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Err(err)) => {
                        return Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&err.to_string(), &secrets),
                            retryable: true,
                        });
                    }
                    Ok(Ok(r)) => r,
                }
            };
            if !resp.status().is_success() {
                let status = resp.status().as_u16();
                let snippet = read_bounded_cancellable_error_snippet(
                    &mut resp,
                    &mut cancel_rx,
                    deadline,
                    &secrets,
                )
                .await?;
                // Only 404/410 indicate a permanently gone/expired agent handle. HTTP 409 means
                // the existing agent is busy/conflicting and MUST NOT cold-start a duplicate agent.
                if matches!(status, 404 | 410) {
                    return Err(ChatProviderError::HandleExpired {
                        reason: format!("cursor cloud followup HTTP {status}: {snippet}"),
                    });
                }
                return Err(ChatProviderError::Unavailable {
                    reason: format!("cursor cloud followup HTTP {status}: {snippet}"),
                    retryable: status >= 500 || status == 429 || status == 409,
                });
            }
            let body_remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let raw_bytes = tokio::select! {
                _ = cancel_rx.changed() => {
                    stop_remote(base_url, &prev_agent_id, client, &auth_val).await;
                    return Err(ChatProviderError::Interrupted {
                        partial_text: None,
                        reason: "interrupted by owner".to_string(),
                    });
                }
                res = timeout(
                    body_remaining,
                    read_bounded_http_body(
                        &mut resp,
                        cfg.max_response_bytes,
                        RuntimeKind::CursorCloud,
                        &secrets,
                    ),
                ) => match res {
                    Err(_) => {
                        stop_remote(base_url, &prev_agent_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: "cursor cloud followup response timed out".to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Err(err)) => {
                        stop_remote(base_url, &prev_agent_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&err.to_string(), &secrets),
                            retryable: true,
                        });
                    }
                    Ok(Ok(bytes)) => bytes,
                }
            };
            let parsed = if raw_bytes.iter().all(|b| b.is_ascii_whitespace()) {
                json!({ "id": prev_agent_id })
            } else {
                match serde_json::from_slice::<Value>(&raw_bytes) {
                    Ok(v) => v,
                    Err(_) => {
                        stop_remote(base_url, &prev_agent_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: "cursor cloud followup returned invalid JSON".to_string(),
                            retryable: true,
                        });
                    }
                }
            };
            let resolved_id = parsed
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&prev_agent_id)
                .to_string();
            (resolved_id, parsed, baseline)
        } else {
            let mut launch_url = base_url.clone();
            {
                let mut segs =
                    launch_url
                        .path_segments_mut()
                        .map_err(|_| ChatProviderError::Unavailable {
                            reason: "cursor cloud base URL cannot hold path segments".to_string(),
                            retryable: false,
                        })?;
                segs.pop_if_empty();
                segs.push("v0");
                segs.push("agents");
            }

            let mut body = serde_json::Map::new();
            body.insert("prompt".to_string(), json!({ "text": prompt_text }));
            body.insert("target".to_string(), json!({ "autoCreatePr": false }));
            if let Some(ref repo) = req.repository {
                let repo_url = normalize_cursor_repository(Some(repo.as_str())).map_err(|err| {
                    ChatProviderError::Unavailable {
                        reason: err.to_string(),
                        retryable: false,
                    }
                })?;
                let mut source = serde_json::Map::new();
                source.insert("repository".to_string(), Value::String(repo_url));
                if let Some(ref base_ref) = req.base_ref {
                    source.insert("ref".to_string(), Value::String(base_ref.clone()));
                }
                body.insert("source".to_string(), Value::Object(source));
            }

            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(ChatProviderError::Unavailable {
                    reason: "cursor cloud launch request timed out".to_string(),
                    retryable: true,
                });
            }
            let send_fut = client
                .post(launch_url)
                .header(AUTHORIZATION, auth_val.clone())
                .json(&Value::Object(body))
                .send();
            let mut resp = tokio::select! {
                _ = cancel_rx.changed() => {
                    return Err(ChatProviderError::Interrupted {
                        partial_text: None,
                        reason: "interrupted by owner".to_string(),
                    });
                }
                res = timeout(remaining, send_fut) => match res {
                    Err(_) => {
                        return Err(ChatProviderError::Unavailable {
                            reason: "cursor cloud launch request timed out".to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Err(err)) => {
                        return Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&err.to_string(), &secrets),
                            retryable: true,
                        });
                    }
                    Ok(Ok(r)) => r,
                }
            };

            if !resp.status().is_success() {
                let status = resp.status().as_u16();
                let snippet = read_bounded_cancellable_error_snippet(
                    &mut resp,
                    &mut cancel_rx,
                    deadline,
                    &secrets,
                )
                .await?;
                return Err(ChatProviderError::Unavailable {
                    reason: format!("cursor cloud HTTP {status}: {snippet}"),
                    retryable: status >= 500 || status == 429,
                });
            }

            let body_remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let raw_bytes = tokio::select! {
                _ = cancel_rx.changed() => {
                    return Err(ChatProviderError::Interrupted {
                        partial_text: None,
                        reason: "interrupted by owner".to_string(),
                    });
                }
                res = timeout(
                    body_remaining,
                    read_bounded_http_body(
                        &mut resp,
                        cfg.max_response_bytes,
                        RuntimeKind::CursorCloud,
                        &secrets,
                    ),
                ) => match res {
                    Err(_) => {
                        return Err(ChatProviderError::Unavailable {
                            reason: "cursor cloud launch body timed out".to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Err(err)) => {
                        return Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&err.to_string(), &secrets),
                            retryable: true,
                        });
                    }
                    Ok(Ok(bytes)) => bytes,
                }
            };
            let parsed: Value =
                serde_json::from_slice(&raw_bytes).map_err(|_| ChatProviderError::Unavailable {
                    reason: "cursor cloud returned invalid JSON".to_string(),
                    retryable: true,
                })?;

            let remote_id = parsed
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| ChatProviderError::Unavailable {
                    reason: "cursor cloud launch response omitted agent id".to_string(),
                    retryable: true,
                })?
                .to_string();
            (remote_id, parsed, CursorBaselineWatermark::default())
        };

        // Emit `TurnStarted` only after `/followup` or `/v0/agents` launch succeeds so
        // `HandleExpired` retries never emit duplicate `TurnStarted` events.
        let _ = event_tx
            .send(ChatTurnEvent::TurnStarted {
                runtime_kind: RuntimeKind::CursorCloud,
                model: req.model.clone(),
                resumed_session,
            })
            .await;

        let status_url = build_session_url(
            base_url,
            &["v0", "agents"],
            &remote_id,
            &[],
            RuntimeKind::CursorCloud,
        )
        .map_err(|err| ChatProviderError::Unavailable {
            reason: err.to_string(),
            retryable: false,
        })?;

        let parse_terminal = |val: &Value| -> Option<Result<String, ChatProviderError>> {
            let status_upper = val
                .get("status")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_ascii_uppercase())?;
            let raw_text = val
                .get("summary")
                .or_else(|| val.get("message"))
                .or_else(|| val.get("error"))
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| {
                    format!("Cursor Cloud run `{remote_id}` finished ({status_upper}).")
                });
            let safe_text = sanitize_provider_text(&raw_text, &secrets);
            match status_upper.as_str() {
                "FINISHED" | "COMPLETED" | "SUCCEEDED" => Some(Ok(safe_text)),
                "CANCELLED" | "CANCELED" | "STOPPED" | "EXPIRED" => {
                    Some(Err(ChatProviderError::Interrupted {
                        partial_text: Some(safe_text),
                        reason: format!("cursor cloud run {status_upper}"),
                    }))
                }
                "FAILED" | "ERROR" => Some(Err(ChatProviderError::Unavailable {
                    reason: safe_text,
                    retryable: false,
                })),
                _ => None,
            }
        };

        let mut latest_payload = parsed;
        let mut poll_interval = Duration::from_millis(250);
        let mut saw_non_terminal = !resumed_session;
        let mut stale_finished_since: Option<tokio::time::Instant> = None;
        let stale_finished_grace = cfg
            .request_timeout
            .min(Duration::from_secs(15))
            .min(req.timeout);

        let (final_reply, final_watermark) = loop {
            if *cancel_rx.borrow() || cancel_rx.has_changed().unwrap_or(false) {
                stop_remote(base_url, &remote_id, client, &auth_val).await;
                return Err(ChatProviderError::Interrupted {
                    partial_text: None,
                    reason: "interrupted by owner".to_string(),
                });
            }
            match parse_terminal(&latest_payload) {
                Some(Err(err)) => return Err(err),
                Some(Ok(summary_text)) => {
                    let conv = match fetch_cursor_conversation(
                        client,
                        base_url,
                        &remote_id,
                        &auth_val,
                        cfg.max_response_bytes,
                        &mut cancel_rx,
                        deadline,
                        &secrets,
                    )
                    .await
                    {
                        Ok(wm) => wm,
                        Err(err) => {
                            stop_remote(base_url, &remote_id, client, &auth_val).await;
                            return Err(err);
                        }
                    };
                    if !resumed_session {
                        let reply = conv
                            .as_ref()
                            .and_then(|wm| wm.latest_assistant_text.as_deref())
                            .map(|raw| sanitize_provider_text(raw, &secrets))
                            .filter(|clean| !clean.trim().is_empty())
                            .unwrap_or(summary_text);
                        break (reply, conv);
                    }
                    // After `/followup`, guard against stale `"FINISHED"` status and stale Turn 1
                    // `/conversation` payloads before accepting completion.
                    match conv {
                        Some(wm)
                            if wm.latest_assistant_text.is_some()
                                && (baseline.is_advanced_by(&wm)
                                    || (!baseline.has_watermark() && saw_non_terminal)) =>
                        {
                            let reply = wm
                                .latest_assistant_text
                                .as_deref()
                                .map(|raw| sanitize_provider_text(raw, &secrets))
                                .filter(|clean| !clean.trim().is_empty())
                                .unwrap_or(summary_text);
                            break (reply, Some(wm));
                        }
                        None if saw_non_terminal => {
                            // `/conversation` endpoint unavailable (e.g. 404), but we observed a
                            // non-terminal transition after `/followup`, so fall back to summary.
                            break (summary_text, None);
                        }
                        _ => {
                            let started =
                                *stale_finished_since.get_or_insert_with(tokio::time::Instant::now);
                            if started.elapsed() >= stale_finished_grace {
                                stop_remote(base_url, &remote_id, client, &auth_val).await;
                                return Err(ChatProviderError::Unavailable {
                                    reason: "cursor cloud followup remained in stale FINISHED state without a newer assistant reply".to_string(),
                                    retryable: true,
                                });
                            }
                        }
                    }
                }
                None => {
                    if latest_payload
                        .get("status")
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.trim().is_empty())
                    {
                        saw_non_terminal = true;
                        stale_finished_since = None;
                    }
                }
            }

            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                stop_remote(base_url, &remote_id, client, &auth_val).await;
                return Err(ChatProviderError::Unavailable {
                    reason: "cursor cloud chat turn timed out waiting for terminal status"
                        .to_string(),
                    retryable: true,
                });
            }

            let sleep_for = poll_interval.min(remaining);
            tokio::select! {
                _ = cancel_rx.changed() => {
                    stop_remote(base_url, &remote_id, client, &auth_val).await;
                    return Err(ChatProviderError::Interrupted {
                        partial_text: None,
                        reason: "interrupted by owner".to_string(),
                    });
                }
                _ = tokio::time::sleep(sleep_for) => {}
            }
            poll_interval = (poll_interval * 2).min(Duration::from_secs(2));

            let poll_remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if poll_remaining.is_zero() {
                stop_remote(base_url, &remote_id, client, &auth_val).await;
                return Err(ChatProviderError::Unavailable {
                    reason: "cursor cloud chat turn timed out waiting for terminal status"
                        .to_string(),
                    retryable: true,
                });
            }

            let poll_fut = client
                .get(status_url.clone())
                .header(AUTHORIZATION, auth_val.clone())
                .send();
            let mut poll_resp = tokio::select! {
                _ = cancel_rx.changed() => {
                    stop_remote(base_url, &remote_id, client, &auth_val).await;
                    return Err(ChatProviderError::Interrupted {
                        partial_text: None,
                        reason: "interrupted by owner".to_string(),
                    });
                }
                res = timeout(poll_remaining, poll_fut) => match res {
                    Err(_) => {
                        stop_remote(base_url, &remote_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: "cursor cloud poll request timed out".to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Err(err)) => {
                        stop_remote(base_url, &remote_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&err.to_string(), &secrets),
                            retryable: true,
                        });
                    }
                    Ok(Ok(resp)) => resp,
                }
            };
            if !poll_resp.status().is_success() {
                let status = poll_resp.status().as_u16();
                let snippet = match read_bounded_cancellable_error_snippet(
                    &mut poll_resp,
                    &mut cancel_rx,
                    deadline,
                    &secrets,
                )
                .await
                {
                    Ok(s) => s,
                    Err(err) => {
                        stop_remote(base_url, &remote_id, client, &auth_val).await;
                        return Err(err);
                    }
                };
                stop_remote(base_url, &remote_id, client, &auth_val).await;
                return Err(ChatProviderError::Unavailable {
                    reason: format!("cursor cloud poll HTTP {status}: {snippet}"),
                    retryable: status >= 500 || status == 429,
                });
            }
            let body_remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if body_remaining.is_zero() {
                stop_remote(base_url, &remote_id, client, &auth_val).await;
                return Err(ChatProviderError::Unavailable {
                    reason: "cursor cloud poll body timed out".to_string(),
                    retryable: true,
                });
            }
            let poll_bytes = tokio::select! {
                _ = cancel_rx.changed() => {
                    stop_remote(base_url, &remote_id, client, &auth_val).await;
                    return Err(ChatProviderError::Interrupted {
                        partial_text: None,
                        reason: "interrupted by owner".to_string(),
                    });
                }
                res = timeout(
                    body_remaining,
                    read_bounded_http_body(
                        &mut poll_resp,
                        cfg.max_response_bytes,
                        RuntimeKind::CursorCloud,
                        &secrets,
                    ),
                ) => match res {
                    Err(_) => {
                        stop_remote(base_url, &remote_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: "cursor cloud poll body timed out".to_string(),
                            retryable: true,
                        });
                    }
                    Ok(Err(err)) => {
                        stop_remote(base_url, &remote_id, client, &auth_val).await;
                        return Err(ChatProviderError::Unavailable {
                            reason: sanitize_provider_text(&err.to_string(), &secrets),
                            retryable: true,
                        });
                    }
                    Ok(Ok(bytes)) => bytes,
                }
            };
            latest_payload = match serde_json::from_slice(&poll_bytes) {
                Ok(val) => val,
                Err(_) => {
                    stop_remote(base_url, &remote_id, client, &auth_val).await;
                    return Err(ChatProviderError::Unavailable {
                        reason: "cursor cloud poll returned invalid JSON".to_string(),
                        retryable: true,
                    });
                }
            };
        };

        let _ = event_tx
            .send(ChatTurnEvent::DeltaText {
                delta: final_reply.clone(),
            })
            .await;

        let mut handle_obj = serde_json::Map::new();
        handle_obj.insert("provider".to_string(), json!("cursor_cloud"));
        handle_obj.insert("agent_id".to_string(), json!(remote_id));
        handle_obj.insert("repository".to_string(), json!(req.repository));
        handle_obj.insert("base_ref".to_string(), json!(req.base_ref));
        if let Some(wm) = final_watermark {
            if let Some(last_id) = wm.last_assistant_message_id {
                handle_obj.insert("last_assistant_message_id".to_string(), json!(last_id));
            }
            handle_obj.insert(
                "assistant_message_count".to_string(),
                json!(wm.assistant_message_count),
            );
            handle_obj.insert("message_count".to_string(), json!(wm.message_count));
        } else {
            if let Some(last_id) = baseline.last_assistant_message_id {
                handle_obj.insert("last_assistant_message_id".to_string(), json!(last_id));
            }
            if let Some(ac) = baseline.assistant_message_count {
                handle_obj.insert("assistant_message_count".to_string(), json!(ac));
            }
            if let Some(mc) = baseline.message_count {
                handle_obj.insert("message_count".to_string(), json!(mc));
            }
        }

        Ok(ChatProviderTurnOutput {
            new_handle: Some(Value::Object(handle_obj)),
            final_text: Some(final_reply),
            model: req.model,
            interrupted: false,
        })
    }

    async fn steer_turn(
        &self,
        _session_id: &ChatSessionId,
        _turn_id: &ChatTurnId,
        _guidance: &str,
    ) -> Result<(), ChatProviderError> {
        Err(ChatProviderError::UnsupportedCapability(
            "cursor cloud provider does not support mid-turn steer",
        ))
    }

    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        _reason: &str,
    ) -> Result<(), ChatProviderError> {
        let map = self
            .active_cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(tx) = map.get(&(session_id.clone(), turn_id.clone())) else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        let _ = tx.send(true);
        Ok(())
    }
}
