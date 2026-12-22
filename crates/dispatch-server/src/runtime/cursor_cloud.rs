//! Cursor Cloud outbound HTTPS agent runtime adapter (`/v0/agents`).
//!
//! Speaks the real `api.cursor.com` Cloud Agents API (`/v0/agents`, `/v0/agents/{id}`,
//! `/v0/agents/{id}/stop`) over pure-Rust `rustls` via `reqwest`:
//! - Enforces `https://` for all non-loopback endpoints (loopback HTTP allowed for local tests).
//! - Disables HTTP redirects (`Policy::none()`) and enforces bounded response reading.
//! - Marks `Authorization: Bearer <api_key>` sensitive and redacts secrets across `Debug` and
//!   all error paths.
//! - Rejects per-launch `mcp_bridge` payloads explicitly (`InvalidRequest`) rather than silently
//!   dropping credentials, since Cursor Cloud `/v0/agents` provisions VM-side MCP via environment
//!   secrets + `.cursor/environment.json` + `scripts/cursor-tailnet-bootstrap.sh`.
//! - Verifies async stops via bounded `GET /v0/agents/{id}` polling (checking already-terminal
//!   state on 4xx stop rejections), fails closed to `Unknown` when unconfirmed, and never
//!   auto-deletes agents on stop so run logs remain auditable.

use std::collections::HashMap;
use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use dispatch_core::{AgentId, ExecutionId, HostId, RepoIdentifier, RuntimeKind, TerminalOutcome};
use reqwest::header::{AUTHORIZATION, HeaderValue};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::sync::Mutex;
use tokio::time::Instant;
use url::Url;

use super::types::{
    CheckpointAck, RuntimeError, RuntimeLaunchReceipt, RuntimeLaunchRequest, RuntimeSecret,
    RuntimeSessionHandle, RuntimeSessionStatus, RuntimeStopVerification,
};
use super::{
    DEFAULT_MAX_RESPONSE_BYTES, DEFAULT_RUNTIME_USER_AGENT, RuntimeAdapter,
    build_secure_http_client, build_session_url, ensure_runtime_kind, read_bounded_http_body,
    read_redacted_error_snippet, redact_secrets, validate_http_endpoint_url,
    validate_max_response_bytes, validate_session_id,
};

/// Default Cursor Cloud API base URL.
pub const DEFAULT_CURSOR_CLOUD_API_URL: &str = "https://api.cursor.com";

/// Configuration for the Cursor Cloud outbound HTTPS runtime adapter.
#[derive(Clone)]
pub struct CursorCloudAdapterConfig {
    /// Cloud Agent API base URL (`https://` enforced on non-loopback; loopback HTTP allowed for
    /// local mock tests).
    pub api_base_url: String,
    /// Required API key for authenticating outbound cloud agent requests (redacted in `Debug`).
    pub api_key: RuntimeSecret,
    /// Per-request HTTP timeout.
    pub request_timeout: Duration,
    /// Bounded grace window spent polling `GET /v0/agents/{id}` after an async stop request.
    pub cancel_grace_period: Duration,
    /// Delay between `GET /v0/agents/{id}` polls during `cancel_grace_period`.
    pub cancel_poll_interval: Duration,
    /// Maximum allowed HTTP response body size in bytes.
    pub max_response_bytes: usize,
    /// User-Agent header sent on outbound requests.
    pub user_agent: String,
    /// Optional private tailnet / network hint retained for operator diagnostics.
    pub private_network_hint: Option<String>,
    /// When `true`, enforce `https://`, destination host allowlist, public-IP checks, and
    /// DNS-pinned `reqwest::Client` (`resolve_to_addrs` + `Policy::none()`) on live requests.
    pub enforce_public_api_ip: bool,
    /// Additional operator-allowlisted Cursor Cloud API hostnames (lowercase) permitted when
    /// `enforce_public_api_ip` is enabled.
    pub allowed_api_hosts: Vec<String>,
}

impl CursorCloudAdapterConfig {
    /// Creates a new configuration targeting `api_base_url` with a required API key.
    pub fn new(api_base_url: impl Into<String>, api_key: RuntimeSecret) -> Self {
        Self {
            api_base_url: api_base_url.into(),
            api_key,
            request_timeout: Duration::from_secs(20),
            cancel_grace_period: Duration::from_secs(5),
            cancel_poll_interval: Duration::from_millis(200),
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            user_agent: DEFAULT_RUNTIME_USER_AGENT.to_string(),
            private_network_hint: None,
            enforce_public_api_ip: false,
            allowed_api_hosts: Vec::new(),
        }
    }

    /// Configures whether strict HTTPS, host-allowlist, public-IP, and DNS-pinned HTTP clients are
    /// enforced on live Cursor Cloud API requests.
    pub fn with_enforce_public_api_ip(mut self, enforce: bool) -> Self {
        self.enforce_public_api_ip = enforce;
        self
    }

    /// Configures additional operator-allowlisted API hostnames permitted under strict policy.
    pub fn with_allowed_api_hosts(mut self, hosts: Vec<String>) -> Self {
        self.allowed_api_hosts = hosts;
        self
    }

    /// Validates endpoint TLS policy, API key safety, timeouts, and response size bounds.
    pub fn validate(&self) -> Result<Url, RuntimeError> {
        let parsed = validate_http_endpoint_url("cursor_cloud.api_base_url", &self.api_base_url)?;
        self.api_key.validate_header_safe("cursor_cloud.api_key")?;
        if self.cancel_poll_interval.is_zero() {
            return Err(RuntimeError::InvalidConfig {
                field: "cursor_cloud.cancel_poll_interval",
                reason: "duration must be strictly greater than zero".to_string(),
            });
        }
        validate_max_response_bytes("cursor_cloud.max_response_bytes", self.max_response_bytes)?;
        Ok(parsed)
    }
}

impl fmt::Debug for CursorCloudAdapterConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CursorCloudAdapterConfig")
            .field("api_base_url", &self.api_base_url)
            .field("api_key", &"[REDACTED]")
            .field("request_timeout", &self.request_timeout)
            .field("cancel_grace_period", &self.cancel_grace_period)
            .field("cancel_poll_interval", &self.cancel_poll_interval)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("user_agent", &self.user_agent)
            .field("private_network_hint", &self.private_network_hint)
            .field("enforce_public_api_ip", &self.enforce_public_api_ip)
            .field("allowed_api_hosts", &self.allowed_api_hosts)
            .finish()
    }
}

/// Cursor Cloud Agent runtime adapter communicating over outbound HTTPS (`/v0/agents`).
pub struct CursorCloudAdapter {
    config: CursorCloudAdapterConfig,
    base_url: Url,
    client: reqwest::Client,
    idempotency: Mutex<HashMap<String, RuntimeSessionHandle>>,
}

impl fmt::Debug for CursorCloudAdapter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CursorCloudAdapter")
            .field("config", &self.config)
            .finish()
    }
}

impl CursorCloudAdapter {
    /// Validates `config` and constructs a new [`CursorCloudAdapter`].
    pub fn new(config: CursorCloudAdapterConfig) -> Result<Self, RuntimeError> {
        let base_url = config.validate()?;
        let client = build_secure_http_client(config.request_timeout, &config.user_agent)?;
        Ok(Self {
            config,
            base_url,
            client,
            idempotency: Mutex::new(HashMap::new()),
        })
    }

    fn launch_url(&self) -> Result<Url, RuntimeError> {
        let mut url = self.base_url.clone();
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| RuntimeError::Protocol {
                    runtime: RuntimeKind::CursorCloud,
                    message: "cursor cloud base URL cannot hold path segments".to_string(),
                })?;
            segments.pop_if_empty();
            segments.push("v0");
            segments.push("agents");
        }
        Ok(url)
    }

    fn collect_secrets<'a>(&'a self, extra: &'a [&'a str]) -> Vec<&'a str> {
        let mut secrets = Vec::with_capacity(extra.len() + 1);
        if !self.config.api_key.is_empty() {
            secrets.push(self.config.api_key.expose());
        }
        secrets.extend_from_slice(extra);
        secrets
    }

    fn apply_auth(
        &self,
        builder: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder, RuntimeError> {
        let mut value =
            HeaderValue::from_str(&self.config.api_key.bearer_header_value()).map_err(|_| {
                RuntimeError::InvalidConfig {
                    field: "cursor_cloud.api_key",
                    reason: "invalid authorization header value".to_string(),
                }
            })?;
        value.set_sensitive(true);
        Ok(builder.header(AUTHORIZATION, value))
    }

    async fn fetch_agent_status(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        self.fetch_agent_status_raw(handle)
            .await
            .map(|(status, _)| status)
    }

    async fn fetch_agent_status_raw(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<(RuntimeSessionStatus, bool), RuntimeError> {
        let secrets = self.collect_secrets(&[]);
        let url = build_session_url(
            &self.base_url,
            &["v0", "agents"],
            &handle.session_id,
            &[],
            RuntimeKind::CursorCloud,
        )?;
        let builder = self.apply_auth(self.client.get(url))?;

        let mut response = match builder.send().await {
            Ok(resp) => resp,
            Err(err) => {
                return Ok((
                    RuntimeSessionStatus::Disconnected {
                        reason: redact_secrets(&err.to_string(), &secrets),
                    },
                    false,
                ));
            }
        };

        let code = response.status();
        if code.is_server_error() {
            let snippet = read_redacted_error_snippet(&mut response, &secrets).await;
            return Ok((
                RuntimeSessionStatus::Disconnected {
                    reason: format!("cursor cloud HTTP {}: {snippet}", code.as_u16()),
                },
                false,
            ));
        }
        if !code.is_success() {
            let snippet = read_redacted_error_snippet(&mut response, &secrets).await;
            return Err(RuntimeError::HttpStatus {
                runtime: RuntimeKind::CursorCloud,
                status: code.as_u16(),
                message: snippet,
            });
        }

        let bytes = read_bounded_http_body(
            &mut response,
            self.config.max_response_bytes,
            RuntimeKind::CursorCloud,
            &secrets,
        )
        .await?;
        let wire: CursorAgentResponse =
            serde_json::from_slice(&bytes).map_err(|err| RuntimeError::Protocol {
                runtime: RuntimeKind::CursorCloud,
                message: redact_secrets(
                    &format!("invalid cursor cloud agent status payload: {err}"),
                    &secrets,
                ),
            })?;
        let is_stopping = wire
            .status
            .as_deref()
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("STOPPING"));
        let status = parse_cursor_agent_status(&wire, &secrets);
        if status.is_terminal() {
            self.idempotency
                .lock()
                .await
                .remove(&handle.idempotency_key);
        }
        Ok((status, is_stopping))
    }
}

#[async_trait]
impl RuntimeAdapter for CursorCloudAdapter {
    fn kind(&self) -> RuntimeKind {
        RuntimeKind::CursorCloud
    }

    async fn launch(
        &self,
        req: RuntimeLaunchRequest,
    ) -> Result<RuntimeLaunchReceipt, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::CursorCloud, req.runtime_kind)?;
        req.validate()?;

        if req.mcp_bridge.is_some() {
            return Err(RuntimeError::InvalidRequest {
                reason: "cursor_cloud /v0/agents does not support per-launch mcp_bridge injection; provision VM-side MCP credentials via Cursor Cloud environment secrets and scripts/cursor-tailnet-bootstrap.sh".to_string(),
            });
        }

        let repository = normalize_cursor_repository(req.repository.as_deref())?;
        let git_ref = req
            .branch
            .as_deref()
            .map(str::trim)
            .filter(|b| !b.is_empty());

        {
            let guard = self.idempotency.lock().await;
            if let Some(existing) = guard.get(&req.idempotency_key).cloned() {
                if existing.execution_id != req.execution_id
                    || existing.ticket_id != req.ticket_id
                    || existing.agent_id != req.agent_id
                {
                    return Err(RuntimeError::InvalidRequest {
                        reason:
                            "idempotency_key already bound to a different execution/ticket/agent"
                                .to_string(),
                    });
                }
                return Ok(RuntimeLaunchReceipt {
                    handle: existing,
                    deduplicated: true,
                    launched_at: Utc::now(),
                    initial_status: RuntimeSessionStatus::Running,
                });
            }
        }

        let extra_secrets = req.secret_slices();
        let secrets = self.collect_secrets(&extra_secrets);

        let url = self.launch_url()?;
        let mut body_map = Map::new();
        body_map.insert("prompt".to_string(), json!({ "text": req.prompt }));
        let mut source_map = Map::new();
        source_map.insert("repository".to_string(), Value::String(repository));
        if let Some(branch) = git_ref {
            source_map.insert("ref".to_string(), Value::String(branch.to_string()));
        }
        body_map.insert("source".to_string(), Value::Object(source_map));
        body_map.insert("target".to_string(), json!({ "autoCreatePr": false }));
        if let Some(model) = req
            .metadata
            .get("model")
            .map(|m| m.trim())
            .filter(|m| !m.is_empty())
        {
            body_map.insert("model".to_string(), Value::String(model.to_string()));
        }

        let builder = self.apply_auth(
            self.client
                .post(url)
                .header("Idempotency-Key", &req.idempotency_key)
                .json(&Value::Object(body_map)),
        )?;

        let mut response = match builder.send().await {
            Ok(resp) => resp,
            Err(err) => {
                let message = redact_secrets(&err.to_string(), &secrets);
                if err.is_connect() || err.is_builder() {
                    return Err(RuntimeError::Transport {
                        runtime: RuntimeKind::CursorCloud,
                        message,
                    });
                }
                return Err(RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::CursorCloud,
                    message,
                });
            }
        };

        let status = response.status();
        if !status.is_success() {
            let snippet = read_redacted_error_snippet(&mut response, &secrets).await;
            if status.is_client_error() || status.is_redirection() {
                return Err(RuntimeError::HttpStatus {
                    runtime: RuntimeKind::CursorCloud,
                    status: status.as_u16(),
                    message: snippet,
                });
            }
            return Err(RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::CursorCloud,
                message: format!("cursor cloud returned HTTP {}: {snippet}", status.as_u16()),
            });
        }

        // After HTTP 2xx acceptance, any body read, size, parse, or id error leaves remote launch
        // state ambiguous so the supervisor conservatively enters UnknownHold.
        let bytes = read_bounded_http_body(
            &mut response,
            self.config.max_response_bytes,
            RuntimeKind::CursorCloud,
            &secrets,
        )
        .await
        .map_err(|err| RuntimeError::AmbiguousLaunch {
            runtime: RuntimeKind::CursorCloud,
            message: format!("failed reading accepted cursor cloud launch response: {err}"),
        })?;

        let parsed: CursorAgentResponse =
            serde_json::from_slice(&bytes).map_err(|err| RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::CursorCloud,
                message: redact_secrets(
                    &format!("invalid cursor cloud launch response after HTTP 2xx: {err}"),
                    &secrets,
                ),
            })?;

        let agent_id = parsed
            .id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_string)
            .ok_or_else(|| RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::CursorCloud,
                message: "cursor cloud launch response missing id after HTTP 2xx".to_string(),
            })?;
        validate_session_id(RuntimeKind::CursorCloud, &agent_id).map_err(|err| {
            RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::CursorCloud,
                message: format!("cursor cloud launch returned invalid id: {err}"),
            }
        })?;

        let initial_status = if parsed.status.is_some() {
            parse_cursor_agent_status(&parsed, &secrets)
        } else {
            RuntimeSessionStatus::Running
        };

        let handle = RuntimeSessionHandle {
            session_id: agent_id,
            execution_id: req.execution_id,
            ticket_id: req.ticket_id,
            agent_id: req.agent_id,
            host_id: req.host_id,
            runtime_kind: RuntimeKind::CursorCloud,
            idempotency_key: req.idempotency_key.clone(),
            profile: req.profile,
        };

        if !initial_status.is_terminal() {
            self.idempotency
                .lock()
                .await
                .insert(req.idempotency_key, handle.clone());
        }

        Ok(RuntimeLaunchReceipt {
            handle,
            deduplicated: parsed.deduplicated,
            launched_at: Utc::now(),
            initial_status,
        })
    }

    async fn poll_status(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::CursorCloud, handle.runtime_kind)?;
        self.fetch_agent_status(handle).await
    }

    async fn request_checkpoint(
        &self,
        handle: &RuntimeSessionHandle,
        _reason: &str,
    ) -> Result<CheckpointAck, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::CursorCloud, handle.runtime_kind)?;
        validate_session_id(RuntimeKind::CursorCloud, &handle.session_id)?;
        // Cursor Cloud `/v0/agents` does not expose a checkpoint endpoint; honestly report
        // `Unsupported` so `ExecutionSupervisor` accounts active time and evaluates caps/stops
        // without resetting the stall timer.
        Ok(CheckpointAck::Unsupported)
    }

    async fn cancel(
        &self,
        handle: &RuntimeSessionHandle,
        _reason: &str,
    ) -> Result<RuntimeStopVerification, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::CursorCloud, handle.runtime_kind)?;
        let secrets = self.collect_secrets(&[]);
        let url = build_session_url(
            &self.base_url,
            &["v0", "agents"],
            &handle.session_id,
            &["stop"],
            RuntimeKind::CursorCloud,
        )?;
        let builder = self.apply_auth(self.client.post(url))?;

        let mut response = match builder.send().await {
            Ok(resp) => resp,
            Err(err) => {
                return Ok(RuntimeStopVerification::Unknown {
                    reason: redact_secrets(&err.to_string(), &secrets),
                });
            }
        };

        let mut should_poll_stop = false;
        if !response.status().is_success() {
            let status_code = response.status();
            let snippet = read_redacted_error_snippet(&mut response, &secrets).await;
            // If Cursor rejects `/stop` with a 4xx (e.g. 400/409/422 because the agent already
            // finished, stopped, or is already transitioning through `STOPPING`), inspect
            // `GET /v0/agents/{id}` so natural `AlreadyTerminal` / `ConfirmedStopped` outcomes
            // are preserved and in-progress `STOPPING` agents enter the bounded grace loop.
            if status_code.is_client_error()
                && let Ok((current, is_stopping)) = self.fetch_agent_status_raw(handle).await
            {
                if let Some(ver) = status_to_stop_verification(&current) {
                    if ver.is_confirmed_stopped() {
                        self.idempotency
                            .lock()
                            .await
                            .remove(&handle.idempotency_key);
                    }
                    return Ok(ver);
                }
                if is_stopping {
                    should_poll_stop = true;
                }
            }
            if !should_poll_stop {
                return Ok(RuntimeStopVerification::Unknown {
                    reason: format!(
                        "cursor cloud stop returned HTTP {}: {snippet}",
                        status_code.as_u16()
                    ),
                });
            }
        }

        if !should_poll_stop {
            let bytes = match read_bounded_http_body(
                &mut response,
                self.config.max_response_bytes,
                RuntimeKind::CursorCloud,
                &secrets,
            )
            .await
            {
                Ok(b) => b,
                Err(err) => {
                    return Ok(RuntimeStopVerification::Unknown {
                        reason: err.to_string(),
                    });
                }
            };

            // If the stop response already includes a verified terminal status, map it directly.
            if !bytes.is_empty()
                && let Ok(parsed) = serde_json::from_slice::<CursorAgentResponse>(&bytes)
                && parsed.status.is_some()
                && let Some(ver) =
                    status_to_stop_verification(&parse_cursor_agent_status(&parsed, &secrets))
            {
                if ver.is_confirmed_stopped() {
                    self.idempotency
                        .lock()
                        .await
                        .remove(&handle.idempotency_key);
                }
                return Ok(ver);
            }
        }

        // Otherwise poll `GET /v0/agents/{id}` in a bounded grace loop to positively verify async
        // termination before releasing any locks. Never auto-delete the agent so run logs stay
        // auditable.
        let deadline = Instant::now() + self.config.cancel_grace_period;
        loop {
            match self.fetch_agent_status(handle).await {
                Ok(status) => {
                    if let Some(ver) = status_to_stop_verification(&status) {
                        if ver.is_confirmed_stopped() {
                            self.idempotency
                                .lock()
                                .await
                                .remove(&handle.idempotency_key);
                        }
                        return Ok(ver);
                    }
                    if !matches!(status, RuntimeSessionStatus::Running) {
                        return Ok(RuntimeStopVerification::Unknown {
                            reason: format!(
                                "cursor cloud agent status after stop was not terminal: {status:?}"
                            ),
                        });
                    }
                }
                Err(err) => {
                    return Ok(RuntimeStopVerification::Unknown {
                        reason: format!(
                            "failed verifying cursor cloud stop via GET /v0/agents/{{id}}: {err}"
                        ),
                    });
                }
            }

            let now = Instant::now();
            if now >= deadline {
                return Ok(RuntimeStopVerification::Unknown {
                    reason: "cursor cloud agent still active after stop grace period".to_string(),
                });
            }
            let remaining = deadline.saturating_duration_since(now);
            tokio::time::sleep(remaining.min(self.config.cancel_poll_interval)).await;
        }
    }

    async fn reattach(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::CursorCloud, handle.runtime_kind)?;
        self.fetch_agent_status(handle).await
    }

    async fn release_reconciled_slot(
        &self,
        execution_id: &ExecutionId,
        _agent_id: &AgentId,
        _host_id: Option<&HostId>,
    ) {
        self.idempotency
            .lock()
            .await
            .retain(|_, handle| &handle.execution_id != execution_id);
    }

    async fn on_session_rehydrated(&self, handle: &RuntimeSessionHandle) {
        self.idempotency
            .lock()
            .await
            .insert(handle.idempotency_key.clone(), handle.clone());
    }
}

#[derive(Deserialize)]
struct CursorAgentResponse {
    id: Option<String>,
    status: Option<String>,
    #[serde(default)]
    deduplicated: bool,
    summary: Option<String>,
    reason: Option<String>,
    error: Option<Value>,
}

fn non_empty_trimmed(opt: &Option<String>) -> Option<&str> {
    opt.as_deref().map(str::trim).filter(|s| !s.is_empty())
}

fn extract_cursor_error(err: &Option<Value>, fallback: &str, secrets: &[&str]) -> String {
    let raw = match err {
        Some(Value::String(s)) if !s.trim().is_empty() => s.trim().to_string(),
        Some(Value::Object(map)) => map
            .get("message")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| fallback.to_string()),
        _ => fallback.to_string(),
    };
    redact_secrets(&raw, secrets)
}

fn parse_cursor_agent_status(wire: &CursorAgentResponse, secrets: &[&str]) -> RuntimeSessionStatus {
    let Some(raw_status) = wire.status.as_deref() else {
        return RuntimeSessionStatus::Unknown {
            reason: "cursor cloud agent payload missing status".to_string(),
        };
    };
    let normalized = raw_status.trim().to_ascii_uppercase();
    match normalized.as_str() {
        "CREATING" | "RUNNING" | "WAITING_FOR_BACKGROUND_WORK" | "STOPPING" => {
            RuntimeSessionStatus::Running
        }
        "FINISHED" => RuntimeSessionStatus::Succeeded {
            summary: non_empty_trimmed(&wire.summary).map(|s| redact_secrets(s, secrets)),
        },
        "ERROR" => RuntimeSessionStatus::Failed {
            reason: non_empty_trimmed(&wire.reason)
                .map(|s| redact_secrets(s, secrets))
                .unwrap_or_else(|| {
                    extract_cursor_error(&wire.error, "cursor cloud agent errored", secrets)
                }),
        },
        "CANCELLED" | "STOPPED" | "EXPIRED" => RuntimeSessionStatus::Cancelled {
            reason: non_empty_trimmed(&wire.reason)
                .map(|s| redact_secrets(s, secrets))
                .or_else(|| {
                    Some(format!(
                        "cursor cloud agent {}",
                        normalized.to_ascii_lowercase()
                    ))
                }),
        },
        other => RuntimeSessionStatus::Unknown {
            reason: format!(
                "unrecognized cursor cloud agent status `{}`",
                redact_secrets(other, secrets)
            ),
        },
    }
}

/// Normalizes a Cursor Cloud repository specification (`owner/repo` slug or `https://...` URL)
/// into a canonical HTTPS repository URL while rejecting control characters, whitespace, `@`,
/// embedded credentials, query/fragment components, and unnormalized dot-segments.
pub fn normalize_cursor_repository(raw: Option<&str>) -> Result<String, RuntimeError> {
    let trimmed = raw
        .map(str::trim)
        .filter(|r| !r.is_empty())
        .ok_or_else(|| RuntimeError::InvalidRequest {
            reason: "cursor_cloud launch requires a non-empty repository".to_string(),
        })?;

    if trimmed.bytes().any(|b| b < 0x20 || b == 0x7f) || trimmed.chars().any(char::is_whitespace) {
        return Err(RuntimeError::InvalidRequest {
            reason: "cursor_cloud repository must not contain whitespace or control characters"
                .to_string(),
        });
    }
    if trimmed.contains('@') || trimmed.contains('\\') {
        return Err(RuntimeError::InvalidRequest {
            reason: "cursor_cloud repository must not contain `@` or `\\`".to_string(),
        });
    }

    if trimmed.contains("://") {
        // Reject raw dot-segments (`.` / `..` and percent-encoded variants) before WHATWG
        // `Url::parse` silently collapses them.
        if let Some((_, after_scheme)) = trimmed.split_once("://")
            && let Some((_, raw_path)) = after_scheme.split_once('/')
        {
            for seg in raw_path.split('/') {
                if seg == "."
                    || seg == ".."
                    || seg.eq_ignore_ascii_case("%2e")
                    || seg.eq_ignore_ascii_case("%2e%2e")
                    || seg.eq_ignore_ascii_case(".%2e")
                    || seg.eq_ignore_ascii_case("%2e.")
                {
                    return Err(RuntimeError::InvalidRequest {
                        reason: "cursor_cloud repository URL must not contain dot-segments"
                            .to_string(),
                    });
                }
            }
        }
        let parsed = Url::parse(trimmed).map_err(|err| RuntimeError::InvalidRequest {
            reason: format!("invalid cursor_cloud repository URL: {err}"),
        })?;
        if parsed.scheme() != "https" {
            return Err(RuntimeError::InvalidRequest {
                reason: "cursor_cloud repository URL must use https://".to_string(),
            });
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(RuntimeError::InvalidRequest {
                reason: "cursor_cloud repository URL must not embed credentials".to_string(),
            });
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err(RuntimeError::InvalidRequest {
                reason: "cursor_cloud repository URL must not contain query or fragment"
                    .to_string(),
            });
        }
        if parsed.host_str().is_none_or(str::is_empty) {
            return Err(RuntimeError::InvalidRequest {
                reason: "cursor_cloud repository URL missing host".to_string(),
            });
        }
        let segments: Vec<&str> = parsed
            .path_segments()
            .map(|it| it.filter(|s| !s.is_empty()).collect())
            .unwrap_or_default();
        if segments.len() < 2 {
            return Err(RuntimeError::InvalidRequest {
                reason: "cursor_cloud repository URL must include owner and repository path"
                    .to_string(),
            });
        }
        return Ok(parsed.as_str().trim_end_matches('/').to_string());
    }

    let slug = RepoIdentifier::parse(trimmed).map_err(|err| RuntimeError::InvalidRequest {
        reason: format!("invalid cursor_cloud repository `{trimmed}`: {err}"),
    })?;
    Ok(format!("https://github.com/{slug}"))
}

fn status_to_stop_verification(status: &RuntimeSessionStatus) -> Option<RuntimeStopVerification> {
    match status {
        RuntimeSessionStatus::Cancelled { reason } => {
            Some(RuntimeStopVerification::ConfirmedStopped {
                detail: reason.clone(),
            })
        }
        RuntimeSessionStatus::Succeeded { summary } => {
            Some(RuntimeStopVerification::AlreadyTerminal {
                outcome: TerminalOutcome::Completed,
                detail: summary.clone(),
            })
        }
        RuntimeSessionStatus::Failed { reason } => Some(RuntimeStopVerification::AlreadyTerminal {
            outcome: TerminalOutcome::Failed,
            detail: Some(reason.clone()),
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_cursor_repository_canonicalizes_and_rejects_unsafe_inputs() {
        assert_eq!(
            normalize_cursor_repository(Some("example-org/sample-repo")).unwrap(),
            "https://github.com/example-org/sample-repo"
        );
        assert_eq!(
            normalize_cursor_repository(Some("https://GitHub.COM/example-org/sample-repo///"))
                .unwrap(),
            "https://github.com/example-org/sample-repo"
        );

        for invalid in [
            "",
            "   ",
            "https://github.com/example-org/\tsample-repo",
            "https://github.com/example-org/\nsample-repo",
            "https://github.com/example-org/\rsample-repo",
            "https://@github.com/example-org/sample-repo",
            "https://user:pass@github.com/example-org/sample-repo",
            "https://github.com/example-org/sample-repo/../other",
            "https://github.com/example-org/%2e%2e/other",
            "https://github.com/example-org\\sample-repo",
            "https://github.com/example-org/sample-repo\\..\\other",
            "http://github.com/example-org/sample-repo",
            "https://github.com/only-owner",
        ] {
            assert!(
                matches!(
                    normalize_cursor_repository(Some(invalid)),
                    Err(RuntimeError::InvalidRequest { .. })
                ),
                "expected InvalidRequest for `{invalid:?}`"
            );
        }
    }
}
