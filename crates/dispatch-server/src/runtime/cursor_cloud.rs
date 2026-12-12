//! Cursor Cloud outbound HTTPS agent runtime adapter.
//!
//! Uses pure-Rust `rustls` via `reqwest`, enforces `https://` for all non-loopback endpoints
//! (permitting loopback HTTP solely for local mock testing), disables HTTP redirects
//! (`Policy::none()`), enforces bounded response reading, and redacts API keys and worker
//! bearer tokens across `Debug` and error paths.

use std::collections::HashMap;
use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, ExecutionId, HostId, RuntimeKind};
use reqwest::header::{AUTHORIZATION, HeaderValue};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::Mutex;
use url::Url;

use super::types::{
    CheckpointAck, RuntimeError, RuntimeLaunchReceipt, RuntimeLaunchRequest, RuntimeSecret,
    RuntimeSessionHandle, RuntimeSessionStatus, RuntimeStopVerification,
};
use super::{
    DEFAULT_MAX_RESPONSE_BYTES, DEFAULT_RUNTIME_USER_AGENT, RuntimeAdapter,
    build_secure_http_client, build_session_url, ensure_runtime_kind, evaluate_stop_verification,
    read_bounded_http_body, read_redacted_error_snippet, redact_secrets,
    validate_http_endpoint_url, validate_max_response_bytes, validate_session_id,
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
    /// Maximum allowed HTTP response body size in bytes.
    pub max_response_bytes: usize,
    /// User-Agent header sent on outbound requests.
    pub user_agent: String,
    /// Optional private tailnet / network hint passed alongside MCP bridge configuration.
    pub private_network_hint: Option<String>,
}

impl CursorCloudAdapterConfig {
    /// Creates a new configuration targeting `api_base_url` with a required API key.
    pub fn new(api_base_url: impl Into<String>, api_key: RuntimeSecret) -> Self {
        Self {
            api_base_url: api_base_url.into(),
            api_key,
            request_timeout: Duration::from_secs(20),
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            user_agent: DEFAULT_RUNTIME_USER_AGENT.to_string(),
            private_network_hint: None,
        }
    }

    /// Validates endpoint TLS policy, API key safety, timeouts, and response size bounds.
    pub fn validate(&self) -> Result<Url, RuntimeError> {
        let parsed = validate_http_endpoint_url("cursor_cloud.api_base_url", &self.api_base_url)?;
        self.api_key.validate_header_safe("cursor_cloud.api_key")?;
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
            .field("max_response_bytes", &self.max_response_bytes)
            .field("user_agent", &self.user_agent)
            .field("private_network_hint", &self.private_network_hint)
            .finish()
    }
}

/// Cursor Cloud Agent runtime adapter communicating over outbound HTTPS.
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
            segments.push("v1");
            segments.push("agents");
            segments.push("tasks");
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
        let value =
            HeaderValue::from_str(&self.config.api_key.bearer_header_value()).map_err(|_| {
                RuntimeError::InvalidConfig {
                    field: "cursor_cloud.api_key",
                    reason: "invalid authorization header value".to_string(),
                }
            })?;
        Ok(builder.header(AUTHORIZATION, value))
    }

    async fn fetch_task_status(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        let secrets = self.collect_secrets(&[]);
        let url = build_session_url(
            &self.base_url,
            &["v1", "agents", "tasks"],
            &handle.session_id,
            &[],
            RuntimeKind::CursorCloud,
        )?;
        let builder = self.apply_auth(self.client.get(url))?;

        let mut response = match builder.send().await {
            Ok(resp) => resp,
            Err(err) => {
                return Ok(RuntimeSessionStatus::Disconnected {
                    reason: redact_secrets(&err.to_string(), &secrets),
                });
            }
        };

        let code = response.status();
        if code.is_server_error() {
            let snippet = read_redacted_error_snippet(&mut response, &secrets).await;
            return Ok(RuntimeSessionStatus::Disconnected {
                reason: format!("cursor cloud HTTP {}: {snippet}", code.as_u16()),
            });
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
        let wire: CursorTaskStatusWire =
            serde_json::from_slice(&bytes).map_err(|err| RuntimeError::Protocol {
                runtime: RuntimeKind::CursorCloud,
                message: format!("invalid cursor cloud status payload: {err}"),
            })?;
        let status = parse_cursor_status(wire);
        if status.is_terminal() {
            self.idempotency
                .lock()
                .await
                .remove(&handle.idempotency_key);
        }
        Ok(status)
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

        // Private MCP / tailnet configuration is transmitted strictly over TLS/loopback in the
        // outbound JSON payload and never logged or echoed in errors.
        let mcp_servers = req.mcp_bridge.as_ref().map(|bridge| {
            json!({
                "dispatch": {
                    "url": bridge.endpoint_url,
                    "headers": {
                        "Authorization": bridge.worker_token.bearer_header_value().as_str(),
                    },
                    "network": self.config.private_network_hint,
                    "env": bridge.extra_env,
                }
            })
        });

        let url = self.launch_url()?;
        let body = json!({
            "idempotency_key": req.idempotency_key,
            "execution_id": req.execution_id,
            "org_id": req.org_id,
            "goal_id": req.goal_id,
            "ticket_id": req.ticket_id,
            "agent_id": req.agent_id,
            "prompt": req.prompt,
            "repository": req.repository,
            "branch": req.branch,
            "mcp_servers": mcp_servers,
            "metadata": req.metadata,
        });

        let builder = self.apply_auth(
            self.client
                .post(url)
                .header("Idempotency-Key", &req.idempotency_key)
                .json(&body),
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

        // After HTTP 2xx acceptance, any body read, size, parse, or task_id error leaves remote
        // launch state ambiguous so the supervisor conservatively enters UnknownHold.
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

        let parsed: CursorLaunchResponse =
            serde_json::from_slice(&bytes).map_err(|err| RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::CursorCloud,
                message: format!("invalid cursor cloud launch response after HTTP 2xx: {err}"),
            })?;

        let task_id = parsed
            .task_id
            .or(parsed.id)
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::CursorCloud,
                message: "cursor cloud launch response missing task_id after HTTP 2xx".to_string(),
            })?;
        validate_session_id(RuntimeKind::CursorCloud, &task_id).map_err(|err| {
            RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::CursorCloud,
                message: format!("cursor cloud launch returned invalid task_id: {err}"),
            }
        })?;

        let handle = RuntimeSessionHandle {
            session_id: task_id,
            execution_id: req.execution_id,
            ticket_id: req.ticket_id,
            agent_id: req.agent_id,
            host_id: req.host_id,
            runtime_kind: RuntimeKind::CursorCloud,
            idempotency_key: req.idempotency_key.clone(),
            profile: req.profile,
        };

        let initial_status = parsed
            .status
            .map(parse_cursor_status)
            .unwrap_or(RuntimeSessionStatus::Running);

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
        self.fetch_task_status(handle).await
    }

    async fn request_checkpoint(
        &self,
        handle: &RuntimeSessionHandle,
        reason: &str,
    ) -> Result<CheckpointAck, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::CursorCloud, handle.runtime_kind)?;
        let secrets = self.collect_secrets(&[]);
        let url = build_session_url(
            &self.base_url,
            &["v1", "agents", "tasks"],
            &handle.session_id,
            &["checkpoint"],
            RuntimeKind::CursorCloud,
        )?;
        let builder = self.apply_auth(self.client.post(url).json(&json!({
            "execution_id": handle.execution_id,
            "reason": reason,
        })))?;

        let mut response = builder
            .send()
            .await
            .map_err(|err| RuntimeError::Transport {
                runtime: RuntimeKind::CursorCloud,
                message: redact_secrets(&err.to_string(), &secrets),
            })?;

        if response.status().as_u16() == 404 || response.status().as_u16() == 501 {
            return Ok(CheckpointAck::Unsupported);
        }
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let snippet = read_redacted_error_snippet(&mut response, &secrets).await;
            return Err(RuntimeError::HttpStatus {
                runtime: RuntimeKind::CursorCloud,
                status,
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
        let parsed: CursorCheckpointResponse =
            serde_json::from_slice(&bytes).map_err(|err| RuntimeError::Protocol {
                runtime: RuntimeKind::CursorCloud,
                message: format!("invalid cursor cloud checkpoint response: {err}"),
            })?;

        Ok(match parsed.ack.as_str() {
            "accepted" => CheckpointAck::Accepted {
                checkpoint_id: parsed
                    .checkpoint_id
                    .unwrap_or_else(|| format!("ckpt-{}", handle.session_id)),
            },
            "deferred" => CheckpointAck::Deferred {
                reason: parsed
                    .reason
                    .unwrap_or_else(|| "cursor cloud deferred checkpoint".to_string()),
            },
            _ => CheckpointAck::Unsupported,
        })
    }

    async fn cancel(
        &self,
        handle: &RuntimeSessionHandle,
        reason: &str,
    ) -> Result<RuntimeStopVerification, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::CursorCloud, handle.runtime_kind)?;
        let secrets = self.collect_secrets(&[]);
        let url = build_session_url(
            &self.base_url,
            &["v1", "agents", "tasks"],
            &handle.session_id,
            &["stop"],
            RuntimeKind::CursorCloud,
        )?;
        let builder = self.apply_auth(self.client.post(url).json(&json!({
            "execution_id": handle.execution_id,
            "reason": reason,
        })))?;

        let mut response = match builder.send().await {
            Ok(resp) => resp,
            Err(err) => {
                return Ok(RuntimeStopVerification::Unknown {
                    reason: redact_secrets(&err.to_string(), &secrets),
                });
            }
        };

        if !response.status().is_success() {
            let code = response.status().as_u16();
            let snippet = read_redacted_error_snippet(&mut response, &secrets).await;
            return Ok(RuntimeStopVerification::Unknown {
                reason: format!("cursor cloud stop returned HTTP {code}: {snippet}"),
            });
        }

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

        let Ok(parsed) = serde_json::from_slice::<CursorStopResponse>(&bytes) else {
            return Ok(RuntimeStopVerification::Unknown {
                reason: "malformed cursor cloud stop response".to_string(),
            });
        };

        let verification = evaluate_stop_verification(
            parsed.confirmed_stopped,
            parsed.verification.as_deref(),
            parsed.status.as_deref(),
            parsed.detail,
            "cursor cloud stop state unconfirmed",
        );
        if verification.is_confirmed_stopped() {
            self.idempotency
                .lock()
                .await
                .remove(&handle.idempotency_key);
        }
        Ok(verification)
    }

    async fn reattach(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::CursorCloud, handle.runtime_kind)?;
        self.fetch_task_status(handle).await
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
struct CursorLaunchResponse {
    task_id: Option<String>,
    id: Option<String>,
    #[serde(default)]
    deduplicated: bool,
    status: Option<CursorTaskStatusWire>,
}

#[derive(Deserialize)]
struct CursorTaskStatusWire {
    state: String,
    at: Option<DateTime<Utc>>,
    detail: Option<String>,
    checkpoint_id: Option<String>,
    summary: Option<String>,
    reason: Option<String>,
}

#[derive(Deserialize)]
struct CursorCheckpointResponse {
    ack: String,
    checkpoint_id: Option<String>,
    reason: Option<String>,
}

#[derive(Deserialize)]
struct CursorStopResponse {
    verification: Option<String>,
    confirmed_stopped: Option<bool>,
    status: Option<String>,
    detail: Option<String>,
}

fn parse_cursor_status(wire: CursorTaskStatusWire) -> RuntimeSessionStatus {
    match wire.state.as_str() {
        "running" | "queued" => RuntimeSessionStatus::Running,
        "heartbeat" => RuntimeSessionStatus::Heartbeat {
            at: wire.at.unwrap_or_else(Utc::now),
            detail: wire.detail,
        },
        "checkpoint_reached" => RuntimeSessionStatus::CheckpointReached {
            checkpoint_id: wire
                .checkpoint_id
                .unwrap_or_else(|| "checkpoint".to_string()),
            detail: wire.detail,
        },
        "succeeded" | "completed" => RuntimeSessionStatus::Succeeded {
            summary: wire.summary.or(wire.detail),
        },
        "failed" => RuntimeSessionStatus::Failed {
            reason: wire
                .reason
                .or(wire.detail)
                .unwrap_or_else(|| "cursor cloud task failed".to_string()),
        },
        "cancelled" | "stopped" => RuntimeSessionStatus::Cancelled {
            reason: wire.reason.or(wire.detail),
        },
        "disconnected" => RuntimeSessionStatus::Disconnected {
            reason: wire
                .reason
                .or(wire.detail)
                .unwrap_or_else(|| "cursor cloud task disconnected".to_string()),
        },
        other => RuntimeSessionStatus::Unknown {
            reason: wire
                .reason
                .or(wire.detail)
                .unwrap_or_else(|| format!("unrecognized cursor cloud state `{other}`")),
        },
    }
}
