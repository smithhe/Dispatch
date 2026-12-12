//! Hermes shared-host gateway/profile runtime adapter.
//!
//! Enforces **strict serialized shared-host execution (at most 1 active profile per `HostId`)**
//! using an adapter-level per-host occupancy table in addition to coordinator `ExecutionLocks`.

use std::collections::HashMap;
use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, ExecutionId, HostId, RuntimeKind};
use reqwest::header::{AUTHORIZATION, HeaderValue};
use serde::Deserialize;
use serde_json::{Value, json};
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

/// Configuration for the Hermes shared-host gateway runtime adapter.
#[derive(Clone)]
pub struct HermesAdapterConfig {
    /// Base URL for the Hermes gateway API (`https://` enforced on non-loopback; loopback HTTP
    /// allowed for local mock tests).
    pub gateway_url: String,
    /// Optional gateway bearer token (redacted in `Debug`, zeroized on drop).
    pub auth_token: Option<RuntimeSecret>,
    /// Per-request HTTP timeout.
    pub request_timeout: Duration,
    /// Maximum response body size in bytes.
    pub max_response_bytes: usize,
    /// User-Agent header value.
    pub user_agent: String,
    /// Default profile name when a launch request does not explicitly specify `profile`.
    pub default_profile: String,
}

impl HermesAdapterConfig {
    /// Builds a configuration targeting `gateway_url` with secure defaults.
    pub fn new(gateway_url: impl Into<String>) -> Self {
        Self {
            gateway_url: gateway_url.into(),
            auth_token: None,
            request_timeout: Duration::from_secs(15),
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            user_agent: DEFAULT_RUNTIME_USER_AGENT.to_string(),
            default_profile: "default".to_string(),
        }
    }

    /// Attaches an optional gateway bearer token.
    pub fn with_auth_token(mut self, token: RuntimeSecret) -> Self {
        self.auth_token = Some(token);
        self
    }

    /// Validates endpoint security, token safety, timeouts, and bounded response settings.
    pub fn validate(&self) -> Result<Url, RuntimeError> {
        let parsed = validate_http_endpoint_url("hermes.gateway_url", &self.gateway_url)?;
        if let Some(ref token) = self.auth_token {
            token.validate_header_safe("hermes.auth_token")?;
        }
        if self.default_profile.trim().is_empty() {
            return Err(RuntimeError::InvalidConfig {
                field: "hermes.default_profile",
                reason: "default_profile must not be empty".to_string(),
            });
        }
        validate_max_response_bytes("hermes.max_response_bytes", self.max_response_bytes)?;
        Ok(parsed)
    }
}

impl fmt::Debug for HermesAdapterConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HermesAdapterConfig")
            .field("gateway_url", &self.gateway_url)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("request_timeout", &self.request_timeout)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("user_agent", &self.user_agent)
            .field("default_profile", &self.default_profile)
            .finish()
    }
}

#[derive(Debug, Clone)]
struct ActiveHostSlot {
    execution_id: ExecutionId,
    session_id: Option<String>,
    profile: String,
}

#[derive(Default)]
struct HermesOccupancyState {
    by_host: HashMap<HostId, ActiveHostSlot>,
    idempotency: HashMap<String, RuntimeSessionHandle>,
}

/// Hermes shared-host runtime adapter enforcing max 1 active profile per [`HostId`].
pub struct HermesAdapter {
    config: HermesAdapterConfig,
    base_url: Url,
    client: reqwest::Client,
    state: Mutex<HermesOccupancyState>,
}

impl fmt::Debug for HermesAdapter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HermesAdapter")
            .field("config", &self.config)
            .finish()
    }
}

impl HermesAdapter {
    /// Validates `config` and constructs a new [`HermesAdapter`].
    pub fn new(config: HermesAdapterConfig) -> Result<Self, RuntimeError> {
        let base_url = config.validate()?;
        let client = build_secure_http_client(config.request_timeout, &config.user_agent)?;
        Ok(Self {
            config,
            base_url,
            client,
            state: Mutex::new(HermesOccupancyState::default()),
        })
    }

    /// Returns the execution currently occupying `host_id` at the adapter layer, if any.
    pub async fn active_execution_on_host(&self, host_id: &HostId) -> Option<ExecutionId> {
        self.state
            .lock()
            .await
            .by_host
            .get(host_id)
            .map(|slot| slot.execution_id.clone())
    }

    /// Returns the profile name currently occupying `host_id`, if any.
    pub async fn active_profile_on_host(&self, host_id: &HostId) -> Option<String> {
        self.state
            .lock()
            .await
            .by_host
            .get(host_id)
            .map(|slot| slot.profile.clone())
    }

    /// Registers an already-active shared-host session after coordinator restart rehydration so
    /// the adapter-level host occupancy check stays synchronized with rehydrated `ExecutionLocks`.
    pub async fn register_rehydrated_session(&self, handle: RuntimeSessionHandle) {
        let mut guard = self.state.lock().await;
        if let Some(ref host_id) = handle.host_id {
            guard.by_host.insert(
                host_id.clone(),
                ActiveHostSlot {
                    execution_id: handle.execution_id.clone(),
                    session_id: Some(handle.session_id.clone()),
                    profile: handle
                        .profile
                        .clone()
                        .unwrap_or_else(|| self.config.default_profile.clone()),
                },
            );
        }
        guard
            .idempotency
            .insert(handle.idempotency_key.clone(), handle);
    }

    fn collect_secrets<'a>(&'a self, extra: &'a [&'a str]) -> Vec<&'a str> {
        let mut secrets = Vec::with_capacity(extra.len() + 1);
        if let Some(ref token) = self.config.auth_token
            && !token.is_empty()
        {
            secrets.push(token.expose());
        }
        secrets.extend_from_slice(extra);
        secrets
    }

    fn apply_auth(
        &self,
        builder: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder, RuntimeError> {
        if let Some(ref token) = self.config.auth_token {
            let value = HeaderValue::from_str(&token.bearer_header_value()).map_err(|_| {
                RuntimeError::InvalidConfig {
                    field: "hermes.auth_token",
                    reason: "invalid authorization header value".to_string(),
                }
            })?;
            Ok(builder.header(AUTHORIZATION, value))
        } else {
            Ok(builder)
        }
    }

    async fn release_host_if_owned(
        &self,
        host_id: Option<&HostId>,
        execution_id: &ExecutionId,
        idempotency_key: Option<&str>,
    ) {
        let mut guard = self.state.lock().await;
        if let Some(host_id) = host_id
            && guard
                .by_host
                .get(host_id)
                .is_some_and(|slot| &slot.execution_id == execution_id)
        {
            guard.by_host.remove(host_id);
        }
        if let Some(key) = idempotency_key {
            guard.idempotency.remove(key);
        }
    }

    fn launch_url(&self) -> Result<Url, RuntimeError> {
        let mut url = self.base_url.clone();
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| RuntimeError::Protocol {
                    runtime: RuntimeKind::Hermes,
                    message: "gateway base URL cannot hold path segments".to_string(),
                })?;
            segments.pop_if_empty();
            segments.push("v1");
            segments.push("profiles");
            segments.push("launch");
        }
        Ok(url)
    }
}

#[async_trait]
impl RuntimeAdapter for HermesAdapter {
    fn kind(&self) -> RuntimeKind {
        RuntimeKind::Hermes
    }

    async fn launch(
        &self,
        req: RuntimeLaunchRequest,
    ) -> Result<RuntimeLaunchReceipt, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Hermes, req.runtime_kind)?;
        req.validate()?;

        let Some(host_id) = req.host_id.clone() else {
            return Err(RuntimeError::MissingRequiredHost {
                agent_id: req.agent_id,
                runtime: RuntimeKind::Hermes,
            });
        };
        let profile = req
            .profile
            .clone()
            .filter(|p| !p.trim().is_empty())
            .unwrap_or_else(|| self.config.default_profile.clone());

        // Atomic idempotency check + per-host occupancy reservation BEFORE any network call.
        {
            let mut guard = self.state.lock().await;
            if let Some(existing) = guard.idempotency.get(&req.idempotency_key).cloned() {
                if existing.execution_id != req.execution_id
                    || existing.ticket_id != req.ticket_id
                    || existing.agent_id != req.agent_id
                    || existing.host_id.as_ref() != Some(&host_id)
                {
                    return Err(RuntimeError::InvalidRequest {
                        reason: "idempotency_key already bound to a different execution/ticket/agent/host"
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
            if let Some(occupied) = guard.by_host.get(&host_id) {
                return Err(RuntimeError::SharedHostOccupied {
                    host_id,
                    held_by: occupied.execution_id.clone(),
                });
            }
            guard.by_host.insert(
                host_id.clone(),
                ActiveHostSlot {
                    execution_id: req.execution_id.clone(),
                    session_id: None,
                    profile: profile.clone(),
                },
            );
        }

        let extra_secrets = req.secret_slices();
        let secrets = self.collect_secrets(&extra_secrets);
        let mcp_payload = req.mcp_bridge.as_ref().map(|bridge| {
            let env_map: serde_json::Map<String, Value> = bridge
                .to_env_pairs()
                .into_iter()
                .map(|(k, v)| (k, Value::String(v.as_str().to_string())))
                .collect();
            json!({
                "endpoint_url": bridge.endpoint_url,
                "env": env_map,
            })
        });

        let url = match self.launch_url() {
            Ok(u) => u,
            Err(err) => {
                self.release_host_if_owned(Some(&host_id), &req.execution_id, None)
                    .await;
                return Err(err);
            }
        };
        let body = json!({
            "idempotency_key": req.idempotency_key,
            "execution_id": req.execution_id,
            "org_id": req.org_id,
            "goal_id": req.goal_id,
            "ticket_id": req.ticket_id,
            "agent_id": req.agent_id,
            "host_id": host_id,
            "profile": profile,
            "prompt": req.prompt,
            "working_directory": req.working_directory,
            "repository": req.repository,
            "branch": req.branch,
            "mcp_bridge": mcp_payload,
            "metadata": req.metadata,
        });

        let builder = match self.apply_auth(
            self.client
                .post(url)
                .header("Idempotency-Key", &req.idempotency_key)
                .json(&body),
        ) {
            Ok(b) => b,
            Err(err) => {
                self.release_host_if_owned(Some(&host_id), &req.execution_id, None)
                    .await;
                return Err(err);
            }
        };

        let mut response = match builder.send().await {
            Ok(resp) => resp,
            Err(err) => {
                let message = redact_secrets(&err.to_string(), &secrets);
                if err.is_connect() || err.is_builder() {
                    self.release_host_if_owned(Some(&host_id), &req.execution_id, None)
                        .await;
                    return Err(RuntimeError::Transport {
                        runtime: RuntimeKind::Hermes,
                        message,
                    });
                }
                // Post-connect timeout or I/O drop: keep host occupancy lock held conservatively.
                return Err(RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Hermes,
                    message,
                });
            }
        };

        let status = response.status();
        if !status.is_success() {
            let snippet = read_redacted_error_snippet(&mut response, &secrets).await;
            if status.is_client_error() || status.is_redirection() {
                self.release_host_if_owned(Some(&host_id), &req.execution_id, None)
                    .await;
                return Err(RuntimeError::HttpStatus {
                    runtime: RuntimeKind::Hermes,
                    status: status.as_u16(),
                    message: snippet,
                });
            }
            return Err(RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Hermes,
                message: format!("gateway returned HTTP {}: {snippet}", status.as_u16()),
            });
        }

        // After HTTP 2xx acceptance, any body read, size, parse, or session_id failure means the
        // remote profile may already be running; classify as AmbiguousLaunch and retain `by_host`.
        let bytes = read_bounded_http_body(
            &mut response,
            self.config.max_response_bytes,
            RuntimeKind::Hermes,
            &secrets,
        )
        .await
        .map_err(|err| RuntimeError::AmbiguousLaunch {
            runtime: RuntimeKind::Hermes,
            message: format!("failed reading accepted hermes launch response: {err}"),
        })?;

        let parsed: HermesLaunchResponse =
            serde_json::from_slice(&bytes).map_err(|err| RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Hermes,
                message: format!("invalid hermes launch response after HTTP 2xx: {err}"),
            })?;

        if validate_session_id(RuntimeKind::Hermes, &parsed.session_id).is_err() {
            return Err(RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Hermes,
                message:
                    "hermes launch response returned missing or invalid session_id after HTTP 2xx"
                        .to_string(),
            });
        }

        let handle = RuntimeSessionHandle {
            session_id: parsed.session_id.clone(),
            execution_id: req.execution_id.clone(),
            ticket_id: req.ticket_id,
            agent_id: req.agent_id,
            host_id: Some(host_id.clone()),
            runtime_kind: RuntimeKind::Hermes,
            idempotency_key: req.idempotency_key.clone(),
            profile: Some(profile.clone()),
        };

        let initial_status = parsed
            .status
            .map(parse_hermes_status)
            .unwrap_or(RuntimeSessionStatus::Running);

        if initial_status.is_terminal() {
            self.release_host_if_owned(Some(&host_id), &req.execution_id, None)
                .await;
        } else {
            let mut guard = self.state.lock().await;
            if let Some(slot) = guard.by_host.get_mut(&host_id)
                && slot.execution_id == req.execution_id
            {
                slot.session_id = Some(parsed.session_id);
            }
            guard
                .idempotency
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
        ensure_runtime_kind(RuntimeKind::Hermes, handle.runtime_kind)?;
        let secrets = self.collect_secrets(&[]);
        let url = build_session_url(
            &self.base_url,
            &["v1", "sessions"],
            &handle.session_id,
            &["status"],
            RuntimeKind::Hermes,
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

        let status_code = response.status();
        if status_code.is_server_error() {
            let snippet = read_redacted_error_snippet(&mut response, &secrets).await;
            return Ok(RuntimeSessionStatus::Disconnected {
                reason: format!("gateway HTTP {}: {snippet}", status_code.as_u16()),
            });
        }
        if !status_code.is_success() {
            let snippet = read_redacted_error_snippet(&mut response, &secrets).await;
            return Err(RuntimeError::HttpStatus {
                runtime: RuntimeKind::Hermes,
                status: status_code.as_u16(),
                message: snippet,
            });
        }

        let bytes = read_bounded_http_body(
            &mut response,
            self.config.max_response_bytes,
            RuntimeKind::Hermes,
            &secrets,
        )
        .await?;
        let wire: HermesStatusWire =
            serde_json::from_slice(&bytes).map_err(|err| RuntimeError::Protocol {
                runtime: RuntimeKind::Hermes,
                message: format!("invalid hermes status payload: {err}"),
            })?;
        let status = parse_hermes_status(wire);

        if status.is_terminal() {
            self.release_host_if_owned(
                handle.host_id.as_ref(),
                &handle.execution_id,
                Some(&handle.idempotency_key),
            )
            .await;
        }
        Ok(status)
    }

    async fn request_checkpoint(
        &self,
        handle: &RuntimeSessionHandle,
        reason: &str,
    ) -> Result<CheckpointAck, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Hermes, handle.runtime_kind)?;
        let secrets = self.collect_secrets(&[]);
        let url = build_session_url(
            &self.base_url,
            &["v1", "sessions"],
            &handle.session_id,
            &["checkpoint"],
            RuntimeKind::Hermes,
        )?;
        let builder = self.apply_auth(self.client.post(url).json(&json!({
            "execution_id": handle.execution_id,
            "host_id": handle.host_id,
            "reason": reason,
        })))?;

        let mut response = builder
            .send()
            .await
            .map_err(|err| RuntimeError::Transport {
                runtime: RuntimeKind::Hermes,
                message: redact_secrets(&err.to_string(), &secrets),
            })?;

        if !response.status().is_success() {
            let status = response.status().as_u16();
            let snippet = read_redacted_error_snippet(&mut response, &secrets).await;
            return Err(RuntimeError::HttpStatus {
                runtime: RuntimeKind::Hermes,
                status,
                message: snippet,
            });
        }

        let bytes = read_bounded_http_body(
            &mut response,
            self.config.max_response_bytes,
            RuntimeKind::Hermes,
            &secrets,
        )
        .await?;
        let parsed: HermesCheckpointResponse =
            serde_json::from_slice(&bytes).map_err(|err| RuntimeError::Protocol {
                runtime: RuntimeKind::Hermes,
                message: format!("invalid hermes checkpoint response: {err}"),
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
                    .unwrap_or_else(|| "hermes deferred checkpoint".to_string()),
            },
            _ => CheckpointAck::Unsupported,
        })
    }

    async fn cancel(
        &self,
        handle: &RuntimeSessionHandle,
        reason: &str,
    ) -> Result<RuntimeStopVerification, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Hermes, handle.runtime_kind)?;
        let secrets = self.collect_secrets(&[]);
        let url = build_session_url(
            &self.base_url,
            &["v1", "sessions"],
            &handle.session_id,
            &["cancel"],
            RuntimeKind::Hermes,
        )?;
        let builder = self.apply_auth(self.client.post(url).json(&json!({
            "execution_id": handle.execution_id,
            "host_id": handle.host_id,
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
            let status = response.status().as_u16();
            let snippet = read_redacted_error_snippet(&mut response, &secrets).await;
            return Ok(RuntimeStopVerification::Unknown {
                reason: format!("hermes cancel returned HTTP {status}: {snippet}"),
            });
        }

        let bytes = match read_bounded_http_body(
            &mut response,
            self.config.max_response_bytes,
            RuntimeKind::Hermes,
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

        let Ok(parsed) = serde_json::from_slice::<HermesCancelResponse>(&bytes) else {
            return Ok(RuntimeStopVerification::Unknown {
                reason: "malformed hermes cancel response".to_string(),
            });
        };

        let verification = evaluate_stop_verification(
            parsed.confirmed_stopped,
            parsed.verification.as_deref(),
            parsed.status.as_deref(),
            parsed.detail,
            "hermes cancel state unconfirmed",
        );
        if verification.is_confirmed_stopped() {
            self.release_host_if_owned(
                handle.host_id.as_ref(),
                &handle.execution_id,
                Some(&handle.idempotency_key),
            )
            .await;
        }
        Ok(verification)
    }

    async fn reattach(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Hermes, handle.runtime_kind)?;
        let secrets = self.collect_secrets(&[]);
        let url = build_session_url(
            &self.base_url,
            &["v1", "sessions"],
            &handle.session_id,
            &["reattach"],
            RuntimeKind::Hermes,
        )?;
        let builder = self.apply_auth(self.client.post(url).json(&json!({
            "execution_id": handle.execution_id,
            "ticket_id": handle.ticket_id,
            "host_id": handle.host_id,
        })))?;

        let mut response = match builder.send().await {
            Ok(resp) => resp,
            Err(err) => {
                return Ok(RuntimeSessionStatus::Disconnected {
                    reason: redact_secrets(&err.to_string(), &secrets),
                });
            }
        };

        if !response.status().is_success() {
            let status = response.status().as_u16();
            let snippet = read_redacted_error_snippet(&mut response, &secrets).await;
            return Ok(RuntimeSessionStatus::Disconnected {
                reason: format!("hermes reattach HTTP {status}: {snippet}"),
            });
        }

        let bytes = read_bounded_http_body(
            &mut response,
            self.config.max_response_bytes,
            RuntimeKind::Hermes,
            &secrets,
        )
        .await?;
        let wire: HermesStatusWire =
            serde_json::from_slice(&bytes).map_err(|err| RuntimeError::Protocol {
                runtime: RuntimeKind::Hermes,
                message: format!("invalid hermes reattach payload: {err}"),
            })?;
        let status = parse_hermes_status(wire);

        if status.is_terminal() {
            self.release_host_if_owned(
                handle.host_id.as_ref(),
                &handle.execution_id,
                Some(&handle.idempotency_key),
            )
            .await;
        }
        Ok(status)
    }

    async fn release_reconciled_slot(
        &self,
        execution_id: &ExecutionId,
        _agent_id: &AgentId,
        host_id: Option<&HostId>,
    ) {
        let mut guard = self.state.lock().await;
        if let Some(host_id) = host_id {
            if guard
                .by_host
                .get(host_id)
                .is_some_and(|slot| &slot.execution_id == execution_id)
            {
                guard.by_host.remove(host_id);
            }
        } else {
            guard
                .by_host
                .retain(|_, slot| &slot.execution_id != execution_id);
        }
        guard
            .idempotency
            .retain(|_, handle| &handle.execution_id != execution_id);
    }

    async fn on_session_rehydrated(&self, handle: &RuntimeSessionHandle) {
        self.register_rehydrated_session(handle.clone()).await;
    }
}

#[derive(Deserialize)]
struct HermesLaunchResponse {
    session_id: String,
    #[serde(default)]
    deduplicated: bool,
    status: Option<HermesStatusWire>,
}

#[derive(Deserialize)]
struct HermesStatusWire {
    state: String,
    at: Option<DateTime<Utc>>,
    detail: Option<String>,
    checkpoint_id: Option<String>,
    summary: Option<String>,
    reason: Option<String>,
}

#[derive(Deserialize)]
struct HermesCheckpointResponse {
    ack: String,
    checkpoint_id: Option<String>,
    reason: Option<String>,
}

#[derive(Deserialize)]
struct HermesCancelResponse {
    verification: Option<String>,
    confirmed_stopped: Option<bool>,
    status: Option<String>,
    detail: Option<String>,
}

fn parse_hermes_status(wire: HermesStatusWire) -> RuntimeSessionStatus {
    match wire.state.as_str() {
        "running" => RuntimeSessionStatus::Running,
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
                .unwrap_or_else(|| "hermes profile execution failed".to_string()),
        },
        "cancelled" | "stopped" => RuntimeSessionStatus::Cancelled {
            reason: wire.reason.or(wire.detail),
        },
        "disconnected" => RuntimeSessionStatus::Disconnected {
            reason: wire
                .reason
                .or(wire.detail)
                .unwrap_or_else(|| "hermes gateway disconnected".to_string()),
        },
        other => RuntimeSessionStatus::Unknown {
            reason: wire
                .reason
                .or(wire.detail)
                .unwrap_or_else(|| format!("unrecognized hermes state `{other}`")),
        },
    }
}
