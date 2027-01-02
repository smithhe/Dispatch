//! Configuration and validation for [`CodexAdapterConfig`].

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use super::super::types::{RuntimeError, RuntimeSecret};
use super::super::{
    DEFAULT_MAX_RESPONSE_BYTES, validate_max_response_bytes, validate_ws_endpoint_url,
};

/// Configuration for the Codex `app-server` WebSocket runtime adapter.
#[derive(Clone)]
pub struct CodexAdapterConfig {
    /// WebSocket URL for the Codex `app-server` endpoint (`wss://` enforced on non-loopback).
    pub ws_url: String,
    /// Optional bearer token sent on the WebSocket upgrade request (redacted in `Debug`).
    pub auth_token: Option<RuntimeSecret>,
    /// Timeout for establishing the WebSocket connection.
    pub connect_timeout: Duration,
    /// Per-RPC timeout for Codex WebSocket calls.
    pub request_timeout: Duration,
    /// Bounded grace window spent polling `thread/read` after async `turn/interrupt`.
    pub cancel_grace_period: Duration,
    /// Delay between `thread/read` polls during `cancel_grace_period`.
    pub cancel_poll_interval: Duration,
    /// Maximum allowed incoming WebSocket message / frame size in bytes.
    pub max_frame_bytes: usize,
    /// Trusted `dispatch-mcp` binary name or path injected into `thread/start`
    /// `config.mcp_servers.dispatch.command` when `mcp_bridge` is supplied.
    pub mcp_bin: String,
    /// When `true`, reject loopback and RFC1918/ULA private IP targets at WebSocket dial time
    /// (enforced for operator-configured `external_ws` providers unless local external WS is
    /// explicitly enabled by server policy).
    pub enforce_public_ws_ip: bool,
    /// Optional live refcounted map of loopback ports currently owned by Dispatch-managed local
    /// Codex supervisors, dynamically excluded when dialing `external_ws` endpoints.
    pub forbidden_loopback_ports: Option<Arc<StdMutex<HashMap<u16, usize>>>>,
    /// When `true`, the supervised Codex server runs with a Dispatch-managed isolated `HOME`
    /// directory (no inherited host login shell profiles), permitting single-level `-lc` wrapper
    /// inspection during room-scoped read-only command verification.
    pub isolated_home: bool,
}

impl CodexAdapterConfig {
    /// Creates a new configuration targeting `ws_url` with sensible timeouts and bounds.
    pub fn new(ws_url: impl Into<String>) -> Self {
        Self {
            ws_url: ws_url.into(),
            auth_token: None,
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(15),
            cancel_grace_period: Duration::from_secs(5),
            cancel_poll_interval: Duration::from_millis(100),
            max_frame_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            mcp_bin: "dispatch-mcp".to_string(),
            enforce_public_ws_ip: false,
            forbidden_loopback_ports: None,
            isolated_home: false,
        }
    }

    /// Attaches an optional bearer token for WebSocket upgrade authentication.
    pub fn with_auth_token(mut self, token: RuntimeSecret) -> Self {
        self.auth_token = Some(token);
        self
    }

    /// Overrides the `dispatch-mcp` binary name or path configured for stdio MCP bridging.
    pub fn with_mcp_bin(mut self, bin: impl Into<String>) -> Self {
        self.mcp_bin = bin.into();
        self
    }

    /// Configures whether loopback/private IPs are blocked when dialing `ws_url`.
    pub fn with_enforce_public_ws_ip(mut self, enforce: bool) -> Self {
        self.enforce_public_ws_ip = enforce;
        self
    }

    /// Attaches a live refcounted map of managed local Codex loopback ports to exclude when
    /// dialing `external_ws` endpoints.
    pub fn with_forbidden_loopback_ports(
        mut self,
        ports: Arc<StdMutex<HashMap<u16, usize>>>,
    ) -> Self {
        self.forbidden_loopback_ports = Some(ports);
        self
    }

    /// Marks whether the target Codex server runs inside a Dispatch-managed isolated `HOME`.
    pub fn with_isolated_home(mut self, isolated_home: bool) -> Self {
        self.isolated_home = isolated_home;
        self
    }

    /// Validates URL scheme security, timeouts, frame limits, and token safety.
    pub fn validate(&self) -> Result<(), RuntimeError> {
        validate_ws_endpoint_url("codex.ws_url", &self.ws_url)?;
        if let Some(ref token) = self.auth_token {
            token.validate_header_safe("codex.auth_token")?;
        }
        if self.connect_timeout.is_zero() {
            return Err(RuntimeError::InvalidConfig {
                field: "codex.connect_timeout",
                reason: "duration must be strictly greater than zero".to_string(),
            });
        }
        if self.request_timeout.is_zero() {
            return Err(RuntimeError::InvalidConfig {
                field: "codex.request_timeout",
                reason: "duration must be strictly greater than zero".to_string(),
            });
        }
        if self.cancel_poll_interval.is_zero() {
            return Err(RuntimeError::InvalidConfig {
                field: "codex.cancel_poll_interval",
                reason: "duration must be strictly greater than zero".to_string(),
            });
        }
        validate_max_response_bytes("codex.max_frame_bytes", self.max_frame_bytes)?;
        if self.mcp_bin.trim().is_empty() {
            return Err(RuntimeError::InvalidConfig {
                field: "codex.mcp_bin",
                reason: "mcp binary path must not be empty".to_string(),
            });
        }
        Ok(())
    }
}

impl fmt::Debug for CodexAdapterConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodexAdapterConfig")
            .field("ws_url", &self.ws_url)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("cancel_grace_period", &self.cancel_grace_period)
            .field("cancel_poll_interval", &self.cancel_poll_interval)
            .field("max_frame_bytes", &self.max_frame_bytes)
            .field("mcp_bin", &self.mcp_bin)
            .field("isolated_home", &self.isolated_home)
            .finish()
    }
}
