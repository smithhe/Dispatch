//! Shared types, redacted credentials, clock abstractions, and errors for runtime adapters
//! and the execution guardrail supervisor.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use dispatch_core::{
    AgentId, ExecutionId, HostId, OrgId, ProjectId, RuntimeKind, TerminalOutcome, TicketId,
};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq as _;
use thiserror::Error;
use zeroize::Zeroizing;

/// Redacted, zeroizing secret string wrapper used for runtime API keys, gateway tokens,
/// and short-lived MCP worker bearer tokens.
///
/// - Never emits secret material in [`fmt::Debug`].
/// - Intentionally omits [`fmt::Display`] and [`Serialize`] so secrets cannot leak into logs or JSON.
/// - Zeroizes backing heap memory on drop via [`Zeroizing`].
/// - Uses constant-time equality comparison.
#[derive(Clone)]
pub struct RuntimeSecret(Zeroizing<String>);

impl RuntimeSecret {
    /// Creates a new redacted secret wrapper, trimming surrounding whitespace.
    pub fn new(raw: impl Into<String>) -> Self {
        let input = Zeroizing::new(raw.into());
        Self(Zeroizing::new(input.trim().to_string()))
    }

    /// Exposes the raw secret string strictly for outbound authentication headers or process env.
    pub fn expose(&self) -> &str {
        self.0.as_str()
    }

    /// Returns `true` when the secret is empty.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Formats a `Bearer <token>` header value inside a [`Zeroizing`] buffer.
    pub fn bearer_header_value(&self) -> Zeroizing<String> {
        Zeroizing::new(format!("Bearer {}", self.0.as_str()))
    }

    /// Validates that the secret is non-empty and free of ASCII control characters.
    pub fn validate_header_safe(&self, field: &'static str) -> Result<(), RuntimeError> {
        let raw = self.expose();
        if raw.is_empty() {
            return Err(RuntimeError::InvalidConfig {
                field,
                reason: "secret must not be empty".to_string(),
            });
        }
        if raw.bytes().any(|b| b.is_ascii_control())
            || http::header::HeaderValue::from_str(&self.bearer_header_value()).is_err()
        {
            return Err(RuntimeError::InvalidConfig {
                field,
                reason: "secret contains invalid control or header characters".to_string(),
            });
        }
        Ok(())
    }
}

impl PartialEq for RuntimeSecret {
    fn eq(&self, other: &Self) -> bool {
        let a = self.0.as_bytes();
        let b = other.0.as_bytes();
        a.len() == b.len() && bool::from(a.ct_eq(b))
    }
}

impl Eq for RuntimeSecret {}

impl fmt::Debug for RuntimeSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Optional private MCP bridge configuration injected into a launched agent runtime session.
#[derive(Clone, PartialEq, Eq)]
pub struct McpBridgeConfig {
    /// Dispatch MCP server endpoint URL (HTTPS required for non-loopback hosts).
    pub endpoint_url: String,
    /// Short-lived worker bearer token scoped to this agent/run (redacted in `Debug`).
    pub worker_token: RuntimeSecret,
    /// Optional non-secret environment variables passed alongside the MCP bridge config.
    pub extra_env: BTreeMap<String, String>,
    /// True ONLY when `worker_token` is an ephemeral token strictly scoped to a single
    /// multi-agent comms room turn, permitting ACP providers to attach it under `PlanReadOnly`.
    pub comms_room_scoped: bool,
}

/// Environment variable keys forbidden in [`McpBridgeConfig::extra_env`] to prevent overriding
/// Dispatch bridge credentials or injecting dynamic-linker / shell / proxy variables.
const FORBIDDEN_EXTRA_ENV_KEYS: &[&str] = &[
    "DISPATCH_MCP_URL",
    "DISPATCH_MCP_BIN",
    "DISPATCH_SERVER_URL",
    "DISPATCH_WORKER_TOKEN",
    "DISPATCH_WORKER_TOKEN_FILE",
    "PATH",
    "LD_PRELOAD",
    "LD_LIBRARY_PATH",
    "DYLD_INSERT_LIBRARIES",
    "DYLD_LIBRARY_PATH",
    "IFS",
    "BASH_ENV",
    "ENV",
    "NODE_OPTIONS",
    "PYTHONPATH",
    "RUSTFLAGS",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
];

impl McpBridgeConfig {
    /// Builds an MCP bridge configuration with an endpoint URL and redacted worker token.
    pub fn new(endpoint_url: impl Into<String>, worker_token: RuntimeSecret) -> Self {
        Self {
            endpoint_url: endpoint_url.into(),
            worker_token,
            extra_env: BTreeMap::new(),
            comms_room_scoped: false,
        }
    }

    /// Marks this MCP bridge as carrying a server-enforced room-scoped comms turn token.
    pub fn with_comms_room_scoped(mut self, scoped: bool) -> Self {
        self.comms_room_scoped = scoped;
        self
    }

    /// Validates endpoint TLS policy, worker token header safety, and `extra_env` key/value
    /// safety (rejecting reserved Dispatch keys and process-injection variables).
    pub fn validate(&self) -> Result<(), RuntimeError> {
        super::validate_http_endpoint_url("mcp_bridge.endpoint_url", &self.endpoint_url)?;
        self.worker_token
            .validate_header_safe("mcp_bridge.worker_token")?;
        for (key, value) in &self.extra_env {
            let valid_key = !key.is_empty()
                && key.len() <= 128
                && key
                    .as_bytes()
                    .first()
                    .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
                && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
            if !valid_key {
                return Err(RuntimeError::InvalidRequest {
                    reason: format!("mcp_bridge.extra_env contains invalid key `{key}`"),
                });
            }
            if FORBIDDEN_EXTRA_ENV_KEYS
                .iter()
                .any(|forbidden| key.eq_ignore_ascii_case(forbidden))
            {
                return Err(RuntimeError::InvalidRequest {
                    reason: format!(
                        "mcp_bridge.extra_env cannot override reserved or privileged key `{key}`"
                    ),
                });
            }
            if value.bytes().any(|b| b.is_ascii_control()) {
                return Err(RuntimeError::InvalidRequest {
                    reason: format!(
                        "mcp_bridge.extra_env value for `{key}` contains control characters"
                    ),
                });
            }
        }
        Ok(())
    }

    /// Returns the environment variable pairs injected into worker processes or containers.
    ///
    /// Emits `extra_env` first and authoritative `DISPATCH_MCP_URL` / `DISPATCH_WORKER_TOKEN`
    /// last so bridge credentials can never be shadowed by extra entries.
    pub fn to_env_pairs(&self) -> Vec<(String, Zeroizing<String>)> {
        let mut pairs = Vec::with_capacity(self.extra_env.len() + 2);
        for (key, value) in &self.extra_env {
            pairs.push((key.clone(), Zeroizing::new(value.clone())));
        }
        pairs.push((
            "DISPATCH_MCP_URL".to_string(),
            Zeroizing::new(self.endpoint_url.clone()),
        ));
        pairs.push((
            "DISPATCH_WORKER_TOKEN".to_string(),
            Zeroizing::new(self.worker_token.expose().to_string()),
        ));
        pairs
    }
}

impl fmt::Debug for McpBridgeConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpBridgeConfig")
            .field("endpoint_url", &self.endpoint_url)
            .field("worker_token", &"[REDACTED]")
            .field("extra_env_keys", &self.extra_env.keys().collect::<Vec<_>>())
            .field("comms_room_scoped", &self.comms_room_scoped)
            .finish()
    }
}

/// Request passed to a [`super::RuntimeAdapter`] to launch a per-ticket isolated execution session.
#[derive(Clone, PartialEq, Eq)]
pub struct RuntimeLaunchRequest {
    /// Unique execution attempt identifier from Dispatch.
    pub execution_id: ExecutionId,
    /// Deterministic idempotency key protecting against duplicate delivery / retries.
    pub idempotency_key: String,
    /// Organization owning the ticket and agent.
    pub org_id: OrgId,
    /// Project owning the ticket.
    pub project_id: ProjectId,
    /// Ticket bound 1:1 to this runtime session.
    pub ticket_id: TicketId,
    /// Persistent agent assigned to execute this run.
    pub agent_id: AgentId,
    /// Optional execution host identifier (for agents pinned to a dedicated host).
    pub host_id: Option<HostId>,
    /// Target runtime adapter kind.
    pub runtime_kind: RuntimeKind,
    /// Optional runtime profile identifier.
    pub profile: Option<String>,
    /// Task prompt or instruction payload for the agent session.
    pub prompt: String,
    /// Optional working directory path on the execution host.
    pub working_directory: Option<String>,
    /// Optional repository identifier (`owner/repo`) for cloud or local git sessions.
    pub repository: Option<String>,
    /// Optional target git branch for the session.
    pub branch: Option<String>,
    /// Optional private MCP bridge configuration carrying a redacted worker bearer token.
    pub mcp_bridge: Option<McpBridgeConfig>,
    /// Optional non-secret adapter metadata tags.
    pub metadata: BTreeMap<String, String>,
}

impl RuntimeLaunchRequest {
    /// Builds a deterministic idempotency key bound to both execution and ticket identifiers.
    pub fn default_idempotency_key(execution_id: &ExecutionId, ticket_id: &TicketId) -> String {
        format!("exec:{execution_id}:ticket:{ticket_id}")
    }

    /// Creates a new launch request with a deterministic default `idempotency_key`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        execution_id: ExecutionId,
        org_id: OrgId,
        project_id: ProjectId,
        ticket_id: TicketId,
        agent_id: AgentId,
        host_id: Option<HostId>,
        runtime_kind: RuntimeKind,
        prompt: impl Into<String>,
    ) -> Self {
        let idempotency_key = Self::default_idempotency_key(&execution_id, &ticket_id);
        Self {
            execution_id,
            idempotency_key,
            org_id,
            project_id,
            ticket_id,
            agent_id,
            host_id,
            runtime_kind,
            profile: None,
            prompt: prompt.into(),
            working_directory: None,
            repository: None,
            branch: None,
            mcp_bridge: None,
            metadata: BTreeMap::new(),
        }
    }

    /// Attaches an optional private MCP bridge configuration.
    pub fn with_mcp_bridge(mut self, bridge: McpBridgeConfig) -> Self {
        self.mcp_bridge = Some(bridge);
        self
    }

    /// Attaches an optional runtime profile identifier.
    pub fn with_profile(mut self, profile: impl Into<String>) -> Self {
        self.profile = Some(profile.into());
        self
    }

    /// Validates request-level invariants (header-safe idempotency key, non-empty prompt, and
    /// MCP bridge URL/env safety).
    pub fn validate(&self) -> Result<(), RuntimeError> {
        if self.idempotency_key.trim().is_empty()
            || self.idempotency_key != self.idempotency_key.trim()
            || self.idempotency_key.len() > 256
            || self
                .idempotency_key
                .bytes()
                .any(|b| b.is_ascii_control() || !b.is_ascii_graphic())
            || http::header::HeaderValue::from_str(&self.idempotency_key).is_err()
        {
            return Err(RuntimeError::InvalidRequest {
                reason: "idempotency_key must be non-empty, <=256 printable ASCII HTTP-header-safe characters".to_string(),
            });
        }
        if self.prompt.trim().is_empty() {
            return Err(RuntimeError::InvalidRequest {
                reason: "prompt must not be empty".to_string(),
            });
        }
        if let Some(ref bridge) = self.mcp_bridge {
            bridge.validate()?;
        }
        Ok(())
    }

    /// Returns all raw secret slices carried on this request for outbound error redaction.
    pub(crate) fn secret_slices(&self) -> Vec<&str> {
        let mut secrets = Vec::new();
        if let Some(ref bridge) = self.mcp_bridge
            && !bridge.worker_token.is_empty()
        {
            secrets.push(bridge.worker_token.expose());
        }
        secrets
    }
}

impl fmt::Debug for RuntimeLaunchRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeLaunchRequest")
            .field("execution_id", &self.execution_id)
            .field("idempotency_key", &self.idempotency_key)
            .field("org_id", &self.org_id)
            .field("project_id", &self.project_id)
            .field("ticket_id", &self.ticket_id)
            .field("agent_id", &self.agent_id)
            .field("host_id", &self.host_id)
            .field("runtime_kind", &self.runtime_kind)
            .field("profile", &self.profile)
            .field("working_directory", &self.working_directory)
            .field("repository", &self.repository)
            .field("branch", &self.branch)
            .field("mcp_bridge", &self.mcp_bridge)
            .field("metadata", &self.metadata)
            .finish()
    }
}

/// Durable handle identifying a live or recently terminated session in a specific runtime.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeSessionHandle {
    pub session_id: String,
    pub execution_id: ExecutionId,
    pub ticket_id: TicketId,
    pub agent_id: AgentId,
    pub host_id: Option<HostId>,
    pub runtime_kind: RuntimeKind,
    pub idempotency_key: String,
    pub profile: Option<String>,
}

/// Receipt returned when a runtime adapter launches (or deduplicates) an execution session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeLaunchReceipt {
    pub handle: RuntimeSessionHandle,
    /// `true` when the launch matched an existing idempotency key and reattached rather than
    /// creating a duplicate session.
    pub deduplicated: bool,
    pub launched_at: DateTime<Utc>,
    pub initial_status: RuntimeSessionStatus,
}

/// Observed status of a runtime session reported by `poll_status` or `reattach`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum RuntimeSessionStatus {
    Running,
    Heartbeat {
        at: DateTime<Utc>,
        detail: Option<String>,
    },
    CheckpointReached {
        checkpoint_id: String,
        detail: Option<String>,
    },
    Succeeded {
        summary: Option<String>,
    },
    Failed {
        reason: String,
    },
    Cancelled {
        reason: Option<String>,
    },
    Disconnected {
        reason: String,
    },
    Unknown {
        reason: String,
    },
}

impl RuntimeSessionStatus {
    /// Returns `true` when this status represents a confirmed terminal runtime outcome.
    pub const fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Succeeded { .. } | Self::Failed { .. } | Self::Cancelled { .. }
        )
    }

    /// Maps a confirmed terminal runtime status to a [`TerminalOutcome`].
    pub const fn to_terminal_outcome(&self) -> Option<TerminalOutcome> {
        match self {
            Self::Succeeded { .. } => Some(TerminalOutcome::Completed),
            Self::Failed { .. } => Some(TerminalOutcome::Failed),
            Self::Cancelled { .. } => Some(TerminalOutcome::Cancelled),
            Self::Running
            | Self::Heartbeat { .. }
            | Self::CheckpointReached { .. }
            | Self::Disconnected { .. }
            | Self::Unknown { .. } => None,
        }
    }

    /// Returns `true` when this status proves active progress / liveness for stall tracking.
    pub const fn indicates_activity(&self) -> bool {
        matches!(
            self,
            Self::Heartbeat { .. } | Self::CheckpointReached { .. }
        )
    }
}

/// Acknowledgment returned when requesting a soft checkpoint / yield on an active session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "ack", rename_all = "snake_case")]
pub enum CheckpointAck {
    Accepted { checkpoint_id: String },
    Deferred { reason: String },
    Unsupported,
}

/// Honest verification result of a runtime cancellation request.
///
/// Dispatch ONLY transitions an execution to a terminal state and releases ownership locks when
/// [`Self::is_confirmed_stopped`] is `true` (`ConfirmedStopped` or `AlreadyTerminal`).
/// `StillRunning` and `Unknown` retain locks (`UnknownHold`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "verification", rename_all = "snake_case")]
pub enum RuntimeStopVerification {
    ConfirmedStopped {
        detail: Option<String>,
    },
    /// The runtime confirmed the execution had already terminated naturally (e.g., `Completed` or
    /// `Failed`) before cancellation took effect, preserving its natural terminal outcome.
    AlreadyTerminal {
        outcome: TerminalOutcome,
        detail: Option<String>,
    },
    StillRunning {
        detail: Option<String>,
    },
    Unknown {
        reason: String,
    },
}

impl RuntimeStopVerification {
    /// Returns `true` strictly when the runtime confirmed the execution has stopped (either
    /// cancelled or already naturally terminated).
    pub const fn is_confirmed_stopped(&self) -> bool {
        matches!(
            self,
            Self::ConfirmedStopped { .. } | Self::AlreadyTerminal { .. }
        )
    }

    /// Returns the confirmed [`TerminalOutcome`] when stopped (`Cancelled` for `ConfirmedStopped`,
    /// or the preserved natural outcome for `AlreadyTerminal`).
    pub const fn confirmed_terminal_outcome(&self) -> Option<TerminalOutcome> {
        match self {
            Self::ConfirmedStopped { .. } => Some(TerminalOutcome::Cancelled),
            Self::AlreadyTerminal { outcome, .. } => Some(*outcome),
            Self::StillRunning { .. } | Self::Unknown { .. } => None,
        }
    }
}

/// Errors produced by runtime adapters (guaranteed never to embed raw credentials or tokens).
#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("invalid runtime configuration for `{field}`: {reason}")]
    InvalidConfig { field: &'static str, reason: String },
    #[error("invalid runtime launch request: {reason}")]
    InvalidRequest { reason: String },
    #[error("runtime kind mismatch: adapter handles {expected:?}, got {actual:?}")]
    RuntimeMismatch {
        expected: RuntimeKind,
        actual: RuntimeKind,
    },
    #[error("no runtime adapter registered for {0:?}")]
    AdapterNotRegistered(RuntimeKind),
    #[error("agent {agent_id} already has an active run: {held_by}")]
    AgentOccupied {
        agent_id: AgentId,
        held_by: ExecutionId,
    },
    #[error("runtime session not found: {session_id}")]
    SessionNotFound { session_id: String },
    #[error("{runtime:?} transport error: {message}")]
    Transport {
        runtime: RuntimeKind,
        message: String,
    },
    #[error("{runtime:?} launch outcome is ambiguous (remote run may have started): {message}")]
    AmbiguousLaunch {
        runtime: RuntimeKind,
        message: String,
    },
    #[error("{runtime:?} protocol error: {message}")]
    Protocol {
        runtime: RuntimeKind,
        message: String,
    },
    #[error("{runtime:?} HTTP error (status {status}): {message}")]
    HttpStatus {
        runtime: RuntimeKind,
        status: u16,
        message: String,
    },
    #[error("{runtime:?} response exceeded maximum allowed size of {max_bytes} bytes")]
    ResponseTooLarge {
        runtime: RuntimeKind,
        max_bytes: usize,
    },
    #[error("{runtime:?} timed out during `{operation}`")]
    Timeout {
        runtime: RuntimeKind,
        operation: &'static str,
    },
}

/// Injectable clock trait used by the supervisor and adapters so guardrail timers can be driven
/// deterministically by either `tokio::time::pause()` or a manual test clock.
pub trait RuntimeClock: Send + Sync {
    /// Returns the current UTC timestamp according to this clock.
    fn now_utc(&self) -> DateTime<Utc>;
}

/// Production clock anchored to `tokio::time::Instant` so `tokio::time::pause()` +
/// `tokio::time::advance(...)` deterministically advances UTC timestamps in tests while tracking
/// wall-clock time in production.
#[derive(Debug, Clone)]
pub struct TokioClock {
    origin_utc: DateTime<Utc>,
    origin_instant: tokio::time::Instant,
}

impl TokioClock {
    /// Captures the current UTC and Tokio monotonic instant as the clock origin.
    pub fn new() -> Self {
        Self {
            origin_utc: Utc::now(),
            origin_instant: tokio::time::Instant::now(),
        }
    }

    /// Creates a Tokio-driven clock anchored to an explicit initial UTC timestamp.
    pub fn anchored_at(origin_utc: DateTime<Utc>) -> Self {
        Self {
            origin_utc,
            origin_instant: tokio::time::Instant::now(),
        }
    }
}

impl Default for TokioClock {
    fn default() -> Self {
        Self::new()
    }
}

impl RuntimeClock for TokioClock {
    fn now_utc(&self) -> DateTime<Utc> {
        let elapsed = tokio::time::Instant::now().saturating_duration_since(self.origin_instant);
        let delta =
            ChronoDuration::from_std(elapsed).unwrap_or_else(|_| ChronoDuration::seconds(0));
        self.origin_utc + delta
    }
}

/// Deterministic manual clock for unit and integration tests.
#[derive(Debug)]
pub struct ManualClock {
    now: Mutex<DateTime<Utc>>,
}

impl ManualClock {
    /// Constructs a manual clock starting at `initial`.
    pub fn new(initial: DateTime<Utc>) -> Self {
        Self {
            now: Mutex::new(initial),
        }
    }

    /// Advances the manual clock forward by `duration`.
    pub fn advance(&self, duration: Duration) {
        let delta =
            ChronoDuration::from_std(duration).unwrap_or_else(|_| ChronoDuration::seconds(0));
        let mut guard = self.now.lock().unwrap_or_else(|e| e.into_inner());
        *guard += delta;
    }

    /// Sets the manual clock to an explicit timestamp.
    pub fn set(&self, ts: DateTime<Utc>) {
        let mut guard = self.now.lock().unwrap_or_else(|e| e.into_inner());
        *guard = ts;
    }
}

impl RuntimeClock for ManualClock {
    fn now_utc(&self) -> DateTime<Utc> {
        *self.now.lock().unwrap_or_else(|e| e.into_inner())
    }
}
