//! Codex `app-server` v2 WebSocket runtime adapter.
//!
//! Speaks the real `codex app-server` v2 JSON-RPC protocol over `tokio-tungstenite` (pure-Rust
//! `rustls`), enforcing `wss://` for all non-loopback hosts while allowing `ws://127.0.0.1` /
//! `localhost` / `[::1]` for local mock tests:
//! - Performs `initialize` request + `initialized` notification handshake on every WebSocket
//!   connection before dispatching RPCs.
//! - Launches isolated runs via `thread/start` (configuring Dispatch as a stdio `dispatch-mcp`
//!   server when `mcp_bridge` is supplied) followed by `turn/start`.
//! - Polls status via `thread/read` (`includeTurns: true`), emitting `Heartbeat` whenever turn
//!   items or server notifications advance while returning plain `Running` on idle polls so real
//!   stalls still trip the stall timeout.
//! - Reattaches via `thread/resume` (falling back to `thread/read` with `includeTurns: true` when
//!   turns are omitted) and verifies cancellation via `turn/interrupt` + bounded `thread/read`
//!   polling (checking already-terminal state on reject and failing closed to `Unknown`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use dispatch_core::{AgentId, ExecutionId, HostId, RuntimeKind, TerminalOutcome, TicketId};
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderValue};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, watch};
use tokio::time::{Instant, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};
use zeroize::Zeroizing;

use super::types::{
    CheckpointAck, RuntimeError, RuntimeLaunchReceipt, RuntimeLaunchRequest, RuntimeSecret,
    RuntimeSessionHandle, RuntimeSessionStatus, RuntimeStopVerification,
};
use super::{
    DEFAULT_MAX_RESPONSE_BYTES, RuntimeAdapter, ensure_runtime_kind, redact_secrets,
    validate_max_response_bytes, validate_session_id, validate_ws_endpoint_url,
};

type CodexWsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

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

#[derive(Debug, Clone, PartialEq, Eq)]
struct CodexProgressWatermark {
    turn_count: usize,
    latest_turn_id: Option<String>,
    latest_turn_items: usize,
}

impl CodexProgressWatermark {
    fn from_thread(thread: &CodexThreadWire) -> Self {
        let latest = thread.turns.last();
        Self {
            turn_count: thread.turns.len(),
            latest_turn_id: latest.map(|t| t.id.clone()),
            latest_turn_items: latest.map(|t| t.items.len()).unwrap_or(0),
        }
    }
}

/// Maximum number of retired (terminal) per-execution secret entries retained in memory for
/// standalone callers that do not invoke [`RuntimeAdapter::release_reconciled_slot`]. Active
/// entries remain pinned and are never evicted by this cap.
const MAX_RETAINED_SESSION_SECRETS: usize = 1024;

#[derive(Default)]
struct SessionSecretCache {
    /// Active (non-terminal) secrets grouped by `session_id -> execution_id`. Pinned and never
    /// evicted by `MAX_RETAINED_SESSION_SECRETS`.
    active_by_session: HashMap<String, HashMap<ExecutionId, Vec<Zeroizing<String>>>>,
    /// Retired (terminal) secrets grouped by `session_id -> execution_id`, bounded in strict
    /// per-entry FIFO order by `retired_order`.
    retired_by_session: HashMap<String, HashMap<ExecutionId, Vec<Zeroizing<String>>>>,
    /// Per-`(execution_id, session_id)` FIFO queue matching every entry in `retired_by_session`
    /// 1:1 so shared `session_id`s preserve exact retirement recency and stay strictly bounded.
    retired_order: VecDeque<(ExecutionId, String)>,
    /// Tracks all `session_id`s currently holding secrets for each `ExecutionId` (including
    /// distinct threads created by concurrent duplicate launches).
    exec_sessions: HashMap<ExecutionId, HashSet<String>>,
}

impl SessionSecretCache {
    fn evict_retired_if_needed(&mut self) {
        while self.retired_order.len() > MAX_RETAINED_SESSION_SECRETS {
            let Some((old_eid, old_sid)) = self.retired_order.pop_front() else {
                break;
            };
            if let Some(exec_map) = self.retired_by_session.get_mut(&old_sid) {
                exec_map.remove(&old_eid);
                if exec_map.is_empty() {
                    self.retired_by_session.remove(&old_sid);
                }
            }
            if let Some(sids) = self.exec_sessions.get_mut(&old_eid) {
                sids.remove(&old_sid);
                if sids.is_empty() {
                    self.exec_sessions.remove(&old_eid);
                }
            }
        }
    }

    fn remove_pair(&mut self, execution_id: &ExecutionId, session_id: &str) {
        if let Some(exec_map) = self.active_by_session.get_mut(session_id) {
            exec_map.remove(execution_id);
            if exec_map.is_empty() {
                self.active_by_session.remove(session_id);
            }
        }
        if let Some(exec_map) = self.retired_by_session.get_mut(session_id)
            && exec_map.remove(execution_id).is_some()
        {
            if exec_map.is_empty() {
                self.retired_by_session.remove(session_id);
            }
            self.retired_order
                .retain(|(eid, sid)| !(eid == execution_id && sid == session_id));
        }
        if let Some(sids) = self.exec_sessions.get_mut(execution_id) {
            sids.remove(session_id);
            if sids.is_empty() {
                self.exec_sessions.remove(execution_id);
            }
        }
    }

    fn insert(
        &mut self,
        execution_id: ExecutionId,
        session_id: String,
        secrets: Vec<Zeroizing<String>>,
        is_terminal: bool,
    ) {
        if secrets.is_empty() {
            return;
        }
        // Replace only the exact `(execution_id, session_id)` entry so concurrent launches that
        // created distinct threads under the same `execution_id` never clobber one another.
        self.remove_pair(&execution_id, &session_id);

        self.exec_sessions
            .entry(execution_id.clone())
            .or_default()
            .insert(session_id.clone());
        if is_terminal {
            self.retired_by_session
                .entry(session_id.clone())
                .or_default()
                .insert(execution_id.clone(), secrets);
            self.retired_order.push_back((execution_id, session_id));
            self.evict_retired_if_needed();
        } else {
            self.active_by_session
                .entry(session_id)
                .or_default()
                .insert(execution_id, secrets);
        }
    }

    /// Moves `(execution_id, session_id)` from pinned `active_by_session` storage into bounded
    /// `retired_by_session` storage once that session is observed terminal.
    fn retire(&mut self, execution_id: &ExecutionId, session_id: &str) {
        let moved = if let Some(exec_map) = self.active_by_session.get_mut(session_id) {
            let entry = exec_map.remove(execution_id);
            if exec_map.is_empty() {
                self.active_by_session.remove(session_id);
            }
            entry
        } else {
            None
        };
        if let Some(secrets) = moved {
            self.retired_by_session
                .entry(session_id.to_string())
                .or_default()
                .insert(execution_id.clone(), secrets);
            self.retired_order
                .push_back((execution_id.clone(), session_id.to_string()));
            self.evict_retired_if_needed();
        }
    }

    fn get(&self, session_id: &str) -> Vec<Zeroizing<String>> {
        let mut out = Vec::new();
        if let Some(exec_map) = self.active_by_session.get(session_id) {
            for secrets in exec_map.values() {
                out.extend(secrets.iter().cloned());
            }
        }
        if let Some(exec_map) = self.retired_by_session.get(session_id) {
            for secrets in exec_map.values() {
                out.extend(secrets.iter().cloned());
            }
        }
        out
    }

    fn has_active_session(&self, session_id: &str) -> bool {
        self.active_by_session.contains_key(session_id)
    }

    /// Removes all secret entries owned by `execution_id` and returns every `session_id` that was
    /// touched so callers can clear inactive thread caches atomically.
    fn remove_by_execution(&mut self, execution_id: &ExecutionId) -> Vec<String> {
        let Some(sids) = self.exec_sessions.remove(execution_id) else {
            return Vec::new();
        };
        let mut touched = Vec::with_capacity(sids.len());
        for sid in sids {
            if let Some(exec_map) = self.active_by_session.get_mut(&sid) {
                exec_map.remove(execution_id);
                if exec_map.is_empty() {
                    self.active_by_session.remove(&sid);
                }
            }
            if let Some(exec_map) = self.retired_by_session.get_mut(&sid)
                && exec_map.remove(execution_id).is_some()
            {
                if exec_map.is_empty() {
                    self.retired_by_session.remove(&sid);
                }
                self.retired_order
                    .retain(|(eid, s)| !(eid == execution_id && s == &sid));
            }
            touched.push(sid);
        }
        touched
    }
}

#[derive(Debug, Clone)]
enum CodexLaunchErrorSnapshot {
    InvalidConfig {
        field: &'static str,
        reason: String,
    },
    InvalidRequest {
        reason: String,
    },
    RuntimeMismatch {
        expected: RuntimeKind,
        actual: RuntimeKind,
    },
    AdapterNotRegistered(RuntimeKind),
    AgentOccupied {
        agent_id: AgentId,
        held_by: ExecutionId,
    },
    SessionNotFound {
        session_id: String,
    },
    Transport {
        runtime: RuntimeKind,
        message: String,
    },
    AmbiguousLaunch {
        runtime: RuntimeKind,
        message: String,
    },
    Protocol {
        runtime: RuntimeKind,
        message: String,
    },
    HttpStatus {
        runtime: RuntimeKind,
        status: u16,
        message: String,
    },
    ResponseTooLarge {
        runtime: RuntimeKind,
        max_bytes: usize,
    },
    Timeout {
        runtime: RuntimeKind,
        operation: &'static str,
    },
}

impl CodexLaunchErrorSnapshot {
    fn from_error(err: &RuntimeError) -> Self {
        match err {
            RuntimeError::InvalidConfig { field, reason } => Self::InvalidConfig {
                field,
                reason: reason.clone(),
            },
            RuntimeError::InvalidRequest { reason } => Self::InvalidRequest {
                reason: reason.clone(),
            },
            RuntimeError::RuntimeMismatch { expected, actual } => Self::RuntimeMismatch {
                expected: *expected,
                actual: *actual,
            },
            RuntimeError::AdapterNotRegistered(kind) => Self::AdapterNotRegistered(*kind),
            RuntimeError::AgentOccupied { agent_id, held_by } => Self::AgentOccupied {
                agent_id: agent_id.clone(),
                held_by: held_by.clone(),
            },
            RuntimeError::SessionNotFound { session_id } => Self::SessionNotFound {
                session_id: session_id.clone(),
            },
            RuntimeError::Transport { runtime, message } => Self::Transport {
                runtime: *runtime,
                message: message.clone(),
            },
            RuntimeError::AmbiguousLaunch { runtime, message } => Self::AmbiguousLaunch {
                runtime: *runtime,
                message: message.clone(),
            },
            RuntimeError::Protocol { runtime, message } => Self::Protocol {
                runtime: *runtime,
                message: message.clone(),
            },
            RuntimeError::HttpStatus {
                runtime,
                status,
                message,
            } => Self::HttpStatus {
                runtime: *runtime,
                status: *status,
                message: message.clone(),
            },
            RuntimeError::ResponseTooLarge { runtime, max_bytes } => Self::ResponseTooLarge {
                runtime: *runtime,
                max_bytes: *max_bytes,
            },
            RuntimeError::Timeout { runtime, operation } => Self::Timeout {
                runtime: *runtime,
                operation,
            },
        }
    }

    fn into_error(self) -> RuntimeError {
        match self {
            Self::InvalidConfig { field, reason } => RuntimeError::InvalidConfig { field, reason },
            Self::InvalidRequest { reason } => RuntimeError::InvalidRequest { reason },
            Self::RuntimeMismatch { expected, actual } => {
                RuntimeError::RuntimeMismatch { expected, actual }
            }
            Self::AdapterNotRegistered(kind) => RuntimeError::AdapterNotRegistered(kind),
            Self::AgentOccupied { agent_id, held_by } => {
                RuntimeError::AgentOccupied { agent_id, held_by }
            }
            Self::SessionNotFound { session_id } => RuntimeError::SessionNotFound { session_id },
            Self::Transport { runtime, message } => RuntimeError::Transport { runtime, message },
            Self::AmbiguousLaunch { runtime, message } => {
                RuntimeError::AmbiguousLaunch { runtime, message }
            }
            Self::Protocol { runtime, message } => RuntimeError::Protocol { runtime, message },
            Self::HttpStatus {
                runtime,
                status,
                message,
            } => RuntimeError::HttpStatus {
                runtime,
                status,
                message,
            },
            Self::ResponseTooLarge { runtime, max_bytes } => {
                RuntimeError::ResponseTooLarge { runtime, max_bytes }
            }
            Self::Timeout { runtime, operation } => RuntimeError::Timeout { runtime, operation },
        }
    }
}

#[derive(Debug, Clone)]
enum InFlightCodexOutcome {
    Succeeded {
        handle: RuntimeSessionHandle,
        initial_status: RuntimeSessionStatus,
    },
    Failed(CodexLaunchErrorSnapshot),
    Cancelled,
}

struct InFlightCodexLaunch {
    token: u64,
    execution_id: ExecutionId,
    ticket_id: TicketId,
    agent_id: AgentId,
    tx: Arc<watch::Sender<Option<InFlightCodexOutcome>>>,
}

#[derive(Debug, Clone)]
struct AmbiguousCodexLaunch {
    execution_id: ExecutionId,
    ticket_id: TicketId,
    agent_id: AgentId,
    message: String,
}

/// RAII cleanup guard for an in-flight `CodexAdapter::launch` idempotency reservation so error,
/// panic, or future cancellation never leaves concurrent callers wedged or leaks the reservation.
///
/// Tracks `remote_send_attempted` across the `thread/start` / `turn/start` send boundary: if the
/// leader is dropped *before* the remote launch request is sent, the reservation is released and
/// waiters may cleanly take over; if dropped *after* send has started, the reservation transitions
/// to an ambiguous launch record and waiters receive [`RuntimeError::AmbiguousLaunch`] instead of
/// launching a duplicate remote thread.
struct CodexLaunchGuard {
    cache: Arc<StdMutex<CodexCacheState>>,
    execution_id: ExecutionId,
    ticket_id: TicketId,
    agent_id: AgentId,
    idempotency_key: String,
    token: u64,
    outcome_tx: Option<Arc<watch::Sender<Option<InFlightCodexOutcome>>>>,
    remote_send_attempted: Arc<AtomicBool>,
    armed: bool,
}

impl CodexLaunchGuard {
    fn finish_error(&mut self, err: &RuntimeError) {
        self.armed = false;
        {
            let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if cache
                .in_flight_launches
                .get(&self.idempotency_key)
                .is_some_and(|entry| entry.token == self.token)
            {
                cache.in_flight_launches.remove(&self.idempotency_key);
            }
            if let RuntimeError::AmbiguousLaunch { message, .. } = err {
                cache.ambiguous_launches.insert(
                    self.idempotency_key.clone(),
                    AmbiguousCodexLaunch {
                        execution_id: self.execution_id.clone(),
                        ticket_id: self.ticket_id.clone(),
                        agent_id: self.agent_id.clone(),
                        message: message.clone(),
                    },
                );
            }
        }
        if let Some(tx) = self.outcome_tx.take() {
            let _ = tx.send(Some(InFlightCodexOutcome::Failed(
                CodexLaunchErrorSnapshot::from_error(err),
            )));
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_success(
        &mut self,
        execution_id: ExecutionId,
        thread_id: String,
        turn_id: String,
        latest_turn_items: usize,
        owned_session_secrets: Vec<Zeroizing<String>>,
        handle: RuntimeSessionHandle,
        initial_status: RuntimeSessionStatus,
    ) {
        self.armed = false;
        {
            let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if cache
                .in_flight_launches
                .get(&self.idempotency_key)
                .is_some_and(|entry| entry.token == self.token)
            {
                cache.in_flight_launches.remove(&self.idempotency_key);
            }
            cache.ambiguous_launches.remove(&self.idempotency_key);
            if !owned_session_secrets.is_empty() {
                cache.session_secrets.insert(
                    execution_id,
                    thread_id.clone(),
                    owned_session_secrets,
                    initial_status.is_terminal(),
                );
            }
            if !initial_status.is_terminal() {
                cache
                    .active_turns
                    .insert(thread_id.clone(), turn_id.clone());
                cache.progress_watermarks.insert(
                    thread_id,
                    CodexProgressWatermark {
                        turn_count: 1,
                        latest_turn_id: Some(turn_id),
                        latest_turn_items,
                    },
                );
                cache
                    .idempotency
                    .insert(self.idempotency_key.clone(), handle.clone());
            }
        }
        if let Some(tx) = self.outcome_tx.take() {
            let _ = tx.send(Some(InFlightCodexOutcome::Succeeded {
                handle,
                initial_status,
            }));
        }
    }
}

impl Drop for CodexLaunchGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let sent_remote = self.remote_send_attempted.load(Ordering::SeqCst);
        let ambiguous_msg = if sent_remote {
            Some(
                "codex launch cancelled after remote launch request was sent; remote execution state is ambiguous"
                    .to_string(),
            )
        } else {
            None
        };
        {
            let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if cache
                .in_flight_launches
                .get(&self.idempotency_key)
                .is_some_and(|entry| entry.token == self.token)
            {
                cache.in_flight_launches.remove(&self.idempotency_key);
            }
            if let Some(ref msg) = ambiguous_msg {
                cache.ambiguous_launches.insert(
                    self.idempotency_key.clone(),
                    AmbiguousCodexLaunch {
                        execution_id: self.execution_id.clone(),
                        ticket_id: self.ticket_id.clone(),
                        agent_id: self.agent_id.clone(),
                        message: msg.clone(),
                    },
                );
            }
        }
        if let Some(tx) = self.outcome_tx.take() {
            let outcome = match ambiguous_msg {
                Some(message) => {
                    let err = RuntimeError::AmbiguousLaunch {
                        runtime: RuntimeKind::Codex,
                        message,
                    };
                    InFlightCodexOutcome::Failed(CodexLaunchErrorSnapshot::from_error(&err))
                }
                None => InFlightCodexOutcome::Cancelled,
            };
            let _ = tx.send(Some(outcome));
        }
    }
}

/// Consolidated non-I/O in-memory cache state for [`CodexAdapter`], guarded by a single mutex so
/// reference-count checks and cache updates across `launch`, `on_session_rehydrated`,
/// `clear_thread_caches`, and `release_reconciled_slot` are strictly atomic.
#[derive(Default)]
struct CodexCacheState {
    idempotency: HashMap<String, RuntimeSessionHandle>,
    in_flight_launches: HashMap<String, InFlightCodexLaunch>,
    ambiguous_launches: HashMap<String, AmbiguousCodexLaunch>,
    next_launch_token: u64,
    active_turns: HashMap<String, String>,
    progress_watermarks: HashMap<String, CodexProgressWatermark>,
    notified_threads: HashSet<String>,
    session_secrets: SessionSecretCache,
}

impl CodexCacheState {
    fn is_session_actively_tracked(&self, session_id: &str) -> bool {
        self.idempotency
            .values()
            .any(|h| h.session_id == session_id)
            || self.session_secrets.has_active_session(session_id)
    }

    fn clear_thread_caches(&mut self, handle: &RuntimeSessionHandle) {
        if self
            .idempotency
            .get(&handle.idempotency_key)
            .is_some_and(|existing| {
                existing.execution_id == handle.execution_id
                    && existing.session_id == handle.session_id
            })
        {
            self.idempotency.remove(&handle.idempotency_key);
        }
        self.session_secrets
            .retire(&handle.execution_id, &handle.session_id);
        if !self.is_session_actively_tracked(&handle.session_id) {
            self.active_turns.remove(&handle.session_id);
            self.progress_watermarks.remove(&handle.session_id);
            self.notified_threads.remove(&handle.session_id);
        }
    }

    fn release_reconciled_slot(&mut self, execution_id: &ExecutionId) {
        let mut touched_sessions = HashSet::new();
        self.idempotency.retain(|_, handle| {
            let keep = &handle.execution_id != execution_id;
            if !keep {
                touched_sessions.insert(handle.session_id.clone());
            }
            keep
        });
        self.ambiguous_launches
            .retain(|_, entry| &entry.execution_id != execution_id);
        for sid in self.session_secrets.remove_by_execution(execution_id) {
            touched_sessions.insert(sid);
        }
        for sid in touched_sessions {
            if !self.is_session_actively_tracked(&sid) {
                self.active_turns.remove(&sid);
                self.progress_watermarks.remove(&sid);
                self.notified_threads.remove(&sid);
            }
        }
    }
}

/// Codex `app-server` runtime adapter communicating over JSON-RPC WebSocket frames.
pub struct CodexAdapter {
    config: CodexAdapterConfig,
    connection: Mutex<Option<CodexWsStream>>,
    cache: Arc<StdMutex<CodexCacheState>>,
    next_rpc_id: AtomicU64,
}

impl fmt::Debug for CodexAdapter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodexAdapter")
            .field("config", &self.config)
            .finish()
    }
}

enum RpcCallError {
    PreSend(RuntimeError),
    ServerRejected(RuntimeError),
    PostSendAmbiguous(RuntimeError),
}

impl RpcCallError {
    fn into_runtime_error(self) -> RuntimeError {
        match self {
            Self::PreSend(e) | Self::ServerRejected(e) | Self::PostSendAmbiguous(e) => e,
        }
    }
}

impl CodexAdapter {
    /// Validates `config` and constructs a new [`CodexAdapter`].
    pub fn new(config: CodexAdapterConfig) -> Result<Self, RuntimeError> {
        config.validate()?;
        Ok(Self {
            config,
            connection: Mutex::new(None),
            cache: Arc::new(StdMutex::new(CodexCacheState::default())),
            next_rpc_id: AtomicU64::new(1),
        })
    }

    fn session_extra_secrets(&self, session_id: &str) -> Vec<Zeroizing<String>> {
        self.cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .session_secrets
            .get(session_id)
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

    async fn record_server_notification(&self, parsed: &Value) {
        // Only treat server-pushed notifications (not server-initiated requests with an `id`)
        // that explicitly target a tracked thread as thread activity hints. Unscoped or unknown
        // thread notifications are ignored so unrelated traffic can never mask a stalled thread or
        // grow `notified_threads` unboundedly.
        if parsed.get("id").is_some_and(|v| !v.is_null()) {
            return;
        }
        let Some(tid) = parsed
            .pointer("/params/threadId")
            .or_else(|| parsed.pointer("/params/thread/id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return;
        };
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let is_tracked = cache.active_turns.contains_key(tid)
            || cache.progress_watermarks.contains_key(tid)
            || cache.is_session_actively_tracked(tid);
        if is_tracked {
            cache.notified_threads.insert(tid.to_string());
        }
    }

    #[cfg(test)]
    fn in_flight_waiter_count(&self, idempotency_key: &str) -> usize {
        self.cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .in_flight_launches
            .get(idempotency_key)
            .map(|entry| entry.tx.receiver_count())
            .unwrap_or(0)
    }

    /// Sends a single JSON-RPC request frame on `stream` and reads until the matching `rpc_id`
    /// response arrives, skipping interleaved server notifications (recording activity hints) and
    /// server-initiated requests.
    async fn send_rpc_on_stream(
        &self,
        stream: &mut CodexWsStream,
        method: &'static str,
        params: Value,
        secrets: &[&str],
        on_send_attempt: Option<&AtomicBool>,
    ) -> Result<Value, RpcCallError> {
        let rpc_id = self.next_rpc_id.fetch_add(1, Ordering::Relaxed);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": rpc_id,
            "method": method,
            "params": params,
        });
        let encoded = serde_json::to_string(&payload).map_err(|err| {
            RpcCallError::PreSend(RuntimeError::Protocol {
                runtime: RuntimeKind::Codex,
                message: redact_secrets(&err.to_string(), secrets),
            })
        })?;

        if let Some(flag) = on_send_attempt {
            flag.store(true, Ordering::SeqCst);
        }
        let send_res = timeout(
            self.config.request_timeout,
            stream.send(Message::Text(encoded.into())),
        )
        .await;
        match send_res {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                // `on_send_attempt` was already recorded and `stream.send` may fail during flush
                // after bytes were already handed to the kernel socket or received by the peer;
                // treat send errors as post-send ambiguous (matching `CodexLaunchGuard::drop`).
                return Err(RpcCallError::PostSendAmbiguous(RuntimeError::Transport {
                    runtime: RuntimeKind::Codex,
                    message: redact_secrets(&err.to_string(), secrets),
                }));
            }
            Err(_) => {
                // A send timeout may occur after bytes were already handed to the kernel socket.
                return Err(RpcCallError::PostSendAmbiguous(RuntimeError::Timeout {
                    runtime: RuntimeKind::Codex,
                    operation: method,
                }));
            }
        }

        let read_result = timeout(self.config.request_timeout, async {
            while let Some(frame) = stream.next().await {
                let msg = frame.map_err(|err| {
                    RpcCallError::PostSendAmbiguous(RuntimeError::Transport {
                        runtime: RuntimeKind::Codex,
                        message: redact_secrets(&err.to_string(), secrets),
                    })
                })?;
                match msg {
                    Message::Text(text) => {
                        let parsed: Value = serde_json::from_str(text.as_str()).map_err(|err| {
                            RpcCallError::PostSendAmbiguous(RuntimeError::Protocol {
                                runtime: RuntimeKind::Codex,
                                message: redact_secrets(&err.to_string(), secrets),
                            })
                        })?;
                        if parsed.get("method").is_some() {
                            // Unsolicited notification or server-initiated request (even if its
                            // numeric `id` collides with our client `rpc_id` sequence).
                            self.record_server_notification(&parsed).await;
                            continue;
                        }
                        if parsed.get("id").and_then(Value::as_u64) != Some(rpc_id) {
                            continue;
                        }
                        if let Some(err_val) = parsed.get("error").filter(|v| !v.is_null()) {
                            let msg = if let Ok(rpc_err) =
                                serde_json::from_value::<RpcErrorBody>(err_val.clone())
                            {
                                format!("rpc error {}: {}", rpc_err.code, rpc_err.message)
                            } else {
                                format!("rpc error: {err_val}")
                            };
                            return Err(RpcCallError::ServerRejected(RuntimeError::Protocol {
                                runtime: RuntimeKind::Codex,
                                message: redact_secrets(&msg, secrets),
                            }));
                        }
                        if let Some(result) = parsed.get("result") {
                            return Ok(result.clone());
                        }
                        return Err(RpcCallError::PostSendAmbiguous(RuntimeError::Protocol {
                            runtime: RuntimeKind::Codex,
                            message: "JSON-RPC response missing both result and error fields"
                                .to_string(),
                        }));
                    }
                    Message::Ping(data) => {
                        let _ = stream.send(Message::Pong(data)).await;
                    }
                    Message::Pong(_) => {}
                    Message::Close(frame) => {
                        let reason = frame
                            .map(|f| f.reason.to_string())
                            .unwrap_or_else(|| "peer closed websocket".to_string());
                        return Err(RpcCallError::PostSendAmbiguous(RuntimeError::Transport {
                            runtime: RuntimeKind::Codex,
                            message: redact_secrets(&reason, secrets),
                        }));
                    }
                    Message::Binary(_) | Message::Frame(_) => {}
                }
            }
            Err(RpcCallError::PostSendAmbiguous(RuntimeError::Transport {
                runtime: RuntimeKind::Codex,
                message: "websocket stream ended before RPC response".to_string(),
            }))
        })
        .await;

        match read_result {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(err)) => Err(err),
            Err(_) => Err(RpcCallError::PostSendAmbiguous(RuntimeError::Timeout {
                runtime: RuntimeKind::Codex,
                operation: method,
            })),
        }
    }

    /// Opens a fresh WebSocket connection and completes the required `codex app-server` v2
    /// `initialize` request + `initialized` notification handshake.
    async fn connect_fresh(&self, extra_secrets: &[&str]) -> Result<CodexWsStream, RuntimeError> {
        let secrets = self.collect_secrets(extra_secrets);
        let mut request = self
            .config
            .ws_url
            .as_str()
            .into_client_request()
            .map_err(|err| RuntimeError::InvalidConfig {
                field: "codex.ws_url",
                reason: redact_secrets(&err.to_string(), &secrets),
            })?;

        if let Some(ref token) = self.config.auth_token {
            let mut header_val =
                HeaderValue::from_str(&token.bearer_header_value()).map_err(|_| {
                    RuntimeError::InvalidConfig {
                        field: "codex.auth_token",
                        reason: "invalid authorization header value".to_string(),
                    }
                })?;
            header_val.set_sensitive(true);
            request.headers_mut().insert(AUTHORIZATION, header_val);
        }

        let mut ws_config = WebSocketConfig::default();
        ws_config.max_message_size = Some(self.config.max_frame_bytes);
        ws_config.max_frame_size = Some(self.config.max_frame_bytes);

        let (mut stream, _resp) = timeout(
            self.config.connect_timeout,
            connect_async_with_config(request, Some(ws_config), false),
        )
        .await
        .map_err(|_| RuntimeError::Timeout {
            runtime: RuntimeKind::Codex,
            operation: "ws_connect",
        })?
        .map_err(|err| RuntimeError::Transport {
            runtime: RuntimeKind::Codex,
            message: redact_secrets(&err.to_string(), &secrets),
        })?;

        // Required Codex app-server v2 handshake: `initialize` request -> `initialized` notification.
        self.send_rpc_on_stream(
            &mut stream,
            "initialize",
            json!({
                "clientInfo": {
                    "name": "dispatch",
                    "version": env!("CARGO_PKG_VERSION"),
                }
            }),
            &secrets,
            None,
        )
        .await
        .map_err(RpcCallError::into_runtime_error)?;

        let initialized_notif = json!({
            "jsonrpc": "2.0",
            "method": "initialized",
        })
        .to_string();
        timeout(
            self.config.request_timeout,
            stream.send(Message::Text(initialized_notif.into())),
        )
        .await
        .map_err(|_| RuntimeError::Timeout {
            runtime: RuntimeKind::Codex,
            operation: "initialized",
        })?
        .map_err(|err| RuntimeError::Transport {
            runtime: RuntimeKind::Codex,
            message: redact_secrets(&err.to_string(), &secrets),
        })?;

        Ok(stream)
    }

    /// Executes a single JSON-RPC request on the cached (or freshly opened + handshaken)
    /// WebSocket connection.
    ///
    /// Distinguishes pre-send errors and explicit matched-`rpc_id` JSON-RPC rejections from
    /// post-send transport/timeout/framing errors so `launch` can fail closed with
    /// [`RuntimeError::AmbiguousLaunch`] whenever a remote thread or turn may have started.
    async fn rpc_call(
        &self,
        method: &'static str,
        params: Value,
        force_reconnect: bool,
        extra_secrets: &[&str],
    ) -> Result<Value, RpcCallError> {
        self.rpc_call_with_send_flag(method, params, force_reconnect, extra_secrets, None)
            .await
    }

    async fn rpc_call_with_send_flag(
        &self,
        method: &'static str,
        params: Value,
        force_reconnect: bool,
        extra_secrets: &[&str],
        on_send_attempt: Option<&AtomicBool>,
    ) -> Result<Value, RpcCallError> {
        let secrets = self.collect_secrets(extra_secrets);
        let mut guard = self.connection.lock().await;
        if force_reconnect {
            *guard = None;
        }
        // Take ownership of the pooled stream across `send_rpc_on_stream` so if this future is
        // cancelled mid-RPC, the in-flight socket is dropped cleanly rather than left pooled with
        // unread or half-written frames.
        let mut stream = match guard.take() {
            Some(existing) => existing,
            None => self
                .connect_fresh(extra_secrets)
                .await
                .map_err(RpcCallError::PreSend)?,
        };

        let res = self
            .send_rpc_on_stream(&mut stream, method, params, &secrets, on_send_attempt)
            .await;
        match res {
            Ok(val) => {
                *guard = Some(stream);
                Ok(val)
            }
            Err(RpcCallError::ServerRejected(err)) => {
                *guard = Some(stream);
                Err(RpcCallError::ServerRejected(err))
            }
            Err(err) => Err(err),
        }
    }

    async fn read_thread_wire(
        &self,
        thread_id: &str,
        extra_secrets: &[&str],
    ) -> Result<CodexThreadWire, RuntimeError> {
        let val = self
            .rpc_call(
                "thread/read",
                json!({
                    "threadId": thread_id,
                    "includeTurns": true,
                }),
                false,
                extra_secrets,
            )
            .await
            .map_err(RpcCallError::into_runtime_error)?;
        let secrets = self.collect_secrets(extra_secrets);
        parse_thread_envelope(val, &secrets)
    }

    fn clear_thread_caches(&self, handle: &RuntimeSessionHandle) {
        self.cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear_thread_caches(handle);
    }

    fn update_turn_cache_and_map_status(
        &self,
        handle: &RuntimeSessionHandle,
        thread: &CodexThreadWire,
        detect_heartbeat: bool,
        extra_secrets: &[&str],
    ) -> RuntimeSessionStatus {
        let secrets = self.collect_secrets(extra_secrets);
        let mut status = map_codex_thread_status(thread, &secrets);
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(in_progress) = latest_in_progress_turn_id(&thread.turns) {
            cache
                .active_turns
                .insert(handle.session_id.clone(), in_progress);
        }
        if status.is_terminal() {
            cache.clear_thread_caches(handle);
            return status;
        }

        if detect_heartbeat && matches!(status, RuntimeSessionStatus::Running) {
            let new_wm = CodexProgressWatermark::from_thread(thread);
            let wm_advanced = cache
                .progress_watermarks
                .get(&handle.session_id)
                .is_some_and(|prev| prev != &new_wm);
            cache
                .progress_watermarks
                .insert(handle.session_id.clone(), new_wm.clone());
            let saw_notif = cache.notified_threads.remove(&handle.session_id);

            if wm_advanced || saw_notif {
                status = RuntimeSessionStatus::Heartbeat {
                    at: Utc::now(),
                    detail: Some(format!(
                        "codex turn progress (turns={}, items={})",
                        new_wm.turn_count, new_wm.latest_turn_items
                    )),
                };
            }
        }

        status
    }

    /// Forces the cached WebSocket stream closed (useful for testing disconnect/reconnect flows).
    pub async fn drop_connection(&self) {
        let mut guard = self.connection.lock().await;
        *guard = None;
    }
}

#[async_trait]
impl RuntimeAdapter for CodexAdapter {
    fn kind(&self) -> RuntimeKind {
        RuntimeKind::Codex
    }

    async fn launch(
        &self,
        req: RuntimeLaunchRequest,
    ) -> Result<RuntimeLaunchReceipt, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Codex, req.runtime_kind)?;
        req.validate()?;

        // Atomic check-and-reserve under `self.cache`: concurrent identical launches wait on the
        // in-flight leader and receive a deduplicated receipt instead of starting duplicate threads.
        let mut launch_guard = loop {
            let waiter_rx = {
                let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(existing) = cache.idempotency.get(&req.idempotency_key).cloned() {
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
                if let Some(ambiguous) = cache.ambiguous_launches.get(&req.idempotency_key) {
                    if ambiguous.execution_id != req.execution_id
                        || ambiguous.ticket_id != req.ticket_id
                        || ambiguous.agent_id != req.agent_id
                    {
                        return Err(RuntimeError::InvalidRequest {
                            reason:
                                "idempotency_key already bound to a different execution/ticket/agent"
                                    .to_string(),
                        });
                    }
                    return Err(RuntimeError::AmbiguousLaunch {
                        runtime: RuntimeKind::Codex,
                        message: ambiguous.message.clone(),
                    });
                }
                if let Some(in_flight) = cache.in_flight_launches.get(&req.idempotency_key) {
                    if in_flight.execution_id != req.execution_id
                        || in_flight.ticket_id != req.ticket_id
                        || in_flight.agent_id != req.agent_id
                    {
                        return Err(RuntimeError::InvalidRequest {
                            reason:
                                "idempotency_key already bound to a different execution/ticket/agent"
                                    .to_string(),
                        });
                    }
                    Some(in_flight.tx.subscribe())
                } else {
                    let token = cache.next_launch_token;
                    cache.next_launch_token = cache.next_launch_token.wrapping_add(1);
                    let (tx, _initial_rx) = watch::channel(None);
                    let tx = Arc::new(tx);
                    let remote_send_attempted = Arc::new(AtomicBool::new(false));
                    cache.in_flight_launches.insert(
                        req.idempotency_key.clone(),
                        InFlightCodexLaunch {
                            token,
                            execution_id: req.execution_id.clone(),
                            ticket_id: req.ticket_id.clone(),
                            agent_id: req.agent_id.clone(),
                            tx: Arc::clone(&tx),
                        },
                    );
                    break CodexLaunchGuard {
                        cache: Arc::clone(&self.cache),
                        execution_id: req.execution_id.clone(),
                        ticket_id: req.ticket_id.clone(),
                        agent_id: req.agent_id.clone(),
                        idempotency_key: req.idempotency_key.clone(),
                        token,
                        outcome_tx: Some(tx),
                        remote_send_attempted,
                        armed: true,
                    };
                }
            };

            let mut rx = waiter_rx.expect("waiter_rx present when loop did not break");
            let outcome = match rx.wait_for(|val| val.is_some()).await {
                Ok(val) => val.clone().expect("wait_for guarantees Some"),
                Err(_) => InFlightCodexOutcome::Cancelled,
            };
            match outcome {
                InFlightCodexOutcome::Succeeded {
                    handle,
                    initial_status,
                } => {
                    return Ok(RuntimeLaunchReceipt {
                        handle,
                        deduplicated: true,
                        launched_at: Utc::now(),
                        initial_status,
                    });
                }
                InFlightCodexOutcome::Failed(err_snapshot) => {
                    return Err(err_snapshot.into_error());
                }
                InFlightCodexOutcome::Cancelled => continue,
            }
        };

        let extra_secrets = req.secret_slices();

        // 1. Build valid `ThreadStartParams` without unknown top-level keys.
        let mut start_params = Map::new();
        start_params.insert("ephemeral".to_string(), Value::Bool(false));
        if let Some(ref cwd) = req.working_directory {
            start_params.insert("cwd".to_string(), Value::String(cwd.clone()));
        }
        if let Some(model) = req.metadata.get("model").filter(|v| !v.trim().is_empty()) {
            start_params.insert("model".to_string(), Value::String(model.clone()));
        }
        if let Some(policy) = req
            .metadata
            .get("approvalPolicy")
            .or_else(|| req.metadata.get("approval_policy"))
            .filter(|v| !v.trim().is_empty())
        {
            start_params.insert("approvalPolicy".to_string(), Value::String(policy.clone()));
        }
        if let Some(sandbox) = req.metadata.get("sandbox").filter(|v| !v.trim().is_empty()) {
            start_params.insert("sandbox".to_string(), Value::String(sandbox.clone()));
        }
        if let Some(ref bridge) = req.mcp_bridge {
            // Configure Dispatch as a stdio `dispatch-mcp` MCP server (since `dispatch-server`
            // exposes REST routes and MCP is served over stdio by `dispatch-mcp`), always using
            // the trusted adapter-configured `mcp_bin` path and stripping reserved keys.
            let mcp_bin = self.config.mcp_bin.trim();
            let mut env_map = Map::new();
            for (k, v) in &bridge.extra_env {
                if !k.eq_ignore_ascii_case("DISPATCH_MCP_BIN")
                    && !k.eq_ignore_ascii_case("DISPATCH_MCP_URL")
                    && !k.eq_ignore_ascii_case("DISPATCH_SERVER_URL")
                    && !k.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN")
                    && !k.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN_FILE")
                {
                    env_map.insert(k.clone(), Value::String(v.clone()));
                }
            }
            env_map.insert(
                "DISPATCH_SERVER_URL".to_string(),
                Value::String(bridge.endpoint_url.clone()),
            );
            env_map.insert(
                "DISPATCH_WORKER_TOKEN".to_string(),
                Value::String(bridge.worker_token.expose().to_string()),
            );
            start_params.insert(
                "config".to_string(),
                json!({
                    "mcp_servers": {
                        "dispatch": {
                            "command": mcp_bin,
                            "args": [],
                            "env": Value::Object(env_map),
                        }
                    }
                }),
            );
        }

        let remote_send_attempted = Arc::clone(&launch_guard.remote_send_attempted);
        let thread_result = match self
            .rpc_call_with_send_flag(
                "thread/start",
                Value::Object(start_params),
                false,
                &extra_secrets,
                Some(&remote_send_attempted),
            )
            .await
        {
            Ok(val) => val,
            Err(RpcCallError::PostSendAmbiguous(err)) => {
                let err = RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Codex,
                    message: err.to_string(),
                };
                launch_guard.finish_error(&err);
                return Err(err);
            }
            Err(err) => {
                let err = err.into_runtime_error();
                launch_guard.finish_error(&err);
                return Err(err);
            }
        };

        let secrets = self.collect_secrets(&extra_secrets);
        let parsed_thread: CodexThreadEnvelope = match serde_json::from_value(thread_result) {
            Ok(v) => v,
            Err(err) => {
                let err = RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Codex,
                    message: redact_secrets(
                        &format!("invalid thread/start response after acceptance: {err}"),
                        &secrets,
                    ),
                };
                launch_guard.finish_error(&err);
                return Err(err);
            }
        };

        let thread_id = parsed_thread.thread.id.trim().to_string();
        if thread_id.is_empty() {
            let err = RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: "thread/start response missing thread.id after acceptance".to_string(),
            };
            launch_guard.finish_error(&err);
            return Err(err);
        }
        if let Err(err) = validate_session_id(RuntimeKind::Codex, &thread_id) {
            let err = RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: format!("thread/start returned invalid thread.id: {err}"),
            };
            launch_guard.finish_error(&err);
            return Err(err);
        }

        // 2. Start the execution turn on the newly created thread (`TurnStartParams`).
        let turn_params = json!({
            "threadId": thread_id,
            "input": [
                {
                    "type": "text",
                    "text": req.prompt,
                }
            ]
        });
        let turn_result = match self
            .rpc_call_with_send_flag(
                "turn/start",
                turn_params,
                false,
                &extra_secrets,
                Some(&remote_send_attempted),
            )
            .await
        {
            Ok(val) => val,
            Err(RpcCallError::PostSendAmbiguous(err)) => {
                let err = RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Codex,
                    message: format!(
                        "turn/start ambiguous after thread/start ({thread_id}): {err}"
                    ),
                };
                launch_guard.finish_error(&err);
                return Err(err);
            }
            Err(err) => {
                let err = err.into_runtime_error();
                launch_guard.finish_error(&err);
                return Err(err);
            }
        };

        let parsed_turn: CodexTurnEnvelope = match serde_json::from_value(turn_result) {
            Ok(v) => v,
            Err(err) => {
                let err = RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Codex,
                    message: redact_secrets(
                        &format!("invalid turn/start response after acceptance: {err}"),
                        &secrets,
                    ),
                };
                launch_guard.finish_error(&err);
                return Err(err);
            }
        };
        let turn_id = parsed_turn.turn.id.trim().to_string();
        if turn_id.is_empty() {
            let err = RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: "turn/start response missing turn.id after acceptance".to_string(),
            };
            launch_guard.finish_error(&err);
            return Err(err);
        }

        let owned_session_secrets: Vec<Zeroizing<String>> = extra_secrets
            .iter()
            .filter(|s| !s.is_empty())
            .map(|s| Zeroizing::new((*s).to_string()))
            .collect();
        let initial_status = map_codex_turn_status(&parsed_turn.turn, &secrets);

        let handle = RuntimeSessionHandle {
            session_id: thread_id.clone(),
            execution_id: req.execution_id.clone(),
            ticket_id: req.ticket_id,
            agent_id: req.agent_id,
            host_id: req.host_id,
            runtime_kind: RuntimeKind::Codex,
            idempotency_key: req.idempotency_key,
            profile: req.profile,
        };

        launch_guard.finish_success(
            req.execution_id,
            thread_id,
            turn_id,
            parsed_turn.turn.items.len(),
            owned_session_secrets,
            handle.clone(),
            initial_status.clone(),
        );

        Ok(RuntimeLaunchReceipt {
            handle,
            deduplicated: false,
            launched_at: Utc::now(),
            initial_status,
        })
    }

    async fn poll_status(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Codex, handle.runtime_kind)?;
        validate_session_id(RuntimeKind::Codex, &handle.session_id)?;
        let owned_extra = self.session_extra_secrets(&handle.session_id);
        let extra_refs: Vec<&str> = owned_extra.iter().map(|s| s.as_str()).collect();

        match self.read_thread_wire(&handle.session_id, &extra_refs).await {
            Ok(thread) => {
                Ok(self.update_turn_cache_and_map_status(handle, &thread, true, &extra_refs))
            }
            Err(RuntimeError::Transport { message, .. }) => {
                Ok(RuntimeSessionStatus::Disconnected { reason: message })
            }
            Err(RuntimeError::Timeout { operation, .. }) => {
                Ok(RuntimeSessionStatus::Disconnected {
                    reason: format!("codex `{operation}` timed out"),
                })
            }
            Err(err) => Err(err),
        }
    }

    async fn request_checkpoint(
        &self,
        handle: &RuntimeSessionHandle,
        _reason: &str,
    ) -> Result<CheckpointAck, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Codex, handle.runtime_kind)?;
        validate_session_id(RuntimeKind::Codex, &handle.session_id)?;
        // `codex app-server` v2 does not define a checkpoint RPC; honestly report `Unsupported`
        // so `ExecutionSupervisor` still runs active-time accounting and budget/stop checks
        // without resetting the stall timer.
        Ok(CheckpointAck::Unsupported)
    }

    async fn cancel(
        &self,
        handle: &RuntimeSessionHandle,
        _reason: &str,
    ) -> Result<RuntimeStopVerification, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Codex, handle.runtime_kind)?;
        validate_session_id(RuntimeKind::Codex, &handle.session_id)?;
        let owned_extra = self.session_extra_secrets(&handle.session_id);
        let extra_refs: Vec<&str> = owned_extra.iter().map(|s| s.as_str()).collect();
        let secrets = self.collect_secrets(&extra_refs);

        // 1. Resolve `active_turn_id` from memory or hydrate from `thread/read` (e.g., after
        //    coordinator restart). If the thread is already terminal, report honestly.
        let cached_turn_id = self
            .cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .active_turns
            .get(&handle.session_id)
            .cloned();

        let turn_id = match cached_turn_id {
            Some(id) => id,
            None => {
                let thread = match self.read_thread_wire(&handle.session_id, &extra_refs).await {
                    Ok(t) => t,
                    Err(err) => {
                        return Ok(RuntimeStopVerification::Unknown {
                            reason: err.to_string(),
                        });
                    }
                };
                if let Some(terminal_ver) = verify_thread_already_stopped(&thread, &secrets) {
                    self.clear_thread_caches(handle);
                    return Ok(terminal_ver);
                }
                match latest_in_progress_turn_id(&thread.turns)
                    .or_else(|| thread.turns.last().map(|t| t.id.clone()))
                    .filter(|id| !id.trim().is_empty())
                {
                    Some(id) => id,
                    None => {
                        return Ok(RuntimeStopVerification::Unknown {
                            reason: "codex thread has no active turnId to interrupt".to_string(),
                        });
                    }
                }
            }
        };

        // 2. Send `turn/interrupt` for `(threadId, turnId)`. If the server rejects `turn/interrupt`
        //    (e.g., the turn finished naturally right before cancel arrived, or a newer turn started
        //    on the thread), inspect `thread/read` before failing closed so natural terminal
        //    outcomes are preserved and stale cached `turnId`s retry once with the live `turnId`.
        match self
            .rpc_call(
                "turn/interrupt",
                json!({
                    "threadId": handle.session_id,
                    "turnId": turn_id,
                }),
                false,
                &extra_refs,
            )
            .await
        {
            Ok(_) => {}
            Err(RpcCallError::ServerRejected(err)) => {
                if let Ok(thread) = self.read_thread_wire(&handle.session_id, &extra_refs).await {
                    if let Some(ver) = verify_thread_already_stopped(&thread, &secrets) {
                        self.clear_thread_caches(handle);
                        return Ok(ver);
                    }
                    if let Some(newer_turn_id) = latest_in_progress_turn_id(&thread.turns)
                        && newer_turn_id != turn_id
                    {
                        self.cache
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .active_turns
                            .insert(handle.session_id.clone(), newer_turn_id.clone());
                        match self
                            .rpc_call(
                                "turn/interrupt",
                                json!({
                                    "threadId": handle.session_id,
                                    "turnId": newer_turn_id,
                                }),
                                false,
                                &extra_refs,
                            )
                            .await
                        {
                            Ok(_) => {}
                            Err(RpcCallError::ServerRejected(retry_err)) => {
                                if let Ok(rechecked) =
                                    self.read_thread_wire(&handle.session_id, &extra_refs).await
                                    && let Some(ver) =
                                        verify_thread_already_stopped(&rechecked, &secrets)
                                {
                                    self.clear_thread_caches(handle);
                                    return Ok(ver);
                                }
                                return Ok(RuntimeStopVerification::Unknown {
                                    reason: retry_err.to_string(),
                                });
                            }
                            Err(retry_err) => {
                                return Ok(RuntimeStopVerification::Unknown {
                                    reason: retry_err.into_runtime_error().to_string(),
                                });
                            }
                        }
                    } else {
                        return Ok(RuntimeStopVerification::Unknown {
                            reason: err.to_string(),
                        });
                    }
                } else {
                    return Ok(RuntimeStopVerification::Unknown {
                        reason: err.to_string(),
                    });
                }
            }
            Err(err) => {
                return Ok(RuntimeStopVerification::Unknown {
                    reason: err.into_runtime_error().to_string(),
                });
            }
        }

        // 3. Verify async interrupt completion via bounded `thread/read` (`includeTurns: true`)
        //    polling. Only confirm stop when the thread is no longer active and the latest turn
        //    is terminal.
        let deadline = Instant::now() + self.config.cancel_grace_period;
        loop {
            let verified_thread = match self.read_thread_wire(&handle.session_id, &extra_refs).await
            {
                Ok(t) => t,
                Err(err) => {
                    return Ok(RuntimeStopVerification::Unknown {
                        reason: format!("failed verifying codex interrupt via thread/read: {err}"),
                    });
                }
            };

            if let Some(ver) = verify_thread_already_stopped(&verified_thread, &secrets) {
                self.clear_thread_caches(handle);
                return Ok(ver);
            }

            if let Some(in_prog) = latest_in_progress_turn_id(&verified_thread.turns) {
                self.cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .active_turns
                    .insert(handle.session_id.clone(), in_prog);
            }

            let now = Instant::now();
            if now >= deadline {
                return Ok(RuntimeStopVerification::Unknown {
                    reason: "codex turn still active after turn/interrupt grace period".to_string(),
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
        ensure_runtime_kind(RuntimeKind::Codex, handle.runtime_kind)?;
        validate_session_id(RuntimeKind::Codex, &handle.session_id)?;
        let owned_extra = self.session_extra_secrets(&handle.session_id);
        let extra_refs: Vec<&str> = owned_extra.iter().map(|s| s.as_str()).collect();
        let secrets = self.collect_secrets(&extra_refs);

        match self
            .rpc_call(
                "thread/resume",
                json!({ "threadId": handle.session_id }),
                true,
                &extra_refs,
            )
            .await
            .map_err(RpcCallError::into_runtime_error)
        {
            Ok(val) => {
                let mut thread = parse_thread_envelope(val, &secrets)?;
                // `thread/resume` does not take `includeTurns: true` and may omit turns on an
                // idle/finished thread; always follow up with `thread/read` (`includeTurns: true`)
                // whenever turns are absent and the thread is not actively running so terminal
                // outcomes are never misclassified.
                let status_type = thread.status.as_ref().map(|s| s.kind.as_str());
                if thread.turns.is_empty() && !matches!(status_type, Some("active" | "systemError"))
                {
                    match self.read_thread_wire(&handle.session_id, &extra_refs).await {
                        Ok(full_thread) => thread = full_thread,
                        Err(RuntimeError::Transport { message, .. }) => {
                            return Ok(RuntimeSessionStatus::Disconnected { reason: message });
                        }
                        Err(RuntimeError::Timeout { operation, .. }) => {
                            return Ok(RuntimeSessionStatus::Disconnected {
                                reason: format!("codex `{operation}` timed out during reattach"),
                            });
                        }
                        Err(err) => return Err(err),
                    }
                }
                Ok(self.update_turn_cache_and_map_status(handle, &thread, false, &extra_refs))
            }
            Err(RuntimeError::Transport { message, .. }) => {
                Ok(RuntimeSessionStatus::Disconnected { reason: message })
            }
            Err(RuntimeError::Timeout { operation, .. }) => {
                Ok(RuntimeSessionStatus::Disconnected {
                    reason: format!("codex `{operation}` timed out during reattach"),
                })
            }
            Err(err) => Err(err),
        }
    }

    async fn release_reconciled_slot(
        &self,
        execution_id: &ExecutionId,
        _agent_id: &AgentId,
        _host_id: Option<&HostId>,
    ) {
        self.cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .release_reconciled_slot(execution_id);
    }

    async fn on_session_rehydrated(&self, handle: &RuntimeSessionHandle) {
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.ambiguous_launches.remove(&handle.idempotency_key);
        cache
            .idempotency
            .insert(handle.idempotency_key.clone(), handle.clone());
    }
}

#[derive(Deserialize)]
struct RpcErrorBody {
    code: i64,
    message: String,
}

#[derive(Deserialize)]
struct CodexThreadEnvelope {
    thread: CodexThreadWire,
}

#[derive(Deserialize)]
struct CodexThreadWire {
    id: String,
    status: Option<CodexThreadStatusWire>,
    #[serde(default)]
    turns: Vec<CodexTurnWire>,
}

#[derive(Deserialize)]
struct CodexThreadStatusWire {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    error: Option<Value>,
}

#[derive(Deserialize)]
struct CodexTurnEnvelope {
    turn: CodexTurnWire,
}

#[derive(Deserialize)]
struct CodexTurnWire {
    id: String,
    status: String,
    #[serde(default)]
    items: Vec<Value>,
    #[serde(default)]
    error: Option<Value>,
}

fn parse_thread_envelope(val: Value, secrets: &[&str]) -> Result<CodexThreadWire, RuntimeError> {
    let env: CodexThreadEnvelope =
        serde_json::from_value(val).map_err(|err| RuntimeError::Protocol {
            runtime: RuntimeKind::Codex,
            message: redact_secrets(&format!("invalid codex thread payload: {err}"), secrets),
        })?;
    Ok(env.thread)
}

fn latest_in_progress_turn_id(turns: &[CodexTurnWire]) -> Option<String> {
    turns
        .iter()
        .rev()
        .find(|t| t.status == "inProgress")
        .map(|t| t.id.clone())
}

fn extract_error_text(err: &Option<Value>, fallback: &str, secrets: &[&str]) -> String {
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

fn map_codex_turn_status(turn: &CodexTurnWire, secrets: &[&str]) -> RuntimeSessionStatus {
    match turn.status.as_str() {
        "inProgress" => RuntimeSessionStatus::Running,
        "completed" => RuntimeSessionStatus::Succeeded { summary: None },
        "interrupted" => RuntimeSessionStatus::Cancelled {
            reason: Some("codex turn interrupted".to_string()),
        },
        "failed" => RuntimeSessionStatus::Failed {
            reason: extract_error_text(&turn.error, "codex turn failed", secrets),
        },
        other => RuntimeSessionStatus::Unknown {
            reason: format!(
                "unrecognized codex turn status `{}`",
                redact_secrets(other, secrets)
            ),
        },
    }
}

fn map_codex_thread_status(thread: &CodexThreadWire, secrets: &[&str]) -> RuntimeSessionStatus {
    let status_type = thread.status.as_ref().map(|s| s.kind.as_str());
    let latest_turn = thread.turns.last();

    // 1. Thread-level fatal errors take precedence over stale turn statuses.
    if status_type == Some("systemError") {
        let reason = thread
            .status
            .as_ref()
            .map(|s| extract_error_text(&s.error, "codex thread system error", secrets))
            .unwrap_or_else(|| "codex thread system error".to_string());
        return RuntimeSessionStatus::Failed { reason };
    }
    // 2. Active threads are running.
    if status_type == Some("active") {
        return RuntimeSessionStatus::Running;
    }
    // 3. Unloaded threads without a terminal latest turn report `Disconnected` so the supervisor
    //    triggers `reattach()` (`thread/resume`) instead of waiting out the stall timeout.
    if status_type == Some("notLoaded") && latest_turn.is_none_or(|t| t.status == "inProgress") {
        return RuntimeSessionStatus::Disconnected {
            reason: "codex thread is not loaded".to_string(),
        };
    }

    // 4. Fail closed on missing or unrecognized thread statuses before inspecting prior turns,
    //    matching `verify_thread_already_stopped`.
    if !matches!(status_type, Some("idle" | "notLoaded")) {
        return match status_type {
            Some(other) => RuntimeSessionStatus::Unknown {
                reason: format!(
                    "unrecognized codex thread status `{}`",
                    redact_secrets(other, secrets)
                ),
            },
            None => RuntimeSessionStatus::Unknown {
                reason: "codex thread payload missing status".to_string(),
            },
        };
    }

    if let Some(turn) = latest_turn {
        return map_codex_turn_status(turn, secrets);
    }

    RuntimeSessionStatus::Unknown {
        reason: "codex thread is idle with no turns".to_string(),
    }
}

fn verify_thread_already_stopped(
    thread: &CodexThreadWire,
    secrets: &[&str],
) -> Option<RuntimeStopVerification> {
    let status_type = thread.status.as_ref().map(|s| s.kind.as_str());
    if status_type == Some("active") {
        return None;
    }
    if status_type == Some("systemError") {
        let detail = thread
            .status
            .as_ref()
            .map(|s| extract_error_text(&s.error, "codex thread system error", secrets));
        return Some(RuntimeStopVerification::AlreadyTerminal {
            outcome: TerminalOutcome::Failed,
            detail,
        });
    }
    if !matches!(status_type, Some("idle" | "notLoaded")) {
        return None;
    }
    let latest = thread.turns.last()?;
    match latest.status.as_str() {
        "interrupted" => Some(RuntimeStopVerification::ConfirmedStopped {
            detail: Some("codex turn interrupted".to_string()),
        }),
        "completed" => Some(RuntimeStopVerification::AlreadyTerminal {
            outcome: TerminalOutcome::Completed,
            detail: Some("codex turn already completed".to_string()),
        }),
        "failed" => Some(RuntimeStopVerification::AlreadyTerminal {
            outcome: TerminalOutcome::Failed,
            detail: Some(extract_error_text(
                &latest.error,
                "codex turn failed",
                secrets,
            )),
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_session_secrets_stay_pinned_while_retired_sessions_are_bounded() {
        let mut cache = SessionSecretCache::default();
        let active_exec = ExecutionId::new("exec-active-pinned").unwrap();
        cache.insert(
            active_exec.clone(),
            "thread-active".to_string(),
            vec![Zeroizing::new("tok-active".to_string())],
            false,
        );

        // Insert and retire more than `MAX_RETAINED_SESSION_SECRETS` standalone runs without
        // invoking `remove_by_execution`.
        let total_retired = MAX_RETAINED_SESSION_SECRETS + 64;
        for i in 0..total_retired {
            let eid = ExecutionId::new(format!("exec-retired-{i}")).unwrap();
            let sid = format!("thread-retired-{i}");
            cache.insert(
                eid.clone(),
                sid.clone(),
                vec![Zeroizing::new(format!("tok-retired-{i}"))],
                false,
            );
            cache.retire(&eid, &sid);
        }

        // Active session MUST still be pinned and return its secret.
        let active_secrets: Vec<String> = cache
            .get("thread-active")
            .into_iter()
            .map(|z| z.to_string())
            .collect();
        assert_eq!(active_secrets, vec!["tok-active".to_string()]);

        // Retired storage MUST remain strictly bounded at `MAX_RETAINED_SESSION_SECRETS`.
        let retired_entry_count: usize = cache.retired_by_session.values().map(HashMap::len).sum();
        assert_eq!(cache.retired_order.len(), MAX_RETAINED_SESSION_SECRETS);
        assert_eq!(retired_entry_count, MAX_RETAINED_SESSION_SECRETS);
        assert!(cache.get("thread-retired-0").is_empty());
        assert_eq!(
            cache
                .get(&format!("thread-retired-{}", total_retired - 1))
                .len(),
            1
        );

        // Removing the active execution cleans it up cleanly.
        assert_eq!(
            cache.remove_by_execution(&active_exec),
            vec!["thread-active".to_string()]
        );
        assert!(cache.get("thread-active").is_empty());
    }

    #[test]
    fn retired_fifo_on_shared_session_preserves_recency_and_bounds_entries() {
        let mut cache = SessionSecretCache::default();
        let exec_early = ExecutionId::new("exec-shared-early").unwrap();
        let exec_late = ExecutionId::new("exec-shared-late").unwrap();

        // 1) `exec_early` retires first on `"shared"`.
        cache.insert(
            exec_early.clone(),
            "shared".to_string(),
            vec![Zeroizing::new("tok-early".to_string())],
            true,
        );
        // 2) Fill remaining slots up to `MAX_RETAINED_SESSION_SECRETS - 1` with distinct sessions.
        for i in 0..(MAX_RETAINED_SESSION_SECRETS - 2) {
            let eid = ExecutionId::new(format!("exec-mid-{i}")).unwrap();
            cache.insert(
                eid,
                format!("mid-{i}"),
                vec![Zeroizing::new(format!("tok-mid-{i}"))],
                true,
            );
        }
        // 3) `exec_late` retires freshly on the same `"shared"` session, filling the 1024th slot.
        cache.insert(
            exec_late.clone(),
            "shared".to_string(),
            vec![Zeroizing::new("tok-late".to_string())],
            true,
        );
        assert_eq!(cache.retired_order.len(), MAX_RETAINED_SESSION_SECRETS);

        // 4) One more unrelated retirement MUST evict ONLY `exec_early`, keeping `exec_late`!
        cache.insert(
            ExecutionId::new("exec-overflow-1").unwrap(),
            "overflow-1".to_string(),
            vec![Zeroizing::new("tok-overflow-1".to_string())],
            true,
        );
        let remaining_shared: Vec<String> = cache
            .get("shared")
            .into_iter()
            .map(|z| z.to_string())
            .collect();
        assert_eq!(remaining_shared, vec!["tok-late".to_string()]);

        // 5) Retiring > MAX entries all on the SAME `"shared"` session stays strictly bounded.
        for i in 0..(MAX_RETAINED_SESSION_SECRETS + 32) {
            cache.insert(
                ExecutionId::new(format!("exec-same-{i}")).unwrap(),
                "shared".to_string(),
                vec![Zeroizing::new(format!("tok-same-{i}"))],
                true,
            );
        }
        assert_eq!(cache.retired_order.len(), MAX_RETAINED_SESSION_SECRETS);
        assert_eq!(
            cache.retired_by_session.get("shared").map(HashMap::len),
            Some(MAX_RETAINED_SESSION_SECRETS)
        );
    }

    #[test]
    fn duplicate_execution_distinct_sessions_do_not_clobber_or_mis_retire() {
        let mut cache = SessionSecretCache::default();
        let dup_exec = ExecutionId::new("exec-dup-launch").unwrap();

        cache.insert(
            dup_exec.clone(),
            "thread-1".to_string(),
            vec![Zeroizing::new("tok-1".to_string())],
            false,
        );
        cache.insert(
            dup_exec.clone(),
            "thread-2".to_string(),
            vec![Zeroizing::new("tok-2".to_string())],
            false,
        );

        // Both threads keep their active secrets.
        assert_eq!(cache.get("thread-1").len(), 1);
        assert_eq!(cache.get("thread-2").len(), 1);

        // Retiring `(dup_exec, "thread-1")` MUST leave `(dup_exec, "thread-2")` pinned active!
        cache.retire(&dup_exec, "thread-1");
        assert!(!cache.has_active_session("thread-1"));
        assert!(cache.has_active_session("thread-2"));
        assert_eq!(cache.get("thread-1").len(), 1);
        assert_eq!(cache.get("thread-2").len(), 1);

        // Releasing `dup_exec` cleans up both threads.
        let touched: HashSet<String> = cache.remove_by_execution(&dup_exec).into_iter().collect();
        assert_eq!(
            touched,
            HashSet::from(["thread-1".to_string(), "thread-2".to_string()])
        );
        assert!(cache.get("thread-1").is_empty());
        assert!(cache.get("thread-2").is_empty());
    }

    #[test]
    fn shared_session_release_clears_thread_caches_when_only_retired_sibling_remains() {
        let mut state = CodexCacheState::default();
        let exec_a = ExecutionId::new("exec-shared-a").unwrap();
        let exec_b = ExecutionId::new("exec-shared-b").unwrap();

        // `exec_a` is retired (terminal) on `"thread-shared"`; `exec_b` is active on `"thread-shared"`.
        state.session_secrets.insert(
            exec_a.clone(),
            "thread-shared".to_string(),
            vec![Zeroizing::new("tok-a".to_string())],
            true,
        );
        state.session_secrets.insert(
            exec_b.clone(),
            "thread-shared".to_string(),
            vec![Zeroizing::new("tok-b".to_string())],
            false,
        );
        state
            .active_turns
            .insert("thread-shared".to_string(), "turn-b".to_string());
        state.progress_watermarks.insert(
            "thread-shared".to_string(),
            CodexProgressWatermark {
                turn_count: 1,
                latest_turn_id: Some("turn-b".to_string()),
                latest_turn_items: 0,
            },
        );
        state.notified_threads.insert("thread-shared".to_string());

        let both: HashSet<String> = state
            .session_secrets
            .get("thread-shared")
            .into_iter()
            .map(|z| z.to_string())
            .collect();
        assert!(both.contains("tok-a"));
        assert!(both.contains("tok-b"));

        // Releasing active `exec_b` while retired `exec_a` remains MUST clear active thread caches
        // (`active_turns`, `progress_watermarks`, `notified_threads`) while keeping `exec_a`'s
        // retired secret intact for repeat redaction!
        state.release_reconciled_slot(&exec_b);
        assert!(!state.active_turns.contains_key("thread-shared"));
        assert!(!state.progress_watermarks.contains_key("thread-shared"));
        assert!(!state.notified_threads.contains("thread-shared"));
        let remaining: Vec<String> = state
            .session_secrets
            .get("thread-shared")
            .into_iter()
            .map(|z| z.to_string())
            .collect();
        assert_eq!(remaining, vec!["tok-a".to_string()]);

        // Releasing `exec_a` drops the final retired secret.
        state.release_reconciled_slot(&exec_a);
        assert!(state.session_secrets.get("thread-shared").is_empty());
    }

    #[test]
    fn clear_thread_caches_guards_idempotency_removal_and_thread_status_precedence() {
        let mut state = CodexCacheState::default();
        let make_handle = |exec: &str, sid: &str| RuntimeSessionHandle {
            session_id: sid.to_string(),
            execution_id: ExecutionId::new(exec).unwrap(),
            ticket_id: dispatch_core::TicketId::new("ticket-guard").unwrap(),
            agent_id: AgentId::new("agent-guard").unwrap(),
            host_id: None,
            runtime_kind: RuntimeKind::Codex,
            idempotency_key: "shared-idem-key".to_string(),
            profile: None,
        };
        let h1 = make_handle("exec-dup", "thread-1");
        let h2 = make_handle("exec-dup", "thread-2");
        state
            .idempotency
            .insert("shared-idem-key".to_string(), h2.clone());

        // Clearing stale `h1` must NOT evict `h2`'s idempotency entry.
        state.clear_thread_caches(&h1);
        assert_eq!(
            state
                .idempotency
                .get("shared-idem-key")
                .map(|h| h.session_id.as_str()),
            Some("thread-2")
        );

        // Clearing matching `h2` removes it cleanly.
        state.clear_thread_caches(&h2);
        assert!(!state.idempotency.contains_key("shared-idem-key"));

        // `systemError` takes precedence over a stale `inProgress` turn.
        let sys_err_thread = CodexThreadWire {
            id: "t-sys".to_string(),
            status: Some(CodexThreadStatusWire {
                kind: "systemError".to_string(),
                error: Some(json!({ "message": "worker crashed" })),
            }),
            turns: vec![CodexTurnWire {
                id: "turn-1".to_string(),
                status: "inProgress".to_string(),
                items: vec![],
                error: None,
            }],
        };
        assert!(matches!(
            map_codex_thread_status(&sys_err_thread, &[]),
            RuntimeSessionStatus::Failed { .. }
        ));

        // `notLoaded` with a stale `inProgress` turn reports `Disconnected` (triggers reattach).
        let unloaded_thread = CodexThreadWire {
            id: "t-unloaded".to_string(),
            status: Some(CodexThreadStatusWire {
                kind: "notLoaded".to_string(),
                error: None,
            }),
            turns: vec![CodexTurnWire {
                id: "turn-1".to_string(),
                status: "inProgress".to_string(),
                items: vec![],
                error: None,
            }],
        };
        assert!(matches!(
            map_codex_thread_status(&unloaded_thread, &[]),
            RuntimeSessionStatus::Disconnected { .. }
        ));

        // Both `map_codex_thread_status` and `verify_thread_already_stopped` fail closed on
        // unknown/missing thread status even when `turns` contains a prior `completed` turn.
        let unknown_status_thread = CodexThreadWire {
            id: "t-unknown".to_string(),
            status: Some(CodexThreadStatusWire {
                kind: "mysteryState".to_string(),
                error: None,
            }),
            turns: vec![CodexTurnWire {
                id: "turn-1".to_string(),
                status: "completed".to_string(),
                items: vec![],
                error: None,
            }],
        };
        assert!(matches!(
            map_codex_thread_status(&unknown_status_thread, &[]),
            RuntimeSessionStatus::Unknown { .. }
        ));
        assert!(verify_thread_already_stopped(&unknown_status_thread, &[]).is_none());
    }

    #[tokio::test]
    async fn concurrent_codex_launches_deduplicate_atomically_and_cleanup_on_cancel() {
        use std::sync::atomic::AtomicUsize;

        use dispatch_core::{OrgId, ProjectId};
        use tokio::net::TcpListener;
        use tokio::sync::Notify;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let thread_start_calls = Arc::new(AtomicUsize::new(0));
        let gate_initialize = Arc::new(AtomicBool::new(false));
        let entered_initialize = Arc::new(Notify::new());
        let release_initialize = Arc::new(Notify::new());
        let entered_thread_start = Arc::new(Notify::new());
        let release_thread_start = Arc::new(Notify::new());

        let calls_srv = Arc::clone(&thread_start_calls);
        let gate_init_srv = Arc::clone(&gate_initialize);
        let entered_init_srv = Arc::clone(&entered_initialize);
        let release_init_srv = Arc::clone(&release_initialize);
        let entered_srv = Arc::clone(&entered_thread_start);
        let release_srv = Arc::clone(&release_thread_start);
        let server_task = tokio::spawn(async move {
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    break;
                };
                let calls = Arc::clone(&calls_srv);
                let gate_init = Arc::clone(&gate_init_srv);
                let entered_init = Arc::clone(&entered_init_srv);
                let release_init = Arc::clone(&release_init_srv);
                let entered = Arc::clone(&entered_srv);
                let release = Arc::clone(&release_srv);
                tokio::spawn(async move {
                    let Ok(mut ws) = accept_async(tcp).await else {
                        return;
                    };
                    while let Some(Ok(Message::Text(text))) = ws.next().await {
                        let Ok(val) = serde_json::from_str::<Value>(text.as_str()) else {
                            continue;
                        };
                        let Some(method) = val.get("method").and_then(Value::as_str) else {
                            continue;
                        };
                        let Some(id) = val.get("id").and_then(Value::as_u64) else {
                            continue;
                        };
                        let reply = match method {
                            "initialize" => {
                                if gate_init.swap(false, Ordering::SeqCst) {
                                    entered_init.notify_one();
                                    release_init.notified().await;
                                }
                                json!({ "jsonrpc": "2.0", "id": id, "result": {} })
                            }
                            "thread/start" => {
                                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                                entered.notify_one();
                                release.notified().await;
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "thread": {
                                            "id": format!("codex-thread-{n}"),
                                            "status": { "type": "idle" },
                                            "turns": []
                                        }
                                    }
                                })
                            }
                            "turn/start" => json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "turn": {
                                        "id": "turn-1",
                                        "status": "inProgress",
                                        "items": []
                                    }
                                }
                            }),
                            _ => json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": { "code": -32601, "message": "unsupported" }
                            }),
                        };
                        if ws
                            .send(Message::Text(reply.to_string().into()))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                });
            }
        });

        let wait_for_waiter = |adapter: &CodexAdapter, key: &str| {
            let adapter_cache = Arc::clone(&adapter.cache);
            let key = key.to_string();
            async move {
                tokio::time::timeout(Duration::from_secs(2), async {
                    loop {
                        let count = adapter_cache
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .in_flight_launches
                            .get(&key)
                            .map(|entry| entry.tx.receiver_count())
                            .unwrap_or(0);
                        if count >= 1 {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("waiter must register on in-flight watch channel")
            }
        };

        let adapter =
            Arc::new(CodexAdapter::new(CodexAdapterConfig::new(format!("ws://{addr}"))).unwrap());
        let mut req_a = RuntimeLaunchRequest::new(
            ExecutionId::new("exec-codex-dedup").unwrap(),
            OrgId::new("org_codex").unwrap(),
            ProjectId::new("proj_codex").unwrap(),
            TicketId::new("ticket-codex-dedup").unwrap(),
            AgentId::new("agent-codex-dedup").unwrap(),
            None,
            RuntimeKind::Codex,
            "dedup prompt",
        );
        req_a.idempotency_key = "idem-codex-shared".to_string();
        let req_b = req_a.clone();
        let mut req_conflict = RuntimeLaunchRequest::new(
            ExecutionId::new("exec-codex-other").unwrap(),
            OrgId::new("org_codex").unwrap(),
            ProjectId::new("proj_codex").unwrap(),
            TicketId::new("ticket-codex-other").unwrap(),
            AgentId::new("agent-codex-other").unwrap(),
            None,
            RuntimeKind::Codex,
            "conflict prompt",
        );
        req_conflict.idempotency_key = "idem-codex-shared".to_string();

        // 1) Concurrent identical launch deduplicates onto a single `thread/start`, while a
        //    conflicting launch using the same `idempotency_key` fails with `InvalidRequest`.
        let ad_a = Arc::clone(&adapter);
        let task_a = tokio::spawn(async move { ad_a.launch(req_a).await });
        entered_thread_start.notified().await;

        let conflict = adapter
            .launch(req_conflict)
            .await
            .expect_err("conflicting idempotency_key must be rejected");
        assert!(matches!(conflict, RuntimeError::InvalidRequest { .. }));

        let ad_b = Arc::clone(&adapter);
        let task_b = tokio::spawn(async move { ad_b.launch(req_b).await });
        wait_for_waiter(&adapter, "idem-codex-shared").await;
        assert_eq!(adapter.in_flight_waiter_count("idem-codex-shared"), 1);

        release_thread_start.notify_one();
        let receipt_a = task_a.await.unwrap().expect("leader launch succeeds");
        let receipt_b = task_b.await.unwrap().expect("waiter launch deduplicates");
        assert_eq!(thread_start_calls.load(Ordering::SeqCst), 1);
        assert_eq!(receipt_a.handle.session_id, "codex-thread-1");
        assert_eq!(receipt_b.handle.session_id, "codex-thread-1");
        assert!(!receipt_a.deduplicated);
        assert!(receipt_b.deduplicated);

        // 2) Cancelling a leader *before* `thread/start` is sent (during `initialize` handshake)
        //    cleans up the reservation via Drop so a concurrent waiter takes over and launches
        //    exactly once.
        adapter.drop_connection().await;
        gate_initialize.store(true, Ordering::SeqCst);

        let mut req_pre_cancel = RuntimeLaunchRequest::new(
            ExecutionId::new("exec-codex-pre-cancel").unwrap(),
            OrgId::new("org_codex").unwrap(),
            ProjectId::new("proj_codex").unwrap(),
            TicketId::new("ticket-codex-pre-cancel").unwrap(),
            AgentId::new("agent-codex-pre-cancel").unwrap(),
            None,
            RuntimeKind::Codex,
            "pre-send cancel prompt",
        );
        req_pre_cancel.idempotency_key = "idem-codex-pre-cancel".to_string();
        let req_takeover = req_pre_cancel.clone();

        let ad_cancel = Arc::clone(&adapter);
        let cancelled_leader = tokio::spawn(async move { ad_cancel.launch(req_pre_cancel).await });
        entered_initialize.notified().await;
        assert_eq!(
            thread_start_calls.load(Ordering::SeqCst),
            1,
            "thread/start must not have been sent during initialize"
        );

        let ad_takeover = Arc::clone(&adapter);
        let takeover_waiter = tokio::spawn(async move { ad_takeover.launch(req_takeover).await });
        wait_for_waiter(&adapter, "idem-codex-pre-cancel").await;

        cancelled_leader.abort();
        let _ = cancelled_leader.await;
        release_initialize.notify_one();

        entered_thread_start.notified().await;
        release_thread_start.notify_one();

        let takeover_receipt = tokio::time::timeout(Duration::from_secs(3), takeover_waiter)
            .await
            .expect("waiter must not hang after pre-send leader cancellation")
            .unwrap()
            .expect("waiter takeover succeeds cleanly after pre-send cancel");
        assert!(!takeover_receipt.deduplicated);
        assert_eq!(takeover_receipt.handle.session_id, "codex-thread-2");
        assert_eq!(thread_start_calls.load(Ordering::SeqCst), 2);

        // 3) Cancelling a leader *after* `thread/start` has been sent MUST NOT wake waiters to
        //    launch a duplicate remote execution; waiters and subsequent retries must observe
        //    `AmbiguousLaunch` until reconciled via `release_reconciled_slot`.
        let mut req_post_cancel = RuntimeLaunchRequest::new(
            ExecutionId::new("exec-codex-post-cancel").unwrap(),
            OrgId::new("org_codex").unwrap(),
            ProjectId::new("proj_codex").unwrap(),
            TicketId::new("ticket-codex-post-cancel").unwrap(),
            AgentId::new("agent-codex-post-cancel").unwrap(),
            None,
            RuntimeKind::Codex,
            "post-send cancel prompt",
        );
        req_post_cancel.idempotency_key = "idem-codex-post-cancel".to_string();
        let req_post_waiter = req_post_cancel.clone();
        let req_post_retry = req_post_cancel.clone();

        let ad_post_leader = Arc::clone(&adapter);
        let post_leader = tokio::spawn(async move { ad_post_leader.launch(req_post_cancel).await });
        entered_thread_start.notified().await;
        assert_eq!(thread_start_calls.load(Ordering::SeqCst), 3);

        let ad_post_waiter = Arc::clone(&adapter);
        let post_waiter = tokio::spawn(async move { ad_post_waiter.launch(req_post_waiter).await });
        wait_for_waiter(&adapter, "idem-codex-post-cancel").await;

        post_leader.abort();
        let _ = post_leader.await;
        // Release the server handler for the aborted connection; waiter must still fail closed.
        release_thread_start.notify_one();

        let waiter_err = tokio::time::timeout(Duration::from_secs(3), post_waiter)
            .await
            .expect("waiter must receive AmbiguousLaunch promptly after post-send cancel")
            .unwrap()
            .expect_err("waiter must NOT launch a duplicate thread after post-send cancel");
        assert!(
            matches!(waiter_err, RuntimeError::AmbiguousLaunch { .. }),
            "expected AmbiguousLaunch for waiter, got: {waiter_err:?}"
        );
        assert_eq!(
            thread_start_calls.load(Ordering::SeqCst),
            3,
            "post-send leader cancellation must never trigger a duplicate thread/start"
        );

        // Subsequent retry with the same idempotency_key before reconciliation also fails closed
        // with `AmbiguousLaunch` and never sends another `thread/start`.
        let retry_err = adapter
            .launch(req_post_retry.clone())
            .await
            .expect_err("retry before reconciliation must preserve AmbiguousLaunch");
        assert!(
            matches!(retry_err, RuntimeError::AmbiguousLaunch { .. }),
            "expected AmbiguousLaunch on retry, got: {retry_err:?}"
        );
        assert_eq!(thread_start_calls.load(Ordering::SeqCst), 3);

        // Reconciling the execution clears the ambiguous launch reservation.
        adapter
            .release_reconciled_slot(&req_post_retry.execution_id, &req_post_retry.agent_id, None)
            .await;
        assert!(
            !adapter
                .cache
                .lock()
                .unwrap()
                .ambiguous_launches
                .contains_key("idem-codex-post-cancel")
        );

        server_task.abort();
    }

    #[tokio::test]
    async fn codex_launch_send_error_after_send_attempt_marks_ambiguous_and_blocks_retry() {
        use std::sync::atomic::AtomicUsize;

        use dispatch_core::{OrgId, ProjectId};
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let thread_start_calls = Arc::new(AtomicUsize::new(0));

        let calls_srv = Arc::clone(&thread_start_calls);
        let server_task = tokio::spawn(async move {
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    break;
                };
                let calls = Arc::clone(&calls_srv);
                tokio::spawn(async move {
                    let Ok(mut ws) = accept_async(tcp).await else {
                        return;
                    };
                    while let Some(Ok(Message::Text(text))) = ws.next().await {
                        let Ok(val) = serde_json::from_str::<Value>(text.as_str()) else {
                            continue;
                        };
                        let Some(method) = val.get("method").and_then(Value::as_str) else {
                            continue;
                        };
                        let Some(id) = val.get("id").and_then(Value::as_u64) else {
                            continue;
                        };
                        let reply = match method {
                            "initialize" => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                            "thread/start" => {
                                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "thread": {
                                            "id": format!("codex-send-err-thread-{n}"),
                                            "status": { "type": "idle" },
                                            "turns": []
                                        }
                                    }
                                })
                            }
                            "turn/start" => json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "turn": {
                                        "id": "turn-1",
                                        "status": "inProgress",
                                        "items": []
                                    }
                                }
                            }),
                            _ => json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": { "code": -32601, "message": "unsupported" }
                            }),
                        };
                        if ws
                            .send(Message::Text(reply.to_string().into()))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                });
            }
        });

        let adapter = CodexAdapter::new(CodexAdapterConfig::new(format!("ws://{addr}"))).unwrap();

        // Pool a handshaken WebSocket stream that is already closed on the client side so
        // `stream.send(Message::Text(...))` deterministically returns `Ok(Err(err))` immediately
        // after `on_send_attempt` is flipped to `true` (before the read loop is entered).
        let mut closed_stream = adapter.connect_fresh(&[]).await.expect("connect_fresh");
        closed_stream.close(None).await.expect("close pooled ws");
        *adapter.connection.lock().await = Some(closed_stream);

        let mut req = RuntimeLaunchRequest::new(
            ExecutionId::new("exec-codex-send-err").unwrap(),
            OrgId::new("org_codex").unwrap(),
            ProjectId::new("proj_codex").unwrap(),
            TicketId::new("ticket-codex-send-err").unwrap(),
            AgentId::new("agent-codex-send-err").unwrap(),
            None,
            RuntimeKind::Codex,
            "send error prompt",
        );
        req.idempotency_key = "idem-codex-send-err".to_string();

        let first_err = adapter
            .launch(req.clone())
            .await
            .expect_err("send error after on_send_attempt must fail closed");
        assert!(
            matches!(
                first_err,
                RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Codex,
                    ref message,
                } if !message.contains("websocket stream ended")
                    && !message.contains("peer closed websocket")
            ),
            "expected AmbiguousLaunch from stream.send error, got: {first_err:?}"
        );
        assert!(
            adapter
                .cache
                .lock()
                .unwrap()
                .ambiguous_launches
                .contains_key("idem-codex-send-err"),
            "ambiguous_launches entry must be retained after stream.send error"
        );
        assert_eq!(thread_start_calls.load(Ordering::SeqCst), 0);

        // Retrying with the same idempotency_key MUST remain blocked with AmbiguousLaunch and
        // never send a duplicate `thread/start`.
        let retry_err = adapter
            .launch(req.clone())
            .await
            .expect_err("retry with same idempotency_key must remain blocked");
        assert!(
            matches!(retry_err, RuntimeError::AmbiguousLaunch { .. }),
            "expected AmbiguousLaunch on retry, got: {retry_err:?}"
        );
        assert_eq!(
            thread_start_calls.load(Ordering::SeqCst),
            0,
            "duplicate retry after send error must not send thread/start"
        );

        // Reconciling the execution clears the ambiguous entry and allows a fresh launch.
        adapter
            .release_reconciled_slot(&req.execution_id, &req.agent_id, None)
            .await;
        let recovered = adapter
            .launch(req)
            .await
            .expect("launch succeeds once reconciled slot is released");
        assert_eq!(recovered.handle.session_id, "codex-send-err-thread-1");
        assert_eq!(thread_start_calls.load(Ordering::SeqCst), 1);

        server_task.abort();
    }
}
