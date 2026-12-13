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
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use dispatch_core::{AgentId, ExecutionId, HostId, RuntimeKind, TerminalOutcome};
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderValue};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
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

/// Maximum number of retired (terminal) session secret entries retained in memory for standalone
/// callers that do not invoke [`RuntimeAdapter::release_reconciled_slot`]. Active sessions remain
/// pinned and are never evicted by this cap.
const MAX_RETAINED_SESSION_SECRETS: usize = 1024;

#[derive(Default)]
struct SessionSecretCache {
    /// Secrets for currently active (non-terminal) executions, grouped by `session_id` and
    /// `execution_id`. Active entries are pinned and never evicted by the retired-session cap.
    active: HashMap<String, HashMap<ExecutionId, Vec<Zeroizing<String>>>>,
    /// Secrets for retired (terminal) executions awaiting `release_reconciled_slot`, bounded by
    /// `MAX_RETAINED_SESSION_SECRETS` sessions in FIFO retirement order.
    retired: HashMap<String, HashMap<ExecutionId, Vec<Zeroizing<String>>>>,
    retired_order: VecDeque<String>,
    exec_to_session: HashMap<ExecutionId, String>,
}

impl SessionSecretCache {
    fn evict_retired_if_needed(&mut self) {
        while self.retired.len() > MAX_RETAINED_SESSION_SECRETS {
            let Some(oldest) = self.retired_order.pop_front() else {
                break;
            };
            if let Some(evicted_execs) = self.retired.remove(&oldest) {
                for eid in evicted_execs.keys() {
                    let still_active = self
                        .active
                        .get(&oldest)
                        .is_some_and(|m| m.contains_key(eid));
                    if !still_active {
                        self.exec_to_session.remove(eid);
                    }
                }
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
        // Clean up any stale mapping if this `execution_id` was previously recorded.
        self.remove_by_execution(&execution_id);

        self.exec_to_session
            .insert(execution_id.clone(), session_id.clone());
        if is_terminal {
            self.retired
                .entry(session_id.clone())
                .or_default()
                .insert(execution_id, secrets);
            if !self.retired_order.iter().any(|s| s == &session_id) {
                self.retired_order.push_back(session_id);
            }
            self.evict_retired_if_needed();
        } else {
            self.active
                .entry(session_id)
                .or_default()
                .insert(execution_id, secrets);
        }
    }

    /// Moves `execution_id`'s secrets from pinned `active` storage into bounded `retired` storage
    /// once the session is observed terminal (awaiting `release_reconciled_slot`).
    fn retire_execution(&mut self, execution_id: &ExecutionId) {
        let Some(sid) = self.exec_to_session.get(execution_id).cloned() else {
            return;
        };
        let moved = if let Some(exec_map) = self.active.get_mut(&sid) {
            let entry = exec_map.remove(execution_id);
            if exec_map.is_empty() {
                self.active.remove(&sid);
            }
            entry
        } else {
            None
        };
        if let Some(secrets) = moved {
            self.retired
                .entry(sid.clone())
                .or_default()
                .insert(execution_id.clone(), secrets);
            if !self.retired_order.iter().any(|s| s == &sid) {
                self.retired_order.push_back(sid);
            }
            self.evict_retired_if_needed();
        }
    }

    fn get(&self, session_id: &str) -> Vec<Zeroizing<String>> {
        let mut out = Vec::new();
        if let Some(exec_map) = self.active.get(session_id) {
            for secrets in exec_map.values() {
                out.extend(secrets.iter().cloned());
            }
        }
        if let Some(exec_map) = self.retired.get(session_id) {
            for secrets in exec_map.values() {
                out.extend(secrets.iter().cloned());
            }
        }
        out
    }

    fn has_session(&self, session_id: &str) -> bool {
        self.active.contains_key(session_id) || self.retired.contains_key(session_id)
    }

    /// Removes `execution_id`'s secret entry and returns `Some(session_id)` ONLY when no other
    /// execution still references that `session_id`.
    fn remove_by_execution(&mut self, execution_id: &ExecutionId) -> Option<String> {
        let sid = self.exec_to_session.remove(execution_id)?;
        if let Some(exec_map) = self.active.get_mut(&sid) {
            exec_map.remove(execution_id);
            if exec_map.is_empty() {
                self.active.remove(&sid);
            }
        }
        if let Some(exec_map) = self.retired.get_mut(&sid) {
            exec_map.remove(execution_id);
            if exec_map.is_empty() {
                self.retired.remove(&sid);
                self.retired_order.retain(|id| id != &sid);
            }
        }
        if self.has_session(&sid) {
            None
        } else {
            Some(sid)
        }
    }
}

/// Codex `app-server` runtime adapter communicating over JSON-RPC WebSocket frames.
pub struct CodexAdapter {
    config: CodexAdapterConfig,
    connection: Mutex<Option<CodexWsStream>>,
    idempotency: Mutex<HashMap<String, RuntimeSessionHandle>>,
    active_turns: Mutex<HashMap<String, String>>,
    progress_watermarks: Mutex<HashMap<String, CodexProgressWatermark>>,
    notified_threads: Mutex<HashSet<String>>,
    /// Per-thread launch secrets (e.g., `mcp_bridge.worker_token`) indexed by session and
    /// execution ID, retained until `release_reconciled_slot` (with a bounded cap for standalone
    /// callers) so repeat or concurrent `poll_status`, `cancel`, and `reattach` calls keep
    /// redacting server errors.
    session_secrets: Mutex<SessionSecretCache>,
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
            idempotency: Mutex::new(HashMap::new()),
            active_turns: Mutex::new(HashMap::new()),
            progress_watermarks: Mutex::new(HashMap::new()),
            notified_threads: Mutex::new(HashSet::new()),
            session_secrets: Mutex::new(SessionSecretCache::default()),
            next_rpc_id: AtomicU64::new(1),
        })
    }

    async fn session_extra_secrets(&self, session_id: &str) -> Vec<Zeroizing<String>> {
        self.session_secrets.lock().await.get(session_id)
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
        let is_tracked = self.active_turns.lock().await.contains_key(tid)
            || self.progress_watermarks.lock().await.contains_key(tid)
            || self
                .idempotency
                .lock()
                .await
                .values()
                .any(|h| h.session_id == tid);
        if is_tracked {
            self.notified_threads.lock().await.insert(tid.to_string());
        }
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

        let send_res = timeout(
            self.config.request_timeout,
            stream.send(Message::Text(encoded.into())),
        )
        .await;
        match send_res {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                return Err(RpcCallError::PreSend(RuntimeError::Transport {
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
        let secrets = self.collect_secrets(extra_secrets);
        let mut guard = self.connection.lock().await;
        if force_reconnect {
            *guard = None;
        }
        if guard.is_none() {
            let fresh = self
                .connect_fresh(extra_secrets)
                .await
                .map_err(RpcCallError::PreSend)?;
            *guard = Some(fresh);
        }

        let stream = guard.as_mut().expect("connection initialized above");
        let res = self
            .send_rpc_on_stream(stream, method, params, &secrets)
            .await;
        match res {
            Ok(val) => Ok(val),
            Err(err) => {
                // Drop the pooled socket on transport OR framing/desync errors so unread
                // responses for `rpc_id` cannot poison subsequent RPC calls.
                if !matches!(err, RpcCallError::ServerRejected(_)) {
                    *guard = None;
                }
                Err(err)
            }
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

    async fn clear_thread_caches(&self, handle: &RuntimeSessionHandle) {
        let still_referenced_in_idempotency = {
            let mut idem = self.idempotency.lock().await;
            idem.remove(&handle.idempotency_key);
            idem.values().any(|h| h.session_id == handle.session_id)
        };
        self.session_secrets
            .lock()
            .await
            .retire_execution(&handle.execution_id);
        if !still_referenced_in_idempotency {
            self.active_turns.lock().await.remove(&handle.session_id);
            self.progress_watermarks
                .lock()
                .await
                .remove(&handle.session_id);
            self.notified_threads
                .lock()
                .await
                .remove(&handle.session_id);
        }
    }

    async fn update_turn_cache_and_map_status(
        &self,
        handle: &RuntimeSessionHandle,
        thread: &CodexThreadWire,
        detect_heartbeat: bool,
        extra_secrets: &[&str],
    ) -> RuntimeSessionStatus {
        let secrets = self.collect_secrets(extra_secrets);
        if let Some(in_progress) = latest_in_progress_turn_id(&thread.turns) {
            self.active_turns
                .lock()
                .await
                .insert(handle.session_id.clone(), in_progress);
        }
        let mut status = map_codex_thread_status(thread, &secrets);
        if status.is_terminal() {
            self.clear_thread_caches(handle).await;
            return status;
        }

        if detect_heartbeat && matches!(status, RuntimeSessionStatus::Running) {
            let new_wm = CodexProgressWatermark::from_thread(thread);
            let wm_advanced = {
                let mut watermarks = self.progress_watermarks.lock().await;
                let advanced = watermarks
                    .get(&handle.session_id)
                    .is_some_and(|prev| prev != &new_wm);
                watermarks.insert(handle.session_id.clone(), new_wm.clone());
                advanced
            };
            let saw_notif = self
                .notified_threads
                .lock()
                .await
                .remove(&handle.session_id);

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

        {
            let cache = self.idempotency.lock().await;
            if let Some(existing) = cache.get(&req.idempotency_key).cloned() {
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

        let thread_result = match self
            .rpc_call(
                "thread/start",
                Value::Object(start_params),
                false,
                &extra_secrets,
            )
            .await
        {
            Ok(val) => val,
            Err(RpcCallError::PostSendAmbiguous(err)) => {
                return Err(RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Codex,
                    message: err.to_string(),
                });
            }
            Err(err) => return Err(err.into_runtime_error()),
        };

        let secrets = self.collect_secrets(&extra_secrets);
        let parsed_thread: CodexThreadEnvelope =
            serde_json::from_value(thread_result).map_err(|err| RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: redact_secrets(
                    &format!("invalid thread/start response after acceptance: {err}"),
                    &secrets,
                ),
            })?;

        let thread_id = parsed_thread.thread.id.trim().to_string();
        if thread_id.is_empty() {
            return Err(RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: "thread/start response missing thread.id after acceptance".to_string(),
            });
        }
        validate_session_id(RuntimeKind::Codex, &thread_id).map_err(|err| {
            RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: format!("thread/start returned invalid thread.id: {err}"),
            }
        })?;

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
            .rpc_call("turn/start", turn_params, false, &extra_secrets)
            .await
        {
            Ok(val) => val,
            Err(RpcCallError::PostSendAmbiguous(err)) => {
                return Err(RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Codex,
                    message: format!(
                        "turn/start ambiguous after thread/start ({thread_id}): {err}"
                    ),
                });
            }
            Err(err) => return Err(err.into_runtime_error()),
        };

        let parsed_turn: CodexTurnEnvelope =
            serde_json::from_value(turn_result).map_err(|err| RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: redact_secrets(
                    &format!("invalid turn/start response after acceptance: {err}"),
                    &secrets,
                ),
            })?;
        let turn_id = parsed_turn.turn.id.trim().to_string();
        if turn_id.is_empty() {
            return Err(RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: "turn/start response missing turn.id after acceptance".to_string(),
            });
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
            idempotency_key: req.idempotency_key.clone(),
            profile: req.profile,
        };

        if !owned_session_secrets.is_empty() {
            self.session_secrets.lock().await.insert(
                req.execution_id,
                thread_id.clone(),
                owned_session_secrets,
                initial_status.is_terminal(),
            );
        }

        if !initial_status.is_terminal() {
            self.active_turns
                .lock()
                .await
                .insert(thread_id.clone(), turn_id.clone());
            self.progress_watermarks.lock().await.insert(
                thread_id,
                CodexProgressWatermark {
                    turn_count: 1,
                    latest_turn_id: Some(turn_id),
                    latest_turn_items: parsed_turn.turn.items.len(),
                },
            );
            self.idempotency
                .lock()
                .await
                .insert(req.idempotency_key, handle.clone());
        }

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
        let owned_extra = self.session_extra_secrets(&handle.session_id).await;
        let extra_refs: Vec<&str> = owned_extra.iter().map(|s| s.as_str()).collect();

        match self.read_thread_wire(&handle.session_id, &extra_refs).await {
            Ok(thread) => Ok(self
                .update_turn_cache_and_map_status(handle, &thread, true, &extra_refs)
                .await),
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
        let owned_extra = self.session_extra_secrets(&handle.session_id).await;
        let extra_refs: Vec<&str> = owned_extra.iter().map(|s| s.as_str()).collect();
        let secrets = self.collect_secrets(&extra_refs);

        // 1. Resolve `active_turn_id` from memory or hydrate from `thread/read` (e.g., after
        //    coordinator restart). If the thread is already terminal, report honestly.
        let cached_turn_id = self
            .active_turns
            .lock()
            .await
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
                    self.clear_thread_caches(handle).await;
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
        //    (e.g., the turn finished naturally right before cancel arrived), inspect `thread/read`
        //    before failing closed so natural `Completed`/`Failed` outcomes are preserved!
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
                if let Ok(thread) = self.read_thread_wire(&handle.session_id, &extra_refs).await
                    && let Some(ver) = verify_thread_already_stopped(&thread, &secrets)
                {
                    self.clear_thread_caches(handle).await;
                    return Ok(ver);
                }
                return Ok(RuntimeStopVerification::Unknown {
                    reason: err.to_string(),
                });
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
                self.clear_thread_caches(handle).await;
                return Ok(ver);
            }

            if let Some(in_prog) = latest_in_progress_turn_id(&verified_thread.turns) {
                self.active_turns
                    .lock()
                    .await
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
        let owned_extra = self.session_extra_secrets(&handle.session_id).await;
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
                Ok(self
                    .update_turn_cache_and_map_status(handle, &thread, false, &extra_refs)
                    .await)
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
        let mut candidate_sessions = HashSet::new();
        let mut remaining_idempotency_sessions = HashSet::new();
        {
            let mut idem = self.idempotency.lock().await;
            idem.retain(|_, handle| {
                let keep = &handle.execution_id != execution_id;
                if keep {
                    remaining_idempotency_sessions.insert(handle.session_id.clone());
                } else {
                    candidate_sessions.insert(handle.session_id.clone());
                }
                keep
            });
        }
        let mut unreferenced_sessions = HashSet::new();
        {
            let mut secrets = self.session_secrets.lock().await;
            if let Some(sid) = secrets.remove_by_execution(execution_id)
                && !remaining_idempotency_sessions.contains(&sid)
            {
                unreferenced_sessions.insert(sid);
            }
            for sid in candidate_sessions {
                if !remaining_idempotency_sessions.contains(&sid) && !secrets.has_session(&sid) {
                    unreferenced_sessions.insert(sid);
                }
            }
        }
        if !unreferenced_sessions.is_empty() {
            let mut turns = self.active_turns.lock().await;
            let mut watermarks = self.progress_watermarks.lock().await;
            let mut notified = self.notified_threads.lock().await;
            for sid in unreferenced_sessions {
                turns.remove(&sid);
                watermarks.remove(&sid);
                notified.remove(&sid);
            }
        }
    }

    async fn on_session_rehydrated(&self, handle: &RuntimeSessionHandle) {
        self.idempotency
            .lock()
            .await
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

    if status_type == Some("active") || latest_turn.is_some_and(|t| t.status == "inProgress") {
        return RuntimeSessionStatus::Running;
    }
    if status_type == Some("systemError") {
        let reason = thread
            .status
            .as_ref()
            .map(|s| extract_error_text(&s.error, "codex thread system error", secrets))
            .unwrap_or_else(|| "codex thread system error".to_string());
        return RuntimeSessionStatus::Failed { reason };
    }

    if let Some(turn) = latest_turn {
        return map_codex_turn_status(turn, secrets);
    }

    match status_type {
        Some("idle") => RuntimeSessionStatus::Unknown {
            reason: "codex thread is idle with no turns".to_string(),
        },
        Some("notLoaded") => RuntimeSessionStatus::Disconnected {
            reason: "codex thread is not loaded".to_string(),
        },
        Some(other) => RuntimeSessionStatus::Unknown {
            reason: format!(
                "unrecognized codex thread status `{}`",
                redact_secrets(other, secrets)
            ),
        },
        None => RuntimeSessionStatus::Unknown {
            reason: "codex thread payload missing status and turns".to_string(),
        },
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
                sid,
                vec![Zeroizing::new(format!("tok-retired-{i}"))],
                false,
            );
            cache.retire_execution(&eid);
        }

        // Active session MUST still be pinned and return its secret.
        let active_secrets: Vec<String> = cache
            .get("thread-active")
            .into_iter()
            .map(|z| z.to_string())
            .collect();
        assert_eq!(active_secrets, vec!["tok-active".to_string()]);

        // Retired storage MUST remain strictly bounded at `MAX_RETAINED_SESSION_SECRETS`.
        assert_eq!(cache.retired.len(), MAX_RETAINED_SESSION_SECRETS);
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
            Some("thread-active".to_string())
        );
        assert!(cache.get("thread-active").is_empty());
    }

    #[test]
    fn shared_session_secrets_preserve_co_referencing_executions_until_last_release() {
        let mut cache = SessionSecretCache::default();
        let exec_a = ExecutionId::new("exec-shared-a").unwrap();
        let exec_b = ExecutionId::new("exec-shared-b").unwrap();

        cache.insert(
            exec_a.clone(),
            "thread-shared".to_string(),
            vec![Zeroizing::new("tok-a".to_string())],
            false,
        );
        cache.insert(
            exec_b.clone(),
            "thread-shared".to_string(),
            vec![Zeroizing::new("tok-b".to_string())],
            false,
        );

        let both: HashSet<String> = cache
            .get("thread-shared")
            .into_iter()
            .map(|z| z.to_string())
            .collect();
        assert!(both.contains("tok-a"));
        assert!(both.contains("tok-b"));

        // Releasing `exec_a` must return `None` and keep `exec_b`'s secret intact.
        assert_eq!(cache.remove_by_execution(&exec_a), None);
        assert!(cache.has_session("thread-shared"));
        let remaining: Vec<String> = cache
            .get("thread-shared")
            .into_iter()
            .map(|z| z.to_string())
            .collect();
        assert_eq!(remaining, vec!["tok-b".to_string()]);

        // Releasing `exec_b` drops the final reference and returns `Some("thread-shared")`.
        assert_eq!(
            cache.remove_by_execution(&exec_b),
            Some("thread-shared".to_string())
        );
        assert!(!cache.has_session("thread-shared"));
        assert!(cache.get("thread-shared").is_empty());
    }
}
