//! Codex `app-server` v2 WebSocket runtime adapter.
//!
//! Speaks the real `codex app-server` v2 JSON-RPC protocol over `tokio-tungstenite` (pure-Rust
//! `rustls`), enforcing `wss://` for all non-loopback hosts while allowing `ws://127.0.0.1` /
//! `localhost` / `[::1]` for local mock tests:
//! - Performs `initialize` request + `initialized` notification handshake on every WebSocket
//!   connection before dispatching RPCs.
//! - Launches isolated runs via `thread/start` followed by `turn/start`.
//! - Polls status via `thread/read` (`includeTurns: true`), reattaches via `thread/resume`, and
//!   verifies cancellation via `turn/interrupt` + `thread/read` (failing closed to `Unknown`).

use std::collections::HashMap;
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
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};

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
    /// Maximum allowed incoming WebSocket message / frame size in bytes.
    pub max_frame_bytes: usize,
}

impl CodexAdapterConfig {
    /// Creates a new configuration targeting `ws_url` with sensible timeouts and bounds.
    pub fn new(ws_url: impl Into<String>) -> Self {
        Self {
            ws_url: ws_url.into(),
            auth_token: None,
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(15),
            max_frame_bytes: DEFAULT_MAX_RESPONSE_BYTES,
        }
    }

    /// Attaches an optional bearer token for WebSocket upgrade authentication.
    pub fn with_auth_token(mut self, token: RuntimeSecret) -> Self {
        self.auth_token = Some(token);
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
        validate_max_response_bytes("codex.max_frame_bytes", self.max_frame_bytes)?;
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
            .field("max_frame_bytes", &self.max_frame_bytes)
            .finish()
    }
}

/// Codex `app-server` runtime adapter communicating over JSON-RPC WebSocket frames.
pub struct CodexAdapter {
    config: CodexAdapterConfig,
    connection: Mutex<Option<CodexWsStream>>,
    idempotency: Mutex<HashMap<String, RuntimeSessionHandle>>,
    active_turns: Mutex<HashMap<String, String>>,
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
            next_rpc_id: AtomicU64::new(1),
        })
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

    /// Sends a single JSON-RPC request frame on `stream` and reads until the matching `rpc_id`
    /// response arrives, skipping interleaved server notifications and server-initiated requests.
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
                        if parsed.get("method").is_some()
                            || parsed.get("id").and_then(Value::as_u64) != Some(rpc_id)
                        {
                            // Unsolicited notification or server-initiated request (even if its
                            // numeric `id` collides with our client `rpc_id` sequence); skip
                            // without failing or desynchronizing this RPC.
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

    async fn read_thread_wire(&self, thread_id: &str) -> Result<CodexThreadWire, RuntimeError> {
        let val = self
            .rpc_call(
                "thread/read",
                json!({
                    "threadId": thread_id,
                    "includeTurns": true,
                }),
                false,
                &[],
            )
            .await
            .map_err(RpcCallError::into_runtime_error)?;
        parse_thread_envelope(val)
    }

    async fn update_turn_cache_and_map_status(
        &self,
        handle: &RuntimeSessionHandle,
        thread: &CodexThreadWire,
    ) -> RuntimeSessionStatus {
        if let Some(in_progress) = latest_in_progress_turn_id(&thread.turns) {
            self.active_turns
                .lock()
                .await
                .insert(handle.session_id.clone(), in_progress);
        }
        let status = map_codex_thread_status(thread);
        if status.is_terminal() {
            self.idempotency
                .lock()
                .await
                .remove(&handle.idempotency_key);
            self.active_turns.lock().await.remove(&handle.session_id);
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
            let mut mcp_entry = Map::new();
            mcp_entry.insert(
                "url".to_string(),
                Value::String(bridge.endpoint_url.clone()),
            );
            mcp_entry.insert(
                "http_headers".to_string(),
                json!({
                    "Authorization": bridge.worker_token.bearer_header_value().as_str(),
                }),
            );
            if !bridge.extra_env.is_empty() {
                let extra_map: Map<String, Value> = bridge
                    .extra_env
                    .iter()
                    .map(|(k, v)| (k.clone(), Value::String(v.clone())))
                    .collect();
                mcp_entry.insert("env".to_string(), Value::Object(extra_map));
            }
            start_params.insert(
                "config".to_string(),
                json!({
                    "mcp_servers": {
                        "dispatch": Value::Object(mcp_entry),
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

        let parsed_thread: CodexThreadEnvelope =
            serde_json::from_value(thread_result).map_err(|err| RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: format!("invalid thread/start response after acceptance: {err}"),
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
                message: format!("invalid turn/start response after acceptance: {err}"),
            })?;
        let turn_id = parsed_turn.turn.id.trim().to_string();
        if turn_id.is_empty() {
            return Err(RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: "turn/start response missing turn.id after acceptance".to_string(),
            });
        }

        let handle = RuntimeSessionHandle {
            session_id: thread_id.clone(),
            execution_id: req.execution_id,
            ticket_id: req.ticket_id,
            agent_id: req.agent_id,
            host_id: req.host_id,
            runtime_kind: RuntimeKind::Codex,
            idempotency_key: req.idempotency_key.clone(),
            profile: req.profile,
        };

        let initial_status = map_codex_turn_status(&parsed_turn.turn);
        if !initial_status.is_terminal() {
            self.active_turns.lock().await.insert(thread_id, turn_id);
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

        match self.read_thread_wire(&handle.session_id).await {
            Ok(thread) => Ok(self.update_turn_cache_and_map_status(handle, &thread).await),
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
                let thread = match self.read_thread_wire(&handle.session_id).await {
                    Ok(t) => t,
                    Err(err) => {
                        return Ok(RuntimeStopVerification::Unknown {
                            reason: err.to_string(),
                        });
                    }
                };
                if let Some(terminal_ver) = verify_thread_already_stopped(&thread) {
                    self.idempotency
                        .lock()
                        .await
                        .remove(&handle.idempotency_key);
                    self.active_turns.lock().await.remove(&handle.session_id);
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

        // 2. Send `turn/interrupt` for `(threadId, turnId)`.
        if let Err(err) = self
            .rpc_call(
                "turn/interrupt",
                json!({
                    "threadId": handle.session_id,
                    "turnId": turn_id,
                }),
                false,
                &[],
            )
            .await
            .map_err(RpcCallError::into_runtime_error)
        {
            return Ok(RuntimeStopVerification::Unknown {
                reason: err.to_string(),
            });
        }

        // 3. Verify termination via `thread/read` (`includeTurns: true`). Only confirm stop when
        //    the thread is no longer active and the latest turn is terminal.
        let verified_thread = match self.read_thread_wire(&handle.session_id).await {
            Ok(t) => t,
            Err(err) => {
                return Ok(RuntimeStopVerification::Unknown {
                    reason: format!("failed verifying codex interrupt via thread/read: {err}"),
                });
            }
        };

        if let Some(ver) = verify_thread_already_stopped(&verified_thread) {
            self.idempotency
                .lock()
                .await
                .remove(&handle.idempotency_key);
            self.active_turns.lock().await.remove(&handle.session_id);
            Ok(ver)
        } else {
            if let Some(in_prog) = latest_in_progress_turn_id(&verified_thread.turns) {
                self.active_turns
                    .lock()
                    .await
                    .insert(handle.session_id.clone(), in_prog);
            }
            Ok(RuntimeStopVerification::Unknown {
                reason: "codex turn still active after turn/interrupt".to_string(),
            })
        }
    }

    async fn reattach(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Codex, handle.runtime_kind)?;
        validate_session_id(RuntimeKind::Codex, &handle.session_id)?;

        match self
            .rpc_call(
                "thread/resume",
                json!({ "threadId": handle.session_id }),
                true,
                &[],
            )
            .await
            .map_err(RpcCallError::into_runtime_error)
        {
            Ok(val) => {
                let thread = parse_thread_envelope(val)?;
                Ok(self.update_turn_cache_and_map_status(handle, &thread).await)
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
        let mut removed_sessions = Vec::new();
        self.idempotency.lock().await.retain(|_, handle| {
            let keep = &handle.execution_id != execution_id;
            if !keep {
                removed_sessions.push(handle.session_id.clone());
            }
            keep
        });
        if !removed_sessions.is_empty() {
            let mut turns = self.active_turns.lock().await;
            for sid in removed_sessions {
                turns.remove(&sid);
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
    error: Option<Value>,
}

fn parse_thread_envelope(val: Value) -> Result<CodexThreadWire, RuntimeError> {
    let env: CodexThreadEnvelope =
        serde_json::from_value(val).map_err(|err| RuntimeError::Protocol {
            runtime: RuntimeKind::Codex,
            message: format!("invalid codex thread payload: {err}"),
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

fn extract_error_text(err: &Option<Value>, fallback: &str) -> String {
    match err {
        Some(Value::String(s)) if !s.trim().is_empty() => s.trim().to_string(),
        Some(Value::Object(map)) => map
            .get("message")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| fallback.to_string()),
        _ => fallback.to_string(),
    }
}

fn map_codex_turn_status(turn: &CodexTurnWire) -> RuntimeSessionStatus {
    match turn.status.as_str() {
        "inProgress" => RuntimeSessionStatus::Running,
        "completed" => RuntimeSessionStatus::Succeeded { summary: None },
        "interrupted" => RuntimeSessionStatus::Cancelled {
            reason: Some("codex turn interrupted".to_string()),
        },
        "failed" => RuntimeSessionStatus::Failed {
            reason: extract_error_text(&turn.error, "codex turn failed"),
        },
        other => RuntimeSessionStatus::Unknown {
            reason: format!("unrecognized codex turn status `{other}`"),
        },
    }
}

fn map_codex_thread_status(thread: &CodexThreadWire) -> RuntimeSessionStatus {
    let status_type = thread.status.as_ref().map(|s| s.kind.as_str());
    let latest_turn = thread.turns.last();

    if status_type == Some("active") || latest_turn.is_some_and(|t| t.status == "inProgress") {
        return RuntimeSessionStatus::Running;
    }
    if status_type == Some("systemError") {
        let reason = thread
            .status
            .as_ref()
            .map(|s| extract_error_text(&s.error, "codex thread system error"))
            .unwrap_or_else(|| "codex thread system error".to_string());
        return RuntimeSessionStatus::Failed { reason };
    }

    if let Some(turn) = latest_turn {
        return map_codex_turn_status(turn);
    }

    match status_type {
        Some("idle") => RuntimeSessionStatus::Running,
        Some("notLoaded") => RuntimeSessionStatus::Disconnected {
            reason: "codex thread is not loaded".to_string(),
        },
        Some(other) => RuntimeSessionStatus::Unknown {
            reason: format!("unrecognized codex thread status `{other}`"),
        },
        None => RuntimeSessionStatus::Unknown {
            reason: "codex thread payload missing status and turns".to_string(),
        },
    }
}

fn verify_thread_already_stopped(thread: &CodexThreadWire) -> Option<RuntimeStopVerification> {
    let status_type = thread.status.as_ref().map(|s| s.kind.as_str());
    if status_type == Some("active") {
        return None;
    }
    if status_type == Some("systemError") {
        let detail = thread
            .status
            .as_ref()
            .map(|s| extract_error_text(&s.error, "codex thread system error"));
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
            detail: Some(extract_error_text(&latest.error, "codex turn failed")),
        }),
        _ => None,
    }
}
