//! Public-contract black-box Rust behavioral regression tests over real loopback TCP HTTP + SSE.
//!
//! Exercises ONLY public HTTP/SSE endpoints and `HarnessProvider` boundaries (zero private
//! internals), running all shared scenarios against `InMemory` ALWAYS and against isolated
//! `PostgreSQL` schemas whenever `TEST_DATABASE_URL` is set (failing loudly when
//! `REQUIRE_POSTGRES_TESTS=1` and `TEST_DATABASE_URL` is unset).
//!
//! Scenarios covered:
//! 1. Chat SSE backlog-to-live handoff + `max(since_seq, Last-Event-ID)` + lag recovery over TCP.
//! 2. Comms `/api/v1/comms/events/stream` snapshot + multi-room live events + reconnect + closure.
//! 3. Atomic approval resolution race (concurrent owner approvals -> single winner & single resume).
//! 4. MCP turn-scoped credential lifecycle (`plan_read_only` no bridge; live turn working token;
//!    revoked on turn completion and interruption -> 401).
//! 5. Queue + Steer + Stop turn identity (gated turn 1 + queued turn 2 + steer targets turn 1 +
//!    cancel queued turn 2 never hits provider + stop preserves partial text + next turn succeeds).
//! 6. Compaction lineage contract (>4 messages: native preserves handle & updates usage, fallback
//!    evicts & creates fresh handle with summary, unavailable returns 503 preserving handle, active
//!    turn returns 409).
//! 7. Durable restart recovery on PostgreSQL (orphaned running turn -> interrupted, queued turn
//!    resumes once, dead approval cannot resume).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use dispatch_core::{
    ActionType, Agent, AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnId, EnvironmentTier,
    ExecutionGuardrails, OrgId, Organization, PolicyScope, Product, ProductId, ProductPolicy,
    ProductStatus, ProjectGuardrails, RepoIdentifier, RuntimeKind, ServerConfig, TargetEnvironment,
    Team, TeamId,
};
use dispatch_server::auth::crypto::{NATIVE_OWNER_TOKEN_PREFIX, hash_native_owner_token};
use dispatch_server::auth::{
    AuthPolicy, AuthService, InMemorySessionStore, InMemoryWorkerTokenStore, OwnerSession,
    SessionKind, SessionStore, system_clock,
};
use dispatch_server::db::{PostgresSessionStore, Repositories, run_migrations};
use dispatch_server::owner::{InMemoryOwnerBackend, OwnerBackend, ProviderSetupService};
use dispatch_server::runtime::{
    ChatApprovalDecision, ChatApprovalRequest, ChatProviderError, ChatProviderTurnOutput,
    ChatProviderTurnRequest, ChatSessionCompactOutput, ChatSessionCompactRequest, ChatTurnEvent,
    HarnessCapabilities, HarnessProvider, HarnessProviderDescriptor, HarnessProviderRegistry,
};
use dispatch_server::{AppState, build_router};
use http::StatusCode;
use serde_json::{Value, json};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc, oneshot, watch};

// ---------------------------------------------------------------------------
// 1. Real TCP SSE Stream Parser & Client (W3C EventSource framing)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
struct SseFrame {
    id: Option<String>,
    event: Option<String>,
    data: String,
}

#[derive(Default)]
struct SseParser {
    buffer: Vec<u8>,
    cur_id: Option<String>,
    cur_event: Option<String>,
    cur_data: Vec<String>,
}

impl SseParser {
    fn feed(&mut self, chunk: &[u8]) -> Vec<SseFrame> {
        self.buffer.extend_from_slice(chunk);
        let mut frames = Vec::new();
        while let Some(pos) = self.buffer.iter().position(|&b| b == b'\n') {
            let mut line_bytes = self.buffer.drain(..=pos).collect::<Vec<u8>>();
            if line_bytes.ends_with(b"\n") {
                line_bytes.pop();
            }
            if line_bytes.ends_with(b"\r") {
                line_bytes.pop();
            }
            let line = String::from_utf8_lossy(&line_bytes);
            if line.is_empty() {
                if !self.cur_data.is_empty() || self.cur_event.is_some() || self.cur_id.is_some() {
                    frames.push(SseFrame {
                        id: self.cur_id.take(),
                        event: self.cur_event.take(),
                        data: std::mem::take(&mut self.cur_data).join("\n"),
                    });
                }
                continue;
            }
            // Ignore SSE comments (e.g. `:keep-alive`).
            if line.starts_with(':') {
                continue;
            }
            let (field, raw_val) = match line.split_once(':') {
                Some((k, v)) => (k, v.strip_prefix(' ').unwrap_or(v)),
                None => (line.as_ref(), ""),
            };
            match field {
                "id" => self.cur_id = Some(raw_val.to_string()),
                "event" => self.cur_event = Some(raw_val.to_string()),
                "data" => self.cur_data.push(raw_val.to_string()),
                _ => {}
            }
        }
        frames
    }
}

struct SseClient {
    resp: reqwest::Response,
    parser: SseParser,
    queued: std::collections::VecDeque<SseFrame>,
}

impl SseClient {
    async fn connect(
        http: &reqwest::Client,
        url: &str,
        bearer: &str,
        last_event_id: Option<&str>,
    ) -> Self {
        let mut req = http
            .get(url)
            .bearer_auth(bearer)
            .header(http::header::ACCEPT, "text/event-stream");
        if let Some(id) = last_event_id {
            req = req.header("Last-Event-ID", id);
        }
        let resp = req.send().await.expect("connect SSE stream");
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "SSE endpoint {url} must return 200 OK"
        );
        let ct = resp
            .headers()
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            ct.contains("text/event-stream"),
            "expected text/event-stream content-type, got {ct}"
        );
        Self {
            resp,
            parser: SseParser::default(),
            queued: std::collections::VecDeque::new(),
        }
    }

    async fn next_event(&mut self, timeout: Duration) -> Option<SseFrame> {
        if let Some(frame) = self.queued.pop_front() {
            return Some(frame);
        }
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                return None;
            }
            match tokio::time::timeout(rem, self.resp.chunk()).await {
                Err(_) => return None,
                Ok(Err(_)) => return None,
                Ok(Ok(None)) => return None,
                Ok(Ok(Some(chunk))) => {
                    for frame in self.parser.feed(&chunk) {
                        self.queued.push_back(frame);
                    }
                    if let Some(frame) = self.queued.pop_front() {
                        return Some(frame);
                    }
                }
            }
        }
    }
}

#[test]
fn sse_parser_handles_split_frames_multi_event_chunks_crlf_and_keepalives() {
    let mut parser = SseParser::default();
    assert!(parser.feed(b":keep-alive\n\nid: 1\nevent: del").is_empty());
    let f1 = parser.feed(b"ta_text\r\ndata: {\"a\":1}\r\n\r\nid: 2\nevent: turn_completed\ndata: line1\ndata: line2\n\n");
    assert_eq!(f1.len(), 2);
    assert_eq!(
        f1[0],
        SseFrame {
            id: Some("1".into()),
            event: Some("delta_text".into()),
            data: r#"{"a":1}"#.into(),
        }
    );
    assert_eq!(
        f1[1],
        SseFrame {
            id: Some("2".into()),
            event: Some("turn_completed".into()),
            data: "line1\nline2".into(),
        }
    );
}

// ---------------------------------------------------------------------------
// 2. Deterministic Gated Behavioral Test HarnessProvider
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompactMode {
    Ok,
    Expired,
    Unavailable,
}

struct GateState {
    reached: bool,
    released: bool,
    reached_notify: Arc<Notify>,
    released_notify: Arc<Notify>,
}

impl GateState {
    fn new() -> Self {
        Self {
            reached: false,
            released: false,
            reached_notify: Arc::new(Notify::new()),
            released_notify: Arc::new(Notify::new()),
        }
    }
}

struct SteerCmd {
    guidance: String,
    ack: oneshot::Sender<Result<(), ChatProviderError>>,
}

struct ActiveTurnCtrl {
    cancel_tx: watch::Sender<Option<String>>,
    steer_tx: mpsc::UnboundedSender<SteerCmd>,
    supports_steer: bool,
}

#[derive(Debug, Clone)]
struct RecordedCall {
    turn_id: String,
    reused: bool,
    thread_id: String,
    had_summary: bool,
    had_mcp_bridge: bool,
    steers: Vec<String>,
    interrupted: bool,
}

struct BehavioralHarnessState {
    gates: StdMutex<HashMap<String, GateState>>,
    calls: StdMutex<Vec<RecordedCall>>,
    active: StdMutex<HashMap<(ChatSessionId, ChatTurnId), ActiveTurnCtrl>>,
    compact_mode: StdMutex<CompactMode>,
    approval_resumes: AtomicUsize,
    next_handle: AtomicU64,
    captured_tokens: StdMutex<HashMap<String, String>>,
}

impl BehavioralHarnessState {
    fn new() -> Self {
        Self {
            gates: StdMutex::new(HashMap::new()),
            calls: StdMutex::new(Vec::new()),
            active: StdMutex::new(HashMap::new()),
            compact_mode: StdMutex::new(CompactMode::Ok),
            approval_resumes: AtomicUsize::new(0),
            next_handle: AtomicU64::new(1),
            captured_tokens: StdMutex::new(HashMap::new()),
        }
    }

    fn mark_reached(&self, name: &str) {
        let mut map = self.gates.lock().unwrap();
        let entry = map.entry(name.to_string()).or_insert_with(GateState::new);
        entry.reached = true;
        entry.reached_notify.notify_waiters();
    }

    fn release(&self, name: &str) {
        let mut map = self.gates.lock().unwrap();
        let entry = map.entry(name.to_string()).or_insert_with(GateState::new);
        entry.released = true;
        entry.released_notify.notify_waiters();
    }

    async fn wait_reached(&self, name: &str, timeout: Duration) {
        let notify = {
            let mut map = self.gates.lock().unwrap();
            let entry = map.entry(name.to_string()).or_insert_with(GateState::new);
            if entry.reached {
                return;
            }
            Arc::clone(&entry.reached_notify)
        };
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let fut = notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            if self
                .gates
                .lock()
                .unwrap()
                .get(name)
                .is_some_and(|e| e.reached)
            {
                return;
            }
            tokio::select! {
                () = &mut fut => {}
                () = tokio::time::sleep_until(deadline) => {
                    panic!("timed out waiting for gate `{name}` to be reached");
                }
            }
        }
    }

    async fn wait_released(&self, name: &str) {
        let notify = {
            let mut map = self.gates.lock().unwrap();
            let entry = map.entry(name.to_string()).or_insert_with(GateState::new);
            if entry.released {
                return;
            }
            Arc::clone(&entry.released_notify)
        };
        loop {
            let fut = notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            if self
                .gates
                .lock()
                .unwrap()
                .get(name)
                .is_some_and(|e| e.released)
            {
                return;
            }
            fut.await;
        }
    }

    fn set_compact_mode(&self, mode: CompactMode) {
        *self.compact_mode.lock().unwrap() = mode;
    }

    fn calls(&self) -> Vec<RecordedCall> {
        self.calls.lock().unwrap().clone()
    }

    fn captured_token(&self, gate: &str) -> Option<String> {
        self.captured_tokens.lock().unwrap().get(gate).cloned()
    }
}

struct BehavioralProvider {
    runtime_kind: RuntimeKind,
    state: Arc<BehavioralHarnessState>,
}

impl BehavioralProvider {
    fn new(runtime_kind: RuntimeKind, state: Arc<BehavioralHarnessState>) -> Self {
        Self {
            runtime_kind,
            state,
        }
    }

    fn caps(&self) -> HarnessCapabilities {
        match self.runtime_kind {
            RuntimeKind::Codex => HarnessCapabilities {
                supports_streaming: true,
                supports_session_resume: true,
                supports_mcp: true,
                supports_steer: true,
                supports_interrupt: true,
                supports_worktree_edits: true,
                supports_native_compact: true,
            },
            RuntimeKind::Antigravity => HarnessCapabilities {
                supports_streaming: true,
                supports_session_resume: true,
                supports_mcp: true,
                supports_steer: true,
                supports_interrupt: true,
                supports_worktree_edits: true,
                supports_native_compact: false,
            },
            RuntimeKind::CursorCloud => HarnessCapabilities {
                supports_streaming: true,
                supports_session_resume: true,
                supports_mcp: true,
                supports_steer: false,
                supports_interrupt: true,
                supports_worktree_edits: true,
                supports_native_compact: false,
            },
        }
    }
}

struct ActiveDropGuard {
    state: Arc<BehavioralHarnessState>,
    key: (ChatSessionId, ChatTurnId),
}

impl Drop for ActiveDropGuard {
    fn drop(&mut self) {
        self.state.active.lock().unwrap().remove(&self.key);
    }
}

#[async_trait]
impl HarnessProvider for BehavioralProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        self.runtime_kind
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        HarnessProviderDescriptor {
            runtime_kind: self.runtime_kind,
            provider_id: format!("behav-{:?}", self.runtime_kind).to_ascii_lowercase(),
            display_name: format!("Behavioral {:?}", self.runtime_kind),
            configured: true,
            models: vec!["behav-model-1".to_string()],
            capabilities: self.caps(),
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        let caps = self.caps();
        let (thread_id, reused) = match req
            .existing_handle
            .as_ref()
            .and_then(|h| h.get("thread_id"))
            .and_then(Value::as_str)
        {
            Some(tid) if !tid.is_empty() => (tid.to_string(), true),
            _ => (
                format!(
                    "thr_{}",
                    self.state.next_handle.fetch_add(1, Ordering::SeqCst)
                ),
                false,
            ),
        };
        let had_summary = req
            .history
            .iter()
            .any(|(role, text)| role == "system" && text.to_ascii_lowercase().contains("compact"));
        let mcp_token = req
            .mcp_bridge
            .as_ref()
            .map(|b| b.worker_token.expose().to_string());

        let turn_id_str = req.turn_id.as_str().to_string();
        let prompt_str = if req.mcp_bridge.as_ref().is_some_and(|b| b.comms_room_scoped)
            || req.prompt.contains("Recent transcript:\n")
        {
            req.history
                .last()
                .map(|(_, body)| body.trim().to_string())
                .unwrap_or_else(|| req.prompt.trim().to_string())
        } else {
            req.prompt.trim().to_string()
        };

        {
            let mut calls = self.state.calls.lock().unwrap();
            calls.push(RecordedCall {
                turn_id: turn_id_str.clone(),
                reused,
                thread_id: thread_id.clone(),
                had_summary,
                had_mcp_bridge: req.mcp_bridge.is_some(),
                steers: Vec::new(),
                interrupted: false,
            });
        }

        let (cancel_tx, mut cancel_rx) = watch::channel::<Option<String>>(None);
        let (steer_tx, mut steer_rx) = mpsc::unbounded_channel::<SteerCmd>();
        let key = (req.session_id.clone(), req.turn_id.clone());
        self.state.active.lock().unwrap().insert(
            key.clone(),
            ActiveTurnCtrl {
                cancel_tx,
                steer_tx,
                supports_steer: caps.supports_steer,
            },
        );
        let _guard = ActiveDropGuard {
            state: Arc::clone(&self.state),
            key,
        };

        let _ = event_tx
            .send(ChatTurnEvent::TurnStarted {
                runtime_kind: self.runtime_kind,
                model: Some("behav-model-1".to_string()),
                resumed_session: reused,
            })
            .await;

        let handle_json = json!({ "provider": "behavioral", "thread_id": thread_id });
        let mut accumulated = String::new();

        if let Some(rest) = prompt_str.strip_prefix("stream:") {
            let mut parts = rest.splitn(2, ':');
            let gate = parts.next().unwrap();
            let chunks: Vec<&str> = parts.next().unwrap_or("a|b").split('|').collect();
            if let Some((first, tail)) = chunks.split_first() {
                let _ = event_tx
                    .send(ChatTurnEvent::DeltaText {
                        delta: (*first).to_string(),
                    })
                    .await;
                accumulated.push_str(first);
                self.state.mark_reached(gate);
                self.state.wait_released(gate).await;
                for c in tail {
                    let _ = event_tx
                        .send(ChatTurnEvent::DeltaText {
                            delta: (*c).to_string(),
                        })
                        .await;
                    accumulated.push_str(c);
                }
            }
        } else if let Some(rest) = prompt_str.strip_prefix("burst:") {
            let mut parts = rest.splitn(2, ':');
            let gate = parts.next().unwrap();
            let count: usize = parts.next().and_then(|n| n.parse().ok()).unwrap_or(140);
            self.state.mark_reached(gate);
            self.state.wait_released(gate).await;
            for i in 0..count {
                let cid = format!("burst_call_{i}");
                let _ = event_tx
                    .send(ChatTurnEvent::ToolCallStarted {
                        call_id: cid.clone(),
                        tool_name: "burst_op".to_string(),
                        summary: Some(format!("step {i}")),
                    })
                    .await;
                let _ = event_tx
                    .send(ChatTurnEvent::ToolCallCompleted {
                        call_id: cid,
                        tool_name: "burst_op".to_string(),
                        succeeded: true,
                        summary: Some(format!("done {i}")),
                    })
                    .await;
            }
            let text = format!("BURST_DONE:{count}");
            let _ = event_tx
                .send(ChatTurnEvent::DeltaText {
                    delta: text.clone(),
                })
                .await;
            accumulated.push_str(&text);
        } else if let Some(action) = prompt_str.strip_prefix("approval:") {
            let bridge = req.approval_bridge.expect("approval_bridge");
            let mut pending = bridge
                .request_approval(ChatApprovalRequest {
                    action: ActionType::RunTests,
                    summary: format!("Run command: {action}"),
                    repository: req.repository.clone(),
                })
                .await
                .expect("pending approval card created");
            if let Some(gate) = action.strip_prefix("gate=") {
                self.state.mark_reached(gate);
            }
            let decision = pending.receiver_mut().await;
            let _ = pending.take_waiter();
            let _ = bridge.on_approval_wait_finished().await;
            self.state.approval_resumes.fetch_add(1, Ordering::SeqCst);
            let text = match decision {
                Ok(ChatApprovalDecision::Approved { resolution, .. }) => {
                    format!("APPROVED:{resolution}")
                }
                Ok(ChatApprovalDecision::Rejected { resolution, .. }) => {
                    format!("REJECTED:{resolution}")
                }
                Err(_) => "REJECTED:closed".to_string(),
            };
            let _ = event_tx
                .send(ChatTurnEvent::DeltaText {
                    delta: text.clone(),
                })
                .await;
            accumulated.push_str(&text);
        } else if let Some(gate) = prompt_str.strip_prefix("mcp_probe:") {
            if let Some(tok) = mcp_token {
                self.state
                    .captured_tokens
                    .lock()
                    .unwrap()
                    .insert(gate.to_string(), tok);
            }
            let _ = event_tx
                .send(ChatTurnEvent::DeltaText {
                    delta: "PROBING".to_string(),
                })
                .await;
            accumulated.push_str("PROBING");
            self.state.mark_reached(gate);
            tokio::select! {
                () = self.state.wait_released(gate) => {
                    let _ = event_tx
                        .send(ChatTurnEvent::DeltaText {
                            delta: ":DONE".to_string(),
                        })
                        .await;
                    accumulated.push_str(":DONE");
                }
                _ = cancel_rx.changed() => {
                    let reason = cancel_rx.borrow().clone().unwrap_or_else(|| "interrupted".into());
                    for c in self.state.calls.lock().unwrap().iter_mut() {
                        if c.turn_id == turn_id_str {
                            c.interrupted = true;
                        }
                    }
                    return Err(ChatProviderError::Interrupted {
                        partial_text: Some(accumulated),
                        reason,
                    });
                }
            }
        } else if let Some(gate) = prompt_str.strip_prefix("hold_steer:") {
            let _ = event_tx
                .send(ChatTurnEvent::DeltaText {
                    delta: "Working...".to_string(),
                })
                .await;
            accumulated.push_str("Working...");
            self.state.mark_reached(gate);
            loop {
                tokio::select! {
                    Some(cmd) = steer_rx.recv() => {
                        for c in self.state.calls.lock().unwrap().iter_mut() {
                            if c.turn_id == turn_id_str {
                                c.steers.push(cmd.guidance.clone());
                            }
                        }
                        let delta = format!(" STEERED:{}", cmd.guidance);
                        let _ = event_tx
                            .send(ChatTurnEvent::DeltaText {
                                delta: delta.clone(),
                            })
                            .await;
                        accumulated.push_str(&delta);
                        let _ = cmd.ack.send(Ok(()));
                    }
                    _ = cancel_rx.changed() => {
                        let reason = cancel_rx.borrow().clone().unwrap_or_else(|| "interrupted".into());
                        for c in self.state.calls.lock().unwrap().iter_mut() {
                            if c.turn_id == turn_id_str {
                                c.interrupted = true;
                            }
                        }
                        return Err(ChatProviderError::Interrupted {
                            partial_text: Some(accumulated),
                            reason,
                        });
                    }
                    () = self.state.wait_released(gate) => {
                        let _ = event_tx
                            .send(ChatTurnEvent::DeltaText {
                                delta: " DONE".to_string(),
                            })
                            .await;
                        accumulated.push_str(" DONE");
                        break;
                    }
                }
            }
        } else if prompt_str == "handle" {
            let text = format!(
                "HANDLE:{thread_id} ({}) SUMMARY:{}",
                if reused { "REUSED" } else { "FRESH" },
                if had_summary { "yes" } else { "no" }
            );
            let _ = event_tx
                .send(ChatTurnEvent::DeltaText {
                    delta: text.clone(),
                })
                .await;
            accumulated.push_str(&text);
        } else {
            let text = format!("ACK:{prompt_str}");
            let _ = event_tx
                .send(ChatTurnEvent::DeltaText {
                    delta: text.clone(),
                })
                .await;
            accumulated.push_str(&text);
        }

        let _ = event_tx
            .send(ChatTurnEvent::ContextUsageUpdated {
                used_tokens: 9_000,
                max_tokens: 200_000,
            })
            .await;

        Ok(ChatProviderTurnOutput {
            new_handle: Some(handle_json),
            final_text: Some(accumulated),
            model: Some("behav-model-1".to_string()),
            interrupted: false,
        })
    }

    async fn steer_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError> {
        if !self.caps().supports_steer {
            return Err(ChatProviderError::UnsupportedCapability("steer_turn"));
        }
        let tx = {
            let map = self.state.active.lock().unwrap();
            let Some(ctrl) = map.get(&(session_id.clone(), turn_id.clone())) else {
                return Err(ChatProviderError::TurnNotRunning);
            };
            if !ctrl.supports_steer {
                return Err(ChatProviderError::UnsupportedCapability("steer_turn"));
            }
            ctrl.steer_tx.clone()
        };
        let (ack_tx, ack_rx) = oneshot::channel();
        tx.send(SteerCmd {
            guidance: guidance.to_string(),
            ack: ack_tx,
        })
        .map_err(|_| ChatProviderError::TurnNotRunning)?;
        ack_rx
            .await
            .unwrap_or(Err(ChatProviderError::TurnNotRunning))
    }

    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError> {
        let map = self.state.active.lock().unwrap();
        let Some(ctrl) = map.get(&(session_id.clone(), turn_id.clone())) else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        let _ = ctrl.cancel_tx.send(Some(reason.to_string()));
        Ok(())
    }

    async fn compact_session(
        &self,
        req: ChatSessionCompactRequest,
    ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
        if !self.caps().supports_native_compact {
            return Err(ChatProviderError::UnsupportedCapability("compact_session"));
        }
        match *self.state.compact_mode.lock().unwrap() {
            CompactMode::Ok => Ok(ChatSessionCompactOutput {
                updated_handle: Some(req.existing_handle),
                used_tokens: Some(1_200),
                max_tokens: Some(200_000),
            }),
            CompactMode::Expired => Err(ChatProviderError::HandleExpired {
                reason: "simulated handle expired".to_string(),
            }),
            CompactMode::Unavailable => Err(ChatProviderError::Unavailable {
                reason: "simulated compact unavailable".to_string(),
                retryable: true,
            }),
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Dual-Backend Test Context (InMemory ALWAYS + PostgreSQL when configured)
// ---------------------------------------------------------------------------

fn test_database_url() -> Option<String> {
    match std::env::var("TEST_DATABASE_URL") {
        Ok(url) if !url.trim().is_empty() => Some(url.trim().to_string()),
        _ => {
            if std::env::var("REQUIRE_POSTGRES_TESTS").as_deref() == Ok("1") {
                panic!(
                    "REQUIRE_POSTGRES_TESTS=1 is set, but TEST_DATABASE_URL is missing or empty"
                );
            }
            None
        }
    }
}

struct TestDb {
    admin_pool: PgPool,
    pool: PgPool,
    schema: String,
}

impl TestDb {
    async fn setup() -> Option<Self> {
        let url = test_database_url()?;
        let schema = format!("dispatch_behav_{:016x}", rand::random::<u64>());
        let admin_pool = PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(10))
            .connect(&url)
            .await
            .expect("connect admin pool to TEST_DATABASE_URL");
        sqlx::query(&format!(r#"CREATE SCHEMA "{schema}""#))
            .execute(&admin_pool)
            .await
            .expect("create isolated behavioral test schema");

        let schema_for_hook = schema.clone();
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .acquire_timeout(Duration::from_secs(10))
            .after_connect(move |conn, _meta| {
                let stmt = format!(r#"SET search_path TO "{schema_for_hook}""#);
                Box::pin(async move {
                    sqlx::query(&stmt).execute(conn).await?;
                    Ok(())
                })
            })
            .connect(&url)
            .await
            .expect("connect schema-scoped pool");

        run_migrations(&pool)
            .await
            .expect("run PostgreSQL migrations");

        Some(Self {
            admin_pool,
            pool,
            schema,
        })
    }

    async fn cleanup(self) {
        self.pool.close().await;
        let _ = sqlx::query(&format!(
            r#"DROP SCHEMA IF EXISTS "{}" CASCADE"#,
            self.schema
        ))
        .execute(&self.admin_pool)
        .await;
        self.admin_pool.close().await;
    }
}

#[derive(Clone, Copy)]
enum BackendKind {
    InMemory,
    Postgres,
}

struct TestContext {
    base_url: String,
    owner_bearer: String,
    agent_codex: AgentId,
    agent_antigravity: AgentId,
    agent_cursor: AgentId,
    product_id: ProductId,
    harness: Arc<BehavioralHarnessState>,
    http: reqwest::Client,
    state: AppState,
    shutdown_tx: watch::Sender<bool>,
    server_task: tokio::task::JoinHandle<()>,
    pg_db: Option<TestDb>,
}

fn build_provider_registry(harness: &Arc<BehavioralHarnessState>) -> HarnessProviderRegistry {
    let mut reg = HarnessProviderRegistry::new();
    for kind in [
        RuntimeKind::Codex,
        RuntimeKind::Antigravity,
        RuntimeKind::CursorCloud,
    ] {
        reg.register(Arc::new(BehavioralProvider::new(kind, Arc::clone(harness))));
    }
    reg
}

fn sample_policy_scope() -> PolicyScope {
    PolicyScope::new(
        [RepoIdentifier::parse("acme/dispatch").unwrap()],
        [TargetEnvironment::new("dev-sandbox", EnvironmentTier::Development).unwrap()],
        [
            ActionType::ReadRepo,
            ActionType::RunTests,
            ActionType::OpenPullRequest,
        ],
    )
    .unwrap()
}

impl TestContext {
    async fn start(kind: BackendKind) -> Option<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback listener");
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");

        let mut env = HashMap::new();
        env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
        env.insert("DISPATCH_PUBLIC_URL".into(), base_url.clone());
        env.insert("DISPATCH_WEB_ORIGIN".into(), base_url.clone());
        let config = Arc::new(ServerConfig::from_map(&env).expect("valid server config"));

        let org_id = OrgId::new("org_behav").unwrap();
        let team_id = TeamId::new("team_behav").unwrap();
        let product_id = ProductId::new("prod_dispatch").unwrap();
        let agent_codex = AgentId::new("agent_codex").unwrap();
        let agent_antigravity = AgentId::new("agent_antigravity").unwrap();
        let agent_cursor = AgentId::new("agent_cursor").unwrap();

        let org = Organization::new(org_id.clone(), "Behavioral Org", "behav-org").unwrap();
        let team = Team::new(team_id.clone(), org_id.clone(), "Core", "CORE").unwrap();
        let prod = Product::new(
            product_id.clone(),
            org_id.clone(),
            "Dispatch",
            "dispatch",
            "",
            ProductStatus::Active,
        )
        .unwrap();
        let policy = ProductPolicy {
            org_id: org_id.clone(),
            product_id: product_id.clone(),
            scope: sample_policy_scope(),
            execution_guardrails: ExecutionGuardrails::default(),
            project_guardrails: ProjectGuardrails::default(),
        };
        let a_codex = Agent::new(
            agent_codex.clone(),
            org_id.clone(),
            team_id.clone(),
            "Codex Builder",
            "engineer",
            RuntimeKind::Codex,
        )
        .unwrap()
        .with_chat_autonomy_mode(ChatAutonomyMode::ApprovalRequired);
        let a_agy = Agent::new(
            agent_antigravity.clone(),
            org_id.clone(),
            team_id.clone(),
            "Antigravity Reviewer",
            "reviewer",
            RuntimeKind::Antigravity,
        )
        .unwrap()
        .with_chat_autonomy_mode(ChatAutonomyMode::ApprovalRequired);
        let a_cur = Agent::new(
            agent_cursor.clone(),
            org_id.clone(),
            team_id.clone(),
            "Cursor Specialist",
            "specialist",
            RuntimeKind::CursorCloud,
        )
        .unwrap()
        .with_chat_autonomy_mode(ChatAutonomyMode::ApprovalRequired);

        let now = Utc::now();
        let owner_bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}behav_owner_token_001");
        let owner_session = OwnerSession::new(
            "sess_behav_owner".to_string(),
            hash_native_owner_token(&owner_bearer),
            SessionKind::NativeBearer,
            "owner-sub-behav".to_string(),
            Some("owner@example.org".to_string()),
            Some("Owner".to_string()),
            None,
            now,
            now + ChronoDuration::hours(4),
        );

        let harness = Arc::new(BehavioralHarnessState::new());
        let registry = build_provider_registry(&harness);
        let providers = ProviderSetupService::in_memory_default();

        let (state, pg_db) = match kind {
            BackendKind::InMemory => {
                let sessions = Arc::new(InMemorySessionStore::new());
                sessions.create(owner_session).await.unwrap();
                let auth = AuthService::new(
                    Arc::clone(&config),
                    sessions,
                    Arc::new(InMemoryWorkerTokenStore::new()),
                    AuthPolicy::default(),
                    system_clock(),
                );
                let mem = Arc::new(InMemoryOwnerBackend::new());
                mem.seed_organization(org).await.unwrap();
                mem.seed_team(team).await.unwrap();
                mem.seed_product(prod).await;
                mem.seed_product_policy(policy).await;
                mem.seed_agent(a_codex).await.unwrap();
                mem.seed_agent(a_agy).await.unwrap();
                mem.seed_agent(a_cur).await.unwrap();

                let state = AppState::with_auth(config, auth)
                    .with_owner_backend(mem as Arc<dyn OwnerBackend>)
                    .with_provider_setup_service(providers)
                    .with_chat_provider_registry(registry);
                (state, None)
            }
            BackendKind::Postgres => {
                let db = TestDb::setup().await?;
                let repos = Repositories::new(db.pool.clone());
                repos.roster().create_organization(&org).await.unwrap();
                repos.roster().create_team(&team).await.unwrap();
                repos.policy().upsert_product(&prod).await.unwrap();
                repos.policy().upsert_product_policy(&policy).await.unwrap();
                let sessions = PostgresSessionStore::new(db.pool.clone());
                sessions.create(owner_session).await.unwrap();

                let state = AppState::with_postgres(config, db.pool.clone())
                    .with_provider_setup_service(providers)
                    .with_chat_provider_registry(registry);
                state
                    .owner
                    .backend()
                    .create_agent(&a_codex, None, None)
                    .await
                    .unwrap();
                state
                    .owner
                    .backend()
                    .create_agent(&a_agy, None, None)
                    .await
                    .unwrap();
                state
                    .owner
                    .backend()
                    .create_agent(&a_cur, None, None)
                    .await
                    .unwrap();
                (state, Some(db))
            }
        };

        let router = build_router(state.clone()).expect("build router");
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    while !*shutdown_rx.borrow() {
                        if shutdown_rx.changed().await.is_err() {
                            break;
                        }
                    }
                })
                .await;
        });

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap();

        Some(Self {
            base_url,
            owner_bearer,
            agent_codex,
            agent_antigravity,
            agent_cursor,
            product_id,
            harness,
            http,
            state,
            shutdown_tx,
            server_task,
            pg_db,
        })
    }

    async fn create_session(
        &self,
        agent_id: &AgentId,
        autonomy_mode: &str,
        product_id: Option<&ProductId>,
    ) -> String {
        let mut payload = json!({
            "agent_id": agent_id.as_str(),
            "title": "Behavioral Test Session",
            "autonomy_override": autonomy_mode,
        });
        if let Some(pid) = product_id {
            payload["scope_kind"] = json!("product");
            payload["product_id"] = json!(pid.as_str());
        }
        let resp = self
            .http
            .post(format!("{}/api/v1/chat/sessions", self.base_url))
            .bearer_auth(&self.owner_bearer)
            .json(&payload)
            .send()
            .await
            .expect("POST /chat/sessions");
        assert_eq!(resp.status(), StatusCode::CREATED);
        let body: Value = resp.json().await.unwrap();
        body["session"]["id"].as_str().unwrap().to_string()
    }

    async fn submit_turn(&self, session_id: &str, content: &str) -> Value {
        let resp = self
            .http
            .post(format!(
                "{}/api/v1/chat/sessions/{session_id}/turns",
                self.base_url
            ))
            .bearer_auth(&self.owner_bearer)
            .json(&json!({ "content": content }))
            .send()
            .await
            .expect("POST /turns");
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        resp.json().await.unwrap()
    }

    async fn wait_turn_terminal(&self, session_id: &str, turn_id: &str) -> Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let body: Value = self
                .http
                .get(format!(
                    "{}/api/v1/chat/sessions/{session_id}/turns",
                    self.base_url
                ))
                .bearer_auth(&self.owner_bearer)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if let Some(t) = body["turns"]
                .as_array()
                .and_then(|arr| arr.iter().find(|t| t["id"].as_str() == Some(turn_id)))
                && matches!(
                    t["status"].as_str(),
                    Some("completed" | "failed" | "interrupted")
                )
            {
                return t.clone();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for turn {turn_id}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        self.state.comms_runtime.shutdown();
        self.state.chat_runtime.shutdown();
        self.state.hosts.shutdown_all().await;
        self.state.providers.shutdown_all().await;
        let _ = self.server_task.await;
        if let Some(db) = self.pg_db {
            db.cleanup().await;
        }
    }
}

// ---------------------------------------------------------------------------
// Scenario 1: Chat SSE Backlog-to-Live Handoff + max(since_seq, Last-Event-ID) + Lag Recovery
// ---------------------------------------------------------------------------

async fn scenario_chat_sse_handoff_resume_and_lag(ctx: &TestContext) {
    let sid = ctx
        .create_session(&ctx.agent_codex, "approval_required", None)
        .await;

    // Turn 1: complete cleanly to populate backlog.
    let t1 = ctx.submit_turn(&sid, "hello world").await;
    let t1_id = t1["turn"]["id"].as_str().unwrap().to_string();
    assert_eq!(
        ctx.wait_turn_terminal(&sid, &t1_id).await["status"],
        "completed"
    );

    // Stream 1 from since_seq=0 reads full ordered unique backlog.
    let mut sse1 = SseClient::connect(
        &ctx.http,
        &format!(
            "{}/api/v1/chat/sessions/{sid}/stream?since_seq=0",
            ctx.base_url
        ),
        &ctx.owner_bearer,
        None,
    )
    .await;
    let mut t1_seqs = Vec::new();
    while let Some(frame) = sse1.next_event(Duration::from_secs(3)).await {
        let payload: Value = serde_json::from_str(&frame.data).expect("valid SSE json");
        let seq = payload["seq"].as_i64().expect("seq");
        assert_eq!(frame.id.as_deref(), Some(seq.to_string().as_str()));
        t1_seqs.push(seq);
        if frame.event.as_deref() == Some("turn_completed")
            && payload["turn_id"].as_str() == Some(&t1_id)
        {
            break;
        }
    }
    assert!(t1_seqs.len() >= 2);
    for w in t1_seqs.windows(2) {
        assert_eq!(w[1], w[0] + 1, "Turn 1 seq must be strictly contiguous");
    }
    let last_t1_seq = *t1_seqs.last().unwrap();
    drop(sse1);

    // Turn 2: gated stream so initial events sit in backlog while remaining arrive live!
    let t2 = ctx
        .submit_turn(&sid, "stream:sse_g1:part1|part2|part3")
        .await;
    let t2_id = t2["turn"]["id"].as_str().unwrap().to_string();
    ctx.harness
        .wait_reached("sse_g1", Duration::from_secs(5))
        .await;

    // Stream 2: since_seq=0 + Last-Event-ID=last_t1_seq => max() == last_t1_seq!
    let mut sse2 = SseClient::connect(
        &ctx.http,
        &format!(
            "{}/api/v1/chat/sessions/{sid}/stream?since_seq=0",
            ctx.base_url
        ),
        &ctx.owner_bearer,
        Some(&last_t1_seq.to_string()),
    )
    .await;

    // Release gate AFTER connecting so backlog-to-live handoff runs across real TCP.
    ctx.harness.release("sse_g1");

    let mut t2_seqs = Vec::new();
    let mut seen_t2_seqs = HashSet::new();
    let mut saw_completed = false;
    while let Some(frame) = sse2.next_event(Duration::from_secs(5)).await {
        let payload: Value = serde_json::from_str(&frame.data).expect("valid SSE json");
        let seq = payload["seq"].as_i64().unwrap();
        assert!(
            seq > last_t1_seq,
            "Last-Event-ID={last_t1_seq} must filter out Turn 1 events, got seq={seq}"
        );
        assert!(seen_t2_seqs.insert(seq), "duplicate SSE seq={seq}");
        t2_seqs.push(seq);
        if frame.event.as_deref() == Some("turn_completed")
            && payload["turn_id"].as_str() == Some(&t2_id)
        {
            saw_completed = true;
            break;
        }
    }
    assert!(saw_completed, "must observe Turn 2 turn_completed live");
    assert_eq!(t2_seqs[0], last_t1_seq + 1);
    for w in t2_seqs.windows(2) {
        assert_eq!(w[1], w[0] + 1, "backlog-to-live seq must have zero gaps");
    }
    let last_t2_seq = *t2_seqs.last().unwrap();
    drop(sse2);

    // Stream 3: since_seq=last_t1_seq + Last-Event-ID=1 => max() == last_t1_seq!
    let mut sse3 = SseClient::connect(
        &ctx.http,
        &format!(
            "{}/api/v1/chat/sessions/{sid}/stream?since_seq={last_t1_seq}",
            ctx.base_url
        ),
        &ctx.owner_bearer,
        Some("1"),
    )
    .await;
    let first_f3 = sse3
        .next_event(Duration::from_secs(3))
        .await
        .expect("at least one Turn 2 event");
    let first_seq3 = serde_json::from_str::<Value>(&first_f3.data).unwrap()["seq"]
        .as_i64()
        .unwrap();
    assert_eq!(
        first_seq3,
        last_t1_seq + 1,
        "since_seq must dominate smaller Last-Event-ID"
    );
    drop(sse3);

    // Lag recovery: open SSE at last_t2_seq, burst 140 tool call pairs (280 events > 256 bus cap)
    // before reading, then verify all events arrive strictly contiguous with zero gaps.
    let mut sse_lag = SseClient::connect(
        &ctx.http,
        &format!(
            "{}/api/v1/chat/sessions/{sid}/stream?since_seq={last_t2_seq}",
            ctx.base_url
        ),
        &ctx.owner_bearer,
        None,
    )
    .await;
    let t3 = ctx.submit_turn(&sid, "burst:lag_g1:140").await;
    let t3_id = t3["turn"]["id"].as_str().unwrap().to_string();
    ctx.harness
        .wait_reached("lag_g1", Duration::from_secs(5))
        .await;
    ctx.harness.release("lag_g1");
    assert_eq!(
        ctx.wait_turn_terminal(&sid, &t3_id).await["status"],
        "completed"
    );

    let mut lag_seqs = Vec::new();
    let mut lag_completed = false;
    while let Some(frame) = sse_lag.next_event(Duration::from_secs(5)).await {
        let payload: Value = serde_json::from_str(&frame.data).unwrap();
        let seq = payload["seq"].as_i64().unwrap();
        lag_seqs.push(seq);
        if frame.event.as_deref() == Some("turn_completed")
            && payload["turn_id"].as_str() == Some(&t3_id)
        {
            lag_completed = true;
            break;
        }
    }
    assert!(
        lag_completed,
        "lagged SSE client must recover through turn_completed"
    );
    assert!(
        lag_seqs.len() >= 280,
        "expected >= 280 burst events, got {}",
        lag_seqs.len()
    );
    assert_eq!(lag_seqs[0], last_t2_seq + 1);
    for w in lag_seqs.windows(2) {
        assert_eq!(
            w[1],
            w[0] + 1,
            "lag recovery must have zero gaps or duplicates"
        );
    }
}

// ---------------------------------------------------------------------------
// Scenario 2: Comms SSE Snapshot + Multi-Room Live Events + Reconnect + Closure
// ---------------------------------------------------------------------------

async fn scenario_comms_sse_multi_room_and_closure(ctx: &TestContext) {
    let create_room = |title: &str, participants: Vec<&str>| {
        let url = format!("{}/api/v1/comms/rooms", ctx.base_url);
        let http = ctx.http.clone();
        let token = ctx.owner_bearer.clone();
        let title = title.to_string();
        let participants: Vec<String> = participants.into_iter().map(str::to_string).collect();
        async move {
            let resp = http
                .post(url)
                .bearer_auth(token)
                .json(&json!({
                    "title": title,
                    "topic": "Behavioral SSE verification",
                    "participant_agent_ids": participants,
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::CREATED);
            let body: Value = resp.json().await.unwrap();
            body["room"]["id"].as_str().unwrap().to_string()
        }
    };

    let room_a = create_room(
        "Room Alpha",
        vec![ctx.agent_codex.as_str(), ctx.agent_antigravity.as_str()],
    )
    .await;
    let room_b = create_room(
        "Room Beta",
        vec![ctx.agent_codex.as_str(), ctx.agent_cursor.as_str()],
    )
    .await;

    let mut sse1 = SseClient::connect(
        &ctx.http,
        &format!("{}/api/v1/comms/events/stream", ctx.base_url),
        &ctx.owner_bearer,
        None,
    )
    .await;

    let mut snapshot_rooms = HashSet::new();
    while snapshot_rooms.len() < 2 {
        let frame = sse1
            .next_event(Duration::from_secs(3))
            .await
            .expect("initial room_snapshot frame");
        assert_eq!(frame.event.as_deref(), Some("room_snapshot"));
        let ev: Value = serde_json::from_str(&frame.data).unwrap();
        snapshot_rooms.insert(ev["room_id"].as_str().unwrap().to_string());
    }
    assert!(snapshot_rooms.contains(&room_a));
    assert!(snapshot_rooms.contains(&room_b));

    // Trigger live turns in both rooms.
    for (rid, msg) in [(&room_a, "Hello Room Alpha"), (&room_b, "Hello Room Beta")] {
        let post_resp = ctx
            .http
            .post(format!(
                "{}/api/v1/comms/rooms/{rid}/messages",
                ctx.base_url
            ))
            .bearer_auth(&ctx.owner_bearer)
            .json(&json!({
                "content": msg,
                "mentioned_agent_ids": [ctx.agent_codex.as_str()],
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(post_resp.status(), StatusCode::CREATED);
    }

    let mut completed_rooms = HashSet::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while completed_rooms.len() < 2 && tokio::time::Instant::now() < deadline {
        if let Some(frame) = sse1.next_event(Duration::from_secs(3)).await {
            let ev: Value = serde_json::from_str(&frame.data).unwrap();
            if frame.event.as_deref() == Some("turn_completed") {
                completed_rooms.insert(ev["room_id"].as_str().unwrap().to_string());
            }
        }
    }
    assert!(completed_rooms.contains(&room_a));
    assert!(completed_rooms.contains(&room_b));
    drop(sse1);

    // Reconnect and verify updated room snapshots + live room closure.
    let mut sse2 = SseClient::connect(
        &ctx.http,
        &format!("{}/api/v1/comms/events/stream", ctx.base_url),
        &ctx.owner_bearer,
        None,
    )
    .await;
    let mut reconnected_turns: HashMap<String, i64> = HashMap::new();
    while reconnected_turns.len() < 2 {
        let frame = sse2
            .next_event(Duration::from_secs(3))
            .await
            .expect("reconnected room_snapshot");
        assert_eq!(frame.event.as_deref(), Some("room_snapshot"));
        let ev: Value = serde_json::from_str(&frame.data).unwrap();
        let rid = ev["room_id"].as_str().unwrap().to_string();
        let turns = ev["payload_json"]["room"]["turn_count"]
            .as_i64()
            .unwrap_or(0);
        reconnected_turns.insert(rid, turns);
    }
    assert!(*reconnected_turns.get(&room_a).unwrap_or(&0) >= 1);
    assert!(*reconnected_turns.get(&room_b).unwrap_or(&0) >= 1);

    // Close Room A and verify live room_closed SSE event + 409 on post.
    let close_resp = ctx
        .http
        .post(format!(
            "{}/api/v1/comms/rooms/{room_a}/close",
            ctx.base_url
        ))
        .bearer_auth(&ctx.owner_bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(close_resp.status(), StatusCode::OK);

    let mut saw_closed = false;
    let close_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < close_deadline {
        if let Some(frame) = sse2.next_event(Duration::from_secs(2)).await {
            let ev: Value = serde_json::from_str(&frame.data).unwrap();
            if frame.event.as_deref() == Some("room_closed")
                && ev["room_id"].as_str() == Some(room_a.as_str())
            {
                saw_closed = true;
                break;
            }
        }
    }
    assert!(saw_closed, "expected live room_closed event for Room A");

    let post_closed = ctx
        .http
        .post(format!(
            "{}/api/v1/comms/rooms/{room_a}/messages",
            ctx.base_url
        ))
        .bearer_auth(&ctx.owner_bearer)
        .json(&json!({
            "content": "Should fail on closed room",
            "mentioned_agent_ids": [ctx.agent_codex.as_str()],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(post_closed.status(), StatusCode::CONFLICT);
}

// ---------------------------------------------------------------------------
// Scenario 3: Atomic Approval Resolution Race
// ---------------------------------------------------------------------------

async fn scenario_atomic_approval_resolution_race(ctx: &TestContext) {
    let sid = ctx
        .create_session(&ctx.agent_codex, "approval_required", Some(&ctx.product_id))
        .await;

    let t1 = ctx.submit_turn(&sid, "approval:cargo test").await;
    let t1_id = t1["turn"]["id"].as_str().unwrap().to_string();

    // Wait for persisted pending approval Decision Card in /api/v1/inbox.
    let card_id = {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let inbox: Value = ctx
                .http
                .get(format!("{}/api/v1/inbox?status=pending", ctx.base_url))
                .bearer_auth(&ctx.owner_bearer)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if let Some(cid) = inbox["cards"]
                .as_array()
                .and_then(|arr| arr.first())
                .and_then(|c| c["id"].as_str())
            {
                assert_eq!(inbox["pending_count"], 1);
                break cid.to_string();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for pending approval card"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };

    // Fire TWO concurrent owner approvals racing on the exact same decision_card_id.
    let url = format!(
        "{}/api/v1/chat/sessions/{sid}/approvals/{card_id}/resolve",
        ctx.base_url
    );
    let req_a = ctx
        .http
        .post(&url)
        .bearer_auth(&ctx.owner_bearer)
        .json(&json!({ "approve": true, "note": "winner A" }))
        .send();
    let req_b = ctx
        .http
        .post(&url)
        .bearer_auth(&ctx.owner_bearer)
        .json(&json!({ "approve": true, "note": "winner B" }))
        .send();
    let (res_a, res_b) = tokio::join!(req_a, req_b);
    let mut statuses = vec![res_a.unwrap().status(), res_b.unwrap().status()];
    statuses.sort();
    assert_eq!(
        statuses,
        vec![StatusCode::OK, StatusCode::CONFLICT],
        "exact atomic CAS race must yield one 200 OK and one 409 Conflict"
    );

    assert_eq!(
        ctx.wait_turn_terminal(&sid, &t1_id).await["status"],
        "completed"
    );
    assert_eq!(
        ctx.harness.approval_resumes.load(Ordering::SeqCst),
        1,
        "provider must resume exactly once"
    );

    let inbox_after: Value = ctx
        .http
        .get(format!("{}/api/v1/inbox?status=all", ctx.base_url))
        .bearer_auth(&ctx.owner_bearer)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(inbox_after["pending_count"], 0);
    assert_eq!(inbox_after["resolved_count"], 1);

    let events: Value = ctx
        .http
        .get(format!(
            "{}/api/v1/chat/sessions/{sid}/events",
            ctx.base_url
        ))
        .bearer_auth(&ctx.owner_bearer)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let resolved_count = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| {
            e["event_type"] == "approval_resolved"
                && e["payload"]["decision_card_id"].as_str() == Some(card_id.as_str())
        })
        .count();
    assert_eq!(
        resolved_count, 1,
        "must record exactly one approval_resolved event"
    );
}

// ---------------------------------------------------------------------------
// Scenario 4: MCP Turn-Scoped Credential Lifecycle
// ---------------------------------------------------------------------------

async fn scenario_mcp_turn_scoped_credential_lifecycle(ctx: &TestContext) {
    // 1. Read-only planning session receives NO write-capable MCP bridge.
    let ro_sid = ctx
        .create_session(&ctx.agent_codex, "plan_read_only", None)
        .await;
    let ro_turn = ctx.submit_turn(&ro_sid, "plan only").await;
    let ro_tid = ro_turn["turn"]["id"].as_str().unwrap().to_string();
    assert_eq!(
        ctx.wait_turn_terminal(&ro_sid, &ro_tid).await["status"],
        "completed"
    );
    let ro_call = ctx
        .harness
        .calls()
        .into_iter()
        .find(|c| c.turn_id == ro_tid)
        .expect("recorded plan_read_only call");
    assert!(
        !ro_call.had_mcp_bridge,
        "plan_read_only turn MUST NOT receive a write-capable MCP bridge"
    );

    // 2. Live turn receives a working worker bearer token that is revoked on completion.
    let live_sid = ctx
        .create_session(&ctx.agent_codex, "approval_required", None)
        .await;
    let t1 = ctx.submit_turn(&live_sid, "mcp_probe:mcp_done_g1").await;
    let t1_id = t1["turn"]["id"].as_str().unwrap().to_string();
    ctx.harness
        .wait_reached("mcp_done_g1", Duration::from_secs(5))
        .await;

    let tok1 = ctx
        .harness
        .captured_token("mcp_done_g1")
        .expect("live turn must receive scoped worker token");
    let me_live = ctx
        .http
        .get(format!("{}/api/v1/worker/me", ctx.base_url))
        .bearer_auth(&tok1)
        .send()
        .await
        .unwrap();
    assert_eq!(me_live.status(), StatusCode::OK);

    // Complete turn 1 -> token MUST be revoked immediately (401).
    ctx.harness.release("mcp_done_g1");
    assert_eq!(
        ctx.wait_turn_terminal(&live_sid, &t1_id).await["status"],
        "completed"
    );
    let me_after_done = ctx
        .http
        .get(format!("{}/api/v1/worker/me", ctx.base_url))
        .bearer_auth(&tok1)
        .send()
        .await
        .unwrap();
    assert_eq!(
        me_after_done.status(),
        StatusCode::UNAUTHORIZED,
        "worker token must be revoked on turn completion"
    );

    // 3. Interrupted turn ALSO revokes its ephemeral worker token immediately (401).
    let t2 = ctx.submit_turn(&live_sid, "mcp_probe:mcp_int_g2").await;
    let t2_id = t2["turn"]["id"].as_str().unwrap().to_string();
    ctx.harness
        .wait_reached("mcp_int_g2", Duration::from_secs(5))
        .await;
    let tok2 = ctx
        .harness
        .captured_token("mcp_int_g2")
        .expect("turn 2 worker token");
    assert_eq!(
        ctx.http
            .get(format!("{}/api/v1/worker/me", ctx.base_url))
            .bearer_auth(&tok2)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let int_resp = ctx
        .http
        .post(format!(
            "{}/api/v1/chat/sessions/{live_sid}/turns/{t2_id}/interrupt",
            ctx.base_url
        ))
        .bearer_auth(&ctx.owner_bearer)
        .json(&json!({ "reason": "revoke check" }))
        .send()
        .await
        .unwrap();
    assert_eq!(int_resp.status(), StatusCode::OK);
    assert_eq!(
        ctx.wait_turn_terminal(&live_sid, &t2_id).await["status"],
        "interrupted"
    );

    let me_after_int = ctx
        .http
        .get(format!("{}/api/v1/worker/me", ctx.base_url))
        .bearer_auth(&tok2)
        .send()
        .await
        .unwrap();
    assert_eq!(
        me_after_int.status(),
        StatusCode::UNAUTHORIZED,
        "worker token must be revoked on turn interruption"
    );
}

// ---------------------------------------------------------------------------
// Scenario 5: Queue + Steer + Stop Turn Identity
// ---------------------------------------------------------------------------

async fn scenario_queue_steer_stop_turn_identity(ctx: &TestContext) {
    let sid = ctx
        .create_session(&ctx.agent_codex, "approval_required", None)
        .await;

    // Turn 1 held at gate.
    let t1 = ctx.submit_turn(&sid, "hold_steer:qs_g1").await;
    let t1_id = t1["turn"]["id"].as_str().unwrap().to_string();
    ctx.harness
        .wait_reached("qs_g1", Duration::from_secs(5))
        .await;

    // Queue Turn 2 while Turn 1 is actively running.
    let t2 = ctx.submit_turn(&sid, "queued never run").await;
    let t2_id = t2["turn"]["id"].as_str().unwrap().to_string();
    assert_eq!(t2["turn"]["status"], "queued");

    // Steer Turn 1 -> must target Turn 1 specifically.
    let steer_resp = ctx
        .http
        .post(format!(
            "{}/api/v1/chat/sessions/{sid}/turns/{t1_id}/steer",
            ctx.base_url
        ))
        .bearer_auth(&ctx.owner_bearer)
        .json(&json!({ "content": "tighten assertions" }))
        .send()
        .await
        .unwrap();
    assert_eq!(steer_resp.status(), StatusCode::OK);

    // Cancel queued Turn 2 -> must never reach provider.
    let cancel_t2 = ctx
        .http
        .post(format!(
            "{}/api/v1/chat/sessions/{sid}/turns/{t2_id}/interrupt",
            ctx.base_url
        ))
        .bearer_auth(&ctx.owner_bearer)
        .json(&json!({ "reason": "cancel queued" }))
        .send()
        .await
        .unwrap();
    assert_eq!(cancel_t2.status(), StatusCode::OK);
    assert_eq!(
        ctx.wait_turn_terminal(&sid, &t2_id).await["status"],
        "interrupted"
    );

    // Interrupt running Turn 1 -> must preserve partial text including steered delta.
    let stop_t1 = ctx
        .http
        .post(format!(
            "{}/api/v1/chat/sessions/{sid}/turns/{t1_id}/interrupt",
            ctx.base_url
        ))
        .bearer_auth(&ctx.owner_bearer)
        .json(&json!({ "reason": "owner stop" }))
        .send()
        .await
        .unwrap();
    assert_eq!(stop_t1.status(), StatusCode::OK);
    assert_eq!(
        ctx.wait_turn_terminal(&sid, &t1_id).await["status"],
        "interrupted"
    );

    // Submit Turn 3 -> must execute cleanly and succeed.
    let t3 = ctx.submit_turn(&sid, "fresh turn after stop").await;
    let t3_id = t3["turn"]["id"].as_str().unwrap().to_string();
    assert_eq!(
        ctx.wait_turn_terminal(&sid, &t3_id).await["status"],
        "completed"
    );

    let calls = ctx.harness.calls();
    let call1 = calls
        .iter()
        .find(|c| c.turn_id == t1_id)
        .expect("call for turn 1");
    assert_eq!(call1.steers, vec!["tighten assertions"]);
    assert!(call1.interrupted);
    assert!(
        !calls.iter().any(|c| c.turn_id == t2_id),
        "cancelled queued turn 2 must NEVER hit provider"
    );
    assert!(calls.iter().any(|c| c.turn_id == t3_id));

    // Verify preserved partial text on session detail.
    let detail: Value = ctx
        .http
        .get(format!("{}/api/v1/chat/sessions/{sid}", ctx.base_url))
        .bearer_auth(&ctx.owner_bearer)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let messages = detail["messages"].as_array().unwrap();
    assert!(
        messages.iter().any(|m| {
            m["content"]
                .as_str()
                .is_some_and(|c| c.contains("Working... STEERED:tighten assertions"))
        }),
        "stopped turn must preserve streamed partial text in messages: {messages:?}"
    );
}

// ---------------------------------------------------------------------------
// Scenario 6: Compaction Lineage Contract (>4 messages)
// ---------------------------------------------------------------------------

async fn scenario_compaction_lineage_contract(ctx: &TestContext) {
    let sid = ctx
        .create_session(&ctx.agent_codex, "approval_required", None)
        .await;

    // Seed >4 messages (3 completed turns = 6 messages) establishing handle h1.
    let mut first_handle = None;
    for idx in 1..=3 {
        let t = ctx.submit_turn(&sid, &format!("seed msg {idx}")).await;
        let tid = t["turn"]["id"].as_str().unwrap().to_string();
        assert_eq!(
            ctx.wait_turn_terminal(&sid, &tid).await["status"],
            "completed"
        );
        if first_handle.is_none() {
            first_handle = ctx
                .harness
                .calls()
                .into_iter()
                .find(|c| c.turn_id == tid)
                .map(|c| c.thread_id);
        }
    }
    let h1 = first_handle.expect("initial Codex handle");

    // 1. Active turn -> 409 Conflict.
    let active_t = ctx.submit_turn(&sid, "hold_steer:cmp_active_g1").await;
    let active_tid = active_t["turn"]["id"].as_str().unwrap().to_string();
    ctx.harness
        .wait_reached("cmp_active_g1", Duration::from_secs(5))
        .await;
    let compact_409 = ctx
        .http
        .post(format!(
            "{}/api/v1/chat/sessions/{sid}/compact",
            ctx.base_url
        ))
        .bearer_auth(&ctx.owner_bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(compact_409.status(), StatusCode::CONFLICT);
    ctx.harness.release("cmp_active_g1");
    assert_eq!(
        ctx.wait_turn_terminal(&sid, &active_tid).await["status"],
        "completed"
    );

    // 2. Native compaction (`ok`) preserves handle & updates usage.
    ctx.harness.set_compact_mode(CompactMode::Ok);
    let compact_ok = ctx
        .http
        .post(format!(
            "{}/api/v1/chat/sessions/{sid}/compact",
            ctx.base_url
        ))
        .bearer_auth(&ctx.owner_bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(compact_ok.status(), StatusCode::OK);
    let ok_body: Value = compact_ok.json().await.unwrap();
    assert_eq!(ok_body["context_usage"]["used_tokens"], 1_200);

    let t_reused = ctx.submit_turn(&sid, "handle").await;
    let tid_reused = t_reused["turn"]["id"].as_str().unwrap().to_string();
    assert_eq!(
        ctx.wait_turn_terminal(&sid, &tid_reused).await["status"],
        "completed"
    );
    let reused_call = ctx
        .harness
        .calls()
        .into_iter()
        .find(|c| c.turn_id == tid_reused)
        .unwrap();
    assert!(reused_call.reused, "native compact must preserve handle");
    assert_eq!(reused_call.thread_id, h1);

    // 3. Unavailable compaction returns 503 while preserving handle!
    ctx.harness.set_compact_mode(CompactMode::Unavailable);
    let compact_503 = ctx
        .http
        .post(format!(
            "{}/api/v1/chat/sessions/{sid}/compact",
            ctx.base_url
        ))
        .bearer_auth(&ctx.owner_bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(compact_503.status(), StatusCode::SERVICE_UNAVAILABLE);

    let t_still_h1 = ctx.submit_turn(&sid, "handle").await;
    let tid_still_h1 = t_still_h1["turn"]["id"].as_str().unwrap().to_string();
    assert_eq!(
        ctx.wait_turn_terminal(&sid, &tid_still_h1).await["status"],
        "completed"
    );
    let still_call = ctx
        .harness
        .calls()
        .into_iter()
        .find(|c| c.turn_id == tid_still_h1)
        .unwrap();
    assert!(still_call.reused, "503 compact must preserve handle");
    assert_eq!(still_call.thread_id, h1);

    // 4. Expired handle fallback evicts handle & creates fresh handle with summary!
    ctx.harness.set_compact_mode(CompactMode::Expired);
    let compact_fb = ctx
        .http
        .post(format!(
            "{}/api/v1/chat/sessions/{sid}/compact",
            ctx.base_url
        ))
        .bearer_auth(&ctx.owner_bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(compact_fb.status(), StatusCode::OK);

    let t_fresh = ctx.submit_turn(&sid, "handle").await;
    let tid_fresh = t_fresh["turn"]["id"].as_str().unwrap().to_string();
    assert_eq!(
        ctx.wait_turn_terminal(&sid, &tid_fresh).await["status"],
        "completed"
    );
    let fresh_call = ctx
        .harness
        .calls()
        .into_iter()
        .find(|c| c.turn_id == tid_fresh)
        .unwrap();
    assert!(!fresh_call.reused, "fallback compact must evict old handle");
    assert_ne!(fresh_call.thread_id, h1);
    assert!(
        fresh_call.had_summary,
        "fresh post-fallback turn must include compacted summary in history"
    );

    // 5. Non-native compact runtime (Antigravity, supports_native_compact=false) with >4 messages
    //    evicts handle and injects compacted summary cleanly.
    let agy_sid = ctx
        .create_session(&ctx.agent_antigravity, "approval_required", None)
        .await;
    let mut agy_h1 = None;
    for idx in 1..=3 {
        let t = ctx.submit_turn(&agy_sid, &format!("agy msg {idx}")).await;
        let tid = t["turn"]["id"].as_str().unwrap().to_string();
        assert_eq!(
            ctx.wait_turn_terminal(&agy_sid, &tid).await["status"],
            "completed"
        );
        if agy_h1.is_none() {
            agy_h1 = ctx
                .harness
                .calls()
                .into_iter()
                .find(|c| c.turn_id == tid)
                .map(|c| c.thread_id);
        }
    }
    let agy_h1 = agy_h1.expect("initial Antigravity handle");
    let agy_compact = ctx
        .http
        .post(format!(
            "{}/api/v1/chat/sessions/{agy_sid}/compact",
            ctx.base_url
        ))
        .bearer_auth(&ctx.owner_bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(agy_compact.status(), StatusCode::OK);

    let agy_next = ctx.submit_turn(&agy_sid, "handle").await;
    let agy_next_tid = agy_next["turn"]["id"].as_str().unwrap().to_string();
    assert_eq!(
        ctx.wait_turn_terminal(&agy_sid, &agy_next_tid).await["status"],
        "completed"
    );
    let agy_after_call = ctx
        .harness
        .calls()
        .into_iter()
        .find(|c| c.turn_id == agy_next_tid)
        .unwrap();
    assert!(!agy_after_call.reused);
    assert_ne!(agy_after_call.thread_id, agy_h1);
    assert!(agy_after_call.had_summary);
}

// ---------------------------------------------------------------------------
// Shared Dual-Backend Runners (InMemory ALWAYS, PostgreSQL when configured)
// ---------------------------------------------------------------------------

async fn run_all_shared_scenarios(kind: BackendKind) {
    for scenario in [
        "chat_sse",
        "comms_sse",
        "approval_race",
        "mcp_lifecycle",
        "queue_steer_stop",
        "compaction",
    ] {
        let Some(ctx) = TestContext::start(kind).await else {
            return;
        };
        match scenario {
            "chat_sse" => scenario_chat_sse_handoff_resume_and_lag(&ctx).await,
            "comms_sse" => scenario_comms_sse_multi_room_and_closure(&ctx).await,
            "approval_race" => scenario_atomic_approval_resolution_race(&ctx).await,
            "mcp_lifecycle" => scenario_mcp_turn_scoped_credential_lifecycle(&ctx).await,
            "queue_steer_stop" => scenario_queue_steer_stop_turn_identity(&ctx).await,
            "compaction" => scenario_compaction_lineage_contract(&ctx).await,
            _ => unreachable!(),
        }
        ctx.shutdown().await;
    }
}

#[tokio::test]
async fn behavioral_contracts_in_memory() {
    run_all_shared_scenarios(BackendKind::InMemory).await;
}

#[tokio::test]
async fn behavioral_contracts_postgres() {
    run_all_shared_scenarios(BackendKind::Postgres).await;
}

// ---------------------------------------------------------------------------
// Scenario 7: Durable Restart Recovery on PostgreSQL
// ---------------------------------------------------------------------------

#[tokio::test]
async fn durable_restart_recovery_postgres() {
    let Some(db) = TestDb::setup().await else {
        return;
    };

    let org_id = OrgId::new("org_restart").unwrap();
    let team_id = TeamId::new("team_restart").unwrap();
    let product_id = ProductId::new("prod_restart").unwrap();
    let agent_id = AgentId::new("agent_restart").unwrap();

    let repos = Repositories::new(db.pool.clone());
    repos
        .roster()
        .create_organization(
            &Organization::new(org_id.clone(), "Restart Org", "restart-org").unwrap(),
        )
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_id.clone(), org_id.clone(), "Core", "CORE").unwrap())
        .await
        .unwrap();
    repos
        .policy()
        .upsert_product(
            &Product::new(
                product_id.clone(),
                org_id.clone(),
                "Restart Product",
                "restart-product",
                "",
                ProductStatus::Active,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    repos
        .policy()
        .upsert_product_policy(&ProductPolicy {
            org_id: org_id.clone(),
            product_id: product_id.clone(),
            scope: sample_policy_scope(),
            execution_guardrails: ExecutionGuardrails::default(),
            project_guardrails: ProjectGuardrails::default(),
        })
        .await
        .unwrap();

    let now = Utc::now();
    let owner_bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}restart_owner_token_001");
    let sessions = PostgresSessionStore::new(db.pool.clone());
    sessions
        .create(OwnerSession::new(
            "sess_restart_owner".to_string(),
            hash_native_owner_token(&owner_bearer),
            SessionKind::NativeBearer,
            "owner-sub-restart".to_string(),
            Some("owner@example.org".to_string()),
            Some("Owner".to_string()),
            None,
            now,
            now + ChronoDuration::hours(4),
        ))
        .await
        .unwrap();

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();

    // --- Instance 1: start orphaned running turn (paused on approval) + queued Turn 2 ---
    let listener1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url1 = format!("http://{}", listener1.local_addr().unwrap());
    let mut env1 = HashMap::new();
    env1.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env1.insert("DISPATCH_PUBLIC_URL".into(), base_url1.clone());
    env1.insert("DISPATCH_WEB_ORIGIN".into(), base_url1.clone());
    let cfg1 = Arc::new(ServerConfig::from_map(&env1).unwrap());

    let harness1 = Arc::new(BehavioralHarnessState::new());
    let state1 = AppState::with_postgres(cfg1, db.pool.clone())
        .with_provider_setup_service(ProviderSetupService::in_memory_default())
        .with_chat_provider_registry(build_provider_registry(&harness1));
    state1
        .owner
        .backend()
        .create_agent(
            &Agent::new(
                agent_id.clone(),
                org_id.clone(),
                team_id.clone(),
                "Restart Codex",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap()
            .with_chat_autonomy_mode(ChatAutonomyMode::ApprovalRequired),
            None,
            None,
        )
        .await
        .unwrap();

    let router1 = build_router(state1.clone()).unwrap();
    let server1 = tokio::spawn(async move {
        let _ = axum::serve(listener1, router1).await;
    });

    let sess: Value = http
        .post(format!("{base_url1}/api/v1/chat/sessions"))
        .bearer_auth(&owner_bearer)
        .json(&json!({
            "agent_id": agent_id.as_str(),
            "title": "Crash Recovery Session",
            "scope_kind": "product",
            "product_id": product_id.as_str(),
            "autonomy_override": "approval_required",
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sid = sess["session"]["id"].as_str().unwrap().to_string();

    // Turn 1 enters Running and pauses on a durable approval DecisionCard.
    let t1: Value = http
        .post(format!("{base_url1}/api/v1/chat/sessions/{sid}/turns"))
        .bearer_auth(&owner_bearer)
        .json(&json!({ "content": "approval:gate=crash_appr_g1" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let t1_id = t1["turn"]["id"].as_str().unwrap().to_string();
    harness1
        .wait_reached("crash_appr_g1", Duration::from_secs(5))
        .await;

    // Extract the pending approval card id created by Turn 1.
    let inbox1: Value = http
        .get(format!("{base_url1}/api/v1/inbox?status=pending"))
        .bearer_auth(&owner_bearer)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let dead_card_id = inbox1["cards"][0]["id"]
        .as_str()
        .expect("pending approval card from Turn 1")
        .to_string();

    // Enqueue Turn 2 while Turn 1 is Running.
    let t2: Value = http
        .post(format!("{base_url1}/api/v1/chat/sessions/{sid}/turns"))
        .bearer_auth(&owner_bearer)
        .json(&json!({ "content": "queued across restart" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let t2_id = t2["turn"]["id"].as_str().unwrap().to_string();
    assert_eq!(t2["turn"]["status"], "queued");

    // Simulate hard crash of Instance 1 (abort server without resolving Turn 1 in DB).
    server1.abort();

    // --- Instance 2: boot against the SAME PostgreSQL schema & run startup recovery ---
    let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url2 = format!("http://{}", listener2.local_addr().unwrap());
    let mut env2 = HashMap::new();
    env2.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env2.insert("DISPATCH_PUBLIC_URL".into(), base_url2.clone());
    env2.insert("DISPATCH_WEB_ORIGIN".into(), base_url2.clone());
    let cfg2 = Arc::new(ServerConfig::from_map(&env2).unwrap());

    let harness2 = Arc::new(BehavioralHarnessState::new());
    let state2 = AppState::with_postgres(cfg2, db.pool.clone())
        .with_provider_setup_service(ProviderSetupService::in_memory_default())
        .with_chat_provider_registry(build_provider_registry(&harness2));

    let recovered = state2
        .chat_runtime
        .recover_stale_turns(&state2.owner, &state2.auth, &state2.ai_chat)
        .await
        .expect("recover_stale_turns on restart");
    assert!(recovered >= 1, "must recover orphaned running Turn 1");

    let router2 = build_router(state2.clone()).unwrap();
    let (shutdown_tx2, mut shutdown_rx2) = watch::channel(false);
    let server2 = tokio::spawn(async move {
        let _ = axum::serve(listener2, router2)
            .with_graceful_shutdown(async move {
                while !*shutdown_rx2.borrow() {
                    if shutdown_rx2.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
    });

    // Wait for queued Turn 2 to finish executing on Instance 2.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let turns_after = loop {
        let body: Value = http
            .get(format!("{base_url2}/api/v1/chat/sessions/{sid}/turns"))
            .bearer_auth(&owner_bearer)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let arr = body["turns"].as_array().unwrap();
        let t2_done = arr
            .iter()
            .any(|t| t["id"].as_str() == Some(&t2_id) && t["status"] == "completed");
        if t2_done {
            break arr.clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for recovered queued Turn 2 to complete: {arr:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };

    let t1_after = turns_after
        .iter()
        .find(|t| t["id"].as_str() == Some(&t1_id))
        .expect("turn 1 record");
    assert_eq!(
        t1_after["status"], "interrupted",
        "orphaned running Turn 1 must be marked interrupted on restart"
    );

    // Queued Turn 2 resumed and executed EXACTLY ONCE on Instance 2.
    let t2_calls: Vec<_> = harness2
        .calls()
        .into_iter()
        .filter(|c| c.turn_id == t2_id)
        .collect();
    assert_eq!(t2_calls.len(), 1, "queued Turn 2 must execute exactly once");

    // Dead approval card from orphaned Turn 1 MUST NOT resume Turn 1.
    let _dead_resolve = http
        .post(format!(
            "{base_url2}/api/v1/chat/sessions/{sid}/approvals/{dead_card_id}/resolve"
        ))
        .bearer_auth(&owner_bearer)
        .json(&json!({ "approve": true, "note": "late approval after crash" }))
        .send()
        .await
        .unwrap();

    // Verify Turn 1 stays interrupted and Instance 2 never invoked provider for Turn 1.
    let turns_final: Value = http
        .get(format!("{base_url2}/api/v1/chat/sessions/{sid}/turns"))
        .bearer_auth(&owner_bearer)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let t1_final = turns_final["turns"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["id"].as_str() == Some(&t1_id))
        .unwrap();
    assert_eq!(t1_final["status"], "interrupted");
    assert!(
        !harness2.calls().iter().any(|c| c.turn_id == t1_id),
        "dead approval must never resume Turn 1 on Instance 2"
    );

    // Clean shutdown of both instances and isolated schema.
    let _ = shutdown_tx2.send(true);
    state2.comms_runtime.shutdown();
    state2.chat_runtime.shutdown();
    state2.hosts.shutdown_all().await;
    state2.providers.shutdown_all().await;
    state1.comms_runtime.shutdown();
    state1.chat_runtime.shutdown();
    state1.hosts.shutdown_all().await;
    state1.providers.shutdown_all().await;
    let _ = server2.await;
    db.cleanup().await;
}
