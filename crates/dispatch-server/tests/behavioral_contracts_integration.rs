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
use axum::body::Body;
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
use futures_util::{SinkExt as _, StreamExt as _};
use http::StatusCode;
use serde_json::{Value, json};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};
use tower::ServiceExt as _;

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

#[derive(Debug)]
enum SseReadError {
    Timeout(Duration),
    Eof,
    Transport(reqwest::Error),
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

    async fn next_event(&mut self, timeout: Duration) -> Result<SseFrame, SseReadError> {
        if let Some(frame) = self.queued.pop_front() {
            return Ok(frame);
        }
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                return Err(SseReadError::Timeout(timeout));
            }
            match tokio::time::timeout(rem, self.resp.chunk()).await {
                Err(_) => return Err(SseReadError::Timeout(timeout)),
                Ok(Err(err)) => return Err(SseReadError::Transport(err)),
                Ok(Ok(None)) => return Err(SseReadError::Eof),
                Ok(Ok(Some(chunk))) => {
                    for frame in self.parser.feed(&chunk) {
                        self.queued.push_back(frame);
                    }
                    if let Some(frame) = self.queued.pop_front() {
                        return Ok(frame);
                    }
                }
            }
        }
    }

    async fn expect_event(&mut self, timeout: Duration, context: &str) -> SseFrame {
        match self.next_event(timeout).await {
            Ok(frame) => frame,
            Err(SseReadError::Timeout(dur)) => {
                panic!("SSE read timed out after {dur:?} while waiting for {context}");
            }
            Err(SseReadError::Eof) => {
                panic!("SSE stream hit unexpected EOF while waiting for {context}");
            }
            Err(SseReadError::Transport(err)) => {
                panic!("SSE stream hit transport error while waiting for {context}: {err}");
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

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecordedApprovalDecision {
    approved: bool,
    decision_card_id: Option<String>,
    resolution: String,
    reason: Option<String>,
}

#[derive(Debug, Clone)]
struct RecordedCall {
    turn_id: String,
    prompt: String,
    history: Vec<(String, String)>,
    reused: bool,
    thread_id: String,
    had_summary: bool,
    had_mcp_bridge: bool,
    steers: Vec<String>,
    interrupted: bool,
}

fn has_non_empty_compaction_summary(history: &[(String, String)]) -> bool {
    history.iter().any(|(role, content)| {
        if role != "system" {
            return false;
        }
        let trimmed = content.trim();
        let lower = trimmed.to_ascii_lowercase();
        if lower.contains("earlier conversation context was compacted")
            || lower.contains("earlier conversation was compacted")
            || lower.contains("was compacted. continue cleanly")
            || lower.contains("no prior messages")
        {
            return false;
        }
        if !trimmed.starts_with("Compacted conversation summary") {
            return false;
        }
        trimmed.lines().skip(1).any(|line| {
            let line = line.trim();
            line.starts_with("- ")
                && line
                    .split_once("): ")
                    .is_some_and(|(_, body)| !body.trim().is_empty())
        })
    })
}

struct BehavioralHarnessState {
    gates: StdMutex<HashMap<String, GateState>>,
    calls: StdMutex<Vec<RecordedCall>>,
    active: StdMutex<HashMap<(ChatSessionId, ChatTurnId), ActiveTurnCtrl>>,
    compact_mode: StdMutex<CompactMode>,
    approval_resumes: AtomicUsize,
    approval_decisions: StdMutex<Vec<RecordedApprovalDecision>>,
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
            approval_decisions: StdMutex::new(Vec::new()),
            next_handle: AtomicU64::new(1),
            captured_tokens: StdMutex::new(HashMap::new()),
        }
    }

    fn release_all_gates(&self) {
        let mut map = self.gates.lock().unwrap();
        for entry in map.values_mut() {
            entry.released = true;
            entry.released_notify.notify_waiters();
        }
    }

    fn approval_decisions(&self) -> Vec<RecordedApprovalDecision> {
        self.approval_decisions.lock().unwrap().clone()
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
        let had_summary = has_non_empty_compaction_summary(&req.history);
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
                prompt: prompt_str.clone(),
                history: req.history.clone(),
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
            let text =
                match decision {
                    Ok(ChatApprovalDecision::Approved {
                        decision_card_id,
                        resolution,
                    }) => {
                        self.state.approval_resumes.fetch_add(1, Ordering::SeqCst);
                        self.state.approval_decisions.lock().unwrap().push(
                            RecordedApprovalDecision {
                                approved: true,
                                decision_card_id: Some(decision_card_id.as_str().to_string()),
                                resolution: resolution.clone(),
                                reason: None,
                            },
                        );
                        format!("APPROVED:{resolution}")
                    }
                    Ok(ChatApprovalDecision::Rejected {
                        decision_card_id,
                        resolution,
                        reason,
                    }) => {
                        self.state.approval_resumes.fetch_add(1, Ordering::SeqCst);
                        self.state.approval_decisions.lock().unwrap().push(
                            RecordedApprovalDecision {
                                approved: false,
                                decision_card_id: decision_card_id
                                    .map(|id| id.as_str().to_string()),
                                resolution: resolution.clone(),
                                reason: reason.clone(),
                            },
                        );
                        match reason {
                            Some(note) => format!("REJECTED:{resolution}:{note}"),
                            None => format!("REJECTED:{resolution}"),
                        }
                    }
                    Err(_) => {
                        return Err(ChatProviderError::Unavailable {
                            reason: "approval receiver closed unexpectedly".to_string(),
                            retryable: false,
                        });
                    }
                };
            let _ = event_tx
                .send(ChatTurnEvent::DeltaText {
                    delta: text.clone(),
                })
                .await;
            accumulated.push_str(&text);
        } else if let Some(gate) = prompt_str.strip_prefix("mcp_fail:") {
            if let Some(tok) = mcp_token {
                self.state
                    .captured_tokens
                    .lock()
                    .unwrap()
                    .insert(gate.to_string(), tok);
            }
            let _ = event_tx
                .send(ChatTurnEvent::DeltaText {
                    delta: "PROBING_FAIL".to_string(),
                })
                .await;
            accumulated.push_str("PROBING_FAIL");
            self.state.mark_reached(gate);
            self.state.wait_released(gate).await;
            return Err(ChatProviderError::Unavailable {
                reason: "scripted turn failure for worker token revocation".to_string(),
                retryable: false,
            });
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
    async fn connect_schema(url: &str, schema: &str) -> PgPool {
        let schema_for_hook = schema.to_string();
        PgPoolOptions::new()
            .max_connections(8)
            .acquire_timeout(Duration::from_secs(10))
            .after_connect(move |conn, _meta| {
                let stmt = format!(r#"SET search_path TO "{schema_for_hook}""#);
                Box::pin(async move {
                    sqlx::query(&stmt).execute(conn).await?;
                    Ok(())
                })
            })
            .connect(url)
            .await
            .expect("connect schema-scoped pool")
    }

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

        let pool = Self::connect_schema(&url, &schema).await;

        run_migrations(&pool)
            .await
            .expect("run PostgreSQL migrations");

        Some(Self {
            admin_pool,
            pool,
            schema,
        })
    }

    async fn drain_worker_tokens_before_cleanup(
        &self,
        tokens_created_since: Option<chrono::DateTime<Utc>>,
    ) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let unrevoked: i64 = match tokens_created_since {
                Some(since) => sqlx::query_scalar(
                    "SELECT COUNT(*) FROM worker_tokens WHERE revoked_at IS NULL AND created_at >= $1",
                )
                .bind(since)
                .fetch_one(&self.pool)
                .await
                .map_err(|err| {
                    format!(
                        "failed querying unrevoked worker_tokens (schema={}): {err}",
                        self.schema
                    )
                })?,
                None => sqlx::query_scalar(
                    "SELECT COUNT(*) FROM worker_tokens WHERE revoked_at IS NULL",
                )
                .fetch_one(&self.pool)
                .await
                .map_err(|err| {
                    format!(
                        "failed querying unrevoked worker_tokens (schema={}): {err}",
                        self.schema
                    )
                })?,
            };
            let active_chat: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM agent_chat_turns WHERE status IN ('queued', 'running')",
            )
            .fetch_one(&self.pool)
            .await
            .map_err(|err| {
                format!(
                    "failed querying active agent_chat_turns (schema={}): {err}",
                    self.schema
                )
            })?;
            let active_comms: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM agent_comms_turns WHERE status IN ('queued', 'running')",
            )
            .fetch_one(&self.pool)
            .await
            .map_err(|err| {
                format!(
                    "failed querying active agent_comms_turns (schema={}): {err}",
                    self.schema
                )
            })?;
            if unrevoked == 0 && active_chat == 0 && active_comms == 0 {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(format!(
                    "timed out draining Postgres worker state before cleanup (schema={}): \
                     unrevoked_worker_tokens={unrevoked}, active_chat_turns={active_chat}, \
                     active_comms_turns={active_comms}",
                    self.schema
                ));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Brief yield so any final post-commit drop/slot release settles before pool close.
        tokio::time::sleep(Duration::from_millis(25)).await;
        Ok(())
    }

    async fn cleanup(self) {
        self.cleanup_since(None, None).await;
    }

    async fn cleanup_since(
        self,
        tokens_created_since: Option<chrono::DateTime<Utc>>,
        worker_pool: Option<PgPool>,
    ) {
        assert!(
            !self.pool.is_closed(),
            "test schema pool must remain open until worker drain completes (schema={})",
            self.schema
        );
        if let Some(ref pool) = worker_pool {
            assert!(
                !pool.is_closed(),
                "worker pool must remain open until worker drain completes (schema={})",
                self.schema
            );
        }
        let drain_result = self
            .drain_worker_tokens_before_cleanup(tokens_created_since)
            .await;
        if let Some(pool) = worker_pool {
            pool.close().await;
        }
        self.pool.close().await;
        let _ = sqlx::query(&format!(
            r#"DROP SCHEMA IF EXISTS "{}" CASCADE"#,
            self.schema
        ))
        .execute(&self.admin_pool)
        .await;
        self.admin_pool.close().await;
        if let Err(err) = drain_result {
            panic!("{err}");
        }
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

        let server = state.clone();
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let server_task = tokio::spawn(async move {
            server
                .serve_with_shutdown(listener, async move {
                    let _ = shutdown_rx.wait_for(|stop| *stop).await;
                })
                .await
                .expect("serve test app");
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
        self.harness.release_all_gates();
        let _ = self.shutdown_tx.send(true);
        tokio::time::timeout(Duration::from_secs(3), self.server_task)
            .await
            .expect("server should drain before the fallback deadline")
            .expect("server task");
        if let Some(db) = self.pg_db {
            db.cleanup().await;
        }
    }
}

async fn link_shutdown_host(ctx: &TestContext) -> dispatch_server::hosts::LinkHostResponse {
    let pairing: Value = ctx
        .http
        .post(format!("{}/api/v1/hosts/pairing-tokens", ctx.base_url))
        .bearer_auth(&ctx.owner_bearer)
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ctx.http
        .post(format!("{}/api/v1/hosts/link", ctx.base_url))
        .json(&json!({"token": pairing["token"], "name": "shutdown-test"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn open_socket(
    ctx: &TestContext,
    route: &str,
    token: &str,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let base = ctx.base_url.replacen("http://", "ws://", 1);
    let mut request = format!("{base}/api/v1/{route}")
        .into_client_request()
        .unwrap();
    request.headers_mut().insert(
        http::header::AUTHORIZATION,
        format!("Bearer {token}").parse().unwrap(),
    );
    tokio_tungstenite::connect_async(request).await.unwrap().0
}

#[tokio::test]
async fn graceful_shutdown_closes_live_sse_chat_and_host_sockets() {
    let ctx = TestContext::start(BackendKind::InMemory).await.unwrap();
    let sid = ctx
        .create_session(&ctx.agent_codex, "approval_required", None)
        .await;
    let mut streams = Vec::new();
    for route in [
        format!("chat/sessions/{sid}/stream"),
        "chat/stream".into(),
        "comms/events/stream".into(),
    ] {
        streams.push(
            SseClient::connect(
                &ctx.http,
                &format!("{}/api/v1/{route}", ctx.base_url),
                &ctx.owner_bearer,
                None,
            )
            .await,
        );
    }

    let host = link_shutdown_host(&ctx).await;
    let mut sockets = Vec::new();
    for (route, token) in [
        (format!("chat/sessions/{sid}/ws"), &ctx.owner_bearer),
        ("hosts/ws".into(), &host.host_token),
    ] {
        let mut socket = open_socket(&ctx, &route, token).await;
        // Confirm that the upgrade task has started before triggering shutdown.
        socket
            .send(Message::Ping(Default::default()))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
        })
        .await
        .expect("WebSocket pong");
        sockets.push(socket);
    }

    ctx.shutdown().await;
    tokio::time::timeout(Duration::from_secs(2), async {
        for mut stream in streams {
            while stream.resp.chunk().await.unwrap().is_some() {}
        }
        for mut socket in sockets {
            while !matches!(socket.next().await.unwrap().unwrap(), Message::Close(_)) {}
        }
    })
    .await
    .expect("all streams should close cleanly");
}

#[tokio::test]
async fn graceful_shutdown_preserves_queued_remote_turns() {
    shutdown_with_remote_queue(false).await;
}

#[tokio::test]
async fn graceful_shutdown_bounds_drain_for_unfinished_request_body() {
    shutdown_with_remote_queue(true).await;
}

async fn shutdown_with_remote_queue(stall: bool) {
    use dispatch_server::hosts::{HostRpcRequest, TunnelFrame, decode_tunnel_frame};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let ctx = TestContext::start(BackendKind::InMemory).await.unwrap();
    let host = link_shutdown_host(&ctx).await;
    // Bind before connecting so the reassignment probe cannot occupy the tunnel.
    ctx.http
        .patch(format!(
            "{}/api/v1/agents/{}",
            ctx.base_url, ctx.agent_codex
        ))
        .bearer_auth(&ctx.owner_bearer)
        .json(&json!({"host_id": host.host_id}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let mut socket = open_socket(&ctx, "hosts/ws", &host.host_token).await;
    socket
        .send(Message::Text(
            json!({
                "type": "hello", "host_id": host.host_id, "installed_runtimes": {"codex": true}
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let hello = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        decode_tunnel_frame(hello.to_text().unwrap()).unwrap(),
        TunnelFrame::HelloAck { .. }
    ));
    let sid = ctx
        .create_session(&ctx.agent_codex, "plan_read_only", None)
        .await;
    let first = ctx.submit_turn(&sid, "running on host").await;
    // Keep this RPC pending on the real socket until shutdown disconnects the host.
    let start = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let TunnelFrame::RpcRequest {
        payload: HostRpcRequest::TurnStart { req },
        ..
    } = decode_tunnel_frame(start.to_text().unwrap()).unwrap()
    else {
        panic!("expected remote turn start")
    };
    assert_eq!(req.turn_id.as_str(), first["turn"]["id"]);
    let second = ctx.submit_turn(&sid, "queued second").await;
    let third = ctx.submit_turn(&sid, "queued third").await;
    assert_eq!(second["turn"]["status"], "queued");
    assert_eq!(third["turn"]["status"], "queued");

    let late_body = r#"{"content":"late submission"}"#;
    let mut stalled = None;
    if stall {
        let mut client =
            tokio::net::TcpStream::connect(ctx.base_url.strip_prefix("http://").unwrap())
                .await
                .unwrap();
        let headers = format!(
            "POST /api/v1/chat/sessions/{sid}/turns HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nExpect: 100-continue\r\n\r\n",
            ctx.owner_bearer,
            late_body.len()
        );
        client.write_all(headers.as_bytes()).await.unwrap();
        // Hyper sends 100 Continue only once the handler is polling the request body.
        let mut response = [0; 25];
        tokio::time::timeout(Duration::from_secs(2), client.read_exact(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&response, b"HTTP/1.1 100 Continue\r\n\r\n");
        stalled = Some(client);
    }

    let shutdown_started = tokio::time::Instant::now();
    ctx.shutdown_tx.send(true).unwrap();
    let limit = if stall { 8 } else { 3 };
    tokio::time::timeout(Duration::from_secs(limit), ctx.server_task)
        .await
        .expect("server drain")
        .unwrap();
    if let Some(mut client) = stalled {
        assert!(shutdown_started.elapsed() >= Duration::from_secs(5));
        // A complete, authenticated request arriving after the deadline cannot enqueue work.
        let _ = client.write_all(late_body.as_bytes()).await;
        let mut status = [0; 12];
        tokio::time::timeout(Duration::from_secs(2), client.read_exact(&mut status))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&status, b"HTTP/1.1 503");
    }

    // Query the same state through the API after the TCP listener has stopped. Wait for the
    // original RPC to finish so checking its successors cannot pass before the worker wakes.
    let app = build_router(ctx.state).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let request = http::Request::builder()
                .uri(format!("/api/v1/chat/sessions/{sid}/turns"))
                .header(
                    http::header::AUTHORIZATION,
                    format!("Bearer {}", ctx.owner_bearer),
                )
                .body(Body::empty())
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
                .await
                .unwrap();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            let turns = body["turns"].as_array().unwrap();
            assert_eq!(turns.len(), 3);
            let status = |turn: &Value| {
                &turns
                    .iter()
                    .find(|t| t["id"] == turn["turn"]["id"])
                    .unwrap()["status"]
            };
            assert_eq!(status(&second), "queued");
            assert_eq!(status(&third), "queued");
            if matches!(status(&first).as_str(), Some("failed" | "interrupted")) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("running remote turn should settle after disconnect");
}

async fn wait_worker_token_revoked(
    http: &reqwest::Client,
    base_url: &str,
    token: &str,
    timeout: Duration,
    context: &str,
) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let resp = http
            .get(format!("{base_url}/api/v1/worker/me"))
            .bearer_auth(token)
            .send()
            .await
            .expect("GET /api/v1/worker/me during revocation check");
        let last_status = resp.status();
        if last_status == StatusCode::UNAUTHORIZED {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for worker token revocation ({context}); last status: {last_status}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn is_worker_busy_conflict(status: StatusCode, body: &Value) -> bool {
    status == StatusCode::CONFLICT
        && [body["message"].as_str(), body["error"].as_str()]
            .into_iter()
            .flatten()
            .any(|msg| msg.contains("session worker is active"))
}

/// Calls `POST /compact` once the session's drain worker releases its `SessionWorkerGuard` slot.
/// Only retries the transient post-turn worker-slot-release `409`; all other statuses (`200`,
/// `503`, or non-worker `409`) are returned immediately.
async fn compact_when_idle(ctx: &TestContext, session_id: &str) -> (StatusCode, Value) {
    compact_when_idle_with_busy_hook(ctx, session_id, None).await
}

async fn compact_when_idle_with_busy_hook(
    ctx: &TestContext,
    session_id: &str,
    mut on_worker_busy: Option<tokio::sync::oneshot::Sender<()>>,
) -> (StatusCode, Value) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let resp = ctx
            .http
            .post(format!(
                "{}/api/v1/chat/sessions/{session_id}/compact",
                ctx.base_url
            ))
            .bearer_auth(&ctx.owner_bearer)
            .send()
            .await
            .expect("POST /compact");
        let status = resp.status();
        let body: Value = resp.json().await.unwrap_or_else(|_| json!({}));
        let worker_busy = is_worker_busy_conflict(status, &body);
        if worker_busy && let Some(tx) = on_worker_busy.take() {
            let _ = tx.send(());
        }
        if !worker_busy || tokio::time::Instant::now() >= deadline {
            return (status, body);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn read_unpolled_sse_until_completed(
    body: Body,
    expected_turn_id: &str,
    expected_start_seq: i64,
    expected_burst_pairs: usize,
) -> i64 {
    let mut stream = body.into_data_stream();
    let mut parser = SseParser::default();
    let mut seqs = Vec::new();
    let mut seen_seqs = HashSet::new();
    let mut started_calls = HashSet::new();
    let mut completed_calls = HashSet::new();
    let mut deltas = String::new();
    let mut saw_completed = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);

    while !saw_completed {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !rem.is_zero(),
            "timed out draining lagged unpolled SSE stream (got {} seqs, {} started, {} completed)",
            seqs.len(),
            started_calls.len(),
            completed_calls.len()
        );
        let chunk = tokio::time::timeout(rem, stream.next())
            .await
            .expect("lagged SSE chunk timeout")
            .expect("unexpected EOF on lagged SSE stream")
            .expect("lagged SSE body error");
        for frame in parser.feed(&chunk) {
            let payload: Value = serde_json::from_str(&frame.data).expect("valid SSE json");
            let seq = payload["seq"].as_i64().expect("seq");
            assert_eq!(frame.id.as_deref(), Some(seq.to_string().as_str()));
            assert!(
                seen_seqs.insert(seq),
                "duplicate seq={seq} during RecvError::Lagged DB catch-up"
            );
            seqs.push(seq);
            match frame.event.as_deref() {
                Some("tool_call_started") => {
                    let cid = payload["payload"]["call_id"]
                        .as_str()
                        .expect("tool_call_started call_id")
                        .to_string();
                    assert!(
                        started_calls.insert(cid.clone()),
                        "duplicate tool_call_started call_id={cid} during lag recovery"
                    );
                }
                Some("tool_call_completed") => {
                    let cid = payload["payload"]["call_id"]
                        .as_str()
                        .expect("tool_call_completed call_id")
                        .to_string();
                    assert!(
                        completed_calls.insert(cid.clone()),
                        "duplicate tool_call_completed call_id={cid} during lag recovery"
                    );
                }
                Some("delta_text") => {
                    if let Some(d) = payload["payload"]["delta"].as_str() {
                        deltas.push_str(d);
                    }
                }
                Some("turn_completed") if payload["turn_id"].as_str() == Some(expected_turn_id) => {
                    saw_completed = true;
                    break;
                }
                _ => {}
            }
        }
    }

    assert!(saw_completed, "lagged SSE stream must reach turn_completed");
    assert_eq!(seqs[0], expected_start_seq);
    for w in seqs.windows(2) {
        assert_eq!(
            w[1],
            w[0] + 1,
            "lagged DB catch-up seq must be strictly contiguous with zero gaps or duplicates"
        );
    }
    let expected_ids: HashSet<String> = (0..expected_burst_pairs)
        .map(|i| format!("burst_call_{i}"))
        .collect();
    assert_eq!(
        started_calls, expected_ids,
        "must recover exact {expected_burst_pairs} unique tool_call_started IDs"
    );
    assert_eq!(
        completed_calls, expected_ids,
        "must recover exact {expected_burst_pairs} unique tool_call_completed IDs"
    );
    assert_eq!(deltas, format!("BURST_DONE:{expected_burst_pairs}"));
    *seqs.last().unwrap()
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

    // Stream 1 from since_seq=0 reads full ordered unique backlog through Turn 1 `turn_completed`.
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
    let mut t1_deltas = String::new();
    let mut saw_t1_completed = false;
    while !saw_t1_completed {
        let frame = sse1
            .expect_event(Duration::from_secs(3), "Turn 1 backlog event")
            .await;
        let payload: Value = serde_json::from_str(&frame.data).expect("valid SSE json");
        let seq = payload["seq"].as_i64().expect("seq");
        assert_eq!(frame.id.as_deref(), Some(seq.to_string().as_str()));
        t1_seqs.push(seq);
        if frame.event.as_deref() == Some("delta_text")
            && let Some(d) = payload["payload"]["delta"].as_str()
        {
            t1_deltas.push_str(d);
        }
        if frame.event.as_deref() == Some("turn_completed")
            && payload["turn_id"].as_str() == Some(&t1_id)
        {
            saw_t1_completed = true;
        }
    }
    assert!(
        saw_t1_completed,
        "Stream 1 must reach Turn 1 turn_completed"
    );
    assert_eq!(t1_deltas, "ACK:hello world");
    assert!(t1_seqs.len() >= 2);
    for w in t1_seqs.windows(2) {
        assert_eq!(w[1], w[0] + 1, "Turn 1 seq must be strictly contiguous");
    }
    let last_t1_seq = *t1_seqs.last().unwrap();
    drop(sse1);

    // Turn 2: gated stream so `part1` sits in backlog while `part2|part3` arrive live!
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

    // Stream 2 MUST receive `part1` from backlog BEFORE releasing `sse_g1`.
    let mut t2_seqs = Vec::new();
    let mut seen_t2_seqs = HashSet::new();
    let mut t2_deltas = Vec::new();
    let mut saw_part1_before_release = false;
    while !saw_part1_before_release {
        let frame = sse2
            .expect_event(Duration::from_secs(5), "Turn 2 pre-release backlog part1")
            .await;
        let payload: Value = serde_json::from_str(&frame.data).expect("valid SSE json");
        let seq = payload["seq"].as_i64().unwrap();
        assert!(
            seq > last_t1_seq,
            "Last-Event-ID={last_t1_seq} must filter out Turn 1 events, got seq={seq}"
        );
        assert!(seen_t2_seqs.insert(seq), "duplicate SSE seq={seq}");
        assert_ne!(
            frame.event.as_deref(),
            Some("turn_completed"),
            "Turn 2 must not complete before gate release"
        );
        t2_seqs.push(seq);
        if frame.event.as_deref() == Some("delta_text") {
            let delta = payload["payload"]["delta"]
                .as_str()
                .expect("delta_text payload.delta")
                .to_string();
            t2_deltas.push(delta.clone());
            if delta == "part1" {
                saw_part1_before_release = true;
            }
        }
    }
    assert!(
        saw_part1_before_release,
        "Stream 2 must receive `part1` before gate release"
    );

    // Release gate AFTER observing `part1` so remaining deltas cross backlog-to-live over TCP.
    ctx.harness.release("sse_g1");

    let mut saw_completed = false;
    while !saw_completed {
        let frame = sse2
            .expect_event(Duration::from_secs(5), "Turn 2 live event")
            .await;
        let payload: Value = serde_json::from_str(&frame.data).expect("valid SSE json");
        let seq = payload["seq"].as_i64().unwrap();
        assert!(seq > last_t1_seq);
        assert!(seen_t2_seqs.insert(seq), "duplicate SSE seq={seq}");
        t2_seqs.push(seq);
        if frame.event.as_deref() == Some("delta_text") {
            t2_deltas.push(
                payload["payload"]["delta"]
                    .as_str()
                    .expect("delta_text payload.delta")
                    .to_string(),
            );
        }
        if frame.event.as_deref() == Some("turn_completed")
            && payload["turn_id"].as_str() == Some(&t2_id)
        {
            saw_completed = true;
        }
    }
    assert!(saw_completed, "must observe Turn 2 turn_completed live");
    assert_eq!(t2_deltas, vec!["part1", "part2", "part3"]);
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
        .expect_event(Duration::from_secs(3), "Stream 3 first Turn 2 event")
        .await;
    let first_seq3 = serde_json::from_str::<Value>(&first_f3.data).unwrap()["seq"]
        .as_i64()
        .unwrap();
    assert_eq!(
        first_seq3,
        last_t1_seq + 1,
        "since_seq must dominate smaller Last-Event-ID"
    );
    drop(sse3);

    // TCP burst test: open SSE at last_t2_seq, burst 140 tool call pairs, and verify exact
    // 140 unique started + 140 unique completed tool-call pairs with contiguous seqs.
    let mut sse_tcp = SseClient::connect(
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

    let mut tcp_seqs = Vec::new();
    let mut tcp_seen_seqs = HashSet::new();
    let mut tcp_started = HashSet::new();
    let mut tcp_completed = HashSet::new();
    let mut tcp_deltas = String::new();
    let mut tcp_turn_completed = false;
    while !tcp_turn_completed {
        let frame = sse_tcp
            .expect_event(Duration::from_secs(5), "Turn 3 TCP burst event")
            .await;
        let payload: Value = serde_json::from_str(&frame.data).unwrap();
        let seq = payload["seq"].as_i64().unwrap();
        assert!(tcp_seen_seqs.insert(seq), "duplicate TCP burst seq={seq}");
        tcp_seqs.push(seq);
        match frame.event.as_deref() {
            Some("tool_call_started") => {
                let cid = payload["payload"]["call_id"]
                    .as_str()
                    .expect("tool_call_started call_id")
                    .to_string();
                assert!(
                    tcp_started.insert(cid.clone()),
                    "duplicate TCP tool_call_started call_id={cid}"
                );
            }
            Some("tool_call_completed") => {
                let cid = payload["payload"]["call_id"]
                    .as_str()
                    .expect("tool_call_completed call_id")
                    .to_string();
                assert!(
                    tcp_completed.insert(cid.clone()),
                    "duplicate TCP tool_call_completed call_id={cid}"
                );
            }
            Some("delta_text") => {
                if let Some(d) = payload["payload"]["delta"].as_str() {
                    tcp_deltas.push_str(d);
                }
            }
            Some("turn_completed") if payload["turn_id"].as_str() == Some(&t3_id) => {
                tcp_turn_completed = true;
            }
            _ => {}
        }
    }
    assert!(
        tcp_turn_completed,
        "TCP SSE client must receive Turn 3 turn_completed"
    );
    let expected_140: HashSet<String> = (0..140).map(|i| format!("burst_call_{i}")).collect();
    assert_eq!(tcp_started, expected_140);
    assert_eq!(tcp_completed, expected_140);
    assert_eq!(tcp_deltas, "BURST_DONE:140");
    assert_eq!(tcp_seqs[0], last_t2_seq + 1);
    for w in tcp_seqs.windows(2) {
        assert_eq!(
            w[1],
            w[0] + 1,
            "TCP burst stream must have zero gaps or duplicates"
        );
    }
    let last_t3_seq = *tcp_seqs.last().unwrap();
    drop(sse_tcp);

    // Deterministic `RecvError::Lagged` DB catch-up test: open an unpolled SSE response directly
    // through the real router so the handler's 64-slot `mpsc::channel` fills and blocks while
    // 190 tool-call pairs (384 events > 64 + 256 session broadcast capacity) overflow the
    // 256-slot session broadcast bus BEFORE we poll a single byte of the response body!
    let app = build_router(ctx.state.clone()).expect("build router for lagged SSE test");
    let lag_req = http::Request::builder()
        .method(http::Method::GET)
        .uri(format!(
            "/api/v1/chat/sessions/{sid}/stream?since_seq={last_t3_seq}"
        ))
        .header(
            http::header::AUTHORIZATION,
            format!("Bearer {}", ctx.owner_bearer),
        )
        .header(http::header::ACCEPT, "text/event-stream")
        .body(Body::empty())
        .unwrap();
    let lag_resp = app.oneshot(lag_req).await.expect("oneshot lagged SSE");
    assert_eq!(lag_resp.status(), StatusCode::OK);

    // Keep `lag_resp` completely unpolled while Turn 4 publishes 190 pairs (384 events > 320).
    let t4 = ctx.submit_turn(&sid, "burst:lag_overflow_g2:190").await;
    let t4_id = t4["turn"]["id"].as_str().unwrap().to_string();
    ctx.harness
        .wait_reached("lag_overflow_g2", Duration::from_secs(5))
        .await;
    ctx.harness.release("lag_overflow_g2");
    assert_eq!(
        ctx.wait_turn_terminal(&sid, &t4_id).await["status"],
        "completed"
    );

    let _last_t4_seq =
        read_unpolled_sse_until_completed(lag_resp.into_body(), &t4_id, last_t3_seq + 1, 190).await;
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

    let mut snapshot_rooms = HashMap::new();
    while snapshot_rooms.len() < 2 {
        let frame = sse1
            .expect_event(Duration::from_secs(3), "initial room_snapshot frame")
            .await;
        assert_eq!(frame.event.as_deref(), Some("room_snapshot"));
        let ev: Value = serde_json::from_str(&frame.data).unwrap();
        let rid = ev["room_id"].as_str().unwrap().to_string();
        let turn_count = ev["payload_json"]["room"]["turn_count"].as_i64().unwrap();
        snapshot_rooms.insert(rid, turn_count);
    }
    assert_eq!(snapshot_rooms.get(&room_a), Some(&0));
    assert_eq!(snapshot_rooms.get(&room_b), Some(&0));

    // Trigger live turns in both rooms and capture exact owner message IDs + enqueued turn IDs.
    let mut expected_owner_msg_ids: HashMap<String, (String, String)> = HashMap::new();
    let mut expected_turn_ids: HashMap<String, String> = HashMap::new();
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
        let post_body: Value = post_resp.json().await.unwrap();
        let owner_msg_id = post_body["message"]["id"].as_str().unwrap().to_string();
        assert_eq!(post_body["message"]["content"], msg);
        let enqueued = post_body["enqueued_turns"].as_array().unwrap();
        assert_eq!(enqueued.len(), 1);
        let tid = enqueued[0]["id"].as_str().unwrap().to_string();
        assert_eq!(
            enqueued[0]["target_agent_id"].as_str(),
            Some(ctx.agent_codex.as_str())
        );
        expected_owner_msg_ids.insert(rid.clone(), (owner_msg_id, msg.to_string()));
        expected_turn_ids.insert(rid.clone(), tid);
    }

    let mut seen_owner_msgs: HashMap<String, (String, String)> = HashMap::new();
    let mut seen_agent_msgs: HashMap<String, (String, String, String)> = HashMap::new();
    let mut completed_turns: HashMap<String, (String, String)> = HashMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while (completed_turns.len() < 2 || seen_agent_msgs.len() < 2 || seen_owner_msgs.len() < 2)
        && tokio::time::Instant::now() < deadline
    {
        let frame = sse1
            .expect_event(Duration::from_secs(3), "comms live SSE event")
            .await;
        let ev: Value = serde_json::from_str(&frame.data).unwrap();
        let rid = ev["room_id"].as_str().unwrap().to_string();
        match frame.event.as_deref() {
            Some("message_posted") => {
                let msg = &ev["payload_json"]["message"];
                let mid = msg["id"].as_str().unwrap().to_string();
                let content = msg["content"].as_str().unwrap().to_string();
                match msg["sender_kind"].as_str() {
                    Some("owner") => {
                        seen_owner_msgs.insert(rid, (mid, content));
                    }
                    Some("agent") => {
                        let sender_agent_id = msg["sender_agent_id"]
                            .as_str()
                            .expect("agent message sender_agent_id")
                            .to_string();
                        seen_agent_msgs.insert(rid, (mid, sender_agent_id, content));
                    }
                    other => panic!("unexpected sender_kind: {other:?}"),
                }
            }
            Some("turn_completed") => {
                let tid = ev["turn_id"]
                    .as_str()
                    .or_else(|| ev["payload_json"]["turn_id"].as_str())
                    .expect("turn_completed turn_id")
                    .to_string();
                let target_agent = ev["payload_json"]["target_agent_id"]
                    .as_str()
                    .expect("turn_completed target_agent_id")
                    .to_string();
                completed_turns.insert(rid, (tid, target_agent));
            }
            _ => {}
        }
    }

    // Assert exact owner message IDs & contents, exact turn IDs & responder agent identity,
    // and exact persisted agent reply IDs & contents in both rooms.
    for (rid, expected_prompt) in [(&room_a, "Hello Room Alpha"), (&room_b, "Hello Room Beta")] {
        assert_eq!(
            seen_owner_msgs.get(rid),
            expected_owner_msg_ids.get(rid),
            "SSE owner message_posted must match exact owner message ID & content for {rid}"
        );
        assert_eq!(
            completed_turns.get(rid),
            Some(&(
                expected_turn_ids[rid].clone(),
                ctx.agent_codex.as_str().to_string()
            )),
            "SSE turn_completed must match exact turn_id and responder agent_id for {rid}"
        );
        let (sse_agent_mid, sse_agent_id, sse_agent_content) = seen_agent_msgs
            .get(rid)
            .unwrap_or_else(|| panic!("missing agent message_posted SSE for {rid}"));
        assert_eq!(sse_agent_id, ctx.agent_codex.as_str());
        assert_eq!(sse_agent_content, &format!("ACK:{expected_prompt}"));

        // Cross-check exact message IDs & turn ID against REST room detail.
        let detail: Value = ctx
            .http
            .get(format!("{}/api/v1/comms/rooms/{rid}", ctx.base_url))
            .bearer_auth(&ctx.owner_bearer)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let msgs = detail["messages"].as_array().unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(
            msgs[0]["id"].as_str(),
            Some(expected_owner_msg_ids[rid].0.as_str())
        );
        assert_eq!(msgs[1]["id"].as_str(), Some(sse_agent_mid.as_str()));
        assert_eq!(
            msgs[1]["sender_agent_id"].as_str(),
            Some(ctx.agent_codex.as_str())
        );
        assert_eq!(
            msgs[1]["content"].as_str(),
            Some(sse_agent_content.as_str())
        );
        let turns = detail["turns"].as_array().unwrap();
        assert_eq!(turns.len(), 1);
        assert_eq!(
            turns[0]["id"].as_str(),
            Some(expected_turn_ids[rid].as_str())
        );
        assert_eq!(turns[0]["status"], "completed");
    }
    drop(sse1);

    // Reconnect and verify exact updated room snapshots (`turn_count == 1`, `message_count == 2`)
    // + live room closure.
    let mut sse2 = SseClient::connect(
        &ctx.http,
        &format!("{}/api/v1/comms/events/stream", ctx.base_url),
        &ctx.owner_bearer,
        None,
    )
    .await;
    let mut reconnected_snapshots: HashMap<String, (i64, u64)> = HashMap::new();
    while reconnected_snapshots.len() < 2 {
        let frame = sse2
            .expect_event(Duration::from_secs(3), "reconnected room_snapshot")
            .await;
        assert_eq!(frame.event.as_deref(), Some("room_snapshot"));
        let ev: Value = serde_json::from_str(&frame.data).unwrap();
        let rid = ev["room_id"].as_str().unwrap().to_string();
        let turns = ev["payload_json"]["room"]["turn_count"].as_i64().unwrap();
        let msg_count = ev["payload_json"]["room"]["message_count"]
            .as_u64()
            .unwrap();
        reconnected_snapshots.insert(rid, (turns, msg_count));
    }
    assert_eq!(reconnected_snapshots.get(&room_a), Some(&(1, 2)));
    assert_eq!(reconnected_snapshots.get(&room_b), Some(&(1, 2)));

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
        let frame = sse2
            .expect_event(Duration::from_secs(2), "room_closed live event")
            .await;
        let ev: Value = serde_json::from_str(&frame.data).unwrap();
        if frame.event.as_deref() == Some("room_closed")
            && ev["room_id"].as_str() == Some(room_a.as_str())
        {
            saw_closed = true;
            break;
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
// Scenario 3: Opposing Atomic Approval Resolution Race (Approve vs Reject)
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

    // Race OPPOSING decisions (Approve vs Reject with distinct notes) on the same decision_card_id
    // while preserving each response's identity!
    let url = format!(
        "{}/api/v1/chat/sessions/{sid}/approvals/{card_id}/resolve",
        ctx.base_url
    );
    let approve_note = "race approve note alpha";
    let reject_note = "race reject note beta";
    let approve_req = ctx
        .http
        .post(&url)
        .bearer_auth(&ctx.owner_bearer)
        .json(&json!({ "approve": true, "note": approve_note }))
        .send();
    let reject_req = ctx
        .http
        .post(&url)
        .bearer_auth(&ctx.owner_bearer)
        .json(&json!({ "approve": false, "note": reject_note }))
        .send();
    let (approve_res, reject_res) = tokio::join!(approve_req, reject_req);
    let approve_res = approve_res.expect("approve request");
    let reject_res = reject_res.expect("reject request");
    let approve_status = approve_res.status();
    let reject_status = reject_res.status();

    let winner_approved = match (approve_status, reject_status) {
        (StatusCode::OK, StatusCode::CONFLICT) => {
            let body: Value = approve_res.json().await.unwrap();
            assert_eq!(body["decision_card_id"], card_id);
            assert_eq!(body["approved"], true);
            assert_eq!(body["resolution"], "approved");
            true
        }
        (StatusCode::CONFLICT, StatusCode::OK) => {
            let body: Value = reject_res.json().await.unwrap();
            assert_eq!(body["decision_card_id"], card_id);
            assert_eq!(body["approved"], false);
            assert_eq!(body["resolution"], "rejected");
            false
        }
        other => panic!(
            "opposing atomic CAS race must yield one 200 OK and one 409 Conflict, got (approve={:?}, reject={:?})",
            other.0, other.1
        ),
    };

    assert_eq!(
        ctx.wait_turn_terminal(&sid, &t1_id).await["status"],
        "completed",
        "turn must complete cleanly (any unexpected approval receiver close fails immediately)"
    );
    assert_eq!(
        ctx.harness.approval_resumes.load(Ordering::SeqCst),
        1,
        "provider must resume exactly once"
    );

    // 1. Provider-received decision MUST match the HTTP race winner!
    // Product-scoped chat approval without a bound repository uses a ClarificationQuestion
    // DecisionCard, whose accepted resolution label is `"answered"` (and `"rejected"` on reject).
    let expected_resolution = if winner_approved {
        "answered"
    } else {
        "rejected"
    };
    let provider_decisions = ctx.harness.approval_decisions();
    assert_eq!(provider_decisions.len(), 1);
    assert_eq!(provider_decisions[0].approved, winner_approved);
    assert_eq!(
        provider_decisions[0].decision_card_id.as_deref(),
        Some(card_id.as_str())
    );
    assert_eq!(provider_decisions[0].resolution, expected_resolution);
    if winner_approved {
        assert_eq!(provider_decisions[0].reason, None);
    } else {
        assert_eq!(provider_decisions[0].reason.as_deref(), Some(reject_note));
    }

    // 2. Persisted inbox card MUST match the HTTP race winner!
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
    let card = inbox_after["cards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"].as_str() == Some(card_id.as_str()))
        .expect("resolved decision card present in inbox");
    assert_eq!(card["status"], "resolved");
    if winner_approved {
        assert_eq!(card["resolution"]["action"], "accept");
        assert_eq!(card["resolution"]["note"], approve_note);
    } else {
        assert_eq!(card["resolution"]["action"], "request_changes");
        assert_eq!(card["resolution"]["note"], reject_note);
    }

    // 3. Durable `approval_resolved` event MUST match the HTTP race winner (and occur once)!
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
    let resolved_events: Vec<&Value> = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| {
            e["event_type"] == "approval_resolved"
                && e["payload"]["decision_card_id"].as_str() == Some(card_id.as_str())
        })
        .collect();
    assert_eq!(
        resolved_events.len(),
        1,
        "must record exactly one approval_resolved event"
    );
    assert_eq!(resolved_events[0]["payload"]["approved"], winner_approved);
    assert_eq!(
        resolved_events[0]["payload"]["resolution"],
        expected_resolution
    );
    if !winner_approved {
        assert_eq!(resolved_events[0]["payload"]["reason"], reject_note);
    }

    // 4. Persisted assistant message MUST match the HTTP race winner!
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
    let agent_msg = detail["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "agent")
        .expect("persisted agent reply");
    let expected_reply = if winner_approved {
        format!("APPROVED:{expected_resolution}")
    } else {
        format!("REJECTED:{expected_resolution}:{reject_note}")
    };
    assert_eq!(agent_msg["content"], expected_reply);
}

// ---------------------------------------------------------------------------
// Scenario 4: MCP Turn-Scoped Credential Lifecycle & Bounded Revocation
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

    // 2. Live turn 1 receives a scoped worker bearer token with exact identity/turn scope,
    //    supports real typed worker actions while live, and revokes on completion.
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
    let me1_resp = ctx
        .http
        .get(format!("{}/api/v1/worker/me", ctx.base_url))
        .bearer_auth(&tok1)
        .send()
        .await
        .unwrap();
    assert_eq!(me1_resp.status(), StatusCode::OK);
    let me1: Value = me1_resp.json().await.unwrap();
    let tok1_id = me1["token_id"].as_str().expect("token_id").to_string();
    assert!(!tok1_id.is_empty());
    assert_eq!(me1["org_id"], "org_behav");
    assert_eq!(me1["agent_id"], ctx.agent_codex.as_str());
    assert_eq!(me1["label"], format!("chat:{live_sid}:1"));

    // Real typed worker action: create an inline chat question with `tok1` while Turn 1 is live.
    let q_resp = ctx
        .http
        .post(format!("{}/api/v1/worker/questions", ctx.base_url))
        .bearer_auth(&tok1)
        .json(&json!({
            "title": "Confirm staging deploy window",
            "questions": [{
                "id": "q1",
                "prompt": "Deploy now or wait for nightly?",
                "options": [
                    { "id": "now", "label": "Deploy now" },
                    { "id": "nightly", "label": "Wait for nightly" }
                ],
                "allow_custom": false
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(q_resp.status(), StatusCode::CREATED);
    let q_body: Value = q_resp.json().await.unwrap();
    assert_eq!(q_body["source_kind"], "chat");
    assert_eq!(q_body["chat_session_id"], live_sid);
    let q_id = q_body["question_id"].as_str().expect("question_id string");
    assert!(q_id.starts_with("aq_") && q_id.len() > 6);

    // Verify the persisted question in session detail binds strictly to the executing chat_turn_id.
    let detail_resp = ctx
        .http
        .get(format!("{}/api/v1/chat/sessions/{live_sid}", ctx.base_url))
        .bearer_auth(&ctx.owner_bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(detail_resp.status(), StatusCode::OK);
    let detail_body: Value = detail_resp.json().await.unwrap();
    let saved_question = detail_body["questions"]
        .as_array()
        .expect("session detail questions array")
        .iter()
        .find(|q| q["id"].as_str() == Some(q_id))
        .expect("persisted worker question must be present in session detail");
    assert_eq!(
        saved_question["turn_id"].as_str(),
        Some(t1_id.as_str()),
        "persisted question turn_id must match executing chat_turn_id"
    );

    // Complete turn 1 -> token MUST be revoked within a bounded deadline (401).
    ctx.harness.release("mcp_done_g1");
    assert_eq!(
        ctx.wait_turn_terminal(&live_sid, &t1_id).await["status"],
        "completed"
    );
    wait_worker_token_revoked(
        &ctx.http,
        &ctx.base_url,
        &tok1,
        Duration::from_secs(5),
        "turn 1 completion",
    )
    .await;
    let revoked_action = ctx
        .http
        .post(format!("{}/api/v1/worker/questions", ctx.base_url))
        .bearer_auth(&tok1)
        .json(&json!({
            "title": "Must fail after revocation",
            "questions": [{
                "id": "q1",
                "prompt": "Should be rejected",
                "options": [{ "id": "a", "label": "A" }],
                "allow_custom": false
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(revoked_action.status(), StatusCode::UNAUTHORIZED);

    // 3. Interrupted turn 2 receives a DISTINCT token (`tok2 != tok1`) & revokes on interruption.
    let t2 = ctx.submit_turn(&live_sid, "mcp_probe:mcp_int_g2").await;
    let t2_id = t2["turn"]["id"].as_str().unwrap().to_string();
    ctx.harness
        .wait_reached("mcp_int_g2", Duration::from_secs(5))
        .await;
    let tok2 = ctx
        .harness
        .captured_token("mcp_int_g2")
        .expect("turn 2 worker token");
    assert_ne!(
        tok2, tok1,
        "successive turns must receive distinct ephemeral worker tokens"
    );
    let me2_resp = ctx
        .http
        .get(format!("{}/api/v1/worker/me", ctx.base_url))
        .bearer_auth(&tok2)
        .send()
        .await
        .unwrap();
    assert_eq!(me2_resp.status(), StatusCode::OK);
    let me2: Value = me2_resp.json().await.unwrap();
    let tok2_id = me2["token_id"].as_str().expect("token_id 2").to_string();
    assert_ne!(tok2_id, tok1_id);
    assert_eq!(me2["agent_id"], ctx.agent_codex.as_str());
    assert_eq!(me2["label"], format!("chat:{live_sid}:2"));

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
    wait_worker_token_revoked(
        &ctx.http,
        &ctx.base_url,
        &tok2,
        Duration::from_secs(5),
        "turn 2 interruption",
    )
    .await;

    // 4. Failed turn 3 receives a third DISTINCT token (`tok3`) and revokes cleanly on failure!
    let t3 = ctx.submit_turn(&live_sid, "mcp_fail:mcp_fail_g3").await;
    let t3_id = t3["turn"]["id"].as_str().unwrap().to_string();
    ctx.harness
        .wait_reached("mcp_fail_g3", Duration::from_secs(5))
        .await;
    let tok3 = ctx
        .harness
        .captured_token("mcp_fail_g3")
        .expect("turn 3 worker token");
    assert_ne!(tok3, tok1);
    assert_ne!(tok3, tok2);
    let me3_resp = ctx
        .http
        .get(format!("{}/api/v1/worker/me", ctx.base_url))
        .bearer_auth(&tok3)
        .send()
        .await
        .unwrap();
    assert_eq!(me3_resp.status(), StatusCode::OK);
    let me3: Value = me3_resp.json().await.unwrap();
    assert_ne!(me3["token_id"].as_str().unwrap(), tok1_id);
    assert_ne!(me3["token_id"].as_str().unwrap(), tok2_id);
    assert_eq!(me3["label"], format!("chat:{live_sid}:3"));

    ctx.harness.release("mcp_fail_g3");
    assert_eq!(
        ctx.wait_turn_terminal(&live_sid, &t3_id).await["status"],
        "failed"
    );
    wait_worker_token_revoked(
        &ctx.http,
        &ctx.base_url,
        &tok3,
        Duration::from_secs(5),
        "turn 3 failure",
    )
    .await;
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

    // Steering queued (non-running) Turn 2 MUST be rejected with 409 Conflict.
    let steer_queued = ctx
        .http
        .post(format!(
            "{}/api/v1/chat/sessions/{sid}/turns/{t2_id}/steer",
            ctx.base_url
        ))
        .bearer_auth(&ctx.owner_bearer)
        .json(&json!({ "content": "wrong target" }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        steer_queued.status(),
        StatusCode::CONFLICT,
        "steering a queued turn must be rejected with 409 Conflict"
    );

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

    // Stale-turn steer rejection: steering already-interrupted Turn 1 MUST return 409 Conflict.
    let steer_stale = ctx
        .http
        .post(format!(
            "{}/api/v1/chat/sessions/{sid}/turns/{t1_id}/steer",
            ctx.base_url
        ))
        .bearer_auth(&ctx.owner_bearer)
        .json(&json!({ "content": "too late" }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        steer_stale.status(),
        StatusCode::CONFLICT,
        "steering a terminal/interrupted turn must be rejected with 409 Conflict"
    );

    // Submit Turn 3 -> must execute cleanly and succeed.
    let t3 = ctx.submit_turn(&sid, "fresh turn after stop").await;
    let t3_id = t3["turn"]["id"].as_str().unwrap().to_string();
    assert_eq!(
        ctx.wait_turn_terminal(&sid, &t3_id).await["status"],
        "completed"
    );

    // Assert exact ordered provider calls: ONLY [Turn 1, Turn 3]; Turn 2 NEVER hit provider!
    let calls = ctx.harness.calls();
    assert_eq!(
        calls.len(),
        2,
        "expected exact 2 provider invocations (Turn 1 then Turn 3), got: {calls:?}"
    );
    assert_eq!(calls[0].turn_id, t1_id);
    assert_eq!(calls[0].prompt, "hold_steer:qs_g1");
    assert_eq!(calls[0].steers, vec!["tighten assertions"]);
    assert!(calls[0].interrupted);

    assert_eq!(calls[1].turn_id, t3_id);
    assert_eq!(calls[1].prompt, "fresh turn after stop");
    assert!(calls[1].steers.is_empty());
    assert!(!calls[1].interrupted);

    // Verify exact cancellation history semantics passed to Turn 3: interrupted Turn 1's streamed
    // partial reply (including steered guidance) is retained, while cancelled queued Turn 2 has
    // zero agent reply in history.
    assert_eq!(
        calls[1].history,
        vec![
            ("owner".to_string(), "hold_steer:qs_g1".to_string()),
            ("owner".to_string(), "queued never run".to_string()),
            ("owner".to_string(), "tighten assertions".to_string()),
            (
                "agent".to_string(),
                "Working... STEERED:tighten assertions".to_string()
            ),
        ],
        "Turn 3 provider history must match exact post-cancellation lineage"
    );

    // Verify exact persisted message & turn ownership, roles, statuses, and contents.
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
    let agent_messages: Vec<&Value> = messages.iter().filter(|m| m["role"] == "agent").collect();
    assert_eq!(
        agent_messages.len(),
        2,
        "only Turn 1 (interrupted with partial reply) and Turn 3 (completed) must own agent messages: {agent_messages:?}"
    );
    assert_eq!(agent_messages[0]["status"], "completed");
    assert_eq!(
        agent_messages[0]["content"],
        "Working... STEERED:tighten assertions"
    );
    assert_eq!(agent_messages[1]["status"], "completed");
    assert_eq!(agent_messages[1]["content"], "ACK:fresh turn after stop");

    let turns_list: Value = ctx
        .http
        .get(format!("{}/api/v1/chat/sessions/{sid}/turns", ctx.base_url))
        .bearer_auth(&ctx.owner_bearer)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let turns = turns_list["turns"].as_array().unwrap();
    let t1_rec = turns
        .iter()
        .find(|t| t["id"].as_str() == Some(&t1_id))
        .expect("Turn 1 record");
    let t2_rec = turns
        .iter()
        .find(|t| t["id"].as_str() == Some(&t2_id))
        .expect("Turn 2 record");
    let t3_rec = turns
        .iter()
        .find(|t| t["id"].as_str() == Some(&t3_id))
        .expect("Turn 3 record");
    assert_eq!(t1_rec["status"], "interrupted");
    assert_eq!(t1_rec["agent_message_id"], agent_messages[0]["id"]);
    assert_eq!(t2_rec["status"], "interrupted");
    assert!(
        t2_rec["agent_message_id"].is_null(),
        "cancelled queued Turn 2 must NOT own any agent message"
    );
    assert_eq!(t3_rec["status"], "completed");
    assert_eq!(t3_rec["agent_message_id"], agent_messages[1]["id"]);

    let owner_contents: Vec<&str> = messages
        .iter()
        .filter(|m| m["role"] == "owner")
        .filter_map(|m| m["content"].as_str())
        .collect();
    assert_eq!(
        owner_contents,
        vec![
            "hold_steer:qs_g1",
            "queued never run",
            "tighten assertions",
            "fresh turn after stop",
        ]
    );
}

// ---------------------------------------------------------------------------
// Scenario 6: Compaction Lineage Contract (>4 messages)
// ---------------------------------------------------------------------------

async fn scenario_compaction_lineage_contract(ctx: &TestContext) {
    let sid = ctx
        .create_session(&ctx.agent_codex, "approval_required", None)
        .await;

    // Seed >4 messages (3 completed turns = 6 messages: #1..#6) establishing handle h1.
    let mut first_handle = None;
    for (idx, tag) in [(1, "unique-alpha"), (2, "unique-beta"), (3, "unique-gamma")] {
        let t = ctx
            .submit_turn(&sid, &format!("seed msg {idx} {tag}"))
            .await;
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

    // 1. Active turn -> 409 Conflict (direct call WITHOUT idle retry!).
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
    let compact_409_status = compact_409.status();
    let compact_409_body: Value = compact_409.json().await.unwrap();
    assert_eq!(compact_409_status, StatusCode::CONFLICT);
    assert!(
        is_worker_busy_conflict(compact_409_status, &compact_409_body),
        "expected worker-busy 409 conflict message; got: {compact_409_body}"
    );

    // 2. Native compaction (`ok`) retries cleanly across the live 409 worker-busy response until
    //    the active turn releases its worker slot, then preserves handle & updates usage.
    ctx.harness.set_compact_mode(CompactMode::Ok);
    let (busy_tx, busy_rx) = tokio::sync::oneshot::channel::<()>();
    let ((compact_ok_status, ok_body), saw_worker_busy) = tokio::join!(
        compact_when_idle_with_busy_hook(ctx, &sid, Some(busy_tx)),
        async {
            let observed = busy_rx.await.is_ok();
            ctx.harness.release("cmp_active_g1");
            observed
        }
    );
    assert!(
        saw_worker_busy,
        "compact_when_idle must observe and retry a 409 worker-busy response while the turn is active"
    );
    assert_eq!(
        ctx.wait_turn_terminal(&sid, &active_tid).await["status"],
        "completed"
    );
    assert_eq!(compact_ok_status, StatusCode::OK, "body={ok_body}");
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

    // Snapshot compaction events before testing 503 Unavailable to verify unchanged lineage!
    let events_before_503: Value = ctx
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
    let compact_events_before_503: Vec<Value> = events_before_503["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["event_type"] == "context_compacted")
        .cloned()
        .collect();
    assert_eq!(compact_events_before_503.len(), 1);
    assert_eq!(
        compact_events_before_503[0]["payload"]["preserve_runtime_handle"],
        true
    );

    // 3. Unavailable compaction returns 503 while preserving handle AND leaving history/lineage unchanged!
    ctx.harness.set_compact_mode(CompactMode::Unavailable);
    let (compact_503_status, _) = compact_when_idle(ctx, &sid).await;
    assert_eq!(compact_503_status, StatusCode::SERVICE_UNAVAILABLE);

    let events_after_503: Value = ctx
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
    let compact_events_after_503: Vec<Value> = events_after_503["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["event_type"] == "context_compacted")
        .cloned()
        .collect();
    assert_eq!(
        compact_events_after_503, compact_events_before_503,
        "503 unavailable compaction must NOT alter durable compaction events or boundary"
    );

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
    assert_eq!(
        still_call.history[0], reused_call.history[0],
        "503 unavailable compaction must leave system compaction summary & boundary unchanged"
    );
    assert_eq!(
        &still_call.history[..reused_call.history.len()],
        reused_call.history.as_slice(),
        "503 unavailable compaction must preserve prior history prefix verbatim"
    );

    // Capture exact messages #1..#12 before Expired fallback compaction.
    let detail_before_fb: Value = ctx
        .http
        .get(format!("{}/api/v1/chat/sessions/{sid}", ctx.base_url))
        .bearer_auth(&ctx.owner_bearer)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let msgs_before_fb = detail_before_fb["messages"].as_array().unwrap();
    assert_eq!(msgs_before_fb.len(), 12);
    let expected_boundary_seq = msgs_before_fb[7]["seq"].as_i64().unwrap();
    let expected_trailing_4: Vec<(String, String)> = msgs_before_fb[8..12]
        .iter()
        .map(|m| {
            (
                m["role"].as_str().unwrap().to_string(),
                m["content"].as_str().unwrap().to_string(),
            )
        })
        .collect();

    // 4. Expired handle fallback evicts handle & creates fresh handle with exact summary + 4 retained messages!
    ctx.harness.set_compact_mode(CompactMode::Expired);
    let (compact_fb_status, fb_body) = compact_when_idle(ctx, &sid).await;
    assert_eq!(compact_fb_status, StatusCode::OK, "body={fb_body}");

    let events_after_fb: Value = ctx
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
    let latest_compact_ev = events_after_fb["events"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|e| e["event_type"] == "context_compacted")
        .expect("fallback context_compacted event");
    assert_eq!(
        latest_compact_ev["payload"]["compacted_through_message_seq"],
        expected_boundary_seq
    );
    assert!(
        !latest_compact_ev["payload"]
            .get("preserve_runtime_handle")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        "fallback context_compacted must not set preserve_runtime_handle=true: {latest_compact_ev}"
    );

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
    let h2 = fresh_call.thread_id.clone();
    assert!(
        fresh_call.had_summary,
        "fresh post-fallback turn must include genuine non-empty compaction summary"
    );
    assert_eq!(
        fresh_call.history.len(),
        5,
        "expected [system summary] + 4 retained trailing messages, got: {:?}",
        fresh_call.history
    );
    let (summary_role, summary_text) = &fresh_call.history[0];
    assert_eq!(summary_role, "system");
    assert!(
        summary_text.starts_with(&format!(
            "Compacted conversation summary (messages #1..=#{expected_boundary_seq}; last 4 messages retained verbatim below):"
        )),
        "unexpected compaction summary header: {summary_text}"
    );
    assert!(
        summary_text.contains("seed msg 1 unique-alpha"),
        "compaction summary must preserve first seed message text: {summary_text}"
    );
    assert!(
        summary_text.contains("seed msg 3 unique-gamma")
            || summary_text.contains("Working... DONE"),
        "compaction summary must contain recent compacted turn text: {summary_text}"
    );
    assert_eq!(
        &fresh_call.history[1..],
        expected_trailing_4.as_slice(),
        "post-compaction history must retain the exact 4 trailing messages in order"
    );
    for (role, text) in &fresh_call.history[1..] {
        assert!(
            !text.contains("unique-alpha")
                && !text.contains("unique-beta")
                && !text.contains("unique-gamma")
                && !text.contains("cmp_active_g1"),
            "earlier compacted messages must NOT be duplicated in verbatim history tail: ({role}, {text})"
        );
    }

    // Subsequent turn reuses the fresh handle `h2`!
    let t_reuse_h2 = ctx.submit_turn(&sid, "after fresh handle").await;
    let tid_reuse_h2 = t_reuse_h2["turn"]["id"].as_str().unwrap().to_string();
    assert_eq!(
        ctx.wait_turn_terminal(&sid, &tid_reuse_h2).await["status"],
        "completed"
    );
    let reuse_h2_call = ctx
        .harness
        .calls()
        .into_iter()
        .find(|c| c.turn_id == tid_reuse_h2)
        .unwrap();
    assert!(
        reuse_h2_call.reused,
        "subsequent turn after fallback compact must reuse the fresh handle"
    );
    assert_eq!(reuse_h2_call.thread_id, h2);

    // 5. Non-native compact runtime (Antigravity, supports_native_compact=false) with >4 messages
    //    evicts handle, injects real summary + 4 retained trailing messages, and reuses fresh handle.
    let agy_sid = ctx
        .create_session(&ctx.agent_antigravity, "approval_required", None)
        .await;
    let mut agy_h1 = None;
    for (idx, tag) in [(1, "agy-alpha"), (2, "agy-beta"), (3, "agy-gamma")] {
        let t = ctx
            .submit_turn(&agy_sid, &format!("agy msg {idx} {tag}"))
            .await;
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
    let (agy_compact_status, agy_compact_body) = compact_when_idle(ctx, &agy_sid).await;
    assert_eq!(
        agy_compact_status,
        StatusCode::OK,
        "body={agy_compact_body}"
    );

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
    let agy_h2 = agy_after_call.thread_id.clone();
    assert!(agy_after_call.had_summary);
    assert_eq!(agy_after_call.history.len(), 5);
    assert_eq!(agy_after_call.history[0].0, "system");
    assert!(
        agy_after_call.history[0]
            .1
            .starts_with("Compacted conversation summary (messages #1..=#2; last 4 messages retained verbatim below):"),
        "unexpected Antigravity compaction summary: {}",
        agy_after_call.history[0].1
    );
    assert!(agy_after_call.history[0].1.contains("agy msg 1 agy-alpha"));
    assert_eq!(
        &agy_after_call.history[1..],
        &[
            ("owner".to_string(), "agy msg 2 agy-beta".to_string()),
            ("agent".to_string(), "ACK:agy msg 2 agy-beta".to_string()),
            ("owner".to_string(), "agy msg 3 agy-gamma".to_string()),
            ("agent".to_string(), "ACK:agy msg 3 agy-gamma".to_string()),
        ]
    );

    let agy_reuse = ctx.submit_turn(&agy_sid, "agy reuse check").await;
    let agy_reuse_tid = agy_reuse["turn"]["id"].as_str().unwrap().to_string();
    assert_eq!(
        ctx.wait_turn_terminal(&agy_sid, &agy_reuse_tid).await["status"],
        "completed"
    );
    let agy_reuse_call = ctx
        .harness
        .calls()
        .into_iter()
        .find(|c| c.turn_id == agy_reuse_tid)
        .unwrap();
    assert!(agy_reuse_call.reused);
    assert_eq!(agy_reuse_call.thread_id, agy_h2);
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
// Scenario 7: Real Durable Restart Recovery on PostgreSQL (Chat + Comms)
// ---------------------------------------------------------------------------

struct CrashSnapshot {
    chat_sid: String,
    chat_t1_id: String,
    chat_t2_id: String,
    dead_chat_card_id: String,
    room_id: String,
    comms_t1_id: String,
    comms_t2_id: String,
    dead_comms_card_id: String,
}

#[tokio::test]
async fn durable_restart_recovery_postgres() {
    let Some(db) = TestDb::setup().await else {
        return;
    };
    let db_url = test_database_url().expect("TEST_DATABASE_URL set");

    let org_id = OrgId::new("org_restart").unwrap();
    let team_id = TeamId::new("team_restart").unwrap();
    let product_id = ProductId::new("prod_restart").unwrap();
    let agent_id = AgentId::new("agent_restart").unwrap();
    let agent2_id = AgentId::new("agent_restart_2").unwrap();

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
    repos
        .roster()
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
        )
        .await
        .unwrap();
    repos
        .roster()
        .create_agent(
            &Agent::new(
                agent2_id.clone(),
                org_id.clone(),
                team_id.clone(),
                "Restart Reviewer",
                "reviewer",
                RuntimeKind::Antigravity,
            )
            .unwrap()
            .with_chat_autonomy_mode(ChatAutonomyMode::ApprovalRequired),
        )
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

    // --- Instance 1: run inside a completely isolated Tokio runtime & PgPool, then hard-crash
    //     (shutting down rt1 and dropping AppState + worker tasks + pool1 completely) ---
    let inst1_url = db_url.clone();
    let inst1_schema = db.schema.clone();
    let inst1_bearer = owner_bearer.clone();
    let inst1_agent = agent_id.clone();
    let inst1_agent2 = agent2_id.clone();
    let inst1_product = product_id.clone();

    let snapshot = tokio::task::spawn_blocking(move || {
        let rt1 = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("build isolated runtime for Instance 1");

        let snap = rt1.block_on(async move {
            let pool1 = TestDb::connect_schema(&inst1_url, &inst1_schema).await;
            let http1 = reqwest::Client::builder()
                .timeout(Duration::from_secs(15))
                .build()
                .unwrap();

            let listener1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base_url1 = format!("http://{}", listener1.local_addr().unwrap());
            let mut env1 = HashMap::new();
            env1.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
            env1.insert("DISPATCH_PUBLIC_URL".into(), base_url1.clone());
            env1.insert("DISPATCH_WEB_ORIGIN".into(), base_url1.clone());
            let cfg1 = Arc::new(ServerConfig::from_map(&env1).unwrap());

            let harness1 = Arc::new(BehavioralHarnessState::new());
            let state1 = AppState::with_postgres(cfg1, pool1.clone())
                .with_provider_setup_service(ProviderSetupService::in_memory_default())
                .with_chat_provider_registry(build_provider_registry(&harness1));

            let router1 = build_router(state1.clone()).unwrap();
            let _server1 = tokio::spawn(async move {
                let _ = axum::serve(listener1, router1).await;
            });

            // (A) Chat session: Turn 1 pauses on durable approval card, Turn 2 queued behind it.
            let sess: Value = http1
                .post(format!("{base_url1}/api/v1/chat/sessions"))
                .bearer_auth(&inst1_bearer)
                .json(&json!({
                    "agent_id": inst1_agent.as_str(),
                    "title": "Crash Recovery Session",
                    "scope_kind": "product",
                    "product_id": inst1_product.as_str(),
                    "autonomy_override": "approval_required",
                }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let chat_sid = sess["session"]["id"].as_str().unwrap().to_string();

            let t1: Value = http1
                .post(format!("{base_url1}/api/v1/chat/sessions/{chat_sid}/turns"))
                .bearer_auth(&inst1_bearer)
                .json(&json!({ "content": "approval:gate=crash_appr_g1" }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let chat_t1_id = t1["turn"]["id"].as_str().unwrap().to_string();
            harness1
                .wait_reached("crash_appr_g1", Duration::from_secs(5))
                .await;

            let inbox_chat: Value = http1
                .get(format!("{base_url1}/api/v1/inbox?status=pending"))
                .bearer_auth(&inst1_bearer)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let chat_cards = inbox_chat["cards"].as_array().expect("pending inbox cards");
            assert_eq!(chat_cards.len(), 1);
            let dead_chat_card_id = chat_cards[0]["id"]
                .as_str()
                .expect("pending chat approval card from Turn 1")
                .to_string();

            let chat_evs1: Value = http1
                .get(format!(
                    "{base_url1}/api/v1/chat/sessions/{chat_sid}/events"
                ))
                .bearer_auth(&inst1_bearer)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert!(
                chat_evs1["events"].as_array().unwrap().iter().any(|e| {
                    e["event_type"] == "approval_requested"
                        && e["payload"]["decision_card_id"].as_str()
                            == Some(dead_chat_card_id.as_str())
                }),
                "pending chat approval card must match chat session approval_requested event"
            );

            let t2: Value = http1
                .post(format!("{base_url1}/api/v1/chat/sessions/{chat_sid}/turns"))
                .bearer_auth(&inst1_bearer)
                .json(&json!({ "content": "queued across restart" }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let chat_t2_id = t2["turn"]["id"].as_str().unwrap().to_string();
            assert_eq!(t2["turn"]["status"], "queued");

            // (B) Comms room: Turn 1 pauses on durable `comms_approval` card, Turn 2 queued behind it.
            let room_resp = http1
                .post(format!("{base_url1}/api/v1/comms/rooms"))
                .bearer_auth(&inst1_bearer)
                .json(&json!({
                    "title": "Crash Recovery Comms Room",
                    "topic": "Durable comms recovery",
                    "product_id": inst1_product.as_str(),
                    "participant_agent_ids": [inst1_agent.as_str(), inst1_agent2.as_str()],
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(room_resp.status(), StatusCode::CREATED);
            let room_body: Value = room_resp.json().await.unwrap();
            let room_id = room_body["room"]["id"].as_str().unwrap().to_string();

            let cm1_resp = http1
                .post(format!("{base_url1}/api/v1/comms/rooms/{room_id}/messages"))
                .bearer_auth(&inst1_bearer)
                .json(&json!({
                    "content": "approval:gate=crash_comms_appr_g1",
                    "mentioned_agent_ids": [inst1_agent.as_str()],
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(cm1_resp.status(), StatusCode::CREATED);
            let cm1_body: Value = cm1_resp.json().await.unwrap();
            let comms_t1_id = cm1_body["enqueued_turns"][0]["id"]
                .as_str()
                .unwrap()
                .to_string();
            harness1
                .wait_reached("crash_comms_appr_g1", Duration::from_secs(5))
                .await;

            let inbox_comms: Value = http1
                .get(format!("{base_url1}/api/v1/inbox?status=pending"))
                .bearer_auth(&inst1_bearer)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let dead_comms_card_id = inbox_comms["cards"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["comms_room_id"].as_str() == Some(room_id.as_str()))
                .and_then(|c| c["id"].as_str())
                .expect("pending comms approval card from Comms Turn 1")
                .to_string();

            let cm2_resp = http1
                .post(format!("{base_url1}/api/v1/comms/rooms/{room_id}/messages"))
                .bearer_auth(&inst1_bearer)
                .json(&json!({
                    "content": "comms queued across restart",
                    "mentioned_agent_ids": [inst1_agent2.as_str()],
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(cm2_resp.status(), StatusCode::CREATED);
            let cm2_body: Value = cm2_resp.json().await.unwrap();
            let comms_t2_id = cm2_body["enqueued_turns"][0]["id"]
                .as_str()
                .unwrap()
                .to_string();
            assert_eq!(cm2_body["enqueued_turns"][0]["status"], "queued");

            CrashSnapshot {
                chat_sid,
                chat_t1_id,
                chat_t2_id,
                dead_chat_card_id,
                room_id,
                comms_t1_id,
                comms_t2_id,
                dead_comms_card_id,
            }
        });

        // Hard crash Instance 1: abort all tasks on rt1 and drop AppState + worker tasks + pool1.
        rt1.shutdown_timeout(Duration::from_millis(100));
        snap
    })
    .await
    .expect("join Instance 1 crash setup");

    // --- Instance 2: boot with a brand-new PgPool against the SAME schema & recover ---
    let inst2_boot = Utc::now();
    let pool2 = TestDb::connect_schema(&db_url, &db.schema).await;

    // Confirm Instance 1's orphaned turns are still durably `running` in Postgres before recovery.
    let pre_chat_status: String =
        sqlx::query_scalar("SELECT status FROM agent_chat_turns WHERE id = $1")
            .bind(&snapshot.chat_t1_id)
            .fetch_one(&pool2)
            .await
            .unwrap();
    assert_eq!(pre_chat_status, "running");
    let pre_comms_status: String =
        sqlx::query_scalar("SELECT status FROM agent_comms_turns WHERE id = $1")
            .bind(&snapshot.comms_t1_id)
            .fetch_one(&pool2)
            .await
            .unwrap();
    assert_eq!(pre_comms_status, "running");

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();

    let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url2 = format!("http://{}", listener2.local_addr().unwrap());
    let mut env2 = HashMap::new();
    env2.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env2.insert("DISPATCH_PUBLIC_URL".into(), base_url2.clone());
    env2.insert("DISPATCH_WEB_ORIGIN".into(), base_url2.clone());
    let cfg2 = Arc::new(ServerConfig::from_map(&env2).unwrap());

    let harness2 = Arc::new(BehavioralHarnessState::new());
    let state2 = AppState::with_postgres(cfg2, pool2.clone())
        .with_provider_setup_service(ProviderSetupService::in_memory_default())
        .with_chat_provider_registry(build_provider_registry(&harness2));

    let chat_recovered = state2
        .chat_runtime
        .recover_stale_turns(&state2.owner, &state2.auth, &state2.ai_chat)
        .await
        .expect("chat recover_stale_turns on restart");
    assert_eq!(
        chat_recovered, 2,
        "must recover 1 orphaned running chat turn + wake 1 queued chat session"
    );

    let comms_recovered = state2
        .comms_runtime
        .recover_stale_turns(
            &state2.owner,
            &state2.auth,
            &state2.ai_chat,
            &state2.chat_runtime,
            &state2.hosts,
        )
        .await
        .expect("comms recover_stale_turns on restart");
    assert_eq!(
        comms_recovered, 1,
        "must recover 1 orphaned running comms turn and wake queued room turn"
    );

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

    // Wait for queued Chat Turn 2 to complete on Instance 2.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let chat_turns_after = loop {
        let body: Value = http
            .get(format!(
                "{base_url2}/api/v1/chat/sessions/{}/turns",
                snapshot.chat_sid
            ))
            .bearer_auth(&owner_bearer)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let arr = body["turns"].as_array().unwrap();
        if arr
            .iter()
            .any(|t| t["id"].as_str() == Some(&snapshot.chat_t2_id) && t["status"] == "completed")
        {
            break arr.clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for recovered queued Chat Turn 2 to complete: {arr:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };

    // Wait for queued Comms Turn 2 to complete on Instance 2.
    let comms_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let comms_detail_after = loop {
        let detail: Value = http
            .get(format!(
                "{base_url2}/api/v1/comms/rooms/{}",
                snapshot.room_id
            ))
            .bearer_auth(&owner_bearer)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let turns = detail["turns"].as_array().unwrap();
        if turns
            .iter()
            .any(|t| t["id"].as_str() == Some(&snapshot.comms_t2_id) && t["status"] == "completed")
        {
            break detail;
        }
        assert!(
            tokio::time::Instant::now() < comms_deadline,
            "timed out waiting for recovered queued Comms Turn 2 to complete: {turns:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };

    // --- Verify Chat Recovery Invariants (a)-(e) ---
    let chat_t1_after = chat_turns_after
        .iter()
        .find(|t| t["id"].as_str() == Some(&snapshot.chat_t1_id))
        .expect("chat turn 1 record");
    assert_eq!(chat_t1_after["status"], "interrupted");

    // (a) Exactly one durable `turn_interrupted` for orphaned Chat Turn 1.
    let chat_events: Value = http
        .get(format!(
            "{base_url2}/api/v1/chat/sessions/{}/events",
            snapshot.chat_sid
        ))
        .bearer_auth(&owner_bearer)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let chat_t1_interrupted_evs: Vec<&Value> = chat_events["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| {
            e["event_type"] == "turn_interrupted"
                && e["turn_id"].as_str() == Some(snapshot.chat_t1_id.as_str())
        })
        .collect();
    assert_eq!(
        chat_t1_interrupted_evs.len(),
        1,
        "must record exactly one durable turn_interrupted event for orphaned Chat Turn 1"
    );

    // (b) Queued Chat Turn 2 executed & completed EXACTLY ONCE on Instance 2.
    let chat_t2_calls: Vec<_> = harness2
        .calls()
        .into_iter()
        .filter(|c| c.turn_id == snapshot.chat_t2_id)
        .collect();
    assert_eq!(
        chat_t2_calls.len(),
        1,
        "queued Chat Turn 2 must execute exactly once"
    );

    // (c) Late approval on dead chat card: assert exact HTTP status & persisted card disposition.
    let late_chat_resolve = http
        .post(format!(
            "{base_url2}/api/v1/chat/sessions/{}/approvals/{}/resolve",
            snapshot.chat_sid, snapshot.dead_chat_card_id
        ))
        .bearer_auth(&owner_bearer)
        .json(&json!({ "approve": true, "note": "late approval after crash" }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        late_chat_resolve.status(),
        StatusCode::OK,
        "late approval of still-pending inbox card resolves the card record cleanly"
    );
    let late_chat_body: Value = late_chat_resolve.json().await.unwrap();
    assert_eq!(
        late_chat_body["decision_card_id"],
        snapshot.dead_chat_card_id
    );
    assert_eq!(late_chat_body["approved"], true);

    // Duplicate resolution on the same dead chat card MUST return 409 Conflict.
    let dup_chat_resolve = http
        .post(format!(
            "{base_url2}/api/v1/chat/sessions/{}/approvals/{}/resolve",
            snapshot.chat_sid, snapshot.dead_chat_card_id
        ))
        .bearer_auth(&owner_bearer)
        .json(&json!({ "approve": true, "note": "duplicate late approval" }))
        .send()
        .await
        .unwrap();
    assert_eq!(dup_chat_resolve.status(), StatusCode::CONFLICT);

    // Inspect persisted card disposition in /api/v1/inbox?status=all.
    let inbox_final: Value = http
        .get(format!("{base_url2}/api/v1/inbox?status=all"))
        .bearer_auth(&owner_bearer)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let dead_chat_card = inbox_final["cards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"].as_str() == Some(snapshot.dead_chat_card_id.as_str()))
        .expect("dead chat card present in inbox");
    assert_eq!(dead_chat_card["status"], "resolved");
    assert_eq!(dead_chat_card["resolution"]["action"], "accept");
    assert_eq!(
        dead_chat_card["resolution"]["note"],
        "late approval after crash"
    );

    // (d) NO contradictory `approval_resolved` event on dead Turn 1 & Turn 1 never resumed!
    let chat_events_after_late: Value = http
        .get(format!(
            "{base_url2}/api/v1/chat/sessions/{}/events",
            snapshot.chat_sid
        ))
        .bearer_auth(&owner_bearer)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let contradictory_chat_resolved = chat_events_after_late["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| {
            e["event_type"] == "approval_resolved"
                && e["payload"]["decision_card_id"].as_str()
                    == Some(snapshot.dead_chat_card_id.as_str())
        })
        .count();
    assert_eq!(
        contradictory_chat_resolved, 0,
        "late approval on a live-pause dead card must NOT append a contradictory approval_resolved event"
    );
    assert!(
        !harness2
            .calls()
            .iter()
            .any(|c| c.turn_id == snapshot.chat_t1_id),
        "dead chat approval must never resume Turn 1 on Instance 2"
    );

    // (e) Second `chat_runtime.recover_stale_turns` pass MUST be idempotent!
    let second_chat_recovered = state2
        .chat_runtime
        .recover_stale_turns(&state2.owner, &state2.auth, &state2.ai_chat)
        .await
        .expect("second chat recover_stale_turns");
    assert_eq!(
        second_chat_recovered, 0,
        "second chat recover_stale_turns pass must be idempotent (0 recovered)"
    );
    let chat_events_after_second: Value = http
        .get(format!(
            "{base_url2}/api/v1/chat/sessions/{}/events",
            snapshot.chat_sid
        ))
        .bearer_auth(&owner_bearer)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let chat_t1_int_count_after_second = chat_events_after_second["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| {
            e["event_type"] == "turn_interrupted"
                && e["turn_id"].as_str() == Some(snapshot.chat_t1_id.as_str())
        })
        .count();
    assert_eq!(chat_t1_int_count_after_second, 1);

    // --- Verify Comms Recovery Invariants ---
    let comms_turns = comms_detail_after["turns"].as_array().unwrap();
    let comms_t1_after = comms_turns
        .iter()
        .find(|t| t["id"].as_str() == Some(&snapshot.comms_t1_id))
        .expect("comms turn 1 record");
    assert_eq!(
        comms_t1_after["status"], "interrupted",
        "orphaned running comms Turn 1 must be marked interrupted on restart"
    );

    let comms_events = comms_detail_after["events"].as_array().unwrap();
    let comms_t1_int_count = comms_events
        .iter()
        .filter(|e| {
            e["event_type"] == "turn_interrupted"
                && e["turn_id"].as_str() == Some(snapshot.comms_t1_id.as_str())
        })
        .count();
    assert_eq!(
        comms_t1_int_count, 1,
        "must record exactly one durable turn_interrupted for orphaned comms Turn 1"
    );

    let comms_t2_calls: Vec<_> = harness2
        .calls()
        .into_iter()
        .filter(|c| c.turn_id == snapshot.comms_t2_id)
        .collect();
    assert_eq!(
        comms_t2_calls.len(),
        1,
        "queued comms Turn 2 must execute exactly once on Instance 2"
    );
    assert!(
        comms_detail_after["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| {
                m["sender_agent_id"].as_str() == Some(agent2_id.as_str())
                    && m["content"].as_str() == Some("ACK:comms queued across restart")
            }),
        "queued comms Turn 2 reply must be persisted cleanly in the room"
    );

    // Dead `comms_approval` card was cancelled by `comms_runtime.recover_stale_turns` and
    // late approval MUST be rejected with 409 Conflict and never resume Comms Turn 1!
    let dead_comms_card = inbox_final["cards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"].as_str() == Some(snapshot.dead_comms_card_id.as_str()))
        .expect("dead comms approval card present in inbox");
    assert_eq!(dead_comms_card["status"], "resolved");
    assert_eq!(dead_comms_card["resolution"]["action"], "request_changes");

    let comms_cancel_evs: Vec<&Value> = comms_events
        .iter()
        .filter(|e| {
            e["event_type"] == "approval_resolved"
                && e["payload_json"]["decision_card_id"].as_str()
                    == Some(snapshot.dead_comms_card_id.as_str())
        })
        .collect();
    assert_eq!(comms_cancel_evs.len(), 1);
    assert_eq!(comms_cancel_evs[0]["payload_json"]["approved"], false);
    assert_eq!(
        comms_cancel_evs[0]["payload_json"]["resolution"],
        "cancelled"
    );

    let late_comms_resolve = http
        .post(format!(
            "{base_url2}/api/v1/comms/rooms/{}/approvals/{}/resolve",
            snapshot.room_id, snapshot.dead_comms_card_id
        ))
        .bearer_auth(&owner_bearer)
        .json(&json!({ "approve": true, "note": "late comms approval after crash" }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        late_comms_resolve.status(),
        StatusCode::CONFLICT,
        "dead comms_approval card must be rejected with 409 Conflict after restart recovery"
    );
    assert!(
        !harness2
            .calls()
            .iter()
            .any(|c| c.turn_id == snapshot.comms_t1_id),
        "dead comms approval must never resume Comms Turn 1 on Instance 2"
    );

    // Second `comms_runtime.recover_stale_turns` pass MUST be idempotent!
    let second_comms_recovered = state2
        .comms_runtime
        .recover_stale_turns(
            &state2.owner,
            &state2.auth,
            &state2.ai_chat,
            &state2.chat_runtime,
            &state2.hosts,
        )
        .await
        .expect("second comms recover_stale_turns");
    assert_eq!(
        second_comms_recovered, 0,
        "second comms recover_stale_turns pass must be idempotent (0 recovered)"
    );

    // Clean shutdown of Instance 2, drain worker tokens before closing pool2, then drop schema.
    harness2.release_all_gates();
    let _ = shutdown_tx2.send(true);
    state2.comms_runtime.shutdown();
    state2.chat_runtime.shutdown();
    state2.hosts.shutdown_all().await;
    state2.providers.shutdown_all().await;
    let _ = tokio::time::timeout(Duration::from_secs(3), server2).await;
    db.cleanup_since(Some(inst2_boot), Some(pool2)).await;
}
