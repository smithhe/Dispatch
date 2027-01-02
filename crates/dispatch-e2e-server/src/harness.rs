//! Deterministic gated [`HarnessProvider`] implementation for E2E regression tests.
//!
//! Supports `Codex`, `Antigravity`, and `CursorCloud` with honest per-runtime capability flags,
//! named synchronization gates (zero sleeps/polling), structured call recording, configurable
//! compaction modes, and directives parsed strictly from the latest user/room prompt turn.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{ActionType, ChatSessionId, ChatTurnId, RuntimeKind};
use dispatch_server::runtime::{
    ChatApprovalDecision, ChatApprovalRequest, ChatProviderError, ChatProviderTurnOutput,
    ChatProviderTurnRequest, ChatSessionCompactOutput, ChatSessionCompactRequest, ChatTurnEvent,
    HarnessCapabilities, HarnessProvider, HarnessProviderDescriptor,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc, oneshot, watch};

/// Configurable compaction outcome controlled via `POST /__e2e/compact-mode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactMode {
    Ok,
    Expired,
    Unavailable,
}

impl CompactMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Expired => "expired",
            Self::Unavailable => "unavailable",
        }
    }
}

/// Recorded provider invocation exposed via `GET /__e2e/harness/calls`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HarnessCallRecord {
    pub call_seq: u64,
    pub agent_id: String,
    pub runtime_kind: RuntimeKind,
    pub session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub prompt_snippet: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub handle_in: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub handle_out: Option<Value>,
    pub reused: bool,
    pub capabilities: HarnessCapabilities,
    pub steers: Vec<String>,
    pub interrupted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compact_outcome: Option<String>,
    pub had_mcp_bridge: bool,
}

/// Outcome of awaiting a named synchronization gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateWaitOutcome {
    Reached,
    Cancelled,
    TimedOut,
}

struct GateEntry {
    reached: bool,
    released: bool,
    waiters: usize,
    reached_notify: Arc<Notify>,
    released_notify: Arc<Notify>,
}

impl GateEntry {
    fn new() -> Self {
        Self {
            reached: false,
            released: false,
            waiters: 0,
            reached_notify: Arc::new(Notify::new()),
            released_notify: Arc::new(Notify::new()),
        }
    }
}

struct GateWaiterGuard<'a> {
    registry: &'a GateRegistry,
    name: String,
}

impl Drop for GateWaiterGuard<'_> {
    fn drop(&mut self) {
        let mut inner = self
            .registry
            .gates
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = inner.entries.get_mut(&self.name) {
            entry.waiters = entry.waiters.saturating_sub(1);
        }
    }
}

#[derive(Default)]
struct GateRegistryInner {
    cancelled: bool,
    entries: HashMap<String, GateEntry>,
}

/// Race-free named gate registry enabling deterministic turn pausing & release over HTTP.
#[derive(Default)]
pub struct GateRegistry {
    gates: StdMutex<GateRegistryInner>,
}

impl GateRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn mark_reached(&self, name: &str) {
        let mut inner = self.gates.lock().unwrap_or_else(|e| e.into_inner());
        if inner.cancelled {
            return;
        }
        let entry = inner
            .entries
            .entry(name.to_string())
            .or_insert_with(GateEntry::new);
        entry.reached = true;
        entry.reached_notify.notify_waiters();
    }

    pub fn is_reached(&self, name: &str) -> bool {
        let inner = self.gates.lock().unwrap_or_else(|e| e.into_inner());
        inner.entries.get(name).is_some_and(|e| e.reached)
    }

    pub fn is_released(&self, name: &str) -> bool {
        let inner = self.gates.lock().unwrap_or_else(|e| e.into_inner());
        inner.entries.get(name).is_some_and(|e| e.released)
    }

    pub fn waiter_count(&self, name: &str) -> usize {
        let inner = self.gates.lock().unwrap_or_else(|e| e.into_inner());
        inner.entries.get(name).map_or(0, |e| e.waiters)
    }

    pub fn release(&self, name: &str) {
        let mut inner = self.gates.lock().unwrap_or_else(|e| e.into_inner());
        if inner.cancelled {
            return;
        }
        let entry = inner
            .entries
            .entry(name.to_string())
            .or_insert_with(GateEntry::new);
        entry.released = true;
        entry.released_notify.notify_waiters();
    }

    /// Awaits until `name` is marked reached, cancelled by reset/shutdown, or `timeout` elapses.
    pub async fn wait_reached(&self, name: &str, timeout: Duration) -> GateWaitOutcome {
        let notify = {
            let mut inner = self.gates.lock().unwrap_or_else(|e| e.into_inner());
            if inner.cancelled {
                return GateWaitOutcome::Cancelled;
            }
            let entry = inner
                .entries
                .entry(name.to_string())
                .or_insert_with(GateEntry::new);
            if entry.reached {
                return GateWaitOutcome::Reached;
            }
            entry.waiters += 1;
            Arc::clone(&entry.reached_notify)
        };
        let _waiter_guard = GateWaiterGuard {
            registry: self,
            name: name.to_string(),
        };
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let fut = notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            {
                let inner = self.gates.lock().unwrap_or_else(|e| e.into_inner());
                if inner.cancelled {
                    return GateWaitOutcome::Cancelled;
                }
                if inner.entries.get(name).is_some_and(|e| e.reached) {
                    return GateWaitOutcome::Reached;
                }
            }
            tokio::select! {
                () = &mut fut => {}
                () = tokio::time::sleep_until(deadline) => {
                    let inner = self.gates.lock().unwrap_or_else(|e| e.into_inner());
                    if inner.cancelled {
                        return GateWaitOutcome::Cancelled;
                    }
                    return if inner.entries.get(name).is_some_and(|e| e.reached) {
                        GateWaitOutcome::Reached
                    } else {
                        GateWaitOutcome::TimedOut
                    };
                }
            }
        }
    }

    /// Awaits until `name` is released or the registry is cancelled by reset/shutdown.
    pub async fn wait_released(&self, name: &str) {
        let notify = {
            let mut inner = self.gates.lock().unwrap_or_else(|e| e.into_inner());
            if inner.cancelled {
                return;
            }
            let entry = inner
                .entries
                .entry(name.to_string())
                .or_insert_with(GateEntry::new);
            if entry.released {
                return;
            }
            Arc::clone(&entry.released_notify)
        };
        loop {
            let fut = notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            {
                let inner = self.gates.lock().unwrap_or_else(|e| e.into_inner());
                if inner.cancelled || inner.entries.get(name).is_some_and(|e| e.released) {
                    return;
                }
            }
            fut.await;
        }
    }

    /// Cancels all pending gate waiters, releases any currently waiting turns, and clears all gates.
    pub fn reset(&self) {
        let mut inner = self.gates.lock().unwrap_or_else(|e| e.into_inner());
        inner.cancelled = true;
        for entry in inner.entries.values_mut() {
            entry.released = true;
            entry.reached_notify.notify_waiters();
            entry.released_notify.notify_waiters();
        }
        inner.entries.clear();
    }
}

struct SteerMessage {
    guidance: String,
    ack: oneshot::Sender<Result<(), ChatProviderError>>,
}

struct ActiveTurnControl {
    cancel_tx: watch::Sender<Option<String>>,
    steer_tx: mpsc::UnboundedSender<SteerMessage>,
    supports_steer: bool,
}

/// Shared harness control plane backing all 3 scripted runtime providers.
pub struct HarnessController {
    gates: GateRegistry,
    calls: StdMutex<Vec<HarnessCallRecord>>,
    compact_mode: StdMutex<CompactMode>,
    active_turns: StdMutex<HashMap<(ChatSessionId, ChatTurnId), ActiveTurnControl>>,
    next_call_seq: AtomicU64,
    next_handle_seq: AtomicU64,
    http_client: reqwest::Client,
}

impl Default for HarnessController {
    fn default() -> Self {
        Self::new()
    }
}

impl HarnessController {
    pub fn new() -> Self {
        let http_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("build loopback reqwest client");
        Self {
            gates: GateRegistry::new(),
            calls: StdMutex::new(Vec::new()),
            compact_mode: StdMutex::new(CompactMode::Ok),
            active_turns: StdMutex::new(HashMap::new()),
            next_call_seq: AtomicU64::new(1),
            next_handle_seq: AtomicU64::new(1),
            http_client,
        }
    }

    pub fn gates(&self) -> &GateRegistry {
        &self.gates
    }

    pub fn set_compact_mode(&self, mode: CompactMode) {
        *self.compact_mode.lock().unwrap_or_else(|e| e.into_inner()) = mode;
    }

    pub fn compact_mode(&self) -> CompactMode {
        *self.compact_mode.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn calls(&self) -> Vec<HarnessCallRecord> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn clear_calls(&self) {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    /// Resets gates, call records, compact mode, and interrupts any lingering active turns.
    pub fn reset(&self) {
        {
            let active = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            for ctrl in active.values() {
                let _ = ctrl.cancel_tx.send(Some("reset".to_string()));
            }
        }
        self.gates.reset();
        self.clear_calls();
        self.set_compact_mode(CompactMode::Ok);
    }

    fn next_call_seq(&self) -> u64 {
        self.next_call_seq.fetch_add(1, Ordering::SeqCst)
    }

    fn next_handle_seq(&self) -> u64 {
        self.next_handle_seq.fetch_add(1, Ordering::SeqCst)
    }

    fn push_call(&self, record: HarnessCallRecord) -> usize {
        let mut calls = self.calls.lock().unwrap_or_else(|e| e.into_inner());
        let idx = calls.len();
        calls.push(record);
        idx
    }

    fn update_call<F>(&self, call_seq: u64, f: F)
    where
        F: FnOnce(&mut HarnessCallRecord),
    {
        let mut calls = self.calls.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(rec) = calls.iter_mut().find(|c| c.call_seq == call_seq) {
            f(rec);
        }
    }
}

/// Deterministic gated [`HarnessProvider`] for a single [`RuntimeKind`].
pub struct ScriptedHarnessProvider {
    runtime_kind: RuntimeKind,
    controller: Arc<HarnessController>,
}

impl ScriptedHarnessProvider {
    pub fn new(runtime_kind: RuntimeKind, controller: Arc<HarnessController>) -> Self {
        Self {
            runtime_kind,
            controller,
        }
    }

    fn capabilities_for(kind: RuntimeKind) -> HarnessCapabilities {
        match kind {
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

    fn default_model(&self) -> &'static str {
        match self.runtime_kind {
            RuntimeKind::Codex => "gpt-5.3-codex",
            RuntimeKind::Antigravity => "gemini-2.5-pro",
            RuntimeKind::CursorCloud => "claude-4.5-sonnet",
        }
    }

    fn runtime_tag(&self) -> &'static str {
        match self.runtime_kind {
            RuntimeKind::Codex => "codex",
            RuntimeKind::Antigravity => "antigravity",
            RuntimeKind::CursorCloud => "cursor",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Directive {
    Stream {
        chunks: Vec<String>,
        gate: Option<String>,
    },
    Tool {
        name: String,
        ok: bool,
    },
    Approval {
        action: String,
    },
    Hold {
        gate: String,
    },
    Usage {
        used: u64,
        max: u64,
    },
    Fail {
        retryable: bool,
    },
    Handle,
    Question {
        text: String,
    },
    Reply {
        to: String,
        text: String,
    },
}

/// Checks that `history` contains a genuine, non-empty server-generated compaction summary
/// (with prior turn bullets) and explicitly rejects generic missing-summary fallback strings.
pub(crate) fn has_non_empty_compaction_summary(history: &[(String, String)]) -> bool {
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

/// Extracts ONLY the latest user/room prompt turn so prior transcript lines never retrigger
/// directives in multi-agent comms rooms or chat histories.
pub(crate) fn extract_latest_turn_text(req: &ChatProviderTurnRequest) -> String {
    let is_comms_room = req.mcp_bridge.as_ref().is_some_and(|b| b.comms_room_scoped)
        || req.prompt.contains("Recent transcript:\n");
    if is_comms_room {
        if let Some((_, latest_body)) = req.history.last() {
            return latest_body.trim().to_string();
        }
        // Fallback: parse the last `[#N] ...: <body>` line inside Recent transcript.
        if let Some((_, after)) = req.prompt.split_once("Recent transcript:\n") {
            let block = after.split("\n\nRespond concisely").next().unwrap_or(after);
            if let Some(last_line) = block
                .lines()
                .rev()
                .find(|line| line.trim_start().starts_with("[#"))
                && let Some((_, body)) = last_line.split_once(": ")
            {
                return body.trim().to_string();
            }
        }
    }
    req.prompt.trim().to_string()
}

/// Parses `[[e2e:<kind> ...]]` directives from a single latest prompt turn.
fn parse_directives(input: &str) -> Vec<Directive> {
    let mut out = Vec::new();
    let mut rest = input;
    while let Some(start) = rest.find("[[e2e:") {
        let after_prefix = &rest[start + "[[e2e:".len()..];
        let Some(end) = after_prefix.find("]]") else {
            break;
        };
        let body = after_prefix[..end].trim();
        rest = &after_prefix[end + 2..];
        if let Some(dir) = parse_single_directive(body) {
            out.push(dir);
        }
    }
    out
}

fn parse_single_directive(body: &str) -> Option<Directive> {
    let mut parts = body.splitn(2, char::is_whitespace);
    let kind = parts.next()?.trim();
    let kv_str = parts.next().unwrap_or("").trim();
    let attrs = parse_kv_pairs(kv_str);

    match kind {
        "stream" => {
            let raw_chunks = attrs
                .get("chunks")
                .cloned()
                .unwrap_or_else(|| "chunk1|chunk2".to_string());
            let chunks: Vec<String> = raw_chunks.split('|').map(str::to_string).collect();
            let gate = attrs.get("gate").cloned().filter(|s| !s.is_empty());
            Some(Directive::Stream { chunks, gate })
        }
        "tool" => {
            let name = attrs
                .get("name")
                .cloned()
                .unwrap_or_else(|| "run_check".to_string());
            let ok = attrs
                .get("result")
                .map(|v| !v.eq_ignore_ascii_case("fail") && !v.eq_ignore_ascii_case("false"))
                .unwrap_or(true);
            Some(Directive::Tool { name, ok })
        }
        "approval" => {
            let action = attrs
                .get("action")
                .cloned()
                .unwrap_or_else(|| "cargo test".to_string());
            Some(Directive::Approval { action })
        }
        "hold" => {
            let gate = attrs
                .get("gate")
                .cloned()
                .unwrap_or_else(|| "hold".to_string());
            Some(Directive::Hold { gate })
        }
        "usage" => {
            let used = attrs
                .get("used")
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(10_000);
            let max = attrs
                .get("max")
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(200_000);
            Some(Directive::Usage { used, max })
        }
        "fail" => {
            let retryable = attrs
                .get("retryable")
                .map(|v| !v.eq_ignore_ascii_case("false"))
                .unwrap_or(true);
            Some(Directive::Fail { retryable })
        }
        "handle" => Some(Directive::Handle),
        "question" => {
            let text = attrs
                .get("text")
                .cloned()
                .unwrap_or_else(|| "Please confirm how to proceed?".to_string());
            Some(Directive::Question { text })
        }
        "reply" => {
            let to = attrs.get("to").cloned().unwrap_or_default();
            let text = attrs
                .get("text")
                .cloned()
                .unwrap_or_else(|| "Following up.".to_string());
            Some(Directive::Reply { to, text })
        }
        _ => None,
    }
}

fn parse_kv_pairs(s: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let key_start = i;
        while i < bytes.len() && bytes[i] != b'=' && !bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let key = s[key_start..i].trim().to_string();
        if i >= bytes.len() || bytes[i] != b'=' {
            continue;
        }
        i += 1; // skip '='
        if i >= bytes.len() {
            map.insert(key, String::new());
            break;
        }
        let val = if bytes[i] == b'"' {
            i += 1;
            let mut buf = String::new();
            while i < bytes.len() {
                if bytes[i] == b'\\' && i + 1 < bytes.len() {
                    let next_ch = s[i + 1..].chars().next().unwrap_or('"');
                    buf.push(next_ch);
                    i += 1 + next_ch.len_utf8();
                    continue;
                }
                if bytes[i] == b'"' {
                    i += 1;
                    break;
                }
                let ch = s[i..].chars().next().unwrap();
                buf.push(ch);
                i += ch.len_utf8();
            }
            buf
        } else {
            let val_start = i;
            while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            s[val_start..i].to_string()
        };
        if !key.is_empty() {
            map.insert(key, val);
        }
    }
    map
}

/// Resolves a participant `@AgentName` or `agent_id` from comms `workspace_context`.
fn resolve_comms_participant_id(workspace_context: &str, target: &str) -> Option<String> {
    let needle = target.trim().trim_start_matches('@').trim();
    if needle.is_empty() {
        return None;
    }
    for line in workspace_context.lines() {
        let trimmed = line.trim();
        let Some(rest) = trimmed.strip_prefix("- ") else {
            continue;
        };
        let Some((name_part, meta_part)) = rest.split_once(" (agent_id=") else {
            continue;
        };
        let Some((agent_id, _)) = meta_part.split_once(',') else {
            continue;
        };
        if name_part.trim().eq_ignore_ascii_case(needle)
            || agent_id.trim().eq_ignore_ascii_case(needle)
        {
            return Some(agent_id.trim().to_string());
        }
    }
    None
}

struct ActiveTurnCleanup {
    controller: Arc<HarnessController>,
    key: (ChatSessionId, ChatTurnId),
}

impl Drop for ActiveTurnCleanup {
    fn drop(&mut self) {
        let mut active = self
            .controller
            .active_turns
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        active.remove(&self.key);
    }
}

#[async_trait]
impl HarnessProvider for ScriptedHarnessProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        self.runtime_kind
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        let (provider_id, display_name, models) = match self.runtime_kind {
            RuntimeKind::Codex => (
                "e2e-codex",
                "Codex (E2E Scripted)",
                vec!["gpt-5.3-codex".to_string(), "gpt-5.2".to_string()],
            ),
            RuntimeKind::Antigravity => (
                "e2e-antigravity",
                "Antigravity (E2E Scripted)",
                vec!["gemini-2.5-pro".to_string(), "gemini-2.5-flash".to_string()],
            ),
            RuntimeKind::CursorCloud => (
                "e2e-cursor",
                "Cursor (E2E Scripted)",
                vec!["claude-4.5-sonnet".to_string(), "gpt-5".to_string()],
            ),
        };
        HarnessProviderDescriptor {
            runtime_kind: self.runtime_kind,
            provider_id: provider_id.to_string(),
            display_name: display_name.to_string(),
            configured: true,
            models,
            capabilities: Self::capabilities_for(self.runtime_kind),
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        let caps = Self::capabilities_for(self.runtime_kind);
        let latest_text = extract_latest_turn_text(&req);
        let directives = parse_directives(&latest_text);
        let model_name = req
            .model
            .clone()
            .unwrap_or_else(|| self.default_model().to_string());

        let (thread_id, reused) = match req
            .existing_handle
            .as_ref()
            .and_then(|h| h.get("thread_id"))
            .and_then(Value::as_str)
        {
            Some(existing) if !existing.trim().is_empty() => (existing.to_string(), true),
            _ => (
                format!(
                    "e2e_thr_{}_{}",
                    self.runtime_tag(),
                    self.controller.next_handle_seq()
                ),
                false,
            ),
        };
        let handle_out = json!({
            "provider": self.runtime_tag(),
            "thread_id": thread_id,
        });

        let call_seq = self.controller.next_call_seq();
        let prompt_snippet: String = latest_text.chars().take(160).collect();
        self.controller.push_call(HarnessCallRecord {
            call_seq,
            agent_id: req.agent_id.as_str().to_string(),
            runtime_kind: self.runtime_kind,
            session_id: req.session_id.as_str().to_string(),
            turn_id: Some(req.turn_id.as_str().to_string()),
            prompt_snippet,
            handle_in: req.existing_handle.clone(),
            handle_out: Some(handle_out.clone()),
            reused,
            capabilities: caps,
            steers: Vec::new(),
            interrupted: false,
            compact_outcome: None,
            had_mcp_bridge: req.mcp_bridge.is_some(),
        });

        let (cancel_tx, mut cancel_rx) = watch::channel::<Option<String>>(None);
        let (steer_tx, mut steer_rx) = mpsc::unbounded_channel::<SteerMessage>();
        let turn_key = (req.session_id.clone(), req.turn_id.clone());
        {
            let mut active = self
                .controller
                .active_turns
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            active.insert(
                turn_key.clone(),
                ActiveTurnControl {
                    cancel_tx,
                    steer_tx,
                    supports_steer: caps.supports_steer,
                },
            );
        }
        let _cleanup = ActiveTurnCleanup {
            controller: Arc::clone(&self.controller),
            key: turn_key,
        };

        let _ = event_tx
            .send(ChatTurnEvent::TurnStarted {
                runtime_kind: self.runtime_kind,
                model: Some(model_name.clone()),
                resumed_session: reused,
            })
            .await;

        let mut accumulated = String::new();
        let mut custom_usage_emitted = false;

        if directives.is_empty() {
            let reply = format!("ACK: {}", latest_text.trim());
            let _ = event_tx
                .send(ChatTurnEvent::DeltaText {
                    delta: reply.clone(),
                })
                .await;
            accumulated.push_str(&reply);
            let _ = event_tx
                .send(ChatTurnEvent::ContextUsageUpdated {
                    used_tokens: 4_200,
                    max_tokens: 200_000,
                })
                .await;
            return Ok(ChatProviderTurnOutput {
                new_handle: Some(handle_out),
                final_text: Some(accumulated),
                model: Some(model_name),
                interrupted: false,
            });
        }

        for (dir_idx, directive) in directives.into_iter().enumerate() {
            match directive {
                Directive::Stream { chunks, gate } => {
                    let mut iter = chunks.into_iter();
                    if let Some(first) = iter.next() {
                        let _ = event_tx
                            .send(ChatTurnEvent::DeltaText {
                                delta: first.clone(),
                            })
                            .await;
                        accumulated.push_str(&first);
                    }
                    if let Some(gate_name) = gate {
                        self.controller.gates().mark_reached(&gate_name);
                        loop {
                            if let Some(reason) = cancel_rx.borrow().clone() {
                                self.controller
                                    .update_call(call_seq, |c| c.interrupted = true);
                                return Err(ChatProviderError::Interrupted {
                                    partial_text: (!accumulated.is_empty()).then_some(accumulated),
                                    reason,
                                });
                            }
                            tokio::select! {
                                biased;
                                _ = cancel_rx.changed() => {
                                    let reason = cancel_rx
                                        .borrow()
                                        .clone()
                                        .unwrap_or_else(|| "interrupted".to_string());
                                    self.controller.update_call(call_seq, |c| c.interrupted = true);
                                    return Err(ChatProviderError::Interrupted {
                                        partial_text: (!accumulated.is_empty()).then_some(accumulated),
                                        reason,
                                    });
                                }
                                Some(cmd) = steer_rx.recv() => {
                                    self.controller.update_call(call_seq, |c| {
                                        c.steers.push(cmd.guidance.clone());
                                    });
                                    let delta = format!(" STEERED:{}", cmd.guidance);
                                    let _ = event_tx
                                        .send(ChatTurnEvent::DeltaText {
                                            delta: delta.clone(),
                                        })
                                        .await;
                                    accumulated.push_str(&delta);
                                    let _ = cmd.ack.send(Ok(()));
                                }
                                () = self.controller.gates().wait_released(&gate_name) => {
                                    while let Ok(cmd) = steer_rx.try_recv() {
                                        self.controller.update_call(call_seq, |c| {
                                            c.steers.push(cmd.guidance.clone());
                                        });
                                        let delta = format!(" STEERED:{}", cmd.guidance);
                                        let _ = event_tx
                                            .send(ChatTurnEvent::DeltaText {
                                                delta: delta.clone(),
                                            })
                                            .await;
                                        accumulated.push_str(&delta);
                                        let _ = cmd.ack.send(Ok(()));
                                    }
                                    if let Some(reason) = cancel_rx.borrow().clone() {
                                        self.controller
                                            .update_call(call_seq, |c| c.interrupted = true);
                                        return Err(ChatProviderError::Interrupted {
                                            partial_text: (!accumulated.is_empty()).then_some(accumulated),
                                            reason,
                                        });
                                    }
                                    break;
                                }
                            }
                        }
                    }
                    for chunk in iter {
                        while let Ok(cmd) = steer_rx.try_recv() {
                            self.controller.update_call(call_seq, |c| {
                                c.steers.push(cmd.guidance.clone());
                            });
                            let delta = format!(" STEERED:{}", cmd.guidance);
                            let _ = event_tx
                                .send(ChatTurnEvent::DeltaText {
                                    delta: delta.clone(),
                                })
                                .await;
                            accumulated.push_str(&delta);
                            let _ = cmd.ack.send(Ok(()));
                        }
                        if let Some(reason) = cancel_rx.borrow().clone() {
                            self.controller
                                .update_call(call_seq, |c| c.interrupted = true);
                            return Err(ChatProviderError::Interrupted {
                                partial_text: (!accumulated.is_empty()).then_some(accumulated),
                                reason,
                            });
                        }
                        let _ = event_tx
                            .send(ChatTurnEvent::DeltaText {
                                delta: chunk.clone(),
                            })
                            .await;
                        accumulated.push_str(&chunk);
                    }
                }
                Directive::Tool { name, ok } => {
                    let call_id = format!("e2e_tool_{call_seq}_{dir_idx}");
                    let _ = event_tx
                        .send(ChatTurnEvent::ToolCallStarted {
                            call_id: call_id.clone(),
                            tool_name: name.clone(),
                            summary: Some(format!("Running {name}")),
                        })
                        .await;
                    let summary = if ok {
                        format!("{name} succeeded")
                    } else {
                        format!("{name} failed")
                    };
                    let _ = event_tx
                        .send(ChatTurnEvent::ToolCallCompleted {
                            call_id,
                            tool_name: name.clone(),
                            succeeded: ok,
                            summary: Some(summary),
                        })
                        .await;
                    let status = if ok { "ok" } else { "fail" };
                    let text = format!("TOOL:{name}:{status}");
                    let _ = event_tx
                        .send(ChatTurnEvent::DeltaText {
                            delta: text.clone(),
                        })
                        .await;
                    accumulated.push_str(&text);
                }
                Directive::Approval { action } => {
                    let Some(ref bridge) = req.approval_bridge else {
                        let text = "REJECTED:no_approval_bridge".to_string();
                        let _ = event_tx
                            .send(ChatTurnEvent::DeltaText {
                                delta: text.clone(),
                            })
                            .await;
                        accumulated.push_str(&text);
                        continue;
                    };
                    let summary = format!("Run command: {action}");
                    let Some(mut pending) = bridge
                        .request_approval(ChatApprovalRequest {
                            action: ActionType::RunTests,
                            summary,
                            repository: req.repository.clone(),
                        })
                        .await
                    else {
                        let text = "REJECTED:approval_unavailable".to_string();
                        let _ = event_tx
                            .send(ChatTurnEvent::DeltaText {
                                delta: text.clone(),
                            })
                            .await;
                        accumulated.push_str(&text);
                        continue;
                    };

                    let card_id = pending.decision_card_id().clone();
                    let approval_sleep = async {
                        match req.approval_timeout {
                            Some(dur) => tokio::time::sleep(dur).await,
                            None => std::future::pending::<()>().await,
                        }
                    };
                    tokio::select! {
                        decision = pending.receiver_mut() => {
                            let _ = pending.take_waiter();
                            let _ = bridge.on_approval_wait_finished().await;
                            let text = match decision {
                                Ok(ChatApprovalDecision::Approved { resolution, .. }) => {
                                    format!("APPROVED:{resolution}")
                                }
                                Ok(ChatApprovalDecision::Rejected { resolution, reason, .. }) => {
                                    let note = reason.unwrap_or(resolution);
                                    format!("REJECTED:{note}")
                                }
                                Err(_) => "REJECTED:channel_closed".to_string(),
                            };
                            let _ = event_tx
                                .send(ChatTurnEvent::DeltaText {
                                    delta: text.clone(),
                                })
                                .await;
                            accumulated.push_str(&text);
                        }
                        _ = cancel_rx.changed() => {
                            let reason = cancel_rx
                                .borrow()
                                .clone()
                                .unwrap_or_else(|| "interrupted".to_string());
                            let _ = bridge
                                .cancel_approval(&card_id, "cancelled", &reason)
                                .await;
                            let removed = pending.take_waiter();
                            drop(pending);
                            if removed {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: Some(card_id),
                                        approved: false,
                                        resolution: "cancelled".to_string(),
                                        reason: Some(reason.clone()),
                                    })
                                    .await;
                            }
                            self.controller.update_call(call_seq, |c| c.interrupted = true);
                            return Err(ChatProviderError::Interrupted {
                                partial_text: (!accumulated.is_empty()).then_some(accumulated),
                                reason,
                            });
                        }
                        () = approval_sleep => {
                            let _ = bridge
                                .cancel_approval(&card_id, "timed_out", "approval timed out")
                                .await;
                            let removed = pending.take_waiter();
                            drop(pending);
                            if removed {
                                let _ = event_tx
                                    .send(ChatTurnEvent::ApprovalResolved {
                                        decision_card_id: Some(card_id),
                                        approved: false,
                                        resolution: "timed_out".to_string(),
                                        reason: Some("approval timed out".to_string()),
                                    })
                                    .await;
                            }
                            let text = "REJECTED:timed_out".to_string();
                            let _ = event_tx
                                .send(ChatTurnEvent::DeltaText {
                                    delta: text.clone(),
                                })
                                .await;
                            accumulated.push_str(&text);
                        }
                    }
                }
                Directive::Hold { gate } => {
                    let initial = "Working...";
                    let _ = event_tx
                        .send(ChatTurnEvent::DeltaText {
                            delta: initial.to_string(),
                        })
                        .await;
                    accumulated.push_str(initial);
                    self.controller.gates().mark_reached(&gate);

                    if let Some(reason) = cancel_rx.borrow().clone() {
                        self.controller
                            .update_call(call_seq, |c| c.interrupted = true);
                        return Err(ChatProviderError::Interrupted {
                            partial_text: Some(accumulated),
                            reason,
                        });
                    }

                    tokio::select! {
                        biased;
                        _ = cancel_rx.changed() => {
                            let reason = cancel_rx
                                .borrow()
                                .clone()
                                .unwrap_or_else(|| "interrupted".to_string());
                            self.controller.update_call(call_seq, |c| c.interrupted = true);
                            return Err(ChatProviderError::Interrupted {
                                partial_text: Some(accumulated),
                                reason,
                            });
                        }
                        Some(cmd) = steer_rx.recv() => {
                            self.controller.update_call(call_seq, |c| {
                                c.steers.push(cmd.guidance.clone());
                            });
                            let delta = format!(" STEERED:{}", cmd.guidance);
                            let _ = event_tx
                                .send(ChatTurnEvent::DeltaText {
                                    delta: delta.clone(),
                                })
                                .await;
                            accumulated.push_str(&delta);
                            let _ = cmd.ack.send(Ok(()));
                        }
                        () = self.controller.gates().wait_released(&gate) => {
                            let delta = " DONE";
                            let _ = event_tx
                                .send(ChatTurnEvent::DeltaText {
                                    delta: delta.to_string(),
                                })
                                .await;
                            accumulated.push_str(delta);
                        }
                    }
                }
                Directive::Usage { used, max } => {
                    custom_usage_emitted = true;
                    let _ = event_tx
                        .send(ChatTurnEvent::ContextUsageUpdated {
                            used_tokens: used,
                            max_tokens: max,
                        })
                        .await;
                }
                Directive::Fail { retryable } => {
                    return Err(ChatProviderError::Unavailable {
                        reason: "scripted e2e provider failure".to_string(),
                        retryable,
                    });
                }
                Directive::Handle => {
                    let has_summary = has_non_empty_compaction_summary(&req.history);
                    let reuse_label = if reused { "REUSED" } else { "FRESH" };
                    let summary_label = if has_summary { "yes" } else { "no" };
                    let text =
                        format!("HANDLE:{thread_id} ({reuse_label}) SUMMARY:{summary_label}");
                    let _ = event_tx
                        .send(ChatTurnEvent::DeltaText {
                            delta: text.clone(),
                        })
                        .await;
                    accumulated.push_str(&text);
                }
                Directive::Question { text } => {
                    let Some(ref bridge) = req.mcp_bridge else {
                        let fallback = "QUESTION_UNAVAILABLE:no_mcp_bridge".to_string();
                        let _ = event_tx
                            .send(ChatTurnEvent::DeltaText {
                                delta: fallback.clone(),
                            })
                            .await;
                        accumulated.push_str(&fallback);
                        continue;
                    };
                    let url = format!(
                        "{}/api/v1/worker/questions",
                        bridge.endpoint_url.trim_end_matches('/')
                    );
                    let resp = self
                        .controller
                        .http_client
                        .post(&url)
                        .header(
                            http::header::AUTHORIZATION,
                            bridge.worker_token.bearer_header_value().as_str(),
                        )
                        .json(&json!({
                            "title": text,
                            "questions": [
                                {
                                    "id": "q1",
                                    "prompt": text,
                                    "options": [
                                        { "id": "opt_a", "label": "Option A", "description": "Proceed with Option A" },
                                        { "id": "opt_b", "label": "Option B", "description": "Proceed with Option B" }
                                    ],
                                    "allow_custom": true
                                }
                            ]
                        }))
                        .send()
                        .await
                        .map_err(|err| ChatProviderError::Unavailable {
                            reason: format!("worker question request failed: {err}"),
                            retryable: true,
                        })?;
                    let status = resp.status();
                    let body: Value = resp.json().await.unwrap_or_else(|_| json!({}));
                    if !status.is_success() {
                        return Err(ChatProviderError::Unavailable {
                            reason: format!("worker question returned HTTP {status}: {body}"),
                            retryable: false,
                        });
                    }
                    let Some(qid) = body["question_id"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        return Err(ChatProviderError::Unavailable {
                            reason: format!(
                                "worker question response missing non-empty question_id: {body}"
                            ),
                            retryable: false,
                        });
                    };
                    let out_text = format!("QUESTION:{qid}: {text}");
                    let _ = event_tx
                        .send(ChatTurnEvent::DeltaText {
                            delta: out_text.clone(),
                        })
                        .await;
                    accumulated.push_str(&out_text);
                }
                Directive::Reply { to, text } => {
                    let mention = if to.starts_with('@') || to.is_empty() {
                        to.clone()
                    } else {
                        format!("@{to}")
                    };
                    let reply_body = if mention.is_empty() {
                        text.clone()
                    } else {
                        format!("{mention} {text}")
                    };

                    let mut posted_via_worker = false;
                    if let Some(ref bridge) = req.mcp_bridge
                        && bridge.comms_room_scoped
                        && let Some(room_id) = bridge.extra_env.get("DISPATCH_COMMS_ROOM_ID")
                        && let Some(target_agent_id) =
                            resolve_comms_participant_id(&req.workspace_context, &to)
                    {
                        let url = format!(
                            "{}/api/v1/worker/comms/rooms/{room_id}/messages",
                            bridge.endpoint_url.trim_end_matches('/')
                        );
                        let resp = self
                            .controller
                            .http_client
                            .post(&url)
                            .header(
                                http::header::AUTHORIZATION,
                                bridge.worker_token.bearer_header_value().as_str(),
                            )
                            .json(&json!({
                                "content": reply_body,
                                "mentioned_agent_ids": [target_agent_id],
                            }))
                            .send()
                            .await
                            .map_err(|err| ChatProviderError::Unavailable {
                                reason: format!("worker comms reply failed: {err}"),
                                retryable: true,
                            })?;
                        if !resp.status().is_success() {
                            let st = resp.status();
                            let body = resp.text().await.unwrap_or_default();
                            return Err(ChatProviderError::Unavailable {
                                reason: format!("worker comms reply returned HTTP {st}: {body}"),
                                retryable: false,
                            });
                        }
                        posted_via_worker = true;
                    }
                    let _ = event_tx
                        .send(ChatTurnEvent::DeltaText {
                            delta: reply_body.clone(),
                        })
                        .await;
                    if !posted_via_worker || accumulated.is_empty() {
                        accumulated.push_str(&reply_body);
                    }
                }
            }
        }

        if accumulated.is_empty() {
            let ok_text = "OK";
            let _ = event_tx
                .send(ChatTurnEvent::DeltaText {
                    delta: ok_text.to_string(),
                })
                .await;
            accumulated.push_str(ok_text);
        }

        if !custom_usage_emitted {
            let _ = event_tx
                .send(ChatTurnEvent::ContextUsageUpdated {
                    used_tokens: 4_200,
                    max_tokens: 200_000,
                })
                .await;
        }

        Ok(ChatProviderTurnOutput {
            new_handle: Some(handle_out),
            final_text: Some(accumulated),
            model: Some(model_name),
            interrupted: false,
        })
    }

    async fn steer_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError> {
        let caps = Self::capabilities_for(self.runtime_kind);
        if !caps.supports_steer {
            return Err(ChatProviderError::UnsupportedCapability("steer_turn"));
        }
        let steer_tx = {
            let active = self
                .controller
                .active_turns
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let Some(ctrl) = active.get(&(session_id.clone(), turn_id.clone())) else {
                return Err(ChatProviderError::TurnNotRunning);
            };
            if !ctrl.supports_steer {
                return Err(ChatProviderError::UnsupportedCapability("steer_turn"));
            }
            ctrl.steer_tx.clone()
        };
        let (ack_tx, ack_rx) = oneshot::channel();
        steer_tx
            .send(SteerMessage {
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
        let active = self
            .controller
            .active_turns
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(ctrl) = active.get(&(session_id.clone(), turn_id.clone())) else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        let _ = ctrl.cancel_tx.send(Some(reason.to_string()));
        Ok(())
    }

    async fn compact_session(
        &self,
        req: ChatSessionCompactRequest,
    ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
        let caps = Self::capabilities_for(self.runtime_kind);
        if !caps.supports_native_compact {
            let call_seq = self.controller.next_call_seq();
            self.controller.push_call(HarnessCallRecord {
                call_seq,
                agent_id: String::new(),
                runtime_kind: self.runtime_kind,
                session_id: req.session_id.as_str().to_string(),
                turn_id: None,
                prompt_snippet: "<compact_session>".to_string(),
                handle_in: Some(req.existing_handle),
                handle_out: None,
                reused: false,
                capabilities: caps,
                steers: Vec::new(),
                interrupted: false,
                compact_outcome: Some("unsupported".to_string()),
                had_mcp_bridge: false,
            });
            return Err(ChatProviderError::UnsupportedCapability("compact_session"));
        }

        let mode = self.controller.compact_mode();
        let call_seq = self.controller.next_call_seq();
        self.controller.push_call(HarnessCallRecord {
            call_seq,
            agent_id: String::new(),
            runtime_kind: self.runtime_kind,
            session_id: req.session_id.as_str().to_string(),
            turn_id: None,
            prompt_snippet: "<compact_session>".to_string(),
            handle_in: Some(req.existing_handle.clone()),
            handle_out: matches!(mode, CompactMode::Ok).then(|| req.existing_handle.clone()),
            reused: matches!(mode, CompactMode::Ok),
            capabilities: caps,
            steers: Vec::new(),
            interrupted: false,
            compact_outcome: Some(mode.as_str().to_string()),
            had_mcp_bridge: false,
        });

        match mode {
            CompactMode::Ok => Ok(ChatSessionCompactOutput {
                updated_handle: Some(req.existing_handle),
                used_tokens: Some(1_200),
                max_tokens: Some(200_000),
            }),
            CompactMode::Expired => Err(ChatProviderError::HandleExpired {
                reason: "scripted e2e handle expired during compaction".to_string(),
            }),
            CompactMode::Unavailable => Err(ChatProviderError::Unavailable {
                reason: "scripted e2e compaction temporarily unavailable".to_string(),
                retryable: true,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_directives_handles_quoted_and_unquoted_values() {
        let parsed = parse_directives(
            r#"prefix [[e2e:stream chunks="alpha|beta|gamma" gate=g1]] [[e2e:reply to="@Antigravity Reviewer" text="please check this"]]"#,
        );
        assert_eq!(
            parsed,
            vec![
                Directive::Stream {
                    chunks: vec!["alpha".into(), "beta".into(), "gamma".into()],
                    gate: Some("g1".into()),
                },
                Directive::Reply {
                    to: "@Antigravity Reviewer".into(),
                    text: "please check this".into(),
                },
            ]
        );
    }

    #[test]
    fn extract_latest_turn_ignores_earlier_comms_transcript_directives() {
        let req = ChatProviderTurnRequest {
            org_id: dispatch_core::OrgId::new("org_default").unwrap(),
            session_id: ChatSessionId::new("chat_1").unwrap(),
            turn_id: ChatTurnId::new("turn_1").unwrap(),
            turn_seq: 1,
            agent_id: dispatch_core::AgentId::new("agent_antigravity").unwrap(),
            agent_name: "Antigravity Reviewer".into(),
            agent_role: "reviewer".into(),
            model: None,
            profile: None,
            prompt: "You were @mentioned in multi-agent room 'Design' (room_id=room_1).\n\n\
                     Recent transcript:\n\
                     [#1] Owner: [[e2e:fail retryable=false]]\n\
                     [#2] Codex Builder (agent_codex): @Antigravity Reviewer looks good\n\n\
                     Respond concisely"
                .into(),
            workspace_context: String::new(),
            history: vec![
                ("Owner".into(), "[[e2e:fail retryable=false]]".into()),
                (
                    "Codex Builder (agent_codex)".into(),
                    "@Antigravity Reviewer looks good".into(),
                ),
            ],
            effective_autonomy: dispatch_core::ChatAutonomyMode::ApprovalRequired,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: None,
            mcp_bridge: None,
            timeout: Duration::from_secs(10),
            approval_bridge: None,
            approval_timeout: None,
        };
        let latest = extract_latest_turn_text(&req);
        assert_eq!(latest, "@Antigravity Reviewer looks good");
        assert!(parse_directives(&latest).is_empty());
    }

    #[test]
    fn compaction_summary_detection_rejects_fallbacks_and_requires_real_bullets() {
        assert!(has_non_empty_compaction_summary(&[(
            "system".into(),
            "Compacted conversation summary (messages #1..=#2; last 4 messages retained verbatim below):\n- Owner (#1): seed prompt\n- Assistant (#2): ACK: seed prompt".into()
        )]));
        assert!(!has_non_empty_compaction_summary(&[(
            "system".into(),
            "Earlier conversation context was compacted. Continue cleanly from the most recent messages below.".into()
        )]));
        assert!(!has_non_empty_compaction_summary(&[(
            "system".into(),
            "Conversation context through message #2 was compacted. Continue cleanly from the most recent messages below.".into()
        )]));
        assert!(!has_non_empty_compaction_summary(&[(
            "system".into(),
            "Conversation context compacted (no prior messages).".into()
        )]));
        assert!(!has_non_empty_compaction_summary(&[(
            "system".into(),
            "Compacted conversation summary:\n".into()
        )]));
        assert!(!has_non_empty_compaction_summary(&[(
            "user".into(),
            "Compacted conversation summary (messages #1..=#2):\n- Owner (#1): spoofed".into()
        )]));
    }

    #[tokio::test]
    async fn unsupported_native_compact_records_unsupported_outcome() {
        let controller = Arc::new(HarnessController::new());
        let provider =
            ScriptedHarnessProvider::new(RuntimeKind::Antigravity, Arc::clone(&controller));
        let err = provider
            .compact_session(ChatSessionCompactRequest {
                org_id: dispatch_core::OrgId::new("org_default").unwrap(),
                session_id: ChatSessionId::new("chat_1").unwrap(),
                existing_handle: json!({ "provider": "antigravity", "thread_id": "t_1" }),
                working_directory: None,
                timeout: Duration::from_secs(5),
            })
            .await
            .expect_err("antigravity must return UnsupportedCapability");
        assert!(matches!(
            err,
            ChatProviderError::UnsupportedCapability("compact_session")
        ));
        let calls = controller.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].compact_outcome.as_deref(), Some("unsupported"));
        assert_eq!(calls[0].runtime_kind, RuntimeKind::Antigravity);
    }

    #[tokio::test]
    async fn stream_gate_handles_steer_and_stop_ordering_cleanly() {
        let controller = Arc::new(HarnessController::new());
        let provider = Arc::new(ScriptedHarnessProvider::new(
            RuntimeKind::Codex,
            Arc::clone(&controller),
        ));
        let session_id = ChatSessionId::new("chat_stream_steer").unwrap();
        let turn_id = ChatTurnId::new("turn_stream_steer").unwrap();
        let req = ChatProviderTurnRequest {
            org_id: dispatch_core::OrgId::new("org_default").unwrap(),
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
            turn_seq: 1,
            agent_id: dispatch_core::AgentId::new("agent_codex").unwrap(),
            agent_name: "Codex Builder".into(),
            agent_role: "engineer".into(),
            model: None,
            profile: None,
            prompt: r#"[[e2e:stream chunks="first|second" gate=sg_steer]]"#.into(),
            workspace_context: String::new(),
            history: Vec::new(),
            effective_autonomy: dispatch_core::ChatAutonomyMode::ApprovalRequired,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: None,
            mcp_bridge: None,
            timeout: Duration::from_secs(5),
            approval_bridge: None,
            approval_timeout: None,
        };
        let (tx, _rx) = mpsc::channel(32);
        let run_provider = Arc::clone(&provider);
        let handle = tokio::spawn(async move { run_provider.run_turn(req, tx).await });

        assert_eq!(
            controller
                .gates()
                .wait_reached("sg_steer", Duration::from_secs(2))
                .await,
            GateWaitOutcome::Reached
        );
        provider
            .steer_turn(&session_id, &turn_id, "adjust plan")
            .await
            .expect("steer during gated stream must succeed");
        provider
            .interrupt_turn(&session_id, &turn_id, "stop after steer")
            .await
            .expect("interrupt after steer must succeed");

        let res = handle.await.expect("join turn");
        match res {
            Err(ChatProviderError::Interrupted {
                partial_text,
                reason,
            }) => {
                assert_eq!(reason, "stop after steer");
                assert_eq!(partial_text.as_deref(), Some("first STEERED:adjust plan"));
            }
            other => panic!("expected Interrupted with steered partial text, got: {other:?}"),
        }
        let calls = controller.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].steers, vec!["adjust plan"]);
        assert!(calls[0].interrupted);
    }

    #[tokio::test]
    async fn gate_registry_reset_cancels_pending_wait_immediately() {
        let gates = Arc::new(GateRegistry::new());
        let waiter_gates = Arc::clone(&gates);
        let waiter = tokio::spawn(async move {
            waiter_gates
                .wait_reached("never_reached", Duration::from_secs(30))
                .await
        });
        tokio::task::yield_now().await;
        gates.reset();
        let outcome = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("reset must wake pending gate wait promptly")
            .expect("join waiter");
        assert_eq!(outcome, GateWaitOutcome::Cancelled);
    }
}
