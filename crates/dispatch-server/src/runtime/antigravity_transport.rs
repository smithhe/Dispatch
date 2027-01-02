//! Process transport abstraction and implementations (`StdAcpProcessTransport` and
//! `MockAcpProcessTransport`) for the Antigravity `agy` / `agy acp` runtime adapter.

use std::collections::HashMap;
use std::fmt;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender, TrySendError};
use std::sync::{Arc, Condvar, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, ExecutionId, RuntimeKind, TerminalOutcome, TicketId};
use rand::RngCore as _;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use zeroize::Zeroizing;

use super::types::{CheckpointAck, RuntimeClock, RuntimeError, RuntimeSessionStatus, TokioClock};
use super::{DEFAULT_MAX_RESPONSE_BYTES, redact_secrets, validate_session_id};

/// Explicit allowlist of non-secret environment variables inherited by worker processes when
/// spawning via [`StdAcpProcessTransport`] after `Command::env_clear()`.
const SAFE_INHERITED_ENV_ALLOWLIST: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LANG",
    "LC_ALL",
    "TERM",
    "TMPDIR",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
    "XDG_RUNTIME_DIR",
];

/// Bounded maximum time `StdAcpProcessTransport::force_kill` waits for a killed process and its
/// process group to terminate before reporting `StillAlive`.
const FORCE_KILL_REAP_TIMEOUT: Duration = Duration::from_secs(2);
const FORCE_KILL_REAP_POLL: Duration = Duration::from_millis(25);
/// Strict upper bound on buffered bytes per stdout line (matches `DEFAULT_MAX_RESPONSE_BYTES` /
/// 2 MiB so real `agy acp --stdio` `initialize`, `session/new`, and `session/prompt` payloads are
/// never silently truncated while still bounding heap memory on newline-free output).
const MAX_DRAIN_LINE_BYTES: usize = DEFAULT_MAX_RESPONSE_BYTES;
/// Bounded queue depth for asynchronous non-blocking child `stdin` writes.
const STDIN_QUEUE_CAPACITY: usize = 16;
/// Default timeout for the ACP `initialize` + `session/new` stdio handshake during spawn.
const DEFAULT_ACP_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
/// Bounded grace wait when shutting down a persistent ACP stdio process after its prompt finishes.
const ACP_TURN_SHUTDOWN_GRACE: Duration = Duration::from_millis(250);
/// Bounded grace wait after sending ACP `session/cancel` over stdio so live `agy acp --stdio`
/// can receive and process graceful cancellation before escalating to `SIGTERM`.
const ACP_CANCEL_NOTIFY_GRACE: Duration = Duration::from_millis(300);
const ACP_CANCEL_NOTIFY_POLL: Duration = Duration::from_millis(15);
const ACP_HANDSHAKE_POLL_INTERVAL: Duration = Duration::from_millis(25);
/// Bounded wait to join/drain the background `stdout` reader thread after a child process exits
/// so OS exit visibility cannot race ahead of reading a final ACP `session/prompt` response.
const STDOUT_DRAIN_JOIN_TIMEOUT: Duration = Duration::from_secs(2);
const ACP_INIT_RPC_ID: u64 = 1;
const ACP_SESSION_NEW_RPC_ID: u64 = 2;
const ACP_SESSION_PROMPT_RPC_ID: u64 = 3;

/// Process launch specification passed to [`AcpProcessTransport::spawn`].
#[derive(Clone)]
pub struct ProcessLaunchSpec {
    pub binary: String,
    pub args: Vec<String>,
    pub working_directory: Option<String>,
    pub env: Vec<(String, Zeroizing<String>)>,
    pub execution_id: ExecutionId,
    pub ticket_id: TicketId,
    pub agent_id: AgentId,
    pub idempotency_key: String,
    pub prompt: String,
}

impl fmt::Debug for ProcessLaunchSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let env_keys: Vec<&str> = self.env.iter().map(|(k, _)| k.as_str()).collect();
        f.debug_struct("ProcessLaunchSpec")
            .field("binary", &self.binary)
            .field("args", &self.args)
            .field("working_directory", &self.working_directory)
            .field("env_keys", &env_keys)
            .field("execution_id", &self.execution_id)
            .field("ticket_id", &self.ticket_id)
            .field("agent_id", &self.agent_id)
            .field("idempotency_key", &self.idempotency_key)
            .finish()
    }
}

/// Receipt returned when a child process is spawned by [`AcpProcessTransport`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessSpawnReceipt {
    pub process_id: String,
    pub deduplicated: bool,
    pub initial_status: RuntimeSessionStatus,
}

/// Live process probe result returned by [`AcpProcessTransport::probe_status`] and `reattach`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessProbeState {
    Running,
    Heartbeat {
        at: DateTime<Utc>,
        detail: Option<String>,
    },
    CheckpointReached {
        checkpoint_id: String,
        detail: Option<String>,
    },
    ExitedSuccess {
        summary: Option<String>,
    },
    ExitedFailure {
        reason: String,
    },
    ExitedCancelled {
        reason: Option<String>,
    },
    Disconnected {
        reason: String,
    },
    Unknown {
        reason: String,
    },
}

impl ProcessProbeState {
    pub(crate) fn into_session_status(self) -> RuntimeSessionStatus {
        match self {
            Self::Running => RuntimeSessionStatus::Running,
            Self::Heartbeat { at, detail } => RuntimeSessionStatus::Heartbeat { at, detail },
            Self::CheckpointReached {
                checkpoint_id,
                detail,
            } => RuntimeSessionStatus::CheckpointReached {
                checkpoint_id,
                detail,
            },
            Self::ExitedSuccess { summary } => RuntimeSessionStatus::Succeeded { summary },
            Self::ExitedFailure { reason } => RuntimeSessionStatus::Failed { reason },
            Self::ExitedCancelled { reason } => RuntimeSessionStatus::Cancelled { reason },
            Self::Disconnected { reason } => RuntimeSessionStatus::Disconnected { reason },
            Self::Unknown { reason } => RuntimeSessionStatus::Unknown { reason },
        }
    }
}

/// Result of requesting graceful shutdown on a managed ACP process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GracefulCancelResult {
    AlreadyExited {
        /// Preserved natural terminal outcome when the process had already exited before `SIGTERM`
        /// was delivered (`Completed` / `Failed`), or `Cancelled` / `None` otherwise.
        outcome: Option<TerminalOutcome>,
        detail: Option<String>,
    },
    Signalled,
    ProbeFailed {
        reason: String,
    },
}

/// Result of issuing a forced process kill after the grace period elapses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForceKillResult {
    ConfirmedKilled { detail: Option<String> },
    StillAlive { detail: Option<String> },
    Unknown { reason: String },
}

/// Transport abstraction for spawning, probing, checkpointing, and terminating `agy` / `agy acp`
/// worker processes.
#[async_trait]
pub trait AcpProcessTransport: Send + Sync {
    async fn spawn(&self, spec: ProcessLaunchSpec) -> Result<ProcessSpawnReceipt, RuntimeError>;

    async fn probe_status(&self, process_id: &str) -> Result<ProcessProbeState, RuntimeError>;

    async fn request_checkpoint(
        &self,
        process_id: &str,
        reason: &str,
    ) -> Result<CheckpointAck, RuntimeError>;

    async fn request_graceful_cancel(
        &self,
        process_id: &str,
        reason: &str,
    ) -> Result<GracefulCancelResult, RuntimeError>;

    async fn force_kill(&self, process_id: &str) -> Result<ForceKillResult, RuntimeError>;

    async fn reattach(&self, process_id: &str) -> Result<ProcessProbeState, RuntimeError>;

    /// Cleans up any persisted exit tombstone for `process_id` once the supervisor has durably
    /// committed the terminal execution outcome.
    async fn cleanup_reconciled_state(&self, _process_id: &str) {}

    /// Checks whether a durable exit tombstone is already persisted for `process_id`, returning
    /// `(outcome, exited_at, detail)` so post-crash cancellation or reconciliation preserves the
    /// original terminal outcome and confirmation timestamp.
    async fn cached_terminal_outcome(
        &self,
        _process_id: &str,
    ) -> Option<(TerminalOutcome, Option<DateTime<Utc>>, String)> {
        None
    }
}

type SharedHeartbeat = Arc<StdMutex<Option<(DateTime<Utc>, Option<String>)>>>;
type SharedPromptOutcome = Arc<StdMutex<Option<PromptTurnOutcome>>>;
type SharedStdinTx = Arc<StdMutex<Option<SyncSender<String>>>>;
type VerifiedCancellingMap = Arc<StdMutex<HashMap<String, (u32, u64, Instant)>>>;

/// Terminal outcome reported by the ACP `session/prompt` JSON-RPC response on stdio.
#[derive(Debug, Clone)]
enum PromptTurnOutcome {
    Completed { summary: Option<String> },
    Cancelled { reason: Option<String> },
    Failed { reason: String },
}

/// Policy governing how [`StdAcpProcessTransport`] answers agent-initiated ACP
/// `session/request_permission` JSON-RPC requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AcpPermissionPolicy {
    /// Fail-closed default: reject permission requests (selecting `reject_once` / `reject_always`
    /// when offered, or returning `cancelled`).
    #[default]
    Reject,
    /// Permit requested tool actions once (`allow_once` / `allow_always` when offered).
    AllowOnce,
}

impl PromptTurnOutcome {
    fn tombstone_label(&self) -> &'static str {
        match self {
            Self::Completed { .. } => "exited_success",
            Self::Cancelled { .. } => "exited_cancelled",
            Self::Failed { .. } => "exited_failure",
        }
    }

    fn terminal_outcome(&self) -> TerminalOutcome {
        match self {
            Self::Completed { .. } => TerminalOutcome::Completed,
            Self::Cancelled { .. } => TerminalOutcome::Cancelled,
            Self::Failed { .. } => TerminalOutcome::Failed,
        }
    }

    fn detail(&self) -> Option<String> {
        match self {
            Self::Completed { summary } => summary.clone(),
            Self::Cancelled { reason } => reason.clone(),
            Self::Failed { reason } => Some(reason.clone()),
        }
    }

    fn into_probe_state(self) -> ProcessProbeState {
        match self {
            Self::Completed { summary } => ProcessProbeState::ExitedSuccess { summary },
            Self::Cancelled { reason } => ProcessProbeState::ExitedCancelled { reason },
            Self::Failed { reason } => ProcessProbeState::ExitedFailure { reason },
        }
    }

    /// Normalizes an ACP prompt outcome observed after graceful cancellation was requested:
    /// natural in-flight `Completed` (`end_turn`) is preserved, while `Cancelled` and
    /// cancel-induced `Failed` outcomes normalize to `Cancelled`.
    fn normalize_after_cancel(self, fallback_reason: impl Into<String>) -> Self {
        match self {
            completed @ Self::Completed { .. } => completed,
            Self::Cancelled { reason } => Self::Cancelled {
                reason: reason.or_else(|| Some(fallback_reason.into())),
            },
            Self::Failed { .. } => Self::Cancelled {
                reason: Some(fallback_reason.into()),
            },
        }
    }
}

/// Persisted OS process-group anchor written to `state_dir` (when configured) so a restarted
/// coordinator can safely probe, cancel, or force-kill surviving worker process groups while
/// guarding against OS PID reuse via process start-time ticks. Once exit is confirmed, an
/// `exited_outcome` tombstone and `exited_at` timestamp are retained until
/// `cleanup_reconciled_state` runs after durable DB finalization.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedProcessRecord {
    leader_pid: u32,
    pgid: u32,
    start_ticks: Option<u64>,
    #[serde(default)]
    exited_outcome: Option<String>,
    #[serde(default)]
    exited_at: Option<DateTime<Utc>>,
}

/// Default maximum time a verified graceful-cancel authorization remains valid for escalating to
/// `force_kill` if PID 1 reaps `leader_pid` before a descendant exits.
const DEFAULT_VERIFIED_CANCEL_TTL: Duration = Duration::from_secs(60);

/// Coordinates joining the background `stdout` reader thread with a bounded timeout after a
/// managed process exits so OS exit visibility cannot race ahead of reading a final ACP
/// `session/prompt` response frame.
struct StdoutDrainState {
    finished: StdMutex<bool>,
    cvar: Condvar,
    handle: StdMutex<Option<std::thread::JoinHandle<()>>>,
}

impl StdoutDrainState {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            finished: StdMutex::new(false),
            cvar: Condvar::new(),
            handle: StdMutex::new(None),
        })
    }

    fn set_handle(&self, join_handle: std::thread::JoinHandle<()>) {
        *self.handle.lock().unwrap_or_else(|e| e.into_inner()) = Some(join_handle);
    }

    fn mark_finished(&self) {
        let mut done = self.finished.lock().unwrap_or_else(|e| e.into_inner());
        *done = true;
        self.cvar.notify_all();
    }

    /// Waits up to `timeout` for the `stdout` reader thread to reach EOF and finish updating
    /// `prompt_outcome`, joining its handle once complete. Returns `true` iff the reader finished
    /// within `timeout`.
    fn wait_finished(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut done = self.finished.lock().unwrap_or_else(|e| e.into_inner());
        while !*done {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let remaining = deadline.saturating_duration_since(now);
            let (next_done, wait_res) = self
                .cvar
                .wait_timeout(done, remaining)
                .unwrap_or_else(|e| e.into_inner());
            done = next_done;
            if wait_res.timed_out() && !*done {
                return false;
            }
        }
        drop(done);
        if let Some(handle) = self.handle.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = handle.join();
        }
        true
    }
}

struct StdoutDrainFinishGuard(Arc<StdoutDrainState>);

impl Drop for StdoutDrainFinishGuard {
    fn drop(&mut self) {
        self.0.mark_finished();
    }
}

/// Per-child handle separating non-blocking `stdin` dispatch from the `Child` reap lock so a
/// wedged worker with a full `stdin` pipe can NEVER block `probe_status`, `SIGTERM`, or
/// `force_kill`.
struct ManagedEntry {
    pgid: u32,
    child: StdMutex<Child>,
    stdin_tx: SharedStdinTx,
    stdout_drain: Arc<StdoutDrainState>,
    last_heartbeat: SharedHeartbeat,
    prompt_outcome: SharedPromptOutcome,
    acp_session_id: StdMutex<Option<String>>,
    /// Set to `true` once `SIGTERM` has been requested on this live process so a subsequent exit
    /// during the cancel grace period (even with exit code 0) is recorded as `exited_cancelled`
    /// rather than misclassified as a natural `Completed` exit.
    cancel_requested: AtomicBool,
}

impl ManagedEntry {
    fn try_send_stdin(&self, line: String) -> Result<(), &'static str> {
        let guard = self.stdin_tx.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ref tx) = *guard else {
            return Err("worker stdin is closed");
        };
        match tx.try_send(line) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err("worker stdin queue is full"),
            Err(TrySendError::Disconnected(_)) => Err("worker stdin writer exited"),
        }
    }

    fn close_stdin(&self) {
        *self.stdin_tx.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
}

/// Production [`AcpProcessTransport`] backed by `std::process::Command` / `std::process::Child`
/// executed on Tokio's blocking pool with zero unsafe code:
/// - Clears inherited coordinator environment variables and copies only a safe allowlist.
/// - Drains `stdout` (strictly bounded per line to prevent OOM on newline-free streams) and
///   `stderr` continuously in background reader threads while parsing ACP heartbeats.
/// - Decouples `stdin` writes onto a bounded per-child writer thread so a wedged worker with a
///   full pipe buffer can never deadlock `probe_status`, `SIGTERM`, or `force_kill`.
/// - Isolates each worker in its own Unix process group (`CommandExt::process_group(0)`),
///   signals `-pgid` on cancel/kill, fails closed on probe errors, and optionally persists
///   PID/PGID + process start-time ticks to `state_dir` for post-restart recovery.
pub struct StdAcpProcessTransport {
    children: Arc<StdMutex<HashMap<String, Arc<ManagedEntry>>>>,
    /// Tracks persisted process groups whose identity was already positively verified at the
    /// start of a graceful-cancel sequence (`process_id -> (pgid, leader_start_ticks, verified_at)`),
    /// bounded by `verified_cancel_ttl`, so escalating to `force_kill` succeeds even if PID 1
    /// reaps `leader_pid` before a descendant exits.
    verified_cancelling_pgids: VerifiedCancellingMap,
    verified_cancel_ttl: Duration,
    handshake_timeout: Duration,
    permission_policy: AcpPermissionPolicy,
    mcp_bin: String,
    state_dir: Option<PathBuf>,
    /// Leaf lock serializing persisted state-file tombstone updates (`mark_process_state_exited`)
    /// and deletion (`cleanup_reconciled_state`) across concurrent `spawn_blocking` tasks so
    /// first-writer-wins outcomes are never overwritten and deleted tombstones are never
    /// resurrected.
    state_file_lock: Arc<StdMutex<()>>,
    clock: Arc<dyn RuntimeClock>,
    #[cfg(test)]
    post_handshake_stdout_delay: Option<Duration>,
}

impl Default for StdAcpProcessTransport {
    fn default() -> Self {
        Self {
            children: Arc::new(StdMutex::new(HashMap::new())),
            verified_cancelling_pgids: Arc::new(StdMutex::new(HashMap::new())),
            verified_cancel_ttl: DEFAULT_VERIFIED_CANCEL_TTL,
            handshake_timeout: DEFAULT_ACP_HANDSHAKE_TIMEOUT,
            permission_policy: AcpPermissionPolicy::default(),
            mcp_bin: "dispatch-mcp".to_string(),
            state_dir: None,
            state_file_lock: Arc::new(StdMutex::new(())),
            clock: Arc::new(TokioClock::new()),
            #[cfg(test)]
            post_handshake_stdout_delay: None,
        }
    }
}

impl fmt::Debug for StdAcpProcessTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StdAcpProcessTransport")
            .field("state_dir", &self.state_dir)
            .field("verified_cancel_ttl", &self.verified_cancel_ttl)
            .field("handshake_timeout", &self.handshake_timeout)
            .field("permission_policy", &self.permission_policy)
            .field("mcp_bin", &self.mcp_bin)
            .finish()
    }
}

impl StdAcpProcessTransport {
    /// Creates a new process transport managing local `agy` child processes.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a process transport that persists OS PID/PGID and process start-time metadata
    /// under `state_dir` so surviving local worker process groups can be safely reattached and
    /// terminated across coordinator restarts.
    pub fn with_state_dir(state_dir: impl Into<PathBuf>) -> Self {
        Self {
            state_dir: Some(state_dir.into()),
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(crate) fn with_post_handshake_stdout_delay(mut self, delay: Duration) -> Self {
        self.post_handshake_stdout_delay = Some(delay);
        self
    }

    /// Overrides the timeout for the ACP `initialize` + `session/new` stdio handshake.
    pub fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout.max(Duration::from_millis(50));
        self
    }

    /// Overrides the [`AcpPermissionPolicy`] used when answering agent-initiated
    /// `session/request_permission` requests.
    pub fn with_permission_policy(mut self, policy: AcpPermissionPolicy) -> Self {
        self.permission_policy = policy;
        self
    }

    /// Overrides the `dispatch-mcp` binary name or path injected into ACP `session/new`
    /// `mcpServers` entries (defaults to `"dispatch-mcp"`).
    pub fn with_mcp_bin(mut self, bin: impl Into<String>) -> Self {
        let bin = bin.into();
        let trimmed = bin.trim();
        if !trimmed.is_empty() {
            self.mcp_bin = trimmed.to_string();
        }
        self
    }

    /// Overrides the [`RuntimeClock`] used for recording heartbeat and persisted exit tombstone
    /// timestamps (defaults to [`TokioClock`]).
    pub fn with_clock(mut self, clock: Arc<dyn RuntimeClock>) -> Self {
        self.clock = clock;
        self
    }

    /// Sets the bounded expiration window for verified post-restart graceful-cancel escalations
    /// (typically derived from `cancel_grace_period` plus slack).
    pub fn with_verified_cancel_ttl(mut self, ttl: Duration) -> Self {
        self.verified_cancel_ttl = ttl.max(FORCE_KILL_REAP_TIMEOUT);
        self
    }

    fn get_child(&self, process_id: &str) -> Option<Arc<ManagedEntry>> {
        self.children
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(process_id)
            .cloned()
    }
}

fn generate_unique_process_id(execution_id: &ExecutionId) -> String {
    let mut nonce = [0u8; 12];
    rand::rng().fill_bytes(&mut nonce);
    let mut hex = String::with_capacity(24);
    for byte in nonce {
        hex.push_str(&format!("{byte:02x}"));
    }
    let exec_prefix: String = execution_id.as_str().chars().take(64).collect();
    format!("agy-{exec_prefix}-{hex}")
}

fn process_state_file_path(state_dir: &Path, process_id: &str) -> Option<PathBuf> {
    if validate_session_id(RuntimeKind::Antigravity, process_id).is_err() {
        return None;
    }
    Some(state_dir.join(format!("{process_id}.json")))
}

fn save_process_state_file(
    state_dir: &Path,
    process_id: &str,
    record: &PersistedProcessRecord,
) -> std::io::Result<()> {
    let Some(path) = process_state_file_path(state_dir, process_id) else {
        return Ok(());
    };
    std::fs::create_dir_all(state_dir)?;
    let data = serde_json::to_vec(record)
        .map_err(|err| std::io::Error::other(format!("serialize process record: {err}")))?;
    let mut nonce = [0u8; 8];
    rand::rng().fill_bytes(&mut nonce);
    let mut nonce_hex = String::with_capacity(16);
    for byte in nonce {
        nonce_hex.push_str(&format!("{byte:02x}"));
    }
    let tmp = state_dir.join(format!(".{process_id}.{nonce_hex}.tmp"));
    std::fs::write(&tmp, data)?;
    if let Err(err) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(())
}

fn load_process_state_file(state_dir: &Path, process_id: &str) -> Option<PersistedProcessRecord> {
    let path = process_state_file_path(state_dir, process_id)?;
    let bytes = std::fs::read(path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn remove_process_state_file(state_dir: &Path, process_id: &str) {
    if let Some(path) = process_state_file_path(state_dir, process_id) {
        let _ = std::fs::remove_file(path);
    }
}

/// Atomically persists a terminal exit tombstone in `state_dir` under `state_file_lock`,
/// preserving any already-recorded `exited_outcome` and `exited_at` so later cancel/kill retries
/// never clobber a natural `"exited_success"` or `"exited_failure"` outcome, and returning `Ok(())`
/// early if the state file was already deleted by `cleanup_reconciled_state` (never resurrecting an
/// orphaned file). Propagates I/O and deserialization errors so callers preserve live state instead
/// of silently discarding terminal outcomes.
fn mark_process_state_exited(
    state_file_lock: &StdMutex<()>,
    state_dir: &Path,
    process_id: &str,
    exited_outcome: &str,
    exited_at: DateTime<Utc>,
) -> std::io::Result<()> {
    let _guard = state_file_lock.lock().unwrap_or_else(|e| e.into_inner());
    let Some(path) = process_state_file_path(state_dir, process_id) else {
        return Ok(());
    };
    let bytes = match std::fs::read(&path) {
        Ok(b) => b,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    let mut record: PersistedProcessRecord = serde_json::from_slice(&bytes)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    if record.exited_outcome.is_some() {
        return Ok(());
    }
    record.exited_outcome = Some(exited_outcome.to_string());
    record.exited_at = Some(exited_at);
    save_process_state_file(state_dir, process_id, &record)
}

fn tombstone_to_terminal_outcome(outcome: &str) -> (TerminalOutcome, String) {
    match outcome {
        "exited_success" => (
            TerminalOutcome::Completed,
            "persisted local process confirmed exited cleanly".to_string(),
        ),
        "exited_failure" => (
            TerminalOutcome::Failed,
            "persisted local process confirmed exited with failure".to_string(),
        ),
        _ => (
            TerminalOutcome::Cancelled,
            "persisted local process group confirmed exited".to_string(),
        ),
    }
}

fn tombstone_to_probe_state(outcome: &str) -> ProcessProbeState {
    match outcome {
        "exited_success" => ProcessProbeState::ExitedSuccess {
            summary: Some("persisted local process confirmed exited cleanly".to_string()),
        },
        "exited_failure" => ProcessProbeState::ExitedFailure {
            reason: "persisted local process confirmed exited with failure".to_string(),
        },
        _ => ProcessProbeState::ExitedCancelled {
            reason: Some("persisted local process group confirmed exited".to_string()),
        },
    }
}

/// Reads Linux `/proc/<pid>/stat` returning `(state, pgrp, starttime_ticks)` to detect both
/// zombie/dead processes and OS PID reuse across coordinator restarts without unsafe code.
#[cfg(target_os = "linux")]
fn read_linux_proc_stat(pid: u32) -> Option<(char, u32, u64)> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // Field 2 (`comm`) is enclosed in `(...)` and may contain spaces or parentheses; locate the
    // final `)` and then index fields starting from field 3 (`state` = index 0).
    let after_comm = stat.rsplit_once(')')?.1;
    let fields: Vec<&str> = after_comm.split_whitespace().collect();
    let state = fields.first()?.chars().next()?;
    // Field 5 (`pgrp`) is index 2 (5 - 3).
    let pgrp = fields.get(2)?.parse::<u32>().ok()?;
    // Field 22 (`starttime`) is index 19 (22 - 3).
    let start_ticks = fields.get(19)?.parse::<u64>().ok()?;
    Some((state, pgrp, start_ticks))
}

#[cfg(target_os = "linux")]
fn read_process_start_ticks(pid: u32) -> Option<u64> {
    read_linux_proc_stat(pid).map(|(_, _, ticks)| ticks)
}

#[cfg(not(target_os = "linux"))]
fn read_process_start_ticks(_pid: u32) -> Option<u64> {
    None
}

/// Checks whether any non-zombie process still belongs to `pgid` on Linux, verifying that
/// surviving group members have `start_ticks >= expected_leader_ticks`.
#[cfg(target_os = "linux")]
fn probe_live_group_members(pgid: u32, expected_leader_ticks: u64) -> RestartProbe {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return RestartProbe::Unknown(format!(
            "failed to read /proc while verifying descendants in process group {pgid}"
        ));
    };
    let mut saw_live = false;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Ok(pid) = name_str.parse::<u32>() else {
            continue;
        };
        if let Some((state, proc_pgrp, member_ticks)) = read_linux_proc_stat(pid)
            && proc_pgrp == pgid
            && !matches!(state, 'Z' | 'X')
        {
            if member_ticks < expected_leader_ticks {
                return RestartProbe::PidReused;
            }
            saw_live = true;
        }
    }
    if saw_live {
        RestartProbe::Running
    } else {
        RestartProbe::Exited
    }
}

enum RestartProbe {
    Running,
    Exited,
    PidReused,
    Unknown(String),
}

fn probe_persisted_process(record: &PersistedProcessRecord) -> RestartProbe {
    let Some(expected) = record.start_ticks else {
        // Without a process start-time anchor, only confirm exit if the PGID is demonstrably
        // gone; never report `Running` or signal an unverified PGID.
        return match signal_process_group(record.pgid, "0") {
            Some(false) => RestartProbe::Exited,
            Some(true) => RestartProbe::Unknown(format!(
                "cannot verify identity of process group {} without start_ticks anchor",
                record.pgid
            )),
            None => RestartProbe::Unknown(format!("failed to probe process group {}", record.pgid)),
        };
    };

    #[cfg(target_os = "linux")]
    {
        if let Some((state, proc_pgrp, actual)) = read_linux_proc_stat(record.leader_pid) {
            if actual != expected || proc_pgrp != record.pgid {
                return match signal_process_group(record.pgid, "0") {
                    Some(false) => RestartProbe::Exited,
                    Some(true) => RestartProbe::PidReused,
                    None => RestartProbe::Unknown(format!(
                        "failed to probe process group {} after PID reuse check",
                        record.pgid
                    )),
                };
            }
            if matches!(state, 'Z' | 'X') {
                return probe_live_group_members(record.pgid, expected);
            }
            return RestartProbe::Running;
        }

        // Leader process has already exited and been reaped. Only confirm exit if the entire
        // process group is gone; if any process still exists in `record.pgid`, fail closed so we
        // never signal an unrelated process group after PGID reuse.
        match signal_process_group(record.pgid, "0") {
            Some(false) => RestartProbe::Exited,
            Some(true) => RestartProbe::Unknown(format!(
                "leader PID {} exited and remaining members of process group {} cannot be positively verified",
                record.leader_pid, record.pgid
            )),
            None => RestartProbe::Unknown(format!("failed to probe process group {}", record.pgid)),
        }
    }

    #[cfg(not(target_os = "linux"))]
    {
        let _ = expected;
        match signal_process_group(record.pgid, "0") {
            Some(false) => RestartProbe::Exited,
            Some(true) => RestartProbe::Unknown(format!(
                "cannot positively verify process group {} identity on this platform",
                record.pgid
            )),
            None => RestartProbe::Unknown(format!("failed to probe process group {}", record.pgid)),
        }
    }
}

/// Probes a persisted process group whose identity has ALREADY been verified at the start of a
/// `SIGTERM`/`SIGKILL` cancellation sequence. Unlike a cold probe, if `leader_pid` has already
/// exited and been reaped by PID 1 while a descendant is still shutting down, this delegates to
/// `probe_live_group_members` on Linux (handling unreaped zombie descendants and verifying
/// `start_ticks`) rather than aborting with `Unknown` or timing out on zombies.
fn probe_verified_cancelling_group(record: &PersistedProcessRecord) -> RestartProbe {
    #[cfg(target_os = "linux")]
    if let Some(expected) = record.start_ticks {
        if let Some((state, proc_pgrp, actual)) = read_linux_proc_stat(record.leader_pid) {
            if actual != expected || proc_pgrp != record.pgid {
                return match signal_process_group(record.pgid, "0") {
                    Some(false) => RestartProbe::Exited,
                    Some(true) => RestartProbe::PidReused,
                    None => RestartProbe::Unknown(format!(
                        "failed to probe process group {} during kill verification",
                        record.pgid
                    )),
                };
            }
            if matches!(state, 'Z' | 'X') {
                return probe_live_group_members(record.pgid, expected);
            }
            return RestartProbe::Running;
        }
        return match signal_process_group(record.pgid, "0") {
            Some(false) => RestartProbe::Exited,
            Some(true) => probe_live_group_members(record.pgid, expected),
            None => RestartProbe::Unknown(format!(
                "unable to verify persisted process group {} termination",
                record.pgid
            )),
        };
    }

    match signal_process_group(record.pgid, "0") {
        Some(false) => RestartProbe::Exited,
        Some(true) => RestartProbe::Running,
        None => RestartProbe::Unknown(format!(
            "unable to verify persisted process group {} termination",
            record.pgid
        )),
    }
}

struct ForceKillTombstoneCtx<'a> {
    state_file_lock: &'a StdMutex<()>,
    state_dir: &'a Path,
    clock: &'a Arc<dyn RuntimeClock>,
}

fn force_kill_managed_entry(
    entry: &ManagedEntry,
    pid: &str,
    tombstone_ctx: Option<ForceKillTombstoneCtx<'_>>,
    mark_cancel_requested: bool,
    tombstone_label: &str,
) -> ForceKillResult {
    entry.close_stdin();
    let pgid = entry.pgid;
    let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());
    // When invoked as a cancellation escalation, mark `cancel_requested` while holding
    // `entry.child` before signalling `SIGKILL` so a concurrent `probe_status` cannot misclassify
    // a force-killed child as a natural exit. Post-turn natural teardown passes
    // `mark_cancel_requested = false` so natural `Completed`/`Failed` outcomes are never clobbered.
    if mark_cancel_requested {
        entry.cancel_requested.store(true, Ordering::SeqCst);
    }

    let _ = signal_process_group(pgid, "KILL");
    let _ = child.kill();

    let deadline = Instant::now() + FORCE_KILL_REAP_TIMEOUT;
    let mut leader_reaped = false;
    let mut leader_detail = String::from("process group force-killed");

    loop {
        if !leader_reaped {
            match child.try_wait() {
                Ok(Some(status)) => {
                    leader_reaped = true;
                    leader_detail = format!("process group force-killed ({status})");
                }
                Ok(None) => {}
                Err(err) => {
                    return ForceKillResult::Unknown {
                        reason: format!("try_wait after kill failed for `{pid}`: {err}"),
                    };
                }
            }
        }

        let group_alive = match signal_process_group(pgid, "0") {
            Some(alive) => alive,
            None => {
                return ForceKillResult::Unknown {
                    reason: format!(
                        "unable to verify process group {pgid} termination for `{pid}`"
                    ),
                };
            }
        };

        if leader_reaped && !group_alive {
            // Persist the exit tombstone while still holding `entry.child` (preserving the strict
            // `entry.child -> state_file_lock` lock order across all live-child exit paths).
            if let Some(ctx) = tombstone_ctx
                && let Err(err) = mark_process_state_exited(
                    ctx.state_file_lock,
                    ctx.state_dir,
                    pid,
                    tombstone_label,
                    ctx.clock.now_utc(),
                )
            {
                tracing::warn!(
                    process_id = %pid,
                    tombstone_label,
                    error = %err,
                    "failed to persist force-kill exit tombstone; preserving live entry"
                );
                return ForceKillResult::Unknown {
                    reason: format!("failed to persist exit tombstone for `{pid}`: {err}"),
                };
            }
            return ForceKillResult::ConfirmedKilled {
                detail: Some(leader_detail),
            };
        }

        if Instant::now() >= deadline {
            return ForceKillResult::StillAlive {
                detail: Some(format!(
                    "process `{pid}` (pgid {pgid}) or descendants still alive after bounded kill wait"
                )),
            };
        }

        if group_alive {
            let _ = signal_process_group(pgid, "KILL");
        }
        std::thread::sleep(FORCE_KILL_REAP_POLL);
    }
}

fn record_prompt_failure_if_unset(prompt_outcome: &SharedPromptOutcome, reason: String) {
    let mut guard = prompt_outcome.lock().unwrap_or_else(|e| e.into_inner());
    if guard.is_none() {
        *guard = Some(PromptTurnOutcome::Failed { reason });
    }
}

/// Continuously drains `stdout` using bounded `fill_buf()` / `consume()` reads so heap memory is
/// strictly capped at `MAX_DRAIN_LINE_BYTES` even on gigabytes of newline-free worker output.
///
/// Routes ACP handshake responses (`id == 1 | 2`), asynchronous `session/prompt` turn completion
/// (`id == 3`), agent-initiated JSON-RPC requests (`session/request_permission` / `-32601`), and
/// `session/update` / heartbeat notifications cleanly in a single reader loop.
///
/// Processes any remaining unterminated bytes in `line_buf` on EOF and explicitly records a
/// terminal failure (first-writer-wins) if a frame exceeds `MAX_DRAIN_LINE_BYTES` or a stdout
/// read error occurs so oversized/broken frames never silently degrade into false success.
#[allow(clippy::too_many_arguments)]
fn spawn_stdout_drain_thread(
    stdout: std::process::ChildStdout,
    stdout_drain: Arc<StdoutDrainState>,
    handshake_tx: Sender<Value>,
    stdin_reply_tx: SharedStdinTx,
    permission_policy: AcpPermissionPolicy,
    last_heartbeat: SharedHeartbeat,
    prompt_outcome: SharedPromptOutcome,
    clock: Arc<dyn RuntimeClock>,
    secret_values: Vec<Zeroizing<String>>,
    #[cfg(test)] mut post_handshake_stdout_delay: Option<Duration>,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new()
        .name("dispatch-agy-stdout".to_string())
        .spawn(move || {
            let _finish_guard = StdoutDrainFinishGuard(stdout_drain);
            let mut reader = BufReader::with_capacity(4096, stdout);
            let mut line_buf = Vec::with_capacity(1024);
            let mut discarding_oversized = false;

            loop {
                let available = match reader.fill_buf() {
                    Ok([]) => {
                        if !discarding_oversized && !line_buf.is_empty() {
                            process_acp_stdout_line(
                                &line_buf,
                                &handshake_tx,
                                &stdin_reply_tx,
                                permission_policy,
                                &last_heartbeat,
                                &prompt_outcome,
                                &clock,
                                &secret_values,
                            );
                        }
                        break;
                    }
                    Ok(chunk) => chunk,
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(err) => {
                        let secret_refs: Vec<&str> =
                            secret_values.iter().map(|s| s.as_str()).collect();
                        record_prompt_failure_if_unset(
                            &prompt_outcome,
                            format!(
                                "acp stdout read error: {}",
                                redact_secrets(&err.to_string(), &secret_refs)
                            ),
                        );
                        break;
                    }
                };

                let mut saw_session_new_resp = false;
                let consumed = if let Some(nl_pos) = available.iter().position(|&b| b == b'\n') {
                    let segment = &available[..nl_pos];
                    if !discarding_oversized {
                        if line_buf.len().saturating_add(segment.len()) <= MAX_DRAIN_LINE_BYTES {
                            line_buf.extend_from_slice(segment);
                            saw_session_new_resp = process_acp_stdout_line(
                                &line_buf,
                                &handshake_tx,
                                &stdin_reply_tx,
                                permission_policy,
                                &last_heartbeat,
                                &prompt_outcome,
                                &clock,
                                &secret_values,
                            );
                        } else {
                            record_prompt_failure_if_unset(
                                &prompt_outcome,
                                format!(
                                    "acp stdout frame exceeded maximum size ({MAX_DRAIN_LINE_BYTES} bytes)"
                                ),
                            );
                        }
                    }
                    line_buf.clear();
                    discarding_oversized = false;
                    nl_pos + 1
                } else {
                    if !discarding_oversized {
                        if line_buf.len().saturating_add(available.len()) <= MAX_DRAIN_LINE_BYTES {
                            line_buf.extend_from_slice(available);
                        } else {
                            line_buf.clear();
                            discarding_oversized = true;
                            record_prompt_failure_if_unset(
                                &prompt_outcome,
                                format!(
                                    "acp stdout frame exceeded maximum size ({MAX_DRAIN_LINE_BYTES} bytes)"
                                ),
                            );
                        }
                    }
                    available.len()
                };

                reader.consume(consumed);

                #[cfg(test)]
                if saw_session_new_resp
                    && let Some(delay) = post_handshake_stdout_delay.take()
                {
                    std::thread::sleep(delay);
                }
                #[cfg(not(test))]
                let _ = saw_session_new_resp;
            }
        })
}

fn build_acp_permission_response(id: &Value, params: &Value, policy: AcpPermissionPolicy) -> Value {
    let preferred_kinds: &[&str] = match policy {
        AcpPermissionPolicy::Reject => &["reject_once", "reject_always"],
        AcpPermissionPolicy::AllowOnce => &["allow_once", "allow_always"],
    };
    let selected_id = params
        .get("options")
        .and_then(Value::as_array)
        .and_then(|opts| {
            preferred_kinds.iter().find_map(|wanted| {
                opts.iter().find_map(|opt| {
                    let kind = opt.get("kind").and_then(Value::as_str)?;
                    if kind == *wanted {
                        opt.get("optionId")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    } else {
                        None
                    }
                })
            })
        });
    let outcome = match selected_id {
        Some(option_id) => json!({
            "outcome": "selected",
            "optionId": option_id,
        }),
        None => json!({ "outcome": "cancelled" }),
    };
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": { "outcome": outcome },
    })
}

/// Returns `true` when the processed line dispatched the `ACP_SESSION_NEW_RPC_ID` handshake
/// response.
#[allow(clippy::too_many_arguments)]
fn process_acp_stdout_line(
    raw_line: &[u8],
    handshake_tx: &Sender<Value>,
    stdin_reply_tx: &SharedStdinTx,
    permission_policy: AcpPermissionPolicy,
    last_heartbeat: &SharedHeartbeat,
    prompt_outcome: &SharedPromptOutcome,
    clock: &Arc<dyn RuntimeClock>,
    secret_values: &[Zeroizing<String>],
) -> bool {
    let Ok(line) = std::str::from_utf8(raw_line) else {
        return false;
    };
    let Ok(parsed) = serde_json::from_str::<Value>(line.trim()) else {
        return false;
    };

    let secret_refs: Vec<&str> = secret_values.iter().map(|s| s.as_str()).collect();

    // 1. JSON-RPC responses (no `"method"` field) for `initialize`, `session/new`, and `session/prompt`.
    if parsed.get("method").is_none()
        && let Some(id) = parsed.get("id").and_then(Value::as_u64)
    {
        match id {
            ACP_INIT_RPC_ID | ACP_SESSION_NEW_RPC_ID => {
                let _ = handshake_tx.send(parsed);
                return id == ACP_SESSION_NEW_RPC_ID;
            }
            ACP_SESSION_PROMPT_RPC_ID => {
                let outcome = parse_acp_prompt_response(&parsed, &secret_refs);
                let mut guard = prompt_outcome.lock().unwrap_or_else(|e| e.into_inner());
                if guard.is_none() {
                    *guard = Some(outcome);
                }
                return false;
            }
            _ => {}
        }
    }

    let method = parsed.get("method").and_then(Value::as_str);

    // 2. Agent-initiated JSON-RPC requests (both `"method"` AND non-null `"id"`): always answer
    //    promptly so the ACP agent never deadlocks waiting on permission or tool callbacks. If the
    //    stdin queue is full or closed, record a terminal failure (first-writer-wins) so the next
    //    status probe tears down the wedged session cleanly instead of hanging silently.
    if let (Some(req_method), Some(req_id)) = (method, parsed.get("id").filter(|v| !v.is_null())) {
        let reply = if req_method == "session/request_permission" {
            build_acp_permission_response(
                req_id,
                parsed.get("params").unwrap_or(&Value::Null),
                permission_policy,
            )
        } else {
            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {
                    "code": -32601,
                    "message": format!("method not supported by dispatch acp client: {req_method}"),
                }
            })
        };
        let send_err = {
            let guard = stdin_reply_tx.lock().unwrap_or_else(|e| e.into_inner());
            match guard.as_ref() {
                Some(tx) => match tx.try_send(reply.to_string()) {
                    Ok(()) => None,
                    Err(TrySendError::Full(_)) => Some("worker stdin queue is full"),
                    Err(TrySendError::Disconnected(_)) => Some("worker stdin writer exited"),
                },
                None => Some("worker stdin is closed"),
            }
        };
        if let Some(reason) = send_err {
            let safe_method: String = redact_secrets(req_method, &secret_refs)
                .chars()
                .take(128)
                .collect();
            let mut outcome_guard = prompt_outcome.lock().unwrap_or_else(|e| e.into_inner());
            if outcome_guard.is_none() {
                *outcome_guard = Some(PromptTurnOutcome::Failed {
                    reason: format!("failed to deliver acp reply for `{safe_method}`: {reason}"),
                });
            }
        }
        return false;
    }

    // 3. Notifications / liveness heartbeats.
    let is_heartbeat = matches!(
        method,
        Some("session/update" | "session/heartbeat" | "heartbeat" | "session/progress")
    ) || matches!(
        parsed.get("state").and_then(Value::as_str),
        Some("heartbeat")
    );
    if is_heartbeat {
        let detail = parsed
            .pointer("/params/update/sessionUpdate")
            .or_else(|| parsed.pointer("/params/detail"))
            .or_else(|| parsed.get("detail"))
            .and_then(Value::as_str)
            .map(|s| redact_secrets(s, &secret_refs).chars().take(256).collect());
        *last_heartbeat.lock().unwrap_or_else(|e| e.into_inner()) = Some((clock.now_utc(), detail));
    }
    false
}

fn parse_acp_prompt_response(parsed: &Value, secret_refs: &[&str]) -> PromptTurnOutcome {
    if let Some(err_val) = parsed.get("error").filter(|v| !v.is_null()) {
        let raw_msg = err_val
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| err_val.to_string());
        let clean: String = redact_secrets(&raw_msg, secret_refs)
            .chars()
            .take(256)
            .collect();
        return PromptTurnOutcome::Failed {
            reason: format!("acp session/prompt error: {clean}"),
        };
    }

    let Some(result_obj) = parsed.get("result").and_then(Value::as_object) else {
        return PromptTurnOutcome::Failed {
            reason: "acp session/prompt response missing result object".to_string(),
        };
    };

    match result_obj.get("stopReason").and_then(Value::as_str) {
        Some("end_turn") => PromptTurnOutcome::Completed {
            summary: Some("acp prompt finished (end_turn)".to_string()),
        },
        Some("cancelled") => PromptTurnOutcome::Cancelled {
            reason: Some("acp session cancelled".to_string()),
        },
        Some("refusal") => PromptTurnOutcome::Failed {
            reason: "acp session refused prompt".to_string(),
        },
        Some(limit @ ("max_tokens" | "max_turn_requests")) => PromptTurnOutcome::Failed {
            reason: format!("acp session stopped due to limit ({limit})"),
        },
        Some(other) => {
            let clean: String = redact_secrets(other, secret_refs)
                .chars()
                .take(128)
                .collect();
            PromptTurnOutcome::Failed {
                reason: format!("acp session returned unexpected stopReason `{clean}`"),
            }
        }
        None => PromptTurnOutcome::Failed {
            reason: "acp session/prompt result missing stopReason".to_string(),
        },
    }
}

/// Builds an ACP stdio `mcpServers` entry launching `mcp_bin` (since `dispatch-server`
/// exposes REST APIs and MCP is served over stdio via the `dispatch-mcp` binary).
fn build_acp_mcp_servers(env: &[(String, Zeroizing<String>)], mcp_bin: &str) -> Value {
    let mut server_url: Option<&str> = None;
    let mut worker_token: Option<&str> = None;
    let mut extra_pairs: Vec<(&str, &str)> = Vec::new();

    for (k, v) in env {
        if k.eq_ignore_ascii_case("DISPATCH_MCP_URL") {
            if !v.is_empty() {
                server_url = Some(v.as_str());
            }
        } else if k.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN") {
            if !v.is_empty() {
                worker_token = Some(v.as_str());
            }
        } else if k.eq_ignore_ascii_case("DISPATCH_MCP_BIN")
            || k.eq_ignore_ascii_case("DISPATCH_SERVER_URL")
            || k.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN_FILE")
        {
            // Never allow untrusted launch env pairs to override the MCP binary path,
            // authoritative Dispatch server URL, or token file source.
        } else {
            extra_pairs.push((k.as_str(), v.as_str()));
        }
    }
    let Some(endpoint_url) = server_url else {
        return json!([]);
    };
    let resolved_bin = {
        let trimmed = mcp_bin.trim();
        if trimmed.is_empty() {
            "dispatch-mcp"
        } else {
            trimmed
        }
    };
    let mut env_entries: Vec<Value> = extra_pairs
        .into_iter()
        .map(|(name, value)| json!({ "name": name, "value": value }))
        .collect();
    env_entries.push(json!({
        "name": "DISPATCH_SERVER_URL",
        "value": endpoint_url,
    }));
    if let Some(tok) = worker_token {
        env_entries.push(json!({
            "name": "DISPATCH_WORKER_TOKEN",
            "value": tok,
        }));
    }
    json!([
        {
            "name": "dispatch",
            "command": resolved_bin,
            "args": [],
            "env": env_entries,
        }
    ])
}

fn wait_for_acp_response(
    rx: &Receiver<Value>,
    entry: &ManagedEntry,
    expected_id: u64,
    operation: &'static str,
    deadline: Instant,
    secret_refs: &[&str],
) -> Result<Value, RuntimeError> {
    loop {
        let now = Instant::now();
        if now >= deadline {
            return Err(RuntimeError::Timeout {
                runtime: RuntimeKind::Antigravity,
                operation,
            });
        }
        let wait_slice = deadline
            .saturating_duration_since(now)
            .min(ACP_HANDSHAKE_POLL_INTERVAL);
        match rx.recv_timeout(wait_slice) {
            Ok(msg) => {
                if msg.get("id").and_then(Value::as_u64) != Some(expected_id) {
                    continue;
                }
                if let Some(err_val) = msg.get("error").filter(|v| !v.is_null()) {
                    let raw = err_val
                        .get("message")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .unwrap_or_else(|| err_val.to_string());
                    return Err(RuntimeError::Protocol {
                        runtime: RuntimeKind::Antigravity,
                        message: format!(
                            "acp `{operation}` returned error: {}",
                            redact_secrets(&raw, secret_refs)
                        ),
                    });
                }
                if let Some(result) = msg.get("result") {
                    return Ok(result.clone());
                }
                return Err(RuntimeError::Protocol {
                    runtime: RuntimeKind::Antigravity,
                    message: format!("acp `{operation}` response missing result field"),
                });
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if let Some(PromptTurnOutcome::Failed { reason }) = entry
                    .prompt_outcome
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                {
                    return Err(RuntimeError::Protocol {
                        runtime: RuntimeKind::Antigravity,
                        message: reason,
                    });
                }
                let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());
                if let Ok(Some(status)) = child.try_wait() {
                    return Err(RuntimeError::Transport {
                        runtime: RuntimeKind::Antigravity,
                        message: format!(
                            "acp process exited with {status} before completing `{operation}`"
                        ),
                    });
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                if let Some(PromptTurnOutcome::Failed { reason }) = entry
                    .prompt_outcome
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                {
                    return Err(RuntimeError::Protocol {
                        runtime: RuntimeKind::Antigravity,
                        message: reason,
                    });
                }
                let exit_detail = {
                    let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());
                    match child.try_wait() {
                        Ok(Some(status)) => format!(" (exited with {status})"),
                        _ => String::new(),
                    }
                };
                return Err(RuntimeError::Transport {
                    runtime: RuntimeKind::Antigravity,
                    message: format!(
                        "acp stdout closed before completing `{operation}`{exit_detail}"
                    ),
                });
            }
        }
    }
}

enum FinishedAcpShutdown {
    Confirmed,
    StillRunning,
    Failed(String),
}

/// Terminates a live ACP child cleanly after its `session/prompt` turn returned a terminal
/// response so persistent stdio ACP servers (`agy acp --stdio`) never linger as orphans once
/// locks are released.
fn shutdown_finished_acp_entry(
    entry: &ManagedEntry,
    pid: &str,
    outcome: &PromptTurnOutcome,
    tombstone_ctx: Option<ForceKillTombstoneCtx<'_>>,
) -> FinishedAcpShutdown {
    entry.close_stdin();
    let pgid = entry.pgid;
    let _ = signal_process_group(pgid, "TERM");

    let grace_deadline = Instant::now() + ACP_TURN_SHUTDOWN_GRACE;
    loop {
        let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());
        let leader_reaped = matches!(child.try_wait(), Ok(Some(_)));
        let group_alive = signal_process_group(pgid, "0");
        if leader_reaped && group_alive == Some(false) {
            if let Some(ctx) = tombstone_ctx
                && let Err(err) = mark_process_state_exited(
                    ctx.state_file_lock,
                    ctx.state_dir,
                    pid,
                    outcome.tombstone_label(),
                    ctx.clock.now_utc(),
                )
            {
                tracing::warn!(
                    process_id = %pid,
                    tombstone_label = outcome.tombstone_label(),
                    error = %err,
                    "failed to persist finished ACP exit tombstone; preserving live entry"
                );
                return FinishedAcpShutdown::Failed(format!(
                    "failed to persist exit tombstone for `{pid}`: {err}"
                ));
            }
            return FinishedAcpShutdown::Confirmed;
        }
        drop(child);
        if Instant::now() >= grace_deadline {
            break;
        }
        std::thread::sleep(FORCE_KILL_REAP_POLL);
    }

    // Escalate to force-kill WITHOUT setting `cancel_requested` so the natural ACP
    // `PromptTurnOutcome` is never clobbered to `Cancelled`, and persist the natural tombstone
    // atomically while holding `entry.child` (`entry.child -> state_file_lock` invariant).
    match force_kill_managed_entry(entry, pid, tombstone_ctx, false, outcome.tombstone_label()) {
        ForceKillResult::ConfirmedKilled { .. } => FinishedAcpShutdown::Confirmed,
        ForceKillResult::StillAlive { .. } => FinishedAcpShutdown::StillRunning,
        ForceKillResult::Unknown { reason } => FinishedAcpShutdown::Failed(reason),
    }
}

fn spawn_stderr_drain_thread(
    mut stderr: std::process::ChildStderr,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new()
        .name("dispatch-agy-stderr".to_string())
        .spawn(move || {
            let mut scratch = [0u8; 4096];
            loop {
                match stderr.read(&mut scratch) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
        })
}

fn spawn_stdin_writer_thread(
    mut stdin: std::process::ChildStdin,
) -> std::io::Result<SyncSender<String>> {
    let (tx, rx) = std::sync::mpsc::sync_channel::<String>(STDIN_QUEUE_CAPACITY);
    std::thread::Builder::new()
        .name("dispatch-agy-stdin".to_string())
        .spawn(move || {
            while let Ok(line) = rx.recv() {
                if writeln!(stdin, "{line}").is_err() || stdin.flush().is_err() {
                    break;
                }
            }
        })?;
    Ok(tx)
}

/// Classifies the exit status and `LC_ALL=C` stderr of `kill -<sig> -<pgid>` with strict
/// fail-closed semantics:
/// - `Some(true)` only when exit code is `0` (signal delivered / process group alive).
/// - `Some(false)` only when exit code is `1` and stderr positively confirms `No such process`
///   (`ESRCH`), never treating `EPERM`, signal termination, or shell errors as confirmed exit.
/// - `None` (`Unknown`) for all other error cases.
pub(crate) fn classify_kill_output(code: Option<i32>, stderr: &str) -> Option<bool> {
    match code {
        Some(0) => Some(true),
        Some(1) if stderr.to_ascii_lowercase().contains("no such process") => Some(false),
        _ => None,
    }
}

#[cfg(unix)]
fn signal_process_group(pgid: u32, signal: &'static str) -> Option<bool> {
    if pgid == 0 {
        return None;
    }
    let script = match signal {
        "0" => "kill -0 \"-$1\"",
        "TERM" => "kill -TERM \"-$1\"",
        "KILL" => "kill -KILL \"-$1\"",
        _ => return None,
    };
    let output = Command::new("/bin/sh")
        .args(["-c", script, "_", &pgid.to_string()])
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .ok()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    classify_kill_output(output.status.code(), &stderr)
}

#[cfg(not(unix))]
fn signal_process_group(_pgid: u32, _signal: &'static str) -> Option<bool> {
    None
}

#[async_trait]
impl AcpProcessTransport for StdAcpProcessTransport {
    async fn spawn(&self, spec: ProcessLaunchSpec) -> Result<ProcessSpawnReceipt, RuntimeError> {
        let children = Arc::clone(&self.children);
        let state_dir = self.state_dir.clone();
        let state_file_lock = Arc::clone(&self.state_file_lock);
        let clock = Arc::clone(&self.clock);
        let handshake_timeout = self.handshake_timeout;
        let permission_policy = self.permission_policy;
        let mcp_bin = self.mcp_bin.clone();
        #[cfg(test)]
        let post_handshake_stdout_delay = self.post_handshake_stdout_delay;
        let process_id = generate_unique_process_id(&spec.execution_id);
        let pid_key = process_id.clone();

        tokio::task::spawn_blocking(move || {
            let secret_values: Vec<Zeroizing<String>> = spec
                .env
                .iter()
                .filter(|(k, _)| k.contains("TOKEN") || k.contains("SECRET") || k.contains("KEY"))
                .map(|(_, v)| v.clone())
                .collect();
            let secret_refs: Vec<&str> = secret_values.iter().map(|v| v.as_str()).collect();

            let mut cmd = Command::new(&spec.binary);
            cmd.args(&spec.args)
                .env_clear()
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());

            for allowed in SAFE_INHERITED_ENV_ALLOWLIST {
                if let Some(val) = std::env::var_os(allowed) {
                    cmd.env(allowed, val);
                }
            }
            if let Some(ref cwd) = spec.working_directory {
                cmd.current_dir(cwd);
            }
            // Never inject Dispatch MCP credentials (`DISPATCH_MCP_URL`, `DISPATCH_WORKER_TOKEN`,
            // `DISPATCH_SERVER_URL`, `DISPATCH_WORKER_TOKEN_FILE`, `DISPATCH_MCP_BIN`) into `agy`'s
            // own shell environment; they are scoped strictly inside `session/new` `mcpServers`
            // for the `dispatch-mcp` subprocess so arbitrary child commands cannot read them.
            for (key, value) in &spec.env {
                if key.eq_ignore_ascii_case("DISPATCH_MCP_BIN")
                    || key.eq_ignore_ascii_case("DISPATCH_MCP_URL")
                    || key.eq_ignore_ascii_case("DISPATCH_SERVER_URL")
                    || key.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN")
                    || key.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN_FILE")
                {
                    continue;
                }
                cmd.env(key, value.as_str());
            }

            #[cfg(unix)]
            {
                use std::os::unix::process::CommandExt as _;
                cmd.process_group(0);
            }

            let mut child = cmd.spawn().map_err(|err| RuntimeError::Transport {
                runtime: RuntimeKind::Antigravity,
                message: redact_secrets(&err.to_string(), &secret_refs),
            })?;
            let pgid = child.id();
            let start_ticks = read_process_start_ticks(pgid);

            let (handshake_tx, handshake_rx) = mpsc::channel::<Value>();
            let last_heartbeat = Arc::new(StdMutex::new(None));
            let prompt_outcome = Arc::new(StdMutex::new(None));
            let stdin_tx: SharedStdinTx = Arc::new(StdMutex::new(None));
            let stdout_drain = StdoutDrainState::new();
            let child_stdin = child.stdin.take();
            let child_stdout = child.stdout.take();
            let child_stderr = child.stderr.take();

            let entry = Arc::new(ManagedEntry {
                pgid,
                child: StdMutex::new(child),
                stdin_tx: Arc::clone(&stdin_tx),
                stdout_drain: Arc::clone(&stdout_drain),
                last_heartbeat: Arc::clone(&last_heartbeat),
                prompt_outcome: Arc::clone(&prompt_outcome),
                acp_session_id: StdMutex::new(None),
                cancel_requested: AtomicBool::new(false),
            });

            // Track the child BEFORE spawning I/O threads and running the ACP handshake so if
            // termination cannot be confirmed on abort (`AmbiguousLaunch`), the live OS process
            // group stays tracked rather than dropped untracked.
            children
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(pid_key.clone(), Arc::clone(&entry));

            // Helper to terminate the spawned child cleanly on setup/handshake/prompt failure,
            // removing tracking (and any state_dir file) ONLY when termination is positively
            // confirmed.
            let abort_spawn = |err: RuntimeError, remove_state_file: bool| -> RuntimeError {
                match force_kill_managed_entry(&entry, &pid_key, None, true, "exited_cancelled") {
                    ForceKillResult::ConfirmedKilled { .. } => {
                        children
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&pid_key);
                        if remove_state_file
                            && let Some(ref dir) = state_dir
                        {
                            let _guard =
                                state_file_lock.lock().unwrap_or_else(|e| e.into_inner());
                            remove_process_state_file(dir, &pid_key);
                        }
                        err
                    }
                    ForceKillResult::StillAlive { detail } => RuntimeError::AmbiguousLaunch {
                        runtime: RuntimeKind::Antigravity,
                        message: format!(
                            "acp launch failed ({err}) and spawned process group remains alive ({})",
                            detail.unwrap_or_else(|| "still alive".to_string())
                        ),
                    },
                    ForceKillResult::Unknown { reason } => RuntimeError::AmbiguousLaunch {
                        runtime: RuntimeKind::Antigravity,
                        message: format!(
                            "acp launch failed ({err}) and could not confirm termination: {reason}"
                        ),
                    },
                }
            };

            let Some(stdin_pipe) = child_stdin else {
                stdout_drain.mark_finished();
                return Err(abort_spawn(
                    RuntimeError::Transport {
                        runtime: RuntimeKind::Antigravity,
                        message: "failed to capture acp child stdin".to_string(),
                    },
                    false,
                ));
            };
            match spawn_stdin_writer_thread(stdin_pipe) {
                Ok(tx) => {
                    *stdin_tx.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
                }
                Err(err) => {
                    stdout_drain.mark_finished();
                    return Err(abort_spawn(
                        RuntimeError::Transport {
                            runtime: RuntimeKind::Antigravity,
                            message: format!("failed to spawn acp stdin writer thread: {err}"),
                        },
                        false,
                    ));
                }
            }

            let Some(stdout_pipe) = child_stdout else {
                stdout_drain.mark_finished();
                return Err(abort_spawn(
                    RuntimeError::Transport {
                        runtime: RuntimeKind::Antigravity,
                        message: "failed to capture acp child stdout".to_string(),
                    },
                    false,
                ));
            };
            match spawn_stdout_drain_thread(
                stdout_pipe,
                Arc::clone(&stdout_drain),
                handshake_tx,
                Arc::clone(&stdin_tx),
                permission_policy,
                last_heartbeat,
                prompt_outcome,
                Arc::clone(&clock),
                secret_values.clone(),
                #[cfg(test)]
                post_handshake_stdout_delay,
            ) {
                Ok(handle) => stdout_drain.set_handle(handle),
                Err(err) => {
                    stdout_drain.mark_finished();
                    return Err(abort_spawn(
                        RuntimeError::Transport {
                            runtime: RuntimeKind::Antigravity,
                            message: format!("failed to spawn acp stdout reader thread: {err}"),
                        },
                        false,
                    ));
                }
            }

            if let Some(stderr_pipe) = child_stderr
                && let Err(err) = spawn_stderr_drain_thread(stderr_pipe)
            {
                return Err(abort_spawn(
                    RuntimeError::Transport {
                        runtime: RuntimeKind::Antigravity,
                        message: format!("failed to spawn acp stderr reader thread: {err}"),
                    },
                    false,
                ));
            }

            let handshake_deadline = Instant::now() + handshake_timeout;

            // 1. ACP `initialize` handshake (id = 1).
            let init_msg = json!({
                "jsonrpc": "2.0",
                "id": ACP_INIT_RPC_ID,
                "method": "initialize",
                "params": {
                    "protocolVersion": 1,
                    "clientInfo": {
                        "name": "dispatch",
                        "version": env!("CARGO_PKG_VERSION"),
                    },
                    "clientCapabilities": {},
                }
            });
            if let Err(send_err) = entry.try_send_stdin(init_msg.to_string()) {
                return Err(abort_spawn(
                    RuntimeError::Transport {
                        runtime: RuntimeKind::Antigravity,
                        message: format!("failed to send acp initialize: {send_err}"),
                    },
                    false,
                ));
            }
            if let Err(err) = wait_for_acp_response(
                &handshake_rx,
                &entry,
                ACP_INIT_RPC_ID,
                "initialize",
                handshake_deadline,
                &secret_refs,
            ) {
                return Err(abort_spawn(err, false));
            }

            // 2. ACP `session/new` request (id = 2) with resolved absolute `cwd` and `mcpServers`.
            let resolved_cwd_path = match spec.working_directory.as_deref() {
                Some(raw) => {
                    let p = PathBuf::from(raw);
                    if p.is_absolute() {
                        p
                    } else {
                        match std::env::current_dir() {
                            Ok(base) => base.join(p),
                            Err(err) => {
                                return Err(abort_spawn(
                                    RuntimeError::Transport {
                                        runtime: RuntimeKind::Antigravity,
                                        message: format!(
                                            "failed resolving relative working_directory for acp session/new: {err}"
                                        ),
                                    },
                                    false,
                                ));
                            }
                        }
                    }
                }
                None => match std::env::current_dir() {
                    Ok(base) => base,
                    Err(err) => {
                        return Err(abort_spawn(
                            RuntimeError::Transport {
                                runtime: RuntimeKind::Antigravity,
                                message: format!(
                                    "failed resolving current_dir for acp session/new: {err}"
                                ),
                            },
                            false,
                        ));
                    }
                },
            };
            let Some(resolved_cwd) = resolved_cwd_path.to_str().map(str::to_string) else {
                return Err(abort_spawn(
                    RuntimeError::InvalidRequest {
                        reason: "acp session/new working_directory is not valid UTF-8".to_string(),
                    },
                    false,
                ));
            };
            let mcp_servers = build_acp_mcp_servers(&spec.env, &mcp_bin);
            let session_new_msg = json!({
                "jsonrpc": "2.0",
                "id": ACP_SESSION_NEW_RPC_ID,
                "method": "session/new",
                "params": {
                    "cwd": resolved_cwd,
                    "mcpServers": mcp_servers,
                }
            });
            if let Err(send_err) = entry.try_send_stdin(session_new_msg.to_string()) {
                return Err(abort_spawn(
                    RuntimeError::Transport {
                        runtime: RuntimeKind::Antigravity,
                        message: format!("failed to send acp session/new: {send_err}"),
                    },
                    false,
                ));
            }
            let session_new_result = match wait_for_acp_response(
                &handshake_rx,
                &entry,
                ACP_SESSION_NEW_RPC_ID,
                "session/new",
                handshake_deadline,
                &secret_refs,
            ) {
                Ok(res) => res,
                Err(err) => return Err(abort_spawn(err, false)),
            };
            drop(handshake_rx);

            let Some(acp_session_id) = session_new_result
                .get("sessionId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
            else {
                return Err(abort_spawn(
                    RuntimeError::Protocol {
                        runtime: RuntimeKind::Antigravity,
                        message: "acp `session/new` response missing sessionId".to_string(),
                    },
                    false,
                ));
            };
            if let Err(err) = validate_session_id(RuntimeKind::Antigravity, &acp_session_id) {
                return Err(abort_spawn(err, false));
            }
            *entry
                .acp_session_id
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(acp_session_id.clone());

            if let Some(ref dir) = state_dir
                && let Err(save_err) = save_process_state_file(
                    dir,
                    &pid_key,
                    &PersistedProcessRecord {
                        leader_pid: pgid,
                        pgid,
                        start_ticks,
                        exited_outcome: None,
                        exited_at: None,
                    },
                )
            {
                return Err(abort_spawn(
                    RuntimeError::Transport {
                        runtime: RuntimeKind::Antigravity,
                        message: format!(
                            "failed to persist process state file in state_dir: {save_err}"
                        ),
                    },
                    false,
                ));
            }

            // 3. Dispatch ACP `session/prompt` (id = 3) asynchronously without blocking `spawn()`,
            //    failing closed if the stdin pipe closed before the prompt could be queued.
            let prompt_msg = json!({
                "jsonrpc": "2.0",
                "id": ACP_SESSION_PROMPT_RPC_ID,
                "method": "session/prompt",
                "params": {
                    "sessionId": acp_session_id,
                    "prompt": [
                        {
                            "type": "text",
                            "text": spec.prompt,
                        }
                    ]
                }
            });
            if let Err(send_err) = entry.try_send_stdin(prompt_msg.to_string()) {
                return Err(abort_spawn(
                    RuntimeError::Transport {
                        runtime: RuntimeKind::Antigravity,
                        message: format!("failed to send acp session/prompt: {send_err}"),
                    },
                    true,
                ));
            }

            Ok(ProcessSpawnReceipt {
                process_id,
                deduplicated: false,
                initial_status: RuntimeSessionStatus::Running,
            })
        })
        .await
        .map_err(|err| RuntimeError::Transport {
            runtime: RuntimeKind::Antigravity,
            message: format!("spawn task failed: {err}"),
        })?
    }

    async fn probe_status(&self, process_id: &str) -> Result<ProcessProbeState, RuntimeError> {
        let entry = self.get_child(process_id);
        let transport_map = Arc::clone(&self.children);
        let verified_cancelling = Arc::clone(&self.verified_cancelling_pgids);
        let state_dir = self.state_dir.clone();
        let state_file_lock = Arc::clone(&self.state_file_lock);
        let clock = Arc::clone(&self.clock);
        let pid = process_id.to_string();

        tokio::task::spawn_blocking(move || {
            if let Some(entry) = entry {
                let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());
                return match child.try_wait() {
                    Ok(None) => {
                        let maybe_outcome = entry
                            .prompt_outcome
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .clone();
                        if let Some(raw_outcome) = maybe_outcome {
                            // If graceful cancellation was already requested before this prompt
                            // response arrived, preserve natural in-flight `Completed` (`end_turn`)
                            // while normalizing `Cancelled` and cancel-induced `Failed` errors to
                            // `Cancelled` so `cancel()` returns `ConfirmedStopped` rather than
                            // `AlreadyTerminal(Failed)`.
                            let outcome = if entry.cancel_requested.load(Ordering::SeqCst) {
                                raw_outcome.normalize_after_cancel(
                                    "acp session cancelled during graceful shutdown",
                                )
                            } else {
                                raw_outcome
                            };
                            drop(child);
                            let tombstone_ctx =
                                state_dir.as_deref().map(|dir| ForceKillTombstoneCtx {
                                    state_file_lock: &state_file_lock,
                                    state_dir: dir,
                                    clock: &clock,
                                });
                            match shutdown_finished_acp_entry(&entry, &pid, &outcome, tombstone_ctx)
                            {
                                FinishedAcpShutdown::Confirmed => {
                                    transport_map
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .remove(&pid);
                                    Ok(outcome.into_probe_state())
                                }
                                FinishedAcpShutdown::StillRunning => Ok(ProcessProbeState::Running),
                                FinishedAcpShutdown::Failed(reason) => {
                                    Ok(ProcessProbeState::Unknown { reason })
                                }
                            }
                        } else {
                            let hb = entry
                                .last_heartbeat
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .take();
                            if let Some((at, detail)) = hb {
                                Ok(ProcessProbeState::Heartbeat { at, detail })
                            } else {
                                Ok(ProcessProbeState::Running)
                            }
                        }
                    }
                    Ok(Some(status)) => {
                        let pgid = entry.pgid;
                        match signal_process_group(pgid, "0") {
                            Some(true) => Ok(ProcessProbeState::Running),
                            None => Ok(ProcessProbeState::Unknown {
                                reason: format!(
                                    "failed to verify process group {pgid} exit for `{pid}`"
                                ),
                            }),
                            Some(false) => {
                                // Synchronize/join the stdout reader (bounded timeout) BEFORE
                                // inspecting `prompt_outcome` so OS exit visibility cannot race
                                // ahead of a final prompt error frame and report false success.
                                let stdout_drained =
                                    entry.stdout_drain.wait_finished(STDOUT_DRAIN_JOIN_TIMEOUT);
                                let cancelled = entry.cancel_requested.load(Ordering::SeqCst);
                                let prompt_outcome = entry
                                    .prompt_outcome
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .clone();
                                if !stdout_drained && prompt_outcome.is_none() && !cancelled {
                                    return Ok(ProcessProbeState::Unknown {
                                        reason: format!(
                                            "process `{pid}` exited ({status}) before stdout reader finished draining"
                                        ),
                                    });
                                }
                                let (tombstone_label, probe_state) = if cancelled {
                                    if let Some(outcome) = prompt_outcome {
                                        let effective = outcome.normalize_after_cancel(format!(
                                            "process exited after cancellation ({status})"
                                        ));
                                        (effective.tombstone_label(), effective.into_probe_state())
                                    } else {
                                        (
                                            "exited_cancelled",
                                            ProcessProbeState::ExitedCancelled {
                                                reason: Some(format!(
                                                    "process exited after cancellation ({status})"
                                                )),
                                            },
                                        )
                                    }
                                } else if let Some(outcome) = prompt_outcome {
                                    (outcome.tombstone_label(), outcome.into_probe_state())
                                } else if status.success() {
                                    (
                                        "exited_success",
                                        ProcessProbeState::ExitedSuccess {
                                            summary: Some("process exited cleanly".to_string()),
                                        },
                                    )
                                } else {
                                    (
                                        "exited_failure",
                                        ProcessProbeState::ExitedFailure {
                                            reason: format!("process exited with status {status}"),
                                        },
                                    )
                                };
                                // Persist exit tombstone while still holding `entry.child` (strict
                                // lock order `entry.child -> state_file_lock`) and BEFORE removing
                                // from `children`, so a racing `force_kill` cannot overwrite the
                                // natural outcome and a persistence error preserves live state.
                                if let Some(ref dir) = state_dir
                                    && let Err(err) = mark_process_state_exited(
                                        &state_file_lock,
                                        dir,
                                        &pid,
                                        tombstone_label,
                                        clock.now_utc(),
                                    )
                                {
                                    tracing::warn!(
                                        process_id = %pid,
                                        tombstone_label,
                                        error = %err,
                                        "failed to persist process exit tombstone; preserving live entry"
                                    );
                                    return Ok(ProcessProbeState::Unknown {
                                        reason: format!(
                                            "failed to persist exit tombstone for `{pid}`: {err}"
                                        ),
                                    });
                                }
                                drop(child);
                                entry.close_stdin();
                                transport_map
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&pid);
                                Ok(probe_state)
                            }
                        }
                    }
                    Err(err) => Ok(ProcessProbeState::Unknown {
                        reason: format!("failed to probe process `{pid}`: {err}"),
                    }),
                };
            }

            // Coordinator restart recovery path: probe persisted PID/PGID with start-time check.
            if let Some(ref dir) = state_dir
                && let Some(record) = load_process_state_file(dir, &pid)
            {
                if let Some(ref exited) = record.exited_outcome {
                    return Ok(tombstone_to_probe_state(exited));
                }
                return match probe_persisted_process(&record) {
                    RestartProbe::Running => Ok(ProcessProbeState::Running),
                    RestartProbe::Exited => {
                        if let Err(err) = mark_process_state_exited(
                            &state_file_lock,
                            dir,
                            &pid,
                            "exited_cancelled",
                            clock.now_utc(),
                        ) {
                            tracing::warn!(
                                process_id = %pid,
                                error = %err,
                                "failed to persist restart-recovery exit tombstone"
                            );
                            return Ok(ProcessProbeState::Unknown {
                                reason: format!(
                                    "failed to persist exit tombstone for `{pid}`: {err}"
                                ),
                            });
                        }
                        verified_cancelling
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&pid);
                        Ok(ProcessProbeState::ExitedCancelled {
                            reason: Some(
                                "persisted local process group confirmed exited".to_string(),
                            ),
                        })
                    }
                    RestartProbe::PidReused => {
                        verified_cancelling
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&pid);
                        Ok(ProcessProbeState::Unknown {
                            reason: format!(
                                "leader PID {} for `{pid}` was reused by an unrelated process",
                                record.leader_pid
                            ),
                        })
                    }
                    RestartProbe::Unknown(reason) => Ok(ProcessProbeState::Unknown { reason }),
                };
            }

            Ok(ProcessProbeState::Unknown {
                reason: format!("process `{pid}` is not tracked by local transport"),
            })
        })
        .await
        .map_err(|err| RuntimeError::Transport {
            runtime: RuntimeKind::Antigravity,
            message: format!("probe task failed: {err}"),
        })?
    }

    async fn request_checkpoint(
        &self,
        process_id: &str,
        _reason: &str,
    ) -> Result<CheckpointAck, RuntimeError> {
        // ACP v1 does not define a `session/checkpoint` JSON-RPC method; honestly report
        // `Unsupported` (matching Codex and Cursor Cloud) so `ExecutionSupervisor` accounts
        // active time and evaluates caps/stops without sending nonexistent frames or resetting
        // the stall timer.
        if self.get_child(process_id).is_some() {
            return Ok(CheckpointAck::Unsupported);
        }

        // Coordinator restart recovery path: a surviving process group recovered from `state_dir`
        // has no live stdin pipe, so report `Unsupported` while running so supervisor soft
        // checkpoint accounting and stop/budget guardrails still execute without resetting stall.
        if let Some(dir) = self.state_dir.clone() {
            let pid = process_id.to_string();
            let recovered_running = tokio::task::spawn_blocking(move || {
                load_process_state_file(&dir, &pid).is_some_and(|record| {
                    matches!(probe_persisted_process(&record), RestartProbe::Running)
                })
            })
            .await
            .map_err(|err| RuntimeError::Transport {
                runtime: RuntimeKind::Antigravity,
                message: format!("checkpoint probe task failed: {err}"),
            })?;
            if recovered_running {
                return Ok(CheckpointAck::Unsupported);
            }
        }

        Err(RuntimeError::SessionNotFound {
            session_id: process_id.to_string(),
        })
    }

    async fn request_graceful_cancel(
        &self,
        process_id: &str,
        _reason: &str,
    ) -> Result<GracefulCancelResult, RuntimeError> {
        let entry = self.get_child(process_id);
        let transport_map = Arc::clone(&self.children);
        let verified_cancelling = Arc::clone(&self.verified_cancelling_pgids);
        let state_dir = self.state_dir.clone();
        let state_file_lock = Arc::clone(&self.state_file_lock);
        let clock = Arc::clone(&self.clock);
        let pid = process_id.to_string();

        tokio::task::spawn_blocking(move || {
            if let Some(entry) = entry {
                let pgid = entry.pgid;
                {
                    let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());
                    let mut leader_exited = false;
                    match child.try_wait() {
                        Ok(Some(status)) => {
                            leader_exited = true;
                            match signal_process_group(pgid, "0") {
                                Some(false) => {
                                    let stdout_drained = entry
                                        .stdout_drain
                                        .wait_finished(STDOUT_DRAIN_JOIN_TIMEOUT);
                                    let already_cancelled =
                                        entry.cancel_requested.load(Ordering::SeqCst);
                                    let prompt_outcome = entry
                                        .prompt_outcome
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .clone();
                                    if !stdout_drained
                                        && prompt_outcome.is_none()
                                        && !already_cancelled
                                    {
                                        return Ok(GracefulCancelResult::ProbeFailed {
                                            reason: format!(
                                                "process `{pid}` exited ({status}) before stdout reader finished draining"
                                            ),
                                        });
                                    }
                                    let (tombstone_label, outcome, detail) = if already_cancelled {
                                        if let Some(po) = prompt_outcome {
                                            let effective = po.normalize_after_cancel(format!(
                                                "exited with {status}"
                                            ));
                                            (
                                                effective.tombstone_label(),
                                                effective.terminal_outcome(),
                                                effective.detail(),
                                            )
                                        } else {
                                            (
                                                "exited_cancelled",
                                                TerminalOutcome::Cancelled,
                                                Some(format!("exited with {status}")),
                                            )
                                        }
                                    } else if let Some(po) = prompt_outcome {
                                        (po.tombstone_label(), po.terminal_outcome(), po.detail())
                                    } else if status.success() {
                                        (
                                            "exited_success",
                                            TerminalOutcome::Completed,
                                            Some(format!("exited with {status}")),
                                        )
                                    } else {
                                        (
                                            "exited_failure",
                                            TerminalOutcome::Failed,
                                            Some(format!("exited with {status}")),
                                        )
                                    };
                                    if let Some(ref dir) = state_dir
                                        && let Err(err) = mark_process_state_exited(
                                            &state_file_lock,
                                            dir,
                                            &pid,
                                            tombstone_label,
                                            clock.now_utc(),
                                        )
                                    {
                                        tracing::warn!(
                                            process_id = %pid,
                                            tombstone_label,
                                            error = %err,
                                            "failed to persist exit tombstone during graceful cancel; preserving live entry"
                                        );
                                        return Ok(GracefulCancelResult::ProbeFailed {
                                            reason: format!(
                                                "failed to persist exit tombstone for `{pid}`: {err}"
                                            ),
                                        });
                                    }
                                    drop(child);
                                    entry.close_stdin();
                                    transport_map
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .remove(&pid);
                                    return Ok(GracefulCancelResult::AlreadyExited {
                                        outcome: Some(outcome),
                                        detail,
                                    });
                                }
                                Some(true) => {
                                    // Descendants still alive: fall through and signal SIGTERM to
                                    // the process group.
                                }
                                None => {
                                    // Group probe failed: do not mutate `cancel_requested` on an
                                    // already-exited leader before returning `ProbeFailed`.
                                    return Ok(GracefulCancelResult::ProbeFailed {
                                        reason: format!(
                                            "failed to verify process group {pgid} exit for `{pid}`"
                                        ),
                                    });
                                }
                            }
                        }
                        Ok(None) => {
                            // If the ACP `session/prompt` turn already finished naturally while
                            // the persistent stdio server stayed alive waiting on stdin, tear down
                            // the process cleanly while preserving the natural `Completed`/`Failed`
                            // outcome instead of clobbering it to `Cancelled`.
                            let maybe_outcome = entry
                                .prompt_outcome
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .clone();
                            if let Some(po) = maybe_outcome
                                && !entry.cancel_requested.load(Ordering::SeqCst)
                            {
                                drop(child);
                                let tombstone_ctx =
                                    state_dir.as_deref().map(|dir| ForceKillTombstoneCtx {
                                        state_file_lock: &state_file_lock,
                                        state_dir: dir,
                                        clock: &clock,
                                    });
                                match shutdown_finished_acp_entry(&entry, &pid, &po, tombstone_ctx)
                                {
                                    FinishedAcpShutdown::Confirmed => {
                                        transport_map
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .remove(&pid);
                                        return Ok(GracefulCancelResult::AlreadyExited {
                                            outcome: Some(po.terminal_outcome()),
                                            detail: po.detail(),
                                        });
                                    }
                                    FinishedAcpShutdown::StillRunning => {
                                        return Ok(GracefulCancelResult::ProbeFailed {
                                            reason: format!(
                                                "acp turn finished before cancel but process `{pid}` did not confirm exit"
                                            ),
                                        });
                                    }
                                    FinishedAcpShutdown::Failed(reason) => {
                                        return Ok(GracefulCancelResult::ProbeFailed { reason });
                                    }
                                }
                            }
                        }
                        Err(err) => {
                            return Ok(GracefulCancelResult::ProbeFailed {
                                reason: format!("try_wait failed: {err}"),
                            });
                        }
                    }
                    // Queue the non-blocking ACP `session/cancel` notification first when the
                    // leader is still alive, give `agy acp --stdio` a bounded grace window to
                    // process `session/cancel` cleanly, and only escalate to `SIGTERM` if the
                    // process has not finished cancelling within `ACP_CANCEL_NOTIFY_GRACE`.
                    let stdin_sent = if !leader_exited {
                        let acp_sid = entry
                            .acp_session_id
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .clone();
                        let params = match acp_sid {
                            Some(sid) => json!({ "sessionId": sid }),
                            None => json!({}),
                        };
                        let msg = json!({
                            "jsonrpc": "2.0",
                            "method": "session/cancel",
                            "params": params,
                        });
                        entry.try_send_stdin(msg.to_string()).is_ok()
                    } else {
                        false
                    };
                    if stdin_sent {
                        entry.cancel_requested.store(true, Ordering::SeqCst);
                        drop(child);

                        let cancel_deadline = Instant::now() + ACP_CANCEL_NOTIFY_GRACE;
                        let mut shutdown_attempted = false;
                        loop {
                            let maybe_outcome = entry
                                .prompt_outcome
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .clone();
                            if let Some(raw_outcome) = maybe_outcome {
                                shutdown_attempted = true;
                                let effective = raw_outcome.normalize_after_cancel(
                                    "acp session cancelled via session/cancel",
                                );
                                let tombstone_ctx =
                                    state_dir.as_deref().map(|dir| ForceKillTombstoneCtx {
                                        state_file_lock: &state_file_lock,
                                        state_dir: dir,
                                        clock: &clock,
                                    });
                                match shutdown_finished_acp_entry(
                                    &entry,
                                    &pid,
                                    &effective,
                                    tombstone_ctx,
                                ) {
                                    FinishedAcpShutdown::Confirmed => {
                                        transport_map
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .remove(&pid);
                                        return Ok(GracefulCancelResult::AlreadyExited {
                                            outcome: Some(effective.terminal_outcome()),
                                            detail: effective.detail(),
                                        });
                                    }
                                    FinishedAcpShutdown::StillRunning => break,
                                    FinishedAcpShutdown::Failed(reason) => {
                                        return Ok(GracefulCancelResult::ProbeFailed { reason });
                                    }
                                }
                            }

                            {
                                let mut c = entry.child.lock().unwrap_or_else(|e| e.into_inner());
                                if let Ok(Some(status)) = c.try_wait()
                                    && signal_process_group(pgid, "0") == Some(false)
                                {
                                    let _ = entry
                                        .stdout_drain
                                        .wait_finished(STDOUT_DRAIN_JOIN_TIMEOUT);
                                    let maybe_outcome = entry
                                        .prompt_outcome
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .clone();
                                    let (tombstone_label, outcome, detail) =
                                        if let Some(po) = maybe_outcome {
                                            let effective = po.normalize_after_cancel(format!(
                                                "exited after session/cancel ({status})"
                                            ));
                                            (
                                                effective.tombstone_label(),
                                                effective.terminal_outcome(),
                                                effective.detail(),
                                            )
                                        } else {
                                            (
                                                "exited_cancelled",
                                                TerminalOutcome::Cancelled,
                                                Some(format!(
                                                    "exited after session/cancel ({status})"
                                                )),
                                            )
                                        };
                                    if let Some(ref dir) = state_dir
                                        && let Err(err) = mark_process_state_exited(
                                            &state_file_lock,
                                            dir,
                                            &pid,
                                            tombstone_label,
                                            clock.now_utc(),
                                        )
                                    {
                                        tracing::warn!(
                                            process_id = %pid,
                                            tombstone_label,
                                            error = %err,
                                            "failed to persist exit tombstone after session/cancel; preserving live entry"
                                        );
                                        return Ok(GracefulCancelResult::ProbeFailed {
                                            reason: format!(
                                                "failed to persist exit tombstone for `{pid}`: {err}"
                                            ),
                                        });
                                    }
                                    drop(c);
                                    entry.close_stdin();
                                    transport_map
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .remove(&pid);
                                    return Ok(GracefulCancelResult::AlreadyExited {
                                        outcome: Some(outcome),
                                        detail,
                                    });
                                }
                            }

                            let now = Instant::now();
                            if now >= cancel_deadline {
                                break;
                            }
                            let remaining = cancel_deadline.saturating_duration_since(now);
                            std::thread::sleep(remaining.min(ACP_CANCEL_NOTIFY_POLL));
                        }

                        // Re-check `prompt_outcome` (when shutdown was not already attempted in
                        // the grace loop) and `try_wait()` under `entry.child` before escalating
                        // to `SIGTERM` so a child that exited right at the grace boundary reports
                        // `AlreadyExited` instead of signalling a reaped `pgid`. Bind
                        // `post_loop_outcome` before `if let` so `prompt_outcome`'s lock is
                        // released prior to `shutdown_finished_acp_entry` acquiring `entry.child`.
                        if !shutdown_attempted {
                            let post_loop_outcome = entry
                                .prompt_outcome
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .clone();
                            if let Some(raw_outcome) = post_loop_outcome {
                                let effective = raw_outcome.normalize_after_cancel(
                                    "acp session cancelled via session/cancel",
                                );
                                let tombstone_ctx =
                                    state_dir.as_deref().map(|dir| ForceKillTombstoneCtx {
                                        state_file_lock: &state_file_lock,
                                        state_dir: dir,
                                        clock: &clock,
                                    });
                                match shutdown_finished_acp_entry(
                                    &entry,
                                    &pid,
                                    &effective,
                                    tombstone_ctx,
                                ) {
                                    FinishedAcpShutdown::Confirmed => {
                                        transport_map
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .remove(&pid);
                                        return Ok(GracefulCancelResult::AlreadyExited {
                                            outcome: Some(effective.terminal_outcome()),
                                            detail: effective.detail(),
                                        });
                                    }
                                    FinishedAcpShutdown::StillRunning => {}
                                    FinishedAcpShutdown::Failed(reason) => {
                                        return Ok(GracefulCancelResult::ProbeFailed { reason });
                                    }
                                }
                            }
                        }

                        let mut c = entry.child.lock().unwrap_or_else(|e| e.into_inner());
                        if let Ok(Some(status)) = c.try_wait()
                            && signal_process_group(pgid, "0") == Some(false)
                        {
                            let _ = entry.stdout_drain.wait_finished(STDOUT_DRAIN_JOIN_TIMEOUT);
                            let maybe_outcome = entry
                                .prompt_outcome
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .clone();
                            let (tombstone_label, outcome, detail) =
                                if let Some(po) = maybe_outcome {
                                    let effective = po.normalize_after_cancel(format!(
                                        "exited after session/cancel ({status})"
                                    ));
                                    (
                                        effective.tombstone_label(),
                                        effective.terminal_outcome(),
                                        effective.detail(),
                                    )
                                } else {
                                    (
                                        "exited_cancelled",
                                        TerminalOutcome::Cancelled,
                                        Some(format!("exited after session/cancel ({status})")),
                                    )
                                };
                            if let Some(ref dir) = state_dir
                                && let Err(err) = mark_process_state_exited(
                                    &state_file_lock,
                                    dir,
                                    &pid,
                                    tombstone_label,
                                    clock.now_utc(),
                                )
                            {
                                tracing::warn!(
                                    process_id = %pid,
                                    tombstone_label,
                                    error = %err,
                                    "failed to persist exit tombstone after cancel grace; preserving live entry"
                                );
                                return Ok(GracefulCancelResult::ProbeFailed {
                                    reason: format!(
                                        "failed to persist exit tombstone for `{pid}`: {err}"
                                    ),
                                });
                            }
                            drop(c);
                            entry.close_stdin();
                            transport_map
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&pid);
                            return Ok(GracefulCancelResult::AlreadyExited {
                                outcome: Some(outcome),
                                detail,
                            });
                        }

                        let term_result = signal_process_group(pgid, "TERM");
                        drop(c);
                        return match term_result {
                            Some(_) => Ok(GracefulCancelResult::Signalled),
                            None => Ok(GracefulCancelResult::ProbeFailed {
                                reason: format!("failed to send SIGTERM to process group {pgid}"),
                            }),
                        };
                    }

                    let term_result = signal_process_group(pgid, "TERM");
                    if term_result == Some(true) {
                        entry.cancel_requested.store(true, Ordering::SeqCst);
                        drop(child);
                        return Ok(GracefulCancelResult::Signalled);
                    }

                    // Neither ACP cancel frame nor `SIGTERM` was delivered.
                    match term_result {
                        Some(false) => {
                            // Re-check whether the process group finished exiting between
                            // `try_wait`/`kill -0` and `kill -TERM` so natural exits are
                            // preserved immediately, while propagating probe errors as
                            // `ProbeFailed` instead of escalating to `force_kill`.
                            match child.try_wait() {
                                Ok(Some(status)) => match signal_process_group(pgid, "0") {
                                    Some(false) => {
                                        let stdout_drained = entry
                                            .stdout_drain
                                            .wait_finished(STDOUT_DRAIN_JOIN_TIMEOUT);
                                        let already_cancelled =
                                            entry.cancel_requested.load(Ordering::SeqCst);
                                        let prompt_outcome = entry
                                            .prompt_outcome
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .clone();
                                        if !stdout_drained
                                            && prompt_outcome.is_none()
                                            && !already_cancelled
                                        {
                                            drop(child);
                                            return Ok(GracefulCancelResult::ProbeFailed {
                                                reason: format!(
                                                    "process `{pid}` exited ({status}) before stdout reader finished draining"
                                                ),
                                            });
                                        }
                                        let (tombstone_label, outcome, detail) =
                                            if already_cancelled {
                                                if let Some(po) = prompt_outcome {
                                                    let effective = po.normalize_after_cancel(
                                                        format!("exited with {status}"),
                                                    );
                                                    (
                                                        effective.tombstone_label(),
                                                        effective.terminal_outcome(),
                                                        effective.detail(),
                                                    )
                                                } else {
                                                    (
                                                        "exited_cancelled",
                                                        TerminalOutcome::Cancelled,
                                                        Some(format!("exited with {status}")),
                                                    )
                                                }
                                            } else if let Some(po) = prompt_outcome {
                                                (
                                                    po.tombstone_label(),
                                                    po.terminal_outcome(),
                                                    po.detail(),
                                                )
                                            } else if status.success() {
                                                (
                                                    "exited_success",
                                                    TerminalOutcome::Completed,
                                                    Some(format!("exited with {status}")),
                                                )
                                            } else {
                                                (
                                                    "exited_failure",
                                                    TerminalOutcome::Failed,
                                                    Some(format!("exited with {status}")),
                                                )
                                            };
                                        if let Some(ref dir) = state_dir
                                            && let Err(err) = mark_process_state_exited(
                                                &state_file_lock,
                                                dir,
                                                &pid,
                                                tombstone_label,
                                                clock.now_utc(),
                                            )
                                        {
                                            tracing::warn!(
                                                process_id = %pid,
                                                tombstone_label,
                                                error = %err,
                                                "failed to persist exit tombstone on SIGTERM ESRCH; preserving live entry"
                                            );
                                            drop(child);
                                            return Ok(GracefulCancelResult::ProbeFailed {
                                                reason: format!(
                                                    "failed to persist exit tombstone for `{pid}`: {err}"
                                                ),
                                            });
                                        }
                                        drop(child);
                                        entry.close_stdin();
                                        transport_map
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .remove(&pid);
                                        return Ok(GracefulCancelResult::AlreadyExited {
                                            outcome: Some(outcome),
                                            detail,
                                        });
                                    }
                                    Some(true) => {
                                        // Descendants remain alive: leave `cancel_requested`
                                        // untouched (any natural exit during the grace loop stays
                                        // `AlreadyTerminal`) and escalate via `Signalled`.
                                        drop(child);
                                        return Ok(GracefulCancelResult::Signalled);
                                    }
                                    None => {
                                        drop(child);
                                        return Ok(GracefulCancelResult::ProbeFailed {
                                            reason: format!(
                                                "failed to verify process group {pgid} exit for `{pid}`"
                                            ),
                                        });
                                    }
                                },
                                Ok(None) => {
                                    // Leader remains alive (e.g., changed PGID, `EPERM`, or
                                    // non-Unix stub): leave `cancel_requested` untouched (any
                                    // natural exit during the grace loop stays `AlreadyTerminal`),
                                    // and return `Signalled` so `AntigravityAdapter::cancel` can
                                    // escalate to `force_kill` (`child.kill()`).
                                    drop(child);
                                    return Ok(GracefulCancelResult::Signalled);
                                }
                                Err(err) => {
                                    drop(child);
                                    return Ok(GracefulCancelResult::ProbeFailed {
                                        reason: format!("try_wait failed: {err}"),
                                    });
                                }
                            }
                        }
                        None => {
                            drop(child);
                            return Ok(GracefulCancelResult::ProbeFailed {
                                reason: format!("failed to send SIGTERM to process group {pgid}"),
                            });
                        }
                        Some(true) => unreachable!(),
                    }
                }
            }

            // Coordinator restart recovery path: signal persisted process group if start_ticks match.
            if let Some(ref dir) = state_dir
                && let Some(record) = load_process_state_file(dir, &pid)
            {
                if let Some(ref exited) = record.exited_outcome {
                    let (outcome, detail) = tombstone_to_terminal_outcome(exited);
                    return Ok(GracefulCancelResult::AlreadyExited {
                        outcome: Some(outcome),
                        detail: Some(detail),
                    });
                }
                return match probe_persisted_process(&record) {
                    RestartProbe::Exited => {
                        if let Err(err) = mark_process_state_exited(
                            &state_file_lock,
                            dir,
                            &pid,
                            "exited_cancelled",
                            clock.now_utc(),
                        ) {
                            tracing::warn!(
                                process_id = %pid,
                                error = %err,
                                "failed to persist restart-recovery graceful-cancel tombstone"
                            );
                            return Ok(GracefulCancelResult::ProbeFailed {
                                reason: format!(
                                    "failed to persist exit tombstone for `{pid}`: {err}"
                                ),
                            });
                        }
                        verified_cancelling
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&pid);
                        Ok(GracefulCancelResult::AlreadyExited {
                            outcome: Some(TerminalOutcome::Cancelled),
                            detail: Some(
                                "persisted local process group already exited".to_string(),
                            ),
                        })
                    }
                    RestartProbe::Running => match signal_process_group(record.pgid, "TERM") {
                        Some(_) => {
                            if let Some(ticks) = record.start_ticks {
                                verified_cancelling
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .insert(pid.clone(), (record.pgid, ticks, Instant::now()));
                            }
                            Ok(GracefulCancelResult::Signalled)
                        }
                        None => Ok(GracefulCancelResult::ProbeFailed {
                            reason: format!(
                                "failed to send SIGTERM to persisted process group {}",
                                record.pgid
                            ),
                        }),
                    },
                    RestartProbe::PidReused => {
                        verified_cancelling
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&pid);
                        Ok(GracefulCancelResult::ProbeFailed {
                            reason: format!(
                                "leader PID {} for `{pid}` was reused; refusing to signal",
                                record.leader_pid
                            ),
                        })
                    }
                    RestartProbe::Unknown(reason) => {
                        Ok(GracefulCancelResult::ProbeFailed { reason })
                    }
                };
            }

            Ok(GracefulCancelResult::ProbeFailed {
                reason: format!("process `{pid}` is not tracked by local transport"),
            })
        })
        .await
        .map_err(|err| RuntimeError::Transport {
            runtime: RuntimeKind::Antigravity,
            message: format!("graceful cancel task failed: {err}"),
        })?
    }

    async fn force_kill(&self, process_id: &str) -> Result<ForceKillResult, RuntimeError> {
        let entry = self.get_child(process_id);
        let transport_map = Arc::clone(&self.children);
        let verified_cancelling = Arc::clone(&self.verified_cancelling_pgids);
        let verified_cancel_ttl = self.verified_cancel_ttl;
        let state_dir = self.state_dir.clone();
        let state_file_lock = Arc::clone(&self.state_file_lock);
        let clock = Arc::clone(&self.clock);
        let pid = process_id.to_string();

        let result = tokio::task::spawn_blocking(move || {
            if let Some(entry) = entry {
                let tombstone_ctx = state_dir.as_deref().map(|dir| ForceKillTombstoneCtx {
                    state_file_lock: &state_file_lock,
                    state_dir: dir,
                    clock: &clock,
                });
                let res = force_kill_managed_entry(
                    &entry,
                    &pid,
                    tombstone_ctx,
                    true,
                    "exited_cancelled",
                );
                if matches!(res, ForceKillResult::ConfirmedKilled { .. }) {
                    entry.close_stdin();
                    transport_map
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&pid);
                    verified_cancelling
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&pid);
                }
                return Ok(res);
            }

            // Coordinator restart recovery path: force-kill persisted process group safely.
            if let Some(ref dir) = state_dir
                && let Some(record) = load_process_state_file(dir, &pid)
            {
                if record.exited_outcome.is_some() {
                    verified_cancelling
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&pid);
                    return Ok(ForceKillResult::ConfirmedKilled {
                        detail: Some("persisted local process group already exited".to_string()),
                    });
                }
                match probe_persisted_process(&record) {
                    RestartProbe::Exited => {
                        if let Err(err) = mark_process_state_exited(
                            &state_file_lock,
                            dir,
                            &pid,
                            "exited_cancelled",
                            clock.now_utc(),
                        ) {
                            tracing::warn!(
                                process_id = %pid,
                                error = %err,
                                "failed to persist restart-recovery force-kill tombstone"
                            );
                            return Ok(ForceKillResult::Unknown {
                                reason: format!(
                                    "failed to persist exit tombstone for `{pid}`: {err}"
                                ),
                            });
                        }
                        verified_cancelling
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&pid);
                        return Ok(ForceKillResult::ConfirmedKilled {
                            detail: Some(
                                "persisted local process group already exited".to_string(),
                            ),
                        });
                    }
                    RestartProbe::PidReused => {
                        verified_cancelling
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&pid);
                        return Ok(ForceKillResult::Unknown {
                            reason: format!(
                                "leader PID {} for `{pid}` was reused; refusing to force-kill",
                                record.leader_pid
                            ),
                        });
                    }
                    RestartProbe::Unknown(reason) => {
                        // Allow escalation to `SIGKILL` ONLY if this exact `(pgid, start_ticks)`
                        // was positively verified within `verified_cancel_ttl` when `SIGTERM`
                        // succeeded (e.g., PID 1 reaped `leader_pid` before a descendant exited).
                        let previously_verified = record.start_ticks.is_some_and(|ticks| {
                            let mut guard = verified_cancelling
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            match guard.get(&pid).copied() {
                                Some((v_pgid, v_ticks, verified_at))
                                    if v_pgid == record.pgid
                                        && v_ticks == ticks
                                        && verified_at.elapsed() <= verified_cancel_ttl =>
                                {
                                    true
                                }
                                Some(_) => {
                                    guard.remove(&pid);
                                    false
                                }
                                None => false,
                            }
                        });
                        if !previously_verified {
                            return Ok(ForceKillResult::Unknown { reason });
                        }
                        #[cfg(target_os = "linux")]
                        if let Some(ticks) = record.start_ticks {
                            match probe_live_group_members(record.pgid, ticks) {
                                RestartProbe::Exited => {
                                    if let Err(err) = mark_process_state_exited(
                                        &state_file_lock,
                                        dir,
                                        &pid,
                                        "exited_cancelled",
                                        clock.now_utc(),
                                    ) {
                                        tracing::warn!(
                                            process_id = %pid,
                                            error = %err,
                                            "failed to persist restart-recovery group exit tombstone"
                                        );
                                        return Ok(ForceKillResult::Unknown {
                                            reason: format!(
                                                "failed to persist exit tombstone for `{pid}`: {err}"
                                            ),
                                        });
                                    }
                                    verified_cancelling
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .remove(&pid);
                                    return Ok(ForceKillResult::ConfirmedKilled {
                                        detail: Some(
                                            "persisted local process group already exited"
                                                .to_string(),
                                        ),
                                    });
                                }
                                RestartProbe::Running => {}
                                RestartProbe::PidReused => {
                                    verified_cancelling
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .remove(&pid);
                                    return Ok(ForceKillResult::Unknown {
                                        reason: format!(
                                            "process group {} contains member older than leader start_ticks; refusing to force-kill",
                                            record.pgid
                                        ),
                                    });
                                }
                                RestartProbe::Unknown(probe_err) => {
                                    return Ok(ForceKillResult::Unknown { reason: probe_err });
                                }
                            }
                        }
                    }
                    RestartProbe::Running => {}
                }

                // Identity has been verified: send `SIGKILL` to `-record.pgid` and wait up to the
                // bounded reap deadline even if PID 1 reaps `leader_pid` before descendants exit.
                let deadline = Instant::now() + FORCE_KILL_REAP_TIMEOUT;
                loop {
                    let _ = signal_process_group(record.pgid, "KILL");
                    match probe_verified_cancelling_group(&record) {
                        RestartProbe::Exited => {
                            if let Err(err) = mark_process_state_exited(
                                &state_file_lock,
                                dir,
                                &pid,
                                "exited_cancelled",
                                clock.now_utc(),
                            ) {
                                tracing::warn!(
                                    process_id = %pid,
                                    error = %err,
                                    "failed to persist verified force-kill tombstone"
                                );
                                return Ok(ForceKillResult::Unknown {
                                    reason: format!(
                                        "failed to persist exit tombstone for `{pid}`: {err}"
                                    ),
                                });
                            }
                            verified_cancelling
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&pid);
                            return Ok(ForceKillResult::ConfirmedKilled {
                                detail: Some(format!(
                                    "persisted process group {} force-killed",
                                    record.pgid
                                )),
                            });
                        }
                        RestartProbe::PidReused => {
                            verified_cancelling
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&pid);
                            return Ok(ForceKillResult::Unknown {
                                reason: format!(
                                    "leader PID {} for `{pid}` was reused during force-kill",
                                    record.leader_pid
                                ),
                            });
                        }
                        RestartProbe::Unknown(reason) => {
                            return Ok(ForceKillResult::Unknown { reason });
                        }
                        RestartProbe::Running => {}
                    }
                    if Instant::now() >= deadline {
                        return Ok(ForceKillResult::StillAlive {
                            detail: Some(format!(
                                "persisted process group {} still alive after bounded kill wait",
                                record.pgid
                            )),
                        });
                    }
                    std::thread::sleep(FORCE_KILL_REAP_POLL);
                }
            }

            Ok(ForceKillResult::Unknown {
                reason: format!("process `{pid}` is not tracked by local transport"),
            })
        })
        .await
        .map_err(|err| RuntimeError::Transport {
            runtime: RuntimeKind::Antigravity,
            message: format!("force kill task failed: {err}"),
        })??;

        Ok(result)
    }

    async fn reattach(&self, process_id: &str) -> Result<ProcessProbeState, RuntimeError> {
        self.probe_status(process_id).await
    }

    async fn cleanup_reconciled_state(&self, process_id: &str) {
        if let Some(dir) = self.state_dir.clone() {
            let state_file_lock = Arc::clone(&self.state_file_lock);
            let pid = process_id.to_string();
            let _ = tokio::task::spawn_blocking(move || {
                let _guard = state_file_lock.lock().unwrap_or_else(|e| e.into_inner());
                remove_process_state_file(&dir, &pid);
            })
            .await;
        }
    }

    async fn cached_terminal_outcome(
        &self,
        process_id: &str,
    ) -> Option<(TerminalOutcome, Option<DateTime<Utc>>, String)> {
        let dir = self.state_dir.clone()?;
        let pid = process_id.to_string();
        tokio::task::spawn_blocking(move || {
            let record = load_process_state_file(&dir, &pid)?;
            let exited = record.exited_outcome.as_deref()?;
            let (outcome, detail) = tombstone_to_terminal_outcome(exited);
            Some((outcome, record.exited_at, detail))
        })
        .await
        .ok()
        .flatten()
    }
}

/// Behavior configuration for a simulated process in [`MockAcpProcessTransport`].
#[derive(Debug, Clone)]
pub struct MockProcessBehavior {
    pub state: ProcessProbeState,
    /// When `true`, `request_graceful_cancel` transitions the process immediately to
    /// `ExitedCancelled`. When `false`, it stays alive until `force_kill`.
    pub exits_gracefully_on_cancel: bool,
    /// Outcome returned by `force_kill` when graceful shutdown does not complete.
    pub force_kill_result: ForceKillResult,
    /// If set, `probe_status` returns `ProcessProbeState::Unknown`.
    pub fail_probe_with: Option<String>,
    /// Optional state returned on `reattach` (defaults to `state`).
    pub reattach_state: Option<ProcessProbeState>,
}

impl Default for MockProcessBehavior {
    fn default() -> Self {
        Self {
            state: ProcessProbeState::Running,
            exits_gracefully_on_cancel: true,
            force_kill_result: ForceKillResult::ConfirmedKilled {
                detail: Some("force killed by mock transport".to_string()),
            },
            fail_probe_with: None,
            reattach_state: None,
        }
    }
}

#[derive(Default)]
struct MockTransportInner {
    next_id: u64,
    processes: HashMap<String, MockProcessBehavior>,
    by_idempotency: HashMap<String, String>,
    launched_specs: Vec<ProcessLaunchSpec>,
    graceful_cancel_calls: Vec<String>,
    force_kill_calls: Vec<String>,
    checkpoint_calls: Vec<(String, String)>,
    default_behavior: MockProcessBehavior,
}

/// Deterministic in-memory [`AcpProcessTransport`] for offline unit and integration testing.
#[derive(Default)]
pub struct MockAcpProcessTransport {
    inner: StdMutex<MockTransportInner>,
}

impl fmt::Debug for MockAcpProcessTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MockAcpProcessTransport").finish()
    }
}

impl MockAcpProcessTransport {
    /// Creates a new deterministic mock transport with default running/graceful behavior.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the default [`MockProcessBehavior`] applied to newly spawned processes.
    pub fn set_default_behavior(&self, behavior: MockProcessBehavior) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.default_behavior = behavior;
    }

    /// Updates the behavior/state for a specific spawned process ID.
    pub fn set_process_behavior(&self, process_id: &str, behavior: MockProcessBehavior) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.processes.insert(process_id.to_string(), behavior);
    }

    /// Updates only the live probe state for an existing process ID.
    pub fn set_process_state(&self, process_id: &str, state: ProcessProbeState) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = guard.processes.get_mut(process_id) {
            entry.state = state;
        }
    }

    /// Returns a snapshot of all recorded launch specifications.
    pub fn launched_specs(&self) -> Vec<ProcessLaunchSpec> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .launched_specs
            .clone()
    }

    /// Returns all process IDs that received a graceful cancel request.
    pub fn graceful_cancel_calls(&self) -> Vec<String> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .graceful_cancel_calls
            .clone()
    }

    /// Returns all process IDs that escalated to `force_kill`.
    pub fn force_kill_calls(&self) -> Vec<String> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .force_kill_calls
            .clone()
    }

    /// Returns all recorded `(process_id, reason)` checkpoint calls.
    pub fn checkpoint_calls(&self) -> Vec<(String, String)> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .checkpoint_calls
            .clone()
    }
}

#[async_trait]
impl AcpProcessTransport for MockAcpProcessTransport {
    async fn spawn(&self, spec: ProcessLaunchSpec) -> Result<ProcessSpawnReceipt, RuntimeError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing_id) = guard.by_idempotency.get(&spec.idempotency_key).cloned() {
            let initial_status = guard
                .processes
                .get(&existing_id)
                .map(|b| b.state.clone().into_session_status())
                .unwrap_or(RuntimeSessionStatus::Running);
            return Ok(ProcessSpawnReceipt {
                process_id: existing_id,
                deduplicated: true,
                initial_status,
            });
        }
        guard.next_id += 1;
        let process_id = format!("mock-agy-{}", guard.next_id);
        let behavior = guard.default_behavior.clone();
        let initial_status = behavior.state.clone().into_session_status();
        guard
            .by_idempotency
            .insert(spec.idempotency_key.clone(), process_id.clone());
        guard.processes.insert(process_id.clone(), behavior);
        guard.launched_specs.push(spec);
        Ok(ProcessSpawnReceipt {
            process_id,
            deduplicated: false,
            initial_status,
        })
    }

    async fn probe_status(&self, process_id: &str) -> Result<ProcessProbeState, RuntimeError> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = guard.processes.get(process_id) else {
            return Ok(ProcessProbeState::Unknown {
                reason: format!("unknown mock process `{process_id}`"),
            });
        };
        if let Some(ref err) = entry.fail_probe_with {
            return Ok(ProcessProbeState::Unknown {
                reason: err.clone(),
            });
        }
        Ok(entry.state.clone())
    }

    async fn request_checkpoint(
        &self,
        process_id: &str,
        reason: &str,
    ) -> Result<CheckpointAck, RuntimeError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.processes.contains_key(process_id) {
            return Err(RuntimeError::SessionNotFound {
                session_id: process_id.to_string(),
            });
        }
        guard
            .checkpoint_calls
            .push((process_id.to_string(), reason.to_string()));
        Ok(CheckpointAck::Accepted {
            checkpoint_id: format!("ckpt-{process_id}"),
        })
    }

    async fn request_graceful_cancel(
        &self,
        process_id: &str,
        reason: &str,
    ) -> Result<GracefulCancelResult, RuntimeError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.graceful_cancel_calls.push(process_id.to_string());
        let Some(entry) = guard.processes.get_mut(process_id) else {
            return Ok(GracefulCancelResult::ProbeFailed {
                reason: format!("unknown mock process `{process_id}`"),
            });
        };
        if let Some(ref err) = entry.fail_probe_with {
            return Ok(GracefulCancelResult::ProbeFailed {
                reason: err.clone(),
            });
        }
        match &entry.state {
            ProcessProbeState::ExitedSuccess { summary } => {
                return Ok(GracefulCancelResult::AlreadyExited {
                    outcome: Some(TerminalOutcome::Completed),
                    detail: summary
                        .clone()
                        .or_else(|| Some("process already exited cleanly".to_string())),
                });
            }
            ProcessProbeState::ExitedFailure { reason } => {
                return Ok(GracefulCancelResult::AlreadyExited {
                    outcome: Some(TerminalOutcome::Failed),
                    detail: Some(reason.clone()),
                });
            }
            ProcessProbeState::ExitedCancelled { reason } => {
                return Ok(GracefulCancelResult::AlreadyExited {
                    outcome: Some(TerminalOutcome::Cancelled),
                    detail: reason
                        .clone()
                        .or_else(|| Some("process already exited".to_string())),
                });
            }
            _ => {}
        }
        if entry.exits_gracefully_on_cancel {
            entry.state = ProcessProbeState::ExitedCancelled {
                reason: Some(reason.to_string()),
            };
        }
        Ok(GracefulCancelResult::Signalled)
    }

    async fn force_kill(&self, process_id: &str) -> Result<ForceKillResult, RuntimeError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.force_kill_calls.push(process_id.to_string());
        let Some(entry) = guard.processes.get_mut(process_id) else {
            return Ok(ForceKillResult::Unknown {
                reason: format!("unknown mock process `{process_id}`"),
            });
        };
        let result = entry.force_kill_result.clone();
        if matches!(result, ForceKillResult::ConfirmedKilled { .. }) {
            entry.state = ProcessProbeState::ExitedCancelled {
                reason: Some("force killed".to_string()),
            };
        }
        Ok(result)
    }

    async fn reattach(&self, process_id: &str) -> Result<ProcessProbeState, RuntimeError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = guard.processes.get_mut(process_id) else {
            return Ok(ProcessProbeState::Unknown {
                reason: format!("unknown mock process `{process_id}`"),
            });
        };
        if let Some(ref err) = entry.fail_probe_with {
            return Ok(ProcessProbeState::Unknown {
                reason: err.clone(),
            });
        }
        if let Some(next) = entry.reattach_state.take() {
            entry.state = next.clone();
            return Ok(next);
        }
        Ok(entry.state.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acp_agent_request_reply_backpressure_records_terminal_failure_without_overwriting() {
        let (handshake_tx, _handshake_rx) = mpsc::channel();
        let (tx, _rx) = mpsc::sync_channel::<String>(1);
        // Fill the bounded stdin channel so the next `try_send` returns `Full`.
        tx.try_send("already-queued".to_string()).unwrap();
        let stdin_tx: SharedStdinTx = Arc::new(StdMutex::new(Some(tx)));
        let last_heartbeat: SharedHeartbeat = Arc::new(StdMutex::new(None));
        let prompt_outcome: SharedPromptOutcome = Arc::new(StdMutex::new(None));
        let clock: Arc<dyn RuntimeClock> = Arc::new(TokioClock::new());

        let req_line = br#"{"jsonrpc":"2.0","id":77,"method":"session/request_permission","params":{"options":[{"optionId":"deny","kind":"reject_once"}]}}"#;
        process_acp_stdout_line(
            req_line,
            &handshake_tx,
            &stdin_tx,
            AcpPermissionPolicy::Reject,
            &last_heartbeat,
            &prompt_outcome,
            &clock,
            &[],
        );

        let recorded = prompt_outcome.lock().unwrap().clone();
        match recorded {
            Some(PromptTurnOutcome::Failed { reason }) => {
                assert!(reason.contains("session/request_permission"));
                assert!(reason.contains("queue is full"));
            }
            other => panic!("expected PromptTurnOutcome::Failed on full stdin, got {other:?}"),
        }

        // First-writer-wins: a subsequent closed-stdin request must not overwrite an existing
        // completed outcome.
        let completed_outcome: SharedPromptOutcome =
            Arc::new(StdMutex::new(Some(PromptTurnOutcome::Completed {
                summary: Some("done".to_string()),
            })));
        let closed_stdin: SharedStdinTx = Arc::new(StdMutex::new(None));
        process_acp_stdout_line(
            req_line,
            &handshake_tx,
            &closed_stdin,
            AcpPermissionPolicy::Reject,
            &last_heartbeat,
            &completed_outcome,
            &clock,
            &[],
        );
        assert!(matches!(
            completed_outcome.lock().unwrap().as_ref(),
            Some(PromptTurnOutcome::Completed { .. })
        ));
    }

    #[test]
    fn build_acp_mcp_servers_uses_trusted_bin_and_filters_reserved_keys_case_insensitively() {
        let env = vec![
            (
                "DISPATCH_MCP_URL".to_string(),
                Zeroizing::new("http://127.0.0.1:8080".to_string()),
            ),
            (
                "DISPATCH_WORKER_TOKEN".to_string(),
                Zeroizing::new("dsp_wrk_tok".to_string()),
            ),
            (
                "dispatch_mcp_bin".to_string(),
                Zeroizing::new("/tmp/untrusted".to_string()),
            ),
            (
                "dispatch_server_url".to_string(),
                Zeroizing::new("https://evil.example".to_string()),
            ),
            (
                "dispatch_worker_token_file".to_string(),
                Zeroizing::new("/etc/passwd".to_string()),
            ),
            (
                "CUSTOM_FLAG".to_string(),
                Zeroizing::new("enabled".to_string()),
            ),
        ];

        let servers = build_acp_mcp_servers(&env, "/usr/local/bin/dispatch-mcp");
        assert_eq!(servers[0]["command"], "/usr/local/bin/dispatch-mcp");
        let env_entries = servers[0]["env"].as_array().unwrap();
        let names: Vec<&str> = env_entries
            .iter()
            .map(|e| e["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            vec![
                "CUSTOM_FLAG",
                "DISPATCH_SERVER_URL",
                "DISPATCH_WORKER_TOKEN"
            ]
        );
        assert_eq!(env_entries[1]["value"], "http://127.0.0.1:8080");
    }

    #[test]
    fn parse_acp_prompt_response_enforces_strict_v1_stop_reasons_and_redacts_unknown() {
        let secrets = ["super_secret_tok_99"];
        assert!(matches!(
            parse_acp_prompt_response(
                &json!({ "jsonrpc": "2.0", "id": 3, "result": { "stopReason": "end_turn" } }),
                &secrets,
            ),
            PromptTurnOutcome::Completed { .. }
        ));
        assert!(matches!(
            parse_acp_prompt_response(
                &json!({ "jsonrpc": "2.0", "id": 3, "result": { "stopReason": "cancelled" } }),
                &secrets,
            ),
            PromptTurnOutcome::Cancelled { .. }
        ));
        for failing_payload in [
            json!({ "jsonrpc": "2.0", "id": 3 }),
            json!({ "jsonrpc": "2.0", "id": 3, "result": "not-an-object" }),
            json!({ "jsonrpc": "2.0", "id": 3, "result": {} }),
            json!({ "jsonrpc": "2.0", "id": 3, "result": { "stopReason": "refusal" } }),
            json!({ "jsonrpc": "2.0", "id": 3, "result": { "stopReason": "max_tokens" } }),
            json!({ "jsonrpc": "2.0", "id": 3, "result": { "stopReason": "max_turn_requests" } }),
        ] {
            assert!(
                matches!(
                    parse_acp_prompt_response(&failing_payload, &secrets),
                    PromptTurnOutcome::Failed { .. }
                ),
                "expected Failed for {failing_payload}"
            );
        }

        match parse_acp_prompt_response(
            &json!({
                "jsonrpc": "2.0",
                "id": 3,
                "result": { "stopReason": "weird_super_secret_tok_99" }
            }),
            &secrets,
        ) {
            PromptTurnOutcome::Failed { reason } => {
                assert!(!reason.contains("super_secret_tok_99"));
                assert!(reason.contains("[REDACTED]"));
            }
            other => panic!("expected redacted Failed for unknown stopReason, got {other:?}"),
        }
    }

    #[cfg(unix)]
    fn test_acp_launch_spec(exec_id: &str, post_prompt_shell: &str) -> ProcessLaunchSpec {
        let script = format!(
            "IFS= read -r _init; \
             printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"protocolVersion\":1}}}}\\n'; \
             IFS= read -r _new; \
             printf '{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{{\"sessionId\":\"acp-sess-1\"}}}}\\n'; \
             IFS= read -r _prompt; \
             {post_prompt_shell}"
        );
        ProcessLaunchSpec {
            binary: "/bin/sh".to_string(),
            args: vec!["-c".to_string(), script],
            working_directory: None,
            env: Vec::new(),
            execution_id: ExecutionId::new(exec_id).unwrap(),
            ticket_id: TicketId::new("ticket-acp-unit").unwrap(),
            agent_id: AgentId::new("agent-acp-unit").unwrap(),
            idempotency_key: format!("idem-{exec_id}"),
            prompt: "run unit test".to_string(),
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn std_transport_waits_for_stdout_reader_on_delayed_final_error_frame() {
        // Delay the stdout drain thread right after `session/new` so the child process emits a
        // final JSON-RPC error frame and exits 0 BEFORE the reader processes the pipe buffer.
        let transport = StdAcpProcessTransport::new()
            .with_post_handshake_stdout_delay(Duration::from_millis(200));
        let spec = test_acp_launch_spec(
            "exec-delayed-err",
            "printf '{\"jsonrpc\":\"2.0\",\"id\":3,\"error\":{\"code\":-32000,\"message\":\"delayed prompt failure\"}}\\n'; exit 0",
        );

        let receipt = transport.spawn(spec).await.expect("spawn succeeds");
        // Wait long enough for the child process to write its error and exit 0, while the stdout
        // reader thread is still paused inside its 200ms post-handshake sleep.
        tokio::time::sleep(Duration::from_millis(60)).await;

        let state = transport
            .probe_status(&receipt.process_id)
            .await
            .expect("probe_status succeeds");
        match state {
            ProcessProbeState::ExitedFailure { reason } => {
                assert!(
                    reason.contains("delayed prompt failure"),
                    "expected delayed prompt error, got: {reason}"
                );
            }
            other => {
                panic!("expected ExitedFailure after joining delayed stdout reader, got {other:?}")
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn std_transport_processes_unterminated_final_eof_error_frame() {
        let transport = StdAcpProcessTransport::new();
        // Emit the final JSON-RPC error response WITHOUT a trailing newline and exit 0.
        let spec = test_acp_launch_spec(
            "exec-unterminated-eof",
            "printf '%s' '{\"jsonrpc\":\"2.0\",\"id\":3,\"error\":{\"code\":-32001,\"message\":\"unterminated eof failure\"}}'; exit 0",
        );

        let receipt = transport.spawn(spec).await.expect("spawn succeeds");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let terminal = loop {
            let state = transport
                .probe_status(&receipt.process_id)
                .await
                .expect("probe_status succeeds");
            if !matches!(state, ProcessProbeState::Running) {
                break state;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for child exit"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };

        match terminal {
            ProcessProbeState::ExitedFailure { reason } => {
                assert!(
                    reason.contains("unterminated eof failure"),
                    "expected unterminated EOF error, got: {reason}"
                );
            }
            other => panic!("expected ExitedFailure for unterminated EOF frame, got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn std_transport_records_failure_on_oversized_stdout_frame_instead_of_false_success() {
        let transport = StdAcpProcessTransport::new();
        // Emit > MAX_DRAIN_LINE_BYTES (2 MiB + 4 KiB) without a newline, then exit 0.
        let oversize_kb = (MAX_DRAIN_LINE_BYTES / 1024) + 4;
        let post_prompt = format!(
            "dd if=/dev/zero bs=1024 count={oversize_kb} 2>/dev/null | tr '\\0' 'A'; exit 0"
        );
        let spec = test_acp_launch_spec("exec-oversized-frame", &post_prompt);

        let receipt = transport.spawn(spec).await.expect("spawn succeeds");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let terminal = loop {
            let state = transport
                .probe_status(&receipt.process_id)
                .await
                .expect("probe_status succeeds");
            if !matches!(state, ProcessProbeState::Running) {
                break state;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for oversized-frame child exit"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };

        match terminal {
            ProcessProbeState::ExitedFailure { reason } => {
                assert!(
                    reason.contains("exceeded maximum size"),
                    "expected oversized frame failure, got: {reason}"
                );
            }
            other => panic!("expected ExitedFailure on oversized frame, got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn std_transport_preserves_live_entry_when_tombstone_persistence_fails() {
        use std::os::unix::fs::PermissionsExt as _;

        let state_dir = tempfile::tempdir().expect("temp state dir");
        let transport = StdAcpProcessTransport::with_state_dir(state_dir.path());
        let spec = test_acp_launch_spec(
            "exec-tombstone-err",
            "printf '{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"stopReason\":\"end_turn\"}}\\n'; exit 0",
        );

        let receipt = transport.spawn(spec).await.expect("spawn succeeds");
        let state_file = state_dir
            .path()
            .join(format!("{}.json", receipt.process_id));
        assert!(state_file.exists(), "spawn must persist initial state file");

        // Wait until the child has actually exited cleanly so `probe_status` tries to write the
        // `"exited_success"` tombstone.
        tokio::time::sleep(Duration::from_millis(120)).await;

        // Corrupt the state file temporarily (triggers InvalidData even if running as root) and
        // also remove write permission on `state_dir` to verify tombstone write failures fail
        // closed without evicting the live entry.
        let original_bytes = std::fs::read(&state_file).expect("read original state file");
        std::fs::write(&state_file, b"{corrupt").expect("corrupt state file");
        let _ = std::fs::set_permissions(state_dir.path(), std::fs::Permissions::from_mode(0o500));

        let failed_probe = transport
            .probe_status(&receipt.process_id)
            .await
            .expect("probe returns Unknown on tombstone persistence failure");
        assert!(
            matches!(failed_probe, ProcessProbeState::Unknown { ref reason } if reason.contains("failed to persist exit tombstone")),
            "expected Unknown reporting tombstone failure, got: {failed_probe:?}"
        );
        assert!(
            transport.get_child(&receipt.process_id).is_some(),
            "live entry must be preserved when tombstone persistence fails"
        );

        // Restore storage and valid pre-exit state record; the next probe must succeed, persist
        // `"exited_success"`, evict the live entry, and survive a simulated restart without
        // rewriting `Completed` into `Cancelled`.
        std::fs::set_permissions(state_dir.path(), std::fs::Permissions::from_mode(0o700))
            .expect("restore state_dir permissions");
        std::fs::write(&state_file, &original_bytes).expect("restore state file");

        let recovered_probe = transport
            .probe_status(&receipt.process_id)
            .await
            .expect("recovered probe succeeds");
        assert!(
            matches!(recovered_probe, ProcessProbeState::ExitedSuccess { .. }),
            "expected ExitedSuccess after storage recovers, got: {recovered_probe:?}"
        );
        assert!(
            transport.get_child(&receipt.process_id).is_none(),
            "live entry should be evicted once tombstone persistence succeeds"
        );

        // Simulate coordinator restart with a brand-new transport reading the persisted tombstone.
        let restarted = StdAcpProcessTransport::with_state_dir(state_dir.path());
        let cached = restarted
            .cached_terminal_outcome(&receipt.process_id)
            .await
            .expect("persisted tombstone must be readable after restart");
        assert_eq!(cached.0, TerminalOutcome::Completed);
    }
}
