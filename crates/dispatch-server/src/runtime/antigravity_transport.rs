//! Process transport abstraction and implementations (`StdAcpProcessTransport` and
//! `MockAcpProcessTransport`) for the Antigravity `agy` / `agy acp` runtime adapter.

use std::collections::HashMap;
use std::fmt;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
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
/// process group to terminate before reporting `StillAlive` or `Unknown`.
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
    ConfirmedKilled {
        detail: Option<String>,
    },
    /// Process had already exited with a confirmed natural terminal outcome (`Completed` or
    /// `Failed`) before forced termination took effect (e.g., delayed `end_turn` drained during
    /// force-kill or an already-cached/persisted natural exit tombstone).
    AlreadyTerminal {
        outcome: TerminalOutcome,
        detail: Option<String>,
    },
    StillAlive {
        detail: Option<String>,
    },
    Unknown {
        reason: String,
    },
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StdoutDrainPhase {
    Running,
    FinishedClean,
    Panicked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StdoutDrainWaitResult {
    /// Reader reached EOF and exited without panicking.
    Clean,
    /// Reader did not finish within the bounded wait timeout.
    TimedOut,
    /// Reader thread panicked before completing drain.
    Panicked,
}

struct StdoutDrainInner {
    phase: StdoutDrainPhase,
    #[cfg(all(test, unix))]
    waiter_entered: bool,
}

/// Coordinates joining the background `stdout` reader thread with a bounded timeout after a
/// managed process exits so OS exit visibility cannot race ahead of reading a final ACP
/// `session/prompt` response frame, while never reporting a panicked reader as cleanly drained.
struct StdoutDrainState {
    inner: StdMutex<StdoutDrainInner>,
    cvar: Condvar,
    handle: StdMutex<Option<std::thread::JoinHandle<()>>>,
}

impl StdoutDrainState {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: StdMutex::new(StdoutDrainInner {
                phase: StdoutDrainPhase::Running,
                #[cfg(all(test, unix))]
                waiter_entered: false,
            }),
            cvar: Condvar::new(),
            handle: StdMutex::new(None),
        })
    }

    fn set_handle(&self, join_handle: std::thread::JoinHandle<()>) {
        *self.handle.lock().unwrap_or_else(|e| e.into_inner()) = Some(join_handle);
    }

    fn mark_finished(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.phase == StdoutDrainPhase::Running {
            inner.phase = StdoutDrainPhase::FinishedClean;
        }
        self.cvar.notify_all();
    }

    fn mark_panicked(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.phase = StdoutDrainPhase::Panicked;
        self.cvar.notify_all();
    }

    #[cfg(all(test, unix))]
    fn wait_until_waiter_entered(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        while !inner.waiter_entered {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let remaining = deadline.saturating_duration_since(now);
            let (next, wait_res) = self
                .cvar
                .wait_timeout(inner, remaining)
                .unwrap_or_else(|e| e.into_inner());
            inner = next;
            if wait_res.timed_out() && !inner.waiter_entered {
                return false;
            }
        }
        true
    }

    /// Waits up to `timeout` for the `stdout` reader thread to reach EOF and finish updating
    /// `prompt_outcome`, joining its handle once complete and inspecting any panic result.
    fn wait_finished(&self, timeout: Duration) -> StdoutDrainWaitResult {
        let deadline = Instant::now() + timeout;
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        #[cfg(all(test, unix))]
        {
            inner.waiter_entered = true;
            self.cvar.notify_all();
        }
        while inner.phase == StdoutDrainPhase::Running {
            let now = Instant::now();
            if now >= deadline {
                return StdoutDrainWaitResult::TimedOut;
            }
            let remaining = deadline.saturating_duration_since(now);
            let (next_inner, wait_res) = self
                .cvar
                .wait_timeout(inner, remaining)
                .unwrap_or_else(|e| e.into_inner());
            inner = next_inner;
            if wait_res.timed_out() && inner.phase == StdoutDrainPhase::Running {
                return StdoutDrainWaitResult::TimedOut;
            }
        }
        let observed_phase = inner.phase;
        drop(inner);

        let join_panicked =
            if let Some(handle) = self.handle.lock().unwrap_or_else(|e| e.into_inner()).take() {
                handle.join().is_err()
            } else {
                false
            };
        if join_panicked || observed_phase == StdoutDrainPhase::Panicked {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.phase = StdoutDrainPhase::Panicked;
            StdoutDrainWaitResult::Panicked
        } else {
            StdoutDrainWaitResult::Clean
        }
    }
}

struct StdoutDrainFinishGuard(Arc<StdoutDrainState>);

impl Drop for StdoutDrainFinishGuard {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.mark_panicked();
        } else {
            self.0.mark_finished();
        }
    }
}

#[cfg(all(test, unix))]
#[derive(Clone, Default)]
pub(crate) struct PostHandshakeStdoutGate {
    inner: Arc<(StdMutex<PostHandshakeGateState>, Condvar)>,
}

#[cfg(all(test, unix))]
#[derive(Default)]
struct PostHandshakeGateState {
    reached: bool,
    released: bool,
}

#[cfg(all(test, unix))]
impl PostHandshakeStdoutGate {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn pause_until_released(&self) {
        let (lock, cvar) = &*self.inner;
        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
        state.reached = true;
        cvar.notify_all();
        while !state.released {
            state = cvar.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }

    pub(crate) fn wait_until_reached(&self, timeout: Duration) -> bool {
        let (lock, cvar) = &*self.inner;
        let deadline = Instant::now() + timeout;
        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
        while !state.reached {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (next, res) = cvar
                .wait_timeout(state, deadline.saturating_duration_since(now))
                .unwrap_or_else(|e| e.into_inner());
            state = next;
            if res.timed_out() && !state.reached {
                return false;
            }
        }
        true
    }

    pub(crate) fn release(&self) {
        let (lock, cvar) = &*self.inner;
        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
        state.released = true;
        cvar.notify_all();
    }
}

/// Cached confirmed terminal exit metadata retained on [`ManagedEntry`] once OS process-group exit
/// is confirmed, so tombstone persistence retries ONLY retry `mark_process_state_exited` with the
/// original outcome and timestamp and NEVER probe or signal the potentially reused PGID again.
#[derive(Debug, Clone)]
struct ConfirmedExitRecord {
    tombstone_label: &'static str,
    exited_at: DateTime<Utc>,
    probe_state: ProcessProbeState,
    terminal_outcome: TerminalOutcome,
    detail: Option<String>,
    force_kill_detail: Option<String>,
}

impl ConfirmedExitRecord {
    fn from_prompt_outcome(
        outcome: PromptTurnOutcome,
        exited_at: DateTime<Utc>,
        force_kill_detail: Option<String>,
    ) -> Self {
        let tombstone_label = outcome.tombstone_label();
        let terminal_outcome = outcome.terminal_outcome();
        let detail = outcome.detail();
        let probe_state = outcome.into_probe_state();
        Self {
            tombstone_label,
            exited_at,
            probe_state,
            terminal_outcome,
            detail,
            force_kill_detail,
        }
    }

    fn from_force_kill(
        tombstone_label: &'static str,
        exited_at: DateTime<Utc>,
        leader_detail: String,
    ) -> Self {
        let (terminal_outcome, probe_state) = match tombstone_label {
            "exited_success" => (
                TerminalOutcome::Completed,
                ProcessProbeState::ExitedSuccess {
                    summary: Some(leader_detail.clone()),
                },
            ),
            "exited_failure" => (
                TerminalOutcome::Failed,
                ProcessProbeState::ExitedFailure {
                    reason: leader_detail.clone(),
                },
            ),
            _ => (
                TerminalOutcome::Cancelled,
                ProcessProbeState::ExitedCancelled {
                    reason: Some(leader_detail.clone()),
                },
            ),
        };
        Self {
            tombstone_label,
            exited_at,
            probe_state,
            terminal_outcome,
            detail: Some(leader_detail.clone()),
            force_kill_detail: Some(leader_detail),
        }
    }

    fn into_force_kill_result(self) -> ForceKillResult {
        match self.terminal_outcome {
            natural @ (TerminalOutcome::Completed | TerminalOutcome::Failed) => {
                ForceKillResult::AlreadyTerminal {
                    outcome: natural,
                    detail: self.detail.or(self.force_kill_detail),
                }
            }
            TerminalOutcome::Cancelled => ForceKillResult::ConfirmedKilled {
                detail: self.force_kill_detail.or(self.detail),
            },
        }
    }
}

#[derive(Debug, Clone)]
enum EntryExitState {
    /// Process or its process group has not yet been confirmed exited.
    Live,
    /// Leader reap AND `signal_process_group(pgid, "0") == Some(false)` are already confirmed;
    /// awaiting stdout reader drain completion before finalizing outcome classification. `pgid`
    /// MUST NEVER be probed or signalled again.
    GroupExitedPendingDrain { status: std::process::ExitStatus },
    /// Group exit and terminal outcome classification are both confirmed; only tombstone
    /// persistence retry remains. `pgid` MUST NEVER be probed or signalled again.
    ConfirmedExit(ConfirmedExitRecord),
}

/// Wraps `std::process::Child` so we track explicitly whether the process-group leader has
/// already been reaped (`try_wait`/`wait` returned `Some(status)`). Once the leader is reaped,
/// POSIX no longer pins `pgid` in the kernel process table, so callers MUST NEVER send `SIGTERM`
/// or `SIGKILL` to `-pgid`.
struct ManagedChild {
    child: Child,
    reaped_status: Option<std::process::ExitStatus>,
    #[cfg(all(test, unix))]
    group_sigkill_failures_remaining: u32,
}

impl ManagedChild {
    fn new(child: Child) -> Self {
        Self {
            child,
            reaped_status: None,
            #[cfg(all(test, unix))]
            group_sigkill_failures_remaining: 0,
        }
    }

    fn is_reaped(&self) -> bool {
        self.reaped_status.is_some()
    }

    fn reaped_status(&self) -> Option<std::process::ExitStatus> {
        self.reaped_status
    }

    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        if let Some(status) = self.reaped_status {
            return Ok(Some(status));
        }
        let res = self.child.try_wait()?;
        if let Some(status) = res {
            self.reaped_status = Some(status);
        }
        Ok(res)
    }

    fn kill(&mut self) -> std::io::Result<()> {
        if self.reaped_status.is_some() {
            return Ok(());
        }
        self.child.kill()
    }

    fn kill_process_group(&mut self, pgid: u32) -> Option<bool> {
        if self.is_reaped() {
            return None;
        }
        #[cfg(all(test, unix))]
        if self.group_sigkill_failures_remaining > 0 {
            self.group_sigkill_failures_remaining -= 1;
            return None;
        }
        signal_process_group(pgid, "KILL")
    }

    #[cfg(all(test, unix))]
    fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        if let Some(status) = self.reaped_status {
            return Ok(status);
        }
        let status = self.child.wait()?;
        self.reaped_status = Some(status);
        Ok(status)
    }
}

/// Per-child handle separating non-blocking `stdin` dispatch from the `Child` reap lock so a
/// wedged worker with a full `stdin` pipe can NEVER block `probe_status`, `SIGTERM`, or
/// `force_kill`.
struct ManagedEntry {
    pgid: AtomicU32,
    start_ticks: Option<u64>,
    child: StdMutex<ManagedChild>,
    stdin_tx: SharedStdinTx,
    stdout_drain: Arc<StdoutDrainState>,
    last_heartbeat: SharedHeartbeat,
    prompt_outcome: SharedPromptOutcome,
    /// Set to `true` when any stdout line exceeded `MAX_DRAIN_LINE_BYTES` and was discarded.
    /// Non-fatal while the turn is running (e.g. large intermediate notifications); only fails
    /// the turn if the process exits without delivering a valid `session/prompt` response.
    saw_oversized_frame: Arc<AtomicBool>,
    acp_session_id: StdMutex<Option<String>>,
    /// Set to `true` once `SIGTERM` has been requested on this live process so a subsequent exit
    /// during the cancel grace period (even with exit code 0) is recorded as `exited_cancelled`
    /// rather than misclassified as a natural `Completed` exit.
    cancel_requested: AtomicBool,
    /// Exit lifecycle state guarded under `entry.child` lock ordering so confirmed group exits
    /// never re-probe or re-signal a potentially recycled PGID on drain or tombstone retries.
    exit_state: StdMutex<EntryExitState>,
    #[cfg(all(test, unix))]
    force_group_probe_unavailable: AtomicBool,
}

impl ManagedEntry {
    fn pgid(&self) -> u32 {
        self.pgid.load(Ordering::SeqCst)
    }

    fn probe_unreaped_group_state(&self) -> UnreapedGroupProbe {
        #[cfg(all(test, unix))]
        if self.force_group_probe_unavailable.load(Ordering::SeqCst) {
            return UnreapedGroupProbe::Unavailable;
        }
        probe_unreaped_group_state(self.pgid(), self.start_ticks)
    }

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

    fn exit_state_snapshot(&self) -> EntryExitState {
        self.exit_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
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
    #[cfg(all(test, unix))]
    post_handshake_stdout_gate: Option<PostHandshakeStdoutGate>,
    #[cfg(all(test, unix))]
    stdout_drain_timeout: Duration,
    #[cfg(all(test, unix))]
    force_group_probe_unavailable: bool,
    #[cfg(test)]
    spawn_blocking_hook: Option<Arc<dyn Fn() + Send + Sync>>,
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
            #[cfg(all(test, unix))]
            post_handshake_stdout_gate: None,
            #[cfg(all(test, unix))]
            stdout_drain_timeout: STDOUT_DRAIN_JOIN_TIMEOUT,
            #[cfg(all(test, unix))]
            force_group_probe_unavailable: false,
            #[cfg(test)]
            spawn_blocking_hook: None,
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

    #[cfg(all(test, unix))]
    pub(crate) fn with_post_handshake_stdout_gate(mut self, gate: PostHandshakeStdoutGate) -> Self {
        self.post_handshake_stdout_gate = Some(gate);
        self
    }

    #[cfg(all(test, unix))]
    pub(crate) fn with_stdout_drain_timeout(mut self, timeout: Duration) -> Self {
        self.stdout_drain_timeout = timeout;
        self
    }

    #[cfg(all(test, unix))]
    pub(crate) fn with_force_group_probe_unavailable(mut self, force: bool) -> Self {
        self.force_group_probe_unavailable = force;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_spawn_blocking_hook(mut self, hook: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.spawn_blocking_hook = Some(hook);
        self
    }

    fn effective_stdout_drain_timeout(&self) -> Duration {
        #[cfg(all(test, unix))]
        {
            self.stdout_drain_timeout
        }
        #[cfg(not(all(test, unix)))]
        {
            STDOUT_DRAIN_JOIN_TIMEOUT
        }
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

/// Non-reaping liveness check for a managed process group whose leader has NOT yet been reaped.
/// Because the leader is still un-reaped (either alive or a zombie), POSIX guarantees `pgid`
/// remains pinned to our process group and cannot be recycled by the OS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(unix), allow(dead_code))]
enum UnreapedGroupProbe {
    /// Leader itself is still alive (non-zombie).
    LeaderAlive,
    /// Leader has exited (zombie) while at least one other member (live or zombie awaiting
    /// PID 1 reap) remains in `pgid`. Keeping the leader unreaped pins `pgid` so `SIGTERM` /
    /// `SIGKILL` to `-pgid` remains safe.
    LeaderZombieGroupAlive,
    /// Leader has exited (zombie) and no other members remain in `pgid`; safe to reap the leader
    /// now and confirm `kill -0 -pgid == ESRCH`.
    ReadyToReap,
    /// Non-reaping inspection is unavailable (non-Unix, `/proc` unreadable, or `ps` unavailable).
    Unavailable,
}

/// Returns `true` only when an unreaped process-group leader may safely be reaped via
/// `try_wait()` prior to `SIGKILL` delivery.
///
/// On Unix, reaping an unreaped leader via `try_wait()` is an irreversible one-way door that
/// unpins `pgid` in the kernel process table: if any descendant survives in that process group,
/// `pgid` can be recycled by the OS and every subsequent `SIGTERM`/`SIGKILL` attempt must fail
/// closed (`Unknown`). Therefore, on Unix this returns `true` ONLY when non-reaping inspection
/// positively confirms [`UnreapedGroupProbe::ReadyToReap`] (leader is a zombie with zero remaining
/// group members), and returns `false` for `LeaderAlive`, `LeaderZombieGroupAlive`, and
/// `Unavailable`. On non-Unix targets there are no POSIX process groups, so `try_wait()` is always
/// allowed.
fn can_reap_unreaped_leader(probe: UnreapedGroupProbe) -> bool {
    #[cfg(not(unix))]
    {
        let _ = probe;
        true
    }
    #[cfg(unix)]
    {
        matches!(probe, UnreapedGroupProbe::ReadyToReap)
    }
}

#[cfg(any(all(unix, not(target_os = "linux")), test))]
fn parse_ps_group_probe_output(pgid: u32, stdout: &str) -> UnreapedGroupProbe {
    if pgid == 0 {
        return UnreapedGroupProbe::Unavailable;
    }
    let mut leader_is_zombie: Option<bool> = None;
    let mut has_other_member = false;
    for line in stdout.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        let (Some(pid_str), Some(row_pgid_str), Some(stat), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return UnreapedGroupProbe::Unavailable;
        };
        let (Ok(pid), Ok(row_pgid)) = (pid_str.parse::<u32>(), row_pgid_str.parse::<u32>()) else {
            return UnreapedGroupProbe::Unavailable;
        };
        if row_pgid != pgid {
            continue;
        }
        if pid == pgid {
            if leader_is_zombie.is_some() {
                return UnreapedGroupProbe::Unavailable;
            }
            leader_is_zombie = Some(stat.contains('Z'));
        } else {
            has_other_member = true;
        }
    }
    match leader_is_zombie {
        Some(false) => UnreapedGroupProbe::LeaderAlive,
        Some(true) if has_other_member => UnreapedGroupProbe::LeaderZombieGroupAlive,
        Some(true) => UnreapedGroupProbe::ReadyToReap,
        None => UnreapedGroupProbe::Unavailable,
    }
}

#[cfg(target_os = "linux")]
fn probe_unreaped_group_state(pgid: u32, start_ticks: Option<u64>) -> UnreapedGroupProbe {
    let Some(expected_ticks) = start_ticks else {
        return UnreapedGroupProbe::Unavailable;
    };
    let Some((state, proc_pgrp, actual_ticks)) = read_linux_proc_stat(pgid) else {
        return UnreapedGroupProbe::Unavailable;
    };
    if actual_ticks != expected_ticks || proc_pgrp != pgid {
        return UnreapedGroupProbe::Unavailable;
    }
    if !matches!(state, 'Z' | 'X') {
        return UnreapedGroupProbe::LeaderAlive;
    }
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return UnreapedGroupProbe::Unavailable;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Ok(pid) = name_str.parse::<u32>() else {
            continue;
        };
        if pid == pgid {
            continue;
        }
        if let Some((_, member_pgrp, member_ticks)) = read_linux_proc_stat(pid)
            && member_pgrp == pgid
        {
            if member_ticks < expected_ticks {
                return UnreapedGroupProbe::Unavailable;
            }
            return UnreapedGroupProbe::LeaderZombieGroupAlive;
        }
    }
    UnreapedGroupProbe::ReadyToReap
}

#[cfg(all(unix, not(target_os = "linux")))]
fn probe_unreaped_group_state(pgid: u32, _start_ticks: Option<u64>) -> UnreapedGroupProbe {
    if pgid == 0 {
        return UnreapedGroupProbe::Unavailable;
    }
    let output = match Command::new("ps")
        .args(["-A", "-o", "pid=,pgid=,stat="])
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output()
    {
        Ok(out) if out.status.success() => out,
        _ => return UnreapedGroupProbe::Unavailable,
    };
    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_ps_group_probe_output(pgid, &stdout)
}

#[cfg(not(unix))]
fn probe_unreaped_group_state(_pgid: u32, _start_ticks: Option<u64>) -> UnreapedGroupProbe {
    UnreapedGroupProbe::Unavailable
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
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

enum ExitClassifyResult {
    DrainIncomplete(String),
    Confirmed(ConfirmedExitRecord),
}

/// Classifies an already-reaped process group whose PGID exit (`signal_process_group(pgid, "0")
/// == Some(false)`) has been confirmed, caching either `GroupExitedPendingDrain` (if stdout has
/// not yet drained cleanly) or `ConfirmedExit` on `entry` so subsequent retries NEVER probe or
/// signal the potentially reused `pgid` again.
///
/// Must be called while holding `entry.child`.
fn classify_and_cache_group_exit(
    entry: &ManagedEntry,
    pid: &str,
    status: std::process::ExitStatus,
    clock: &Arc<dyn RuntimeClock>,
    cancel_detail_prefix: &str,
    drain_timeout: Duration,
) -> ExitClassifyResult {
    {
        let mut st = entry.exit_state.lock().unwrap_or_else(|e| e.into_inner());
        if let EntryExitState::ConfirmedExit(ref cached) = *st {
            return ExitClassifyResult::Confirmed(cached.clone());
        }
        if matches!(*st, EntryExitState::Live) {
            *st = EntryExitState::GroupExitedPendingDrain { status };
        }
    }

    let drain_res = entry.stdout_drain.wait_finished(drain_timeout);
    let prompt_outcome = entry
        .prompt_outcome
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();

    if prompt_outcome.is_none() {
        match drain_res {
            StdoutDrainWaitResult::TimedOut => {
                return ExitClassifyResult::DrainIncomplete(format!(
                    "process `{pid}` exited ({status}) before stdout reader finished draining"
                ));
            }
            StdoutDrainWaitResult::Panicked => {
                return ExitClassifyResult::DrainIncomplete(format!(
                    "acp stdout reader thread panicked while draining exited process `{pid}` ({status})"
                ));
            }
            StdoutDrainWaitResult::Clean => {}
        }
    }

    let cancelled = entry.cancel_requested.load(Ordering::SeqCst);
    let saw_oversized = entry.saw_oversized_frame.load(Ordering::SeqCst);
    let record = if cancelled {
        if let Some(outcome) = prompt_outcome {
            let effective =
                outcome.normalize_after_cancel(format!("{cancel_detail_prefix} ({status})"));
            ConfirmedExitRecord::from_prompt_outcome(effective, clock.now_utc(), None)
        } else {
            let detail = Some(format!("{cancel_detail_prefix} ({status})"));
            ConfirmedExitRecord {
                tombstone_label: "exited_cancelled",
                exited_at: clock.now_utc(),
                probe_state: ProcessProbeState::ExitedCancelled {
                    reason: detail.clone(),
                },
                terminal_outcome: TerminalOutcome::Cancelled,
                detail,
                force_kill_detail: None,
            }
        }
    } else if let Some(outcome) = prompt_outcome {
        ConfirmedExitRecord::from_prompt_outcome(outcome, clock.now_utc(), None)
    } else if saw_oversized {
        let reason = format!(
            "acp stdout frame exceeded maximum size ({MAX_DRAIN_LINE_BYTES} bytes) and process exited without a valid prompt response"
        );
        ConfirmedExitRecord {
            tombstone_label: "exited_failure",
            exited_at: clock.now_utc(),
            probe_state: ProcessProbeState::ExitedFailure {
                reason: reason.clone(),
            },
            terminal_outcome: TerminalOutcome::Failed,
            detail: Some(reason),
            force_kill_detail: None,
        }
    } else if status.success() {
        ConfirmedExitRecord {
            tombstone_label: "exited_success",
            exited_at: clock.now_utc(),
            probe_state: ProcessProbeState::ExitedSuccess {
                summary: Some("process exited cleanly".to_string()),
            },
            terminal_outcome: TerminalOutcome::Completed,
            detail: Some(format!("exited with {status}")),
            force_kill_detail: None,
        }
    } else {
        let reason = format!("process exited with status {status}");
        ConfirmedExitRecord {
            tombstone_label: "exited_failure",
            exited_at: clock.now_utc(),
            probe_state: ProcessProbeState::ExitedFailure {
                reason: reason.clone(),
            },
            terminal_outcome: TerminalOutcome::Failed,
            detail: Some(format!("exited with {status}")),
            force_kill_detail: None,
        }
    };

    *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
        EntryExitState::ConfirmedExit(record.clone());
    ExitClassifyResult::Confirmed(record)
}

fn persist_confirmed_exit_tombstone(
    state_file_lock: &StdMutex<()>,
    state_dir: Option<&Path>,
    pid: &str,
    record: &ConfirmedExitRecord,
    context_label: &str,
) -> Result<(), String> {
    if let Some(dir) = state_dir
        && let Err(err) = mark_process_state_exited(
            state_file_lock,
            dir,
            pid,
            record.tombstone_label,
            record.exited_at,
        )
    {
        tracing::warn!(
            process_id = %pid,
            tombstone_label = record.tombstone_label,
            context_label,
            error = %err,
            "failed to persist process exit tombstone; preserving live entry"
        );
        return Err(format!(
            "failed to persist exit tombstone for `{pid}`: {err}"
        ));
    }
    Ok(())
}

struct ForceKillTombstoneCtx<'a> {
    state_file_lock: &'a StdMutex<()>,
    state_dir: &'a Path,
}

#[allow(clippy::too_many_arguments)]
fn finalize_force_kill_group_exit(
    entry: &ManagedEntry,
    pid: &str,
    status: std::process::ExitStatus,
    tombstone_ctx: Option<ForceKillTombstoneCtx<'_>>,
    clock: &Arc<dyn RuntimeClock>,
    tombstone_label: &'static str,
    natural_outcome: Option<&PromptTurnOutcome>,
    preserve_natural_outcome: bool,
    detail_prefix: &str,
    tombstone_context_label: &str,
    drain_timeout: Duration,
) -> ForceKillResult {
    let record = if let Some(outcome) = natural_outcome {
        let rec = ConfirmedExitRecord::from_prompt_outcome(
            outcome.clone(),
            clock.now_utc(),
            Some(format!("{detail_prefix} ({status})")),
        );
        *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
            EntryExitState::ConfirmedExit(rec.clone());
        rec
    } else if !preserve_natural_outcome {
        let rec = ConfirmedExitRecord::from_force_kill(
            tombstone_label,
            clock.now_utc(),
            format!("{detail_prefix} ({status})"),
        );
        *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
            EntryExitState::ConfirmedExit(rec.clone());
        rec
    } else {
        match classify_and_cache_group_exit(entry, pid, status, clock, detail_prefix, drain_timeout)
        {
            ExitClassifyResult::DrainIncomplete(reason) => {
                return ForceKillResult::Unknown { reason };
            }
            ExitClassifyResult::Confirmed(rec) => rec,
        }
    };

    // Persist the exit tombstone while still holding `entry.child` (preserving the strict
    // `entry.child -> state_file_lock` lock order across all live-child exit paths).
    if let Some(ctx) = tombstone_ctx
        && let Err(reason) = persist_confirmed_exit_tombstone(
            ctx.state_file_lock,
            Some(ctx.state_dir),
            pid,
            &record,
            tombstone_context_label,
        )
    {
        return ForceKillResult::Unknown { reason };
    }
    record.into_force_kill_result()
}

#[allow(clippy::too_many_arguments)]
fn force_kill_managed_entry(
    entry: &ManagedEntry,
    pid: &str,
    tombstone_ctx: Option<ForceKillTombstoneCtx<'_>>,
    clock: &Arc<dyn RuntimeClock>,
    mark_cancel_requested: bool,
    tombstone_label: &'static str,
    natural_outcome: Option<&PromptTurnOutcome>,
    preserve_natural_outcome: bool,
    drain_timeout: Duration,
) -> ForceKillResult {
    entry.close_stdin();
    let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());

    // Fast paths when OS process-group exit was ALREADY confirmed earlier: NEVER probe or signal
    // the potentially reused PGID again; only finish drain/classification (if pending) and retry
    // tombstone persistence with the cached terminal record and timestamp.
    match entry.exit_state_snapshot() {
        EntryExitState::ConfirmedExit(cached) => {
            if let Some(ctx) = tombstone_ctx
                && let Err(reason) = persist_confirmed_exit_tombstone(
                    ctx.state_file_lock,
                    Some(ctx.state_dir),
                    pid,
                    &cached,
                    "force_kill_retry",
                )
            {
                return ForceKillResult::Unknown { reason };
            }
            return cached.into_force_kill_result();
        }
        EntryExitState::GroupExitedPendingDrain { status } => {
            return finalize_force_kill_group_exit(
                entry,
                pid,
                status,
                tombstone_ctx,
                clock,
                tombstone_label,
                natural_outcome,
                preserve_natural_outcome,
                "process exited",
                "force_kill_after_drain",
                drain_timeout,
            );
        }
        EntryExitState::Live => {}
    }

    let pgid = entry.pgid();

    // If the leader was ALREADY reaped earlier, POSIX no longer pins `pgid` in the kernel
    // process table: NEVER send `SIGKILL` to `-pgid`. Only confirm clean exit if `kill -0`
    // positively reports `ESRCH`, and fail closed otherwise.
    if let Some(status) = child.reaped_status() {
        return match signal_process_group(pgid, "0") {
            Some(false) => finalize_force_kill_group_exit(
                entry,
                pid,
                status,
                tombstone_ctx,
                clock,
                tombstone_label,
                natural_outcome,
                preserve_natural_outcome,
                "process exited before kill",
                "force_kill_already_exited",
                drain_timeout,
            ),
            Some(true) => ForceKillResult::Unknown {
                reason: format!(
                    "leader process for `{pid}` was already reaped while process group {pgid} still exists; refusing to signal potentially reused PGID"
                ),
            },
            None => ForceKillResult::Unknown {
                reason: format!("unable to verify process group {pgid} termination for `{pid}`"),
            },
        };
    }

    // Check without reaping whether the leader is already a zombie with NO remaining group
    // members so we can reap cleanly and preserve late completions without sending `SIGKILL`.
    // On Unix, when the leader or any descendant is still alive (or non-reaping inspection is
    // unavailable), send `SIGKILL` to `-pgid` BEFORE calling `try_wait()` so `pgid` remains
    // POSIX-pinned.
    if can_reap_unreaped_leader(entry.probe_unreaped_group_state()) {
        match child.try_wait() {
            Ok(Some(status)) => {
                return match signal_process_group(pgid, "0") {
                    Some(false) => finalize_force_kill_group_exit(
                        entry,
                        pid,
                        status,
                        tombstone_ctx,
                        clock,
                        tombstone_label,
                        natural_outcome,
                        preserve_natural_outcome,
                        "process exited before kill",
                        "force_kill_already_exited",
                        drain_timeout,
                    ),
                    Some(true) => ForceKillResult::Unknown {
                        reason: format!(
                            "leader process for `{pid}` was reaped while process group {pgid} still exists; refusing to signal potentially reused PGID"
                        ),
                    },
                    None => ForceKillResult::Unknown {
                        reason: format!(
                            "unable to verify process group {pgid} termination for `{pid}`"
                        ),
                    },
                };
            }
            Ok(None) => {}
            Err(err) => {
                return ForceKillResult::Unknown {
                    reason: format!("try_wait before kill failed for `{pid}`: {err}"),
                };
            }
        }
    }

    // When invoked as a cancellation escalation, mark `cancel_requested` while holding
    // `entry.child` immediately before signalling `SIGKILL` so a concurrent `probe_status` cannot
    // misclassify a force-killed child as a natural exit, while pre-`SIGKILL` already-exited paths
    // above preserve natural failures without poisoning `cancel_requested`. Post-turn natural
    // teardown passes `mark_cancel_requested = false` so natural outcomes are never clobbered.
    if mark_cancel_requested {
        entry.cancel_requested.store(true, Ordering::SeqCst);
    }

    // Leader is guaranteed un-reaped here (`!child.is_reaped()`), so POSIX pins `pgid` to our
    // process group and `SIGKILL` to `-pgid` cannot target a recycled PGID.
    let mut pgid_sigkill_confirmed = cfg!(not(unix)) || child.kill_process_group(pgid).is_some();
    let _ = child.kill();

    let deadline = Instant::now() + FORCE_KILL_REAP_TIMEOUT;
    let status = loop {
        let probe = entry.probe_unreaped_group_state();
        // Killing only the leader cannot reach descendants. If inspection fails, keep the
        // PGID pinned until group SIGKILL succeeds or reports that the group is gone.
        let can_reap = match probe {
            UnreapedGroupProbe::ReadyToReap => true,
            UnreapedGroupProbe::Unavailable => pgid_sigkill_confirmed,
            UnreapedGroupProbe::LeaderAlive | UnreapedGroupProbe::LeaderZombieGroupAlive => false,
        };
        if can_reap {
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) => {}
                Err(err) => {
                    return ForceKillResult::Unknown {
                        reason: format!("try_wait after kill failed for `{pid}`: {err}"),
                    };
                }
            }
        }

        if Instant::now() >= deadline {
            if probe == UnreapedGroupProbe::Unavailable && !pgid_sigkill_confirmed {
                return ForceKillResult::Unknown {
                    reason: format!(
                        "unable to confirm SIGKILL for process group {pgid} of `{pid}`; keeping leader unreaped for retry"
                    ),
                };
            }
            return ForceKillResult::StillAlive {
                detail: Some(format!(
                    "process `{pid}` (pgid {pgid}) or descendants still alive after bounded kill wait"
                )),
            };
        }

        pgid_sigkill_confirmed |= child.kill_process_group(pgid).is_some();
        let _ = child.kill();
        std::thread::sleep(FORCE_KILL_REAP_POLL);
    };

    // Leader is now reaped: NEVER issue `SIGKILL` to `-pgid` after this point.
    loop {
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

        if !group_alive {
            // Wait for bounded stdout drain (when `preserve_natural_outcome`) before snapshotting
            // `prompt_outcome`, cache `ConfirmedExit` (or `GroupExitedPendingDrain`), and persist
            // the exit tombstone under `entry.child -> state_file_lock`.
            return finalize_force_kill_group_exit(
                entry,
                pid,
                status,
                tombstone_ctx,
                clock,
                tombstone_label,
                natural_outcome,
                preserve_natural_outcome,
                "process group force-killed",
                "force_kill",
                drain_timeout,
            );
        }

        if Instant::now() >= deadline {
            return ForceKillResult::Unknown {
                reason: format!(
                    "leader process for `{pid}` was reaped while process group {pgid} still exists; refusing to signal potentially reused PGID"
                ),
            };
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
/// Processes any remaining unterminated bytes in `line_buf` on EOF, records stdout read errors as
/// terminal failures, and marks `saw_oversized_frame = true` on lines exceeding
/// `MAX_DRAIN_LINE_BYTES` so large intermediate notifications never kill a healthy live turn
/// while processes that exit without a valid prompt response still fail closed.
#[allow(clippy::too_many_arguments)]
fn spawn_stdout_drain_thread(
    stdout: std::process::ChildStdout,
    stdout_drain: Arc<StdoutDrainState>,
    handshake_tx: Sender<Value>,
    stdin_reply_tx: SharedStdinTx,
    permission_policy: AcpPermissionPolicy,
    last_heartbeat: SharedHeartbeat,
    prompt_outcome: SharedPromptOutcome,
    saw_oversized_frame: Arc<AtomicBool>,
    clock: Arc<dyn RuntimeClock>,
    secret_values: Vec<Zeroizing<String>>,
    #[cfg(all(test, unix))] mut post_handshake_stdout_gate: Option<PostHandshakeStdoutGate>,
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
                            saw_oversized_frame.store(true, Ordering::SeqCst);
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
                            saw_oversized_frame.store(true, Ordering::SeqCst);
                        }
                    }
                    available.len()
                };

                reader.consume(consumed);

                #[cfg(all(test, unix))]
                if saw_session_new_resp && let Some(gate) = post_handshake_stdout_gate.take() {
                    gate.pause_until_released();
                }
                #[cfg(not(all(test, unix)))]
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
                if let Some(status) = child.reaped_status() {
                    return Err(RuntimeError::Transport {
                        runtime: RuntimeKind::Antigravity,
                        message: format!(
                            "acp process exited with {status} before completing `{operation}`"
                        ),
                    });
                }
                let probe = entry.probe_unreaped_group_state();
                if can_reap_unreaped_leader(probe) {
                    if let Ok(Some(status)) = child.try_wait() {
                        return Err(RuntimeError::Transport {
                            runtime: RuntimeKind::Antigravity,
                            message: format!(
                                "acp process exited with {status} before completing `{operation}`"
                            ),
                        });
                    }
                } else if probe == UnreapedGroupProbe::LeaderZombieGroupAlive {
                    // Do not reap the leader while descendants linger so `abort_spawn` can
                    // safely `SIGKILL -pgid` while `pgid` remains POSIX-pinned.
                    return Err(RuntimeError::Transport {
                        runtime: RuntimeKind::Antigravity,
                        message: format!("acp process exited before completing `{operation}`"),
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
                if entry.saw_oversized_frame.load(Ordering::SeqCst) {
                    return Err(RuntimeError::Protocol {
                        runtime: RuntimeKind::Antigravity,
                        message: format!(
                            "acp stdout closed before completing `{operation}` after oversized stdout frame exceeded {MAX_DRAIN_LINE_BYTES} bytes"
                        ),
                    });
                }
                let exit_detail = {
                    let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(status) = child.reaped_status() {
                        format!(" (exited with {status})")
                    } else if can_reap_unreaped_leader(entry.probe_unreaped_group_state()) {
                        match child.try_wait() {
                            Ok(Some(status)) => format!(" (exited with {status})"),
                            _ => String::new(),
                        }
                    } else {
                        String::new()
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

#[derive(Debug)]
enum FinishedAcpShutdown {
    Confirmed(ConfirmedExitRecord),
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
    clock: &Arc<dyn RuntimeClock>,
    drain_timeout: Duration,
) -> FinishedAcpShutdown {
    entry.close_stdin();
    let pgid = entry.pgid();
    {
        let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());
        match entry.exit_state_snapshot() {
            EntryExitState::ConfirmedExit(cached) => {
                if let Some(ctx) = tombstone_ctx
                    && let Err(reason) = persist_confirmed_exit_tombstone(
                        ctx.state_file_lock,
                        Some(ctx.state_dir),
                        pid,
                        &cached,
                        "finished_acp_shutdown_retry",
                    )
                {
                    return FinishedAcpShutdown::Failed(reason);
                }
                return FinishedAcpShutdown::Confirmed(cached);
            }
            EntryExitState::GroupExitedPendingDrain { .. } => {
                let record = ConfirmedExitRecord::from_prompt_outcome(
                    outcome.clone(),
                    clock.now_utc(),
                    None,
                );
                *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
                    EntryExitState::ConfirmedExit(record.clone());
                if let Some(ctx) = tombstone_ctx
                    && let Err(reason) = persist_confirmed_exit_tombstone(
                        ctx.state_file_lock,
                        Some(ctx.state_dir),
                        pid,
                        &record,
                        "finished_acp_shutdown_after_exit",
                    )
                {
                    return FinishedAcpShutdown::Failed(reason);
                }
                return FinishedAcpShutdown::Confirmed(record);
            }
            EntryExitState::Live => {
                // Keep `entry.child` locked across liveness probing and `SIGTERM` delivery so no
                // concurrent probe can reap the leader, confirm group exit, and expose the PGID
                // to OS reuse before `SIGTERM` is sent. NEVER send `SIGTERM` to `-pgid` once the
                // leader has been reaped.
                if child.is_reaped() {
                    match signal_process_group(pgid, "0") {
                        Some(false) => {
                            let record = ConfirmedExitRecord::from_prompt_outcome(
                                outcome.clone(),
                                clock.now_utc(),
                                None,
                            );
                            *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
                                EntryExitState::ConfirmedExit(record.clone());
                            if let Some(ctx) = tombstone_ctx
                                && let Err(reason) = persist_confirmed_exit_tombstone(
                                    ctx.state_file_lock,
                                    Some(ctx.state_dir),
                                    pid,
                                    &record,
                                    "finished_acp_shutdown_already_exited",
                                )
                            {
                                return FinishedAcpShutdown::Failed(reason);
                            }
                            return FinishedAcpShutdown::Confirmed(record);
                        }
                        Some(true) => {
                            return FinishedAcpShutdown::Failed(format!(
                                "leader process for `{pid}` was already reaped while process group {pgid} still exists; refusing to signal potentially reused PGID"
                            ));
                        }
                        None => {
                            return FinishedAcpShutdown::Failed(format!(
                                "failed to verify process group {pgid} exit for `{pid}`"
                            ));
                        }
                    }
                }
                if can_reap_unreaped_leader(entry.probe_unreaped_group_state()) {
                    match child.try_wait() {
                        Ok(Some(_)) => match signal_process_group(pgid, "0") {
                            Some(false) => {
                                let record = ConfirmedExitRecord::from_prompt_outcome(
                                    outcome.clone(),
                                    clock.now_utc(),
                                    None,
                                );
                                *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
                                    EntryExitState::ConfirmedExit(record.clone());
                                if let Some(ctx) = tombstone_ctx
                                    && let Err(reason) = persist_confirmed_exit_tombstone(
                                        ctx.state_file_lock,
                                        Some(ctx.state_dir),
                                        pid,
                                        &record,
                                        "finished_acp_shutdown_already_exited",
                                    )
                                {
                                    return FinishedAcpShutdown::Failed(reason);
                                }
                                return FinishedAcpShutdown::Confirmed(record);
                            }
                            Some(true) => {
                                return FinishedAcpShutdown::Failed(format!(
                                    "leader process for `{pid}` was reaped while process group {pgid} still exists; refusing to signal potentially reused PGID"
                                ));
                            }
                            None => {
                                return FinishedAcpShutdown::Failed(format!(
                                    "failed to verify process group {pgid} exit for `{pid}`"
                                ));
                            }
                        },
                        Ok(None) => {
                            let _ = signal_process_group(pgid, "TERM");
                        }
                        Err(err) => {
                            return FinishedAcpShutdown::Failed(format!(
                                "failed to probe process `{pid}` before shutdown: {err}"
                            ));
                        }
                    }
                } else {
                    // Leader is un-reaped (alive or zombie), so `pgid` is POSIX-pinned and
                    // sending `SIGTERM` to `-pgid` BEFORE reaping is safe.
                    let _ = signal_process_group(pgid, "TERM");
                }
            }
        }
    }

    let grace_deadline = Instant::now() + ACP_TURN_SHUTDOWN_GRACE;
    loop {
        let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());
        match entry.exit_state_snapshot() {
            EntryExitState::ConfirmedExit(cached) => {
                if let Some(ctx) = tombstone_ctx
                    && let Err(reason) = persist_confirmed_exit_tombstone(
                        ctx.state_file_lock,
                        Some(ctx.state_dir),
                        pid,
                        &cached,
                        "finished_acp_shutdown_cached",
                    )
                {
                    return FinishedAcpShutdown::Failed(reason);
                }
                return FinishedAcpShutdown::Confirmed(cached);
            }
            EntryExitState::GroupExitedPendingDrain { .. } => {
                let record = ConfirmedExitRecord::from_prompt_outcome(
                    outcome.clone(),
                    clock.now_utc(),
                    None,
                );
                *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
                    EntryExitState::ConfirmedExit(record.clone());
                if let Some(ctx) = tombstone_ctx
                    && let Err(reason) = persist_confirmed_exit_tombstone(
                        ctx.state_file_lock,
                        Some(ctx.state_dir),
                        pid,
                        &record,
                        "finished_acp_shutdown_pending_drain",
                    )
                {
                    return FinishedAcpShutdown::Failed(reason);
                }
                return FinishedAcpShutdown::Confirmed(record);
            }
            EntryExitState::Live => {}
        }
        let leader_reaped_now = if child.is_reaped() {
            true
        } else if can_reap_unreaped_leader(entry.probe_unreaped_group_state()) {
            match child.try_wait() {
                Ok(Some(_)) => true,
                Ok(None) => false,
                Err(err) => {
                    return FinishedAcpShutdown::Failed(format!(
                        "failed to probe process `{pid}` during shutdown: {err}"
                    ));
                }
            }
        } else {
            false
        };
        if leader_reaped_now {
            match signal_process_group(pgid, "0") {
                Some(false) => {
                    let record = ConfirmedExitRecord::from_prompt_outcome(
                        outcome.clone(),
                        clock.now_utc(),
                        None,
                    );
                    *entry.exit_state.lock().unwrap_or_else(|e| e.into_inner()) =
                        EntryExitState::ConfirmedExit(record.clone());
                    if let Some(ctx) = tombstone_ctx
                        && let Err(reason) = persist_confirmed_exit_tombstone(
                            ctx.state_file_lock,
                            Some(ctx.state_dir),
                            pid,
                            &record,
                            "finished_acp_shutdown",
                        )
                    {
                        return FinishedAcpShutdown::Failed(reason);
                    }
                    return FinishedAcpShutdown::Confirmed(record);
                }
                Some(true) => {}
                None => {
                    return FinishedAcpShutdown::Failed(format!(
                        "failed to verify process group {pgid} exit for `{pid}`"
                    ));
                }
            }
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
    match force_kill_managed_entry(
        entry,
        pid,
        tombstone_ctx,
        clock,
        false,
        outcome.tombstone_label(),
        Some(outcome),
        false,
        drain_timeout,
    ) {
        ForceKillResult::ConfirmedKilled { .. } | ForceKillResult::AlreadyTerminal { .. } => {
            let record = match entry.exit_state_snapshot() {
                EntryExitState::ConfirmedExit(rec) => rec,
                _ => {
                    ConfirmedExitRecord::from_prompt_outcome(outcome.clone(), clock.now_utc(), None)
                }
            };
            FinishedAcpShutdown::Confirmed(record)
        }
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
        let drain_timeout = self.effective_stdout_drain_timeout();
        #[cfg(all(test, unix))]
        let post_handshake_stdout_gate = self.post_handshake_stdout_gate.clone();
        #[cfg(all(test, unix))]
        let force_group_probe_unavailable = self.force_group_probe_unavailable;
        #[cfg(test)]
        let spawn_blocking_hook = self.spawn_blocking_hook.clone();
        let process_id = generate_unique_process_id(&spec.execution_id);
        let pid_key = process_id.clone();

        tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            if let Some(hook) = spawn_blocking_hook {
                hook();
            }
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
            let saw_oversized_frame = Arc::new(AtomicBool::new(false));
            let stdin_tx: SharedStdinTx = Arc::new(StdMutex::new(None));
            let stdout_drain = StdoutDrainState::new();
            let child_stdin = child.stdin.take();
            let child_stdout = child.stdout.take();
            let child_stderr = child.stderr.take();

            let entry = Arc::new(ManagedEntry {
                pgid: AtomicU32::new(pgid),
                start_ticks,
                child: StdMutex::new(ManagedChild::new(child)),
                stdin_tx: Arc::clone(&stdin_tx),
                stdout_drain: Arc::clone(&stdout_drain),
                last_heartbeat: Arc::clone(&last_heartbeat),
                prompt_outcome: Arc::clone(&prompt_outcome),
                saw_oversized_frame: Arc::clone(&saw_oversized_frame),
                acp_session_id: StdMutex::new(None),
                cancel_requested: AtomicBool::new(false),
                exit_state: StdMutex::new(EntryExitState::Live),
                #[cfg(all(test, unix))]
                force_group_probe_unavailable: AtomicBool::new(force_group_probe_unavailable),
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
                match force_kill_managed_entry(
                    &entry,
                    &pid_key,
                    None,
                    &clock,
                    true,
                    "exited_cancelled",
                    None,
                    false,
                    drain_timeout,
                ) {
                    ForceKillResult::ConfirmedKilled { .. }
                    | ForceKillResult::AlreadyTerminal { .. } => {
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
                saw_oversized_frame,
                Arc::clone(&clock),
                secret_values.clone(),
                #[cfg(all(test, unix))]
                post_handshake_stdout_gate,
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
        .map_err(|err| RuntimeError::AmbiguousLaunch {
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
        let drain_timeout = self.effective_stdout_drain_timeout();
        let pid = process_id.to_string();

        tokio::task::spawn_blocking(move || {
            if let Some(entry) = entry {
                let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());
                match entry.exit_state_snapshot() {
                    EntryExitState::ConfirmedExit(cached) => {
                        if let Err(reason) = persist_confirmed_exit_tombstone(
                            &state_file_lock,
                            state_dir.as_deref(),
                            &pid,
                            &cached,
                            "probe_status_retry",
                        ) {
                            return Ok(ProcessProbeState::Unknown { reason });
                        }
                        drop(child);
                        entry.close_stdin();
                        transport_map
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&pid);
                        verified_cancelling
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&pid);
                        return Ok(cached.probe_state);
                    }
                    EntryExitState::GroupExitedPendingDrain { status } => {
                        let record = match classify_and_cache_group_exit(
                            &entry,
                            &pid,
                            status,
                            &clock,
                            "process exited after cancellation",
                            drain_timeout,
                        ) {
                            ExitClassifyResult::DrainIncomplete(reason) => {
                                return Ok(ProcessProbeState::Unknown { reason });
                            }
                            ExitClassifyResult::Confirmed(rec) => rec,
                        };
                        if let Err(reason) = persist_confirmed_exit_tombstone(
                            &state_file_lock,
                            state_dir.as_deref(),
                            &pid,
                            &record,
                            "probe_status_after_drain",
                        ) {
                            return Ok(ProcessProbeState::Unknown { reason });
                        }
                        drop(child);
                        entry.close_stdin();
                        transport_map
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&pid);
                        verified_cancelling
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&pid);
                        return Ok(record.probe_state);
                    }
                    EntryExitState::Live => {}
                }
                let pgid = entry.pgid();
                let (reaped_status, probe_unavailable) =
                    if let Some(status) = child.reaped_status() {
                        (Some(status), false)
                    } else {
                        let probe = entry.probe_unreaped_group_state();
                        if can_reap_unreaped_leader(probe) {
                            match child.try_wait() {
                                Ok(status) => (status, false),
                                Err(err) => {
                                    return Ok(ProcessProbeState::Unknown {
                                        reason: format!("failed to probe process `{pid}`: {err}"),
                                    });
                                }
                            }
                        } else {
                            (None, probe == UnreapedGroupProbe::Unavailable)
                        }
                    };
                return match reaped_status {
                    None => {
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
                                });
                            match shutdown_finished_acp_entry(
                                &entry,
                                &pid,
                                &outcome,
                                tombstone_ctx,
                                &clock,
                                drain_timeout,
                            ) {
                                FinishedAcpShutdown::Confirmed(record) => {
                                    transport_map
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .remove(&pid);
                                    verified_cancelling
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .remove(&pid);
                                    Ok(record.probe_state)
                                }
                                FinishedAcpShutdown::StillRunning => Ok(ProcessProbeState::Running),
                                FinishedAcpShutdown::Failed(reason) => {
                                    Ok(ProcessProbeState::Unknown { reason })
                                }
                            }
                        } else if probe_unavailable {
                            // Do not reap the leader when non-reaping process-group inspection is
                            // unavailable: reaping would irreversibly unpin `pgid` if descendants
                            // survive. Report `Unknown` (fail-closed) rather than falsely claiming
                            // `Running` so callers can escalate to cancel/force_kill while `pgid`
                            // stays POSIX-pinned.
                            Ok(ProcessProbeState::Unknown {
                                reason: format!(
                                    "non-reaping process group inspection is unavailable for `{pid}` (pgid {pgid}); keeping leader unreaped so process group remains safely terminable"
                                ),
                            })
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
                    Some(status) => match signal_process_group(pgid, "0") {
                        Some(true) => Ok(ProcessProbeState::Unknown {
                            reason: format!(
                                "leader process for `{pid}` was already reaped while process group {pgid} still exists; cannot verify group identity"
                            ),
                        }),
                        None => Ok(ProcessProbeState::Unknown {
                            reason: format!(
                                "failed to verify process group {pgid} exit for `{pid}`"
                            ),
                        }),
                        Some(false) => {
                            let record = match classify_and_cache_group_exit(
                                &entry,
                                &pid,
                                status,
                                &clock,
                                "process exited after cancellation",
                                drain_timeout,
                            ) {
                                ExitClassifyResult::DrainIncomplete(reason) => {
                                    return Ok(ProcessProbeState::Unknown { reason });
                                }
                                ExitClassifyResult::Confirmed(rec) => rec,
                            };
                            // Persist exit tombstone while still holding `entry.child` (strict
                            // lock order `entry.child -> state_file_lock`) and BEFORE removing
                            // from `children`, so a racing `force_kill` cannot overwrite the
                            // natural outcome and a persistence error preserves live state.
                            if let Err(reason) = persist_confirmed_exit_tombstone(
                                &state_file_lock,
                                state_dir.as_deref(),
                                &pid,
                                &record,
                                "probe_status",
                            ) {
                                return Ok(ProcessProbeState::Unknown { reason });
                            }
                            drop(child);
                            entry.close_stdin();
                            transport_map
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&pid);
                            verified_cancelling
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&pid);
                            Ok(record.probe_state)
                        }
                    },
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
        let drain_timeout = self.effective_stdout_drain_timeout();
        let pid = process_id.to_string();

        tokio::task::spawn_blocking(move || {
            if let Some(entry) = entry {
                let pgid = entry.pgid();
                {
                    let mut child = entry.child.lock().unwrap_or_else(|e| e.into_inner());
                    match entry.exit_state_snapshot() {
                        EntryExitState::ConfirmedExit(cached) => {
                            if let Err(reason) = persist_confirmed_exit_tombstone(
                                &state_file_lock,
                                state_dir.as_deref(),
                                &pid,
                                &cached,
                                "graceful_cancel_retry",
                            ) {
                                return Ok(GracefulCancelResult::ProbeFailed { reason });
                            }
                            drop(child);
                            entry.close_stdin();
                            transport_map
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&pid);
                            verified_cancelling
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&pid);
                            return Ok(GracefulCancelResult::AlreadyExited {
                                outcome: Some(cached.terminal_outcome),
                                detail: cached.detail,
                            });
                        }
                        EntryExitState::GroupExitedPendingDrain { status } => {
                            let record = match classify_and_cache_group_exit(
                                &entry,
                                &pid,
                                status,
                                &clock,
                                "exited with",
                                drain_timeout,
                            ) {
                                ExitClassifyResult::DrainIncomplete(reason) => {
                                    return Ok(GracefulCancelResult::ProbeFailed { reason });
                                }
                                ExitClassifyResult::Confirmed(rec) => rec,
                            };
                            if let Err(reason) = persist_confirmed_exit_tombstone(
                                &state_file_lock,
                                state_dir.as_deref(),
                                &pid,
                                &record,
                                "graceful_cancel_after_drain",
                            ) {
                                return Ok(GracefulCancelResult::ProbeFailed { reason });
                            }
                            drop(child);
                            entry.close_stdin();
                            transport_map
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&pid);
                            verified_cancelling
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&pid);
                            return Ok(GracefulCancelResult::AlreadyExited {
                                outcome: Some(record.terminal_outcome),
                                detail: record.detail,
                            });
                        }
                        EntryExitState::Live => {}
                    }
                    let mut leader_alive_for_stdin = true;
                    let already_reaped = if let Some(status) = child.reaped_status() {
                        Some(status)
                    } else {
                        let probe = entry.probe_unreaped_group_state();
                        if can_reap_unreaped_leader(probe) {
                            match child.try_wait() {
                                Ok(status) => status,
                                Err(err) => {
                                    return Ok(GracefulCancelResult::ProbeFailed {
                                        reason: format!("try_wait failed: {err}"),
                                    });
                                }
                            }
                        } else {
                            if probe == UnreapedGroupProbe::LeaderZombieGroupAlive {
                                // Keep the zombie leader unreaped so `pgid` stays POSIX-pinned
                                // for `SIGTERM` delivery to surviving descendants.
                                leader_alive_for_stdin = false;
                            }
                            None
                        }
                    };
                    if let Some(status) = already_reaped {
                        match signal_process_group(pgid, "0") {
                            Some(false) => {
                                let record = match classify_and_cache_group_exit(
                                    &entry,
                                    &pid,
                                    status,
                                    &clock,
                                    "exited with",
                                    drain_timeout,
                                ) {
                                    ExitClassifyResult::DrainIncomplete(reason) => {
                                        return Ok(GracefulCancelResult::ProbeFailed { reason });
                                    }
                                    ExitClassifyResult::Confirmed(rec) => rec,
                                };
                                if let Err(reason) = persist_confirmed_exit_tombstone(
                                    &state_file_lock,
                                    state_dir.as_deref(),
                                    &pid,
                                    &record,
                                    "graceful_cancel_initial",
                                ) {
                                    return Ok(GracefulCancelResult::ProbeFailed { reason });
                                }
                                drop(child);
                                entry.close_stdin();
                                transport_map
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&pid);
                                verified_cancelling
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&pid);
                                return Ok(GracefulCancelResult::AlreadyExited {
                                    outcome: Some(record.terminal_outcome),
                                    detail: record.detail,
                                });
                            }
                            Some(true) => {
                                // Leader is already reaped: NEVER send `SIGTERM` to a potentially
                                // reused PGID; fail closed.
                                return Ok(GracefulCancelResult::ProbeFailed {
                                    reason: format!(
                                        "leader process for `{pid}` was already reaped while process group {pgid} still exists; refusing to signal potentially reused PGID"
                                    ),
                                });
                            }
                            None => {
                                return Ok(GracefulCancelResult::ProbeFailed {
                                    reason: format!(
                                        "failed to verify process group {pgid} exit for `{pid}`"
                                    ),
                                });
                            }
                        }
                    }

                    // If the ACP `session/prompt` turn already finished naturally while the
                    // persistent stdio server (or its process group) stayed alive, tear down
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
                        let tombstone_ctx = state_dir.as_deref().map(|dir| ForceKillTombstoneCtx {
                            state_file_lock: &state_file_lock,
                            state_dir: dir,
                        });
                        match shutdown_finished_acp_entry(
                            &entry,
                            &pid,
                            &po,
                            tombstone_ctx,
                            &clock,
                            drain_timeout,
                        ) {
                            FinishedAcpShutdown::Confirmed(record) => {
                                transport_map
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&pid);
                                verified_cancelling
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&pid);
                                return Ok(GracefulCancelResult::AlreadyExited {
                                    outcome: Some(record.terminal_outcome),
                                    detail: record.detail,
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

                    // Queue the non-blocking ACP `session/cancel` notification first when the
                    // leader is still alive, give `agy acp --stdio` a bounded grace window to
                    // process `session/cancel` cleanly, and only escalate to `SIGTERM` if the
                    // process has not finished cancelling within `ACP_CANCEL_NOTIFY_GRACE`.
                    let stdin_sent = if leader_alive_for_stdin {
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
                                    });
                                match shutdown_finished_acp_entry(
                                    &entry,
                                    &pid,
                                    &effective,
                                    tombstone_ctx,
                                    &clock,
                                    drain_timeout,
                                ) {
                                    FinishedAcpShutdown::Confirmed(record) => {
                                        transport_map
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .remove(&pid);
                                        verified_cancelling
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .remove(&pid);
                                        return Ok(GracefulCancelResult::AlreadyExited {
                                            outcome: Some(record.terminal_outcome),
                                            detail: record.detail,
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
                                let exited_status = match entry.exit_state_snapshot() {
                                    EntryExitState::ConfirmedExit(cached) => {
                                        if let Err(reason) = persist_confirmed_exit_tombstone(
                                            &state_file_lock,
                                            state_dir.as_deref(),
                                            &pid,
                                            &cached,
                                            "graceful_cancel_loop_cached",
                                        ) {
                                            return Ok(GracefulCancelResult::ProbeFailed {
                                                reason,
                                            });
                                        }
                                        drop(c);
                                        entry.close_stdin();
                                        transport_map
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .remove(&pid);
                                        verified_cancelling
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .remove(&pid);
                                        return Ok(GracefulCancelResult::AlreadyExited {
                                            outcome: Some(cached.terminal_outcome),
                                            detail: cached.detail,
                                        });
                                    }
                                    EntryExitState::GroupExitedPendingDrain { status } => {
                                        Some(status)
                                    }
                                    EntryExitState::Live => {
                                        let loop_reaped = if let Some(status) = c.reaped_status() {
                                            Some(status)
                                        } else if can_reap_unreaped_leader(
                                            entry.probe_unreaped_group_state(),
                                        ) {
                                            match c.try_wait() {
                                                Ok(status) => status,
                                                Err(err) => {
                                                    return Ok(GracefulCancelResult::ProbeFailed {
                                                        reason: format!("try_wait failed: {err}"),
                                                    });
                                                }
                                            }
                                        } else {
                                            None
                                        };
                                        if let Some(status) = loop_reaped {
                                            match signal_process_group(pgid, "0") {
                                                Some(false) => Some(status),
                                                Some(true) => {
                                                    return Ok(GracefulCancelResult::ProbeFailed {
                                                        reason: format!(
                                                            "leader process for `{pid}` was already reaped while process group {pgid} still exists; refusing to signal potentially reused PGID"
                                                        ),
                                                    });
                                                }
                                                None => {
                                                    return Ok(GracefulCancelResult::ProbeFailed {
                                                        reason: format!(
                                                            "failed to verify process group {pgid} exit for `{pid}`"
                                                        ),
                                                    });
                                                }
                                            }
                                        } else {
                                            None
                                        }
                                    }
                                };
                                if let Some(status) = exited_status {
                                    let record = match classify_and_cache_group_exit(
                                        &entry,
                                        &pid,
                                        status,
                                        &clock,
                                        "exited after session/cancel",
                                        drain_timeout,
                                    ) {
                                        ExitClassifyResult::DrainIncomplete(reason) => {
                                            return Ok(GracefulCancelResult::ProbeFailed {
                                                reason,
                                            });
                                        }
                                        ExitClassifyResult::Confirmed(rec) => rec,
                                    };
                                    if let Err(reason) = persist_confirmed_exit_tombstone(
                                        &state_file_lock,
                                        state_dir.as_deref(),
                                        &pid,
                                        &record,
                                        "graceful_cancel_loop",
                                    ) {
                                        return Ok(GracefulCancelResult::ProbeFailed { reason });
                                    }
                                    drop(c);
                                    entry.close_stdin();
                                    transport_map
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .remove(&pid);
                                    verified_cancelling
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .remove(&pid);
                                    return Ok(GracefulCancelResult::AlreadyExited {
                                        outcome: Some(record.terminal_outcome),
                                        detail: record.detail,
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
                                    });
                                match shutdown_finished_acp_entry(
                                    &entry,
                                    &pid,
                                    &effective,
                                    tombstone_ctx,
                                    &clock,
                                    drain_timeout,
                                ) {
                                    FinishedAcpShutdown::Confirmed(record) => {
                                        transport_map
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .remove(&pid);
                                        verified_cancelling
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .remove(&pid);
                                        return Ok(GracefulCancelResult::AlreadyExited {
                                            outcome: Some(record.terminal_outcome),
                                            detail: record.detail,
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
                        let exited_status = match entry.exit_state_snapshot() {
                            EntryExitState::ConfirmedExit(cached) => {
                                if let Err(reason) = persist_confirmed_exit_tombstone(
                                    &state_file_lock,
                                    state_dir.as_deref(),
                                    &pid,
                                    &cached,
                                    "graceful_cancel_post_grace_cached",
                                ) {
                                    return Ok(GracefulCancelResult::ProbeFailed { reason });
                                }
                                drop(c);
                                entry.close_stdin();
                                transport_map
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&pid);
                                verified_cancelling
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&pid);
                                return Ok(GracefulCancelResult::AlreadyExited {
                                    outcome: Some(cached.terminal_outcome),
                                    detail: cached.detail,
                                });
                            }
                            EntryExitState::GroupExitedPendingDrain { status } => Some(status),
                            EntryExitState::Live => {
                                let post_grace_reaped = if let Some(status) = c.reaped_status() {
                                    Some(status)
                                } else if can_reap_unreaped_leader(
                                    entry.probe_unreaped_group_state(),
                                ) {
                                    match c.try_wait() {
                                        Ok(status) => status,
                                        Err(err) => {
                                            return Ok(GracefulCancelResult::ProbeFailed {
                                                reason: format!("try_wait failed: {err}"),
                                            });
                                        }
                                    }
                                } else {
                                    None
                                };
                                if let Some(status) = post_grace_reaped {
                                    match signal_process_group(pgid, "0") {
                                        Some(false) => Some(status),
                                        Some(true) => {
                                            return Ok(GracefulCancelResult::ProbeFailed {
                                                reason: format!(
                                                    "leader process for `{pid}` was already reaped while process group {pgid} still exists; refusing to signal potentially reused PGID"
                                                ),
                                            });
                                        }
                                        None => {
                                            return Ok(GracefulCancelResult::ProbeFailed {
                                                reason: format!(
                                                    "failed to verify process group {pgid} exit for `{pid}`"
                                                ),
                                            });
                                        }
                                    }
                                } else {
                                    None
                                }
                            }
                        };
                        if let Some(status) = exited_status {
                            let record = match classify_and_cache_group_exit(
                                &entry,
                                &pid,
                                status,
                                &clock,
                                "exited after session/cancel",
                                drain_timeout,
                            ) {
                                ExitClassifyResult::DrainIncomplete(reason) => {
                                    return Ok(GracefulCancelResult::ProbeFailed { reason });
                                }
                                ExitClassifyResult::Confirmed(rec) => rec,
                            };
                            if let Err(reason) = persist_confirmed_exit_tombstone(
                                &state_file_lock,
                                state_dir.as_deref(),
                                &pid,
                                &record,
                                "graceful_cancel_post_grace",
                            ) {
                                return Ok(GracefulCancelResult::ProbeFailed { reason });
                            }
                            drop(c);
                            entry.close_stdin();
                            transport_map
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&pid);
                            verified_cancelling
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&pid);
                            return Ok(GracefulCancelResult::AlreadyExited {
                                outcome: Some(record.terminal_outcome),
                                detail: record.detail,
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
                                        let record = match classify_and_cache_group_exit(
                                            &entry,
                                            &pid,
                                            status,
                                            &clock,
                                            "exited with",
                                            drain_timeout,
                                        ) {
                                            ExitClassifyResult::DrainIncomplete(reason) => {
                                                drop(child);
                                                return Ok(GracefulCancelResult::ProbeFailed {
                                                    reason,
                                                });
                                            }
                                            ExitClassifyResult::Confirmed(rec) => rec,
                                        };
                                        if let Err(reason) = persist_confirmed_exit_tombstone(
                                            &state_file_lock,
                                            state_dir.as_deref(),
                                            &pid,
                                            &record,
                                            "graceful_cancel_sigterm_esrch",
                                        ) {
                                            drop(child);
                                            return Ok(GracefulCancelResult::ProbeFailed {
                                                reason,
                                            });
                                        }
                                        drop(child);
                                        entry.close_stdin();
                                        transport_map
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .remove(&pid);
                                        verified_cancelling
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .remove(&pid);
                                        return Ok(GracefulCancelResult::AlreadyExited {
                                            outcome: Some(record.terminal_outcome),
                                            detail: record.detail,
                                        });
                                    }
                                    Some(true) => {
                                        // Leader is now reaped while `pgid` still exists: fail
                                        // closed rather than escalating to a force-kill against a
                                        // potentially reused PGID.
                                        drop(child);
                                        return Ok(GracefulCancelResult::ProbeFailed {
                                            reason: format!(
                                                "leader process for `{pid}` was reaped while process group {pgid} still exists; refusing to signal potentially reused PGID"
                                            ),
                                        });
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
        let drain_timeout = self.effective_stdout_drain_timeout();
        let pid = process_id.to_string();

        let result = tokio::task::spawn_blocking(move || {
            if let Some(entry) = entry {
                let tombstone_ctx = state_dir.as_deref().map(|dir| ForceKillTombstoneCtx {
                    state_file_lock: &state_file_lock,
                    state_dir: dir,
                });
                let res = force_kill_managed_entry(
                    &entry,
                    &pid,
                    tombstone_ctx,
                    &clock,
                    true,
                    "exited_cancelled",
                    None,
                    true,
                    drain_timeout,
                );
                if matches!(
                    res,
                    ForceKillResult::ConfirmedKilled { .. }
                        | ForceKillResult::AlreadyTerminal { .. }
                ) {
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
                if let Some(ref exited) = record.exited_outcome {
                    verified_cancelling
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&pid);
                    let (outcome, detail) = tombstone_to_terminal_outcome(exited);
                    return Ok(match outcome {
                        natural @ (TerminalOutcome::Completed | TerminalOutcome::Failed) => {
                            ForceKillResult::AlreadyTerminal {
                                outcome: natural,
                                detail: Some(detail),
                            }
                        }
                        TerminalOutcome::Cancelled => ForceKillResult::ConfirmedKilled {
                            detail: Some(detail),
                        },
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
        match &result {
            ForceKillResult::ConfirmedKilled { .. } => {
                entry.state = ProcessProbeState::ExitedCancelled {
                    reason: Some("force killed".to_string()),
                };
            }
            ForceKillResult::AlreadyTerminal { outcome, detail } => {
                entry.state = match outcome {
                    TerminalOutcome::Completed => ProcessProbeState::ExitedSuccess {
                        summary: detail.clone(),
                    },
                    TerminalOutcome::Failed => ProcessProbeState::ExitedFailure {
                        reason: detail
                            .clone()
                            .unwrap_or_else(|| "already failed".to_string()),
                    },
                    TerminalOutcome::Cancelled => ProcessProbeState::ExitedCancelled {
                        reason: detail.clone(),
                    },
                };
            }
            ForceKillResult::StillAlive { .. } | ForceKillResult::Unknown { .. } => {}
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
        struct ReleaseGateGuard(PostHandshakeStdoutGate);
        impl Drop for ReleaseGateGuard {
            fn drop(&mut self) {
                self.0.release();
            }
        }

        // Gate the stdout drain thread right after `session/new` so the child process emits a
        // final JSON-RPC error frame and exits 0 BEFORE the reader processes the pipe buffer.
        let gate = PostHandshakeStdoutGate::new();
        let _gate_guard = ReleaseGateGuard(gate.clone());
        let transport =
            Arc::new(StdAcpProcessTransport::new().with_post_handshake_stdout_gate(gate.clone()));
        let spec = test_acp_launch_spec(
            "exec-delayed-err",
            "printf '{\"jsonrpc\":\"2.0\",\"id\":3,\"error\":{\"code\":-32000,\"message\":\"delayed prompt failure\"}}\\n'; exit 0",
        );

        let receipt = transport.spawn(spec).await.expect("spawn succeeds");
        let gate_wait = gate.clone();
        let reached = tokio::task::spawn_blocking(move || {
            gate_wait.wait_until_reached(Duration::from_secs(2))
        })
        .await
        .unwrap();
        assert!(
            reached,
            "stdout reader thread must reach post-handshake gate"
        );

        // Wait deterministically for the child process and its process group to exit while the
        // stdout reader thread is still paused at the gate.
        let entry = transport
            .get_child(&receipt.process_id)
            .expect("live entry tracked");
        let pgid = entry.pgid();
        let exit_deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let leader_exited = matches!(entry.child.lock().unwrap().try_wait(), Ok(Some(_)));
            if leader_exited && signal_process_group(pgid, "0") == Some(false) {
                break;
            }
            assert!(
                Instant::now() < exit_deadline,
                "timed out waiting for child process group to exit"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Launch `probe_status` and wait deterministically (off the Tokio runtime thread so
        // `probe_task` is polled on `current_thread` tests) until it is blocked waiting on stdout
        // drain before releasing the gate.
        let t_probe = Arc::clone(&transport);
        let pid_probe = receipt.process_id.clone();
        let probe_task = tokio::spawn(async move { t_probe.probe_status(&pid_probe).await });
        let drain_wait = Arc::clone(&entry.stdout_drain);
        let waiter_entered = tokio::task::spawn_blocking(move || {
            drain_wait.wait_until_waiter_entered(Duration::from_secs(2))
        })
        .await
        .unwrap();
        assert!(
            waiter_entered,
            "probe_status must wait on stdout drain before classifying exited child"
        );
        gate.release();

        let state = tokio::time::timeout(Duration::from_secs(3), probe_task)
            .await
            .expect("probe_status completes once stdout reader is released")
            .unwrap()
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
        // Emit > MAX_DRAIN_LINE_BYTES (2 MiB + 4 KiB) without a newline, then exit 0 without a
        // valid prompt response -> must fail closed instead of reporting ExitedSuccess.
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
    async fn std_transport_tolerates_oversized_intermediate_notification_when_prompt_succeeds() {
        let transport = StdAcpProcessTransport::new();
        // Emit an oversized (>2 MiB) newline-terminated notification line while the turn is
        // running, followed by a valid `session/prompt` `end_turn` response: must NOT kill the
        // healthy turn and must finish cleanly with `ExitedSuccess`.
        let oversize_kb = (MAX_DRAIN_LINE_BYTES / 1024) + 4;
        let post_prompt = format!(
            "dd if=/dev/zero bs=1024 count={oversize_kb} 2>/dev/null | tr '\\0' 'N'; \
             printf '\\n{{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{{\"stopReason\":\"end_turn\"}}}}\\n'; \
             exit 0"
        );
        let spec = test_acp_launch_spec("exec-oversized-nonfatal", &post_prompt);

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
                "timed out waiting for non-fatal oversized notification child"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        };

        assert!(
            matches!(terminal, ProcessProbeState::ExitedSuccess { .. }),
            "oversized intermediate notification must not fail a turn that returns end_turn, got: {terminal:?}"
        );
    }

    #[test]
    fn stdout_drain_state_reports_panicked_reader_instead_of_clean_drain() {
        let drain = StdoutDrainState::new();
        let drain_bg = Arc::clone(&drain);
        let handle = std::thread::Builder::new()
            .name("test-panicking-stdout-reader".to_string())
            .spawn(move || {
                let _guard = StdoutDrainFinishGuard(drain_bg);
                panic!("simulated stdout reader panic");
            })
            .expect("spawn test thread");
        drain.set_handle(handle);

        assert_eq!(
            drain.wait_finished(Duration::from_secs(2)),
            StdoutDrainWaitResult::Panicked,
            "panicked stdout reader must NEVER report Clean drain"
        );
        // Subsequent checks after the handle has been joined must still report Panicked.
        assert_eq!(
            drain.wait_finished(Duration::from_millis(10)),
            StdoutDrainWaitResult::Panicked
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn std_transport_preserves_uncertainty_on_drain_timeout_during_cancel_until_end_turn_parsed()
     {
        struct ReleaseGateGuard(PostHandshakeStdoutGate);
        impl Drop for ReleaseGateGuard {
            fn drop(&mut self) {
                self.0.release();
            }
        }

        let state_dir = tempfile::tempdir().expect("temp state dir");
        let gate = PostHandshakeStdoutGate::new();
        let _gate_guard = ReleaseGateGuard(gate.clone());
        let transport = StdAcpProcessTransport::with_state_dir(state_dir.path())
            .with_post_handshake_stdout_gate(gate.clone())
            .with_stdout_drain_timeout(Duration::from_millis(50));

        // Child emits an unterminated `end_turn` response and exits 0 while the stdout reader is
        // blocked at the gate.
        let spec = test_acp_launch_spec(
            "exec-cancel-drain-timeout",
            "printf '%s' '{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"stopReason\":\"end_turn\"}}'; exit 0",
        );
        let receipt = transport.spawn(spec).await.expect("spawn succeeds");
        let gate_wait = gate.clone();
        let reached = tokio::task::spawn_blocking(move || {
            gate_wait.wait_until_reached(Duration::from_secs(2))
        })
        .await
        .unwrap();
        assert!(reached);

        let entry = transport
            .get_child(&receipt.process_id)
            .expect("live entry tracked");
        let pgid = entry.pgid();
        let exit_deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let leader_exited = matches!(entry.child.lock().unwrap().try_wait(), Ok(Some(_)));
            if leader_exited && signal_process_group(pgid, "0") == Some(false) {
                break;
            }
            assert!(Instant::now() < exit_deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Simulate cancel already requested before exit drain completed: drain timeout MUST
        // preserve uncertainty (ProbeFailed / Unknown) and NOT persist `"exited_cancelled"`!
        entry.cancel_requested.store(true, Ordering::SeqCst);
        let cancel_res = transport
            .request_graceful_cancel(&receipt.process_id, "cancel during drain")
            .await
            .expect("graceful cancel returns ProbeFailed on drain timeout");
        assert!(
            matches!(cancel_res, GracefulCancelResult::ProbeFailed { ref reason } if reason.contains("before stdout reader finished draining")),
            "expected ProbeFailed on incomplete drain during cancel, got: {cancel_res:?}"
        );
        assert!(
            transport
                .cached_terminal_outcome(&receipt.process_id)
                .await
                .is_none(),
            "must NOT prematurely persist exited_cancelled before stdout drains"
        );
        let fk_res = transport
            .force_kill(&receipt.process_id)
            .await
            .expect("force_kill preserves uncertainty while drain is still blocked");
        assert!(
            matches!(fk_res, ForceKillResult::Unknown { ref reason } if reason.contains("before stdout reader finished draining")),
            "force_kill must not overwrite unread end_turn with cancelled, got: {fk_res:?}"
        );

        // Once the stdout reader finishes draining, the unterminated `end_turn` is parsed and
        // natural `Completed` is preserved!
        gate.release();
        let final_cancel = transport
            .request_graceful_cancel(&receipt.process_id, "retry after drain")
            .await
            .expect("cancel retry succeeds after drain");
        assert!(
            matches!(
                final_cancel,
                GracefulCancelResult::AlreadyExited {
                    outcome: Some(TerminalOutcome::Completed),
                    ..
                }
            ),
            "expected preserved Completed outcome after drain, got: {final_cancel:?}"
        );
        let cached = transport
            .cached_terminal_outcome(&receipt.process_id)
            .await
            .expect("persisted tombstone present");
        assert_eq!(cached.0, TerminalOutcome::Completed);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn std_transport_preserves_live_entry_when_tombstone_persistence_fails() {
        use std::os::unix::fs::PermissionsExt as _;
        use std::os::unix::process::CommandExt as _;

        struct RestoreDirPermsGuard(PathBuf);
        impl Drop for RestoreDirPermsGuard {
            fn drop(&mut self) {
                let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o700));
            }
        }

        struct KillDecoyGuard(Child);
        impl Drop for KillDecoyGuard {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }

        let state_dir = tempfile::tempdir().expect("temp state dir");
        let _perm_guard = RestoreDirPermsGuard(state_dir.path().to_path_buf());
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

        // Immediately corrupt the state file and revoke write permissions BEFORE polling so no
        // fixed sleep is needed regardless of how quickly the child exits.
        let original_bytes = std::fs::read(&state_file).expect("read original state file");
        std::fs::write(&state_file, b"{corrupt").expect("corrupt state file");
        let _ = std::fs::set_permissions(state_dir.path(), std::fs::Permissions::from_mode(0o500));

        // Poll boundedly until the child exits and triggers the tombstone persistence failure.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let failed_probe = loop {
            let st = transport
                .probe_status(&receipt.process_id)
                .await
                .expect("probe succeeds");
            if !matches!(st, ProcessProbeState::Running) {
                break st;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for child exit to hit tombstone persistence failure"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert!(
            matches!(failed_probe, ProcessProbeState::Unknown { ref reason } if reason.contains("failed to persist exit tombstone")),
            "expected Unknown reporting tombstone failure, got: {failed_probe:?}"
        );
        let retained_entry = transport
            .get_child(&receipt.process_id)
            .expect("live entry must be preserved when tombstone persistence fails");

        // Simulate OS PGID reuse by pointing the retained entry's PGID at an unrelated live
        // decoy process group. Subsequent retries of `probe_status`, `request_graceful_cancel`,
        // and `force_kill` MUST ONLY retry persistence and NEVER probe or signal the reused PGID!
        let mut decoy_cmd = Command::new("/bin/sh");
        decoy_cmd
            .args(["-c", "exec sleep 30"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0);
        let mut decoy = KillDecoyGuard(decoy_cmd.spawn().expect("spawn decoy process"));
        let decoy_pgid = decoy.0.id();
        retained_entry.pgid.store(decoy_pgid, Ordering::SeqCst);

        let retry_probe = transport
            .probe_status(&receipt.process_id)
            .await
            .expect("retry probe returns Unknown while corrupted");
        assert!(
            matches!(retry_probe, ProcessProbeState::Unknown { ref reason } if reason.contains("failed to persist exit tombstone")),
            "retry probe must not observe decoy PGID as Running, got: {retry_probe:?}"
        );
        let retry_cancel = transport
            .request_graceful_cancel(&receipt.process_id, "retry during persistence error")
            .await
            .expect("retry cancel returns ProbeFailed while corrupted");
        assert!(
            matches!(retry_cancel, GracefulCancelResult::ProbeFailed { ref reason } if reason.contains("failed to persist exit tombstone")),
            "retry cancel must not signal decoy PGID, got: {retry_cancel:?}"
        );
        let retry_kill = transport
            .force_kill(&receipt.process_id)
            .await
            .expect("retry force_kill returns Unknown while corrupted");
        assert!(
            matches!(retry_kill, ForceKillResult::Unknown { ref reason } if reason.contains("failed to persist exit tombstone")),
            "retry force_kill must not SIGKILL decoy PGID, got: {retry_kill:?}"
        );
        assert!(
            matches!(decoy.0.try_wait(), Ok(None)),
            "unrelated decoy process holding reused PGID MUST still be alive!"
        );

        // Restore storage and valid pre-exit state record; the next probe must succeed, persist
        // `"exited_success"` with the cached timestamp, evict the live entry, and STILL leave the
        // decoy PGID completely untouched.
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
        assert!(
            matches!(decoy.0.try_wait(), Ok(None)),
            "decoy process must remain alive after tombstone recovery"
        );

        // Simulate coordinator restart with a brand-new transport reading the persisted tombstone.
        let restarted = StdAcpProcessTransport::with_state_dir(state_dir.path());
        let cached = restarted
            .cached_terminal_outcome(&receipt.process_id)
            .await
            .expect("persisted tombstone must be readable after restart");
        assert_eq!(cached.0, TerminalOutcome::Completed);
    }

    #[tokio::test]
    async fn std_transport_spawn_blocking_panic_returns_ambiguous_launch() {
        let transport = StdAcpProcessTransport::new()
            .with_spawn_blocking_hook(Arc::new(|| panic!("simulated spawn_blocking panic")));
        let spec = ProcessLaunchSpec {
            binary: "/bin/sh".to_string(),
            args: vec!["-c".to_string(), "exit 0".to_string()],
            working_directory: None,
            env: Vec::new(),
            execution_id: ExecutionId::new("exec-spawn-panic").unwrap(),
            ticket_id: TicketId::new("ticket-spawn-panic").unwrap(),
            agent_id: AgentId::new("agent-spawn-panic").unwrap(),
            idempotency_key: "idem-spawn-panic".to_string(),
            prompt: "panic test".to_string(),
        };

        let err = transport
            .spawn(spec)
            .await
            .expect_err("panicking spawn_blocking task must return error");
        assert!(
            matches!(
                err,
                RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Antigravity,
                    ref message,
                } if message.contains("spawn task failed")
            ),
            "expected AmbiguousLaunch on spawn_blocking JoinError, got: {err:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn std_transport_force_kill_propagates_late_completed_outcome_instead_of_confirmed_killed()
     {
        struct ReleaseGateGuard(PostHandshakeStdoutGate);
        impl Drop for ReleaseGateGuard {
            fn drop(&mut self) {
                self.0.release();
            }
        }

        let state_dir = tempfile::tempdir().expect("temp state dir");
        let gate = PostHandshakeStdoutGate::new();
        let _gate_guard = ReleaseGateGuard(gate.clone());
        let transport = StdAcpProcessTransport::with_state_dir(state_dir.path())
            .with_post_handshake_stdout_gate(gate.clone())
            .with_stdout_drain_timeout(Duration::from_millis(50));

        // Child emits an unterminated `end_turn` response and exits 0 while the stdout reader is
        // blocked at the post-handshake gate.
        let spec = test_acp_launch_spec(
            "exec-fk-late-complete",
            "printf '%s' '{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"stopReason\":\"end_turn\"}}'; exit 0",
        );
        let receipt = transport.spawn(spec).await.expect("spawn succeeds");
        let gate_wait = gate.clone();
        let reached = tokio::task::spawn_blocking(move || {
            gate_wait.wait_until_reached(Duration::from_secs(2))
        })
        .await
        .unwrap();
        assert!(reached);

        let entry = transport
            .get_child(&receipt.process_id)
            .expect("live entry tracked");
        let pgid = entry.pgid();
        let exit_deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let leader_exited = matches!(entry.child.lock().unwrap().try_wait(), Ok(Some(_)));
            if leader_exited && signal_process_group(pgid, "0") == Some(false) {
                break;
            }
            assert!(Instant::now() < exit_deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // First force_kill while stdout drain is still blocked caches `GroupExitedPendingDrain`
        // and returns `Unknown` without persisting `exited_cancelled`.
        let blocked_fk = transport
            .force_kill(&receipt.process_id)
            .await
            .expect("force_kill succeeds with Unknown while drain is blocked");
        assert!(
            matches!(
                blocked_fk,
                ForceKillResult::Unknown { ref reason }
                    if reason.contains("before stdout reader finished draining")
            ),
            "expected Unknown while stdout drain is blocked, got: {blocked_fk:?}"
        );

        // Once the stdout reader drains the delayed `end_turn`, `force_kill` MUST persist
        // `Completed` and propagate `ForceKillResult::AlreadyTerminal { outcome: Completed }`
        // instead of `ConfirmedKilled`!
        gate.release();
        let final_fk = transport
            .force_kill(&receipt.process_id)
            .await
            .expect("force_kill succeeds after stdout drains");
        assert!(
            matches!(
                final_fk,
                ForceKillResult::AlreadyTerminal {
                    outcome: TerminalOutcome::Completed,
                    ..
                }
            ),
            "expected ForceKillResult::AlreadyTerminal(Completed), got: {final_fk:?}"
        );
        assert!(
            transport.get_child(&receipt.process_id).is_none(),
            "live entry should be evicted once Completed tombstone persists"
        );
        let cached = transport
            .cached_terminal_outcome(&receipt.process_id)
            .await
            .expect("persisted tombstone present");
        assert_eq!(cached.0, TerminalOutcome::Completed);

        // A subsequent `force_kill` hitting the persisted tombstone path MUST also report
        // `AlreadyTerminal(Completed)` rather than `ConfirmedKilled`.
        let repeat_fk = transport
            .force_kill(&receipt.process_id)
            .await
            .expect("repeat force_kill succeeds");
        assert!(
            matches!(
                repeat_fk,
                ForceKillResult::AlreadyTerminal {
                    outcome: TerminalOutcome::Completed,
                    ..
                }
            ),
            "expected persisted tombstone force_kill to report AlreadyTerminal(Completed), got: {repeat_fk:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shutdown_finished_acp_entry_holds_child_lock_and_never_signals_reused_pgid() {
        use std::os::unix::process::CommandExt as _;

        struct KillDecoyGuard(Child);
        impl Drop for KillDecoyGuard {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }

        let transport = StdAcpProcessTransport::new();
        let spec = test_acp_launch_spec(
            "exec-shutdown-pgid-race",
            "printf '{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"stopReason\":\"end_turn\"}}\\n'; exec sleep 30",
        );
        let receipt = transport.spawn(spec).await.expect("spawn succeeds");
        let entry = transport
            .get_child(&receipt.process_id)
            .expect("live entry tracked");

        // Wait deterministically for the `end_turn` response to be recorded while the child is
        // still running.
        let outcome_deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if entry.prompt_outcome.lock().unwrap().is_some() {
                break;
            }
            assert!(Instant::now() < outcome_deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Spawn an unrelated decoy process group whose PGID will simulate OS PGID reuse once our
        // real child exits.
        let mut decoy_cmd = Command::new("/bin/sh");
        decoy_cmd
            .args(["-c", "exec sleep 30"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0);
        let mut decoy = KillDecoyGuard(decoy_cmd.spawn().expect("spawn decoy process"));
        let decoy_pgid = decoy.0.id();

        // Hold `entry.child` across simulating a concurrent probe confirming exit + OS PGID reuse,
        // while a concurrent `shutdown_finished_acp_entry` call attempts to shut down the entry.
        let child_guard = entry.child.lock().unwrap();
        let entry_bg = Arc::clone(&entry);
        let pid_bg = receipt.process_id.clone();
        let clock_bg: Arc<dyn RuntimeClock> = Arc::new(TokioClock::new());
        let outcome = PromptTurnOutcome::Completed {
            summary: Some("acp prompt finished (end_turn)".to_string()),
        };
        let (entered_tx, entered_rx) = mpsc::channel();
        let shutdown_thread = std::thread::spawn(move || {
            let _ = entered_tx.send(());
            shutdown_finished_acp_entry(
                &entry_bg,
                &pid_bg,
                &outcome,
                None,
                &clock_bg,
                STDOUT_DRAIN_JOIN_TIMEOUT,
            )
        });
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("shutdown thread started");

        // Reap the original child while still holding `entry.child`, transition `exit_state` to
        // `ConfirmedExit`, and point `entry.pgid` at `decoy_pgid`.
        let mut child_guard = child_guard;
        let orig_pgid = entry.pgid();
        let _ = signal_process_group(orig_pgid, "KILL");
        let _ = child_guard.kill();
        let _ = child_guard.wait();
        let cached = ConfirmedExitRecord::from_prompt_outcome(
            PromptTurnOutcome::Completed {
                summary: Some("acp prompt finished (end_turn)".to_string()),
            },
            Utc::now(),
            None,
        );
        *entry.exit_state.lock().unwrap() = EntryExitState::ConfirmedExit(cached);
        entry.pgid.store(decoy_pgid, Ordering::SeqCst);

        // Release `entry.child` so `shutdown_finished_acp_entry` proceeds: it MUST observe
        // `ConfirmedExit` and NEVER send `SIGTERM` to `decoy_pgid`.
        drop(child_guard);

        let res = shutdown_thread.join().expect("shutdown thread joined");
        assert!(
            matches!(
                res,
                FinishedAcpShutdown::Confirmed(ref rec)
                    if rec.terminal_outcome == TerminalOutcome::Completed
            ),
            "expected Confirmed(Completed), got: {res:?}"
        );
        assert!(
            matches!(decoy.0.try_wait(), Ok(None)),
            "unrelated decoy process holding reused PGID MUST remain alive after shutdown_finished_acp_entry"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn std_transport_force_kill_drains_late_end_turn_written_before_sigkill() {
        struct ReleaseGateGuard(PostHandshakeStdoutGate);
        impl Drop for ReleaseGateGuard {
            fn drop(&mut self) {
                self.0.release();
            }
        }

        let state_dir = tempfile::tempdir().expect("temp state dir");
        let marker_dir = tempfile::tempdir().expect("temp marker dir");
        let marker_path = marker_dir.path().join("end_turn_written");
        let gate = PostHandshakeStdoutGate::new();
        let _gate_guard = ReleaseGateGuard(gate.clone());
        let transport = Arc::new(
            StdAcpProcessTransport::with_state_dir(state_dir.path())
                .with_post_handshake_stdout_gate(gate.clone())
                .with_stdout_drain_timeout(Duration::from_secs(2)),
        );

        // Live child flushes `end_turn` in a subshell (so bytes are in the stdout pipe buffer),
        // writes a marker file, and stays alive (`exec sleep 30`) while stdout drain is gated.
        let post_prompt = format!(
            "(printf '{{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{{\"stopReason\":\"end_turn\"}}}}\\n'); \
             printf 'ready\\n' > '{}'; \
             exec sleep 30",
            marker_path.display()
        );
        let spec = test_acp_launch_spec("exec-fk-live-late-end-turn", &post_prompt);
        let receipt = transport.spawn(spec).await.expect("spawn succeeds");

        let gate_wait = gate.clone();
        let reached = tokio::task::spawn_blocking(move || {
            gate_wait.wait_until_reached(Duration::from_secs(2))
        })
        .await
        .unwrap();
        assert!(reached, "stdout reader must pause at post-handshake gate");

        let marker_deadline = Instant::now() + Duration::from_secs(2);
        while !marker_path.exists() {
            assert!(
                Instant::now() < marker_deadline,
                "timed out waiting for live child to flush end_turn before SIGKILL"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let entry = transport
            .get_child(&receipt.process_id)
            .expect("live entry tracked");
        assert!(
            !entry.child.lock().unwrap().is_reaped(),
            "child must still be live and unreaped before force_kill runs"
        );
        assert!(
            entry.prompt_outcome.lock().unwrap().is_none(),
            "end_turn must still be unread while stdout drain gate is held"
        );

        // Run `force_kill` against the live child: it MUST send SIGKILL, reap the child, and
        // then wait on bounded `stdout_drain` before snapshotting `prompt_outcome`.
        let t_fk = Arc::clone(&transport);
        let pid_fk = receipt.process_id.clone();
        let fk_task = tokio::spawn(async move { t_fk.force_kill(&pid_fk).await });

        let drain_wait = Arc::clone(&entry.stdout_drain);
        let waiter_entered = tokio::task::spawn_blocking(move || {
            drain_wait.wait_until_waiter_entered(Duration::from_secs(2))
        })
        .await
        .unwrap();
        assert!(
            waiter_entered,
            "force_kill_managed_entry must wait on stdout_drain after SIGKILL before classifying outcome"
        );

        // Release the stdout gate DURING the post-SIGKILL drain wait so the unread `end_turn`
        // frame is parsed and preserved as `ForceKillResult::AlreadyTerminal(Completed)`.
        gate.release();

        let fk_result = tokio::time::timeout(Duration::from_secs(3), fk_task)
            .await
            .expect("force_kill completes once stdout drain finishes")
            .unwrap()
            .expect("force_kill succeeds");
        assert!(
            matches!(
                fk_result,
                ForceKillResult::AlreadyTerminal {
                    outcome: TerminalOutcome::Completed,
                    ..
                }
            ),
            "expected ForceKillResult::AlreadyTerminal(Completed) after post-SIGKILL drain, got: {fk_result:?}"
        );
        assert!(
            transport.get_child(&receipt.process_id).is_none(),
            "live entry should be evicted once Completed tombstone persists"
        );
        let cached = transport
            .cached_terminal_outcome(&receipt.process_id)
            .await
            .expect("persisted tombstone present");
        assert_eq!(cached.0, TerminalOutcome::Completed);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn reaped_leader_never_signals_pgid_in_shutdown_cancel_or_force_kill() {
        use std::os::unix::process::CommandExt as _;

        struct KillDecoyGuard(Child);
        impl Drop for KillDecoyGuard {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }

        let transport = StdAcpProcessTransport::new();
        let spec = test_acp_launch_spec("exec-reaped-leader-pgid-guard", "exec sleep 30");
        let receipt = transport.spawn(spec).await.expect("spawn succeeds");
        let entry = transport
            .get_child(&receipt.process_id)
            .expect("live entry tracked");

        // Spawn an unrelated decoy process group whose PGID simulates OS PGID reuse after our
        // original leader has already been reaped.
        let mut decoy_cmd = Command::new("/bin/sh");
        decoy_cmd
            .args(["-c", "exec sleep 30"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0);
        let mut decoy = KillDecoyGuard(decoy_cmd.spawn().expect("spawn decoy process"));
        let decoy_pgid = decoy.0.id();

        // Terminate and reap the original leader while deliberately leaving `entry.exit_state`
        // as `EntryExitState::Live`, then redirect `entry.pgid` to `decoy_pgid`.
        {
            let mut child_guard = entry.child.lock().unwrap();
            let orig_pgid = entry.pgid();
            let _ = signal_process_group(orig_pgid, "KILL");
            let _ = child_guard.kill();
            let _ = child_guard.wait();
            assert!(
                child_guard.is_reaped(),
                "original leader must be marked reaped"
            );
        }
        assert!(matches!(entry.exit_state_snapshot(), EntryExitState::Live));
        entry.pgid.store(decoy_pgid, Ordering::SeqCst);

        // 1) `shutdown_finished_acp_entry` must fail closed and NEVER send SIGTERM to `-pgid`.
        let clock: Arc<dyn RuntimeClock> = Arc::new(TokioClock::new());
        let outcome = PromptTurnOutcome::Completed {
            summary: Some("acp prompt finished (end_turn)".to_string()),
        };
        let shutdown_res = shutdown_finished_acp_entry(
            &entry,
            &receipt.process_id,
            &outcome,
            None,
            &clock,
            STDOUT_DRAIN_JOIN_TIMEOUT,
        );
        assert!(
            matches!(shutdown_res, FinishedAcpShutdown::Failed(ref reason) if reason.contains("already reaped")),
            "expected shutdown_finished_acp_entry to refuse signalling reaped leader PGID, got: {shutdown_res:?}"
        );
        assert!(
            matches!(decoy.0.try_wait(), Ok(None)),
            "decoy holding reused PGID MUST remain alive after shutdown_finished_acp_entry"
        );

        // 2) `request_graceful_cancel` must fail closed and NEVER send SIGTERM to `-pgid`.
        let cancel_res = transport
            .request_graceful_cancel(&receipt.process_id, "cancel after leader reap")
            .await
            .expect("graceful cancel returns ProbeFailed");
        assert!(
            matches!(cancel_res, GracefulCancelResult::ProbeFailed { ref reason } if reason.contains("already reaped")),
            "expected request_graceful_cancel to refuse signalling reaped leader PGID, got: {cancel_res:?}"
        );
        assert!(
            matches!(decoy.0.try_wait(), Ok(None)),
            "decoy holding reused PGID MUST remain alive after request_graceful_cancel"
        );

        // 3) `force_kill_managed_entry` / `force_kill` must fail closed and NEVER send SIGKILL.
        let fk_res = transport
            .force_kill(&receipt.process_id)
            .await
            .expect("force_kill returns Unknown");
        assert!(
            matches!(fk_res, ForceKillResult::Unknown { ref reason } if reason.contains("already reaped")),
            "expected force_kill to refuse signalling reaped leader PGID, got: {fk_res:?}"
        );
        assert!(
            matches!(decoy.0.try_wait(), Ok(None)),
            "decoy holding reused PGID MUST remain alive after force_kill"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn unreaped_zombie_leader_pins_pgid_until_force_kill_terminates_descendant() {
        let pid_dir = tempfile::tempdir().expect("temp pid dir");
        let desc_pid_file = pid_dir.path().join("descendant.pid");
        let transport = StdAcpProcessTransport::new();

        // Spawn a SIGTERM-ignoring background descendant in the same process group, write its PID,
        // and let the leader exit immediately so the leader becomes an unreaped zombie.
        let post_prompt = format!(
            "sh -c 'trap \"\" TERM; echo $$ > \"{}\"; exec sleep 30' </dev/null >/dev/null 2>&1 & \
             exit 0",
            desc_pid_file.display()
        );
        let spec = test_acp_launch_spec("exec-zombie-pins-pgid", &post_prompt);
        let receipt = transport.spawn(spec).await.expect("spawn succeeds");
        let entry = transport
            .get_child(&receipt.process_id)
            .expect("live entry tracked");
        let pgid = entry.pgid();

        let ready_deadline = Instant::now() + Duration::from_secs(3);
        let desc_pid: u32 = loop {
            if let Ok(raw) = std::fs::read_to_string(&desc_pid_file)
                && let Ok(parsed) = raw.trim().parse::<u32>()
                && matches!(read_linux_proc_stat(pgid), Some(('Z' | 'X', _, _)))
            {
                break parsed;
            }
            assert!(
                Instant::now() < ready_deadline,
                "timed out waiting for leader zombie and SIGTERM-ignoring descendant"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };

        // Probing and graceful-cancelling MUST keep the zombie leader unreaped while the
        // descendant is alive so `pgid` remains POSIX-pinned for escalation to `SIGKILL`.
        let probe = transport
            .probe_status(&receipt.process_id)
            .await
            .expect("probe succeeds");
        assert!(
            matches!(probe, ProcessProbeState::Running),
            "expected Running while descendant is alive under zombie leader, got: {probe:?}"
        );
        assert!(
            !entry.child.lock().unwrap().is_reaped(),
            "probe_status must NOT reap leader while descendant remains alive"
        );

        let cancel = transport
            .request_graceful_cancel(&receipt.process_id, "cancel zombie group")
            .await
            .expect("graceful cancel succeeds");
        assert!(
            matches!(cancel, GracefulCancelResult::Signalled),
            "expected Signalled against pinned zombie group, got: {cancel:?}"
        );
        assert!(
            !entry.child.lock().unwrap().is_reaped(),
            "request_graceful_cancel must NOT reap leader while descendant remains alive"
        );

        let fk = transport
            .force_kill(&receipt.process_id)
            .await
            .expect("force_kill succeeds");
        assert!(
            matches!(fk, ForceKillResult::ConfirmedKilled { .. }),
            "expected ConfirmedKilled after SIGKILL against pinned group, got: {fk:?}"
        );
        assert!(transport.get_child(&receipt.process_id).is_none());

        // Confirm the SIGTERM-ignoring descendant actually exited.
        let probe_desc = Command::new("/bin/sh")
            .args(["-c", "kill -0 \"$1\"", "_", &desc_pid.to_string()])
            .env("LC_ALL", "C")
            .env("LANG", "C")
            .output()
            .expect("probe descendant PID");
        let desc_stderr = String::from_utf8_lossy(&probe_desc.stderr);
        assert!(
            probe_desc.status.code() == Some(1)
                && desc_stderr.to_ascii_lowercase().contains("no such process"),
            "descendant PID {desc_pid} must be dead after force_kill: status={:?}, stderr={desc_stderr}",
            probe_desc.status
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn unavailable_probe_keeps_zombie_pinned_until_group_sigkill_succeeds() {
        let transport = StdAcpProcessTransport::new();
        let receipt = transport
            .spawn(test_acp_launch_spec(
                "exec-retry-group-sigkill",
                "sleep 30 </dev/null >/dev/null 2>&1 & exit 0",
            ))
            .await
            .expect("spawn succeeds");
        let pid = &receipt.process_id;
        let entry = transport.get_child(pid).expect("live entry tracked");
        let pgid = entry.pgid();
        let ready_deadline = Instant::now() + Duration::from_secs(3);
        while entry.probe_unreaped_group_state() != UnreapedGroupProbe::LeaderZombieGroupAlive {
            assert!(
                Instant::now() < ready_deadline,
                "timed out waiting for zombie leader with surviving descendant"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        entry
            .force_group_probe_unavailable
            .store(true, Ordering::SeqCst);
        entry.child.lock().unwrap().group_sigkill_failures_remaining = u32::MAX;
        let first = transport.force_kill(pid).await.unwrap();
        assert!(
            matches!(first, ForceKillResult::Unknown { .. }),
            "{first:?}"
        );
        assert!(transport.get_child(pid).is_some());
        {
            let mut child = entry.child.lock().unwrap();
            assert!(
                !child.is_reaped(),
                "failed group SIGKILL must keep the PGID pinned"
            );
            assert!(
                child.group_sigkill_failures_remaining < u32::MAX - 1,
                "expected a retry"
            );
            // Fail once more, then let the next poll deliver a real group SIGKILL.
            child.group_sigkill_failures_remaining = 1;
        }
        assert_eq!(
            probe_unreaped_group_state(pgid, entry.start_ticks),
            UnreapedGroupProbe::LeaderZombieGroupAlive
        );
        assert!(matches!(
            probe_live_group_members(pgid, entry.start_ticks.unwrap()),
            RestartProbe::Running
        ));

        let retry = transport.force_kill(pid).await.unwrap();
        assert!(
            matches!(retry, ForceKillResult::ConfirmedKilled { .. }),
            "{retry:?}"
        );
        assert!(entry.child.lock().unwrap().is_reaped());
        assert_eq!(signal_process_group(pgid, "0"), Some(false));
        assert!(transport.get_child(pid).is_none());
    }

    #[test]
    fn parse_ps_group_probe_output_classifies_leader_and_member_states() {
        assert_eq!(
            parse_ps_group_probe_output(100, "  100   100 S+\n  101   100 S\n"),
            UnreapedGroupProbe::LeaderAlive
        );
        // BSD/macOS secondary `X` flag means traced/debugged, not zombie.
        assert_eq!(
            parse_ps_group_probe_output(100, "  100   100 SX+\n"),
            UnreapedGroupProbe::LeaderAlive
        );
        assert_eq!(
            parse_ps_group_probe_output(100, "  100   100 Z+\n  101   100 S\n"),
            UnreapedGroupProbe::LeaderZombieGroupAlive
        );
        assert_eq!(
            parse_ps_group_probe_output(100, "  100   100 Z\n"),
            UnreapedGroupProbe::ReadyToReap
        );
        // Full `ps -A -o pid=,pgid=,stat=` output with kernel/init and unrelated PGIDs is filtered.
        assert_eq!(
            parse_ps_group_probe_output(
                100,
                "    0     0 Ss\n    1     1 Ss\n  100   100 Z+\n  200   200 S\n"
            ),
            UnreapedGroupProbe::ReadyToReap
        );
        // Missing leader, empty output, malformed rows, or duplicate leader rows fail closed.
        assert_eq!(
            parse_ps_group_probe_output(100, ""),
            UnreapedGroupProbe::Unavailable
        );
        assert_eq!(
            parse_ps_group_probe_output(100, "  101   100 S\n"),
            UnreapedGroupProbe::Unavailable
        );
        assert_eq!(
            parse_ps_group_probe_output(100, "  PID  PGID STAT\n  100   100 Z\n"),
            UnreapedGroupProbe::Unavailable
        );
        assert_eq!(
            parse_ps_group_probe_output(100, "  100   100 Z\n  100   100 Z\n"),
            UnreapedGroupProbe::Unavailable
        );
        assert_eq!(
            parse_ps_group_probe_output(0, "  0   0 Z\n"),
            UnreapedGroupProbe::Unavailable
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn std_transport_force_kill_preserves_natural_failed_outcome_and_does_not_poison_cancel_requested()
     {
        struct ReleaseGateGuard(PostHandshakeStdoutGate);
        impl Drop for ReleaseGateGuard {
            fn drop(&mut self) {
                self.0.release();
            }
        }

        // 1) Pre-SIGKILL `ReadyToReap` path: an already-exited natural `Failed` process hitting
        //    `force_kill` must report `AlreadyTerminal(Failed)` and leave `cancel_requested == false`.
        let state_dir_a = tempfile::tempdir().expect("temp state dir a");
        let transport_a = StdAcpProcessTransport::with_state_dir(state_dir_a.path());
        let receipt_a = transport_a
            .spawn(test_acp_launch_spec("exec-fk-natural-fail-ready", "exit 1"))
            .await
            .expect("spawn succeeds");
        let entry_a = transport_a
            .get_child(&receipt_a.process_id)
            .expect("live entry tracked");

        let ready_deadline = Instant::now() + Duration::from_secs(2);
        while entry_a.probe_unreaped_group_state() != UnreapedGroupProbe::ReadyToReap {
            assert!(
                Instant::now() < ready_deadline,
                "timed out waiting for failed child to reach ReadyToReap"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            !entry_a.child.lock().unwrap().is_reaped(),
            "leader must still be unreaped before force_kill runs"
        );
        assert!(!entry_a.cancel_requested.load(Ordering::SeqCst));

        let fk_a = transport_a
            .force_kill(&receipt_a.process_id)
            .await
            .expect("force_kill succeeds");
        assert!(
            matches!(
                fk_a,
                ForceKillResult::AlreadyTerminal {
                    outcome: TerminalOutcome::Failed,
                    ..
                }
            ),
            "expected AlreadyTerminal(Failed) on pre-SIGKILL ReadyToReap natural failure, got: {fk_a:?}"
        );
        assert!(
            !entry_a.cancel_requested.load(Ordering::SeqCst),
            "pre-SIGKILL force_kill on already-exited process must NOT set cancel_requested = true"
        );
        let cached_a = transport_a
            .cached_terminal_outcome(&receipt_a.process_id)
            .await
            .expect("persisted tombstone present");
        assert_eq!(cached_a.0, TerminalOutcome::Failed);

        // 2) `DrainIncomplete` -> `GroupExitedPendingDrain`: a drain timeout during pre-SIGKILL
        //    `force_kill` must NOT poison `cancel_requested`, and a retry once drained must
        //    preserve `AlreadyTerminal(Failed)`.
        let state_dir_b = tempfile::tempdir().expect("temp state dir b");
        let gate_b = PostHandshakeStdoutGate::new();
        let _gate_guard_b = ReleaseGateGuard(gate_b.clone());
        let transport_b = StdAcpProcessTransport::with_state_dir(state_dir_b.path())
            .with_post_handshake_stdout_gate(gate_b.clone())
            .with_stdout_drain_timeout(Duration::from_millis(50));

        let receipt_b = transport_b
            .spawn(test_acp_launch_spec(
                "exec-fk-natural-fail-drain",
                "printf '{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"stopReason\":\"refusal\"}}\\n'; exit 1",
            ))
            .await
            .expect("spawn succeeds");
        let gate_wait_b = gate_b.clone();
        assert!(
            tokio::task::spawn_blocking(move || {
                gate_wait_b.wait_until_reached(Duration::from_secs(2))
            })
            .await
            .unwrap()
        );
        let entry_b = transport_b
            .get_child(&receipt_b.process_id)
            .expect("live entry tracked");
        let ready_deadline_b = Instant::now() + Duration::from_secs(2);
        while entry_b.probe_unreaped_group_state() != UnreapedGroupProbe::ReadyToReap {
            assert!(Instant::now() < ready_deadline_b);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let blocked_fk_b = transport_b
            .force_kill(&receipt_b.process_id)
            .await
            .expect("force_kill returns Unknown while stdout drain is blocked");
        assert!(
            matches!(
                blocked_fk_b,
                ForceKillResult::Unknown { ref reason }
                    if reason.contains("before stdout reader finished draining")
            ),
            "expected DrainIncomplete Unknown, got: {blocked_fk_b:?}"
        );
        assert!(
            !entry_b.cancel_requested.load(Ordering::SeqCst),
            "DrainIncomplete during force_kill must NOT poison cancel_requested"
        );
        assert!(
            matches!(
                entry_b.exit_state_snapshot(),
                EntryExitState::GroupExitedPendingDrain { .. }
            ),
            "expected GroupExitedPendingDrain after drain timeout"
        );

        gate_b.release();
        let final_fk_b = transport_b
            .force_kill(&receipt_b.process_id)
            .await
            .expect("retry force_kill succeeds after drain");
        assert!(
            matches!(
                final_fk_b,
                ForceKillResult::AlreadyTerminal {
                    outcome: TerminalOutcome::Failed,
                    ..
                }
            ),
            "expected AlreadyTerminal(Failed) on GroupExitedPendingDrain retry, got: {final_fk_b:?}"
        );
        assert!(
            !entry_b.cancel_requested.load(Ordering::SeqCst),
            "GroupExitedPendingDrain force_kill must NOT set cancel_requested = true"
        );
        let cached_b = transport_b
            .cached_terminal_outcome(&receipt_b.process_id)
            .await
            .expect("persisted tombstone present");
        assert_eq!(cached_b.0, TerminalOutcome::Failed);

        // 3) `DrainIncomplete` followed by `probe_status` must also observe `ExitedFailure`
        //    (not `ExitedCancelled`) because `cancel_requested` was never poisoned.
        let state_dir_c = tempfile::tempdir().expect("temp state dir c");
        let gate_c = PostHandshakeStdoutGate::new();
        let _gate_guard_c = ReleaseGateGuard(gate_c.clone());
        let transport_c = StdAcpProcessTransport::with_state_dir(state_dir_c.path())
            .with_post_handshake_stdout_gate(gate_c.clone())
            .with_stdout_drain_timeout(Duration::from_millis(50));

        let receipt_c = transport_c
            .spawn(test_acp_launch_spec("exec-fk-drain-then-probe", "exit 1"))
            .await
            .expect("spawn succeeds");
        let gate_wait_c = gate_c.clone();
        assert!(
            tokio::task::spawn_blocking(move || {
                gate_wait_c.wait_until_reached(Duration::from_secs(2))
            })
            .await
            .unwrap()
        );
        let entry_c = transport_c
            .get_child(&receipt_c.process_id)
            .expect("live entry tracked");
        let ready_deadline_c = Instant::now() + Duration::from_secs(2);
        while entry_c.probe_unreaped_group_state() != UnreapedGroupProbe::ReadyToReap {
            assert!(Instant::now() < ready_deadline_c);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let blocked_fk_c = transport_c
            .force_kill(&receipt_c.process_id)
            .await
            .expect("force_kill returns Unknown while drain is blocked");
        assert!(matches!(blocked_fk_c, ForceKillResult::Unknown { .. }));
        assert!(!entry_c.cancel_requested.load(Ordering::SeqCst));

        gate_c.release();
        let probe_c = transport_c
            .probe_status(&receipt_c.process_id)
            .await
            .expect("probe_status succeeds after drain");
        assert!(
            matches!(probe_c, ProcessProbeState::ExitedFailure { .. }),
            "expected ExitedFailure on subsequent probe_status after DrainIncomplete, got: {probe_c:?}"
        );
        assert!(!entry_c.cancel_requested.load(Ordering::SeqCst));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shutdown_finished_acp_entry_under_unavailable_probe_escalates_to_sigkill_and_kills_descendant()
     {
        struct KillPidGuard(u32);
        impl Drop for KillPidGuard {
            fn drop(&mut self) {
                let _ = Command::new("/bin/sh")
                    .args([
                        "-c",
                        "kill -KILL \"$1\" 2>/dev/null || true",
                        "_",
                        &self.0.to_string(),
                    ])
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status();
            }
        }

        let pid_dir = tempfile::tempdir().expect("temp pid dir");
        let desc_pid_file = pid_dir.path().join("descendant_unavailable.pid");
        let transport = StdAcpProcessTransport::new();

        // Emit `end_turn`, spawn a SIGTERM-ignoring background descendant in the same process
        // group, and let the leader exit immediately so the leader becomes an unreaped zombie.
        let post_prompt = format!(
            "printf '{{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{{\"stopReason\":\"end_turn\"}}}}\\n'; \
             sh -c 'trap \"\" TERM; echo $$ > \"{}\"; exec sleep 30' </dev/null >/dev/null 2>&1 & \
             exit 0",
            desc_pid_file.display()
        );
        let receipt = transport
            .spawn(test_acp_launch_spec(
                "exec-shutdown-unavailable-escalates",
                &post_prompt,
            ))
            .await
            .expect("spawn succeeds");
        let entry = transport
            .get_child(&receipt.process_id)
            .expect("live entry tracked");

        let ready_deadline = Instant::now() + Duration::from_secs(3);
        let desc_pid: u32 = loop {
            if let Ok(raw) = std::fs::read_to_string(&desc_pid_file)
                && let Ok(parsed) = raw.trim().parse::<u32>()
                && entry.prompt_outcome.lock().unwrap().is_some()
                && entry.probe_unreaped_group_state() == UnreapedGroupProbe::LeaderZombieGroupAlive
            {
                break parsed;
            }
            assert!(
                Instant::now() < ready_deadline,
                "timed out waiting for zombie leader with SIGTERM-ignoring descendant"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let _desc_cleanup = KillPidGuard(desc_pid);

        // Simulate `/proc` / `ps` inspection being unavailable before invoking shutdown.
        entry
            .force_group_probe_unavailable
            .store(true, Ordering::SeqCst);
        assert_eq!(
            entry.probe_unreaped_group_state(),
            UnreapedGroupProbe::Unavailable
        );
        assert!(!entry.child.lock().unwrap().is_reaped());

        let clock: Arc<dyn RuntimeClock> = Arc::new(TokioClock::new());
        let outcome = PromptTurnOutcome::Completed {
            summary: Some("acp prompt finished (end_turn)".to_string()),
        };
        let entry_bg = Arc::clone(&entry);
        let pid_bg = receipt.process_id.clone();
        let shutdown_res = tokio::task::spawn_blocking(move || {
            shutdown_finished_acp_entry(
                &entry_bg,
                &pid_bg,
                &outcome,
                None,
                &clock,
                STDOUT_DRAIN_JOIN_TIMEOUT,
            )
        })
        .await
        .unwrap();

        assert!(
            matches!(
                shutdown_res,
                FinishedAcpShutdown::Confirmed(ref rec)
                    if rec.terminal_outcome == TerminalOutcome::Completed
            ),
            "expected shutdown_finished_acp_entry under Unavailable to escalate to SIGKILL and confirm Completed, got: {shutdown_res:?}"
        );

        // Confirm the SIGTERM-ignoring descendant was actually terminated by SIGKILL.
        let probe_desc = Command::new("/bin/sh")
            .args(["-c", "kill -0 \"$1\"", "_", &desc_pid.to_string()])
            .env("LC_ALL", "C")
            .env("LANG", "C")
            .output()
            .expect("probe descendant PID");
        let desc_stderr = String::from_utf8_lossy(&probe_desc.stderr);
        assert!(
            probe_desc.status.code() == Some(1)
                && desc_stderr.to_ascii_lowercase().contains("no such process"),
            "descendant PID {desc_pid} must be dead after SIGKILL escalation under Unavailable: status={:?}, stderr={desc_stderr}",
            probe_desc.status
        );
    }

    #[test]
    fn can_reap_unreaped_leader_fails_closed_for_unavailable_on_unix() {
        assert!(can_reap_unreaped_leader(UnreapedGroupProbe::ReadyToReap));

        #[cfg(unix)]
        {
            assert!(!can_reap_unreaped_leader(UnreapedGroupProbe::Unavailable));
            assert!(!can_reap_unreaped_leader(UnreapedGroupProbe::LeaderAlive));
            assert!(!can_reap_unreaped_leader(
                UnreapedGroupProbe::LeaderZombieGroupAlive
            ));
        }

        #[cfg(not(unix))]
        {
            assert!(can_reap_unreaped_leader(UnreapedGroupProbe::Unavailable));
            assert!(can_reap_unreaped_leader(UnreapedGroupProbe::LeaderAlive));
            assert!(can_reap_unreaped_leader(
                UnreapedGroupProbe::LeaderZombieGroupAlive
            ));
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wait_for_acp_response_under_unavailable_keeps_pgid_pinned_for_abort_spawn_kill() {
        use super::super::RuntimeAdapter as _;
        use super::super::antigravity::{AntigravityAdapter, AntigravityAdapterConfig};
        use super::super::types::RuntimeLaunchRequest;
        use dispatch_core::{OrgId, ProjectId};

        struct KillPidGuard(u32);
        impl Drop for KillPidGuard {
            fn drop(&mut self) {
                let _ = Command::new("/bin/sh")
                    .args([
                        "-c",
                        "kill -KILL \"$1\" 2>/dev/null || true",
                        "_",
                        &self.0.to_string(),
                    ])
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status();
            }
        }

        let pid_dir = tempfile::tempdir().expect("temp pid dir");

        // 1) Disconnect path (`RecvTimeoutError::Disconnected`) under `Unavailable`:
        //    leader answers `initialize`, spawns a SIGTERM-ignoring descendant with stdout closed
        //    on `session/new`, waits for descendant PID file, then exits 1. `wait_for_acp_response`
        //    must NOT reap the leader under `Unavailable`, so `abort_spawn` ->
        //    `force_kill_managed_entry` sends `SIGKILL -pgid`, kills the descendant, reaps the
        //    leader, and `AntigravityAdapter::launch` releases occupancy cleanly.
        let disc_pid_file = pid_dir.path().join("handshake_disconnect_desc.pid");
        let disc_script = format!(
            "IFS= read -r _init; \
             printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"protocolVersion\":1}}}}\\n'; \
             IFS= read -r _new; \
             sh -c 'trap \"\" TERM; echo $$ > \"{p}.tmp\" && mv \"{p}.tmp\" \"{p}\"; exec sleep 30' </dev/null >/dev/null 2>&1 & \
             while [ ! -f \"{p}\" ]; do sleep 0.01; done; \
             exit 1",
            p = disc_pid_file.display()
        );
        let disc_transport = Arc::new(
            StdAcpProcessTransport::new()
                .with_force_group_probe_unavailable(true)
                .with_handshake_timeout(Duration::from_secs(2)),
        );
        let disc_cfg = AntigravityAdapterConfig {
            binary: "/bin/sh".to_string(),
            base_args: vec!["-c".to_string(), disc_script],
            ..AntigravityAdapterConfig::default()
        };
        let disc_adapter = AntigravityAdapter::new(
            disc_cfg,
            Arc::clone(&disc_transport) as Arc<dyn AcpProcessTransport>,
        )
        .expect("adapter valid");
        let disc_agent = AgentId::new("agent-handshake-disc-unavail").unwrap();
        let disc_req = RuntimeLaunchRequest::new(
            ExecutionId::new("exec-handshake-disc-unavail").unwrap(),
            OrgId::new("org-test").unwrap(),
            ProjectId::new("proj-test").unwrap(),
            TicketId::new("ticket-handshake-disc-unavail").unwrap(),
            disc_agent.clone(),
            None,
            RuntimeKind::Antigravity,
            "run disconnect test",
        );

        let disc_err = disc_adapter
            .launch(disc_req)
            .await
            .expect_err("handshake disconnect must fail launch");
        let disc_pid: u32 = std::fs::read_to_string(&disc_pid_file)
            .expect("disconnect descendant wrote PID file")
            .trim()
            .parse()
            .expect("valid disconnect descendant PID");
        let _disc_guard = KillPidGuard(disc_pid);

        assert!(
            matches!(disc_err, RuntimeError::Transport { .. }),
            "expected clean Transport error (not AmbiguousLaunch) after abort_spawn SIGKILL under Unavailable, got: {disc_err:?}"
        );
        assert!(
            disc_transport.children.lock().unwrap().is_empty(),
            "abort_spawn must evict tracked entry after confirmed SIGKILL"
        );
        assert!(
            disc_adapter
                .active_execution_for_agent(&disc_agent)
                .await
                .is_none(),
            "adapter must release agent occupancy once abort_spawn confirms termination"
        );
        let probe_disc = Command::new("/bin/sh")
            .args(["-c", "kill -0 \"$1\"", "_", &disc_pid.to_string()])
            .env("LC_ALL", "C")
            .env("LANG", "C")
            .output()
            .expect("probe disconnect descendant PID");
        let probe_disc_stderr = String::from_utf8_lossy(&probe_disc.stderr);
        assert!(
            probe_disc.status.code() == Some(1)
                && probe_disc_stderr
                    .to_ascii_lowercase()
                    .contains("no such process"),
            "disconnect descendant PID {disc_pid} must be dead after abort_spawn SIGKILL: status={:?}, stderr={probe_disc_stderr}",
            probe_disc.status
        );

        // 2) Timeout path (`RecvTimeoutError::Timeout`) under `Unavailable`:
        //    leader answers `initialize`, spawns a SIGTERM-ignoring descendant that INHERITS
        //    stdout (keeping `handshake_rx` open so `wait_for_acp_response` hits repeated 25ms
        //    poll timeouts after the leader exits), waits for PID file, then exits 1.
        //    `wait_for_acp_response` must NOT reap on `Timeout` under `Unavailable`, so
        //    `abort_spawn` -> `force_kill_managed_entry` sends `SIGKILL -pgid`, kills the
        //    descendant, reaps the leader, and releases occupancy cleanly.
        let to_pid_file = pid_dir.path().join("handshake_timeout_desc.pid");
        let to_script = format!(
            "IFS= read -r _init; \
             printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"protocolVersion\":1}}}}\\n'; \
             IFS= read -r _new; \
             sh -c 'trap \"\" TERM; echo $$ > \"{p}.tmp\" && mv \"{p}.tmp\" \"{p}\"; exec sleep 30' </dev/null 2>/dev/null & \
             while [ ! -f \"{p}\" ]; do sleep 0.01; done; \
             exit 1",
            p = to_pid_file.display()
        );
        let to_transport = Arc::new(
            StdAcpProcessTransport::new()
                .with_force_group_probe_unavailable(true)
                .with_handshake_timeout(Duration::from_millis(1_500)),
        );
        let to_cfg = AntigravityAdapterConfig {
            binary: "/bin/sh".to_string(),
            base_args: vec!["-c".to_string(), to_script],
            ..AntigravityAdapterConfig::default()
        };
        let to_adapter = AntigravityAdapter::new(
            to_cfg,
            Arc::clone(&to_transport) as Arc<dyn AcpProcessTransport>,
        )
        .expect("adapter valid");
        let to_agent = AgentId::new("agent-handshake-timeout-unavail").unwrap();
        let to_req = RuntimeLaunchRequest::new(
            ExecutionId::new("exec-handshake-timeout-unavail").unwrap(),
            OrgId::new("org-test").unwrap(),
            ProjectId::new("proj-test").unwrap(),
            TicketId::new("ticket-handshake-timeout-unavail").unwrap(),
            to_agent.clone(),
            None,
            RuntimeKind::Antigravity,
            "run timeout test",
        );

        let to_err = to_adapter
            .launch(to_req)
            .await
            .expect_err("handshake timeout must fail launch");
        let to_pid: u32 = std::fs::read_to_string(&to_pid_file)
            .expect("timeout descendant wrote PID file")
            .trim()
            .parse()
            .expect("valid timeout descendant PID");
        let _to_guard = KillPidGuard(to_pid);

        assert!(
            matches!(
                to_err,
                RuntimeError::Timeout {
                    operation: "session/new",
                    ..
                }
            ),
            "expected clean Timeout error (not AmbiguousLaunch) after abort_spawn SIGKILL under Unavailable, got: {to_err:?}"
        );
        assert!(
            to_transport.children.lock().unwrap().is_empty(),
            "abort_spawn must evict tracked entry after confirmed SIGKILL"
        );
        assert!(
            to_adapter
                .active_execution_for_agent(&to_agent)
                .await
                .is_none(),
            "adapter must release agent occupancy once abort_spawn confirms termination"
        );
        let probe_to = Command::new("/bin/sh")
            .args(["-c", "kill -0 \"$1\"", "_", &to_pid.to_string()])
            .env("LC_ALL", "C")
            .env("LANG", "C")
            .output()
            .expect("probe timeout descendant PID");
        let probe_to_stderr = String::from_utf8_lossy(&probe_to.stderr);
        assert!(
            probe_to.status.code() == Some(1)
                && probe_to_stderr
                    .to_ascii_lowercase()
                    .contains("no such process"),
            "timeout descendant PID {to_pid} must be dead after abort_spawn SIGKILL: status={:?}, stderr={probe_to_stderr}",
            probe_to.status
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn request_graceful_cancel_under_unavailable_keeps_pgid_pinned_when_leader_exits_during_grace()
     {
        struct KillPidGuard(u32);
        impl Drop for KillPidGuard {
            fn drop(&mut self) {
                let _ = Command::new("/bin/sh")
                    .args([
                        "-c",
                        "kill -KILL \"$1\" 2>/dev/null || true",
                        "_",
                        &self.0.to_string(),
                    ])
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status();
            }
        }

        let pid_dir = tempfile::tempdir().expect("temp pid dir");
        let desc_pid_file = pid_dir.path().join("cancel_grace_desc.pid");
        let transport = StdAcpProcessTransport::new();

        // After receiving `session/prompt`, wait for `session/cancel`, spawn a SIGTERM-ignoring
        // descendant in the same process group, wait until its PID file exists, and exit
        // immediately so the leader becomes an unreaped zombie INSIDE the post-`session/cancel`
        // `ACP_CANCEL_NOTIFY_GRACE` loop and before the pre-`SIGTERM` check.
        let post_prompt = format!(
            "IFS= read -r _cancel; \
             sh -c 'trap \"\" TERM; echo $$ > \"{p}.tmp\" && mv \"{p}.tmp\" \"{p}\"; exec sleep 30' </dev/null >/dev/null 2>&1 & \
             while [ ! -f \"{p}\" ]; do sleep 0.01; done; \
             exit 0",
            p = desc_pid_file.display()
        );
        let receipt = transport
            .spawn(test_acp_launch_spec(
                "exec-cancel-grace-unavailable",
                &post_prompt,
            ))
            .await
            .expect("spawn succeeds");
        let entry = transport
            .get_child(&receipt.process_id)
            .expect("live entry tracked");

        entry
            .force_group_probe_unavailable
            .store(true, Ordering::SeqCst);
        assert_eq!(
            entry.probe_unreaped_group_state(),
            UnreapedGroupProbe::Unavailable
        );

        let cancel_res = transport
            .request_graceful_cancel(&receipt.process_id, "cancel while probe unavailable")
            .await
            .expect("graceful cancel succeeds");
        let desc_pid: u32 = std::fs::read_to_string(&desc_pid_file)
            .expect("descendant wrote PID file after session/cancel")
            .trim()
            .parse()
            .expect("valid descendant PID");
        let _desc_guard = KillPidGuard(desc_pid);

        assert!(
            matches!(cancel_res, GracefulCancelResult::Signalled),
            "expected Signalled (not ProbeFailed) when leader exits during post-session/cancel grace under Unavailable, got: {cancel_res:?}"
        );
        assert!(
            !entry.child.lock().unwrap().is_reaped(),
            "request_graceful_cancel must NOT reap the leader under Unavailable during grace loop or pre-SIGTERM check"
        );

        let fk_res = transport
            .force_kill(&receipt.process_id)
            .await
            .expect("force_kill succeeds");
        assert!(
            matches!(fk_res, ForceKillResult::ConfirmedKilled { .. }),
            "expected ConfirmedKilled after SIGKILL against pinned pgid, got: {fk_res:?}"
        );
        assert!(
            transport.get_child(&receipt.process_id).is_none(),
            "entry must be evicted after confirmed SIGKILL"
        );

        let probe_desc = Command::new("/bin/sh")
            .args(["-c", "kill -0 \"$1\"", "_", &desc_pid.to_string()])
            .env("LC_ALL", "C")
            .env("LANG", "C")
            .output()
            .expect("probe descendant PID");
        let desc_stderr = String::from_utf8_lossy(&probe_desc.stderr);
        assert!(
            probe_desc.status.code() == Some(1)
                && desc_stderr.to_ascii_lowercase().contains("no such process"),
            "SIGTERM-ignoring descendant PID {desc_pid} must be dead after SIGKILL escalation: status={:?}, stderr={desc_stderr}",
            probe_desc.status
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn probe_status_under_unavailable_keeps_pgid_pinned_and_allows_force_kill_teardown() {
        use super::super::RuntimeAdapter as _;
        use super::super::antigravity::{AntigravityAdapter, AntigravityAdapterConfig};
        use super::super::types::{RuntimeLaunchRequest, RuntimeStopVerification};
        use dispatch_core::{OrgId, ProjectId};

        struct KillPidGuard(u32);
        impl Drop for KillPidGuard {
            fn drop(&mut self) {
                let _ = Command::new("/bin/sh")
                    .args([
                        "-c",
                        "kill -KILL \"$1\" 2>/dev/null || true",
                        "_",
                        &self.0.to_string(),
                    ])
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status();
            }
        }

        // 1) Exited leader + SIGTERM-ignoring surviving descendant under `Unavailable`:
        //    `probe_status` MUST return `Unknown` without reaping (keeping `pgid` POSIX-pinned),
        //    and escalating via `AntigravityAdapter::cancel` -> `request_graceful_cancel` ->
        //    `force_kill_managed_entry` cleanly sends `SIGKILL -pgid`, kills the descendant,
        //    reaps the leader, and releases agent occupancy!
        let pid_dir = tempfile::tempdir().expect("temp pid dir");
        let desc_pid_file = pid_dir.path().join("probe_unavail_desc.pid");
        let desc_script = format!(
            "IFS= read -r _init; \
             printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"protocolVersion\":1}}}}\\n'; \
             IFS= read -r _new; \
             printf '{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{{\"sessionId\":\"acp-sess-1\"}}}}\\n'; \
             IFS= read -r _prompt; \
             sh -c 'trap \"\" TERM; echo $$ > \"{p}.tmp\" && mv \"{p}.tmp\" \"{p}\"; exec sleep 30' </dev/null >/dev/null 2>&1 & \
             while [ ! -f \"{p}\" ]; do sleep 0.01; done; \
             exit 0",
            p = desc_pid_file.display()
        );
        let state_dir_desc = tempfile::tempdir().expect("temp state dir desc");
        let transport_desc = Arc::new(StdAcpProcessTransport::with_state_dir(
            state_dir_desc.path(),
        ));
        let adapter_desc = AntigravityAdapter::new(
            AntigravityAdapterConfig {
                binary: "/bin/sh".to_string(),
                base_args: vec!["-c".to_string(), desc_script],
                cancel_grace_period: Duration::from_millis(80),
                cancel_poll_interval: Duration::from_millis(20),
                ..AntigravityAdapterConfig::default()
            },
            Arc::clone(&transport_desc) as Arc<dyn AcpProcessTransport>,
        )
        .expect("adapter valid");
        let agent_desc = AgentId::new("agent-probe-unavail-desc").unwrap();
        let launch_desc = adapter_desc
            .launch(RuntimeLaunchRequest::new(
                ExecutionId::new("exec-probe-unavail-desc").unwrap(),
                OrgId::new("org-test").unwrap(),
                ProjectId::new("proj-test").unwrap(),
                TicketId::new("ticket-probe-unavail-desc").unwrap(),
                agent_desc.clone(),
                None,
                RuntimeKind::Antigravity,
                "run probe unavailable descendant test",
            ))
            .await
            .expect("launch succeeds");
        let entry_desc = transport_desc
            .get_child(&launch_desc.handle.session_id)
            .expect("live entry tracked");

        let ready_deadline = Instant::now() + Duration::from_secs(3);
        let desc_pid: u32 = loop {
            if let Ok(raw) = std::fs::read_to_string(&desc_pid_file)
                && let Ok(parsed) = raw.trim().parse::<u32>()
                && entry_desc.probe_unreaped_group_state()
                    == UnreapedGroupProbe::LeaderZombieGroupAlive
            {
                break parsed;
            }
            assert!(
                Instant::now() < ready_deadline,
                "timed out waiting for zombie leader with SIGTERM-ignoring descendant"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let _desc_guard = KillPidGuard(desc_pid);

        entry_desc
            .force_group_probe_unavailable
            .store(true, Ordering::SeqCst);
        assert_eq!(
            entry_desc.probe_unreaped_group_state(),
            UnreapedGroupProbe::Unavailable
        );

        let probe_desc_state = transport_desc
            .probe_status(&launch_desc.handle.session_id)
            .await
            .expect("probe_status succeeds");
        assert!(
            matches!(probe_desc_state, ProcessProbeState::Unknown { .. }),
            "expected fail-closed Unknown under Unavailable probe, got: {probe_desc_state:?}"
        );
        assert!(
            !entry_desc.child.lock().unwrap().is_reaped(),
            "probe_status MUST NOT reap the leader under Unavailable"
        );
        assert!(
            transport_desc
                .get_child(&launch_desc.handle.session_id)
                .is_some(),
            "entry must remain tracked while leader is unreaped"
        );

        // Escalate through full `AntigravityAdapter::cancel` (`request_graceful_cancel` ->
        // `probe_status` grace loop -> `force_kill_managed_entry`) while `Unavailable` persists.
        let stop_ver = adapter_desc
            .cancel(
                &launch_desc.handle,
                "cancel exited leader + descendant under Unavailable",
            )
            .await
            .expect("cancel succeeds");
        assert!(
            matches!(stop_ver, RuntimeStopVerification::ConfirmedStopped { .. }),
            "expected ConfirmedStopped after SIGKILL against pinned pgid, got: {stop_ver:?}"
        );
        assert!(
            transport_desc
                .get_child(&launch_desc.handle.session_id)
                .is_none(),
            "entry must be evicted after confirmed force_kill"
        );
        assert!(
            adapter_desc
                .active_execution_for_agent(&agent_desc)
                .await
                .is_none(),
            "adapter must release agent occupancy once force_kill confirms termination"
        );
        let probe_desc_os = Command::new("/bin/sh")
            .args(["-c", "kill -0 \"$1\"", "_", &desc_pid.to_string()])
            .env("LC_ALL", "C")
            .env("LANG", "C")
            .output()
            .expect("probe descendant PID");
        let desc_os_stderr = String::from_utf8_lossy(&probe_desc_os.stderr);
        assert!(
            probe_desc_os.status.code() == Some(1)
                && desc_os_stderr
                    .to_ascii_lowercase()
                    .contains("no such process"),
            "descendant PID {desc_pid} must be dead after force_kill: status={:?}, stderr={desc_os_stderr}",
            probe_desc_os.status
        );

        // 2) Solo child exits cleanly (`exit 0`) without prompt outcome under `Unavailable`:
        //    `probe_status` reports `Unknown` without reaping (keeping `pgid` pinned and NOT
        //    claiming `Running`). If `/proc`/`ps` later recovers, a subsequent `probe_status`
        //    still cleanly reaps and resolves `ExitedSuccess` (not an irreversible one-way door).
        let state_dir_ok = tempfile::tempdir().expect("temp state dir ok");
        let transport_ok = StdAcpProcessTransport::with_state_dir(state_dir_ok.path());
        let receipt_ok = transport_ok
            .spawn(test_acp_launch_spec(
                "exec-unavailable-probe-exit-ok",
                "exit 0",
            ))
            .await
            .expect("spawn succeeds");
        let entry_ok = transport_ok
            .get_child(&receipt_ok.process_id)
            .expect("live entry tracked");

        let deadline_ok = Instant::now() + Duration::from_secs(2);
        while entry_ok.probe_unreaped_group_state() != UnreapedGroupProbe::ReadyToReap {
            assert!(
                Instant::now() < deadline_ok,
                "timed out waiting for clean-exiting child to become unreaped zombie"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(!entry_ok.child.lock().unwrap().is_reaped());
        assert!(entry_ok.prompt_outcome.lock().unwrap().is_none());

        entry_ok
            .force_group_probe_unavailable
            .store(true, Ordering::SeqCst);
        let probe_ok_unavail = transport_ok
            .probe_status(&receipt_ok.process_id)
            .await
            .expect("probe_status succeeds");
        assert!(
            matches!(probe_ok_unavail, ProcessProbeState::Unknown { .. }),
            "expected fail-closed Unknown under Unavailable probe instead of Running, got: {probe_ok_unavail:?}"
        );
        assert!(
            !entry_ok.child.lock().unwrap().is_reaped(),
            "probe_status under Unavailable must NOT reap solo leader"
        );
        assert!(transport_ok.get_child(&receipt_ok.process_id).is_some());

        // Simulate `/proc`/`ps` recovery: leader is still cleanly reapable as `ExitedSuccess`.
        entry_ok
            .force_group_probe_unavailable
            .store(false, Ordering::SeqCst);
        let probe_ok_recovered = transport_ok
            .probe_status(&receipt_ok.process_id)
            .await
            .expect("probe_status after recovery succeeds");
        assert!(
            matches!(probe_ok_recovered, ProcessProbeState::ExitedSuccess { .. }),
            "expected ExitedSuccess once non-reaping probe recovers, got: {probe_ok_recovered:?}"
        );
        assert!(transport_ok.get_child(&receipt_ok.process_id).is_none());
        let cached_ok = transport_ok
            .cached_terminal_outcome(&receipt_ok.process_id)
            .await
            .expect("persisted tombstone present");
        assert_eq!(cached_ok.0, TerminalOutcome::Completed);

        // 3) Solo child exits with failure (`exit 1`) without prompt outcome under persistent
        //    `Unavailable`: `probe_status` returns `Unknown` without reaping, pre-signal
        //    `request_graceful_cancel` keeps `pgid` pinned and returns `Signalled`, and
        //    subsequent `force_kill` cleanly reaps and tears down the entry.
        let state_dir_fail = tempfile::tempdir().expect("temp state dir fail");
        let transport_fail = StdAcpProcessTransport::with_state_dir(state_dir_fail.path());
        let receipt_fail = transport_fail
            .spawn(test_acp_launch_spec(
                "exec-unavailable-probe-exit-fail",
                "exit 1",
            ))
            .await
            .expect("spawn succeeds");
        let entry_fail = transport_fail
            .get_child(&receipt_fail.process_id)
            .expect("live entry tracked");

        let deadline_fail = Instant::now() + Duration::from_secs(2);
        while entry_fail.probe_unreaped_group_state() != UnreapedGroupProbe::ReadyToReap {
            assert!(
                Instant::now() < deadline_fail,
                "timed out waiting for failing child to become unreaped zombie"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        entry_fail
            .force_group_probe_unavailable
            .store(true, Ordering::SeqCst);

        let probe_fail = transport_fail
            .probe_status(&receipt_fail.process_id)
            .await
            .expect("probe_status succeeds");
        assert!(
            matches!(probe_fail, ProcessProbeState::Unknown { .. }),
            "expected fail-closed Unknown under Unavailable probe, got: {probe_fail:?}"
        );
        assert!(!entry_fail.child.lock().unwrap().is_reaped());

        let cancel_fail = transport_fail
            .request_graceful_cancel(&receipt_fail.process_id, "cancel exited solo child")
            .await
            .expect("graceful cancel succeeds");
        assert!(
            matches!(cancel_fail, GracefulCancelResult::Signalled),
            "expected pre-signal request_graceful_cancel under Unavailable to keep pgid pinned and return Signalled, got: {cancel_fail:?}"
        );
        assert!(
            !entry_fail.child.lock().unwrap().is_reaped(),
            "request_graceful_cancel under Unavailable must NOT reap before SIGTERM/SIGKILL"
        );

        let fk_fail = transport_fail
            .force_kill(&receipt_fail.process_id)
            .await
            .expect("force_kill succeeds");
        assert!(
            matches!(fk_fail, ForceKillResult::ConfirmedKilled { .. }),
            "expected clean force_kill ConfirmedKilled teardown for exited solo child under Unavailable, got: {fk_fail:?}"
        );
        assert!(
            transport_fail.get_child(&receipt_fail.process_id).is_none(),
            "live entry must be evicted after force_kill teardown"
        );
        let cached_fail = transport_fail
            .cached_terminal_outcome(&receipt_fail.process_id)
            .await
            .expect("persisted tombstone present");
        assert_eq!(cached_fail.0, TerminalOutcome::Cancelled);
    }
}
