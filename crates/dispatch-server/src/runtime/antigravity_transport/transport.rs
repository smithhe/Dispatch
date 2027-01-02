//! Standard ACP transport configuration and process operations.

use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{RuntimeKind, TerminalOutcome};
use serde_json::{Value, json};
use zeroize::Zeroizing;

use super::launch::{
    DEFAULT_ACP_HANDSHAKE_TIMEOUT, SAFE_INHERITED_ENV_ALLOWLIST, build_acp_mcp_servers,
    generate_unique_process_id, wait_for_acp_response,
};
use super::lifecycle::{
    ExitClassifyResult, FORCE_KILL_REAP_POLL, FORCE_KILL_REAP_TIMEOUT, FinishedAcpShutdown,
    ForceKillTombstoneCtx, classify_and_cache_group_exit, force_kill_managed_entry,
    persist_confirmed_exit_tombstone, shutdown_finished_acp_entry,
};
use super::managed::{EntryExitState, ManagedChild, ManagedEntry};
use super::persistence::{
    PersistedProcessRecord, load_process_state_file, mark_process_state_exited,
    remove_process_state_file, save_process_state_file, tombstone_to_probe_state,
    tombstone_to_terminal_outcome,
};
#[cfg(target_os = "linux")]
use super::process::probe_live_group_members;
use super::process::{
    RestartProbe, UnreapedGroupProbe, can_reap_unreaped_leader, probe_persisted_process,
    probe_verified_cancelling_group, read_process_start_ticks, signal_process_group,
};
use super::protocol::{
    ACP_INIT_RPC_ID, ACP_SESSION_NEW_RPC_ID, ACP_SESSION_PROMPT_RPC_ID, SharedStdinTx,
};
#[cfg(all(test, unix))]
use super::stdio::PostHandshakeStdoutGate;
use super::stdio::{
    STDOUT_DRAIN_JOIN_TIMEOUT, StdoutDrainState, spawn_stderr_drain_thread,
    spawn_stdin_writer_thread, spawn_stdout_drain_thread,
};
use super::types::{
    AcpPermissionPolicy, AcpProcessTransport, ForceKillResult, GracefulCancelResult,
    ProcessLaunchSpec, ProcessProbeState, ProcessSpawnReceipt,
};
use crate::runtime::types::{
    CheckpointAck, RuntimeClock, RuntimeError, RuntimeSessionStatus, TokioClock,
};
use crate::runtime::{redact_secrets, validate_session_id};

/// Bounded grace wait after sending ACP `session/cancel` over stdio so live `agy acp --stdio`
/// can receive and process graceful cancellation before escalating to `SIGTERM`.
const ACP_CANCEL_NOTIFY_GRACE: Duration = Duration::from_millis(300);
const ACP_CANCEL_NOTIFY_POLL: Duration = Duration::from_millis(15);

/// Default maximum time a verified graceful-cancel authorization remains valid for escalating to
/// `force_kill` if PID 1 reaps `leader_pid` before a descendant exits.
const DEFAULT_VERIFIED_CANCEL_TTL: Duration = Duration::from_secs(60);

type VerifiedCancellingMap = Arc<StdMutex<HashMap<String, (u32, u64, Instant)>>>;

/// Production [`super::types::AcpProcessTransport`] backed by `std::process::Command` / `std::process::Child`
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
    pub(super) children: Arc<StdMutex<HashMap<String, Arc<ManagedEntry>>>>,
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

    /// Overrides the [`super::types::AcpPermissionPolicy`] used when answering agent-initiated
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

    /// Overrides the [`crate::runtime::types::RuntimeClock`] used for recording heartbeat and persisted exit tombstone
    /// timestamps (defaults to [`crate::runtime::types::TokioClock`]).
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

    pub(super) fn get_child(&self, process_id: &str) -> Option<Arc<ManagedEntry>> {
        self.children
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(process_id)
            .cloned()
    }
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
