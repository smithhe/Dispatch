//! Process transport abstraction and implementations (`StdAcpProcessTransport` and
//! `MockAcpProcessTransport`) for the Antigravity `agy` / `agy acp` runtime adapter.

use std::collections::HashMap;
use std::fmt;
use std::io::Write as _;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, ExecutionId, RuntimeKind, TicketId};
use serde_json::json;
use zeroize::Zeroizing;

use super::redact_secrets;
use super::types::{CheckpointAck, RuntimeError, RuntimeSessionStatus};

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
    AlreadyExited { detail: Option<String> },
    Signalled,
    ProbeFailed { reason: String },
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
}

/// Production [`AcpProcessTransport`] backed by `std::process::Command` / `std::process::Child`
/// executed on Tokio's blocking pool without unsafe code.
#[derive(Default)]
pub struct StdAcpProcessTransport {
    children: Arc<StdMutex<HashMap<String, Child>>>,
    seq: AtomicU64,
}

impl fmt::Debug for StdAcpProcessTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StdAcpProcessTransport").finish()
    }
}

impl StdAcpProcessTransport {
    /// Creates a new process transport managing local `agy` child processes.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl AcpProcessTransport for StdAcpProcessTransport {
    async fn spawn(&self, spec: ProcessLaunchSpec) -> Result<ProcessSpawnReceipt, RuntimeError> {
        let children = Arc::clone(&self.children);
        let process_id = format!("agy-proc-{}", self.seq.fetch_add(1, Ordering::Relaxed) + 1);

        tokio::task::spawn_blocking(move || {
            let secrets: Vec<String> = spec
                .env
                .iter()
                .filter(|(k, _)| k.contains("TOKEN") || k.contains("SECRET") || k.contains("KEY"))
                .map(|(_, v)| v.as_str().to_string())
                .collect();
            let secret_refs: Vec<&str> = secrets.iter().map(String::as_str).collect();

            let mut cmd = Command::new(&spec.binary);
            cmd.args(&spec.args)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            if let Some(ref cwd) = spec.working_directory {
                cmd.current_dir(cwd);
            }
            for (key, value) in &spec.env {
                cmd.env(key, value.as_str());
            }

            let mut child = cmd.spawn().map_err(|err| RuntimeError::Transport {
                runtime: RuntimeKind::Antigravity,
                message: redact_secrets(&err.to_string(), &secret_refs),
            })?;

            if let Some(stdin) = child.stdin.as_mut() {
                let launch_msg = json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "session/start",
                    "params": {
                        "idempotency_key": spec.idempotency_key,
                        "execution_id": spec.execution_id,
                        "ticket_id": spec.ticket_id,
                        "agent_id": spec.agent_id,
                        "prompt": spec.prompt,
                    }
                });
                let _ = writeln!(stdin, "{launch_msg}");
                let _ = stdin.flush();
            }

            let mut guard = children.lock().unwrap_or_else(|e| e.into_inner());
            guard.insert(process_id.clone(), child);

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
        let children = Arc::clone(&self.children);
        let pid = process_id.to_string();
        tokio::task::spawn_blocking(move || {
            let mut guard = children.lock().unwrap_or_else(|e| e.into_inner());
            let Some(child) = guard.get_mut(&pid) else {
                return Ok(ProcessProbeState::Unknown {
                    reason: format!("process `{pid}` is not tracked by local transport"),
                });
            };
            match child.try_wait() {
                Ok(None) => Ok(ProcessProbeState::Running),
                Ok(Some(status)) => {
                    guard.remove(&pid);
                    if status.success() {
                        Ok(ProcessProbeState::ExitedSuccess {
                            summary: Some("process exited cleanly".to_string()),
                        })
                    } else {
                        Ok(ProcessProbeState::ExitedFailure {
                            reason: format!("process exited with status {status}"),
                        })
                    }
                }
                Err(err) => Ok(ProcessProbeState::Unknown {
                    reason: format!("failed to probe process `{pid}`: {err}"),
                }),
            }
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
        reason: &str,
    ) -> Result<CheckpointAck, RuntimeError> {
        let children = Arc::clone(&self.children);
        let pid = process_id.to_string();
        let reason_owned = reason.to_string();
        tokio::task::spawn_blocking(move || {
            let mut guard = children.lock().unwrap_or_else(|e| e.into_inner());
            let Some(child) = guard.get_mut(&pid) else {
                return Err(RuntimeError::SessionNotFound { session_id: pid });
            };
            let Some(stdin) = child.stdin.as_mut() else {
                return Ok(CheckpointAck::Unsupported);
            };
            let msg = json!({
                "jsonrpc": "2.0",
                "method": "session/checkpoint",
                "params": { "reason": reason_owned },
            });
            if writeln!(stdin, "{msg}").is_ok() && stdin.flush().is_ok() {
                Ok(CheckpointAck::Accepted {
                    checkpoint_id: format!("ckpt-{pid}"),
                })
            } else {
                Ok(CheckpointAck::Deferred {
                    reason: "failed to write ACP checkpoint frame to stdin".to_string(),
                })
            }
        })
        .await
        .map_err(|err| RuntimeError::Transport {
            runtime: RuntimeKind::Antigravity,
            message: format!("checkpoint task failed: {err}"),
        })?
    }

    async fn request_graceful_cancel(
        &self,
        process_id: &str,
        reason: &str,
    ) -> Result<GracefulCancelResult, RuntimeError> {
        let children = Arc::clone(&self.children);
        let pid = process_id.to_string();
        let reason_owned = reason.to_string();
        tokio::task::spawn_blocking(move || {
            let mut guard = children.lock().unwrap_or_else(|e| e.into_inner());
            let Some(child) = guard.get_mut(&pid) else {
                return Ok(GracefulCancelResult::ProbeFailed {
                    reason: format!("process `{pid}` is not tracked by local transport"),
                });
            };
            match child.try_wait() {
                Ok(Some(status)) => {
                    guard.remove(&pid);
                    return Ok(GracefulCancelResult::AlreadyExited {
                        detail: Some(format!("exited with {status}")),
                    });
                }
                Ok(None) => {}
                Err(err) => {
                    return Ok(GracefulCancelResult::ProbeFailed {
                        reason: format!("try_wait failed: {err}"),
                    });
                }
            }
            if let Some(stdin) = child.stdin.as_mut() {
                let msg = json!({
                    "jsonrpc": "2.0",
                    "method": "session/cancel",
                    "params": { "reason": reason_owned },
                });
                let _ = writeln!(stdin, "{msg}");
                let _ = stdin.flush();
            }
            Ok(GracefulCancelResult::Signalled)
        })
        .await
        .map_err(|err| RuntimeError::Transport {
            runtime: RuntimeKind::Antigravity,
            message: format!("graceful cancel task failed: {err}"),
        })?
    }

    async fn force_kill(&self, process_id: &str) -> Result<ForceKillResult, RuntimeError> {
        let children = Arc::clone(&self.children);
        let pid = process_id.to_string();
        tokio::task::spawn_blocking(move || {
            let mut guard = children.lock().unwrap_or_else(|e| e.into_inner());
            let Some(child) = guard.get_mut(&pid) else {
                return Ok(ForceKillResult::Unknown {
                    reason: format!("process `{pid}` is not tracked by local transport"),
                });
            };
            if let Err(err) = child.kill() {
                if let Ok(Some(status)) = child.try_wait() {
                    guard.remove(&pid);
                    return Ok(ForceKillResult::ConfirmedKilled {
                        detail: Some(format!("exited with {status}")),
                    });
                }
                return Ok(ForceKillResult::Unknown {
                    reason: format!("kill failed for `{pid}`: {err}"),
                });
            }
            match child.wait() {
                Ok(status) => {
                    guard.remove(&pid);
                    Ok(ForceKillResult::ConfirmedKilled {
                        detail: Some(format!("force-killed ({status})")),
                    })
                }
                Err(err) => Ok(ForceKillResult::Unknown {
                    reason: format!("wait after kill failed for `{pid}`: {err}"),
                }),
            }
        })
        .await
        .map_err(|err| RuntimeError::Transport {
            runtime: RuntimeKind::Antigravity,
            message: format!("force kill task failed: {err}"),
        })?
    }

    async fn reattach(&self, process_id: &str) -> Result<ProcessProbeState, RuntimeError> {
        self.probe_status(process_id).await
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
        if matches!(
            entry.state,
            ProcessProbeState::ExitedSuccess { .. }
                | ProcessProbeState::ExitedFailure { .. }
                | ProcessProbeState::ExitedCancelled { .. }
        ) {
            return Ok(GracefulCancelResult::AlreadyExited {
                detail: Some("process already exited".to_string()),
            });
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
