//! In-memory ACP transport and configurable simulated process behavior.

use std::collections::HashMap;
use std::fmt;
use std::sync::Mutex as StdMutex;

use async_trait::async_trait;
use dispatch_core::TerminalOutcome;

use super::types::{
    AcpProcessTransport, ForceKillResult, GracefulCancelResult, ProcessLaunchSpec,
    ProcessProbeState, ProcessSpawnReceipt,
};
use crate::runtime::types::{CheckpointAck, RuntimeError, RuntimeSessionStatus};

/// Behavior configuration for a simulated process in [`self::MockAcpProcessTransport`].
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

/// Deterministic in-memory [`super::types::AcpProcessTransport`] for offline unit and integration testing.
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

    /// Sets the default [`self::MockProcessBehavior`] applied to newly spawned processes.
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
