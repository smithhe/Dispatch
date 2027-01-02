//! Launch specifications, process results, and the ACP transport contract.

use std::fmt;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, ExecutionId, TerminalOutcome, TicketId};
use zeroize::Zeroizing;

use crate::runtime::types::{CheckpointAck, RuntimeError, RuntimeSessionStatus};

/// Process launch specification passed to [`self::AcpProcessTransport::spawn`].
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

/// Receipt returned when a child process is spawned by [`self::AcpProcessTransport`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessSpawnReceipt {
    pub process_id: String,
    pub deduplicated: bool,
    pub initial_status: RuntimeSessionStatus,
}

/// Live process probe result returned by [`self::AcpProcessTransport::probe_status`] and `reattach`.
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

/// Policy governing how [`StdAcpProcessTransport`](super::transport::StdAcpProcessTransport) answers agent-initiated ACP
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
