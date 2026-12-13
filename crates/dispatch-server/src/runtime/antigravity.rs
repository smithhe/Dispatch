//! Antigravity dedicated-host `agy` / `agy acp` execution adapter.
//!
//! Enforces per-ticket isolated sessions, strictly 1 active run per `AgentId`, graceful cancel
//! -> grace period -> force kill, and honest `Unknown` stop reporting when process probing fails.

use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, ExecutionId, HostId, RuntimeKind, TerminalOutcome};
use tokio::sync::Mutex;

pub use super::antigravity_transport::{
    AcpPermissionPolicy, AcpProcessTransport, ForceKillResult, GracefulCancelResult,
    MockAcpProcessTransport, MockProcessBehavior, ProcessLaunchSpec, ProcessProbeState,
    ProcessSpawnReceipt, StdAcpProcessTransport,
};
use super::types::{
    CheckpointAck, RuntimeError, RuntimeLaunchReceipt, RuntimeLaunchRequest, RuntimeSessionHandle,
    RuntimeSessionStatus, RuntimeStopVerification,
};
use super::{RuntimeAdapter, ensure_runtime_kind, validate_session_id};

/// Configuration for [`AntigravityAdapter`].
#[derive(Debug, Clone)]
pub struct AntigravityAdapterConfig {
    /// Executable binary name or path (defaults to `"agy"`).
    pub binary: String,
    /// Subcommand / base arguments passed to the binary (defaults to `["acp", "--stdio"]`).
    pub base_args: Vec<String>,
    /// Grace period between graceful cancel request and forced process kill.
    pub cancel_grace_period: Duration,
    /// Poll interval while waiting for graceful shutdown during `cancel_grace_period`.
    pub cancel_poll_interval: Duration,
    /// Optional directory where [`StdAcpProcessTransport`] persists process PID/PGID and
    /// start-time identity anchors so surviving local workers can be recovered across restarts.
    pub state_dir: Option<PathBuf>,
    /// Trusted `dispatch-mcp` binary name or path injected into ACP `session/new` `mcpServers`
    /// entries when [`AntigravityAdapter::with_std_process`] is used (defaults to `"dispatch-mcp"`).
    pub mcp_bin: String,
}

impl Default for AntigravityAdapterConfig {
    fn default() -> Self {
        Self {
            binary: "agy".to_string(),
            base_args: vec!["acp".to_string(), "--stdio".to_string()],
            cancel_grace_period: Duration::from_secs(5),
            cancel_poll_interval: Duration::from_millis(250),
            state_dir: None,
            mcp_bin: "dispatch-mcp".to_string(),
        }
    }
}

impl AntigravityAdapterConfig {
    /// Sets the process-state persistence directory for coordinator restart recovery.
    pub fn with_state_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.state_dir = Some(dir.into());
        self
    }

    /// Overrides the trusted `dispatch-mcp` binary name or path used for ACP stdio MCP bridging.
    pub fn with_mcp_bin(mut self, bin: impl Into<String>) -> Self {
        self.mcp_bin = bin.into();
        self
    }

    /// Validates binary path, MCP binary path, and grace-period settings.
    pub fn validate(&self) -> Result<(), RuntimeError> {
        if self.binary.trim().is_empty() {
            return Err(RuntimeError::InvalidConfig {
                field: "antigravity.binary",
                reason: "binary path must not be empty".to_string(),
            });
        }
        if self.mcp_bin.trim().is_empty() {
            return Err(RuntimeError::InvalidConfig {
                field: "antigravity.mcp_bin",
                reason: "mcp binary path must not be empty".to_string(),
            });
        }
        if self.cancel_poll_interval.is_zero() {
            return Err(RuntimeError::InvalidConfig {
                field: "antigravity.cancel_poll_interval",
                reason: "duration must be strictly greater than zero".to_string(),
            });
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct ActiveAgentSlot {
    execution_id: ExecutionId,
    process_id: Option<String>,
}

#[derive(Default)]
struct AntigravityOccupancyState {
    by_agent: HashMap<AgentId, ActiveAgentSlot>,
    idempotency: HashMap<String, RuntimeSessionHandle>,
    /// Retains `execution_id -> process_id` until `release_reconciled_slot` runs after durable DB
    /// finalization so local transport state tombstones are cleaned up only once reconciled.
    reconcilable_process_ids: HashMap<ExecutionId, String>,
}

/// Antigravity dedicated-host `agy` / `agy acp` runtime adapter.
///
/// Enforces per-ticket isolated sessions and strictly 1 active run per `AgentId`.
pub struct AntigravityAdapter {
    config: AntigravityAdapterConfig,
    transport: Arc<dyn AcpProcessTransport>,
    state: Mutex<AntigravityOccupancyState>,
}

impl fmt::Debug for AntigravityAdapter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AntigravityAdapter")
            .field("config", &self.config)
            .finish()
    }
}

impl AntigravityAdapter {
    /// Creates a new [`AntigravityAdapter`] with an explicit [`AcpProcessTransport`].
    pub fn new(
        config: AntigravityAdapterConfig,
        transport: Arc<dyn AcpProcessTransport>,
    ) -> Result<Self, RuntimeError> {
        config.validate()?;
        Ok(Self {
            config,
            transport,
            state: Mutex::new(AntigravityOccupancyState::default()),
        })
    }

    /// Creates a production [`AntigravityAdapter`] using [`StdAcpProcessTransport`], wiring
    /// `config.state_dir` and a verified-cancel escalation TTL derived from
    /// `config.cancel_grace_period` into the transport.
    pub fn with_std_process(config: AntigravityAdapterConfig) -> Result<Self, RuntimeError> {
        let verified_cancel_ttl = config
            .cancel_grace_period
            .saturating_add(Duration::from_secs(60));
        let transport = match config.state_dir.clone() {
            Some(dir) => StdAcpProcessTransport::with_state_dir(dir),
            None => StdAcpProcessTransport::new(),
        }
        .with_verified_cancel_ttl(verified_cancel_ttl)
        .with_mcp_bin(config.mcp_bin.clone());
        Self::new(config, Arc::new(transport))
    }

    /// Returns the execution currently occupying `agent_id` at the adapter layer, if any.
    pub async fn active_execution_for_agent(&self, agent_id: &AgentId) -> Option<ExecutionId> {
        self.state
            .lock()
            .await
            .by_agent
            .get(agent_id)
            .map(|slot| slot.execution_id.clone())
    }

    /// Registers an active session after coordinator restart rehydration so per-agent occupancy
    /// stays synchronized with rehydrated `ExecutionLocks`.
    pub async fn register_rehydrated_session(&self, handle: RuntimeSessionHandle) {
        let mut guard = self.state.lock().await;
        guard
            .reconcilable_process_ids
            .insert(handle.execution_id.clone(), handle.session_id.clone());
        guard.by_agent.insert(
            handle.agent_id.clone(),
            ActiveAgentSlot {
                execution_id: handle.execution_id.clone(),
                process_id: Some(handle.session_id.clone()),
            },
        );
        guard
            .idempotency
            .insert(handle.idempotency_key.clone(), handle);
    }

    async fn release_agent_if_owned(
        &self,
        agent_id: &AgentId,
        execution_id: &ExecutionId,
        idempotency_key: Option<&str>,
    ) {
        let mut guard = self.state.lock().await;
        if guard
            .by_agent
            .get(agent_id)
            .is_some_and(|slot| &slot.execution_id == execution_id)
        {
            guard.by_agent.remove(agent_id);
        }
        if let Some(key) = idempotency_key {
            guard.idempotency.remove(key);
        }
    }
}

#[async_trait]
impl RuntimeAdapter for AntigravityAdapter {
    fn kind(&self) -> RuntimeKind {
        RuntimeKind::Antigravity
    }

    async fn launch(
        &self,
        req: RuntimeLaunchRequest,
    ) -> Result<RuntimeLaunchReceipt, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Antigravity, req.runtime_kind)?;
        req.validate()?;

        // Atomic idempotency check + strict 1-active-run-per-agent reservation.
        {
            let mut guard = self.state.lock().await;
            if let Some(existing) = guard.idempotency.get(&req.idempotency_key).cloned() {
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
            if let Some(occupied) = guard.by_agent.get(&req.agent_id) {
                return Err(RuntimeError::AgentOccupied {
                    agent_id: req.agent_id,
                    held_by: occupied.execution_id.clone(),
                });
            }
            guard.by_agent.insert(
                req.agent_id.clone(),
                ActiveAgentSlot {
                    execution_id: req.execution_id.clone(),
                    process_id: None,
                },
            );
        }

        let args = self.config.base_args.clone();

        let env = req
            .mcp_bridge
            .as_ref()
            .map(|bridge| bridge.to_env_pairs())
            .unwrap_or_default();

        let spec = ProcessLaunchSpec {
            binary: self.config.binary.clone(),
            args,
            working_directory: req.working_directory.clone(),
            env,
            execution_id: req.execution_id.clone(),
            ticket_id: req.ticket_id.clone(),
            agent_id: req.agent_id.clone(),
            idempotency_key: req.idempotency_key.clone(),
            prompt: req.prompt.clone(),
        };

        let receipt = match self.transport.spawn(spec).await {
            Ok(r) => r,
            Err(err) => {
                if !matches!(err, RuntimeError::AmbiguousLaunch { .. }) {
                    self.release_agent_if_owned(&req.agent_id, &req.execution_id, None)
                        .await;
                }
                return Err(err);
            }
        };

        if validate_session_id(RuntimeKind::Antigravity, &receipt.process_id).is_err() {
            // Attempt to kill the just-spawned process so it cannot run orphaned. Only release
            // the agent occupancy slot if termination is confirmed.
            if matches!(
                self.transport.force_kill(&receipt.process_id).await,
                Ok(ForceKillResult::ConfirmedKilled { .. })
            ) {
                self.release_agent_if_owned(&req.agent_id, &req.execution_id, None)
                    .await;
                return Err(RuntimeError::Protocol {
                    runtime: RuntimeKind::Antigravity,
                    message: "transport returned invalid process_id after spawn (process killed)"
                        .to_string(),
                });
            }
            return Err(RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Antigravity,
                message: "transport returned invalid process_id after spawn and kill could not be confirmed".to_string(),
            });
        }

        let handle = RuntimeSessionHandle {
            session_id: receipt.process_id.clone(),
            execution_id: req.execution_id.clone(),
            ticket_id: req.ticket_id,
            agent_id: req.agent_id.clone(),
            host_id: req.host_id,
            runtime_kind: RuntimeKind::Antigravity,
            idempotency_key: req.idempotency_key.clone(),
            profile: req.profile,
        };

        if receipt.initial_status.is_terminal() {
            {
                let mut guard = self.state.lock().await;
                guard
                    .reconcilable_process_ids
                    .insert(req.execution_id.clone(), receipt.process_id);
            }
            self.release_agent_if_owned(&req.agent_id, &req.execution_id, None)
                .await;
        } else {
            let mut guard = self.state.lock().await;
            guard
                .reconcilable_process_ids
                .insert(req.execution_id.clone(), receipt.process_id.clone());
            if let Some(slot) = guard.by_agent.get_mut(&req.agent_id)
                && slot.execution_id == req.execution_id
            {
                slot.process_id = Some(receipt.process_id);
            }
            guard
                .idempotency
                .insert(req.idempotency_key, handle.clone());
        }

        Ok(RuntimeLaunchReceipt {
            handle,
            deduplicated: receipt.deduplicated,
            launched_at: Utc::now(),
            initial_status: receipt.initial_status,
        })
    }

    async fn poll_status(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Antigravity, handle.runtime_kind)?;
        let status = match self.transport.probe_status(&handle.session_id).await {
            Ok(probe) => probe.into_session_status(),
            Err(RuntimeError::Transport { message, .. }) => {
                RuntimeSessionStatus::Disconnected { reason: message }
            }
            Err(err) => return Err(err),
        };
        if status.is_terminal() {
            {
                let mut guard = self.state.lock().await;
                guard
                    .reconcilable_process_ids
                    .insert(handle.execution_id.clone(), handle.session_id.clone());
            }
            self.release_agent_if_owned(
                &handle.agent_id,
                &handle.execution_id,
                Some(&handle.idempotency_key),
            )
            .await;
        }
        Ok(status)
    }

    async fn request_checkpoint(
        &self,
        handle: &RuntimeSessionHandle,
        reason: &str,
    ) -> Result<CheckpointAck, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Antigravity, handle.runtime_kind)?;
        self.transport
            .request_checkpoint(&handle.session_id, reason)
            .await
    }

    async fn cancel(
        &self,
        handle: &RuntimeSessionHandle,
        reason: &str,
    ) -> Result<RuntimeStopVerification, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Antigravity, handle.runtime_kind)?;

        let graceful = match self
            .transport
            .request_graceful_cancel(&handle.session_id, reason)
            .await
        {
            Ok(res) => res,
            Err(err) => {
                return Ok(RuntimeStopVerification::Unknown {
                    reason: err.to_string(),
                });
            }
        };

        match graceful {
            GracefulCancelResult::AlreadyExited { outcome, detail } => {
                {
                    let mut guard = self.state.lock().await;
                    guard
                        .reconcilable_process_ids
                        .insert(handle.execution_id.clone(), handle.session_id.clone());
                }
                self.release_agent_if_owned(
                    &handle.agent_id,
                    &handle.execution_id,
                    Some(&handle.idempotency_key),
                )
                .await;
                return match outcome {
                    Some(natural @ (TerminalOutcome::Completed | TerminalOutcome::Failed)) => {
                        Ok(RuntimeStopVerification::AlreadyTerminal {
                            outcome: natural,
                            detail,
                        })
                    }
                    _ => Ok(RuntimeStopVerification::ConfirmedStopped { detail }),
                };
            }
            GracefulCancelResult::ProbeFailed { reason } => {
                return Ok(RuntimeStopVerification::Unknown { reason });
            }
            GracefulCancelResult::Signalled => {}
        }

        // Wait up to `cancel_grace_period` for graceful exit before escalating to force kill.
        let deadline = tokio::time::Instant::now() + self.config.cancel_grace_period;
        loop {
            match self.transport.probe_status(&handle.session_id).await {
                Ok(
                    ref probe_state @ (ProcessProbeState::ExitedSuccess { .. }
                    | ProcessProbeState::ExitedFailure { .. }
                    | ProcessProbeState::ExitedCancelled { .. }),
                ) => {
                    {
                        let mut guard = self.state.lock().await;
                        guard
                            .reconcilable_process_ids
                            .insert(handle.execution_id.clone(), handle.session_id.clone());
                    }
                    self.release_agent_if_owned(
                        &handle.agent_id,
                        &handle.execution_id,
                        Some(&handle.idempotency_key),
                    )
                    .await;
                    return Ok(match probe_state {
                        ProcessProbeState::ExitedSuccess { summary } => {
                            RuntimeStopVerification::AlreadyTerminal {
                                outcome: TerminalOutcome::Completed,
                                detail: summary.clone(),
                            }
                        }
                        ProcessProbeState::ExitedFailure { reason } => {
                            RuntimeStopVerification::AlreadyTerminal {
                                outcome: TerminalOutcome::Failed,
                                detail: Some(reason.clone()),
                            }
                        }
                        ProcessProbeState::ExitedCancelled { reason } => {
                            RuntimeStopVerification::ConfirmedStopped {
                                detail: reason
                                    .clone()
                                    .or_else(|| Some("graceful shutdown confirmed".to_string())),
                            }
                        }
                        _ => unreachable!(),
                    });
                }
                Ok(ProcessProbeState::Unknown { .. }) => {
                    // During a verified graceful-cancel window, `leader_pid` may exit and be
                    // reaped before a descendant finishes shutting down (or ignores SIGTERM).
                    // Allow remaining grace time and then escalate to `force_kill` instead of
                    // aborting cancellation early; if the transport truly cannot verify stop,
                    // `force_kill` will honestly report `Unknown`.
                }
                Ok(ProcessProbeState::Disconnected { reason }) => {
                    return Ok(RuntimeStopVerification::Unknown {
                        reason: format!("lost connection while verifying graceful stop: {reason}"),
                    });
                }
                Ok(
                    ProcessProbeState::Running
                    | ProcessProbeState::Heartbeat { .. }
                    | ProcessProbeState::CheckpointReached { .. },
                ) => {}
                Err(err) => {
                    return Ok(RuntimeStopVerification::Unknown {
                        reason: err.to_string(),
                    });
                }
            }

            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            let remaining = deadline.saturating_duration_since(now);
            tokio::time::sleep(remaining.min(self.config.cancel_poll_interval)).await;
        }

        match self.transport.force_kill(&handle.session_id).await {
            Ok(ForceKillResult::ConfirmedKilled { detail }) => {
                {
                    let mut guard = self.state.lock().await;
                    guard
                        .reconcilable_process_ids
                        .insert(handle.execution_id.clone(), handle.session_id.clone());
                }
                self.release_agent_if_owned(
                    &handle.agent_id,
                    &handle.execution_id,
                    Some(&handle.idempotency_key),
                )
                .await;
                Ok(RuntimeStopVerification::ConfirmedStopped { detail })
            }
            Ok(ForceKillResult::StillAlive { detail }) => {
                Ok(RuntimeStopVerification::StillRunning { detail })
            }
            Ok(ForceKillResult::Unknown { reason }) => {
                Ok(RuntimeStopVerification::Unknown { reason })
            }
            Err(err) => Ok(RuntimeStopVerification::Unknown {
                reason: err.to_string(),
            }),
        }
    }

    async fn reattach(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Result<RuntimeSessionStatus, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Antigravity, handle.runtime_kind)?;
        let status = match self.transport.reattach(&handle.session_id).await {
            Ok(probe) => probe.into_session_status(),
            Err(RuntimeError::Transport { message, .. }) => {
                RuntimeSessionStatus::Disconnected { reason: message }
            }
            Err(err) => return Err(err),
        };
        if status.is_terminal() {
            {
                let mut guard = self.state.lock().await;
                guard
                    .reconcilable_process_ids
                    .insert(handle.execution_id.clone(), handle.session_id.clone());
            }
            self.release_agent_if_owned(
                &handle.agent_id,
                &handle.execution_id,
                Some(&handle.idempotency_key),
            )
            .await;
        }
        Ok(status)
    }

    async fn release_reconciled_slot(
        &self,
        execution_id: &ExecutionId,
        agent_id: &AgentId,
        _host_id: Option<&HostId>,
    ) {
        let process_id = {
            let mut guard = self.state.lock().await;
            if guard
                .by_agent
                .get(agent_id)
                .is_some_and(|slot| &slot.execution_id == execution_id)
            {
                guard.by_agent.remove(agent_id);
            }
            guard
                .idempotency
                .retain(|_, handle| &handle.execution_id != execution_id);
            guard.reconcilable_process_ids.remove(execution_id)
        };
        if let Some(pid) = process_id {
            self.transport.cleanup_reconciled_state(&pid).await;
        }
    }

    async fn cached_terminal_outcome(
        &self,
        handle: &RuntimeSessionHandle,
    ) -> Option<(TerminalOutcome, Option<DateTime<Utc>>, String)> {
        let cached = self
            .transport
            .cached_terminal_outcome(&handle.session_id)
            .await?;
        {
            let mut guard = self.state.lock().await;
            guard
                .reconcilable_process_ids
                .insert(handle.execution_id.clone(), handle.session_id.clone());
        }
        Some(cached)
    }

    async fn on_session_rehydrated(&self, handle: &RuntimeSessionHandle) {
        let mut guard = self.state.lock().await;
        guard.by_agent.insert(
            handle.agent_id.clone(),
            ActiveAgentSlot {
                execution_id: handle.execution_id.clone(),
                process_id: Some(handle.session_id.clone()),
            },
        );
        guard
            .idempotency
            .insert(handle.idempotency_key.clone(), handle.clone());
        guard
            .reconcilable_process_ids
            .insert(handle.execution_id.clone(), handle.session_id.clone());
    }
}
