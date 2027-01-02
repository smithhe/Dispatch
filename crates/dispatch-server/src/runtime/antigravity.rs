//! Antigravity dedicated-host `agy` / `agy acp` execution adapter.
//!
//! Enforces per-ticket isolated sessions, strictly 1 active run per `AgentId`, graceful cancel
//! -> grace period -> force kill, and honest `Unknown` stop reporting when process probing fails.

use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, ExecutionId, HostId, RuntimeKind, TerminalOutcome, TicketId};
use tokio::sync::watch;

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
    launch_token: Option<u64>,
}

#[derive(Debug, Clone)]
enum LaunchErrorSnapshot {
    InvalidConfig {
        field: &'static str,
        reason: String,
    },
    InvalidRequest {
        reason: String,
    },
    RuntimeMismatch {
        expected: RuntimeKind,
        actual: RuntimeKind,
    },
    AdapterNotRegistered(RuntimeKind),
    AgentOccupied {
        agent_id: AgentId,
        held_by: ExecutionId,
    },
    SessionNotFound {
        session_id: String,
    },
    Transport {
        runtime: RuntimeKind,
        message: String,
    },
    AmbiguousLaunch {
        runtime: RuntimeKind,
        message: String,
    },
    Protocol {
        runtime: RuntimeKind,
        message: String,
    },
    HttpStatus {
        runtime: RuntimeKind,
        status: u16,
        message: String,
    },
    ResponseTooLarge {
        runtime: RuntimeKind,
        max_bytes: usize,
    },
    Timeout {
        runtime: RuntimeKind,
        operation: &'static str,
    },
}

impl LaunchErrorSnapshot {
    fn from_error(err: &RuntimeError) -> Self {
        match err {
            RuntimeError::InvalidConfig { field, reason } => Self::InvalidConfig {
                field,
                reason: reason.clone(),
            },
            RuntimeError::InvalidRequest { reason } => Self::InvalidRequest {
                reason: reason.clone(),
            },
            RuntimeError::RuntimeMismatch { expected, actual } => Self::RuntimeMismatch {
                expected: *expected,
                actual: *actual,
            },
            RuntimeError::AdapterNotRegistered(kind) => Self::AdapterNotRegistered(*kind),
            RuntimeError::AgentOccupied { agent_id, held_by } => Self::AgentOccupied {
                agent_id: agent_id.clone(),
                held_by: held_by.clone(),
            },
            RuntimeError::SessionNotFound { session_id } => Self::SessionNotFound {
                session_id: session_id.clone(),
            },
            RuntimeError::Transport { runtime, message } => Self::Transport {
                runtime: *runtime,
                message: message.clone(),
            },
            RuntimeError::AmbiguousLaunch { runtime, message } => Self::AmbiguousLaunch {
                runtime: *runtime,
                message: message.clone(),
            },
            RuntimeError::Protocol { runtime, message } => Self::Protocol {
                runtime: *runtime,
                message: message.clone(),
            },
            RuntimeError::HttpStatus {
                runtime,
                status,
                message,
            } => Self::HttpStatus {
                runtime: *runtime,
                status: *status,
                message: message.clone(),
            },
            RuntimeError::ResponseTooLarge { runtime, max_bytes } => Self::ResponseTooLarge {
                runtime: *runtime,
                max_bytes: *max_bytes,
            },
            RuntimeError::Timeout { runtime, operation } => Self::Timeout {
                runtime: *runtime,
                operation,
            },
        }
    }

    fn into_error(self) -> RuntimeError {
        match self {
            Self::InvalidConfig { field, reason } => RuntimeError::InvalidConfig { field, reason },
            Self::InvalidRequest { reason } => RuntimeError::InvalidRequest { reason },
            Self::RuntimeMismatch { expected, actual } => {
                RuntimeError::RuntimeMismatch { expected, actual }
            }
            Self::AdapterNotRegistered(kind) => RuntimeError::AdapterNotRegistered(kind),
            Self::AgentOccupied { agent_id, held_by } => {
                RuntimeError::AgentOccupied { agent_id, held_by }
            }
            Self::SessionNotFound { session_id } => RuntimeError::SessionNotFound { session_id },
            Self::Transport { runtime, message } => RuntimeError::Transport { runtime, message },
            Self::AmbiguousLaunch { runtime, message } => {
                RuntimeError::AmbiguousLaunch { runtime, message }
            }
            Self::Protocol { runtime, message } => RuntimeError::Protocol { runtime, message },
            Self::HttpStatus {
                runtime,
                status,
                message,
            } => RuntimeError::HttpStatus {
                runtime,
                status,
                message,
            },
            Self::ResponseTooLarge { runtime, max_bytes } => {
                RuntimeError::ResponseTooLarge { runtime, max_bytes }
            }
            Self::Timeout { runtime, operation } => RuntimeError::Timeout { runtime, operation },
        }
    }
}

#[derive(Debug, Clone)]
enum InFlightLaunchOutcome {
    Succeeded {
        handle: RuntimeSessionHandle,
        initial_status: RuntimeSessionStatus,
    },
    Failed(LaunchErrorSnapshot),
    Cancelled,
}

struct InFlightLaunch {
    token: u64,
    execution_id: ExecutionId,
    ticket_id: TicketId,
    agent_id: AgentId,
    tx: Arc<watch::Sender<Option<InFlightLaunchOutcome>>>,
}

/// Owns releasing (or preserving as ambiguous for reconciliation) an agent occupancy slot and its
/// in-flight idempotency entry after a cancelled `launch()` finishes verifying child termination.
///
/// Fails closed in `Drop`: if the detached cleanup task panics or aborts unexpectedly before
/// confirming termination, occupancy is retained for operator reconciliation and waiters receive
/// [`RuntimeError::AmbiguousLaunch`].
struct CancelledLaunchCleanup {
    state: Arc<StdMutex<AntigravityOccupancyState>>,
    agent_id: AgentId,
    execution_id: ExecutionId,
    idempotency_key: String,
    token: u64,
    outcome_tx: Option<Arc<watch::Sender<Option<InFlightLaunchOutcome>>>>,
    resolved: bool,
}

impl CancelledLaunchCleanup {
    fn record_spawned_pid(&self, pid: &str) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = guard.by_agent.get_mut(&self.agent_id)
            && slot.execution_id == self.execution_id
            && slot.launch_token == Some(self.token)
        {
            slot.process_id = Some(pid.to_string());
        }
        guard
            .reconcilable_process_ids
            .insert(self.execution_id.clone(), pid.to_string());
    }

    fn finish_confirmed_clean(&mut self, cleaned_pid: Option<&str>) {
        if self.resolved {
            return;
        }
        self.resolved = true;
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.by_agent.get(&self.agent_id).is_some_and(|slot| {
                slot.execution_id == self.execution_id && slot.launch_token == Some(self.token)
            }) {
                guard.by_agent.remove(&self.agent_id);
            }
            if let Some(pid) = cleaned_pid
                && guard
                    .reconcilable_process_ids
                    .get(&self.execution_id)
                    .map(String::as_str)
                    == Some(pid)
            {
                guard.reconcilable_process_ids.remove(&self.execution_id);
            }
            if guard
                .in_flight_launches
                .get(&self.idempotency_key)
                .is_some_and(|entry| entry.token == self.token)
            {
                guard.in_flight_launches.remove(&self.idempotency_key);
            }
        }
        if let Some(tx) = self.outcome_tx.take() {
            let _ = tx.send(Some(InFlightLaunchOutcome::Cancelled));
        }
    }

    fn finish_ambiguous(&mut self, message: String) {
        if self.resolved {
            return;
        }
        self.resolved = true;
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(slot) = guard.by_agent.get_mut(&self.agent_id)
                && slot.execution_id == self.execution_id
                && slot.launch_token == Some(self.token)
            {
                // Retain the occupied agent slot for reconciliation so no second process can be
                // launched on this agent while termination remains unconfirmed.
                slot.launch_token = None;
            }
            if guard
                .in_flight_launches
                .get(&self.idempotency_key)
                .is_some_and(|entry| entry.token == self.token)
            {
                guard.in_flight_launches.remove(&self.idempotency_key);
            }
        }
        if let Some(tx) = self.outcome_tx.take() {
            let err = RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Antigravity,
                message,
            };
            let _ = tx.send(Some(InFlightLaunchOutcome::Failed(
                LaunchErrorSnapshot::from_error(&err),
            )));
        }
    }
}

impl Drop for CancelledLaunchCleanup {
    fn drop(&mut self) {
        if !self.resolved {
            self.finish_ambiguous(
                "cancelled antigravity launch cleanup aborted before confirming termination; agent occupancy retained for reconciliation".to_string(),
            );
        }
    }
}

async fn cleanup_cancelled_spawned_pid(
    transport: Arc<dyn AcpProcessTransport>,
    pid: String,
    mut cleanup: CancelledLaunchCleanup,
) {
    cleanup.record_spawned_pid(&pid);
    match transport.force_kill(&pid).await {
        Ok(ForceKillResult::ConfirmedKilled { .. } | ForceKillResult::AlreadyTerminal { .. }) => {
            transport.cleanup_reconciled_state(&pid).await;
            cleanup.finish_confirmed_clean(Some(&pid));
        }
        Ok(ForceKillResult::StillAlive { detail }) => {
            cleanup.finish_ambiguous(format!(
                "cancelled launch child `{pid}` remains alive after force_kill ({})",
                detail.unwrap_or_else(|| "still alive".to_string())
            ));
        }
        Ok(ForceKillResult::Unknown { reason }) => {
            cleanup.finish_ambiguous(format!(
                "cancelled launch child `{pid}` termination could not be verified: {reason}"
            ));
        }
        Err(err) => {
            cleanup.finish_ambiguous(format!(
                "cancelled launch force_kill failed for `{pid}`: {err}"
            ));
        }
    }
}

enum SpawnHandoff {
    Pending,
    Completed(Result<ProcessSpawnReceipt, RuntimeError>),
    Taken,
    Cancelled(Box<CancelledLaunchCleanup>),
}

/// RAII cancellation guard protecting agent occupancy, in-flight idempotency deduplication, and
/// detached transport child cleanup if an awaiting `launch()` future is dropped or panics.
struct AntigravityLaunchGuard {
    state: Arc<StdMutex<AntigravityOccupancyState>>,
    transport: Arc<dyn AcpProcessTransport>,
    rt_handle: Option<tokio::runtime::Handle>,
    agent_id: AgentId,
    execution_id: ExecutionId,
    idempotency_key: String,
    token: u64,
    outcome_tx: Option<Arc<watch::Sender<Option<InFlightLaunchOutcome>>>>,
    spawn_handoff: Option<Arc<StdMutex<SpawnHandoff>>>,
    spawned_process_id: Option<String>,
    armed: bool,
}

impl AntigravityLaunchGuard {
    fn attach_spawn_handoff(&mut self, handoff: Arc<StdMutex<SpawnHandoff>>) {
        self.spawn_handoff = Some(handoff);
    }

    fn set_spawned_process_id(&mut self, process_id: String) {
        self.spawned_process_id = Some(process_id);
    }

    fn finish_error(&mut self, err: &RuntimeError, release_agent: bool) {
        self.armed = false;
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(slot) = guard.by_agent.get_mut(&self.agent_id)
                && slot.execution_id == self.execution_id
                && slot.launch_token == Some(self.token)
            {
                if release_agent {
                    guard.by_agent.remove(&self.agent_id);
                } else {
                    slot.launch_token = None;
                }
            }
            if guard
                .in_flight_launches
                .get(&self.idempotency_key)
                .is_some_and(|entry| entry.token == self.token)
            {
                guard.in_flight_launches.remove(&self.idempotency_key);
            }
        }
        if let Some(tx) = self.outcome_tx.take() {
            let _ = tx.send(Some(InFlightLaunchOutcome::Failed(
                LaunchErrorSnapshot::from_error(err),
            )));
        }
    }

    fn finish_success(
        &mut self,
        handle: RuntimeSessionHandle,
        initial_status: RuntimeSessionStatus,
    ) {
        self.armed = false;
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .reconcilable_process_ids
                .insert(self.execution_id.clone(), handle.session_id.clone());
            if guard
                .in_flight_launches
                .get(&self.idempotency_key)
                .is_some_and(|entry| entry.token == self.token)
            {
                guard.in_flight_launches.remove(&self.idempotency_key);
            }
            if initial_status.is_terminal() {
                if guard.by_agent.get(&self.agent_id).is_some_and(|slot| {
                    slot.execution_id == self.execution_id && slot.launch_token == Some(self.token)
                }) {
                    guard.by_agent.remove(&self.agent_id);
                }
            } else {
                if let Some(slot) = guard.by_agent.get_mut(&self.agent_id)
                    && slot.execution_id == self.execution_id
                {
                    slot.process_id = Some(handle.session_id.clone());
                    slot.launch_token = None;
                }
                guard
                    .idempotency
                    .insert(self.idempotency_key.clone(), handle.clone());
            }
        }
        if let Some(tx) = self.outcome_tx.take() {
            let _ = tx.send(Some(InFlightLaunchOutcome::Succeeded {
                handle,
                initial_status,
            }));
        }
    }
}

impl Drop for AntigravityLaunchGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;

        let mut cleanup = CancelledLaunchCleanup {
            state: Arc::clone(&self.state),
            agent_id: self.agent_id.clone(),
            execution_id: self.execution_id.clone(),
            idempotency_key: self.idempotency_key.clone(),
            token: self.token,
            outcome_tx: self.outcome_tx.take(),
            resolved: false,
        };

        // Never release `by_agent` occupancy synchronously while a spawned child or detached
        // `transport.spawn` is still running: hand off cleanup ownership until termination is
        // positively confirmed, or preserve ambiguous occupancy for reconciliation.
        if let Some(pid) = self.spawned_process_id.take() {
            if let Some(rt) = self.rt_handle.take() {
                let transport = Arc::clone(&self.transport);
                rt.spawn(async move {
                    cleanup_cancelled_spawned_pid(transport, pid, cleanup).await;
                });
            } else {
                cleanup.record_spawned_pid(&pid);
                cleanup.finish_ambiguous(format!(
                    "cancelled launch could not schedule force_kill for `{pid}` without active runtime"
                ));
            }
            return;
        }

        if let Some(handoff) = self.spawn_handoff.take() {
            let mut h = handoff.lock().unwrap_or_else(|e| e.into_inner());
            match std::mem::replace(&mut *h, SpawnHandoff::Taken) {
                SpawnHandoff::Pending => {
                    *h = SpawnHandoff::Cancelled(Box::new(cleanup));
                }
                SpawnHandoff::Completed(Ok(receipt)) => {
                    drop(h);
                    if let Some(rt) = self.rt_handle.take() {
                        let transport = Arc::clone(&self.transport);
                        rt.spawn(async move {
                            cleanup_cancelled_spawned_pid(transport, receipt.process_id, cleanup)
                                .await;
                        });
                    } else {
                        cleanup.record_spawned_pid(&receipt.process_id);
                        cleanup.finish_ambiguous(format!(
                            "cancelled launch could not schedule force_kill for `{}` without active runtime",
                            receipt.process_id
                        ));
                    }
                }
                SpawnHandoff::Completed(Err(RuntimeError::AmbiguousLaunch { message, .. })) => {
                    drop(h);
                    cleanup.finish_ambiguous(message);
                }
                SpawnHandoff::Completed(Err(_)) => {
                    drop(h);
                    cleanup.finish_confirmed_clean(None);
                }
                SpawnHandoff::Taken => {
                    drop(h);
                    cleanup.finish_ambiguous(
                        "cancelled antigravity launch dropped after spawn handoff was taken; retaining occupancy for reconciliation".to_string(),
                    );
                }
                SpawnHandoff::Cancelled(prev) => {
                    *h = SpawnHandoff::Cancelled(prev);
                    drop(h);
                    cleanup.resolved = true;
                }
            }
            return;
        }

        // Cancelled before `transport.spawn` was ever dispatched: safe to release immediately.
        cleanup.finish_confirmed_clean(None);
    }
}

#[derive(Default)]
struct AntigravityOccupancyState {
    by_agent: HashMap<AgentId, ActiveAgentSlot>,
    idempotency: HashMap<String, RuntimeSessionHandle>,
    in_flight_launches: HashMap<String, InFlightLaunch>,
    next_launch_token: u64,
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
    state: Arc<StdMutex<AntigravityOccupancyState>>,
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
            state: Arc::new(StdMutex::new(AntigravityOccupancyState::default())),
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
            .unwrap_or_else(|e| e.into_inner())
            .by_agent
            .get(agent_id)
            .map(|slot| slot.execution_id.clone())
    }

    #[cfg(test)]
    fn in_flight_waiter_count(&self, idempotency_key: &str) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .in_flight_launches
            .get(idempotency_key)
            .map(|entry| entry.tx.receiver_count())
            .unwrap_or(0)
    }

    /// Registers an active session after coordinator restart rehydration so per-agent occupancy
    /// stays synchronized with rehydrated `ExecutionLocks`.
    pub async fn register_rehydrated_session(&self, handle: RuntimeSessionHandle) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .reconcilable_process_ids
            .insert(handle.execution_id.clone(), handle.session_id.clone());
        guard.by_agent.insert(
            handle.agent_id.clone(),
            ActiveAgentSlot {
                execution_id: handle.execution_id.clone(),
                process_id: Some(handle.session_id.clone()),
                launch_token: None,
            },
        );
        guard
            .idempotency
            .insert(handle.idempotency_key.clone(), handle);
    }

    fn release_agent_if_owned(
        &self,
        agent_id: &AgentId,
        execution_id: &ExecutionId,
        idempotency_key: Option<&str>,
    ) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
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

        // Atomic idempotency check (active + in-flight) + strict 1-active-run-per-agent
        // reservation protected by a RAII cancellation guard.
        let mut launch_guard = loop {
            let waiter_rx = {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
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
                if let Some(in_flight) = guard.in_flight_launches.get(&req.idempotency_key) {
                    if in_flight.execution_id != req.execution_id
                        || in_flight.ticket_id != req.ticket_id
                        || in_flight.agent_id != req.agent_id
                    {
                        return Err(RuntimeError::InvalidRequest {
                            reason:
                                "idempotency_key already bound to a different execution/ticket/agent"
                                    .to_string(),
                        });
                    }
                    Some(in_flight.tx.subscribe())
                } else {
                    if let Some(occupied) = guard.by_agent.get(&req.agent_id) {
                        return Err(RuntimeError::AgentOccupied {
                            agent_id: req.agent_id,
                            held_by: occupied.execution_id.clone(),
                        });
                    }
                    let token = guard.next_launch_token;
                    guard.next_launch_token = guard.next_launch_token.wrapping_add(1);
                    let (tx, _initial_rx) = watch::channel(None);
                    let tx = Arc::new(tx);
                    guard.by_agent.insert(
                        req.agent_id.clone(),
                        ActiveAgentSlot {
                            execution_id: req.execution_id.clone(),
                            process_id: None,
                            launch_token: Some(token),
                        },
                    );
                    guard.in_flight_launches.insert(
                        req.idempotency_key.clone(),
                        InFlightLaunch {
                            token,
                            execution_id: req.execution_id.clone(),
                            ticket_id: req.ticket_id.clone(),
                            agent_id: req.agent_id.clone(),
                            tx: Arc::clone(&tx),
                        },
                    );
                    break AntigravityLaunchGuard {
                        state: Arc::clone(&self.state),
                        transport: Arc::clone(&self.transport),
                        rt_handle: tokio::runtime::Handle::try_current().ok(),
                        agent_id: req.agent_id.clone(),
                        execution_id: req.execution_id.clone(),
                        idempotency_key: req.idempotency_key.clone(),
                        token,
                        outcome_tx: Some(tx),
                        spawn_handoff: None,
                        spawned_process_id: None,
                        armed: true,
                    };
                }
            };

            let mut rx = waiter_rx.expect("waiter_rx present when loop did not break");
            let outcome = match rx.wait_for(|val| val.is_some()).await {
                Ok(val) => val.clone().expect("wait_for guarantees Some"),
                Err(_) => InFlightLaunchOutcome::Cancelled,
            };
            match outcome {
                InFlightLaunchOutcome::Succeeded {
                    handle,
                    initial_status,
                } => {
                    return Ok(RuntimeLaunchReceipt {
                        handle,
                        deduplicated: true,
                        launched_at: Utc::now(),
                        initial_status,
                    });
                }
                InFlightLaunchOutcome::Failed(err_snapshot) => {
                    return Err(err_snapshot.into_error());
                }
                InFlightLaunchOutcome::Cancelled => continue,
            }
        };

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

        // Execute `transport.spawn` on a detached task coordinated via `SpawnHandoff` so dropping
        // this awaiting future retains agent occupancy until any spawned child's termination is
        // positively confirmed (or preserves ambiguous occupancy for reconciliation on failure).
        let handoff = Arc::new(StdMutex::new(SpawnHandoff::Pending));
        launch_guard.attach_spawn_handoff(Arc::clone(&handoff));
        let transport_for_spawn = Arc::clone(&self.transport);
        let handoff_for_spawn = Arc::clone(&handoff);
        let spawn_task = tokio::spawn(async move {
            let res = transport_for_spawn.spawn(spec).await;
            let cancelled_cleanup = {
                let mut h = handoff_for_spawn.lock().unwrap_or_else(|e| e.into_inner());
                match std::mem::replace(&mut *h, SpawnHandoff::Taken) {
                    SpawnHandoff::Cancelled(cleanup) => {
                        *h = SpawnHandoff::Taken;
                        Some((cleanup, res))
                    }
                    _ => {
                        *h = SpawnHandoff::Completed(res);
                        None
                    }
                }
            };
            if let Some((mut cleanup, spawn_res)) = cancelled_cleanup {
                match spawn_res {
                    Ok(receipt) => {
                        cleanup_cancelled_spawned_pid(
                            transport_for_spawn,
                            receipt.process_id,
                            *cleanup,
                        )
                        .await;
                    }
                    Err(RuntimeError::AmbiguousLaunch { message, .. }) => {
                        cleanup.finish_ambiguous(message);
                    }
                    Err(_) => {
                        cleanup.finish_confirmed_clean(None);
                    }
                }
            }
        });

        if let Err(join_err) = spawn_task.await {
            // A panicking spawn task may already have spawned an OS child process; fail closed
            // and retain occupancy for reconciliation.
            let err = RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Antigravity,
                message: format!("transport spawn task failed: {join_err}"),
            };
            launch_guard.finish_error(&err, false);
            return Err(err);
        }

        let spawn_res = {
            let mut h = handoff.lock().unwrap_or_else(|e| e.into_inner());
            match std::mem::replace(&mut *h, SpawnHandoff::Taken) {
                SpawnHandoff::Completed(res) => res,
                _ => Err(RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Antigravity,
                    message: "transport spawn handoff did not complete".to_string(),
                }),
            }
        };

        let receipt = match spawn_res {
            Ok(r) => r,
            Err(err) => {
                let release_agent = !matches!(err, RuntimeError::AmbiguousLaunch { .. });
                launch_guard.finish_error(&err, release_agent);
                return Err(err);
            }
        };

        launch_guard.set_spawned_process_id(receipt.process_id.clone());

        if validate_session_id(RuntimeKind::Antigravity, &receipt.process_id).is_err() {
            // Attempt to kill the just-spawned process so it cannot run orphaned. Only release
            // the agent occupancy slot if termination is confirmed.
            if matches!(
                self.transport.force_kill(&receipt.process_id).await,
                Ok(ForceKillResult::ConfirmedKilled { .. }
                    | ForceKillResult::AlreadyTerminal { .. })
            ) {
                self.transport
                    .cleanup_reconciled_state(&receipt.process_id)
                    .await;
                let err = RuntimeError::Protocol {
                    runtime: RuntimeKind::Antigravity,
                    message: "transport returned invalid process_id after spawn (process killed)"
                        .to_string(),
                };
                launch_guard.finish_error(&err, true);
                return Err(err);
            }
            let err = RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Antigravity,
                message: "transport returned invalid process_id after spawn and kill could not be confirmed".to_string(),
            };
            launch_guard.finish_error(&err, false);
            return Err(err);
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

        launch_guard.finish_success(handle.clone(), receipt.initial_status.clone());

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
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard
                    .reconcilable_process_ids
                    .insert(handle.execution_id.clone(), handle.session_id.clone());
            }
            self.release_agent_if_owned(
                &handle.agent_id,
                &handle.execution_id,
                Some(&handle.idempotency_key),
            );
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
                    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    guard
                        .reconcilable_process_ids
                        .insert(handle.execution_id.clone(), handle.session_id.clone());
                }
                self.release_agent_if_owned(
                    &handle.agent_id,
                    &handle.execution_id,
                    Some(&handle.idempotency_key),
                );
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
                        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        guard
                            .reconcilable_process_ids
                            .insert(handle.execution_id.clone(), handle.session_id.clone());
                    }
                    self.release_agent_if_owned(
                        &handle.agent_id,
                        &handle.execution_id,
                        Some(&handle.idempotency_key),
                    );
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
                    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    guard
                        .reconcilable_process_ids
                        .insert(handle.execution_id.clone(), handle.session_id.clone());
                }
                self.release_agent_if_owned(
                    &handle.agent_id,
                    &handle.execution_id,
                    Some(&handle.idempotency_key),
                );
                Ok(RuntimeStopVerification::ConfirmedStopped { detail })
            }
            Ok(ForceKillResult::AlreadyTerminal { outcome, detail }) => {
                {
                    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    guard
                        .reconcilable_process_ids
                        .insert(handle.execution_id.clone(), handle.session_id.clone());
                }
                self.release_agent_if_owned(
                    &handle.agent_id,
                    &handle.execution_id,
                    Some(&handle.idempotency_key),
                );
                match outcome {
                    natural @ (TerminalOutcome::Completed | TerminalOutcome::Failed) => {
                        Ok(RuntimeStopVerification::AlreadyTerminal {
                            outcome: natural,
                            detail,
                        })
                    }
                    TerminalOutcome::Cancelled => {
                        Ok(RuntimeStopVerification::ConfirmedStopped { detail })
                    }
                }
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
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard
                    .reconcilable_process_ids
                    .insert(handle.execution_id.clone(), handle.session_id.clone());
            }
            self.release_agent_if_owned(
                &handle.agent_id,
                &handle.execution_id,
                Some(&handle.idempotency_key),
            );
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
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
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
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .reconcilable_process_ids
                .insert(handle.execution_id.clone(), handle.session_id.clone());
        }
        Some(cached)
    }

    async fn on_session_rehydrated(&self, handle: &RuntimeSessionHandle) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.by_agent.insert(
            handle.agent_id.clone(),
            ActiveAgentSlot {
                execution_id: handle.execution_id.clone(),
                process_id: Some(handle.session_id.clone()),
                launch_token: None,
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use dispatch_core::{OrgId, ProjectId};
    use tokio::sync::Notify;

    use super::*;

    struct GatedMockTransport {
        spawn_calls: AtomicUsize,
        spawn_entered: Arc<Notify>,
        spawn_release: Arc<Notify>,
        next_spawn_error: Arc<StdMutex<Option<RuntimeError>>>,
        killed_pids: Arc<StdMutex<Vec<String>>>,
        kill_entered: Arc<Notify>,
        kill_release: Option<Arc<Notify>>,
        force_kill_outcome: Arc<StdMutex<Result<ForceKillResult, RuntimeError>>>,
    }

    impl GatedMockTransport {
        fn new() -> Self {
            Self {
                spawn_calls: AtomicUsize::new(0),
                spawn_entered: Arc::new(Notify::new()),
                spawn_release: Arc::new(Notify::new()),
                next_spawn_error: Arc::new(StdMutex::new(None)),
                killed_pids: Arc::new(StdMutex::new(Vec::new())),
                kill_entered: Arc::new(Notify::new()),
                kill_release: None,
                force_kill_outcome: Arc::new(StdMutex::new(Ok(ForceKillResult::ConfirmedKilled {
                    detail: Some("killed by gated mock".to_string()),
                }))),
            }
        }

        fn with_gated_kill(mut self) -> (Self, Arc<Notify>) {
            let release = Arc::new(Notify::new());
            self.kill_release = Some(Arc::clone(&release));
            (self, release)
        }
    }

    #[async_trait]
    impl AcpProcessTransport for GatedMockTransport {
        async fn spawn(
            &self,
            _spec: ProcessLaunchSpec,
        ) -> Result<ProcessSpawnReceipt, RuntimeError> {
            let n = self.spawn_calls.fetch_add(1, Ordering::SeqCst) + 1;
            self.spawn_entered.notify_one();
            self.spawn_release.notified().await;
            if let Some(err) = self.next_spawn_error.lock().unwrap().take() {
                return Err(err);
            }
            Ok(ProcessSpawnReceipt {
                process_id: format!("gated-agy-{n}"),
                deduplicated: false,
                initial_status: RuntimeSessionStatus::Running,
            })
        }

        async fn probe_status(&self, _process_id: &str) -> Result<ProcessProbeState, RuntimeError> {
            Ok(ProcessProbeState::Running)
        }

        async fn request_checkpoint(
            &self,
            _process_id: &str,
            _reason: &str,
        ) -> Result<CheckpointAck, RuntimeError> {
            Ok(CheckpointAck::Unsupported)
        }

        async fn request_graceful_cancel(
            &self,
            _process_id: &str,
            _reason: &str,
        ) -> Result<GracefulCancelResult, RuntimeError> {
            Ok(GracefulCancelResult::Signalled)
        }

        async fn force_kill(&self, process_id: &str) -> Result<ForceKillResult, RuntimeError> {
            self.killed_pids
                .lock()
                .unwrap()
                .push(process_id.to_string());
            self.kill_entered.notify_one();
            if let Some(ref gate) = self.kill_release {
                gate.notified().await;
            }
            match &*self.force_kill_outcome.lock().unwrap() {
                Ok(res) => Ok(res.clone()),
                Err(err) => Err(LaunchErrorSnapshot::from_error(err).into_error()),
            }
        }

        async fn reattach(&self, _process_id: &str) -> Result<ProcessProbeState, RuntimeError> {
            Ok(ProcessProbeState::Running)
        }
    }

    fn sample_req(exec: &str, ticket: &str, agent: &str, idem: &str) -> RuntimeLaunchRequest {
        let mut req = RuntimeLaunchRequest::new(
            ExecutionId::new(exec).unwrap(),
            OrgId::new("org_test").unwrap(),
            ProjectId::new("proj_test").unwrap(),
            TicketId::new(ticket).unwrap(),
            AgentId::new(agent).unwrap(),
            None,
            RuntimeKind::Antigravity,
            "run task",
        );
        req.idempotency_key = idem.to_string();
        req
    }

    #[tokio::test]
    async fn cancelled_launch_retains_occupancy_until_child_termination_is_confirmed() {
        let (transport, kill_release) = GatedMockTransport::new().with_gated_kill();
        let transport = Arc::new(transport);
        let adapter = Arc::new(
            AntigravityAdapter::new(
                AntigravityAdapterConfig::default(),
                Arc::clone(&transport) as Arc<dyn AcpProcessTransport>,
            )
            .unwrap(),
        );
        let agent = AgentId::new("agent_cancel_cleanup").unwrap();
        let req1 = sample_req("exec_c1", "ticket_c1", agent.as_str(), "idem_c1");

        let adapter_task = Arc::clone(&adapter);
        let handle = tokio::spawn(async move { adapter_task.launch(req1).await });
        transport.spawn_entered.notified().await;

        assert_eq!(
            adapter.active_execution_for_agent(&agent).await,
            Some(ExecutionId::new("exec_c1").unwrap())
        );

        // Cancel (abort) the awaiting launch task while `transport.spawn` is still blocked.
        handle.abort();
        let _ = handle.await;

        // Occupancy MUST remain held while detached spawn + cleanup are still running!
        assert_eq!(
            adapter.active_execution_for_agent(&agent).await,
            Some(ExecutionId::new("exec_c1").unwrap())
        );
        let occupied_err = adapter
            .launch(sample_req(
                "exec_premature",
                "ticket_premature",
                agent.as_str(),
                "idem_premature",
            ))
            .await
            .expect_err(
                "must reject overlapping launch before cancelled child termination is confirmed",
            );
        assert!(matches!(occupied_err, RuntimeError::AgentOccupied { .. }));

        // Release spawn; cleanup must invoke force_kill and STILL hold occupancy while force_kill
        // is in progress.
        transport.spawn_release.notify_one();
        tokio::time::timeout(Duration::from_secs(2), transport.kill_entered.notified())
            .await
            .expect("cancelled launch must force-kill spawned child");
        assert_eq!(
            *transport.killed_pids.lock().unwrap(),
            vec!["gated-agy-1".to_string()]
        );
        assert_eq!(
            adapter.active_execution_for_agent(&agent).await,
            Some(ExecutionId::new("exec_c1").unwrap()),
            "occupancy must remain held until force_kill confirms termination"
        );

        // Once force_kill confirms termination, occupancy is released cleanly.
        kill_release.notify_one();
        tokio::time::timeout(Duration::from_secs(2), async {
            while adapter.active_execution_for_agent(&agent).await.is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("occupancy should be released once child termination is confirmed");

        // A new launch on the same agent now succeeds cleanly.
        let req2 = sample_req("exec_c2", "ticket_c2", agent.as_str(), "idem_c2");
        let adapter_next = Arc::clone(&adapter);
        let next_handle = tokio::spawn(async move { adapter_next.launch(req2).await });
        transport.spawn_entered.notified().await;
        transport.spawn_release.notify_one();
        let receipt = next_handle
            .await
            .unwrap()
            .expect("subsequent launch succeeds");
        assert_eq!(receipt.handle.session_id, "gated-agy-2");
    }

    #[tokio::test]
    async fn cancelled_launch_preserves_occupancy_when_termination_is_unconfirmed_or_ambiguous() {
        let cases: Vec<(
            &str,
            Option<RuntimeError>,
            Result<ForceKillResult, RuntimeError>,
        )> = vec![
            (
                "still_alive",
                None,
                Ok(ForceKillResult::StillAlive {
                    detail: Some("descendant ignored SIGKILL".to_string()),
                }),
            ),
            (
                "unknown_kill",
                None,
                Ok(ForceKillResult::Unknown {
                    reason: "proc probe failed".to_string(),
                }),
            ),
            (
                "kill_err",
                None,
                Err(RuntimeError::Transport {
                    runtime: RuntimeKind::Antigravity,
                    message: "kill transport error".to_string(),
                }),
            ),
            (
                "ambiguous_spawn",
                Some(RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Antigravity,
                    message: "spawn failed and child remained alive".to_string(),
                }),
                Ok(ForceKillResult::ConfirmedKilled { detail: None }),
            ),
        ];

        for (label, spawn_err, kill_outcome) in cases {
            let transport = Arc::new(GatedMockTransport::new());
            *transport.next_spawn_error.lock().unwrap() = spawn_err;
            *transport.force_kill_outcome.lock().unwrap() = kill_outcome;
            let adapter = Arc::new(
                AntigravityAdapter::new(
                    AntigravityAdapterConfig::default(),
                    Arc::clone(&transport) as Arc<dyn AcpProcessTransport>,
                )
                .unwrap(),
            );
            let agent = AgentId::new(format!("agent_{label}")).unwrap();
            let exec_id = ExecutionId::new(format!("exec_{label}")).unwrap();
            let idem_key = format!("idem_{label}");
            let req = sample_req(
                exec_id.as_str(),
                &format!("ticket_{label}"),
                agent.as_str(),
                &idem_key,
            );
            let waiter_req = req.clone();

            let ad_leader = Arc::clone(&adapter);
            let leader = tokio::spawn(async move { ad_leader.launch(req).await });
            transport.spawn_entered.notified().await;

            // Attach a concurrent identical waiter before cancelling the leader.
            let ad_waiter = Arc::clone(&adapter);
            let waiter = tokio::spawn(async move { ad_waiter.launch(waiter_req).await });
            tokio::time::timeout(Duration::from_secs(2), async {
                while adapter.in_flight_waiter_count(&idem_key) < 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("waiter must subscribe to in-flight launch");

            leader.abort();
            let _ = leader.await;
            transport.spawn_release.notify_one();

            // Waiter must fail closed with `AmbiguousLaunch` instead of launching a duplicate.
            let waiter_err = tokio::time::timeout(Duration::from_secs(2), waiter)
                .await
                .expect("waiter must resolve after cancelled cleanup finishes")
                .unwrap()
                .expect_err("waiter must not succeed when termination is unconfirmed");
            assert!(
                matches!(waiter_err, RuntimeError::AmbiguousLaunch { .. }),
                "case `{label}`: expected AmbiguousLaunch for waiter, got: {waiter_err:?}"
            );
            assert_eq!(
                transport.spawn_calls.load(Ordering::SeqCst),
                1,
                "case `{label}`: must never spawn duplicate process"
            );

            // Agent occupancy MUST remain retained for operator reconciliation.
            assert_eq!(
                adapter.active_execution_for_agent(&agent).await,
                Some(exec_id.clone()),
                "case `{label}`: occupancy must remain retained for reconciliation"
            );
            let overlap_err = adapter
                .launch(sample_req(
                    &format!("exec_next_{label}"),
                    &format!("ticket_next_{label}"),
                    agent.as_str(),
                    &format!("idem_next_{label}"),
                ))
                .await
                .expect_err("overlapping launch must be rejected while ambiguous slot is held");
            assert!(matches!(overlap_err, RuntimeError::AgentOccupied { .. }));

            // Reconciliation via `release_reconciled_slot` clears the retained occupancy cleanly.
            adapter
                .release_reconciled_slot(&exec_id, &agent, None)
                .await;
            assert_eq!(adapter.active_execution_for_agent(&agent).await, None);
        }
    }

    #[tokio::test]
    async fn concurrent_identical_launches_deduplicate_atomically_and_reject_conflicts() {
        let transport = Arc::new(GatedMockTransport::new());
        let adapter = Arc::new(
            AntigravityAdapter::new(
                AntigravityAdapterConfig::default(),
                Arc::clone(&transport) as Arc<dyn AcpProcessTransport>,
            )
            .unwrap(),
        );

        let req_a = sample_req("exec_dedup", "ticket_dedup", "agent_dedup", "idem_shared");
        let req_b = req_a.clone();
        let req_conflict = sample_req("exec_other", "ticket_other", "agent_other", "idem_shared");

        let ad_a = Arc::clone(&adapter);
        let task_a = tokio::spawn(async move { ad_a.launch(req_a).await });
        transport.spawn_entered.notified().await;

        // Conflicting request sharing the in-flight `idempotency_key` MUST fail with InvalidRequest
        // immediately without invoking `transport.spawn`.
        let conflict_err = adapter
            .launch(req_conflict)
            .await
            .expect_err("conflicting idempotency_key must fail");
        assert!(matches!(conflict_err, RuntimeError::InvalidRequest { .. }));

        // Concurrent identical launch MUST wait on the leader and deduplicate cleanly instead of
        // spawning a second process or failing with `AgentOccupied`.
        let ad_b = Arc::clone(&adapter);
        let task_b = tokio::spawn(async move { ad_b.launch(req_b).await });
        tokio::time::timeout(Duration::from_secs(2), async {
            while adapter.in_flight_waiter_count("idem_shared") < 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("waiter must subscribe to in-flight watch channel");
        assert_eq!(adapter.in_flight_waiter_count("idem_shared"), 1);

        transport.spawn_release.notify_one();
        let res_a = task_a.await.unwrap().expect("leader launch succeeds");
        let res_b = task_b.await.unwrap().expect("waiter launch deduplicates");

        assert_eq!(transport.spawn_calls.load(Ordering::SeqCst), 1);
        assert_eq!(res_a.handle.session_id, "gated-agy-1");
        assert_eq!(res_b.handle.session_id, "gated-agy-1");
        assert!(!res_a.deduplicated);
        assert!(res_b.deduplicated);
    }

    #[tokio::test]
    async fn spawn_blocking_panic_retains_occupancy_for_normal_and_cancelled_launches() {
        // 1) Normal launch hitting a `spawn_blocking` panic inside `StdAcpProcessTransport::spawn`
        //    MUST receive `AmbiguousLaunch` and retain occupancy until reconciliation.
        let transport_normal = Arc::new(
            StdAcpProcessTransport::new()
                .with_spawn_blocking_hook(Arc::new(|| panic!("simulated normal spawn panic"))),
        );
        let adapter_normal = AntigravityAdapter::new(
            AntigravityAdapterConfig::default(),
            transport_normal as Arc<dyn AcpProcessTransport>,
        )
        .unwrap();
        let agent_normal = AgentId::new("agent_spawn_panic_normal").unwrap();
        let exec_normal = ExecutionId::new("exec_spawn_panic_normal").unwrap();

        let err = adapter_normal
            .launch(sample_req(
                exec_normal.as_str(),
                "ticket_spawn_panic_normal",
                agent_normal.as_str(),
                "idem_spawn_panic_normal",
            ))
            .await
            .expect_err("panicking spawn_blocking must fail with AmbiguousLaunch");
        assert!(
            matches!(err, RuntimeError::AmbiguousLaunch { .. }),
            "expected AmbiguousLaunch, got: {err:?}"
        );
        assert_eq!(
            adapter_normal
                .active_execution_for_agent(&agent_normal)
                .await,
            Some(exec_normal.clone()),
            "occupancy must be retained after spawn_blocking panic"
        );
        let overlap = adapter_normal
            .launch(sample_req(
                "exec_spawn_panic_overlap",
                "ticket_spawn_panic_overlap",
                agent_normal.as_str(),
                "idem_spawn_panic_overlap",
            ))
            .await
            .expect_err("overlapping launch must be rejected while occupancy is retained");
        assert!(matches!(overlap, RuntimeError::AgentOccupied { .. }));
        adapter_normal
            .release_reconciled_slot(&exec_normal, &agent_normal, None)
            .await;
        assert_eq!(
            adapter_normal
                .active_execution_for_agent(&agent_normal)
                .await,
            None
        );

        // 2) Cancelled launch whose inner `spawn_blocking` panics MUST also fail closed in
        //    `AntigravityLaunchGuard` handoff: retain occupancy and resolve waiters with
        //    `AmbiguousLaunch` instead of releasing occupancy cleanly!
        let gate = Arc::new((StdMutex::new((false, false)), std::sync::Condvar::new()));
        let hook_gate = Arc::clone(&gate);
        let transport_cancel = Arc::new(StdAcpProcessTransport::new().with_spawn_blocking_hook(
            Arc::new(move || {
                let (lock, cvar) = &*hook_gate;
                let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
                state.0 = true;
                cvar.notify_all();
                while !state.1 {
                    state = cvar.wait(state).unwrap_or_else(|e| e.into_inner());
                }
                panic!("simulated cancelled spawn_blocking panic");
            }),
        ));
        let adapter_cancel = Arc::new(
            AntigravityAdapter::new(
                AntigravityAdapterConfig::default(),
                transport_cancel as Arc<dyn AcpProcessTransport>,
            )
            .unwrap(),
        );
        let agent_cancel = AgentId::new("agent_spawn_panic_cancel").unwrap();
        let exec_cancel = ExecutionId::new("exec_spawn_panic_cancel").unwrap();
        let idem_cancel = "idem_spawn_panic_cancel";
        let req_leader = sample_req(
            exec_cancel.as_str(),
            "ticket_spawn_panic_cancel",
            agent_cancel.as_str(),
            idem_cancel,
        );
        let req_waiter = req_leader.clone();

        let ad_leader = Arc::clone(&adapter_cancel);
        let leader = tokio::spawn(async move { ad_leader.launch(req_leader).await });

        let wait_gate = Arc::clone(&gate);
        tokio::task::spawn_blocking(move || {
            let (lock, cvar) = &*wait_gate;
            let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
            while !state.0 {
                state = cvar.wait(state).unwrap_or_else(|e| e.into_inner());
            }
        })
        .await
        .unwrap();

        let ad_waiter = Arc::clone(&adapter_cancel);
        let waiter = tokio::spawn(async move { ad_waiter.launch(req_waiter).await });
        tokio::time::timeout(Duration::from_secs(2), async {
            while adapter_cancel.in_flight_waiter_count(idem_cancel) < 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("waiter must subscribe to in-flight launch");

        leader.abort();
        let _ = leader.await;

        {
            let (lock, cvar) = &*gate;
            let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
            state.1 = true;
            cvar.notify_all();
        }

        let waiter_err = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("waiter resolves once panicking spawn_blocking completes")
            .unwrap()
            .expect_err("waiter must receive AmbiguousLaunch");
        assert!(
            matches!(waiter_err, RuntimeError::AmbiguousLaunch { .. }),
            "expected AmbiguousLaunch for waiter, got: {waiter_err:?}"
        );
        assert_eq!(
            adapter_cancel
                .active_execution_for_agent(&agent_cancel)
                .await,
            Some(exec_cancel.clone()),
            "cancelled launch handoff must retain occupancy when spawn_blocking panics"
        );
    }

    #[tokio::test]
    async fn cancel_propagates_already_terminal_when_force_kill_drains_late_completion() {
        for expected_outcome in [TerminalOutcome::Completed, TerminalOutcome::Failed] {
            let transport = Arc::new(GatedMockTransport::new());
            *transport.force_kill_outcome.lock().unwrap() = Ok(ForceKillResult::AlreadyTerminal {
                outcome: expected_outcome,
                detail: Some("delayed natural prompt outcome".to_string()),
            });
            let cfg = AntigravityAdapterConfig {
                cancel_grace_period: Duration::from_millis(15),
                cancel_poll_interval: Duration::from_millis(5),
                ..AntigravityAdapterConfig::default()
            };
            let adapter = Arc::new(
                AntigravityAdapter::new(
                    cfg,
                    Arc::clone(&transport) as Arc<dyn AcpProcessTransport>,
                )
                .unwrap(),
            );
            let agent =
                AgentId::new(format!("agent_late_{expected_outcome:?}").to_lowercase()).unwrap();
            let req = sample_req(
                &format!("exec_late_{expected_outcome:?}").to_lowercase(),
                &format!("ticket_late_{expected_outcome:?}").to_lowercase(),
                agent.as_str(),
                &format!("idem_late_{expected_outcome:?}").to_lowercase(),
            );

            let ad_launch = Arc::clone(&adapter);
            let launch_task = tokio::spawn(async move { ad_launch.launch(req).await });
            transport.spawn_entered.notified().await;
            transport.spawn_release.notify_one();
            let receipt = launch_task.await.unwrap().expect("launch succeeds");

            let stop = adapter
                .cancel(&receipt.handle, "stop racing late completion")
                .await
                .expect("cancel succeeds");
            assert_eq!(
                *transport.killed_pids.lock().unwrap(),
                vec![receipt.handle.session_id.clone()],
                "cancel must have escalated to force_kill"
            );
            assert!(
                matches!(
                    stop,
                    RuntimeStopVerification::AlreadyTerminal { outcome, .. }
                        if outcome == expected_outcome
                ),
                "expected AlreadyTerminal({expected_outcome:?}), got: {stop:?}"
            );
            assert_eq!(
                adapter.active_execution_for_agent(&agent).await,
                None,
                "agent occupancy should be released once terminal outcome is confirmed"
            );
        }
    }
}
