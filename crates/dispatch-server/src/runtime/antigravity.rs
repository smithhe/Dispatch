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
    rx: watch::Receiver<Option<InFlightLaunchOutcome>>,
}

enum SpawnHandoff {
    Pending,
    Completed(Result<ProcessSpawnReceipt, RuntimeError>),
    Taken,
    Cancelled,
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
    outcome_tx: Option<watch::Sender<Option<InFlightLaunchOutcome>>>,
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
            if release_agent
                && guard.by_agent.get(&self.agent_id).is_some_and(|slot| {
                    slot.execution_id == self.execution_id && slot.launch_token == Some(self.token)
                })
            {
                guard.by_agent.remove(&self.agent_id);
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

        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.by_agent.get(&self.agent_id).is_some_and(|slot| {
                slot.execution_id == self.execution_id && slot.launch_token == Some(self.token)
            }) {
                guard.by_agent.remove(&self.agent_id);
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

        let mut pid_to_kill = self.spawned_process_id.take();
        if let Some(handoff) = self.spawn_handoff.take() {
            let mut h = handoff.lock().unwrap_or_else(|e| e.into_inner());
            let prev = std::mem::replace(&mut *h, SpawnHandoff::Cancelled);
            if pid_to_kill.is_none()
                && let SpawnHandoff::Completed(Ok(receipt)) = prev
            {
                pid_to_kill = Some(receipt.process_id);
            }
        }

        if let Some(pid) = pid_to_kill
            && let Some(rt) = self.rt_handle.take()
        {
            let transport = Arc::clone(&self.transport);
            rt.spawn(async move {
                if matches!(
                    transport.force_kill(&pid).await,
                    Ok(ForceKillResult::ConfirmedKilled { .. })
                ) {
                    transport.cleanup_reconciled_state(&pid).await;
                }
            });
        }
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
                    Some(in_flight.rx.clone())
                } else {
                    if let Some(occupied) = guard.by_agent.get(&req.agent_id) {
                        return Err(RuntimeError::AgentOccupied {
                            agent_id: req.agent_id,
                            held_by: occupied.execution_id.clone(),
                        });
                    }
                    let token = guard.next_launch_token;
                    guard.next_launch_token = guard.next_launch_token.wrapping_add(1);
                    let (tx, rx) = watch::channel(None);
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
                            rx,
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
        // this awaiting future releases the reservation immediately AND kills any child process
        // produced by the in-flight blocking spawn instead of orphaning it.
        let handoff = Arc::new(StdMutex::new(SpawnHandoff::Pending));
        launch_guard.attach_spawn_handoff(Arc::clone(&handoff));
        let transport_for_spawn = Arc::clone(&self.transport);
        let handoff_for_spawn = Arc::clone(&handoff);
        let spawn_task = tokio::spawn(async move {
            let res = transport_for_spawn.spawn(spec).await;
            let cancelled_pid = {
                let mut h = handoff_for_spawn.lock().unwrap_or_else(|e| e.into_inner());
                if matches!(*h, SpawnHandoff::Cancelled) {
                    res.ok().map(|receipt| receipt.process_id)
                } else {
                    *h = SpawnHandoff::Completed(res);
                    None
                }
            };
            if let Some(pid) = cancelled_pid
                && matches!(
                    transport_for_spawn.force_kill(&pid).await,
                    Ok(ForceKillResult::ConfirmedKilled { .. })
                )
            {
                transport_for_spawn.cleanup_reconciled_state(&pid).await;
            }
        });

        if let Err(join_err) = spawn_task.await {
            let err = RuntimeError::Transport {
                runtime: RuntimeKind::Antigravity,
                message: format!("transport spawn task failed: {join_err}"),
            };
            launch_guard.finish_error(&err, true);
            return Err(err);
        }

        let spawn_res = {
            let mut h = handoff.lock().unwrap_or_else(|e| e.into_inner());
            match std::mem::replace(&mut *h, SpawnHandoff::Taken) {
                SpawnHandoff::Completed(res) => res,
                _ => Err(RuntimeError::Transport {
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
                Ok(ForceKillResult::ConfirmedKilled { .. })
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
        killed_pids: Arc<StdMutex<Vec<String>>>,
        kill_notified: Arc<Notify>,
    }

    impl GatedMockTransport {
        fn new() -> Self {
            Self {
                spawn_calls: AtomicUsize::new(0),
                spawn_entered: Arc::new(Notify::new()),
                spawn_release: Arc::new(Notify::new()),
                killed_pids: Arc::new(StdMutex::new(Vec::new())),
                kill_notified: Arc::new(Notify::new()),
            }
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
            self.kill_notified.notify_one();
            Ok(ForceKillResult::ConfirmedKilled {
                detail: Some("killed by gated mock".to_string()),
            })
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
    async fn cancelled_launch_releases_agent_reservation_and_kills_orphaned_child() {
        let transport = Arc::new(GatedMockTransport::new());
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

        // Drop guard MUST immediately release the agent occupancy slot.
        assert_eq!(adapter.active_execution_for_agent(&agent).await, None);

        // Once the in-flight blocking spawn completes, the orphaned child MUST be force-killed.
        transport.spawn_release.notify_one();
        tokio::time::timeout(Duration::from_secs(2), transport.kill_notified.notified())
            .await
            .expect("cancelled launch must force-kill spawned child");
        assert_eq!(
            *transport.killed_pids.lock().unwrap(),
            vec!["gated-agy-1".to_string()]
        );

        // A new launch on the same agent succeeds without hitting `AgentOccupied`.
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
        tokio::task::yield_now().await;

        transport.spawn_release.notify_one();
        let res_a = task_a.await.unwrap().expect("leader launch succeeds");
        let res_b = task_b.await.unwrap().expect("waiter launch deduplicates");

        assert_eq!(transport.spawn_calls.load(Ordering::SeqCst), 1);
        assert_eq!(res_a.handle.session_id, "gated-agy-1");
        assert_eq!(res_b.handle.session_id, "gated-agy-1");
        assert!(!res_a.deduplicated);
        assert!(res_b.deduplicated);
    }
}
