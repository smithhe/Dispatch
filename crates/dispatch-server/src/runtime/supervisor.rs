//! Execution guardrail supervisor, disconnect recovery, startup lock rehydration,
//! and honest `Stop Ticket` / `Stop Project` + `UnknownHold` reconciliation engine.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use dispatch_core::{
    AgentId, ExecutionError, ExecutionGuardrails, ExecutionId, ExecutionLocks, ExecutionOutcome,
    ExecutionRecord, GuardrailError, OrgId, OrgRoster, ProjectGuardrailStatus, ProjectGuardrails,
    ProjectId, ProjectLimitExceeded, ProjectUsage, RuntimeKind, StopScope, SubtaskScope,
    TerminalOutcome, TicketId,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::Mutex;

use super::RuntimeRegistry;
use super::store::{ExecutionRuntimeStore, PersistedRuntimeSession, RuntimeStoreError};
use super::types::{
    RuntimeClock, RuntimeError, RuntimeLaunchReceipt, RuntimeLaunchRequest, RuntimeSessionHandle,
    RuntimeSessionStatus, RuntimeStopVerification, TokioClock,
};

/// Guardrail configuration for [`ExecutionSupervisor`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SupervisorConfig {
    /// Per-execution timers (default: 10m stall / 45m soft checkpoint / 90m hard ceiling).
    pub execution_guardrails: ExecutionGuardrails,
    /// Project-wide caps (default: 4h active / 15 attempts / 3 unsuccessful review rounds).
    pub project_guardrails: ProjectGuardrails,
}

impl SupervisorConfig {
    /// Validates both execution and project guardrail policies.
    pub fn validate(&self) -> Result<(), GuardrailError> {
        self.execution_guardrails.validate()?;
        self.project_guardrails.validate()?;
        Ok(())
    }
}

/// Structured lifecycle, guardrail, disconnect, stop, and reconciliation events emitted by
/// [`ExecutionSupervisor`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum SupervisorEvent {
    ExecutionLaunched {
        execution_id: ExecutionId,
        ticket_id: TicketId,
        project_id: ProjectId,
        agent_id: AgentId,
        runtime: RuntimeKind,
        deduplicated: bool,
    },
    HeartbeatRecorded {
        execution_id: ExecutionId,
        at: DateTime<Utc>,
    },
    SessionDisconnected {
        execution_id: ExecutionId,
        reason: String,
    },
    SessionReattached {
        execution_id: ExecutionId,
        status: RuntimeSessionStatus,
    },
    StallCancelled {
        execution_id: ExecutionId,
        idle_secs: i64,
        verification: RuntimeStopVerification,
    },
    CheckpointYielded {
        execution_id: ExecutionId,
        active_secs: i64,
        continued: bool,
        reason: String,
    },
    HardCeilingReached {
        execution_id: ExecutionId,
        active_secs: i64,
        verification: RuntimeStopVerification,
    },
    ProjectBudgetExhausted {
        project_id: ProjectId,
        reasons: Vec<ProjectLimitExceeded>,
        usage: ProjectUsage,
    },
    StopRequested {
        scope: StopScope,
        target_id: String,
        affected_executions: Vec<ExecutionId>,
    },
    ExecutionEnteredUnknownHold {
        execution_id: ExecutionId,
        reason: String,
    },
    ExecutionReconciled {
        execution_id: ExecutionId,
        outcome: TerminalOutcome,
        note: String,
    },
    ExecutionFinished {
        execution_id: ExecutionId,
        outcome: TerminalOutcome,
        elapsed_active_secs: i64,
    },
}

/// Honest outcome of executing `Stop Ticket` or `Stop Project` across active runtime sessions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SupervisorStopOutcome {
    pub scope: StopScope,
    pub target_id: String,
    pub confirmed_cancelled: Vec<ExecutionId>,
    /// Executions that had already terminated naturally (`Completed` or `Failed`) before
    /// cancellation took effect, preserved rather than reported as cancelled.
    #[serde(default)]
    pub already_terminal: Vec<(ExecutionId, TerminalOutcome)>,
    pub entered_unknown_hold: Vec<ExecutionId>,
    pub already_held_unknown: Vec<ExecutionId>,
}

/// Summary returned by [`ExecutionSupervisor::reconcile_unknown_holds`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnknownHoldReconciliationReport {
    pub reconciled: Vec<(ExecutionId, TerminalOutcome)>,
    pub still_held: Vec<ExecutionId>,
}

/// Errors produced by [`ExecutionSupervisor`].
#[derive(Debug, Error)]
pub enum SupervisorError {
    #[error(transparent)]
    Execution(#[from] ExecutionError),
    #[error(transparent)]
    Guardrail(#[from] GuardrailError),
    #[error(transparent)]
    Runtime(#[from] RuntimeError),
    #[error(transparent)]
    Store(#[from] RuntimeStoreError),
    #[error("project {project_id} exhausted guardrail allowances: {reasons:?}")]
    ProjectBudgetExhausted {
        project_id: ProjectId,
        reasons: Vec<ProjectLimitExceeded>,
        usage: ProjectUsage,
    },
    #[error("launch request does not match authoritative subtask or roster agent: {0}")]
    RequestMismatch(String),
    #[error("supervised session not found for execution {0}")]
    SessionNotFound(ExecutionId),
}

#[derive(Debug, Clone)]
pub(super) struct PendingUsageDelta {
    pub(super) execution_id: ExecutionId,
    pub(super) org_id: OrgId,
    pub(super) project_id: ProjectId,
    pub(super) delta: ProjectUsage,
    pub(super) accounted_through: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub(super) struct ConfirmedTerminal {
    pub(super) outcome: TerminalOutcome,
    pub(super) note: String,
    pub(super) confirmed_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub(super) struct SupervisedSession {
    pub(super) handle: RuntimeSessionHandle,
    pub(super) org_id: OrgId,
    pub(super) project_id: ProjectId,
    pub(super) started_at: DateTime<Utc>,
    pub(super) last_activity_at: DateTime<Utc>,
    /// In-memory accounting watermark (may lead `durable_accounted_at` while a delta is queued
    /// in `pending_usage_deltas` so concurrent calls never double-enqueue the same interval).
    pub(super) last_accounted_at: DateTime<Utc>,
    /// Highest watermark durably committed via `record_project_usage_delta`. Only this value is
    /// ever serialized to `runtime_sessions` so a crash before queue drain never undercounts.
    pub(super) durable_accounted_at: DateTime<Utc>,
    /// Number of uncommitted active-time usage deltas currently queued or in flight for this
    /// execution. `durable_accounted_at` may ONLY advance when this is `0` or via strict FIFO
    /// commit inside `flush_pending_usage_deltas`.
    pub(super) pending_delta_count: usize,
    /// Cached terminal outcome and confirmation timestamp already confirmed by the runtime
    /// adapter when durable DB persistence failed transiently, so retries commit without
    /// re-probing a cleaned-up local process transport or billing post-termination downtime.
    pub(super) confirmed_terminal: Option<ConfirmedTerminal>,
    pub(super) next_checkpoint_secs: i64,
    pub(super) disconnected: bool,
    pub(super) seen_event_ids: HashSet<String>,
    pub(super) tick_lock: Arc<Mutex<()>>,
    pub(super) accounting_lock: Arc<Mutex<()>>,
    pub(super) save_lock: Arc<Mutex<()>>,
    pub(super) session_save_dirty: bool,
}

impl SupervisedSession {
    pub(super) fn to_persisted(&self) -> PersistedRuntimeSession {
        PersistedRuntimeSession {
            handle: self.handle.clone(),
            started_at: self.started_at,
            last_activity_at: self.last_activity_at,
            last_accounted_at: self.durable_accounted_at,
            next_checkpoint_secs: self.next_checkpoint_secs,
        }
    }
}

pub(super) struct SupervisorState {
    pub(super) locks: ExecutionLocks,
    pub(super) sessions: BTreeMap<ExecutionId, SupervisedSession>,
    pub(super) idempotency_to_exec: BTreeMap<String, ExecutionId>,
    pub(super) pending_usage_deltas: Vec<PendingUsageDelta>,
    /// Deltas currently being flushed by `flush_pending_usage_deltas`, kept visible until each
    /// item commits or is moved back into `pending_usage_deltas` so concurrent checkpoint budget
    /// checks and rehydration never fail open.
    pub(super) in_flight_usage_deltas: Vec<PendingUsageDelta>,
    /// Executions whose pre-launch failure could not be persisted transiently (no remote session
    /// was ever started); automatically retried by `reconcile_unknown_holds`.
    pub(super) pending_prelaunch_rollbacks: HashSet<ExecutionId>,
    pub(super) events: Vec<SupervisorEvent>,
}

impl SupervisorState {
    fn new() -> Self {
        Self {
            locks: ExecutionLocks::new(),
            sessions: BTreeMap::new(),
            idempotency_to_exec: BTreeMap::new(),
            pending_usage_deltas: Vec::new(),
            in_flight_usage_deltas: Vec::new(),
            pending_prelaunch_rollbacks: HashSet::new(),
            events: Vec::new(),
        }
    }

    pub(super) fn all_uncommitted_deltas(&self) -> impl Iterator<Item = &PendingUsageDelta> {
        self.in_flight_usage_deltas
            .iter()
            .chain(self.pending_usage_deltas.iter())
    }

    pub(super) fn emit(&mut self, event: SupervisorEvent) {
        self.events.push(event);
    }
}

/// Guardrail supervisor, honest-stop coordinator, and disconnect-recovery engine driving all
/// registered [`super::RuntimeAdapter`] implementations.
pub struct ExecutionSupervisor {
    pub(super) registry: Arc<RuntimeRegistry>,
    pub(super) store: Arc<dyn ExecutionRuntimeStore>,
    pub(super) clock: Arc<dyn RuntimeClock>,
    pub(super) config: SupervisorConfig,
    pub(super) state: Mutex<SupervisorState>,
    pub(super) pending_usage_flush_lock: Mutex<()>,
}

impl std::fmt::Debug for ExecutionSupervisor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExecutionSupervisor")
            .field("config", &self.config)
            .field("registry", &self.registry)
            .finish()
    }
}

impl ExecutionSupervisor {
    /// Creates a new supervisor backed by `registry`, `store`, `clock`, and `config`.
    pub fn new(
        registry: Arc<RuntimeRegistry>,
        store: Arc<dyn ExecutionRuntimeStore>,
        clock: Arc<dyn RuntimeClock>,
        config: SupervisorConfig,
    ) -> Result<Self, SupervisorError> {
        config.validate()?;
        Ok(Self {
            registry,
            store,
            clock,
            config,
            state: Mutex::new(SupervisorState::new()),
            pending_usage_flush_lock: Mutex::new(()),
        })
    }

    /// Creates a supervisor using the default [`TokioClock`] and `config`.
    pub fn with_tokio_clock(
        registry: Arc<RuntimeRegistry>,
        store: Arc<dyn ExecutionRuntimeStore>,
        config: SupervisorConfig,
    ) -> Result<Self, SupervisorError> {
        Self::new(registry, store, Arc::new(TokioClock::new()), config)
    }

    /// Returns a cloned snapshot of all emitted [`SupervisorEvent`] records.
    pub async fn events(&self) -> Vec<SupervisorEvent> {
        self.state.lock().await.events.clone()
    }

    /// Clears recorded supervisor events (convenient in multi-phase tests).
    pub async fn clear_events(&self) {
        self.state.lock().await.events.clear();
    }

    /// Returns a snapshot of an [`ExecutionRecord`] from the supervisor's [`ExecutionLocks`].
    pub async fn execution_record(&self, execution_id: &ExecutionId) -> Option<ExecutionRecord> {
        self.state
            .lock()
            .await
            .locks
            .execution(execution_id)
            .cloned()
    }

    /// Returns whether `ticket_id` currently holds an execution ownership lock.
    pub async fn is_ticket_locked(&self, ticket_id: &TicketId) -> bool {
        self.state.lock().await.locks.is_ticket_locked(ticket_id)
    }

    /// Returns whether `agent_id` currently holds an execution ownership lock.
    pub async fn is_agent_locked(&self, agent_id: &AgentId) -> bool {
        self.state.lock().await.locks.is_agent_locked(agent_id)
    }

    /// Returns whether `execution_id` is currently marked disconnected.
    pub async fn is_session_disconnected(&self, execution_id: &ExecutionId) -> bool {
        self.state
            .lock()
            .await
            .sessions
            .get(execution_id)
            .is_some_and(|s| s.disconnected)
    }

    /// Returns all execution IDs currently held in [`ExecutionOutcome::UnknownHold`].
    pub async fn unknown_hold_executions(&self) -> Vec<ExecutionId> {
        self.state
            .lock()
            .await
            .locks
            .held_executions()
            .into_iter()
            .map(|r| r.execution_id().clone())
            .collect()
    }

    /// Returns the number of failed active-time usage deltas currently queued or in flight for retry.
    pub async fn pending_usage_delta_count(&self) -> usize {
        self.state.lock().await.all_uncommitted_deltas().count()
    }

    /// Rehydrates [`ExecutionLocks`] and persisted runtime session handles/timestamps from durable
    /// storage on coordinator startup, preserving original `started_at` and guardrail windows.
    ///
    /// Returns the number of active/held executions recovered (`Running`, `Cancelling`, or
    /// `UnknownHold`).
    pub async fn rehydrate_from_store(
        &self,
        include_terminal_history: bool,
    ) -> Result<usize, SupervisorError> {
        let rehydrated = self
            .store
            .rehydrate_execution_locks(include_terminal_history)
            .await?;
        let persisted_sessions = self.store.list_runtime_sessions().await?;
        let active_count = rehydrated.active_executions().len();
        let active_ids: HashSet<ExecutionId> = rehydrated
            .active_executions()
            .into_iter()
            .map(|r| r.execution_id().clone())
            .collect();

        let (rehydrated_handles, orphaned_holds) = {
            let mut state = self.state.lock().await;
            state.locks = rehydrated;
            state.sessions.retain(|id, _| active_ids.contains(id));
            state
                .idempotency_to_exec
                .retain(|_, exec_id| active_ids.contains(exec_id));

            let mut rehydrated_handles = Vec::new();
            for persisted in persisted_sessions {
                let exec_id = persisted.handle.execution_id.clone();
                if let Some(rec) = state.locks.execution(&exec_id).cloned()
                    && rec.outcome().holds_ownership_lock()
                {
                    let mut pending_delta_count = 0usize;
                    let mut last_accounted_at = persisted.last_accounted_at;
                    for d in state
                        .all_uncommitted_deltas()
                        .filter(|d| d.execution_id == exec_id)
                    {
                        pending_delta_count += 1;
                        if d.accounted_through > last_accounted_at {
                            last_accounted_at = d.accounted_through;
                        }
                    }
                    rehydrated_handles.push(persisted.handle.clone());
                    state
                        .idempotency_to_exec
                        .insert(persisted.handle.idempotency_key.clone(), exec_id.clone());
                    state.sessions.insert(
                        exec_id,
                        SupervisedSession {
                            handle: persisted.handle,
                            org_id: rec.org_id().clone(),
                            project_id: rec.project_id().clone(),
                            started_at: persisted.started_at,
                            last_activity_at: persisted.last_activity_at,
                            last_accounted_at,
                            durable_accounted_at: persisted.last_accounted_at,
                            pending_delta_count,
                            confirmed_terminal: None,
                            next_checkpoint_secs: persisted.next_checkpoint_secs,
                            disconnected: false,
                            seen_event_ids: HashSet::new(),
                            tick_lock: Arc::new(Mutex::new(())),
                            accounting_lock: Arc::new(Mutex::new(())),
                            save_lock: Arc::new(Mutex::new(())),
                            session_save_dirty: false,
                        },
                    );
                }
            }

            // Transition orphaned sessionless `Running` and `Cancelling` rows (e.g., coordinator
            // crash between `insert_execution_run` and `save_runtime_session`, a failed pre-launch
            // rollback, or a stop requested before session metadata was persisted) into
            // `UnknownHold` so they are surfaced in `unknown_hold_executions` and manually
            // reconcilable instead of holding locks invisibly forever.
            let orphaned_active_ids: Vec<(ExecutionId, ExecutionOutcome)> = state
                .locks
                .active_executions()
                .into_iter()
                .filter(|rec| {
                    matches!(
                        rec.outcome(),
                        ExecutionOutcome::Running | ExecutionOutcome::Cancelling
                    ) && !state.sessions.contains_key(rec.execution_id())
                })
                .map(|rec| (rec.execution_id().clone(), rec.outcome()))
                .collect();
            let mut orphaned_holds = Vec::new();
            for (exec_id, prev_outcome) in orphaned_active_ids {
                let hold_reason = format!(
                    "orphaned {prev_outcome:?} execution with no persisted runtime session metadata after restart"
                );
                if state
                    .locks
                    .mark_unknown_hold(&exec_id, hold_reason.clone())
                    .is_ok()
                {
                    state.emit(SupervisorEvent::ExecutionEnteredUnknownHold {
                        execution_id: exec_id.clone(),
                        reason: hold_reason,
                    });
                    if let Some(rec) = state.locks.execution(&exec_id).cloned() {
                        orphaned_holds.push(rec);
                    }
                }
            }
            (rehydrated_handles, orphaned_holds)
        };
        for handle in rehydrated_handles {
            if let Ok(adapter) = self.registry.adapter(handle.runtime_kind) {
                adapter.on_session_rehydrated(&handle).await;
            }
        }
        for rec in orphaned_holds {
            let _ = self.store.update_execution_run(&rec).await;
        }
        Ok(active_count)
    }

    /// Attaches a recovered [`RuntimeSessionHandle`] to a rehydrated active/held execution.
    ///
    /// Note that [`Self::rehydrate_from_store`] quarantines orphaned sessionless `Running` and
    /// `Cancelling` rows into `UnknownHold` for safe reconciliation rather than allowing
    /// `tick_execution` to resume them without session metadata. When an explicit recovery flow
    /// calls `attach_rehydrated_session` with a recovered handle:
    /// - If a persisted runtime session record exists in storage, its exact `started_at`,
    ///   `last_activity_at`, `last_accounted_at`, and `next_checkpoint_secs` are restored.
    /// - Otherwise (falling back to `execution_runs.started_at`), the original `started_at` is
    ///   preserved for the 90m hard safety ceiling while `last_activity_at` and
    ///   `last_accounted_at` start at `now.max(started_at)` so recovered executions are neither
    ///   immediately stall-killed nor double-billed on restart.
    pub async fn attach_rehydrated_session(
        &self,
        handle: RuntimeSessionHandle,
    ) -> Result<(), SupervisorError> {
        let now = self.clock.now_utc();
        let org_id = {
            let state = self.state.lock().await;
            let record = state
                .locks
                .execution(&handle.execution_id)
                .ok_or_else(|| ExecutionError::ExecutionNotFound(handle.execution_id.clone()))?;
            if !record.outcome().holds_ownership_lock() {
                return Err(ExecutionError::InvalidTransition {
                    execution_id: handle.execution_id.clone(),
                    from: record.outcome(),
                    to: ExecutionOutcome::Running,
                }
                .into());
            }
            record.org_id().clone()
        };

        if let Some(persisted) = self.store.get_runtime_session(&handle.execution_id).await? {
            return self
                .attach_rehydrated_session_inner(
                    handle,
                    persisted.started_at,
                    persisted.last_activity_at,
                    persisted.last_accounted_at,
                    Some(persisted.next_checkpoint_secs),
                )
                .await;
        }

        let started_at = self
            .store
            .get_execution_started_at(&org_id, &handle.execution_id)
            .await?
            .unwrap_or(now);
        let post_restart = now.max(started_at);
        self.attach_rehydrated_session_with_timestamps(
            handle,
            started_at,
            post_restart,
            post_restart,
        )
        .await
    }

    /// Attaches a recovered [`RuntimeSessionHandle`] with explicit persisted timestamps so
    /// guardrail clocks and unaccounted active time survive coordinator restarts intact.
    pub async fn attach_rehydrated_session_with_timestamps(
        &self,
        handle: RuntimeSessionHandle,
        started_at: DateTime<Utc>,
        last_activity_at: DateTime<Utc>,
        last_accounted_at: DateTime<Utc>,
    ) -> Result<(), SupervisorError> {
        self.attach_rehydrated_session_inner(
            handle,
            started_at,
            last_activity_at,
            last_accounted_at,
            None,
        )
        .await
    }

    async fn attach_rehydrated_session_inner(
        &self,
        handle: RuntimeSessionHandle,
        started_at: DateTime<Utc>,
        last_activity_at: DateTime<Utc>,
        last_accounted_at: DateTime<Utc>,
        explicit_next_checkpoint_secs: Option<i64>,
    ) -> Result<(), SupervisorError> {
        let (record, next_checkpoint_secs) = {
            let state = self.state.lock().await;
            let record = state
                .locks
                .execution(&handle.execution_id)
                .ok_or_else(|| ExecutionError::ExecutionNotFound(handle.execution_id.clone()))?
                .clone();
            if !record.outcome().holds_ownership_lock() {
                return Err(ExecutionError::InvalidTransition {
                    execution_id: handle.execution_id.clone(),
                    from: record.outcome(),
                    to: ExecutionOutcome::Running,
                }
                .into());
            }
            let next_checkpoint_secs = explicit_next_checkpoint_secs.unwrap_or_else(|| {
                let elapsed_accounted = (last_accounted_at - started_at).num_seconds().max(0);
                let soft = self.config.execution_guardrails.soft_checkpoint_secs();
                let completed_checkpoints = elapsed_accounted / soft;
                (completed_checkpoints + 1).saturating_mul(soft)
            });
            (record, next_checkpoint_secs)
        };

        let mut session = SupervisedSession {
            handle: handle.clone(),
            org_id: record.org_id().clone(),
            project_id: record.project_id().clone(),
            started_at,
            last_activity_at,
            last_accounted_at,
            durable_accounted_at: last_accounted_at,
            pending_delta_count: 0,
            confirmed_terminal: None,
            next_checkpoint_secs,
            disconnected: false,
            seen_event_ids: HashSet::new(),
            tick_lock: Arc::new(Mutex::new(())),
            accounting_lock: Arc::new(Mutex::new(())),
            save_lock: Arc::new(Mutex::new(())),
            session_save_dirty: false,
        };
        let persisted = session.to_persisted();
        self.store.save_runtime_session(&persisted).await?;

        {
            let mut state = self.state.lock().await;
            if let Some(current) = state.locks.execution(&handle.execution_id)
                && !current.outcome().holds_ownership_lock()
            {
                return Err(ExecutionError::InvalidTransition {
                    execution_id: handle.execution_id.clone(),
                    from: current.outcome(),
                    to: ExecutionOutcome::Running,
                }
                .into());
            }
            let mut pending_delta_count = 0usize;
            let mut restored_last_accounted_at = session.last_accounted_at;
            for d in state
                .all_uncommitted_deltas()
                .filter(|d| d.execution_id == handle.execution_id)
            {
                pending_delta_count += 1;
                if d.accounted_through > restored_last_accounted_at {
                    restored_last_accounted_at = d.accounted_through;
                }
            }
            session.pending_delta_count = pending_delta_count;
            session.last_accounted_at = restored_last_accounted_at;
            state
                .idempotency_to_exec
                .insert(handle.idempotency_key.clone(), handle.execution_id.clone());
            state.sessions.insert(handle.execution_id.clone(), session);
        }
        if let Ok(adapter) = self.registry.adapter(handle.runtime_kind) {
            adapter.on_session_rehydrated(&handle).await;
        }
        Ok(())
    }

    /// Records an unsuccessful review-and-fix round against the project's cumulative usage counter.
    pub async fn record_unsuccessful_review_round(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<ProjectUsage, SupervisorError> {
        let updated = self
            .store
            .record_project_usage_delta(
                org_id,
                project_id,
                ProjectUsage {
                    active_secs: 0,
                    attempts: 0,
                    review_rounds: 1,
                },
            )
            .await?;
        Ok(updated)
    }

    /// Evaluates project-wide guardrails (fail-closed BEFORE lock acquisition and verified after
    /// atomic attempt increment), acquires authoritative execution ownership locks, persists the
    /// run, and launches the target runtime adapter.
    pub async fn launch_execution(
        &self,
        subtask: &SubtaskScope,
        agent_id: &AgentId,
        roster: &OrgRoster,
        req: RuntimeLaunchRequest,
    ) -> Result<RuntimeLaunchReceipt, SupervisorError> {
        req.validate()?;
        if &req.org_id != subtask.org_id()
            || &req.project_id != subtask.project_id()
            || &req.ticket_id != subtask.ticket_id()
            || &req.agent_id != agent_id
        {
            return Err(SupervisorError::RequestMismatch(
                "request identifiers do not match authoritative subtask/agent".to_string(),
            ));
        }

        let agent = roster
            .agent(agent_id)
            .ok_or_else(|| ExecutionError::AgentNotFound(agent_id.clone()))?;
        if agent.runtime() != req.runtime_kind {
            return Err(RuntimeError::RuntimeMismatch {
                expected: agent.runtime(),
                actual: req.runtime_kind,
            }
            .into());
        }
        if agent.host_id() != req.host_id.as_ref() {
            return Err(ExecutionError::AgentHostMismatch {
                agent_id: agent_id.clone(),
                expected_host_id: agent.host_id().cloned(),
                actual_host_id: req.host_id.clone(),
            }
            .into());
        }

        // Scoped duplicate-delivery idempotency check BEFORE project budget/lock acquisition.
        {
            let mut state = self.state.lock().await;
            if let Some(existing_exec_id) =
                state.idempotency_to_exec.get(&req.idempotency_key).cloned()
                && let Some(session) = state.sessions.get(&existing_exec_id)
            {
                if session.org_id != req.org_id
                    || session.project_id != req.project_id
                    || session.handle.ticket_id != req.ticket_id
                    || session.handle.agent_id != req.agent_id
                    || session.handle.runtime_kind != req.runtime_kind
                {
                    return Err(SupervisorError::RequestMismatch(
                        "idempotency_key already bound to a different org/project/ticket/agent"
                            .to_string(),
                    ));
                }
                let initial_status = match state
                    .locks
                    .execution(&existing_exec_id)
                    .map(ExecutionRecord::outcome)
                {
                    Some(ExecutionOutcome::UnknownHold) => RuntimeSessionStatus::Unknown {
                        reason: "execution is held in unknown_hold pending reconciliation"
                            .to_string(),
                    },
                    _ if session.disconnected => RuntimeSessionStatus::Disconnected {
                        reason: "session currently disconnected".to_string(),
                    },
                    _ => RuntimeSessionStatus::Running,
                };
                let project_id = session.project_id.clone();
                let receipt = RuntimeLaunchReceipt {
                    handle: session.handle.clone(),
                    deduplicated: true,
                    launched_at: session.started_at,
                    initial_status,
                };
                state.emit(SupervisorEvent::ExecutionLaunched {
                    execution_id: receipt.handle.execution_id.clone(),
                    ticket_id: receipt.handle.ticket_id.clone(),
                    project_id,
                    agent_id: receipt.handle.agent_id.clone(),
                    runtime: receipt.handle.runtime_kind,
                    deduplicated: true,
                });
                return Ok(receipt);
            }
        }

        // Flush any queued active-time usage deltas from earlier transient DB errors before
        // checking project-wide guardrail budgets so active time caps stay accurate.
        let _ = self.flush_pending_usage_deltas().await;

        // Pre-launch project-wide guardrail check (4h active / 15 attempts / 3 review rounds).
        // Serialized under `pending_usage_flush_lock` so any still-uncommitted active-time deltas
        // for `(org_id, project_id)` are included without double-counting, failing closed BEFORE
        // acquiring execution locks or contacting any runtime.
        let current_usage = {
            let _flush_guard = self.pending_usage_flush_lock.lock().await;
            let mut usage = self
                .store
                .get_project_usage(subtask.org_id(), subtask.project_id())
                .await?;
            let state = self.state.lock().await;
            for pending in state.all_uncommitted_deltas() {
                if &pending.org_id == subtask.org_id()
                    && &pending.project_id == subtask.project_id()
                {
                    usage.active_secs = usage.active_secs.saturating_add(pending.delta.active_secs);
                    usage.attempts = usage.attempts.saturating_add(pending.delta.attempts);
                    usage.review_rounds = usage
                        .review_rounds
                        .saturating_add(pending.delta.review_rounds);
                }
            }
            usage
        };
        if let ProjectGuardrailStatus::Exceeded { reasons } =
            self.config.project_guardrails.evaluate(current_usage)?
        {
            self.state
                .lock()
                .await
                .emit(SupervisorEvent::ProjectBudgetExhausted {
                    project_id: subtask.project_id().clone(),
                    reasons: reasons.clone(),
                    usage: current_usage,
                });
            return Err(SupervisorError::ProjectBudgetExhausted {
                project_id: subtask.project_id().clone(),
                reasons,
                usage: current_usage,
            });
        }

        let adapter = self.registry.adapter(req.runtime_kind)?;

        let record = {
            let mut state = self.state.lock().await;
            state
                .locks
                .acquire_slot_verified(req.execution_id.clone(), subtask, agent_id, roster)?
                .clone()
        };

        if let Err(err) = self.store.insert_execution_run(&record).await {
            let mut state = self.state.lock().await;
            match state
                .locks
                .execution(record.execution_id())
                .map(ExecutionRecord::outcome)
            {
                Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling) => {
                    let _ = state
                        .locks
                        .finish(record.execution_id(), TerminalOutcome::Failed);
                }
                Some(ExecutionOutcome::UnknownHold) => {
                    let _ = state.locks.reconcile_hold(
                        record.execution_id(),
                        TerminalOutcome::Failed,
                        "execution insert failed before launch",
                    );
                }
                _ => {}
            }
            return Err(err.into());
        }

        let exec_id = req.execution_id.clone();
        let org_id = req.org_id.clone();
        let project_id = req.project_id.clone();
        let idempotency_key = req.idempotency_key.clone();

        // Atomically increment project attempts and fail closed + roll back locks if persistence
        // fails or a concurrent launch / uncommitted active-time delta pushed usage past caps.
        let updated_usage_res = {
            let _flush_guard = self.pending_usage_flush_lock.lock().await;
            match self
                .store
                .record_project_usage_delta(
                    record.org_id(),
                    record.project_id(),
                    ProjectUsage {
                        active_secs: 0,
                        attempts: 1,
                        review_rounds: 0,
                    },
                )
                .await
            {
                Ok(mut usage) => {
                    let state = self.state.lock().await;
                    for pending in state.all_uncommitted_deltas() {
                        if &pending.org_id == record.org_id()
                            && &pending.project_id == record.project_id()
                        {
                            usage.active_secs =
                                usage.active_secs.saturating_add(pending.delta.active_secs);
                            usage.attempts = usage.attempts.saturating_add(pending.delta.attempts);
                            usage.review_rounds = usage
                                .review_rounds
                                .saturating_add(pending.delta.review_rounds);
                        }
                    }
                    Ok(usage)
                }
                Err(err) => Err(err),
            }
        };
        let updated_usage = match updated_usage_res {
            Ok(usage) => usage,
            Err(err) => {
                self.rollback_pre_launch_failure(&exec_id).await;
                return Err(err.into());
            }
        };

        let post_increment_reasons = self.evaluate_active_project_budget(updated_usage)?;
        if !post_increment_reasons.is_empty() {
            self.rollback_pre_launch_failure(&exec_id).await;
            self.state
                .lock()
                .await
                .emit(SupervisorEvent::ProjectBudgetExhausted {
                    project_id: project_id.clone(),
                    reasons: post_increment_reasons.clone(),
                    usage: updated_usage,
                });
            return Err(SupervisorError::ProjectBudgetExhausted {
                project_id,
                reasons: post_increment_reasons,
                usage: updated_usage,
            });
        }

        match adapter.launch(req).await {
            Ok(receipt) => {
                let now = self.clock.now_utc();
                let (persisted, needs_stop_now) = {
                    let mut state = self.state.lock().await;
                    let session = SupervisedSession {
                        handle: receipt.handle.clone(),
                        org_id,
                        project_id: project_id.clone(),
                        started_at: now,
                        last_activity_at: now,
                        last_accounted_at: now,
                        durable_accounted_at: now,
                        pending_delta_count: 0,
                        confirmed_terminal: None,
                        next_checkpoint_secs: self
                            .config
                            .execution_guardrails
                            .soft_checkpoint_secs(),
                        disconnected: false,
                        seen_event_ids: HashSet::new(),
                        tick_lock: Arc::new(Mutex::new(())),
                        accounting_lock: Arc::new(Mutex::new(())),
                        save_lock: Arc::new(Mutex::new(())),
                        session_save_dirty: false,
                    };
                    let persisted = session.to_persisted();
                    state
                        .idempotency_to_exec
                        .insert(idempotency_key, exec_id.clone());
                    state.sessions.insert(exec_id.clone(), session);
                    state.emit(SupervisorEvent::ExecutionLaunched {
                        execution_id: exec_id.clone(),
                        ticket_id: receipt.handle.ticket_id.clone(),
                        project_id,
                        agent_id: receipt.handle.agent_id.clone(),
                        runtime: receipt.handle.runtime_kind,
                        deduplicated: receipt.deduplicated,
                    });
                    let stop_race = state.locks.execution(&exec_id).is_some_and(|rec| {
                        matches!(
                            rec.outcome(),
                            ExecutionOutcome::Cancelling | ExecutionOutcome::UnknownHold
                        ) || rec.stop_requested().is_some()
                    });
                    (persisted, stop_race)
                };

                if let Err(err) = self.store.save_runtime_session(&persisted).await {
                    // Fail closed: never leave an unpersisted live runtime session running
                    // invisibly across restarts. Cancel honestly (transitioning to `UnknownHold`
                    // if stop confirmation fails) and surface the persistence error.
                    tracing::error!(
                        execution_id = %exec_id,
                        error = %err,
                        "failed to persist runtime session metadata after launch; cancelling honestly"
                    );
                    let _ = self
                        .cancel_execution_honestly(
                            &exec_id,
                            StopScope::Ticket,
                            "failed to persist runtime session metadata",
                            now,
                        )
                        .await;
                    return Err(err.into());
                }

                if needs_stop_now {
                    // A concurrent Stop Ticket / Stop Project fired while `adapter.launch` was in
                    // flight: immediately cancel and reconcile the newly started worker session.
                    let _ = self
                        .finalize_cancelling_execution(
                            &exec_id,
                            "stop requested while launch was in flight",
                            now,
                        )
                        .await;
                } else if receipt.initial_status.is_terminal() {
                    self.apply_observed_status(&exec_id, &receipt.initial_status, false)
                        .await?;
                }

                Ok(receipt)
            }
            Err(RuntimeError::AmbiguousLaunch { runtime, message }) => {
                let hold_reason = format!("ambiguous {runtime:?} launch: {message}");
                let updated = {
                    let mut state = self.state.lock().await;
                    let already_held = state
                        .locks
                        .execution(&exec_id)
                        .is_some_and(|r| r.outcome() == ExecutionOutcome::UnknownHold);
                    if !already_held {
                        let _ = state.locks.mark_unknown_hold(&exec_id, hold_reason.clone());
                        state.emit(SupervisorEvent::ExecutionEnteredUnknownHold {
                            execution_id: exec_id.clone(),
                            reason: hold_reason.clone(),
                        });
                    }
                    state.locks.execution(&exec_id).cloned()
                };
                if let Some(rec) = updated {
                    let _ = self.store.update_execution_run(&rec).await;
                }
                Err(RuntimeError::AmbiguousLaunch { runtime, message }.into())
            }
            Err(err) => {
                self.rollback_pre_launch_failure(&exec_id).await;
                Err(err.into())
            }
        }
    }

    async fn rollback_pre_launch_failure(&self, exec_id: &ExecutionId) {
        let note = "pre-launch failed before remote execution started";
        let candidate = {
            let state = self.state.lock().await;
            let Some(cur) = state.locks.execution(exec_id).cloned() else {
                return;
            };
            match cur.outcome() {
                ExecutionOutcome::Running | ExecutionOutcome::Cancelling => {
                    super::supervisor_ops::build_terminal_candidate_record(
                        &cur,
                        TerminalOutcome::Failed,
                        None,
                    )
                    .ok()
                    .map(|cand| (cur, cand))
                }
                ExecutionOutcome::UnknownHold => {
                    super::supervisor_ops::build_terminal_candidate_record(
                        &cur,
                        TerminalOutcome::Failed,
                        Some(note.to_string()),
                    )
                    .ok()
                    .map(|cand| (cur, cand))
                }
                _ => None,
            }
        };

        let Some((current_rec, candidate_rec)) = candidate else {
            return;
        };

        let effective_terminal = match self
            .persist_terminal_transition_with_hold_repair(&current_rec, &candidate_rec)
            .await
        {
            Ok(super::supervisor_ops::PersistTerminalOutcome::Committed) => TerminalOutcome::Failed,
            Ok(super::supervisor_ops::PersistTerminalOutcome::AlreadyTerminalInStore(t)) => t,
            Err(err) => {
                tracing::warn!(
                    execution_id = %exec_id,
                    error = %err,
                    "failed to persist pre-launch rollback; transitioning to UnknownHold and queuing automatic reconciliation retry"
                );
                let mut state = self.state.lock().await;
                if matches!(
                    state.locks.execution(exec_id).map(ExecutionRecord::outcome),
                    Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling)
                ) {
                    let hold_reason = format!("pre-launch rollback failed to persist: {err}");
                    if state
                        .locks
                        .mark_unknown_hold(exec_id, hold_reason.clone())
                        .is_ok()
                    {
                        state.emit(SupervisorEvent::ExecutionEnteredUnknownHold {
                            execution_id: exec_id.clone(),
                            reason: hold_reason,
                        });
                    }
                }
                state.pending_prelaunch_rollbacks.insert(exec_id.clone());
                return;
            }
        };

        {
            let mut state = self.state.lock().await;
            match state.locks.execution(exec_id).map(ExecutionRecord::outcome) {
                Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling) => {
                    let _ = state.locks.finish(exec_id, effective_terminal);
                }
                Some(ExecutionOutcome::UnknownHold) => {
                    let _ = state
                        .locks
                        .reconcile_hold(exec_id, effective_terminal, note);
                }
                _ => {}
            }
            state.pending_prelaunch_rollbacks.remove(exec_id);
            state.sessions.remove(exec_id);
            state.idempotency_to_exec.retain(|_, id| id != exec_id);
        }
        let _ = self.store.delete_runtime_session(exec_id).await;
    }

    /// Records a runtime heartbeat/progress event with optional idempotent event-ID deduplication.
    ///
    /// Returns `Ok(true)` if the event was newly applied, or `Ok(false)` if deduplicated.
    pub async fn record_heartbeat(
        &self,
        execution_id: &ExecutionId,
        event_id: Option<&str>,
    ) -> Result<bool, SupervisorError> {
        let now = self.clock.now_utc();
        {
            let mut state = self.state.lock().await;
            let session = state
                .sessions
                .get_mut(execution_id)
                .ok_or_else(|| SupervisorError::SessionNotFound(execution_id.clone()))?;

            if let Some(id) = event_id
                && !session.seen_event_ids.insert(id.to_string())
            {
                return Ok(false);
            }
            session.last_activity_at = now;
            session.disconnected = false;
            state.emit(SupervisorEvent::HeartbeatRecorded {
                execution_id: execution_id.clone(),
                at: now,
            });
        }
        self.save_or_mark_session_dirty(execution_id).await;
        Ok(true)
    }

    /// Polls the runtime adapter for `execution_id`, updating disconnect/activity state or
    /// finalizing confirmed terminal outcomes without spuriously cancelling disconnected runs.
    pub async fn poll_execution(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<RuntimeSessionStatus, SupervisorError> {
        let (handle, cached_terminal) = {
            let state = self.state.lock().await;
            let session = state
                .sessions
                .get(execution_id)
                .ok_or_else(|| SupervisorError::SessionNotFound(execution_id.clone()))?;
            (session.handle.clone(), session.confirmed_terminal.clone())
        };
        let (status, effective_at) = if let Some(confirmed) = cached_terminal {
            (
                terminal_outcome_to_status(confirmed.outcome, confirmed.note),
                Some(confirmed.confirmed_at),
            )
        } else {
            let adapter = self.registry.adapter(handle.runtime_kind)?;
            if let Some((outcome, exited_at, detail)) =
                adapter.cached_terminal_outcome(&handle).await
            {
                (terminal_outcome_to_status(outcome, detail), exited_at)
            } else {
                (adapter.poll_status(&handle).await?, None)
            }
        };
        self.apply_observed_status_at(execution_id, &status, false, effective_at)
            .await?;
        Ok(status)
    }

    /// Re-attaches and probes a disconnected (or active) execution via `adapter.reattach` without
    /// spuriously terminating an authorized in-flight run.
    pub async fn reattach_execution(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<RuntimeSessionStatus, SupervisorError> {
        let (handle, cached_terminal) = {
            let state = self.state.lock().await;
            let session = state
                .sessions
                .get(execution_id)
                .ok_or_else(|| SupervisorError::SessionNotFound(execution_id.clone()))?;
            (session.handle.clone(), session.confirmed_terminal.clone())
        };
        let (status, effective_at) = if let Some(confirmed) = cached_terminal {
            (
                terminal_outcome_to_status(confirmed.outcome, confirmed.note),
                Some(confirmed.confirmed_at),
            )
        } else {
            let adapter = self.registry.adapter(handle.runtime_kind)?;
            if let Some((outcome, exited_at, detail)) =
                adapter.cached_terminal_outcome(&handle).await
            {
                (terminal_outcome_to_status(outcome, detail), exited_at)
            } else {
                (adapter.reattach(&handle).await?, None)
            }
        };
        self.apply_observed_status_at(execution_id, &status, true, effective_at)
            .await?;
        Ok(status)
    }
}

fn terminal_outcome_to_status(terminal: TerminalOutcome, note: String) -> RuntimeSessionStatus {
    match terminal {
        TerminalOutcome::Completed => RuntimeSessionStatus::Succeeded {
            summary: Some(note),
        },
        TerminalOutcome::Failed => RuntimeSessionStatus::Failed { reason: note },
        TerminalOutcome::Cancelled => RuntimeSessionStatus::Cancelled { reason: Some(note) },
    }
}
