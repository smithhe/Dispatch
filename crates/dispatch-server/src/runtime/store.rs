//! Persistence bridge between [`super::ExecutionSupervisor`] and durable execution/goal/stop
//! storage (`WorkRepository` in PostgreSQL or deterministic in-memory store for offline tests).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use async_trait::async_trait;
use dispatch_core::execution::{
    PersistedAgentBinding, PersistedExecutionState, PersistedTicketBinding,
};
use dispatch_core::{
    AgentId, ExecutionError, ExecutionId, ExecutionLocks, ExecutionOutcome, ExecutionRecord,
    GoalId, GoalUsage, GuardrailError, HostId, OrgId, RuntimeKind, StopControl, StopScope,
    TicketId,
};
use thiserror::Error;

use crate::db::{DbError, WorkRepository};

/// Errors returned by [`ExecutionRuntimeStore`] implementations.
#[derive(Debug, Error)]
pub enum RuntimeStoreError {
    #[error(transparent)]
    Db(#[from] DbError),
    #[error(transparent)]
    Execution(#[from] ExecutionError),
    #[error(transparent)]
    Guardrail(#[from] GuardrailError),
    #[error("record not found: {entity} `{id}`")]
    NotFound { entity: &'static str, id: String },
    #[error("store conflict: {0}")]
    Conflict(String),
}

/// Storage abstraction wiring [`super::ExecutionSupervisor`] to durable execution runs, goal
/// usage counters, stop controls, and startup lock rehydration.
#[async_trait]
pub trait ExecutionRuntimeStore: Send + Sync {
    /// Persists a newly acquired [`ExecutionRecord`].
    async fn insert_execution_run(&self, record: &ExecutionRecord)
    -> Result<(), RuntimeStoreError>;

    /// Persists an updated [`ExecutionRecord`] transition (`Running -> Cancelling`, `UnknownHold`,
    /// or confirmed terminal outcome / reconciliation).
    async fn update_execution_run(
        &self,
        record: &ExecutionRecord,
    ) -> Result<bool, RuntimeStoreError>;

    /// Loads current cumulative [`GoalUsage`] for `(org_id, goal_id)`.
    async fn get_goal_usage(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<GoalUsage, RuntimeStoreError>;

    /// Atomically adds non-negative cumulative usage deltas to a goal and returns the updated
    /// totals.
    async fn record_goal_usage_delta(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
        delta: GoalUsage,
    ) -> Result<GoalUsage, RuntimeStoreError>;

    /// Persists a `Stop Goal` control and propagates `Running -> Cancelling` to affected runs.
    async fn set_goal_stop(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
        control: &StopControl,
    ) -> Result<u64, RuntimeStoreError>;

    /// Clears a `Stop Goal` control.
    async fn clear_goal_stop(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<bool, RuntimeStoreError>;

    /// Persists a `Stop Ticket` control and propagates `Running -> Cancelling` to affected runs.
    async fn set_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        control: &StopControl,
    ) -> Result<u64, RuntimeStoreError>;

    /// Clears a `Stop Ticket` control.
    async fn clear_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<bool, RuntimeStoreError>;

    /// Checks whether a durable stop control currently blocks `goal_id`, `ticket_id`, or any
    /// ancestor of `ticket_id`.
    async fn active_stop_scope(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
        ticket_id: &TicketId,
    ) -> Result<Option<StopScope>, RuntimeStoreError>;

    /// Rehydrates [`ExecutionLocks`] from durable storage on coordinator startup.
    async fn rehydrate_execution_locks(
        &self,
        include_terminal_history: bool,
    ) -> Result<ExecutionLocks, RuntimeStoreError>;
}

/// PostgreSQL-backed [`ExecutionRuntimeStore`] wrapping [`WorkRepository`].
#[derive(Debug, Clone)]
pub struct PostgresExecutionRuntimeStore {
    repo: WorkRepository,
}

impl PostgresExecutionRuntimeStore {
    /// Wraps a [`WorkRepository`] as an [`ExecutionRuntimeStore`].
    pub fn new(repo: WorkRepository) -> Self {
        Self { repo }
    }

    /// Returns a reference to the underlying [`WorkRepository`].
    pub fn repo(&self) -> &WorkRepository {
        &self.repo
    }
}

#[async_trait]
impl ExecutionRuntimeStore for PostgresExecutionRuntimeStore {
    async fn insert_execution_run(
        &self,
        record: &ExecutionRecord,
    ) -> Result<(), RuntimeStoreError> {
        self.repo.insert_execution_run(record).await?;
        Ok(())
    }

    async fn update_execution_run(
        &self,
        record: &ExecutionRecord,
    ) -> Result<bool, RuntimeStoreError> {
        Ok(self.repo.update_execution_run(record).await?)
    }

    async fn get_goal_usage(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<GoalUsage, RuntimeStoreError> {
        let goal = self.repo.get_goal(org_id, goal_id).await?.ok_or_else(|| {
            RuntimeStoreError::NotFound {
                entity: "goal",
                id: goal_id.to_string(),
            }
        })?;
        Ok(goal.usage)
    }

    async fn record_goal_usage_delta(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
        delta: GoalUsage,
    ) -> Result<GoalUsage, RuntimeStoreError> {
        self.repo
            .record_goal_usage_delta(org_id, goal_id, delta)
            .await?
            .ok_or_else(|| RuntimeStoreError::NotFound {
                entity: "goal",
                id: goal_id.to_string(),
            })
    }

    async fn set_goal_stop(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
        control: &StopControl,
    ) -> Result<u64, RuntimeStoreError> {
        Ok(self.repo.set_goal_stop(org_id, goal_id, control).await?)
    }

    async fn clear_goal_stop(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<bool, RuntimeStoreError> {
        Ok(self.repo.clear_goal_stop(org_id, goal_id).await?)
    }

    async fn set_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        control: &StopControl,
    ) -> Result<u64, RuntimeStoreError> {
        Ok(self
            .repo
            .set_ticket_stop(org_id, ticket_id, control)
            .await?)
    }

    async fn clear_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<bool, RuntimeStoreError> {
        Ok(self.repo.clear_ticket_stop(org_id, ticket_id).await?)
    }

    async fn active_stop_scope(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
        ticket_id: &TicketId,
    ) -> Result<Option<StopScope>, RuntimeStoreError> {
        let stops = self.repo.list_stop_controls(org_id).await?;
        if stops.goals.iter().any(|(id, _)| id == goal_id) {
            return Ok(Some(StopScope::Goal));
        }
        let stopped_tickets: BTreeSet<TicketId> =
            stops.tickets.into_iter().map(|(id, _)| id).collect();
        if stopped_tickets.contains(ticket_id) {
            return Ok(Some(StopScope::Ticket));
        }

        // Walk durable parent_ticket_id chain to detect ancestor stops.
        let mut cursor = Some(ticket_id.clone());
        let mut visited = BTreeSet::new();
        while let Some(current) = cursor {
            if !visited.insert(current.clone()) {
                break;
            }
            let Some(ticket) = self.repo.get_ticket(org_id, &current).await? else {
                break;
            };
            if let Some(parent) = ticket.parent_ticket_id {
                if stopped_tickets.contains(&parent) {
                    return Ok(Some(StopScope::Ticket));
                }
                cursor = Some(parent);
            } else {
                break;
            }
        }
        Ok(None)
    }

    async fn rehydrate_execution_locks(
        &self,
        include_terminal_history: bool,
    ) -> Result<ExecutionLocks, RuntimeStoreError> {
        Ok(self
            .repo
            .rehydrate_execution_locks(include_terminal_history)
            .await?)
    }
}

#[derive(Default)]
struct InMemoryStoreInner {
    agents: BTreeMap<AgentId, PersistedAgentBinding>,
    goal_orgs: BTreeMap<GoalId, OrgId>,
    goal_usage: BTreeMap<(OrgId, GoalId), GoalUsage>,
    tickets: BTreeMap<TicketId, PersistedTicketBinding>,
    executions: BTreeMap<ExecutionId, ExecutionRecord>,
    stopped_goals: BTreeMap<GoalId, StopControl>,
    stopped_tickets: BTreeMap<TicketId, StopControl>,
}

/// Deterministic in-memory [`ExecutionRuntimeStore`] for offline tests, mirroring PostgreSQL
/// stop-control propagation and `ExecutionLocks::from_persisted` startup rehydration semantics.
#[derive(Default)]
pub struct InMemoryExecutionRuntimeStore {
    inner: Mutex<InMemoryStoreInner>,
}

impl std::fmt::Debug for InMemoryExecutionRuntimeStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemoryExecutionRuntimeStore").finish()
    }
}

impl InMemoryExecutionRuntimeStore {
    /// Creates an empty in-memory store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an agent binding for durable rehydration validation.
    pub fn register_agent(
        &self,
        agent_id: AgentId,
        org_id: OrgId,
        runtime: RuntimeKind,
        host_id: Option<HostId>,
    ) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.agents.insert(
            agent_id.clone(),
            PersistedAgentBinding {
                agent_id,
                org_id,
                runtime,
                host_id,
            },
        );
    }

    /// Registers a goal with zero initial usage.
    pub fn register_goal(&self, org_id: OrgId, goal_id: GoalId) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.goal_orgs.insert(goal_id.clone(), org_id.clone());
        guard.goal_usage.entry((org_id, goal_id)).or_default();
    }

    /// Seeds explicit cumulative [`GoalUsage`] for testing budget limits.
    pub fn seed_goal_usage(&self, org_id: OrgId, goal_id: GoalId, usage: GoalUsage) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.goal_orgs.insert(goal_id.clone(), org_id.clone());
        guard.goal_usage.insert((org_id, goal_id), usage);
    }

    /// Registers a ticket binding (including optional parent ticket) for stop propagation and
    /// startup rehydration.
    pub fn register_ticket(
        &self,
        org_id: OrgId,
        goal_id: GoalId,
        ticket_id: TicketId,
        parent_ticket_id: Option<TicketId>,
    ) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .goal_orgs
            .entry(goal_id.clone())
            .or_insert_with(|| org_id.clone());
        guard
            .goal_usage
            .entry((org_id.clone(), goal_id.clone()))
            .or_default();
        guard.tickets.insert(
            ticket_id.clone(),
            PersistedTicketBinding {
                ticket_id,
                org_id,
                goal_id,
                parent_ticket_id,
            },
        );
    }

    /// Returns a persisted execution record snapshot by ID.
    pub fn get_execution(&self, execution_id: &ExecutionId) -> Option<ExecutionRecord> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .executions
            .get(execution_id)
            .cloned()
    }

    /// Returns current persisted goal usage snapshot.
    pub fn goal_usage_snapshot(&self, org_id: &OrgId, goal_id: &GoalId) -> Option<GoalUsage> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .goal_usage
            .get(&(org_id.clone(), goal_id.clone()))
            .copied()
    }
}

#[async_trait]
impl ExecutionRuntimeStore for InMemoryExecutionRuntimeStore {
    async fn insert_execution_run(
        &self,
        record: &ExecutionRecord,
    ) -> Result<(), RuntimeStoreError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.executions.contains_key(record.execution_id()) {
            return Err(ExecutionError::DuplicateExecutionId(record.execution_id().clone()).into());
        }
        guard
            .goal_orgs
            .entry(record.goal_id().clone())
            .or_insert_with(|| record.org_id().clone());
        guard
            .goal_usage
            .entry((record.org_id().clone(), record.goal_id().clone()))
            .or_default();
        guard
            .tickets
            .entry(record.ticket_id().clone())
            .or_insert_with(|| PersistedTicketBinding {
                ticket_id: record.ticket_id().clone(),
                org_id: record.org_id().clone(),
                goal_id: record.goal_id().clone(),
                parent_ticket_id: record.ancestor_ticket_ids().first().cloned(),
            });
        guard
            .executions
            .insert(record.execution_id().clone(), record.clone());
        Ok(())
    }

    async fn update_execution_run(
        &self,
        record: &ExecutionRecord,
    ) -> Result<bool, RuntimeStoreError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(existing) = guard.executions.get(record.execution_id()) else {
            return Ok(false);
        };
        if existing.outcome().is_terminal() {
            return Err(ExecutionError::InvalidTransition {
                execution_id: existing.execution_id().clone(),
                from: existing.outcome(),
                to: record.outcome(),
            }
            .into());
        }
        if existing.outcome() == ExecutionOutcome::UnknownHold
            && record.outcome().is_terminal()
            && record.reconciliation_note().is_none()
        {
            return Err(ExecutionError::RequiresExplicitReconciliation(
                existing.execution_id().clone(),
            )
            .into());
        }
        guard
            .executions
            .insert(record.execution_id().clone(), record.clone());
        Ok(true)
    }

    async fn get_goal_usage(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<GoalUsage, RuntimeStoreError> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard
            .goal_usage
            .get(&(org_id.clone(), goal_id.clone()))
            .copied()
            .unwrap_or_default())
    }

    async fn record_goal_usage_delta(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
        delta: GoalUsage,
    ) -> Result<GoalUsage, RuntimeStoreError> {
        if delta.active_secs < 0 || delta.attempts < 0 || delta.review_rounds < 0 {
            return Err(GuardrailError::NegativeMeasurement.into());
        }
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .goal_orgs
            .entry(goal_id.clone())
            .or_insert_with(|| org_id.clone());
        let entry = guard
            .goal_usage
            .entry((org_id.clone(), goal_id.clone()))
            .or_default();
        entry.active_secs = entry.active_secs.saturating_add(delta.active_secs);
        entry.attempts = entry.attempts.saturating_add(delta.attempts);
        entry.review_rounds = entry.review_rounds.saturating_add(delta.review_rounds);
        Ok(*entry)
    }

    async fn set_goal_stop(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
        control: &StopControl,
    ) -> Result<u64, RuntimeStoreError> {
        if control.scope() != StopScope::Goal {
            return Err(ExecutionError::InvalidStopScope {
                expected: StopScope::Goal,
                actual: control.scope(),
            }
            .into());
        }
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.stopped_goals.insert(goal_id.clone(), control.clone());

        let mut affected = 0u64;
        let ids: Vec<ExecutionId> = guard.executions.keys().cloned().collect();
        for id in ids {
            let rec = guard.executions.get(&id).cloned().unwrap();
            if rec.org_id() == org_id
                && rec.goal_id() == goal_id
                && rec.outcome().holds_ownership_lock()
            {
                let next_outcome = if rec.outcome() == ExecutionOutcome::Running {
                    ExecutionOutcome::Cancelling
                } else {
                    rec.outcome()
                };
                let updated = ExecutionRecord::from_persisted(
                    rec.execution_id().clone(),
                    rec.org_id().clone(),
                    rec.goal_id().clone(),
                    rec.ticket_id().clone(),
                    rec.ancestor_ticket_ids().to_vec(),
                    rec.agent_id().clone(),
                    rec.host_id().cloned(),
                    next_outcome,
                    Some(StopScope::Goal),
                    rec.hold_reason().map(str::to_string),
                    rec.reconciliation_note().map(str::to_string),
                )?;
                guard.executions.insert(id, updated);
                affected += 1;
            }
        }
        Ok(affected)
    }

    async fn clear_goal_stop(
        &self,
        _org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<bool, RuntimeStoreError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard.stopped_goals.remove(goal_id).is_some())
    }

    async fn set_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        control: &StopControl,
    ) -> Result<u64, RuntimeStoreError> {
        if control.scope() != StopScope::Ticket {
            return Err(ExecutionError::InvalidStopScope {
                expected: StopScope::Ticket,
                actual: control.scope(),
            }
            .into());
        }
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .stopped_tickets
            .insert(ticket_id.clone(), control.clone());

        // Compute transitive descendant subtree.
        let mut subtree = BTreeSet::new();
        subtree.insert(ticket_id.clone());
        loop {
            let mut added = false;
            for binding in guard.tickets.values() {
                if let Some(ref parent) = binding.parent_ticket_id
                    && subtree.contains(parent)
                    && subtree.insert(binding.ticket_id.clone())
                {
                    added = true;
                }
            }
            if !added {
                break;
            }
        }

        let mut affected = 0u64;
        let ids: Vec<ExecutionId> = guard.executions.keys().cloned().collect();
        for id in ids {
            let rec = guard.executions.get(&id).cloned().unwrap();
            let in_subtree = subtree.contains(rec.ticket_id())
                || rec
                    .ancestor_ticket_ids()
                    .iter()
                    .any(|anc| subtree.contains(anc));
            if rec.org_id() == org_id && in_subtree && rec.outcome().holds_ownership_lock() {
                let next_outcome = if rec.outcome() == ExecutionOutcome::Running {
                    ExecutionOutcome::Cancelling
                } else {
                    rec.outcome()
                };
                let next_scope = rec.stop_requested().or(Some(StopScope::Ticket));
                let updated = ExecutionRecord::from_persisted(
                    rec.execution_id().clone(),
                    rec.org_id().clone(),
                    rec.goal_id().clone(),
                    rec.ticket_id().clone(),
                    rec.ancestor_ticket_ids().to_vec(),
                    rec.agent_id().clone(),
                    rec.host_id().cloned(),
                    next_outcome,
                    next_scope,
                    rec.hold_reason().map(str::to_string),
                    rec.reconciliation_note().map(str::to_string),
                )?;
                guard.executions.insert(id, updated);
                affected += 1;
            }
        }
        Ok(affected)
    }

    async fn clear_ticket_stop(
        &self,
        _org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<bool, RuntimeStoreError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard.stopped_tickets.remove(ticket_id).is_some())
    }

    async fn active_stop_scope(
        &self,
        _org_id: &OrgId,
        goal_id: &GoalId,
        ticket_id: &TicketId,
    ) -> Result<Option<StopScope>, RuntimeStoreError> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.stopped_goals.contains_key(goal_id) {
            return Ok(Some(StopScope::Goal));
        }
        if guard.stopped_tickets.contains_key(ticket_id) {
            return Ok(Some(StopScope::Ticket));
        }
        let mut cursor = guard
            .tickets
            .get(ticket_id)
            .and_then(|t| t.parent_ticket_id.clone());
        let mut visited = BTreeSet::new();
        visited.insert(ticket_id.clone());
        while let Some(current) = cursor {
            if !visited.insert(current.clone()) {
                break;
            }
            if guard.stopped_tickets.contains_key(&current) {
                return Ok(Some(StopScope::Ticket));
            }
            cursor = guard
                .tickets
                .get(&current)
                .and_then(|t| t.parent_ticket_id.clone());
        }
        Ok(None)
    }

    async fn rehydrate_execution_locks(
        &self,
        include_terminal_history: bool,
    ) -> Result<ExecutionLocks, RuntimeStoreError> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let executions: Vec<ExecutionRecord> = guard
            .executions
            .values()
            .filter(|rec| include_terminal_history || rec.outcome().holds_ownership_lock())
            .cloned()
            .collect();
        let state = PersistedExecutionState {
            agents: guard.agents.values().cloned().collect(),
            goal_orgs: guard
                .goal_orgs
                .iter()
                .map(|(g, o)| (g.clone(), o.clone()))
                .collect(),
            tickets: guard.tickets.values().cloned().collect(),
            executions,
            stopped_goals: guard
                .stopped_goals
                .iter()
                .map(|(g, c)| (g.clone(), c.clone()))
                .collect(),
            stopped_tickets: guard
                .stopped_tickets
                .iter()
                .map(|(t, c)| (t.clone(), c.clone()))
                .collect(),
        };
        Ok(ExecutionLocks::from_persisted(state)?)
    }
}
