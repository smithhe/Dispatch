//! Persistence bridge between [`super::ExecutionSupervisor`] and durable execution/project/stop
//! storage (`WorkRepository` in PostgreSQL or deterministic in-memory store for offline tests).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::execution::{
    PersistedAgentBinding, PersistedExecutionState, PersistedTicketBinding,
};
use dispatch_core::{
    AgentId, ExecutionError, ExecutionId, ExecutionLocks, ExecutionOutcome, ExecutionRecord,
    GuardrailError, HostId, OrgId, ProjectId, ProjectUsage, RuntimeKind, StopControl, StopScope,
    TicketId,
};
use serde::{Deserialize, Serialize};
use sqlx::Row as _;
use thiserror::Error;

use super::types::RuntimeSessionHandle;
use crate::db::{DbError, WorkRepository};

/// Durable runtime session metadata and guardrail timer anchors persisted alongside active or
/// held execution runs so coordinator restarts preserve session handles and guardrail windows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedRuntimeSession {
    pub handle: RuntimeSessionHandle,
    pub started_at: DateTime<Utc>,
    pub last_activity_at: DateTime<Utc>,
    pub last_accounted_at: DateTime<Utc>,
    pub next_checkpoint_secs: i64,
}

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

impl RuntimeStoreError {
    /// Returns the underlying [`ExecutionError`] whether returned directly or wrapped inside
    /// [`DbError::Execution`] by a PostgreSQL repository call.
    pub fn as_execution_error(&self) -> Option<&ExecutionError> {
        match self {
            Self::Execution(err) | Self::Db(DbError::Execution(err)) => Some(err),
            _ => None,
        }
    }

    /// Returns `true` when this error is a monotonic `stop_requested` conflict caused by an
    /// external stop-control writer upgrading `stop_requested` in durable storage.
    pub fn is_stop_requested_conflict(&self) -> bool {
        match self {
            Self::Conflict(msg) | Self::Db(DbError::Conflict(msg)) => {
                msg.contains("stop_requested")
            }
            _ => false,
        }
    }
}

/// Storage abstraction wiring [`super::ExecutionSupervisor`] to durable execution runs, project
/// usage counters, stop controls, runtime session metadata, and startup lock rehydration.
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

    /// Loads the current durable [`ExecutionRecord`] for `(org_id, execution_id)` when present.
    async fn get_execution_run(
        &self,
        org_id: &OrgId,
        execution_id: &ExecutionId,
    ) -> Result<Option<ExecutionRecord>, RuntimeStoreError>;

    /// Loads current cumulative [`ProjectUsage`] for `(org_id, project_id)`.
    async fn get_project_usage(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<ProjectUsage, RuntimeStoreError>;

    /// Atomically adds non-negative cumulative usage deltas to a project and returns the updated
    /// totals.
    async fn record_project_usage_delta(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        delta: ProjectUsage,
    ) -> Result<ProjectUsage, RuntimeStoreError>;

    /// Persists a `Stop Project` control and propagates `Running -> Cancelling` to affected runs.
    async fn set_project_stop(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        control: &StopControl,
    ) -> Result<u64, RuntimeStoreError>;

    /// Clears a `Stop Project` control.
    async fn clear_project_stop(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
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

    /// Checks whether a durable stop control currently blocks `project_id`, `ticket_id`, or any
    /// ancestor of `ticket_id`.
    async fn active_stop_scope(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        ticket_id: &TicketId,
    ) -> Result<Option<StopScope>, RuntimeStoreError>;

    /// Rehydrates [`ExecutionLocks`] from durable storage on coordinator startup.
    async fn rehydrate_execution_locks(
        &self,
        include_terminal_history: bool,
    ) -> Result<ExecutionLocks, RuntimeStoreError>;

    /// Persists or updates active runtime session handle & guardrail timestamps for recovery.
    async fn save_runtime_session(
        &self,
        session: &PersistedRuntimeSession,
    ) -> Result<(), RuntimeStoreError>;

    /// Removes runtime session metadata once an execution reaches a confirmed terminal outcome.
    async fn delete_runtime_session(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<(), RuntimeStoreError>;

    /// Loads a single persisted runtime session metadata record by execution ID when present.
    async fn get_runtime_session(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<Option<PersistedRuntimeSession>, RuntimeStoreError>;

    /// Lists all persisted runtime session metadata records for startup rehydration.
    async fn list_runtime_sessions(
        &self,
    ) -> Result<Vec<PersistedRuntimeSession>, RuntimeStoreError>;

    /// Looks up the durable `started_at` timestamp for an execution run when available.
    async fn get_execution_started_at(
        &self,
        org_id: &OrgId,
        execution_id: &ExecutionId,
    ) -> Result<Option<DateTime<Utc>>, RuntimeStoreError>;
}

/// PostgreSQL-backed [`ExecutionRuntimeStore`] wrapping [`WorkRepository`].
///
/// Runtime session metadata (`handle_json` and guardrail timer anchors) is durably persisted in
/// the PostgreSQL `runtime_sessions` table created by `migrations/0005_runtime_sessions.sql` so
/// coordinator restarts recover handles, `started_at`, `last_activity_at`, `last_accounted_at`,
/// and `next_checkpoint_secs` without running DDL on the request path.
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

fn decode_runtime_session_row(
    row: &sqlx::postgres::PgRow,
) -> Result<PersistedRuntimeSession, RuntimeStoreError> {
    let handle_value: serde_json::Value = row.try_get("handle_json").map_err(DbError::from)?;
    let handle: RuntimeSessionHandle =
        serde_json::from_value(handle_value).map_err(DbError::from)?;
    let started_at: DateTime<Utc> = row.try_get("started_at").map_err(DbError::from)?;
    let last_activity_at: DateTime<Utc> = row.try_get("last_activity_at").map_err(DbError::from)?;
    let last_accounted_at: DateTime<Utc> =
        row.try_get("last_accounted_at").map_err(DbError::from)?;
    let next_checkpoint_secs: i64 = row.try_get("next_checkpoint_secs").map_err(DbError::from)?;
    Ok(PersistedRuntimeSession {
        handle,
        started_at,
        last_activity_at,
        last_accounted_at,
        next_checkpoint_secs,
    })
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

    async fn get_execution_run(
        &self,
        org_id: &OrgId,
        execution_id: &ExecutionId,
    ) -> Result<Option<ExecutionRecord>, RuntimeStoreError> {
        Ok(self.repo.get_execution_run(org_id, execution_id).await?)
    }

    async fn get_project_usage(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<ProjectUsage, RuntimeStoreError> {
        let project = self
            .repo
            .get_project(org_id, project_id)
            .await?
            .ok_or_else(|| RuntimeStoreError::NotFound {
                entity: "project",
                id: project_id.to_string(),
            })?;
        Ok(project.usage)
    }

    async fn record_project_usage_delta(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        delta: ProjectUsage,
    ) -> Result<ProjectUsage, RuntimeStoreError> {
        self.repo
            .record_project_usage_delta(org_id, project_id, delta)
            .await?
            .ok_or_else(|| RuntimeStoreError::NotFound {
                entity: "project",
                id: project_id.to_string(),
            })
    }

    async fn set_project_stop(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        control: &StopControl,
    ) -> Result<u64, RuntimeStoreError> {
        Ok(self
            .repo
            .set_project_stop(org_id, project_id, control)
            .await?)
    }

    async fn clear_project_stop(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<bool, RuntimeStoreError> {
        Ok(self.repo.clear_project_stop(org_id, project_id).await?)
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
        project_id: &ProjectId,
        ticket_id: &TicketId,
    ) -> Result<Option<StopScope>, RuntimeStoreError> {
        let stops = self.repo.list_stop_controls(org_id).await?;
        if stops.projects.iter().any(|(id, _)| id == project_id) {
            return Ok(Some(StopScope::Project));
        }
        let stopped_tickets: BTreeSet<TicketId> =
            stops.tickets.into_iter().map(|(id, _)| id).collect();
        if stopped_tickets.contains(ticket_id) {
            return Ok(Some(StopScope::Ticket));
        }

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

    async fn save_runtime_session(
        &self,
        session: &PersistedRuntimeSession,
    ) -> Result<(), RuntimeStoreError> {
        let handle_json = serde_json::to_value(&session.handle).map_err(DbError::from)?;
        sqlx::query(
            r#"
            INSERT INTO runtime_sessions (
                execution_id,
                handle_json,
                started_at,
                last_activity_at,
                last_accounted_at,
                next_checkpoint_secs,
                updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, NOW())
            ON CONFLICT (execution_id) DO UPDATE SET
                handle_json = EXCLUDED.handle_json,
                started_at = LEAST(runtime_sessions.started_at, EXCLUDED.started_at),
                last_activity_at = GREATEST(runtime_sessions.last_activity_at, EXCLUDED.last_activity_at),
                last_accounted_at = GREATEST(runtime_sessions.last_accounted_at, EXCLUDED.last_accounted_at),
                next_checkpoint_secs = GREATEST(runtime_sessions.next_checkpoint_secs, EXCLUDED.next_checkpoint_secs),
                updated_at = NOW()
            "#,
        )
        .bind(session.handle.execution_id.as_str())
        .bind(handle_json)
        .bind(session.started_at)
        .bind(session.last_activity_at)
        .bind(session.last_accounted_at)
        .bind(session.next_checkpoint_secs)
        .execute(self.repo.pool())
        .await
        .map_err(DbError::from)?;
        Ok(())
    }

    async fn delete_runtime_session(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<(), RuntimeStoreError> {
        sqlx::query(
            r#"
            DELETE FROM runtime_sessions
            WHERE execution_id = $1
            "#,
        )
        .bind(execution_id.as_str())
        .execute(self.repo.pool())
        .await
        .map_err(DbError::from)?;
        Ok(())
    }

    async fn get_runtime_session(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<Option<PersistedRuntimeSession>, RuntimeStoreError> {
        let row = sqlx::query(
            r#"
            SELECT
                handle_json,
                started_at,
                last_activity_at,
                last_accounted_at,
                next_checkpoint_secs
            FROM runtime_sessions
            WHERE execution_id = $1
            "#,
        )
        .bind(execution_id.as_str())
        .fetch_optional(self.repo.pool())
        .await
        .map_err(DbError::from)?;
        row.as_ref().map(decode_runtime_session_row).transpose()
    }

    async fn list_runtime_sessions(
        &self,
    ) -> Result<Vec<PersistedRuntimeSession>, RuntimeStoreError> {
        let rows = sqlx::query(
            r#"
            SELECT
                handle_json,
                started_at,
                last_activity_at,
                last_accounted_at,
                next_checkpoint_secs
            FROM runtime_sessions
            ORDER BY started_at ASC, execution_id ASC
            "#,
        )
        .fetch_all(self.repo.pool())
        .await
        .map_err(DbError::from)?;
        rows.iter().map(decode_runtime_session_row).collect()
    }

    async fn get_execution_started_at(
        &self,
        org_id: &OrgId,
        execution_id: &ExecutionId,
    ) -> Result<Option<DateTime<Utc>>, RuntimeStoreError> {
        let row = sqlx::query(
            r#"
            SELECT started_at
            FROM execution_runs
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(execution_id.as_str())
        .fetch_optional(self.repo.pool())
        .await
        .map_err(DbError::from)?;
        match row {
            Some(r) => Ok(Some(r.try_get("started_at").map_err(DbError::from)?)),
            None => Ok(None),
        }
    }
}

#[derive(Default)]
struct InMemoryStoreInner {
    agents: BTreeMap<AgentId, PersistedAgentBinding>,
    project_orgs: BTreeMap<ProjectId, OrgId>,
    project_usage: BTreeMap<(OrgId, ProjectId), ProjectUsage>,
    tickets: BTreeMap<TicketId, PersistedTicketBinding>,
    executions: BTreeMap<ExecutionId, ExecutionRecord>,
    execution_started_at: BTreeMap<ExecutionId, DateTime<Utc>>,
    sessions: BTreeMap<ExecutionId, PersistedRuntimeSession>,
    stopped_projects: BTreeMap<ProjectId, StopControl>,
    stopped_tickets: BTreeMap<TicketId, StopControl>,
    fail_next_usage_delta: bool,
    fail_next_save_session: bool,
    fail_next_update_execution_runs: usize,
}

/// Deterministic in-memory [`ExecutionRuntimeStore`] for offline tests, mirroring PostgreSQL
/// stop-control propagation, runtime session persistence, and `ExecutionLocks::from_persisted`
/// startup rehydration semantics.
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

    /// Forces the next `record_project_usage_delta` call to fail with a transient conflict error
    /// (for deterministic rollback / stop-resilience testing).
    pub fn fail_next_usage_delta(&self) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .fail_next_usage_delta = true;
    }

    /// Forces the next `save_runtime_session` call to fail with a transient conflict error
    /// (for testing fail-closed launch handling when session persistence fails).
    pub fn fail_next_save_session(&self) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .fail_next_save_session = true;
    }

    /// Forces the next `update_execution_run` call to fail with a transient conflict error
    /// (for testing persist-before-mutate reconciliation resilience).
    pub fn fail_next_update_execution_run(&self) {
        self.fail_next_n_update_execution_runs(1);
    }

    /// Forces the next `count` calls to `update_execution_run` to fail with a transient conflict
    /// error (for simulating multi-call DB outages across terminal and hold persistence attempts).
    pub fn fail_next_n_update_execution_runs(&self, count: usize) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.fail_next_update_execution_runs =
            guard.fail_next_update_execution_runs.saturating_add(count);
    }

    /// Overrides the persisted `execution_runs.started_at` timestamp for an execution (useful for
    /// deterministic restart-rehydration tests when no `runtime_sessions` row exists).
    pub fn set_execution_started_at(&self, execution_id: &ExecutionId, started_at: DateTime<Utc>) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .execution_started_at
            .insert(execution_id.clone(), started_at);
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

    /// Registers a project with zero initial usage.
    pub fn register_project(&self, org_id: OrgId, project_id: ProjectId) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .project_orgs
            .insert(project_id.clone(), org_id.clone());
        guard.project_usage.entry((org_id, project_id)).or_default();
    }

    /// Seeds explicit cumulative [`ProjectUsage`] for testing budget limits.
    pub fn seed_project_usage(&self, org_id: OrgId, project_id: ProjectId, usage: ProjectUsage) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .project_orgs
            .insert(project_id.clone(), org_id.clone());
        guard.project_usage.insert((org_id, project_id), usage);
    }

    /// Registers a ticket binding (including optional parent ticket) for stop propagation and
    /// startup rehydration.
    pub fn register_ticket(
        &self,
        org_id: OrgId,
        project_id: ProjectId,
        ticket_id: TicketId,
        parent_ticket_id: Option<TicketId>,
    ) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .project_orgs
            .entry(project_id.clone())
            .or_insert_with(|| org_id.clone());
        guard
            .project_usage
            .entry((org_id.clone(), project_id.clone()))
            .or_default();
        guard.tickets.insert(
            ticket_id.clone(),
            PersistedTicketBinding {
                ticket_id,
                org_id,
                project_id,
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

    /// Returns current persisted project usage snapshot.
    pub fn project_usage_snapshot(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Option<ProjectUsage> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .project_usage
            .get(&(org_id.clone(), project_id.clone()))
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
            .project_orgs
            .entry(record.project_id().clone())
            .or_insert_with(|| record.org_id().clone());
        guard
            .project_usage
            .entry((record.org_id().clone(), record.project_id().clone()))
            .or_default();
        guard
            .tickets
            .entry(record.ticket_id().clone())
            .or_insert_with(|| PersistedTicketBinding {
                ticket_id: record.ticket_id().clone(),
                org_id: record.org_id().clone(),
                project_id: record.project_id().clone(),
                parent_ticket_id: record.ancestor_ticket_ids().first().cloned(),
            });
        guard
            .execution_started_at
            .entry(record.execution_id().clone())
            .or_insert_with(Utc::now);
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
        if guard.fail_next_update_execution_runs > 0 {
            guard.fail_next_update_execution_runs -= 1;
            return Err(RuntimeStoreError::Conflict(
                "injected transient execution update error".to_string(),
            ));
        }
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
        match (existing.outcome(), record.outcome()) {
            (
                ExecutionOutcome::Running,
                ExecutionOutcome::Cancelling | ExecutionOutcome::UnknownHold,
            ) => {}
            (
                ExecutionOutcome::Running | ExecutionOutcome::Cancelling,
                ExecutionOutcome::Completed
                | ExecutionOutcome::Failed
                | ExecutionOutcome::Cancelled,
            ) => {
                if record.hold_reason().is_some() || record.reconciliation_note().is_some() {
                    return Err(ExecutionError::InconsistentHoldReconciliation.into());
                }
            }
            (
                ExecutionOutcome::Cancelling,
                ExecutionOutcome::Cancelling | ExecutionOutcome::UnknownHold,
            ) => {}
            (ExecutionOutcome::UnknownHold, ExecutionOutcome::UnknownHold) => {
                if existing.hold_reason() != record.hold_reason() {
                    return Err(RuntimeStoreError::Conflict(format!(
                        "execution `{}` hold_reason cannot be overwritten in UnknownHold",
                        existing.execution_id()
                    )));
                }
            }
            (
                ExecutionOutcome::UnknownHold,
                ExecutionOutcome::Completed
                | ExecutionOutcome::Failed
                | ExecutionOutcome::Cancelled,
            ) => {
                if record.reconciliation_note().is_none() {
                    return Err(ExecutionError::RequiresExplicitReconciliation(
                        existing.execution_id().clone(),
                    )
                    .into());
                }
                if existing.hold_reason() != record.hold_reason() {
                    return Err(RuntimeStoreError::Conflict(format!(
                        "execution `{}` reconciliation must preserve persisted hold_reason",
                        existing.execution_id()
                    )));
                }
            }
            (from, to) => {
                return Err(ExecutionError::InvalidTransition {
                    execution_id: existing.execution_id().clone(),
                    from,
                    to,
                }
                .into());
            }
        }
        let stop_monotonic = matches!(
            (existing.stop_requested(), record.stop_requested()),
            (None, _)
                | (
                    Some(StopScope::Ticket),
                    Some(StopScope::Ticket | StopScope::Project)
                )
                | (Some(StopScope::Project), Some(StopScope::Project))
        );
        if !stop_monotonic {
            return Err(RuntimeStoreError::Conflict(format!(
                "execution `{}` stop_requested cannot be cleared or downgraded from {:?} to {:?}",
                existing.execution_id(),
                existing.stop_requested(),
                record.stop_requested()
            )));
        }
        guard
            .executions
            .insert(record.execution_id().clone(), record.clone());
        Ok(true)
    }

    async fn get_execution_run(
        &self,
        org_id: &OrgId,
        execution_id: &ExecutionId,
    ) -> Result<Option<ExecutionRecord>, RuntimeStoreError> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard
            .executions
            .get(execution_id)
            .filter(|rec| rec.org_id() == org_id)
            .cloned())
    }

    async fn get_project_usage(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<ProjectUsage, RuntimeStoreError> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard
            .project_usage
            .get(&(org_id.clone(), project_id.clone()))
            .copied()
            .unwrap_or_default())
    }

    async fn record_project_usage_delta(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        delta: ProjectUsage,
    ) -> Result<ProjectUsage, RuntimeStoreError> {
        if delta.active_secs < 0 || delta.attempts < 0 || delta.review_rounds < 0 {
            return Err(GuardrailError::NegativeMeasurement.into());
        }
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.fail_next_usage_delta {
            guard.fail_next_usage_delta = false;
            return Err(RuntimeStoreError::Conflict(
                "injected transient project usage persistence error".to_string(),
            ));
        }
        guard
            .project_orgs
            .entry(project_id.clone())
            .or_insert_with(|| org_id.clone());
        let entry = guard
            .project_usage
            .entry((org_id.clone(), project_id.clone()))
            .or_default();
        entry.active_secs = entry.active_secs.saturating_add(delta.active_secs);
        entry.attempts = entry.attempts.saturating_add(delta.attempts);
        entry.review_rounds = entry.review_rounds.saturating_add(delta.review_rounds);
        Ok(*entry)
    }

    async fn set_project_stop(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        control: &StopControl,
    ) -> Result<u64, RuntimeStoreError> {
        if control.scope() != StopScope::Project {
            return Err(ExecutionError::InvalidStopScope {
                expected: StopScope::Project,
                actual: control.scope(),
            }
            .into());
        }
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .stopped_projects
            .insert(project_id.clone(), control.clone());

        let mut affected = 0u64;
        let ids: Vec<ExecutionId> = guard.executions.keys().cloned().collect();
        for id in ids {
            let rec = guard.executions.get(&id).cloned().unwrap();
            if rec.org_id() == org_id
                && rec.project_id() == project_id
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
                    rec.project_id().clone(),
                    rec.ticket_id().clone(),
                    rec.ancestor_ticket_ids().to_vec(),
                    rec.agent_id().clone(),
                    rec.host_id().cloned(),
                    next_outcome,
                    Some(StopScope::Project),
                    rec.hold_reason().map(str::to_string),
                    rec.reconciliation_note().map(str::to_string),
                )?;
                guard.executions.insert(id, updated);
                affected += 1;
            }
        }
        Ok(affected)
    }

    async fn clear_project_stop(
        &self,
        _org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<bool, RuntimeStoreError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard.stopped_projects.remove(project_id).is_some())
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
                    rec.project_id().clone(),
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
        project_id: &ProjectId,
        ticket_id: &TicketId,
    ) -> Result<Option<StopScope>, RuntimeStoreError> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.stopped_projects.contains_key(project_id) {
            return Ok(Some(StopScope::Project));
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
            project_orgs: guard
                .project_orgs
                .iter()
                .map(|(g, o)| (g.clone(), o.clone()))
                .collect(),
            tickets: guard.tickets.values().cloned().collect(),
            executions,
            stopped_projects: guard
                .stopped_projects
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

    async fn save_runtime_session(
        &self,
        session: &PersistedRuntimeSession,
    ) -> Result<(), RuntimeStoreError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.fail_next_save_session {
            guard.fail_next_save_session = false;
            return Err(RuntimeStoreError::Conflict(
                "injected transient runtime session persistence error".to_string(),
            ));
        }
        let merged = match guard.sessions.get(&session.handle.execution_id) {
            Some(existing) => PersistedRuntimeSession {
                handle: session.handle.clone(),
                started_at: existing.started_at.min(session.started_at),
                last_activity_at: existing.last_activity_at.max(session.last_activity_at),
                last_accounted_at: existing.last_accounted_at.max(session.last_accounted_at),
                next_checkpoint_secs: existing
                    .next_checkpoint_secs
                    .max(session.next_checkpoint_secs),
            },
            None => session.clone(),
        };
        guard
            .execution_started_at
            .insert(merged.handle.execution_id.clone(), merged.started_at);
        guard
            .sessions
            .insert(merged.handle.execution_id.clone(), merged);
        Ok(())
    }

    async fn delete_runtime_session(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<(), RuntimeStoreError> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .sessions
            .remove(execution_id);
        Ok(())
    }

    async fn get_runtime_session(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<Option<PersistedRuntimeSession>, RuntimeStoreError> {
        Ok(self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .sessions
            .get(execution_id)
            .cloned())
    }

    async fn list_runtime_sessions(
        &self,
    ) -> Result<Vec<PersistedRuntimeSession>, RuntimeStoreError> {
        Ok(self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .sessions
            .values()
            .cloned()
            .collect())
    }

    async fn get_execution_started_at(
        &self,
        _org_id: &OrgId,
        execution_id: &ExecutionId,
    ) -> Result<Option<DateTime<Utc>>, RuntimeStoreError> {
        Ok(self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .execution_started_at
            .get(execution_id)
            .copied())
    }
}
