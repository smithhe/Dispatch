//! PostgreSQL-backed [`WorkerBackend`] wired to existing SQLx repositories with atomic
//! multi-table transactions.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{
    Agent, AgentId, DecisionCard, DecisionCardKind, ExecutionId, ExecutionRecord, GitCommitSha,
    GoalId, GoalScope, GoalUsage, HostId, OrgId, OrgRoster, PolicyScope, ProjectId, ProjectPolicy,
    PullRequestRef, RepoIdentifier, ReviewGate, ReviewId, ReviewPolicy, ReviewRecord, SubtaskScope,
    TargetEnvironment, TicketId,
};
use sqlx::Row;
use tokio::sync::RwLock;

use crate::db::{
    ArtifactReference, DbError, GoalRecord, PendingQuestionRecord, PersistedStopControls,
    Repositories, TicketRecord, action_type_from_str, action_type_to_str,
    environment_tier_from_str, execution_outcome_from_str, map_write_error,
    review_verdict_from_str, stop_scope_from_str, ticket_kind_to_str,
};

use super::WorkerError;
use super::backend::{
    ActiveExecutionSnapshot, StoredReviewGate, WorkerBackend, WorkerProgressEntry,
};

/// Entry count threshold at which [`PostgresWorkerBackend`] sweeps completed executions from
/// [`ReportedElapsedCache`] against PostgreSQL `execution_runs`.
const REPORTED_ELAPSED_PRUNE_THRESHOLD: usize = 4_096;

/// Maximum number of recent progress `idempotency_key` values retained per active execution.
const MAX_IDEMPOTENCY_KEYS_PER_EXECUTION: usize = 256;

/// Maximum number of recent progress `idempotency_key` values retained for ticket-only heartbeats
/// (when no `execution_id` is active).
const MAX_TICKET_IDEMPOTENCY_KEYS: usize = 1_024;

#[derive(Debug)]
struct BoundedKeyRing<K> {
    set: HashSet<K>,
    order: VecDeque<K>,
}

impl<K> Default for BoundedKeyRing<K> {
    fn default() -> Self {
        Self {
            set: HashSet::new(),
            order: VecDeque::new(),
        }
    }
}

impl<K: Eq + std::hash::Hash + Clone> BoundedKeyRing<K> {
    fn is_empty(&self) -> bool {
        self.set.is_empty()
    }

    /// Inserts `key` if absent, returning `true` when newly inserted or `false` on duplicate.
    fn insert(&mut self, key: K, max_len: usize) -> bool {
        if self.set.contains(&key) {
            return false;
        }
        if max_len == 0 {
            return true;
        }
        while self.order.len() >= max_len {
            if let Some(evicted) = self.order.pop_front() {
                self.set.remove(&evicted);
            }
        }
        self.set.insert(key.clone());
        self.order.push_back(key);
        true
    }

    fn remove(&mut self, key: &K) {
        if self.set.remove(key)
            && let Some(pos) = self.order.iter().position(|existing| existing == key)
        {
            self.order.remove(pos);
        }
    }
}

#[derive(Debug, Default)]
struct ExecutionProgressState {
    elapsed_secs: i64,
    idempotency_keys: BoundedKeyRing<String>,
}

/// In-process cache tracking cumulative worker-reported elapsed seconds and bounded heartbeat
/// `idempotency_key` deduplication sets per active execution so execution guardrails stay aligned
/// with [`super::InMemoryWorkerBackend`] without growing unboundedly as executions complete and
/// without ever evicting live active executions.
#[derive(Debug)]
struct ReportedElapsedCache {
    entries: HashMap<(OrgId, ExecutionId), ExecutionProgressState>,
    ticket_idempotency_keys: BoundedKeyRing<(OrgId, TicketId, String)>,
    next_prune_at: usize,
}

impl Default for ReportedElapsedCache {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            ticket_idempotency_keys: BoundedKeyRing::default(),
            next_prune_at: REPORTED_ELAPSED_PRUNE_THRESHOLD,
        }
    }
}

impl ReportedElapsedCache {
    fn get(&self, org_id: &OrgId, execution_id: &ExecutionId) -> i64 {
        self.entries
            .get(&(org_id.clone(), execution_id.clone()))
            .map(|state| state.elapsed_secs)
            .unwrap_or(0)
    }

    fn remove(&mut self, org_id: &OrgId, execution_id: &ExecutionId) {
        self.entries.remove(&(org_id.clone(), execution_id.clone()));
    }

    /// Reserves an optional heartbeat `idempotency_key` prior to mutating PostgreSQL.
    /// Returns `false` if the key was already recorded (duplicate replay).
    fn reserve_idempotency_key(
        &mut self,
        org_id: &OrgId,
        execution_id: Option<&ExecutionId>,
        ticket_id: &TicketId,
        key: &str,
    ) -> bool {
        if let Some(exec_id) = execution_id {
            let state = self
                .entries
                .entry((org_id.clone(), exec_id.clone()))
                .or_default();
            state
                .idempotency_keys
                .insert(key.to_string(), MAX_IDEMPOTENCY_KEYS_PER_EXECUTION)
        } else {
            self.ticket_idempotency_keys.insert(
                (org_id.clone(), ticket_id.clone(), key.to_string()),
                MAX_TICKET_IDEMPOTENCY_KEYS,
            )
        }
    }

    /// Releases a previously reserved `idempotency_key` if the PostgreSQL transaction failed
    /// before commit so a subsequent retry is not suppressed.
    fn rollback_idempotency_key(
        &mut self,
        org_id: &OrgId,
        execution_id: Option<&ExecutionId>,
        ticket_id: &TicketId,
        key: &str,
    ) {
        if let Some(exec_id) = execution_id {
            let entry_key = (org_id.clone(), exec_id.clone());
            if let Some(state) = self.entries.get_mut(&entry_key) {
                state.idempotency_keys.remove(&key.to_string());
                if state.elapsed_secs == 0 && state.idempotency_keys.is_empty() {
                    self.entries.remove(&entry_key);
                }
            }
        } else {
            self.ticket_idempotency_keys.remove(&(
                org_id.clone(),
                ticket_id.clone(),
                key.to_string(),
            ));
        }
    }

    fn record_delta(
        &mut self,
        org_id: OrgId,
        execution_id: ExecutionId,
        delta_secs: i64,
        prune_threshold: usize,
    ) -> Option<Vec<(OrgId, ExecutionId)>> {
        if delta_secs > 0 {
            let state = self.entries.entry((org_id, execution_id)).or_default();
            state.elapsed_secs = state.elapsed_secs.saturating_add(delta_secs);
        }
        if self.entries.len() >= self.next_prune_at {
            // Bump threshold temporarily while a DB sweep is in flight so concurrent heartbeats
            // do not stampede PostgreSQL with duplicate prune queries.
            self.next_prune_at = self.entries.len().saturating_add(prune_threshold.max(1));
            Some(self.entries.keys().cloned().collect())
        } else {
            None
        }
    }

    fn prune_inactive(
        &mut self,
        checked_keys: &HashSet<(OrgId, ExecutionId)>,
        active_keys: &HashSet<(OrgId, ExecutionId)>,
        min_threshold: usize,
    ) -> usize {
        let before = self.entries.len();
        // Retain any key still active in PostgreSQL AND any key inserted concurrently after the
        // snapshot was taken (`!checked_keys.contains(k)`). Only executions confirmed terminal in
        // PostgreSQL are removed, so live runs (including runs past `hard_ceiling_secs`) are never
        // evicted.
        self.entries
            .retain(|k, _| !checked_keys.contains(k) || active_keys.contains(k));
        self.next_prune_at = self
            .entries
            .len()
            .saturating_mul(2)
            .max(min_threshold.max(1));
        before.saturating_sub(self.entries.len())
    }
}

/// PostgreSQL [`WorkerBackend`] delegating reads/writes to [`Repositories`] and wrapping
/// multi-table worker mutations in single PostgreSQL transactions.
///
/// Durable `goals.active_secs` and `execution_runs.updated_at` are updated atomically in
/// PostgreSQL without requiring new schema migrations; per-execution `reported_elapsed_secs` is
/// tracked in-process alongside persisted `execution_runs.started_at` and pruned against
/// `execution_runs` so completed runs are reclaimed without ever evicting live active executions.
#[derive(Debug, Clone)]
pub struct PostgresWorkerBackend {
    repos: Repositories,
    reported_elapsed: Arc<RwLock<ReportedElapsedCache>>,
}

impl PostgresWorkerBackend {
    pub fn new(repos: Repositories) -> Self {
        Self {
            repos,
            reported_elapsed: Arc::new(RwLock::new(ReportedElapsedCache::default())),
        }
    }

    /// Sweeps any cached `reported_elapsed` entries whose executions are no longer active in
    /// PostgreSQL (`outcome NOT IN ('running', 'cancelling', 'unknown_hold')`). Live executions
    /// are never evicted.
    pub async fn prune_completed_reported_elapsed(&self) -> Result<usize, WorkerError> {
        let candidates: Vec<(OrgId, ExecutionId)> = {
            let guard = self.reported_elapsed.read().await;
            guard.entries.keys().cloned().collect()
        };
        self.prune_completed_reported_elapsed_keys(candidates).await
    }

    async fn prune_completed_reported_elapsed_keys(
        &self,
        candidates: Vec<(OrgId, ExecutionId)>,
    ) -> Result<usize, WorkerError> {
        if candidates.is_empty() {
            return Ok(0);
        }
        let ids: Vec<String> = candidates
            .iter()
            .map(|(_, exec_id)| exec_id.as_str().to_string())
            .collect();
        let rows = sqlx::query(
            r#"
            SELECT org_id, id
            FROM execution_runs
            WHERE id = ANY($1)
              AND outcome IN ('running', 'cancelling', 'unknown_hold')
            "#,
        )
        .bind(&ids)
        .fetch_all(self.repos.pool())
        .await
        .map_err(|err| map_db_error(DbError::from(err)))?;

        let mut active_keys = HashSet::with_capacity(rows.len());
        for row in rows {
            let org = OrgId::new(
                row.try_get::<String, _>("org_id")
                    .map_err(|err| map_db_error(DbError::from(err)))?,
            )
            .map_err(|_| WorkerError::Internal)?;
            let exec = ExecutionId::new(
                row.try_get::<String, _>("id")
                    .map_err(|err| map_db_error(DbError::from(err)))?,
            )
            .map_err(|_| WorkerError::Internal)?;
            active_keys.insert((org, exec));
        }

        let checked_keys: HashSet<(OrgId, ExecutionId)> = candidates.into_iter().collect();
        let mut guard = self.reported_elapsed.write().await;
        Ok(guard.prune_inactive(
            &checked_keys,
            &active_keys,
            REPORTED_ELAPSED_PRUNE_THRESHOLD,
        ))
    }
}

fn map_db_error(err: DbError) -> WorkerError {
    match err {
        DbError::NotFound { .. } => WorkerError::NotFound,
        DbError::Conflict(_) | DbError::ActiveExecutionConflict { .. } => {
            WorkerError::Conflict("operation conflicted with current persisted state")
        }
        DbError::Policy(_) => {
            WorkerError::ScopeViolation("operation violates effective policy scope")
        }
        DbError::Roster(_) => {
            WorkerError::DelegationRejected("roster boundary or delegation check failed")
        }
        DbError::Execution(_) => {
            WorkerError::TicketStopped("execution is stopped or cannot proceed")
        }
        DbError::Guardrail(_) | DbError::Decision(_) | DbError::Id(_) | DbError::Digest(_) => {
            WorkerError::BadRequest("invalid worker domain input")
        }
        DbError::ReviewGate(_) | DbError::Workflow(_) => {
            WorkerError::Conflict("workflow or review gate invariant violation")
        }
        DbError::Sqlx(_)
        | DbError::Migrate(_)
        | DbError::Retryable(_)
        | DbError::InvalidData(_)
        | DbError::Json(_) => WorkerError::Internal,
    }
}

#[async_trait]
impl WorkerBackend for PostgresWorkerBackend {
    async fn get_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<Agent>, WorkerError> {
        self.repos
            .roster()
            .get_agent(org_id, agent_id)
            .await
            .map_err(map_db_error)
    }

    async fn load_org_roster(&self, org_id: &OrgId) -> Result<OrgRoster, WorkerError> {
        self.repos
            .roster()
            .load_org_roster(org_id)
            .await
            .map_err(map_db_error)
    }

    async fn get_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<TicketRecord>, WorkerError> {
        self.repos
            .work()
            .get_ticket(org_id, ticket_id)
            .await
            .map_err(map_db_error)
    }

    async fn get_goal(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<Option<GoalRecord>, WorkerError> {
        self.repos
            .work()
            .get_goal(org_id, goal_id)
            .await
            .map_err(map_db_error)
    }

    async fn get_project_policy(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectPolicy>, WorkerError> {
        self.repos
            .policy()
            .get_project_policy(org_id, project_id)
            .await
            .map_err(map_db_error)
    }

    async fn get_goal_scope(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<Option<GoalScope>, WorkerError> {
        self.repos
            .policy()
            .get_goal_scope(org_id, goal_id)
            .await
            .map_err(map_db_error)
    }

    async fn get_subtask_scope(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<SubtaskScope>, WorkerError> {
        self.repos
            .policy()
            .get_subtask_scope(org_id, ticket_id)
            .await
            .map_err(map_db_error)
    }

    async fn get_active_execution_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<ActiveExecutionSnapshot>, WorkerError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, goal_id, ticket_id, ancestor_ticket_ids,
                agent_id, host_id, outcome, stop_requested, hold_reason,
                reconciliation_note, started_at
            FROM execution_runs
            WHERE org_id = $1
              AND ticket_id = $2
              AND outcome IN ('running', 'cancelling', 'unknown_hold')
            ORDER BY started_at ASC, id ASC
            LIMIT 1
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|err| map_db_error(DbError::from(err)))?;

        let Some(row) = row else {
            return Ok(None);
        };

        let record = map_active_execution_row(&row).map_err(map_db_error)?;
        let started_at: DateTime<Utc> = row
            .try_get("started_at")
            .map_err(|err| map_db_error(DbError::from(err)))?;
        let reported_elapsed_secs = self
            .reported_elapsed
            .read()
            .await
            .get(org_id, record.execution_id());

        Ok(Some(ActiveExecutionSnapshot {
            record,
            started_at,
            reported_elapsed_secs,
        }))
    }

    async fn list_stop_controls(
        &self,
        org_id: &OrgId,
    ) -> Result<PersistedStopControls, WorkerError> {
        self.repos
            .work()
            .list_stop_controls(org_id)
            .await
            .map_err(map_db_error)
    }

    async fn list_pending_questions_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<PendingQuestionRecord>, WorkerError> {
        let all = self
            .repos
            .decisions()
            .list_pending_questions(org_id)
            .await
            .map_err(map_db_error)?;
        Ok(all
            .into_iter()
            .filter(|q| q.ticket_id.as_ref() == Some(ticket_id))
            .collect())
    }

    async fn record_progress(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
        entry: WorkerProgressEntry,
    ) -> Result<GoalUsage, WorkerError> {
        if let Some(ref idempotency_key) = entry.idempotency_key {
            let is_new = self.reported_elapsed.write().await.reserve_idempotency_key(
                org_id,
                entry.execution_id.as_ref(),
                &entry.ticket_id,
                idempotency_key,
            );
            if !is_new {
                let row = sqlx::query(
                    r#"
                    SELECT active_secs, attempts, review_rounds
                    FROM goals
                    WHERE org_id = $1 AND id = $2
                    "#,
                )
                .bind(org_id.as_str())
                .bind(goal_id.as_str())
                .fetch_optional(self.repos.pool())
                .await
                .map_err(|err| map_db_error(DbError::from(err)))?
                .ok_or(WorkerError::NotFound)?;

                return Ok(GoalUsage {
                    active_secs: row
                        .try_get("active_secs")
                        .map_err(|err| map_db_error(DbError::from(err)))?,
                    attempts: row
                        .try_get("attempts")
                        .map_err(|err| map_db_error(DbError::from(err)))?,
                    review_rounds: row
                        .try_get("review_rounds")
                        .map_err(|err| map_db_error(DbError::from(err)))?,
                });
            }
        }

        let tx_result: Result<(GoalUsage, bool), WorkerError> = async {
            let mut tx = self
                .repos
                .pool()
                .begin()
                .await
                .map_err(|err| map_db_error(DbError::from(err)))?;

            // Lock and update `goals` BEFORE `execution_runs` to match the global
            // `goals -> tickets -> execution_runs` lock hierarchy in `WorkRepository`
            // (`set_goal_stop` / `set_ticket_stop`) and prevent AB-BA deadlocks (`40P01`).
            let row = sqlx::query(
                r#"
                UPDATE goals
                SET
                    active_secs = active_secs + $3,
                    updated_at = NOW()
                WHERE org_id = $1 AND id = $2
                RETURNING active_secs, attempts, review_rounds
                "#,
            )
            .bind(org_id.as_str())
            .bind(goal_id.as_str())
            .bind(entry.elapsed_secs_delta)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|err| map_db_error(map_write_error(err)))?
            .ok_or(WorkerError::NotFound)?;

            let usage = GoalUsage {
                active_secs: row
                    .try_get("active_secs")
                    .map_err(|err| map_db_error(DbError::from(err)))?,
                attempts: row
                    .try_get("attempts")
                    .map_err(|err| map_db_error(DbError::from(err)))?,
                review_rounds: row
                    .try_get("review_rounds")
                    .map_err(|err| map_db_error(DbError::from(err)))?,
            };

            let mut execution_still_active = false;
            if let Some(ref execution_id) = entry.execution_id {
                let outcome_row = sqlx::query(
                    r#"
                    UPDATE execution_runs
                    SET updated_at = $3
                    WHERE org_id = $1 AND id = $2
                    RETURNING outcome
                    "#,
                )
                .bind(org_id.as_str())
                .bind(execution_id.as_str())
                .bind(entry.recorded_at)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|err| map_db_error(map_write_error(err)))?;
                if let Some(row) = outcome_row {
                    let outcome: String = row
                        .try_get("outcome")
                        .map_err(|err| map_db_error(DbError::from(err)))?;
                    execution_still_active =
                        matches!(outcome.as_str(), "running" | "cancelling" | "unknown_hold");
                }
            }

            tx.commit()
                .await
                .map_err(|err| map_db_error(DbError::from(err)))?;
            Ok((usage, execution_still_active))
        }
        .await;

        let (usage, execution_still_active) = match tx_result {
            Ok(result) => result,
            Err(err) => {
                if let Some(ref idempotency_key) = entry.idempotency_key {
                    self.reported_elapsed
                        .write()
                        .await
                        .rollback_idempotency_key(
                            org_id,
                            entry.execution_id.as_ref(),
                            &entry.ticket_id,
                            idempotency_key,
                        );
                }
                return Err(err);
            }
        };

        let prune_candidates = if let Some(ref execution_id) = entry.execution_id {
            let mut guard = self.reported_elapsed.write().await;
            if !execution_still_active {
                guard.remove(org_id, execution_id);
                None
            } else if entry.elapsed_secs_delta > 0 || entry.idempotency_key.is_some() {
                guard.record_delta(
                    org_id.clone(),
                    execution_id.clone(),
                    entry.elapsed_secs_delta,
                    REPORTED_ELAPSED_PRUNE_THRESHOLD,
                )
            } else {
                None
            }
        } else {
            None
        };

        if let Some(candidates) = prune_candidates
            && let Err(err) = self.prune_completed_reported_elapsed_keys(candidates).await
        {
            tracing::warn!(
                error = ?err,
                "failed to sweep completed executions from reported_elapsed cache"
            );
        }

        tracing::info!(
            org_id = %org_id,
            ticket_id = %entry.ticket_id,
            execution_id = ?entry.execution_id,
            agent_id = %entry.agent_id,
            elapsed_secs_delta = entry.elapsed_secs_delta,
            percent_complete = ?entry.percent_complete,
            note_len = entry.note.len(),
            "worker progress heartbeat recorded"
        );

        Ok(usage)
    }

    async fn create_decision_card_and_question(
        &self,
        card: &DecisionCard,
        question: &PendingQuestionRecord,
    ) -> Result<(), WorkerError> {
        let payload = serde_json::to_value(card.kind()).map_err(|_| WorkerError::Internal)?;
        let resolution = card
            .resolution()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|_| WorkerError::Internal)?;
        let resolved_at: Option<DateTime<Utc>> = resolution.as_ref().map(|_| Utc::now());

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|err| map_db_error(DbError::from(err)))?;

        sqlx::query(
            r#"
            INSERT INTO decision_cards (
                id,
                org_id,
                project_id,
                goal_id,
                ticket_id,
                requested_by,
                title,
                card_kind,
                payload,
                resolution,
                resolved_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            "#,
        )
        .bind(card.id().as_str())
        .bind(card.org_id().as_str())
        .bind(card.project_id().as_str())
        .bind(card.goal_id().map(GoalId::as_str))
        .bind(card.ticket_id().map(TicketId::as_str))
        .bind(card.requested_by().map(AgentId::as_str))
        .bind(card.title())
        .bind(decision_card_kind_str(card.kind()))
        .bind(sqlx::types::Json(payload))
        .bind(resolution.map(sqlx::types::Json))
        .bind(resolved_at)
        .execute(&mut *tx)
        .await
        .map_err(|err| map_db_error(map_write_error(err)))?;

        sqlx::query(
            r#"
            INSERT INTO pending_questions (
                id,
                org_id,
                project_id,
                goal_id,
                ticket_id,
                execution_id,
                decision_card_id,
                asked_by,
                question,
                options,
                status,
                answer,
                answered_by,
                answered_at,
                created_at,
                updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
            "#,
        )
        .bind(&question.id)
        .bind(question.org_id.as_str())
        .bind(question.project_id.as_str())
        .bind(question.goal_id.as_ref().map(GoalId::as_str))
        .bind(question.ticket_id.as_ref().map(TicketId::as_str))
        .bind(question.execution_id.as_ref().map(ExecutionId::as_str))
        .bind(question.decision_card_id.as_ref().map(|id| id.as_str()))
        .bind(question.asked_by.as_ref().map(AgentId::as_str))
        .bind(&question.question)
        .bind(&question.options)
        .bind(question.status.as_str())
        .bind(question.answer.as_deref())
        .bind(question.answered_by.as_deref())
        .bind(question.answered_at)
        .bind(question.created_at)
        .bind(question.updated_at)
        .execute(&mut *tx)
        .await
        .map_err(|err| map_db_error(map_write_error(err)))?;

        tx.commit()
            .await
            .map_err(|err| map_db_error(DbError::from(err)))?;
        Ok(())
    }

    async fn create_child_ticket(
        &self,
        ticket: &TicketRecord,
        parent_subtask_scope_to_materialize: Option<&SubtaskScope>,
        child_subtask_scope: Option<&SubtaskScope>,
    ) -> Result<(), WorkerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|err| map_db_error(DbError::from(err)))?;

        // Lock policy hierarchy strictly top-down (`project_policies` -> `goal_scopes` -> parent
        // `subtask_scopes`) and reload authoritative scopes so concurrent narrowing cannot race
        // with parent materialization or child scope creation.
        let authoritative_goal_scope =
            if parent_subtask_scope_to_materialize.is_some() || child_subtask_scope.is_some() {
                let proj_exists = sqlx::query(
                    r#"
                SELECT project_id
                FROM project_policies
                WHERE org_id = $1 AND project_id = $2
                FOR SHARE
                "#,
                )
                .bind(ticket.org_id.as_str())
                .bind(ticket.project_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|err| map_db_error(DbError::from(err)))?;
                if proj_exists.is_none() {
                    return Err(WorkerError::ScopeViolation(
                        "project policy does not exist for child ticket",
                    ));
                }

                let goal_scope = lock_and_load_goal_policy_scope(
                    &mut tx,
                    &ticket.org_id,
                    &ticket.project_id,
                    &ticket.goal_id,
                )
                .await?;

                if let Some(parent_scope) = parent_subtask_scope_to_materialize {
                    parent_scope
                        .scope()
                        .validate_narrowing(&goal_scope)
                        .map_err(|_| {
                            WorkerError::ScopeViolation(
                                "parent subtask scope widens beyond authoritative goal scope",
                            )
                        })?;
                }
                if let Some(child_scope) = child_subtask_scope {
                    child_scope
                        .scope()
                        .validate_narrowing(&goal_scope)
                        .map_err(|_| {
                            WorkerError::ScopeViolation(
                                "child ticket scope widens beyond authoritative goal scope",
                            )
                        })?;
                }
                Some(goal_scope)
            } else {
                None
            };

        // Insert child ticket inside the same transaction as its scope rows.
        sqlx::query(
            r#"
            INSERT INTO tickets (
                id,
                org_id,
                project_id,
                goal_id,
                parent_ticket_id,
                assigned_agent_id,
                linear_issue_id,
                title,
                description,
                kind,
                stage,
                blocker_reason,
                blocker_owner,
                blocker_next_action,
                blocker_prior_stage,
                created_at,
                updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NULL, NULL, NULL, NULL, $12, $13)
            "#,
        )
        .bind(ticket.id.as_str())
        .bind(ticket.org_id.as_str())
        .bind(ticket.project_id.as_str())
        .bind(ticket.goal_id.as_str())
        .bind(ticket.parent_ticket_id.as_ref().map(TicketId::as_str))
        .bind(ticket.assigned_agent_id.as_ref().map(AgentId::as_str))
        .bind(ticket.linear_issue_id.as_deref())
        .bind(&ticket.title)
        .bind(&ticket.description)
        .bind(ticket_kind_to_str(ticket.workflow.kind()))
        .bind(ticket.workflow.stage().as_str())
        .bind(ticket.created_at)
        .bind(ticket.updated_at)
        .execute(&mut *tx)
        .await
        .map_err(|err| map_db_error(map_write_error(err)))?;

        // Materialize parent top-level `subtask_scopes` row with `ON CONFLICT DO NOTHING` so a
        // concurrently inserted narrower parent scope is NEVER overwritten.
        if let Some(parent_scope) = parent_subtask_scope_to_materialize {
            let parent_ancestors: Vec<String> = parent_scope
                .ancestor_ticket_ids()
                .iter()
                .map(|id| id.as_str().to_string())
                .collect();
            let parent_repos = encode_repos(parent_scope.scope());
            let parent_actions = encode_actions(parent_scope.scope());

            let inserted = sqlx::query(
                r#"
                INSERT INTO subtask_scopes (
                    ticket_id,
                    org_id,
                    project_id,
                    goal_id,
                    parent_ticket_id,
                    ancestor_ticket_ids,
                    allowed_repositories,
                    allowed_actions
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (ticket_id) DO NOTHING
                RETURNING ticket_id
                "#,
            )
            .bind(parent_scope.ticket_id().as_str())
            .bind(parent_scope.org_id().as_str())
            .bind(parent_scope.project_id().as_str())
            .bind(parent_scope.goal_id().as_str())
            .bind(parent_scope.parent_ticket_id().map(TicketId::as_str))
            .bind(&parent_ancestors)
            .bind(&parent_repos)
            .bind(&parent_actions)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|err| map_db_error(map_write_error(err)))?;

            if inserted.is_some() {
                insert_subtask_scope_environments(
                    &mut tx,
                    parent_scope.ticket_id(),
                    parent_scope.scope(),
                )
                .await?;
            }
        }

        if let Some(child_scope) = child_subtask_scope {
            let parent_id = child_scope
                .parent_ticket_id()
                .ok_or(WorkerError::Internal)?;
            let authoritative_parent_scope =
                lock_and_load_subtask_policy_scope(&mut tx, &ticket.org_id, parent_id).await?;
            if let Some(ref goal_scope) = authoritative_goal_scope {
                authoritative_parent_scope
                    .validate_narrowing(goal_scope)
                    .map_err(|_| {
                        WorkerError::ScopeViolation(
                            "authoritative parent subtask scope widens beyond goal scope",
                        )
                    })?;
            }
            child_scope
                .scope()
                .validate_narrowing(&authoritative_parent_scope)
                .map_err(|_| {
                    WorkerError::ScopeViolation(
                        "child ticket scope widens beyond authoritative parent subtask scope",
                    )
                })?;

            let child_ancestors: Vec<String> = child_scope
                .ancestor_ticket_ids()
                .iter()
                .map(|id| id.as_str().to_string())
                .collect();
            let child_repos = encode_repos(child_scope.scope());
            let child_actions = encode_actions(child_scope.scope());

            sqlx::query(
                r#"
                INSERT INTO subtask_scopes (
                    ticket_id,
                    org_id,
                    project_id,
                    goal_id,
                    parent_ticket_id,
                    ancestor_ticket_ids,
                    allowed_repositories,
                    allowed_actions
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                "#,
            )
            .bind(child_scope.ticket_id().as_str())
            .bind(child_scope.org_id().as_str())
            .bind(child_scope.project_id().as_str())
            .bind(child_scope.goal_id().as_str())
            .bind(child_scope.parent_ticket_id().map(TicketId::as_str))
            .bind(&child_ancestors)
            .bind(&child_repos)
            .bind(&child_actions)
            .execute(&mut *tx)
            .await
            .map_err(|err| map_db_error(map_write_error(err)))?;

            insert_subtask_scope_environments(
                &mut tx,
                child_scope.ticket_id(),
                child_scope.scope(),
            )
            .await?;
        }

        tx.commit()
            .await
            .map_err(|err| map_db_error(DbError::from(err)))?;
        Ok(())
    }

    async fn create_artifact_reference(
        &self,
        artifact: &ArtifactReference,
    ) -> Result<(), WorkerError> {
        self.repos
            .artifacts()
            .create(artifact)
            .await
            .map_err(map_db_error)
    }

    async fn get_review_gate(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
    ) -> Result<Option<StoredReviewGate>, WorkerError> {
        let owner_row = sqlx::query(
            r#"
            SELECT org_id, ticket_id
            FROM review_gates
            WHERE repository = $1 AND pr_number = $2
            "#,
        )
        .bind(pr.repository().as_str())
        .bind(pr.number())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|err| map_db_error(DbError::from(err)))?;

        let Some(owner_row) = owner_row else {
            return Ok(None);
        };

        let stored_org = OrgId::new(
            owner_row
                .try_get::<String, _>("org_id")
                .map_err(|err| map_db_error(DbError::from(err)))?,
        )
        .map_err(|_| WorkerError::Internal)?;
        if &stored_org != org_id {
            return Err(WorkerError::Conflict(
                "pull request review gate is unavailable or bound to a different ticket",
            ));
        }
        let ticket_id = owner_row
            .try_get::<Option<String>, _>("ticket_id")
            .map_err(|err| map_db_error(DbError::from(err)))?
            .map(TicketId::new)
            .transpose()
            .map_err(|_| WorkerError::Internal)?;

        let Some(gate) = self
            .repos
            .review_gates()
            .get_gate(org_id, pr)
            .await
            .map_err(map_db_error)?
        else {
            return Ok(None);
        };

        Ok(Some(StoredReviewGate { gate, ticket_id }))
    }

    async fn create_review_gate(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        gate: &ReviewGate,
    ) -> Result<(), WorkerError> {
        self.repos
            .review_gates()
            .create_gate(org_id, Some(ticket_id), gate)
            .await
            .map_err(map_db_error)
    }

    async fn advance_review_gate_head(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        pr: &PullRequestRef,
        new_head_sha: GitCommitSha,
    ) -> Result<(ReviewGate, bool), WorkerError> {
        // Lock the gate row `FOR UPDATE` and verify `ticket_id` ownership atomically before
        // advancing `head_sha` / `head_generation`.
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|err| map_db_error(DbError::from(err)))?;

        let row = sqlx::query(
            r#"
            SELECT
                org_id,
                ticket_id,
                repository,
                pr_number,
                author,
                head_sha,
                head_generation,
                head_history,
                required_approvals,
                block_on_request_changes
            FROM review_gates
            WHERE repository = $1 AND pr_number = $2
            FOR UPDATE
            "#,
        )
        .bind(pr.repository().as_str())
        .bind(pr.number())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| map_db_error(DbError::from(err)))?
        .ok_or(WorkerError::NotFound)?;

        let stored_org: String = row
            .try_get("org_id")
            .map_err(|err| map_db_error(DbError::from(err)))?;
        if stored_org != org_id.as_str() {
            return Err(WorkerError::Conflict(
                "pull request review gate is unavailable or bound to a different ticket",
            ));
        }
        let stored_ticket: Option<String> = row
            .try_get("ticket_id")
            .map_err(|err| map_db_error(DbError::from(err)))?;
        if stored_ticket.as_deref() != Some(ticket_id.as_str()) {
            return Err(WorkerError::Conflict(
                "pull request review gate is unbound or bound to a different ticket",
            ));
        }

        let mut gate = hydrate_review_gate_in_tx(&mut tx, &row, pr)
            .await
            .map_err(map_db_error)?;
        let changed = gate
            .advance_head(new_head_sha)
            .map_err(|_| WorkerError::Conflict("failed to advance pull request head"))?;

        if changed {
            let head_history: Vec<String> = gate
                .head_history()
                .iter()
                .map(|sha| sha.as_str().to_string())
                .collect();
            sqlx::query(
                r#"
                UPDATE review_gates
                SET
                    head_sha = $4,
                    head_generation = $5,
                    head_history = $6,
                    updated_at = NOW()
                WHERE org_id = $1 AND repository = $2 AND pr_number = $3
                "#,
            )
            .bind(org_id.as_str())
            .bind(pr.repository().as_str())
            .bind(pr.number())
            .bind(gate.head_sha().as_str())
            .bind(gate.head_generation())
            .bind(&head_history)
            .execute(&mut *tx)
            .await
            .map_err(|err| map_db_error(map_write_error(err)))?;
        }

        tx.commit()
            .await
            .map_err(|err| map_db_error(DbError::from(err)))?;
        Ok((gate, changed))
    }
}

fn decision_card_kind_str(kind: &DecisionCardKind) -> &'static str {
    match kind {
        DecisionCardKind::ClarificationQuestion { .. } => "clarification_question",
        DecisionCardKind::PlanActionApproval { .. } => "plan_action_approval",
        DecisionCardKind::InfraExactPlanApproval { .. } => "infra_exact_plan_approval",
        DecisionCardKind::EscalationHoldResolution { .. } => "escalation_hold_resolution",
    }
}

fn encode_repos(scope: &PolicyScope) -> Vec<String> {
    scope
        .repositories()
        .iter()
        .map(|r| r.as_str().to_string())
        .collect()
}

fn encode_actions(scope: &PolicyScope) -> Vec<String> {
    scope
        .actions()
        .iter()
        .map(|a| action_type_to_str(*a).to_string())
        .collect()
}

async fn insert_subtask_scope_environments(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    ticket_id: &TicketId,
    scope: &PolicyScope,
) -> Result<(), WorkerError> {
    for env in scope.environments() {
        sqlx::query(
            r#"
            INSERT INTO subtask_scope_environments (
                ticket_id,
                environment_name,
                environment_tier
            )
            VALUES ($1, $2, $3)
            ON CONFLICT (ticket_id, environment_name) DO NOTHING
            "#,
        )
        .bind(ticket_id.as_str())
        .bind(env.name())
        .bind(env.tier().as_str())
        .execute(&mut **tx)
        .await
        .map_err(|err| map_db_error(map_write_error(err)))?;
    }
    Ok(())
}

async fn lock_and_load_goal_policy_scope(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    project_id: &ProjectId,
    goal_id: &GoalId,
) -> Result<PolicyScope, WorkerError> {
    let row = sqlx::query(
        r#"
        SELECT allowed_repositories, allowed_actions
        FROM goal_scopes
        WHERE org_id = $1 AND project_id = $2 AND goal_id = $3
        FOR SHARE
        "#,
    )
    .bind(org_id.as_str())
    .bind(project_id.as_str())
    .bind(goal_id.as_str())
    .fetch_optional(&mut **tx)
    .await
    .map_err(|err| map_db_error(DbError::from(err)))?
    .ok_or(WorkerError::ScopeViolation(
        "goal scope does not exist for child ticket",
    ))?;

    let env_rows = sqlx::query(
        r#"
        SELECT environment_name, environment_tier
        FROM goal_scope_environments
        WHERE goal_id = $1
        ORDER BY environment_name ASC
        "#,
    )
    .bind(goal_id.as_str())
    .fetch_all(&mut **tx)
    .await
    .map_err(|err| map_db_error(DbError::from(err)))?;

    decode_policy_scope(&row, &env_rows)
}

async fn lock_and_load_subtask_policy_scope(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    ticket_id: &TicketId,
) -> Result<PolicyScope, WorkerError> {
    let row = sqlx::query(
        r#"
        SELECT allowed_repositories, allowed_actions
        FROM subtask_scopes
        WHERE org_id = $1 AND ticket_id = $2
        FOR SHARE
        "#,
    )
    .bind(org_id.as_str())
    .bind(ticket_id.as_str())
    .fetch_optional(&mut **tx)
    .await
    .map_err(|err| map_db_error(DbError::from(err)))?
    .ok_or(WorkerError::ScopeViolation(
        "authoritative parent subtask scope not found",
    ))?;

    let env_rows = sqlx::query(
        r#"
        SELECT environment_name, environment_tier
        FROM subtask_scope_environments
        WHERE ticket_id = $1
        ORDER BY environment_name ASC
        "#,
    )
    .bind(ticket_id.as_str())
    .fetch_all(&mut **tx)
    .await
    .map_err(|err| map_db_error(DbError::from(err)))?;

    decode_policy_scope(&row, &env_rows)
}

fn decode_policy_scope(
    row: &sqlx::postgres::PgRow,
    env_rows: &[sqlx::postgres::PgRow],
) -> Result<PolicyScope, WorkerError> {
    let raw_repos: Vec<String> = row
        .try_get("allowed_repositories")
        .map_err(|err| map_db_error(DbError::from(err)))?;
    let raw_actions: Vec<String> = row
        .try_get("allowed_actions")
        .map_err(|err| map_db_error(DbError::from(err)))?;

    let mut repos = BTreeSet::new();
    for r in raw_repos {
        repos.insert(RepoIdentifier::parse(r).map_err(|_| WorkerError::Internal)?);
    }
    let mut envs = BTreeSet::new();
    for env_row in env_rows {
        let name: String = env_row
            .try_get("environment_name")
            .map_err(|err| map_db_error(DbError::from(err)))?;
        let tier_raw: String = env_row
            .try_get("environment_tier")
            .map_err(|err| map_db_error(DbError::from(err)))?;
        let tier = environment_tier_from_str(&tier_raw).map_err(map_db_error)?;
        envs.insert(TargetEnvironment::new(name, tier).map_err(|_| WorkerError::Internal)?);
    }
    let mut actions = BTreeSet::new();
    for a in raw_actions {
        actions.insert(action_type_from_str(&a).map_err(map_db_error)?);
    }

    PolicyScope::new(repos, envs, actions).map_err(|_| WorkerError::Internal)
}

fn map_active_execution_row(row: &sqlx::postgres::PgRow) -> Result<ExecutionRecord, DbError> {
    let ancestor_strings: Vec<String> = row.try_get("ancestor_ticket_ids")?;
    let mut ancestors = Vec::with_capacity(ancestor_strings.len());
    for raw in ancestor_strings {
        ancestors.push(TicketId::new(raw)?);
    }
    let stop_requested = row
        .try_get::<Option<String>, _>("stop_requested")?
        .map(|s| stop_scope_from_str(&s))
        .transpose()?;

    Ok(ExecutionRecord::from_persisted(
        ExecutionId::new(row.try_get::<String, _>("id")?)?,
        OrgId::new(row.try_get::<String, _>("org_id")?)?,
        GoalId::new(row.try_get::<String, _>("goal_id")?)?,
        TicketId::new(row.try_get::<String, _>("ticket_id")?)?,
        ancestors,
        AgentId::new(row.try_get::<String, _>("agent_id")?)?,
        row.try_get::<Option<String>, _>("host_id")?
            .map(HostId::new)
            .transpose()?,
        execution_outcome_from_str(&row.try_get::<String, _>("outcome")?)?,
        stop_requested,
        row.try_get("hold_reason")?,
        row.try_get("reconciliation_note")?,
    )?)
}

async fn hydrate_review_gate_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    row: &sqlx::postgres::PgRow,
    pr: &PullRequestRef,
) -> Result<ReviewGate, DbError> {
    let author: String = row.try_get("author")?;
    let head_sha = GitCommitSha::parse(row.try_get::<String, _>("head_sha")?)?;
    let head_generation: i64 = row.try_get("head_generation")?;
    let head_history_raw: Vec<String> = row.try_get("head_history")?;
    let policy = ReviewPolicy::new(
        row.try_get("required_approvals")?,
        row.try_get("block_on_request_changes")?,
    )?;

    if head_history_raw.is_empty() {
        return Err(dispatch_core::ReviewGateError::InvalidHeadHistory.into());
    }
    let mut head_history = Vec::with_capacity(head_history_raw.len());
    for sha in head_history_raw {
        head_history.push(GitCommitSha::parse(sha)?);
    }

    let mut gate = ReviewGate::new(pr.clone(), author, head_history[0].clone(), policy)?;
    for sha in &head_history[1..] {
        let changed = gate.advance_head(sha.clone())?;
        if !changed {
            return Err(dispatch_core::ReviewGateError::InvalidHeadHistory.into());
        }
    }
    if gate.head_generation() != head_generation || gate.head_sha() != &head_sha {
        return Err(dispatch_core::ReviewGateError::InvalidHeadHistory.into());
    }

    let review_rows = sqlx::query(
        r#"
        SELECT id, reviewer, commit_sha, verdict, submitted_seq, head_generation, summary, dismissed
        FROM review_records
        WHERE repository = $1 AND pr_number = $2
        ORDER BY head_generation ASC, submitted_seq ASC, id ASC
        "#,
    )
    .bind(pr.repository().as_str())
    .bind(pr.number())
    .fetch_all(&mut **tx)
    .await?;

    for r_row in review_rows {
        let review_id = ReviewId::new(r_row.try_get::<String, _>("id")?)?;
        let review = ReviewRecord::new(
            review_id.clone(),
            pr.clone(),
            r_row.try_get::<String, _>("reviewer")?,
            GitCommitSha::parse(r_row.try_get::<String, _>("commit_sha")?)?,
            review_verdict_from_str(&r_row.try_get::<String, _>("verdict")?)?,
            r_row.try_get("submitted_seq")?,
            r_row.try_get::<String, _>("summary")?,
        )?;
        let recorded_gen: i64 = r_row.try_get("head_generation")?;
        let dismissed: bool = r_row.try_get("dismissed")?;
        gate.record_review_at_generation(review, recorded_gen)?;
        if dismissed {
            gate.dismiss_review(&review_id)?;
        }
    }

    Ok(gate)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reported_elapsed_cache_prunes_completed_without_evicting_active_or_concurrent_entries() {
        let mut cache = ReportedElapsedCache {
            entries: HashMap::new(),
            ticket_idempotency_keys: BoundedKeyRing::default(),
            next_prune_at: 2,
        };
        let org_a = OrgId::new("org_a").expect("valid org id");
        let org_b = OrgId::new("org_b").expect("valid org id");
        let ticket_a = TicketId::new("tkt_a").expect("valid ticket id");
        let live_hard_ceiling = ExecutionId::new("exe_live_ceiling").expect("valid exec id");
        let completed = ExecutionId::new("exe_completed").expect("valid exec id");
        let concurrent_new = ExecutionId::new("exe_concurrent_new").expect("valid exec id");

        assert!(cache.reserve_idempotency_key(&org_a, Some(&live_hard_ceiling), &ticket_a, "hb-1"));
        assert!(!cache.reserve_idempotency_key(
            &org_a,
            Some(&live_hard_ceiling),
            &ticket_a,
            "hb-1"
        ));
        assert!(cache.reserve_idempotency_key(&org_a, Some(&live_hard_ceiling), &ticket_a, "hb-2"));
        cache.rollback_idempotency_key(&org_a, Some(&live_hard_ceiling), &ticket_a, "hb-2");
        assert!(cache.reserve_idempotency_key(&org_a, Some(&live_hard_ceiling), &ticket_a, "hb-2"));

        assert!(
            cache
                .record_delta(org_a.clone(), live_hard_ceiling.clone(), 7_500, 2)
                .is_none()
        );
        let candidates = cache
            .record_delta(org_b.clone(), completed.clone(), 120, 2)
            .expect("reaching next_prune_at triggers candidate snapshot");
        assert_eq!(candidates.len(), 2);

        // Simulate a concurrent heartbeat inserting a brand-new active run while the DB sweep runs.
        assert!(
            cache
                .record_delta(org_a.clone(), concurrent_new.clone(), 30, 2)
                .is_none()
        );

        let checked: HashSet<_> = candidates.into_iter().collect();
        let active: HashSet<_> = HashSet::from([(org_a.clone(), live_hard_ceiling.clone())]);

        let removed = cache.prune_inactive(&checked, &active, 2);
        assert_eq!(removed, 1);
        // Live run (even though untouched since hitting hard ceiling) is preserved along with its keys.
        assert_eq!(cache.get(&org_a, &live_hard_ceiling), 7_500);
        assert!(!cache.reserve_idempotency_key(
            &org_a,
            Some(&live_hard_ceiling),
            &ticket_a,
            "hb-1"
        ));
        // Completed run from another org is reclaimed.
        assert_eq!(cache.get(&org_b, &completed), 0);
        // Concurrently inserted run not in the checked snapshot is preserved.
        assert_eq!(cache.get(&org_a, &concurrent_new), 30);

        cache.remove(&org_a, &concurrent_new);
        assert_eq!(cache.get(&org_a, &concurrent_new), 0);
    }
}
