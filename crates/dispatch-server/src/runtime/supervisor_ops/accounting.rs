//! Active-time project usage accounting, budget checks, and dirty session persistence.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use dispatch_core::{ExecutionId, ProjectLimitExceeded, ProjectUsage};

use super::super::store::RuntimeStoreError;
use super::super::supervisor::{ExecutionSupervisor, PendingUsageDelta, SupervisorError};

impl ExecutionSupervisor {
    /// Retries any previously failed active-time [`ProjectUsage`] deltas queued during terminal
    /// transitions or cancellations **first**, keeping all in-flight deltas visible in
    /// `SupervisorState::in_flight_usage_deltas` until committed or re-queued so concurrent
    /// checkpoint budget checks and rehydration never fail open. Advances `durable_accounted_at`
    /// only once each delta commits, and then flushes any dirty runtime session watermarks.
    pub async fn flush_pending_usage_deltas(&self) -> usize {
        let flushed = {
            let _flush_guard = self.pending_usage_flush_lock.lock().await;
            let has_items = {
                let mut state = self.state.lock().await;
                let queued = std::mem::take(&mut state.pending_usage_deltas);
                state.in_flight_usage_deltas.extend(queued);
                !state.in_flight_usage_deltas.is_empty()
            };
            let mut flushed = 0usize;
            if has_items {
                // Enforce strict per-execution FIFO ordering: once an execution's earlier delta
                // fails in this pass, keep all subsequent deltas for that execution in
                // `in_flight_usage_deltas` until atomically restored to `pending_usage_deltas`.
                let mut failed_executions: HashSet<ExecutionId> = HashSet::new();
                let mut cursor = 0usize;
                loop {
                    let item = {
                        let state = self.state.lock().await;
                        state.in_flight_usage_deltas.get(cursor).cloned()
                    };
                    let Some(item) = item else {
                        break;
                    };
                    if failed_executions.contains(&item.execution_id) {
                        cursor += 1;
                        continue;
                    }
                    match self
                        .store
                        .record_project_usage_delta(&item.org_id, &item.project_id, item.delta)
                        .await
                    {
                        Ok(_) => {
                            flushed += 1;
                            let mut state = self.state.lock().await;
                            state.in_flight_usage_deltas.remove(cursor);
                            if let Some(session) = state.sessions.get_mut(&item.execution_id) {
                                session.pending_delta_count =
                                    session.pending_delta_count.saturating_sub(1);
                                if item.accounted_through > session.durable_accounted_at {
                                    session.durable_accounted_at = item.accounted_through;
                                }
                                if item.accounted_through > session.last_accounted_at {
                                    session.last_accounted_at = item.accounted_through;
                                }
                                session.session_save_dirty = true;
                            }
                        }
                        Err(err) => {
                            tracing::warn!(
                                execution_id = %item.execution_id,
                                org_id = %item.org_id,
                                project_id = %item.project_id,
                                active_secs = item.delta.active_secs,
                                error = %err,
                                "retrying pending project usage delta failed; retaining in retry queue"
                            );
                            failed_executions.insert(item.execution_id.clone());
                            cursor += 1;
                        }
                    }
                }
                let mut state = self.state.lock().await;
                if !state.in_flight_usage_deltas.is_empty() {
                    let mut remaining = std::mem::take(&mut state.in_flight_usage_deltas);
                    remaining.append(&mut state.pending_usage_deltas);
                    state.pending_usage_deltas = remaining;
                }
            }
            flushed
        };

        // Flush dirty session watermarks ONLY AFTER retrying queued usage deltas so
        // `runtime_sessions.last_accounted_at` never advances past durably committed usage.
        self.flush_dirty_runtime_sessions().await;
        flushed
    }

    pub(in crate::runtime) fn evaluate_active_project_budget(
        &self,
        usage: ProjectUsage,
    ) -> Result<Vec<ProjectLimitExceeded>, dispatch_core::GuardrailError> {
        if usage.active_secs < 0 || usage.attempts < 0 || usage.review_rounds < 0 {
            return Err(dispatch_core::GuardrailError::NegativeMeasurement);
        }
        let mut reasons = Vec::new();
        if usage.active_secs >= self.config.project_guardrails.max_active_secs() {
            reasons.push(ProjectLimitExceeded::MaxActiveSecs);
        }
        if usage.attempts > self.config.project_guardrails.max_attempts() {
            reasons.push(ProjectLimitExceeded::MaxAttempts);
        }
        if usage.review_rounds >= self.config.project_guardrails.max_review_rounds() {
            reasons.push(ProjectLimitExceeded::MaxReviewRounds);
        }
        Ok(reasons)
    }

    /// Serializes `save_runtime_session` per execution using `session.save_lock` and always
    /// snapshots the latest `durable_accounted_at` watermark so concurrent saves can never
    /// regress persisted state or leave `session_save_dirty == false` when newer state exists.
    pub(in crate::runtime) async fn save_or_mark_session_dirty(&self, execution_id: &ExecutionId) {
        let save_lock = {
            let state = self.state.lock().await;
            state
                .sessions
                .get(execution_id)
                .map(|s| s.save_lock.clone())
        };
        let Some(save_lock) = save_lock else {
            return;
        };
        let _save_guard = save_lock.lock().await;

        let persisted = {
            let state = self.state.lock().await;
            let Some(session) = state.sessions.get(execution_id) else {
                return;
            };
            session.to_persisted()
        };

        match self.store.save_runtime_session(&persisted).await {
            Ok(()) => {
                let mut state = self.state.lock().await;
                if let Some(session) = state.sessions.get_mut(execution_id) {
                    session.session_save_dirty = session.durable_accounted_at
                        != persisted.last_accounted_at
                        || session.last_activity_at != persisted.last_activity_at
                        || session.next_checkpoint_secs != persisted.next_checkpoint_secs;
                }
            }
            Err(err) => {
                tracing::warn!(
                    execution_id = %execution_id,
                    error = %err,
                    "failed to persist updated runtime session watermark; marking dirty for retry"
                );
                let mut state = self.state.lock().await;
                if let Some(session) = state.sessions.get_mut(execution_id) {
                    session.session_save_dirty = true;
                }
            }
        }
    }

    async fn flush_dirty_runtime_sessions(&self) {
        let dirty_ids: Vec<ExecutionId> = {
            let state = self.state.lock().await;
            state
                .sessions
                .iter()
                .filter(|(_, s)| s.session_save_dirty)
                .map(|(id, _)| id.clone())
                .collect()
        };
        for exec_id in dirty_ids {
            self.save_or_mark_session_dirty(&exec_id).await;
        }
    }

    pub(super) async fn account_or_enqueue_active_time(
        &self,
        execution_id: &ExecutionId,
        now: DateTime<Utc>,
    ) {
        let accounting_lock = {
            let state = self.state.lock().await;
            state
                .sessions
                .get(execution_id)
                .map(|s| s.accounting_lock.clone())
        };
        let Some(accounting_lock) = accounting_lock else {
            return;
        };
        let _acct_guard = accounting_lock.lock().await;

        let snapshot = {
            let mut state = self.state.lock().await;
            let Some(session) = state.sessions.get_mut(execution_id) else {
                return;
            };
            let delta_secs = (now - session.last_accounted_at).num_seconds().max(0);
            if delta_secs == 0 {
                return;
            }
            if session.pending_delta_count > 0 {
                // Earlier slices for this execution are still uncommitted in `pending_usage_deltas`
                // (or in flight in `flush_pending_usage_deltas`): enqueue strictly in FIFO order
                // behind them without advancing `durable_accounted_at`!
                if now > session.last_accounted_at {
                    session.last_accounted_at = now;
                }
                session.pending_delta_count += 1;
                let org_id = session.org_id.clone();
                let project_id = session.project_id.clone();
                state.pending_usage_deltas.push(PendingUsageDelta {
                    execution_id: execution_id.clone(),
                    org_id,
                    project_id,
                    delta: ProjectUsage {
                        active_secs: delta_secs,
                        attempts: 0,
                        review_rounds: 0,
                    },
                    accounted_through: now,
                });
                return;
            }
            (
                session.org_id.clone(),
                session.project_id.clone(),
                delta_secs,
            )
        };
        let (org_id, project_id, delta_secs) = snapshot;
        let delta = ProjectUsage {
            active_secs: delta_secs,
            attempts: 0,
            review_rounds: 0,
        };
        match self
            .store
            .record_project_usage_delta(&org_id, &project_id, delta)
            .await
        {
            Ok(_) => {
                let should_save = {
                    let mut state = self.state.lock().await;
                    if let Some(session) = state.sessions.get_mut(execution_id) {
                        if now > session.last_accounted_at {
                            session.last_accounted_at = now;
                        }
                        if session.pending_delta_count == 0 && now > session.durable_accounted_at {
                            session.durable_accounted_at = now;
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                };
                if should_save {
                    self.save_or_mark_session_dirty(execution_id).await;
                }
            }
            Err(err) => {
                tracing::warn!(
                    execution_id = %execution_id,
                    org_id = %org_id,
                    project_id = %project_id,
                    active_secs = delta_secs,
                    error = %err,
                    "failed to persist active-time usage delta; queuing for retry"
                );
                let mut state = self.state.lock().await;
                // Advance ONLY in-memory `last_accounted_at` and increment `pending_delta_count`;
                // leave `durable_accounted_at` untouched so `runtime_sessions` never persists
                // past durably committed usage!
                if let Some(session) = state.sessions.get_mut(execution_id) {
                    if now > session.last_accounted_at {
                        session.last_accounted_at = now;
                    }
                    session.pending_delta_count += 1;
                }
                state.pending_usage_deltas.push(PendingUsageDelta {
                    execution_id: execution_id.clone(),
                    org_id,
                    project_id,
                    delta,
                    accounted_through: now,
                });
            }
        }
    }

    pub(super) async fn account_unrecorded_active_time_returning_usage(
        &self,
        execution_id: &ExecutionId,
        now: DateTime<Utc>,
    ) -> Result<ProjectUsage, SupervisorError> {
        // Opportunistically drain any earlier queued deltas first so `pending_delta_count` drops
        // to zero before recording the current checkpoint interval.
        let has_pending = {
            let state = self.state.lock().await;
            state
                .sessions
                .get(execution_id)
                .is_some_and(|s| s.pending_delta_count > 0)
        };
        if has_pending {
            let _ = self.flush_pending_usage_deltas().await;
        }

        let accounting_lock = {
            let state = self.state.lock().await;
            state
                .sessions
                .get(execution_id)
                .map(|s| s.accounting_lock.clone())
        };
        let Some(accounting_lock) = accounting_lock else {
            return Ok(ProjectUsage::default());
        };
        let _acct_guard = accounting_lock.lock().await;

        // Serialize the DB usage read/update + uncommitted-delta summation against concurrent
        // `flush_pending_usage_deltas` runs (preserving the strict acyclic lock order
        // `tick_lock -> accounting_lock -> pending_usage_flush_lock -> state`) so an in-flight
        // delta that just committed to DB is never double-counted in checkpoint guardrail checks.
        let (updated, should_save) = {
            let _flush_guard = self.pending_usage_flush_lock.lock().await;

            let snapshot = {
                let state = self.state.lock().await;
                let Some(session) = state.sessions.get(execution_id) else {
                    return Ok(ProjectUsage::default());
                };
                if session.pending_delta_count > 0 {
                    // Fail closed at soft checkpoint when earlier active-time usage deltas for this
                    // execution could not be flushed durably: do NOT evaluate project guardrails
                    // against undercounted totals, do NOT advance `next_checkpoint_secs`, and do
                    // NOT reset `last_activity_at`.
                    return Err(RuntimeStoreError::Conflict(format!(
                        "cannot evaluate soft checkpoint for execution `{execution_id}` while {} active-time usage delta(s) remain uncommitted",
                        session.pending_delta_count
                    ))
                    .into());
                }
                let delta = (now - session.last_accounted_at).num_seconds().max(0);
                (session.org_id.clone(), session.project_id.clone(), delta)
            };
            let (org_id, project_id, delta_secs) = snapshot;
            let mut updated = if delta_secs > 0 {
                self.store
                    .record_project_usage_delta(
                        &org_id,
                        &project_id,
                        ProjectUsage {
                            active_secs: delta_secs,
                            attempts: 0,
                            review_rounds: 0,
                        },
                    )
                    .await?
            } else {
                self.store.get_project_usage(&org_id, &project_id).await?
            };

            // Include any queued uncommitted deltas belonging to sibling executions under the same
            // `(org_id, project_id)` so project-wide budget evaluation at checkpoint never fails open.
            // Advance `durable_accounted_at` ONLY when `delta_secs > 0` committed AND no earlier
            // deltas remain pending for this execution so persisted watermarks never skip a gap or
            // lead `last_accounted_at`.
            let should_save = {
                let mut state = self.state.lock().await;
                for pending in state.all_uncommitted_deltas() {
                    if pending.org_id == org_id && pending.project_id == project_id {
                        updated.active_secs = updated
                            .active_secs
                            .saturating_add(pending.delta.active_secs);
                        updated.attempts = updated.attempts.saturating_add(pending.delta.attempts);
                        updated.review_rounds = updated
                            .review_rounds
                            .saturating_add(pending.delta.review_rounds);
                    }
                }
                if let Some(session) = state.sessions.get_mut(execution_id) {
                    if delta_secs > 0 && now > session.last_accounted_at {
                        session.last_accounted_at = now;
                    }
                    if delta_secs > 0
                        && session.pending_delta_count == 0
                        && now > session.durable_accounted_at
                    {
                        session.durable_accounted_at = now;
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            };
            (updated, should_save)
        };
        if should_save {
            self.save_or_mark_session_dirty(execution_id).await;
        }
        Ok(updated)
    }
}
