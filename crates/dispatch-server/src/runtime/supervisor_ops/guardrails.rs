//! Per-execution and sweep guardrail evaluation ticks for active supervised runs.

use dispatch_core::{
    ExecutionError, ExecutionGuardrailStatus, ExecutionId, ExecutionOutcome, StopScope,
};

use super::super::store::RuntimeStoreError;
use super::super::supervisor::{ExecutionSupervisor, SupervisorError, SupervisorEvent};
use super::super::types::CheckpointAck;

impl ExecutionSupervisor {
    /// Evaluates per-execution guardrails (`10m` stall, `45m` soft checkpoint / yield +
    /// auto-continue, `90m` hard ceiling) for a single active execution.
    pub async fn tick_execution(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<ExecutionGuardrailStatus, SupervisorError> {
        // Acquire per-execution tick serialization lock so concurrent ticks cannot race to
        // double-count active usage or double-bump checkpoint thresholds.
        let tick_lock = {
            let state = self.state.lock().await;
            let Some(record) = state.locks.execution(execution_id) else {
                return Err(ExecutionError::ExecutionNotFound(execution_id.clone()).into());
            };
            if record.outcome() != ExecutionOutcome::Running {
                return Ok(ExecutionGuardrailStatus::Healthy);
            }
            let Some(session) = state.sessions.get(execution_id) else {
                return Err(SupervisorError::SessionNotFound(execution_id.clone()));
            };
            session.tick_lock.clone()
        };
        let _tick_guard = tick_lock.lock().await;

        let now = self.clock.now_utc();
        let snapshot = {
            let state = self.state.lock().await;
            let Some(record) = state.locks.execution(execution_id) else {
                return Err(ExecutionError::ExecutionNotFound(execution_id.clone()).into());
            };
            if record.outcome() != ExecutionOutcome::Running {
                return Ok(ExecutionGuardrailStatus::Healthy);
            }
            let Some(session) = state.sessions.get(execution_id) else {
                return Err(SupervisorError::SessionNotFound(execution_id.clone()));
            };
            (
                session.handle.clone(),
                session.org_id.clone(),
                session.project_id.clone(),
                session.started_at,
                session.last_activity_at,
                session.next_checkpoint_secs,
                state.locks.is_project_stopped(&session.project_id),
                state.locks.is_ticket_stopped(&session.handle.ticket_id),
            )
        };

        let (
            handle,
            org_id,
            project_id,
            started_at,
            last_activity_at,
            next_checkpoint_secs,
            project_stopped_in_locks,
            ticket_stopped_in_locks,
        ) = snapshot;

        let active_secs = (now - started_at).num_seconds().max(0);
        let idle_secs = (now - last_activity_at).num_seconds().max(0);
        let guardrail = self
            .config
            .execution_guardrails
            .evaluate(idle_secs, active_secs)?;

        match guardrail {
            ExecutionGuardrailStatus::HardCeilingReached => {
                let verification = self
                    .cancel_execution_honestly(
                        execution_id,
                        StopScope::Ticket,
                        "hard safety ceiling reached",
                        now,
                    )
                    .await?;
                self.state
                    .lock()
                    .await
                    .emit(SupervisorEvent::HardCeilingReached {
                        execution_id: execution_id.clone(),
                        active_secs,
                        verification,
                    });
                Ok(ExecutionGuardrailStatus::HardCeilingReached)
            }
            ExecutionGuardrailStatus::Stalled => {
                let verification = self
                    .cancel_execution_honestly(
                        execution_id,
                        StopScope::Ticket,
                        "stall timeout reached",
                        now,
                    )
                    .await?;
                self.state
                    .lock()
                    .await
                    .emit(SupervisorEvent::StallCancelled {
                        execution_id: execution_id.clone(),
                        idle_secs,
                        verification,
                    });
                Ok(ExecutionGuardrailStatus::Stalled)
            }
            ExecutionGuardrailStatus::SoftCheckpointReached => {
                if active_secs < next_checkpoint_secs {
                    return Ok(ExecutionGuardrailStatus::Healthy);
                }

                // Flush and fail closed on uncommitted earlier usage deltas BEFORE dispatching
                // `adapter.request_checkpoint` so transient DB outages never spam checkpoints.
                let has_pending = {
                    let state = self.state.lock().await;
                    state
                        .sessions
                        .get(execution_id)
                        .is_some_and(|s| s.pending_delta_count > 0)
                };
                if has_pending {
                    let _ = self.flush_pending_usage_deltas().await;
                    let still_pending = {
                        let state = self.state.lock().await;
                        state
                            .sessions
                            .get(execution_id)
                            .map(|s| s.pending_delta_count)
                            .unwrap_or(0)
                    };
                    if still_pending > 0 {
                        return Err(RuntimeStoreError::Conflict(format!(
                            "cannot evaluate soft checkpoint for execution `{execution_id}` while {still_pending} active-time usage delta(s) remain uncommitted"
                        ))
                        .into());
                    }
                }

                let adapter = self.registry.adapter(handle.runtime_kind)?;
                let ack = adapter
                    .request_checkpoint(&handle, "soft checkpoint threshold reached")
                    .await?;

                // Account elapsed active time strictly under `tick_lock`, advancing
                // `last_accounted_at` only after durable persistence succeeds.
                let updated_usage = self
                    .account_unrecorded_active_time_returning_usage(execution_id, now)
                    .await?;

                let durable_stop = self
                    .store
                    .active_stop_scope(&org_id, &project_id, &handle.ticket_id)
                    .await?;
                let stop_scope =
                    if project_stopped_in_locks || durable_stop == Some(StopScope::Project) {
                        Some(StopScope::Project)
                    } else if ticket_stopped_in_locks || durable_stop == Some(StopScope::Ticket) {
                        Some(StopScope::Ticket)
                    } else {
                        None
                    };

                if let Some(scope) = stop_scope {
                    let _ = self
                        .cancel_execution_honestly(
                            execution_id,
                            scope,
                            "stop control active at soft checkpoint",
                            now,
                        )
                        .await?;
                    self.state
                        .lock()
                        .await
                        .emit(SupervisorEvent::CheckpointYielded {
                            execution_id: execution_id.clone(),
                            active_secs,
                            continued: false,
                            reason: format!("halted at checkpoint due to active {scope:?} stop"),
                        });
                    return Ok(ExecutionGuardrailStatus::SoftCheckpointReached);
                }

                // Soft checkpoint auto-continue does NOT start a new attempt; matching
                // `launch_execution`'s post-increment check, evaluate `attempts > max_attempts`
                // strictly so the final allowed attempt (`attempts == max_attempts`) is not
                // spuriously killed at 45m.
                let checkpoint_reasons = self.evaluate_active_project_budget(updated_usage)?;
                if !checkpoint_reasons.is_empty() {
                    self.state
                        .lock()
                        .await
                        .emit(SupervisorEvent::ProjectBudgetExhausted {
                            project_id: project_id.clone(),
                            reasons: checkpoint_reasons.clone(),
                            usage: updated_usage,
                        });
                    let _ = self
                        .cancel_execution_honestly(
                            execution_id,
                            StopScope::Project,
                            "project guardrail budget exhausted at soft checkpoint",
                            now,
                        )
                        .await?;
                    self.state
                        .lock()
                        .await
                        .emit(SupervisorEvent::CheckpointYielded {
                            execution_id: execution_id.clone(),
                            active_secs,
                            continued: false,
                            reason: format!(
                                "project budget exhausted at checkpoint: {checkpoint_reasons:?}"
                            ),
                        });
                    return Ok(ExecutionGuardrailStatus::SoftCheckpointReached);
                }

                // Auto-continue: refresh `last_activity_at` ONLY when the runtime positively
                // accepted the checkpoint (never reset the stall timer on Unsupported/Deferred).
                let has_session = {
                    let mut state = self.state.lock().await;
                    let has_session = if let Some(session) = state.sessions.get_mut(execution_id) {
                        if matches!(ack, CheckpointAck::Accepted { .. }) {
                            session.last_activity_at = now;
                        }
                        session.next_checkpoint_secs = session.next_checkpoint_secs.saturating_add(
                            self.config.execution_guardrails.soft_checkpoint_secs(),
                        );
                        true
                    } else {
                        false
                    };
                    state.emit(SupervisorEvent::CheckpointYielded {
                        execution_id: execution_id.clone(),
                        active_secs,
                        continued: true,
                        reason: "auto-continued within active stop and project guardrails"
                            .to_string(),
                    });
                    has_session
                };
                if has_session {
                    self.save_or_mark_session_dirty(execution_id).await;
                }
                Ok(ExecutionGuardrailStatus::SoftCheckpointReached)
            }
            ExecutionGuardrailStatus::Healthy => Ok(ExecutionGuardrailStatus::Healthy),
        }
    }

    /// Evaluates guardrails across all currently active `Running` executions in deterministic order.
    ///
    /// Skips executions whose launch is still in flight (not yet bound to a runtime session) or
    /// that finished concurrently, and logs per-execution errors without short-circuiting so one
    /// transient failure never starves guardrails for remaining executions.
    pub async fn tick_all(
        &self,
    ) -> Result<Vec<(ExecutionId, ExecutionGuardrailStatus)>, SupervisorError> {
        let _ = self.flush_pending_usage_deltas().await;

        let active_ids: Vec<ExecutionId> = {
            let state = self.state.lock().await;
            state
                .locks
                .active_executions()
                .into_iter()
                .filter(|rec| {
                    rec.outcome() == ExecutionOutcome::Running
                        && state.sessions.contains_key(rec.execution_id())
                })
                .map(|rec| rec.execution_id().clone())
                .collect()
        };

        let mut results = Vec::with_capacity(active_ids.len());
        for exec_id in active_ids {
            match self.tick_execution(&exec_id).await {
                Ok(status) => results.push((exec_id, status)),
                Err(
                    SupervisorError::SessionNotFound(_)
                    | SupervisorError::Execution(ExecutionError::ExecutionNotFound(_)),
                ) => {
                    // Execution completed or was removed concurrently while iterating.
                }
                Err(err) => {
                    tracing::warn!(
                        execution_id = %exec_id,
                        error = %err,
                        "tick_all encountered error evaluating execution; continuing remaining runs"
                    );
                }
            }
        }
        Ok(results)
    }
}
