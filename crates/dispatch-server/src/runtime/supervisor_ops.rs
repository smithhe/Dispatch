//! Execution guardrail evaluation, honest `Stop Ticket` / `Stop Goal`, and `UnknownHold`
//! reconciliation operations on [`super::ExecutionSupervisor`].

use chrono::DateTime;
use chrono::Utc;
use dispatch_core::{
    ExecutionError, ExecutionGuardrailStatus, ExecutionId, ExecutionOutcome, GoalGuardrailStatus,
    GoalId, GoalUsage, OrgId, StopControl, StopScope, TerminalOutcome, TicketId,
};

use super::supervisor::{
    ExecutionSupervisor, SupervisorError, SupervisorEvent, SupervisorStopOutcome,
    UnknownHoldReconciliationReport,
};
use super::types::{RuntimeSessionHandle, RuntimeSessionStatus, RuntimeStopVerification};

impl ExecutionSupervisor {
    /// Evaluates per-execution guardrails (`10m` stall, `45m` soft checkpoint / yield +
    /// auto-continue, `90m` hard ceiling) for a single active execution.
    pub async fn tick_execution(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<ExecutionGuardrailStatus, SupervisorError> {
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
                session.goal_id.clone(),
                session.started_at,
                session.last_activity_at,
                session.last_accounted_at,
                session.next_checkpoint_secs,
                state.locks.is_goal_stopped(&session.goal_id),
                state.locks.is_ticket_stopped(&session.handle.ticket_id),
            )
        };

        let (
            handle,
            org_id,
            goal_id,
            started_at,
            last_activity_at,
            last_accounted_at,
            next_checkpoint_secs,
            goal_stopped_in_locks,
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
                let adapter = self.registry.adapter(handle.runtime_kind)?;
                let _ack = adapter
                    .request_checkpoint(&handle, "soft checkpoint threshold reached")
                    .await?;

                let delta_secs = (now - last_accounted_at).num_seconds().max(0);
                let updated_usage = self
                    .store
                    .record_goal_usage_delta(
                        &org_id,
                        &goal_id,
                        GoalUsage {
                            active_secs: delta_secs,
                            attempts: 0,
                            review_rounds: 0,
                        },
                    )
                    .await?;
                {
                    let mut state = self.state.lock().await;
                    if let Some(session) = state.sessions.get_mut(execution_id) {
                        session.last_accounted_at = now;
                    }
                }

                let durable_stop = self
                    .store
                    .active_stop_scope(&org_id, &goal_id, &handle.ticket_id)
                    .await?;
                let stop_scope = if goal_stopped_in_locks || durable_stop == Some(StopScope::Goal) {
                    Some(StopScope::Goal)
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

                if let GoalGuardrailStatus::Exceeded { reasons } =
                    self.config.goal_guardrails.evaluate(updated_usage)?
                {
                    self.state
                        .lock()
                        .await
                        .emit(SupervisorEvent::GoalBudgetExhausted {
                            goal_id: goal_id.clone(),
                            reasons: reasons.clone(),
                            usage: updated_usage,
                        });
                    let _ = self
                        .cancel_execution_honestly(
                            execution_id,
                            StopScope::Goal,
                            "goal guardrail budget exhausted at soft checkpoint",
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
                            reason: format!("goal budget exhausted at checkpoint: {reasons:?}"),
                        });
                    return Ok(ExecutionGuardrailStatus::SoftCheckpointReached);
                }

                {
                    let mut state = self.state.lock().await;
                    if let Some(session) = state.sessions.get_mut(execution_id) {
                        session.last_activity_at = now;
                        session.next_checkpoint_secs = session.next_checkpoint_secs.saturating_add(
                            self.config.execution_guardrails.soft_checkpoint_secs(),
                        );
                    }
                    state.emit(SupervisorEvent::CheckpointYielded {
                        execution_id: execution_id.clone(),
                        active_secs,
                        continued: true,
                        reason: "auto-continued within active stop and goal guardrails".to_string(),
                    });
                }
                Ok(ExecutionGuardrailStatus::SoftCheckpointReached)
            }
            ExecutionGuardrailStatus::Healthy => Ok(ExecutionGuardrailStatus::Healthy),
        }
    }

    /// Evaluates guardrails across all currently active `Running` executions in deterministic order.
    pub async fn tick_all(
        &self,
    ) -> Result<Vec<(ExecutionId, ExecutionGuardrailStatus)>, SupervisorError> {
        let active_ids: Vec<ExecutionId> = {
            let state = self.state.lock().await;
            state
                .locks
                .active_executions()
                .into_iter()
                .filter(|rec| rec.outcome() == ExecutionOutcome::Running)
                .map(|rec| rec.execution_id().clone())
                .collect()
        };

        let mut results = Vec::with_capacity(active_ids.len());
        for exec_id in active_ids {
            let status = self.tick_execution(&exec_id).await?;
            results.push((exec_id, status));
        }
        Ok(results)
    }

    /// Persists `Stop Ticket`, cancels all affected active runs across all registered runtimes,
    /// and transitions runs to `Cancelled` ONLY when the runtime confirms termination. Unconfirmed
    /// stops transition to `UnknownHold` while retaining ownership locks.
    pub async fn stop_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        reason: impl Into<String>,
    ) -> Result<SupervisorStopOutcome, SupervisorError> {
        let control = StopControl::new(StopScope::Ticket, reason)?;
        self.store
            .set_ticket_stop(org_id, ticket_id, &control)
            .await?;

        let report = {
            let mut state = self.state.lock().await;
            state
                .locks
                .stop_ticket(ticket_id.clone(), control.reason())?
        };
        self.execute_stop_report(ticket_id.to_string(), control, report)
            .await
    }

    /// Persists `Stop Goal`, cancels all affected active runs under `goal_id` across all runtimes,
    /// and transitions runs to `Cancelled` ONLY when confirmed stopped. Unconfirmed stops enter
    /// `UnknownHold` retaining ownership locks.
    pub async fn stop_goal(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
        reason: impl Into<String>,
    ) -> Result<SupervisorStopOutcome, SupervisorError> {
        let control = StopControl::new(StopScope::Goal, reason)?;
        self.store.set_goal_stop(org_id, goal_id, &control).await?;

        let report = {
            let mut state = self.state.lock().await;
            state.locks.stop_goal(goal_id.clone(), control.reason())?
        };
        self.execute_stop_report(goal_id.to_string(), control, report)
            .await
    }

    /// Re-probes all executions currently in [`ExecutionOutcome::UnknownHold`] and reconciles
    /// them to a confirmed terminal outcome (releasing ownership locks) ONLY once the runtime
    /// confirms termination.
    pub async fn reconcile_unknown_holds(
        &self,
    ) -> Result<UnknownHoldReconciliationReport, SupervisorError> {
        let held_entries: Vec<(ExecutionId, Option<RuntimeSessionHandle>, Option<StopScope>)> = {
            let state = self.state.lock().await;
            state
                .locks
                .held_executions()
                .into_iter()
                .map(|rec| {
                    let exec_id = rec.execution_id().clone();
                    let handle = state.sessions.get(&exec_id).map(|s| s.handle.clone());
                    (exec_id, handle, rec.stop_requested())
                })
                .collect()
        };

        let mut report = UnknownHoldReconciliationReport::default();

        for (exec_id, maybe_handle, stop_requested) in held_entries {
            let Some(handle) = maybe_handle else {
                report.still_held.push(exec_id);
                continue;
            };
            let adapter = match self.registry.adapter(handle.runtime_kind) {
                Ok(a) => a,
                Err(_) => {
                    report.still_held.push(exec_id);
                    continue;
                }
            };

            let status = match adapter.reattach(&handle).await {
                Ok(s) => s,
                Err(_) => {
                    report.still_held.push(exec_id);
                    continue;
                }
            };

            let confirmed_terminal: Option<(TerminalOutcome, String)> =
                if let Some(terminal) = status.to_terminal_outcome() {
                    Some((
                        terminal,
                        format!("runtime reattach confirmed terminal state: {terminal:?}"),
                    ))
                } else if matches!(
                    status,
                    RuntimeSessionStatus::Running
                        | RuntimeSessionStatus::Heartbeat { .. }
                        | RuntimeSessionStatus::CheckpointReached { .. }
                ) && stop_requested.is_some()
                {
                    match adapter
                        .cancel(&handle, "reconciling stop on unknown_hold")
                        .await
                    {
                        Ok(RuntimeStopVerification::ConfirmedStopped { detail }) => Some((
                            TerminalOutcome::Cancelled,
                            detail.unwrap_or_else(|| {
                                "runtime confirmed cancellation during reconciliation".to_string()
                            }),
                        )),
                        _ => None,
                    }
                } else {
                    None
                };

            let Some((terminal, note)) = confirmed_terminal else {
                report.still_held.push(exec_id);
                continue;
            };

            let now = self.clock.now_utc();
            self.account_unrecorded_active_time(&exec_id, now).await?;

            let reconciled_record = {
                let mut state = self.state.lock().await;
                state
                    .locks
                    .reconcile_hold(&exec_id, terminal, note.clone())?;
                state.sessions.remove(&exec_id);
                state.idempotency_to_exec.retain(|_, id| id != &exec_id);
                state.emit(SupervisorEvent::ExecutionReconciled {
                    execution_id: exec_id.clone(),
                    outcome: terminal,
                    note,
                });
                state.locks.execution(&exec_id).cloned()
            };

            if let Some(rec) = reconciled_record {
                self.store.update_execution_run(&rec).await?;
            }
            report.reconciled.push((exec_id, terminal));
        }

        Ok(report)
    }

    async fn execute_stop_report(
        &self,
        target_id: String,
        control: StopControl,
        report: dispatch_core::StopReport,
    ) -> Result<SupervisorStopOutcome, SupervisorError> {
        let mut affected = report.transitioned_to_cancelling.clone();
        affected.extend(report.already_cancelling.clone());

        self.state
            .lock()
            .await
            .emit(SupervisorEvent::StopRequested {
                scope: control.scope(),
                target_id: target_id.clone(),
                affected_executions: affected.clone(),
            });

        let now = self.clock.now_utc();
        let mut confirmed_cancelled = Vec::new();
        let mut entered_unknown_hold = Vec::new();

        for exec_id in affected {
            let verification = self
                .finalize_cancelling_execution(&exec_id, control.reason(), now)
                .await?;
            if verification.is_confirmed_stopped() {
                confirmed_cancelled.push(exec_id);
            } else {
                entered_unknown_hold.push(exec_id);
            }
        }

        Ok(SupervisorStopOutcome {
            scope: control.scope(),
            target_id,
            confirmed_cancelled,
            entered_unknown_hold,
            already_held_unknown: report.held_in_unknown,
        })
    }

    async fn cancel_execution_honestly(
        &self,
        execution_id: &ExecutionId,
        scope: StopScope,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<RuntimeStopVerification, SupervisorError> {
        let cancelling_record = {
            let mut state = self.state.lock().await;
            state.locks.request_cancel(execution_id, scope)?;
            state.locks.execution(execution_id).cloned()
        };
        if let Some(rec) = cancelling_record {
            self.store.update_execution_run(&rec).await?;
        }
        self.finalize_cancelling_execution(execution_id, reason, now)
            .await
    }

    async fn finalize_cancelling_execution(
        &self,
        execution_id: &ExecutionId,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<RuntimeStopVerification, SupervisorError> {
        self.account_unrecorded_active_time(execution_id, now)
            .await?;

        let maybe_handle = {
            let state = self.state.lock().await;
            state.sessions.get(execution_id).map(|s| s.handle.clone())
        };

        let verification = match maybe_handle {
            Some(handle) => match self.registry.adapter(handle.runtime_kind) {
                Ok(adapter) => match adapter.cancel(&handle, reason).await {
                    Ok(v) => v,
                    Err(err) => RuntimeStopVerification::Unknown {
                        reason: err.to_string(),
                    },
                },
                Err(err) => RuntimeStopVerification::Unknown {
                    reason: err.to_string(),
                },
            },
            None => RuntimeStopVerification::Unknown {
                reason: "no active runtime session handle available to confirm stop".to_string(),
            },
        };

        let updated_record = {
            let mut state = self.state.lock().await;
            match &verification {
                RuntimeStopVerification::ConfirmedStopped { .. } => {
                    let elapsed = state
                        .sessions
                        .get(execution_id)
                        .map(|s| (now - s.started_at).num_seconds().max(0))
                        .unwrap_or(0);
                    state
                        .locks
                        .finish(execution_id, TerminalOutcome::Cancelled)?;
                    state.sessions.remove(execution_id);
                    state.idempotency_to_exec.retain(|_, id| id != execution_id);
                    state.emit(SupervisorEvent::ExecutionFinished {
                        execution_id: execution_id.clone(),
                        outcome: TerminalOutcome::Cancelled,
                        elapsed_active_secs: elapsed,
                    });
                }
                RuntimeStopVerification::StillRunning { detail } => {
                    let hold_reason = detail.clone().unwrap_or_else(|| {
                        "runtime reported session still running after cancel".to_string()
                    });
                    state
                        .locks
                        .mark_unknown_hold(execution_id, hold_reason.clone())?;
                    state.emit(SupervisorEvent::ExecutionEnteredUnknownHold {
                        execution_id: execution_id.clone(),
                        reason: hold_reason,
                    });
                }
                RuntimeStopVerification::Unknown {
                    reason: unknown_reason,
                } => {
                    let hold_reason = if unknown_reason.trim().is_empty() {
                        "runtime stop confirmation unknown".to_string()
                    } else {
                        unknown_reason.clone()
                    };
                    state
                        .locks
                        .mark_unknown_hold(execution_id, hold_reason.clone())?;
                    state.emit(SupervisorEvent::ExecutionEnteredUnknownHold {
                        execution_id: execution_id.clone(),
                        reason: hold_reason,
                    });
                }
            }
            state.locks.execution(execution_id).cloned()
        };

        if let Some(rec) = updated_record {
            self.store.update_execution_run(&rec).await?;
        }
        Ok(verification)
    }

    pub(super) async fn apply_observed_status(
        &self,
        execution_id: &ExecutionId,
        status: &RuntimeSessionStatus,
        is_reattach: bool,
    ) -> Result<(), SupervisorError> {
        let now = self.clock.now_utc();
        if let Some(terminal) = status.to_terminal_outcome() {
            self.account_unrecorded_active_time(execution_id, now)
                .await?;
            let finished_record = {
                let mut state = self.state.lock().await;
                if is_reattach {
                    state.emit(SupervisorEvent::SessionReattached {
                        execution_id: execution_id.clone(),
                        status: status.clone(),
                    });
                }
                let elapsed = state
                    .sessions
                    .get(execution_id)
                    .map(|s| (now - s.started_at).num_seconds().max(0))
                    .unwrap_or(0);
                if let Some(rec) = state.locks.execution(execution_id)
                    && rec.outcome() == ExecutionOutcome::UnknownHold
                {
                    state.locks.reconcile_hold(
                        execution_id,
                        terminal,
                        format!("runtime confirmed terminal status {terminal:?}"),
                    )?;
                } else {
                    state.locks.finish(execution_id, terminal)?;
                }
                state.sessions.remove(execution_id);
                state.idempotency_to_exec.retain(|_, id| id != execution_id);
                state.emit(SupervisorEvent::ExecutionFinished {
                    execution_id: execution_id.clone(),
                    outcome: terminal,
                    elapsed_active_secs: elapsed,
                });
                state.locks.execution(execution_id).cloned()
            };
            if let Some(rec) = finished_record {
                self.store.update_execution_run(&rec).await?;
            }
            return Ok(());
        }

        let mut state = self.state.lock().await;
        let Some(session) = state.sessions.get_mut(execution_id) else {
            return Ok(());
        };
        match status {
            RuntimeSessionStatus::Disconnected { reason } => {
                if !session.disconnected {
                    session.disconnected = true;
                    state.emit(SupervisorEvent::SessionDisconnected {
                        execution_id: execution_id.clone(),
                        reason: reason.clone(),
                    });
                }
            }
            RuntimeSessionStatus::Heartbeat { .. }
            | RuntimeSessionStatus::CheckpointReached { .. } => {
                session.disconnected = false;
                session.last_activity_at = now;
                if is_reattach {
                    state.emit(SupervisorEvent::SessionReattached {
                        execution_id: execution_id.clone(),
                        status: status.clone(),
                    });
                } else {
                    state.emit(SupervisorEvent::HeartbeatRecorded {
                        execution_id: execution_id.clone(),
                        at: now,
                    });
                }
            }
            RuntimeSessionStatus::Running => {
                if is_reattach {
                    session.disconnected = false;
                    session.last_activity_at = now;
                    state.emit(SupervisorEvent::SessionReattached {
                        execution_id: execution_id.clone(),
                        status: status.clone(),
                    });
                }
            }
            RuntimeSessionStatus::Unknown { .. }
            | RuntimeSessionStatus::Succeeded { .. }
            | RuntimeSessionStatus::Failed { .. }
            | RuntimeSessionStatus::Cancelled { .. } => {}
        }
        Ok(())
    }

    pub(super) async fn account_unrecorded_active_time(
        &self,
        execution_id: &ExecutionId,
        now: DateTime<Utc>,
    ) -> Result<(), SupervisorError> {
        let pending = {
            let mut state = self.state.lock().await;
            let Some(session) = state.sessions.get_mut(execution_id) else {
                return Ok(());
            };
            let delta = (now - session.last_accounted_at).num_seconds().max(0);
            session.last_accounted_at = now;
            (session.org_id.clone(), session.goal_id.clone(), delta)
        };
        let (org_id, goal_id, delta_secs) = pending;
        if delta_secs > 0 {
            self.store
                .record_goal_usage_delta(
                    &org_id,
                    &goal_id,
                    GoalUsage {
                        active_secs: delta_secs,
                        attempts: 0,
                        review_rounds: 0,
                    },
                )
                .await?;
        }
        Ok(())
    }
}
