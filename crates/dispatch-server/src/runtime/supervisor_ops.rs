//! Execution guardrail evaluation, honest `Stop Ticket` / `Stop Goal`, and `UnknownHold` /
//! stranded `Cancelling` reconciliation operations on [`super::ExecutionSupervisor`].

use chrono::{DateTime, Utc};
use dispatch_core::{
    ExecutionError, ExecutionGuardrailStatus, ExecutionId, ExecutionOutcome, ExecutionRecord,
    GoalGuardrailStatus, GoalId, GoalUsage, OrgId, StopControl, StopScope, TerminalOutcome,
    TicketId,
};

use super::supervisor::{
    ExecutionSupervisor, SupervisorError, SupervisorEvent, SupervisorStopOutcome,
    UnknownHoldReconciliationReport,
};
use super::types::{
    CheckpointAck, RuntimeSessionHandle, RuntimeSessionStatus, RuntimeStopVerification,
};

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
                session.goal_id.clone(),
                session.started_at,
                session.last_activity_at,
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

                // Auto-continue: refresh `last_activity_at` ONLY when the runtime positively
                // accepted the checkpoint (never reset the stall timer on Unsupported/Deferred).
                let persisted = {
                    let mut state = self.state.lock().await;
                    let persisted = if let Some(session) = state.sessions.get_mut(execution_id) {
                        if matches!(ack, CheckpointAck::Accepted { .. }) {
                            session.last_activity_at = now;
                        }
                        session.next_checkpoint_secs = session.next_checkpoint_secs.saturating_add(
                            self.config.execution_guardrails.soft_checkpoint_secs(),
                        );
                        Some(session.to_persisted())
                    } else {
                        None
                    };
                    state.emit(SupervisorEvent::CheckpointYielded {
                        execution_id: execution_id.clone(),
                        active_secs,
                        continued: true,
                        reason: "auto-continued within active stop and goal guardrails".to_string(),
                    });
                    persisted
                };
                if let Some(p) = persisted {
                    let _ = self.store.save_runtime_session(&p).await;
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

    /// Re-probes all executions currently in [`ExecutionOutcome::UnknownHold`] or stranded in
    /// [`ExecutionOutcome::Cancelling`] and reconciles them to a confirmed terminal outcome
    /// (releasing ownership locks) ONLY once the runtime confirms termination.
    pub async fn reconcile_unknown_holds(
        &self,
    ) -> Result<UnknownHoldReconciliationReport, SupervisorError> {
        let entries: Vec<(
            ExecutionId,
            ExecutionOutcome,
            Option<RuntimeSessionHandle>,
            Option<StopScope>,
        )> = {
            let state = self.state.lock().await;
            state
                .locks
                .held_executions()
                .into_iter()
                .chain(state.locks.cancelling_executions())
                .map(|rec| {
                    let exec_id = rec.execution_id().clone();
                    let handle = state.sessions.get(&exec_id).map(|s| s.handle.clone());
                    (exec_id, rec.outcome(), handle, rec.stop_requested())
                })
                .collect()
        };

        let mut report = UnknownHoldReconciliationReport::default();

        for (exec_id, initial_outcome, maybe_handle, stop_requested) in entries {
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
                ) && (stop_requested.is_some()
                    || initial_outcome == ExecutionOutcome::Cancelling)
                {
                    match adapter
                        .cancel(&handle, "reconciling stop on held/cancelling execution")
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
            let _ = self.account_unrecorded_active_time(&exec_id, now).await;

            let reconciled_record = {
                let mut state = self.state.lock().await;
                let current_outcome = state
                    .locks
                    .execution(&exec_id)
                    .map(ExecutionRecord::outcome);
                match current_outcome {
                    Some(ExecutionOutcome::UnknownHold) => {
                        state
                            .locks
                            .reconcile_hold(&exec_id, terminal, note.clone())?;
                        state.emit(SupervisorEvent::ExecutionReconciled {
                            execution_id: exec_id.clone(),
                            outcome: terminal,
                            note,
                        });
                    }
                    Some(ExecutionOutcome::Cancelling | ExecutionOutcome::Running) => {
                        let elapsed = state
                            .sessions
                            .get(&exec_id)
                            .map(|s| (now - s.started_at).num_seconds().max(0))
                            .unwrap_or(0);
                        state.locks.finish(&exec_id, terminal)?;
                        state.emit(SupervisorEvent::ExecutionFinished {
                            execution_id: exec_id.clone(),
                            outcome: terminal,
                            elapsed_active_secs: elapsed,
                        });
                    }
                    _ => {}
                }
                state.sessions.remove(&exec_id);
                state.idempotency_to_exec.retain(|_, id| id != &exec_id);
                state.locks.execution(&exec_id).cloned()
            };

            if let Some(rec) = reconciled_record {
                self.store.update_execution_run(&rec).await?;
            }
            let _ = self.store.delete_runtime_session(&exec_id).await;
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

        // Always iterate every affected execution without short-circuiting so a single error
        // never prevents remaining runtimes from receiving emergency cancellation signals.
        for exec_id in affected {
            match self
                .finalize_cancelling_execution(&exec_id, control.reason(), now)
                .await
            {
                Ok(verification) if verification.is_confirmed_stopped() => {
                    confirmed_cancelled.push(exec_id);
                }
                Ok(_) | Err(_) => {
                    entered_unknown_hold.push(exec_id);
                }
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
            let outcome = state
                .locks
                .execution(execution_id)
                .map(ExecutionRecord::outcome);
            if matches!(outcome, Some(o) if o.is_terminal()) {
                return Ok(RuntimeStopVerification::ConfirmedStopped {
                    detail: Some("execution already terminal".to_string()),
                });
            }
            state.locks.request_cancel(execution_id, scope)?;
            state.locks.execution(execution_id).cloned()
        };
        if let Some(rec) = cancelling_record {
            let _ = self.store.update_execution_run(&rec).await;
        }
        self.finalize_cancelling_execution(execution_id, reason, now)
            .await
    }

    pub(super) async fn finalize_cancelling_execution(
        &self,
        execution_id: &ExecutionId,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<RuntimeStopVerification, SupervisorError> {
        let maybe_handle = {
            let state = self.state.lock().await;
            state.sessions.get(execution_id).map(|s| s.handle.clone())
        };

        // Issue `adapter.cancel` FIRST regardless of store/usage-accounting availability so a
        // transient DB outage can NEVER block emergency runtime cancellation.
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

        // Best-effort active time accounting AFTER cancel dispatch.
        let _ = self.account_unrecorded_active_time(execution_id, now).await;

        let (updated_record, became_terminal) = {
            let mut state = self.state.lock().await;
            let current_outcome = state
                .locks
                .execution(execution_id)
                .map(ExecutionRecord::outcome);

            match current_outcome {
                Some(
                    ExecutionOutcome::Completed
                    | ExecutionOutcome::Failed
                    | ExecutionOutcome::Cancelled,
                ) => {
                    // Concurrent completion/cancellation already finalized this run idempotently.
                    state.sessions.remove(execution_id);
                    state.idempotency_to_exec.retain(|_, id| id != execution_id);
                    (None, true)
                }
                Some(ExecutionOutcome::UnknownHold) => match &verification {
                    RuntimeStopVerification::ConfirmedStopped { detail } => {
                        let note = detail.clone().unwrap_or_else(|| {
                            "runtime confirmed stop for held execution".to_string()
                        });
                        state.locks.reconcile_hold(
                            execution_id,
                            TerminalOutcome::Cancelled,
                            note.clone(),
                        )?;
                        state.sessions.remove(execution_id);
                        state.idempotency_to_exec.retain(|_, id| id != execution_id);
                        state.emit(SupervisorEvent::ExecutionReconciled {
                            execution_id: execution_id.clone(),
                            outcome: TerminalOutcome::Cancelled,
                            note,
                        });
                        (state.locks.execution(execution_id).cloned(), true)
                    }
                    _ => (state.locks.execution(execution_id).cloned(), false),
                },
                Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling) => {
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
                            (state.locks.execution(execution_id).cloned(), true)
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
                            (state.locks.execution(execution_id).cloned(), false)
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
                            (state.locks.execution(execution_id).cloned(), false)
                        }
                    }
                }
                None => (None, false),
            }
        };

        if let Some(rec) = updated_record {
            let _ = self.store.update_execution_run(&rec).await;
        }
        if became_terminal {
            let _ = self.store.delete_runtime_session(execution_id).await;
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
            let _ = self.account_unrecorded_active_time(execution_id, now).await;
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
                match state
                    .locks
                    .execution(execution_id)
                    .map(ExecutionRecord::outcome)
                {
                    Some(ExecutionOutcome::UnknownHold) => {
                        state.locks.reconcile_hold(
                            execution_id,
                            terminal,
                            format!("runtime confirmed terminal status {terminal:?}"),
                        )?;
                    }
                    Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling) => {
                        state.locks.finish(execution_id, terminal)?;
                    }
                    _ => {
                        state.sessions.remove(execution_id);
                        state.idempotency_to_exec.retain(|_, id| id != execution_id);
                        return Ok(());
                    }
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
            let _ = self.store.delete_runtime_session(execution_id).await;
            return Ok(());
        }

        let persisted = {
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
                    None
                }
                RuntimeSessionStatus::Heartbeat { .. }
                | RuntimeSessionStatus::CheckpointReached { .. } => {
                    session.disconnected = false;
                    session.last_activity_at = now;
                    let p = session.to_persisted();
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
                    Some(p)
                }
                RuntimeSessionStatus::Running => {
                    // Always clear disconnected state when a live poll or reattach observes
                    // `Running`, while refreshing `last_activity_at` strictly on `reattach`.
                    session.disconnected = false;
                    if is_reattach {
                        session.last_activity_at = now;
                        let p = session.to_persisted();
                        state.emit(SupervisorEvent::SessionReattached {
                            execution_id: execution_id.clone(),
                            status: status.clone(),
                        });
                        Some(p)
                    } else {
                        None
                    }
                }
                RuntimeSessionStatus::Unknown { .. }
                | RuntimeSessionStatus::Succeeded { .. }
                | RuntimeSessionStatus::Failed { .. }
                | RuntimeSessionStatus::Cancelled { .. } => None,
            }
        };
        if let Some(p) = persisted {
            let _ = self.store.save_runtime_session(&p).await;
        }
        Ok(())
    }

    pub(super) async fn account_unrecorded_active_time(
        &self,
        execution_id: &ExecutionId,
        now: DateTime<Utc>,
    ) -> Result<(), SupervisorError> {
        let _ = self
            .account_unrecorded_active_time_returning_usage(execution_id, now)
            .await?;
        Ok(())
    }

    async fn account_unrecorded_active_time_returning_usage(
        &self,
        execution_id: &ExecutionId,
        now: DateTime<Utc>,
    ) -> Result<GoalUsage, SupervisorError> {
        let snapshot = {
            let state = self.state.lock().await;
            let Some(session) = state.sessions.get(execution_id) else {
                return Ok(GoalUsage::default());
            };
            let delta = (now - session.last_accounted_at).num_seconds().max(0);
            (session.org_id.clone(), session.goal_id.clone(), delta)
        };
        let (org_id, goal_id, delta_secs) = snapshot;
        let updated = if delta_secs > 0 {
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
                .await?
        } else {
            self.store.get_goal_usage(&org_id, &goal_id).await?
        };

        // Advance `last_accounted_at` ONLY after durable persistence succeeded so transient DB
        // failures never drop active-time deltas.
        let persisted = {
            let mut state = self.state.lock().await;
            state.sessions.get_mut(execution_id).map(|session| {
                if now > session.last_accounted_at {
                    session.last_accounted_at = now;
                }
                session.to_persisted()
            })
        };
        if let Some(p) = persisted {
            let _ = self.store.save_runtime_session(&p).await;
        }
        Ok(updated)
    }
}
