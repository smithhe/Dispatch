//! Execution guardrail evaluation, honest `Stop Ticket` / `Stop Goal`, and `UnknownHold` /
//! stranded `Cancelling` reconciliation operations on [`super::ExecutionSupervisor`].

use chrono::{DateTime, Utc};
use dispatch_core::{
    ExecutionError, ExecutionGuardrailStatus, ExecutionId, ExecutionOutcome, ExecutionRecord,
    GoalGuardrailStatus, GoalId, GoalUsage, OrgId, RuntimeKind, StopControl, StopScope,
    TerminalOutcome, TicketId,
};

use super::store::RuntimeStoreError;
use super::supervisor::{
    ExecutionSupervisor, PendingUsageDelta, SupervisorError, SupervisorEvent,
    SupervisorStopOutcome, UnknownHoldReconciliationReport,
};
use super::types::{
    CheckpointAck, RuntimeSessionHandle, RuntimeSessionStatus, RuntimeStopVerification,
};

enum PersistTerminalOutcome {
    Committed,
    AlreadyTerminalInStore(TerminalOutcome),
}

fn outcome_to_terminal(outcome: ExecutionOutcome) -> Option<TerminalOutcome> {
    match outcome {
        ExecutionOutcome::Completed => Some(TerminalOutcome::Completed),
        ExecutionOutcome::Failed => Some(TerminalOutcome::Failed),
        ExecutionOutcome::Cancelled => Some(TerminalOutcome::Cancelled),
        ExecutionOutcome::Running
        | ExecutionOutcome::Cancelling
        | ExecutionOutcome::UnknownHold => None,
    }
}

fn non_empty_trimmed(opt: Option<String>, fallback: &str) -> String {
    opt.and_then(|s| {
        let trimmed = s.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
    .unwrap_or_else(|| fallback.to_string())
}

fn build_terminal_candidate_record(
    rec: &ExecutionRecord,
    terminal: TerminalOutcome,
    reconciliation_note: Option<String>,
) -> Result<ExecutionRecord, ExecutionError> {
    ExecutionRecord::from_persisted(
        rec.execution_id().clone(),
        rec.org_id().clone(),
        rec.goal_id().clone(),
        rec.ticket_id().clone(),
        rec.ancestor_ticket_ids().to_vec(),
        rec.agent_id().clone(),
        rec.host_id().cloned(),
        ExecutionOutcome::from(terminal),
        rec.stop_requested(),
        rec.hold_reason().map(str::to_string),
        reconciliation_note.or_else(|| rec.reconciliation_note().map(str::to_string)),
    )
}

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
                        reason: "auto-continued within active stop and goal guardrails".to_string(),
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

    /// Retries any previously failed active-time [`GoalUsage`] deltas queued during terminal
    /// transitions or cancellations **first**, advancing `durable_accounted_at` only once each
    /// delta commits, and then flushes any dirty runtime session watermarks. Returns the number
    /// of queued usage deltas flushed durably.
    pub async fn flush_pending_usage_deltas(&self) -> usize {
        let flushed = {
            let _flush_guard = self.pending_usage_flush_lock.lock().await;
            let queued = {
                let mut state = self.state.lock().await;
                std::mem::take(&mut state.pending_usage_deltas)
            };
            let mut flushed = 0usize;
            if !queued.is_empty() {
                let mut remaining = Vec::new();
                for item in queued {
                    match self
                        .store
                        .record_goal_usage_delta(&item.org_id, &item.goal_id, item.delta)
                        .await
                    {
                        Ok(_) => {
                            flushed += 1;
                            let mut state = self.state.lock().await;
                            if let Some(session) = state.sessions.get_mut(&item.execution_id) {
                                if item.accounted_through > session.durable_accounted_at {
                                    session.durable_accounted_at = item.accounted_through;
                                }
                                session.session_save_dirty = true;
                            }
                        }
                        Err(err) => {
                            tracing::warn!(
                                execution_id = %item.execution_id,
                                org_id = %item.org_id,
                                goal_id = %item.goal_id,
                                active_secs = item.delta.active_secs,
                                error = %err,
                                "retrying pending goal usage delta failed; retaining in retry queue"
                            );
                            remaining.push(item);
                        }
                    }
                }
                if !remaining.is_empty() {
                    let mut state = self.state.lock().await;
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
    /// (releasing ownership locks and adapter-local host/agent occupancy slots) ONLY once the
    /// runtime confirms termination.
    pub async fn reconcile_unknown_holds(
        &self,
    ) -> Result<UnknownHoldReconciliationReport, SupervisorError> {
        let _ = self.flush_pending_usage_deltas().await;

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
                            non_empty_trimmed(
                                detail,
                                "runtime confirmed cancellation during reconciliation",
                            ),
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
            self.account_or_enqueue_active_time(&exec_id, now).await;

            // Validate and build the candidate terminal record BEFORE mutating in-memory locks,
            // removing session state, or releasing adapter slots.
            let candidate = {
                let mut state = self.state.lock().await;
                let current_rec = state.locks.execution(&exec_id).cloned();
                match current_rec.as_ref().map(ExecutionRecord::outcome) {
                    Some(ExecutionOutcome::UnknownHold) => {
                        let cur = current_rec.unwrap();
                        match build_terminal_candidate_record(&cur, terminal, Some(note.clone())) {
                            Ok(cand) => Some((cur, cand, true)),
                            Err(err) => {
                                tracing::warn!(
                                    execution_id = %exec_id,
                                    error = %err,
                                    "failed to build reconciled execution record; keeping held"
                                );
                                report.still_held.push(exec_id.clone());
                                None
                            }
                        }
                    }
                    Some(ExecutionOutcome::Cancelling | ExecutionOutcome::Running) => {
                        let cur = current_rec.unwrap();
                        match build_terminal_candidate_record(&cur, terminal, None) {
                            Ok(cand) => Some((cur, cand, false)),
                            Err(err) => {
                                tracing::warn!(
                                    execution_id = %exec_id,
                                    error = %err,
                                    "failed to build finished execution record; keeping held"
                                );
                                report.still_held.push(exec_id.clone());
                                None
                            }
                        }
                    }
                    _ => {
                        // Already finalized concurrently by another task; clean up any stale
                        // session entry without re-updating the already-terminal DB row.
                        state.sessions.remove(&exec_id);
                        state.idempotency_to_exec.retain(|_, id| id != &exec_id);
                        None
                    }
                }
            };

            let Some((current_rec, candidate_rec, was_unknown_hold)) = candidate else {
                continue;
            };

            // Persist durable DB transition FIRST (self-healing if an earlier UnknownHold write
            // failed transiently, and recognizing already-terminal DB rows whether direct or
            // wrapped inside `DbError::Execution`).
            let effective_terminal = match self
                .persist_terminal_transition_with_hold_repair(&current_rec, &candidate_rec)
                .await
            {
                Ok(PersistTerminalOutcome::Committed) => terminal,
                Ok(PersistTerminalOutcome::AlreadyTerminalInStore(store_terminal)) => {
                    store_terminal
                }
                Err(err) => {
                    tracing::warn!(
                        execution_id = %exec_id,
                        error = %err,
                        "failed to persist reconciled execution outcome; keeping locks held for retry"
                    );
                    report.still_held.push(exec_id);
                    continue;
                }
            };

            let finalized_rec = {
                let mut state = self.state.lock().await;
                let current_outcome = state
                    .locks
                    .execution(&exec_id)
                    .map(ExecutionRecord::outcome);
                match current_outcome {
                    Some(ExecutionOutcome::UnknownHold) => {
                        match state
                            .locks
                            .reconcile_hold(&exec_id, effective_terminal, note.clone())
                        {
                            Ok(()) => {
                                state.emit(SupervisorEvent::ExecutionReconciled {
                                    execution_id: exec_id.clone(),
                                    outcome: effective_terminal,
                                    note,
                                });
                                state.sessions.remove(&exec_id);
                                state.idempotency_to_exec.retain(|_, id| id != &exec_id);
                                state.locks.execution(&exec_id).cloned()
                            }
                            Err(err) => {
                                tracing::warn!(
                                    execution_id = %exec_id,
                                    error = %err,
                                    "failed to apply in-memory unknown hold reconciliation after DB commit"
                                );
                                report.still_held.push(exec_id.clone());
                                None
                            }
                        }
                    }
                    Some(ExecutionOutcome::Cancelling | ExecutionOutcome::Running) => {
                        let elapsed = state
                            .sessions
                            .get(&exec_id)
                            .map(|s| (now - s.started_at).num_seconds().max(0))
                            .unwrap_or(0);
                        match state.locks.finish(&exec_id, effective_terminal) {
                            Ok(()) => {
                                if was_unknown_hold {
                                    state.emit(SupervisorEvent::ExecutionReconciled {
                                        execution_id: exec_id.clone(),
                                        outcome: effective_terminal,
                                        note,
                                    });
                                } else {
                                    state.emit(SupervisorEvent::ExecutionFinished {
                                        execution_id: exec_id.clone(),
                                        outcome: effective_terminal,
                                        elapsed_active_secs: elapsed,
                                    });
                                }
                                state.sessions.remove(&exec_id);
                                state.idempotency_to_exec.retain(|_, id| id != &exec_id);
                                state.locks.execution(&exec_id).cloned()
                            }
                            Err(err) => {
                                tracing::warn!(
                                    execution_id = %exec_id,
                                    error = %err,
                                    "failed to apply in-memory execution finish after DB commit"
                                );
                                report.still_held.push(exec_id.clone());
                                None
                            }
                        }
                    }
                    _ => {
                        state.sessions.remove(&exec_id);
                        state.idempotency_to_exec.retain(|_, id| id != &exec_id);
                        None
                    }
                }
            };

            let Some(rec) = finalized_rec else {
                continue;
            };

            adapter
                .release_reconciled_slot(&exec_id, rec.agent_id(), rec.host_id())
                .await;
            let _ = self.store.delete_runtime_session(&exec_id).await;
            report.reconciled.push((exec_id, effective_terminal));
        }

        Ok(report)
    }

    /// Manually reconciles an [`ExecutionOutcome::UnknownHold`] execution (including one created
    /// by [`super::types::RuntimeError::AmbiguousLaunch`] where no [`RuntimeSessionHandle`] was
    /// returned) once external verification confirms the remote run has terminated.
    ///
    /// Persists the terminal transition in durable storage BEFORE mutating in-memory locks or
    /// releasing adapter occupancy slots so transient DB errors leave the hold cleanly retryable.
    /// Also self-heals if an earlier `UnknownHold` write failed transiently or if a prior task
    /// committed the terminal DB row before crashing.
    pub async fn reconcile_unknown_hold_manually(
        &self,
        execution_id: &ExecutionId,
        runtime: RuntimeKind,
        terminal: TerminalOutcome,
        resolution_note: impl Into<String>,
    ) -> Result<ExecutionRecord, SupervisorError> {
        let note = resolution_note.into();
        if note.trim().is_empty() {
            return Err(ExecutionError::EmptyReason {
                field: "reconciliation note",
            }
            .into());
        }
        let now = self.clock.now_utc();
        self.account_or_enqueue_active_time(execution_id, now).await;

        let (current_rec, candidate) = {
            let state = self.state.lock().await;
            let current = state
                .locks
                .execution(execution_id)
                .ok_or_else(|| ExecutionError::ExecutionNotFound(execution_id.clone()))?
                .clone();
            if current.outcome() != ExecutionOutcome::UnknownHold {
                return Err(ExecutionError::NotInUnknownHold(
                    execution_id.clone(),
                    current.outcome(),
                )
                .into());
            }
            let cand = build_terminal_candidate_record(&current, terminal, Some(note.clone()))?;
            (current, cand)
        };

        // Persist durable transition FIRST so transient DB failure leaves locks & adapter slots
        // intact for a clean caller retry.
        let effective_terminal = match self
            .persist_terminal_transition_with_hold_repair(&current_rec, &candidate)
            .await?
        {
            PersistTerminalOutcome::Committed => terminal,
            PersistTerminalOutcome::AlreadyTerminalInStore(store_terminal) => store_terminal,
        };

        let reconciled = {
            let mut state = self.state.lock().await;
            match state
                .locks
                .execution(execution_id)
                .map(ExecutionRecord::outcome)
            {
                Some(ExecutionOutcome::UnknownHold) => {
                    state
                        .locks
                        .reconcile_hold(execution_id, effective_terminal, note.clone())?;
                    state.emit(SupervisorEvent::ExecutionReconciled {
                        execution_id: execution_id.clone(),
                        outcome: effective_terminal,
                        note,
                    });
                }
                Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling) => {
                    state.locks.finish(execution_id, effective_terminal)?;
                }
                _ => {}
            }
            state.sessions.remove(execution_id);
            state.idempotency_to_exec.retain(|_, id| id != execution_id);
            state
                .locks
                .execution(execution_id)
                .cloned()
                .ok_or_else(|| ExecutionError::ExecutionNotFound(execution_id.clone()))?
        };

        if let Ok(adapter) = self.registry.adapter(runtime) {
            adapter
                .release_reconciled_slot(execution_id, reconciled.agent_id(), reconciled.host_id())
                .await;
        }
        let _ = self.store.delete_runtime_session(execution_id).await;
        Ok(reconciled)
    }

    async fn persist_terminal_transition_with_hold_repair(
        &self,
        current_rec: &ExecutionRecord,
        candidate_rec: &ExecutionRecord,
    ) -> Result<PersistTerminalOutcome, RuntimeStoreError> {
        match self.store.update_execution_run(candidate_rec).await {
            Ok(_) => Ok(PersistTerminalOutcome::Committed),
            Err(err)
                if matches!(
                    err.as_execution_error(),
                    Some(ExecutionError::InconsistentHoldReconciliation)
                ) && current_rec.outcome() == ExecutionOutcome::UnknownHold =>
            {
                // An earlier best-effort `Running | Cancelling -> UnknownHold` persistence failed
                // transiently, so durable storage still holds `Running`/`Cancelling`. Repair by
                // persisting `UnknownHold` first, then committing the reconciled terminal state.
                match self.store.update_execution_run(current_rec).await {
                    Ok(_) => {}
                    Err(hold_err) => {
                        if let Some(ExecutionError::InvalidTransition { from, .. }) =
                            hold_err.as_execution_error()
                            && let Some(store_terminal) = outcome_to_terminal(*from)
                        {
                            return Ok(PersistTerminalOutcome::AlreadyTerminalInStore(
                                store_terminal,
                            ));
                        }
                        return Err(hold_err);
                    }
                }
                match self.store.update_execution_run(candidate_rec).await {
                    Ok(_) => Ok(PersistTerminalOutcome::Committed),
                    Err(retry_err) => {
                        if let Some(ExecutionError::InvalidTransition { from, .. }) =
                            retry_err.as_execution_error()
                            && let Some(store_terminal) = outcome_to_terminal(*from)
                        {
                            return Ok(PersistTerminalOutcome::AlreadyTerminalInStore(
                                store_terminal,
                            ));
                        }
                        Err(retry_err)
                    }
                }
            }
            Err(err) => {
                if let Some(ExecutionError::InvalidTransition { from, .. }) =
                    err.as_execution_error()
                    && let Some(store_terminal) = outcome_to_terminal(*from)
                {
                    return Ok(PersistTerminalOutcome::AlreadyTerminalInStore(
                        store_terminal,
                    ));
                }
                Err(err)
            }
        }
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

    pub(super) async fn cancel_execution_honestly(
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
            match outcome {
                Some(
                    ExecutionOutcome::Completed
                    | ExecutionOutcome::Failed
                    | ExecutionOutcome::Cancelled,
                ) => {
                    return Ok(RuntimeStopVerification::ConfirmedStopped {
                        detail: Some("execution already terminal".to_string()),
                    });
                }
                Some(ExecutionOutcome::Running) => {
                    state.locks.request_cancel(execution_id, scope)?;
                    state.locks.execution(execution_id).cloned()
                }
                Some(ExecutionOutcome::Cancelling | ExecutionOutcome::UnknownHold) => None,
                None => {
                    return Err(ExecutionError::ExecutionNotFound(execution_id.clone()).into());
                }
            }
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
        let runtime_kind = maybe_handle.as_ref().map(|h| h.runtime_kind);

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

        // Account active time AFTER cancel dispatch; if persistence fails transiently, enqueue the
        // delta for retry so neither emergency cancellation nor goal budget accounting is lost.
        self.account_or_enqueue_active_time(execution_id, now).await;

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
                        let note = non_empty_trimmed(
                            detail.clone(),
                            "runtime confirmed stop for held execution",
                        );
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
                            let hold_reason = non_empty_trimmed(
                                detail.clone(),
                                "runtime reported session still running after cancel",
                            );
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
                            let hold_reason = non_empty_trimmed(
                                Some(unknown_reason.clone()),
                                "runtime stop confirmation unknown",
                            );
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

        if let Some(ref rec) = updated_record {
            if became_terminal
                && let Some(kind) = runtime_kind
                && let Ok(adapter) = self.registry.adapter(kind)
            {
                adapter
                    .release_reconciled_slot(execution_id, rec.agent_id(), rec.host_id())
                    .await;
            }
            let _ = self.store.update_execution_run(rec).await;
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
            self.account_or_enqueue_active_time(execution_id, now).await;
            let (finished_record, runtime_kind) = {
                let mut state = self.state.lock().await;
                if is_reattach {
                    state.emit(SupervisorEvent::SessionReattached {
                        execution_id: execution_id.clone(),
                        status: status.clone(),
                    });
                }
                let (elapsed, runtime_kind) = state
                    .sessions
                    .get(execution_id)
                    .map(|s| {
                        (
                            (now - s.started_at).num_seconds().max(0),
                            Some(s.handle.runtime_kind),
                        )
                    })
                    .unwrap_or((0, None));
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
                (state.locks.execution(execution_id).cloned(), runtime_kind)
            };
            if let Some(ref rec) = finished_record {
                if let Some(kind) = runtime_kind
                    && let Ok(adapter) = self.registry.adapter(kind)
                {
                    adapter
                        .release_reconciled_slot(execution_id, rec.agent_id(), rec.host_id())
                        .await;
                }
                self.store.update_execution_run(rec).await?;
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
        if persisted.is_some() {
            self.save_or_mark_session_dirty(execution_id).await;
        }
        Ok(())
    }

    /// Serializes `save_runtime_session` per execution using `session.save_lock` and always
    /// snapshots the latest `durable_accounted_at` watermark so concurrent saves can never
    /// regress persisted state or leave `session_save_dirty == false` when newer state exists.
    pub(super) async fn save_or_mark_session_dirty(&self, execution_id: &ExecutionId) {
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

    async fn account_or_enqueue_active_time(&self, execution_id: &ExecutionId, now: DateTime<Utc>) {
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
            let state = self.state.lock().await;
            let Some(session) = state.sessions.get(execution_id) else {
                return;
            };
            let delta = (now - session.last_accounted_at).num_seconds().max(0);
            (session.org_id.clone(), session.goal_id.clone(), delta)
        };
        let (org_id, goal_id, delta_secs) = snapshot;
        if delta_secs == 0 {
            return;
        }
        let delta = GoalUsage {
            active_secs: delta_secs,
            attempts: 0,
            review_rounds: 0,
        };
        match self
            .store
            .record_goal_usage_delta(&org_id, &goal_id, delta)
            .await
        {
            Ok(_) => {
                let has_session = {
                    let mut state = self.state.lock().await;
                    if let Some(session) = state.sessions.get_mut(execution_id) {
                        if now > session.last_accounted_at {
                            session.last_accounted_at = now;
                        }
                        if now > session.durable_accounted_at {
                            session.durable_accounted_at = now;
                        }
                        true
                    } else {
                        false
                    }
                };
                if has_session {
                    self.save_or_mark_session_dirty(execution_id).await;
                }
            }
            Err(err) => {
                tracing::warn!(
                    execution_id = %execution_id,
                    org_id = %org_id,
                    goal_id = %goal_id,
                    active_secs = delta_secs,
                    error = %err,
                    "failed to persist active-time usage delta; queuing for retry"
                );
                let mut state = self.state.lock().await;
                // Advance ONLY in-memory `last_accounted_at` so concurrent ticks do not
                // double-enqueue; leave `durable_accounted_at` untouched so `runtime_sessions`
                // never persists past durably committed usage!
                if let Some(session) = state.sessions.get_mut(execution_id)
                    && now > session.last_accounted_at
                {
                    session.last_accounted_at = now;
                }
                state.pending_usage_deltas.push(PendingUsageDelta {
                    execution_id: execution_id.clone(),
                    org_id,
                    goal_id,
                    delta,
                    accounted_through: now,
                });
            }
        }
    }

    async fn account_unrecorded_active_time_returning_usage(
        &self,
        execution_id: &ExecutionId,
        now: DateTime<Utc>,
    ) -> Result<GoalUsage, SupervisorError> {
        let accounting_lock = {
            let state = self.state.lock().await;
            state
                .sessions
                .get(execution_id)
                .map(|s| s.accounting_lock.clone())
        };
        let Some(accounting_lock) = accounting_lock else {
            return Ok(GoalUsage::default());
        };
        let _acct_guard = accounting_lock.lock().await;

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

        // Advance both in-memory and durable watermarks ONLY after durable persistence succeeded.
        let has_session = {
            let mut state = self.state.lock().await;
            if let Some(session) = state.sessions.get_mut(execution_id) {
                if now > session.last_accounted_at {
                    session.last_accounted_at = now;
                }
                if now > session.durable_accounted_at {
                    session.durable_accounted_at = now;
                }
                true
            } else {
                false
            }
        };
        if has_session {
            self.save_or_mark_session_dirty(execution_id).await;
        }
        Ok(updated)
    }
}
