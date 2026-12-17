//! Execution guardrail evaluation, honest `Stop Ticket` / `Stop Project`, and `UnknownHold` /
//! stranded `Cancelling` reconciliation operations on [`super::ExecutionSupervisor`].

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use dispatch_core::{
    ExecutionError, ExecutionGuardrailStatus, ExecutionId, ExecutionOutcome, ExecutionRecord,
    OrgId, ProjectId, ProjectLimitExceeded, ProjectUsage, RuntimeKind, StopControl, StopScope,
    TerminalOutcome, TicketId,
};

use super::store::RuntimeStoreError;
use super::supervisor::{
    ConfirmedTerminal, ExecutionSupervisor, PendingUsageDelta, SupervisorError, SupervisorEvent,
    SupervisorStopOutcome, UnknownHoldReconciliationReport,
};
use super::types::{
    CheckpointAck, RuntimeSessionHandle, RuntimeSessionStatus, RuntimeStopVerification,
};

pub(super) enum PersistTerminalOutcome {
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

fn terminal_to_stop_verification(
    outcome: TerminalOutcome,
    detail: Option<String>,
) -> RuntimeStopVerification {
    match outcome {
        TerminalOutcome::Completed | TerminalOutcome::Failed => {
            RuntimeStopVerification::AlreadyTerminal { outcome, detail }
        }
        TerminalOutcome::Cancelled => RuntimeStopVerification::ConfirmedStopped { detail },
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

fn merge_stop_scope(a: Option<StopScope>, b: Option<StopScope>) -> Option<StopScope> {
    match (a, b) {
        (Some(StopScope::Project), _) | (_, Some(StopScope::Project)) => Some(StopScope::Project),
        (Some(StopScope::Ticket), _) | (_, Some(StopScope::Ticket)) => Some(StopScope::Ticket),
        (None, None) => None,
    }
}

fn with_upgraded_stop_scope(
    rec: &ExecutionRecord,
    stop_scope: Option<StopScope>,
) -> Result<ExecutionRecord, ExecutionError> {
    let merged = merge_stop_scope(rec.stop_requested(), stop_scope);
    let outcome = if rec.outcome() == ExecutionOutcome::Running && merged.is_some() {
        ExecutionOutcome::Cancelling
    } else {
        rec.outcome()
    };
    ExecutionRecord::from_persisted(
        rec.execution_id().clone(),
        rec.org_id().clone(),
        rec.project_id().clone(),
        rec.ticket_id().clone(),
        rec.ancestor_ticket_ids().to_vec(),
        rec.agent_id().clone(),
        rec.host_id().cloned(),
        outcome,
        merged,
        rec.hold_reason().map(str::to_string),
        rec.reconciliation_note().map(str::to_string),
    )
}

pub(super) fn build_terminal_candidate_record(
    rec: &ExecutionRecord,
    terminal: TerminalOutcome,
    reconciliation_note: Option<String>,
) -> Result<ExecutionRecord, ExecutionError> {
    ExecutionRecord::from_persisted(
        rec.execution_id().clone(),
        rec.org_id().clone(),
        rec.project_id().clone(),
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

    /// Persists `Stop Project`, cancels all affected active runs under `project_id` across all runtimes,
    /// and transitions runs to `Cancelled` ONLY when confirmed stopped. Unconfirmed stops enter
    /// `UnknownHold` retaining ownership locks.
    pub async fn stop_project(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        reason: impl Into<String>,
    ) -> Result<SupervisorStopOutcome, SupervisorError> {
        let control = StopControl::new(StopScope::Project, reason)?;
        self.store
            .set_project_stop(org_id, project_id, &control)
            .await?;

        let report = {
            let mut state = self.state.lock().await;
            state
                .locks
                .stop_project(project_id.clone(), control.reason())?
        };
        self.execute_stop_report(project_id.to_string(), control, report)
            .await
    }

    /// Clears a durable `Stop Ticket` control so future dispatches on `ticket_id` may proceed.
    /// Does not release active or held execution ownership locks.
    pub async fn resume_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<bool, SupervisorError> {
        let cleared_store = self.store.clear_ticket_stop(org_id, ticket_id).await?;
        let cleared_lock = self.clear_ticket_stop_lock(ticket_id).await;
        Ok(cleared_store || cleared_lock)
    }

    /// Clears only the in-memory `Stop Ticket` lock without touching durable storage.
    /// Callers must ensure the durable stop has already been cleared before calling this.
    pub async fn clear_ticket_stop_lock(&self, ticket_id: &TicketId) -> bool {
        let mut state = self.state.lock().await;
        state.locks.resume_ticket(ticket_id)
    }

    /// Clears a durable `Stop Project` control so future dispatches under `project_id` may proceed.
    /// Does not release active or held execution ownership locks.
    pub async fn resume_project(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<bool, SupervisorError> {
        let cleared_store = self.store.clear_project_stop(org_id, project_id).await?;
        let cleared_lock = self.clear_project_stop_lock(project_id).await;
        Ok(cleared_store || cleared_lock)
    }

    /// Clears only the in-memory `Stop Project` lock without touching durable storage.
    /// Callers must ensure the durable stop has already been cleared before calling this.
    pub async fn clear_project_stop_lock(&self, project_id: &ProjectId) -> bool {
        let mut state = self.state.lock().await;
        state.locks.resume_project(project_id)
    }

    /// Re-probes all executions currently in [`ExecutionOutcome::UnknownHold`] or stranded in
    /// [`ExecutionOutcome::Cancelling`] and reconciles them to a confirmed terminal outcome
    /// (releasing ownership locks and adapter-local host/agent occupancy slots) ONLY once the
    /// runtime confirms termination.
    pub async fn reconcile_unknown_holds(
        &self,
    ) -> Result<UnknownHoldReconciliationReport, SupervisorError> {
        let _ = self.flush_pending_usage_deltas().await;

        struct ReconcileEntry {
            exec_id: ExecutionId,
            initial_outcome: ExecutionOutcome,
            maybe_handle: Option<RuntimeSessionHandle>,
            cached_terminal: Option<ConfirmedTerminal>,
            is_prelaunch_rollback: bool,
            stop_requested: Option<StopScope>,
        }

        let entries: Vec<ReconcileEntry> = {
            let state = self.state.lock().await;
            state
                .locks
                .held_executions()
                .into_iter()
                .chain(state.locks.cancelling_executions())
                .map(|rec| {
                    let exec_id = rec.execution_id().clone();
                    let session = state.sessions.get(&exec_id);
                    ReconcileEntry {
                        initial_outcome: rec.outcome(),
                        maybe_handle: session.map(|s| s.handle.clone()),
                        cached_terminal: session.and_then(|s| s.confirmed_terminal.clone()),
                        is_prelaunch_rollback: state.pending_prelaunch_rollbacks.contains(&exec_id),
                        stop_requested: rec.stop_requested(),
                        exec_id,
                    }
                })
                .collect()
        };

        let mut report = UnknownHoldReconciliationReport::default();

        for ReconcileEntry {
            exec_id,
            initial_outcome,
            maybe_handle,
            cached_terminal,
            is_prelaunch_rollback,
            stop_requested,
        } in entries
        {
            let maybe_adapter = maybe_handle
                .as_ref()
                .and_then(|h| self.registry.adapter(h.runtime_kind).ok());

            let confirmed: Option<ConfirmedTerminal> = if is_prelaunch_rollback {
                Some(ConfirmedTerminal {
                    outcome: TerminalOutcome::Failed,
                    note: "pre-launch failed before remote execution started".to_string(),
                    confirmed_at: self.clock.now_utc(),
                })
            } else if let Some(cached) = cached_terminal {
                Some(cached)
            } else {
                let Some(handle) = maybe_handle else {
                    report.still_held.push(exec_id);
                    continue;
                };
                let Some(ref adapter) = maybe_adapter else {
                    report.still_held.push(exec_id);
                    continue;
                };

                if let Some((outcome, exited_at, detail)) =
                    adapter.cached_terminal_outcome(&handle).await
                {
                    let now = self.clock.now_utc();
                    Some(ConfirmedTerminal {
                        outcome,
                        note: non_empty_trimmed(
                            Some(detail),
                            &format!("runtime tombstone confirmed terminal state: {outcome:?}"),
                        ),
                        confirmed_at: exited_at.map(|ts| ts.min(now)).unwrap_or(now),
                    })
                } else {
                    let status = match adapter.reattach(&handle).await {
                        Ok(s) => s,
                        Err(_) => {
                            report.still_held.push(exec_id);
                            continue;
                        }
                    };

                    let observed = if let Some(terminal) = status.to_terminal_outcome() {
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
                            Ok(RuntimeStopVerification::AlreadyTerminal { outcome, detail }) => {
                                Some((
                                    outcome,
                                    non_empty_trimmed(
                                        detail,
                                        &format!(
                                            "runtime confirmed natural terminal state during reconciliation: {outcome:?}"
                                        ),
                                    ),
                                ))
                            }
                            _ => None,
                        }
                    } else {
                        None
                    };
                    observed.map(|(outcome, note)| {
                        let confirmed_at = self.clock.now_utc();
                        ConfirmedTerminal {
                            outcome,
                            note,
                            confirmed_at,
                        }
                    })
                }
            };

            let Some(confirmed) = confirmed else {
                report.still_held.push(exec_id);
                continue;
            };
            let confirmed = {
                let mut state = self.state.lock().await;
                if let Some(session) = state.sessions.get_mut(&exec_id) {
                    session.confirmed_terminal.get_or_insert(confirmed).clone()
                } else {
                    confirmed
                }
            };
            let terminal = confirmed.outcome;
            let note = confirmed.note;
            let now = confirmed.confirmed_at;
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

            {
                let mut state = self.state.lock().await;
                state.pending_prelaunch_rollbacks.remove(&exec_id);
            }
            if let Some(adapter) = maybe_adapter {
                adapter
                    .release_reconciled_slot(&exec_id, rec.agent_id(), rec.host_id())
                    .await;
            }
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
        // Validate `UnknownHold` BEFORE billing active time and prefer any already-cached
        // `confirmed_terminal.confirmed_at` timestamp (clamped to `now`) so invalid calls never
        // bill usage and post-termination hold downtime is never over-billed.
        let now = self.clock.now_utc();
        let effective_now = {
            let state = self.state.lock().await;
            let current = state
                .locks
                .execution(execution_id)
                .ok_or_else(|| ExecutionError::ExecutionNotFound(execution_id.clone()))?;
            if current.outcome() != ExecutionOutcome::UnknownHold {
                return Err(ExecutionError::NotInUnknownHold(
                    execution_id.clone(),
                    current.outcome(),
                )
                .into());
            }
            state
                .sessions
                .get(execution_id)
                .and_then(|s| s.confirmed_terminal.as_ref().map(|c| c.confirmed_at))
                .map(|ts| ts.min(now))
                .unwrap_or(now)
        };
        self.account_or_enqueue_active_time(execution_id, effective_now)
            .await;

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
            state.pending_prelaunch_rollbacks.remove(execution_id);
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

    pub(super) async fn persist_terminal_transition_with_hold_repair(
        &self,
        current_rec: &ExecutionRecord,
        candidate_rec: &ExecutionRecord,
    ) -> Result<PersistTerminalOutcome, RuntimeStoreError> {
        let mut active_current = current_rec.clone();
        let mut active_candidate = candidate_rec.clone();

        for attempt in 0..2 {
            match self
                .try_persist_terminal_once(&active_current, &active_candidate)
                .await
            {
                Ok(outcome) => return Ok(outcome),
                Err(err) if attempt == 0 && err.is_stop_requested_conflict() => {
                    // An external stop-control writer (e.g., linear sync Stop Ticket / Stop Project)
                    // monotonically upgraded `stop_requested` in durable storage while in-memory
                    // `ExecutionLocks` still had a lower/absent stop scope. Reload the persisted
                    // row, monotonically upgrade `stop_requested` in memory and on our records,
                    // and retry so reconciliation/finalization never wedges locks permanently.
                    let Some(persisted) = self
                        .store
                        .get_execution_run(active_current.org_id(), active_current.execution_id())
                        .await?
                    else {
                        return Err(err);
                    };
                    if let Some(store_terminal) = outcome_to_terminal(persisted.outcome()) {
                        return Ok(PersistTerminalOutcome::AlreadyTerminalInStore(
                            store_terminal,
                        ));
                    }
                    let upgraded_scope = merge_stop_scope(
                        persisted.stop_requested(),
                        active_candidate.stop_requested(),
                    );
                    if let Some(scope) = upgraded_scope {
                        let mut state = self.state.lock().await;
                        let _ = state
                            .locks
                            .request_cancel(active_current.execution_id(), scope);
                    }
                    active_current = with_upgraded_stop_scope(&active_current, upgraded_scope)?;
                    active_candidate = if persisted.outcome() == ExecutionOutcome::UnknownHold
                        && active_candidate.hold_reason().is_none()
                    {
                        let terminal =
                            outcome_to_terminal(active_candidate.outcome()).ok_or(err)?;
                        ExecutionRecord::from_persisted(
                            persisted.execution_id().clone(),
                            persisted.org_id().clone(),
                            persisted.project_id().clone(),
                            persisted.ticket_id().clone(),
                            persisted.ancestor_ticket_ids().to_vec(),
                            persisted.agent_id().clone(),
                            persisted.host_id().cloned(),
                            ExecutionOutcome::from(terminal),
                            upgraded_scope,
                            persisted.hold_reason().map(str::to_string),
                            Some(
                                active_candidate
                                    .reconciliation_note()
                                    .map(str::to_string)
                                    .unwrap_or_else(|| {
                                        format!("reconciled terminal outcome {terminal:?}")
                                    }),
                            ),
                        )?
                    } else {
                        with_upgraded_stop_scope(&active_candidate, upgraded_scope)?
                    };
                }
                Err(err) => return Err(err),
            }
        }
        unreachable!("bounded two-attempt persist loop always returns")
    }

    async fn try_persist_terminal_once(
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

    pub(super) fn evaluate_active_project_budget(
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
        let mut already_terminal = Vec::new();
        let mut entered_unknown_hold = Vec::new();

        // Always iterate every affected execution without short-circuiting so a single error
        // never prevents remaining runtimes from receiving emergency cancellation signals.
        for exec_id in affected {
            match self
                .finalize_cancelling_execution(&exec_id, control.reason(), now)
                .await
            {
                Ok(verification) => match verification.confirmed_terminal_outcome() {
                    Some(TerminalOutcome::Cancelled) => {
                        confirmed_cancelled.push(exec_id);
                    }
                    Some(natural @ (TerminalOutcome::Completed | TerminalOutcome::Failed)) => {
                        already_terminal.push((exec_id, natural));
                    }
                    None => {
                        entered_unknown_hold.push(exec_id);
                    }
                },
                Err(_) => {
                    entered_unknown_hold.push(exec_id);
                }
            }
        }

        Ok(SupervisorStopOutcome {
            scope: control.scope(),
            target_id,
            confirmed_cancelled,
            already_terminal,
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
                Some(ExecutionOutcome::Completed) => {
                    return Ok(RuntimeStopVerification::AlreadyTerminal {
                        outcome: TerminalOutcome::Completed,
                        detail: Some("execution already completed".to_string()),
                    });
                }
                Some(ExecutionOutcome::Failed) => {
                    return Ok(RuntimeStopVerification::AlreadyTerminal {
                        outcome: TerminalOutcome::Failed,
                        detail: Some("execution already failed".to_string()),
                    });
                }
                Some(ExecutionOutcome::Cancelled) => {
                    return Ok(RuntimeStopVerification::ConfirmedStopped {
                        detail: Some("execution already cancelled".to_string()),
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
        let (maybe_handle, cached_terminal) = {
            let state = self.state.lock().await;
            let session = state.sessions.get(execution_id);
            (
                session.map(|s| s.handle.clone()),
                session.and_then(|s| s.confirmed_terminal.clone()),
            )
        };
        let runtime_kind = maybe_handle.as_ref().map(|h| h.runtime_kind);

        // If the runtime ALREADY confirmed a terminal outcome (either cached in memory during a
        // prior DB blip or persisted in an adapter-local exit tombstone before a coordinator
        // crash), skip `adapter.cancel` so we preserve natural `Completed`/`Failed` exits and
        // their original confirmation timestamp instead of clobbering to `Cancelled`.
        let persisted_tombstone = if cached_terminal.is_none() {
            if let Some(ref handle) = maybe_handle
                && let Ok(adapter) = self.registry.adapter(handle.runtime_kind)
            {
                adapter
                    .cached_terminal_outcome(handle)
                    .await
                    .map(|(outcome, exited_at, detail)| ConfirmedTerminal {
                        outcome,
                        note: non_empty_trimmed(
                            Some(detail),
                            &format!("runtime tombstone confirmed terminal state: {outcome:?}"),
                        ),
                        confirmed_at: exited_at.map(|ts| ts.min(now)).unwrap_or(now),
                    })
            } else {
                None
            }
        } else {
            None
        };
        let preconfirmed = cached_terminal.or(persisted_tombstone);

        let (verification, confirmed_override) = if let Some(confirmed) = preconfirmed {
            let v = match confirmed.outcome {
                TerminalOutcome::Completed | TerminalOutcome::Failed => {
                    RuntimeStopVerification::AlreadyTerminal {
                        outcome: confirmed.outcome,
                        detail: Some(confirmed.note.clone()),
                    }
                }
                TerminalOutcome::Cancelled => RuntimeStopVerification::ConfirmedStopped {
                    detail: Some(confirmed.note.clone()),
                },
            };
            (v, Some(confirmed))
        } else {
            // Issue `adapter.cancel` FIRST regardless of store/usage-accounting availability so a
            // transient DB outage can NEVER block emergency runtime cancellation.
            let v = match maybe_handle {
                Some(ref handle) => match self.registry.adapter(handle.runtime_kind) {
                    Ok(adapter) => match adapter.cancel(handle, reason).await {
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
                    reason: "no active runtime session handle available to confirm stop"
                        .to_string(),
                },
            };
            let natural_override = match &v {
                RuntimeStopVerification::AlreadyTerminal { outcome, detail } => {
                    let exited_at = if let Some(ref handle) = maybe_handle
                        && let Ok(adapter) = self.registry.adapter(handle.runtime_kind)
                    {
                        adapter
                            .cached_terminal_outcome(handle)
                            .await
                            .and_then(|(_, ts, _)| ts)
                    } else {
                        None
                    };
                    Some(ConfirmedTerminal {
                        outcome: *outcome,
                        note: non_empty_trimmed(
                            detail.clone(),
                            &format!("runtime confirmed natural terminal state: {outcome:?}"),
                        ),
                        confirmed_at: exited_at.map(|ts| ts.min(now)).unwrap_or(now),
                    })
                }
                _ => None,
            };
            (v, natural_override)
        };

        let confirmed_stop_detail = match &verification {
            RuntimeStopVerification::ConfirmedStopped { detail } => {
                Some((TerminalOutcome::Cancelled, detail.clone()))
            }
            RuntimeStopVerification::AlreadyTerminal { outcome, detail } => {
                Some((*outcome, detail.clone()))
            }
            RuntimeStopVerification::StillRunning { .. }
            | RuntimeStopVerification::Unknown { .. } => None,
        };
        if let Some((verification_outcome, detail)) = confirmed_stop_detail {
            // Atomically resolve the winning `ConfirmedTerminal` BEFORE accounting active time or
            // building the candidate DB record so a concurrent `poll_execution` that already
            // recorded `Completed`/`Failed` is preserved consistently across both usage billing
            // and persisted outcome.
            let fallback_confirmed = confirmed_override.unwrap_or_else(|| ConfirmedTerminal {
                outcome: verification_outcome,
                note: non_empty_trimmed(detail, "runtime confirmed stop for held execution"),
                confirmed_at: now,
            });
            let confirmed = {
                let mut state = self.state.lock().await;
                if let Some(session) = state.sessions.get_mut(execution_id) {
                    session
                        .confirmed_terminal
                        .get_or_insert(fallback_confirmed)
                        .clone()
                } else {
                    fallback_confirmed
                }
            };
            let target_outcome = confirmed.outcome;
            let note = confirmed.note;
            let effective_now = confirmed.confirmed_at;

            // Account active time AFTER cancel dispatch using the winning confirmation timestamp;
            // if persistence fails transiently, enqueue the delta for retry so neither emergency
            // cancellation nor project budget accounting is lost.
            self.account_or_enqueue_active_time(execution_id, effective_now)
                .await;

            enum CancelCandidate {
                Ready(Box<(ExecutionRecord, ExecutionRecord)>),
                AlreadyFinalized(TerminalOutcome),
                Missing,
            }

            let candidate = {
                let mut state = self.state.lock().await;
                let current_rec = state.locks.execution(execution_id).cloned();
                match current_rec.as_ref().map(ExecutionRecord::outcome) {
                    Some(ExecutionOutcome::Completed) => {
                        state.sessions.remove(execution_id);
                        state.idempotency_to_exec.retain(|_, id| id != execution_id);
                        CancelCandidate::AlreadyFinalized(TerminalOutcome::Completed)
                    }
                    Some(ExecutionOutcome::Failed) => {
                        state.sessions.remove(execution_id);
                        state.idempotency_to_exec.retain(|_, id| id != execution_id);
                        CancelCandidate::AlreadyFinalized(TerminalOutcome::Failed)
                    }
                    Some(ExecutionOutcome::Cancelled) => {
                        state.sessions.remove(execution_id);
                        state.idempotency_to_exec.retain(|_, id| id != execution_id);
                        CancelCandidate::AlreadyFinalized(TerminalOutcome::Cancelled)
                    }
                    Some(ExecutionOutcome::UnknownHold) => {
                        let cur = current_rec.unwrap();
                        let cand = build_terminal_candidate_record(
                            &cur,
                            target_outcome,
                            Some(note.clone()),
                        )?;
                        CancelCandidate::Ready(Box::new((cur, cand)))
                    }
                    Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling) => {
                        let cur = current_rec.unwrap();
                        let cand = build_terminal_candidate_record(&cur, target_outcome, None)?;
                        CancelCandidate::Ready(Box::new((cur, cand)))
                    }
                    None => CancelCandidate::Missing,
                }
            };

            let (current_rec, candidate_rec) = match candidate {
                CancelCandidate::Ready(pair) => *pair,
                CancelCandidate::AlreadyFinalized(existing_terminal) => {
                    let _ = self.store.delete_runtime_session(execution_id).await;
                    return Ok(terminal_to_stop_verification(existing_terminal, Some(note)));
                }
                CancelCandidate::Missing => {
                    let _ = self.store.delete_runtime_session(execution_id).await;
                    return Ok(terminal_to_stop_verification(target_outcome, Some(note)));
                }
            };

            // Persist terminal transition FIRST (self-healing if an earlier UnknownHold write
            // failed transiently) so a DB error never releases locks while leaving PostgreSQL
            // unique active-lock indexes wedged. On transient DB error, move in-memory state to
            // `UnknownHold` (best-effort persisting `UnknownHold` as well) and keep cached
            // `confirmed_terminal` so retry commits without re-probing a cleaned-up transport.
            let effective_terminal = match self
                .persist_terminal_transition_with_hold_repair(&current_rec, &candidate_rec)
                .await
            {
                Ok(PersistTerminalOutcome::Committed) => target_outcome,
                Ok(PersistTerminalOutcome::AlreadyTerminalInStore(t)) => t,
                Err(err) => {
                    tracing::warn!(
                        execution_id = %execution_id,
                        error = %err,
                        "failed to persist confirmed stop outcome; transitioning to UnknownHold for reconciliation retry"
                    );
                    let hold_rec = {
                        let mut state = self.state.lock().await;
                        if matches!(
                            state
                                .locks
                                .execution(execution_id)
                                .map(ExecutionRecord::outcome),
                            Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling)
                        ) {
                            let hold_reason =
                                format!("confirmed stop pending durable persistence: {err}");
                            if state
                                .locks
                                .mark_unknown_hold(execution_id, hold_reason.clone())
                                .is_ok()
                            {
                                state.emit(SupervisorEvent::ExecutionEnteredUnknownHold {
                                    execution_id: execution_id.clone(),
                                    reason: hold_reason,
                                });
                                state.locks.execution(execution_id).cloned()
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    };
                    if let Some(rec) = hold_rec {
                        let _ = self.store.update_execution_run(&rec).await;
                    }
                    return Err(err.into());
                }
            };

            let finalized_rec = {
                let mut state = self.state.lock().await;
                match state
                    .locks
                    .execution(execution_id)
                    .map(ExecutionRecord::outcome)
                {
                    Some(ExecutionOutcome::UnknownHold) => {
                        state.locks.reconcile_hold(
                            execution_id,
                            effective_terminal,
                            note.clone(),
                        )?;
                        state.sessions.remove(execution_id);
                        state.idempotency_to_exec.retain(|_, id| id != execution_id);
                        state.emit(SupervisorEvent::ExecutionReconciled {
                            execution_id: execution_id.clone(),
                            outcome: effective_terminal,
                            note: note.clone(),
                        });
                        state.locks.execution(execution_id).cloned()
                    }
                    Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling) => {
                        let elapsed = state
                            .sessions
                            .get(execution_id)
                            .map(|s| (effective_now - s.started_at).num_seconds().max(0))
                            .unwrap_or(0);
                        state.locks.finish(execution_id, effective_terminal)?;
                        state.sessions.remove(execution_id);
                        state.idempotency_to_exec.retain(|_, id| id != execution_id);
                        state.emit(SupervisorEvent::ExecutionFinished {
                            execution_id: execution_id.clone(),
                            outcome: effective_terminal,
                            elapsed_active_secs: elapsed,
                        });
                        state.locks.execution(execution_id).cloned()
                    }
                    _ => {
                        state.sessions.remove(execution_id);
                        state.idempotency_to_exec.retain(|_, id| id != execution_id);
                        state.locks.execution(execution_id).cloned()
                    }
                }
            };

            if let Some(ref rec) = finalized_rec
                && let Some(kind) = runtime_kind
                && let Ok(adapter) = self.registry.adapter(kind)
            {
                adapter
                    .release_reconciled_slot(execution_id, rec.agent_id(), rec.host_id())
                    .await;
            }
            let _ = self.store.delete_runtime_session(execution_id).await;
            return Ok(terminal_to_stop_verification(
                effective_terminal,
                Some(note),
            ));
        }

        // Account active time for unconfirmed stops without billing past any already-cached
        // terminal confirmation timestamp.
        let unconfirmed_account_at = {
            let state = self.state.lock().await;
            state
                .sessions
                .get(execution_id)
                .and_then(|s| s.confirmed_terminal.as_ref().map(|c| c.confirmed_at))
                .unwrap_or(now)
        };
        self.account_or_enqueue_active_time(execution_id, unconfirmed_account_at)
            .await;

        // Unconfirmed stop (`StillRunning` or `Unknown`): transition to `UnknownHold` while
        // retaining ownership locks and session tracking for reconciliation, unless a concurrent
        // task already finalized the execution to a terminal state.
        let (already_terminal, hold_record) = {
            let mut state = self.state.lock().await;
            match state
                .locks
                .execution(execution_id)
                .map(ExecutionRecord::outcome)
            {
                Some(
                    outcome @ (ExecutionOutcome::Completed
                    | ExecutionOutcome::Failed
                    | ExecutionOutcome::Cancelled),
                ) => {
                    state.sessions.remove(execution_id);
                    state.idempotency_to_exec.retain(|_, id| id != execution_id);
                    (outcome_to_terminal(outcome), None)
                }
                Some(ExecutionOutcome::UnknownHold) => {
                    (None, state.locks.execution(execution_id).cloned())
                }
                Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling) => {
                    let hold_reason = match &verification {
                        RuntimeStopVerification::StillRunning { detail } => non_empty_trimmed(
                            detail.clone(),
                            "runtime reported session still running after cancel",
                        ),
                        RuntimeStopVerification::Unknown {
                            reason: unknown_reason,
                        } => non_empty_trimmed(
                            Some(unknown_reason.clone()),
                            "runtime stop confirmation unknown",
                        ),
                        RuntimeStopVerification::ConfirmedStopped { .. }
                        | RuntimeStopVerification::AlreadyTerminal { .. } => unreachable!(),
                    };
                    state
                        .locks
                        .mark_unknown_hold(execution_id, hold_reason.clone())?;
                    state.emit(SupervisorEvent::ExecutionEnteredUnknownHold {
                        execution_id: execution_id.clone(),
                        reason: hold_reason,
                    });
                    (None, state.locks.execution(execution_id).cloned())
                }
                None => (None, None),
            }
        };

        if let Some(existing_terminal) = already_terminal {
            let _ = self.store.delete_runtime_session(execution_id).await;
            return Ok(terminal_to_stop_verification(
                existing_terminal,
                Some(format!(
                    "execution already finalized concurrently as {existing_terminal:?}"
                )),
            ));
        }
        if let Some(ref rec) = hold_record {
            let _ = self.store.update_execution_run(rec).await;
        }
        Ok(verification)
    }

    pub(super) async fn apply_observed_status(
        &self,
        execution_id: &ExecutionId,
        status: &RuntimeSessionStatus,
        is_reattach: bool,
    ) -> Result<(), SupervisorError> {
        self.apply_observed_status_at(execution_id, status, is_reattach, None)
            .await
    }

    pub(super) async fn apply_observed_status_at(
        &self,
        execution_id: &ExecutionId,
        status: &RuntimeSessionStatus,
        is_reattach: bool,
        confirmed_at_override: Option<DateTime<Utc>>,
    ) -> Result<(), SupervisorError> {
        let wall_now = self.clock.now_utc();
        let now = confirmed_at_override
            .map(|ts| ts.min(wall_now))
            .unwrap_or(wall_now);
        if let Some(terminal) = status.to_terminal_outcome() {
            let (resolved_outcome, effective_now, note, candidate) = {
                let mut state = self.state.lock().await;
                let default_note = format!("runtime confirmed terminal status {terminal:?}");
                let (resolved_outcome, effective_now, note) =
                    if let Some(session) = state.sessions.get_mut(execution_id) {
                        let entry = session.confirmed_terminal.get_or_insert(ConfirmedTerminal {
                            outcome: terminal,
                            note: default_note,
                            confirmed_at: now,
                        });
                        (entry.outcome, entry.confirmed_at, entry.note.clone())
                    } else {
                        (terminal, now, default_note)
                    };
                let current_rec = state.locks.execution(execution_id).cloned();
                let candidate = match current_rec.as_ref().map(ExecutionRecord::outcome) {
                    Some(ExecutionOutcome::UnknownHold) => {
                        let cur = current_rec.unwrap();
                        let cand = build_terminal_candidate_record(
                            &cur,
                            resolved_outcome,
                            Some(note.clone()),
                        )?;
                        Some((cur, cand))
                    }
                    Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling) => {
                        let cur = current_rec.unwrap();
                        let cand = build_terminal_candidate_record(&cur, resolved_outcome, None)?;
                        Some((cur, cand))
                    }
                    _ => {
                        state.sessions.remove(execution_id);
                        state.idempotency_to_exec.retain(|_, id| id != execution_id);
                        return Ok(());
                    }
                };
                (resolved_outcome, effective_now, note, candidate)
            };

            self.account_or_enqueue_active_time(execution_id, effective_now)
                .await;

            let Some((current_rec, candidate_rec)) = candidate else {
                return Ok(());
            };

            // Persist terminal transition FIRST (self-healing if an earlier UnknownHold write
            // failed transiently) before releasing locks, sessions, or adapter occupancy. On
            // transient DB error, transition in-memory `Running | Cancelling` locks to
            // `UnknownHold` (best-effort persisting `UnknownHold` as well) so
            // `reconcile_unknown_holds` picks up the cached outcome and `tick_all` stops ticking
            // the exited session.
            let effective_terminal = match self
                .persist_terminal_transition_with_hold_repair(&current_rec, &candidate_rec)
                .await
            {
                Ok(PersistTerminalOutcome::Committed) => resolved_outcome,
                Ok(PersistTerminalOutcome::AlreadyTerminalInStore(t)) => t,
                Err(err) => {
                    tracing::warn!(
                        execution_id = %execution_id,
                        error = %err,
                        "failed to persist observed terminal outcome; transitioning to UnknownHold for reconciliation retry"
                    );
                    let hold_rec = {
                        let mut state = self.state.lock().await;
                        if matches!(
                            state
                                .locks
                                .execution(execution_id)
                                .map(ExecutionRecord::outcome),
                            Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling)
                        ) {
                            let hold_reason = format!(
                                "confirmed terminal status pending durable persistence: {err}"
                            );
                            if state
                                .locks
                                .mark_unknown_hold(execution_id, hold_reason.clone())
                                .is_ok()
                            {
                                state.emit(SupervisorEvent::ExecutionEnteredUnknownHold {
                                    execution_id: execution_id.clone(),
                                    reason: hold_reason,
                                });
                                state.locks.execution(execution_id).cloned()
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    };
                    if let Some(rec) = hold_rec {
                        let _ = self.store.update_execution_run(&rec).await;
                    }
                    return Err(err.into());
                }
            };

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
                            (effective_now - s.started_at).num_seconds().max(0),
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
                        state
                            .locks
                            .reconcile_hold(execution_id, effective_terminal, note)?;
                    }
                    Some(ExecutionOutcome::Running | ExecutionOutcome::Cancelling) => {
                        state.locks.finish(execution_id, effective_terminal)?;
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
                    outcome: effective_terminal,
                    elapsed_active_secs: elapsed,
                });
                (state.locks.execution(execution_id).cloned(), runtime_kind)
            };
            if let Some(ref rec) = finished_record
                && let Some(kind) = runtime_kind
                && let Ok(adapter) = self.registry.adapter(kind)
            {
                adapter
                    .release_reconciled_slot(execution_id, rec.agent_id(), rec.host_id())
                    .await;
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

    async fn account_unrecorded_active_time_returning_usage(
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
