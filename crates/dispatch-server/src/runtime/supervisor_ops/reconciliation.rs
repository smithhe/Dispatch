//! Automated and manual `UnknownHold` and stranded `Cancelling` reconciliation.

use dispatch_core::{
    ExecutionError, ExecutionId, ExecutionOutcome, ExecutionRecord, RuntimeKind, StopScope,
    TerminalOutcome,
};

use super::super::supervisor::{
    ConfirmedTerminal, ExecutionSupervisor, SupervisorError, SupervisorEvent,
    UnknownHoldReconciliationReport,
};
use super::super::types::{RuntimeSessionHandle, RuntimeSessionStatus, RuntimeStopVerification};
use super::persistence::{
    PersistTerminalOutcome, build_terminal_candidate_record, non_empty_trimmed,
};

impl ExecutionSupervisor {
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
    /// by [`super::super::types::RuntimeError::AmbiguousLaunch`] where no [`RuntimeSessionHandle`] was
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
}
