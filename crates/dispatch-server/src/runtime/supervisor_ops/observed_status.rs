//! Observed runtime session status application for polls, heartbeats, and reattaches.

use chrono::{DateTime, Utc};
use dispatch_core::{ExecutionId, ExecutionOutcome, ExecutionRecord};

use super::super::supervisor::{
    ConfirmedTerminal, ExecutionSupervisor, SupervisorError, SupervisorEvent,
};
use super::super::types::RuntimeSessionStatus;
use super::persistence::{PersistTerminalOutcome, build_terminal_candidate_record};

impl ExecutionSupervisor {
    pub(in crate::runtime) async fn apply_observed_status(
        &self,
        execution_id: &ExecutionId,
        status: &RuntimeSessionStatus,
        is_reattach: bool,
    ) -> Result<(), SupervisorError> {
        self.apply_observed_status_at(execution_id, status, is_reattach, None)
            .await
    }

    pub(in crate::runtime) async fn apply_observed_status_at(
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
}
