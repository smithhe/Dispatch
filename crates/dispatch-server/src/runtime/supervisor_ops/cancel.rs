//! Honest single-execution cancellation and runtime stop-verification finalization.

use chrono::{DateTime, Utc};
use dispatch_core::{
    ExecutionError, ExecutionId, ExecutionOutcome, ExecutionRecord, StopScope, TerminalOutcome,
};

use super::super::supervisor::{
    ConfirmedTerminal, ExecutionSupervisor, SupervisorError, SupervisorEvent,
};
use super::super::types::RuntimeStopVerification;
use super::persistence::{
    PersistTerminalOutcome, build_terminal_candidate_record, non_empty_trimmed, outcome_to_terminal,
};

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

impl ExecutionSupervisor {
    pub(in crate::runtime) async fn cancel_execution_honestly(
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

    pub(in crate::runtime) async fn finalize_cancelling_execution(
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
}
