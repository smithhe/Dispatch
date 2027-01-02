//! Durable terminal-transition persistence, hold repair, and execution record helpers.

use dispatch_core::{
    ExecutionError, ExecutionOutcome, ExecutionRecord, StopScope, TerminalOutcome,
};

use super::super::store::RuntimeStoreError;
use super::super::supervisor::ExecutionSupervisor;

pub(in crate::runtime) enum PersistTerminalOutcome {
    Committed,
    AlreadyTerminalInStore(TerminalOutcome),
}

pub(super) fn outcome_to_terminal(outcome: ExecutionOutcome) -> Option<TerminalOutcome> {
    match outcome {
        ExecutionOutcome::Completed => Some(TerminalOutcome::Completed),
        ExecutionOutcome::Failed => Some(TerminalOutcome::Failed),
        ExecutionOutcome::Cancelled => Some(TerminalOutcome::Cancelled),
        ExecutionOutcome::Running
        | ExecutionOutcome::Cancelling
        | ExecutionOutcome::UnknownHold => None,
    }
}

pub(super) fn non_empty_trimmed(opt: Option<String>, fallback: &str) -> String {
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

pub(in crate::runtime) fn build_terminal_candidate_record(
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
    pub(in crate::runtime) async fn persist_terminal_transition_with_hold_repair(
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
}
