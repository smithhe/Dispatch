//! RAII idempotency reservation guard for in-flight Codex session launches.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use dispatch_core::{AgentId, ExecutionId, RuntimeKind, TicketId};
use tokio::sync::watch;
use zeroize::Zeroizing;

use super::super::types::{RuntimeError, RuntimeSessionHandle, RuntimeSessionStatus};
use super::cache::{
    AmbiguousCodexLaunch, CodexCacheState, CodexLaunchErrorSnapshot, CodexProgressWatermark,
    InFlightCodexOutcome,
};

/// RAII cleanup guard for an in-flight `CodexAdapter::launch` idempotency reservation so error,
/// panic, or future cancellation never leaves concurrent callers wedged or leaks the reservation.
///
/// Tracks `remote_send_attempted` across the `thread/start` / `turn/start` send boundary: if the
/// leader is dropped *before* the remote launch request is sent, the reservation is released and
/// waiters may cleanly take over; if dropped *after* send has started, the reservation transitions
/// to an ambiguous launch record and waiters receive [`RuntimeError::AmbiguousLaunch`] instead of
/// launching a duplicate remote thread.
pub(super) struct CodexLaunchGuard {
    pub(super) cache: Arc<StdMutex<CodexCacheState>>,
    pub(super) execution_id: ExecutionId,
    pub(super) ticket_id: TicketId,
    pub(super) agent_id: AgentId,
    pub(super) idempotency_key: String,
    pub(super) token: u64,
    pub(super) outcome_tx: Option<Arc<watch::Sender<Option<InFlightCodexOutcome>>>>,
    pub(super) remote_send_attempted: Arc<AtomicBool>,
    pub(super) armed: bool,
}

impl CodexLaunchGuard {
    pub(super) fn finish_error(&mut self, err: &RuntimeError) {
        self.armed = false;
        {
            let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if cache
                .in_flight_launches
                .get(&self.idempotency_key)
                .is_some_and(|entry| entry.token == self.token)
            {
                cache.in_flight_launches.remove(&self.idempotency_key);
            }
            if let RuntimeError::AmbiguousLaunch { message, .. } = err {
                cache.ambiguous_launches.insert(
                    self.idempotency_key.clone(),
                    AmbiguousCodexLaunch {
                        execution_id: self.execution_id.clone(),
                        ticket_id: self.ticket_id.clone(),
                        agent_id: self.agent_id.clone(),
                        message: message.clone(),
                    },
                );
            }
        }
        if let Some(tx) = self.outcome_tx.take() {
            let _ = tx.send(Some(InFlightCodexOutcome::Failed(
                CodexLaunchErrorSnapshot::from_error(err),
            )));
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn finish_success(
        &mut self,
        execution_id: ExecutionId,
        thread_id: String,
        turn_id: String,
        latest_turn_items: usize,
        owned_session_secrets: Vec<Zeroizing<String>>,
        handle: RuntimeSessionHandle,
        initial_status: RuntimeSessionStatus,
    ) {
        self.armed = false;
        {
            let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if cache
                .in_flight_launches
                .get(&self.idempotency_key)
                .is_some_and(|entry| entry.token == self.token)
            {
                cache.in_flight_launches.remove(&self.idempotency_key);
            }
            cache.ambiguous_launches.remove(&self.idempotency_key);
            if !owned_session_secrets.is_empty() {
                cache.session_secrets.insert(
                    execution_id,
                    thread_id.clone(),
                    owned_session_secrets,
                    initial_status.is_terminal(),
                );
            }
            if !initial_status.is_terminal() {
                cache
                    .active_turns
                    .insert(thread_id.clone(), turn_id.clone());
                cache.progress_watermarks.insert(
                    thread_id,
                    CodexProgressWatermark {
                        turn_count: 1,
                        latest_turn_id: Some(turn_id),
                        latest_turn_items,
                    },
                );
                cache
                    .idempotency
                    .insert(self.idempotency_key.clone(), handle.clone());
            }
        }
        if let Some(tx) = self.outcome_tx.take() {
            let _ = tx.send(Some(InFlightCodexOutcome::Succeeded {
                handle,
                initial_status,
            }));
        }
    }
}

impl Drop for CodexLaunchGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let sent_remote = self.remote_send_attempted.load(Ordering::SeqCst);
        let ambiguous_msg = if sent_remote {
            Some(
                "codex launch cancelled after remote launch request was sent; remote execution state is ambiguous"
                    .to_string(),
            )
        } else {
            None
        };
        {
            let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if cache
                .in_flight_launches
                .get(&self.idempotency_key)
                .is_some_and(|entry| entry.token == self.token)
            {
                cache.in_flight_launches.remove(&self.idempotency_key);
            }
            if let Some(ref msg) = ambiguous_msg {
                cache.ambiguous_launches.insert(
                    self.idempotency_key.clone(),
                    AmbiguousCodexLaunch {
                        execution_id: self.execution_id.clone(),
                        ticket_id: self.ticket_id.clone(),
                        agent_id: self.agent_id.clone(),
                        message: msg.clone(),
                    },
                );
            }
        }
        if let Some(tx) = self.outcome_tx.take() {
            let outcome = match ambiguous_msg {
                Some(message) => {
                    let err = RuntimeError::AmbiguousLaunch {
                        runtime: RuntimeKind::Codex,
                        message,
                    };
                    InFlightCodexOutcome::Failed(CodexLaunchErrorSnapshot::from_error(&err))
                }
                None => InFlightCodexOutcome::Cancelled,
            };
            let _ = tx.send(Some(outcome));
        }
    }
}
