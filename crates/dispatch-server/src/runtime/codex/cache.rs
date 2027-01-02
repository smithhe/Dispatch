//! Consolidated in-memory idempotency, turn-progress, and launch-reservation cache state.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use dispatch_core::{AgentId, ExecutionId, RuntimeKind, TicketId};
use tokio::sync::watch;

use super::super::types::{RuntimeError, RuntimeSessionHandle, RuntimeSessionStatus};
use super::protocol::CodexThreadWire;
use super::secrets::SessionSecretCache;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CodexProgressWatermark {
    pub(super) turn_count: usize,
    pub(super) latest_turn_id: Option<String>,
    pub(super) latest_turn_items: usize,
}

impl CodexProgressWatermark {
    pub(super) fn from_thread(thread: &CodexThreadWire) -> Self {
        let latest = thread.turns.last();
        Self {
            turn_count: thread.turns.len(),
            latest_turn_id: latest.map(|t| t.id.clone()),
            latest_turn_items: latest.map(|t| t.items.len()).unwrap_or(0),
        }
    }
}

#[derive(Debug, Clone)]
pub(super) enum CodexLaunchErrorSnapshot {
    InvalidConfig {
        field: &'static str,
        reason: String,
    },
    InvalidRequest {
        reason: String,
    },
    RuntimeMismatch {
        expected: RuntimeKind,
        actual: RuntimeKind,
    },
    AdapterNotRegistered(RuntimeKind),
    AgentOccupied {
        agent_id: AgentId,
        held_by: ExecutionId,
    },
    SessionNotFound {
        session_id: String,
    },
    Transport {
        runtime: RuntimeKind,
        message: String,
    },
    AmbiguousLaunch {
        runtime: RuntimeKind,
        message: String,
    },
    Protocol {
        runtime: RuntimeKind,
        message: String,
    },
    HttpStatus {
        runtime: RuntimeKind,
        status: u16,
        message: String,
    },
    ResponseTooLarge {
        runtime: RuntimeKind,
        max_bytes: usize,
    },
    Timeout {
        runtime: RuntimeKind,
        operation: &'static str,
    },
}

impl CodexLaunchErrorSnapshot {
    pub(super) fn from_error(err: &RuntimeError) -> Self {
        match err {
            RuntimeError::InvalidConfig { field, reason } => Self::InvalidConfig {
                field,
                reason: reason.clone(),
            },
            RuntimeError::InvalidRequest { reason } => Self::InvalidRequest {
                reason: reason.clone(),
            },
            RuntimeError::RuntimeMismatch { expected, actual } => Self::RuntimeMismatch {
                expected: *expected,
                actual: *actual,
            },
            RuntimeError::AdapterNotRegistered(kind) => Self::AdapterNotRegistered(*kind),
            RuntimeError::AgentOccupied { agent_id, held_by } => Self::AgentOccupied {
                agent_id: agent_id.clone(),
                held_by: held_by.clone(),
            },
            RuntimeError::SessionNotFound { session_id } => Self::SessionNotFound {
                session_id: session_id.clone(),
            },
            RuntimeError::Transport { runtime, message } => Self::Transport {
                runtime: *runtime,
                message: message.clone(),
            },
            RuntimeError::AmbiguousLaunch { runtime, message } => Self::AmbiguousLaunch {
                runtime: *runtime,
                message: message.clone(),
            },
            RuntimeError::Protocol { runtime, message } => Self::Protocol {
                runtime: *runtime,
                message: message.clone(),
            },
            RuntimeError::HttpStatus {
                runtime,
                status,
                message,
            } => Self::HttpStatus {
                runtime: *runtime,
                status: *status,
                message: message.clone(),
            },
            RuntimeError::ResponseTooLarge { runtime, max_bytes } => Self::ResponseTooLarge {
                runtime: *runtime,
                max_bytes: *max_bytes,
            },
            RuntimeError::Timeout { runtime, operation } => Self::Timeout {
                runtime: *runtime,
                operation,
            },
        }
    }

    pub(super) fn into_error(self) -> RuntimeError {
        match self {
            Self::InvalidConfig { field, reason } => RuntimeError::InvalidConfig { field, reason },
            Self::InvalidRequest { reason } => RuntimeError::InvalidRequest { reason },
            Self::RuntimeMismatch { expected, actual } => {
                RuntimeError::RuntimeMismatch { expected, actual }
            }
            Self::AdapterNotRegistered(kind) => RuntimeError::AdapterNotRegistered(kind),
            Self::AgentOccupied { agent_id, held_by } => {
                RuntimeError::AgentOccupied { agent_id, held_by }
            }
            Self::SessionNotFound { session_id } => RuntimeError::SessionNotFound { session_id },
            Self::Transport { runtime, message } => RuntimeError::Transport { runtime, message },
            Self::AmbiguousLaunch { runtime, message } => {
                RuntimeError::AmbiguousLaunch { runtime, message }
            }
            Self::Protocol { runtime, message } => RuntimeError::Protocol { runtime, message },
            Self::HttpStatus {
                runtime,
                status,
                message,
            } => RuntimeError::HttpStatus {
                runtime,
                status,
                message,
            },
            Self::ResponseTooLarge { runtime, max_bytes } => {
                RuntimeError::ResponseTooLarge { runtime, max_bytes }
            }
            Self::Timeout { runtime, operation } => RuntimeError::Timeout { runtime, operation },
        }
    }
}

#[derive(Debug, Clone)]
pub(super) enum InFlightCodexOutcome {
    Succeeded {
        handle: RuntimeSessionHandle,
        initial_status: RuntimeSessionStatus,
    },
    Failed(CodexLaunchErrorSnapshot),
    Cancelled,
}

pub(super) struct InFlightCodexLaunch {
    pub(super) token: u64,
    pub(super) execution_id: ExecutionId,
    pub(super) ticket_id: TicketId,
    pub(super) agent_id: AgentId,
    pub(super) tx: Arc<watch::Sender<Option<InFlightCodexOutcome>>>,
}

#[derive(Debug, Clone)]
pub(super) struct AmbiguousCodexLaunch {
    pub(super) execution_id: ExecutionId,
    pub(super) ticket_id: TicketId,
    pub(super) agent_id: AgentId,
    pub(super) message: String,
}

/// Consolidated non-I/O in-memory cache state for [`crate::runtime::codex::CodexAdapter`], guarded
/// by a single mutex so reference-count checks and cache updates across `launch`,
/// `on_session_rehydrated`, `clear_thread_caches`, and `release_reconciled_slot` are strictly
/// atomic.
#[derive(Default)]
pub(super) struct CodexCacheState {
    pub(super) idempotency: HashMap<String, RuntimeSessionHandle>,
    pub(super) in_flight_launches: HashMap<String, InFlightCodexLaunch>,
    pub(super) ambiguous_launches: HashMap<String, AmbiguousCodexLaunch>,
    pub(super) next_launch_token: u64,
    pub(super) active_turns: HashMap<String, String>,
    pub(super) progress_watermarks: HashMap<String, CodexProgressWatermark>,
    pub(super) notified_threads: HashSet<String>,
    pub(super) session_secrets: SessionSecretCache,
}

impl CodexCacheState {
    pub(super) fn is_session_actively_tracked(&self, session_id: &str) -> bool {
        self.idempotency
            .values()
            .any(|h| h.session_id == session_id)
            || self.session_secrets.has_active_session(session_id)
    }

    pub(super) fn clear_thread_caches(&mut self, handle: &RuntimeSessionHandle) {
        if self
            .idempotency
            .get(&handle.idempotency_key)
            .is_some_and(|existing| {
                existing.execution_id == handle.execution_id
                    && existing.session_id == handle.session_id
            })
        {
            self.idempotency.remove(&handle.idempotency_key);
        }
        self.session_secrets
            .retire(&handle.execution_id, &handle.session_id);
        if !self.is_session_actively_tracked(&handle.session_id) {
            self.active_turns.remove(&handle.session_id);
            self.progress_watermarks.remove(&handle.session_id);
            self.notified_threads.remove(&handle.session_id);
        }
    }

    pub(super) fn release_reconciled_slot(&mut self, execution_id: &ExecutionId) {
        let mut touched_sessions = HashSet::new();
        self.idempotency.retain(|_, handle| {
            let keep = &handle.execution_id != execution_id;
            if !keep {
                touched_sessions.insert(handle.session_id.clone());
            }
            keep
        });
        self.ambiguous_launches
            .retain(|_, entry| &entry.execution_id != execution_id);
        for sid in self.session_secrets.remove_by_execution(execution_id) {
            touched_sessions.insert(sid);
        }
        for sid in touched_sessions {
            if !self.is_session_actively_tracked(&sid) {
                self.active_turns.remove(&sid);
                self.progress_watermarks.remove(&sid);
                self.notified_threads.remove(&sid);
            }
        }
    }
}
