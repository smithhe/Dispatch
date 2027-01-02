//! Codex native context compaction state tracker backed by `dispatch_kernels::runtime::codex_compact`.

use std::collections::HashMap;

use dispatch_kernels::runtime::codex_compact::{
    self as kernel_compact, CodexCompactMachine, CompactErrorId, CompactErrorKind,
    CompactEvent as KernelCompactEvent, CompactExitResolution, CompactTokenUsage,
    CompactTransportResolution, CompactTurnOutcome, TurnKey,
};

use super::super::types::ChatProviderError;

pub(in crate::runtime::chat_provider) const MAX_PRE_ACK_COMPACT_EVENTS: usize =
    kernel_compact::DEFAULT_PRE_ACK_QUEUE_CAPACITY;
pub(in crate::runtime::chat_provider) const MAX_TRACKED_COMPACT_TURNS: usize =
    kernel_compact::DEFAULT_TRACKED_TURNS_CAPACITY;

#[derive(Debug, Clone)]
pub(in crate::runtime::chat_provider) enum CompactEvent {
    TurnStarted(String),
    CompactionItem {
        turn_id: Option<String>,
        completed: bool,
    },
    ThreadCompacted(Option<String>),
    TokenUsage {
        turn_id: Option<String>,
        usage: (u64, Option<u64>),
    },
    TurnOutcome {
        turn_id: Option<String>,
        outcome: Result<(), ChatProviderError>,
    },
}

const MAX_COMPACT_ID_ALLOC_PROBES: usize =
    MAX_PRE_ACK_COMPACT_EVENTS + MAX_TRACKED_COMPACT_TURNS + 16;

pub(in crate::runtime::chat_provider) struct CodexCompactTracker {
    pub(in crate::runtime::chat_provider) core:
        Box<CodexCompactMachine<MAX_PRE_ACK_COMPACT_EVENTS, MAX_TRACKED_COMPACT_TURNS>>,
    pub(in crate::runtime::chat_provider) turns: HashMap<String, TurnKey>,
    pub(in crate::runtime::chat_provider) next_turn_key: u32,
    pub(in crate::runtime::chat_provider) errors: HashMap<CompactErrorId, ChatProviderError>,
    pub(in crate::runtime::chat_provider) next_error_id: u32,
    adapter_failure: Option<ChatProviderError>,
}

impl Default for CodexCompactTracker {
    fn default() -> Self {
        Self {
            core: Box::new(CodexCompactMachine::new()),
            turns: HashMap::new(),
            next_turn_key: 1,
            errors: HashMap::new(),
            next_error_id: 1,
            adapter_failure: None,
        }
    }
}

impl CodexCompactTracker {
    fn next_nonzero_u32(val: u32) -> u32 {
        match val.wrapping_add(1) {
            0 => 1,
            next => next,
        }
    }

    fn is_turn_key_occupied(&self, key: TurnKey) -> bool {
        self.core.is_key_live(key) || self.turns.values().any(|&existing| existing == key)
    }

    fn is_error_id_occupied(&self, id: CompactErrorId) -> bool {
        self.core.is_error_id_live(id) || self.errors.contains_key(&id)
    }

    fn peek_free_turn_key_with_probes(&self, max_probes: usize) -> Option<TurnKey> {
        let mut candidate = self.next_turn_key.max(1);
        for _ in 0..max_probes {
            let key = TurnKey(candidate);
            if !self.is_turn_key_occupied(key) {
                return Some(key);
            }
            candidate = Self::next_nonzero_u32(candidate);
        }
        None
    }

    pub(in crate::runtime::chat_provider) fn intern_turn_id_with_probes(
        &mut self,
        id: String,
        max_probes: usize,
    ) -> Option<TurnKey> {
        if let Some(&key) = self.turns.get(&id) {
            return Some(key);
        }
        let key = self.peek_free_turn_key_with_probes(max_probes)?;
        self.next_turn_key = Self::next_nonzero_u32(key.0);
        self.turns.insert(id, key);
        Some(key)
    }

    fn intern_turn_id(&mut self, id: String) -> Option<TurnKey> {
        self.intern_turn_id_with_probes(id, MAX_COMPACT_ID_ALLOC_PROBES)
    }

    pub(in crate::runtime::chat_provider) fn store_error_with_probes(
        &mut self,
        err: ChatProviderError,
        max_probes: usize,
    ) -> Option<CompactErrorId> {
        let mut candidate = self.next_error_id.max(1);
        for _ in 0..max_probes {
            let id = CompactErrorId(candidate);
            if !self.is_error_id_occupied(id) {
                self.next_error_id = Self::next_nonzero_u32(candidate);
                self.errors.insert(id, err);
                return Some(id);
            }
            candidate = Self::next_nonzero_u32(candidate);
        }
        None
    }

    fn store_error(&mut self, err: ChatProviderError) -> Option<CompactErrorId> {
        self.store_error_with_probes(err, MAX_COMPACT_ID_ALLOC_PROBES)
    }

    pub(in crate::runtime::chat_provider) fn latch_id_exhaustion_failure(
        &mut self,
        kind: &'static str,
    ) -> Option<Result<(), ChatProviderError>> {
        let err = ChatProviderError::Unavailable {
            reason: format!("codex compaction {kind} allocator exhausted"),
            retryable: true,
        };
        self.adapter_failure = Some(err.clone());
        Some(Err(err))
    }

    fn prune_dead_entries(&mut self) {
        self.turns.retain(|_, key| self.core.is_key_live(*key));
        self.errors.retain(|id, _| self.core.is_error_id_live(*id));
    }

    fn materialize_error(&self, kind: CompactErrorKind) -> ChatProviderError {
        match kind {
            CompactErrorKind::ProviderFailure(id) => {
                self.errors
                    .get(&id)
                    .cloned()
                    .unwrap_or_else(|| ChatProviderError::Unavailable {
                        reason: "codex compaction turn failed".to_string(),
                        retryable: true,
                    })
            }
            CompactErrorKind::PreAckQueueOverflow => ChatProviderError::Unavailable {
                reason: "codex compaction pre-ack event queue overflowed".to_string(),
                retryable: true,
            },
            CompactErrorKind::TurnTableOverflow => ChatProviderError::Unavailable {
                reason: "codex compaction tracked-turn limit exceeded".to_string(),
                retryable: true,
            },
        }
    }

    pub(in crate::runtime::chat_provider) fn on_event(
        &mut self,
        ev: CompactEvent,
    ) -> Option<Result<(), ChatProviderError>> {
        if self.adapter_failure.is_some() || self.core.terminal().is_some() {
            return None;
        }
        let kernel_ev = match ev {
            CompactEvent::TurnStarted(id) => {
                let Some(key) = self.intern_turn_id(id) else {
                    return self.latch_id_exhaustion_failure("turn key");
                };
                KernelCompactEvent::TurnStarted(key)
            }
            CompactEvent::CompactionItem { turn_id, completed } => {
                let key = match turn_id {
                    Some(id) => match self.intern_turn_id(id) {
                        Some(k) => Some(k),
                        None => return self.latch_id_exhaustion_failure("turn key"),
                    },
                    None => None,
                };
                KernelCompactEvent::CompactionItem {
                    turn_id: key,
                    completed,
                }
            }
            CompactEvent::ThreadCompacted(turn_id) => {
                let key = match turn_id {
                    Some(id) => match self.intern_turn_id(id) {
                        Some(k) => Some(k),
                        None => return self.latch_id_exhaustion_failure("turn key"),
                    },
                    None => None,
                };
                KernelCompactEvent::ThreadCompacted(key)
            }
            CompactEvent::TokenUsage { turn_id, usage } => {
                let key = match turn_id {
                    Some(id) => {
                        if let Some(&existing) = self.turns.get(&id) {
                            Some(existing)
                        } else if let Some(candidate) =
                            self.peek_free_turn_key_with_probes(MAX_COMPACT_ID_ALLOC_PROBES)
                            && self.core.should_accept_telemetry_for(Some(candidate))
                        {
                            self.intern_turn_id(id)
                        } else {
                            None
                        }
                    }
                    None => None,
                };
                KernelCompactEvent::TokenUsage {
                    turn_id: key,
                    usage: CompactTokenUsage {
                        used_tokens: usage.0,
                        max_tokens: usage.1,
                    },
                }
            }
            CompactEvent::TurnOutcome { turn_id, outcome } => {
                let turn_key = match turn_id {
                    Some(id) => match self.intern_turn_id(id) {
                        Some(k) => Some(k),
                        None => return self.latch_id_exhaustion_failure("turn key"),
                    },
                    None => None,
                };
                let kernel_outcome = match outcome {
                    Ok(()) => CompactTurnOutcome::Ok,
                    Err(err) => match self.store_error(err) {
                        Some(err_id) => CompactTurnOutcome::Err(err_id),
                        None => return self.latch_id_exhaustion_failure("error id"),
                    },
                };
                KernelCompactEvent::TurnOutcome {
                    turn_id: turn_key,
                    outcome: kernel_outcome,
                }
            }
        };
        let res = self.core.on_event(kernel_ev);
        self.prune_dead_entries();
        res.map(|r| r.map_err(|kind| self.materialize_error(kind)))
    }

    pub(in crate::runtime::chat_provider) fn on_compact_ack(
        &mut self,
        ack_turn_id: Option<String>,
    ) -> Option<Result<(), ChatProviderError>> {
        if self.adapter_failure.is_some()
            || self.core.terminal().is_some()
            || !self.core.is_awaiting_ack()
        {
            return None;
        }
        let key = match ack_turn_id {
            Some(id) => match self.intern_turn_id(id) {
                Some(k) => Some(k),
                None => return self.latch_id_exhaustion_failure("turn key"),
            },
            None => None,
        };
        let res = self.core.on_compact_ack(key);
        self.prune_dead_entries();
        res.map(|r| r.map_err(|kind| self.materialize_error(kind)))
    }

    pub(in crate::runtime::chat_provider) fn should_arm_grace(&self) -> bool {
        self.adapter_failure.is_none() && self.core.should_arm_grace()
    }

    pub(in crate::runtime::chat_provider) fn resolve_on_exit(
        &mut self,
        is_close: bool,
        fallback_err: ChatProviderError,
    ) -> Result<(), ChatProviderError> {
        if let Some(err) = self.adapter_failure.clone() {
            return Err(err);
        }
        match self.core.resolve_on_exit(is_close) {
            CompactExitResolution::Ok => Ok(()),
            CompactExitResolution::Failed(kind) => Err(self.materialize_error(kind)),
            CompactExitResolution::Fallback => Err(fallback_err),
        }
    }

    pub(in crate::runtime::chat_provider) fn resolve_on_transport_error(
        &mut self,
        transport_err: ChatProviderError,
    ) -> ChatProviderError {
        if let Some(err) = self.adapter_failure.clone() {
            return err;
        }
        match self.core.resolve_on_transport_error() {
            CompactTransportResolution::Failed(kind) => self.materialize_error(kind),
            CompactTransportResolution::TransportFallback => transport_err,
        }
    }

    pub(in crate::runtime::chat_provider) fn resolved_usage(&self) -> Option<(u64, Option<u64>)> {
        self.core
            .resolved_usage()
            .map(|u| (u.used_tokens, u.max_tokens))
    }
}
