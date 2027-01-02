//! Per-session secret retention and bounded FIFO retirement for redaction.

use std::collections::{HashMap, HashSet, VecDeque};

use dispatch_core::ExecutionId;
use zeroize::Zeroizing;

/// Maximum number of retired (terminal) per-execution secret entries retained in memory for
/// standalone callers that do not invoke [`crate::runtime::RuntimeAdapter::release_reconciled_slot`].
/// Active entries remain pinned and are never evicted by this cap.
pub(super) const MAX_RETAINED_SESSION_SECRETS: usize = 1024;

#[derive(Default)]
pub(super) struct SessionSecretCache {
    /// Active (non-terminal) secrets grouped by `session_id -> execution_id`. Pinned and never
    /// evicted by `MAX_RETAINED_SESSION_SECRETS`.
    active_by_session: HashMap<String, HashMap<ExecutionId, Vec<Zeroizing<String>>>>,
    /// Retired (terminal) secrets grouped by `session_id -> execution_id`, bounded in strict
    /// per-entry FIFO order by `retired_order`.
    pub(super) retired_by_session: HashMap<String, HashMap<ExecutionId, Vec<Zeroizing<String>>>>,
    /// Per-`(execution_id, session_id)` FIFO queue matching every entry in `retired_by_session`
    /// 1:1 so shared `session_id`s preserve exact retirement recency and stay strictly bounded.
    pub(super) retired_order: VecDeque<(ExecutionId, String)>,
    /// Tracks all `session_id`s currently holding secrets for each `ExecutionId` (including
    /// distinct threads created by concurrent duplicate launches).
    exec_sessions: HashMap<ExecutionId, HashSet<String>>,
}

impl SessionSecretCache {
    fn evict_retired_if_needed(&mut self) {
        while self.retired_order.len() > MAX_RETAINED_SESSION_SECRETS {
            let Some((old_eid, old_sid)) = self.retired_order.pop_front() else {
                break;
            };
            if let Some(exec_map) = self.retired_by_session.get_mut(&old_sid) {
                exec_map.remove(&old_eid);
                if exec_map.is_empty() {
                    self.retired_by_session.remove(&old_sid);
                }
            }
            if let Some(sids) = self.exec_sessions.get_mut(&old_eid) {
                sids.remove(&old_sid);
                if sids.is_empty() {
                    self.exec_sessions.remove(&old_eid);
                }
            }
        }
    }

    fn remove_pair(&mut self, execution_id: &ExecutionId, session_id: &str) {
        if let Some(exec_map) = self.active_by_session.get_mut(session_id) {
            exec_map.remove(execution_id);
            if exec_map.is_empty() {
                self.active_by_session.remove(session_id);
            }
        }
        if let Some(exec_map) = self.retired_by_session.get_mut(session_id)
            && exec_map.remove(execution_id).is_some()
        {
            if exec_map.is_empty() {
                self.retired_by_session.remove(session_id);
            }
            self.retired_order
                .retain(|(eid, sid)| !(eid == execution_id && sid == session_id));
        }
        if let Some(sids) = self.exec_sessions.get_mut(execution_id) {
            sids.remove(session_id);
            if sids.is_empty() {
                self.exec_sessions.remove(execution_id);
            }
        }
    }

    pub(super) fn insert(
        &mut self,
        execution_id: ExecutionId,
        session_id: String,
        secrets: Vec<Zeroizing<String>>,
        is_terminal: bool,
    ) {
        if secrets.is_empty() {
            return;
        }
        // Replace only the exact `(execution_id, session_id)` entry so concurrent launches that
        // created distinct threads under the same `execution_id` never clobber one another.
        self.remove_pair(&execution_id, &session_id);

        self.exec_sessions
            .entry(execution_id.clone())
            .or_default()
            .insert(session_id.clone());
        if is_terminal {
            self.retired_by_session
                .entry(session_id.clone())
                .or_default()
                .insert(execution_id.clone(), secrets);
            self.retired_order.push_back((execution_id, session_id));
            self.evict_retired_if_needed();
        } else {
            self.active_by_session
                .entry(session_id)
                .or_default()
                .insert(execution_id, secrets);
        }
    }

    /// Moves `(execution_id, session_id)` from pinned `active_by_session` storage into bounded
    /// `retired_by_session` storage once that session is observed terminal.
    pub(super) fn retire(&mut self, execution_id: &ExecutionId, session_id: &str) {
        let moved = if let Some(exec_map) = self.active_by_session.get_mut(session_id) {
            let entry = exec_map.remove(execution_id);
            if exec_map.is_empty() {
                self.active_by_session.remove(session_id);
            }
            entry
        } else {
            None
        };
        if let Some(secrets) = moved {
            self.retired_by_session
                .entry(session_id.to_string())
                .or_default()
                .insert(execution_id.clone(), secrets);
            self.retired_order
                .push_back((execution_id.clone(), session_id.to_string()));
            self.evict_retired_if_needed();
        }
    }

    pub(super) fn get(&self, session_id: &str) -> Vec<Zeroizing<String>> {
        let mut out = Vec::new();
        if let Some(exec_map) = self.active_by_session.get(session_id) {
            for secrets in exec_map.values() {
                out.extend(secrets.iter().cloned());
            }
        }
        if let Some(exec_map) = self.retired_by_session.get(session_id) {
            for secrets in exec_map.values() {
                out.extend(secrets.iter().cloned());
            }
        }
        out
    }

    pub(super) fn has_active_session(&self, session_id: &str) -> bool {
        self.active_by_session.contains_key(session_id)
    }

    /// Removes all secret entries owned by `execution_id` and returns every `session_id` that was
    /// touched so callers can clear inactive thread caches atomically.
    pub(super) fn remove_by_execution(&mut self, execution_id: &ExecutionId) -> Vec<String> {
        let Some(sids) = self.exec_sessions.remove(execution_id) else {
            return Vec::new();
        };
        let mut touched = Vec::with_capacity(sids.len());
        for sid in sids {
            if let Some(exec_map) = self.active_by_session.get_mut(&sid) {
                exec_map.remove(execution_id);
                if exec_map.is_empty() {
                    self.active_by_session.remove(&sid);
                }
            }
            if let Some(exec_map) = self.retired_by_session.get_mut(&sid)
                && exec_map.remove(execution_id).is_some()
            {
                if exec_map.is_empty() {
                    self.retired_by_session.remove(&sid);
                }
                self.retired_order
                    .retain(|(eid, s)| !(eid == execution_id && s == &sid));
            }
            touched.push(sid);
        }
        touched
    }
}
