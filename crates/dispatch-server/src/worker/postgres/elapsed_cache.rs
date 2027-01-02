//! In-process cumulative reported-elapsed cache for active execution guardrails.

use std::collections::{HashMap, HashSet};

use dispatch_core::{ExecutionId, OrgId};

/// Entry count threshold at which [`crate::worker::PostgresWorkerBackend`] sweeps completed
/// executions from [`ReportedElapsedCache`] against PostgreSQL `execution_runs`.
pub(super) const REPORTED_ELAPSED_PRUNE_THRESHOLD: usize = 4_096;

/// In-process cache tracking cumulative worker-reported elapsed seconds per active execution so
/// execution guardrails stay aligned with [`crate::worker::InMemoryWorkerBackend`] without growing
/// unboundedly as executions complete and without ever evicting live active executions.
#[derive(Debug)]
pub(super) struct ReportedElapsedCache {
    pub(super) entries: HashMap<(OrgId, ExecutionId), i64>,
    pub(super) next_prune_at: usize,
}

impl Default for ReportedElapsedCache {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            next_prune_at: REPORTED_ELAPSED_PRUNE_THRESHOLD,
        }
    }
}

impl ReportedElapsedCache {
    pub(super) fn get(&self, org_id: &OrgId, execution_id: &ExecutionId) -> i64 {
        self.entries
            .get(&(org_id.clone(), execution_id.clone()))
            .copied()
            .unwrap_or(0)
    }

    pub(super) fn remove(&mut self, org_id: &OrgId, execution_id: &ExecutionId) {
        self.entries.remove(&(org_id.clone(), execution_id.clone()));
    }

    pub(super) fn record_delta(
        &mut self,
        org_id: OrgId,
        execution_id: ExecutionId,
        delta_secs: i64,
        prune_threshold: usize,
    ) -> Option<Vec<(OrgId, ExecutionId)>> {
        if delta_secs <= 0 {
            return None;
        }
        let counter = self.entries.entry((org_id, execution_id)).or_insert(0);
        *counter = counter.saturating_add(delta_secs);
        if self.entries.len() >= self.next_prune_at {
            // Bump threshold temporarily while a DB sweep is in flight so concurrent heartbeats
            // do not stampede PostgreSQL with duplicate prune queries.
            self.next_prune_at = self.entries.len().saturating_add(prune_threshold.max(1));
            Some(self.entries.keys().cloned().collect())
        } else {
            None
        }
    }

    pub(super) fn prune_inactive(
        &mut self,
        checked_keys: &HashSet<(OrgId, ExecutionId)>,
        active_keys: &HashSet<(OrgId, ExecutionId)>,
        min_threshold: usize,
    ) -> usize {
        let before = self.entries.len();
        // Retain any key still active in PostgreSQL AND any key inserted concurrently after the
        // snapshot was taken (`!checked_keys.contains(k)`). Only executions confirmed terminal in
        // PostgreSQL are removed, so live runs (including runs past `hard_ceiling_secs`) are never
        // evicted.
        self.entries
            .retain(|k, _| !checked_keys.contains(k) || active_keys.contains(k));
        self.next_prune_at = self
            .entries
            .len()
            .saturating_mul(2)
            .max(min_threshold.max(1));
        before.saturating_sub(self.entries.len())
    }
}
