//! [`PostgresWorkerBackend`] handle holding SQLx repositories and in-process caches.

use std::sync::Arc;

use tokio::sync::RwLock;

use crate::db::Repositories;

use super::elapsed_cache::ReportedElapsedCache;
use super::idempotency::ProgressIdempotencyStore;

/// PostgreSQL [`crate::worker::WorkerBackend`] delegating reads/writes to [`Repositories`] and
/// wrapping multi-table worker mutations in single PostgreSQL transactions.
///
/// Durable `projects.active_secs` and `execution_runs.updated_at` are updated atomically in
/// PostgreSQL without requiring new schema migrations; per-execution `reported_elapsed_secs` is
/// tracked in-process alongside persisted `execution_runs.started_at` and pruned against
/// `execution_runs` so completed runs are reclaimed without ever evicting live active executions.
#[derive(Debug, Clone)]
pub struct PostgresWorkerBackend {
    pub(super) repos: Repositories,
    pub(super) reported_elapsed: Arc<RwLock<ReportedElapsedCache>>,
    pub(super) progress_idempotency: Arc<ProgressIdempotencyStore>,
}

impl PostgresWorkerBackend {
    pub fn new(repos: Repositories) -> Self {
        Self {
            repos,
            reported_elapsed: Arc::new(RwLock::new(ReportedElapsedCache::default())),
            progress_idempotency: Arc::new(ProgressIdempotencyStore::default()),
        }
    }
}
