//! Engine construction, health transitions, per-issue locks, and notifications.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use tokio::sync::{Notify, OwnedMutexGuard, mpsc};

use crate::linear_sync::graphql::LinearGraphqlClient;
use crate::linear_sync::outage::{EchoSuppressionCache, OutageMutationQueue};
use crate::linear_sync::store::SyncStore;
use crate::linear_sync::{
    LinearBidirectionalError, LinearSyncConfig, SyncHealth, SyncNotification,
};

use super::types::{EngineRuntimeState, LinearSyncEngine};

impl<G, S> LinearSyncEngine<G, S>
where
    G: LinearGraphqlClient,
    S: SyncStore,
{
    pub fn new(
        config: LinearSyncConfig,
        graphql: Arc<G>,
        store: Arc<S>,
    ) -> Result<Self, LinearBidirectionalError> {
        config.validate()?;
        let runtime = EngineRuntimeState {
            health: SyncHealth::Healthy,
            degraded_epoch: 0,
            outage_queue: OutageMutationQueue::new(
                config.outage_queue_capacity,
                config.outage_overflow_policy,
            ),
            echo_cache: EchoSuppressionCache::new(
                config.echo_marker_capacity,
                config.echo_marker_ttl,
            ),
            pending_local_repairs: HashMap::new(),
            last_issue_watermark: None,
            last_applied_updated_at: HashMap::new(),
            team_by_linear_team: HashMap::new(),
            expected_assignments: HashMap::new(),
        };
        Ok(Self {
            config,
            graphql,
            store,
            state: Arc::new(Mutex::new(runtime)),
            reconcile_lock: Arc::new(tokio::sync::Mutex::new(())),
            issue_locks: Arc::new(Mutex::new(HashMap::new())),
            outage_reservation_notify: Arc::new(Notify::new()),
            notifications_tx: None,
        })
    }

    /// Attaches a bounded notification channel for execution supervisors and observers.
    pub fn with_notifications(mut self, tx: mpsc::Sender<SyncNotification>) -> Self {
        self.notifications_tx = Some(tx);
        self
    }

    pub fn config(&self) -> &LinearSyncConfig {
        &self.config
    }

    pub fn graphql(&self) -> &Arc<G> {
        &self.graphql
    }

    pub fn store(&self) -> &Arc<S> {
        &self.store
    }

    /// Returns current sync connectivity and reconciliation health.
    pub fn health(&self) -> SyncHealth {
        self.state.lock().expect("lock sync state").health
    }

    /// Returns `true` only when sync is
    /// [`SyncHealth::Healthy`](crate::linear_sync::SyncHealth::Healthy); pauses new dispatch
    /// admission while [`SyncHealth::Degraded`](crate::linear_sync::SyncHealth::Degraded) or
    /// [`SyncHealth::Reconciling`](crate::linear_sync::SyncHealth::Reconciling).
    pub fn can_dispatch_new_work(&self) -> bool {
        self.health().can_dispatch_new_work()
    }

    /// Returns the number of outbound ticket mutations currently buffered in the outage queue.
    pub fn buffered_outbound_count(&self) -> usize {
        self.state
            .lock()
            .expect("lock sync state")
            .outage_queue
            .len()
    }

    /// Returns the latest observed server `updatedAt` watermark for Linear issues.
    pub fn last_issue_watermark(&self) -> Option<DateTime<Utc>> {
        self.state
            .lock()
            .expect("lock sync state")
            .last_issue_watermark
    }

    /// Transitions sync health to
    /// [`SyncHealth::Degraded`](crate::linear_sync::SyncHealth::Degraded) on transport
    /// disconnect/outage.
    ///
    /// Already-authorized in-flight runs are intentionally NOT stopped; new dispatch admission is
    /// paused (`can_dispatch_new_work() == false`) and outbound mutations are buffered locally.
    pub fn mark_degraded(&self, reason: impl Into<String>) {
        self.transition_health(SyncHealth::Degraded, reason.into());
    }

    pub(crate) async fn lock_issue(&self, linear_issue_id: &str) -> OwnedMutexGuard<()> {
        let mutex = {
            let mut locks = self.issue_locks.lock().expect("lock issue_locks");
            if locks.len() > 256 {
                locks.retain(|_, v| Arc::strong_count(v) > 1);
            }
            Arc::clone(
                locks
                    .entry(linear_issue_id.to_string())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
            )
        };
        mutex.lock_owned().await
    }

    pub(crate) fn transition_health(&self, next: SyncHealth, reason: String) {
        let previous = {
            let mut state = self.state.lock().expect("lock sync state");
            let prev = state.health;
            state.health = next;
            if next == SyncHealth::Degraded {
                state.degraded_epoch = state.degraded_epoch.wrapping_add(1);
            }
            prev
        };
        if previous != next {
            self.notify(SyncNotification::HealthChanged {
                previous,
                current: next,
                reason,
            });
        }
    }

    pub(crate) fn notify(&self, event: SyncNotification) {
        if let Some(ref tx) = self.notifications_tx
            && let Err(err) = tx.try_send(event)
        {
            tracing::warn!(error = %err, "dropping Linear sync notification (channel full or closed)");
        }
    }
}
