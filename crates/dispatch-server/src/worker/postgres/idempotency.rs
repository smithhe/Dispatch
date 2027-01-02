//! Tenant-partitioned, cancellation-safe progress heartbeat idempotency coordinator.

use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use dispatch_core::{OrgId, ProjectUsage, TicketId};
use tokio::sync::{Notify, futures::OwnedNotified};

/// Maximum number of committed progress `idempotency_key` values retained per organization.
const MAX_PROGRESS_IDEMPOTENCY_KEYS_PER_ORG: usize = 4_096;

#[derive(Debug, Clone)]
enum IdempotencyEntry {
    InFlight(Arc<Notify>),
    Committed(ProjectUsage),
}

#[derive(Debug, Default)]
struct OrgIdempotencyBucket {
    entries: HashMap<(TicketId, String), IdempotencyEntry>,
    committed_order: VecDeque<(TicketId, String)>,
}

enum IdempotencyAcquire {
    Acquired(IdempotencyGuard),
    AlreadyCommitted(ProjectUsage),
    WaitForInFlight(Pin<Box<OwnedNotified>>),
}

/// Synchronous, tenant-partitioned, cancellation-safe progress idempotency coordinator.
///
/// Keys are scoped uniformly by `(OrgId, TicketId, idempotency_key)` and decoupled from
/// `ReportedElapsedCache` so execution completion or `execution_id` transitions
/// (`Some(exec_id)` -> `None`) never break replay deduplication, and one tenant cannot evict
/// another tenant's keys.
///
/// Protected by a synchronous [`std::sync::Mutex`] that is never held across `.await` points so
/// [`IdempotencyGuard::drop`] can release `InFlight` ownership and wake waiting duplicates
/// deterministically even when an async request future is cancelled or panicked mid-await.
#[derive(Debug)]
pub(super) struct ProgressIdempotencyStore {
    buckets: Mutex<HashMap<OrgId, OrgIdempotencyBucket>>,
    max_keys_per_org: usize,
}

impl Default for ProgressIdempotencyStore {
    fn default() -> Self {
        Self::with_max_keys_per_org(MAX_PROGRESS_IDEMPOTENCY_KEYS_PER_ORG)
    }
}

impl ProgressIdempotencyStore {
    pub(super) fn with_max_keys_per_org(max_keys_per_org: usize) -> Self {
        Self {
            buckets: Mutex::new(HashMap::new()),
            max_keys_per_org: max_keys_per_org.max(1),
        }
    }

    fn try_acquire(
        self: &Arc<Self>,
        org_id: &OrgId,
        ticket_id: &TicketId,
        key: &str,
    ) -> IdempotencyAcquire {
        let mut guard = self
            .buckets
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let bucket = guard.entry(org_id.clone()).or_default();
        let entry_key = (ticket_id.clone(), key.to_string());
        match bucket.entries.get(&entry_key) {
            Some(IdempotencyEntry::Committed(usage)) => {
                IdempotencyAcquire::AlreadyCommitted(*usage)
            }
            Some(IdempotencyEntry::InFlight(notify)) => {
                // Register waiter interest via `enable()` BEFORE dropping the mutex so a leader
                // finishing `commit()` or `Drop` cannot race ahead with a lost wakeup.
                let mut notified = Box::pin(Arc::clone(notify).notified_owned());
                notified.as_mut().enable();
                IdempotencyAcquire::WaitForInFlight(notified)
            }
            None => {
                let notify = Arc::new(Notify::new());
                bucket
                    .entries
                    .insert(entry_key, IdempotencyEntry::InFlight(Arc::clone(&notify)));
                IdempotencyAcquire::Acquired(IdempotencyGuard {
                    store: Arc::clone(self),
                    org_id: org_id.clone(),
                    ticket_id: ticket_id.clone(),
                    key: key.to_string(),
                    notify,
                    committed: false,
                })
            }
        }
    }

    pub(super) async fn acquire_or_wait(
        self: &Arc<Self>,
        org_id: &OrgId,
        ticket_id: &TicketId,
        key: &str,
    ) -> Result<IdempotencyGuard, ProjectUsage> {
        loop {
            match self.try_acquire(org_id, ticket_id, key) {
                IdempotencyAcquire::Acquired(guard) => return Ok(guard),
                IdempotencyAcquire::AlreadyCommitted(usage) => return Err(usage),
                IdempotencyAcquire::WaitForInFlight(notified) => {
                    notified.await;
                }
            }
        }
    }

    fn finish_commit(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        key: &str,
        expected_notify: &Arc<Notify>,
        usage: ProjectUsage,
    ) {
        let notify_to_wake = {
            let mut guard = self
                .buckets
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let entry_key = (ticket_id.clone(), key.to_string());
            let mut to_wake = None;
            if let Some(bucket) = guard.get_mut(org_id) {
                let matches_owner = matches!(
                    bucket.entries.get(&entry_key),
                    Some(IdempotencyEntry::InFlight(existing))
                        if Arc::ptr_eq(existing, expected_notify)
                );
                if matches_owner {
                    if let Some(IdempotencyEntry::InFlight(notify)) = bucket
                        .entries
                        .insert(entry_key.clone(), IdempotencyEntry::Committed(usage))
                    {
                        to_wake = Some(notify);
                    }
                    bucket.committed_order.push_back(entry_key);
                    while bucket.committed_order.len() > self.max_keys_per_org {
                        if let Some(evicted) = bucket.committed_order.pop_front()
                            && matches!(
                                bucket.entries.get(&evicted),
                                Some(IdempotencyEntry::Committed(_))
                            )
                        {
                            bucket.entries.remove(&evicted);
                        }
                    }
                }
            }
            to_wake
        };
        if let Some(notify) = notify_to_wake {
            notify.notify_waiters();
        }
    }

    fn abort_in_flight(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        key: &str,
        expected_notify: &Arc<Notify>,
    ) {
        let notify_to_wake = {
            let mut guard = self
                .buckets
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let entry_key = (ticket_id.clone(), key.to_string());
            let mut to_wake = None;
            if let Some(bucket) = guard.get_mut(org_id) {
                let matches_owner = matches!(
                    bucket.entries.get(&entry_key),
                    Some(IdempotencyEntry::InFlight(existing))
                        if Arc::ptr_eq(existing, expected_notify)
                );
                if matches_owner
                    && let Some(IdempotencyEntry::InFlight(notify)) =
                        bucket.entries.remove(&entry_key)
                {
                    to_wake = Some(notify);
                }
            }
            to_wake
        };
        if let Some(notify) = notify_to_wake {
            notify.notify_waiters();
        }
    }
}

/// RAII guard for an in-flight heartbeat `idempotency_key`.
///
/// Dropping the guard without calling [`Self::commit`] (due to error, panic, or async task
/// cancellation) synchronously removes the `InFlight` entry and wakes any waiting duplicate
/// callers so a retry can claim ownership cleanly.
pub(super) struct IdempotencyGuard {
    store: Arc<ProgressIdempotencyStore>,
    org_id: OrgId,
    ticket_id: TicketId,
    key: String,
    notify: Arc<Notify>,
    committed: bool,
}

impl IdempotencyGuard {
    pub(super) fn commit(mut self, usage: ProjectUsage) {
        self.committed = true;
        self.store.finish_commit(
            &self.org_id,
            &self.ticket_id,
            &self.key,
            &self.notify,
            usage,
        );
    }
}

impl Drop for IdempotencyGuard {
    fn drop(&mut self) {
        if !self.committed {
            self.store
                .abort_in_flight(&self.org_id, &self.ticket_id, &self.key, &self.notify);
        }
    }
}
