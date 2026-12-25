//! Per-host FIFO concurrency scheduler limiting active chat runs per `(OrgId, HostId)`.
//!
//! Each host (both the built-in `host_local` and linked remote hosts) may configure an optional
//! hard concurrency limit (`max_concurrent_runs`, `1..=64`; `None` = unlimited). When concurrent
//! runs on the same host exceed that limit, extra sessions wait in strict FIFO order while their
//! turns remain durably `queued` in the database, flowing through automatically as running turns
//! release their RAII [`HostSlotPermit`] or when the limit is raised/cleared.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use dispatch_core::{HostId, OrgId};
use tokio::sync::{Notify, oneshot};

/// Maximum configurable per-host concurrency limit (valid explicit range: `1..=64`; `None` = unlimited).
pub const MAX_HOST_CONCURRENT_RUNS: u32 = 64;

/// Live concurrency telemetry for a single `(OrgId, HostId)` surfaced by `GET /api/v1/hosts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HostConcurrencySnapshot {
    pub active_runs: u32,
    pub queued_runs: u32,
}

/// Outcome of awaiting a per-host execution slot in [`HostConcurrencyScheduler::acquire`].
pub enum HostSlotAcquireOutcome {
    /// Slot granted; hold the returned [`HostSlotPermit`] for the duration of the turn.
    Acquired(HostSlotPermit),
    /// Waiting was interrupted by a cancellation, archive, shutdown, or host reassignment signal;
    /// caller must re-check queued turns and host binding before retrying.
    Interrupted,
}

impl fmt::Debug for HostSlotAcquireOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Acquired(_) => f.write_str("Acquired(HostSlotPermit)"),
            Self::Interrupted => f.write_str("Interrupted"),
        }
    }
}

struct HostSlotWaiter {
    id: u64,
    tx: oneshot::Sender<()>,
}

#[derive(Default)]
struct HostSlotState {
    /// `None` = not yet hydrated from DB; `Some(None)` = unlimited; `Some(Some(n))` = cap `n`.
    limit: Option<Option<usize>>,
    active_count: usize,
    waiters: VecDeque<HostSlotWaiter>,
}

fn can_grant(active_count: usize, limit: Option<usize>) -> bool {
    match limit {
        None => true,
        Some(max) => active_count < max,
    }
}

fn pump_waiters(state: &mut HostSlotState) {
    let effective_limit = state.limit.flatten();
    while can_grant(state.active_count, effective_limit) {
        let Some(waiter) = state.waiters.pop_front() else {
            break;
        };
        if waiter.tx.send(()).is_ok() {
            state.active_count += 1;
        }
        // If `send` fails, the waiter was already cancelled/dropped; skip it and keep pumping.
    }
}

/// RAII permit representing one active execution slot on `(OrgId, HostId)`.
///
/// Dropping the permit decrements `active_count` and immediately pumps FIFO waiters.
pub struct HostSlotPermit {
    inner: Arc<StdMutex<HashMap<(OrgId, HostId), HostSlotState>>>,
    key: (OrgId, HostId),
    released: bool,
}

impl fmt::Debug for HostSlotPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostSlotPermit")
            .field("org_id", &self.key.0)
            .field("host_id", &self.key.1)
            .field("released", &self.released)
            .finish()
    }
}

impl HostSlotPermit {
    /// Returns the [`HostId`] this execution permit is bound to.
    pub fn host_id(&self) -> &HostId {
        &self.key.1
    }

    /// Releases the permit early (idempotent).
    pub fn release(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let mut hosts = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(state) = hosts.get_mut(&self.key) {
            state.active_count = state.active_count.saturating_sub(1);
            pump_waiters(state);
        }
    }
}

impl Drop for HostSlotPermit {
    fn drop(&mut self) {
        self.release();
    }
}

struct PendingHostWaiterGuard {
    inner: Arc<StdMutex<HashMap<(OrgId, HostId), HostSlotState>>>,
    key: (OrgId, HostId),
    waiter_id: u64,
    rx: oneshot::Receiver<()>,
    disarmed: bool,
}

impl Drop for PendingHostWaiterGuard {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        // Close `rx` BEFORE locking so a concurrent `pump_waiters` sees a closed channel and does
        // not increment `active_count`; if `pump_waiters` already sent `()`, `try_recv()` sees
        // `Ok(())` and we immediately return that granted slot and pump the next waiter.
        self.rx.close();
        let mut hosts = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(state) = hosts.get_mut(&self.key) {
            if let Some(pos) = state.waiters.iter().position(|w| w.id == self.waiter_id) {
                state.waiters.remove(pos);
            } else if self.rx.try_recv().is_ok() {
                state.active_count = state.active_count.saturating_sub(1);
                pump_waiters(state);
            }
        }
    }
}

/// Shared, cancellation-safe, strict-FIFO per-host concurrency scheduler.
#[derive(Clone, Default)]
pub struct HostConcurrencyScheduler {
    hosts: Arc<StdMutex<HashMap<(OrgId, HostId), HostSlotState>>>,
    next_waiter_id: Arc<AtomicU64>,
}

impl fmt::Debug for HostConcurrencyScheduler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let tracked = self.hosts.lock().map(|m| m.len()).unwrap_or(0);
        f.debug_struct("HostConcurrencyScheduler")
            .field("tracked_hosts", &tracked)
            .finish()
    }
}

impl HostConcurrencyScheduler {
    pub fn new() -> Self {
        Self::default()
    }

    /// Acquires an execution slot for `(org_id, host_id)` in strict FIFO order.
    ///
    /// `db_limit` is used only on first observation for a host (when no authoritative
    /// [`Self::update_limit`] has been recorded yet), preventing stale DB reads from racing a
    /// live `PATCH /api/v1/hosts/{host_id}` update.
    pub async fn acquire(
        &self,
        org_id: OrgId,
        host_id: HostId,
        db_limit: Option<u32>,
        cancel_notify: Arc<Notify>,
    ) -> HostSlotAcquireOutcome {
        let key = (org_id, host_id);
        let hydrated_limit = db_limit.map(|n| (n as usize).max(1));

        let wait_guard = {
            let mut hosts = self.hosts.lock().unwrap_or_else(|e| e.into_inner());
            let state = hosts.entry(key.clone()).or_default();
            if state.limit.is_none() {
                state.limit = Some(hydrated_limit);
            }
            let effective_limit = state.limit.flatten();
            if state.waiters.is_empty() && can_grant(state.active_count, effective_limit) {
                state.active_count += 1;
                return HostSlotAcquireOutcome::Acquired(HostSlotPermit {
                    inner: Arc::clone(&self.hosts),
                    key,
                    released: false,
                });
            }
            let waiter_id = self.next_waiter_id.fetch_add(1, Ordering::Relaxed);
            let (tx, rx) = oneshot::channel();
            state
                .waiters
                .push_back(HostSlotWaiter { id: waiter_id, tx });
            PendingHostWaiterGuard {
                inner: Arc::clone(&self.hosts),
                key: key.clone(),
                waiter_id,
                rx,
                disarmed: false,
            }
        };

        let mut wait_guard = wait_guard;
        let cancel_notified = cancel_notify.notified();
        tokio::pin!(cancel_notified);

        let acquired = tokio::select! {
            biased;
            _ = cancel_notified => false,
            res = &mut wait_guard.rx => res.is_ok(),
        };

        if acquired {
            wait_guard.disarmed = true;
            HostSlotAcquireOutcome::Acquired(HostSlotPermit {
                inner: Arc::clone(&self.hosts),
                key,
                released: false,
            })
        } else {
            drop(wait_guard);
            HostSlotAcquireOutcome::Interrupted
        }
    }

    /// Authoritatively sets or clears a host's concurrency limit and immediately pumps FIFO
    /// waiters if capacity increased.
    pub fn update_limit(&self, org_id: &OrgId, host_id: &HostId, new_limit: Option<u32>) {
        let key = (org_id.clone(), host_id.clone());
        let normalized = new_limit.map(|n| (n as usize).max(1));
        let mut hosts = self.hosts.lock().unwrap_or_else(|e| e.into_inner());
        let state = hosts.entry(key).or_default();
        state.limit = Some(normalized);
        pump_waiters(state);
    }

    /// Removes idle scheduler state when a host is unlinked/revoked.
    pub fn clear_host(&self, org_id: &OrgId, host_id: &HostId) {
        let key = (org_id.clone(), host_id.clone());
        let mut hosts = self.hosts.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(state) = hosts.get_mut(&key) {
            state.limit = Some(None);
            pump_waiters(state);
            if state.active_count == 0 && state.waiters.is_empty() {
                hosts.remove(&key);
            }
        }
    }

    /// Returns live `(active_runs, queued_runs)` counts for `(org_id, host_id)`.
    pub fn snapshot(&self, org_id: &OrgId, host_id: &HostId) -> HostConcurrencySnapshot {
        let key = (org_id.clone(), host_id.clone());
        let hosts = self.hosts.lock().unwrap_or_else(|e| e.into_inner());
        let Some(state) = hosts.get(&key) else {
            return HostConcurrencySnapshot::default();
        };
        let queued = state.waiters.iter().filter(|w| !w.tx.is_closed()).count();
        HostConcurrencySnapshot {
            active_runs: u32::try_from(state.active_count).unwrap_or(u32::MAX),
            queued_runs: u32::try_from(queued).unwrap_or(u32::MAX),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn org(id: &str) -> OrgId {
        OrgId::new(id).unwrap()
    }

    fn host(id: &str) -> HostId {
        HostId::new(id).unwrap()
    }

    #[tokio::test]
    async fn limit_one_serializes_same_host_in_strict_fifo_order() {
        let sched = HostConcurrencyScheduler::new();
        let o = org("org_fifo");
        let h = host("host_desktop");
        let cancel = Arc::new(Notify::new());

        let HostSlotAcquireOutcome::Acquired(p1) = sched
            .acquire(o.clone(), h.clone(), Some(1), Arc::clone(&cancel))
            .await
        else {
            panic!("first acquire should succeed immediately");
        };
        assert_eq!(
            sched.snapshot(&o, &h),
            HostConcurrencySnapshot {
                active_runs: 1,
                queued_runs: 0,
            }
        );

        let order = Arc::new(StdMutex::new(Vec::<u32>::new()));
        let s2 = sched.clone();
        let o2 = o.clone();
        let h2 = h.clone();
        let ord2 = Arc::clone(&order);
        let t2 = tokio::spawn(async move {
            let HostSlotAcquireOutcome::Acquired(p2) =
                s2.acquire(o2, h2, Some(1), Arc::new(Notify::new())).await
            else {
                panic!("second acquire must succeed");
            };
            ord2.lock().unwrap().push(2);
            p2
        });

        // Wait until task 2 is queued before spawning task 3 so FIFO order is deterministic.
        tokio::time::timeout(Duration::from_secs(2), async {
            while sched.snapshot(&o, &h).queued_runs < 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("task 2 should queue");

        let s3 = sched.clone();
        let o3 = o.clone();
        let h3 = h.clone();
        let ord3 = Arc::clone(&order);
        let t3 = tokio::spawn(async move {
            let HostSlotAcquireOutcome::Acquired(p3) =
                s3.acquire(o3, h3, Some(1), Arc::new(Notify::new())).await
            else {
                panic!("third acquire must succeed");
            };
            ord3.lock().unwrap().push(3);
            p3
        });

        tokio::time::timeout(Duration::from_secs(2), async {
            while sched.snapshot(&o, &h).queued_runs < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("task 3 should queue");

        assert_eq!(
            sched.snapshot(&o, &h),
            HostConcurrencySnapshot {
                active_runs: 1,
                queued_runs: 2,
            }
        );

        // Release permit 1 -> only task 2 acquires.
        drop(p1);
        let p2 = tokio::time::timeout(Duration::from_secs(2), t2)
            .await
            .expect("task 2 should unblock")
            .expect("task 2 join");
        assert_eq!(*order.lock().unwrap(), vec![2]);
        assert_eq!(
            sched.snapshot(&o, &h),
            HostConcurrencySnapshot {
                active_runs: 1,
                queued_runs: 1,
            }
        );

        // Release permit 2 -> task 3 acquires.
        drop(p2);
        let p3 = tokio::time::timeout(Duration::from_secs(2), t3)
            .await
            .expect("task 3 should unblock")
            .expect("task 3 join");
        assert_eq!(*order.lock().unwrap(), vec![2, 3]);
        drop(p3);

        assert_eq!(
            sched.snapshot(&o, &h),
            HostConcurrencySnapshot {
                active_runs: 0,
                queued_runs: 0,
            }
        );
    }

    #[tokio::test]
    async fn different_hosts_run_concurrently_without_blocking_each_other() {
        let sched = HostConcurrencyScheduler::new();
        let o = org("org_multi");
        let h1 = host("host_a");
        let h2 = host("host_b");

        let HostSlotAcquireOutcome::Acquired(p1) = sched
            .acquire(o.clone(), h1.clone(), Some(1), Arc::new(Notify::new()))
            .await
        else {
            panic!("host_a acquire should succeed");
        };
        let HostSlotAcquireOutcome::Acquired(p2) = sched
            .acquire(o.clone(), h2.clone(), Some(1), Arc::new(Notify::new()))
            .await
        else {
            panic!("host_b acquire should succeed immediately while host_a is busy");
        };
        assert_eq!(sched.snapshot(&o, &h1).active_runs, 1);
        assert_eq!(sched.snapshot(&o, &h2).active_runs, 1);
        drop(p1);
        drop(p2);
    }

    #[tokio::test]
    async fn raising_or_clearing_limit_immediately_unblocks_queued_waiters() {
        let sched = HostConcurrencyScheduler::new();
        let o = org("org_raise");
        let h = host("host_box");

        let HostSlotAcquireOutcome::Acquired(p1) = sched
            .acquire(o.clone(), h.clone(), Some(1), Arc::new(Notify::new()))
            .await
        else {
            panic!("p1");
        };

        let s2 = sched.clone();
        let o2 = o.clone();
        let h2 = h.clone();
        let t2 =
            tokio::spawn(async move { s2.acquire(o2, h2, Some(1), Arc::new(Notify::new())).await });
        let s3 = sched.clone();
        let o3 = o.clone();
        let h3 = h.clone();
        let t3 =
            tokio::spawn(async move { s3.acquire(o3, h3, Some(1), Arc::new(Notify::new())).await });

        tokio::time::timeout(Duration::from_secs(2), async {
            while sched.snapshot(&o, &h).queued_runs < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both waiters queued");

        // Raise limit from 1 -> 2: exactly one waiter unblocks.
        sched.update_limit(&o, &h, Some(2));
        let p2 = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::select! {
                r = t2 => (r.unwrap(), false),
                r = t3 => (r.unwrap(), true),
            }
        })
        .await
        .expect("one waiter must unblock on limit raise");
        assert!(matches!(p2.0, HostSlotAcquireOutcome::Acquired(_)));
        assert_eq!(sched.snapshot(&o, &h).active_runs, 2);
        assert_eq!(sched.snapshot(&o, &h).queued_runs, 1);

        // Clear limit to unlimited -> remaining waiter unblocks immediately too.
        sched.update_limit(&o, &h, None);
        tokio::time::timeout(Duration::from_secs(2), async {
            while sched.snapshot(&o, &h).queued_runs > 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("remaining waiter must unblock when limit cleared");

        drop(p1);
        drop(p2);
    }

    #[tokio::test]
    async fn cancelling_or_dropping_queued_waiter_never_leaks_or_starves_next_waiter() {
        let sched = HostConcurrencyScheduler::new();
        let o = org("org_cancel");
        let h = host("host_c");

        let HostSlotAcquireOutcome::Acquired(p1) = sched
            .acquire(o.clone(), h.clone(), Some(1), Arc::new(Notify::new()))
            .await
        else {
            panic!("p1");
        };

        // Waiter 2 will be cancelled via cancel_notify.
        let cancel2 = Arc::new(Notify::new());
        let s2 = sched.clone();
        let o2 = o.clone();
        let h2 = h.clone();
        let c2 = Arc::clone(&cancel2);
        let t2 = tokio::spawn(async move { s2.acquire(o2, h2, Some(1), c2).await });

        // Waiter 3 will be abruptly aborted (future dropped).
        let s3 = sched.clone();
        let o3 = o.clone();
        let h3 = h.clone();
        let t3 =
            tokio::spawn(async move { s3.acquire(o3, h3, Some(1), Arc::new(Notify::new())).await });

        // Waiter 4 must cleanly acquire once p1 drops.
        let s4 = sched.clone();
        let o4 = o.clone();
        let h4 = h.clone();
        let t4 =
            tokio::spawn(async move { s4.acquire(o4, h4, Some(1), Arc::new(Notify::new())).await });

        tokio::time::timeout(Duration::from_secs(2), async {
            while sched.snapshot(&o, &h).queued_runs < 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("3 waiters queued");

        cancel2.notify_one();
        let res2 = tokio::time::timeout(Duration::from_secs(2), t2)
            .await
            .expect("t2 cancelled promptly")
            .expect("t2 join");
        assert!(matches!(res2, HostSlotAcquireOutcome::Interrupted));

        t3.abort();
        let _ = t3.await;

        assert_eq!(sched.snapshot(&o, &h).queued_runs, 1);

        drop(p1);
        let res4 = tokio::time::timeout(Duration::from_secs(2), t4)
            .await
            .expect("t4 must not starve")
            .expect("t4 join");
        let HostSlotAcquireOutcome::Acquired(p4) = res4 else {
            panic!("t4 must acquire");
        };
        assert_eq!(sched.snapshot(&o, &h).active_runs, 1);
        drop(p4);
        assert_eq!(
            sched.snapshot(&o, &h),
            HostConcurrencySnapshot {
                active_runs: 0,
                queued_runs: 0,
            }
        );
    }

    #[tokio::test]
    async fn lowering_limit_lets_active_runs_finish_and_holds_new_runs() {
        let sched = HostConcurrencyScheduler::new();
        let o = org("org_lower");
        let h = host("host_l");

        // Start 2 active runs while unlimited.
        let HostSlotAcquireOutcome::Acquired(p1) = sched
            .acquire(o.clone(), h.clone(), None, Arc::new(Notify::new()))
            .await
        else {
            panic!("p1");
        };
        let HostSlotAcquireOutcome::Acquired(p2) = sched
            .acquire(o.clone(), h.clone(), None, Arc::new(Notify::new()))
            .await
        else {
            panic!("p2");
        };
        assert_eq!(sched.snapshot(&o, &h).active_runs, 2);

        // Lower limit to 1: active runs keep going, but 3rd run must wait until BOTH finish.
        sched.update_limit(&o, &h, Some(1));
        let s3 = sched.clone();
        let o3 = o.clone();
        let h3 = h.clone();
        let t3 =
            tokio::spawn(async move { s3.acquire(o3, h3, None, Arc::new(Notify::new())).await });

        tokio::time::timeout(Duration::from_secs(2), async {
            while sched.snapshot(&o, &h).queued_runs < 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("t3 must queue");

        // Dropping p1 brings active_runs 2 -> 1, which is STILL at limit 1, so t3 stays queued.
        drop(p1);
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(
            sched.snapshot(&o, &h),
            HostConcurrencySnapshot {
                active_runs: 1,
                queued_runs: 1,
            }
        );

        // Dropping p2 brings active_runs 1 -> 0 -> t3 acquires immediately.
        drop(p2);
        let HostSlotAcquireOutcome::Acquired(p3) = tokio::time::timeout(Duration::from_secs(2), t3)
            .await
            .expect("t3 unblocks once active < limit")
            .expect("t3 join")
        else {
            panic!("t3 must acquire");
        };
        assert_eq!(
            sched.snapshot(&o, &h),
            HostConcurrencySnapshot {
                active_runs: 1,
                queued_runs: 0,
            }
        );
        drop(p3);
    }
}
