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
use dispatch_kernels::runtime::{epoch_fence::next_id, host_scheduler::HostSlots};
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
    token: u64,
    tx: oneshot::Sender<usize>,
}

#[derive(Default)]
struct HostSlotState {
    slots: HostSlots,
    // Reuse vacant indices, never the permit tokens occupying them.
    owners: Vec<Option<u64>>,
    free: Vec<usize>,
    waiters: VecDeque<HostSlotWaiter>,
}

impl HostSlotState {
    fn reserve(&mut self, token: u64, queued_ahead: bool) -> Option<usize> {
        if let Some(&index) = self.free.last() {
            if !self
                .slots
                .reserve(&mut self.owners[index], token, queued_ahead)
            {
                return None;
            }
            self.free.pop();
            Some(index)
        } else {
            let mut owner = None;
            if !self.slots.reserve(&mut owner, token, queued_ahead) {
                return None;
            }
            let index = self.owners.len();
            self.owners.push(owner);
            Some(index)
        }
    }

    fn release(&mut self, index: usize, token: u64) -> bool {
        if let Some(owner) = self.owners.get_mut(index)
            && self.slots.release(owner, token)
        {
            self.free.push(index);
            return true;
        }
        false
    }

    fn pump_waiters(&mut self) {
        while let Some(waiter) = self.waiters.front() {
            let token = waiter.token;
            let Some(index) = self.reserve(token, false) else {
                break;
            };
            let waiter = self.waiters.pop_front().expect("queued waiter");
            if waiter.tx.send(index).is_err() {
                self.release(index, token);
            }
        }
    }
}

/// RAII permit representing one active execution slot on `(OrgId, HostId)`.
///
/// Dropping the permit releases its slot in [`HostSlots`] and immediately pumps FIFO waiters.
pub struct HostSlotPermit {
    inner: Arc<StdMutex<HashMap<(OrgId, HostId), HostSlotState>>>,
    key: (OrgId, HostId),
    index: usize,
    token: Option<u64>,
}

impl fmt::Debug for HostSlotPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostSlotPermit")
            .field("org_id", &self.key.0)
            .field("host_id", &self.key.1)
            .field("released", &self.token.is_none())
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
        let Some(token) = self.token.take() else {
            return;
        };
        let mut hosts = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(state) = hosts.get_mut(&self.key)
            && state.release(self.index, token)
        {
            state.pump_waiters();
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
    token: u64,
    rx: oneshot::Receiver<usize>,
    disarmed: bool,
}

impl Drop for PendingHostWaiterGuard {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        // Close `rx` BEFORE locking so a concurrent `pump_waiters` sees a closed channel and does
        // not retain the slot. If the send already succeeded, return that exact grant.
        self.rx.close();
        let mut hosts = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(state) = hosts.get_mut(&self.key) {
            if let Some(pos) = state.waiters.iter().position(|w| w.token == self.token) {
                state.waiters.remove(pos);
            } else if let Ok(index) = self.rx.try_recv()
                && state.release(index, self.token)
            {
                state.pump_waiters();
            }
        }
    }
}

/// Shared, cancellation-safe, strict-FIFO per-host concurrency scheduler.
#[derive(Clone, Default)]
pub struct HostConcurrencyScheduler {
    hosts: Arc<StdMutex<HashMap<(OrgId, HostId), HostSlotState>>>,
    next_token: Arc<AtomicU64>,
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

        let wait_guard = {
            let mut hosts = self.hosts.lock().unwrap_or_else(|e| e.into_inner());
            let state = hosts.entry(key.clone()).or_default();
            state.slots.hydrate(db_limit);
            let token = self.next_token.load(Ordering::Relaxed);
            let Some(next) = next_id(token) else {
                return HostSlotAcquireOutcome::Interrupted;
            };
            self.next_token.store(next, Ordering::Relaxed);
            if let Some(index) = state.reserve(token, !state.waiters.is_empty()) {
                return HostSlotAcquireOutcome::Acquired(HostSlotPermit {
                    inner: Arc::clone(&self.hosts),
                    key,
                    index,
                    token: Some(token),
                });
            }
            let (tx, rx) = oneshot::channel();
            state.waiters.push_back(HostSlotWaiter { token, tx });
            PendingHostWaiterGuard {
                inner: Arc::clone(&self.hosts),
                key: key.clone(),
                token,
                rx,
                disarmed: false,
            }
        };

        let mut wait_guard = wait_guard;
        let cancel_notified = cancel_notify.notified();
        tokio::pin!(cancel_notified);

        let acquired = tokio::select! {
            biased;
            _ = cancel_notified => None,
            res = &mut wait_guard.rx => res.ok(),
        };

        if let Some(index) = acquired {
            wait_guard.disarmed = true;
            HostSlotAcquireOutcome::Acquired(HostSlotPermit {
                inner: Arc::clone(&self.hosts),
                key,
                index,
                token: Some(wait_guard.token),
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
        let mut hosts = self.hosts.lock().unwrap_or_else(|e| e.into_inner());
        let state = hosts.entry(key).or_default();
        state.slots.update_limit(new_limit);
        state.pump_waiters();
    }

    /// Removes idle scheduler state when a host is unlinked/revoked.
    pub fn clear_host(&self, org_id: &OrgId, host_id: &HostId) {
        let key = (org_id.clone(), host_id.clone());
        let mut hosts = self.hosts.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(state) = hosts.get_mut(&key) {
            state.slots.update_limit(None);
            state.pump_waiters();
            if state.slots.active() == 0 && state.waiters.is_empty() {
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
            active_runs: u32::try_from(state.slots.active()).unwrap_or(u32::MAX),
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
    async fn late_release_cannot_free_reused_slot_even_after_clear() {
        let sched = HostConcurrencyScheduler::new();
        let o = org("org_reuse");
        let h = host("host_reuse");
        for clear in [false, true] {
            let acquire = || sched.acquire(o.clone(), h.clone(), Some(1), Arc::new(Notify::new()));
            let HostSlotAcquireOutcome::Acquired(mut first) = acquire().await else {
                panic!()
            };
            let mut stale = HostSlotPermit {
                inner: first.inner.clone(),
                key: first.key.clone(),
                index: first.index,
                token: first.token,
            };
            first.release();
            if clear {
                sched.clear_host(&o, &h);
            }
            let HostSlotAcquireOutcome::Acquired(second) = acquire().await else {
                panic!()
            };
            assert_eq!(stale.index, second.index);
            stale.release();
            first.release();
            assert_eq!(sched.snapshot(&o, &h).active_runs, 1);
            drop(second);
            assert_eq!(sched.snapshot(&o, &h).active_runs, 0);
        }
    }

    #[tokio::test]
    async fn cancellation_after_grant_returns_only_the_granted_slot() {
        use futures_util::FutureExt;
        let sched = HostConcurrencyScheduler::new();
        let o = org("org_grant");
        let h = host("host_grant");
        let acquire = || sched.acquire(o.clone(), h.clone(), Some(1), Arc::new(Notify::new()));
        let HostSlotAcquireOutcome::Acquired(first) = acquire().await else {
            panic!()
        };
        let mut abandoned = Box::pin(acquire());
        let mut next = Box::pin(acquire());
        assert!(abandoned.as_mut().now_or_never().is_none());
        assert!(next.as_mut().now_or_never().is_none());
        drop(first);
        assert_eq!(sched.snapshot(&o, &h).queued_runs, 1);
        drop(abandoned);
        let HostSlotAcquireOutcome::Acquired(last) = next.now_or_never().unwrap() else {
            panic!()
        };
        assert_eq!(sched.snapshot(&o, &h).active_runs, 1);
        drop(last);
        assert_eq!(sched.snapshot(&o, &h), HostConcurrencySnapshot::default());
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
