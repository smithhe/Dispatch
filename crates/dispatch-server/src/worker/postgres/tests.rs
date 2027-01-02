use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use dispatch_core::{ExecutionId, OrgId, ProjectUsage, TicketId};

use super::elapsed_cache::ReportedElapsedCache;
use super::idempotency::ProgressIdempotencyStore;

#[test]
fn reported_elapsed_cache_prunes_completed_without_evicting_active_or_concurrent_entries() {
    let mut cache = ReportedElapsedCache {
        entries: HashMap::new(),
        next_prune_at: 2,
    };
    let org_a = OrgId::new("org_a").expect("valid org id");
    let org_b = OrgId::new("org_b").expect("valid org id");
    let live_hard_ceiling = ExecutionId::new("exe_live_ceiling").expect("valid exec id");
    let completed = ExecutionId::new("exe_completed").expect("valid exec id");
    let concurrent_new = ExecutionId::new("exe_concurrent_new").expect("valid exec id");

    assert!(
        cache
            .record_delta(org_a.clone(), live_hard_ceiling.clone(), 7_500, 2)
            .is_none()
    );
    let candidates = cache
        .record_delta(org_b.clone(), completed.clone(), 120, 2)
        .expect("reaching next_prune_at triggers candidate snapshot");
    assert_eq!(candidates.len(), 2);

    // Simulate a concurrent heartbeat inserting a brand-new active run while the DB sweep runs.
    assert!(
        cache
            .record_delta(org_a.clone(), concurrent_new.clone(), 30, 2)
            .is_none()
    );

    let checked: HashSet<_> = candidates.into_iter().collect();
    let active: HashSet<_> = HashSet::from([(org_a.clone(), live_hard_ceiling.clone())]);

    let removed = cache.prune_inactive(&checked, &active, 2);
    assert_eq!(removed, 1);
    assert_eq!(cache.get(&org_a, &live_hard_ceiling), 7_500);
    assert_eq!(cache.get(&org_b, &completed), 0);
    assert_eq!(cache.get(&org_a, &concurrent_new), 30);

    cache.remove(&org_a, &concurrent_new);
    assert_eq!(cache.get(&org_a, &concurrent_new), 0);
}

#[tokio::test]
async fn progress_idempotency_store_releases_on_drop_and_waits_for_in_flight_commit() {
    let store = Arc::new(ProgressIdempotencyStore::with_max_keys_per_org(2));
    let org_a = OrgId::new("org_a").expect("valid org id");
    let org_b = OrgId::new("org_b").expect("valid org id");
    let ticket_a = TicketId::new("tkt_a").expect("valid ticket id");
    let ticket_b = TicketId::new("tkt_b").expect("valid ticket id");

    // (a) Dropping/cancelling an in-flight guard wakes waiters and lets a retry claim ownership.
    let leader_guard = store
        .acquire_or_wait(&org_a, &ticket_a, "hb-cancel")
        .await
        .expect("initial acquire must succeed");

    let waiter_store = Arc::clone(&store);
    let waiter_org = org_a.clone();
    let waiter_ticket = ticket_a.clone();
    let waiter = tokio::spawn(async move {
        waiter_store
            .acquire_or_wait(&waiter_org, &waiter_ticket, "hb-cancel")
            .await
    });
    tokio::task::yield_now().await;
    // Simulate cancellation of the leader future by dropping the guard without committing.
    drop(leader_guard);

    let retry_guard = waiter
        .await
        .expect("waiter task joined")
        .expect("retry must acquire ownership after leader cancellation");
    let committed_usage = ProjectUsage {
        active_secs: 75,
        attempts: 1,
        review_rounds: 0,
    };
    retry_guard.commit(committed_usage);

    // (b) Concurrent duplicate awaits in-flight leader until commit and receives committed usage.
    let leader_guard = store
        .acquire_or_wait(&org_a, &ticket_a, "hb-concurrent")
        .await
        .expect("leader acquires concurrent key");
    let dup_store = Arc::clone(&store);
    let dup_org = org_a.clone();
    let dup_ticket = ticket_a.clone();
    let dup = tokio::spawn(async move {
        dup_store
            .acquire_or_wait(&dup_org, &dup_ticket, "hb-concurrent")
            .await
    });
    tokio::task::yield_now().await;
    let expected_usage = ProjectUsage {
        active_secs: 120,
        attempts: 1,
        review_rounds: 0,
    };
    leader_guard.commit(expected_usage);
    let dup_outcome = dup.await.expect("dup task joined");
    assert!(matches!(dup_outcome, Err(usage) if usage == expected_usage));

    // (c) Tenant partitioning: noisy org_b filling its ring never evicts org_a's keys.
    for i in 0..4 {
        let g = store
            .acquire_or_wait(&org_b, &ticket_b, &format!("noisy-{i}"))
            .await
            .expect("org_b key acquired");
        g.commit(ProjectUsage::default());
    }
    assert!(matches!(
        store.acquire_or_wait(&org_a, &ticket_a, "hb-cancel").await,
        Err(usage) if usage == committed_usage
    ));
}
