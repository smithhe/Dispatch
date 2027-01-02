use crate::runtime::epoch_fence::{
    AgentEpochs, ApprovalAdmission, ProviderEpochs, ProviderMode, Registration, TurnLease,
    admit_approval, advance, can_start, current, next_id,
};

fn epochs() -> ProviderEpochs {
    ProviderEpochs {
        connection: kani::any(),
        shutdown: kani::any(),
        epochs: AgentEpochs {
            agent: kani::any(),
            acp: kani::any(),
            codex: kani::any(),
            pooled: kani::any(),
        },
    }
}

fn mode() -> ProviderMode {
    if kani::any() {
        ProviderMode::Acp
    } else if kani::any() {
        ProviderMode::ManagedCodex
    } else {
        ProviderMode::Uncached
    }
}

#[kani::proof]
fn verify_generation_progress_and_disconnect() {
    let generation: u64 = kani::any();
    let expected: u64 = kani::any();
    let read_closed: bool = kani::any();
    let write_closed: bool = kani::any();
    let next = advance(generation);
    if generation == u64::MAX {
        assert_eq!(next, generation);
    } else {
        assert_eq!(next, generation + 1);
    }
    assert_eq!(
        next_id(generation),
        (generation < u64::MAX - 1).then_some(next)
    );
    assert_eq!(
        current(generation, expected),
        generation == expected && generation < u64::MAX
    );
    assert_eq!(
        can_start(generation, expected, read_closed, write_closed),
        generation == expected && expected != u64::MAX && !(read_closed || write_closed)
    );
    assert!(!can_start(next, generation, false, false));
    let before = epochs();
    let after = ProviderEpochs {
        connection: advance(before.connection),
        ..before
    };
    let kind = mode();
    assert!(!after.allows(before, kind, false));
    assert!(after.select(before, kind, false, false).is_none());
    assert!(Registration::reserve(next, generation, false, 0).is_none());
}

#[kani::proof]
fn verify_provider_checkout_and_install_guards() {
    let actual = epochs();
    let snapshot = epochs();
    let stopped: bool = kani::any();
    let kind = mode();
    let valid_mode = match kind {
        ProviderMode::Acp => {
            actual.epochs.acp == snapshot.epochs.acp && snapshot.epochs.acp != u64::MAX
        }
        ProviderMode::ManagedCodex => {
            actual.epochs.codex == snapshot.epochs.codex && snapshot.epochs.codex != u64::MAX
        }
        ProviderMode::Uncached => {
            actual.epochs.pooled == snapshot.epochs.pooled && snapshot.epochs.pooled != u64::MAX
        }
    };
    let valid = !stopped
        && valid_mode
        && actual.connection == snapshot.connection
        && snapshot.connection != u64::MAX
        && actual.shutdown == snapshot.shutdown
        && snapshot.shutdown != u64::MAX
        && actual.epochs.agent == snapshot.epochs.agent
        && snapshot.epochs.agent != u64::MAX;
    assert_eq!(actual.allows(snapshot, kind, stopped), valid);
    let replacing: bool = kani::any();
    let exhausted = replacing
        && match kind {
            ProviderMode::Acp => actual.epochs.acp >= u64::MAX - 1,
            ProviderMode::ManagedCodex => actual.epochs.codex >= u64::MAX - 1,
            ProviderMode::Uncached => false,
        };
    let change = actual.select(snapshot, kind, stopped, replacing);
    assert_eq!(change.is_some(), valid && !exhausted);
    if let Some(change) = change {
        assert_eq!(change.remove_acp, replacing || kind != ProviderMode::Acp);
        assert_eq!(
            change.remove_codex,
            replacing || kind != ProviderMode::ManagedCodex
        );
        // Unchecked snapshot fields may be stale. Every update starts from the live cache.
        let live = actual.epochs;
        let next = |epoch, bump| if bump { advance(epoch) } else { epoch };
        assert_eq!(change.next.agent, live.agent);
        assert_eq!(change.next.acp, next(live.acp, change.remove_acp));
        assert_eq!(change.next.codex, next(live.codex, change.remove_codex));
        assert_eq!(
            change.next.pooled,
            next(live.pooled, kind != ProviderMode::Uncached)
        );
    }
}

#[kani::proof]
fn verify_provider_eviction_and_mode_switch() {
    let before = epochs();
    let eviction = before.epochs.evict();
    assert!(eviction.remove_acp && eviction.remove_codex);
    assert_eq!(
        eviction.next,
        AgentEpochs {
            agent: advance(before.epochs.agent),
            ..before.epochs
        }
    );
    let evicted = ProviderEpochs {
        epochs: eviction.next,
        ..before
    };
    assert!(evicted.select(before, mode(), false, kani::any()).is_none());

    let kind = mode();
    let replace: bool = kani::any();
    let change = before.select(before, kind, false, replace);
    let exhausted = replace
        && match kind {
            ProviderMode::Acp => before.epochs.acp >= u64::MAX - 1,
            ProviderMode::ManagedCodex => before.epochs.codex >= u64::MAX - 1,
            ProviderMode::Uncached => false,
        };
    assert_eq!(
        change.is_some(),
        before.allows(before, kind, false) && !exhausted
    );
    if let Some(change) = change {
        let after = ProviderEpochs {
            epochs: change.next,
            ..before
        };
        assert_eq!(after.epochs.agent, before.epochs.agent);
        if kind != ProviderMode::Uncached {
            assert_eq!(after.epochs.pooled, advance(before.epochs.pooled));
            assert!(
                after
                    .select(before, ProviderMode::Uncached, false, false)
                    .is_none()
            );
        } else {
            assert_eq!(after.epochs.pooled, before.epochs.pooled);
        }
        assert_eq!(
            change.remove_acp,
            replace || !matches!(kind, ProviderMode::Acp)
        );
        assert_eq!(
            change.remove_codex,
            replace || !matches!(kind, ProviderMode::ManagedCodex)
        );
        if change.remove_acp {
            assert_eq!(after.epochs.acp, advance(before.epochs.acp));
            assert!(
                after
                    .select(before, ProviderMode::Acp, false, false)
                    .is_none()
            );
        } else {
            assert_eq!(after.epochs.acp, before.epochs.acp);
        }
        if change.remove_codex {
            assert_eq!(after.epochs.codex, advance(before.epochs.codex));
            assert!(
                after
                    .select(before, ProviderMode::ManagedCodex, false, false)
                    .is_none()
            );
        } else {
            assert_eq!(after.epochs.codex, before.epochs.codex);
        }
        assert!(after.allows(after, kind, false));
    }
}

#[kani::proof]
fn verify_tunnel_registration_and_control_correlation() {
    let (actual, expected, last, id): (u64, u64, u64, u64) = kani::any();
    let occupied = kani::any();
    let route = Registration::reserve(actual, expected, occupied, last);
    assert_eq!(
        route.is_some(),
        !occupied && actual == expected && expected < u64::MAX && last < u64::MAX - 1
    );
    if let Some(route) = route {
        assert_eq!(route.connection, expected);
        assert_eq!(route.id, last + 1);
    }
    let owner = Registration {
        connection: expected,
        id,
    };
    let live = Registration {
        connection: actual,
        id: last,
    };
    assert_eq!(
        owner.owns(live),
        expected == actual && actual != u64::MAX && id == last && last != u64::MAX
    );
    let session = kani::any();
    let rpc = kani::any();
    assert_eq!(
        owner.can_control(actual, rpc, session),
        session && rpc == actual && actual == expected && rpc < u64::MAX
    );
}

#[kani::proof]
fn verify_turn_duplicate_retirement_and_teardown() {
    let mut active: usize = kani::any();
    let initial = active;
    let first = Registration::reserve(0, 0, false, 0).unwrap();
    let lease = TurnLease::acquire(first, &mut active);
    assert_eq!(lease.is_some(), initial < usize::MAX);
    let Some(mut old) = lease else {
        assert_eq!(active, initial);
        return;
    };
    assert_eq!(active, initial + 1);
    assert!(Registration::reserve(0, 0, true, first.id).is_none());
    if initial < usize::MAX - 1 {
        let replacement = Registration::reserve(0, 0, false, first.id).unwrap();
        let mut new = TurnLease::acquire(replacement, &mut active).unwrap();
        assert_eq!(active, initial + 2);
        assert!(!old.release(&mut active, Some(replacement)));
        assert!(!old.release(&mut active, Some(replacement)));
        assert_eq!(active, initial + 1);
        assert!(new.release(&mut active, Some(replacement)));
        assert!(!new.release(&mut active, Some(replacement)));
    } else {
        assert!(!old.release(&mut active, None));
    }
    assert_eq!(active, initial);

    // Even if the count was reset, the owner must still remove its route.
    let mut lease = TurnLease::acquire(first, &mut active).unwrap();
    active = 0;
    assert!(lease.release(&mut active, Some(first)));
    assert_eq!(active, 0);
}

#[kani::proof]
fn verify_approval_generation_and_duplicate_fence() {
    let (actual, expected): (u64, u64) = kani::any();
    let (duplicate, stopped, cancelled): (bool, bool, bool) = kani::any();
    let admission = admit_approval(actual, expected, duplicate, stopped, cancelled);
    let fresh = expected == actual && actual < u64::MAX && !duplicate;
    assert_eq!(admission == ApprovalAdmission::Ignore, !fresh);
    assert_eq!(
        admission == ApprovalAdmission::Reject,
        fresh && (stopped || cancelled)
    );
    assert_eq!(
        admission == ApprovalAdmission::Start,
        fresh && !stopped && !cancelled
    );
}

#[kani::proof]
fn verify_provider_install_then_invalidate() {
    let initial = epochs();
    let pool = if kani::any() {
        ProviderMode::Acp
    } else {
        ProviderMode::ManagedCodex
    };
    let Some(install) = initial.select(initial, pool, false, kani::any()) else {
        return;
    };
    let installed = ProviderEpochs {
        epochs: install.next,
        ..initial
    };
    assert!(installed.allows(installed, pool, false));
    let change = if kani::any() {
        Some(installed.epochs.evict())
    } else if kani::any() {
        installed.select(installed, ProviderMode::Uncached, false, false)
    } else if kani::any() {
        installed.select(installed, pool, false, true)
    } else {
        let other = if pool == ProviderMode::Acp {
            ProviderMode::ManagedCodex
        } else {
            ProviderMode::Acp
        };
        installed.select(installed, other, false, false)
    };
    let Some(change) = change else { return };
    assert!(if pool == ProviderMode::Acp {
        change.remove_acp
    } else {
        change.remove_codex
    });
    let after = ProviderEpochs {
        epochs: change.next,
        ..installed
    };
    assert!(!after.allows(installed, pool, false));
    assert!(after.select(installed, pool, false, kani::any()).is_none());
}
