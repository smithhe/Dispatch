use crate::runtime::host_scheduler::HostSlots;

#[kani::proof]
fn verify_host_slot_admission_and_capacity_changes() {
    let mut slots = HostSlots::default();
    let initial: Option<u32> = kani::any();
    let update: Option<u32> = kani::any();
    let changed: bool = kani::any();
    let active: usize = kani::any();
    slots.active = active;
    let mut unhydrated = slots;
    assert!(!unhydrated.reserve(&mut None, kani::any(), false));
    slots.hydrate(initial);
    if changed {
        slots.update_limit(update);
    }
    slots.hydrate(kani::any()); // stale DB read
    assert_eq!(slots.active(), active);
    let limit = if changed { update } else { initial };
    let ahead: bool = kani::any();
    let mut owner: Option<u64> = kani::any();
    let old = owner;
    let token = kani::any();
    let granted = slots.reserve(&mut owner, token, ahead);
    let room = match limit {
        Some(0) => active == 0,
        Some(n) => active < n as usize,
        None => active != usize::MAX,
    };
    assert_eq!(granted, room && !ahead && old.is_none());
    if granted {
        assert_eq!(owner, Some(token));
        assert_eq!(slots.active(), active + 1);
        if let Some(cap) = limit {
            assert!(slots.active() <= (cap as usize).max(1));
        }
    } else {
        assert_eq!(owner, old);
        assert_eq!(slots.active(), active);
    }
}

#[kani::proof]
fn verify_host_slot_keyed_release_and_underflow() {
    let mut slots = HostSlots::default();
    let active: usize = kani::any();
    slots.active = active;
    let token: u64 = kani::any();
    let mut owner: Option<u64> = kani::any();
    let old = owner;
    if slots.release(&mut owner, token) {
        assert_eq!(old, Some(token));
        assert_eq!(owner, None);
        assert!(active > 0);
        assert_eq!(slots.active(), active - 1);
    } else {
        assert!(old != Some(token) || active == 0);
        assert_eq!(owner, old);
        assert_eq!(slots.active(), active);
    }
}

#[kani::proof]
fn verify_host_slot_shrink_drain_and_reuse() {
    let mut slots = HostSlots::default();
    let (a, b, c): (u64, u64, u64) = kani::any();
    kani::assume(a != b && a != c && b != c);
    let (mut first, mut second) = (None, None);
    slots.hydrate(Some(2));
    assert!(slots.reserve(&mut first, a, false));
    assert!(slots.reserve(&mut second, b, false));
    slots.update_limit(Some(1));
    assert!(slots.release(&mut first, a));
    assert!(!slots.release(&mut first, a));
    assert!(!slots.reserve(&mut first, c, false));
    assert_eq!(slots.active(), 1);
    slots.update_limit(if kani::any() { Some(2) } else { None });
    assert!(slots.reserve(&mut first, c, false));
    assert!(!slots.release(&mut first, a));
    assert!(!slots.release(&mut second, c));
    assert_eq!(slots.active(), 2);
    assert!(slots.release(&mut first, c));
    assert!(slots.release(&mut second, b));
    assert_eq!(slots.active(), 0);
}
