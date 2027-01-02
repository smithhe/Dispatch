//! Generation, provider cache and tunnel ownership decisions. Adapters hold the
//! corresponding map lock from the snapshot through application of a transition.

/// MAX is a permanent tombstone. Even a fresh snapshot of it cannot authorize work.
pub fn advance(epoch: u64) -> u64 {
    epoch.saturating_add(1)
}

pub fn current(actual: u64, expected: u64) -> bool {
    actual != u64::MAX && actual == expected
}

/// For allocators that can refuse a new registration instead of invalidating one.
pub fn next_id(last: u64) -> Option<u64> {
    let next = advance(last);
    (next != u64::MAX).then_some(next)
}

pub fn can_start(actual: u64, expected: u64, reader_closed: bool, writer_closed: bool) -> bool {
    current(actual, expected) && !reader_closed && !writer_closed
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderMode {
    Acp,
    ManagedCodex,
    Uncached,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AgentEpochs {
    pub agent: u64,
    pub acp: u64,
    pub codex: u64,
    /// Fence uncached requests against newer pool selections without making
    /// concurrent uncached requests invalidate each other.
    pub pooled: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProviderEpochs {
    pub connection: u64,
    pub shutdown: u64,
    pub epochs: AgentEpochs,
}

/// Both removals and epoch writes must be applied together, before async teardown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheChange {
    pub next: AgentEpochs,
    pub remove_acp: bool,
    pub remove_codex: bool,
}

impl AgentEpochs {
    pub fn evict(self) -> CacheChange {
        CacheChange {
            next: Self {
                agent: advance(self.agent),
                ..self
            },
            remove_acp: true,
            remove_codex: true,
        }
    }
}

impl ProviderEpochs {
    pub fn allows(self, expected: Self, mode: ProviderMode, shutting_down: bool) -> bool {
        !shutting_down
            && current(self.connection, expected.connection)
            && current(self.shutdown, expected.shutdown)
            && current(self.epochs.agent, expected.epochs.agent)
            && match mode {
                ProviderMode::Acp => current(self.epochs.acp, expected.epochs.acp),
                ProviderMode::ManagedCodex => current(self.epochs.codex, expected.epochs.codex),
                ProviderMode::Uncached => current(self.epochs.pooled, expected.epochs.pooled),
            }
    }

    /// A mode choice evicts the opposing pool, even on a cache hit. Replacing
    /// a different fingerprint also invalidates outstanding same-mode checkouts.
    pub fn select(
        self,
        expected: Self,
        mode: ProviderMode,
        shutting_down: bool,
        replacing: bool,
    ) -> Option<CacheChange> {
        if !self.allows(expected, mode, shutting_down) {
            return None;
        }
        let remove_acp = replacing || mode != ProviderMode::Acp;
        let remove_codex = replacing || mode != ProviderMode::ManagedCodex;
        let mut next = self.epochs;
        if mode != ProviderMode::Uncached {
            next.pooled = advance(next.pooled);
        }
        if remove_acp {
            next.acp = advance(next.acp);
        }
        if remove_codex {
            next.codex = advance(next.codex);
        }
        // Do not install a replacement under an exhausted epoch.
        if (mode == ProviderMode::Acp && next.acp == u64::MAX)
            || (mode == ProviderMode::ManagedCodex && next.codex == u64::MAX)
        {
            return None;
        }
        Some(CacheChange {
            next,
            remove_acp,
            remove_codex,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Registration {
    pub connection: u64,
    pub id: u64,
}

impl Registration {
    pub fn reserve(actual: u64, expected: u64, occupied: bool, last_id: u64) -> Option<Self> {
        if occupied || !current(actual, expected) {
            return None;
        }
        Some(Self {
            connection: actual,
            id: next_id(last_id)?,
        })
    }

    pub fn owns(self, live: Self) -> bool {
        current(live.connection, self.connection) && current(live.id, self.id)
    }

    pub fn can_control(self, actual: u64, expected: u64, same_session: bool) -> bool {
        same_session && current(actual, expected) && self.connection == expected
    }
}

/// Occupancy counts guards (including detached interrupt deliveries), not map
/// entries. A retired guard still owes one decrement but cannot erase its successor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnLease {
    pub registration: Registration,
    released: bool,
}

impl TurnLease {
    pub fn acquire(registration: Registration, active: &mut usize) -> Option<Self> {
        *active = active.checked_add(1)?;
        Some(Self {
            registration,
            released: false,
        })
    }

    /// Returns whether the adapter should remove the route for this turn ID.
    pub fn release(&mut self, active: &mut usize, live: Option<Registration>) -> bool {
        if self.released {
            return false;
        }
        self.released = true;
        *active = active.saturating_sub(1);
        live.is_some_and(|owner| self.registration.owns(owner))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalAdmission {
    Ignore,
    Reject,
    Start,
}

/// Claim the ID before spawning the asynchronous decision-card registration.
pub fn admit_approval(
    actual: u64,
    expected: u64,
    already_claimed: bool,
    shutting_down: bool,
    cancelled: bool,
) -> ApprovalAdmission {
    if !current(actual, expected) || already_claimed {
        ApprovalAdmission::Ignore
    } else if shutting_down || cancelled {
        ApprovalAdmission::Reject
    } else {
        ApprovalAdmission::Start
    }
}
