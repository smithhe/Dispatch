use crate::domain::RuntimeKind;

const MAX_SLOTS: usize = 3;

#[derive(Clone, Copy, PartialEq, Eq)]
enum HostProfile {
    Isolated,
    SharedHost(u8),
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct ActiveSlot {
    agent_id: u8,
    ticket_id: u8,
    host: HostProfile,
    exec_id: u8,
}

#[derive(Clone, Copy)]
struct SlotTable {
    entries: [Option<ActiveSlot>; MAX_SLOTS],
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AcquireError {
    DuplicateExecId,
    AgentBusy,
    TicketBusy,
    SharedHostLocked,
    CapacityFull,
}

fn default_host_profile(runtime: RuntimeKind, host_id: u8) -> HostProfile {
    match runtime {
        RuntimeKind::Hermes => HostProfile::SharedHost(host_id),
        RuntimeKind::Codex | RuntimeKind::CursorCloud | RuntimeKind::Antigravity => {
            HostProfile::Isolated
        }
    }
}

impl SlotTable {
    const fn empty() -> Self {
        Self {
            entries: [None; MAX_SLOTS],
        }
    }

    fn count_agent_slots(&self, agent_id: u8) -> usize {
        let mut count = 0;
        let mut i = 0;
        while i < MAX_SLOTS {
            if let Some(slot) = self.entries[i] {
                if slot.agent_id == agent_id {
                    count += 1;
                }
            }
            i += 1;
        }
        count
    }

    fn count_ticket_slots(&self, ticket_id: u8) -> usize {
        let mut count = 0;
        let mut i = 0;
        while i < MAX_SLOTS {
            if let Some(slot) = self.entries[i] {
                if slot.ticket_id == ticket_id {
                    count += 1;
                }
            }
            i += 1;
        }
        count
    }

    fn count_host_slots(&self, host_id: u8) -> usize {
        let mut count = 0;
        let mut i = 0;
        while i < MAX_SLOTS {
            if let Some(slot) = self.entries[i] {
                if slot.host == HostProfile::SharedHost(host_id) {
                    count += 1;
                }
            }
            i += 1;
        }
        count
    }

    fn has_exec_id(&self, exec_id: u8) -> bool {
        let mut i = 0;
        while i < MAX_SLOTS {
            if let Some(slot) = self.entries[i] {
                if slot.exec_id == exec_id {
                    return true;
                }
            }
            i += 1;
        }
        false
    }

    fn try_acquire(&mut self, req: ActiveSlot) -> Result<(), AcquireError> {
        if self.has_exec_id(req.exec_id) {
            return Err(AcquireError::DuplicateExecId);
        }
        if self.count_agent_slots(req.agent_id) > 0 {
            return Err(AcquireError::AgentBusy);
        }
        if self.count_ticket_slots(req.ticket_id) > 0 {
            return Err(AcquireError::TicketBusy);
        }
        if let HostProfile::SharedHost(hid) = req.host {
            if self.count_host_slots(hid) > 0 {
                return Err(AcquireError::SharedHostLocked);
            }
        }
        let mut i = 0;
        while i < MAX_SLOTS {
            if self.entries[i].is_none() {
                self.entries[i] = Some(req);
                return Ok(());
            }
            i += 1;
        }
        Err(AcquireError::CapacityFull)
    }

    fn try_acquire_runtime(
        &mut self,
        agent_id: u8,
        ticket_id: u8,
        runtime: RuntimeKind,
        host_id: u8,
        exec_id: u8,
    ) -> Result<(), AcquireError> {
        self.try_acquire(ActiveSlot {
            agent_id,
            ticket_id,
            host: default_host_profile(runtime, host_id),
            exec_id,
        })
    }

    /// Keyed release: only evicts a slot when BOTH `agent_id` and `exec_id` match.
    fn release_keyed(&mut self, agent_id: u8, exec_id: u8) -> bool {
        let mut i = 0;
        while i < MAX_SLOTS {
            if let Some(slot) = self.entries[i] {
                if slot.agent_id == agent_id && slot.exec_id == exec_id {
                    self.entries[i] = None;
                    return true;
                }
            }
            i += 1;
        }
        false
    }
}

fn any_runtime() -> RuntimeKind {
    let idx: u8 = kani::any();
    kani::assume((idx as usize) < RuntimeKind::ALL.len());
    RuntimeKind::ALL[idx as usize]
}

fn any_host_profile() -> HostProfile {
    if kani::any::<bool>() {
        HostProfile::Isolated
    } else {
        HostProfile::SharedHost(kani::any::<u8>() & 0b11)
    }
}

#[kani::proof]
#[kani::unwind(5)]
fn verify_hermes_defaults_to_shared_host_and_serializes() {
    let host_a: u8 = kani::any();
    let host_b: u8 = kani::any();
    assert!(default_host_profile(RuntimeKind::Hermes, host_a) == HostProfile::SharedHost(host_a));

    let mut table = SlotTable::empty();
    let e1: u8 = kani::any();
    let e2: u8 = kani::any();
    let e3: u8 = kani::any();
    kani::assume(e1 != e2 && e1 != e3 && e2 != e3);

    // First Hermes run acquires shared host `host_a`.
    assert!(
        table
            .try_acquire_runtime(1, 10, RuntimeKind::Hermes, host_a, e1)
            .is_ok()
    );

    // Second Hermes agent on the SAME shared host MUST be rejected.
    assert!(
        table.try_acquire_runtime(2, 11, RuntimeKind::Hermes, host_a, e2)
            == Err(AcquireError::SharedHostLocked)
    );
    assert!(table.count_host_slots(host_a) == 1);
    assert!(table.count_agent_slots(2) == 0);

    // Distinct Hermes agent on a DIFFERENT shared host succeeds concurrently.
    if host_b != host_a {
        assert!(
            table
                .try_acquire_runtime(2, 11, RuntimeKind::Hermes, host_b, e2)
                .is_ok()
        );
        assert!(table.count_host_slots(host_a) == 1);
        assert!(table.count_host_slots(host_b) == 1);
    }

    // Isolated non-Hermes runtime (Codex / CursorCloud / Antigravity) runs concurrently
    // even when passing the same host_a parameter.
    let rt = any_runtime();
    kani::assume(rt != RuntimeKind::Hermes);
    assert!(table.try_acquire_runtime(3, 12, rt, host_a, e3).is_ok());
    assert!(table.count_agent_slots(3) == 1);
}

#[kani::proof]
#[kani::unwind(5)]
fn verify_busy_agent_ticket_and_exec_id_rejected() {
    let mut table = SlotTable::empty();
    let first = ActiveSlot {
        agent_id: kani::any::<u8>() & 0b11,
        ticket_id: kani::any::<u8>() & 0b11,
        host: any_host_profile(),
        exec_id: kani::any::<u8>() & 0b111,
    };
    let second = ActiveSlot {
        agent_id: kani::any::<u8>() & 0b11,
        ticket_id: kani::any::<u8>() & 0b11,
        host: any_host_profile(),
        exec_id: kani::any::<u8>() & 0b111,
    };

    assert!(table.try_acquire(first).is_ok());
    let res = table.try_acquire(second);

    if second.exec_id == first.exec_id {
        assert!(res == Err(AcquireError::DuplicateExecId));
    } else if second.agent_id == first.agent_id {
        assert!(res == Err(AcquireError::AgentBusy));
    } else if second.ticket_id == first.ticket_id {
        assert!(res == Err(AcquireError::TicketBusy));
    } else if matches!(
        (first.host, second.host),
        (HostProfile::SharedHost(h1), HostProfile::SharedHost(h2)) if h1 == h2
    ) {
        assert!(res == Err(AcquireError::SharedHostLocked));
    } else {
        assert!(res.is_ok());
    }

    // Invariant: no agent, ticket, or shared host ever holds > 1 active slot.
    let probe_id: u8 = kani::any::<u8>() & 0b11;
    assert!(table.count_agent_slots(probe_id) <= 1);
    assert!(table.count_ticket_slots(probe_id) <= 1);
    assert!(table.count_host_slots(probe_id) <= 1);
}

#[kani::proof]
#[kani::unwind(5)]
fn verify_keyed_release_isolation() {
    let mut table = SlotTable::empty();
    let s1 = ActiveSlot {
        agent_id: 1,
        ticket_id: 10,
        host: HostProfile::SharedHost(1),
        exec_id: 100,
    };
    let s2 = ActiveSlot {
        agent_id: 2,
        ticket_id: 20,
        host: HostProfile::SharedHost(2),
        exec_id: 200,
    };
    assert!(table.try_acquire(s1).is_ok());
    assert!(table.try_acquire(s2).is_ok());

    let rel_agent: u8 = kani::any();
    let rel_exec: u8 = kani::any();
    let before_s2_agent = table.count_agent_slots(2);
    let before_s2_host = table.count_host_slots(2);

    let released = table.release_keyed(rel_agent, rel_exec);

    // If release did not target (agent 2, exec 200), slot 2 MUST remain completely intact.
    if !(rel_agent == 2 && rel_exec == 200) {
        assert!(table.count_agent_slots(2) == before_s2_agent);
        assert!(table.count_host_slots(2) == before_s2_host);
        assert!(table.has_exec_id(200));
    }
    // Wrong exec_id or wrong agent_id for slot 1 cannot evict slot 1.
    if !(rel_agent == 1 && rel_exec == 100) {
        assert!(table.count_agent_slots(1) == 1);
        assert!(table.count_host_slots(1) == 1);
    }
    // Duplicate release after a successful release is always a no-op.
    if released {
        assert!(!table.release_keyed(rel_agent, rel_exec));
    }
}
