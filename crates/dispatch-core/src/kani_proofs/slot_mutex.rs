use crate::domain::RuntimeKind;

/// Direct production proof over `crates/dispatch-core/src/domain.rs::RuntimeKind::requires_host`.
#[kani::proof]
fn verify_runtime_kind_requires_host_exhaustive() {
    let idx: u8 = kani::any();
    kani::assume((idx as usize) < RuntimeKind::ALL.len());
    let rt = RuntimeKind::ALL[idx as usize];

    assert!(rt.requires_host() == matches!(rt, RuntimeKind::Hermes));
}

const MAX_SLOTS: usize = 3;
const MAX_SEEN_EXEC_IDS: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq)]
struct ActiveSlot {
    agent_id: u8,
    ticket_id: u8,
    host_id: Option<u8>,
    exec_id: u8,
}

#[derive(Clone, Copy)]
struct SlotTable {
    entries: [Option<ActiveSlot>; MAX_SLOTS],
    /// Historical execution IDs ever acquired (retained across release cycles, mirroring
    /// `ExecutionLocks::executions` permanently rejecting reused `ExecutionId`s).
    seen_exec_ids: [Option<u8>; MAX_SEEN_EXEC_IDS],
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AcquireError {
    MissingRequiredHost,
    DuplicateExecId,
    AgentBusy,
    TicketBusy,
    SharedHostLocked,
    CapacityFull,
}

impl SlotTable {
    const fn empty() -> Self {
        Self {
            entries: [None; MAX_SLOTS],
            seen_exec_ids: [None; MAX_SEEN_EXEC_IDS],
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
                if slot.host_id == Some(host_id) {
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

    fn has_seen_exec_id(&self, exec_id: u8) -> bool {
        let mut i = 0;
        while i < MAX_SEEN_EXEC_IDS {
            if self.seen_exec_ids[i] == Some(exec_id) {
                return true;
            }
            i += 1;
        }
        false
    }

    fn record_seen_exec_id(&mut self, exec_id: u8) -> bool {
        let mut i = 0;
        while i < MAX_SEEN_EXEC_IDS {
            if self.seen_exec_ids[i].is_none() {
                self.seen_exec_ids[i] = Some(exec_id);
                return true;
            }
            i += 1;
        }
        false
    }

    fn try_acquire(&mut self, req: ActiveSlot) -> Result<(), AcquireError> {
        if self.has_seen_exec_id(req.exec_id) {
            return Err(AcquireError::DuplicateExecId);
        }
        // Check TicketBusy before AgentBusy to match `ExecutionLocks::acquire_slot` precedence.
        if self.count_ticket_slots(req.ticket_id) > 0 {
            return Err(AcquireError::TicketBusy);
        }
        if self.count_agent_slots(req.agent_id) > 0 {
            return Err(AcquireError::AgentBusy);
        }
        if let Some(hid) = req.host_id {
            if self.count_host_slots(hid) > 0 {
                return Err(AcquireError::SharedHostLocked);
            }
        }
        let mut i = 0;
        while i < MAX_SLOTS {
            if self.entries[i].is_none() {
                if !self.record_seen_exec_id(req.exec_id) {
                    return Err(AcquireError::CapacityFull);
                }
                self.entries[i] = Some(req);
                return Ok(());
            }
            i += 1;
        }
        Err(AcquireError::CapacityFull)
    }

    /// Mirrors `ExecutionRequest::for_subtask_and_agent` + `ExecutionLocks::acquire_slot`:
    /// rejects `RuntimeKind::Hermes` without an explicit `HostId` fail-closed.
    fn try_acquire_runtime(
        &mut self,
        agent_id: u8,
        ticket_id: u8,
        runtime: RuntimeKind,
        host_id: Option<u8>,
        exec_id: u8,
    ) -> Result<(), AcquireError> {
        if runtime.requires_host() && host_id.is_none() {
            return Err(AcquireError::MissingRequiredHost);
        }
        self.try_acquire(ActiveSlot {
            agent_id,
            ticket_id,
            host_id,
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

fn any_opt_host() -> Option<u8> {
    if kani::any::<bool>() {
        None
    } else {
        Some(kani::any::<u8>() & 0b11)
    }
}

#[kani::proof]
#[kani::unwind(5)]
fn verify_hermes_mandatory_host_and_shared_host_serialization() {
    let host_a: u8 = kani::any();
    let host_b: u8 = kani::any();

    let mut table = SlotTable::empty();
    let e0: u8 = kani::any();
    let e1: u8 = kani::any();
    let e2: u8 = kani::any();
    let e3: u8 = kani::any();
    kani::assume(e0 != e1 && e0 != e2 && e0 != e3 && e1 != e2 && e1 != e3 && e2 != e3);

    // Hermes without an explicit HostId MUST fail closed without acquiring any slot.
    assert!(
        table.try_acquire_runtime(1, 10, RuntimeKind::Hermes, None, e0)
            == Err(AcquireError::MissingRequiredHost)
    );
    assert!(table.count_agent_slots(1) == 0);
    assert!(table.count_ticket_slots(10) == 0);

    // First Hermes run acquires shared host `host_a`.
    assert!(
        table
            .try_acquire_runtime(1, 10, RuntimeKind::Hermes, Some(host_a), e1)
            .is_ok()
    );

    // Second Hermes agent on the SAME shared host MUST be rejected.
    assert!(
        table.try_acquire_runtime(2, 11, RuntimeKind::Hermes, Some(host_a), e2)
            == Err(AcquireError::SharedHostLocked)
    );
    assert!(table.count_host_slots(host_a) == 1);
    assert!(table.count_agent_slots(2) == 0);

    // Non-Hermes runtime pinned to the SAME shared host is also serialized.
    let rt = any_runtime();
    kani::assume(rt != RuntimeKind::Hermes);
    assert!(
        table.try_acquire_runtime(3, 12, rt, Some(host_a), e3)
            == Err(AcquireError::SharedHostLocked)
    );

    // Distinct Hermes agent on a DIFFERENT shared host succeeds concurrently.
    if host_b != host_a {
        assert!(
            table
                .try_acquire_runtime(2, 11, RuntimeKind::Hermes, Some(host_b), e2)
                .is_ok()
        );
        assert!(table.count_host_slots(host_a) == 1);
        assert!(table.count_host_slots(host_b) == 1);
    }

    // Isolated non-Hermes runtime without a shared host runs concurrently.
    assert!(table.try_acquire_runtime(3, 12, rt, None, e3).is_ok());
    assert!(table.count_agent_slots(3) == 1);
}

#[kani::proof]
#[kani::unwind(5)]
fn verify_busy_agent_ticket_and_exec_id_rejected() {
    let mut table = SlotTable::empty();
    let first = ActiveSlot {
        agent_id: kani::any::<u8>() & 0b11,
        ticket_id: kani::any::<u8>() & 0b11,
        host_id: any_opt_host(),
        exec_id: kani::any::<u8>() & 0b111,
    };
    let second = ActiveSlot {
        agent_id: kani::any::<u8>() & 0b11,
        ticket_id: kani::any::<u8>() & 0b11,
        host_id: any_opt_host(),
        exec_id: kani::any::<u8>() & 0b111,
    };

    assert!(table.try_acquire(first).is_ok());
    let res = table.try_acquire(second);

    if second.exec_id == first.exec_id {
        assert!(res == Err(AcquireError::DuplicateExecId));
    } else if second.ticket_id == first.ticket_id {
        assert!(res == Err(AcquireError::TicketBusy));
    } else if second.agent_id == first.agent_id {
        assert!(res == Err(AcquireError::AgentBusy));
    } else if matches!((first.host_id, second.host_id), (Some(h1), Some(h2)) if h1 == h2) {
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
        host_id: Some(1),
        exec_id: 100,
    };
    let s2 = ActiveSlot {
        agent_id: 2,
        ticket_id: 20,
        host_id: Some(2),
        exec_id: 200,
    };
    assert!(table.try_acquire(s1).is_ok());
    assert!(table.try_acquire(s2).is_ok());

    let rel_agent: u8 = kani::any();
    let rel_exec: u8 = kani::any();
    let before_s2_agent = table.count_agent_slots(2);
    let before_s2_ticket = table.count_ticket_slots(20);
    let before_s2_host = table.count_host_slots(2);

    let released = table.release_keyed(rel_agent, rel_exec);
    let expected_released =
        (rel_agent == 1 && rel_exec == 100) || (rel_agent == 2 && rel_exec == 200);
    assert!(released == expected_released);

    // If release did not target (agent 2, exec 200), slot 2 MUST remain completely intact.
    if !(rel_agent == 2 && rel_exec == 200) {
        assert!(table.count_agent_slots(2) == before_s2_agent);
        assert!(table.count_ticket_slots(20) == before_s2_ticket);
        assert!(table.count_host_slots(2) == before_s2_host);
        assert!(table.has_exec_id(200));
    }
    // Wrong exec_id or wrong agent_id for slot 1 cannot evict slot 1.
    if !(rel_agent == 1 && rel_exec == 100) {
        assert!(table.count_agent_slots(1) == 1);
        assert!(table.count_ticket_slots(10) == 1);
        assert!(table.count_host_slots(1) == 1);
    }
    // On a matching release: all freed agent/ticket/host locks drop to 0, duplicate release is a
    // no-op, reusing the released `exec_id` remains permanently rejected (matching
    // `ExecutionLocks::executions`), and re-acquiring the freed slot with a fresh `exec_id` succeeds.
    if released {
        let (freed_ticket, freed_host) = if rel_agent == 1 { (10, 1) } else { (20, 2) };
        assert!(table.count_agent_slots(rel_agent) == 0);
        assert!(table.count_ticket_slots(freed_ticket) == 0);
        assert!(table.count_host_slots(freed_host) == 0);
        assert!(!table.has_exec_id(rel_exec));
        assert!(!table.release_keyed(rel_agent, rel_exec));
        let reuse = table.try_acquire(ActiveSlot {
            agent_id: rel_agent,
            ticket_id: 99,
            host_id: None,
            exec_id: rel_exec,
        });
        assert!(reuse == Err(AcquireError::DuplicateExecId));
        let reacquire = table.try_acquire(ActiveSlot {
            agent_id: rel_agent,
            ticket_id: freed_ticket,
            host_id: Some(freed_host),
            exec_id: 250,
        });
        assert!(reacquire.is_ok());
    }
}
