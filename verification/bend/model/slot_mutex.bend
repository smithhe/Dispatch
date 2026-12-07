import Base

# Dispatch execution runtimes (mirrors crates/dispatch-core RuntimeKind).
type RuntimeKind is Data:
  Codex{}
  Hermes{}
  CursorCloud{}
  Antigravity{}

# Execution host isolation profile.
# Isolated runtimes may run concurrently across distinct agents;
# SharedHost profiles serialize all runs sharing the same host_id
# (e.g., serialized Hermes host execution).
type HostProfile is Data:
  Isolated{}
  SharedHost{host_id: Nat}

# Default host profile mapping for each Dispatch runtime.
def default_host_profile(runtime: RuntimeKind, host_id: Nat) -> HostProfile:
  match runtime:
    case Hermes{}:
      SharedHost{host_id}
    case Codex{}:
      Isolated{}
    case CursorCloud{}:
      Isolated{}
    case Antigravity{}:
      Isolated{}

# An active execution slot currently held by an agent on a host profile.
type ActiveSlot is Data:
  ActiveSlot{agent_id: Nat, host: HostProfile, exec_id: Nat}

# Outcome of attempting to acquire an execution slot.
type AcquireResult is Data:
  Acquired{slots: List<&2, ActiveSlot>}
  Rejected{slots: List<&2, ActiveSlot>}

# Extract the resulting scheduler state from an AcquireResult.
def result_slots(res: AcquireResult) -> List<&2, ActiveSlot>:
  match res:
    case Acquired{slots}:
      slots
    case Rejected{slots}:
      slots

def is_acquired(res: AcquireResult) -> Bool:
  match res:
    case Acquired{_}:
      True{}
    case Rejected{_}:
      False{}

# Returns True iff the given slot occupies SharedHost{host_id}.
def slot_uses_host(slot: ActiveSlot, host_id: Nat) -> Bool:
  match slot:
    case ActiveSlot{_, host, _}:
      match host:
        case Isolated{}:
          False{}
        case SharedHost{hid}:
          Nat.is_eq(hid, host_id)

def add_if(cond: Bool, n: Nat) -> Nat:
  match cond:
    case True{}:
      1n+n
    case False{}:
      n

# Count active slots currently held by agent_id.
def count_agent_slots(slots: List<&2, ActiveSlot>, +agent_id: Nat) -> Nat:
  match slots:
    case Nil{}:
      0n
    case Con{ActiveSlot{aid, _, _}, rest}:
      add_if(Nat.is_eq(aid, agent_id), count_agent_slots(rest, agent_id))

# Count active slots currently running on SharedHost{host_id}.
def count_host_slots(slots: List<&2, ActiveSlot>, +host_id: Nat) -> Nat:
  match slots:
    case Nil{}:
      0n
    case Con{slot, rest}:
      add_if(slot_uses_host(slot, host_id), count_host_slots(rest, host_id))

# Count active slots currently holding exec_id.
def count_exec_slots(slots: List<&2, ActiveSlot>, +exec_id: Nat) -> Nat:
  match slots:
    case Nil{}:
      0n
    case Con{ActiveSlot{_, _, eid}, rest}:
      add_if(Nat.is_eq(eid, exec_id), count_exec_slots(rest, exec_id))

def is_nonzero(n: Nat) -> Bool:
  match n:
    case 0n:
      False{}
    case 1n+_:
      True{}

def has_agent_slot(slots: List<&2, ActiveSlot>, agent_id: Nat) -> Bool:
  is_nonzero(count_agent_slots(slots, agent_id))

def has_host_slot(slots: List<&2, ActiveSlot>, host_id: Nat) -> Bool:
  is_nonzero(count_host_slots(slots, host_id))

def has_exec_slot(slots: List<&2, ActiveSlot>, exec_id: Nat) -> Bool:
  is_nonzero(count_exec_slots(slots, exec_id))

# Check whether a requested host profile is blocked by current active slots.
def host_blocked(slots: List<&2, ActiveSlot>, host: HostProfile) -> Bool:
  match host:
    case Isolated{}:
      False{}
    case SharedHost{hid}:
      has_host_slot(slots, hid)

# Finalize slot acquisition from pre-evaluated guard predicates.
def acquire_if_allowed(
  agent_busy: Bool,
  host_busy: Bool,
  exec_busy: Bool,
  slots: List<&2, ActiveSlot>,
  req: ActiveSlot
) -> AcquireResult:
  match agent_busy host_busy exec_busy:
    case False{} False{} False{}:
      Acquired{Con{req, slots}}
    case _ _ _:
      Rejected{slots}

# Attempt to acquire a new execution slot while enforcing:
#   1. At most one active execution slot per agent_id.
#   2. At most one active execution slot per SharedHost{host_id}.
#   3. Unique active exec_id across all held slots.
def try_acquire(+slots: List<&2, ActiveSlot>, +req: ActiveSlot) -> AcquireResult:
  match req:
    case ActiveSlot{+aid, +host, +eid}:
      acquire_if_allowed(
        has_agent_slot(slots, aid),
        host_blocked(slots, host),
        has_exec_slot(slots, eid),
        slots,
        req)

# Runtime-aware acquisition entry point that derives HostProfile through
# default_host_profile so Hermes runs always enforce SharedHost serialization.
def try_acquire_runtime(
  +slots: List<&2, ActiveSlot>,
  agent_id: Nat,
  runtime: RuntimeKind,
  host_id: Nat,
  exec_id: Nat
) -> AcquireResult:
  try_acquire(
    slots,
    ActiveSlot{agent_id, default_host_profile(runtime, host_id), exec_id})

def keep_slot_if(
  keep: Bool,
  slot: ActiveSlot,
  rest: List<&2, ActiveSlot>
) -> List<&2, ActiveSlot>:
  match keep:
    case True{}:
      Con{slot, rest}
    case False{}:
      rest

# Release a slot keyed by both owning agent_id and confirmed exec_id.
def release_slot(
  slots: List<&2, ActiveSlot>,
  +agent_id: Nat,
  +exec_id: Nat
) -> List<&2, ActiveSlot>:
  match slots:
    case Nil{}:
      Nil{}
    case Con{ActiveSlot{+aid, host, +eid}, rest}:
      keep_slot_if(
        Bool.not(Bool.and(Nat.is_eq(aid, agent_id), Nat.is_eq(eid, exec_id))),
        ActiveSlot{aid, host, eid},
        release_slot(rest, agent_id, exec_id))
