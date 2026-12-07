import Base

# Execution lifecycle state for an active or finished agent run.
# Extends crates/dispatch-core ExecutionOutcome with explicit Cancelling
# and confirmed Failed terminal states for formal transition modeling.
type ExecutionState is Data:
  Running{}
  Cancelling{}
  UnknownHold{}
  Completed{}
  Failed{}
  Cancelled{}

# Whether the execution still holds its agent/host execution slot.
type OwnershipStatus is Data:
  Held{}
  Released{}

# Events observed by the execution supervisor.
type ExecutionEvent is Data:
  RequestCancel{}
  TransportLost{}
  ConfirmCompleted{}
  ConfirmFailed{}
  ConfirmCancelled{}
  ReconcileCompleted{}
  ReconcileFailed{}
  ReconcileCancelled{}
  AttemptAutoReplay{}

# Tracked execution slot record combining lifecycle state, slot ownership,
# and whether automatic replay has been armed.
type SlotRecord is Data:
  SlotRecord{
    state: ExecutionState,
    ownership: OwnershipStatus,
    auto_replay: Bool
  }

def ownership_is_held(o: OwnershipStatus) -> Bool:
  match o:
    case Held{}:
      True{}
    case Released{}:
      False{}

def ownership_is_released(o: OwnershipStatus) -> Bool:
  match o:
    case Held{}:
      False{}
    case Released{}:
      True{}

# True iff the execution has reached a confirmed terminal outcome.
def is_confirmed_terminal(s: ExecutionState) -> Bool:
  match s:
    case Running{}:
      False{}
    case Cancelling{}:
      False{}
    case UnknownHold{}:
      False{}
    case Completed{}:
      True{}
    case Failed{}:
      True{}
    case Cancelled{}:
      True{}

# True iff the execution is in an uncertain or in-flight cancellation hold state.
def is_uncertain_held(s: ExecutionState) -> Bool:
  match s:
    case Cancelling{}:
      True{}
    case UnknownHold{}:
      True{}
    case _:
      False{}

# True iff Dispatch may safely release the agent's active execution slot.
def allows_slot_release(s: ExecutionState) -> Bool:
  match s:
    case Running{}:
      False{}
    case Cancelling{}:
      False{}
    case UnknownHold{}:
      False{}
    case Completed{}:
      True{}
    case Failed{}:
      True{}
    case Cancelled{}:
      True{}

# Only a confirmed Failed outcome may be considered for policy-governed retry;
# Running, Cancelling, UnknownHold, Completed, and Cancelled never auto-replay.
def allows_auto_replay(s: ExecutionState) -> Bool:
  match s:
    case Failed{}:
      True{}
    case _:
      False{}

# True iff the event is a confirmed terminal completion from an active/cancelling run.
def is_confirmed_terminal_event(ev: ExecutionEvent) -> Bool:
  match ev:
    case ConfirmCompleted{}:
      True{}
    case ConfirmFailed{}:
      True{}
    case ConfirmCancelled{}:
      True{}
    case _:
      False{}

# True iff the event is an explicit operator or reconciler resolution.
def is_reconciliation_event(ev: ExecutionEvent) -> Bool:
  match ev:
    case ReconcileCompleted{}:
      True{}
    case ReconcileFailed{}:
      True{}
    case ReconcileCancelled{}:
      True{}
    case _:
      False{}

# State invariant for SlotRecord:
#   - Non-terminal states (Running, Cancelling, UnknownHold) always keep
#     ownership Held and auto_replay False.
#   - Confirmed terminal states (Completed, Failed, Cancelled) have ownership
#     Released, and Completed/Cancelled keep auto_replay False.
def record_safe(rec: SlotRecord) -> Bool:
  match rec:
    case SlotRecord{state, ownership, auto_replay}:
      match state:
        case Running{}:
          Bool.and(ownership_is_held(ownership), Bool.not(auto_replay))
        case Cancelling{}:
          Bool.and(ownership_is_held(ownership), Bool.not(auto_replay))
        case UnknownHold{}:
          Bool.and(ownership_is_held(ownership), Bool.not(auto_replay))
        case Completed{}:
          Bool.and(ownership_is_released(ownership), Bool.not(auto_replay))
        case Cancelled{}:
          Bool.and(ownership_is_released(ownership), Bool.not(auto_replay))
        case Failed{}:
          ownership_is_released(ownership)

def record_state(rec: SlotRecord) -> ExecutionState:
  match rec:
    case SlotRecord{s, _, _}:
      s

def record_ownership(rec: SlotRecord) -> OwnershipStatus:
  match rec:
    case SlotRecord{_, o, _}:
      o

def record_auto_replay(rec: SlotRecord) -> Bool:
  match rec:
    case SlotRecord{_, _, r}:
      r

# Initial record for a newly started execution.
def start_execution() -> SlotRecord:
  SlotRecord{Running{}, Held{}, False{}}

# State transition function for the execution supervisor.
def step_execution(+rec: SlotRecord, ev: ExecutionEvent) -> SlotRecord:
  match rec:
    case SlotRecord{state, _, _}:
      match state ev:
        case Running{} RequestCancel{}:
          SlotRecord{Cancelling{}, Held{}, False{}}
        case Running{} TransportLost{}:
          SlotRecord{UnknownHold{}, Held{}, False{}}
        case Running{} ConfirmCompleted{}:
          SlotRecord{Completed{}, Released{}, False{}}
        case Running{} ConfirmFailed{}:
          SlotRecord{Failed{}, Released{}, False{}}
        case Running{} ConfirmCancelled{}:
          SlotRecord{Cancelled{}, Released{}, False{}}
        case Running{} _:
          rec
        case Cancelling{} TransportLost{}:
          SlotRecord{UnknownHold{}, Held{}, False{}}
        case Cancelling{} ConfirmCompleted{}:
          SlotRecord{Completed{}, Released{}, False{}}
        case Cancelling{} ConfirmFailed{}:
          SlotRecord{Cancelled{}, Released{}, False{}}
        case Cancelling{} ConfirmCancelled{}:
          SlotRecord{Cancelled{}, Released{}, False{}}
        case Cancelling{} _:
          rec
        case UnknownHold{} ReconcileCompleted{}:
          SlotRecord{Completed{}, Released{}, False{}}
        case UnknownHold{} ReconcileFailed{}:
          SlotRecord{Failed{}, Released{}, False{}}
        case UnknownHold{} ReconcileCancelled{}:
          SlotRecord{Cancelled{}, Released{}, False{}}
        case UnknownHold{} _:
          rec
        case Failed{} AttemptAutoReplay{}:
          SlotRecord{Failed{}, Released{}, True{}}
        case Failed{} _:
          rec
        case Completed{} _:
          rec
        case Cancelled{} _:
          rec
