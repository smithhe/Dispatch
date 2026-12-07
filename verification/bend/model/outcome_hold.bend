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
# monotonic operator cancellation intent, and whether automatic replay is armed.
type SlotRecord is Data:
  SlotRecord{
    state: ExecutionState,
    ownership: OwnershipStatus,
    cancel_requested: Bool,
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
#   - Running and UnknownHold keep ownership Held and auto_replay False.
#   - Cancelling keeps ownership Held, cancel_requested True, and auto_replay False.
#   - Completed and Cancelled have ownership Released and auto_replay False.
#   - Failed has ownership Released and forbids auto_replay whenever cancel_requested is True.
def record_safe(rec: SlotRecord) -> Bool:
  match rec:
    case SlotRecord{state, ownership, cancel_requested, auto_replay}:
      match state:
        case Running{}:
          Bool.and(ownership_is_held(ownership), Bool.not(auto_replay))
        case Cancelling{}:
          Bool.and(
            ownership_is_held(ownership),
            Bool.and(cancel_requested, Bool.not(auto_replay)))
        case UnknownHold{}:
          Bool.and(ownership_is_held(ownership), Bool.not(auto_replay))
        case Completed{}:
          Bool.and(ownership_is_released(ownership), Bool.not(auto_replay))
        case Cancelled{}:
          Bool.and(ownership_is_released(ownership), Bool.not(auto_replay))
        case Failed{}:
          Bool.and(
            ownership_is_released(ownership),
            Bool.or(Bool.not(cancel_requested), Bool.not(auto_replay)))

def record_state(rec: SlotRecord) -> ExecutionState:
  match rec:
    case SlotRecord{s, _, _, _}:
      s

def record_ownership(rec: SlotRecord) -> OwnershipStatus:
  match rec:
    case SlotRecord{_, o, _, _}:
      o

def record_cancel_requested(rec: SlotRecord) -> Bool:
  match rec:
    case SlotRecord{_, _, c, _}:
      c

def record_auto_replay(rec: SlotRecord) -> Bool:
  match rec:
    case SlotRecord{_, _, _, r}:
      r

# Initial record for a newly started execution.
def start_execution() -> SlotRecord:
  SlotRecord{Running{}, Held{}, False{}, False{}}

# Reconciling an UnknownHold run that failed: if operator cancellation was ever
# requested, land in non-replayable Cancelled; otherwise land in Failed.
def reconcile_failed_outcome(cancel_requested: Bool) -> SlotRecord:
  match cancel_requested:
    case True{}:
      SlotRecord{Cancelled{}, Released{}, True{}, False{}}
    case False{}:
      SlotRecord{Failed{}, Released{}, False{}, False{}}

# Re-arming replay on a confirmed Failed run is permitted only when cancellation
# was never requested.
def replay_if_not_cancelled(cancel_requested: Bool, rec: SlotRecord) -> SlotRecord:
  match cancel_requested:
    case True{}:
      rec
    case False{}:
      SlotRecord{Failed{}, Released{}, False{}, True{}}

# State transition function for the execution supervisor.
def step_execution(+rec: SlotRecord, ev: ExecutionEvent) -> SlotRecord:
  match rec:
    case SlotRecord{state, _, +cancel_req, _}:
      match state ev:
        case Running{} RequestCancel{}:
          SlotRecord{Cancelling{}, Held{}, True{}, False{}}
        case Running{} TransportLost{}:
          SlotRecord{UnknownHold{}, Held{}, cancel_req, False{}}
        case Running{} ConfirmCompleted{}:
          SlotRecord{Completed{}, Released{}, cancel_req, False{}}
        case Running{} ConfirmFailed{}:
          reconcile_failed_outcome(cancel_req)
        case Running{} ConfirmCancelled{}:
          SlotRecord{Cancelled{}, Released{}, True{}, False{}}
        case Running{} _:
          rec
        case Cancelling{} TransportLost{}:
          SlotRecord{UnknownHold{}, Held{}, True{}, False{}}
        case Cancelling{} ConfirmCompleted{}:
          SlotRecord{Completed{}, Released{}, True{}, False{}}
        case Cancelling{} ConfirmFailed{}:
          SlotRecord{Cancelled{}, Released{}, True{}, False{}}
        case Cancelling{} ConfirmCancelled{}:
          SlotRecord{Cancelled{}, Released{}, True{}, False{}}
        case Cancelling{} _:
          rec
        case UnknownHold{} RequestCancel{}:
          SlotRecord{UnknownHold{}, Held{}, True{}, False{}}
        case UnknownHold{} ReconcileCompleted{}:
          SlotRecord{Completed{}, Released{}, cancel_req, False{}}
        case UnknownHold{} ReconcileFailed{}:
          reconcile_failed_outcome(cancel_req)
        case UnknownHold{} ReconcileCancelled{}:
          SlotRecord{Cancelled{}, Released{}, True{}, False{}}
        case UnknownHold{} _:
          rec
        case Failed{} AttemptAutoReplay{}:
          replay_if_not_cancelled(cancel_req, rec)
        case Failed{} RequestCancel{}:
          SlotRecord{Failed{}, Released{}, True{}, False{}}
        case Failed{} _:
          rec
        case Completed{} _:
          rec
        case Cancelled{} _:
          rec

# Fold an arbitrary trace of supervisor events over a SlotRecord.
def run_events(events: List<&2, ExecutionEvent>, rec: SlotRecord) -> SlotRecord:
  match events:
    case Nil{}:
      rec
    case Con{ev, rest}:
      run_events(rest, step_execution(rec, ev))
