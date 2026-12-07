import Base
import ./model/slot_mutex.bend as Slot
import ./model/outcome_hold.bend as Hold
import ./model/goal_scope.bend as GoalScope
import ./model/review_gate.bend as Gate
import ./LAWS.bend as Laws

# ============================================================================
# Shared Proof Helpers (Bool, Empty, Nat)
# ============================================================================

def absurd(-A: Type, e: Empty) -> A:
  match e:

def bool_disc(b: Bool) -> Type:
  match b:
    case False{}:
      Unit
    case True{}:
      Empty

def false_ne_true(e: {False{} == True{} : Bool}) -> Empty:
  %e : bool_disc(_)
  Unit{}

def true_ne_false(e: {True{} == False{} : Bool}) -> Empty:
  false_ne_true(Equal.sym(Bool, True{}, False{}, e))

def bool_and_elim(
  -R: Type,
  a: Bool,
  b: Bool,
  e: {Bool.and(a, b) == True{} : Bool},
  k: {a == True{} : Bool} -> {b == True{} : Bool} -> R
) -> R:
  match a:
    case False{}:
      absurd(R, false_ne_true(e))
    case True{}:
      k({==}, e)

def bool_and_false_r(a: Bool) -> {Bool.and(a, False{}) == False{} : Bool}:
  match a:
    case False{}:
      {==}
    case True{}:
      {==}

def bool_and_true_both(
  a: Bool,
  b: Bool,
  ea: {a == True{} : Bool},
  eb: {b == True{} : Bool}
) -> {Bool.and(a, b) == True{} : Bool}:
  match a b:
    case True{} True{}:
      {==}
    case False{} _:
      absurd({Bool.and(False{}, b) == True{} : Bool}, false_ne_true(ea))
    case True{} False{}:
      absurd({Bool.and(True{}, False{}) == True{} : Bool}, false_ne_true(eb))

def bool_not_true_is_false(b: Bool, e: {Bool.not(b) == True{} : Bool}) ->
  {b == False{} : Bool}:
  match b:
    case False{}:
      {==}
    case True{}:
      absurd({True{} == False{} : Bool}, false_ne_true(e))

def nat_eq_sound(a: Nat, b: Nat, e: {Nat.is_eq(a, b) == True{} : Bool}) ->
  {a == b : Nat}:
  match a b:
    case 0n 0n:
      {==}
    case 0n 1n+bp:
      absurd({0n == 1n+bp : Nat}, false_ne_true(e))
    case 1n+ap 0n:
      absurd({1n+ap == 0n : Nat}, false_ne_true(e))
    case 1n+ap 1n+bp:
      Equal.cong(Nat, Nat, x => 1n+x, ap, bp, nat_eq_sound(ap, bp, e))

def nat_le_succ_r(a: Nat, b: Nat, e: {Nat.is_le(a, b) == True{} : Bool}) ->
  {Nat.is_le(a, 1n+b) == True{} : Bool}:
  match a b:
    case 0n _:
      {==}
    case 1n+ap 0n:
      absurd({Nat.is_le(1n+ap, 1n) == True{} : Bool}, false_ne_true(e))
    case 1n+ap 1n+bp:
      nat_le_succ_r(ap, bp, e)

def nat_lt_implies_eq_false(
  a: Nat,
  b: Nat,
  e: {Nat.is_lt(a, b) == True{} : Bool}
) -> {Nat.is_eq(a, b) == False{} : Bool}:
  match a b:
    case 0n 0n:
      absurd({Nat.is_eq(0n, 0n) == False{} : Bool}, false_ne_true(e))
    case 0n 1n+bp:
      {==}
    case 1n+ap 0n:
      absurd({Nat.is_eq(1n+ap, 0n) == False{} : Bool}, false_ne_true(e))
    case 1n+ap 1n+bp:
      nat_lt_implies_eq_false(ap, bp, e)

def is_nonzero_false_is_zero(
  n: Nat,
  e: {Slot.is_nonzero(n) == False{} : Bool}
) -> {n == 0n : Nat}:
  match n:
    case 0n:
      {==}
    case 1n+p:
      absurd({1n+p == 0n : Nat}, true_ne_false(e))

def add_if_le_step(
  cond: Bool,
  a: Nat,
  b: Nat,
  le: {Nat.is_le(a, b) == True{} : Bool}
) -> {Nat.is_le(Slot.add_if(cond, a), Slot.add_if(cond, b)) == True{} : Bool}:
  match cond:
    case False{}:
      le
    case True{}:
      le

def add_if_le_drop(
  cond: Bool,
  a: Nat,
  b: Nat,
  le: {Nat.is_le(a, b) == True{} : Bool}
) -> {Nat.is_le(a, Slot.add_if(cond, b)) == True{} : Bool}:
  match cond:
    case False{}:
      le
    case True{}:
      nat_le_succ_r(a, b, le)


# ============================================================================
# Invariant 1 Proofs: Single active execution slot per agent & shared-host mutex
# ============================================================================

def Laws.hermes_uses_shared_host(host_id):
  {==}

def busy_agent_helper(
  agent_busy: Bool,
  host_busy: Bool,
  slots: List<&2, Slot.ActiveSlot>,
  req: Slot.ActiveSlot,
  busy: {agent_busy == True{} : Bool}
) -> {Slot.is_acquired(Slot.acquire_if_allowed(agent_busy, host_busy, slots, req))
  == False{} : Bool}:
  match agent_busy host_busy:
    case True{} _:
      {==}
    case False{} _:
      absurd(
        {Slot.is_acquired(Slot.acquire_if_allowed(False{}, host_busy, slots, req))
          == False{} : Bool},
        false_ne_true(busy))

def Laws.busy_agent_acquire_rejected(slots, aid, host, eid, busy):
  busy_agent_helper(
    Slot.has_agent_slot(slots, aid),
    Slot.host_blocked(slots, host),
    slots,
    Slot.ActiveSlot{aid, host, eid},
    busy)

def busy_host_helper(
  agent_busy: Bool,
  host_busy: Bool,
  slots: List<&2, Slot.ActiveSlot>,
  req: Slot.ActiveSlot,
  busy: {host_busy == True{} : Bool}
) -> {Slot.is_acquired(Slot.acquire_if_allowed(agent_busy, host_busy, slots, req))
  == False{} : Bool}:
  match agent_busy host_busy:
    case False{} True{}:
      {==}
    case True{} True{}:
      {==}
    case _ False{}:
      absurd(
        {Slot.is_acquired(Slot.acquire_if_allowed(agent_busy, False{}, slots, req))
          == False{} : Bool},
        false_ne_true(busy))

def Laws.busy_shared_host_rejected(slots, aid, hid, eid, busy):
  busy_host_helper(
    Slot.has_agent_slot(slots, aid),
    Slot.has_host_slot(slots, hid),
    slots,
    Slot.ActiveSlot{aid, Slot.SharedHost{hid}, eid},
    busy)

def agent_add_when_zero(
  eq_b: Bool,
  +slots: List<&2, Slot.ActiveSlot>,
  +aid: Nat,
  +agent_id: Nat,
  eq_def: {Nat.is_eq(aid, agent_id) == eq_b : Bool},
  zero_aid: {Slot.count_agent_slots(slots, aid) == 0n : Nat},
  inv: {Nat.is_le(Slot.count_agent_slots(slots, agent_id), 1n) == True{} : Bool}
) -> {Nat.is_le(Slot.add_if(eq_b, Slot.count_agent_slots(slots, agent_id)), 1n)
  == True{} : Bool}:
  match eq_b:
    case False{}:
      inv
    case True{}:
      aid_eq = nat_eq_sound(aid, agent_id, eq_def)
      cnt_eq = Equal.cong(Nat, Nat, x => Slot.count_agent_slots(slots, x), aid, agent_id, aid_eq)
      cnt_zero = Equal.trans(Nat,
        0n,
        Slot.count_agent_slots(slots, aid),
        Slot.count_agent_slots(slots, agent_id),
        Equal.sym(Nat, Slot.count_agent_slots(slots, aid), 0n, zero_aid),
        cnt_eq)
      %cnt_zero : {Nat.is_le(1n+_, 1n) == True{} : Bool}
      {==}

def acquire_agent_case(
  agent_busy: Bool,
  host_busy: Bool,
  +slots: List<&2, Slot.ActiveSlot>,
  +aid: Nat,
  +host: Slot.HostProfile,
  +eid: Nat,
  +agent_id: Nat,
  ab_def: {Slot.has_agent_slot(slots, aid) == agent_busy : Bool},
  inv: {Nat.is_le(Slot.count_agent_slots(slots, agent_id), 1n) == True{} : Bool}
) -> {Nat.is_le(
  Slot.count_agent_slots(
    Slot.result_slots(
      Slot.acquire_if_allowed(agent_busy, host_busy, slots, Slot.ActiveSlot{aid, host, eid})),
    agent_id),
  1n) == True{} : Bool}:
  match agent_busy host_busy:
    case False{} False{}:
      zero_aid = is_nonzero_false_is_zero(Slot.count_agent_slots(slots, aid), ab_def)
      agent_add_when_zero(
        Nat.is_eq(aid, agent_id),
        slots,
        aid,
        agent_id,
        {==},
        zero_aid,
        inv)
    case False{} True{}:
      inv
    case True{} False{}:
      inv
    case True{} True{}:
      inv

def Laws.acquire_preserves_single_agent_slot(slots, req, agent_id, inv):
  match req:
    case Slot.ActiveSlot{+aid, +host, +eid}:
      acquire_agent_case(
        Slot.has_agent_slot(slots, aid),
        Slot.host_blocked(slots, host),
        slots,
        aid,
        host,
        eid,
        agent_id,
        {==},
        inv)

def host_add_when_zero(
  eq_b: Bool,
  +slots: List<&2, Slot.ActiveSlot>,
  +hid: Nat,
  +host_id: Nat,
  eq_def: {Nat.is_eq(hid, host_id) == eq_b : Bool},
  zero_hid: {Slot.count_host_slots(slots, hid) == 0n : Nat},
  inv: {Nat.is_le(Slot.count_host_slots(slots, host_id), 1n) == True{} : Bool}
) -> {Nat.is_le(Slot.add_if(eq_b, Slot.count_host_slots(slots, host_id)), 1n)
  == True{} : Bool}:
  match eq_b:
    case False{}:
      inv
    case True{}:
      hid_eq = nat_eq_sound(hid, host_id, eq_def)
      cnt_eq = Equal.cong(Nat, Nat, x => Slot.count_host_slots(slots, x), hid, host_id, hid_eq)
      cnt_zero = Equal.trans(Nat,
        0n,
        Slot.count_host_slots(slots, hid),
        Slot.count_host_slots(slots, host_id),
        Equal.sym(Nat, Slot.count_host_slots(slots, hid), 0n, zero_hid),
        cnt_eq)
      %cnt_zero : {Nat.is_le(1n+_, 1n) == True{} : Bool}
      {==}

def acquire_host_isolated_case(
  agent_busy: Bool,
  +slots: List<&2, Slot.ActiveSlot>,
  +aid: Nat,
  +eid: Nat,
  +host_id: Nat,
  inv: {Nat.is_le(Slot.count_host_slots(slots, host_id), 1n) == True{} : Bool}
) -> {Nat.is_le(
  Slot.count_host_slots(
    Slot.result_slots(
      Slot.acquire_if_allowed(agent_busy, False{}, slots, Slot.ActiveSlot{aid, Slot.Isolated{}, eid})),
    host_id),
  1n) == True{} : Bool}:
  match agent_busy:
    case False{}:
      inv
    case True{}:
      inv

def acquire_host_shared_case(
  agent_busy: Bool,
  host_busy: Bool,
  +slots: List<&2, Slot.ActiveSlot>,
  +aid: Nat,
  +hid: Nat,
  +eid: Nat,
  +host_id: Nat,
  hb_def: {Slot.has_host_slot(slots, hid) == host_busy : Bool},
  inv: {Nat.is_le(Slot.count_host_slots(slots, host_id), 1n) == True{} : Bool}
) -> {Nat.is_le(
  Slot.count_host_slots(
    Slot.result_slots(
      Slot.acquire_if_allowed(agent_busy, host_busy, slots, Slot.ActiveSlot{aid, Slot.SharedHost{hid}, eid})),
    host_id),
  1n) == True{} : Bool}:
  match agent_busy host_busy:
    case False{} False{}:
      zero_hid = is_nonzero_false_is_zero(Slot.count_host_slots(slots, hid), hb_def)
      host_add_when_zero(
        Nat.is_eq(hid, host_id),
        slots,
        hid,
        host_id,
        {==},
        zero_hid,
        inv)
    case False{} True{}:
      inv
    case True{} False{}:
      inv
    case True{} True{}:
      inv

def Laws.acquire_preserves_shared_host_mutex(slots, req, host_id, inv):
  match req:
    case Slot.ActiveSlot{+aid, +host, +eid}:
      match host:
        case Slot.Isolated{}:
          acquire_host_isolated_case(
            Slot.has_agent_slot(slots, aid),
            slots,
            aid,
            eid,
            host_id,
            inv)
        case Slot.SharedHost{+hid}:
          acquire_host_shared_case(
            Slot.has_agent_slot(slots, aid),
            Slot.has_host_slot(slots, hid),
            slots,
            aid,
            hid,
            eid,
            host_id,
            {==},
            inv)

def release_agent_step(
  keep: Bool,
  +aid: Nat,
  host: Slot.HostProfile,
  eid: Nat,
  +rest: List<&2, Slot.ActiveSlot>,
  +exec_id: Nat,
  +agent_id: Nat,
  ih: {Nat.is_le(
    Slot.count_agent_slots(Slot.release_slot(rest, exec_id), agent_id),
    Slot.count_agent_slots(rest, agent_id)) == True{} : Bool}
) -> {Nat.is_le(
  Slot.count_agent_slots(
    Slot.keep_slot_if(keep, Slot.ActiveSlot{aid, host, eid}, Slot.release_slot(rest, exec_id)),
    agent_id),
  Slot.add_if(Nat.is_eq(aid, agent_id), Slot.count_agent_slots(rest, agent_id)))
  == True{} : Bool}:
  match keep:
    case True{}:
      add_if_le_step(
        Nat.is_eq(aid, agent_id),
        Slot.count_agent_slots(Slot.release_slot(rest, exec_id), agent_id),
        Slot.count_agent_slots(rest, agent_id),
        ih)
    case False{}:
      add_if_le_drop(
        Nat.is_eq(aid, agent_id),
        Slot.count_agent_slots(Slot.release_slot(rest, exec_id), agent_id),
        Slot.count_agent_slots(rest, agent_id),
        ih)

def Laws.release_never_increases_agent_slots(slots, exec_id, agent_id):
  match slots:
    case Nil{}:
      {==}
    case Con{Slot.ActiveSlot{+aid, +host, +eid}, +rest}:
      release_agent_step(
        Bool.not(Nat.is_eq(eid, exec_id)),
        aid,
        host,
        eid,
        rest,
        exec_id,
        agent_id,
        Laws.release_never_increases_agent_slots(rest, exec_id, agent_id))

def release_host_step(
  keep: Bool,
  +slot: Slot.ActiveSlot,
  +rest: List<&2, Slot.ActiveSlot>,
  +exec_id: Nat,
  +host_id: Nat,
  ih: {Nat.is_le(
    Slot.count_host_slots(Slot.release_slot(rest, exec_id), host_id),
    Slot.count_host_slots(rest, host_id)) == True{} : Bool}
) -> {Nat.is_le(
  Slot.count_host_slots(
    Slot.keep_slot_if(keep, slot, Slot.release_slot(rest, exec_id)),
    host_id),
  Slot.add_if(Slot.slot_uses_host(slot, host_id), Slot.count_host_slots(rest, host_id)))
  == True{} : Bool}:
  match keep:
    case True{}:
      add_if_le_step(
        Slot.slot_uses_host(slot, host_id),
        Slot.count_host_slots(Slot.release_slot(rest, exec_id), host_id),
        Slot.count_host_slots(rest, host_id),
        ih)
    case False{}:
      add_if_le_drop(
        Slot.slot_uses_host(slot, host_id),
        Slot.count_host_slots(Slot.release_slot(rest, exec_id), host_id),
        Slot.count_host_slots(rest, host_id),
        ih)

def Laws.release_never_increases_host_slots(slots, exec_id, host_id):
  match slots:
    case Nil{}:
      {==}
    case Con{Slot.ActiveSlot{+aid, +host, +eid}, +rest}:
      release_host_step(
        Bool.not(Nat.is_eq(eid, exec_id)),
        Slot.ActiveSlot{aid, host, eid},
        rest,
        exec_id,
        host_id,
        Laws.release_never_increases_host_slots(rest, exec_id, host_id))

def Laws.valid_isolated_and_distinct_host_runs():
  {==}


# ============================================================================
# Invariant 2 Proofs: Unknown / Cancelling execution outcomes remain held
# ============================================================================

def Laws.cancelling_never_releases():
  {==}

def Laws.unknown_hold_never_releases():
  {==}

def Laws.uncertain_states_never_auto_replay(s, held):
  match s:
    case Hold.Cancelling{}:
      {==}
    case Hold.UnknownHold{}:
      {==}
    case Hold.Running{}:
      absurd({Hold.allows_auto_replay(Hold.Running{}) == False{} : Bool}, false_ne_true(held))
    case Hold.Completed{}:
      absurd({Hold.allows_auto_replay(Hold.Completed{}) == False{} : Bool}, false_ne_true(held))
    case Hold.Failed{}:
      absurd({Hold.allows_auto_replay(Hold.Failed{}) == False{} : Bool}, false_ne_true(held))
    case Hold.Cancelled{}:
      absurd({Hold.allows_auto_replay(Hold.Cancelled{}) == False{} : Bool}, false_ne_true(held))

def Laws.only_confirmed_terminals_release(s):
  match s:
    case Hold.Running{}:
      {==}
    case Hold.Cancelling{}:
      {==}
    case Hold.UnknownHold{}:
      {==}
    case Hold.Completed{}:
      {==}
    case Hold.Failed{}:
      {==}
    case Hold.Cancelled{}:
      {==}

def Laws.step_preserves_record_safety(rec, ev, safe):
  match rec:
    case Hold.SlotRecord{state, ownership, auto_replay}:
      match state ev:
        case Hold.Running{} Hold.RequestCancel{}:
          {==}
        case Hold.Running{} Hold.TransportLost{}:
          {==}
        case Hold.Running{} Hold.ConfirmCompleted{}:
          {==}
        case Hold.Running{} Hold.ConfirmFailed{}:
          {==}
        case Hold.Running{} Hold.ConfirmCancelled{}:
          {==}
        case Hold.Running{} Hold.ReconcileCompleted{}:
          safe
        case Hold.Running{} Hold.ReconcileFailed{}:
          safe
        case Hold.Running{} Hold.ReconcileCancelled{}:
          safe
        case Hold.Running{} Hold.AttemptAutoReplay{}:
          safe
        case Hold.Cancelling{} Hold.RequestCancel{}:
          safe
        case Hold.Cancelling{} Hold.TransportLost{}:
          {==}
        case Hold.Cancelling{} Hold.ConfirmCompleted{}:
          {==}
        case Hold.Cancelling{} Hold.ConfirmFailed{}:
          {==}
        case Hold.Cancelling{} Hold.ConfirmCancelled{}:
          {==}
        case Hold.Cancelling{} Hold.ReconcileCompleted{}:
          safe
        case Hold.Cancelling{} Hold.ReconcileFailed{}:
          safe
        case Hold.Cancelling{} Hold.ReconcileCancelled{}:
          safe
        case Hold.Cancelling{} Hold.AttemptAutoReplay{}:
          safe
        case Hold.UnknownHold{} Hold.RequestCancel{}:
          safe
        case Hold.UnknownHold{} Hold.TransportLost{}:
          safe
        case Hold.UnknownHold{} Hold.ConfirmCompleted{}:
          safe
        case Hold.UnknownHold{} Hold.ConfirmFailed{}:
          safe
        case Hold.UnknownHold{} Hold.ConfirmCancelled{}:
          safe
        case Hold.UnknownHold{} Hold.ReconcileCompleted{}:
          {==}
        case Hold.UnknownHold{} Hold.ReconcileFailed{}:
          {==}
        case Hold.UnknownHold{} Hold.ReconcileCancelled{}:
          {==}
        case Hold.UnknownHold{} Hold.AttemptAutoReplay{}:
          safe
        case Hold.Failed{} Hold.AttemptAutoReplay{}:
          {==}
        case Hold.Failed{} Hold.RequestCancel{}:
          safe
        case Hold.Failed{} Hold.TransportLost{}:
          safe
        case Hold.Failed{} Hold.ConfirmCompleted{}:
          safe
        case Hold.Failed{} Hold.ConfirmFailed{}:
          safe
        case Hold.Failed{} Hold.ConfirmCancelled{}:
          safe
        case Hold.Failed{} Hold.ReconcileCompleted{}:
          safe
        case Hold.Failed{} Hold.ReconcileFailed{}:
          safe
        case Hold.Failed{} Hold.ReconcileCancelled{}:
          safe
        case Hold.Completed{} _:
          safe
        case Hold.Cancelled{} _:
          safe

def Laws.cancelling_ignores_auto_replay():
  {==}

def Laws.unknown_hold_ignores_auto_replay():
  {==}

def Laws.unknown_hold_releases_only_on_reconcile(ev, rel):
  match ev:
    case Hold.ReconcileCompleted{}:
      {==}
    case Hold.ReconcileFailed{}:
      {==}
    case Hold.ReconcileCancelled{}:
      {==}
    case Hold.RequestCancel{}:
      absurd({Hold.is_reconciliation_event(Hold.RequestCancel{}) == True{} : Bool}, false_ne_true(rel))
    case Hold.TransportLost{}:
      absurd({Hold.is_reconciliation_event(Hold.TransportLost{}) == True{} : Bool}, false_ne_true(rel))
    case Hold.ConfirmCompleted{}:
      absurd({Hold.is_reconciliation_event(Hold.ConfirmCompleted{}) == True{} : Bool}, false_ne_true(rel))
    case Hold.ConfirmFailed{}:
      absurd({Hold.is_reconciliation_event(Hold.ConfirmFailed{}) == True{} : Bool}, false_ne_true(rel))
    case Hold.ConfirmCancelled{}:
      absurd({Hold.is_reconciliation_event(Hold.ConfirmCancelled{}) == True{} : Bool}, false_ne_true(rel))
    case Hold.AttemptAutoReplay{}:
      absurd({Hold.is_reconciliation_event(Hold.AttemptAutoReplay{}) == True{} : Bool}, false_ne_true(rel))

def Laws.valid_reconcile_releases_ownership():
  {==}


# ============================================================================
# Invariant 3 Proofs: Stop Goal & scope-narrowing monotonicity
# ============================================================================

def Laws.stopped_goal_blocks_child(scope, child):
  {==}

def stopped_tasks_zero(
  +scope: GoalScope.Scope,
  tasks: List<&2, GoalScope.ChildTask>
) -> {GoalScope.count_started_dispatches(
  GoalScope.Goal{GoalScope.Stopped{}, scope}, tasks) == 0n : Nat}:
  match tasks:
    case Nil{}:
      {==}
    case Con{_, rest}:
      stopped_tasks_zero(scope, rest)

def Laws.stopped_goal_zero_dispatches(g, tasks):
  match g:
    case GoalScope.Goal{_, +scope}:
      stopped_tasks_zero(scope, tasks)

def maybe_scope_disc(m: Maybe<&2, GoalScope.Scope>) -> Type:
  match m:
    case None{}:
      Unit
    case Some{_}:
      Empty

def none_ne_some_scope(
  s: GoalScope.Scope,
  e: {None{} == Some{s} : Maybe<&2, GoalScope.Scope>}
) -> Empty:
  %e : maybe_scope_disc(_)
  Unit{}

def some_scope_val(m: Maybe<&2, GoalScope.Scope>, def_s: GoalScope.Scope) -> GoalScope.Scope:
  match m:
    case None{}:
      def_s
    case Some{s}:
      s

def some_scope_inj(
  +a: GoalScope.Scope,
  b: GoalScope.Scope,
  e: {Some{a} == Some{b} : Maybe<&2, GoalScope.Scope>}
) -> {a == b : GoalScope.Scope}:
  Equal.cong(Maybe<&2, GoalScope.Scope>, GoalScope.Scope, m => some_scope_val(m, a), Some{a}, Some{b}, e)

def decompose_case(
  within: Bool,
  +parent: GoalScope.Scope,
  +req: GoalScope.Scope,
  +child: GoalScope.Scope,
  w_def: {GoalScope.scope_within(req, parent) == within : Bool},
  ok: {Bool.pick(Maybe<&2, GoalScope.Scope>, within, Some{req}, None{})
    == Some{child} : Maybe<&2, GoalScope.Scope>}
) -> {GoalScope.scope_within(child, parent) == True{} : Bool}:
  match within:
    case False{}:
      absurd({GoalScope.scope_within(child, parent) == True{} : Bool}, none_ne_some_scope(child, ok))
    case True{}:
      rc_eq = some_scope_inj(req, child, ok)
      %rc_eq : {GoalScope.scope_within(_, parent) == True{} : Bool}
      w_def

def Laws.checked_decompose_never_widens(parent, req, child, ok):
  decompose_case(
    GoalScope.scope_within(req, parent),
    parent,
    req,
    child,
    {==},
    ok)

def nat_intersect_step(
  keep: Bool,
  +h: Nat,
  +t: List<&2, Nat>,
  +sup: List<&2, Nat>,
  k_def: {GoalScope.nat_mem(h, sup) == keep : Bool},
  ih: {GoalScope.nat_subset(GoalScope.nat_intersect(t, sup), sup) == True{} : Bool}
) -> {GoalScope.nat_subset(
  GoalScope.cons_if_nat(keep, h, GoalScope.nat_intersect(t, sup)),
  sup) == True{} : Bool}:
  match keep:
    case False{}:
      ih
    case True{}:
      bool_and_true_both(
        GoalScope.nat_mem(h, sup),
        GoalScope.nat_subset(GoalScope.nat_intersect(t, sup), sup),
        k_def,
        ih)

def nat_intersect_subset(
  req: List<&2, Nat>,
  +sup: List<&2, Nat>
) -> {GoalScope.nat_subset(GoalScope.nat_intersect(req, sup), sup) == True{} : Bool}:
  match req:
    case Nil{}:
      {==}
    case Con{+h, +t}:
      nat_intersect_step(
        GoalScope.nat_mem(h, sup),
        h,
        t,
        sup,
        {==},
        nat_intersect_subset(t, sup))

def Laws.clamped_decompose_never_widens(parent, req):
  match parent req:
    case GoalScope.Scope{+pr, +pe, +pa} GoalScope.Scope{+rr, +re, +ra}:
      bool_and_true_both(
        GoalScope.nat_subset(GoalScope.nat_intersect(rr, pr), pr),
        Bool.and(
          GoalScope.nat_subset(GoalScope.nat_intersect(re, pe), pe),
          GoalScope.nat_subset(GoalScope.nat_intersect(ra, pa), pa)),
        nat_intersect_subset(rr, pr),
        bool_and_true_both(
          GoalScope.nat_subset(GoalScope.nat_intersect(re, pe), pe),
          GoalScope.nat_subset(GoalScope.nat_intersect(ra, pa), pa),
          nat_intersect_subset(re, pe),
          nat_intersect_subset(ra, pa)))

def nat_subset_mem_step(
  eq_b: Bool,
  +x: Nat,
  +h: Nat,
  t: List<&2, Nat>,
  +sup: List<&2, Nat>,
  eq_def: {Nat.is_eq(x, h) == eq_b : Bool},
  h_in_sup: {GoalScope.nat_mem(h, sup) == True{} : Bool},
  or_in: {Bool.or(eq_b, GoalScope.nat_mem(x, t)) == True{} : Bool},
  ih: {GoalScope.nat_mem(x, t) == True{} : Bool} -> {GoalScope.nat_mem(x, sup) == True{} : Bool}
) -> {GoalScope.nat_mem(x, sup) == True{} : Bool}:
  match eq_b:
    case True{}:
      hx_eq = Equal.sym(Nat, x, h, nat_eq_sound(x, h, eq_def))
      %hx_eq : {GoalScope.nat_mem(_, sup) == True{} : Bool}
      h_in_sup
    case False{}:
      ih(or_in)

def nat_subset_mem(
  sub: List<&2, Nat>,
  +sup: List<&2, Nat>,
  +x: Nat,
  h_sub: {GoalScope.nat_subset(sub, sup) == True{} : Bool},
  h_mem: {GoalScope.nat_mem(x, sub) == True{} : Bool}
) -> {GoalScope.nat_mem(x, sup) == True{} : Bool}:
  match sub:
    case Nil{}:
      absurd({GoalScope.nat_mem(x, sup) == True{} : Bool}, false_ne_true(h_mem))
    case Con{+h, +t}:
      bool_and_elim(
        {GoalScope.nat_mem(x, sup) == True{} : Bool},
        GoalScope.nat_mem(h, sup),
        GoalScope.nat_subset(t, sup),
        h_sub,
        h_in => t_in =>
          nat_subset_mem_step(
            Nat.is_eq(x, h),
            x,
            h,
            t,
            sup,
            {==},
            h_in,
            h_mem,
            m2 => nat_subset_mem(t, sup, x, t_in, m2)))

def nat_subset_trans(
  a: List<&2, Nat>,
  +b: List<&2, Nat>,
  +c: List<&2, Nat>,
  ab: {GoalScope.nat_subset(a, b) == True{} : Bool},
  +bc: {GoalScope.nat_subset(b, c) == True{} : Bool}
) -> {GoalScope.nat_subset(a, c) == True{} : Bool}:
  match a:
    case Nil{}:
      {==}
    case Con{+h, +t}:
      bool_and_elim(
        {GoalScope.nat_subset(Con{h, t}, c) == True{} : Bool},
        GoalScope.nat_mem(h, b),
        GoalScope.nat_subset(t, b),
        ab,
        h_in_b => t_sub_b =>
          bool_and_true_both(
            GoalScope.nat_mem(h, c),
            GoalScope.nat_subset(t, c),
            nat_subset_mem(b, c, h, bc, h_in_b),
            nat_subset_trans(t, b, c, t_sub_b, bc)))

def Laws.scope_narrowing_transitive(leaf, mid, root, lm, mr):
  match leaf mid root:
    case GoalScope.Scope{+lr, +le, +la} GoalScope.Scope{+mr_l, +me, +ma} GoalScope.Scope{+rr, +re, +ra}:
      bool_and_elim(
        {GoalScope.scope_within(GoalScope.Scope{lr, le, la}, GoalScope.Scope{rr, re, ra}) == True{} : Bool},
        GoalScope.nat_subset(lr, mr_l),
        Bool.and(GoalScope.nat_subset(le, me), GoalScope.nat_subset(la, ma)),
        lm,
        lm_r => lm_ea =>
          bool_and_elim(
            {GoalScope.scope_within(GoalScope.Scope{lr, le, la}, GoalScope.Scope{rr, re, ra}) == True{} : Bool},
            GoalScope.nat_subset(le, me),
            GoalScope.nat_subset(la, ma),
            lm_ea,
            lm_e => lm_a =>
              bool_and_elim(
                {GoalScope.scope_within(GoalScope.Scope{lr, le, la}, GoalScope.Scope{rr, re, ra}) == True{} : Bool},
                GoalScope.nat_subset(mr_l, rr),
                Bool.and(GoalScope.nat_subset(me, re), GoalScope.nat_subset(ma, ra)),
                mr,
                mr_r => mr_ea =>
                  bool_and_elim(
                    {GoalScope.scope_within(GoalScope.Scope{lr, le, la}, GoalScope.Scope{rr, re, ra}) == True{} : Bool},
                    GoalScope.nat_subset(me, re),
                    GoalScope.nat_subset(ma, ra),
                    mr_ea,
                    mr_e => mr_a =>
                      bool_and_true_both(
                        GoalScope.nat_subset(lr, rr),
                        Bool.and(GoalScope.nat_subset(le, re), GoalScope.nat_subset(la, ra)),
                        nat_subset_trans(lr, mr_l, rr, lm_r, mr_r),
                        bool_and_true_both(
                          GoalScope.nat_subset(le, re),
                          GoalScope.nat_subset(la, ra),
                          nat_subset_trans(le, me, re, lm_e, mr_e),
                          nat_subset_trans(la, ma, ra, lm_a, mr_a)))))))

def bool_false_if_not_true(
  b: Bool,
  contra: {b == True{} : Bool} -> Empty
) -> {b == False{} : Bool}:
  match b:
    case False{}:
      {==}
    case True{}:
      absurd({True{} == False{} : Bool}, contra({==}))

def widened_axis_not_subset(
  +x: Nat,
  +child_ax: List<&2, Nat>,
  +parent_ax: List<&2, Nat>,
  in_child: {GoalScope.nat_mem(x, child_ax) == True{} : Bool},
  not_in_parent: {GoalScope.nat_mem(x, parent_ax) == False{} : Bool}
) -> {GoalScope.nat_subset(child_ax, parent_ax) == False{} : Bool}:
  bool_false_if_not_true(
    GoalScope.nat_subset(child_ax, parent_ax),
    sub_true => true_ne_false(
      Equal.trans(Bool,
        True{},
        GoalScope.nat_mem(x, parent_ax),
        False{},
        Equal.sym(Bool, GoalScope.nat_mem(x, parent_ax), True{},
          nat_subset_mem(child_ax, parent_ax, x, sub_true, in_child)),
        not_in_parent)))

def Laws.widened_repo_blocks_dispatch(x, cr, ce, ca, pr, pe, pa, tid, in_child, not_in_parent):
  r_false = Equal.sym(Bool, GoalScope.nat_subset(cr, pr), False{},
    widened_axis_not_subset(x, cr, pr, in_child, not_in_parent))
  %r_false : {Bool.and(_, Bool.and(GoalScope.nat_subset(ce, pe), GoalScope.nat_subset(ca, pa))) == False{} : Bool}
  {==}

def Laws.widened_env_blocks_dispatch(x, cr, ce, ca, pr, pe, pa, tid, in_child, not_in_parent):
  e_false = Equal.sym(Bool, GoalScope.nat_subset(ce, pe), False{},
    widened_axis_not_subset(x, ce, pe, in_child, not_in_parent))
  %e_false : {Bool.and(GoalScope.nat_subset(cr, pr), Bool.and(_, GoalScope.nat_subset(ca, pa))) == False{} : Bool}
  bool_and_false_r(GoalScope.nat_subset(cr, pr))

def Laws.widened_action_blocks_dispatch(x, cr, ce, ca, pr, pe, pa, tid, in_child, not_in_parent):
  a_false = Equal.sym(Bool, GoalScope.nat_subset(ca, pa), False{},
    widened_axis_not_subset(x, ca, pa, in_child, not_in_parent))
  %a_false : {Bool.and(GoalScope.nat_subset(cr, pr), Bool.and(GoalScope.nat_subset(ce, pe), _)) == False{} : Bool}
  inner = Equal.sym(Bool, Bool.and(GoalScope.nat_subset(ce, pe), False{}), False{},
    bool_and_false_r(GoalScope.nat_subset(ce, pe)))
  %inner : {Bool.and(GoalScope.nat_subset(cr, pr), _) == False{} : Bool}
  bool_and_false_r(GoalScope.nat_subset(cr, pr))

def Laws.valid_narrowed_dispatch_allowed():
  {==}


# ============================================================================
# Invariant 4 Proofs: SHA-bound review-gate monotonicity
# ============================================================================

def zero_approvals_gate_false(
  +req: Nat,
  blocked: Bool
) -> {Bool.and(
  Nat.is_ge(req, 1n),
  Bool.and(Nat.is_ge(0n, req), Bool.not(blocked))) == False{} : Bool}:
  match req:
    case 0n:
      {==}
    case 1n+p:
      bool_and_false_r(Nat.is_ge(p, 0n))

def Laws.missing_verdicts_blocks_merge(sha, req):
  zero_approvals_gate_false(req, False{})

def Laws.zero_required_approvals_rejected(pr):
  match pr:
    case Gate.PrState{_, _}:
      {==}

def stale_implies_zero_approvals(
  reviews: List<&2, Gate.ReviewRecord>,
  +sha: Nat,
  stale: {Gate.all_reviews_stale(reviews, sha) == True{} : Bool}
) -> {Gate.count_fresh_approvals(reviews, sha) == 0n : Nat}:
  match reviews:
    case Nil{}:
      {==}
    case Con{Gate.ReviewRecord{_, +rsha, verdict}, +rest}:
      bool_and_elim(
        {Gate.add_if_approval(
          Bool.and(Nat.is_eq(rsha, sha), Gate.verdict_is_approve(verdict)),
          Gate.count_fresh_approvals(rest, sha)) == 0n : Nat},
        Bool.not(Nat.is_eq(rsha, sha)),
        Gate.all_reviews_stale(rest, sha),
        stale,
        ne_true => rest_stale => (
          eq_false = Equal.sym(Bool, Nat.is_eq(rsha, sha), False{},
            bool_not_true_is_false(Nat.is_eq(rsha, sha), ne_true))
          ih = stale_implies_zero_approvals(rest, sha, rest_stale)
          %eq_false : {Gate.add_if_approval(
            Bool.and(_, Gate.verdict_is_approve(verdict)),
            Gate.count_fresh_approvals(rest, sha)) == 0n : Nat}
          ih
        ))

def Laws.stale_approvals_never_satisfy_gate(reviews, sha, req, stale):
  z = Equal.sym(Nat, Gate.count_fresh_approvals(reviews, sha), 0n,
    stale_implies_zero_approvals(reviews, sha, stale))
  %z : {Bool.and(
    Nat.is_ge(req, 1n),
    Bool.and(Nat.is_ge(_, req), Bool.not(Gate.has_blocking_review(reviews, sha)))) == False{} : Bool}
  zero_approvals_gate_false(req, Gate.has_blocking_review(reviews, sha))

def no_approvals_implies_zero_fresh(
  reviews: List<&2, Gate.ReviewRecord>,
  +sha: Nat,
  none: {Gate.no_approvals_present(reviews) == True{} : Bool}
) -> {Gate.count_fresh_approvals(reviews, sha) == 0n : Nat}:
  match reviews:
    case Nil{}:
      {==}
    case Con{Gate.ReviewRecord{_, +rsha, +verdict}, +rest}:
      bool_and_elim(
        {Gate.add_if_approval(
          Bool.and(Nat.is_eq(rsha, sha), Gate.verdict_is_approve(verdict)),
          Gate.count_fresh_approvals(rest, sha)) == 0n : Nat},
        Bool.not(Gate.verdict_is_approve(verdict)),
        Gate.no_approvals_present(rest),
        none,
        not_app => rest_none => (
          app_false = Equal.sym(Bool, Gate.verdict_is_approve(verdict), False{},
            bool_not_true_is_false(Gate.verdict_is_approve(verdict), not_app))
          ih = no_approvals_implies_zero_fresh(rest, sha, rest_none)
          %app_false : {Gate.add_if_approval(
            Bool.and(Nat.is_eq(rsha, sha), _),
            Gate.count_fresh_approvals(rest, sha)) == 0n : Nat}
          and_false = Equal.sym(Bool, Bool.and(Nat.is_eq(rsha, sha), False{}), False{},
            bool_and_false_r(Nat.is_eq(rsha, sha)))
          %and_false : {Gate.add_if_approval(_, Gate.count_fresh_approvals(rest, sha)) == 0n : Nat}
          ih
        ))

def Laws.no_approvals_never_satisfy_gate(reviews, sha, req, none):
  z = Equal.sym(Nat, Gate.count_fresh_approvals(reviews, sha), 0n,
    no_approvals_implies_zero_fresh(reviews, sha, none))
  %z : {Bool.and(
    Nat.is_ge(req, 1n),
    Bool.and(Nat.is_ge(_, req), Bool.not(Gate.has_blocking_review(reviews, sha)))) == False{} : Bool}
  zero_approvals_gate_false(req, Gate.has_blocking_review(reviews, sha))

def Laws.request_changes_blocks_merge(reviews, sha, req, blocked):
  blk = Equal.sym(Bool, Gate.has_blocking_review(reviews, sha), True{}, blocked)
  %blk : {Bool.and(
    Nat.is_ge(req, 1n),
    Bool.and(Nat.is_ge(Gate.count_fresh_approvals(reviews, sha), req), Bool.not(_))) == False{} : Bool}
  inner = Equal.sym(Bool,
    Bool.and(Nat.is_ge(Gate.count_fresh_approvals(reviews, sha), req), False{}),
    False{},
    bool_and_false_r(Nat.is_ge(Gate.count_fresh_approvals(reviews, sha), req)))
  %inner : {Bool.and(Nat.is_ge(req, 1n), _) == False{} : Bool}
  bool_and_false_r(Nat.is_ge(req, 1n))

def older_implies_stale(
  reviews: List<&2, Gate.ReviewRecord>,
  +new_sha: Nat,
  older: {Gate.all_reviews_older_than(reviews, new_sha) == True{} : Bool}
) -> {Gate.all_reviews_stale(reviews, new_sha) == True{} : Bool}:
  match reviews:
    case Nil{}:
      {==}
    case Con{Gate.ReviewRecord{_, +rsha, _}, +rest}:
      bool_and_elim(
        {Bool.and(
          Bool.not(Nat.is_eq(rsha, new_sha)),
          Gate.all_reviews_stale(rest, new_sha)) == True{} : Bool},
        Nat.is_lt(rsha, new_sha),
        Gate.all_reviews_older_than(rest, new_sha),
        older,
        lt_true => rest_older => (
          eq_false = nat_lt_implies_eq_false(rsha, new_sha, lt_true)
          not_eq_true = Equal.cong(Bool, Bool, b => Bool.not(b), Nat.is_eq(rsha, new_sha), False{}, eq_false)
          rest_stale = older_implies_stale(rest, new_sha, rest_older)
          bool_and_true_both(
            Bool.not(Nat.is_eq(rsha, new_sha)),
            Gate.all_reviews_stale(rest, new_sha),
            not_eq_true,
            rest_stale)
        ))

def Laws.new_head_sha_invalidates_prior_approvals(old_sha, reviews, new_sha, req, older):
  Laws.stale_approvals_never_satisfy_gate(
    reviews,
    new_sha,
    req,
    older_implies_stale(reviews, new_sha, older))

def Laws.valid_fresh_approval_satisfies_then_push_invalidates():
  {==}
