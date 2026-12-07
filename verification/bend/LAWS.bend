import Base
import ./model/slot_mutex.bend as Slot
import ./model/outcome_hold.bend as Hold
import ./model/goal_scope.bend as GoalScope
import ./model/review_gate.bend as Gate

# ============================================================================
# Invariant 1: Single active execution slot per agent & shared-host mutex
# ============================================================================

# Hermes runtimes default to a serialized SharedHost profile.
law hermes_uses_shared_host:
  for +host_id: Nat
  {Slot.default_host_profile(Slot.Hermes{}, host_id)
    == Slot.SharedHost{host_id} : Slot.HostProfile}

# A busy agent cannot acquire a second concurrent execution slot.
law busy_agent_acquire_rejected:
  for +slots: List<&2, Slot.ActiveSlot>
  for +aid: Nat
  for +host: Slot.HostProfile
  for +eid: Nat
  for busy: {Slot.has_agent_slot(slots, aid) == True{} : Bool}
  {Slot.is_acquired(Slot.try_acquire(slots, Slot.ActiveSlot{aid, host, eid}))
    == False{} : Bool}

# A busy SharedHost rejects any concurrent acquisition on that host, even for
# a different agent (e.g. serialized Hermes host runs).
law busy_shared_host_rejected:
  for +slots: List<&2, Slot.ActiveSlot>
  for +aid: Nat
  for +hid: Nat
  for +eid: Nat
  for busy: {Slot.has_host_slot(slots, hid) == True{} : Bool}
  {Slot.is_acquired(Slot.try_acquire(slots, Slot.ActiveSlot{aid, Slot.SharedHost{hid}, eid}))
    == False{} : Bool}

# Acquiring a slot with an already-active exec_id is rejected.
law busy_exec_id_acquire_rejected:
  for +slots: List<&2, Slot.ActiveSlot>
  for +aid: Nat
  for +host: Slot.HostProfile
  for +eid: Nat
  for busy: {Slot.has_exec_slot(slots, eid) == True{} : Bool}
  {Slot.is_acquired(Slot.try_acquire(slots, Slot.ActiveSlot{aid, host, eid}))
    == False{} : Bool}

# Acquiring via RuntimeKind::Hermes enforces SharedHost serialization directly.
law hermes_runtime_acquire_serialized:
  for +slots: List<&2, Slot.ActiveSlot>
  for +aid: Nat
  for +hid: Nat
  for +eid: Nat
  for busy: {Slot.has_host_slot(slots, hid) == True{} : Bool}
  {Slot.is_acquired(Slot.try_acquire_runtime(slots, aid, Slot.Hermes{}, hid, eid))
    == False{} : Bool}

# Acquiring a slot preserves the <= 1 active slot invariant for every agent.
law acquire_preserves_single_agent_slot:
  for +slots: List<&2, Slot.ActiveSlot>
  for +req: Slot.ActiveSlot
  for +agent_id: Nat
  for inv: {Nat.is_le(Slot.count_agent_slots(slots, agent_id), 1n) == True{} : Bool}
  {Nat.is_le(
    Slot.count_agent_slots(Slot.result_slots(Slot.try_acquire(slots, req)), agent_id),
    1n) == True{} : Bool}

# Acquiring a slot preserves the <= 1 active slot mutex for every shared host.
law acquire_preserves_shared_host_mutex:
  for +slots: List<&2, Slot.ActiveSlot>
  for +req: Slot.ActiveSlot
  for +host_id: Nat
  for inv: {Nat.is_le(Slot.count_host_slots(slots, host_id), 1n) == True{} : Bool}
  {Nat.is_le(
    Slot.count_host_slots(Slot.result_slots(Slot.try_acquire(slots, req)), host_id),
    1n) == True{} : Bool}

# Releasing a slot never increases any agent's active slot count.
law release_never_increases_agent_slots:
  for +slots: List<&2, Slot.ActiveSlot>
  for +rel_agent: Nat
  for +exec_id: Nat
  for +agent_id: Nat
  {Nat.is_le(
    Slot.count_agent_slots(Slot.release_slot(slots, rel_agent, exec_id), agent_id),
    Slot.count_agent_slots(slots, agent_id)) == True{} : Bool}

# Releasing a slot never increases any shared host's active slot count.
law release_never_increases_host_slots:
  for +slots: List<&2, Slot.ActiveSlot>
  for +rel_agent: Nat
  for +exec_id: Nat
  for +host_id: Nat
  {Nat.is_le(
    Slot.count_host_slots(Slot.release_slot(slots, rel_agent, exec_id), host_id),
    Slot.count_host_slots(slots, host_id)) == True{} : Bool}

# Release isolation: releasing a slot for rel_agent leaves every other agent's
# active slot count untouched, even if exec_ids were equal.
law release_preserves_other_agent_slots:
  for +slots: List<&2, Slot.ActiveSlot>
  for +rel_agent: Nat
  for +exec_id: Nat
  for +other_agent: Nat
  for neq: {Nat.is_eq(other_agent, rel_agent) == False{} : Bool}
  {Slot.count_agent_slots(Slot.release_slot(slots, rel_agent, exec_id), other_agent)
    == Slot.count_agent_slots(slots, other_agent) : Nat}

# Non-vacuity witness: distinct agents on Isolated hosts and distinct SharedHosts
# run concurrently via try_acquire_runtime, while a second Hermes run on the same
# host is rejected.
law valid_isolated_and_distinct_host_runs:
  {Bool.and(
    Slot.is_acquired(
      Slot.try_acquire_runtime(
        Con{Slot.ActiveSlot{1n, Slot.Isolated{}, 10n}, Nil{}},
        2n, Slot.Codex{}, 1n, 11n)),
    Bool.and(
      Slot.is_acquired(
        Slot.try_acquire_runtime(
          Con{Slot.ActiveSlot{1n, Slot.SharedHost{1n}, 20n}, Nil{}},
          2n, Slot.Hermes{}, 2n, 21n)),
      Bool.not(
        Slot.is_acquired(
          Slot.try_acquire_runtime(
            Con{Slot.ActiveSlot{1n, Slot.SharedHost{1n}, 20n}, Nil{}},
            2n, Slot.Hermes{}, 1n, 22n)))))
    == True{} : Bool}


# ============================================================================
# Invariant 2: Unknown / Cancelling execution outcomes remain held
# ============================================================================

# Cancelling never releases the execution slot.
law cancelling_never_releases:
  {Hold.allows_slot_release(Hold.Cancelling{}) == False{} : Bool}

# UnknownHold never releases the execution slot.
law unknown_hold_never_releases:
  {Hold.allows_slot_release(Hold.UnknownHold{}) == False{} : Bool}

# Neither Cancelling nor UnknownHold ever permits auto-replay.
law uncertain_states_never_auto_replay:
  for +s: Hold.ExecutionState
  for held: {Hold.is_uncertain_held(s) == True{} : Bool}
  {Hold.allows_auto_replay(s) == False{} : Bool}

# Only confirmed terminal states (Completed, Failed, Cancelled) release ownership.
law only_confirmed_terminals_release:
  for +s: Hold.ExecutionState
  {Hold.allows_slot_release(s) == Hold.is_confirmed_terminal(s) : Bool}

# Every execution transition preserves SlotRecord safety (ownership + auto-replay).
law step_preserves_record_safety:
  for +rec: Hold.SlotRecord
  for ev: Hold.ExecutionEvent
  for safe: {Hold.record_safe(rec) == True{} : Bool}
  {Hold.record_safe(Hold.step_execution(rec, ev)) == True{} : Bool}

# Attempting auto-replay while Cancelling leaves state held and auto_replay False.
law cancelling_ignores_auto_replay:
  {Hold.step_execution(
    Hold.SlotRecord{Hold.Cancelling{}, Hold.Held{}, True{}, False{}},
    Hold.AttemptAutoReplay{})
    == Hold.SlotRecord{Hold.Cancelling{}, Hold.Held{}, True{}, False{}} : Hold.SlotRecord}

# Attempting auto-replay while UnknownHold leaves state held and auto_replay False.
law unknown_hold_ignores_auto_replay:
  for +cancel_req: Bool
  {Hold.step_execution(
    Hold.SlotRecord{Hold.UnknownHold{}, Hold.Held{}, cancel_req, False{}},
    Hold.AttemptAutoReplay{})
    == Hold.SlotRecord{Hold.UnknownHold{}, Hold.Held{}, cancel_req, False{}} : Hold.SlotRecord}

# Leaving Cancelling to Released ownership requires a confirmed terminal event.
law cancelling_releases_only_on_confirm:
  for +ev: Hold.ExecutionEvent
  for rel: {Hold.ownership_is_released(
    Hold.record_ownership(
      Hold.step_execution(
        Hold.SlotRecord{Hold.Cancelling{}, Hold.Held{}, True{}, False{}},
        ev))) == True{} : Bool}
  {Hold.is_confirmed_terminal_event(ev) == True{} : Bool}

# Losing transport during Cancelling transitions to UnknownHold while preserving
# both Held ownership and cancel_requested = True.
law cancelling_transport_lost_holds_unknown:
  {Hold.step_execution(
    Hold.SlotRecord{Hold.Cancelling{}, Hold.Held{}, True{}, False{}},
    Hold.TransportLost{})
    == Hold.SlotRecord{Hold.UnknownHold{}, Hold.Held{}, True{}, False{}} : Hold.SlotRecord}

# Operator cancellation intent is monotonic: once set, no supervisor event clears it.
law cancel_requested_is_monotonic:
  for +rec: Hold.SlotRecord
  for ev: Hold.ExecutionEvent
  for cancelled: {Hold.record_cancel_requested(rec) == True{} : Bool}
  {Hold.record_cancel_requested(Hold.step_execution(rec, ev)) == True{} : Bool}

# RequestCancel on Running enters Cancelling with Held ownership, cancel_requested = True,
# and auto_replay = False.
law request_cancel_running_enters_cancelling:
  for ownership: Hold.OwnershipStatus
  for cancel_req: Bool
  for auto_replay: Bool
  {Hold.step_execution(
    Hold.SlotRecord{Hold.Running{}, ownership, cancel_req, auto_replay},
    Hold.RequestCancel{})
    == Hold.SlotRecord{Hold.Cancelling{}, Hold.Held{}, True{}, False{}} : Hold.SlotRecord}

# RequestCancel on UnknownHold stays in UnknownHold with Held ownership,
# cancel_requested = True, and auto_replay = False.
law request_cancel_unknown_hold_stays_held:
  for ownership: Hold.OwnershipStatus
  for cancel_req: Bool
  for auto_replay: Bool
  {Hold.step_execution(
    Hold.SlotRecord{Hold.UnknownHold{}, ownership, cancel_req, auto_replay},
    Hold.RequestCancel{})
    == Hold.SlotRecord{Hold.UnknownHold{}, Hold.Held{}, True{}, False{}} : Hold.SlotRecord}

# RequestCancel on Failed stays in Failed with Released ownership,
# cancel_requested = True, and auto_replay = False (disarming pending replay).
law request_cancel_failed_disarms_replay:
  for ownership: Hold.OwnershipStatus
  for cancel_req: Bool
  for auto_replay: Bool
  {Hold.step_execution(
    Hold.SlotRecord{Hold.Failed{}, ownership, cancel_req, auto_replay},
    Hold.RequestCancel{})
    == Hold.SlotRecord{Hold.Failed{}, Hold.Released{}, True{}, False{}} : Hold.SlotRecord}

# Once cancellation has been requested on any safe record (e.g. Cancelling or
# UnknownHold after RequestCancel), no arbitrary sequence of supervisor events
# — including Cancelling -> TransportLost -> UnknownHold -> ReconcileFailed ->
# AttemptAutoReplay — can ever arm auto_replay.
law cancel_request_prevents_auto_replay:
  for events: List<&2, Hold.ExecutionEvent>
  for +rec: Hold.SlotRecord
  for safe: {Hold.record_safe(rec) == True{} : Bool}
  for cancelled: {Hold.record_cancel_requested(rec) == True{} : Bool}
  {Hold.record_auto_replay(Hold.run_events(events, rec)) == False{} : Bool}

# Leaving UnknownHold to Released ownership requires an explicit reconciliation event.
law unknown_hold_releases_only_on_reconcile:
  for +cancel_req: Bool
  for +ev: Hold.ExecutionEvent
  for rel: {Hold.ownership_is_released(
    Hold.record_ownership(
      Hold.step_execution(
        Hold.SlotRecord{Hold.UnknownHold{}, Hold.Held{}, cancel_req, False{}},
        ev))) == True{} : Bool}
  {Hold.is_reconciliation_event(ev) == True{} : Bool}

# Non-vacuity witness: Running -> TransportLost -> UnknownHold (Held) ->
# ReconcileCancelled -> Cancelled (Released).
law valid_reconcile_releases_ownership:
  {Hold.step_execution(
    Hold.step_execution(Hold.start_execution(), Hold.TransportLost{}),
    Hold.ReconcileCancelled{})
    == Hold.SlotRecord{Hold.Cancelled{}, Hold.Released{}, True{}, False{}} : Hold.SlotRecord}


# ============================================================================
# Invariant 3: Stop Goal & scope-narrowing monotonicity
# ============================================================================

# A stopped goal blocks any individual child/subtask dispatch.
law stopped_goal_blocks_child:
  for scope: GoalScope.Scope
  for child: GoalScope.ChildTask
  {GoalScope.can_dispatch_child(GoalScope.Goal{GoalScope.Stopped{}, scope}, child)
    == False{} : Bool}

# Once a goal is stopped, zero queued child/subtask dispatches can start.
law stopped_goal_zero_dispatches:
  for g: GoalScope.Goal
  for tasks: List<&2, GoalScope.ChildTask>
  {GoalScope.count_started_dispatches(GoalScope.stop_goal(g), tasks) == 0n : Nat}

# Strict checked decomposition only succeeds when child scope is within parent scope.
law checked_decompose_never_widens:
  for +parent: GoalScope.Scope
  for +req: GoalScope.Scope
  for +child: GoalScope.Scope
  for ok: {GoalScope.decompose_scope(parent, req) == Some{child} : Maybe<&2, GoalScope.Scope>}
  {GoalScope.scope_within(child, parent) == True{} : Bool}

# Clamping decomposition always yields a scope within parent scope.
law clamped_decompose_never_widens:
  for +parent: GoalScope.Scope
  for req: GoalScope.Scope
  {GoalScope.scope_within(GoalScope.clamp_scope(parent, req), parent) == True{} : Bool}

# Multi-level decomposition (project -> goal -> child task) is transitive.
law scope_narrowing_transitive:
  for leaf: GoalScope.Scope
  for +mid: GoalScope.Scope
  for +root: GoalScope.Scope
  for lm: {GoalScope.scope_within(leaf, mid) == True{} : Bool}
  for mr: {GoalScope.scope_within(mid, root) == True{} : Bool}
  {GoalScope.scope_within(leaf, root) == True{} : Bool}

# Requesting an unauthorized repository blocks child dispatch.
law widened_repo_blocks_dispatch:
  for +x: Nat
  for +cr: List<&2, Nat>
  for ce: List<&2, Nat>
  for ca: List<&2, Nat>
  for +pr: List<&2, Nat>
  for pe: List<&2, Nat>
  for pa: List<&2, Nat>
  for tid: Nat
  for in_child: {GoalScope.nat_mem(x, cr) == True{} : Bool}
  for not_in_parent: {GoalScope.nat_mem(x, pr) == False{} : Bool}
  {GoalScope.can_dispatch_child(
    GoalScope.Goal{GoalScope.Active{}, GoalScope.Scope{pr, pe, pa}},
    GoalScope.ChildTask{tid, GoalScope.Scope{cr, ce, ca}}) == False{} : Bool}

# Requesting an unauthorized environment blocks child dispatch.
law widened_env_blocks_dispatch:
  for +x: Nat
  for cr: List<&2, Nat>
  for +ce: List<&2, Nat>
  for ca: List<&2, Nat>
  for pr: List<&2, Nat>
  for +pe: List<&2, Nat>
  for pa: List<&2, Nat>
  for tid: Nat
  for in_child: {GoalScope.nat_mem(x, ce) == True{} : Bool}
  for not_in_parent: {GoalScope.nat_mem(x, pe) == False{} : Bool}
  {GoalScope.can_dispatch_child(
    GoalScope.Goal{GoalScope.Active{}, GoalScope.Scope{pr, pe, pa}},
    GoalScope.ChildTask{tid, GoalScope.Scope{cr, ce, ca}}) == False{} : Bool}

# Requesting an unauthorized action type blocks child dispatch.
law widened_action_blocks_dispatch:
  for +x: Nat
  for cr: List<&2, Nat>
  for ce: List<&2, Nat>
  for +ca: List<&2, Nat>
  for pr: List<&2, Nat>
  for pe: List<&2, Nat>
  for +pa: List<&2, Nat>
  for tid: Nat
  for in_child: {GoalScope.nat_mem(x, ca) == True{} : Bool}
  for not_in_parent: {GoalScope.nat_mem(x, pa) == False{} : Bool}
  {GoalScope.can_dispatch_child(
    GoalScope.Goal{GoalScope.Active{}, GoalScope.Scope{pr, pe, pa}},
    GoalScope.ChildTask{tid, GoalScope.Scope{cr, ce, ca}}) == False{} : Bool}

# Non-vacuity witness: active goal permits narrowed child dispatch, and
# stop_goal immediately blocks that same child.
law valid_narrowed_dispatch_allowed:
  {Bool.and(
    GoalScope.can_dispatch_child(
      GoalScope.Goal{GoalScope.Active{}, GoalScope.Scope{[1n, 2n], [10n, 20n], [100n, 101n]}},
      GoalScope.ChildTask{1n, GoalScope.Scope{[1n], [10n], [100n]}}),
    Bool.not(
      GoalScope.can_dispatch_child(
        GoalScope.stop_goal(
          GoalScope.Goal{GoalScope.Active{}, GoalScope.Scope{[1n, 2n], [10n, 20n], [100n, 101n]}}),
        GoalScope.ChildTask{1n, GoalScope.Scope{[1n], [10n], [100n]}})))
    == True{} : Bool}


# ============================================================================
# Invariant 4: SHA-bound review-gate monotonicity
# ============================================================================

# Missing review verdicts never satisfy the merge gate.
law missing_verdicts_blocks_merge:
  for sha: Nat
  for gen: Nat
  for +req: Nat
  {Gate.merge_gate_satisfied(Gate.PrState{sha, gen, Nil{}}, req) == False{} : Bool}

# Zero required approvals cannot bypass the merge gate.
law zero_required_approvals_rejected:
  for pr: Gate.PrState
  {Gate.merge_gate_satisfied(pr, 0n) == False{} : Bool}

# Approvals bound only to stale head SHAs (SHA != current_sha) never satisfy
# the current merge gate, without assuming numeric ordering on Git commit SHAs.
law stale_approvals_never_satisfy_gate:
  for +reviews: List<&2, Gate.ReviewRecord>
  for +sha: Nat
  for +gen: Nat
  for +req: Nat
  for stale: {Gate.all_reviews_stale(reviews, sha) == True{} : Bool}
  {Gate.merge_gate_satisfied(Gate.PrState{sha, gen, reviews}, req) == False{} : Bool}

# Comment or RequestChanges verdicts alone (no Approve) never satisfy the merge gate.
law no_approvals_never_satisfy_gate:
  for +reviews: List<&2, Gate.ReviewRecord>
  for +sha: Nat
  for +gen: Nat
  for +req: Nat
  for none: {Gate.no_approvals_present(reviews) == True{} : Bool}
  {Gate.merge_gate_satisfied(Gate.PrState{sha, gen, reviews}, req) == False{} : Bool}

# A fresh RequestChanges on the current (head_sha, head_gen) blocks merge even
# when fresh approvals exist.
law request_changes_blocks_merge:
  for +reviews: List<&2, Gate.ReviewRecord>
  for +sha: Nat
  for +gen: Nat
  for +req: Nat
  for blocked: {Gate.has_blocking_review(reviews, sha, gen) == True{} : Bool}
  {Gate.merge_gate_satisfied(Gate.PrState{sha, gen, reviews}, req) == False{} : Bool}

# Repeated Approve records from the same reviewer on the same head cannot satisfy
# a multi-reviewer quorum (required_approvals >= 2).
law duplicate_reviewer_cannot_satisfy_quorum:
  for +reviews: List<&2, Gate.ReviewRecord>
  for +rid: Nat
  for +sha: Nat
  for +gen: Nat
  for +extra: Nat
  for same_reviewer: {Gate.all_reviews_by_reviewer(reviews, rid) == True{} : Bool}
  {Gate.merge_gate_satisfied(Gate.PrState{sha, gen, reviews}, 2n+extra) == False{} : Bool}

# Mixed-reviewer deduplication idempotency: for any arbitrary review history,
# prepending a duplicate fresh Approve from a reviewer who already approved
# (sha, gen) leaves count_fresh_approvals unchanged.
law duplicate_fresh_approval_idempotent:
  for +reviews: List<&2, Gate.ReviewRecord>
  for +rid: Nat
  for +sha: Nat
  for +gen: Nat
  for already: {Gate.has_fresh_approval_by(reviews, sha, gen, rid) == True{} : Bool}
  {Gate.count_fresh_approvals(
    Con{Gate.ReviewRecord{rid, sha, gen, Gate.Approve{}}, reviews},
    sha,
    gen) == Gate.count_fresh_approvals(reviews, sha, gen) : Nat}

# Ingesting an in-range review (rev.head_gen <= pr.head_gen) prepends it with
# its original head_gen intact while preserving current_sha and head_gen.
law record_review_accepts_in_range_gen:
  for sha: Nat
  for +gen: Nat
  for reviews: List<&2, Gate.ReviewRecord>
  for +rid: Nat
  for +rsha: Nat
  for +rgen: Nat
  for +verdict: Gate.ReviewVerdict
  for valid: {Nat.is_le(rgen, gen) == True{} : Bool}
  {Gate.record_review(
    Gate.PrState{sha, gen, reviews},
    Gate.ReviewRecord{rid, rsha, rgen, verdict})
    == Gate.PrState{sha, gen, Con{Gate.ReviewRecord{rid, rsha, rgen, verdict}, reviews}}
    : Gate.PrState}

# Ingesting a future-generation review (rev.head_gen > pr.head_gen) leaves pr unchanged.
law record_review_rejects_future_gen:
  for sha: Nat
  for +gen: Nat
  for reviews: List<&2, Gate.ReviewRecord>
  for +rid: Nat
  for +rsha: Nat
  for +rgen: Nat
  for +verdict: Gate.ReviewVerdict
  for future: {Nat.is_le(rgen, gen) == False{} : Bool}
  {Gate.record_review(
    Gate.PrState{sha, gen, reviews},
    Gate.ReviewRecord{rid, rsha, rgen, verdict})
    == Gate.PrState{sha, gen, reviews} : Gate.PrState}

# Ingesting a review record preserves the head_gen freshness bound invariant
# (future-generation records are rejected; in-range/delayed records keep their
# original generation <= pr.head_gen).
law record_review_preserves_gen_bound:
  for +pr: Gate.PrState
  for +rev: Gate.ReviewRecord
  for inv: {Gate.all_reviews_at_most_gen(Gate.pr_reviews(pr), Gate.pr_head_gen(pr)) == True{} : Bool}
  {Gate.all_reviews_at_most_gen(
    Gate.pr_reviews(Gate.record_review(pr, rev)),
    Gate.pr_head_gen(Gate.record_review(pr, rev))) == True{} : Bool}

# Pushing a new head preserves the head_gen freshness bound invariant.
law push_new_head_preserves_gen_bound:
  for +pr: Gate.PrState
  for new_sha: Nat
  for inv: {Gate.all_reviews_at_most_gen(Gate.pr_reviews(pr), Gate.pr_head_gen(pr)) == True{} : Bool}
  {Gate.all_reviews_at_most_gen(
    Gate.pr_reviews(Gate.push_new_head(pr, new_sha)),
    Gate.pr_head_gen(Gate.push_new_head(pr, new_sha))) == True{} : Bool}

# Pushing a new head advances head_gen and invalidates all approvals recorded at
# prior generations — even if new_sha reverts to a previously approved commit SHA.
law new_head_push_invalidates_prior_approvals:
  for old_sha: Nat
  for +gen: Nat
  for +reviews: List<&2, Gate.ReviewRecord>
  for +new_sha: Nat
  for +req: Nat
  for prior: {Gate.all_reviews_at_most_gen(reviews, gen) == True{} : Bool}
  {Gate.merge_gate_satisfied(
    Gate.push_new_head(Gate.PrState{old_sha, gen, reviews}, new_sha),
    req) == False{} : Bool}

# Delayed review ingestion after a same-SHA revert (10n gen 1n -> 11n gen 2n ->
# 10n gen 3n) retains its start generation (gen 1n) and never opens the gate.
law delayed_review_after_revert_stays_stale:
  {Gate.merge_gate_satisfied(
    Gate.record_review(
      Gate.push_new_head(
        Gate.push_new_head(Gate.PrState{10n, 1n, Nil{}}, 11n),
        10n),
      Gate.ReviewRecord{1n, 10n, 1n, Gate.Approve{}}),
    1n) == False{} : Bool}

# Non-vacuity witness routed through record_review and push_new_head: fresh
# Approve on (SHA 10n, gen 1n) opens gate; pushing SHA 11n (gen 2n) closes gate;
# reverting back to SHA 10n (gen 3n) keeps gate closed; fresh Approve on
# (SHA 10n, gen 3n) re-opens gate.
law valid_fresh_approval_satisfies_then_push_invalidates:
  {Bool.and(
    Gate.merge_gate_satisfied(
      Gate.record_review(
        Gate.PrState{10n, 1n, Nil{}},
        Gate.ReviewRecord{1n, 10n, 1n, Gate.Approve{}}),
      1n),
    Bool.and(
      Bool.not(
        Gate.merge_gate_satisfied(
          Gate.push_new_head(
            Gate.record_review(
              Gate.PrState{10n, 1n, Nil{}},
              Gate.ReviewRecord{1n, 10n, 1n, Gate.Approve{}}),
            11n),
          1n)),
      Bool.and(
        Bool.not(
          Gate.merge_gate_satisfied(
            Gate.push_new_head(
              Gate.push_new_head(
                Gate.record_review(
                  Gate.PrState{10n, 1n, Nil{}},
                  Gate.ReviewRecord{1n, 10n, 1n, Gate.Approve{}}),
                11n),
              10n),
            1n)),
        Gate.merge_gate_satisfied(
          Gate.record_review(
            Gate.push_new_head(
              Gate.push_new_head(
                Gate.record_review(
                  Gate.PrState{10n, 1n, Nil{}},
                  Gate.ReviewRecord{1n, 10n, 1n, Gate.Approve{}}),
                11n),
              10n),
            Gate.ReviewRecord{1n, 10n, 3n, Gate.Approve{}}),
          1n))))
    == True{} : Bool}
