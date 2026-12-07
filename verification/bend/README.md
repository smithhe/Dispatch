# Bend 2 Formal-Invariant Verification Spike

This directory contains a self-contained **Bend 2** (`bendlang/bend`) formal-invariant exploration spike modeling and mechanically proving Dispatch's four core safety invariants.

All files here are strictly isolated from `crates/` and `apps/`, and verification is **non-blocking** in CI.

## Toolchain & Local Execution

### Verified Toolchain

- **Language / Compiler:** Bend `2.0.40` (`github.com/bendlang/bend` release `v2.0.40`, Linux `x86_64`)
- **Install method (user-space, no `sudo`):**
  ```bash
  curl -fsSL https://bend-lang.com/install.sh | sh
  export PATH="$HOME/.bend/bin:$PATH"
  export BEND_NO_TELEMETRY=1
  bend version
  ```
- **Observed check time:** `~0.37s` wall-clock for all 50 formal laws (`bend verification/bend/PROOF.bend --check-only`).
- **Lean-verified kernel (`--verdict`) note:** Bend `2.0.40` also supports `bend PROOF.bend --verdict` to cross-check proofs using its Lean-formalized `BendTT` kernel (`~/.bend/bend2/bendtt.lean`). The release tarball does **not** include a prebuilt `bendtt` kernel executable; running `--verdict` requires Lean `v4.34.0` (`elan` toolchain `leanprover/lean4:v4.34.0`) in `$PATH` or `$BENDTT` pointing to a prebuilt kernel binary. Exporting the kernel IR (`bend verification/bend/PROOF.bend -o /tmp/PROOF.bendtt`) works out of the box without Lean.

### Running Checks Locally

Run the full verification suite (all 50 proofs + exact open-claim count check on `LAWS.bend` + 7 negative counterexample checks with exact diagnostic matching):

```bash
./verification/bend/check.sh
```

Or run individual commands directly:

```bash
# Verify all 50 laws in LAWS.bend are mechanically proven by PROOF.bend
BEND_NO_TELEMETRY=1 bend verification/bend/PROOF.bend --check-only

# Confirm LAWS.bend alone has 50 open claims (expected: SOME PROOFS FAIL)
BEND_NO_TELEMETRY=1 bend verification/bend/LAWS.bend --check-only

# Confirm an invalid claim is rejected (expected: SOME PROOFS FAIL, exit 1)
BEND_NO_TELEMETRY=1 bend verification/bend/counterexamples/bad_stale_sha_merge.bend --check-only

# Optional: cross-check with the Lean-proven BendTT kernel (requires Lean v4.34.0 or $BENDTT)
./verification/bend/check.sh --verdict
```

## Layout

```text
verification/bend/
├── README.md                                  # This document (usage, mapping, practicality verdict)
├── check.sh                                   # Opt-in local runner (proofs + negative counterexamples)
├── LAWS.bend                                  # Canonical specification: 50 formal safety laws
├── PROOF.bend                                 # Complete mechanical proofs discharging every law
├── model/
│   ├── slot_mutex.bend                        # Invariant 1: Per-agent slot & shared-host mutex
│   ├── outcome_hold.bend                      # Invariant 2: UnknownHold / Cancelling slot retention
│   ├── goal_scope.bend                        # Invariant 3: Stop Goal & scope-narrowing monotonicity
│   └── review_gate.bend                       # Invariant 4: SHA-bound review-gate monotonicity
└── counterexamples/
    ├── bad_double_slot.bend                   # Rejected: overlapping shared-host Hermes run
    ├── bad_unknown_release.bend               # Rejected: releasing UnknownHold on auto-replay
    ├── bad_stopped_dispatch.bend              # Rejected: dispatching child under Stopped goal
    ├── bad_widened_scope.bend                 # Rejected: child requesting unauthorized repository
    ├── bad_stale_sha_merge.bend               # Rejected: approving stale SHA after new push
    ├── bad_reverted_sha_merge.bend            # Rejected: prior approval reopening gate after revert
    └── bad_duplicate_reviewer.bend            # Rejected: single reviewer satisfying 2-approval quorum
```

The spike follows Bend 2's native **law-driven development** split:
- `LAWS.bend` states the safety contracts as open `law` declarations (human-auditable specification).
- `PROOF.bend` imports `LAWS.bend` and proves every law (`def Laws.<name>`) with zero `@unsafe` definitions and zero open `?TODO` holes.

## Mapping Proofs to Dispatch Domain Invariants

### 1. Single Active Execution Slot per Agent & Shared-Host Mutex

- **Model:** [`model/slot_mutex.bend`](model/slot_mutex.bend)
- **Domain correspondence:** Mirrors `RuntimeKind` (`Codex`, `Hermes`, `CursorCloud`, `Antigravity`) from `crates/dispatch-core/src/domain.rs`. Models `HostProfile` (`Isolated` vs. `SharedHost{host_id}`), threads `RuntimeKind` through `try_acquire_runtime` via `default_host_profile` (mapping `Hermes` to `SharedHost{host_id}`), enforces unique active `exec_id`s, and keys slot release by `(agent_id, exec_id)`.
- **Proven laws (`LAWS.bend`):**
  - `hermes_uses_shared_host`: `Hermes` maps to `SharedHost{host_id}`.
  - `busy_agent_acquire_rejected`: Any acquisition for an `agent_id` already holding an active slot is rejected (`is_acquired == False`).
  - `busy_shared_host_rejected` & `hermes_runtime_acquire_serialized`: Any acquisition targeting a busy `SharedHost{hid}` (including via `try_acquire_runtime(..., Hermes{}, hid, ...)`) is rejected, even for a different agent.
  - `busy_exec_id_acquire_rejected`: Reusing an already-active `exec_id` is rejected.
  - `acquire_preserves_single_agent_slot` & `acquire_preserves_shared_host_mutex`: Inductively preserve `count <= 1` for every agent and every shared host across arbitrary slot lists.
  - `release_never_increases_agent_slots`, `release_never_increases_host_slots`, & `release_preserves_other_agent_slots`: Keyed slot release is monotonically non-increasing and leaves every other agent's active slot count untouched.
- **Valid transition witness:** `valid_isolated_and_distinct_host_runs` proves distinct agents on `Codex` (`Isolated`) and distinct `Hermes` shared hosts acquire concurrently via `try_acquire_runtime`, while a second `Hermes` run on the same shared host is rejected.
- **Rejected counterexample:** [`counterexamples/bad_double_slot.bend`](counterexamples/bad_double_slot.bend) attempts to prove a second concurrent run on `SharedHost{1n}` succeeds; Bend rejects it (`expected: False{}, observed: True{}`).

### 2. Unknown / Cancelling Execution Outcomes Remain Held

- **Model:** [`model/outcome_hold.bend`](model/outcome_hold.bend)
- **Domain correspondence:** Extends `ExecutionOutcome` (`Running`, `Completed`, `Cancelled`, `UnknownHold`) from `crates/dispatch-core/src/domain.rs` with explicit `Cancelling` and confirmed `Failed` states, paired with `OwnershipStatus` (`Held` / `Released`), a monotonic `cancel_requested: Bool` flag, `auto_replay: Bool`, supervisor transition events (`RequestCancel`, `TransportLost`, `Confirm*`, `Reconcile*`, `AttemptAutoReplay`), and multi-step trace folding (`run_events`). Operator cancellation intent persists across `TransportLost` and `UnknownHold`, so any cancelled run reconciling as failed lands in non-replayable `Cancelled`.
- **Proven laws (`LAWS.bend`):**
  - `cancelling_never_releases` & `unknown_hold_never_releases`: Neither state permits slot release.
  - `uncertain_states_never_auto_replay`: Neither `Cancelling` nor `UnknownHold` ever allows auto-replay.
  - `only_confirmed_terminals_release`: `allows_slot_release(s) == is_confirmed_terminal(s)` for every `ExecutionState` (`Completed`, `Failed`, `Cancelled` only).
  - `step_preserves_record_safety`: Exhaustive proof over all `SlotRecord × ExecutionEvent` pairs that every valid transition preserves slot ownership and auto-replay safety.
  - `cancelling_ignores_auto_replay` & `unknown_hold_ignores_auto_replay`: `AttemptAutoReplay` leaves both states unchanged with `Held` ownership and `auto_replay == False`.
  - `cancelling_releases_only_on_confirm` & `cancelling_transport_lost_holds_unknown`: Leaving `Cancelling` to `Released` requires a confirmed terminal event (`ConfirmCompleted`, `ConfirmFailed`, `ConfirmCancelled`), and `Cancelling + TransportLost` transitions to `UnknownHold` (`Held`, `cancel_requested == True`).
  - `cancel_requested_is_monotonic`, `request_cancel_running_enters_cancelling`, `request_cancel_unknown_hold_stays_held`, `request_cancel_failed_disarms_replay`, & `cancel_request_prevents_auto_replay`: Exact post-state equalities prove `RequestCancel` transitions `Running -> Cancelling (Held, cancel_requested=True, auto_replay=False)`, keeps `UnknownHold` held with `cancel_requested=True, auto_replay=False`, and keeps `Failed` released with `cancel_requested=True, auto_replay=False`; no supervisor transition ever clears `cancel_requested`, and folding any arbitrary event trace via `run_events` (including `Cancelling -> TransportLost -> UnknownHold -> ReconcileFailed -> AttemptAutoReplay`) keeps `record_auto_replay == False`.
  - `unknown_hold_releases_only_on_reconcile`: Leaving `UnknownHold` to `Released` ownership requires an explicit reconciliation event (`ReconcileCompleted`, `ReconcileFailed`, or `ReconcileCancelled`).
- **Valid transition witness:** `valid_reconcile_releases_ownership` proves `Running -> TransportLost -> UnknownHold (Held) -> ReconcileCancelled -> Cancelled (Released)`.
- **Rejected counterexample:** [`counterexamples/bad_unknown_release.bend`](counterexamples/bad_unknown_release.bend) attempts to prove `AttemptAutoReplay` releases `UnknownHold`; Bend rejects it.

### 3. `Stop Goal` & Scope-Narrowing Monotonicity

- **Model:** [`model/goal_scope.bend`](model/goal_scope.bend)
- **Domain correspondence:** Models goal lifecycle (`Active` / `Stopped`), `stop_goal`, arbitrary capability lists across three axes (`Scope{repos, envs, actions}`), strict checked decomposition (`decompose_scope`), clamping decomposition (`clamp_scope`), and queued child dispatch gating (`can_dispatch_child`, `count_started_dispatches`).
- **Proven laws (`LAWS.bend`):**
  - `stopped_goal_blocks_child`: A `Stopped` goal unconditionally blocks any single child dispatch regardless of scope.
  - `stopped_goal_zero_dispatches`: Structural induction over arbitrary child queues proving `count_started_dispatches(stop_goal(g), tasks) == 0n`.
  - `checked_decompose_never_widens`: Whenever `decompose_scope(parent, req)` returns `Some{child}`, `scope_within(child, parent)` holds.
  - `clamped_decompose_never_widens`: Structural induction proving `clamp_scope(parent, req)` always stays within `parent` on all three axes.
  - `scope_narrowing_transitive`: Structural induction proving multi-level decomposition (`project -> goal -> child task`) is transitive (`leaf ⊆ mid ∧ mid ⊆ root ⇒ leaf ⊆ root`).
  - `widened_repo_blocks_dispatch`, `widened_env_blocks_dispatch`, `widened_action_blocks_dispatch`: Any capability present in a child axis and absent from the parent axis forces `can_dispatch_child` to `False`.
- **Valid transition witness:** `valid_narrowed_dispatch_allowed` proves an `Active` goal dispatches a properly narrowed child (`True`) and `stop_goal` immediately blocks that same child (`False`).
- **Rejected counterexamples:**
  - [`counterexamples/bad_stopped_dispatch.bend`](counterexamples/bad_stopped_dispatch.bend) attempts to dispatch a valid child after `stop_goal`; rejected.
  - [`counterexamples/bad_widened_scope.bend`](counterexamples/bad_widened_scope.bend) attempts to dispatch a child requesting unauthorized repository `3n` under parent `[1n, 2n]`; rejected.

### 4. SHA-Bound Review-Gate Monotonicity

- **Model:** [`model/review_gate.bend`](model/review_gate.bend)
- **Domain correspondence:** Mirrors `ReviewVerdict` (`Approve`, `Comment`, `RequestChanges`) from `crates/dispatch-core/src/domain.rs`. Models `ReviewRecord{reviewer_id, head_sha, head_gen, verdict}` and `PrState{current_sha, head_gen, reviews}`. Because Git commit SHAs are unordered hashes, `push_new_head` increments a monotonic `head_gen` while preserving review history, and `count_fresh_approvals` deduplicates approvals by `reviewer_id` so one reviewer cannot double-count toward a multi-reviewer quorum.
- **Proven laws (`LAWS.bend`):**
  - `missing_verdicts_blocks_merge`: Empty review lists (`Nil{}`) never satisfy the merge gate for any SHA, generation, or required count.
  - `zero_required_approvals_rejected`: Passing `required_approvals = 0n` cannot bypass the merge gate.
  - `stale_approvals_never_satisfy_gate`: Structural induction over arbitrary review histories proving that if every review has `head_sha != current_sha` (pure SHA inequality), `count_fresh_approvals == 0n` and the gate is `False`.
  - `no_approvals_never_satisfy_gate`: Comment/RequestChanges-only histories yield zero fresh approvals and never open the gate.
  - `request_changes_blocks_merge`: Any fresh `RequestChanges` on `(current_sha, head_gen)` blocks merge regardless of approval count.
  - `duplicate_reviewer_cannot_satisfy_quorum` & `duplicate_fresh_approval_idempotent`: Structural induction proving single-reviewer histories yield `count_fresh_approvals <= 1n` (never satisfying `required_approvals >= 2n`), and for any arbitrary mixed-reviewer history, prepending a duplicate fresh `Approve` leaves `count_fresh_approvals` unchanged.
  - `record_review_accepts_in_range_gen`, `record_review_rejects_future_gen`, `record_review_preserves_gen_bound`, `push_new_head_preserves_gen_bound`, `new_head_push_invalidates_prior_approvals`, & `delayed_review_after_revert_stays_stale`: `record_review` prepends in-range verdicts (`rev.head_gen <= pr.head_gen`) with their original start generation intact, rejects future-generation verdicts, and preserves `all_reviews_at_most_gen` across both ingestion and `push_new_head` so any head push—including a same-SHA revert—closes the gate and keeps delayed reviews stale.
- **Valid transition witness:** `valid_fresh_approval_satisfies_then_push_invalidates` proves a fresh `Approve` on `(SHA 10n, gen 1n)` opens the gate (`True`), pushing `SHA 11n` (`gen 2n`) closes it (`False`), reverting back to `SHA 10n` (`gen 3n`) keeps it closed (`False`), and a fresh `Approve` on `(SHA 10n, gen 3n)` re-opens it (`True`).
- **Rejected counterexamples:**
  - [`counterexamples/bad_stale_sha_merge.bend`](counterexamples/bad_stale_sha_merge.bend) attempts to prove an `Approve` on `(SHA 10n, gen 1n)` satisfies the gate after pushing `SHA 11n`; rejected.
  - [`counterexamples/bad_reverted_sha_merge.bend`](counterexamples/bad_reverted_sha_merge.bend) attempts to prove an `Approve` on `(SHA 10n, gen 1n)` reopens the gate after pushing `SHA 11n` and reverting back to `SHA 10n` (`gen 3n`); rejected.
  - [`counterexamples/bad_duplicate_reviewer.bend`](counterexamples/bad_duplicate_reviewer.bend) attempts to prove two `Approve` records from `reviewer_id = 1n` satisfy a 2-reviewer quorum; rejected.

## Practicality Verdict

### What Worked Well

1. **Zero-friction user-space install and very fast checking:** Installing Bend `2.0.40` takes ~2 seconds with SHA-256 verification and no `sudo`. Checking all 50 laws and ~1,500 lines of inductive proofs runs in **~0.37 seconds** (`--check-only`), which is fast enough for tight local iteration.
2. **Clean `LAWS.bend` / `PROOF.bend` separation:** Keeping specifications in `LAWS.bend` and proofs in `PROOF.bend` (enforced by the compiler) maps well onto safety-critical review workflows—reviewers can audit `LAWS.bend` independently from the proof plumbing.
3. **Clear error diagnostics:** Type mismatches, affine reuse violations, and failed counterexamples report exact locations and `expected` vs. `observed` normalized terms.

### Friction Points & Limitations

1. **High proof verbosity (no tactics, minimal inference):** Bend 2 intentionally omits proof tactics (`simp`, `omega`, `aesop`) and type inference to keep checking fast. Proving straightforward subset transitivity, reviewer deduplication, `Bool.and` splitting, and equality rewrites required manual boilerplate helpers (`bool_and_elim`, `Equal.sym`/`Equal.trans`/`Equal.cong` calls, and explicit motive annotations `%e : P`).
2. **Strict `match` and affine ergonomics:** Bend 2 forbids matching on computed expressions (including destructuring `let (a, b) = expr`), which forces continuation-passing helpers (`bool_and_elim`, `bool_or_false_elim`) or extra auxiliary definitions whenever case-splitting a derived boolean. Reusable values also require pervasive `+` annotations across function parameters and pattern bindings.
3. **`--verdict` kernel requires a Lean `v4.34.0` toolchain:** While `--check-only` is self-contained, rechecking proofs with the Lean-formalized `BendTT` kernel (`--verdict`) fails unless Lean `v4.34.0` is installed to compile `bendtt.lean` (or a prebuilt kernel binary is supplied via `$BENDTT`). Adding a Lean toolchain solely for CI cross-checking would significantly increase CI setup time and maintenance burden.
4. **Parallel specification gap with Rust:** These proofs verify the Bend 2 model under `verification/bend/model/`, not the production Rust code in `crates/dispatch-core` and `crates/dispatch-server`. Without mechanical extraction or shared conformance tests, the Rust implementation can drift from the verified model.

### Recommendation for CI & Day-to-Day Engineering

**Keep Bend 2 strictly non-blocking / opt-in for now; do not promote it to a blocking CI check.**

- **Keep `verification/bend/` as a living formal design spec:** When changing core concurrency, cancellation/reconciliation, scope-delegation, or SHA-bound review-gate semantics, update `model/`, `LAWS.bend`, and `PROOF.bend` and run `./verification/bend/check.sh` to stress-test protocol changes before coding them in Rust.
- **Invest day-to-day blocking verification in Rust-native tooling:** As `crates/dispatch-core` state machines grow, enforce these same four invariants directly against production Rust types using unit tests, property-based testing (`proptest`), and (if formal Rust verification is warranted later) Kani/Verus so the verified artifact is the deployed code itself.
- **Revisit CI promotion only if:** (1) Bend releases ship a prebuilt `bendtt` binary so `--verdict` runs in <5s without installing Lean in CI, and (2) the team actively evolves `verification/bend/` alongside protocol specs frequently enough to justify maintaining a second language toolchain.
