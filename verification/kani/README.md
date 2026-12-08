# Kani Rust-Native Formal-Verification Spike

This directory documents and runs the **Kani** (`model-checking/kani`) Rust-native bounded model-checking spike against `crates/dispatch-core`.

All proof harnesses live inside [`crates/dispatch-core/src/kani_proofs/`](../../crates/dispatch-core/src/kani_proofs/) gated behind `#[cfg(kani)]` (with `unexpected_cfgs = { level = "warn", check-cfg = ['cfg(kani)'] }` in the workspace [`Cargo.toml`](../../Cargo.toml)), so normal `cargo fmt`, `cargo clippy -- -D warnings`, and `cargo test` require neither Kani nor a nightly toolchain.

## Verified Toolchain & Footprint

Measured on Linux `x86_64` (4 vCPUs, 7.7 GiB RAM):

- **Kani:** `kani-verifier 0.68.0` (`cargo-kani` / `kani`)
- **Backend / Solvers:** `CBMC 6.11.0`, `CaDiCaL 3.0.0` (default), `Kissat 4.0.1`
- **Pinned Rust nightly installed by Kani:** `nightly-2026-08-21-x86_64-unknown-linux-gnu` (`rustc 1.100.0-nightly`)
- **Workspace stable Rust:** `rustc 1.100.1` (`edition = "2024"`)
- **User-space install time:** **31s total** (`cargo install --locked kani-verifier`: 9s; `cargo kani setup`: 22s)
- **Disk footprint:**
  - `~/.kani`: `485 MB`
  - `~/.rustup/toolchains/nightly-2026-08-21-*`: `1.5 GB` (additional nightly toolchain managed by Kani)
  - Total incremental Kani footprint: **~2.0 GB**
- **Host prerequisite note:** `goto-cc` invokes `gcc` directly via `execvp("gcc", ...)` for preprocessing; minimal hosts without a system `gcc` binary must provide a compatible C compiler shim named `gcc` in `PATH`.
- **Cold compilation of `crates/dispatch-core` with `kani-compiler`:** `13.4s` (including `serde`, `thiserror`, `url`, and `icu_*`; zero conflicts with workspace `#![forbid(unsafe_code)]`). Warm incremental rebuild: `0.05s–3.2s`.

## Running Locally

```bash
# One-time user-space install
cargo install --locked kani-verifier
cargo kani setup

# Run all 17 Kani harnesses in parallel across available CPUs (~43s on 4 cores)
./verification/kani/check.sh

# Run sequentially with full per-check CBMC diagnostics (~80s on 4 cores)
./verification/kani/check.sh --sequential

# Run a single harness
./verification/kani/check.sh --harness verify_execution_guardrails_symbolic_i64
```

## Proof Inventory & Measured Runtimes

Total: **17 `#[kani::proof]` harnesses**, **2,458 CBMC property checks**, **1,242 LOC** in `crates/dispatch-core/src/kani_proofs/`.

| Layer | Module | Harness | Unwind | Checks | Sequential | Parallel (`-j 4`) |
| --- | --- | --- | --- | ---: | ---: | ---: |
| Direct prod | `outcome_hold` | `verify_execution_outcome_predicates_exhaustive` | none | 22 | `0.10s` | `0.11s` |
| Direct prod | `outcome_hold` | `verify_terminal_outcome_conversion_releases_slot` | none | 8 | `0.07s` | `0.08s` |
| Direct prod | `goal_scope` | `verify_action_type_classification_invariants` | none | 19 | `0.08s` | `0.09s` |
| Direct prod | `goal_scope` | `verify_execution_guardrails_symbolic_i64` | none | 17 | `0.27s` | `0.27s` |
| Direct prod | `goal_scope` | `verify_goal_guardrails_symbolic_i64_i32` | `5` | 379 | `17.24s` | `19.01s` |
| Direct prod | `review_gate` | `verify_review_policy_rejects_non_positive_approvals` | `4` | 143 | `2.62s` | `3.04s` |
| Direct prod | `workflow` | `verify_ticket_workflow_transitions_and_completion_gates` | `4` | 435 | `37.05s` | `38.70s` |
| Bounded kernel | `slot_mutex` | `verify_hermes_defaults_to_shared_host_and_serializes` | `5` | 231 | `1.00s` | `1.20s` |
| Bounded kernel | `slot_mutex` | `verify_busy_agent_ticket_and_exec_id_rejected` | `5` | 228 | `0.61s` | `0.78s` |
| Bounded kernel | `slot_mutex` | `verify_keyed_release_isolation` | `5` | 171 | `0.53s` | `0.63s` |
| Bounded kernel | `outcome_hold` | `verify_cancelling_and_unknown_hold_monotonic_multi_step_trace` | `6` | 41 | `0.42s` | `0.50s` |
| Bounded kernel | `outcome_hold` | `verify_unknown_hold_requires_explicit_reconciliation` | none | 40 | `0.14s` | `0.17s` |
| Bounded kernel | `goal_scope` | `verify_stop_goal_blocks_all_child_dispatches` | `5` | 25 | `0.12s` | `0.18s` |
| Bounded kernel | `goal_scope` | `verify_three_axis_scope_narrowing_monotonic_and_transitive` | none | 21 | `0.34s` | `0.43s` |
| Bounded kernel | `review_gate` | `verify_missing_stale_comment_and_request_changes_lock_gate` | `6` | 327 | `8.01s` | `9.63s` |
| Bounded kernel | `review_gate` | `verify_per_reviewer_quorum_deduplication` | `6` | 321 | `1.04s` | `1.24s` |
| Bounded kernel | `review_gate` | `verify_same_sha_revert_invalidates_prior_approvals` | `6` | 345 | `0.56s` | `0.65s` |
| **Total** | | **17 harnesses (all PASS)** | | **2,458** | **`80.17s`** | **`42.65s`** |

## Critical Empirical Friction: Stdlib `BTreeMap` / `BTreeSet` / `memchr` in CBMC

Running Kani directly against `crates/dispatch-core` revealed a sharp performance cliff between **value-type Rust logic** and **stdlib collection/string-heavy structs**:

| Target | GOTO Binary Size | Outcome | Root Cause |
| --- | ---: | --- | --- |
| `ExecutionOutcome` (`domain.rs`) | `43 KB` | **PASS `0.06s`** | Pure `Copy` enum, no heap allocation |
| `ExecutionGuardrails` (`guardrails.rs`, all `i64`) | `~100 KB` | **PASS `0.27s`** | Pure `i64` arithmetic, no heap allocation |
| `ReviewPolicy::new` (`review.rs`, all `i32`, no `.unwrap()`) | `245 KB` | **PASS `2.62s`** | Large `ReviewGateError` enum contains `Vec<String>` drop glue (unbounded `drop_glue::<[String]>` without `#[kani::unwind]`; `2.2 MB` if `.unwrap()` pulls in `Debug`) |
| `GoalGuardrails::evaluate` (`guardrails.rs`, `Vec`) | `764 KB` | **PASS `17.24s`** | Conditional `Vec::push` (up to 3 items) creates 464k SAT variables / 1.7M clauses and requires explicit `#[kani::unwind]` |
| `TicketWorkflow` (`workflow.rs`) | `~1.5 MB` | **PASS `37.05s`** | `WorkflowError::ReviewGate(ReviewGateError)` + `Option<BlockerState>` (3 `String`s) pull `Vec`/`String` drop glue into every `Result` |
| Bare `BTreeMap<u8, u8>` (2 inserts, `std::mem::forget`) | `2.8 MB` | **PASS `5.74s`** | Skipping `Drop` avoids `btree::navigate` traversal |
| Bare `BTreeMap<u8, u8>` (2 inserts, normal `Drop`) | `2.8 MB` | **TIMEOUT >30s** | `alloc::collections::btree::navigate` raw-pointer drop traversal explodes in CBMC |
| Bare `BTreeSet<ActionType>` (2 symbolic inserts, `forget`) | `3.9 MB` | **TIMEOUT >30s** | Conditional inserts make internal node-splitting (`Internal::correct_childrens_parent_links`) symbolically reachable |
| `PolicyScope::new` (`.collect::<BTreeSet<_>>()`, 3 actions) | `14 MB` | **TIMEOUT >45s** | `BTreeSet::from_iter` pulls Rust stdlib's `driftsort` (`small_sort_general_with_scratch`) |
| `ReviewGate` (`RepoIdentifier::parse` + `BTreeMap`) | `16 MB` | **TIMEOUT >60s** | `str::split_once('/')` invokes `core::slice::memchr::memchr_aligned::runtime` word-aligned pointer loops |
| `ExecutionLocks` + `OrgRoster` (11 `BTreeMap<String, _>`s) | `35–41 MB` | **TIMEOUT >45s** | 11 separate `BTreeMap` monomorphizations + `str::trim()` Unicode whitespace table lookup |

**Architectural implication:** Kani verifies pure value-type Rust code (enums, bitsets, fixed arrays, full 64-bit integer arithmetic) directly and exhaustively in `<1s`, including automatic memory-safety, panic-freedom, and overflow checks. However, verifying `ExecutionLocks`, `PolicyScope`, and `ReviewGate` *directly* with Kani without a shadow model requires refactoring their core transition logic into collection-agnostic or fixed-capacity pure kernels (e.g., bitmasks/slices/traits) separated from the `BTreeMap<String, _>` storage adapters.

## Real Discrepancies Found While Auditing `crates/dispatch-core`

Auditing `crates/dispatch-core` against the four invariant families uncovered three concrete behavior gaps in the current domain implementation (confirmed directly with reproduction tests, without modifying production code in this spike):

1. **Same-SHA revert (`A -> B -> A`) re-unlocks `ReviewGate` using a stale epoch-0 approval (`crates/dispatch-core/src/review.rs:816-845`):**
   - `reviewer_standings()` checks `r.commit_sha == self.head_sha` without checking that the approval's submission epoch equals the current head generation (`head_history.len() - 1`).
   - Repro: `alice` approves `A` (epoch 0) -> `advance_head(B)` (epoch 1, locked) -> `advance_head(A)` (epoch 2) -> `gate.evaluate()` returns `ReviewGateDecision::Unlocked { head_sha: A, valid_approvals: 1 }` and `gate.can_merge(&A)` returns `Ok(())` with zero fresh reviews.
   - Related deadlock (`crates/dispatch-core/src/review.rs:623-636`): if `bob` submits `RequestChanges(B)` at epoch 1, then head reverts to `A` (epoch 2), and `bob` submits a fresh `Approve(A)` at epoch 2, `record_review()` sees `seen_earlier == true` and omits it from `head_targeted_approvals`, making it impossible for `bob` to clear his objection on `A`.
   - Fix direction: bind every review to a monotonic `head_generation: u64` incremented on every `advance_head` call (even on revert), and require `approval.head_generation == self.head_generation` for `ApprovedOnHead`.
2. **`RuntimeKind::Hermes` does not default to or require a shared `HostId` (`crates/dispatch-core/src/org.rs:287-312`):**
   - `Agent::new(..., RuntimeKind::Hermes)` sets `host_id: None` unless callers remember `.with_host(host_id)`. Two Hermes agents registered without `.with_host(...)` acquire concurrent execution slots in `ExecutionLocks::acquire_slot_verified` with zero shared-host serialization.
3. **`ExecutionLocks::request_cancel` on `UnknownHold` drops cancellation intent (`crates/dispatch-core/src/execution.rs:542-570`):**
   - Calling `request_cancel(&exec_id, scope)` when an execution is already in `UnknownHold` returns `Err(InvalidTransition)` without setting `stop_requested = Some(scope)` — inconsistent with `stop_goal` and `stop_ticket_tree`, which record `stop_requested` on `UnknownHold` runs while keeping them held.

## Negative / Mutation Counterexample Verification

Three realistic invariant-breaking mutations were temporarily introduced, verified with `cargo kani -Z concrete-playback --concrete-playback print`, and reverted cleanly:

1. **Production `crates/dispatch-core/src/domain.rs`:** Allowing `ExecutionOutcome::UnknownHold` in `allows_slot_release()` -> caught in **`0.27s`** by `verify_execution_outcome_predicates_exhaustive` with concrete playback counterexample `idx = 5` (`ExecutionOutcome::UnknownHold`).
2. **Production `crates/dispatch-core/src/guardrails.rs`:** Weakening `stall_timeout_secs >= soft_checkpoint_secs` to `>` in `ExecutionGuardrails::validate()` -> caught in **`0.61s`** by `verify_execution_guardrails_symbolic_i64` with concrete 64-bit counterexample `stall = 8839064868652493186, soft = 8839064868652493186, hard = 8839064868652493191`.
3. **Review gate deduplication (`review_gate.rs`):** Removing per-reviewer deduplication in `count_unique_fresh_approvals()` -> caught in **`2.82s`** by `verify_per_reviewer_quorum_deduplication` with concrete counterexample `head = 255, reviewer = 255`.

## CI Feasibility

- Official GitHub Action: `model-checking/kani-github-action` caches Kani + pinned nightly on `ubuntu-latest` (`~2 GB` cache, ~30–60s cold install).
- Runtime on 4-core runner: **~43s** with `-j 4` for all 17 harnesses (`~6s` if the two `Vec`/`String`-drop-heavy harnesses `verify_goal_guardrails_symbolic_i64_i32` and `verify_ticket_workflow_transitions_and_completion_gates` are optimized or split).
- Viable as a **path-filtered CI job** (triggered on `crates/dispatch-core/**` changes) once/if core state transitions are kept in pure value-type kernels without `BTreeMap`/`String` inside the verified hot path.
