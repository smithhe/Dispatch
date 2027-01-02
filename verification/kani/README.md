# Kani Formal Verification for `dispatch-kernels`

This directory documents and runs the **Kani** (`model-checking/kani`) Rust-native bounded model-checking suite against [`crates/dispatch-kernels`](../../crates/dispatch-kernels), the zero-dependency, `#![no_std]`-compatible, allocation-free domain decision kernel crate invoked directly by `crates/dispatch-core` in production.

All proof harnesses live inside [`crates/dispatch-kernels/src/kani_proofs/`](../../crates/dispatch-kernels/src/kani_proofs/) gated behind `#[cfg(kani)]` (with `unexpected_cfgs = { level = "warn", check-cfg = ['cfg(kani)'] }` in the workspace [`Cargo.toml`](../../Cargo.toml)), so normal `cargo fmt`, `cargo clippy -- -D warnings`, `cargo test`, and `cargo doc` require neither Kani nor a nightly toolchain.

## Two-Layer Verification Strategy

1. **Kani (`crates/dispatch-kernels/src/kani_proofs/`):** Exhaustive symbolic model checking directly over the exact production `pub fn` decision kernels in `crates/dispatch-kernels/src/domain/` (`execution_locks`, `policy_scope`, `review_gate`, `org_delegation`, `guardrails`, and `ticket_workflow`) called by `crates/dispatch-core` in production — **zero shadow or mirror state machines**. Because `dispatch-kernels` has zero external dependencies and performs zero heap allocation (`Copy` values, bitmasks, and slices only), CBMC verifies all 26 harnesses directly against production logic without `BTreeMap`/`Vec`/`String` drop-glue explosion.
2. **`proptest` (`crates/dispatch-core/tests/proptest_invariants.rs`):** Fast (`<2s`), deterministic-seed-reproducible randomized state-machine and property tests exercising the full `dispatch-core` public APIs (`BTreeMap` / `BTreeSet` / `String` / `serde_json` / `utoipa` adapters wired directly into `dispatch-kernels`) across `ExecutionLocks`, `PolicyScope` / `ProjectScope` / `SubtaskScope`, `OrgRoster`, and `ReviewGate` (including `DismissReview` and exact monotonic `stop_requested` rank checks).

## Verified Toolchain

- **Kani:** `kani-verifier 0.68.0` (`cargo-kani` / `kani`)
- **Backend / Solvers:** `CBMC 6.11.0`, `CaDiCaL 3.0.0` (default)
- **Workspace stable Rust:** `1.100.1` (`edition = "2024"`, MSRV `1.88`)
- **CI Workflow:** [`.github/workflows/kani.yml`](../../.github/workflows/kani.yml) (path-filtered to `crates/dispatch-kernels/**`, `crates/dispatch-core/**`, `verification/kani/**`, `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, and `.github/workflows/kani.yml`)

## Running Locally

```bash
# One-time user-space install
cargo install --locked --version 0.68.0 kani-verifier
cargo kani setup

# Run all Kani harnesses (defaults to -j 2 to bound peak solver RSS)
./verification/kani/check.sh

# Override parallelism if desired (supports -j 4, -j=4, -j4, --jobs 4, --jobs=4, or KANI_JOBS=4)
./verification/kani/check.sh -j=4

# Run sequentially with full per-check CBMC diagnostics
./verification/kani/check.sh --sequential

# Run a single harness filter
./verification/kani/check.sh --harness verify_execution_guardrails_symbolic_i64
```

## Proof Inventory

Total: **26 `#[kani::proof]` harnesses** (**100% Direct prod**, **0 shadow models**), **4,918 CBMC property checks** (all PASS, `43.8s` wall-clock at `-j 4`).

| Layer | Module | Harness | Unwind | Checks | Time (`-j 4`) |
| --- | --- | --- | --- | ---: | ---: |
| Direct prod | `outcome_hold` | `verify_execution_outcome_predicates_exhaustive` | none | 22 | `0.55s` |
| Direct prod | `outcome_hold` | `verify_terminal_outcome_conversion_releases_slot` | none | 8 | `0.42s` |
| Direct prod | `outcome_hold` | `verify_cancelling_and_unknown_hold_monotonic_multi_step_trace` | `5` | 102 | `10.38s` |
| Direct prod | `outcome_hold` | `verify_unknown_hold_direct_cancel_and_explicit_reconciliation` | none | 313 | `1.53s` |
| Direct prod | `slot_mutex` | `verify_runtime_kind_all_variants_exhaustive` | none | 21 | `0.10s` |
| Direct prod | `slot_mutex` | `verify_three_runtime_slot_ownership_and_optional_host` | `5` | 243 | `6.63s` |
| Direct prod | `slot_mutex` | `verify_busy_agent_ticket_and_exec_id_rejected` | `5` | 193 | `3.41s` |
| Direct prod | `slot_mutex` | `verify_keyed_release_isolation` | `5` | 250 | `5.04s` |
| Direct prod | `project_scope` | `verify_action_type_classification_invariants` | none | 39 | `0.77s` |
| Direct prod | `project_scope` | `verify_environment_tier_predicates_exhaustive` | `16` | 35 | `1.11s` |
| Direct prod | `project_scope` | `verify_target_environment_action_tier_matrix` | none | 111 | `0.71s` |
| Direct prod | `project_scope` | `verify_execution_guardrails_symbolic_i64` | none | 13 | `1.93s` |
| Direct prod | `project_scope` | `verify_project_guardrails_symbolic_i64_i32` | none | 12 | `1.10s` |
| Direct prod | `project_scope` | `verify_stop_project_blocks_all_child_dispatches` | `4` | 352 | `6.27s` |
| Direct prod | `project_scope` | `verify_three_axis_scope_narrowing_org_and_tier_invariants` | `3` | 115 | `6.97s` |
| Direct prod | `org_delegation` | `verify_delegation_eligibility_and_non_transfer` | `5` | 204 | `6.39s` |
| Direct prod | `org_delegation` | `verify_delegation_confused_deputy_and_privileged_guard` | `5` | 439 | `8.92s` |
| Direct prod | `review_gate` | `verify_review_policy_rejects_non_positive_approvals` | none | 7 | `0.17s` |
| Direct prod | `review_gate` | `verify_missing_stale_comment_and_sticky_rc_lock_gate` | `3` | 282 | `2.72s` |
| Direct prod | `review_gate` | `verify_per_reviewer_quorum_deduplication` | `4` | 219 | `2.89s` |
| Direct prod | `review_gate` | `verify_same_sha_revert_stays_locked` | `4` | 227 | `5.57s` |
| Direct prod | `review_gate` | `verify_rc_on_b_revert_to_a_recovers_without_deadlock` | `3` | 332 | `2.49s` |
| Direct prod | `review_gate` | `verify_symbolic_sticky_rc_clearing_and_policy_equivalence` | `4` | 489 | `25.04s` |
| Direct prod | `review_gate` | `verify_dismissed_review_never_resurrects_superseded_approval` | `4` | 377 | `1.94s` |
| Direct prod | `workflow` | `verify_ticket_workflow_restore_without_blocker` | none | 243 | `5.21s` |
| Direct prod | `workflow` | `verify_ticket_workflow_transitions_and_completion_gates` | none | 270 | `5.85s` |

## Invariants Verified

1. **Execution Slot Mutex & 3-Runtime Ownership (`slot_mutex.rs` -> `domain::execution_locks`):** `RuntimeKind::ALL` exhaustively covers `Codex`, `CursorCloud`, and `Antigravity`; `check_acquire_slot` enforces exact fail-closed precedence (`DuplicateExecutionId > ProjectStopped > TicketStopped > AncestorTicketStopped > TicketSlotOccupied > AgentSlotOccupied`) with optional `HostId` concurrency; `should_release_slot_key` requires both matching `(owner, exec_id)` AND a confirmed terminal outcome.
2. **Honest Outcome Hold & Monotonic Cancellation (`outcome_hold.rs` -> `domain::execution_locks`):** `ExecutionOutcome` predicates and `transition_outcome` ensure `Cancelling` and `UnknownHold` retain ownership locks and never auto-replay; `stop_requested` is monotonic (`None <= Ticket <= Project`) across `Running -> Cancelling -> UnknownHold -> Terminal` and direct `Running -> UnknownHold`; direct `RequestCancel` on `UnknownHold` preserves `UnknownHold` while recording/upgrading `stop_requested`; only explicit `ReconcileHold` releases `UnknownHold`; `validate_persisted_outcome_state` enforces hold/reconciliation metadata invariants.
3. **Policy Scope Narrowing, `EnvironmentTier`, Guardrails & `OrgId` Binding (`project_scope.rs` -> `domain::{policy_scope, guardrails, execution_locks}`):** Action taxonomy (`bit`, `is_privileged`, `requires_exact_plan_approval`, repo/env disjointness), `EnvironmentTier::allows_action` + `check_scope_authorization`, full-width `i64`/`i32` `evaluate_execution_guardrails` and allocation-free bitmask `evaluate_project_guardrails_mask`, `Stop Project` child blocking via `check_acquire_slot`, cross-org rejection, tier-spoofing rejection, and 4-level transitive 3-axis narrowing via `check_scope_narrowing`.
4. **Delegation Eligibility & Confused-Deputy Guard (`org_delegation.rs` -> `domain::org_delegation`):** `authorize_delegation_kernel` and `is_manager_of_kernel` reject self-delegation, cross-org delegation, inactive agents, empty action sets, upward delegation, unmanaged root-peer and cross-team delegation, credential/permission transfer, and privilege escalation via `ActionType::is_privileged()`.
5. **Generation-Bound Review Gate (`review_gate.rs` -> `domain::review_gate`):** `validate_review_policy`, `advance_head_kernel`, `check_record_review_kernel`, `dismiss_review_flag`, `reviewer_standing_kernel`, and `evaluate_review_gate_kernel` verify positive approval quorum validation, per-reviewer quorum deduplication, same-SHA revert (`A -> B -> A`) locking, sticky `RequestChanges`, deadlock-free `RequestChanges(B) -> A -> Approve(A)` recovery, dismissal non-resurrection, and exact `block_mask` equivalence against a direct-quantifier oracle.
6. **Ticket Workflow State Machine (`workflow.rs` -> `domain::ticket_workflow`):** Pure `Copy` `TicketStageMachine` (`new`, `from_persisted`, `transition_to`, `block`, `unblock`, `complete_with_gates`) verifies stage/blocker invariants, `Done` immutability, exact 6-edge canonical transition graph, `block`/`unblock` round-trip, and both `NonCode` and `CodeWithReviewGate` fail-closed completion guards with zero `String`/`Vec` drop glue.
