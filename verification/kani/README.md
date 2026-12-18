# Kani Formal Verification for `dispatch-core`

This directory documents and runs the **Kani** (`model-checking/kani`) Rust-native bounded model-checking suite against `crates/dispatch-core`.

All proof harnesses live inside [`crates/dispatch-core/src/kani_proofs/`](../../crates/dispatch-core/src/kani_proofs/) gated behind `#[cfg(kani)]` (with `unexpected_cfgs = { level = "warn", check-cfg = ['cfg(kani)'] }` in the workspace [`Cargo.toml`](../../Cargo.toml)), so normal `cargo fmt`, `cargo clippy -- -D warnings`, `cargo test`, and `cargo doc` require neither Kani nor a nightly toolchain.

## Two-Layer Verification Strategy

1. **Kani (`crates/dispatch-core/src/kani_proofs/`):** Exhaustive symbolic model checking over pure value-type production types (`ExecutionOutcome`, `TerminalOutcome`, `RuntimeKind`, `ActionType`, `EnvironmentTier`, `TargetEnvironment::allows_action`, `ExecutionGuardrails`, `ProjectGuardrails`, `ReviewPolicy`, `TicketWorkflow`) and bounded fixed-capacity state-machine kernels covering all five core invariant families.
2. **`proptest` (`crates/dispatch-core/tests/proptest_invariants.rs`):** Fast (`<2s`), deterministic-seed-reproducible randomized state-machine and property tests exercising the real public `BTreeMap` / `BTreeSet` / `String` / `serde_json` APIs of `ExecutionLocks`, `PolicyScope` / `ProjectScope` / `SubtaskScope`, `OrgRoster`, and `ReviewGate`.

This split avoids CBMC's known state-space explosion on stdlib `BTreeMap`/`BTreeSet` drop traversal, `driftsort`, and word-aligned `memchr`/`str` loops while still giving both exhaustive symbolic proofs and high-volume randomized coverage over the real production storage types.

## Verified Toolchain

- **Kani:** `kani-verifier 0.68.0` (`cargo-kani` / `kani`)
- **Backend / Solvers:** `CBMC 6.11.0`, `CaDiCaL 3.0.0` (default)
- **Workspace stable Rust:** `1.100.1` (`edition = "2024"`, MSRV `1.88`)
- **CI Workflow:** [`.github/workflows/kani.yml`](../../.github/workflows/kani.yml) (path-filtered to `crates/dispatch-core/**`, `verification/kani/**`, `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, and `.github/workflows/kani.yml`)

## Running Locally

```bash
# One-time user-space install
cargo install --locked --version 0.68.0 kani-verifier
cargo kani setup

# Run all Kani harnesses (defaults to -j 2 to bound peak solver RSS)
./verification/kani/check.sh

# Override parallelism if desired
KANI_JOBS=4 ./verification/kani/check.sh

# Run sequentially with full per-check CBMC diagnostics
./verification/kani/check.sh --sequential

# Run a single harness filter
./verification/kani/check.sh --harness verify_execution_guardrails_symbolic_i64
```

## Proof Inventory

Total: **26 `#[kani::proof]` harnesses**, **5,960 CBMC property checks** (all PASS).

| Layer | Module | Harness | Unwind | Checks | Time (`-j 2`) |
| --- | --- | --- | --- | ---: | ---: |
| Direct prod | `outcome_hold` | `verify_execution_outcome_predicates_exhaustive` | none | 22 | `0.10s` |
| Direct prod | `outcome_hold` | `verify_terminal_outcome_conversion_releases_slot` | none | 8 | `0.07s` |
| Direct prod | `slot_mutex` | `verify_runtime_kind_all_variants_exhaustive` | none | 20 | `0.07s` |
| Direct prod | `project_scope` | `verify_action_type_classification_invariants` | none | 23 | `0.11s` |
| Direct prod | `project_scope` | `verify_environment_tier_predicates_exhaustive` | `16` | 35 | `0.16s` |
| Direct prod | `project_scope` | `verify_target_environment_action_tier_matrix` | `4` | 207 | `0.79s` |
| Direct prod | `project_scope` | `verify_execution_guardrails_symbolic_i64` | none | 17 | `0.30s` |
| Direct prod | `project_scope` | `verify_project_guardrails_symbolic_i64_i32` | `5` | 379 | `20.84s` |
| Direct prod | `review_gate` | `verify_review_policy_rejects_non_positive_approvals` | `4` | 143 | `3.60s` |
| Direct prod | `workflow` | `verify_ticket_workflow_restore_without_blocker` | `4` | 756 | `44.20s` |
| Direct prod | `workflow` | `verify_ticket_workflow_transitions_and_completion_gates` | `4` | 441 | `55.38s` |
| Bounded kernel | `slot_mutex` | `verify_three_runtime_slot_ownership_and_optional_host` | `5` | 218 | `2.15s` |
| Bounded kernel | `slot_mutex` | `verify_busy_agent_ticket_and_exec_id_rejected` | `5` | 182 | `0.57s` |
| Bounded kernel | `slot_mutex` | `verify_keyed_release_isolation` | `5` | 228 | `1.18s` |
| Bounded kernel | `outcome_hold` | `verify_cancelling_and_unknown_hold_monotonic_multi_step_trace` | `6` | 96 | `0.79s` |
| Bounded kernel | `outcome_hold` | `verify_unknown_hold_direct_cancel_and_explicit_reconciliation` | none | 90 | `0.35s` |
| Bounded kernel | `project_scope` | `verify_stop_project_blocks_all_child_dispatches` | `5` | 76 | `0.65s` |
| Bounded kernel | `project_scope` | `verify_three_axis_scope_narrowing_org_and_tier_invariants` | `5` | 99 | `2.84s` |
| Bounded kernel | `org_delegation` | `verify_delegation_eligibility_and_non_transfer` | `13` | 140 | `1.79s` |
| Bounded kernel | `org_delegation` | `verify_delegation_confused_deputy_and_privileged_guard` | `13` | 263 | `1.87s` |
| Bounded kernel | `review_gate` | `verify_missing_stale_comment_and_sticky_rc_lock_gate` | `5` | 414 | `8.37s` |
| Bounded kernel | `review_gate` | `verify_per_reviewer_quorum_deduplication` | `5` | 351 | `6.38s` |
| Bounded kernel | `review_gate` | `verify_same_sha_revert_stays_locked` | `5` | 415 | `2.28s` |
| Bounded kernel | `review_gate` | `verify_rc_on_b_revert_to_a_recovers_without_deadlock` | `5` | 429 | `8.32s` |
| Bounded kernel | `review_gate` | `verify_symbolic_sticky_rc_clearing_and_policy_equivalence` | `5` | 517 | `28.78s` |
| Bounded kernel | `review_gate` | `verify_dismissed_review_never_resurrects_superseded_approval` | `5` | 391 | `4.59s` |

## Invariants Verified

1. **Execution Slot Mutex & 3-Runtime Ownership (`slot_mutex.rs`):** `RuntimeKind::ALL` exhaustively covers `Codex`, `CursorCloud`, and `Antigravity`; all three runtimes support optional `HostId` binding without shared-host blocking, enforce `<= 1` active slot per agent and per ticket, reject reused `ExecutionId`s permanently, and isolate keyed `(agent_id, exec_id)` releases.
2. **Honest Outcome Hold & Monotonic Cancellation (`outcome_hold.rs`):** `Cancelling` and `UnknownHold` retain ownership locks and never auto-replay; `stop_requested` is monotonic (`None <= Ticket <= Project`) across `Cancelling -> TransportLost -> UnknownHold -> ReconcileFailed`; direct `request_cancel` on `UnknownHold` preserves `UnknownHold` while recording/upgrading `stop_requested`; only explicit reconciliation releases `UnknownHold`.
3. **Policy Scope Narrowing, `EnvironmentTier` & `OrgId` Binding (`project_scope.rs`):** Action taxonomy (`is_privileged`, `requires_exact_plan_approval`, repo/env disjointness), `EnvironmentTier` action compatibility, `ExecutionGuardrails`/`ProjectGuardrails` full-width `i64`/`i32` bounds, `Stop Project` child blocking, cross-org rejection, tier-spoofing rejection, and transitive 3-axis narrowing.
4. **Delegation Eligibility & Confused-Deputy Guard (`org_delegation.rs`):** Rejects self-delegation, cross-org delegation, inactive agents, empty action sets, upward delegation, unmanaged root-peer and cross-team delegation, credential/permission transfer, and privilege escalation via `ActionType::is_privileged()`.
5. **Generation-Bound Review Gate (`review_gate.rs`):** Positive approval quorum validation, per-reviewer quorum deduplication, same-SHA revert (`A -> B -> A`) locking, sticky `RequestChanges`, and deadlock-free `RequestChanges(B) -> A -> Approve(A)` recovery.
6. **Ticket Workflow State Machine (`workflow.rs`):** Constructor, `restore` (including `Done` immutability), exact 6-edge canonical transition graph, and `complete_non_code` fail-closed guards.
