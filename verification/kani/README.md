# Kani Formal Verification for `dispatch-kernels`

This directory documents and runs the **Kani** (`model-checking/kani`) Rust-native bounded model-checking suite against [`crates/dispatch-kernels`](../../crates/dispatch-kernels), the zero-dependency, `#![no_std]`-compatible, allocation-free domain and runtime decision kernel crate invoked directly by `crates/dispatch-core` and `crates/dispatch-server` in production.

All proof harnesses live inside [`crates/dispatch-kernels/src/kani_proofs/`](../../crates/dispatch-kernels/src/kani_proofs/) gated behind `#[cfg(kani)]` (with `unexpected_cfgs = { level = "warn", check-cfg = ['cfg(kani)'] }` in the workspace [`Cargo.toml`](../../Cargo.toml)), so normal `cargo fmt`, `cargo clippy -- -D warnings`, `cargo test`, and `cargo doc` require neither Kani nor a nightly toolchain.

## Two-Layer Verification Strategy

1. **Kani (`crates/dispatch-kernels/src/kani_proofs/`):** Exhaustive symbolic model checking where **all decision rules execute directly in production `crates/dispatch-kernels/src/{domain,runtime}/`** (`domain::{execution_locks, policy_scope, review_gate, org_delegation, guardrails, ticket_workflow}` and `runtime::{codex_compact, acp_policy}`) — **zero mirrored decision logic**. Where stateful multi-step traces are exercised (e.g., `slot_mutex` and `review_gate`), thin bounded fixed-capacity harness containers hold symbolic state for CBMC while delegating every admission, transition, release, and evaluation decision to production `dispatch-kernels` (and failing closed with `CapacityFull` if a fixed harness table fills); for `codex_compact`, the production `CodexCompactMachine` itself is a pure `Copy`, fixed-capacity state machine verified directly by CBMC. Because `dispatch-kernels` has zero external dependencies and performs zero heap allocation (`Copy` values, bitmasks, fixed-capacity arrays, and slices only), CBMC verifies all 44 harnesses directly against production kernels without `BTreeMap`/`HashMap`/`Vec`/`String` drop-glue explosion.
2. **`proptest` (`crates/dispatch-core/tests/proptest_invariants.rs`):** Fast, deterministic-seed-reproducible randomized state-machine and property tests exercising the full `dispatch-core` public APIs (`BTreeMap` / `BTreeSet` / `String` / `serde_json` / `utoipa` adapters wired directly into `dispatch-kernels`) across `ExecutionLocks`, `PolicyScope` / `ProjectScope` / `SubtaskScope`, `OrgRoster`, and `ReviewGate` (including `DismissReview`, independent `BTreeSet::is_subset` / repository-only & environment-only widening checks, and exact `==` `stop_requested` rank invariants after every operation).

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

Total: **44 `#[kani::proof]` harnesses** (**100% production decision kernels**, **0 mirrored decision logic**; bounded fixed-capacity harness containers hold symbolic state for CBMC where needed), **20,029 CBMC property checks** (all PASS, `123.80s` uncontended wall-clock at `-j=4`, including `3.32s` cold compile).

| Layer | Module | Harness | Unwind | Checks | Time (`-j=4`) |
| --- | --- | --- | --- | ---: | ---: |
| Direct prod | `outcome_hold` | `verify_execution_outcome_predicates_exhaustive` | none | 22 | `0.13s` |
| Direct prod | `outcome_hold` | `verify_terminal_outcome_conversion_releases_slot` | none | 8 | `0.11s` |
| Direct prod | `outcome_hold` | `verify_cancelling_and_unknown_hold_monotonic_multi_step_trace` | `5` | 128 | `5.07s` |
| Direct prod | `outcome_hold` | `verify_unknown_hold_direct_cancel_and_explicit_reconciliation` | none | 235 | `0.61s` |
| Direct prod | `outcome_hold` | `verify_persisted_outcome_state_validation_exhaustive` | none | 94 | `0.18s` |
| Direct prod | `slot_mutex` | `verify_runtime_kind_all_variants_exhaustive` | none | 21 | `0.08s` |
| Direct prod | `slot_mutex` | `verify_three_runtime_slot_ownership_and_optional_host` | `5` | 315 | `7.64s` |
| Direct prod | `slot_mutex` | `verify_busy_agent_ticket_and_exec_id_rejected` | `5` | 265 | `1.02s` |
| Direct prod | `slot_mutex` | `verify_keyed_release_isolation` | `5` | 328 | `4.75s` |
| Direct prod | `project_scope` | `verify_action_type_classification_invariants` | none | 67 | `0.39s` |
| Direct prod | `project_scope` | `verify_environment_tier_predicates_exhaustive` | `16` | 35 | `0.17s` |
| Direct prod | `project_scope` | `verify_target_environment_action_tier_matrix` | none | 104 | `0.24s` |
| Direct prod | `project_scope` | `verify_check_unique_env_tiers_conflict_detection` | `5` | 136 | `1.26s` |
| Direct prod | `project_scope` | `verify_execution_guardrails_symbolic_i64` | none | 13 | `0.90s` |
| Direct prod | `project_scope` | `verify_project_guardrails_symbolic_i64_i32` | none | 12 | `0.23s` |
| Direct prod | `project_scope` | `verify_stop_project_blocks_all_child_dispatches` | `4` | 355 | `2.69s` |
| Direct prod | `project_scope` | `verify_three_axis_scope_narrowing_org_and_tier_invariants` | `3` | 319 | `4.78s` |
| Direct prod | `org_delegation` | `verify_delegation_eligibility_and_non_transfer` | `5` | 249 | `5.64s` |
| Direct prod | `org_delegation` | `verify_delegation_confused_deputy_and_privileged_guard` | `5` | 487 | `5.91s` |
| Direct prod | `review_gate` | `verify_review_policy_rejects_non_positive_approvals` | none | 7 | `0.17s` |
| Direct prod | `review_gate` | `verify_missing_stale_comment_and_sticky_rc_lock_gate` | `3` | 282 | `1.17s` |
| Direct prod | `review_gate` | `verify_per_reviewer_quorum_deduplication` | `4` | 219 | `1.25s` |
| Direct prod | `review_gate` | `verify_same_sha_revert_stays_locked` | `4` | 227 | `1.25s` |
| Direct prod | `review_gate` | `verify_rc_on_b_revert_to_a_recovers_without_deadlock` | `3` | 332 | `1.16s` |
| Direct prod | `review_gate` | `verify_symbolic_sticky_rc_clearing_and_policy_equivalence` | `4` | 505 | `10.88s` |
| Direct prod | `review_gate` | `verify_dismissed_review_never_resurrects_superseded_approval` | `4` | 377 | `1.31s` |
| Direct prod | `workflow` | `verify_ticket_workflow_restore_without_blocker` | none | 264 | `4.09s` |
| Direct prod | `workflow` | `verify_ticket_workflow_transitions_and_completion_gates` | none | 273 | `3.72s` |
| Direct prod | `workflow` | `verify_ticket_workflow_transition_from_and_can_block` | none | 283 | `1.17s` |
| Direct prod | `codex_compact` | `verify_codex_compact_pinned_isolation_and_terminal_once` | `4` | 1,709 | `5.08s` |
| Direct prod | `codex_compact` | `verify_codex_compact_pre_ack_pinned_untagged_filtering_and_usage` | `4` | 1,652 | `6.05s` |
| Direct prod | `codex_compact` | `verify_codex_compact_pre_ack_replay_preserves_arrival_order` | `5` | 1,306 | `3.00s` |
| Direct prod | `codex_compact` | `verify_codex_compact_zero_fail_open_pre_ack_to_post_ack` | `4` | 1,504 | `39.70s` |
| Direct prod | `codex_compact` | `verify_codex_compact_zero_fail_open_post_ack_multi_step` | `4` | 1,495 | `34.08s` |
| Direct prod | `codex_compact` | `verify_codex_compact_sticky_turn_error_and_pending_untagged_err` | `4` | 1,414 | `14.76s` |
| Direct prod | `codex_compact` | `verify_codex_compact_pre_ack_overflow_never_fails_open` | `4` | 1,655 | `25.13s` |
| Direct prod | `codex_compact` | `verify_codex_compact_turn_table_overflow_fails_closed` | `4` | 1,633 | `18.92s` |
| Direct prod | `codex_compact` | `verify_codex_compact_telemetry_eviction_preserves_compaction` | `4` | 1,225 | `14.95s` |
| Direct prod | `acp_policy` | `verify_acp_os_sandbox_and_session_mode_exhaustive` | none | 85 | `0.26s` |
| Direct prod | `acp_policy` | `verify_acp_select_permission_option_never_escalates_allow_once` | none | 25 | `0.31s` |
| Direct prod | `acp_policy` | `verify_acp_plan_read_only_never_auto_allows_writes_or_privileged_ops` | none | 83 | `0.70s` |
| Direct prod | `acp_policy` | `verify_acp_no_silent_escalation_to_allow_always_exhaustive` | none | 62 | `0.85s` |
| Direct prod | `acp_policy` | `verify_acp_fail_closed_gates_exhaustive` | none | 166 | `1.05s` |
| Direct prod | `acp_policy` | `verify_acp_privileged_and_unconfined_writes_never_auto_allow` | none | 53 | `0.64s` |

## Invariants Verified

1. **Execution Slot Mutex & 3-Runtime Ownership (`slot_mutex.rs` -> `domain::execution_locks`):** `RuntimeKind::ALL` exhaustively covers `Codex`, `CursorCloud`, and `Antigravity`; `check_acquire_slot` enforces exact fail-closed precedence (`DuplicateExecutionId > ProjectStopped > TicketStopped > AncestorTicketStopped > TicketSlotOccupied > AgentSlotOccupied`) with optional `HostId` concurrency (and bounded harness tables return `CapacityFull` without mutating state when full); `should_release_slot_key` requires both matching `(owner, exec_id)` AND a confirmed terminal outcome across both agent-keyed and ticket-keyed release.
2. **Honest Outcome Hold & Monotonic Cancellation (`outcome_hold.rs` -> `domain::execution_locks`):** `ExecutionOutcome` predicates and `transition_outcome` ensure `Cancelling` and `UnknownHold` retain ownership locks and never auto-replay; `stop_requested` is unconditionally monotonic (`None <= Ticket <= Project`) across `Running -> Cancelling -> UnknownHold -> Terminal`, direct `Running -> UnknownHold`, and symbolic `(Running, any_opt_stop_scope())` cancellation; multi-step traces enforce exact per-transition preconditions, exact `RequestCancel` next outcomes (`UnknownHold` vs `Cancelling`), and `upgrade_stop_scope` equivalence; direct `RequestCancel` on `UnknownHold` preserves `UnknownHold` while recording/upgrading `stop_requested`; only explicit `ReconcileHold` releases `UnknownHold`; `validate_persisted_outcome_state` is exhaustively verified across all 6 `ExecutionOutcome` variants, all `Option<StopScope>` values, and hold-reason/reconciliation-note blankness precedence.
3. **Policy Scope Narrowing, `EnvironmentTier`, Guardrails & `OrgId` Binding (`project_scope.rs` -> `domain::{policy_scope, guardrails, execution_locks}`):** Action taxonomy (`bit == 1 << idx`, `from_lowest_bit(bit) == Some(action)`, single-source-of-truth `ALL_MASK` and `PRIVILEGED_MASK`, `requires_exact_plan_approval`, repo/env disjointness), `EnvironmentTier::allows_action` + fully symbolic `check_scope_authorization`, `check_unique_env_tiers` pairwise conflict detection, full-width `i64`/`i32` `evaluate_execution_guardrails` and allocation-free bitmask `evaluate_project_guardrails_mask`, `Stop Project` child blocking with symbolic `agent_active` and symbolic `SlotAcquireContext` stop/slot flags via `check_execution_request_eligibility` and `check_acquire_slot`, cross-org rejection, independent element-wise repo & symbolic-key environment subset checks, tier-spoofing rejection, and 4-level transitive 3-axis narrowing via `check_scope_narrowing`.
4. **Delegation Eligibility & Confused-Deputy Guard (`org_delegation.rs` -> `domain::org_delegation`):** `authorize_delegation_kernel` and `is_manager_of_kernel` (universally cross-checked against independent unrolled 3-hop `spec_is_manager_of` and `spec_has_cred` oracles) reject self-delegation, cross-org delegation, inactive agents, empty action sets, upward delegation, unmanaged root-peer and cross-team delegation, credential/permission transfer, and privilege escalation via `ActionType::is_privileged()`.
5. **Generation-Bound Review Gate (`review_gate.rs` -> `domain::review_gate`):** `validate_review_policy`, `advance_head_kernel`, `check_record_review_kernel`, `dismiss_review_flag`, `reviewer_standing_kernel`, and `evaluate_review_gate_kernel` verify positive approval quorum validation, per-reviewer quorum deduplication, same-SHA revert (`A -> B -> A`) locking, sticky `RequestChanges`, deadlock-free `RequestChanges(B) -> A -> Approve(A)` recovery, dismissal non-resurrection, and exact `block_mask` equivalence against a fully independent direct-quantifier oracle (inline SHA & generation checks).
6. **Ticket Workflow State Machine (`workflow.rs` -> `domain::ticket_workflow`):** Pure `Copy` `TicketStageMachine` (`new`, `from_persisted`, `transition_to`, `transition_from`, `can_block`, `block`, `unblock`, `complete_with_gates`) verifies stage/blocker invariants, `Blocked` and `Done` immutability across both `NonCode` and `CodeWithReviewGate` completion inputs, exact 6-edge canonical transition graph, `transition_from` and `can_block` preconditions across all 6 stages, `block`/`unblock` round-trip, and fail-closed completion guards with zero `String`/`Vec` drop glue.
7. **Codex Compaction Correlation State Machine (`codex_compact.rs` -> `runtime::codex_compact`):** Pure `Copy`, fixed-capacity `CodexCompactMachine` (`AwaitingAck`, `Pinned`, `Unpinned`, `Overflowed`) verifies pinned-turn isolation against unrelated turn markers and outcomes, strict arrival-order pre-ack replay with untagged pre-ack filtering when `ack_turn_id = Some(_)` and trailing `TokenUsage` draining, sticky per-turn errors, zero fail-open resolution across active/idle/legacy/untagged failure candidates, at-most-once terminal result emission, explicit fail-closed disposition on pre-ack lifecycle queue overflow and tracked-turn lifecycle table overflow (never silently dropping terminal events or resolving `Ok`), and safe eviction of unreferenced telemetry-only entries.
8. **ACP Autonomy, OS Sandbox & Permission Decision Matrix (`acp_policy.rs` -> `runtime::acp_policy`):** Exhaustive symbolic verification over `resolve_acp_os_sandbox`, `resolve_desired_acp_session_mode`, `select_permission_option`, `should_auto_approve_tool_in_auto_edit`, and `decide_acp_permission` proves `PlanReadOnly` never auto-allows file edits, non-comms mutations, or privileged ops (and never consults or honors the approval bridge), no mode/option/action/facts combination ever silently escalates a required one-shot `allow_once` approval into `allow_always`, lost leases / missing `allow_once` / unresolved or rejected approvals / rejected Cursor correlation / malformed comms bridges fail closed across all 5 autonomy modes (including `FullAccess`), privileged/deploy actions and unconfined out-of-workspace writes never auto-allow under `ApprovalRequired`, `AutoEdit`, or `AutoApprove`, and `AutoApprove` requires an active `WorkspaceWrite` OS sandbox for workspace auto-approvals.
