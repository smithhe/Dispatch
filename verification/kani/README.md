# Kani Formal Verification for `dispatch-kernels`

This directory documents and runs the **Kani** (`model-checking/kani`) Rust-native bounded model-checking suite against [`crates/dispatch-kernels`](../../crates/dispatch-kernels), the zero-dependency, `#![no_std]`-compatible, allocation-free domain and runtime decision kernel crate invoked directly by `crates/dispatch-core` and `crates/dispatch-server` in production.

All proof harnesses live inside [`crates/dispatch-kernels/src/kani_proofs/`](../../crates/dispatch-kernels/src/kani_proofs/) gated behind `#[cfg(kani)]` (with `unexpected_cfgs = { level = "warn", check-cfg = ['cfg(kani)'] }` in the workspace [`Cargo.toml`](../../Cargo.toml)), so normal `cargo fmt`, `cargo clippy -- -D warnings`, `cargo test`, and `cargo doc` require neither Kani nor a nightly toolchain.

## Two-Layer Verification Strategy & Scope

1. **Kani (`crates/dispatch-kernels/src/kani_proofs/`):** Bounded symbolic model checking where **all decision rules execute directly in production `crates/dispatch-kernels/src/{domain,runtime}/`** (`domain::{execution_locks, policy_scope, review_gate, org_delegation, guardrails, ticket_workflow}` and `runtime::{codex_compact, acp_policy}`) — **zero mirrored decision logic**. Where stateful multi-step traces are exercised (e.g., `slot_mutex` and `review_gate`), thin bounded fixed-capacity harness containers hold symbolic state for CBMC while delegating every admission, transition, release, and evaluation decision to production `dispatch-kernels` (and failing closed with `CapacityFull` if a fixed harness table fills); for `codex_compact`, the production `CodexCompactMachine<PRE_ACK_CAP, MAX_TURNS>` itself is a pure `Copy`, fixed-capacity state machine verified directly by CBMC using small proof-only const-generic capacities (`<0, 1>`, `<1, 1>`, `<0, 2>`, `<1, 2>`, `<2, 1>`, `<2, 2>`, `<3, 1>`, `<3, 2>`) over bounded 2-turn symbolic traces (up to 3 symbolic events per trace). Because `dispatch-kernels` has zero external dependencies and performs zero heap allocation (`Copy` values, bitmasks, fixed-capacity arrays, and slices only), CBMC verifies all 53 harnesses directly against production kernels without `BTreeMap`/`HashMap`/`Vec`/`String` drop-glue explosion.
2. **Unit, integration & `proptest` suites (`dispatch-core` & `dispatch-server`):**
   - `crates/dispatch-core/tests/proptest_invariants.rs`: Fast, deterministic-seed-reproducible randomized state-machine and property tests exercising the full `dispatch-core` public APIs (`BTreeMap` / `BTreeSet` / `String` / `serde_json` / `utoipa` adapters wired directly into `dispatch-kernels`) across `ExecutionLocks`, `PolicyScope` / `ProjectScope` / `SubtaskScope`, `OrgRoster`, and `ReviewGate` (including `DismissReview`, independent `BTreeSet::is_subset` / repository-only & environment-only widening checks, and exact `==` `stop_requested` rank invariants after every operation).
   - `crates/dispatch-server/src/runtime/chat_provider.rs` and `crates/dispatch-server/tests/provider_public_contracts_integration.rs`: Unit and end-to-end WebSocket/transport tests covering outer adapter responsibilities outside the `no_std` kernels — including JSON-RPC parsing, `RoomId` validation of `DISPATCH_COMMS_ROOM_ID`, bounded-probe `TurnKey`/`CompactErrorId` outer-map allocation and wrap avoidance, and async grace-window/timeout wiring.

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

Total: **53 `#[kani::proof]` harnesses** (**100% production decision kernels**, **0 mirrored decision logic**; bounded fixed-capacity harness containers hold symbolic state for CBMC where needed), **35,189 CBMC property checks** (all PASS, `102.14s` wall-clock at `-j=4`, including `3.01s` cold compile).

| Layer | Module | Harness | Unwind | Checks | Time (`-j=4`) |
| --- | --- | --- | --- | ---: | ---: |
| Direct prod | `outcome_hold` | `verify_execution_outcome_predicates_exhaustive` | none | 22 | `0.23s` |
| Direct prod | `outcome_hold` | `verify_terminal_outcome_conversion_releases_slot` | none | 8 | `0.17s` |
| Direct prod | `outcome_hold` | `verify_cancelling_and_unknown_hold_monotonic_multi_step_trace` | `5` | 132 | `6.19s` |
| Direct prod | `outcome_hold` | `verify_unknown_hold_direct_cancel_and_explicit_reconciliation` | none | 235 | `0.69s` |
| Direct prod | `outcome_hold` | `verify_persisted_outcome_state_validation_exhaustive` | none | 94 | `0.17s` |
| Direct prod | `slot_mutex` | `verify_runtime_kind_all_variants_exhaustive` | none | 21 | `0.08s` |
| Direct prod | `slot_mutex` | `verify_three_runtime_slot_ownership_and_optional_host` | `5` | 315 | `6.50s` |
| Direct prod | `slot_mutex` | `verify_busy_agent_ticket_and_exec_id_rejected` | `5` | 265 | `0.96s` |
| Direct prod | `slot_mutex` | `verify_keyed_release_isolation` | `5` | 328 | `4.86s` |
| Direct prod | `project_scope` | `verify_action_type_classification_invariants` | none | 67 | `0.60s` |
| Direct prod | `project_scope` | `verify_environment_tier_predicates_exhaustive` | `16` | 35 | `0.37s` |
| Direct prod | `project_scope` | `verify_target_environment_action_tier_matrix` | none | 104 | `0.32s` |
| Direct prod | `project_scope` | `verify_check_unique_env_tiers_conflict_detection` | `5` | 136 | `2.41s` |
| Direct prod | `project_scope` | `verify_execution_guardrails_symbolic_i64` | none | 13 | `1.63s` |
| Direct prod | `project_scope` | `verify_project_guardrails_symbolic_i64_i32` | none | 12 | `0.46s` |
| Direct prod | `project_scope` | `verify_stop_project_blocks_all_child_dispatches` | `4` | 355 | `3.69s` |
| Direct prod | `project_scope` | `verify_three_axis_scope_narrowing_org_and_tier_invariants` | `3` | 319 | `7.41s` |
| Direct prod | `org_delegation` | `verify_delegation_eligibility_and_non_transfer` | `5` | 249 | `4.94s` |
| Direct prod | `org_delegation` | `verify_delegation_confused_deputy_and_privileged_guard` | `5` | 487 | `4.74s` |
| Direct prod | `review_gate` | `verify_review_policy_rejects_non_positive_approvals` | none | 7 | `0.16s` |
| Direct prod | `review_gate` | `verify_missing_stale_comment_and_sticky_rc_lock_gate` | `3` | 282 | `1.11s` |
| Direct prod | `review_gate` | `verify_per_reviewer_quorum_deduplication` | `4` | 219 | `2.40s` |
| Direct prod | `review_gate` | `verify_same_sha_revert_stays_locked` | `4` | 227 | `2.48s` |
| Direct prod | `review_gate` | `verify_rc_on_b_revert_to_a_recovers_without_deadlock` | `3` | 332 | `1.96s` |
| Direct prod | `review_gate` | `verify_symbolic_sticky_rc_clearing_and_policy_equivalence` | `4` | 505 | `16.91s` |
| Direct prod | `review_gate` | `verify_dismissed_review_never_resurrects_superseded_approval` | `4` | 377 | `1.48s` |
| Direct prod | `workflow` | `verify_ticket_workflow_restore_without_blocker` | none | 264 | `3.24s` |
| Direct prod | `workflow` | `verify_ticket_workflow_transitions_and_completion_gates` | none | 273 | `3.00s` |
| Direct prod | `workflow` | `verify_ticket_workflow_transition_from_and_can_block` | none | 283 | `0.87s` |
| Direct prod | `codex_compact` | `verify_codex_compact_pinned_isolation_and_terminal_once` | `3` | 1,899 | `5.26s` |
| Direct prod | `codex_compact` | `verify_codex_compact_pre_ack_pinned_untagged_filtering_and_usage` | `3` | 1,729 | `6.38s` |
| Direct prod | `codex_compact` | `verify_codex_compact_pre_ack_replay_preserves_arrival_order` | `4` | 1,383 | `2.51s` |
| Direct prod | `codex_compact` | `verify_codex_compact_zero_fail_open_pre_ack_to_pinned` | `3` | 1,600 | `9.44s` |
| Direct prod | `codex_compact` | `verify_codex_compact_zero_fail_open_pre_ack_to_unpinned` | `3` | 2,369 | `57.73s` |
| Direct prod | `codex_compact` | `verify_codex_compact_zero_fail_open_post_ack_pinned` | `3` | 1,577 | `4.60s` |
| Direct prod | `codex_compact` | `verify_codex_compact_zero_fail_open_post_ack_unpinned` | `3` | 2,346 | `39.49s` |
| Direct prod | `codex_compact` | `verify_codex_compact_sticky_turn_error` | `2` | 1,390 | `11.03s` |
| Direct prod | `codex_compact` | `verify_codex_compact_stale_completion_reset_never_resolves_ok` | `4` | 1,383 | `6.36s` |
| Direct prod | `codex_compact` | `verify_codex_compact_pending_untagged_err_and_item_started_guard` | `3` | 1,493 | `24.53s` |
| Direct prod | `codex_compact` | `verify_codex_compact_legacy_turn_id_preservation_direct` | `3` | 1,417 | `8.73s` |
| Direct prod | `codex_compact` | `verify_codex_compact_legacy_turn_id_preservation_with_pre_ack_turn` | `4` | 1,603 | `8.76s` |
| Direct prod | `codex_compact` | `verify_codex_compact_active_turn_transport_error_preserved` | `3` | 1,634 | `4.47s` |
| Direct prod | `codex_compact` | `verify_codex_compact_pre_ack_overflow_never_fails_open` | `2` | 1,807 | `11.95s` |
| Direct prod | `codex_compact` | `verify_codex_compact_turn_table_overflow_fails_closed` | `2` | 1,778 | `20.97s` |
| Direct prod | `codex_compact` | `verify_codex_compact_telemetry_eviction_and_referenced_guard` | `2` | 1,496 | `16.73s` |
| Direct prod | `codex_compact` | `verify_codex_compact_liveness_and_telemetry_admission_queries` | `3` | 1,584 | `13.62s` |
| Direct prod | `acp_policy` | `verify_acp_os_sandbox_and_session_mode_exhaustive` | none | 85 | `0.28s` |
| Direct prod | `acp_policy` | `verify_acp_select_permission_option_never_escalates_allow_once` | none | 25 | `0.17s` |
| Direct prod | `acp_policy` | `verify_acp_plan_read_only_never_auto_allows_writes_or_privileged_ops` | none | 83 | `0.72s` |
| Direct prod | `acp_policy` | `verify_acp_no_silent_escalation_to_allow_always_exhaustive` | none | 62 | `0.87s` |
| Direct prod | `acp_policy` | `verify_acp_fail_closed_gates_exhaustive` | none | 166 | `0.83s` |
| Direct prod | `acp_policy` | `verify_acp_privileged_and_unconfined_writes_never_auto_allow` | none | 53 | `0.64s` |
| Direct prod | `acp_policy` | `verify_acp_auto_allow_reason_guards_and_owner_approval_exhaustive` | none | 261 | `5.27s` |

## Invariants Verified

1. **Execution Slot Mutex & 3-Runtime Ownership (`slot_mutex.rs` -> `domain::execution_locks`):** `RuntimeKind::ALL` exhaustively covers `Codex`, `CursorCloud`, and `Antigravity`; `check_acquire_slot` enforces exact fail-closed precedence (`DuplicateExecutionId > ProjectStopped > TicketStopped > AncestorTicketStopped > TicketSlotOccupied > AgentSlotOccupied`) with optional `HostId` concurrency (and bounded harness tables return `CapacityFull` without mutating state when full); `should_release_slot_key` requires both matching `(owner, exec_id)` AND a confirmed terminal outcome across both agent-keyed and ticket-keyed release.
2. **Honest Outcome Hold & Monotonic Cancellation (`outcome_hold.rs` -> `domain::execution_locks`):** `ExecutionOutcome` predicates and `transition_outcome` ensure `Cancelling` and `UnknownHold` retain ownership locks and never auto-replay; `stop_requested` is unconditionally monotonic (`None <= Ticket <= Project`) across `Running -> Cancelling -> UnknownHold -> Terminal`, direct `Running -> UnknownHold`, and symbolic `(Running, any_opt_stop_scope())` cancellation; multi-step traces enforce exact per-transition preconditions, exact `RequestCancel` next outcomes (`UnknownHold` vs `Cancelling`), and equivalence against an independent `spec_upgrade_stop_scope` oracle (also verifying production `upgrade_stop_scope`); direct `RequestCancel` on `UnknownHold` preserves `UnknownHold` while recording/upgrading `stop_requested`; only explicit `ReconcileHold` releases `UnknownHold`; `validate_persisted_outcome_state` is exhaustively verified across all 6 `ExecutionOutcome` variants, all `Option<StopScope>` values, and hold-reason/reconciliation-note blankness precedence.
3. **Policy Scope Narrowing, `EnvironmentTier`, Guardrails & `OrgId` Binding (`project_scope.rs` -> `domain::{policy_scope, guardrails, execution_locks}`):** Action taxonomy (`bit == 1 << idx`, `from_lowest_bit(bit) == Some(action)`, single-source-of-truth `ALL_MASK` and `PRIVILEGED_MASK`, `requires_exact_plan_approval`, repo/env disjointness), `EnvironmentTier::allows_action` + fully symbolic `check_scope_authorization`, `check_unique_env_tiers` pairwise conflict detection, full-width `i64`/`i32` `evaluate_execution_guardrails` and allocation-free bitmask `evaluate_project_guardrails_mask`, `Stop Project` child blocking with symbolic `agent_active` and symbolic `SlotAcquireContext` stop/slot flags via `check_execution_request_eligibility` and `check_acquire_slot`, cross-org rejection, independent element-wise repo & symbolic-key environment subset checks, tier-spoofing rejection, and 4-level transitive 3-axis narrowing via `check_scope_narrowing`.
4. **Delegation Eligibility & Confused-Deputy Guard (`org_delegation.rs` -> `domain::org_delegation`):** `authorize_delegation_kernel` and `is_manager_of_kernel` (universally cross-checked against independent unrolled 3-hop `spec_is_manager_of` and `spec_has_cred` oracles) reject self-delegation, cross-org delegation, inactive agents, empty action sets, upward delegation, unmanaged root-peer and cross-team delegation, credential/permission transfer, and privilege escalation via `ActionType::is_privileged()`.
5. **Generation-Bound Review Gate (`review_gate.rs` -> `domain::review_gate`):** `validate_review_policy`, `advance_head_kernel`, `check_record_review_kernel`, `dismiss_review_flag`, `reviewer_standing_kernel`, and `evaluate_review_gate_kernel` verify positive approval quorum validation, per-reviewer quorum deduplication, same-SHA revert (`A -> B -> A`) locking, sticky `RequestChanges`, deadlock-free `RequestChanges(B) -> A -> Approve(A)` recovery, dismissal non-resurrection, and exact `block_mask` equivalence against a fully independent direct-quantifier oracle (inline SHA & generation checks).
6. **Ticket Workflow State Machine (`workflow.rs` -> `domain::ticket_workflow`):** Pure `Copy` `TicketStageMachine` (`new`, `from_persisted`, `transition_to`, `transition_from`, `can_block`, `block`, `unblock`, `complete_with_gates`) verifies stage/blocker invariants, `Blocked` and `Done` immutability across both `NonCode` and `CodeWithReviewGate` completion inputs, exact 6-edge canonical transition graph, `transition_from` and `can_block` preconditions across all 6 stages, `block`/`unblock` round-trip, and fail-closed completion guards with zero `String`/`Vec` drop glue.
7. **Codex Compaction Correlation State Machine (`codex_compact.rs` -> `runtime::codex_compact`):** Pure `Copy`, fixed-capacity `CodexCompactMachine<PRE_ACK_CAP, MAX_TURNS>` (`AwaitingAck`, `Pinned`, `Unpinned`, `Overflowed`) verified across 17 bounded harnesses (proof-only capacities over `{TurnKey(1), TurnKey(2)}` and up to 3 symbolic events per trace) proves pinned-turn isolation against unrelated turn markers and outcomes, strict arrival-order pre-ack replay with untagged pre-ack filtering when `ack_turn_id = Some(_)` and trailing `TokenUsage` draining, sticky per-turn errors (both direct `Err(t1) -> Ok(t1) -> CompactionItem(t1, true)` and restarted `TurnStarted(t1) -> Ok(t1)`), independent bitmask ghost-state fail-closed assertions (`marker_seen`, `completion_marker_seen`, `stale_completion_cleared`, `untagged_err_pending`, sticky `turn_has_err`, active/legacy error flags) on every emitted `Some(Ok(()))` and `resolve_on_exit` / grace-expiry `Ok`, explicit stale-completion reset (`Item(None, true) -> TurnStarted(t1) -> Ok(t1)` never resolving `Ok`), `item/started(t1)` never clearing pending untagged errors or failing open without a completion marker (nor untagged `item/started` while `t1` is active), fail-closed emission of a post-ack untagged error when an untagged completion marker follows a pre-ack `TurnStarted(t1)`, preservation of pre-ack failed `legacy_turn_id` candidates (with and without preceding `TurnStarted`) across tagged and untagged `ThreadCompacted` and untagged completed `CompactionItem` events, preservation of active-turn and idle untagged errors in `resolve_on_transport_error`, at-most-once terminal result emission, explicit fail-closed disposition on pre-ack queue overflow and all tracked-turn table overflow paths (`TurnOutcome`, tagged `ThreadCompacted`, tagged `CompactionItem`, and active-turn untagged `ThreadCompacted`), safe eviction of unreferenced telemetry-only slots while guarding state-referenced telemetry slots against eviction and refusing telemetry for unreferenced turns when the table is full, and accurate `should_accept_telemetry_for` / `is_key_live` / `is_error_id_live` lockstep-pruning queries (including keys held only by the tracked-turn table).
8. **ACP Autonomy, OS Sandbox & Permission Decision Matrix (`acp_policy.rs` -> `runtime::acp_policy`):** Exhaustive symbolic verification over `resolve_acp_os_sandbox`, `resolve_desired_acp_session_mode`, `select_permission_option`, `is_privileged_or_deploy_action`, `should_auto_approve_tool_in_auto_edit`, and `decide_acp_permission` (using an independent literal privileged/deploy specification over `DeployProduction`, `ModifyInfrastructure`, `MergePullRequest`, and `DeployStaging`) proves `PlanReadOnly` never auto-allows file edits, non-comms mutations, or privileged ops (and never consults or honors the approval bridge), no mode/option/action/facts combination ever silently escalates a required one-shot `allow_once` approval into `allow_always`, lost leases / missing `allow_once` / unresolved or rejected approvals / rejected Cursor correlation / malformed comms bridges fail closed across all 5 autonomy modes (including `FullAccess`), every `AcpAutoAllowReason` variant enforces every required mode/sandbox/MCP/confinement/read-only-inspection/privileged-action/bridge-integrity/lease/`allow_once` guard, valid single-action human owner approvals with an active lease and `allow_once` are honored under non-`PlanReadOnly` modes, privileged/deploy actions and unconfined out-of-workspace writes never auto-allow under `ApprovalRequired`, `AutoEdit`, or `AutoApprove`, and `AutoApprove` requires an active `WorkspaceWrite` OS sandbox for workspace auto-approvals.
