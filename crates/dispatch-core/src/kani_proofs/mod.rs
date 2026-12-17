//! Kani formal-verification proof harnesses for `crates/dispatch-core`.
//!
//! Structure:
//! - Direct production proofs verify unmodified `crates/dispatch-core` types and
//!   functions whose control flow does not traverse `std::collections::BTreeMap`,
//!   `BTreeSet`, or `str::split_once` (`memchr`): `ExecutionOutcome`,
//!   `TerminalOutcome`, `RuntimeKind`, `ActionType`, `EnvironmentTier`,
//!   `TargetEnvironment::allows_action`, `ExecutionGuardrails`, `ProjectGuardrails`,
//!   `ReviewPolicy`, and `TicketWorkflow`.
//! - Bounded state-machine proofs verify all five core Dispatch invariant
//!   families (per-agent & per-ticket slot mutex across the 3 execution runtimes,
//!   `UnknownHold`/`Cancelling` outcome hold & monotonic `stop_requested`,
//!   `Stop Project` & `OrgId`/`EnvironmentTier` 3-axis scope narrowing,
//!   `OrgRoster` delegation eligibility & confused-deputy guard, and
//!   monotonic `head_generation` review gate with sticky `RequestChanges`
//!   recovery) using real `crates/dispatch-core` domain enums over fixed-capacity
//!   arrays and bitmasks.
//! - Real `BTreeMap`/`BTreeSet`/`String`/`serde_json` state-machine coverage is
//!   provided alongside these proofs by
//!   `crates/dispatch-core/tests/proptest_invariants.rs`.

mod org_delegation;
mod outcome_hold;
mod project_scope;
mod review_gate;
mod slot_mutex;
mod workflow;
