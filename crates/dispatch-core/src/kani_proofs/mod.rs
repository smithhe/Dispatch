//! Kani formal-verification proof harnesses for `crates/dispatch-core`.
//!
//! Structure:
//! - Direct production proofs verify unmodified `crates/dispatch-core` types and
//!   functions whose control flow does not traverse `std::collections::BTreeMap`,
//!   `BTreeSet`, or `str::split_once` (`memchr`): `ExecutionOutcome`,
//!   `TerminalOutcome`, `ActionType`, `ExecutionGuardrails`, `GoalGuardrails`,
//!   `ReviewPolicy`, and `TicketWorkflow`.
//! - Bounded state-machine proofs verify all four core Dispatch invariant
//!   families (shared-host slot mutex, `UnknownHold`/`Cancelling` outcome hold,
//!   `Stop Goal` & 3-axis scope narrowing, and generation-bound review gate)
//!   using real `crates/dispatch-core` domain enums over fixed-capacity arrays
//!   and bitmasks. See `verification/kani/README.md` for exact benchmarks of the
//!   CBMC `BTreeMap`/`BTreeSet`/`memchr` boundary that motivates this split.

mod goal_scope;
mod outcome_hold;
mod review_gate;
mod slot_mutex;
mod workflow;
