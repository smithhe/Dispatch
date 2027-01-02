//! Direct production Kani formal-verification proof harnesses for `crates/dispatch-kernels`.
//!
//! All decision rules execute directly in the production `pub fn` kernels in [`crate::domain`]
//! invoked by `dispatch-core` — zero mirrored decision logic exists in these harnesses
//! (bounded fixed-capacity harness containers hold symbolic state for CBMC where needed).

mod org_delegation;
mod outcome_hold;
mod project_scope;
mod review_gate;
mod slot_mutex;
mod workflow;
