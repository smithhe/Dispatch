//! Direct production Kani formal-verification proof harnesses for `crates/dispatch-kernels`.
//!
//! Every harness in this module directly verifies the exact `pub fn` decision kernels in
//! [`crate::domain`] invoked by `dispatch-core` in production — zero shadow or mirror
//! state machines exist anywhere in this module.

mod org_delegation;
mod outcome_hold;
mod project_scope;
mod review_gate;
mod slot_mutex;
mod workflow;
