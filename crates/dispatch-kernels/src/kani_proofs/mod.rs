//! Direct production Kani formal-verification proof harnesses for `crates/dispatch-kernels`.
//!
//! All decision rules execute directly in the production `pub fn` kernels in [`crate::domain`]
//! and [`crate::runtime`] invoked by `dispatch-core` and `dispatch-server` — zero mirrored
//! decision logic exists in these harnesses (bounded fixed-capacity harness containers hold
//! symbolic state for CBMC where needed).

mod acp_policy;
mod codex_compact;
mod epoch_fence;
mod host_scheduler;
mod org_delegation;
mod outcome_hold;
mod project_scope;
mod review_gate;
mod slot_mutex;
mod workflow;
