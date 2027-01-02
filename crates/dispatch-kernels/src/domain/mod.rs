//! Pure `Copy`, allocation-free decision kernels shared between `dispatch-core`
//! (production runtime) and Kani formal verification harnesses.

pub mod execution_locks;
pub mod guardrails;
pub mod org_delegation;
pub mod policy_scope;
pub mod review_gate;
pub mod ticket_workflow;
