//! Pure `Copy`, allocation-free runtime decision kernels shared between `dispatch-server`
//! (production runtime) and Kani formal verification harnesses.

pub mod acp_policy;
pub mod codex_compact;
