//! Pure `Copy`, allocation-free runtime decision kernels shared by the host, server,
//! and Kani formal verification harnesses.

pub mod acp_policy;
pub mod codex_compact;
pub mod epoch_fence;
pub mod host_scheduler;
