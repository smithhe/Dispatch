//! Local harness & per-agent authentication executor running inside `dispatch-host`.
//!
//! Strictly reuses `dispatch-server`'s `ProviderAuthManager`, `ManagedCodexChatProvider`,
//! `CodexChatProvider`, `AntigravityChatProvider`, `AcpChatProvider`, `CursorCloudChatProvider`,
//! and skill discovery with zero duplicated harness code.
//!
//! Security:
//! - Every agent gets its own isolated `0700` home directory under `<data_dir>/agents/<agent_id>/home`.
//! - ZERO CLI OAuth tokens ever leave this machine.

mod approvals;
mod auth;
mod cache;
mod compaction;
mod controls;
mod discovery;
mod errors;
mod lifecycle;
mod paths;
mod providers;
mod rpc;
mod state;
mod turns;

pub use self::state::{CustomHarnessFactory, HostRuntimeExecutor};

#[cfg(test)]
mod tests;
