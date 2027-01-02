//! Remote [`crate::runtime::HarnessProvider`] forwarding live chat turns, streaming events,
//! bidirectional tool approvals, steer, interrupt, and session compaction over a linked
//! `dispatch-host` tunnel.

mod approvals;
mod errors;
mod harness;
mod provider;
mod turn;

pub use self::provider::{RemoteHostHarnessProvider, RemoteHostProviderConfig};

#[cfg(test)]
mod tests;
