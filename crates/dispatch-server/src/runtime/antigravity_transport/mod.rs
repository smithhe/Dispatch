//! Process transport abstraction and implementations for the Antigravity `agy` and `agy acp` runtime adapter.

mod launch;
mod lifecycle;
mod managed;
mod mock;
mod persistence;
mod process;
mod protocol;
mod stdio;
mod transport;
mod types;

pub use mock::{MockAcpProcessTransport, MockProcessBehavior};
pub(crate) use process::classify_kill_output;
#[cfg(all(test, unix))]
#[allow(
    unused_imports,
    reason = "Preserve the crate-visible test gate path while tests import it directly from stdio"
)]
pub(crate) use stdio::PostHandshakeStdoutGate;
pub use transport::StdAcpProcessTransport;
pub use types::{
    AcpPermissionPolicy, AcpProcessTransport, ForceKillResult, GracefulCancelResult,
    ProcessLaunchSpec, ProcessProbeState, ProcessSpawnReceipt,
};

#[cfg(test)]
mod tests;
