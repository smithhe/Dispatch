//! Execution ownership, lifecycle transitions, and project and ticket stop controls.

mod acquisition;
mod control;
mod error;
mod hierarchy;
mod lifecycle;
mod locks;
mod persistence;
mod record;
mod stops;

pub use self::acquisition::ExecutionRequest;
pub use self::control::{StopControl, StopReport};
pub use self::error::ExecutionError;
pub use self::locks::ExecutionLocks;
pub use self::persistence::{
    PersistedAgentBinding, PersistedExecutionState, PersistedTicketBinding,
};
pub use self::record::ExecutionRecord;

#[cfg(test)]
mod tests;
