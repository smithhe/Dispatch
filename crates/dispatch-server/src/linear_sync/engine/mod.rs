//! Bidirectional Linear sync with per-issue locking, echo suppression, and outage recovery.

mod assignments;
mod enrollment;
mod inbound;
mod outbound;
mod retry;
mod runtime;
mod timestamps;
mod types;

pub use enrollment::RehydrationSummary;
pub use types::{
    InboundSyncOutcome, LinearSyncEngine, OutboundSyncOutcome, TicketAssignmentExpectation,
};

pub(crate) use retry::is_retryable_db_error;
pub(crate) use timestamps::{advance_watermark, is_delete_action, record_applied_timestamp};
pub(crate) use types::EngineRuntimeState;

// Preserve crate-visible paths for items currently used only inside the engine.
#[allow(unused_imports)]
pub(crate) use self::{
    retry::is_transient_pg_sqlstate,
    timestamps::{has_authoritative_update_timestamp, is_create_action},
    types::{PendingLocalRepair, TrackedAssignment},
};

#[cfg(test)]
mod tests;
