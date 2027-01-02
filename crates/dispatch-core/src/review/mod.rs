//! SHA- and generation-bound pull-request review gate state machine and policy types.

mod decision;
mod evaluation;
mod gate;
mod policy;
mod records;
mod transitions;
mod types;

pub use self::decision::{ReviewGateBlockReason, ReviewGateDecision};
pub use self::gate::ReviewGate;
pub use self::policy::ReviewPolicy;
pub use self::records::{RecordedReview, ReviewRecord};
pub use self::types::{PullRequestRef, ReviewGateError};

#[cfg(test)]
mod tests;
