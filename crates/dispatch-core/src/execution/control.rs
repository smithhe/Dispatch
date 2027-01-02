//! Stop controls and reports of affected executions.

use serde::{Deserialize, Serialize};

use crate::domain::StopScope;
use crate::ids::ExecutionId;

use super::error::ExecutionError;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStopControl {
    scope: StopScope,
    reason: String,
}

/// Recorded stop control blocking future dispatches for a project or ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawStopControl")]
pub struct StopControl {
    scope: StopScope,
    reason: String,
}

impl TryFrom<RawStopControl> for StopControl {
    type Error = ExecutionError;

    fn try_from(raw: RawStopControl) -> Result<Self, Self::Error> {
        Self::new(raw.scope, raw.reason)
    }
}

impl StopControl {
    pub fn new(scope: StopScope, reason: impl Into<String>) -> Result<Self, ExecutionError> {
        let reason = reason.into();
        if reason.trim().is_empty() {
            return Err(ExecutionError::EmptyReason {
                field: "stop reason",
            });
        }
        Ok(Self { scope, reason })
    }

    pub const fn scope(&self) -> StopScope {
        self.scope
    }

    pub fn reason(&self) -> &str {
        &self.reason
    }
}

/// Summary of active executions affected by a `Stop Ticket` or `Stop Project` operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StopReport {
    pub scope: StopScope,
    pub transitioned_to_cancelling: Vec<ExecutionId>,
    pub already_cancelling: Vec<ExecutionId>,
    pub held_in_unknown: Vec<ExecutionId>,
}
