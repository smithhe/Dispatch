use serde::{Deserialize, Serialize};

/// First-class agent execution runtimes supported by Dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeKind {
    Codex,
    Hermes,
    CursorCloud,
    Antigravity,
}

impl RuntimeKind {
    pub const ALL: [Self; 4] = [
        Self::Codex,
        Self::Hermes,
        Self::CursorCloud,
        Self::Antigravity,
    ];
}

/// Consolidated pull-request review verdicts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReviewVerdict {
    Approve,
    Comment,
    RequestChanges,
}

/// Scope of an operator stop request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopScope {
    Goal,
    Ticket,
}

/// Honest execution outcome state; unknown outcomes hold for reconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionOutcome {
    Running,
    Completed,
    Cancelled,
    UnknownHold,
}

impl ExecutionOutcome {
    /// Returns true when Dispatch may safely release the agent's active execution slot.
    pub const fn allows_slot_release(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_outcome_never_releases_slot() {
        assert!(!ExecutionOutcome::Running.allows_slot_release());
        assert!(!ExecutionOutcome::UnknownHold.allows_slot_release());
        assert!(ExecutionOutcome::Completed.allows_slot_release());
        assert!(ExecutionOutcome::Cancelled.allows_slot_release());
    }

    #[test]
    fn all_four_runtimes_serialize_cleanly() {
        let json = serde_json::to_string(&RuntimeKind::ALL).expect("serialize runtimes");
        assert_eq!(json, r#"["codex","hermes","cursor_cloud","antigravity"]"#);
    }
}
