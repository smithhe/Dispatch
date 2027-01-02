//! Review gate decision outcomes and merge-block reasons.

use serde::{Deserialize, Serialize};

use crate::ids::GitCommitSha;

/// Specific reason why the SHA-bound review gate keeps merge locked.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum ReviewGateBlockReason {
    InsufficientApprovals { current: i32, required: i32 },
    ChangesRequested { reviewers: Vec<String> },
    StaleApprovalsOnly { stale_count: i32 },
}

/// Evaluation outcome of a [`ReviewGate`](crate::review::ReviewGate) for its current head SHA.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ReviewGateDecision {
    Unlocked {
        head_sha: GitCommitSha,
        valid_approvals: i32,
    },
    Locked {
        head_sha: GitCommitSha,
        reasons: Vec<ReviewGateBlockReason>,
    },
}
