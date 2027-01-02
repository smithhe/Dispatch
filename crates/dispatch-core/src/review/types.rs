//! Pull-request reference, identity normalization, and review-gate error types.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::domain::ReviewVerdict;
use crate::ids::{GitCommitSha, ReviewId};
use crate::policy::RepoIdentifier;

use super::decision::ReviewGateBlockReason;

/// Errors returned by the SHA-bound pull-request review gate.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ReviewGateError {
    #[error("pull request number must be positive")]
    InvalidPullRequestNumber,
    #[error("required approvals must be at least 1")]
    InvalidRequiredApprovals,
    #[error("review submitted_seq must be positive")]
    InvalidSubmissionSequence,
    #[error("{field} must not be empty")]
    EmptyIdentity { field: &'static str },
    #[error(
        "{field} must contain only printable ASCII characters without control chars or whitespace"
    )]
    InvalidIdentity { field: &'static str },
    #[error("duplicate review ID: {0}")]
    DuplicateReviewId(ReviewId),
    #[error("review ID not found: {0}")]
    ReviewNotFound(ReviewId),
    #[error("duplicate submission sequence {submitted_seq} for reviewer {reviewer}")]
    DuplicateSubmissionSequence {
        reviewer: String,
        submitted_seq: i64,
    },
    #[error("review {review_id} belongs to PR {actual:?}, expected {expected:?}")]
    PullRequestMismatch {
        review_id: ReviewId,
        expected: PullRequestRef,
        actual: PullRequestRef,
    },
    #[error("PR author {author} cannot submit a decisive {verdict:?} review on their own PR")]
    AuthorCannotReviewOwnPr {
        author: String,
        verdict: ReviewVerdict,
    },
    #[error("review gate head_generation is invalid or out of range")]
    InvalidHeadGeneration,
    #[error("review gate head_generation overflowed i64::MAX")]
    HeadGenerationOverflow,
    #[error(
        "review targets future head_generation {review_generation} (current head_generation is {current_generation})"
    )]
    FutureHeadGeneration {
        review_generation: i64,
        current_generation: i64,
    },
    #[error(
        "review gate head_history must be non-empty, end with head_sha, match head_generation + 1, and contain no adjacent duplicates"
    )]
    InvalidHeadHistory,
    #[error("PR head SHA mismatch: expected {expected}, current head is {current}")]
    HeadShaMismatch {
        expected: GitCommitSha,
        current: GitCommitSha,
    },
    #[error("merge blocked on head SHA {head_sha}: {reasons:?}")]
    MergeBlocked {
        head_sha: GitCommitSha,
        reasons: Vec<ReviewGateBlockReason>,
    },
}

pub(super) fn normalize_identity(
    field: &'static str,
    raw: &str,
) -> Result<String, ReviewGateError> {
    if raw.bytes().any(|b| b.is_ascii_control() || !b.is_ascii()) {
        return Err(ReviewGateError::InvalidIdentity { field });
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ReviewGateError::EmptyIdentity { field });
    }
    if !trimmed.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(ReviewGateError::InvalidIdentity { field });
    }
    Ok(trimmed.to_ascii_lowercase())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPullRequestRef {
    repository: RepoIdentifier,
    number: i64,
}

/// Identifies a pull request within a repository.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "RawPullRequestRef")]
pub struct PullRequestRef {
    repository: RepoIdentifier,
    number: i64,
}

impl TryFrom<RawPullRequestRef> for PullRequestRef {
    type Error = ReviewGateError;

    fn try_from(raw: RawPullRequestRef) -> Result<Self, Self::Error> {
        Self::new(raw.repository, raw.number)
    }
}

impl PullRequestRef {
    pub fn new(repository: RepoIdentifier, number: i64) -> Result<Self, ReviewGateError> {
        if number <= 0 {
            return Err(ReviewGateError::InvalidPullRequestNumber);
        }
        Ok(Self { repository, number })
    }

    pub fn repository(&self) -> &RepoIdentifier {
        &self.repository
    }

    pub const fn number(&self) -> i64 {
        self.number
    }
}
