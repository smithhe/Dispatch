//! Immutable review verdict records and generation-bound recorded review entries.

use serde::{Deserialize, Serialize};

use crate::domain::ReviewVerdict;
use crate::ids::{GitCommitSha, ReviewId};

use super::types::{PullRequestRef, ReviewGateError, normalize_identity};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawReviewRecord {
    id: ReviewId,
    pr: PullRequestRef,
    reviewer: String,
    commit_sha: GitCommitSha,
    verdict: ReviewVerdict,
    submitted_seq: i64,
    #[serde(default)]
    summary: String,
}

/// Immutable review verdict bound to its originating pull request, exact commit SHA,
/// case-normalized reviewer identity, and authoritative submission sequence number.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawReviewRecord")]
pub struct ReviewRecord {
    id: ReviewId,
    pr: PullRequestRef,
    reviewer: String,
    commit_sha: GitCommitSha,
    verdict: ReviewVerdict,
    submitted_seq: i64,
    summary: String,
}

impl TryFrom<RawReviewRecord> for ReviewRecord {
    type Error = ReviewGateError;

    fn try_from(raw: RawReviewRecord) -> Result<Self, Self::Error> {
        Self::new(
            raw.id,
            raw.pr,
            raw.reviewer,
            raw.commit_sha,
            raw.verdict,
            raw.submitted_seq,
            raw.summary,
        )
    }
}

impl ReviewRecord {
    pub fn new(
        id: ReviewId,
        pr: PullRequestRef,
        reviewer: impl Into<String>,
        commit_sha: GitCommitSha,
        verdict: ReviewVerdict,
        submitted_seq: i64,
        summary: impl Into<String>,
    ) -> Result<Self, ReviewGateError> {
        if submitted_seq <= 0 {
            return Err(ReviewGateError::InvalidSubmissionSequence);
        }
        let reviewer = normalize_identity("reviewer", &reviewer.into())?;
        Ok(Self {
            id,
            pr,
            reviewer,
            commit_sha,
            verdict,
            submitted_seq,
            summary: summary.into(),
        })
    }

    pub fn id(&self) -> &ReviewId {
        &self.id
    }

    pub fn pr(&self) -> &PullRequestRef {
        &self.pr
    }

    pub fn reviewer(&self) -> &str {
        &self.reviewer
    }

    pub fn commit_sha(&self) -> &GitCommitSha {
        &self.commit_sha
    }

    pub const fn verdict(&self) -> ReviewVerdict {
        self.verdict
    }

    pub const fn submitted_seq(&self) -> i64 {
        self.submitted_seq
    }

    pub fn summary(&self) -> &str {
        &self.summary
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRecordedReview {
    review: ReviewRecord,
    head_generation: i64,
    #[serde(default)]
    dismissed: bool,
}

/// A [`ReviewRecord`] bound to the submission-time `head_generation` of its
/// [`ReviewGate`](crate::review::ReviewGate).
///
/// Active-head targeting is derived strictly from `gate.head_history()[recorded.head_generation()]
/// == recorded.review().commit_sha()`, eliminating contradictory per-review active flags.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawRecordedReview")]
pub struct RecordedReview {
    pub(super) review: ReviewRecord,
    pub(super) head_generation: i64,
    #[serde(default)]
    pub(super) dismissed: bool,
}

impl TryFrom<RawRecordedReview> for RecordedReview {
    type Error = ReviewGateError;

    fn try_from(raw: RawRecordedReview) -> Result<Self, Self::Error> {
        if raw.head_generation < 0 {
            return Err(ReviewGateError::InvalidHeadGeneration);
        }
        Ok(Self {
            review: raw.review,
            head_generation: raw.head_generation,
            dismissed: raw.dismissed,
        })
    }
}

impl RecordedReview {
    pub fn review(&self) -> &ReviewRecord {
        &self.review
    }

    pub const fn head_generation(&self) -> i64 {
        self.head_generation
    }

    /// Returns `true` when this review has been explicitly dismissed/revoked.
    pub const fn is_dismissed(&self) -> bool {
        self.dismissed
    }
}
