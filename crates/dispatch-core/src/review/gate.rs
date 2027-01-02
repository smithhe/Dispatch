//! Core SHA- and generation-bound pull-request review-gate state, deserialization, and kernel adapters.

use dispatch_kernels::domain::review_gate as kernels;
use serde::{Deserialize, Serialize};

use crate::ids::GitCommitSha;

use super::policy::ReviewPolicy;
use super::records::{RecordedReview, ReviewRecord};
use super::types::{PullRequestRef, ReviewGateError, normalize_identity};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawReviewGate {
    pr: PullRequestRef,
    author: String,
    head_sha: GitCommitSha,
    head_generation: i64,
    head_history: Vec<GitCommitSha>,
    policy: ReviewPolicy,
    #[serde(default)]
    reviews: Vec<RecordedReview>,
}

/// SHA- and generation-bound pull-request review-gate state machine.
///
/// Invariants:
/// - Every review must belong to `self.pr`; reviews from another PR sharing the same head commit
///   are rejected.
/// - The PR `author` cannot approve or request changes on their own PR; reviewer identities are
///   normalized case-insensitively with printable ASCII validation so casing or invisible
///   character variants cannot bypass self-review checks or inflate approval counts.
/// - Every `advance_head` transition increments the monotonic `head_generation` and appends the
///   new head to `head_history` (including reverts back to an earlier SHA, with no adjacent equal
///   SHAs). Active-head targeting for any review at generation `g` is derived strictly from
///   `head_history[g] == review.commit_sha`.
/// - Active approvals require `head_generation == self.head_generation` and
///   `commit_sha == self.head_sha`.
/// - `RequestChanges` is sticky across commits and generations: a reviewer's objections remain
///   blocking until that reviewer submits a single active-head `Approve` that clears *every*
///   recorded `RequestChanges` from that reviewer (`head_generation >= rc.head_generation` and
///   `submitted_seq > rc.submitted_seq`). Subsequent head advances demote that cleared approval
///   to `StaleApproval` rather than resurrecting cleared objections.
/// - Out-of-order ingestion pipelines bind each review to its authoritative submission-time
///   generation via [`Self::record_review_at_generation`], preventing delayed pre-revert
///   deliveries from unlocking post-revert heads and rejecting early future-generation deliveries
///   until `advance_head` reaches that generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawReviewGate")]
pub struct ReviewGate {
    pr: PullRequestRef,
    pub(super) author: String,
    pub(super) head_sha: GitCommitSha,
    pub(super) head_generation: i64,
    pub(super) head_history: Vec<GitCommitSha>,
    pub(super) policy: ReviewPolicy,
    pub(super) reviews: Vec<RecordedReview>,
}

impl TryFrom<RawReviewGate> for ReviewGate {
    type Error = ReviewGateError;

    fn try_from(raw: RawReviewGate) -> Result<Self, Self::Error> {
        if raw.head_generation < 0 {
            return Err(ReviewGateError::InvalidHeadGeneration);
        }
        let expected_gen = raw
            .head_history
            .len()
            .checked_sub(1)
            .and_then(|n| i64::try_from(n).ok());
        if expected_gen != Some(raw.head_generation)
            || raw.head_history.last() != Some(&raw.head_sha)
            || raw.head_history.windows(2).any(|pair| pair[0] == pair[1])
        {
            return Err(ReviewGateError::InvalidHeadHistory);
        }
        let mut gate = Self::new(raw.pr, raw.author, raw.head_sha, raw.policy)?;
        gate.head_generation = raw.head_generation;
        gate.head_history = raw.head_history;
        for recorded in raw.reviews {
            if recorded.head_generation < 0 || recorded.head_generation > gate.head_generation {
                return Err(ReviewGateError::InvalidHeadGeneration);
            }
            gate.validate_review_at_generation(&recorded.review, recorded.head_generation)?;
            gate.reviews.push(recorded);
        }
        Ok(gate)
    }
}

impl ReviewGate {
    pub fn new(
        pr: PullRequestRef,
        author: impl Into<String>,
        head_sha: GitCommitSha,
        policy: ReviewPolicy,
    ) -> Result<Self, ReviewGateError> {
        let author = normalize_identity("PR author", &author.into())?;
        let head_history = vec![head_sha.clone()];
        Ok(Self {
            pr,
            author,
            head_sha,
            head_generation: 0,
            head_history,
            policy,
            reviews: Vec::new(),
        })
    }

    pub fn pr(&self) -> &PullRequestRef {
        &self.pr
    }

    pub fn author(&self) -> &str {
        &self.author
    }

    pub fn head_sha(&self) -> &GitCommitSha {
        &self.head_sha
    }

    pub const fn head_generation(&self) -> i64 {
        self.head_generation
    }

    pub fn head_history(&self) -> &[GitCommitSha] {
        &self.head_history
    }

    pub const fn policy(&self) -> ReviewPolicy {
        self.policy
    }

    pub fn reviews(&self) -> &[RecordedReview] {
        &self.reviews
    }

    pub(super) fn kernel_entry(
        recorded: &RecordedReview,
    ) -> kernels::ReviewEntry<&str, &GitCommitSha> {
        kernels::ReviewEntry {
            reviewer: recorded.review.reviewer(),
            commit_sha: recorded.review.commit_sha(),
            head_generation: recorded.head_generation,
            submitted_seq: recorded.review.submitted_seq(),
            verdict: recorded.review.verdict().to_kernel(),
            dismissed: recorded.dismissed,
        }
    }

    pub(super) fn kernel_entries(&self) -> Vec<kernels::ReviewEntry<&str, &GitCommitSha>> {
        self.reviews.iter().map(Self::kernel_entry).collect()
    }

    pub(super) fn kernel_head_history(&self) -> Vec<&GitCommitSha> {
        self.head_history.iter().collect()
    }

    /// Returns whether `recorded` belongs to `self.pr` and targeted the active PR head SHA at its
    /// submission generation.
    pub fn targeted_active_head(&self, recorded: &RecordedReview) -> bool {
        if *recorded.review.pr() != self.pr {
            return false;
        }
        let history = self.kernel_head_history();
        let entry = Self::kernel_entry(recorded);
        kernels::targeted_active_head_kernel(&history, &entry)
    }

    pub(super) fn validate_review_at_generation(
        &self,
        review: &ReviewRecord,
        submitted_head_generation: i64,
    ) -> Result<(), ReviewGateError> {
        let existing = self.kernel_entries();
        let candidate = kernels::ReviewEntry {
            reviewer: review.reviewer(),
            commit_sha: review.commit_sha(),
            head_generation: submitted_head_generation,
            submitted_seq: review.submitted_seq(),
            verdict: review.verdict().to_kernel(),
            dismissed: false,
        };
        let pr_matches = *review.pr() == self.pr;
        let duplicate_review_id = self
            .reviews
            .iter()
            .any(|existing_rev| existing_rev.review.id() == review.id());

        kernels::check_record_review_kernel(
            &self.author.as_str(),
            self.head_generation,
            &existing,
            &candidate,
            pr_matches,
            duplicate_review_id,
        )
        .map_err(|err| match err {
            kernels::RecordReviewError::InvalidHeadGeneration => {
                ReviewGateError::InvalidHeadGeneration
            }
            kernels::RecordReviewError::FutureHeadGeneration {
                review_generation,
                current_generation,
            } => ReviewGateError::FutureHeadGeneration {
                review_generation,
                current_generation,
            },
            kernels::RecordReviewError::InvalidSubmissionSequence => {
                ReviewGateError::InvalidSubmissionSequence
            }
            kernels::RecordReviewError::PullRequestMismatch => {
                ReviewGateError::PullRequestMismatch {
                    review_id: review.id().clone(),
                    expected: self.pr.clone(),
                    actual: review.pr().clone(),
                }
            }
            kernels::RecordReviewError::AuthorCannotReviewOwnPr => {
                ReviewGateError::AuthorCannotReviewOwnPr {
                    author: self.author.clone(),
                    verdict: review.verdict(),
                }
            }
            kernels::RecordReviewError::DuplicateReviewId => {
                ReviewGateError::DuplicateReviewId(review.id().clone())
            }
            kernels::RecordReviewError::DuplicateSubmissionSequence => {
                ReviewGateError::DuplicateSubmissionSequence {
                    reviewer: review.reviewer().to_string(),
                    submitted_seq: review.submitted_seq(),
                }
            }
        })
    }
}
