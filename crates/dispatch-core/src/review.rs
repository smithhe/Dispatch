use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::domain::ReviewVerdict;
use crate::ids::{GitCommitSha, ReviewId};
use crate::policy::RepoIdentifier;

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

fn normalize_identity(field: &'static str, raw: &str) -> Result<String, ReviewGateError> {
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawReviewPolicy {
    required_approvals: i32,
    #[serde(default = "default_true")]
    block_on_request_changes: bool,
}

const fn default_true() -> bool {
    true
}

/// Review gate policy controlling how many unique SHA-bound approvals are required.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawReviewPolicy")]
pub struct ReviewPolicy {
    required_approvals: i32,
    block_on_request_changes: bool,
}

impl Default for ReviewPolicy {
    fn default() -> Self {
        Self {
            required_approvals: 1,
            block_on_request_changes: true,
        }
    }
}

impl TryFrom<RawReviewPolicy> for ReviewPolicy {
    type Error = ReviewGateError;

    fn try_from(raw: RawReviewPolicy) -> Result<Self, Self::Error> {
        Self::new(raw.required_approvals, raw.block_on_request_changes)
    }
}

impl ReviewPolicy {
    pub fn new(
        required_approvals: i32,
        block_on_request_changes: bool,
    ) -> Result<Self, ReviewGateError> {
        if required_approvals < 1 {
            return Err(ReviewGateError::InvalidRequiredApprovals);
        }
        Ok(Self {
            required_approvals,
            block_on_request_changes,
        })
    }

    pub const fn required_approvals(self) -> i32 {
        self.required_approvals
    }

    pub const fn block_on_request_changes(self) -> bool {
        self.block_on_request_changes
    }
}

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

/// A [`ReviewRecord`] bound to the submission-time `head_generation` of its [`ReviewGate`].
///
/// Active-head targeting is derived strictly from `gate.head_history()[recorded.head_generation()]
/// == recorded.review().commit_sha()`, eliminating contradictory per-review active flags.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawRecordedReview")]
pub struct RecordedReview {
    review: ReviewRecord,
    head_generation: i64,
    #[serde(default)]
    dismissed: bool,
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

/// Specific reason why the SHA-bound review gate keeps merge locked.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum ReviewGateBlockReason {
    InsufficientApprovals { current: i32, required: i32 },
    ChangesRequested { reviewers: Vec<String> },
    StaleApprovalsOnly { stale_count: i32 },
}

/// Evaluation outcome of a [`ReviewGate`] for its current head SHA.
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
    author: String,
    head_sha: GitCommitSha,
    head_generation: i64,
    head_history: Vec<GitCommitSha>,
    policy: ReviewPolicy,
    reviews: Vec<RecordedReview>,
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
            gate.validate_review(&recorded.review)?;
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

    /// Returns whether `recorded` belongs to `self.pr` and targeted the active PR head SHA at its
    /// submission generation.
    pub fn targeted_active_head(&self, recorded: &RecordedReview) -> bool {
        recorded.review.pr == self.pr
            && usize::try_from(recorded.head_generation)
                .ok()
                .and_then(|idx| self.head_history.get(idx))
                == Some(&recorded.review.commit_sha)
    }

    /// Updates the pull request's head commit SHA, increments `head_generation`, and appends the
    /// new head to `head_history`, immediately invalidating approvals from earlier generations
    /// (including reverts to an earlier SHA). Returns `Ok(true)` when the head SHA changed,
    /// `Ok(false)` on a no-op repeat of `self.head_sha`, or `Err(HeadGenerationOverflow)` without
    /// mutating state if `head_generation` would overflow `i64::MAX`.
    pub fn advance_head(&mut self, new_head_sha: GitCommitSha) -> Result<bool, ReviewGateError> {
        if self.head_sha == new_head_sha {
            return Ok(false);
        }
        let next_generation = self
            .head_generation
            .checked_add(1)
            .ok_or(ReviewGateError::HeadGenerationOverflow)?;
        self.head_sha = new_head_sha.clone();
        self.head_generation = next_generation;
        self.head_history.push(new_head_sha);
        Ok(true)
    }

    fn validate_review(&self, review: &ReviewRecord) -> Result<(), ReviewGateError> {
        if review.pr != self.pr {
            return Err(ReviewGateError::PullRequestMismatch {
                review_id: review.id.clone(),
                expected: self.pr.clone(),
                actual: review.pr.clone(),
            });
        }
        if review.reviewer == self.author && review.verdict != ReviewVerdict::Comment {
            return Err(ReviewGateError::AuthorCannotReviewOwnPr {
                author: self.author.clone(),
                verdict: review.verdict,
            });
        }
        if self
            .reviews
            .iter()
            .any(|existing| existing.review.id == review.id)
        {
            return Err(ReviewGateError::DuplicateReviewId(review.id.clone()));
        }
        if self.reviews.iter().any(|existing| {
            existing.review.reviewer == review.reviewer
                && existing.review.submitted_seq == review.submitted_seq
        }) {
            return Err(ReviewGateError::DuplicateSubmissionSequence {
                reviewer: review.reviewer.clone(),
                submitted_seq: review.submitted_seq,
            });
        }
        Ok(())
    }

    /// Appends a review verdict bound to `self.pr`, its exact commit SHA, and its authoritative
    /// submission-time `submitted_head_generation`.
    ///
    /// - Delayed reviews from an earlier generation (`0 <= submitted_head_generation < self.head_generation`)
    ///   are recorded at their true submission generation so pre-revert approvals cannot unlock a
    ///   later revert generation and delayed `RequestChanges` cannot resurrect already-cleared
    ///   objections.
    /// - Early reviews targeting a future generation (`submitted_head_generation > self.head_generation`)
    ///   fail closed with [`ReviewGateError::FutureHeadGeneration`] without mutating the gate so
    ///   callers can retry after applying `advance_head`.
    pub fn record_review_at_generation(
        &mut self,
        review: ReviewRecord,
        submitted_head_generation: i64,
    ) -> Result<(), ReviewGateError> {
        if submitted_head_generation < 0 {
            return Err(ReviewGateError::InvalidHeadGeneration);
        }
        if submitted_head_generation > self.head_generation {
            return Err(ReviewGateError::FutureHeadGeneration {
                review_generation: submitted_head_generation,
                current_generation: self.head_generation,
            });
        }
        self.validate_review(&review)?;
        self.reviews.push(RecordedReview {
            review,
            head_generation: submitted_head_generation,
            dismissed: false,
        });
        Ok(())
    }

    /// Explicitly revokes/dismisses a previously recorded review by [`ReviewId`].
    ///
    /// Dismissed reviews remain in the immutable audit log (`self.reviews()`) with
    /// `is_dismissed() == true`, but are excluded from reviewer standings so dismissing an
    /// `Approve` revokes its approval and dismissing a `RequestChanges` clears its block.
    /// Returns `Ok(true)` if the review transitioned to dismissed, `Ok(false)` if it was already
    /// dismissed, or `Err(ReviewGateError::ReviewNotFound)` if no matching review exists.
    pub fn dismiss_review(&mut self, review_id: &ReviewId) -> Result<bool, ReviewGateError> {
        let Some(recorded) = self
            .reviews
            .iter_mut()
            .find(|existing| existing.review.id == *review_id)
        else {
            return Err(ReviewGateError::ReviewNotFound(review_id.clone()));
        };
        if recorded.dismissed {
            return Ok(false);
        }
        recorded.dismissed = true;
        Ok(true)
    }

    /// Convenience wrapper for strictly in-order review ingestion at the current
    /// `self.head_generation`. Out-of-order webhook pipelines must call
    /// [`Self::record_review_at_generation`] with the authoritative submission-time generation.
    pub fn record_review_for_current_generation(
        &mut self,
        review: ReviewRecord,
    ) -> Result<(), ReviewGateError> {
        self.record_review_at_generation(review, self.head_generation)
    }

    /// Returns unique reviewer identities whose standing verdict is `Approve` bound to
    /// the current `head_sha` and `head_generation` (with no unaddressed `RequestChanges`).
    pub fn active_approvers_for_head(&self) -> Vec<&str> {
        self.reviewer_standings()
            .into_iter()
            .filter_map(|(reviewer, standing)| {
                matches!(standing, ReviewerStanding::ApprovedOnHead).then_some(reviewer)
            })
            .collect()
    }

    /// Returns the latest unsuperseded approval records for reviewers whose standing is a stale
    /// approval (targeting an older commit or an older `head_generation`).
    pub fn stale_approvals(&self) -> Vec<&ReviewRecord> {
        self.reviewer_standings()
            .into_values()
            .filter_map(|standing| match standing {
                ReviewerStanding::StaleApproval(record) => Some(record),
                _ => None,
            })
            .collect()
    }

    /// Evaluates whether merge is currently unlocked for `self.head_sha` under `self.policy`.
    pub fn evaluate(&self) -> ReviewGateDecision {
        self.evaluate_with_policy(self.policy)
    }

    /// Evaluates whether merge is currently unlocked for `self.head_sha` under an explicit
    /// authoritative [`ReviewPolicy`].
    pub fn evaluate_with_policy(&self, policy: ReviewPolicy) -> ReviewGateDecision {
        let standings = self.reviewer_standings();

        let mut approvals: i32 = 0;
        let mut stale_approvals: i32 = 0;
        let mut change_requesters = Vec::new();

        for (reviewer, standing) in standings {
            match standing {
                ReviewerStanding::ApprovedOnHead => {
                    approvals = approvals.saturating_add(1);
                }
                ReviewerStanding::StaleApproval(_) => {
                    stale_approvals = stale_approvals.saturating_add(1);
                }
                ReviewerStanding::ChangesRequested => {
                    change_requesters.push(reviewer.to_string());
                }
            }
        }

        let mut reasons = Vec::new();
        if policy.block_on_request_changes && !change_requesters.is_empty() {
            reasons.push(ReviewGateBlockReason::ChangesRequested {
                reviewers: change_requesters,
            });
        }
        if approvals < policy.required_approvals {
            reasons.push(ReviewGateBlockReason::InsufficientApprovals {
                current: approvals,
                required: policy.required_approvals,
            });
            if approvals == 0 && stale_approvals > 0 {
                reasons.push(ReviewGateBlockReason::StaleApprovalsOnly {
                    stale_count: stale_approvals,
                });
            }
        }

        if reasons.is_empty() {
            ReviewGateDecision::Unlocked {
                head_sha: self.head_sha.clone(),
                valid_approvals: approvals,
            }
        } else {
            ReviewGateDecision::Locked {
                head_sha: self.head_sha.clone(),
                reasons,
            }
        }
    }

    /// Enforces both exact head-SHA equality (preventing TOCTOU merge races) and review-gate
    /// satisfaction under `self.policy` before allowing merge.
    pub fn can_merge(&self, expected_head_sha: &GitCommitSha) -> Result<(), ReviewGateError> {
        self.can_merge_with_policy(expected_head_sha, self.policy)
    }

    /// Enforces exact head-SHA equality and satisfaction against an explicit authoritative
    /// [`ReviewPolicy`] (so callers do not rely solely on a persisted/embedded policy).
    pub fn can_merge_with_policy(
        &self,
        expected_head_sha: &GitCommitSha,
        policy: ReviewPolicy,
    ) -> Result<(), ReviewGateError> {
        if expected_head_sha != &self.head_sha {
            return Err(ReviewGateError::HeadShaMismatch {
                expected: expected_head_sha.clone(),
                current: self.head_sha.clone(),
            });
        }
        match self.evaluate_with_policy(policy) {
            ReviewGateDecision::Unlocked { .. } => Ok(()),
            ReviewGateDecision::Locked { head_sha, reasons } => {
                Err(ReviewGateError::MergeBlocked { head_sha, reasons })
            }
        }
    }

    fn is_active_head_approval(&self, recorded: &RecordedReview) -> bool {
        recorded.review.verdict == ReviewVerdict::Approve
            && recorded.head_generation == self.head_generation
            && recorded.review.commit_sha == self.head_sha
            && self.targeted_active_head(recorded)
    }

    fn approval_clears_request_changes(
        &self,
        approve: &RecordedReview,
        rc: &RecordedReview,
    ) -> bool {
        self.targeted_active_head(approve)
            && approve.head_generation >= rc.head_generation
            && approve.review.submitted_seq > rc.review.submitted_seq
    }

    fn reviewer_standings(&self) -> BTreeMap<&str, ReviewerStanding<'_>> {
        let mut max_dismissed_seq: BTreeMap<&str, i64> = BTreeMap::new();
        for recorded in &self.reviews {
            if recorded.dismissed {
                max_dismissed_seq
                    .entry(recorded.review.reviewer.as_str())
                    .and_modify(|max_seq| {
                        if recorded.review.submitted_seq > *max_seq {
                            *max_seq = recorded.review.submitted_seq;
                        }
                    })
                    .or_insert(recorded.review.submitted_seq);
            }
        }

        let mut by_reviewer: BTreeMap<&str, Vec<&RecordedReview>> = BTreeMap::new();
        for recorded in &self.reviews {
            if recorded.dismissed
                || recorded.review.reviewer == self.author
                || recorded.review.verdict == ReviewVerdict::Comment
            {
                continue;
            }
            if recorded.review.verdict == ReviewVerdict::Approve
                && max_dismissed_seq
                    .get(recorded.review.reviewer.as_str())
                    .is_some_and(|&dismissed_seq| recorded.review.submitted_seq <= dismissed_seq)
            {
                continue;
            }
            by_reviewer
                .entry(recorded.review.reviewer.as_str())
                .or_default()
                .push(recorded);
        }

        let mut standings = BTreeMap::new();
        for (reviewer, records) in by_reviewer {
            let rcs: Vec<&RecordedReview> = records
                .iter()
                .copied()
                .filter(|r| r.review.verdict == ReviewVerdict::RequestChanges)
                .collect();

            if !rcs.is_empty() {
                let has_clearing_head_approve = records.iter().any(|r| {
                    self.is_active_head_approval(r)
                        && rcs
                            .iter()
                            .all(|rc| self.approval_clears_request_changes(r, rc))
                });
                if has_clearing_head_approve {
                    standings.insert(reviewer, ReviewerStanding::ApprovedOnHead);
                } else if let Some(cleared_stale) = records
                    .iter()
                    .filter(|r| {
                        r.review.verdict == ReviewVerdict::Approve
                            && !self.is_active_head_approval(r)
                            && rcs
                                .iter()
                                .all(|rc| self.approval_clears_request_changes(r, rc))
                    })
                    .max_by_key(|r| r.review.submitted_seq)
                    .copied()
                {
                    standings.insert(
                        reviewer,
                        ReviewerStanding::StaleApproval(&cleared_stale.review),
                    );
                } else {
                    standings.insert(reviewer, ReviewerStanding::ChangesRequested);
                }
            } else if records.iter().any(|r| self.is_active_head_approval(r)) {
                standings.insert(reviewer, ReviewerStanding::ApprovedOnHead);
            } else if let Some(stale) = records
                .iter()
                .filter(|r| r.review.verdict == ReviewVerdict::Approve)
                .max_by_key(|r| r.review.submitted_seq)
                .copied()
            {
                standings.insert(reviewer, ReviewerStanding::StaleApproval(&stale.review));
            }
        }
        standings
    }
}

enum ReviewerStanding<'a> {
    ApprovedOnHead,
    StaleApproval(&'a ReviewRecord),
    ChangesRequested,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sha(ch: char) -> GitCommitSha {
        GitCommitSha::parse(ch.to_string().repeat(40)).unwrap()
    }

    fn pr(num: i64) -> PullRequestRef {
        PullRequestRef::new(RepoIdentifier::parse("acme/dispatch").unwrap(), num).unwrap()
    }

    fn sample_gate(head: GitCommitSha, required_approvals: i32) -> ReviewGate {
        let policy = ReviewPolicy::new(required_approvals, true).unwrap();
        ReviewGate::new(pr(42), "author_agent", head, policy).unwrap()
    }

    fn review(
        id: &str,
        pr_num: i64,
        reviewer: &str,
        commit_sha: GitCommitSha,
        verdict: ReviewVerdict,
        seq: i64,
    ) -> ReviewRecord {
        ReviewRecord::new(
            ReviewId::new(id).unwrap(),
            pr(pr_num),
            reviewer,
            commit_sha,
            verdict,
            seq,
            "review note",
        )
        .unwrap()
    }

    #[test]
    fn missing_or_stale_verdicts_cannot_unlock_merge() {
        let sha1 = sha('1');
        let sha2 = sha('2');
        let mut gate = sample_gate(sha1.clone(), 1);

        assert_eq!(
            gate.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha1.clone(),
                reasons: vec![ReviewGateBlockReason::InsufficientApprovals {
                    current: 0,
                    required: 1,
                }],
            }
        );

        gate.record_review_for_current_generation(review(
            "rev_1",
            42,
            "reviewer_a",
            sha1.clone(),
            ReviewVerdict::Comment,
            1,
        ))
        .unwrap();
        assert!(gate.can_merge(&sha1).is_err());

        assert_eq!(
            gate.record_review_for_current_generation(review(
                "rev_wrong_pr",
                99,
                "reviewer_a",
                sha1.clone(),
                ReviewVerdict::Approve,
                2,
            )),
            Err(ReviewGateError::PullRequestMismatch {
                review_id: ReviewId::new("rev_wrong_pr").unwrap(),
                expected: pr(42),
                actual: pr(99),
            })
        );

        assert_eq!(
            gate.record_review_for_current_generation(review(
                "rev_self",
                42,
                "AUTHOR_AGENT",
                sha1.clone(),
                ReviewVerdict::Approve,
                2,
            )),
            Err(ReviewGateError::AuthorCannotReviewOwnPr {
                author: "author_agent".to_string(),
                verdict: ReviewVerdict::Approve,
            })
        );

        gate.record_review_for_current_generation(review(
            "rev_2",
            42,
            "reviewer_a",
            sha1.clone(),
            ReviewVerdict::Approve,
            2,
        ))
        .unwrap();
        gate.can_merge(&sha1).expect("unlocked on sha1");

        assert!(gate.advance_head(sha2.clone()).unwrap());
        assert_eq!(gate.head_generation(), 1);
        assert_eq!(gate.stale_approvals().len(), 1);
        assert_eq!(
            gate.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha2.clone(),
                reasons: vec![
                    ReviewGateBlockReason::InsufficientApprovals {
                        current: 0,
                        required: 1,
                    },
                    ReviewGateBlockReason::StaleApprovalsOnly { stale_count: 1 },
                ],
            }
        );

        assert_eq!(
            gate.can_merge(&sha1),
            Err(ReviewGateError::HeadShaMismatch {
                expected: sha1.clone(),
                current: sha2.clone(),
            })
        );

        gate.record_review_for_current_generation(review(
            "rev_3",
            42,
            "reviewer_b",
            sha1,
            ReviewVerdict::Approve,
            3,
        ))
        .unwrap();
        assert!(gate.can_merge(&sha2).is_err());

        gate.record_review_for_current_generation(review(
            "rev_4",
            42,
            "reviewer_a",
            sha2.clone(),
            ReviewVerdict::Approve,
            4,
        ))
        .unwrap();
        gate.can_merge(&sha2).expect("unlocked on sha2");
    }

    #[test]
    fn request_changes_persists_across_pushes_and_out_of_order_late_reviews_cannot_overwrite() {
        let sha1 = sha('a');
        let sha2 = sha('b');
        let sha3 = sha('e');
        let mut gate = sample_gate(sha1.clone(), 1);

        gate.record_review_for_current_generation(review(
            "r1",
            42,
            "Bob",
            sha1.clone(),
            ReviewVerdict::RequestChanges,
            10,
        ))
        .unwrap();

        gate.record_review_for_current_generation(review(
            "r2",
            42,
            "bob",
            sha1.clone(),
            ReviewVerdict::Approve,
            5,
        ))
        .unwrap();
        assert!(gate.can_merge(&sha1).is_err());

        gate.advance_head(sha2.clone()).unwrap();
        gate.record_review_for_current_generation(review(
            "r3",
            42,
            "Alice",
            sha2.clone(),
            ReviewVerdict::Approve,
            11,
        ))
        .unwrap();
        assert_eq!(
            gate.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha2.clone(),
                reasons: vec![ReviewGateBlockReason::ChangesRequested {
                    reviewers: vec!["bob".to_string()],
                }],
            }
        );

        // A newer Approve from Bob on OLD `sha1` (seq 12) while head is `sha2` MUST NOT clear RC.
        gate.record_review_for_current_generation(review(
            "r3b",
            42,
            "bob",
            sha1,
            ReviewVerdict::Approve,
            12,
        ))
        .unwrap();
        assert_eq!(
            gate.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha2.clone(),
                reasons: vec![ReviewGateBlockReason::ChangesRequested {
                    reviewers: vec!["bob".to_string()],
                }],
            }
        );

        assert_eq!(
            gate.record_review_for_current_generation(review(
                "r_dup_seq",
                42,
                "bob",
                sha2.clone(),
                ReviewVerdict::Approve,
                12,
            )),
            Err(ReviewGateError::DuplicateSubmissionSequence {
                reviewer: "bob".to_string(),
                submitted_seq: 12,
            })
        );

        gate.record_review_for_current_generation(review(
            "r4",
            42,
            "bob",
            sha2.clone(),
            ReviewVerdict::Approve,
            13,
        ))
        .unwrap();
        assert_eq!(
            gate.evaluate(),
            ReviewGateDecision::Unlocked {
                head_sha: sha2.clone(),
                valid_approvals: 2,
            }
        );
        gate.can_merge(&sha2).expect("merge unlocked");

        gate.advance_head(sha3.clone()).unwrap();
        assert_eq!(gate.stale_approvals().len(), 2);
        gate.record_review_for_current_generation(review(
            "r5",
            42,
            "alice",
            sha3.clone(),
            ReviewVerdict::Approve,
            14,
        ))
        .unwrap();
        gate.can_merge(&sha3)
            .expect("cleared RequestChanges does not resurrect on sha3");
    }

    #[test]
    fn same_head_approval_stays_cleared_across_subsequent_head_advance() {
        let sha1 = sha('1');
        let sha2 = sha('2');
        let mut gate = sample_gate(sha1.clone(), 1);

        gate.record_review_for_current_generation(review(
            "rc1",
            42,
            "bob",
            sha1.clone(),
            ReviewVerdict::RequestChanges,
            1,
        ))
        .unwrap();
        gate.record_review_for_current_generation(review(
            "app1",
            42,
            "bob",
            sha1.clone(),
            ReviewVerdict::Approve,
            2,
        ))
        .unwrap();
        gate.can_merge(&sha1)
            .expect("same-head approval clears RequestChanges");

        gate.advance_head(sha2.clone()).unwrap();
        assert_eq!(
            gate.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha2.clone(),
                reasons: vec![
                    ReviewGateBlockReason::InsufficientApprovals {
                        current: 0,
                        required: 1,
                    },
                    ReviewGateBlockReason::StaleApprovalsOnly { stale_count: 1 },
                ],
            }
        );

        let encoded = serde_json::to_string(&gate).expect("serialize");
        let mut decoded: ReviewGate = serde_json::from_str(&encoded).expect("deserialize");
        assert_eq!(decoded, gate);

        decoded
            .record_review_for_current_generation(review(
                "app_alice",
                42,
                "alice",
                sha2.clone(),
                ReviewVerdict::Approve,
                3,
            ))
            .unwrap();
        decoded
            .can_merge(&sha2)
            .expect("cleared same-head RequestChanges stays cleared after push and roundtrip");
    }

    #[test]
    fn late_stale_approval_on_intermediate_head_cannot_clear_request_changes() {
        let sha1 = sha('1');
        let sha2 = sha('2');
        let sha3 = sha('3');
        let mut gate = sample_gate(sha1.clone(), 1);

        gate.record_review_for_current_generation(review(
            "rc1",
            42,
            "bob",
            sha1,
            ReviewVerdict::RequestChanges,
            1,
        ))
        .unwrap();
        gate.advance_head(sha2.clone()).unwrap();
        gate.advance_head(sha3.clone()).unwrap();

        gate.record_review_for_current_generation(review(
            "stale_app",
            42,
            "bob",
            sha2,
            ReviewVerdict::Approve,
            2,
        ))
        .unwrap();
        gate.record_review_for_current_generation(review(
            "alice_app",
            42,
            "alice",
            sha3.clone(),
            ReviewVerdict::Approve,
            3,
        ))
        .unwrap();
        assert_eq!(
            gate.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha3,
                reasons: vec![ReviewGateBlockReason::ChangesRequested {
                    reviewers: vec!["bob".to_string()],
                }],
            }
        );
    }

    #[test]
    fn same_sha_revert_invalidates_prior_generation_approval() {
        let sha_a = sha('a');
        let sha_b = sha('b');
        let mut gate = sample_gate(sha_a.clone(), 1);

        gate.record_review_for_current_generation(review(
            "app_gen0",
            42,
            "alice",
            sha_a.clone(),
            ReviewVerdict::Approve,
            1,
        ))
        .unwrap();
        gate.can_merge(&sha_a).expect("unlocked at gen 0");

        assert!(gate.advance_head(sha_b).unwrap());
        assert!(gate.advance_head(sha_a.clone()).unwrap());
        assert_eq!(gate.head_generation(), 2);
        assert!(gate.active_approvers_for_head().is_empty());
        assert_eq!(gate.stale_approvals().len(), 1);
        assert_eq!(
            gate.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha_a,
                reasons: vec![
                    ReviewGateBlockReason::InsufficientApprovals {
                        current: 0,
                        required: 1,
                    },
                    ReviewGateBlockReason::StaleApprovalsOnly { stale_count: 1 },
                ],
            }
        );
    }

    #[test]
    fn revert_after_request_changes_allows_fresh_approval_without_deadlock() {
        let sha_a = sha('a');
        let sha_b = sha('b');
        let mut gate = sample_gate(sha_a.clone(), 1);

        gate.advance_head(sha_b.clone()).unwrap();
        assert_eq!(gate.head_generation(), 1);

        gate.record_review_for_current_generation(review(
            "rc_b",
            42,
            "bob",
            sha_b,
            ReviewVerdict::RequestChanges,
            1,
        ))
        .unwrap();

        gate.advance_head(sha_a.clone()).unwrap();
        assert_eq!(gate.head_generation(), 2);
        gate.record_review_for_current_generation(review(
            "app_a_gen2",
            42,
            "bob",
            sha_a.clone(),
            ReviewVerdict::Approve,
            2,
        ))
        .unwrap();

        gate.can_merge(&sha_a)
            .expect("fresh post-revert approval clears RequestChanges without deadlock");
        assert_eq!(gate.active_approvers_for_head(), vec!["bob"]);
    }

    #[test]
    fn delayed_and_early_out_of_order_deliveries_respect_submission_generation() {
        let sha_a = sha('a');
        let sha_b = sha('b');

        // 1. Delayed pre-revert Approve(A) submitted during gen 0 arriving AFTER A -> B -> A (gen 2)
        //    is recorded at submission generation 0 and MUST NOT unlock gen 2.
        let mut gate = sample_gate(sha_a.clone(), 1);
        gate.advance_head(sha_b.clone()).unwrap();
        gate.advance_head(sha_a.clone()).unwrap();
        assert_eq!(gate.head_generation(), 2);
        gate.record_review_at_generation(
            review(
                "delayed_gen0",
                42,
                "alice",
                sha_a.clone(),
                ReviewVerdict::Approve,
                1,
            ),
            0,
        )
        .unwrap();
        assert!(gate.active_approvers_for_head().is_empty());
        assert_eq!(gate.stale_approvals().len(), 1);
        assert!(gate.can_merge(&sha_a).is_err());

        // 2. Late Approve(A) submitted during gen 1 (head == B) does not unlock after revert to A.
        let mut gate2 = sample_gate(sha_a.clone(), 1);
        gate2.advance_head(sha_b.clone()).unwrap();
        gate2
            .record_review_for_current_generation(review(
                "late_app_a",
                42,
                "alice",
                sha_a.clone(),
                ReviewVerdict::Approve,
                1,
            ))
            .unwrap();
        assert!(!gate2.targeted_active_head(&gate2.reviews()[0]));
        gate2.advance_head(sha_a.clone()).unwrap();
        assert!(gate2.can_merge(&sha_a).is_err());

        // 3. Early Approve(B) submitted for gen 1 arriving before advance_head(B) is rejected with
        //    FutureHeadGeneration without poisoning the gate, then succeeds once advance_head runs.
        let mut gate3 = sample_gate(sha_a.clone(), 1);
        let early_app = review(
            "early_b",
            42,
            "alice",
            sha_b.clone(),
            ReviewVerdict::Approve,
            1,
        );
        assert_eq!(
            gate3.record_review_at_generation(early_app.clone(), 1),
            Err(ReviewGateError::FutureHeadGeneration {
                review_generation: 1,
                current_generation: 0,
            })
        );
        assert!(gate3.reviews().is_empty());
        gate3.advance_head(sha_b.clone()).unwrap();
        gate3.record_review_at_generation(early_app, 1).unwrap();
        gate3
            .can_merge(&sha_b)
            .expect("retried early approval unlocks gen 1");

        // 4. Delayed RequestChanges(A, seq=1) submitted at gen 0 arriving during gen 1 AFTER
        //    both Approve(A, seq=2) (gen 0) and Alice's Approve(B) (gen 1) produces non-monotonic
        //    recorded generations `[0, 1, 0]`, stays cleared, and round-trips cleanly.
        let mut gate4 = sample_gate(sha_a.clone(), 1);
        gate4
            .record_review_at_generation(
                review(
                    "app_a_seq2",
                    42,
                    "bob",
                    sha_a.clone(),
                    ReviewVerdict::Approve,
                    2,
                ),
                0,
            )
            .unwrap();
        gate4.advance_head(sha_b.clone()).unwrap();
        gate4
            .record_review_for_current_generation(review(
                "alice_b",
                42,
                "alice",
                sha_b.clone(),
                ReviewVerdict::Approve,
                1,
            ))
            .unwrap();
        gate4
            .record_review_at_generation(
                review(
                    "rc_a_seq1_delayed",
                    42,
                    "bob",
                    sha_a,
                    ReviewVerdict::RequestChanges,
                    1,
                ),
                0,
            )
            .unwrap();
        let gens: Vec<i64> = gate4
            .reviews()
            .iter()
            .map(RecordedReview::head_generation)
            .collect();
        assert_eq!(gens, vec![0, 1, 0]);
        gate4
            .can_merge(&sha_b)
            .expect("delayed gen-0 RequestChanges stays cleared by newer gen-0 Approve");
        let encoded = serde_json::to_string(&gate4).expect("serialize out-of-order gate");
        let decoded: ReviewGate =
            serde_json::from_str(&encoded).expect("roundtrip out-of-order gate");
        assert_eq!(decoded, gate4);

        // `targeted_active_head` must also enforce PR equality for externally supplied records.
        let foreign_recorded: RecordedReview = serde_json::from_str(&format!(
            r#"{{"review":{{"id":"r_foreign","pr":{{"repository":"acme/dispatch","number":99}},"reviewer":"alice","commit_sha":"{sha_b}","verdict":"APPROVE","submitted_seq":1}},"head_generation":1}}"#
        ))
        .unwrap();
        assert!(!gate4.targeted_active_head(&foreign_recorded));
    }

    #[test]
    fn multi_request_changes_requires_clearing_every_objection() {
        let sha1 = sha('1');
        let sha2 = sha('2');
        let mut gate = sample_gate(sha1.clone(), 1);

        gate.record_review_for_current_generation(review(
            "app_gen0",
            42,
            "bob",
            sha1.clone(),
            ReviewVerdict::Approve,
            3,
        ))
        .unwrap();
        gate.advance_head(sha2.clone()).unwrap();
        gate.record_review_for_current_generation(review(
            "rc_gen1_a",
            42,
            "bob",
            sha2.clone(),
            ReviewVerdict::RequestChanges,
            1,
        ))
        .unwrap();
        gate.record_review_for_current_generation(review(
            "rc_gen1_b",
            42,
            "bob",
            sha1,
            ReviewVerdict::RequestChanges,
            2,
        ))
        .unwrap();
        assert_eq!(
            gate.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha2,
                reasons: vec![
                    ReviewGateBlockReason::ChangesRequested {
                        reviewers: vec!["bob".to_string()],
                    },
                    ReviewGateBlockReason::InsufficientApprovals {
                        current: 0,
                        required: 1,
                    },
                ],
            }
        );
    }

    #[test]
    fn case_variants_do_not_inflate_approvals_and_superseded_approvals_are_not_stale() {
        let sha1 = sha('c');
        let sha2 = sha('d');
        let mut gate = sample_gate(sha1.clone(), 2);

        gate.record_review_for_current_generation(review(
            "r1",
            42,
            "Alice",
            sha1.clone(),
            ReviewVerdict::Approve,
            1,
        ))
        .unwrap();
        gate.record_review_for_current_generation(review(
            "r2",
            42,
            "alice",
            sha1.clone(),
            ReviewVerdict::Approve,
            2,
        ))
        .unwrap();
        assert_eq!(gate.active_approvers_for_head(), vec!["alice"]);
        assert!(gate.can_merge(&sha1).is_err());

        gate.record_review_for_current_generation(review(
            "r3",
            42,
            "ALICE",
            sha1,
            ReviewVerdict::RequestChanges,
            3,
        ))
        .unwrap();
        gate.advance_head(sha2).unwrap();
        assert!(gate.stale_approvals().is_empty());
    }

    #[test]
    fn normalize_identity_rejects_control_chars_and_invisible_unicode() {
        let sha1 = sha('1');
        let policy = ReviewPolicy::default();

        for bad in [
            "alice\0",
            "alice\nbob",
            "alice\r",
            "alice\u{200b}",
            "\u{200b}alice",
            "\u{00a0}alice",
            "alice bob",
            "alicé",
        ] {
            assert_eq!(
                ReviewGate::new(pr(42), bad, sha1.clone(), policy),
                Err(ReviewGateError::InvalidIdentity { field: "PR author" }),
                "expected author {bad:?} to be rejected"
            );
            assert_eq!(
                ReviewRecord::new(
                    ReviewId::new("r1").unwrap(),
                    pr(42),
                    bad,
                    sha1.clone(),
                    ReviewVerdict::Approve,
                    1,
                    "note",
                ),
                Err(ReviewGateError::InvalidIdentity { field: "reviewer" }),
                "expected reviewer {bad:?} to be rejected"
            );
        }
    }

    #[test]
    fn deserialization_validates_history_generations_denies_unknown_fields_and_roundtrips() {
        let bad_pr = r#"{"repository":"acme/dispatch","number":0}"#;
        assert!(serde_json::from_str::<PullRequestRef>(bad_pr).is_err());

        let bad_policy = r#"{"required_approvals":0,"block_on_request_changes":true}"#;
        assert!(serde_json::from_str::<ReviewPolicy>(bad_policy).is_err());

        let sha1 = sha('f');
        let sha2 = sha('e');

        // Missing `policy` fails closed.
        let missing_policy = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "head_generation": 0,
                "head_history": ["{sha1}"],
                "reviews": []
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&missing_policy).is_err());

        // Missing `head_generation` or missing `head_history` fails closed.
        let missing_gen = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "head_history": ["{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": []
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&missing_gen).is_err());

        let missing_history = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "head_generation": 0,
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": []
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&missing_history).is_err());

        // Adjacent duplicate SHAs in `head_history` or mismatched `head_generation` are rejected.
        let adj_dup_history = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "head_generation": 1,
                "head_history": ["{sha1}", "{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": []
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&adj_dup_history).is_err());

        let mismatched_gen_history = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha2}",
                "head_generation": 2,
                "head_history": ["{sha1}", "{sha2}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": []
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&mismatched_gen_history).is_err());

        // Unknown fields on gate or review are rejected.
        let unknown_field = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "head_generation": 0,
                "head_history": ["{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [],
                "extra": true
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&unknown_field).is_err());

        // Review with head_generation > gate.head_generation is rejected.
        let future_review_gen = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "head_generation": 0,
                "head_history": ["{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{
                        "review": {{"id":"r1","pr":{{"repository":"acme/dispatch","number":1}},"reviewer":"alice","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":1}},
                        "head_generation": 1
                    }}
                ]
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&future_review_gen).is_err());

        // Duplicate review ID is rejected.
        let dup_gate = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "head_generation": 0,
                "head_history": ["{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{
                        "review": {{"id":"r1","pr":{{"repository":"acme/dispatch","number":1}},"reviewer":"alice","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":1}},
                        "head_generation": 0
                    }},
                    {{
                        "review": {{"id":"r1","pr":{{"repository":"acme/dispatch","number":1}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":2}},
                        "head_generation": 0
                    }}
                ]
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&dup_gate).is_err());

        // Valid ReviewGate round-trips cleanly.
        let mut gate = sample_gate(sha1.clone(), 1);
        gate.record_review_for_current_generation(review(
            "r_ok",
            42,
            "alice",
            sha1,
            ReviewVerdict::Approve,
            1,
        ))
        .unwrap();
        let serialized = serde_json::to_string(&gate).expect("serialize gate");
        let roundtripped: ReviewGate = serde_json::from_str(&serialized).expect("roundtrip gate");
        assert_eq!(roundtripped, gate);
    }

    #[test]
    fn dismiss_review_revokes_approvals_and_clears_request_changes_idempotently() {
        let sha1 = sha('a');
        let mut gate = sample_gate(sha1.clone(), 1);

        let approve_id = ReviewId::new("rev-approve").unwrap();
        gate.record_review_for_current_generation(review(
            approve_id.as_str(),
            42,
            "alice",
            sha1.clone(),
            ReviewVerdict::Approve,
            1,
        ))
        .unwrap();
        assert!(matches!(
            gate.evaluate(),
            ReviewGateDecision::Unlocked {
                valid_approvals: 1,
                ..
            }
        ));

        // Dismissing approval relocks the gate and is idempotent on repeat.
        assert!(gate.dismiss_review(&approve_id).unwrap());
        assert!(!gate.dismiss_review(&approve_id).unwrap());
        assert!(gate.reviews()[0].is_dismissed());
        assert!(matches!(
            gate.evaluate(),
            ReviewGateDecision::Locked { ref reasons, .. }
                if reasons == &vec![ReviewGateBlockReason::InsufficientApprovals {
                    current: 0,
                    required: 1,
                }]
        ));

        // Dismissing a RequestChanges unblocks the reviewer cleanly.
        let rc_id = ReviewId::new("rev-rc").unwrap();
        gate.record_review_for_current_generation(review(
            rc_id.as_str(),
            42,
            "bob",
            sha1.clone(),
            ReviewVerdict::RequestChanges,
            2,
        ))
        .unwrap();
        assert!(matches!(
            gate.evaluate(),
            ReviewGateDecision::Locked { ref reasons, .. }
                if reasons.contains(&ReviewGateBlockReason::ChangesRequested {
                    reviewers: vec!["bob".to_string()]
                })
        ));
        assert!(gate.dismiss_review(&rc_id).unwrap());
        assert!(matches!(
            gate.evaluate(),
            ReviewGateDecision::Locked { ref reasons, .. }
                if !reasons.iter().any(|r| matches!(r, ReviewGateBlockReason::ChangesRequested { .. }))
        ));

        // Unknown review ID fails cleanly.
        let missing = ReviewId::new("rev-missing").unwrap();
        assert_eq!(
            gate.dismiss_review(&missing),
            Err(ReviewGateError::ReviewNotFound(missing))
        );

        // Dismissed flag survives JSON serialization roundtrip.
        let json = serde_json::to_string(&gate).expect("serialize");
        let roundtripped: ReviewGate = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(roundtripped, gate);
    }

    #[test]
    fn dismissing_later_review_does_not_resurrect_older_superseded_approval() {
        let sha1 = sha('a');
        let mut gate = sample_gate(sha1.clone(), 1);

        // Alice approves (seq 100), then submits RequestChanges (seq 200), then seq 200 is dismissed.
        gate.record_review_for_current_generation(review(
            "rev-100",
            42,
            "alice",
            sha1.clone(),
            ReviewVerdict::Approve,
            100,
        ))
        .unwrap();
        gate.record_review_for_current_generation(review(
            "rev-200",
            42,
            "alice",
            sha1.clone(),
            ReviewVerdict::RequestChanges,
            200,
        ))
        .unwrap();
        assert!(
            gate.dismiss_review(&ReviewId::new("rev-200").unwrap())
                .unwrap()
        );

        // Older approval (seq 100 <= 200) MUST NOT be resurrected.
        assert!(matches!(
            gate.evaluate(),
            ReviewGateDecision::Locked { ref reasons, .. }
                if reasons == &vec![ReviewGateBlockReason::InsufficientApprovals {
                    current: 0,
                    required: 1,
                }]
        ));

        // Same when a reviewer submits two approvals and the newer one is dismissed.
        gate.record_review_for_current_generation(review(
            "rev-300",
            42,
            "alice",
            sha1.clone(),
            ReviewVerdict::Approve,
            300,
        ))
        .unwrap();
        gate.record_review_for_current_generation(review(
            "rev-400",
            42,
            "alice",
            sha1.clone(),
            ReviewVerdict::Approve,
            400,
        ))
        .unwrap();
        assert!(
            gate.dismiss_review(&ReviewId::new("rev-400").unwrap())
                .unwrap()
        );
        assert!(matches!(gate.evaluate(), ReviewGateDecision::Locked { .. }));

        // Even an already-dismissed Comment entry (seq 500) suppresses earlier approvals,
        // while a fresh subsequent approval (seq 600 > 500) unlocks cleanly.
        gate.record_review_for_current_generation(review(
            "rev-450",
            42,
            "alice",
            sha1.clone(),
            ReviewVerdict::Approve,
            450,
        ))
        .unwrap();
        gate.record_review_for_current_generation(review(
            "rev-500",
            42,
            "alice",
            sha1.clone(),
            ReviewVerdict::Comment,
            500,
        ))
        .unwrap();
        assert!(
            gate.dismiss_review(&ReviewId::new("rev-500").unwrap())
                .unwrap()
        );
        assert!(matches!(gate.evaluate(), ReviewGateDecision::Locked { .. }));

        gate.record_review_for_current_generation(review(
            "rev-600",
            42,
            "alice",
            sha1,
            ReviewVerdict::Approve,
            600,
        ))
        .unwrap();
        assert!(matches!(
            gate.evaluate(),
            ReviewGateDecision::Unlocked {
                valid_approvals: 1,
                ..
            }
        ));
    }
}
