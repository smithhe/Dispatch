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
    #[error("duplicate review ID: {0}")]
    DuplicateReviewId(ReviewId),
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
    #[error("review gate head_history must be non-empty and end with head_sha")]
    InvalidHeadHistory,
    #[error("review gate epoch metadata does not match recorded reviews and head_history")]
    InvalidReviewEpochMetadata,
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
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ReviewGateError::EmptyIdentity { field });
    }
    Ok(trimmed.to_ascii_lowercase())
}

#[derive(Deserialize)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ApprovalHeadStatus {
    /// Approval targeted the active `head_sha` at submission on that commit's first visit.
    ActiveHead { epoch: usize },
    /// Approval arrived before `commit_sha` entered `head_history` and bound on first `advance_head`.
    BackfilledHead { epoch: usize },
    /// Approval arrived for an untracked commit not yet in `head_history`.
    PendingUntracked,
}

impl ApprovalHeadStatus {
    const fn resolved_epoch(self) -> Option<usize> {
        match self {
            Self::ActiveHead { epoch } | Self::BackfilledHead { epoch } => Some(epoch),
            Self::PendingUntracked => None,
        }
    }
}

#[derive(Deserialize)]
struct RawReviewGate {
    pr: PullRequestRef,
    author: String,
    head_sha: GitCommitSha,
    #[serde(default)]
    head_history: Vec<GitCommitSha>,
    policy: ReviewPolicy,
    #[serde(default)]
    reviews: Vec<ReviewRecord>,
    #[serde(default)]
    head_targeted_approvals: Option<BTreeMap<ReviewId, ApprovalHeadStatus>>,
    #[serde(default)]
    request_changes_epochs: Option<BTreeMap<ReviewId, Option<usize>>>,
}

/// SHA-bound pull-request review-gate state machine.
///
/// Invariants:
/// - Every review must belong to `self.pr`; reviews from another PR sharing the same head commit
///   are rejected.
/// - The PR `author` cannot approve or request changes on their own PR; reviewer identities are
///   normalized case-insensitively so casing variants cannot inflate approval counts.
/// - Approvals are bound strictly to `head_sha`. Advancing `head_sha` immediately invalidates
///   approvals recorded against older commits without erasing audit history.
/// - `RequestChanges` is sticky across commits: a reviewer's objections remain blocking until
///   that reviewer submits a single `Approve` that clears *every* recorded `RequestChanges` from
///   that reviewer (strictly newer `submitted_seq`, bound to a commit's first visit as active
///   head at an equal or later head epoch). Subsequent pushes turn that cleared approval into a
///   stale approval rather than resurrecting cleared objections. Late stale approvals, revisited
///   revert SHAs without unambiguous submission provenance, multi-head legacy snapshots missing
///   epoch metadata, and untracked `RequestChanges` commits all fail closed.
/// - Missing or stale verdicts can never unlock merge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawReviewGate")]
pub struct ReviewGate {
    pr: PullRequestRef,
    author: String,
    head_sha: GitCommitSha,
    head_history: Vec<GitCommitSha>,
    policy: ReviewPolicy,
    reviews: Vec<ReviewRecord>,
    head_targeted_approvals: BTreeMap<ReviewId, ApprovalHeadStatus>,
    request_changes_epochs: BTreeMap<ReviewId, Option<usize>>,
}

impl TryFrom<RawReviewGate> for ReviewGate {
    type Error = ReviewGateError;

    fn try_from(raw: RawReviewGate) -> Result<Self, Self::Error> {
        let head_history = if raw.head_history.is_empty() {
            vec![raw.head_sha.clone()]
        } else {
            if raw.head_history.last() != Some(&raw.head_sha)
                || raw.head_history.windows(2).any(|pair| pair[0] == pair[1])
            {
                return Err(ReviewGateError::InvalidHeadHistory);
            }
            raw.head_history
        };
        let mut gate = Self::new(raw.pr, raw.author, raw.head_sha, raw.policy)?;
        gate.head_history = head_history;
        for review in raw.reviews {
            gate.record_review(review)?;
        }
        let reviews_by_id: BTreeMap<&ReviewId, &ReviewRecord> = gate
            .reviews
            .iter()
            .map(|record| (&record.id, record))
            .collect();

        match (raw.head_targeted_approvals, raw.request_changes_epochs) {
            (Some(_), None) | (None, Some(_)) => {
                return Err(ReviewGateError::InvalidReviewEpochMetadata);
            }
            (None, None) => {
                // Legacy/minimal payloads omitting both epoch maps only have unambiguous
                // head-targeting provenance on a single-commit history; on multi-head histories,
                // keep only unambiguous `PendingUntracked` approvals for commits not yet in
                // `head_history` and fail closed for all approvals targeting tracked commits.
                if gate.head_history.len() > 1 {
                    gate.head_targeted_approvals
                        .retain(|_, status| matches!(status, ApprovalHeadStatus::PendingUntracked));
                }
            }
            (Some(supplied_approvals), Some(supplied_rc_epochs)) => {
                for (review_id, status) in &supplied_approvals {
                    let Some(record) = reviews_by_id.get(review_id) else {
                        return Err(ReviewGateError::InvalidReviewEpochMetadata);
                    };
                    if record.verdict != ReviewVerdict::Approve {
                        return Err(ReviewGateError::InvalidReviewEpochMetadata);
                    }
                    match status {
                        ApprovalHeadStatus::ActiveHead { epoch }
                        | ApprovalHeadStatus::BackfilledHead { epoch } => {
                            if gate
                                .head_history
                                .iter()
                                .position(|h| h == &record.commit_sha)
                                != Some(*epoch)
                            {
                                return Err(ReviewGateError::InvalidReviewEpochMetadata);
                            }
                        }
                        ApprovalHeadStatus::PendingUntracked => {
                            if gate.head_history.contains(&record.commit_sha) {
                                return Err(ReviewGateError::InvalidReviewEpochMetadata);
                            }
                        }
                    }
                }

                let mut rc_count = 0usize;
                for record in &gate.reviews {
                    if record.verdict == ReviewVerdict::RequestChanges {
                        rc_count += 1;
                        if !supplied_rc_epochs.contains_key(&record.id) {
                            return Err(ReviewGateError::InvalidReviewEpochMetadata);
                        }
                    }
                }
                if supplied_rc_epochs.len() != rc_count {
                    return Err(ReviewGateError::InvalidReviewEpochMetadata);
                }
                for (review_id, maybe_epoch) in &supplied_rc_epochs {
                    let Some(record) = reviews_by_id.get(review_id) else {
                        return Err(ReviewGateError::InvalidReviewEpochMetadata);
                    };
                    if record.verdict != ReviewVerdict::RequestChanges {
                        return Err(ReviewGateError::InvalidReviewEpochMetadata);
                    }
                    match maybe_epoch {
                        Some(epoch) => {
                            if gate.head_history.get(*epoch) != Some(&record.commit_sha) {
                                return Err(ReviewGateError::InvalidReviewEpochMetadata);
                            }
                        }
                        None => {
                            if gate.head_history.contains(&record.commit_sha) {
                                return Err(ReviewGateError::InvalidReviewEpochMetadata);
                            }
                        }
                    }
                }

                // Enforce append-order epoch chronology starting from `min_current_epoch = 0`
                // (`head_history[0]` always exists before any review is recorded):
                // - `ActiveHead` epochs must be monotonically non-decreasing.
                // - `BackfilledHead` epochs must strictly exceed `min_current_epoch` (rejecting
                //   unreachable `BackfilledHead { epoch: 0 }` and any commit already tracked).
                // - Omitted `Approve` records only arise on multi-head histories when `commit_sha`
                //   is already present in `head_history` (live stale/revisited approval or
                //   re-serialized legacy multi-head gate), so single-head omitted approvals are
                //   rejected. We track `max_legacy_len`, an upper bound on the length `L` of any
                //   hypothetical multi-head legacy prefix (`L >= 2`):
                //   - `ActiveHead` cannot survive legacy multi-head import (`max_legacy_len = 0`).
                //   - `BackfilledHead { epoch }` requires `commit_sha` untracked at import (`L <= epoch`).
                //   - `RequestChanges` with `Some(rc_epoch)` that recurs later at `next_occ`
                //     requires `L <= next_occ`.
                //   - Any omitted `Approve` with `max_legacy_len <= 1 || first_pos >= max_legacy_len`
                //     must come from live `record_review()` (where `seen_earlier` requires
                //     `current_epoch >= first_pos + 1`), so we require
                //     `first_pos + 1 < head_history.len()`, advance `min_current_epoch` to at
                //     least `first_pos + 1`, and set `max_legacy_len = 0`; otherwise we advance
                //     `min_current_epoch` to `first_pos.max(1)` to preserve legacy multi-head
                //     round-trips.
                // - `RequestChanges` epochs cannot regress below the latest visit to `commit_sha`
                //   already present in `head_history[..=min_current_epoch]`, and non-first-visit
                //   `RequestChanges` epochs advance `min_current_epoch`.
                let mut min_current_epoch: usize = 0;
                let mut max_legacy_len: usize = gate.head_history.len();
                for record in &gate.reviews {
                    match record.verdict {
                        ReviewVerdict::Approve => {
                            if let Some(status) = supplied_approvals.get(&record.id) {
                                match status {
                                    ApprovalHeadStatus::ActiveHead { epoch } => {
                                        if *epoch < min_current_epoch {
                                            return Err(
                                                ReviewGateError::InvalidReviewEpochMetadata,
                                            );
                                        }
                                        min_current_epoch = *epoch;
                                        max_legacy_len = 0;
                                    }
                                    ApprovalHeadStatus::BackfilledHead { epoch } => {
                                        if *epoch <= min_current_epoch {
                                            return Err(
                                                ReviewGateError::InvalidReviewEpochMetadata,
                                            );
                                        }
                                        max_legacy_len = max_legacy_len.min(*epoch);
                                    }
                                    ApprovalHeadStatus::PendingUntracked => {}
                                }
                            } else {
                                if gate.head_history.len() == 1 {
                                    return Err(ReviewGateError::InvalidReviewEpochMetadata);
                                }
                                let Some(first_pos) = gate
                                    .head_history
                                    .iter()
                                    .position(|h| h == &record.commit_sha)
                                else {
                                    return Err(ReviewGateError::InvalidReviewEpochMetadata);
                                };
                                if max_legacy_len <= 1 || first_pos >= max_legacy_len {
                                    let next_epoch = first_pos + 1;
                                    if next_epoch >= gate.head_history.len() {
                                        return Err(ReviewGateError::InvalidReviewEpochMetadata);
                                    }
                                    min_current_epoch = min_current_epoch.max(next_epoch);
                                    max_legacy_len = 0;
                                } else {
                                    min_current_epoch = min_current_epoch.max(first_pos.max(1));
                                }
                            }
                        }
                        ReviewVerdict::RequestChanges => {
                            if let Some(Some(rc_epoch)) = supplied_rc_epochs.get(&record.id) {
                                if let Some(latest_at_min) = gate.head_history[..=min_current_epoch]
                                    .iter()
                                    .rposition(|h| h == &record.commit_sha)
                                    && *rc_epoch < latest_at_min
                                {
                                    return Err(ReviewGateError::InvalidReviewEpochMetadata);
                                }
                                if let Some(next_offset) = gate.head_history[*rc_epoch + 1..]
                                    .iter()
                                    .position(|h| h == &record.commit_sha)
                                {
                                    max_legacy_len =
                                        max_legacy_len.min(*rc_epoch + 1 + next_offset);
                                }
                                let first_pos = gate
                                    .head_history
                                    .iter()
                                    .position(|h| h == &record.commit_sha);
                                if first_pos != Some(*rc_epoch) {
                                    min_current_epoch = min_current_epoch.max(*rc_epoch);
                                }
                            }
                        }
                        ReviewVerdict::Comment => {}
                    }
                }

                gate.head_targeted_approvals = supplied_approvals;
                gate.request_changes_epochs = supplied_rc_epochs;
            }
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
            head_history,
            policy,
            reviews: Vec::new(),
            head_targeted_approvals: BTreeMap::new(),
            request_changes_epochs: BTreeMap::new(),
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

    pub fn head_history(&self) -> &[GitCommitSha] {
        &self.head_history
    }

    pub const fn policy(&self) -> ReviewPolicy {
        self.policy
    }

    pub fn reviews(&self) -> &[ReviewRecord] {
        &self.reviews
    }

    /// Updates the pull request's head commit SHA, making any approvals for prior commits stale.
    /// Sticky `RequestChanges` verdicts remain active until cleared by a newer approval that
    /// targeted the active head at an equal or later head epoch. Returns `true` when the head SHA
    /// actually changed.
    pub fn advance_head(&mut self, new_head_sha: GitCommitSha) -> bool {
        if self.head_sha == new_head_sha {
            return false;
        }
        self.head_sha = new_head_sha.clone();
        self.head_history.push(new_head_sha);
        let new_epoch = self.head_history.len() - 1;
        for review in &self.reviews {
            if review.commit_sha != self.head_sha {
                continue;
            }
            match review.verdict {
                ReviewVerdict::RequestChanges => {
                    if matches!(self.request_changes_epochs.get(&review.id), Some(None)) {
                        self.request_changes_epochs
                            .insert(review.id.clone(), Some(new_epoch));
                    }
                }
                ReviewVerdict::Approve => {
                    if matches!(
                        self.head_targeted_approvals.get(&review.id),
                        Some(ApprovalHeadStatus::PendingUntracked)
                    ) {
                        self.head_targeted_approvals.insert(
                            review.id.clone(),
                            ApprovalHeadStatus::BackfilledHead { epoch: new_epoch },
                        );
                    }
                }
                ReviewVerdict::Comment => {}
            }
        }
        true
    }

    /// Appends a review verdict bound to `self.pr` and its exact commit SHA.
    pub fn record_review(&mut self, review: ReviewRecord) -> Result<(), ReviewGateError> {
        if review.pr != self.pr {
            return Err(ReviewGateError::PullRequestMismatch {
                review_id: review.id,
                expected: self.pr.clone(),
                actual: review.pr,
            });
        }
        if review.reviewer == self.author && review.verdict != ReviewVerdict::Comment {
            return Err(ReviewGateError::AuthorCannotReviewOwnPr {
                author: self.author.clone(),
                verdict: review.verdict,
            });
        }
        if self.reviews.iter().any(|existing| existing.id == review.id) {
            return Err(ReviewGateError::DuplicateReviewId(review.id));
        }
        if self.reviews.iter().any(|existing| {
            existing.reviewer == review.reviewer && existing.submitted_seq == review.submitted_seq
        }) {
            return Err(ReviewGateError::DuplicateSubmissionSequence {
                reviewer: review.reviewer,
                submitted_seq: review.submitted_seq,
            });
        }
        let current_epoch = self.head_history.len().saturating_sub(1);
        match review.verdict {
            ReviewVerdict::Approve => {
                let seen_earlier = self.head_history[..current_epoch].contains(&review.commit_sha);
                if review.commit_sha == self.head_sha {
                    if !seen_earlier {
                        self.head_targeted_approvals.insert(
                            review.id.clone(),
                            ApprovalHeadStatus::ActiveHead {
                                epoch: current_epoch,
                            },
                        );
                    }
                    // When `seen_earlier` is true (reverted to a previously visited SHA), we
                    // cannot distinguish a post-revert approval from a delayed stale approval
                    // targeting an earlier visit, so fail closed by omitting it.
                } else if !seen_earlier {
                    // Untracked future commit: keep pending until `advance_head` tracks it.
                    self.head_targeted_approvals
                        .insert(review.id.clone(), ApprovalHeadStatus::PendingUntracked);
                }
            }
            ReviewVerdict::RequestChanges => {
                let rc_epoch = if review.commit_sha == self.head_sha {
                    Some(current_epoch)
                } else {
                    self.head_history
                        .iter()
                        .rposition(|entry| entry == &review.commit_sha)
                };
                self.request_changes_epochs
                    .insert(review.id.clone(), rc_epoch);
            }
            ReviewVerdict::Comment => {}
        }
        self.reviews.push(review);
        Ok(())
    }

    /// Returns unique reviewer identities whose standing verdict is `Approve` bound to
    /// the current `head_sha` (with no unaddressed `RequestChanges`).
    pub fn active_approvers_for_head(&self) -> Vec<&str> {
        self.reviewer_standings()
            .into_iter()
            .filter_map(|(reviewer, standing)| {
                matches!(standing, ReviewerStanding::ApprovedOnHead).then_some(reviewer)
            })
            .collect()
    }

    /// Returns the latest unsuperseded approval records for reviewers whose standing is a stale
    /// approval on a commit other than `self.head_sha`.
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

    fn approval_clears_request_changes(&self, approve: &ReviewRecord, rc: &ReviewRecord) -> bool {
        if approve.submitted_seq <= rc.submitted_seq {
            return false;
        }
        let Some(app_epoch) = self
            .head_targeted_approvals
            .get(&approve.id)
            .copied()
            .and_then(ApprovalHeadStatus::resolved_epoch)
        else {
            return false;
        };
        let Some(Some(rc_epoch)) = self.request_changes_epochs.get(&rc.id) else {
            return false;
        };
        app_epoch >= *rc_epoch
    }

    /// Computes each non-author reviewer's standing strictly from `submitted_seq` and
    /// submission-time head epochs:
    /// - Every `RequestChanges` from a reviewer remains blocking until a single `Approve` from
    ///   that reviewer clears *all* of them (`submitted_seq > rc.submitted_seq` and
    ///   `app_epoch >= rc_epoch`).
    /// - Clearing approvals on `self.head_sha` yield `ApprovedOnHead`; clearing approvals on
    ///   other commits yield `StaleApproval` rather than resurrecting cleared objections.
    /// - Late stale approvals, revisited revert SHAs without unambiguous submission provenance,
    ///   and `RequestChanges` against untracked commits fail closed.
    fn reviewer_standings(&self) -> BTreeMap<&str, ReviewerStanding<'_>> {
        let mut by_reviewer: BTreeMap<&str, Vec<&ReviewRecord>> = BTreeMap::new();
        for review in &self.reviews {
            if review.reviewer == self.author || review.verdict == ReviewVerdict::Comment {
                continue;
            }
            by_reviewer
                .entry(review.reviewer.as_str())
                .or_default()
                .push(review);
        }

        let mut standings = BTreeMap::new();
        for (reviewer, records) in by_reviewer {
            let rcs: Vec<&ReviewRecord> = records
                .iter()
                .copied()
                .filter(|r| r.verdict == ReviewVerdict::RequestChanges)
                .collect();

            if !rcs.is_empty() {
                let has_clearing_head_approve = records.iter().any(|r| {
                    r.verdict == ReviewVerdict::Approve
                        && r.commit_sha == self.head_sha
                        && rcs
                            .iter()
                            .all(|rc| self.approval_clears_request_changes(r, rc))
                });
                if has_clearing_head_approve {
                    standings.insert(reviewer, ReviewerStanding::ApprovedOnHead);
                } else if let Some(cleared_stale) = records
                    .iter()
                    .filter(|r| {
                        r.verdict == ReviewVerdict::Approve
                            && r.commit_sha != self.head_sha
                            && rcs
                                .iter()
                                .all(|rc| self.approval_clears_request_changes(r, rc))
                    })
                    .max_by_key(|r| r.submitted_seq)
                    .copied()
                {
                    standings.insert(reviewer, ReviewerStanding::StaleApproval(cleared_stale));
                } else {
                    standings.insert(reviewer, ReviewerStanding::ChangesRequested);
                }
            } else if records
                .iter()
                .any(|r| r.verdict == ReviewVerdict::Approve && r.commit_sha == self.head_sha)
            {
                standings.insert(reviewer, ReviewerStanding::ApprovedOnHead);
            } else if let Some(stale) = records
                .iter()
                .filter(|r| r.verdict == ReviewVerdict::Approve)
                .max_by_key(|r| r.submitted_seq)
                .copied()
            {
                standings.insert(reviewer, ReviewerStanding::StaleApproval(stale));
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

        // Missing verdicts keep merge locked.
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

        // Comment alone never unlocks merge.
        gate.record_review(review(
            "rev_1",
            42,
            "reviewer_a",
            sha1.clone(),
            ReviewVerdict::Comment,
            1,
        ))
        .unwrap();
        assert!(gate.can_merge(&sha1).is_err());

        // Approval from a DIFFERENT PR sharing `sha1` is rejected.
        assert_eq!(
            gate.record_review(review(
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

        // Author self-approval is rejected (case-insensitively).
        assert_eq!(
            gate.record_review(review(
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

        // Approval bound to `sha1` unlocks merge for `sha1`.
        gate.record_review(review(
            "rev_2",
            42,
            "reviewer_a",
            sha1.clone(),
            ReviewVerdict::Approve,
            2,
        ))
        .unwrap();
        gate.can_merge(&sha1).expect("unlocked on sha1");

        // Advancing PR head to `sha2` immediately invalidates `sha1` approval!
        assert!(gate.advance_head(sha2.clone()));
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

        // Stale caller passing `sha1` hits explicit HeadShaMismatch.
        assert_eq!(
            gate.can_merge(&sha1),
            Err(ReviewGateError::HeadShaMismatch {
                expected: sha1.clone(),
                current: sha2.clone(),
            })
        );

        // Out-of-order approval arriving for old `sha1` still cannot unlock `sha2`.
        gate.record_review(review(
            "rev_3",
            42,
            "reviewer_b",
            sha1,
            ReviewVerdict::Approve,
            3,
        ))
        .unwrap();
        assert!(gate.can_merge(&sha2).is_err());

        // Fresh approval on `sha2` unlocks merge for `sha2`.
        gate.record_review(review(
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
        let mut gate = sample_gate(sha1.clone(), 1);

        // Bob requests changes on sha1 (seq 10).
        gate.record_review(review(
            "r1",
            42,
            "Bob",
            sha1.clone(),
            ReviewVerdict::RequestChanges,
            10,
        ))
        .unwrap();

        // Late-arriving older approval from Bob on sha1 (seq 5) MUST NOT overwrite seq 10!
        gate.record_review(review(
            "r2",
            42,
            "bob",
            sha1.clone(),
            ReviewVerdict::Approve,
            5,
        ))
        .unwrap();
        assert!(gate.can_merge(&sha1).is_err());

        // Author pushes sha2 and Alice approves sha2 — Bob's RequestChanges STILL blocks merge!
        gate.advance_head(sha2.clone());
        gate.record_review(review(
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

        // A newer Approve from Bob on OLD `sha1` (seq 12) MUST NOT clear Bob's sticky RequestChanges!
        gate.record_review(review("r3b", 42, "bob", sha1, ReviewVerdict::Approve, 12))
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

        // Duplicate submitted_seq for the same reviewer is rejected rather than arrival-order tied.
        assert_eq!(
            gate.record_review(review(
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

        // Bob re-reviews and approves on `sha2` (seq 13) -> clears block and unlocks merge.
        gate.record_review(review(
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

        // Pushing a later `sha3` demotes Bob's cleared `sha2` approval to StaleApproval rather
        // than resurrecting his already-cleared `sha1` RequestChanges!
        let sha3 = sha('e');
        gate.advance_head(sha3.clone());
        assert_eq!(gate.stale_approvals().len(), 2);
        assert_eq!(
            gate.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha3.clone(),
                reasons: vec![
                    ReviewGateBlockReason::InsufficientApprovals {
                        current: 0,
                        required: 1,
                    },
                    ReviewGateBlockReason::StaleApprovalsOnly { stale_count: 2 },
                ],
            }
        );
        // Alice approving `sha3` unlocks merge because Bob's `sha1` RequestChanges stayed cleared.
        gate.record_review(review(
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
    fn case_variants_do_not_inflate_approvals_and_superseded_approvals_are_not_stale() {
        let sha1 = sha('c');
        let sha2 = sha('d');
        let mut gate = sample_gate(sha1.clone(), 2);

        // "Alice" and "alice" normalize to the same reviewer and count once.
        gate.record_review(review(
            "r1",
            42,
            "Alice",
            sha1.clone(),
            ReviewVerdict::Approve,
            1,
        ))
        .unwrap();
        gate.record_review(review(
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

        // Alice then requests changes on sha1 (superseding her prior sha1 approval).
        gate.record_review(review(
            "r3",
            42,
            "ALICE",
            sha1.clone(),
            ReviewVerdict::RequestChanges,
            3,
        ))
        .unwrap();
        gate.advance_head(sha2);
        // Superseded approval on sha1 must NOT be reported as a stale approval.
        assert!(gate.stale_approvals().is_empty());
    }

    #[test]
    fn deserialization_validates_pr_policy_seq_and_roundtrips() {
        let bad_pr = r#"{"repository":"acme/dispatch","number":0}"#;
        assert!(serde_json::from_str::<PullRequestRef>(bad_pr).is_err());

        let bad_policy = r#"{"required_approvals":0,"block_on_request_changes":true}"#;
        assert!(serde_json::from_str::<ReviewPolicy>(bad_policy).is_err());

        let sha1 = sha('f');
        // Missing `policy` field fails closed instead of silently downgrading to default.
        let missing_policy_gate = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "reviews": []
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&missing_policy_gate).is_err());

        let dup_gate = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"r1","pr":{{"repository":"acme/dispatch","number":1}},"reviewer":"alice","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":1}},
                    {{"id":"r1","pr":{{"repository":"acme/dispatch","number":1}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":2}}
                ]
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&dup_gate).is_err());

        // Valid ReviewGate round-trips cleanly.
        let mut gate = sample_gate(sha1.clone(), 1);
        gate.record_review(review("r_ok", 42, "alice", sha1, ReviewVerdict::Approve, 1))
            .unwrap();
        let serialized = serde_json::to_string(&gate).expect("serialize gate");
        let roundtripped: ReviewGate = serde_json::from_str(&serialized).expect("roundtrip gate");
        assert_eq!(roundtripped, gate);
    }

    #[test]
    fn same_head_approval_stays_cleared_across_subsequent_head_advance() {
        let sha1 = sha('1');
        let sha2 = sha('2');
        let mut gate = sample_gate(sha1.clone(), 1);

        // Bob requests changes on sha1, then approves sha1 while sha1 is still active head.
        gate.record_review(review(
            "rc1",
            42,
            "bob",
            sha1.clone(),
            ReviewVerdict::RequestChanges,
            1,
        ))
        .unwrap();
        gate.record_review(review(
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

        // Advancing head to sha2 demotes Bob's cleared approval to StaleApproval rather than
        // resurrecting his cleared RequestChanges.
        gate.advance_head(sha2.clone());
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

        // Round-tripping preserves the cleared same-head approval epoch.
        let encoded = serde_json::to_string(&gate).expect("serialize");
        let mut decoded: ReviewGate = serde_json::from_str(&encoded).expect("deserialize");
        assert_eq!(decoded, gate);

        decoded
            .record_review(review(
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

        // Bob requests changes on sha1; PR advances sha1 -> sha2 -> sha3.
        gate.record_review(review(
            "rc1",
            42,
            "bob",
            sha1,
            ReviewVerdict::RequestChanges,
            1,
        ))
        .unwrap();
        gate.advance_head(sha2.clone());
        gate.advance_head(sha3.clone());

        // Late stale Approve targeting intermediate sha2 while head is already sha3 MUST NOT clear.
        gate.record_review(review(
            "stale_app",
            42,
            "bob",
            sha2,
            ReviewVerdict::Approve,
            2,
        ))
        .unwrap();
        gate.record_review(review(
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
    fn untracked_request_changes_fails_closed_until_tracked_and_reapproved() {
        let sha1 = sha('1');
        let sha2 = sha('2');
        let sha_untracked = sha('9');
        let mut gate = sample_gate(sha1.clone(), 1);
        gate.advance_head(sha2.clone());

        // Out-of-order RequestChanges for a commit not yet in head_history fails closed.
        gate.record_review(review(
            "rc_untracked",
            42,
            "bob",
            sha_untracked.clone(),
            ReviewVerdict::RequestChanges,
            1,
        ))
        .unwrap();
        gate.record_review(review(
            "bob_stale_sha1",
            42,
            "bob",
            sha1,
            ReviewVerdict::Approve,
            2,
        ))
        .unwrap();
        gate.record_review(review(
            "bob_sha2",
            42,
            "bob",
            sha2.clone(),
            ReviewVerdict::Approve,
            3,
        ))
        .unwrap();
        gate.record_review(review(
            "alice_sha2",
            42,
            "alice",
            sha2.clone(),
            ReviewVerdict::Approve,
            4,
        ))
        .unwrap();
        assert_eq!(
            gate.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha2,
                reasons: vec![ReviewGateBlockReason::ChangesRequested {
                    reviewers: vec!["bob".to_string()],
                }],
            }
        );

        // Once advance_head tracks sha_untracked, prior sha2 approval still cannot clear it,
        // while a fresh approval targeting sha_untracked clears and unlocks merge.
        gate.advance_head(sha_untracked.clone());
        assert!(gate.can_merge(&sha_untracked).is_err());

        gate.record_review(review(
            "bob_sha_untracked",
            42,
            "bob",
            sha_untracked.clone(),
            ReviewVerdict::Approve,
            5,
        ))
        .unwrap();
        gate.can_merge(&sha_untracked)
            .expect("fresh approval on tracked head clears previously untracked RequestChanges");
    }

    #[test]
    fn revert_to_earlier_head_preserves_submission_epoch_ordering_and_rejects_forged_epochs() {
        let sha1 = sha('a');
        let sha2 = sha('b');
        let mut gate = sample_gate(sha1.clone(), 1);

        gate.record_review(review(
            "rc1",
            42,
            "bob",
            sha1.clone(),
            ReviewVerdict::RequestChanges,
            1,
        ))
        .unwrap();
        gate.advance_head(sha2.clone());
        gate.record_review(review(
            "app_sha2",
            42,
            "bob",
            sha2.clone(),
            ReviewVerdict::Approve,
            2,
        ))
        .unwrap();
        // Revert back to sha1: submission epochs keep RC(epoch 0) cleared by Approve(epoch 1).
        gate.advance_head(sha1.clone());
        gate.record_review(review(
            "alice_reverted",
            42,
            "alice",
            sha1.clone(),
            ReviewVerdict::Approve,
            3,
        ))
        .unwrap();
        gate.can_merge(&sha1)
            .expect("revert to sha1 does not resurrect epoch-0 RequestChanges");

        // Crafted JSON forging an approval epoch that mismatches head_history must fail closed.
        let forged = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha2}",
                "head_history": ["{sha1}", "{sha2}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"app_bad","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":2}}
                ],
                "head_targeted_approvals": {{"app_bad": {{"kind":"active_head","epoch":1}}}},
                "request_changes_epochs": {{}}
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&forged).is_err());

        // Partial epoch metadata (only one of the two maps supplied) must be rejected.
        let partial_meta = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha1}",
                "head_history": ["{sha1}", "{sha2}", "{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"rc_sha2","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha2}","verdict":"REQUEST_CHANGES","submitted_seq":1}},
                    {{"id":"app_sha1","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":2}}
                ],
                "request_changes_epochs": {{"rc_sha2": 1}}
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&partial_meta).is_err());

        // Reassigning an approval to the second occurrence of a repeated SHA in `head_history`
        // or decreasing `ActiveHead` epochs in `reviews` append order must be rejected.
        let repeated_sha_forged = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha1}",
                "head_history": ["{sha1}", "{sha2}", "{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"rc_sha2","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha2}","verdict":"REQUEST_CHANGES","submitted_seq":1}},
                    {{"id":"app_sha1","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":2}}
                ],
                "head_targeted_approvals": {{"app_sha1": {{"kind":"active_head","epoch":2}}}},
                "request_changes_epochs": {{"rc_sha2": 1}}
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&repeated_sha_forged).is_err());

        let decreasing_epochs = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha2}",
                "head_history": ["{sha1}", "{sha2}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"app2","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"alice","commit_sha":"{sha2}","verdict":"APPROVE","submitted_seq":1}},
                    {{"id":"app1","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":2}}
                ],
                "head_targeted_approvals": {{
                    "app2": {{"kind":"active_head","epoch":1}},
                    "app1": {{"kind":"active_head","epoch":0}}
                }},
                "request_changes_epochs": {{}}
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&decreasing_epochs).is_err());

        // Deleting an earlier `ActiveHead` entry (omitting `app_sha2`) cannot erase the epoch
        // floor to forge a later repeated-SHA `Approve(sha1)` as `ActiveHead { epoch: 0 }`.
        let omitted_floor_forged = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha1}",
                "head_history": ["{sha1}", "{sha2}", "{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"app_sha2","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"alice","commit_sha":"{sha2}","verdict":"APPROVE","submitted_seq":2}},
                    {{"id":"rc_sha1","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"REQUEST_CHANGES","submitted_seq":1}},
                    {{"id":"app_sha1","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":3}}
                ],
                "head_targeted_approvals": {{
                    "app_sha1": {{"kind":"active_head","epoch":0}}
                }},
                "request_changes_epochs": {{"rc_sha1": 0}}
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&omitted_floor_forged).is_err());

        // Omitted `Approve` targeting `head_history[0]` (`first_pos == 0`) must still advance the
        // floor to >= 1 on multi-head histories (closing epoch-0 forgery on `[A, B, A]`), and
        // omitted approvals on single-head `[A]` must be rejected outright.
        let omitted_epoch_zero_forged = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha1}",
                "head_history": ["{sha1}", "{sha2}", "{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"app_sha1_omitted","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"alice","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":2}},
                    {{"id":"rc_sha1","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"REQUEST_CHANGES","submitted_seq":1}},
                    {{"id":"app_sha1_forged","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":3}}
                ],
                "head_targeted_approvals": {{
                    "app_sha1_forged": {{"kind":"active_head","epoch":0}}
                }},
                "request_changes_epochs": {{"rc_sha1": 0}}
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&omitted_epoch_zero_forged).is_err());

        let single_head_omitted = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha1}",
                "head_history": ["{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"app_only","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":1}}
                ],
                "head_targeted_approvals": {{}},
                "request_changes_epochs": {{}}
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&single_head_omitted).is_err());

        // Once an `ActiveHead` entry has appeared in `reviews`, any later omitted approval came
        // from live `record_review()` (requiring `current_epoch >= first_pos + 1`), so forging
        // `ActiveHead { epoch: first_pos }` after it (or omitting an approval on the final
        // non-revisited tip commit) must be rejected.
        let post_active_omitted_forged = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha1}",
                "head_history": ["{sha1}", "{sha2}", "{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"app_alice_a","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"alice","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":1}},
                    {{"id":"rc_bob_b","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha2}","verdict":"REQUEST_CHANGES","submitted_seq":1}},
                    {{"id":"app_carol_b_omitted","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"carol","commit_sha":"{sha2}","verdict":"APPROVE","submitted_seq":1}},
                    {{"id":"app_bob_b_forged","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha2}","verdict":"APPROVE","submitted_seq":2}}
                ],
                "head_targeted_approvals": {{
                    "app_alice_a": {{"kind":"active_head","epoch":0}},
                    "app_bob_b_forged": {{"kind":"active_head","epoch":1}}
                }},
                "request_changes_epochs": {{"rc_bob_b": 1}}
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&post_active_omitted_forged).is_err());

        let post_active_omitted_tip = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha2}",
                "head_history": ["{sha1}", "{sha2}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"app_alice_a","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"alice","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":1}},
                    {{"id":"app_bob_b_omitted","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha2}","verdict":"APPROVE","submitted_seq":1}}
                ],
                "head_targeted_approvals": {{
                    "app_alice_a": {{"kind":"active_head","epoch":0}}
                }},
                "request_changes_epochs": {{}}
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&post_active_omitted_tip).is_err());

        // `BackfilledHead { epoch: 1 }` rules out any multi-head legacy prefix (`L >= 2`), so
        // a subsequent omitted approval on `sha2` must enforce the live `first_pos + 1` floor.
        let backfilled_bounds_legacy_forged = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha2}",
                "head_history": ["{sha1}", "{sha2}", "{sha1}", "{sha2}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"app_alice_b","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"alice","commit_sha":"{sha2}","verdict":"APPROVE","submitted_seq":1}},
                    {{"id":"rc_bob_b","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha2}","verdict":"REQUEST_CHANGES","submitted_seq":1}},
                    {{"id":"app_carol_b_omitted","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"carol","commit_sha":"{sha2}","verdict":"APPROVE","submitted_seq":1}},
                    {{"id":"app_bob_b_forged","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha2}","verdict":"APPROVE","submitted_seq":2}}
                ],
                "head_targeted_approvals": {{
                    "app_alice_b": {{"kind":"backfilled_head","epoch":1}},
                    "app_bob_b_forged": {{"kind":"active_head","epoch":1}}
                }},
                "request_changes_epochs": {{"rc_bob_b": 1}}
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&backfilled_bounds_legacy_forged).is_err());

        let backfilled_bounds_rc_forged = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha1}",
                "head_history": ["{sha1}", "{sha2}", "{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"app_bob_b","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha2}","verdict":"APPROVE","submitted_seq":2}},
                    {{"id":"app_carol_b_omitted","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"carol","commit_sha":"{sha2}","verdict":"APPROVE","submitted_seq":1}},
                    {{"id":"rc_bob_a","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"REQUEST_CHANGES","submitted_seq":1}},
                    {{"id":"app_alice_a_omitted","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"alice","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":1}}
                ],
                "head_targeted_approvals": {{
                    "app_bob_b": {{"kind":"backfilled_head","epoch":1}}
                }},
                "request_changes_epochs": {{"rc_bob_a": 0}}
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&backfilled_bounds_rc_forged).is_err());

        // Non-final `RequestChanges` `rc_alice_a: 0` on `[A, B, A, C, A]` bounds `max_legacy_len <= 2`,
        // so a later omitted `Approve(C)` at `first_pos = 3` is proven live (`min_current_epoch = 4`)
        // and rejects a subsequent forged `ActiveHead { epoch: 3 }`.
        let sha_mid_c = sha('e');
        let non_final_rc_bounds_legacy = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha1}",
                "head_history": ["{sha1}", "{sha2}", "{sha1}", "{sha_mid_c}", "{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"rc_alice_a","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"alice","commit_sha":"{sha1}","verdict":"REQUEST_CHANGES","submitted_seq":1}},
                    {{"id":"app_c_omitted","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"carol","commit_sha":"{sha_mid_c}","verdict":"APPROVE","submitted_seq":1}},
                    {{"id":"app_alice_c_forged","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"alice","commit_sha":"{sha_mid_c}","verdict":"APPROVE","submitted_seq":2}}
                ],
                "head_targeted_approvals": {{
                    "app_alice_c_forged": {{"kind":"active_head","epoch":3}}
                }},
                "request_changes_epochs": {{"rc_alice_a": 0}}
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&non_final_rc_bounds_legacy).is_err());

        // Unreachable `BackfilledHead { epoch: 0 }` must be rejected because `head_history[0]`
        // always exists before any review can be recorded.
        let backfilled_epoch_zero = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha1}",
                "head_history": ["{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"app0","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":1}}
                ],
                "head_targeted_approvals": {{
                    "app0": {{"kind":"backfilled_head","epoch":0}}
                }},
                "request_changes_epochs": {{}}
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&backfilled_epoch_zero).is_err());

        // Legacy multi-head payload omitting both epoch maps retains unambiguous `PendingUntracked`
        // approvals for commits not yet in `head_history` so a subsequent `advance_head` backfills
        // them cleanly, while re-serialization round-trips cleanly.
        let sha_future = sha('d');
        let legacy_pending = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha2}",
                "head_history": ["{sha1}", "{sha2}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"app_b_legacy","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"alice","commit_sha":"{sha2}","verdict":"APPROVE","submitted_seq":1}},
                    {{"id":"rc_b","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha2}","verdict":"REQUEST_CHANGES","submitted_seq":1}},
                    {{"id":"app_c","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha_future}","verdict":"APPROVE","submitted_seq":2}}
                ]
            }}"#
        );
        let mut decoded_legacy_pending: ReviewGate = serde_json::from_str(&legacy_pending)
            .expect("valid legacy payload with future approve");
        assert!(decoded_legacy_pending.can_merge(&sha2).is_err());
        decoded_legacy_pending.advance_head(sha_future.clone());
        decoded_legacy_pending
            .can_merge(&sha_future)
            .expect("retained PendingUntracked backfills on advance_head");
        let reencoded =
            serde_json::to_string(&decoded_legacy_pending).expect("re-serialize legacy gate");
        let redecoded: ReviewGate =
            serde_json::from_str(&reencoded).expect("re-deserialize legacy gate");
        assert_eq!(redecoded, decoded_legacy_pending);

        // Legacy multi-head payload omitting epoch metadata on a revert history MUST fail closed
        // instead of promoting stale `Approve(sha1)` to epoch 2 to clear `RequestChanges(sha2)`.
        let legacy_revert = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha1}",
                "head_history": ["{sha1}", "{sha2}", "{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"rc_sha2","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha2}","verdict":"REQUEST_CHANGES","submitted_seq":1}},
                    {{"id":"app_sha1","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":2}}
                ]
            }}"#
        );
        let decoded_legacy_revert: ReviewGate =
            serde_json::from_str(&legacy_revert).expect("valid legacy payload");
        let legacy_revert_reencoded =
            serde_json::to_string(&decoded_legacy_revert).expect("re-serialize legacy revert");
        let legacy_revert_redecoded: ReviewGate = serde_json::from_str(&legacy_revert_reencoded)
            .expect("re-serialized legacy revert gate round-trips cleanly");
        assert_eq!(legacy_revert_redecoded, decoded_legacy_revert);
        assert_eq!(
            decoded_legacy_revert.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha1.clone(),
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

        // Live delayed-arrival race on revert (`sha1 -> sha2 -> sha1`): a delayed `Approve(sha1)`
        // arriving after reverting to `sha1` MUST NOT clear `RequestChanges(sha2)`.
        let mut live_revert = sample_gate(sha1.clone(), 1);
        live_revert.advance_head(sha2.clone());
        live_revert
            .record_review(review(
                "rc_on_sha2",
                42,
                "bob",
                sha2.clone(),
                ReviewVerdict::RequestChanges,
                1,
            ))
            .unwrap();
        live_revert.advance_head(sha1.clone());
        live_revert
            .record_review(review(
                "delayed_sha1_app",
                42,
                "bob",
                sha1.clone(),
                ReviewVerdict::Approve,
                2,
            ))
            .unwrap();
        assert_eq!(
            live_revert.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha1.clone(),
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

        // Legacy payload omitting epoch metadata fails closed for stale intermediate approval.
        let sha3 = sha('c');
        let legacy_stale = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":42}},
                "author": "author_agent",
                "head_sha": "{sha3}",
                "head_history": ["{sha1}", "{sha2}", "{sha3}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{"id":"rc1","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"REQUEST_CHANGES","submitted_seq":1}},
                    {{"id":"app_mid","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"bob","commit_sha":"{sha2}","verdict":"APPROVE","submitted_seq":2}},
                    {{"id":"app_tip","pr":{{"repository":"acme/dispatch","number":42}},"reviewer":"alice","commit_sha":"{sha3}","verdict":"APPROVE","submitted_seq":3}}
                ]
            }}"#
        );
        let decoded_legacy: ReviewGate =
            serde_json::from_str(&legacy_stale).expect("valid legacy payload");
        assert_eq!(
            decoded_legacy.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha3,
                reasons: vec![ReviewGateBlockReason::ChangesRequested {
                    reviewers: vec!["bob".to_string()],
                }],
            }
        );
    }

    #[test]
    fn multi_request_changes_cannot_be_bypassed_and_head_approval_is_not_misclassified_stale() {
        let sha1 = sha('1');
        let sha2 = sha('2');
        let sha_untracked = sha('9');

        // 1. Newer tracked RC + Approve cannot mask an earlier untracked RC from the same reviewer.
        let mut gate = sample_gate(sha1.clone(), 1);
        gate.advance_head(sha2.clone());
        gate.record_review(review(
            "rc_untracked",
            42,
            "bob",
            sha_untracked,
            ReviewVerdict::RequestChanges,
            1,
        ))
        .unwrap();
        gate.record_review(review(
            "rc_sha2",
            42,
            "bob",
            sha2.clone(),
            ReviewVerdict::RequestChanges,
            2,
        ))
        .unwrap();
        gate.record_review(review(
            "app_sha2",
            42,
            "bob",
            sha2.clone(),
            ReviewVerdict::Approve,
            3,
        ))
        .unwrap();
        assert_eq!(
            gate.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha2.clone(),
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

        // 2. Higher-seq older-epoch RC cannot mask an earlier higher-epoch RC.
        let mut gate2 = sample_gate(sha1.clone(), 1);
        gate2
            .record_review(review(
                "app_sha1_epoch0",
                42,
                "bob",
                sha1.clone(),
                ReviewVerdict::Approve,
                3,
            ))
            .unwrap();
        gate2.advance_head(sha2.clone());
        gate2
            .record_review(review(
                "rc_sha2_epoch1",
                42,
                "bob",
                sha2.clone(),
                ReviewVerdict::RequestChanges,
                1,
            ))
            .unwrap();
        gate2
            .record_review(review(
                "rc_sha1_epoch0",
                42,
                "bob",
                sha1.clone(),
                ReviewVerdict::RequestChanges,
                2,
            ))
            .unwrap();
        assert_eq!(
            gate2.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha2.clone(),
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

        // 3. A higher-seq non-head-targeted Approve on `head_sha` must NOT shadow an earlier valid
        //    clearing Approve on `head_sha` or misclassify it as `StaleApproval`.
        let mut gate3 = sample_gate(sha1.clone(), 1);
        gate3
            .record_review(review(
                "rc_sha1",
                42,
                "bob",
                sha1.clone(),
                ReviewVerdict::RequestChanges,
                1,
            ))
            .unwrap();
        gate3
            .record_review(review(
                "app_valid_sha1",
                42,
                "bob",
                sha1.clone(),
                ReviewVerdict::Approve,
                2,
            ))
            .unwrap();
        gate3.advance_head(sha2);
        // Late non-head-targeted Approve on sha1 while sha2 is active.
        gate3
            .record_review(review(
                "app_late_sha1",
                42,
                "bob",
                sha1.clone(),
                ReviewVerdict::Approve,
                3,
            ))
            .unwrap();
        // Revert back to sha1: `app_valid_sha1` still clears `rc_sha1` and targets `head_sha`.
        gate3.advance_head(sha1.clone());
        assert!(gate3.stale_approvals().is_empty());
        assert_eq!(gate3.active_approvers_for_head(), vec!["bob"]);
        gate3
            .can_merge(&sha1)
            .expect("valid clearing head approval is ApprovedOnHead, not StaleApproval");
    }

    #[test]
    fn out_of_order_future_approve_backfills_on_advance_head_and_roundtrips() {
        let sha1 = sha('1');
        let sha2 = sha('2');
        let sha3 = sha('3');
        let mut gate = sample_gate(sha1.clone(), 1);

        // Bob requests changes on sha1, then his Approve(sha2) arrives before advance_head(sha2).
        gate.record_review(review(
            "rc1",
            42,
            "bob",
            sha1,
            ReviewVerdict::RequestChanges,
            1,
        ))
        .unwrap();
        gate.record_review(review(
            "app_future_sha2",
            42,
            "bob",
            sha2.clone(),
            ReviewVerdict::Approve,
            2,
        ))
        .unwrap();
        // Before advance_head(sha2), Bob stays ChangesRequested (fails closed).
        assert!(gate.can_merge(&gate.head_sha().clone()).is_err());

        // Round-trip while PendingUntracked works cleanly.
        let encoded_pending = serde_json::to_string(&gate).expect("serialize pending");
        let mut gate: ReviewGate =
            serde_json::from_str(&encoded_pending).expect("deserialize pending");

        // Once advance_head(sha2) runs, the untracked future Approve is promoted and clears rc1!
        gate.advance_head(sha2.clone());
        gate.can_merge(&sha2).expect(
            "out-of-order future Approve clears RequestChanges once advance_head tracks it",
        );

        // Round-trip after BackfilledHead preserves cleared state across subsequent pushes.
        let encoded_backfilled = serde_json::to_string(&gate).expect("serialize backfilled");
        let mut decoded: ReviewGate =
            serde_json::from_str(&encoded_backfilled).expect("deserialize backfilled");
        assert_eq!(decoded, gate);

        decoded.advance_head(sha3.clone());
        assert_eq!(decoded.stale_approvals().len(), 1);
        decoded
            .record_review(review(
                "app_alice_sha3",
                42,
                "alice",
                sha3.clone(),
                ReviewVerdict::Approve,
                3,
            ))
            .unwrap();
        decoded
            .can_merge(&sha3)
            .expect("backfilled cleared approval demotes to StaleApproval on sha3");
    }
}
