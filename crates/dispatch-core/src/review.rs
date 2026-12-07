use std::collections::{BTreeMap, BTreeSet};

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
    #[error("reviewer identity must not be empty")]
    EmptyReviewer,
    #[error("duplicate review ID: {0}")]
    DuplicateReviewId(ReviewId),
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
    reviewer: String,
    commit_sha: GitCommitSha,
    verdict: ReviewVerdict,
    #[serde(default)]
    summary: String,
}

/// Immutable review verdict bound to the exact commit SHA reviewed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawReviewRecord")]
pub struct ReviewRecord {
    id: ReviewId,
    reviewer: String,
    commit_sha: GitCommitSha,
    verdict: ReviewVerdict,
    summary: String,
}

impl TryFrom<RawReviewRecord> for ReviewRecord {
    type Error = ReviewGateError;

    fn try_from(raw: RawReviewRecord) -> Result<Self, Self::Error> {
        Self::new(
            raw.id,
            raw.reviewer,
            raw.commit_sha,
            raw.verdict,
            raw.summary,
        )
    }
}

impl ReviewRecord {
    pub fn new(
        id: ReviewId,
        reviewer: impl Into<String>,
        commit_sha: GitCommitSha,
        verdict: ReviewVerdict,
        summary: impl Into<String>,
    ) -> Result<Self, ReviewGateError> {
        let reviewer = reviewer.into();
        if reviewer.trim().is_empty() {
            return Err(ReviewGateError::EmptyReviewer);
        }
        Ok(Self {
            id,
            reviewer: reviewer.trim().to_string(),
            commit_sha,
            verdict,
            summary: summary.into(),
        })
    }

    pub fn id(&self) -> &ReviewId {
        &self.id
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
    StaleApprovalsOnly { stale_count: usize },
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
struct RawReviewGate {
    pr: PullRequestRef,
    head_sha: GitCommitSha,
    #[serde(default)]
    policy: ReviewPolicy,
    #[serde(default)]
    reviews: Vec<ReviewRecord>,
}

/// SHA-bound pull-request review-gate state machine.
///
/// Invariants:
/// - Approvals are bound strictly to `head_sha`. Advancing `head_sha` immediately invalidates
///   approvals recorded against older commits without erasing audit history.
/// - Each reviewer's latest decisive verdict (`Approve` or `RequestChanges`) on `head_sha`
///   determines their current standing; `Comment` neither grants approval nor clears a prior
///   decisive verdict; duplicate approvals by the same reviewer count once.
/// - Missing or stale verdicts can never unlock merge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawReviewGate")]
pub struct ReviewGate {
    pr: PullRequestRef,
    head_sha: GitCommitSha,
    policy: ReviewPolicy,
    reviews: Vec<ReviewRecord>,
}

impl TryFrom<RawReviewGate> for ReviewGate {
    type Error = ReviewGateError;

    fn try_from(raw: RawReviewGate) -> Result<Self, Self::Error> {
        let mut gate = Self::new(raw.pr, raw.head_sha, raw.policy);
        for review in raw.reviews {
            gate.record_review(review)?;
        }
        Ok(gate)
    }
}

impl ReviewGate {
    pub fn new(pr: PullRequestRef, head_sha: GitCommitSha, policy: ReviewPolicy) -> Self {
        Self {
            pr,
            head_sha,
            policy,
            reviews: Vec::new(),
        }
    }

    pub fn pr(&self) -> &PullRequestRef {
        &self.pr
    }

    pub fn head_sha(&self) -> &GitCommitSha {
        &self.head_sha
    }

    pub const fn policy(&self) -> ReviewPolicy {
        self.policy
    }

    pub fn reviews(&self) -> &[ReviewRecord] {
        &self.reviews
    }

    /// Updates the pull request's head commit SHA, making any approvals for prior commits stale.
    /// Returns `true` when the head SHA actually changed.
    pub fn advance_head(&mut self, new_head_sha: GitCommitSha) -> bool {
        if self.head_sha == new_head_sha {
            return false;
        }
        self.head_sha = new_head_sha;
        true
    }

    /// Appends a review verdict bound to its exact commit SHA.
    pub fn record_review(&mut self, review: ReviewRecord) -> Result<(), ReviewGateError> {
        if self.reviews.iter().any(|existing| existing.id == review.id) {
            return Err(ReviewGateError::DuplicateReviewId(review.id));
        }
        self.reviews.push(review);
        Ok(())
    }

    /// Returns unique reviewer identities whose latest decisive verdict on `head_sha` is `Approve`.
    pub fn active_approvers_for_head(&self) -> Vec<&str> {
        self.latest_head_verdicts()
            .into_iter()
            .filter_map(|(reviewer, verdict)| {
                (verdict == ReviewVerdict::Approve).then_some(reviewer)
            })
            .collect()
    }

    /// Returns approval records bound to commits other than the current `head_sha`.
    pub fn stale_approvals(&self) -> Vec<&ReviewRecord> {
        self.reviews
            .iter()
            .filter(|r| r.verdict == ReviewVerdict::Approve && r.commit_sha != self.head_sha)
            .collect()
    }

    /// Evaluates whether merge is currently unlocked for `self.head_sha`.
    pub fn evaluate(&self) -> ReviewGateDecision {
        let latest = self.latest_head_verdicts();

        let mut approvals: i32 = 0;
        let mut change_requesters = Vec::new();
        for (reviewer, verdict) in latest {
            match verdict {
                ReviewVerdict::Approve => {
                    approvals = approvals.saturating_add(1);
                }
                ReviewVerdict::RequestChanges => {
                    change_requesters.push(reviewer.to_string());
                }
                ReviewVerdict::Comment => {}
            }
        }

        let mut reasons = Vec::new();
        if self.policy.block_on_request_changes && !change_requesters.is_empty() {
            reasons.push(ReviewGateBlockReason::ChangesRequested {
                reviewers: change_requesters,
            });
        }
        if approvals < self.policy.required_approvals {
            reasons.push(ReviewGateBlockReason::InsufficientApprovals {
                current: approvals,
                required: self.policy.required_approvals,
            });
            if approvals == 0 {
                let stale_reviewers: BTreeSet<&str> = self
                    .stale_approvals()
                    .into_iter()
                    .map(|r| r.reviewer.as_str())
                    .collect();
                if !stale_reviewers.is_empty() {
                    reasons.push(ReviewGateBlockReason::StaleApprovalsOnly {
                        stale_count: stale_reviewers.len(),
                    });
                }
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
    /// satisfaction before allowing merge.
    pub fn can_merge(&self, expected_head_sha: &GitCommitSha) -> Result<(), ReviewGateError> {
        if expected_head_sha != &self.head_sha {
            return Err(ReviewGateError::HeadShaMismatch {
                expected: expected_head_sha.clone(),
                current: self.head_sha.clone(),
            });
        }
        match self.evaluate() {
            ReviewGateDecision::Unlocked { .. } => Ok(()),
            ReviewGateDecision::Locked { head_sha, reasons } => {
                Err(ReviewGateError::MergeBlocked { head_sha, reasons })
            }
        }
    }

    fn latest_head_verdicts(&self) -> BTreeMap<&str, ReviewVerdict> {
        let mut latest = BTreeMap::new();
        for review in &self.reviews {
            if review.commit_sha != self.head_sha {
                continue;
            }
            if matches!(
                review.verdict,
                ReviewVerdict::Approve | ReviewVerdict::RequestChanges
            ) {
                latest.insert(review.reviewer.as_str(), review.verdict);
            }
        }
        latest
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sha(ch: char) -> GitCommitSha {
        GitCommitSha::parse(ch.to_string().repeat(40)).unwrap()
    }

    fn sample_gate(head: GitCommitSha, required_approvals: i32) -> ReviewGate {
        let pr = PullRequestRef::new(RepoIdentifier::parse("acme/dispatch").unwrap(), 42).unwrap();
        let policy = ReviewPolicy::new(required_approvals, true).unwrap();
        ReviewGate::new(pr, head, policy)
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
        gate.record_review(
            ReviewRecord::new(
                ReviewId::new("rev_1").unwrap(),
                "reviewer_a",
                sha1.clone(),
                ReviewVerdict::Comment,
                "looks promising",
            )
            .unwrap(),
        )
        .unwrap();
        assert!(gate.can_merge(&sha1).is_err());

        // Approval bound to `sha1` unlocks merge for `sha1`.
        gate.record_review(
            ReviewRecord::new(
                ReviewId::new("rev_2").unwrap(),
                "reviewer_a",
                sha1.clone(),
                ReviewVerdict::Approve,
                "approved",
            )
            .unwrap(),
        )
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
        gate.record_review(
            ReviewRecord::new(
                ReviewId::new("rev_3").unwrap(),
                "reviewer_b",
                sha1,
                ReviewVerdict::Approve,
                "late approval on old head",
            )
            .unwrap(),
        )
        .unwrap();
        assert!(gate.can_merge(&sha2).is_err());

        // Fresh approval on `sha2` unlocks merge for `sha2`.
        gate.record_review(
            ReviewRecord::new(
                ReviewId::new("rev_4").unwrap(),
                "reviewer_a",
                sha2.clone(),
                ReviewVerdict::Approve,
                "re-approved on sha2",
            )
            .unwrap(),
        )
        .unwrap();
        gate.can_merge(&sha2).expect("unlocked on sha2");
    }

    #[test]
    fn duplicate_approvals_count_once_and_request_changes_blocks_until_reapproved() {
        let sha1 = sha('a');
        let mut gate = sample_gate(sha1.clone(), 2);

        // Same reviewer approving twice only counts as 1 approval.
        gate.record_review(
            ReviewRecord::new(
                ReviewId::new("r1").unwrap(),
                "alice",
                sha1.clone(),
                ReviewVerdict::Approve,
                "lgtm",
            )
            .unwrap(),
        )
        .unwrap();
        gate.record_review(
            ReviewRecord::new(
                ReviewId::new("r2").unwrap(),
                "alice",
                sha1.clone(),
                ReviewVerdict::Approve,
                "still lgtm",
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(gate.active_approvers_for_head(), vec!["alice"]);
        assert!(gate.can_merge(&sha1).is_err());

        // Second reviewer requests changes -> blocks merge.
        gate.record_review(
            ReviewRecord::new(
                ReviewId::new("r3").unwrap(),
                "bob",
                sha1.clone(),
                ReviewVerdict::RequestChanges,
                "fix edge case",
            )
            .unwrap(),
        )
        .unwrap();
        assert!(matches!(gate.evaluate(), ReviewGateDecision::Locked { .. }));

        // Third reviewer approves -> 2 approvals, but Bob's RequestChanges STILL blocks merge!
        gate.record_review(
            ReviewRecord::new(
                ReviewId::new("r4").unwrap(),
                "carol",
                sha1.clone(),
                ReviewVerdict::Approve,
                "ok",
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            gate.evaluate(),
            ReviewGateDecision::Locked {
                head_sha: sha1.clone(),
                reasons: vec![ReviewGateBlockReason::ChangesRequested {
                    reviewers: vec!["bob".to_string()],
                }],
            }
        );

        // Bob submitting a Comment does NOT clear his RequestChanges.
        gate.record_review(
            ReviewRecord::new(
                ReviewId::new("r5").unwrap(),
                "bob",
                sha1.clone(),
                ReviewVerdict::Comment,
                "re-checking",
            )
            .unwrap(),
        )
        .unwrap();
        assert!(gate.can_merge(&sha1).is_err());

        // Bob submitting Approve on `sha1` clears his RequestChanges -> merge unlocked!
        gate.record_review(
            ReviewRecord::new(
                ReviewId::new("r6").unwrap(),
                "bob",
                sha1.clone(),
                ReviewVerdict::Approve,
                "resolved",
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            gate.evaluate(),
            ReviewGateDecision::Unlocked {
                head_sha: sha1.clone(),
                valid_approvals: 3,
            }
        );
        gate.can_merge(&sha1).expect("merge unlocked");
    }

    #[test]
    fn deserialization_validates_pr_policy_and_unique_review_ids() {
        let bad_pr = r#"{"repository":"acme/dispatch","number":0}"#;
        assert!(serde_json::from_str::<PullRequestRef>(bad_pr).is_err());

        let bad_policy = r#"{"required_approvals":0,"block_on_request_changes":true}"#;
        assert!(serde_json::from_str::<ReviewPolicy>(bad_policy).is_err());

        let sha1 = sha('f');
        let dup_gate = format!(
            r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "head_sha": "{sha1}",
                "reviews": [
                    {{"id":"r1","reviewer":"alice","commit_sha":"{sha1}","verdict":"APPROVE"}},
                    {{"id":"r1","reviewer":"bob","commit_sha":"{sha1}","verdict":"APPROVE"}}
                ]
            }}"#
        );
        assert!(serde_json::from_str::<ReviewGate>(&dup_gate).is_err());

        // Valid ReviewGate round-trips cleanly.
        let mut gate = sample_gate(sha1.clone(), 1);
        gate.record_review(
            ReviewRecord::new(
                ReviewId::new("r_ok").unwrap(),
                "alice",
                sha1,
                ReviewVerdict::Approve,
                "approved",
            )
            .unwrap(),
        )
        .unwrap();
        let serialized = serde_json::to_string(&gate).expect("serialize gate");
        let roundtripped: ReviewGate = serde_json::from_str(&serialized).expect("roundtrip gate");
        assert_eq!(roundtripped, gate);
    }
}
