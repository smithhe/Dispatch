//! Reviewer standing derivation, policy evaluation, and merge-gate enforcement.

use std::collections::{BTreeMap, BTreeSet};

use dispatch_kernels::domain::review_gate as kernels;

use crate::ids::GitCommitSha;

use super::decision::{ReviewGateBlockReason, ReviewGateDecision};
use super::gate::ReviewGate;
use super::policy::ReviewPolicy;
use super::records::ReviewRecord;
use super::types::ReviewGateError;

impl ReviewGate {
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
        let entries = self.kernel_entries();
        let history = self.kernel_head_history();
        let eval = kernels::evaluate_review_gate_kernel(
            &self.author.as_str(),
            &&self.head_sha,
            self.head_generation,
            &history,
            policy.to_kernel(),
            &entries,
        );

        if eval.unlocked {
            return ReviewGateDecision::Unlocked {
                head_sha: self.head_sha.clone(),
                valid_approvals: eval.valid_approvals,
            };
        }

        let mut reasons = Vec::new();
        if (eval.block_mask & kernels::BLOCK_CHANGES_REQUESTED) != 0 {
            let change_requesters: Vec<String> = self
                .reviewer_standings()
                .into_iter()
                .filter_map(|(reviewer, standing)| {
                    matches!(standing, ReviewerStanding::ChangesRequested)
                        .then_some(reviewer.to_string())
                })
                .collect();
            reasons.push(ReviewGateBlockReason::ChangesRequested {
                reviewers: change_requesters,
            });
        }
        if (eval.block_mask & kernels::BLOCK_INSUFFICIENT_APPROVALS) != 0 {
            reasons.push(ReviewGateBlockReason::InsufficientApprovals {
                current: eval.valid_approvals,
                required: policy.required_approvals(),
            });
        }
        if (eval.block_mask & kernels::BLOCK_STALE_APPROVALS_ONLY) != 0 {
            reasons.push(ReviewGateBlockReason::StaleApprovalsOnly {
                stale_count: eval.stale_approvals,
            });
        }

        ReviewGateDecision::Locked {
            head_sha: self.head_sha.clone(),
            reasons,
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

    fn reviewer_standings(&self) -> BTreeMap<&str, ReviewerStanding<'_>> {
        let entries = self.kernel_entries();
        let history = self.kernel_head_history();
        let reviewers: BTreeSet<&str> = self.reviews.iter().map(|r| r.review.reviewer()).collect();

        let mut standings = BTreeMap::new();
        for reviewer in reviewers {
            match kernels::reviewer_standing_kernel(
                &self.author.as_str(),
                &&self.head_sha,
                self.head_generation,
                &history,
                &entries,
                &reviewer,
            ) {
                kernels::ReviewerStanding::ApprovedOnHead => {
                    standings.insert(reviewer, ReviewerStanding::ApprovedOnHead);
                }
                kernels::ReviewerStanding::StaleApproval {
                    latest_review_index,
                } => {
                    standings.insert(
                        reviewer,
                        ReviewerStanding::StaleApproval(&self.reviews[latest_review_index].review),
                    );
                }
                kernels::ReviewerStanding::ChangesRequested => {
                    standings.insert(reviewer, ReviewerStanding::ChangesRequested);
                }
                kernels::ReviewerStanding::None => {}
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
