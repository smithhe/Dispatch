//! Head-generation transitions, review recording, and review dismissal mutations.

use dispatch_kernels::domain::review_gate as kernels;

use crate::ids::{GitCommitSha, ReviewId};

use super::gate::ReviewGate;
use super::records::{RecordedReview, ReviewRecord};
use super::types::ReviewGateError;

impl ReviewGate {
    /// Updates the pull request's head commit SHA, increments `head_generation`, and appends the
    /// new head to `head_history`, immediately invalidating approvals from earlier generations
    /// (including reverts to an earlier SHA). Returns `Ok(true)` when the head SHA changed,
    /// `Ok(false)` on a no-op repeat of `self.head_sha`, or `Err(HeadGenerationOverflow)` without
    /// mutating state if `head_generation` would overflow `i64::MAX`.
    pub fn advance_head(&mut self, new_head_sha: GitCommitSha) -> Result<bool, ReviewGateError> {
        match kernels::advance_head_kernel(&self.head_sha, self.head_generation, &new_head_sha) {
            Ok(kernels::AdvanceHeadOutcome::Unchanged { .. }) => Ok(false),
            Ok(kernels::AdvanceHeadOutcome::Advanced { next_generation }) => {
                self.head_sha = new_head_sha.clone();
                self.head_generation = next_generation;
                self.head_history.push(new_head_sha);
                Ok(true)
            }
            Err(kernels::AdvanceHeadError::HeadGenerationOverflow) => {
                Err(ReviewGateError::HeadGenerationOverflow)
            }
        }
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
        self.validate_review_at_generation(&review, submitted_head_generation)?;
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
            .find(|existing| existing.review.id() == review_id)
        else {
            return Err(ReviewGateError::ReviewNotFound(review_id.clone()));
        };
        Ok(kernels::dismiss_review_flag(&mut recorded.dismissed))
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
}
