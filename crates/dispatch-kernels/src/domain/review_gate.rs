//! Pure, allocation-free SHA- and generation-bound pull-request review gate decision kernels.

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::cmp::PartialEqSpec};

/// Consolidated pull-request review verdicts.
#[cfg_attr(verus_keep_ghost, verus_verify, derive(StructuralEq))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReviewVerdict {
    Approve,
    Comment,
    RequestChanges,
}

/// Failure modes for review policy validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewPolicyError {
    InvalidRequiredApprovals,
}

/// Validated `Copy` review gate policy controlling required approval quorum and
/// sticky `RequestChanges` enforcement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReviewPolicyKernel {
    required_approvals: i32,
    block_on_request_changes: bool,
}

impl ReviewPolicyKernel {
    pub const fn required_approvals(self) -> i32 {
        self.required_approvals
    }

    pub const fn block_on_request_changes(self) -> bool {
        self.block_on_request_changes
    }
}

/// Validates and constructs a [`ReviewPolicyKernel`], rejecting `required_approvals < 1`.
pub const fn validate_review_policy(
    required_approvals: i32,
    block_on_request_changes: bool,
) -> Result<ReviewPolicyKernel, ReviewPolicyError> {
    if required_approvals < 1 {
        return Err(ReviewPolicyError::InvalidRequiredApprovals);
    }
    Ok(ReviewPolicyKernel {
        required_approvals,
        block_on_request_changes,
    })
}

/// Outcome of advancing a PR's head SHA.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdvanceHeadOutcome {
    Unchanged { head_generation: i64 },
    Advanced { next_generation: i64 },
}

/// Failure modes for [`advance_head_kernel`].
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdvanceHeadError {
    HeadGenerationOverflow,
}

/// Computes the monotonic head-generation transition when a PR head SHA updates.
///
/// No-op when `new_head_sha == current_head_sha`; otherwise increments `current_generation`
/// using checked arithmetic (failing closed on `i64::MAX` overflow).
#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    requires S::obeys_eq_spec(),
    ensures match result {
        Ok(AdvanceHeadOutcome::Unchanged { head_generation }) =>
            current_head_sha.eq_spec(new_head_sha) && head_generation == current_generation,
        Ok(AdvanceHeadOutcome::Advanced { next_generation }) =>
            !current_head_sha.eq_spec(new_head_sha) && next_generation == current_generation + 1,
        Err(AdvanceHeadError::HeadGenerationOverflow) =>
            !current_head_sha.eq_spec(new_head_sha) && current_generation == i64::MAX,
    },
))]
pub fn advance_head_kernel<S: PartialEq>(
    current_head_sha: &S,
    current_generation: i64,
    new_head_sha: &S,
) -> Result<AdvanceHeadOutcome, AdvanceHeadError> {
    if current_head_sha == new_head_sha {
        return Ok(AdvanceHeadOutcome::Unchanged {
            head_generation: current_generation,
        });
    }
    let Some(next_generation) = current_generation.checked_add(1) else {
        return Err(AdvanceHeadError::HeadGenerationOverflow);
    };
    Ok(AdvanceHeadOutcome::Advanced { next_generation })
}

/// Pure `Copy` review record view evaluated by the review gate decision kernels.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReviewEntry<R, S> {
    pub reviewer: R,
    pub commit_sha: S,
    pub head_generation: i64,
    pub submitted_seq: i64,
    pub verdict: ReviewVerdict,
    pub dismissed: bool,
}

/// Rejection reasons returned by [`check_record_review_kernel`] in exact precedence order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordReviewError {
    InvalidHeadGeneration,
    FutureHeadGeneration {
        review_generation: i64,
        current_generation: i64,
    },
    InvalidSubmissionSequence,
    PullRequestMismatch,
    AuthorCannotReviewOwnPr,
    DuplicateReviewId,
    DuplicateSubmissionSequence,
}

/// Validates whether `candidate` may be appended to `existing_reviews` at
/// `candidate.head_generation` for a PR authored by `author` at `current_head_generation`.
pub fn check_record_review_kernel<R: PartialEq, S>(
    author: &R,
    current_head_generation: i64,
    existing_reviews: &[ReviewEntry<R, S>],
    candidate: &ReviewEntry<R, S>,
    pr_matches: bool,
    duplicate_review_id: bool,
) -> Result<(), RecordReviewError> {
    if candidate.head_generation < 0 {
        return Err(RecordReviewError::InvalidHeadGeneration);
    }
    if candidate.head_generation > current_head_generation {
        return Err(RecordReviewError::FutureHeadGeneration {
            review_generation: candidate.head_generation,
            current_generation: current_head_generation,
        });
    }
    if candidate.submitted_seq <= 0 {
        return Err(RecordReviewError::InvalidSubmissionSequence);
    }
    if !pr_matches {
        return Err(RecordReviewError::PullRequestMismatch);
    }
    if &candidate.reviewer == author && candidate.verdict != ReviewVerdict::Comment {
        return Err(RecordReviewError::AuthorCannotReviewOwnPr);
    }
    if duplicate_review_id {
        return Err(RecordReviewError::DuplicateReviewId);
    }
    let mut i = 0;
    while i < existing_reviews.len() {
        if existing_reviews[i].reviewer == candidate.reviewer
            && existing_reviews[i].submitted_seq == candidate.submitted_seq
        {
            return Err(RecordReviewError::DuplicateSubmissionSequence);
        }
        i += 1;
    }
    Ok(())
}

/// Marks a review's dismissal flag idempotently. Returns `true` iff it transitioned
/// from active (`false`) to dismissed (`true`).
pub const fn dismiss_review_flag(dismissed: &mut bool) -> bool {
    if *dismissed {
        false
    } else {
        *dismissed = true;
        true
    }
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn targeted_head<R, S: PartialEq>(history: &[S], entry: &ReviewEntry<R, S>) -> bool {
    &&& 0 <= entry.head_generation < history.len()
    &&& history[entry.head_generation as int].eq_spec(&entry.commit_sha)
}
}

/// Returns `true` iff `entry` targeted the active PR head SHA recorded at `entry.head_generation`.
#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    requires S::obeys_eq_spec(),
    ensures result == targeted_head(head_history, entry),
))]
pub fn targeted_active_head_kernel<R, S: PartialEq>(
    head_history: &[S],
    entry: &ReviewEntry<R, S>,
) -> bool {
    if entry.head_generation < 0 {
        return false;
    }
    let gen_u64 = entry.head_generation as u64;
    if gen_u64 >= head_history.len() as u64 {
        return false;
    }
    head_history[gen_u64 as usize] == entry.commit_sha
}

/// Effective decisive standing of a single reviewer for a PR review gate.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewerStanding {
    None,
    ApprovedOnHead,
    StaleApproval { latest_review_index: usize },
    ChangesRequested,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn dismissal<R: PartialEq, S>(r: &ReviewEntry<R, S>, reviewer: &R) -> bool {
    r.reviewer.eq_spec(reviewer) && r.dismissed
}

pub open spec fn objection<R: PartialEq, S>(r: &ReviewEntry<R, S>, reviewer: &R) -> bool {
    r.reviewer.eq_spec(reviewer) && !r.dismissed && r.verdict == ReviewVerdict::RequestChanges
}

// One approval must satisfy every objection and dismissal, including those
// outside the prefix scanned so far. The input need not be sorted.
pub open spec fn qualifies<R: PartialEq, S: PartialEq>(
    r: &ReviewEntry<R, S>, reviewer: &R, reviews: &[ReviewEntry<R, S>], history: &[S],
) -> bool {
    &&& r.reviewer.eq_spec(reviewer) && !r.dismissed && r.verdict == ReviewVerdict::Approve
    &&& forall|k: int| #![trigger reviews[k]]
        0 <= k < reviews.len() && dismissal(&reviews[k], reviewer)
            ==> r.submitted_seq > reviews[k].submitted_seq
    &&& forall|k: int| #![trigger reviews[k]]
        0 <= k < reviews.len() && objection(&reviews[k], reviewer)
            ==> targeted_head(history, r) && r.head_generation >= reviews[k].head_generation
                && r.submitted_seq > reviews[k].submitted_seq
}

pub open spec fn has_approval<R: PartialEq, S: PartialEq>(
    head: &S, generation: i64, history: &[S], reviews: &[ReviewEntry<R, S>],
    reviewer: &R, end: usize, active: bool,
) -> bool {
    exists|j: int| #![trigger reviews[j]] 0 <= j < end && {
        let r = &reviews[j];
        &&& qualifies(r, reviewer, reviews, history)
        &&& active == (targeted_head(history, r) && r.head_generation == generation
            && r.commit_sha.eq_spec(head))
    }
}

// When no active approval qualifies, the public kernel returns the latest
// qualifying stale approval, breaking equal-sequence ties by slice position.
pub open spec fn latest_approval<R: PartialEq, S: PartialEq>(
    history: &[S], reviews: &[ReviewEntry<R, S>], reviewer: &R, end: usize, idx: usize,
) -> bool {
    &&& idx < end
    &&& qualifies(&reviews[idx as int], reviewer, reviews, history)
    &&& forall|j: int| #![trigger reviews[j]]
        0 <= j < end && qualifies(&reviews[j], reviewer, reviews, history) ==> {
            let best = reviews[idx as int].submitted_seq;
            reviews[j].submitted_seq < best || (reviews[j].submitted_seq == best && j <= idx)
        }
}

pub open spec fn standing_matches<R: PartialEq, S: PartialEq>(
    author: &R, head: &S, generation: i64, history: &[S],
    reviews: &[ReviewEntry<R, S>], reviewer: &R, track_index: bool, result: ReviewerStanding,
) -> bool {
    if reviewer.eq_spec(author) {
        result is None
    } else if has_approval(head, generation, history, reviews, reviewer, reviews.len(), true) {
        result is ApprovedOnHead
    } else if has_approval(head, generation, history, reviews, reviewer, reviews.len(), false) {
        match result {
            ReviewerStanding::StaleApproval { latest_review_index } => track_index ==>
                latest_approval(history, reviews, reviewer, reviews.len(), latest_review_index),
            _ => false,
        }
    } else if exists|j: int| #![trigger reviews[j]]
        0 <= j < reviews.len() && objection(&reviews[j], reviewer) {
        result is ChangesRequested
    } else {
        result is None
    }
}
}

#[cfg_attr(verus_keep_ghost, verifier::loop_isolation(false))]
#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    requires R::obeys_eq_spec(), S::obeys_eq_spec(),
    ensures standing_matches(author, head_sha, head_generation, head_history, reviews,
        reviewer, TRACK_INDEX, result),
))]
fn reviewer_standing_core<const TRACK_INDEX: bool, R: PartialEq, S: PartialEq>(
    author: &R,
    head_sha: &S,
    head_generation: i64,
    head_history: &[S],
    reviews: &[ReviewEntry<R, S>],
    reviewer: &R,
) -> ReviewerStanding {
    if reviewer == author {
        return ReviewerStanding::None;
    }

    let mut has_dismissed = false;
    let mut max_dismissed_seq: i64 = 0;
    let mut has_rc = false;
    let mut max_rc_gen: i64 = 0;
    let mut max_rc_seq: i64 = 0;

    let mut i = 0;
    // Each maximum bounds the entire prefix and is attained by an actual
    // review. The two objection maxima can come from different reviews.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= reviews.len(),
            forall|j: int| #![trigger reviews[j]]
                0 <= j < i && dismissal(&reviews[j], reviewer)
                    ==> has_dismissed && reviews[j].submitted_seq <= max_dismissed_seq,
            has_dismissed ==> exists|j: int| #![trigger reviews[j]]
                0 <= j < i && dismissal(&reviews[j], reviewer)
                    && reviews[j].submitted_seq == max_dismissed_seq,
            forall|j: int| #![trigger reviews[j]]
                0 <= j < i && objection(&reviews[j], reviewer)
                    ==> has_rc && reviews[j].head_generation <= max_rc_gen
                        && reviews[j].submitted_seq <= max_rc_seq,
            has_rc ==> exists|j: int| #![trigger reviews[j]]
                0 <= j < i && objection(&reviews[j], reviewer)
                    && reviews[j].head_generation == max_rc_gen,
            has_rc ==> exists|j: int| #![trigger reviews[j]]
                0 <= j < i && objection(&reviews[j], reviewer)
                    && reviews[j].submitted_seq == max_rc_seq,
        decreases reviews.len() - i,
    ))]
    while i < reviews.len() {
        let r = &reviews[i];
        if &r.reviewer == reviewer {
            if r.dismissed {
                if !has_dismissed || r.submitted_seq > max_dismissed_seq {
                    max_dismissed_seq = r.submitted_seq;
                }
                has_dismissed = true;
            } else if r.verdict == ReviewVerdict::RequestChanges {
                if !has_rc || r.head_generation > max_rc_gen {
                    max_rc_gen = r.head_generation;
                }
                if !has_rc || r.submitted_seq > max_rc_seq {
                    max_rc_seq = r.submitted_seq;
                }
                has_rc = true;
            }
        }
        i += 1;
    }

    let mut has_active_approve = false;
    let mut has_any_stale = false;
    let mut best_any_stale_idx: usize = 0;
    let mut best_any_stale_seq: i64 = 0;
    let mut has_clearing_active_approve = false;
    let mut has_clearing_stale = false;
    let mut best_clearing_stale_idx: usize = 0;
    let mut best_clearing_stale_seq: i64 = 0;

    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= reviews.len(),
            (if has_rc { has_clearing_active_approve } else { has_active_approve }) ==
                has_approval(head_sha, head_generation, head_history, reviews, reviewer, i, true),
            (if has_rc { has_clearing_stale } else { has_any_stale }) ==
                has_approval(head_sha, head_generation, head_history, reviews, reviewer, i, false),
            TRACK_INDEX ==> {
                let active = if has_rc { has_clearing_active_approve } else { has_active_approve };
                let stale = if has_rc { has_clearing_stale } else { has_any_stale };
                let idx = if has_rc { best_clearing_stale_idx } else { best_any_stale_idx };
                let seq = if has_rc { best_clearing_stale_seq } else { best_any_stale_seq };
                !active && stale ==> latest_approval(head_history, reviews, reviewer, i, idx)
                    && reviews[idx as int].submitted_seq == seq
            },
        decreases reviews.len() - i,
    ))]
    while i < reviews.len() {
        let r = &reviews[i];
        if &r.reviewer == reviewer
            && !r.dismissed
            && r.verdict == ReviewVerdict::Approve
            && !(has_dismissed && r.submitted_seq <= max_dismissed_seq)
        {
            let targeted = targeted_active_head_kernel(head_history, r);
            let active =
                targeted && r.head_generation == head_generation && &r.commit_sha == head_sha;
            if active {
                has_active_approve = true;
            } else if !has_rc {
                if TRACK_INDEX && (!has_any_stale || r.submitted_seq >= best_any_stale_seq) {
                    best_any_stale_idx = i;
                    best_any_stale_seq = r.submitted_seq;
                }
                has_any_stale = true;
            }

            if has_rc && targeted && r.head_generation >= max_rc_gen && r.submitted_seq > max_rc_seq
            {
                if active {
                    has_clearing_active_approve = true;
                } else {
                    if TRACK_INDEX
                        && (!has_clearing_stale || r.submitted_seq >= best_clearing_stale_seq)
                    {
                        best_clearing_stale_idx = i;
                        best_clearing_stale_seq = r.submitted_seq;
                    }
                    has_clearing_stale = true;
                }
            }
        }
        i += 1;
    }

    if has_rc {
        if has_clearing_active_approve {
            ReviewerStanding::ApprovedOnHead
        } else if has_clearing_stale {
            ReviewerStanding::StaleApproval {
                latest_review_index: best_clearing_stale_idx,
            }
        } else {
            ReviewerStanding::ChangesRequested
        }
    } else if has_active_approve {
        ReviewerStanding::ApprovedOnHead
    } else if has_any_stale {
        ReviewerStanding::StaleApproval {
            latest_review_index: best_any_stale_idx,
        }
    } else {
        ReviewerStanding::None
    }
}

/// Computes the exact standing of `reviewer` across `reviews` in two allocation-free `O(N)`
/// passes:
/// - Author reviews never carry decisive standing (`ReviewerStanding::None`).
/// - Any dismissed review establishes a sequence watermark `max_dismissed_seq` for that reviewer
///   so older superseded `Approve` verdicts (`submitted_seq <= max_dismissed_seq`) never resurrect.
/// - Sticky `RequestChanges` objections remain blocking until cleared by a single non-dismissed
///   `Approve` that targeted an active head at its generation and satisfies
///   `head_generation >= max(rc.head_generation)` and `submitted_seq > max(rc.submitted_seq)`.
///   (This is algebraically identical to quantifying over every non-dismissed `RequestChanges`.)
/// - Subsequent head advances demote a cleared approval to `StaleApproval` without resurrecting
///   already-cleared `RequestChanges` objections.
#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    requires R::obeys_eq_spec(), S::obeys_eq_spec(),
    ensures standing_matches(author, head_sha, head_generation, head_history, reviews,
        reviewer, true, result),
))]
pub fn reviewer_standing_kernel<R: PartialEq, S: PartialEq>(
    author: &R,
    head_sha: &S,
    head_generation: i64,
    head_history: &[S],
    reviews: &[ReviewEntry<R, S>],
    reviewer: &R,
) -> ReviewerStanding {
    reviewer_standing_core::<true, R, S>(
        author,
        head_sha,
        head_generation,
        head_history,
        reviews,
        reviewer,
    )
}

/// Bitmask flags indicating why a review gate remains locked.
pub const BLOCK_CHANGES_REQUESTED: u8 = 1 << 0;
pub const BLOCK_INSUFFICIENT_APPROVALS: u8 = 1 << 1;
pub const BLOCK_STALE_APPROVALS_ONLY: u8 = 1 << 2;

/// Pure `Copy` summary produced by [`evaluate_review_gate_kernel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReviewGateEvaluation {
    pub unlocked: bool,
    pub valid_approvals: i32,
    pub stale_approvals: i32,
    pub changes_requested_count: i32,
    pub block_mask: u8,
}

/// Evaluates the review gate over `reviews` under `policy`, deduplicating by reviewer identity
/// and producing exact quorum counts and block-reason bitmask with zero heap allocation.
pub fn evaluate_review_gate_kernel<R: PartialEq, S: PartialEq>(
    author: &R,
    head_sha: &S,
    head_generation: i64,
    head_history: &[S],
    policy: ReviewPolicyKernel,
    reviews: &[ReviewEntry<R, S>],
) -> ReviewGateEvaluation {
    let mut valid_approvals: i32 = 0;
    let mut stale_approvals: i32 = 0;
    let mut changes_requested_count: i32 = 0;

    let mut i = 0;
    while i < reviews.len() {
        let mut seen_before = false;
        let mut j = 0;
        while j < i {
            if reviews[j].reviewer == reviews[i].reviewer {
                seen_before = true;
                break;
            }
            j += 1;
        }
        if !seen_before {
            match reviewer_standing_core::<false, R, S>(
                author,
                head_sha,
                head_generation,
                head_history,
                reviews,
                &reviews[i].reviewer,
            ) {
                ReviewerStanding::ApprovedOnHead => {
                    valid_approvals = valid_approvals.saturating_add(1);
                }
                ReviewerStanding::StaleApproval { .. } => {
                    stale_approvals = stale_approvals.saturating_add(1);
                }
                ReviewerStanding::ChangesRequested => {
                    changes_requested_count = changes_requested_count.saturating_add(1);
                }
                ReviewerStanding::None => {}
            }
        }
        i += 1;
    }

    let mut block_mask: u8 = 0;
    if policy.block_on_request_changes() && changes_requested_count > 0 {
        block_mask |= BLOCK_CHANGES_REQUESTED;
    }
    if valid_approvals < policy.required_approvals() {
        block_mask |= BLOCK_INSUFFICIENT_APPROVALS;
        if valid_approvals == 0 && stale_approvals > 0 {
            block_mask |= BLOCK_STALE_APPROVALS_ONLY;
        }
    }

    ReviewGateEvaluation {
        unlocked: block_mask == 0,
        valid_approvals,
        stale_approvals,
        changes_requested_count,
        block_mask,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sticky_rc_clears_on_revert_with_newer_seq() {
        let policy = validate_review_policy(1, true).expect("valid policy");
        let history = [10u8, 20u8, 10u8];
        let reviews = [
            ReviewEntry {
                reviewer: 2u8,
                commit_sha: 20u8,
                head_generation: 1,
                submitted_seq: 1,
                verdict: ReviewVerdict::RequestChanges,
                dismissed: false,
            },
            ReviewEntry {
                reviewer: 2u8,
                commit_sha: 10u8,
                head_generation: 2,
                submitted_seq: 2,
                verdict: ReviewVerdict::Approve,
                dismissed: false,
            },
        ];
        let eval = evaluate_review_gate_kernel(&0u8, &10u8, 2, &history, policy, &reviews);
        assert!(eval.unlocked);
        assert_eq!(eval.valid_approvals, 1);
        assert_eq!(eval.block_mask, 0);
    }
}
