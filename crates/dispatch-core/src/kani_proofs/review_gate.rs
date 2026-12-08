use crate::domain::ReviewVerdict;
use crate::review::{ReviewGateError, ReviewPolicy};

/// Direct production proof over `crates/dispatch-core/src/review.rs::ReviewPolicy::new`
/// across the ENTIRE 32-bit `i32` domain.
#[kani::proof]
#[kani::unwind(4)]
fn verify_review_policy_rejects_non_positive_approvals() {
    let required: i32 = kani::any();
    let block_on_rc: bool = kani::any();
    match ReviewPolicy::new(required, block_on_rc) {
        Ok(p) => {
            assert!(required >= 1);
            assert!(p.required_approvals() == required);
            assert!(p.block_on_request_changes() == block_on_rc);
        }
        Err(ReviewGateError::InvalidRequiredApprovals) => {
            assert!(required < 1);
        }
        Err(_) => unreachable!(),
    }
}

const MAX_REVIEWS: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq)]
struct GenReview {
    reviewer_id: u8,
    commit_sha: u8,
    head_gen: u16,
    verdict: ReviewVerdict,
}

#[derive(Clone, Copy)]
struct GenReviewGate {
    author_id: u8,
    head_sha: u8,
    head_gen: u16,
    policy: ReviewPolicy,
    reviews: [Option<GenReview>; MAX_REVIEWS],
    len: usize,
}

impl GenReviewGate {
    const fn new(author_id: u8, head_sha: u8, policy: ReviewPolicy) -> Self {
        Self {
            author_id,
            head_sha,
            head_gen: 1,
            policy,
            reviews: [None; MAX_REVIEWS],
            len: 0,
        }
    }

    fn push_new_head(&mut self, new_sha: u8) {
        self.head_sha = new_sha;
        self.head_gen = self.head_gen.saturating_add(1);
    }

    fn record_review(&mut self, rev: GenReview) -> bool {
        // Reject author decisive reviews, future-generation reviews, and capacity overflow.
        if rev.reviewer_id == self.author_id && rev.verdict != ReviewVerdict::Comment {
            return false;
        }
        if rev.head_gen > self.head_gen || self.len >= MAX_REVIEWS {
            return false;
        }
        self.reviews[self.len] = Some(rev);
        self.len += 1;
        true
    }

    fn has_fresh_blocking_rc(&self) -> bool {
        if !self.policy.block_on_request_changes() {
            return false;
        }
        let mut i = 0;
        while i < self.len {
            if let Some(rev) = self.reviews[i] {
                if rev.reviewer_id != self.author_id
                    && rev.commit_sha == self.head_sha
                    && rev.head_gen == self.head_gen
                    && rev.verdict == ReviewVerdict::RequestChanges
                {
                    return true;
                }
            }
            i += 1;
        }
        false
    }

    /// Counts distinct non-author reviewers who submitted a fresh `Approve` matching
    /// BOTH `(head_sha, head_gen)`.
    fn count_unique_fresh_approvals(&self) -> i32 {
        let mut count: i32 = 0;
        let mut i = 0;
        while i < self.len {
            if let Some(rev) = self.reviews[i] {
                if rev.reviewer_id != self.author_id
                    && rev.commit_sha == self.head_sha
                    && rev.head_gen == self.head_gen
                    && rev.verdict == ReviewVerdict::Approve
                {
                    // Deduplicate per reviewer: only count the first matching approval for reviewer_id.
                    let mut seen_before = false;
                    let mut j = 0;
                    while j < i {
                        if let Some(prev) = self.reviews[j] {
                            if prev.reviewer_id == rev.reviewer_id
                                && prev.commit_sha == self.head_sha
                                && prev.head_gen == self.head_gen
                                && prev.verdict == ReviewVerdict::Approve
                            {
                                seen_before = true;
                            }
                        }
                        j += 1;
                    }
                    if !seen_before {
                        count += 1;
                    }
                }
            }
            i += 1;
        }
        count
    }

    fn is_unlocked(&self) -> bool {
        self.policy.required_approvals() >= 1
            && !self.has_fresh_blocking_rc()
            && self.count_unique_fresh_approvals() >= self.policy.required_approvals()
    }
}

fn ok_policy(req: i32, block_on_rc: bool) -> ReviewPolicy {
    match ReviewPolicy::new(req, block_on_rc) {
        Ok(p) => p,
        Err(_) => unreachable!(),
    }
}

#[kani::proof]
#[kani::unwind(6)]
fn verify_missing_stale_comment_and_request_changes_lock_gate() {
    let head_a: u8 = kani::any();
    let head_b: u8 = kani::any();
    kani::assume(head_a != head_b);

    let req: i32 = kani::any();
    kani::assume(req >= 1 && req <= 3);
    let policy = ok_policy(req, true);
    let mut gate = GenReviewGate::new(0, head_a, policy);

    // 1. Missing verdicts never unlock merge.
    assert!(!gate.is_unlocked());

    // 2. Comment-only reviews (even on current SHA & gen) never unlock merge.
    assert!(gate.record_review(GenReview {
        reviewer_id: 1,
        commit_sha: head_a,
        head_gen: 1,
        verdict: ReviewVerdict::Comment,
    }));
    assert!(!gate.is_unlocked());

    // 3. Author self-approval is rejected and never unlocks merge.
    assert!(!gate.record_review(GenReview {
        reviewer_id: 0,
        commit_sha: head_a,
        head_gen: 1,
        verdict: ReviewVerdict::Approve,
    }));
    assert!(!gate.is_unlocked());

    // 4. Stale-SHA approval (targeting head_b while head is head_a) never unlocks merge.
    assert!(gate.record_review(GenReview {
        reviewer_id: 1,
        commit_sha: head_b,
        head_gen: 1,
        verdict: ReviewVerdict::Approve,
    }));
    assert!(!gate.is_unlocked());

    // 5. Fresh RequestChanges blocks merge even when another reviewer approves.
    let mut gate2 = GenReviewGate::new(0, head_a, ok_policy(1, true));
    assert!(gate2.record_review(GenReview {
        reviewer_id: 1,
        commit_sha: head_a,
        head_gen: 1,
        verdict: ReviewVerdict::Approve,
    }));
    assert!(gate2.is_unlocked());
    assert!(gate2.record_review(GenReview {
        reviewer_id: 2,
        commit_sha: head_a,
        head_gen: 1,
        verdict: ReviewVerdict::RequestChanges,
    }));
    assert!(!gate2.is_unlocked());
}

#[kani::proof]
#[kani::unwind(6)]
fn verify_per_reviewer_quorum_deduplication() {
    let head: u8 = kani::any();
    let reviewer: u8 = kani::any();
    kani::assume(reviewer != 0);

    let mut gate = GenReviewGate::new(0, head, ok_policy(2, true));

    // Same reviewer approving twice on the same (SHA, gen) counts only ONCE.
    assert!(gate.record_review(GenReview {
        reviewer_id: reviewer,
        commit_sha: head,
        head_gen: 1,
        verdict: ReviewVerdict::Approve,
    }));
    assert!(gate.record_review(GenReview {
        reviewer_id: reviewer,
        commit_sha: head,
        head_gen: 1,
        verdict: ReviewVerdict::Approve,
    }));
    assert!(gate.count_unique_fresh_approvals() == 1);
    assert!(!gate.is_unlocked());

    // Adding a second distinct non-author reviewer satisfies the 2-approval quorum.
    let other_reviewer: u8 = kani::any();
    kani::assume(other_reviewer != 0 && other_reviewer != reviewer);
    assert!(gate.record_review(GenReview {
        reviewer_id: other_reviewer,
        commit_sha: head,
        head_gen: 1,
        verdict: ReviewVerdict::Approve,
    }));
    assert!(gate.count_unique_fresh_approvals() == 2);
    assert!(gate.is_unlocked());
}

#[kani::proof]
#[kani::unwind(6)]
fn verify_same_sha_revert_invalidates_prior_approvals() {
    let sha_a: u8 = kani::any();
    let sha_b: u8 = kani::any();
    kani::assume(sha_a != sha_b);

    let mut gate = GenReviewGate::new(0, sha_a, ok_policy(1, true));

    // Fresh approval on (sha_a, gen 1) unlocks merge.
    assert!(gate.record_review(GenReview {
        reviewer_id: 1,
        commit_sha: sha_a,
        head_gen: 1,
        verdict: ReviewVerdict::Approve,
    }));
    assert!(gate.is_unlocked());

    // Advancing to sha_b (gen 2) invalidates gen-1 approval.
    gate.push_new_head(sha_b);
    assert!(gate.head_gen == 2);
    assert!(!gate.is_unlocked());

    // Reverting back to sha_a (gen 3) MUST KEEP THE GATE LOCKED!
    gate.push_new_head(sha_a);
    assert!(gate.head_sha == sha_a);
    assert!(gate.head_gen == 3);
    assert!(!gate.is_unlocked());

    // A delayed gen-1 approval arriving after revert stays stale and cannot unlock gen 3.
    assert!(gate.record_review(GenReview {
        reviewer_id: 2,
        commit_sha: sha_a,
        head_gen: 1,
        verdict: ReviewVerdict::Approve,
    }));
    assert!(!gate.is_unlocked());

    // A future-generation review (> head_gen) is rejected.
    assert!(!gate.record_review(GenReview {
        reviewer_id: 2,
        commit_sha: sha_a,
        head_gen: 4,
        verdict: ReviewVerdict::Approve,
    }));
    assert!(!gate.is_unlocked());

    // Only a fresh approval bound to (sha_a, gen 3) re-unlocks merge.
    assert!(gate.record_review(GenReview {
        reviewer_id: 1,
        commit_sha: sha_a,
        head_gen: 3,
        verdict: ReviewVerdict::Approve,
    }));
    assert!(gate.is_unlocked());
}
