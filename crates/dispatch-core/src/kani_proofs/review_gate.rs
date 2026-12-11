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
const MAX_HISTORY: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq)]
struct GenReview {
    reviewer_id: u8,
    commit_sha: u8,
    head_generation: u8,
    submitted_seq: u8,
    verdict: ReviewVerdict,
    dismissed: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReviewerStanding {
    None,
    ApprovedOnHead,
    StaleApproval,
    ChangesRequested,
}

/// Bounded generation- and history-tracked review gate mirroring hardened `ReviewGate`.
#[derive(Clone, Copy)]
struct GenReviewGate {
    author_id: u8,
    head_sha: u8,
    head_generation: u8,
    head_history: [u8; MAX_HISTORY],
    history_len: usize,
    policy: ReviewPolicy,
    reviews: [Option<GenReview>; MAX_REVIEWS],
    len: usize,
}

impl GenReviewGate {
    const fn new(author_id: u8, head_sha: u8, policy: ReviewPolicy) -> Self {
        let mut head_history = [0u8; MAX_HISTORY];
        head_history[0] = head_sha;
        Self {
            author_id,
            head_sha,
            head_generation: 0,
            head_history,
            history_len: 1,
            policy,
            reviews: [None; MAX_REVIEWS],
            len: 0,
        }
    }

    /// Mirrors `ReviewGate::advance_head`: no-op if `new_sha == self.head_sha`, otherwise
    /// monotonically increments `head_generation` and appends to `head_history`.
    fn advance_head(&mut self, new_sha: u8) -> bool {
        if self.head_sha == new_sha || self.history_len >= MAX_HISTORY {
            return false;
        }
        self.head_sha = new_sha;
        self.head_generation += 1;
        self.head_history[self.history_len] = new_sha;
        self.history_len += 1;
        true
    }

    fn targeted_active_head(&self, rev: GenReview) -> bool {
        let idx = rev.head_generation as usize;
        idx < self.history_len && self.head_history[idx] == rev.commit_sha
    }

    fn record_review(&mut self, rev: GenReview) -> bool {
        if rev.submitted_seq == 0
            || rev.head_generation > self.head_generation
            || self.len >= MAX_REVIEWS
        {
            return false;
        }
        if rev.reviewer_id == self.author_id && rev.verdict != ReviewVerdict::Comment {
            return false;
        }
        // Reject duplicate `(reviewer_id, submitted_seq)` matching `ReviewGate::validate_review`.
        let mut i = 0;
        while i < self.len {
            if let Some(existing) = self.reviews[i] {
                if existing.reviewer_id == rev.reviewer_id
                    && existing.submitted_seq == rev.submitted_seq
                {
                    return false;
                }
            }
            i += 1;
        }
        self.reviews[self.len] = Some(rev);
        self.len += 1;
        true
    }

    fn dismiss_at(&mut self, idx: usize) -> bool {
        if idx >= self.len {
            return false;
        }
        if let Some(mut r) = self.reviews[idx] {
            if r.dismissed {
                return false;
            }
            r.dismissed = true;
            self.reviews[idx] = Some(r);
            return true;
        }
        false
    }

    fn is_active_head_approval(&self, rev: GenReview) -> bool {
        rev.verdict == ReviewVerdict::Approve
            && rev.head_generation == self.head_generation
            && rev.commit_sha == self.head_sha
            && self.targeted_active_head(rev)
    }

    /// Computes standing for a single non-author `reviewer_id` in two linear `O(MAX_REVIEWS)`
    /// passes (using the exact equivalence: an approval satisfies `gen >= rc.gen && seq > rc.seq`
    /// for all `rc` iff `gen >= max(rc.gen) && seq > max(rc.seq)`).
    fn standing_for(&self, reviewer_id: u8) -> ReviewerStanding {
        if reviewer_id == self.author_id {
            return ReviewerStanding::None;
        }

        let mut has_dismissed = false;
        let mut max_dismissed_seq: u8 = 0;
        let mut has_rc = false;
        let mut max_rc_gen: u8 = 0;
        let mut max_rc_seq: u8 = 0;

        let mut i = 0;
        while i < self.len {
            if let Some(r) = self.reviews[i] {
                if r.reviewer_id == reviewer_id {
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
            }
            i += 1;
        }

        let mut has_any_approve = false;
        let mut has_active_approve = false;
        let mut has_clearing_active_approve = false;
        let mut has_clearing_stale_approve = false;

        let mut i = 0;
        while i < self.len {
            if let Some(r) = self.reviews[i] {
                if r.reviewer_id == reviewer_id
                    && !r.dismissed
                    && r.verdict == ReviewVerdict::Approve
                    && !(has_dismissed && r.submitted_seq <= max_dismissed_seq)
                {
                    has_any_approve = true;
                    let active = self.is_active_head_approval(r);
                    if active {
                        has_active_approve = true;
                    }
                    if has_rc
                        && self.targeted_active_head(r)
                        && r.head_generation >= max_rc_gen
                        && r.submitted_seq > max_rc_seq
                    {
                        if active {
                            has_clearing_active_approve = true;
                        } else {
                            has_clearing_stale_approve = true;
                        }
                    }
                }
            }
            i += 1;
        }

        if has_rc {
            if has_clearing_active_approve {
                ReviewerStanding::ApprovedOnHead
            } else if has_clearing_stale_approve {
                ReviewerStanding::StaleApproval
            } else {
                ReviewerStanding::ChangesRequested
            }
        } else if has_active_approve {
            ReviewerStanding::ApprovedOnHead
        } else if has_any_approve {
            ReviewerStanding::StaleApproval
        } else {
            ReviewerStanding::None
        }
    }

    /// Evaluates `(has_blocking_rc, unique_fresh_approvals)` in one deduplicated pass over
    /// recorded reviewers.
    fn evaluate_counts(&self) -> (bool, i32) {
        let mut blocking_rc = false;
        let mut approvals: i32 = 0;
        let mut i = 0;
        while i < self.len {
            if let Some(rev) = self.reviews[i] {
                let mut seen_before = false;
                let mut j = 0;
                while j < i {
                    if let Some(prev) = self.reviews[j] {
                        if prev.reviewer_id == rev.reviewer_id {
                            seen_before = true;
                        }
                    }
                    j += 1;
                }
                if !seen_before {
                    match self.standing_for(rev.reviewer_id) {
                        ReviewerStanding::ApprovedOnHead => approvals += 1,
                        ReviewerStanding::ChangesRequested => {
                            if self.policy.block_on_request_changes() {
                                blocking_rc = true;
                            }
                        }
                        ReviewerStanding::StaleApproval | ReviewerStanding::None => {}
                    }
                }
            }
            i += 1;
        }
        (blocking_rc, approvals)
    }

    fn is_unlocked(&self) -> bool {
        let (blocking_rc, approvals) = self.evaluate_counts();
        self.policy.required_approvals() >= 1
            && !blocking_rc
            && approvals >= self.policy.required_approvals()
    }
}

fn ok_policy(req: i32, block_on_rc: bool) -> ReviewPolicy {
    match ReviewPolicy::new(req, block_on_rc) {
        Ok(p) => p,
        Err(_) => unreachable!(),
    }
}

#[kani::proof]
#[kani::unwind(5)]
fn verify_missing_stale_comment_and_sticky_rc_lock_gate() {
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
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::Comment,
        dismissed: false,
    }));
    assert!(!gate.is_unlocked());

    // 3. Author self-approval is rejected and never unlocks merge.
    assert!(!gate.record_review(GenReview {
        reviewer_id: 0,
        commit_sha: head_a,
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    }));
    assert!(!gate.is_unlocked());

    // 4. Stale-SHA approval (targeting head_b while head is head_a) never unlocks merge.
    assert!(gate.record_review(GenReview {
        reviewer_id: 1,
        commit_sha: head_b,
        head_generation: 0,
        submitted_seq: 2,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    }));
    assert!(!gate.is_unlocked());

    // 5. Sticky RequestChanges blocks merge on the current head AND persists across advance_head
    //    even if another reviewer approves the new head.
    let mut gate2 = GenReviewGate::new(0, head_a, ok_policy(1, true));
    assert!(gate2.record_review(GenReview {
        reviewer_id: 2,
        commit_sha: head_a,
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::RequestChanges,
        dismissed: false,
    }));
    assert!(gate2.advance_head(head_b));
    assert!(gate2.record_review(GenReview {
        reviewer_id: 1,
        commit_sha: head_b,
        head_generation: 1,
        submitted_seq: 2,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    }));
    let (blocking_rc, approvals) = gate2.evaluate_counts();
    assert!(blocking_rc);
    assert!(approvals == 1);
    assert!(!gate2.is_unlocked());
}

#[kani::proof]
#[kani::unwind(5)]
fn verify_per_reviewer_quorum_deduplication() {
    let head: u8 = kani::any();
    let reviewer: u8 = kani::any();
    kani::assume(reviewer != 0);

    let mut gate = GenReviewGate::new(0, head, ok_policy(2, true));

    // Same reviewer approving twice on the same (SHA, gen) with distinct submitted_seq counts ONCE.
    assert!(gate.record_review(GenReview {
        reviewer_id: reviewer,
        commit_sha: head,
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    }));
    assert!(gate.record_review(GenReview {
        reviewer_id: reviewer,
        commit_sha: head,
        head_generation: 0,
        submitted_seq: 2,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    }));
    let (blocking_rc, approvals) = gate.evaluate_counts();
    assert!(!blocking_rc);
    assert!(approvals == 1);
    assert!(!gate.is_unlocked());

    // Duplicate (reviewer, submitted_seq) is rejected.
    assert!(!gate.record_review(GenReview {
        reviewer_id: reviewer,
        commit_sha: head,
        head_generation: 0,
        submitted_seq: 2,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    }));

    // Adding a second distinct non-author reviewer satisfies the 2-approval quorum.
    let other_reviewer: u8 = kani::any();
    kani::assume(other_reviewer != 0 && other_reviewer != reviewer);
    assert!(gate.record_review(GenReview {
        reviewer_id: other_reviewer,
        commit_sha: head,
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    }));
    let (blocking_rc, approvals) = gate.evaluate_counts();
    assert!(!blocking_rc);
    assert!(approvals == 2);
    assert!(gate.is_unlocked());
}

#[kani::proof]
#[kani::unwind(5)]
fn verify_same_sha_revert_stays_locked() {
    let sha_a: u8 = kani::any();
    let sha_b: u8 = kani::any();
    kani::assume(sha_a != sha_b);

    let mut gate = GenReviewGate::new(0, sha_a, ok_policy(1, true));

    // No-op advance to the same SHA does NOT increment head_generation.
    assert!(!gate.advance_head(sha_a));
    assert!(gate.head_generation == 0);

    // Fresh approval on (sha_a, gen 0) unlocks merge.
    assert!(gate.record_review(GenReview {
        reviewer_id: 1,
        commit_sha: sha_a,
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    }));
    assert!(gate.is_unlocked());

    // Advancing to sha_b (gen 1) invalidates gen-0 approval.
    assert!(gate.advance_head(sha_b));
    assert!(gate.head_generation == 1);
    assert!(!gate.is_unlocked());

    // Reverting back to sha_a (gen 2) MUST KEEP THE GATE LOCKED.
    assert!(gate.advance_head(sha_a));
    assert!(gate.head_sha == sha_a);
    assert!(gate.head_generation == 2);
    assert!(!gate.is_unlocked());

    // Delayed gen-0 approval arriving after revert stays stale; future gen-3 review is rejected.
    assert!(gate.record_review(GenReview {
        reviewer_id: 2,
        commit_sha: sha_a,
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    }));
    assert!(!gate.record_review(GenReview {
        reviewer_id: 2,
        commit_sha: sha_a,
        head_generation: 3,
        submitted_seq: 2,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    }));
    assert!(!gate.is_unlocked());

    // Fresh approval bound to (sha_a, gen 2) re-unlocks merge.
    assert!(gate.record_review(GenReview {
        reviewer_id: 1,
        commit_sha: sha_a,
        head_generation: 2,
        submitted_seq: 2,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    }));
    assert!(gate.is_unlocked());
}

#[kani::proof]
#[kani::unwind(5)]
fn verify_rc_on_b_revert_to_a_recovers_without_deadlock() {
    let sha_a: u8 = kani::any();
    let sha_b: u8 = kani::any();
    let sha_c: u8 = kani::any();
    kani::assume(sha_a != sha_b && sha_b != sha_c && sha_a != sha_c);

    let mut gate = GenReviewGate::new(0, sha_a, ok_policy(1, true));
    assert!(gate.advance_head(sha_b));
    assert!(gate.head_generation == 1);

    // Reviewer 2 submits RequestChanges on sha_b (gen 1).
    assert!(gate.record_review(GenReview {
        reviewer_id: 2,
        commit_sha: sha_b,
        head_generation: 1,
        submitted_seq: 1,
        verdict: ReviewVerdict::RequestChanges,
        dismissed: false,
    }));

    // Head reverts to sha_a (gen 2): sticky RequestChanges keeps gate locked.
    assert!(gate.advance_head(sha_a));
    assert!(gate.head_generation == 2);
    let (blocking_rc, approvals) = gate.evaluate_counts();
    assert!(blocking_rc);
    assert!(approvals == 0);
    assert!(!gate.is_unlocked());

    // Reviewer 2 submits Approve on (sha_a, gen 2) with submitted_seq > rc.submitted_seq:
    // clears RequestChanges without deadlock and unlocks merge.
    assert!(gate.record_review(GenReview {
        reviewer_id: 2,
        commit_sha: sha_a,
        head_generation: 2,
        submitted_seq: 2,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    }));
    let (blocking_rc, approvals) = gate.evaluate_counts();
    assert!(!blocking_rc);
    assert!(approvals == 1);
    assert!(gate.is_unlocked());

    // Subsequent advance to sha_c (gen 3) demotes the cleared approval to StaleApproval without
    // resurrecting the previously cleared RequestChanges objection.
    assert!(gate.advance_head(sha_c));
    assert!(gate.head_generation == 3);
    assert!(gate.standing_for(2) == ReviewerStanding::StaleApproval);
    let (blocking_rc, approvals) = gate.evaluate_counts();
    assert!(!blocking_rc);
    assert!(approvals == 0);
    assert!(!gate.is_unlocked());
}

fn any_verdict() -> ReviewVerdict {
    match kani::any::<u8>() % 3 {
        0 => ReviewVerdict::Approve,
        1 => ReviewVerdict::RequestChanges,
        _ => ReviewVerdict::Comment,
    }
}

/// Independent direct-quantifier specification of per-reviewer standing, used as a
/// non-vacuous oracle against `GenReviewGate::standing_for` and `is_unlocked`.
fn spec_standing_for(gate: &GenReviewGate, reviewer_id: u8) -> ReviewerStanding {
    if reviewer_id == gate.author_id {
        return ReviewerStanding::None;
    }
    let mut has_dismissed = false;
    let mut max_dismissed_seq: u8 = 0;
    let mut has_rc = false;
    let mut i = 0;
    while i < gate.len {
        if let Some(r) = gate.reviews[i] {
            if r.reviewer_id == reviewer_id {
                if r.dismissed {
                    if !has_dismissed || r.submitted_seq > max_dismissed_seq {
                        max_dismissed_seq = r.submitted_seq;
                    }
                    has_dismissed = true;
                } else if r.verdict == ReviewVerdict::RequestChanges {
                    has_rc = true;
                }
            }
        }
        i += 1;
    }

    let mut has_any_approve = false;
    let mut has_active_approve = false;
    let mut has_clearing_active = false;
    let mut has_clearing_stale = false;

    let mut i = 0;
    while i < gate.len {
        if let Some(r) = gate.reviews[i] {
            if r.reviewer_id == reviewer_id
                && !r.dismissed
                && r.verdict == ReviewVerdict::Approve
                && !(has_dismissed && r.submitted_seq <= max_dismissed_seq)
            {
                has_any_approve = true;
                let idx = r.head_generation as usize;
                let targeted = idx < gate.history_len && gate.head_history[idx] == r.commit_sha;
                let active = targeted
                    && r.head_generation == gate.head_generation
                    && r.commit_sha == gate.head_sha;
                if active {
                    has_active_approve = true;
                }
                if has_rc && targeted {
                    let mut clears_all_rcs = true;
                    let mut j = 0;
                    while j < gate.len {
                        if let Some(rc) = gate.reviews[j] {
                            if rc.reviewer_id == reviewer_id
                                && !rc.dismissed
                                && rc.verdict == ReviewVerdict::RequestChanges
                                && !(r.head_generation >= rc.head_generation
                                    && r.submitted_seq > rc.submitted_seq)
                            {
                                clears_all_rcs = false;
                            }
                        }
                        j += 1;
                    }
                    if clears_all_rcs {
                        if active {
                            has_clearing_active = true;
                        } else {
                            has_clearing_stale = true;
                        }
                    }
                }
            }
        }
        i += 1;
    }

    if has_rc {
        if has_clearing_active {
            ReviewerStanding::ApprovedOnHead
        } else if has_clearing_stale {
            ReviewerStanding::StaleApproval
        } else {
            ReviewerStanding::ChangesRequested
        }
    } else if has_active_approve {
        ReviewerStanding::ApprovedOnHead
    } else if has_any_approve {
        ReviewerStanding::StaleApproval
    } else {
        ReviewerStanding::None
    }
}

/// Symbolic 3-step `GenReviewGate` trace over arbitrary `ReviewPolicy` (`req in 1..=3`,
/// `block_on_request_changes: bool`), arbitrary `advance_head` / `record_review` sequences,
/// verifying exact sticky-`RequestChanges` clearing rules (`targeted_active_head`,
/// `head_generation >= rc.head_generation`, `submitted_seq > rc.submitted_seq`) and exact
/// `is_unlocked()` equivalence.
#[kani::proof]
#[kani::unwind(5)]
fn verify_symbolic_sticky_rc_clearing_and_policy_equivalence() {
    let req: i32 = kani::any();
    kani::assume(req >= 1 && req <= 3);
    let block_on_rc: bool = kani::any();
    let init_sha: u8 = kani::any::<u8>() & 0b1;

    let mut gate = GenReviewGate::new(0, init_sha, ok_policy(req, block_on_rc));

    let mut step = 0usize;
    while step < 3 {
        if kani::any::<bool>() {
            let next_sha = kani::any::<u8>() & 0b1;
            gate.advance_head(next_sha);
        } else {
            let rev = GenReview {
                reviewer_id: kani::any::<u8>() & 0b11,
                commit_sha: kani::any::<u8>() & 0b1,
                head_generation: kani::any::<u8>() & 0b11,
                submitted_seq: kani::any::<u8>() & 0b11,
                verdict: any_verdict(),
                dismissed: kani::any::<bool>(),
            };
            gate.record_review(rev);
        }
        step += 1;
    }

    let mut expected_approvals: i32 = 0;
    let mut expected_has_rc = false;
    let mut reviewer_id: u8 = 0;
    while reviewer_id < 4 {
        let actual = gate.standing_for(reviewer_id);
        let expected = spec_standing_for(&gate, reviewer_id);
        assert!(actual == expected);
        if reviewer_id == 0 {
            assert!(actual == ReviewerStanding::None);
        }
        match expected {
            ReviewerStanding::ApprovedOnHead => expected_approvals += 1,
            ReviewerStanding::ChangesRequested => expected_has_rc = true,
            ReviewerStanding::StaleApproval | ReviewerStanding::None => {}
        }
        reviewer_id += 1;
    }

    let expected_blocking_rc = block_on_rc && expected_has_rc;
    let (actual_blocking_rc, actual_approvals) = gate.evaluate_counts();
    assert!(actual_blocking_rc == expected_blocking_rc);
    assert!(actual_approvals == expected_approvals);
    assert!(gate.is_unlocked() == (expected_approvals >= req && !expected_blocking_rc));
}

#[kani::proof]
#[kani::unwind(5)]
fn verify_dismissed_review_never_resurrects_superseded_approval() {
    let head: u8 = kani::any();
    let reviewer: u8 = kani::any();
    kani::assume(reviewer != 0);
    let second_verdict = any_verdict();

    let mut gate = GenReviewGate::new(0, head, ok_policy(1, true));
    assert!(gate.record_review(GenReview {
        reviewer_id: reviewer,
        commit_sha: head,
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    }));
    assert!(gate.is_unlocked());

    // A later review by the same reviewer (Approve, RequestChanges, or Comment) is dismissed:
    // the older superseded Approve (seq 1 <= 2) must NEVER resurrect to unlock the gate.
    assert!(gate.record_review(GenReview {
        reviewer_id: reviewer,
        commit_sha: head,
        head_generation: 0,
        submitted_seq: 2,
        verdict: second_verdict,
        dismissed: false,
    }));
    assert!(gate.dismiss_at(1));
    assert!(!gate.is_unlocked());
    assert!(gate.standing_for(reviewer) == ReviewerStanding::None);

    // A fresh subsequent Approve (seq 3 > 2) unlocks cleanly.
    assert!(gate.record_review(GenReview {
        reviewer_id: reviewer,
        commit_sha: head,
        head_generation: 0,
        submitted_seq: 3,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    }));
    assert!(gate.is_unlocked());
}
