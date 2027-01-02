use crate::domain::review_gate::{
    AdvanceHeadOutcome, BLOCK_CHANGES_REQUESTED, BLOCK_INSUFFICIENT_APPROVALS,
    BLOCK_STALE_APPROVALS_ONLY, RecordReviewError, ReviewEntry, ReviewPolicyError,
    ReviewPolicyKernel, ReviewVerdict, ReviewerStanding, advance_head_kernel,
    check_record_review_kernel, dismiss_review_flag, evaluate_review_gate_kernel,
    reviewer_standing_kernel, validate_review_policy,
};

fn ok_policy(req: i32, block_on_rc: bool) -> ReviewPolicyKernel {
    match validate_review_policy(req, block_on_rc) {
        Ok(p) => p,
        Err(_) => unreachable!(),
    }
}

fn any_verdict() -> ReviewVerdict {
    match kani::any::<u8>() % 3 {
        0 => ReviewVerdict::Approve,
        1 => ReviewVerdict::RequestChanges,
        _ => ReviewVerdict::Comment,
    }
}

/// Direct production proof over `review_gate::validate_review_policy` across the ENTIRE
/// 32-bit `i32` domain.
#[kani::proof]
fn verify_review_policy_rejects_non_positive_approvals() {
    let required: i32 = kani::any();
    let block_on_rc: bool = kani::any();
    match validate_review_policy(required, block_on_rc) {
        Ok(p) => {
            assert!(required >= 1);
            assert!(p.required_approvals() == required);
            assert!(p.block_on_request_changes() == block_on_rc);
        }
        Err(ReviewPolicyError::InvalidRequiredApprovals) => {
            assert!(required < 1);
        }
    }
}

/// Direct production proof over `advance_head_kernel`, `check_record_review_kernel`, and
/// `evaluate_review_gate_kernel`: missing, comment-only, author self-approval, stale-SHA,
/// and sticky `RequestChanges` all keep the gate locked.
#[kani::proof]
#[kani::unwind(3)]
fn verify_missing_stale_comment_and_sticky_rc_lock_gate() {
    let head_a: u8 = kani::any();
    let head_b: u8 = kani::any();
    kani::assume(head_a != head_b);

    let req: i32 = kani::any();
    kani::assume((1..=3).contains(&req));
    let policy = ok_policy(req, true);
    let author: u8 = 0;
    let hist_a = [head_a];

    // 1. Missing verdicts never unlock merge.
    let eval0 = evaluate_review_gate_kernel(&author, &head_a, 0, &hist_a, policy, &[]);
    assert!(!eval0.unlocked);
    assert!((eval0.block_mask & BLOCK_INSUFFICIENT_APPROVALS) != 0);

    // 2. Comment-only reviews never unlock merge.
    let comment = ReviewEntry {
        reviewer: 1,
        commit_sha: head_a,
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::Comment,
        dismissed: false,
    };
    assert!(check_record_review_kernel(&author, 0, &[], &comment, true, false).is_ok());
    let one = [comment];
    assert!(!evaluate_review_gate_kernel(&author, &head_a, 0, &hist_a, policy, &one).unlocked);

    // 3. Author self-approval is rejected fail-closed.
    let self_approve = ReviewEntry {
        reviewer: 0,
        commit_sha: head_a,
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    };
    assert!(matches!(
        check_record_review_kernel(&author, 0, &one, &self_approve, true, false),
        Err(RecordReviewError::AuthorCannotReviewOwnPr)
    ));

    // 4. Stale-SHA approval targeting head_b while head is head_a never unlocks merge.
    let stale_approve = ReviewEntry {
        reviewer: 1,
        commit_sha: head_b,
        head_generation: 0,
        submitted_seq: 2,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    };
    assert!(check_record_review_kernel(&author, 0, &one, &stale_approve, true, false).is_ok());
    let two = [comment, stale_approve];
    let eval_stale = evaluate_review_gate_kernel(&author, &head_a, 0, &hist_a, policy, &two);
    assert!(!eval_stale.unlocked);
    assert!((eval_stale.block_mask & BLOCK_STALE_APPROVALS_ONLY) != 0);

    // 5. Sticky RequestChanges blocks merge on the current head AND persists across advance_head
    //    even if another reviewer approves the new head.
    let rc = ReviewEntry {
        reviewer: 2,
        commit_sha: head_a,
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::RequestChanges,
        dismissed: false,
    };
    assert!(check_record_review_kernel(&author, 0, &[], &rc, true, false).is_ok());
    let Ok(AdvanceHeadOutcome::Advanced { next_generation }) =
        advance_head_kernel(&head_a, 0, &head_b)
    else {
        unreachable!()
    };
    assert!(next_generation == 1);
    let approve_b = ReviewEntry {
        reviewer: 1,
        commit_sha: head_b,
        head_generation: 1,
        submitted_seq: 2,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    };
    assert!(check_record_review_kernel(&author, 1, &[rc], &approve_b, true, false).is_ok());
    let hist_ab = [head_a, head_b];
    let reviews2 = [rc, approve_b];
    let eval2 =
        evaluate_review_gate_kernel(&author, &head_b, 1, &hist_ab, ok_policy(1, true), &reviews2);
    assert!(!eval2.unlocked);
    assert!(eval2.valid_approvals == 1);
    assert!(eval2.changes_requested_count == 1);
    assert!((eval2.block_mask & BLOCK_CHANGES_REQUESTED) != 0);
}

/// Direct production proof over `check_record_review_kernel` and `evaluate_review_gate_kernel`:
/// per-reviewer approval deduplication and duplicate `(reviewer, submitted_seq)` rejection.
#[kani::proof]
#[kani::unwind(4)]
fn verify_per_reviewer_quorum_deduplication() {
    let head: u8 = kani::any();
    let reviewer: u8 = kani::any();
    kani::assume(reviewer != 0);

    let author: u8 = 0;
    let history = [head];
    let policy = ok_policy(2, true);

    let r1 = ReviewEntry {
        reviewer,
        commit_sha: head,
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    };
    assert!(check_record_review_kernel(&author, 0, &[], &r1, true, false).is_ok());

    let r2 = ReviewEntry {
        reviewer,
        commit_sha: head,
        head_generation: 0,
        submitted_seq: 2,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    };
    assert!(check_record_review_kernel(&author, 0, &[r1], &r2, true, false).is_ok());

    let two = [r1, r2];
    let eval1 = evaluate_review_gate_kernel(&author, &head, 0, &history, policy, &two);
    assert!(eval1.changes_requested_count == 0);
    assert!(eval1.valid_approvals == 1);
    assert!(!eval1.unlocked);

    // Duplicate (reviewer, submitted_seq) is rejected fail-closed.
    assert!(matches!(
        check_record_review_kernel(&author, 0, &two, &r2, true, false),
        Err(RecordReviewError::DuplicateSubmissionSequence)
    ));

    // Adding a second distinct non-author reviewer satisfies the 2-approval quorum.
    let other_reviewer: u8 = kani::any();
    kani::assume(other_reviewer != 0 && other_reviewer != reviewer);
    let r3 = ReviewEntry {
        reviewer: other_reviewer,
        commit_sha: head,
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    };
    assert!(check_record_review_kernel(&author, 0, &two, &r3, true, false).is_ok());

    let three = [r1, r2, r3];
    let eval2 = evaluate_review_gate_kernel(&author, &head, 0, &history, policy, &three);
    assert!(eval2.changes_requested_count == 0);
    assert!(eval2.valid_approvals == 2);
    assert!(eval2.unlocked);
    assert!(eval2.block_mask == 0);
}

/// Direct production proof over `advance_head_kernel`, `check_record_review_kernel`, and
/// `evaluate_review_gate_kernel`: reverting `A -> B -> A` stays locked until re-approved at gen 2.
#[kani::proof]
#[kani::unwind(4)]
fn verify_same_sha_revert_stays_locked() {
    let sha_a: u8 = kani::any();
    let sha_b: u8 = kani::any();
    kani::assume(sha_a != sha_b);

    let author: u8 = 0;
    let policy = ok_policy(1, true);

    // No-op advance to the same SHA does NOT increment head_generation.
    assert!(matches!(
        advance_head_kernel(&sha_a, 0, &sha_a),
        Ok(AdvanceHeadOutcome::Unchanged { head_generation: 0 })
    ));

    // Fresh approval on (sha_a, gen 0) unlocks merge.
    let r1 = ReviewEntry {
        reviewer: 1,
        commit_sha: sha_a,
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    };
    assert!(check_record_review_kernel(&author, 0, &[], &r1, true, false).is_ok());
    let h0 = [sha_a];
    assert!(evaluate_review_gate_kernel(&author, &sha_a, 0, &h0, policy, &[r1]).unlocked);

    // Advancing to sha_b (gen 1) invalidates gen-0 approval.
    let Ok(AdvanceHeadOutcome::Advanced {
        next_generation: g1,
    }) = advance_head_kernel(&sha_a, 0, &sha_b)
    else {
        unreachable!()
    };
    assert!(g1 == 1);
    let h1 = [sha_a, sha_b];
    assert!(!evaluate_review_gate_kernel(&author, &sha_b, 1, &h1, policy, &[r1]).unlocked);

    // Reverting back to sha_a (gen 2) MUST KEEP THE GATE LOCKED.
    let Ok(AdvanceHeadOutcome::Advanced {
        next_generation: g2,
    }) = advance_head_kernel(&sha_b, 1, &sha_a)
    else {
        unreachable!()
    };
    assert!(g2 == 2);
    let h2 = [sha_a, sha_b, sha_a];
    assert!(!evaluate_review_gate_kernel(&author, &sha_a, 2, &h2, policy, &[r1]).unlocked);

    // Delayed gen-0 approval stays stale; future gen-3 review is rejected fail-closed.
    let delayed = ReviewEntry {
        reviewer: 2,
        commit_sha: sha_a,
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    };
    assert!(check_record_review_kernel(&author, 2, &[r1], &delayed, true, false).is_ok());
    let two = [r1, delayed];
    let future = ReviewEntry {
        reviewer: 2,
        commit_sha: sha_a,
        head_generation: 3,
        submitted_seq: 2,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    };
    assert!(matches!(
        check_record_review_kernel(&author, 2, &two, &future, true, false),
        Err(RecordReviewError::FutureHeadGeneration {
            review_generation: 3,
            current_generation: 2,
        })
    ));
    assert!(!evaluate_review_gate_kernel(&author, &sha_a, 2, &h2, policy, &two).unlocked);

    // Fresh approval bound to (sha_a, gen 2) re-unlocks merge.
    let fresh = ReviewEntry {
        reviewer: 1,
        commit_sha: sha_a,
        head_generation: 2,
        submitted_seq: 2,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    };
    assert!(check_record_review_kernel(&author, 2, &two, &fresh, true, false).is_ok());
    let three = [r1, delayed, fresh];
    assert!(evaluate_review_gate_kernel(&author, &sha_a, 2, &h2, policy, &three).unlocked);
}

/// Direct production proof over `advance_head_kernel`, `check_record_review_kernel`,
/// `reviewer_standing_kernel`, and `evaluate_review_gate_kernel`:
/// `RequestChanges(B)` -> revert to `A` -> `Approve(A)` recovers without deadlock.
#[kani::proof]
#[kani::unwind(3)]
fn verify_rc_on_b_revert_to_a_recovers_without_deadlock() {
    let sha_a: u8 = kani::any();
    let sha_b: u8 = kani::any();
    let sha_c: u8 = kani::any();
    kani::assume(sha_a != sha_b && sha_b != sha_c && sha_a != sha_c);

    let author: u8 = 0;
    let policy = ok_policy(1, true);

    let Ok(AdvanceHeadOutcome::Advanced {
        next_generation: g1,
    }) = advance_head_kernel(&sha_a, 0, &sha_b)
    else {
        unreachable!()
    };
    assert!(g1 == 1);

    // Reviewer 2 submits RequestChanges on sha_b (gen 1).
    let rc = ReviewEntry {
        reviewer: 2,
        commit_sha: sha_b,
        head_generation: 1,
        submitted_seq: 1,
        verdict: ReviewVerdict::RequestChanges,
        dismissed: false,
    };
    assert!(check_record_review_kernel(&author, 1, &[], &rc, true, false).is_ok());

    // Head reverts to sha_a (gen 2): sticky RequestChanges keeps gate locked.
    let Ok(AdvanceHeadOutcome::Advanced {
        next_generation: g2,
    }) = advance_head_kernel(&sha_b, 1, &sha_a)
    else {
        unreachable!()
    };
    assert!(g2 == 2);
    let h2 = [sha_a, sha_b, sha_a];
    let eval_locked = evaluate_review_gate_kernel(&author, &sha_a, 2, &h2, policy, &[rc]);
    assert!(!eval_locked.unlocked);
    assert!(eval_locked.changes_requested_count == 1);
    assert!(eval_locked.valid_approvals == 0);

    // Reviewer 2 submits Approve on (sha_a, gen 2) with submitted_seq > rc.submitted_seq:
    // clears RequestChanges without deadlock and unlocks merge.
    let recover = ReviewEntry {
        reviewer: 2,
        commit_sha: sha_a,
        head_generation: 2,
        submitted_seq: 2,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    };
    assert!(check_record_review_kernel(&author, 2, &[rc], &recover, true, false).is_ok());
    let two = [rc, recover];
    let eval_recovered = evaluate_review_gate_kernel(&author, &sha_a, 2, &h2, policy, &two);
    assert!(eval_recovered.unlocked);
    assert!(eval_recovered.changes_requested_count == 0);
    assert!(eval_recovered.valid_approvals == 1);

    // Subsequent advance to sha_c (gen 3) demotes the cleared approval to StaleApproval without
    // resurrecting the previously cleared RequestChanges objection.
    let Ok(AdvanceHeadOutcome::Advanced {
        next_generation: g3,
    }) = advance_head_kernel(&sha_a, 2, &sha_c)
    else {
        unreachable!()
    };
    assert!(g3 == 3);
    let h3 = [sha_a, sha_b, sha_a, sha_c];
    assert!(matches!(
        reviewer_standing_kernel(&author, &sha_c, 3, &h3, &two, &2),
        ReviewerStanding::StaleApproval {
            latest_review_index: 1
        }
    ));
    let eval_stale = evaluate_review_gate_kernel(&author, &sha_c, 3, &h3, policy, &two);
    assert!(!eval_stale.unlocked);
    assert!(eval_stale.changes_requested_count == 0);
    assert!(eval_stale.valid_approvals == 0);
    assert!(eval_stale.stale_approvals == 1);
    assert!((eval_stale.block_mask & BLOCK_STALE_APPROVALS_ONLY) != 0);
}

/// Independent direct-quantifier specification oracle checking the algebraic max-reduction
/// used inside production `reviewer_standing_kernel` and `evaluate_review_gate_kernel`.
fn spec_standing_class(
    author: u8,
    head_sha: u8,
    head_gen: i64,
    history: &[u8],
    reviews: &[ReviewEntry<u8, u8>],
    reviewer: u8,
) -> u8 {
    // 0 = None, 1 = ApprovedOnHead, 2 = StaleApproval, 3 = ChangesRequested
    if reviewer == author {
        return 0;
    }
    let mut has_dismissed = false;
    let mut max_dismissed_seq: i64 = 0;
    let mut has_rc = false;
    let mut i = 0;
    while i < reviews.len() {
        let r = reviews[i];
        if r.reviewer == reviewer {
            if r.dismissed {
                if !has_dismissed || r.submitted_seq > max_dismissed_seq {
                    max_dismissed_seq = r.submitted_seq;
                }
                has_dismissed = true;
            } else if r.verdict == ReviewVerdict::RequestChanges {
                has_rc = true;
            }
        }
        i += 1;
    }

    let mut has_any_approve = false;
    let mut has_active_approve = false;
    let mut has_clearing_active = false;
    let mut has_clearing_stale = false;

    let mut i = 0;
    while i < reviews.len() {
        let r = reviews[i];
        if r.reviewer == reviewer
            && !r.dismissed
            && r.verdict == ReviewVerdict::Approve
            && !(has_dismissed && r.submitted_seq <= max_dismissed_seq)
        {
            has_any_approve = true;
            // Independent inline checks (never delegating to production `targeted_active_head_kernel`)
            // so mutating SHA or generation checks in production is caught by Kani.
            let targeted = r.head_generation >= 0
                && (r.head_generation as u64) < (history.len() as u64)
                && history[r.head_generation as usize] == r.commit_sha;
            let active = r.commit_sha == head_sha && r.head_generation == head_gen;
            if active {
                has_active_approve = true;
            }
            if has_rc && targeted {
                let mut clears_all_rcs = true;
                let mut j = 0;
                while j < reviews.len() {
                    let rc = reviews[j];
                    if rc.reviewer == reviewer
                        && !rc.dismissed
                        && rc.verdict == ReviewVerdict::RequestChanges
                        && !(r.head_generation >= rc.head_generation
                            && r.submitted_seq > rc.submitted_seq)
                    {
                        clears_all_rcs = false;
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
        i += 1;
    }

    if has_rc {
        if has_clearing_active {
            1
        } else if has_clearing_stale {
            2
        } else {
            3
        }
    } else if has_active_approve {
        1
    } else if has_any_approve {
        2
    } else {
        0
    }
}

/// Direct production proof over `advance_head_kernel`, `check_record_review_kernel`,
/// `reviewer_standing_kernel`, and `evaluate_review_gate_kernel` on an arbitrary 3-step
/// symbolic trace against the independent quantifier oracle.
#[kani::proof]
#[kani::unwind(4)]
fn verify_symbolic_sticky_rc_clearing_and_policy_equivalence() {
    let req: i32 = kani::any();
    kani::assume((1..=3).contains(&req));
    let block_on_rc: bool = kani::any();
    let init_sha: u8 = kani::any::<u8>() & 0b1;

    let author: u8 = 0;
    let policy = ok_policy(req, block_on_rc);
    let mut head_sha = init_sha;
    let mut head_gen = 0i64;
    let mut history = [init_sha, 0, 0, 0];
    let mut history_len = 1usize;
    let mut reviews = [ReviewEntry {
        reviewer: 0u8,
        commit_sha: 0u8,
        head_generation: 0i64,
        submitted_seq: 1i64,
        verdict: ReviewVerdict::Comment,
        dismissed: false,
    }; 3];
    let mut len = 0usize;

    let mut step = 0usize;
    while step < 3 {
        if kani::any::<bool>() {
            let next_sha = kani::any::<u8>() & 0b1;
            if let Ok(AdvanceHeadOutcome::Advanced { next_generation }) =
                advance_head_kernel(&head_sha, head_gen, &next_sha)
            {
                head_sha = next_sha;
                head_gen = next_generation;
                history[history_len] = next_sha;
                history_len += 1;
            }
        } else {
            let rev = ReviewEntry {
                reviewer: kani::any::<u8>() & 0b11,
                commit_sha: kani::any::<u8>() & 0b1,
                head_generation: i64::from(kani::any::<u8>() & 0b11),
                submitted_seq: i64::from(kani::any::<u8>() & 0b11),
                verdict: any_verdict(),
                dismissed: kani::any::<bool>(),
            };
            if check_record_review_kernel(&author, head_gen, &reviews[..len], &rev, true, false)
                .is_ok()
            {
                reviews[len] = rev;
                len += 1;
            }
        }
        step += 1;
    }

    let history_slice = &history[..history_len];
    let reviews_slice = &reviews[..len];
    assert!(head_gen >= 0 && (head_gen as usize) < history_slice.len());
    assert!(history_slice[head_gen as usize] == head_sha);

    // Universally verify `reviewer_standing_kernel == spec_standing_class` for any reviewer in 0..4.
    let probe_reviewer: u8 = kani::any::<u8>() & 0b11;
    let actual_probe = reviewer_standing_kernel(
        &author,
        &head_sha,
        head_gen,
        history_slice,
        reviews_slice,
        &probe_reviewer,
    );
    let actual_probe_class = match actual_probe {
        ReviewerStanding::None => 0,
        ReviewerStanding::ApprovedOnHead => 1,
        ReviewerStanding::StaleApproval { .. } => 2,
        ReviewerStanding::ChangesRequested => 3,
    };
    let expected_probe_class = spec_standing_class(
        author,
        head_sha,
        head_gen,
        history_slice,
        reviews_slice,
        probe_reviewer,
    );
    assert!(actual_probe_class == expected_probe_class);
    if probe_reviewer == 0 {
        assert!(actual_probe == ReviewerStanding::None);
    }

    // Aggregate exact oracle counts over non-author reviewers 1, 2, 3 (author 0 is always None).
    let mut expected_approvals: i32 = 0;
    let mut expected_stale: i32 = 0;
    let mut expected_rc: i32 = 0;
    let mut r_id: u8 = 1;
    while r_id < 4 {
        match spec_standing_class(
            author,
            head_sha,
            head_gen,
            history_slice,
            reviews_slice,
            r_id,
        ) {
            1 => expected_approvals += 1,
            2 => expected_stale += 1,
            3 => expected_rc += 1,
            _ => {}
        }
        r_id += 1;
    }

    let eval = evaluate_review_gate_kernel(
        &author,
        &head_sha,
        head_gen,
        history_slice,
        policy,
        reviews_slice,
    );
    let expected_blocking_rc = block_on_rc && expected_rc > 0;
    assert!(eval.valid_approvals == expected_approvals);
    assert!(eval.stale_approvals == expected_stale);
    assert!(eval.changes_requested_count == expected_rc);
    assert!(((eval.block_mask & BLOCK_CHANGES_REQUESTED) != 0) == expected_blocking_rc);
    assert!(((eval.block_mask & BLOCK_INSUFFICIENT_APPROVALS) != 0) == (expected_approvals < req));
    assert!(
        ((eval.block_mask & BLOCK_STALE_APPROVALS_ONLY) != 0)
            == (expected_approvals < req && expected_approvals == 0 && expected_stale > 0)
    );
    assert!(eval.unlocked == (expected_approvals >= req && !expected_blocking_rc));
}

/// Direct production proof over `check_record_review_kernel`, `dismiss_review_flag`,
/// `reviewer_standing_kernel`, and `evaluate_review_gate_kernel`: dismissing a later review
/// NEVER resurrects an earlier superseded approval.
#[kani::proof]
#[kani::unwind(4)]
fn verify_dismissed_review_never_resurrects_superseded_approval() {
    let head: u8 = kani::any();
    let reviewer: u8 = kani::any();
    kani::assume(reviewer != 0);
    let second_verdict = any_verdict();

    let author: u8 = 0;
    let history = [head];
    let policy = ok_policy(1, true);

    let r1 = ReviewEntry {
        reviewer,
        commit_sha: head,
        head_generation: 0,
        submitted_seq: 1,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    };
    assert!(check_record_review_kernel(&author, 0, &[], &r1, true, false).is_ok());
    assert!(evaluate_review_gate_kernel(&author, &head, 0, &history, policy, &[r1]).unlocked);

    // Dismissing a later review (Approve, RequestChanges, or Comment) supersedes earlier seq <= 2.
    let mut r2 = ReviewEntry {
        reviewer,
        commit_sha: head,
        head_generation: 0,
        submitted_seq: 2,
        verdict: second_verdict,
        dismissed: false,
    };
    assert!(check_record_review_kernel(&author, 0, &[r1], &r2, true, false).is_ok());
    assert!(dismiss_review_flag(&mut r2.dismissed));
    assert!(!dismiss_review_flag(&mut r2.dismissed));
    let two = [r1, r2];
    assert!(!evaluate_review_gate_kernel(&author, &head, 0, &history, policy, &two).unlocked);
    assert!(
        reviewer_standing_kernel(&author, &head, 0, &history, &two, &reviewer)
            == ReviewerStanding::None
    );

    // A fresh subsequent Approve (seq 3 > 2) unlocks cleanly.
    let r3 = ReviewEntry {
        reviewer,
        commit_sha: head,
        head_generation: 0,
        submitted_seq: 3,
        verdict: ReviewVerdict::Approve,
        dismissed: false,
    };
    assert!(check_record_review_kernel(&author, 0, &two, &r3, true, false).is_ok());
    let three = [r1, r2, r3];
    assert!(evaluate_review_gate_kernel(&author, &head, 0, &history, policy, &three).unlocked);
}
