//! Unit tests for review verdicts, sticky change requests, and stale-approval gating.

use crate::domain::ReviewVerdict;
use crate::ids::ReviewId;

use super::super::decision::{ReviewGateBlockReason, ReviewGateDecision};
use super::super::gate::ReviewGate;
use super::super::types::ReviewGateError;
use super::helpers::{pr, review, sample_gate, sha};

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
