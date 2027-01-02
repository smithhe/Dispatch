//! Unit tests for head-generation reverts and out-of-order review ingestion.

use crate::domain::ReviewVerdict;

use super::super::decision::{ReviewGateBlockReason, ReviewGateDecision};
use super::super::gate::ReviewGate;
use super::super::records::RecordedReview;
use super::super::types::ReviewGateError;
use super::helpers::{review, sample_gate, sha};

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
    let decoded: ReviewGate = serde_json::from_str(&encoded).expect("roundtrip out-of-order gate");
    assert_eq!(decoded, gate4);

    // `targeted_active_head` must also enforce PR equality for externally supplied records.
    let foreign_recorded: RecordedReview = serde_json::from_str(&format!(
        r#"{{"review":{{"id":"r_foreign","pr":{{"repository":"acme/dispatch","number":99}},"reviewer":"alice","commit_sha":"{sha_b}","verdict":"APPROVE","submitted_seq":1}},"head_generation":1}}"#
    ))
    .unwrap();
    assert!(!gate4.targeted_active_head(&foreign_recorded));
}
