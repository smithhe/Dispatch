//! Unit tests for idempotent review dismissal and non-resurrection of superseded approvals.

use crate::domain::ReviewVerdict;
use crate::ids::ReviewId;

use super::super::decision::{ReviewGateBlockReason, ReviewGateDecision};
use super::super::gate::ReviewGate;
use super::super::types::ReviewGateError;
use super::helpers::{review, sample_gate, sha};

#[test]
fn dismiss_review_revokes_approvals_and_clears_request_changes_idempotently() {
    let sha1 = sha('a');
    let mut gate = sample_gate(sha1.clone(), 1);

    let approve_id = ReviewId::new("rev-approve").unwrap();
    gate.record_review_for_current_generation(review(
        approve_id.as_str(),
        42,
        "alice",
        sha1.clone(),
        ReviewVerdict::Approve,
        1,
    ))
    .unwrap();
    assert!(matches!(
        gate.evaluate(),
        ReviewGateDecision::Unlocked {
            valid_approvals: 1,
            ..
        }
    ));

    // Dismissing approval relocks the gate and is idempotent on repeat.
    assert!(gate.dismiss_review(&approve_id).unwrap());
    assert!(!gate.dismiss_review(&approve_id).unwrap());
    assert!(gate.reviews()[0].is_dismissed());
    assert!(matches!(
        gate.evaluate(),
        ReviewGateDecision::Locked { ref reasons, .. }
            if reasons == &vec![ReviewGateBlockReason::InsufficientApprovals {
                current: 0,
                required: 1,
            }]
    ));

    // Dismissing a RequestChanges unblocks the reviewer cleanly.
    let rc_id = ReviewId::new("rev-rc").unwrap();
    gate.record_review_for_current_generation(review(
        rc_id.as_str(),
        42,
        "bob",
        sha1.clone(),
        ReviewVerdict::RequestChanges,
        2,
    ))
    .unwrap();
    assert!(matches!(
        gate.evaluate(),
        ReviewGateDecision::Locked { ref reasons, .. }
            if reasons.contains(&ReviewGateBlockReason::ChangesRequested {
                reviewers: vec!["bob".to_string()]
            })
    ));
    assert!(gate.dismiss_review(&rc_id).unwrap());
    assert!(matches!(
        gate.evaluate(),
        ReviewGateDecision::Locked { ref reasons, .. }
            if !reasons.iter().any(|r| matches!(r, ReviewGateBlockReason::ChangesRequested { .. }))
    ));

    // Unknown review ID fails cleanly.
    let missing = ReviewId::new("rev-missing").unwrap();
    assert_eq!(
        gate.dismiss_review(&missing),
        Err(ReviewGateError::ReviewNotFound(missing))
    );

    // Dismissed flag survives JSON serialization roundtrip.
    let json = serde_json::to_string(&gate).expect("serialize");
    let roundtripped: ReviewGate = serde_json::from_str(&json).expect("deserialize");
    assert_eq!(roundtripped, gate);
}

#[test]
fn dismissing_later_review_does_not_resurrect_older_superseded_approval() {
    let sha1 = sha('a');
    let mut gate = sample_gate(sha1.clone(), 1);

    // Alice approves (seq 100), then submits RequestChanges (seq 200), then seq 200 is dismissed.
    gate.record_review_for_current_generation(review(
        "rev-100",
        42,
        "alice",
        sha1.clone(),
        ReviewVerdict::Approve,
        100,
    ))
    .unwrap();
    gate.record_review_for_current_generation(review(
        "rev-200",
        42,
        "alice",
        sha1.clone(),
        ReviewVerdict::RequestChanges,
        200,
    ))
    .unwrap();
    assert!(
        gate.dismiss_review(&ReviewId::new("rev-200").unwrap())
            .unwrap()
    );

    // Older approval (seq 100 <= 200) MUST NOT be resurrected.
    assert!(matches!(
        gate.evaluate(),
        ReviewGateDecision::Locked { ref reasons, .. }
            if reasons == &vec![ReviewGateBlockReason::InsufficientApprovals {
                current: 0,
                required: 1,
            }]
    ));

    // Same when a reviewer submits two approvals and the newer one is dismissed.
    gate.record_review_for_current_generation(review(
        "rev-300",
        42,
        "alice",
        sha1.clone(),
        ReviewVerdict::Approve,
        300,
    ))
    .unwrap();
    gate.record_review_for_current_generation(review(
        "rev-400",
        42,
        "alice",
        sha1.clone(),
        ReviewVerdict::Approve,
        400,
    ))
    .unwrap();
    assert!(
        gate.dismiss_review(&ReviewId::new("rev-400").unwrap())
            .unwrap()
    );
    assert!(matches!(gate.evaluate(), ReviewGateDecision::Locked { .. }));

    // Even an already-dismissed Comment entry (seq 500) suppresses earlier approvals,
    // while a fresh subsequent approval (seq 600 > 500) unlocks cleanly.
    gate.record_review_for_current_generation(review(
        "rev-450",
        42,
        "alice",
        sha1.clone(),
        ReviewVerdict::Approve,
        450,
    ))
    .unwrap();
    gate.record_review_for_current_generation(review(
        "rev-500",
        42,
        "alice",
        sha1.clone(),
        ReviewVerdict::Comment,
        500,
    ))
    .unwrap();
    assert!(
        gate.dismiss_review(&ReviewId::new("rev-500").unwrap())
            .unwrap()
    );
    assert!(matches!(gate.evaluate(), ReviewGateDecision::Locked { .. }));

    gate.record_review_for_current_generation(review(
        "rev-600",
        42,
        "alice",
        sha1,
        ReviewVerdict::Approve,
        600,
    ))
    .unwrap();
    assert!(matches!(
        gate.evaluate(),
        ReviewGateDecision::Unlocked {
            valid_approvals: 1,
            ..
        }
    ));
}
