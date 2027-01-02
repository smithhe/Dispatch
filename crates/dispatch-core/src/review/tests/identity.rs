//! Unit tests for reviewer/author identity normalization and deduplication.

use crate::domain::ReviewVerdict;
use crate::ids::ReviewId;

use super::super::gate::ReviewGate;
use super::super::policy::ReviewPolicy;
use super::super::records::ReviewRecord;
use super::super::types::ReviewGateError;
use super::helpers::{pr, review, sample_gate, sha};

#[test]
fn case_variants_do_not_inflate_approvals_and_superseded_approvals_are_not_stale() {
    let sha1 = sha('c');
    let sha2 = sha('d');
    let mut gate = sample_gate(sha1.clone(), 2);

    gate.record_review_for_current_generation(review(
        "r1",
        42,
        "Alice",
        sha1.clone(),
        ReviewVerdict::Approve,
        1,
    ))
    .unwrap();
    gate.record_review_for_current_generation(review(
        "r2",
        42,
        "alice",
        sha1.clone(),
        ReviewVerdict::Approve,
        2,
    ))
    .unwrap();
    assert_eq!(gate.active_approvers_for_head(), vec!["alice"]);
    assert!(gate.can_merge(&sha1).is_err());

    gate.record_review_for_current_generation(review(
        "r3",
        42,
        "ALICE",
        sha1,
        ReviewVerdict::RequestChanges,
        3,
    ))
    .unwrap();
    gate.advance_head(sha2).unwrap();
    assert!(gate.stale_approvals().is_empty());
}

#[test]
fn normalize_identity_rejects_control_chars_and_invisible_unicode() {
    let sha1 = sha('1');
    let policy = ReviewPolicy::default();

    for bad in [
        "alice\0",
        "alice\nbob",
        "alice\r",
        "alice\u{200b}",
        "\u{200b}alice",
        "\u{00a0}alice",
        "alice bob",
        "alicé",
    ] {
        assert_eq!(
            ReviewGate::new(pr(42), bad, sha1.clone(), policy),
            Err(ReviewGateError::InvalidIdentity { field: "PR author" }),
            "expected author {bad:?} to be rejected"
        );
        assert_eq!(
            ReviewRecord::new(
                ReviewId::new("r1").unwrap(),
                pr(42),
                bad,
                sha1.clone(),
                ReviewVerdict::Approve,
                1,
                "note",
            ),
            Err(ReviewGateError::InvalidIdentity { field: "reviewer" }),
            "expected reviewer {bad:?} to be rejected"
        );
    }
}
