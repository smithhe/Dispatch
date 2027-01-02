//! Unit tests for fail-closed deserialization and JSON round-tripping of review gate types.

use crate::domain::ReviewVerdict;

use super::super::gate::ReviewGate;
use super::super::policy::ReviewPolicy;
use super::super::types::PullRequestRef;
use super::helpers::{review, sample_gate, sha};

#[test]
fn deserialization_validates_history_generations_denies_unknown_fields_and_roundtrips() {
    let bad_pr = r#"{"repository":"acme/dispatch","number":0}"#;
    assert!(serde_json::from_str::<PullRequestRef>(bad_pr).is_err());

    let bad_policy = r#"{"required_approvals":0,"block_on_request_changes":true}"#;
    assert!(serde_json::from_str::<ReviewPolicy>(bad_policy).is_err());

    let sha1 = sha('f');
    let sha2 = sha('e');

    // Missing `policy` fails closed.
    let missing_policy = format!(
        r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "head_generation": 0,
                "head_history": ["{sha1}"],
                "reviews": []
            }}"#
    );
    assert!(serde_json::from_str::<ReviewGate>(&missing_policy).is_err());

    // Missing `head_generation` or missing `head_history` fails closed.
    let missing_gen = format!(
        r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "head_history": ["{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": []
            }}"#
    );
    assert!(serde_json::from_str::<ReviewGate>(&missing_gen).is_err());

    let missing_history = format!(
        r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "head_generation": 0,
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": []
            }}"#
    );
    assert!(serde_json::from_str::<ReviewGate>(&missing_history).is_err());

    // Adjacent duplicate SHAs in `head_history` or mismatched `head_generation` are rejected.
    let adj_dup_history = format!(
        r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "head_generation": 1,
                "head_history": ["{sha1}", "{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": []
            }}"#
    );
    assert!(serde_json::from_str::<ReviewGate>(&adj_dup_history).is_err());

    let mismatched_gen_history = format!(
        r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha2}",
                "head_generation": 2,
                "head_history": ["{sha1}", "{sha2}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": []
            }}"#
    );
    assert!(serde_json::from_str::<ReviewGate>(&mismatched_gen_history).is_err());

    // Unknown fields on gate or review are rejected.
    let unknown_field = format!(
        r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "head_generation": 0,
                "head_history": ["{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [],
                "extra": true
            }}"#
    );
    assert!(serde_json::from_str::<ReviewGate>(&unknown_field).is_err());

    // Review with head_generation > gate.head_generation is rejected.
    let future_review_gen = format!(
        r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "head_generation": 0,
                "head_history": ["{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{
                        "review": {{"id":"r1","pr":{{"repository":"acme/dispatch","number":1}},"reviewer":"alice","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":1}},
                        "head_generation": 1
                    }}
                ]
            }}"#
    );
    assert!(serde_json::from_str::<ReviewGate>(&future_review_gen).is_err());

    // Duplicate review ID is rejected.
    let dup_gate = format!(
        r#"{{
                "pr": {{"repository":"acme/dispatch","number":1}},
                "author": "dev",
                "head_sha": "{sha1}",
                "head_generation": 0,
                "head_history": ["{sha1}"],
                "policy": {{"required_approvals":1,"block_on_request_changes":true}},
                "reviews": [
                    {{
                        "review": {{"id":"r1","pr":{{"repository":"acme/dispatch","number":1}},"reviewer":"alice","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":1}},
                        "head_generation": 0
                    }},
                    {{
                        "review": {{"id":"r1","pr":{{"repository":"acme/dispatch","number":1}},"reviewer":"bob","commit_sha":"{sha1}","verdict":"APPROVE","submitted_seq":2}},
                        "head_generation": 0
                    }}
                ]
            }}"#
    );
    assert!(serde_json::from_str::<ReviewGate>(&dup_gate).is_err());

    // Valid ReviewGate round-trips cleanly.
    let mut gate = sample_gate(sha1.clone(), 1);
    gate.record_review_for_current_generation(review(
        "r_ok",
        42,
        "alice",
        sha1,
        ReviewVerdict::Approve,
        1,
    ))
    .unwrap();
    let serialized = serde_json::to_string(&gate).expect("serialize gate");
    let roundtripped: ReviewGate = serde_json::from_str(&serialized).expect("roundtrip gate");
    assert_eq!(roundtripped, gate);
}
