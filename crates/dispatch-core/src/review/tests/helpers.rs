//! Shared test constructors for pull-request review gate unit tests.

use crate::domain::ReviewVerdict;
use crate::ids::{GitCommitSha, ReviewId};
use crate::policy::RepoIdentifier;

use super::super::gate::ReviewGate;
use super::super::policy::ReviewPolicy;
use super::super::records::ReviewRecord;
use super::super::types::PullRequestRef;

pub(super) fn sha(ch: char) -> GitCommitSha {
    GitCommitSha::parse(ch.to_string().repeat(40)).unwrap()
}

pub(super) fn pr(num: i64) -> PullRequestRef {
    PullRequestRef::new(RepoIdentifier::parse("acme/dispatch").unwrap(), num).unwrap()
}

pub(super) fn sample_gate(head: GitCommitSha, required_approvals: i32) -> ReviewGate {
    let policy = ReviewPolicy::new(required_approvals, true).unwrap();
    ReviewGate::new(pr(42), "author_agent", head, policy).unwrap()
}

pub(super) fn review(
    id: &str,
    pr_num: i64,
    reviewer: &str,
    commit_sha: GitCommitSha,
    verdict: ReviewVerdict,
    seq: i64,
) -> ReviewRecord {
    ReviewRecord::new(
        ReviewId::new(id).unwrap(),
        pr(pr_num),
        reviewer,
        commit_sha,
        verdict,
        seq,
        "review note",
    )
    .unwrap()
}
