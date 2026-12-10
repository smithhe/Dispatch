//! Per-PR tracked state, CI check-run aggregation, GitHub review mapping, and
//! [`dispatch_core::ReviewGate`] reconciliation.

use std::collections::{BTreeMap, BTreeSet};

use dispatch_core::{
    GitCommitSha, PullRequestRef, ReviewGate, ReviewGateDecision, ReviewGateError, ReviewId,
    ReviewPolicy, ReviewRecord, ReviewVerdict,
};
use tracing::{debug, warn};

use super::GitHubPollerError;
use super::client::PullRequestEtagCache;
use super::config::ReviewerActorFilter;
use super::store::{ReviewGateStore, ReviewGateStoreError};
use super::types::{
    CiStatus, CiSummary, GitHubCheckRun, GitHubPullRequest, GitHubReview, GitHubReviewState,
    PullRequestEvent, TrackedPullRequest,
};

const SUBMITTED_SEQ_TIEBREAKER_BITS: u32 = 20;
const SUBMITTED_SEQ_TIEBREAKER_MASK: u64 = (1u64 << SUBMITTED_SEQ_TIEBREAKER_BITS) - 1;
const MAX_SUBMITTED_AT_MILLIS: i64 = i64::MAX >> SUBMITTED_SEQ_TIEBREAKER_BITS;

/// Mutable per-PR observation state (including committed conditional-GET ETags) retained across
/// poll cycles.
#[derive(Debug, Clone)]
pub struct PullRequestTrackerState {
    pub registration_id: u64,
    pub tracked: TrackedPullRequest,
    pub etags: PullRequestEtagCache,
    pub last_head_sha: Option<GitCommitSha>,
    pub last_is_draft: Option<bool>,
    pub last_base_ref: Option<String>,
    pub last_ci_summary: Option<CiSummary>,
    pub last_review_decision: Option<ReviewGateDecision>,
    pub ignored_review_ids: BTreeSet<ReviewId>,
}

impl PullRequestTrackerState {
    /// Initializes runtime tracking state for a newly registered pull request.
    pub fn new(registration_id: u64, tracked: TrackedPullRequest) -> Self {
        Self {
            registration_id,
            tracked,
            etags: PullRequestEtagCache::default(),
            last_head_sha: None,
            last_is_draft: None,
            last_base_ref: None,
            last_ci_summary: None,
            last_review_decision: None,
            ignored_review_ids: BTreeSet::new(),
        }
    }

    /// Updates registration metadata while preserving observed poll state and ETags.
    pub fn update_registration(&mut self, tracked: TrackedPullRequest) {
        self.tracked = tracked;
    }
}

/// Outcome of reconciling freshly fetched PR metadata.
#[derive(Debug)]
pub(crate) enum MetadataReconcileOutcome {
    /// PR remains open and active; returns the current head SHA, whether head changed,
    /// the latest persisted [`ReviewGate`], and any emitted events.
    Open {
        head_sha: GitCommitSha,
        head_changed: bool,
        gate: ReviewGate,
        events: Vec<PullRequestEvent>,
    },
    /// PR reached a terminal state (merged or closed) and should be untracked immediately.
    Terminal { events: Vec<PullRequestEvent> },
}

/// Reconciles freshly fetched GitHub PR metadata (`200 OK`) against persisted [`ReviewGate`]
/// state and emits structured [`PullRequestEvent`]s for meaningful transitions.
pub(crate) async fn reconcile_pull_request_metadata<S: ReviewGateStore>(
    state: &mut PullRequestTrackerState,
    pr_data: &GitHubPullRequest,
    default_policy: ReviewPolicy,
    store: &S,
) -> Result<MetadataReconcileOutcome, GitHubPollerError> {
    let org_id = state.tracked.org_id.clone();
    let ticket_id = state.tracked.ticket_id.clone();
    let pr = state.tracked.pr.clone();
    let base_ref = pr_data.base.ref_name.clone();

    if pr_data.merged {
        let merge_commit_sha = pr_data
            .merge_commit_sha
            .as_deref()
            .and_then(|raw| GitCommitSha::parse(raw).ok());
        return Ok(MetadataReconcileOutcome::Terminal {
            events: vec![PullRequestEvent::MergedAwaitingPostMergeVerification {
                org_id,
                ticket_id,
                pr,
                merge_commit_sha,
                merged_at: pr_data.merged_at,
                base_ref,
            }],
        });
    }

    if pr_data.state.eq_ignore_ascii_case("closed") {
        return Ok(MetadataReconcileOutcome::Terminal {
            events: vec![PullRequestEvent::ClosedWithoutMerge {
                org_id,
                ticket_id,
                pr,
                base_ref,
            }],
        });
    }

    let head_sha = GitCommitSha::parse(&pr_data.head.sha).map_err(|_| {
        GitHubPollerError::InvalidGitHubData(format!(
            "PR {}#{} returned invalid head SHA",
            pr.repository(),
            pr.number()
        ))
    })?;

    let mut events = Vec::new();
    let mut head_changed = false;
    let policy = state.tracked.review_policy.unwrap_or(default_policy);

    let gate = match store.get_gate(&org_id, &pr).await? {
        Some(existing) => {
            advance_existing_gate_if_needed(
                state,
                store,
                existing,
                &head_sha,
                &mut head_changed,
                &mut events,
            )
            .await?
        }
        None => {
            let author = pr_data
                .user
                .as_ref()
                .map(|u| u.login.as_str())
                .filter(|login| !login.trim().is_empty())
                .unwrap_or("unknown-author");
            let new_gate = ReviewGate::new(pr.clone(), author, head_sha.clone(), policy)
                .map_err(ReviewGateStoreError::from)?;

            match store
                .create_gate(&org_id, Some(&ticket_id), &new_gate)
                .await
            {
                Ok(()) => {
                    state.last_review_decision = Some(new_gate.evaluate());
                    new_gate
                }
                Err(ReviewGateStoreError::AlreadyExists(_)) => {
                    let loaded = store.get_gate(&org_id, &pr).await?.ok_or_else(|| {
                        ReviewGateStoreError::NotFound(format!(
                            "{}#{}",
                            pr.repository(),
                            pr.number()
                        ))
                    })?;
                    advance_existing_gate_if_needed(
                        state,
                        store,
                        loaded,
                        &head_sha,
                        &mut head_changed,
                        &mut events,
                    )
                    .await?
                }
                Err(other) => return Err(other.into()),
            }
        }
    };

    state.last_head_sha = Some(head_sha.clone());

    if let Some(prev_draft) = state.last_is_draft
        && prev_draft != pr_data.draft
    {
        events.push(PullRequestEvent::DraftStateChanged {
            org_id: org_id.clone(),
            ticket_id: ticket_id.clone(),
            pr: pr.clone(),
            is_draft: pr_data.draft,
        });
    }
    state.last_is_draft = Some(pr_data.draft);

    if let Some(prev_base) = state.last_base_ref.as_ref() {
        if prev_base != &base_ref {
            events.push(PullRequestEvent::TargetBranchChanged {
                org_id,
                ticket_id,
                pr,
                old_base: prev_base.clone(),
                new_base: base_ref.clone(),
            });
        }
    } else if let Some(expected) = state.tracked.expected_base_branch.as_ref()
        && expected != &base_ref
    {
        events.push(PullRequestEvent::TargetBranchChanged {
            org_id,
            ticket_id,
            pr,
            old_base: expected.clone(),
            new_base: base_ref.clone(),
        });
    }
    state.last_base_ref = Some(base_ref);

    Ok(MetadataReconcileOutcome::Open {
        head_sha,
        head_changed,
        gate,
        events,
    })
}

async fn advance_existing_gate_if_needed<S: ReviewGateStore>(
    state: &mut PullRequestTrackerState,
    store: &S,
    existing: ReviewGate,
    head_sha: &GitCommitSha,
    head_changed: &mut bool,
    events: &mut Vec<PullRequestEvent>,
) -> Result<ReviewGate, GitHubPollerError> {
    if state.last_review_decision.is_none() {
        state.last_review_decision = Some(existing.evaluate());
    }

    if existing.head_sha() == head_sha {
        return Ok(existing);
    }

    let org_id = state.tracked.org_id.clone();
    let ticket_id = state.tracked.ticket_id.clone();
    let pr = state.tracked.pr.clone();
    let old_sha = existing.head_sha().clone();

    let (updated, changed) = store.advance_head(&org_id, &pr, head_sha.clone()).await?;
    if changed {
        *head_changed = true;
        state.last_ci_summary = None;
        events.push(PullRequestEvent::HeadAdvanced {
            org_id: org_id.clone(),
            ticket_id: ticket_id.clone(),
            pr: pr.clone(),
            old_sha,
            new_sha: head_sha.clone(),
            head_generation: updated.head_generation(),
        });

        let new_decision = updated.evaluate();
        let status_changed = state
            .last_review_decision
            .as_ref()
            .is_some_and(|prev| review_decision_status_changed(prev, &new_decision));
        state.last_review_decision = Some(new_decision.clone());
        if status_changed {
            events.push(PullRequestEvent::ReviewGateUpdated {
                org_id,
                ticket_id,
                pr,
                head_generation: updated.head_generation(),
                decision: new_decision,
            });
        }
    }

    Ok(updated)
}

/// Aggregates GitHub check runs strictly scoped to `current_head_sha`.
///
/// Check runs targeting any other SHA are ignored so stale-SHA runs can never override a newer
/// head. When multiple check runs share the same `name` on `current_head_sha` (for example after
/// a CI rerun), the highest `id` wins.
pub fn aggregate_check_runs(
    current_head_sha: &GitCommitSha,
    check_runs: &[GitHubCheckRun],
) -> CiSummary {
    let mut latest_by_name: BTreeMap<&str, &GitHubCheckRun> = BTreeMap::new();
    for run in check_runs {
        if !run
            .head_sha
            .trim()
            .eq_ignore_ascii_case(current_head_sha.as_str())
        {
            continue;
        }
        latest_by_name
            .entry(run.name.as_str())
            .and_modify(|existing| {
                if run.id >= existing.id {
                    *existing = run;
                }
            })
            .or_insert(run);
    }

    let mut passing_checks = 0usize;
    let mut pending_checks = 0usize;
    let mut failing_checks = 0usize;
    let mut failing_names = BTreeSet::new();

    for (name, run) in &latest_by_name {
        if !run.status.trim().eq_ignore_ascii_case("completed") {
            pending_checks += 1;
            continue;
        }

        match run
            .conclusion
            .as_deref()
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("success" | "neutral" | "skipped") => {
                passing_checks += 1;
            }
            None => {
                pending_checks += 1;
            }
            Some(_) => {
                failing_checks += 1;
                failing_names.insert((*name).to_string());
            }
        }
    }

    let total_checks = latest_by_name.len();
    let status = if failing_checks > 0 {
        CiStatus::Failing
    } else if total_checks > 0 && pending_checks == 0 {
        CiStatus::Passing
    } else {
        CiStatus::Pending
    };

    CiSummary {
        head_sha: current_head_sha.clone(),
        status,
        total_checks,
        passing_checks,
        pending_checks,
        failing_checks,
        failing_check_names: failing_names.into_iter().collect(),
    }
}

/// Reconciles freshly fetched check runs for `current_head_sha` and emits
/// [`PullRequestEvent::CiStatusChanged`] only when the aggregated [`CiSummary`] changes.
pub(crate) fn reconcile_check_runs(
    state: &mut PullRequestTrackerState,
    current_head_sha: &GitCommitSha,
    check_runs: &[GitHubCheckRun],
) -> Option<PullRequestEvent> {
    if state.last_head_sha.as_ref() != Some(current_head_sha) {
        return None;
    }

    let summary = aggregate_check_runs(current_head_sha, check_runs);
    if state.last_ci_summary.as_ref() == Some(&summary) {
        return None;
    }

    state.last_ci_summary = Some(summary.clone());
    Some(PullRequestEvent::CiStatusChanged {
        org_id: state.tracked.org_id.clone(),
        ticket_id: state.tracked.ticket_id.clone(),
        pr: state.tracked.pr.clone(),
        summary,
    })
}

/// Computes a positive, submission-time-ordered `submitted_seq` for a GitHub review.
///
/// GitHub allocates `review.id` when a review draft is created rather than when it is submitted,
/// so deriving `submitted_seq` from `submitted_at` (with a deterministic low-bit tie-breaker from
/// `review.id`) preserves true chronological submission order even when an older pending draft is
/// submitted after a newer review. Falls back to `review.id` when `submitted_at` is absent.
pub(crate) fn derive_submitted_seq(review: &GitHubReview) -> Option<i64> {
    if review.id == 0 {
        return None;
    }
    if let Some(submitted_at) = review.submitted_at {
        let millis = submitted_at.timestamp_millis();
        if millis > 0 && millis <= MAX_SUBMITTED_AT_MILLIS {
            let seq = ((millis as u64) << SUBMITTED_SEQ_TIEBREAKER_BITS)
                | (review.id & SUBMITTED_SEQ_TIEBREAKER_MASK);
            if let Ok(seq_i64) = i64::try_from(seq)
                && seq_i64 > 0
            {
                return Some(seq_i64);
            }
        }
    }
    i64::try_from(review.id).ok().filter(|&seq| seq > 0)
}

/// Maps a single GitHub review DTO to a [`dispatch_core::ReviewRecord`] with deterministic
/// [`ReviewId`] (`gh-review-{id}`) and positive submission-ordered `submitted_seq`.
pub fn map_github_review(pr: &PullRequestRef, review: &GitHubReview) -> Option<ReviewRecord> {
    let verdict = match review.parsed_state() {
        GitHubReviewState::Approved => ReviewVerdict::Approve,
        GitHubReviewState::ChangesRequested => ReviewVerdict::RequestChanges,
        GitHubReviewState::Commented | GitHubReviewState::Dismissed => ReviewVerdict::Comment,
        GitHubReviewState::Pending | GitHubReviewState::Other(_) => return None,
    };

    let submitted_seq = derive_submitted_seq(review)?;
    let review_id = ReviewId::new(format!("gh-review-{}", review.id)).ok()?;
    let reviewer = review.user.as_ref()?.login.trim();
    if reviewer.is_empty() {
        return None;
    }
    let commit_sha = GitCommitSha::parse(review.commit_id.as_deref()?).ok()?;

    let mut summary = review.body.clone().unwrap_or_default();
    if matches!(review.parsed_state(), GitHubReviewState::Dismissed) && summary.trim().is_empty() {
        summary = "[dismissed]".to_string();
    }

    ReviewRecord::new(
        review_id,
        pr.clone(),
        reviewer,
        commit_sha,
        verdict,
        submitted_seq,
        summary,
    )
    .ok()
}

/// Reconciles freshly fetched GitHub reviews idempotently against `store`, recording new reviews,
/// revoking previously recorded reviews that transitioned to `DISMISSED`, and skipping filtered
/// actors, self-reviews, and malformed entries cleanly without crashing the poll cycle.
pub(crate) async fn reconcile_reviews<S: ReviewGateStore>(
    state: &mut PullRequestTrackerState,
    reviews: &[GitHubReview],
    default_filter: &ReviewerActorFilter,
    store: &S,
    mut gate: ReviewGate,
) -> Result<Option<PullRequestEvent>, GitHubPollerError> {
    let org_id = state.tracked.org_id.clone();
    let ticket_id = state.tracked.ticket_id.clone();
    let pr = state.tracked.pr.clone();
    let filter = state
        .tracked
        .reviewer_filter
        .clone()
        .unwrap_or_else(|| default_filter.clone());

    if state.last_review_decision.is_none() {
        state.last_review_decision = Some(gate.evaluate());
    }

    let mut sorted_reviews: Vec<&GitHubReview> = reviews.iter().collect();
    sorted_reviews.sort_by(|a, b| {
        a.submitted_at
            .cmp(&b.submitted_at)
            .then_with(|| a.id.cmp(&b.id))
    });

    for raw_review in sorted_reviews {
        let Some(record) = map_github_review(&pr, raw_review) else {
            debug!(
                pr_repo = %pr.repository(),
                pr_number = pr.number(),
                review_id = raw_review.id,
                state = %raw_review.state,
                "skipping unmapped or incomplete GitHub review"
            );
            continue;
        };

        if !filter.allows(record.reviewer()) {
            continue;
        }

        let review_id = record.id().clone();
        if state.ignored_review_ids.contains(&review_id) {
            continue;
        }

        let is_dismissed_now = matches!(raw_review.parsed_state(), GitHubReviewState::Dismissed);
        let existing_recorded = gate
            .reviews()
            .iter()
            .find(|recorded| recorded.review().id() == &review_id);

        if let Some(existing) = existing_recorded {
            if is_dismissed_now && !existing.is_dismissed() {
                let (updated_gate, _changed) =
                    store.dismiss_review(&org_id, &pr, &review_id).await?;
                gate = updated_gate;
            }
            continue;
        }

        let target_generation = resolve_submission_generation(&gate, record.commit_sha());

        match store
            .record_review(&org_id, &pr, record, Some(target_generation))
            .await
        {
            Ok(updated_gate) => {
                gate = updated_gate;
                if is_dismissed_now {
                    let (dismissed_gate, _) =
                        store.dismiss_review(&org_id, &pr, &review_id).await?;
                    gate = dismissed_gate;
                }
            }
            Err(ReviewGateStoreError::ReviewGate(ReviewGateError::DuplicateReviewId(_))) => {
                if is_dismissed_now {
                    let (dismissed_gate, _) =
                        store.dismiss_review(&org_id, &pr, &review_id).await?;
                    gate = dismissed_gate;
                }
            }
            Err(ReviewGateStoreError::ReviewGate(ReviewGateError::AuthorCannotReviewOwnPr {
                ..
            })) => {
                debug!(
                    pr_repo = %pr.repository(),
                    pr_number = pr.number(),
                    review_id = %review_id,
                    "ignoring decisive self-review by PR author per ReviewGate rules"
                );
                state.ignored_review_ids.insert(review_id);
            }
            Err(ReviewGateStoreError::ReviewGate(
                ReviewGateError::DuplicateSubmissionSequence { .. },
            )) => {
                warn!(
                    pr_repo = %pr.repository(),
                    pr_number = pr.number(),
                    review_id = %review_id,
                    "skipping review with duplicate submission sequence"
                );
                state.ignored_review_ids.insert(review_id);
            }
            Err(other) => return Err(other.into()),
        }
    }

    let new_decision = gate.evaluate();
    let status_changed = state
        .last_review_decision
        .as_ref()
        .is_none_or(|prev| review_decision_status_changed(prev, &new_decision));
    state.last_review_decision = Some(new_decision.clone());

    if status_changed {
        Ok(Some(PullRequestEvent::ReviewGateUpdated {
            org_id,
            ticket_id,
            pr,
            head_generation: gate.head_generation(),
            decision: new_decision,
        }))
    } else {
        Ok(None)
    }
}

fn resolve_submission_generation(gate: &ReviewGate, commit_sha: &GitCommitSha) -> i64 {
    if commit_sha == gate.head_sha() {
        return gate.head_generation();
    }
    if let Some(index) = gate
        .head_history()
        .iter()
        .rposition(|historic_sha| historic_sha == commit_sha)
    {
        return i64::try_from(index).unwrap_or(0);
    }
    // Commit predates tracking: bind to generation 0 so `targeted_active_head` evaluates false
    // (stale approvals never unlock the current head, while unaddressed RequestChanges stay sticky).
    0
}

/// Returns `true` when the gate's approval status or blocking reasons changed meaningfully,
/// ignoring head-SHA-only churn when both decisions remain locked for identical reasons.
fn review_decision_status_changed(prev: &ReviewGateDecision, next: &ReviewGateDecision) -> bool {
    match (prev, next) {
        (
            ReviewGateDecision::Unlocked {
                valid_approvals: a, ..
            },
            ReviewGateDecision::Unlocked {
                valid_approvals: b, ..
            },
        ) => a != b,
        (
            ReviewGateDecision::Locked { reasons: r1, .. },
            ReviewGateDecision::Locked { reasons: r2, .. },
        ) => r1 != r2,
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, Utc};
    use dispatch_core::RepoIdentifier;

    use super::*;
    use crate::github_poller::types::GitHubUser;

    fn sha(ch: char) -> GitCommitSha {
        GitCommitSha::parse(ch.to_string().repeat(40)).expect("valid sha")
    }

    fn pr(num: i64) -> PullRequestRef {
        PullRequestRef::new(RepoIdentifier::parse("acme/dispatch").expect("repo"), num).expect("pr")
    }

    fn parse_ts(raw: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(raw)
            .expect("ts")
            .with_timezone(&Utc)
    }

    #[test]
    fn aggregate_check_runs_filters_stale_sha_and_picks_latest_rerun() {
        let head = sha('b');
        let stale = sha('a');

        let runs = vec![
            GitHubCheckRun {
                id: 1,
                name: "unit-tests".to_string(),
                head_sha: stale.as_str().to_string(),
                status: "completed".to_string(),
                conclusion: Some("failure".to_string()),
                html_url: None,
            },
            GitHubCheckRun {
                id: 2,
                name: "unit-tests".to_string(),
                head_sha: head.as_str().to_string(),
                status: "completed".to_string(),
                conclusion: Some("failure".to_string()),
                html_url: None,
            },
            GitHubCheckRun {
                id: 3,
                name: "unit-tests".to_string(),
                head_sha: head.as_str().to_string(),
                status: "completed".to_string(),
                conclusion: Some("success".to_string()),
                html_url: None,
            },
            GitHubCheckRun {
                id: 4,
                name: "lint".to_string(),
                head_sha: head.as_str().to_string(),
                status: "completed".to_string(),
                conclusion: Some("skipped".to_string()),
                html_url: None,
            },
        ];

        let summary = aggregate_check_runs(&head, &runs);
        assert_eq!(summary.status, CiStatus::Passing);
        assert_eq!(summary.total_checks, 2);
        assert_eq!(summary.passing_checks, 2);
        assert_eq!(summary.failing_checks, 0);
        assert!(summary.failing_check_names.is_empty());
    }

    #[test]
    fn map_github_review_orders_by_submitted_at_even_when_draft_id_is_lower() {
        let pr_ref = pr(7);
        let commit = sha('c');

        let earlier_approve = GitHubReview {
            id: 200,
            user: Some(GitHubUser {
                login: "Reviewer-One".to_string(),
            }),
            state: "APPROVED".to_string(),
            commit_id: Some(commit.as_str().to_string()),
            body: Some("looks good".to_string()),
            submitted_at: Some(parse_ts("2026-01-01T00:01:00Z")),
        };
        let later_draft_rc = GitHubReview {
            id: 100,
            user: Some(GitHubUser {
                login: "Reviewer-One".to_string(),
            }),
            state: "CHANGES_REQUESTED".to_string(),
            commit_id: Some(commit.as_str().to_string()),
            body: Some("found issue in draft".to_string()),
            submitted_at: Some(parse_ts("2026-01-01T00:05:00Z")),
        };

        let mapped_approve = map_github_review(&pr_ref, &earlier_approve).expect("mapped approve");
        let mapped_rc = map_github_review(&pr_ref, &later_draft_rc).expect("mapped rc");
        assert_eq!(mapped_approve.id().as_str(), "gh-review-200");
        assert_eq!(mapped_rc.id().as_str(), "gh-review-100");
        assert!(
            mapped_rc.submitted_seq() > mapped_approve.submitted_seq(),
            "later submitted_at must have higher submitted_seq despite lower review.id"
        );

        let dismissed = GitHubReview {
            id: 43,
            state: "DISMISSED".to_string(),
            body: None,
            submitted_at: None,
            ..earlier_approve.clone()
        };
        let mapped_dismissed = map_github_review(&pr_ref, &dismissed).expect("mapped dismissed");
        assert_eq!(mapped_dismissed.verdict(), ReviewVerdict::Comment);
        assert_eq!(mapped_dismissed.summary(), "[dismissed]");
        assert_eq!(mapped_dismissed.submitted_seq(), 43);

        let pending = GitHubReview {
            id: 44,
            state: "PENDING".to_string(),
            ..earlier_approve
        };
        assert!(map_github_review(&pr_ref, &pending).is_none());
    }
}
