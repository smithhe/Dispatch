//! Domain types, GitHub REST v3 response DTOs, rate-limit structures, and emitted events.

use std::time::Duration;

use chrono::{DateTime, Utc};
use dispatch_core::{
    GitCommitSha, OrgId, PullRequestRef, ReviewGateDecision, ReviewPolicy, TicketId,
};
use serde::{Deserialize, Serialize};

use super::config::ReviewerActorFilter;

/// Registration metadata for an open pull request actively tracked by the poller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackedPullRequest {
    /// Owning organization identifier.
    pub org_id: OrgId,
    /// Linked active Dispatch ticket identifier.
    pub ticket_id: TicketId,
    /// Target pull request reference (`owner/repo` + number).
    pub pr: PullRequestRef,
    /// Optional expected target branch (`base.ref`) verified against GitHub metadata.
    pub expected_base_branch: Option<String>,
    /// Optional per-PR review policy override (defaults to poller config's `default_review_policy`).
    pub review_policy: Option<ReviewPolicy>,
    /// Optional per-PR reviewer actor filter override (defaults to poller config's `reviewer_filter`).
    pub reviewer_filter: Option<ReviewerActorFilter>,
}

impl TrackedPullRequest {
    /// Creates a tracked pull request registration with default policy and filter inheritance.
    pub fn new(org_id: OrgId, ticket_id: TicketId, pr: PullRequestRef) -> Self {
        Self {
            org_id,
            ticket_id,
            pr,
            expected_base_branch: None,
            review_policy: None,
            reviewer_filter: None,
        }
    }

    /// Sets an expected target branch (`base.ref`) to monitor for mismatches or retargeting.
    pub fn with_expected_base_branch(mut self, base_branch: impl Into<String>) -> Self {
        self.expected_base_branch = Some(base_branch.into());
        self
    }

    /// Sets an explicit [`ReviewPolicy`] for this tracked pull request.
    pub const fn with_review_policy(mut self, policy: ReviewPolicy) -> Self {
        self.review_policy = Some(policy);
        self
    }

    /// Sets an explicit [`ReviewerActorFilter`] for this tracked pull request.
    pub fn with_reviewer_filter(mut self, filter: ReviewerActorFilter) -> Self {
        self.reviewer_filter = Some(filter);
        self
    }
}

/// Aggregated CI status across check runs for the pull request's current head commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CiStatus {
    /// Checks are queued, in progress, or have not yet been reported for this head SHA.
    Pending,
    /// At least one check run completed and all check runs for this head SHA passed.
    Passing,
    /// One or more check runs for this head SHA failed, timed out, or were cancelled.
    Failing,
}

/// Aggregated CI summary strictly scoped to a single `head_sha`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CiSummary {
    /// Exact head commit SHA these check runs belong to.
    pub head_sha: GitCommitSha,
    /// Overall rollup status for `head_sha`.
    pub status: CiStatus,
    /// Total distinct check runs evaluated for `head_sha`.
    pub total_checks: usize,
    /// Number of check runs with passing conclusions (`success`, `neutral`, `skipped`).
    pub passing_checks: usize,
    /// Number of check runs still queued or in progress.
    pub pending_checks: usize,
    /// Number of check runs with failing or terminal non-passing conclusions.
    pub failing_checks: usize,
    /// Sorted names of failing check runs for deterministic diffing and diagnostics.
    pub failing_check_names: Vec<String>,
}

/// Structured events emitted by the GitHub poller on meaningful PR state transitions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum PullRequestEvent {
    /// The pull request head commit SHA changed, advancing `head_generation` and invalidating
    /// prior approvals (including `A -> B -> A` reverts).
    HeadAdvanced {
        org_id: OrgId,
        ticket_id: TicketId,
        pr: PullRequestRef,
        old_sha: GitCommitSha,
        new_sha: GitCommitSha,
        head_generation: i64,
    },
    /// The pull request transitioned between draft and ready-for-review.
    DraftStateChanged {
        org_id: OrgId,
        ticket_id: TicketId,
        pr: PullRequestRef,
        is_draft: bool,
    },
    /// The pull request target branch (`base.ref`) changed or diverged from the expected base.
    TargetBranchChanged {
        org_id: OrgId,
        ticket_id: TicketId,
        pr: PullRequestRef,
        old_base: String,
        new_base: String,
    },
    /// Aggregated CI check-run status changed for the current head commit.
    CiStatusChanged {
        org_id: OrgId,
        ticket_id: TicketId,
        pr: PullRequestRef,
        summary: CiSummary,
    },
    /// The SHA- and generation-bound [`dispatch_core::ReviewGate`] evaluation status changed.
    ReviewGateUpdated {
        org_id: OrgId,
        ticket_id: TicketId,
        pr: PullRequestRef,
        head_generation: i64,
        decision: ReviewGateDecision,
    },
    /// The pull request was merged; active polling stops and downstream workflows must run
    /// post-merge verification before transitioning the linked ticket to `Done`.
    MergedAwaitingPostMergeVerification {
        org_id: OrgId,
        ticket_id: TicketId,
        pr: PullRequestRef,
        merge_commit_sha: Option<GitCommitSha>,
        merged_at: Option<DateTime<Utc>>,
        base_ref: String,
    },
    /// The pull request was closed without being merged; active polling stops.
    ClosedWithoutMerge {
        org_id: OrgId,
        ticket_id: TicketId,
        pr: PullRequestRef,
        base_ref: String,
    },
}

impl PullRequestEvent {
    /// Returns the [`PullRequestRef`] associated with this event.
    pub const fn pr(&self) -> &PullRequestRef {
        match self {
            Self::HeadAdvanced { pr, .. }
            | Self::DraftStateChanged { pr, .. }
            | Self::TargetBranchChanged { pr, .. }
            | Self::CiStatusChanged { pr, .. }
            | Self::ReviewGateUpdated { pr, .. }
            | Self::MergedAwaitingPostMergeVerification { pr, .. }
            | Self::ClosedWithoutMerge { pr, .. } => pr,
        }
    }
}

/// Rate-limit headers parsed from a GitHub REST API response.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RateLimitInfo {
    /// Total quota window (`X-RateLimit-Limit`).
    pub limit: Option<u64>,
    /// Remaining requests in the current window (`X-RateLimit-Remaining`).
    pub remaining: Option<u64>,
    /// UTC timestamp when the primary rate-limit window resets (`X-RateLimit-Reset`).
    pub reset_at: Option<DateTime<Utc>>,
    /// Explicit backoff delay parsed from `Retry-After`.
    pub retry_after: Option<Duration>,
}

/// Structured backoff directive returned when GitHub primary or secondary rate limits apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimitBackoff {
    /// Earliest UTC timestamp at which the next outbound GitHub request should be attempted.
    pub next_allowed_at: DateTime<Utc>,
    /// HTTP status code that triggered this backoff (e.g. `403`, `429`), if from an error response.
    pub status: Option<u16>,
    /// Remaining quota reported by GitHub, if present.
    pub remaining: Option<u64>,
    /// Primary rate-limit reset timestamp, if present.
    pub reset_at: Option<DateTime<Utc>>,
    /// Parsed `Retry-After` duration, if present.
    pub retry_after: Option<Duration>,
    /// Human-readable reason describing the rate-limit condition.
    pub reason: String,
}

/// Minimal GitHub user actor DTO.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GitHubUser {
    pub login: String,
}

/// Minimal GitHub branch reference DTO (`head` / `base`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GitHubBranchRef {
    #[serde(rename = "ref")]
    pub ref_name: String,
    pub sha: String,
}

/// GitHub REST v3 pull request payload (`GET /repos/{owner}/{repo}/pulls/{number}`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GitHubPullRequest {
    pub number: i64,
    pub state: String,
    #[serde(default)]
    pub draft: bool,
    #[serde(default)]
    pub merged: bool,
    #[serde(default)]
    pub merge_commit_sha: Option<String>,
    #[serde(default)]
    pub merged_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub user: Option<GitHubUser>,
    pub head: GitHubBranchRef,
    pub base: GitHubBranchRef,
}

/// Single GitHub check-run entry (`GET /repos/{owner}/{repo}/commits/{ref}/check-runs`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GitHubCheckRun {
    pub id: u64,
    pub name: String,
    pub head_sha: String,
    pub status: String,
    #[serde(default)]
    pub conclusion: Option<String>,
    #[serde(default)]
    pub html_url: Option<String>,
}

/// Page envelope returned by the GitHub commit check-runs endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GitHubCheckRunsPage {
    #[serde(default)]
    pub total_count: usize,
    #[serde(default)]
    pub check_runs: Vec<GitHubCheckRun>,
}

/// Normalized GitHub pull request review state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GitHubReviewState {
    Approved,
    ChangesRequested,
    Commented,
    Dismissed,
    Pending,
    Other(String),
}

impl GitHubReviewState {
    /// Parses a GitHub review `state` string case-insensitively.
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_uppercase().as_str() {
            "APPROVED" => Self::Approved,
            "CHANGES_REQUESTED" => Self::ChangesRequested,
            "COMMENTED" => Self::Commented,
            "DISMISSED" => Self::Dismissed,
            "PENDING" => Self::Pending,
            other => Self::Other(other.to_string()),
        }
    }
}

/// Single GitHub pull request review entry (`GET /repos/{owner}/{repo}/pulls/{number}/reviews`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GitHubReview {
    pub id: u64,
    #[serde(default)]
    pub user: Option<GitHubUser>,
    pub state: String,
    #[serde(default)]
    pub commit_id: Option<String>,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub submitted_at: Option<DateTime<Utc>>,
}

impl GitHubReview {
    /// Returns the parsed [`GitHubReviewState`].
    pub fn parsed_state(&self) -> GitHubReviewState {
        GitHubReviewState::parse(&self.state)
    }
}
