//! Adaptive outbound-only conditional-GET (`If-None-Match` / `ETag`) GitHub pull-request,
//! CI check-run, and review poller.
//!
//! Designed with zero public webhooks or inbound ports:
//! - Scoped strictly to open pull requests linked to active Dispatch tickets.
//! - Uses per-endpoint conditional GET (`ETag` / `If-None-Match`) so unchanged resources return
//!   `304 Not Modified` without consuming primary rate-limit quota or mutating state.
//! - Integrates directly with [`dispatch_core::ReviewGate`] via [`ReviewGateStore`] (supporting
//!   both [`PostgresReviewGateStore`] and [`InMemoryReviewGateStore`]).
//! - Respects GitHub primary and secondary rate-limit headers (`X-RateLimit-*`, `Retry-After`)
//!   and supports immediate out-of-band refreshes via [`GitHubPollerHandle::trigger_refresh`].

pub mod client;
pub mod config;
mod http_utils;
pub mod poller;
pub mod state;
pub mod store;
pub mod types;

use thiserror::Error;

pub use client::{
    CachedPage, ConditionalFetch, GITHUB_ACCEPT_HEADER, GITHUB_API_VERSION,
    GitHubConditionalClient, PaginatedConditionalFetch, PullRequestEtagCache,
};
pub use config::{
    DEFAULT_ACTIVE_POLL_INTERVAL, DEFAULT_GITHUB_API_BASE_URL, DEFAULT_GITHUB_USER_AGENT,
    DEFAULT_IDLE_BACKOFF_MAX_INTERVAL, DEFAULT_JITTER_RATIO, DEFAULT_LOW_QUOTA_THRESHOLD,
    DEFAULT_MAX_PAGES, DEFAULT_MAX_RESPONSE_BYTES, DEFAULT_REQUEST_TIMEOUT, GitHubPollerConfig,
    GitHubToken, ReviewerActorFilter,
};
pub use poller::{GitHubPoller, GitHubPollerHandle, PollCycleOutcome};
pub use state::{PullRequestTrackerState, aggregate_check_runs, map_github_review};
pub use store::{
    InMemoryReviewGateStore, PostgresReviewGateStore, ReviewGateStore, ReviewGateStoreError,
};
pub use types::{
    CiStatus, CiSummary, GitHubBranchRef, GitHubCheckRun, GitHubCheckRunsPage, GitHubPullRequest,
    GitHubReview, GitHubReviewState, GitHubUser, PullRequestEvent, RateLimitBackoff, RateLimitInfo,
    TrackedPullRequest,
};

/// Errors produced by the outbound conditional-GET GitHub poller.
#[derive(Debug, Error)]
pub enum GitHubPollerError {
    #[error("invalid GitHub poller configuration for `{field}`: {reason}")]
    InvalidConfig { field: &'static str, reason: String },
    #[error("GitHub HTTP transport error: {0}")]
    Http(String),
    #[error("GitHub API returned HTTP status {status}: {body_snippet}")]
    HttpStatus { status: u16, body_snippet: String },
    #[error("GitHub API rate limit active until {}: {}", .0.next_allowed_at, .0.reason)]
    RateLimited(RateLimitBackoff),
    #[error("GitHub HTTP response exceeded maximum allowed size of {max_bytes} bytes")]
    ResponseTooLarge { max_bytes: usize },
    #[error("failed to decode GitHub API payload: {0}")]
    Decode(String),
    #[error("invalid GitHub pagination Link header: {reason}")]
    InvalidPaginationLink { reason: String },
    #[error("GitHub pagination safety cap exceeded for `{endpoint}` (max {max_pages} pages)")]
    PaginationLimitExceeded {
        endpoint: &'static str,
        max_pages: usize,
    },
    #[error("invalid GitHub domain data: {0}")]
    InvalidGitHubData(String),
    #[error(transparent)]
    Store(#[from] ReviewGateStoreError),
}
