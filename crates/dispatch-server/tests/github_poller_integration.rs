use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use dispatch_core::{
    GitCommitSha, OrgId, PullRequestRef, RepoIdentifier, ReviewGateBlockReason, ReviewGateDecision,
    ReviewPolicy, TicketId,
};
use dispatch_server::github_poller::{
    CiStatus, GITHUB_ACCEPT_HEADER, GITHUB_API_VERSION, GitHubPoller, GitHubPollerConfig,
    GitHubPollerError, GitHubToken, InMemoryReviewGateStore, PullRequestEvent, ReviewGateStore,
    ReviewerActorFilter, TrackedPullRequest,
};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

const TEST_TOKEN: &str = "ghp_mock_integration_token_987654321";

fn sha(ch: char) -> GitCommitSha {
    GitCommitSha::parse(ch.to_string().repeat(40)).expect("valid sha")
}

fn pr_ref(number: i64) -> PullRequestRef {
    PullRequestRef::new(
        RepoIdentifier::parse("acme/dispatch").expect("repo"),
        number,
    )
    .expect("pr ref")
}

fn tracked(number: i64) -> TrackedPullRequest {
    TrackedPullRequest::new(
        OrgId::new("org_acme").expect("org"),
        TicketId::new(format!("ticket_{number}")).expect("ticket"),
        pr_ref(number),
    )
}

#[derive(Debug, Clone)]
struct RecordedRequest {
    path: String,
    if_none_match: Option<String>,
    accept: Option<String>,
    api_version: Option<String>,
    user_agent: Option<String>,
    authorization: Option<String>,
}

#[derive(Debug, Clone)]
struct MockPrState {
    number: i64,
    state: String,
    draft: bool,
    merged: bool,
    merge_commit_sha: Option<String>,
    merged_at: Option<DateTime<Utc>>,
    author: String,
    head_sha: String,
    base_ref: String,
    pr_etag: String,
    check_runs_by_sha: HashMap<String, (String, Vec<Value>)>,
    reviews_etag: String,
    reviews: Vec<Value>,
}

impl MockPrState {
    fn open(number: i64, head_sha: &GitCommitSha) -> Self {
        let mut check_runs_by_sha = HashMap::new();
        check_runs_by_sha.insert(
            head_sha.as_str().to_string(),
            (r#""checks-v1""#.to_string(), Vec::new()),
        );
        Self {
            number,
            state: "open".to_string(),
            draft: false,
            merged: false,
            merge_commit_sha: None,
            merged_at: None,
            author: "author-agent".to_string(),
            head_sha: head_sha.as_str().to_string(),
            base_ref: "main".to_string(),
            pr_etag: r#""pr-v1""#.to_string(),
            check_runs_by_sha,
            reviews_etag: r#""reviews-v1""#.to_string(),
            reviews: Vec::new(),
        }
    }

    fn pr_json(&self) -> Value {
        json!({
            "number": self.number,
            "state": self.state,
            "draft": self.draft,
            "merged": self.merged,
            "merge_commit_sha": self.merge_commit_sha,
            "merged_at": self.merged_at,
            "user": { "login": self.author },
            "head": { "ref": "feat/example", "sha": self.head_sha },
            "base": { "ref": self.base_ref, "sha": sha('9').as_str() }
        })
    }
}

#[derive(Debug, Clone)]
enum RateLimitMode {
    Normal { remaining: u64, reset_epoch: i64 },
    ExhaustedOnOk { reset_epoch: i64 },
    RejectWith429 { retry_after_secs: u64 },
    RejectWith403Primary { reset_epoch: i64 },
}

#[derive(Debug)]
struct MockGitHubState {
    pr: MockPrState,
    rate_limit: RateLimitMode,
    requests: Vec<RecordedRequest>,
    pr_200_count: usize,
    pr_304_count: usize,
    checks_200_count: usize,
    checks_304_count: usize,
    reviews_200_count: usize,
    reviews_304_count: usize,
}

impl MockGitHubState {
    fn new(pr: MockPrState) -> Self {
        Self {
            pr,
            rate_limit: RateLimitMode::Normal {
                remaining: 4999,
                reset_epoch: (Utc::now() + chrono::Duration::seconds(3600)).timestamp(),
            },
            requests: Vec::new(),
            pr_200_count: 0,
            pr_304_count: 0,
            checks_200_count: 0,
            checks_304_count: 0,
            reviews_200_count: 0,
            reviews_304_count: 0,
        }
    }

    fn record(&mut self, path: String, headers: &HeaderMap) {
        let header_str = |name: header::HeaderName| {
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        self.requests.push(RecordedRequest {
            path,
            if_none_match: header_str(header::IF_NONE_MATCH),
            accept: header_str(header::ACCEPT),
            api_version: headers
                .get("x-github-api-version")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string),
            user_agent: header_str(header::USER_AGENT),
            authorization: header_str(header::AUTHORIZATION),
        });
    }
}

fn attach_rate_limit_headers(headers: &mut HeaderMap, mode: &RateLimitMode) -> Option<Response> {
    match *mode {
        RateLimitMode::Normal {
            remaining,
            reset_epoch,
        } => {
            headers.insert("x-ratelimit-limit", HeaderValue::from_static("5000"));
            headers.insert(
                "x-ratelimit-remaining",
                HeaderValue::from_str(&remaining.to_string()).expect("header"),
            );
            headers.insert(
                "x-ratelimit-reset",
                HeaderValue::from_str(&reset_epoch.to_string()).expect("header"),
            );
            None
        }
        RateLimitMode::ExhaustedOnOk { reset_epoch } => {
            headers.insert("x-ratelimit-limit", HeaderValue::from_static("5000"));
            headers.insert("x-ratelimit-remaining", HeaderValue::from_static("0"));
            headers.insert(
                "x-ratelimit-reset",
                HeaderValue::from_str(&reset_epoch.to_string()).expect("header"),
            );
            None
        }
        RateLimitMode::RejectWith429 { retry_after_secs } => {
            let mut resp = (
                StatusCode::TOO_MANY_REQUESTS,
                Json(json!({ "message": "You have exceeded a secondary rate limit." })),
            )
                .into_response();
            resp.headers_mut().insert(
                header::RETRY_AFTER,
                HeaderValue::from_str(&retry_after_secs.to_string()).expect("header"),
            );
            Some(resp)
        }
        RateLimitMode::RejectWith403Primary { reset_epoch } => {
            let mut resp = (
                StatusCode::FORBIDDEN,
                Json(json!({ "message": "API rate limit exceeded" })),
            )
                .into_response();
            resp.headers_mut()
                .insert("x-ratelimit-remaining", HeaderValue::from_static("0"));
            resp.headers_mut().insert(
                "x-ratelimit-reset",
                HeaderValue::from_str(&reset_epoch.to_string()).expect("header"),
            );
            Some(resp)
        }
    }
}

async fn get_pull_handler(
    State(state): State<Arc<Mutex<MockGitHubState>>>,
    Path((owner, repo, number)): Path<(String, String, i64)>,
    req_headers: HeaderMap,
) -> Response {
    let mut guard = state.lock().await;
    guard.record(
        format!("/repos/{owner}/{repo}/pulls/{number}"),
        &req_headers,
    );

    let mut resp_headers = HeaderMap::new();
    if let Some(rejection) = attach_rate_limit_headers(&mut resp_headers, &guard.rate_limit) {
        return rejection;
    }

    let inm = req_headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok());
    if inm == Some(guard.pr.pr_etag.as_str()) {
        guard.pr_304_count += 1;
        let mut resp = StatusCode::NOT_MODIFIED.into_response();
        resp.headers_mut().extend(resp_headers);
        return resp;
    }

    guard.pr_200_count += 1;
    let etag = guard.pr.pr_etag.clone();
    let payload = guard.pr.pr_json();
    let mut resp = Json(payload).into_response();
    resp.headers_mut().extend(resp_headers);
    resp.headers_mut()
        .insert(header::ETAG, HeaderValue::from_str(&etag).expect("etag"));
    resp
}

async fn get_check_runs_handler(
    State(state): State<Arc<Mutex<MockGitHubState>>>,
    Path((owner, repo, head_sha)): Path<(String, String, String)>,
    req_headers: HeaderMap,
) -> Response {
    let mut guard = state.lock().await;
    guard.record(
        format!("/repos/{owner}/{repo}/commits/{head_sha}/check-runs"),
        &req_headers,
    );

    let mut resp_headers = HeaderMap::new();
    if let Some(rejection) = attach_rate_limit_headers(&mut resp_headers, &guard.rate_limit) {
        return rejection;
    }

    let (etag, runs) = guard
        .pr
        .check_runs_by_sha
        .get(&head_sha)
        .cloned()
        .unwrap_or_else(|| (format!(r#""checks-empty-{head_sha}""#), Vec::new()));

    let inm = req_headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok());
    if inm == Some(etag.as_str()) {
        guard.checks_304_count += 1;
        let mut resp = StatusCode::NOT_MODIFIED.into_response();
        resp.headers_mut().extend(resp_headers);
        return resp;
    }

    guard.checks_200_count += 1;
    let payload = json!({
        "total_count": runs.len(),
        "check_runs": runs,
    });
    let mut resp = Json(payload).into_response();
    resp.headers_mut().extend(resp_headers);
    resp.headers_mut()
        .insert(header::ETAG, HeaderValue::from_str(&etag).expect("etag"));
    resp
}

async fn get_reviews_handler(
    State(state): State<Arc<Mutex<MockGitHubState>>>,
    Path((owner, repo, number)): Path<(String, String, i64)>,
    req_headers: HeaderMap,
) -> Response {
    let mut guard = state.lock().await;
    guard.record(
        format!("/repos/{owner}/{repo}/pulls/{number}/reviews"),
        &req_headers,
    );

    let mut resp_headers = HeaderMap::new();
    if let Some(rejection) = attach_rate_limit_headers(&mut resp_headers, &guard.rate_limit) {
        return rejection;
    }

    let inm = req_headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok());
    if inm == Some(guard.pr.reviews_etag.as_str()) {
        guard.reviews_304_count += 1;
        let mut resp = StatusCode::NOT_MODIFIED.into_response();
        resp.headers_mut().extend(resp_headers);
        return resp;
    }

    guard.reviews_200_count += 1;
    let etag = guard.pr.reviews_etag.clone();
    let payload = Value::Array(guard.pr.reviews.clone());
    let mut resp = Json(payload).into_response();
    resp.headers_mut().extend(resp_headers);
    resp.headers_mut()
        .insert(header::ETAG, HeaderValue::from_str(&etag).expect("etag"));
    resp
}

async fn spawn_mock_github(state: Arc<Mutex<MockGitHubState>>) -> String {
    let app = Router::new()
        .route(
            "/repos/{owner}/{repo}/pulls/{number}",
            get(get_pull_handler),
        )
        .route(
            "/repos/{owner}/{repo}/commits/{head_sha}/check-runs",
            get(get_check_runs_handler),
        )
        .route(
            "/repos/{owner}/{repo}/pulls/{number}/reviews",
            get(get_reviews_handler),
        )
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

fn mock_config(base_url: String) -> GitHubPollerConfig {
    GitHubPollerConfig {
        api_base_url: base_url,
        token: Some(GitHubToken::new(TEST_TOKEN)),
        active_poll_interval: Duration::from_secs(20),
        idle_backoff_max_interval: Duration::from_secs(120),
        jitter_ratio: 0.0,
        ..GitHubPollerConfig::default()
    }
}

#[tokio::test]
async fn conditional_get_caches_etag_and_304_produces_zero_duplicate_events() {
    let head = sha('a');
    let state = Arc::new(Mutex::new(MockGitHubState::new(MockPrState::open(
        10, &head,
    ))));
    let base_url = spawn_mock_github(Arc::clone(&state)).await;

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    handle.track_pr(tracked(10)).await;

    // First poll: 200 OK across all 3 endpoints, caches ETags, emits initial CI Pending summary.
    let first = poller.poll_once().await;
    assert!(first.errors.is_empty());
    assert_eq!(first.polled_prs, vec![pr_ref(10)]);
    assert_eq!(first.events.len(), 1);
    assert!(matches!(
        &first.events[0],
        PullRequestEvent::CiStatusChanged { summary, .. }
            if summary.head_sha == head && summary.status == CiStatus::Pending
    ));

    // Verify required GitHub REST headers and bearer auth on initial requests.
    {
        let guard = state.lock().await;
        assert_eq!(guard.pr_200_count, 1);
        assert_eq!(guard.checks_200_count, 1);
        assert_eq!(guard.reviews_200_count, 1);
        for req in &guard.requests {
            assert_eq!(req.accept.as_deref(), Some(GITHUB_ACCEPT_HEADER));
            assert_eq!(req.api_version.as_deref(), Some(GITHUB_API_VERSION));
            assert!(
                req.user_agent
                    .as_deref()
                    .is_some_and(|ua| ua.starts_with("dispatch-server/"))
            );
            assert_eq!(
                req.authorization.as_deref(),
                Some(format!("Bearer {TEST_TOKEN}").as_str())
            );
            assert_eq!(req.if_none_match, None);
        }
    }

    // Second poll: all 3 endpoints send If-None-Match, receive 304 Not Modified -> zero events.
    let second = poller.poll_once().await;
    assert!(second.errors.is_empty());
    assert!(second.events.is_empty());

    let guard = state.lock().await;
    assert_eq!(guard.pr_304_count, 1);
    assert_eq!(guard.checks_304_count, 1);
    assert_eq!(guard.reviews_304_count, 1);
    assert_eq!(guard.requests.len(), 6);
    assert_eq!(
        guard.requests[3].if_none_match.as_deref(),
        Some(r#""pr-v1""#)
    );
    assert_eq!(
        guard.requests[4].if_none_match.as_deref(),
        Some(r#""checks-v1""#)
    );
    assert_eq!(
        guard.requests[5].if_none_match.as_deref(),
        Some(r#""reviews-v1""#)
    );
}

#[tokio::test]
async fn head_push_and_revert_advances_generation_invalidates_approvals_and_rotates_check_etag() {
    let sha_a = sha('a');
    let sha_b = sha('b');
    let mut pr_state = MockPrState::open(11, &sha_a);
    pr_state.reviews = vec![json!({
        "id": 1001,
        "user": { "login": "reviewer-alpha" },
        "state": "APPROVED",
        "commit_id": sha_a.as_str(),
        "body": "approved on A",
        "submitted_at": "2026-01-01T00:01:00Z"
    })];
    let state = Arc::new(Mutex::new(MockGitHubState::new(pr_state)));
    let base_url = spawn_mock_github(Arc::clone(&state)).await;

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    handle.track_pr(tracked(11)).await;

    // Poll 1: head A is approved -> gate Unlocked at gen 0.
    let p1 = poller.poll_once().await;
    assert!(p1.errors.is_empty());
    assert!(p1.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            head_generation: 0,
            decision: ReviewGateDecision::Unlocked {
                valid_approvals: 1,
                ..
            },
            ..
        }
    )));

    // Push commit B.
    {
        let mut guard = state.lock().await;
        guard.pr.head_sha = sha_b.as_str().to_string();
        guard.pr.pr_etag = r#""pr-v2""#.to_string();
        guard.pr.check_runs_by_sha.insert(
            sha_b.as_str().to_string(),
            (
                r#""checks-b-v1""#.to_string(),
                vec![json!({
                    "id": 20,
                    "name": "ci-build",
                    "head_sha": sha_b.as_str(),
                    "status": "completed",
                    "conclusion": "success"
                })],
            ),
        );
    }

    // Poll 2: A -> B advances generation to 1, invalidates approval, fetches B check-runs WITHOUT old ETag.
    let p2 = poller.poll_once().await;
    assert!(p2.errors.is_empty());
    assert!(p2.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::HeadAdvanced {
            old_sha,
            new_sha,
            head_generation: 1,
            ..
        } if old_sha == &sha_a && new_sha == &sha_b
    )));
    assert!(p2.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            head_generation: 1,
            decision: ReviewGateDecision::Locked { reasons, .. },
            ..
        } if reasons.contains(&ReviewGateBlockReason::StaleApprovalsOnly { stale_count: 1 })
    )));
    assert!(p2.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::CiStatusChanged { summary, .. }
            if summary.head_sha == sha_b && summary.status == CiStatus::Passing
    )));

    // Confirm check-runs request for B did NOT send A's ETag.
    {
        let guard = state.lock().await;
        let b_check_req = guard
            .requests
            .iter()
            .find(|r| {
                r.path
                    .contains(&format!("/commits/{}/check-runs", sha_b.as_str()))
            })
            .expect("check runs fetched for sha B");
        assert_eq!(b_check_req.if_none_match, None);
    }

    // Revert B -> A (same SHA as gen 0!).
    {
        let mut guard = state.lock().await;
        guard.pr.head_sha = sha_a.as_str().to_string();
        guard.pr.pr_etag = r#""pr-v3""#.to_string();
    }

    // Poll 3: B -> A advances generation to 2; pre-revert approval at gen 0 MUST remain stale!
    let p3 = poller.poll_once().await;
    assert!(p3.errors.is_empty());
    assert!(p3.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::HeadAdvanced {
            old_sha,
            new_sha,
            head_generation: 2,
            ..
        } if old_sha == &sha_b && new_sha == &sha_a
    )));

    let gate = store
        .get_gate(&OrgId::new("org_acme").unwrap(), &pr_ref(11))
        .await
        .expect("get gate")
        .expect("gate exists");
    assert_eq!(gate.head_generation(), 2);
    assert_eq!(gate.head_sha(), &sha_a);
    assert!(matches!(
        gate.evaluate(),
        ReviewGateDecision::Locked { ref reasons, .. }
            if reasons.contains(&ReviewGateBlockReason::StaleApprovalsOnly { stale_count: 1 })
    ));

    // Fresh approval submitted on reverted head A unlocks gen 2.
    {
        let mut guard = state.lock().await;
        guard.pr.reviews.push(json!({
            "id": 1002,
            "user": { "login": "reviewer-alpha" },
            "state": "APPROVED",
            "commit_id": sha_a.as_str(),
            "body": "re-approved after revert",
            "submitted_at": "2026-01-01T00:05:00Z"
        }));
        guard.pr.reviews_etag = r#""reviews-v2""#.to_string();
    }

    let p4 = poller.poll_once().await;
    assert!(p4.errors.is_empty());
    assert!(p4.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            head_generation: 2,
            decision: ReviewGateDecision::Unlocked {
                valid_approvals: 1,
                ..
            },
            ..
        }
    )));
}

#[tokio::test]
async fn draft_ready_toggle_and_target_branch_changes_emit_exact_events() {
    let head = sha('c');
    let mut pr_state = MockPrState::open(12, &head);
    pr_state.draft = true;
    pr_state.base_ref = "develop".to_string();
    let state = Arc::new(Mutex::new(MockGitHubState::new(pr_state)));
    let base_url = spawn_mock_github(Arc::clone(&state)).await;

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    handle
        .track_pr(tracked(12).with_expected_base_branch("main"))
        .await;

    // Poll 1: base_ref ("develop") mismatches expected_base_branch ("main") immediately.
    let p1 = poller.poll_once().await;
    assert!(p1.errors.is_empty());
    assert!(p1.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::TargetBranchChanged {
            old_base,
            new_base,
            ..
        } if old_base == "main" && new_base == "develop"
    )));
    assert!(
        !p1.events
            .iter()
            .any(|ev| matches!(ev, PullRequestEvent::DraftStateChanged { .. }))
    );

    // Toggle Draft -> Ready AND retarget base branch develop -> release/v1.
    {
        let mut guard = state.lock().await;
        guard.pr.draft = false;
        guard.pr.base_ref = "release/v1".to_string();
        guard.pr.pr_etag = r#""pr-v2""#.to_string();
    }

    let p2 = poller.poll_once().await;
    assert!(p2.errors.is_empty());
    assert!(p2.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::DraftStateChanged {
            is_draft: false,
            ..
        }
    )));
    assert!(p2.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::TargetBranchChanged {
            old_base,
            new_base,
            ..
        } if old_base == "develop" && new_base == "release/v1"
    )));
}

#[tokio::test]
async fn ci_check_runs_transition_in_progress_to_failure_to_success_and_ignore_stale_sha() {
    let head = sha('d');
    let stale = sha('e');
    let mut pr_state = MockPrState::open(13, &head);
    pr_state.check_runs_by_sha.insert(
        head.as_str().to_string(),
        (
            r#""checks-1""#.to_string(),
            vec![
                json!({
                    "id": 1,
                    "name": "cargo-test",
                    "head_sha": head.as_str(),
                    "status": "in_progress",
                    "conclusion": null
                }),
                // Stale-SHA failing run must be ignored.
                json!({
                    "id": 999,
                    "name": "stale-check",
                    "head_sha": stale.as_str(),
                    "status": "completed",
                    "conclusion": "failure"
                }),
            ],
        ),
    );
    let state = Arc::new(Mutex::new(MockGitHubState::new(pr_state)));
    let base_url = spawn_mock_github(Arc::clone(&state)).await;

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    handle.track_pr(tracked(13)).await;

    // Poll 1: Pending (stale-SHA failure excluded).
    let p1 = poller.poll_once().await;
    assert!(p1.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::CiStatusChanged { summary, .. }
            if summary.status == CiStatus::Pending
                && summary.pending_checks == 1
                && summary.failing_checks == 0
    )));

    // Poll 2: Transition to failure.
    {
        let mut guard = state.lock().await;
        guard.pr.check_runs_by_sha.insert(
            head.as_str().to_string(),
            (
                r#""checks-2""#.to_string(),
                vec![json!({
                    "id": 1,
                    "name": "cargo-test",
                    "head_sha": head.as_str(),
                    "status": "completed",
                    "conclusion": "failure"
                })],
            ),
        );
    }
    let p2 = poller.poll_once().await;
    assert!(p2.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::CiStatusChanged { summary, .. }
            if summary.status == CiStatus::Failing
                && summary.failing_checks == 1
                && summary.failing_check_names == vec!["cargo-test".to_string()]
    )));

    // Poll 3: Rerun succeeds with higher id.
    {
        let mut guard = state.lock().await;
        guard.pr.check_runs_by_sha.insert(
            head.as_str().to_string(),
            (
                r#""checks-3""#.to_string(),
                vec![
                    json!({
                        "id": 1,
                        "name": "cargo-test",
                        "head_sha": head.as_str(),
                        "status": "completed",
                        "conclusion": "failure"
                    }),
                    json!({
                        "id": 2,
                        "name": "cargo-test",
                        "head_sha": head.as_str(),
                        "status": "completed",
                        "conclusion": "success"
                    }),
                ],
            ),
        );
    }
    let p3 = poller.poll_once().await;
    assert!(p3.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::CiStatusChanged { summary, .. }
            if summary.status == CiStatus::Passing
                && summary.passing_checks == 1
                && summary.failing_checks == 0
                && summary.failing_check_names.is_empty()
    )));
}

#[tokio::test]
async fn reviews_ingest_changes_requested_new_head_approved_idempotently_with_allowlist() {
    let sha_1 = sha('1');
    let sha_2 = sha('2');
    let mut pr_state = MockPrState::open(14, &sha_1);
    pr_state.reviews = vec![
        // Unlisted reviewer should be ignored by configurable allowlist.
        json!({
            "id": 100,
            "user": { "login": "random-commenter" },
            "state": "APPROVED",
            "commit_id": sha_1.as_str(),
            "body": "should be filtered out",
            "submitted_at": "2026-01-01T00:00:10Z"
        }),
        // Author self-review (if returned by mock/API) must not crash the poll cycle.
        json!({
            "id": 101,
            "user": { "login": "author-agent" },
            "state": "APPROVED",
            "commit_id": sha_1.as_str(),
            "body": "self approval",
            "submitted_at": "2026-01-01T00:00:20Z"
        }),
        // Allowed reviewer requests changes.
        json!({
            "id": 102,
            "user": { "login": "designated-reviewer" },
            "state": "CHANGES_REQUESTED",
            "commit_id": sha_1.as_str(),
            "body": "please fix edge case",
            "submitted_at": "2026-01-01T00:00:30Z"
        }),
    ];
    let state = Arc::new(Mutex::new(MockGitHubState::new(pr_state)));
    let base_url = spawn_mock_github(Arc::clone(&state)).await;

    let mut cfg = mock_config(base_url);
    cfg.reviewer_filter =
        ReviewerActorFilter::allowlist(["designated-reviewer", "author-agent"]).expect("allowlist");

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) = GitHubPoller::new(cfg, Arc::clone(&store)).expect("poller");
    handle
        .track_pr(tracked(14).with_review_policy(ReviewPolicy::new(1, true).expect("policy")))
        .await;

    // Poll 1: CHANGES_REQUESTED recorded; unlisted reviewer skipped; self-review handled cleanly.
    let p1 = poller.poll_once().await;
    assert!(p1.errors.is_empty());
    assert!(p1.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            head_generation: 0,
            decision: ReviewGateDecision::Locked { reasons, .. },
            ..
        } if reasons.contains(&ReviewGateBlockReason::ChangesRequested {
            reviewers: vec!["designated-reviewer".to_string()]
        })
    )));

    // Force a 200 OK with identical reviews (different ETag) -> must stay idempotent with 0 duplicate events!
    {
        let mut guard = state.lock().await;
        guard.pr.reviews_etag = r#""reviews-v1-reserialized""#.to_string();
    }
    let p2 = poller.poll_once().await;
    assert!(p2.errors.is_empty());
    assert!(p2.events.is_empty());

    let gate_after_p2 = store
        .get_gate(&OrgId::new("org_acme").unwrap(), &pr_ref(14))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(gate_after_p2.reviews().len(), 1);

    // Push new head SHA and submit APPROVED review from designated-reviewer.
    {
        let mut guard = state.lock().await;
        guard.pr.head_sha = sha_2.as_str().to_string();
        guard.pr.pr_etag = r#""pr-v2""#.to_string();
        guard.pr.reviews.push(json!({
            "id": 103,
            "user": { "login": "designated-reviewer" },
            "state": "APPROVED",
            "commit_id": sha_2.as_str(),
            "body": "looks good now",
            "submitted_at": "2026-01-01T00:05:00Z"
        }));
        guard.pr.reviews_etag = r#""reviews-v2""#.to_string();
    }

    let p3 = poller.poll_once().await;
    assert!(p3.errors.is_empty());
    assert!(p3.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::HeadAdvanced {
            head_generation: 1,
            ..
        }
    )));
    assert!(p3.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            head_generation: 1,
            decision: ReviewGateDecision::Unlocked {
                valid_approvals: 1,
                ..
            },
            ..
        }
    )));

    let gate_final = store
        .get_gate(&OrgId::new("org_acme").unwrap(), &pr_ref(14))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(gate_final.reviews().len(), 2);
}

#[tokio::test]
async fn rate_limit_remaining_zero_and_retry_after_defer_next_poll_cleanly() {
    let head = sha('f');
    let state = Arc::new(Mutex::new(MockGitHubState::new(MockPrState::open(
        15, &head,
    ))));
    let reset_epoch = (Utc::now() + chrono::Duration::seconds(90)).timestamp();
    {
        let mut guard = state.lock().await;
        guard.rate_limit = RateLimitMode::ExhaustedOnOk { reset_epoch };
    }
    let base_url = spawn_mock_github(Arc::clone(&state)).await;

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    handle.track_pr(tracked(15)).await;

    // Poll 1: Metadata fetch returns 200 with X-RateLimit-Remaining: 0 -> stops further requests & sets backoff.
    let p1 = poller.poll_once().await;
    assert!(p1.errors.is_empty());
    assert!(p1.deferred_until.is_some());
    let reqs_after_p1 = state.lock().await.requests.len();
    assert_eq!(reqs_after_p1, 1);

    // Poll 2 while deferred: makes ZERO outbound HTTP calls.
    let p2 = poller.poll_once().await;
    assert!(p2.deferred_until.is_some());
    assert_eq!(state.lock().await.requests.len(), 1);
    assert!(handle.next_allowed_at().await.is_some());

    // Now test 429 Retry-After handling directly on a fresh poller.
    let state_429 = Arc::new(Mutex::new(MockGitHubState::new(MockPrState::open(
        16, &head,
    ))));
    {
        let mut guard = state_429.lock().await;
        guard.rate_limit = RateLimitMode::RejectWith429 {
            retry_after_secs: 45,
        };
    }
    let base_url_429 = spawn_mock_github(Arc::clone(&state_429)).await;
    let (poller_429, handle_429, _rx_429) =
        GitHubPoller::new(mock_config(base_url_429), Arc::clone(&store)).expect("poller");
    handle_429.track_pr(tracked(16)).await;

    let outcome = poller_429.poll_once().await;
    assert!(outcome.deferred_until.is_some());
    assert_eq!(outcome.errors.len(), 1);
    assert!(matches!(
        &outcome.errors[0].1,
        GitHubPollerError::RateLimited(backoff)
            if backoff.status == Some(429)
                && backoff.retry_after == Some(Duration::from_secs(45))
    ));
    assert_eq!(state_429.lock().await.requests.len(), 1);

    // Subsequent poll while backed off makes zero HTTP calls.
    let deferred = poller_429.poll_once().await;
    assert!(deferred.deferred_until.is_some());
    assert_eq!(state_429.lock().await.requests.len(), 1);

    // Also verify 403 primary rate-limit rejection.
    let state_403 = Arc::new(Mutex::new(MockGitHubState::new(MockPrState::open(
        17, &head,
    ))));
    {
        let mut guard = state_403.lock().await;
        guard.rate_limit = RateLimitMode::RejectWith403Primary { reset_epoch };
    }
    let base_url_403 = spawn_mock_github(Arc::clone(&state_403)).await;
    let (poller_403, handle_403, _rx_403) =
        GitHubPoller::new(mock_config(base_url_403), Arc::clone(&store)).expect("poller");
    handle_403.track_pr(tracked(17)).await;

    let outcome_403 = poller_403.poll_once().await;
    assert!(outcome_403.deferred_until.is_some());
    assert!(matches!(
        &outcome_403.errors[0].1,
        GitHubPollerError::RateLimited(backoff)
            if backoff.status == Some(403) && backoff.remaining == Some(0)
    ));
}

#[tokio::test]
async fn trigger_refresh_wakes_background_poller_immediately() {
    let head_1 = sha('5');
    let head_2 = sha('6');
    let state = Arc::new(Mutex::new(MockGitHubState::new(MockPrState::open(
        18, &head_1,
    ))));
    let base_url = spawn_mock_github(Arc::clone(&state)).await;

    let mut cfg = mock_config(base_url);
    // Long interval so only immediate wakeup can deliver the update quickly.
    cfg.active_poll_interval = Duration::from_secs(60);
    cfg.idle_backoff_max_interval = Duration::from_secs(120);

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, mut events_rx) = GitHubPoller::new(cfg, store).expect("poller");

    let runner = tokio::spawn(poller.run());

    // Register PR -> wakes immediately and produces initial CI Pending event.
    handle.track_pr(tracked(18)).await;
    let initial = tokio::time::timeout(Duration::from_secs(2), events_rx.recv())
        .await
        .expect("initial event without waiting 60s")
        .expect("event present");
    assert!(matches!(initial, PullRequestEvent::CiStatusChanged { .. }));

    // Mutate PR head on mock server and trigger immediate refresh.
    {
        let mut guard = state.lock().await;
        guard.pr.head_sha = head_2.as_str().to_string();
        guard.pr.pr_etag = r#""pr-v2""#.to_string();
    }

    let started = Instant::now();
    assert!(handle.trigger_refresh(pr_ref(18)).await);

    let event = tokio::time::timeout(Duration::from_secs(2), events_rx.recv())
        .await
        .expect("immediate refresh delivered event well before 60s tick")
        .expect("event present");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "trigger_refresh should wake immediately"
    );
    assert!(matches!(
        event,
        PullRequestEvent::HeadAdvanced {
            new_sha,
            head_generation: 1,
            ..
        } if new_sha == head_2
    ));

    handle.shutdown();
    tokio::time::timeout(Duration::from_secs(2), runner)
        .await
        .expect("poller shut down cleanly")
        .expect("task join ok");
}

#[tokio::test]
async fn merged_and_closed_prs_emit_terminal_events_and_stop_active_polling() {
    let head = sha('7');
    let merge_sha = sha('8');
    let merged_at = DateTime::parse_from_rfc3339("2026-06-01T12:00:00Z")
        .expect("ts")
        .with_timezone(&Utc);

    let state = Arc::new(Mutex::new(MockGitHubState::new(MockPrState::open(
        19, &head,
    ))));
    let base_url = spawn_mock_github(Arc::clone(&state)).await;

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    handle.track_pr(tracked(19)).await;

    let _ = poller.poll_once().await;
    assert_eq!(handle.tracked_prs().await, vec![pr_ref(19)]);

    // Mark PR merged.
    {
        let mut guard = state.lock().await;
        guard.pr.state = "closed".to_string();
        guard.pr.merged = true;
        guard.pr.merge_commit_sha = Some(merge_sha.as_str().to_string());
        guard.pr.merged_at = Some(merged_at);
        guard.pr.pr_etag = r#""pr-merged""#.to_string();
    }

    let p2 = poller.poll_once().await;
    assert!(p2.errors.is_empty());
    assert_eq!(p2.events.len(), 1);
    assert!(matches!(
        &p2.events[0],
        PullRequestEvent::MergedAwaitingPostMergeVerification {
            merge_commit_sha,
            merged_at: observed_merged_at,
            base_ref,
            ..
        } if merge_commit_sha.as_ref() == Some(&merge_sha)
            && observed_merged_at == &Some(merged_at)
            && base_ref == "main"
    ));

    // Merged PR is untracked and its ETag cache and per-PR lock are cleared; next poll makes zero HTTP requests.
    assert!(handle.tracked_prs().await.is_empty());
    assert!(handle.cached_etag_snapshot(&pr_ref(19)).await.is_none());
    assert_eq!(handle.active_pr_lock_count().await, 0);

    let reqs_before = state.lock().await.requests.len();
    let p3 = poller.poll_once().await;
    assert!(p3.polled_prs.is_empty());
    assert_eq!(state.lock().await.requests.len(), reqs_before);

    // Verify ClosedWithoutMerge also stops active polling.
    {
        let mut guard = state.lock().await;
        guard.pr.number = 20;
        guard.pr.state = "closed".to_string();
        guard.pr.merged = false;
        guard.pr.merge_commit_sha = None;
        guard.pr.merged_at = None;
        guard.pr.pr_etag = r#""pr-closed""#.to_string();
    }
    handle.track_pr(tracked(20)).await;
    let p4 = poller.poll_once().await;
    assert!(p4.errors.is_empty());
    assert!(matches!(
        p4.events.as_slice(),
        [PullRequestEvent::ClosedWithoutMerge { base_ref, .. }] if base_ref == "main"
    ));
    assert!(handle.tracked_prs().await.is_empty());
}

#[tokio::test]
async fn paginated_reviews_follow_same_origin_link_and_enforce_max_response_bytes() {
    let head = sha('4');
    let hits = Arc::new(AtomicUsize::new(0));
    let head_for_pr = head.clone();
    let head_for_reviews = head.clone();
    let hits_for_reviews = Arc::clone(&hits);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");
    let next_page_url =
        format!("{base_url}/repos/acme/dispatch/pulls/21/reviews?per_page=100&page=2");

    let app = Router::new()
        .route(
            "/repos/acme/dispatch/pulls/21",
            get(move || {
                let sha_str = head_for_pr.as_str().to_string();
                async move {
                    Json(json!({
                        "number": 21,
                        "state": "open",
                        "draft": false,
                        "merged": false,
                        "user": { "login": "author-agent" },
                        "head": { "ref": "feat/paginated", "sha": sha_str },
                        "base": { "ref": "main", "sha": sha('9').as_str() }
                    }))
                }
            }),
        )
        .route(
            "/repos/acme/dispatch/commits/{sha}/check-runs",
            get(|| async { Json(json!({ "total_count": 0, "check_runs": [] })) }),
        )
        .route(
            "/repos/acme/dispatch/pulls/21/reviews",
            get(move |Query(params): Query<HashMap<String, String>>| {
                let sha_str = head_for_reviews.as_str().to_string();
                let next = next_page_url.clone();
                let hits_ctr = Arc::clone(&hits_for_reviews);
                async move {
                    hits_ctr.fetch_add(1, Ordering::SeqCst);
                    if params.get("page").map(String::as_str) == Some("2") {
                        Json(json!([
                            {
                                "id": 202,
                                "user": { "login": "reviewer-two" },
                                "state": "APPROVED",
                                "commit_id": sha_str,
                                "body": "second approval",
                                "submitted_at": "2026-01-01T00:02:00Z"
                            }
                        ]))
                        .into_response()
                    } else {
                        let mut resp = Json(json!([
                            {
                                "id": 201,
                                "user": { "login": "reviewer-one" },
                                "state": "APPROVED",
                                "commit_id": sha_str,
                                "body": "first approval",
                                "submitted_at": "2026-01-01T00:01:00Z"
                            }
                        ]))
                        .into_response();
                        resp.headers_mut().insert(
                            header::LINK,
                            HeaderValue::from_str(&format!(r#"<{next}>; rel="next""#))
                                .expect("link"),
                        );
                        resp
                    }
                }
            }),
        );

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url.clone()), Arc::clone(&store)).expect("poller");
    handle
        .track_pr(tracked(21).with_review_policy(ReviewPolicy::new(2, true).expect("policy")))
        .await;

    let outcome = poller.poll_once().await;
    assert!(outcome.errors.is_empty());
    assert_eq!(hits.load(Ordering::SeqCst), 2);
    assert!(outcome.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            decision: ReviewGateDecision::Unlocked {
                valid_approvals: 2,
                ..
            },
            ..
        }
    )));

    // Verify strict bounded max_response_bytes rejects oversized responses.
    let big_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let big_addr = big_listener.local_addr().expect("addr");
    let big_app = Router::new().route(
        "/repos/acme/dispatch/pulls/22",
        get(|| async { "x".repeat(4096) }),
    );
    tokio::spawn(async move {
        let _ = axum::serve(big_listener, big_app).await;
    });

    let mut small_cfg = mock_config(format!("http://{big_addr}"));
    small_cfg.max_response_bytes = 1024;
    let (small_poller, small_handle, _small_rx) =
        GitHubPoller::new(small_cfg, store).expect("poller");
    small_handle.track_pr(tracked(22)).await;

    let big_outcome = small_poller.poll_once().await;
    assert_eq!(big_outcome.errors.len(), 1);
    assert!(matches!(
        big_outcome.errors[0].1,
        GitHubPollerError::ResponseTooLarge { max_bytes: 1024 }
    ));
}

#[tokio::test]
async fn transient_stage_failure_commits_earlier_stages_and_retries_failed_stage() {
    let sha_a = sha('a');
    let sha_b = sha('b');
    let fail_checks = Arc::new(AtomicUsize::new(1));
    let fail_reviews = Arc::new(AtomicUsize::new(0));
    let pr_head = Arc::new(Mutex::new((
        sha_a.as_str().to_string(),
        r#""pr-v1""#.to_string(),
    )));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");

    let pr_head_for_pr = Arc::clone(&pr_head);
    let pr_head_for_reviews = Arc::clone(&pr_head);
    let fail_checks_for_handler = Arc::clone(&fail_checks);
    let fail_reviews_for_handler = Arc::clone(&fail_reviews);
    let sha_b_for_reviews = sha_b.clone();

    let app = Router::new()
        .route(
            "/repos/acme/dispatch/pulls/30",
            get(move |headers: HeaderMap| {
                let pr_head = Arc::clone(&pr_head_for_pr);
                async move {
                    let (sha_str, etag) = pr_head.lock().await.clone();
                    if headers
                        .get(header::IF_NONE_MATCH)
                        .and_then(|v| v.to_str().ok())
                        == Some(etag.as_str())
                    {
                        return StatusCode::NOT_MODIFIED.into_response();
                    }
                    let mut resp = Json(json!({
                        "number": 30,
                        "state": "open",
                        "draft": false,
                        "merged": false,
                        "user": { "login": "author-agent" },
                        "head": { "ref": "feat/resilience", "sha": sha_str },
                        "base": { "ref": "main", "sha": sha('9').as_str() }
                    }))
                    .into_response();
                    resp.headers_mut()
                        .insert(header::ETAG, HeaderValue::from_str(&etag).unwrap());
                    resp
                }
            }),
        )
        .route(
            "/repos/acme/dispatch/commits/{sha}/check-runs",
            get(move |Path(req_sha): Path<String>| {
                let fail_ctr = Arc::clone(&fail_checks_for_handler);
                async move {
                    if fail_ctr.load(Ordering::SeqCst) > 0 {
                        fail_ctr.fetch_sub(1, Ordering::SeqCst);
                        return (StatusCode::INTERNAL_SERVER_ERROR, "transient 500")
                            .into_response();
                    }
                    let mut resp = Json(json!({
                        "total_count": 1,
                        "check_runs": [{
                            "id": 10,
                            "name": "ci",
                            "head_sha": req_sha,
                            "status": "completed",
                            "conclusion": "success"
                        }]
                    }))
                    .into_response();
                    resp.headers_mut()
                        .insert(header::ETAG, HeaderValue::from_static(r#""checks-ok""#));
                    resp
                }
            }),
        )
        .route(
            "/repos/acme/dispatch/pulls/30/reviews",
            get(move |headers: HeaderMap| {
                let fail_ctr = Arc::clone(&fail_reviews_for_handler);
                let pr_head = Arc::clone(&pr_head_for_reviews);
                let sha_b = sha_b_for_reviews.clone();
                async move {
                    if fail_ctr.load(Ordering::SeqCst) > 0 {
                        fail_ctr.fetch_sub(1, Ordering::SeqCst);
                        return (StatusCode::BAD_GATEWAY, "transient 502").into_response();
                    }
                    let (current_sha, _) = pr_head.lock().await.clone();
                    if current_sha != sha_b.as_str() {
                        if headers
                            .get(header::IF_NONE_MATCH)
                            .and_then(|v| v.to_str().ok())
                            == Some(r#""reviews-a""#)
                        {
                            return StatusCode::NOT_MODIFIED.into_response();
                        }
                        let mut resp = Json(json!([])).into_response();
                        resp.headers_mut()
                            .insert(header::ETAG, HeaderValue::from_static(r#""reviews-a""#));
                        return resp;
                    }
                    let mut resp = Json(json!([{
                        "id": 500,
                        "user": { "login": "reviewer-a" },
                        "state": "APPROVED",
                        "commit_id": sha_b.as_str(),
                        "body": "ok on B",
                        "submitted_at": "2026-01-01T00:05:00Z"
                    }]))
                    .into_response();
                    resp.headers_mut()
                        .insert(header::ETAG, HeaderValue::from_static(r#""reviews-b""#));
                    resp
                }
            }),
        );

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) = GitHubPoller::new(mock_config(base_url), store).expect("poller");
    handle.track_pr(tracked(30)).await;

    // Poll 1: metadata succeeds and commits `last_head_sha = sha_a` + `pr-v1`; check-runs returns 500.
    let p1 = poller.poll_once().await;
    assert_eq!(p1.errors.len(), 1);
    assert_eq!(
        handle
            .cached_etag_snapshot(&pr_ref(30))
            .await
            .and_then(|c| c.pr_etag().map(str::to_string)),
        Some(r#""pr-v1""#.to_string())
    );

    // Poll 2: metadata gets 304, check-runs retries cleanly and emits CiStatusChanged(Passing).
    let p2 = poller.poll_once().await;
    assert!(p2.errors.is_empty());
    assert!(p2.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::CiStatusChanged { summary, .. }
            if summary.head_sha == sha_a && summary.status == CiStatus::Passing
    )));

    // Advance head A -> B while reviews endpoint transiently fails with 502.
    {
        let mut guard = pr_head.lock().await;
        *guard = (sha_b.as_str().to_string(), r#""pr-v2""#.to_string());
    }
    fail_reviews.store(1, Ordering::SeqCst);

    // Poll 3: HeadAdvanced and CiStatusChanged for B are STILL committed and emitted despite review 502!
    let p3 = poller.poll_once().await;
    assert_eq!(p3.errors.len(), 1);
    assert!(p3.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::HeadAdvanced {
            new_sha,
            head_generation: 1,
            ..
        } if *new_sha == sha_b
    )));
    assert!(p3.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::CiStatusChanged { summary, .. }
            if summary.head_sha == sha_b && summary.status == CiStatus::Passing
    )));

    // Poll 4: reviews retries cleanly and unlocks the gate on B.
    let p4 = poller.poll_once().await;
    assert!(p4.errors.is_empty());
    assert!(p4.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            head_generation: 1,
            decision: ReviewGateDecision::Unlocked {
                valid_approvals: 1,
                ..
            },
            ..
        }
    )));
}

#[tokio::test]
async fn dismissed_reviews_revoke_approvals_and_clear_request_changes() {
    let head = sha('c');
    let mut pr_state = MockPrState::open(31, &head);
    pr_state.reviews = vec![json!({
        "id": 701,
        "user": { "login": "reviewer-a" },
        "state": "APPROVED",
        "commit_id": head.as_str(),
        "body": "looks good",
        "submitted_at": "2026-01-01T00:01:00Z"
    })];
    let state = Arc::new(Mutex::new(MockGitHubState::new(pr_state)));
    let base_url = spawn_mock_github(Arc::clone(&state)).await;

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    handle.track_pr(tracked(31)).await;

    // Poll 1: approval unlocks the gate.
    let p1 = poller.poll_once().await;
    assert!(p1.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            decision: ReviewGateDecision::Unlocked {
                valid_approvals: 1,
                ..
            },
            ..
        }
    )));

    // Dismiss review 701 in place on GitHub (same review ID, state -> DISMISSED).
    {
        let mut guard = state.lock().await;
        guard.pr.reviews[0]["state"] = json!("DISMISSED");
        guard.pr.reviews_etag = r#""reviews-v2""#.to_string();
    }
    let p2 = poller.poll_once().await;
    assert!(p2.errors.is_empty());
    assert!(p2.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            decision: ReviewGateDecision::Locked { reasons, .. },
            ..
        } if reasons == &vec![ReviewGateBlockReason::InsufficientApprovals {
            current: 0,
            required: 1,
        }]
    )));

    // Add CHANGES_REQUESTED (702) and APPROVED (703) -> locked due to reviewer-b.
    {
        let mut guard = state.lock().await;
        guard.pr.reviews.push(json!({
            "id": 702,
            "user": { "login": "reviewer-b" },
            "state": "CHANGES_REQUESTED",
            "commit_id": head.as_str(),
            "body": "needs fix",
            "submitted_at": "2026-01-01T00:02:00Z"
        }));
        guard.pr.reviews.push(json!({
            "id": 703,
            "user": { "login": "reviewer-c" },
            "state": "APPROVED",
            "commit_id": head.as_str(),
            "body": "approved",
            "submitted_at": "2026-01-01T00:03:00Z"
        }));
        guard.pr.reviews_etag = r#""reviews-v3""#.to_string();
    }
    let p3 = poller.poll_once().await;
    assert!(p3.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            decision: ReviewGateDecision::Locked { reasons, .. },
            ..
        } if reasons.contains(&ReviewGateBlockReason::ChangesRequested {
            reviewers: vec!["reviewer-b".to_string()]
        })
    )));

    // Dismiss CHANGES_REQUESTED (702) -> reviewer-c's approval now unlocks the gate!
    {
        let mut guard = state.lock().await;
        guard.pr.reviews[1]["state"] = json!("DISMISSED");
        guard.pr.reviews_etag = r#""reviews-v4""#.to_string();
    }
    let p4 = poller.poll_once().await;
    assert!(p4.errors.is_empty());
    assert!(p4.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            decision: ReviewGateDecision::Unlocked {
                valid_approvals: 1,
                ..
            },
            ..
        }
    )));
}

#[tokio::test]
async fn pending_draft_review_with_lower_id_submitted_later_still_blocks_prior_approval() {
    let head = sha('d');
    let mut pr_state = MockPrState::open(32, &head);
    // Reviewer submits APPROVED (id=200) at 00:01, then submits an older draft as
    // CHANGES_REQUESTED (id=100 < 200) at 00:05.
    pr_state.reviews = vec![
        json!({
            "id": 200,
            "user": { "login": "reviewer-a" },
            "state": "APPROVED",
            "commit_id": head.as_str(),
            "body": "initially approved",
            "submitted_at": "2026-01-01T00:01:00Z"
        }),
        json!({
            "id": 100,
            "user": { "login": "reviewer-a" },
            "state": "CHANGES_REQUESTED",
            "commit_id": head.as_str(),
            "body": "older draft submitted later",
            "submitted_at": "2026-01-01T00:05:00Z"
        }),
    ];
    let state = Arc::new(Mutex::new(MockGitHubState::new(pr_state)));
    let base_url = spawn_mock_github(state).await;

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    handle.track_pr(tracked(32)).await;

    let p1 = poller.poll_once().await;
    assert!(p1.errors.is_empty());
    assert!(p1.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            decision: ReviewGateDecision::Locked { reasons, .. },
            ..
        } if reasons.contains(&ReviewGateBlockReason::ChangesRequested {
            reviewers: vec!["reviewer-a".to_string()]
        })
    )));
}

#[tokio::test]
async fn untrack_and_retrack_during_inflight_poll_never_leaks_etag() {
    let head = sha('e');
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let call_count = Arc::new(AtomicUsize::new(0));

    let entered_h = Arc::clone(&entered);
    let release_h = Arc::clone(&release);
    let call_count_h = Arc::clone(&call_count);
    let head_h = head.clone();

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");

    let app = Router::new()
        .route(
            "/repos/acme/dispatch/pulls/33",
            get(move |headers: HeaderMap| {
                let entered = Arc::clone(&entered_h);
                let release = Arc::clone(&release_h);
                let call_count = Arc::clone(&call_count_h);
                let sha_str = head_h.as_str().to_string();
                async move {
                    let n = call_count.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        entered.notify_one();
                        release.notified().await;
                    } else {
                        assert!(
                            headers.get(header::IF_NONE_MATCH).is_none(),
                            "re-tracked PR must not inherit stale ETag from untracked in-flight poll"
                        );
                    }
                    let mut resp = Json(json!({
                        "number": 33,
                        "state": "open",
                        "draft": false,
                        "merged": false,
                        "user": { "login": "author-agent" },
                        "head": { "ref": "feat/retrack", "sha": sha_str },
                        "base": { "ref": "main", "sha": sha('9').as_str() }
                    }))
                    .into_response();
                    resp.headers_mut()
                        .insert(header::ETAG, HeaderValue::from_static(r#""pr-etag-1""#));
                    resp
                }
            }),
        )
        .route(
            "/repos/acme/dispatch/commits/{sha}/check-runs",
            get(|| async { Json(json!({ "total_count": 0, "check_runs": [] })) }),
        )
        .route(
            "/repos/acme/dispatch/pulls/33/reviews",
            get(|| async { Json(json!([])) }),
        );

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) = GitHubPoller::new(mock_config(base_url), store).expect("poller");
    let poller = Arc::new(poller);
    handle.track_pr(tracked(33)).await;

    let poller_bg = Arc::clone(&poller);
    let inflight = tokio::spawn(async move { poller_bg.poll_pr(&pr_ref(33)).await });

    entered.notified().await;
    assert!(handle.untrack_pr(&pr_ref(33)).await);
    assert!(handle.track_pr(tracked(33)).await);
    release.notify_one();

    let first_res = inflight.await.expect("join").expect("ok");
    assert!(
        first_res.is_empty(),
        "superseded registration must not emit events"
    );

    let second = poller.poll_once().await;
    assert!(second.errors.is_empty());
    assert!(second.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::CiStatusChanged { summary, .. } if summary.head_sha == head
    )));
}

#[tokio::test]
async fn dropping_all_poller_handles_exits_background_loop_cleanly() {
    let head = sha('f');
    let state = Arc::new(Mutex::new(MockGitHubState::new(MockPrState::open(
        34, &head,
    ))));
    let base_url = spawn_mock_github(state).await;

    let mut cfg = mock_config(base_url);
    cfg.active_poll_interval = Duration::from_secs(60);
    cfg.idle_backoff_max_interval = Duration::from_secs(120);

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) = GitHubPoller::new(cfg, store).expect("poller");
    let runner = tokio::spawn(poller.run());

    drop(handle);

    tokio::time::timeout(Duration::from_secs(1), runner)
        .await
        .expect("poller must exit promptly when all handles are dropped")
        .expect("task join ok");
}

#[tokio::test]
async fn paginated_rate_limit_stops_before_next_page_and_304_link_discovers_new_page() {
    let head = sha('3');
    let page1_hits = Arc::new(AtomicUsize::new(0));
    let page2_hits = Arc::new(AtomicUsize::new(0));
    let mode = Arc::new(Mutex::new(0u8));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");
    let next_url = format!("{base_url}/repos/acme/dispatch/pulls/35/reviews?per_page=100&page=2");

    let head_for_pr = head.clone();
    let head_for_reviews = head.clone();
    let p1_hits_h = Arc::clone(&page1_hits);
    let p2_hits_h = Arc::clone(&page2_hits);
    let mode_h = Arc::clone(&mode);

    let app = Router::new()
        .route(
            "/repos/acme/dispatch/pulls/35",
            get(move || {
                let sha_str = head_for_pr.as_str().to_string();
                async move {
                    let mut resp = Json(json!({
                        "number": 35,
                        "state": "open",
                        "draft": false,
                        "merged": false,
                        "user": { "login": "author-agent" },
                        "head": { "ref": "feat/pages", "sha": sha_str },
                        "base": { "ref": "main", "sha": sha('9').as_str() }
                    }))
                    .into_response();
                    resp.headers_mut()
                        .insert(header::ETAG, HeaderValue::from_static(r#""pr-35""#));
                    resp
                }
            }),
        )
        .route(
            "/repos/acme/dispatch/commits/{sha}/check-runs",
            get(|| async { Json(json!({ "total_count": 0, "check_runs": [] })) }),
        )
        .route(
            "/repos/acme/dispatch/pulls/35/reviews",
            get(
                move |Query(params): Query<HashMap<String, String>>, headers: HeaderMap| {
                    let sha_str = head_for_reviews.as_str().to_string();
                    let next_url = next_url.clone();
                    let p1_hits = Arc::clone(&p1_hits_h);
                    let p2_hits = Arc::clone(&p2_hits_h);
                    let mode = Arc::clone(&mode_h);
                    async move {
                        let current_mode = *mode.lock().await;
                        if params.get("page").map(String::as_str) == Some("2") {
                            p2_hits.fetch_add(1, Ordering::SeqCst);
                            let mut resp = Json(json!([{
                                "id": 902,
                                "user": { "login": "reviewer-two" },
                                "state": "APPROVED",
                                "commit_id": sha_str,
                                "body": "page 2 approval",
                                "submitted_at": "2026-01-01T00:02:00Z"
                            }]))
                            .into_response();
                            resp.headers_mut()
                                .insert(header::ETAG, HeaderValue::from_static(r#""rev-p2""#));
                            return resp;
                        }

                        p1_hits.fetch_add(1, Ordering::SeqCst);
                        if current_mode == 0 {
                            let reset = (Utc::now() + chrono::Duration::seconds(60)).timestamp();
                            let mut resp = Json(json!([{
                                "id": 901,
                                "user": { "login": "reviewer-one" },
                                "state": "APPROVED",
                                "commit_id": sha_str,
                                "body": "page 1 approval",
                                "submitted_at": "2026-01-01T00:01:00Z"
                            }]))
                            .into_response();
                            resp.headers_mut().insert(
                                header::LINK,
                                HeaderValue::from_str(&format!(r#"<{next_url}>; rel="next""#))
                                    .unwrap(),
                            );
                            resp.headers_mut()
                                .insert("x-ratelimit-remaining", HeaderValue::from_static("0"));
                            resp.headers_mut().insert(
                                "x-ratelimit-reset",
                                HeaderValue::from_str(&reset.to_string()).unwrap(),
                            );
                            return resp;
                        }

                        if current_mode == 2
                            && headers
                                .get(header::IF_NONE_MATCH)
                                .and_then(|v| v.to_str().ok())
                                == Some(r#""rev-p1""#)
                        {
                            let mut resp = StatusCode::NOT_MODIFIED.into_response();
                            resp.headers_mut().insert(
                                header::LINK,
                                HeaderValue::from_str(&format!(r#"<{next_url}>; rel="next""#))
                                    .unwrap(),
                            );
                            return resp;
                        }

                        let mut resp = Json(json!([{
                            "id": 901,
                            "user": { "login": "reviewer-one" },
                            "state": "APPROVED",
                            "commit_id": sha_str,
                            "body": "page 1 approval",
                            "submitted_at": "2026-01-01T00:01:00Z"
                        }]))
                        .into_response();
                        resp.headers_mut()
                            .insert(header::ETAG, HeaderValue::from_static(r#""rev-p1""#));
                        resp
                    }
                },
            ),
        );

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // Part A: mid-pagination X-RateLimit-Remaining: 0 must NOT request page 2.
    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller_a, handle_a, _rx_a) =
        GitHubPoller::new(mock_config(base_url.clone()), Arc::clone(&store)).expect("poller");
    handle_a
        .track_pr(tracked(35).with_review_policy(ReviewPolicy::new(2, true).unwrap()))
        .await;

    let out_a = poller_a.poll_once().await;
    assert!(out_a.deferred_until.is_some());
    assert_eq!(page1_hits.load(Ordering::SeqCst), 1);
    assert_eq!(
        page2_hits.load(Ordering::SeqCst),
        0,
        "page 2 must not be fetched after page 1 exhausted rate-limit quota"
    );
    assert!(matches!(
        &out_a.errors[0].1,
        GitHubPollerError::RateLimited(_)
    ));

    // Part B: 304 Not Modified on page 1 carrying a new Link: rel="next" discovers and fetches page 2.
    *mode.lock().await = 1;
    let store_b = Arc::new(InMemoryReviewGateStore::new());
    let (poller_b, handle_b, _rx_b) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store_b)).expect("poller");
    handle_b
        .track_pr(tracked(35).with_review_policy(ReviewPolicy::new(2, true).unwrap()))
        .await;

    let b1 = poller_b.poll_once().await;
    assert!(b1.errors.is_empty());
    assert_eq!(page2_hits.load(Ordering::SeqCst), 0);

    *mode.lock().await = 2;
    let b2 = poller_b.poll_once().await;
    assert!(b2.errors.is_empty());
    assert_eq!(page2_hits.load(Ordering::SeqCst), 1);
    assert!(b2.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            decision: ReviewGateDecision::Unlocked {
                valid_approvals: 2,
                ..
            },
            ..
        }
    )));
}

#[tokio::test]
async fn dismissal_with_null_metadata_or_narrowed_filter_revokes_without_resurrecting_older_approve()
 {
    let head = sha('7');
    let mut pr_state = MockPrState::open(36, &head);
    pr_state.reviews = vec![
        json!({
            "id": 1101,
            "user": { "login": "reviewer-a" },
            "state": "APPROVED",
            "commit_id": head.as_str(),
            "body": "first approval",
            "submitted_at": "2026-01-01T00:01:00Z"
        }),
        json!({
            "id": 1102,
            "user": { "login": "reviewer-a" },
            "state": "CHANGES_REQUESTED",
            "commit_id": head.as_str(),
            "body": "found bug",
            "submitted_at": "2026-01-01T00:02:00Z"
        }),
    ];
    let state = Arc::new(Mutex::new(MockGitHubState::new(pr_state)));
    let base_url = spawn_mock_github(Arc::clone(&state)).await;

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    handle.track_pr(tracked(36)).await;

    let p1 = poller.poll_once().await;
    assert!(p1.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            decision: ReviewGateDecision::Locked { reasons, .. },
            ..
        } if reasons.contains(&ReviewGateBlockReason::ChangesRequested {
            reviewers: vec!["reviewer-a".to_string()]
        })
    )));

    // Narrow reviewer_filter to exclude reviewer-a AND dismiss review 1102 with null user & commit_id.
    handle
        .track_pr(
            tracked(36)
                .with_reviewer_filter(ReviewerActorFilter::allowlist(["other-reviewer"]).unwrap()),
        )
        .await;
    {
        let mut guard = state.lock().await;
        guard.pr.reviews[1] = json!({
            "id": 1102,
            "user": null,
            "state": "DISMISSED",
            "commit_id": null,
            "body": null,
            "submitted_at": null
        });
        guard.pr.reviews_etag = r#""reviews-v2""#.to_string();
    }

    // Poll 2: review 1102 MUST be dismissed (clearing ChangesRequested), and review 1101 MUST NOT
    // resurrect as an active approval (gate remains Locked with InsufficientApprovals only).
    let p2 = poller.poll_once().await;
    assert!(p2.errors.is_empty());
    assert!(p2.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            decision: ReviewGateDecision::Locked { reasons, .. },
            ..
        } if reasons == &vec![ReviewGateBlockReason::InsufficientApprovals {
            current: 0,
            required: 1,
        }]
    )));
}

#[tokio::test]
async fn review_on_head_pushed_between_stage1_and_stage3_triggers_metadata_recheck_and_unlocks() {
    let sha_a = sha('a');
    let sha_b = sha('b');
    let pushed_b = Arc::new(AtomicUsize::new(0));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");

    let pushed_for_pr = Arc::clone(&pushed_b);
    let pushed_for_reviews = Arc::clone(&pushed_b);
    let sha_a_h = sha_a.clone();
    let sha_b_h = sha_b.clone();
    let sha_b_rev = sha_b.clone();

    let app = Router::new()
        .route(
            "/repos/acme/dispatch/pulls/37",
            get(move |headers: HeaderMap| {
                let pushed = Arc::clone(&pushed_for_pr);
                let sha_a = sha_a_h.clone();
                let sha_b = sha_b_h.clone();
                async move {
                    let (cur_sha, etag) = if pushed.load(Ordering::SeqCst) > 0 {
                        (sha_b.as_str().to_string(), r#""pr-b""#)
                    } else {
                        (sha_a.as_str().to_string(), r#""pr-a""#)
                    };
                    if headers
                        .get(header::IF_NONE_MATCH)
                        .and_then(|v| v.to_str().ok())
                        == Some(etag)
                    {
                        return StatusCode::NOT_MODIFIED.into_response();
                    }
                    let mut resp = Json(json!({
                        "number": 37,
                        "state": "open",
                        "draft": false,
                        "merged": false,
                        "user": { "login": "author-agent" },
                        "head": { "ref": "feat/race", "sha": cur_sha },
                        "base": { "ref": "main", "sha": sha('9').as_str() }
                    }))
                    .into_response();
                    resp.headers_mut()
                        .insert(header::ETAG, HeaderValue::from_static(etag));
                    resp
                }
            }),
        )
        .route(
            "/repos/acme/dispatch/commits/{sha}/check-runs",
            get(|| async { Json(json!({ "total_count": 0, "check_runs": [] })) }),
        )
        .route(
            "/repos/acme/dispatch/pulls/37/reviews",
            get(move || {
                let pushed = Arc::clone(&pushed_for_reviews);
                let sha_b = sha_b_rev.clone();
                async move {
                    pushed.store(1, Ordering::SeqCst);
                    let mut resp = Json(json!([{
                        "id": 1201,
                        "user": { "login": "reviewer-a" },
                        "state": "APPROVED",
                        "commit_id": sha_b.as_str(),
                        "body": "approved B",
                        "submitted_at": "2026-01-01T00:05:00Z"
                    }]))
                    .into_response();
                    resp.headers_mut()
                        .insert(header::ETAG, HeaderValue::from_static(r#""rev-b""#));
                    resp
                }
            }),
        );

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    handle.track_pr(tracked(37)).await;

    let outcome = poller.poll_once().await;
    assert!(outcome.errors.is_empty());
    assert!(outcome.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::HeadAdvanced {
            new_sha,
            head_generation: 1,
            ..
        } if *new_sha == sha_b
    )));
    assert!(outcome.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            head_generation: 1,
            decision: ReviewGateDecision::Unlocked {
                valid_approvals: 1,
                ..
            },
            ..
        }
    )));
}

#[tokio::test]
async fn concurrent_poll_pr_rechecks_rate_limit_after_acquiring_lock_and_cleans_pr_locks() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let http_hits = Arc::new(AtomicUsize::new(0));

    let entered_h = Arc::clone(&entered);
    let release_h = Arc::clone(&release);
    let hits_h = Arc::clone(&http_hits);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");

    let app = Router::new().route(
        "/repos/acme/dispatch/pulls/38",
        get(move || {
            let entered = Arc::clone(&entered_h);
            let release = Arc::clone(&release_h);
            let hits = Arc::clone(&hits_h);
            async move {
                let n = hits.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    entered.notify_one();
                    release.notified().await;
                }
                let mut resp = (
                    StatusCode::TOO_MANY_REQUESTS,
                    Json(json!({ "message": "secondary rate limit" })),
                )
                    .into_response();
                resp.headers_mut()
                    .insert(header::RETRY_AFTER, HeaderValue::from_static("60"));
                resp
            }
        }),
    );

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) = GitHubPoller::new(mock_config(base_url), store).expect("poller");
    let poller = Arc::new(poller);
    handle.track_pr(tracked(38)).await;

    let p1_poller = Arc::clone(&poller);
    let t1 = tokio::spawn(async move { p1_poller.poll_pr(&pr_ref(38)).await });

    entered.notified().await;

    let p2_poller = Arc::clone(&poller);
    let t2 = tokio::spawn(async move { p2_poller.poll_pr(&pr_ref(38)).await });
    tokio::task::yield_now().await;

    release.notify_one();

    let r1 = t1.await.expect("join t1");
    let r2 = t2.await.expect("join t2");
    assert!(matches!(r1, Err(GitHubPollerError::RateLimited(_))));
    assert!(matches!(r2, Err(GitHubPollerError::RateLimited(_))));
    assert_eq!(
        http_hits.load(Ordering::SeqCst),
        1,
        "second caller waiting on pr_lock must see recorded backoff without issuing HTTP"
    );

    assert!(handle.untrack_pr(&pr_ref(38)).await);
    assert_eq!(handle.active_pr_lock_count().await, 0);
}

#[tokio::test]
async fn undated_request_changes_cannot_be_cleared_by_earlier_timestamped_approval() {
    let head = sha('2');
    let mut pr_state = MockPrState::open(39, &head);
    pr_state.reviews = vec![
        json!({
            "id": 2001,
            "user": { "login": "reviewer-a" },
            "state": "APPROVED",
            "commit_id": head.as_str(),
            "body": "earlier approval",
            "submitted_at": "2026-01-01T00:01:00Z"
        }),
        json!({
            "id": 2002,
            "user": { "login": "reviewer-a" },
            "state": "CHANGES_REQUESTED",
            "commit_id": head.as_str(),
            "body": "later undated change request",
            "submitted_at": null
        }),
    ];
    let state = Arc::new(Mutex::new(MockGitHubState::new(pr_state)));
    let base_url = spawn_mock_github(state).await;

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) = GitHubPoller::new(mock_config(base_url), store).expect("poller");
    handle.track_pr(tracked(39)).await;

    let p1 = poller.poll_once().await;
    assert!(p1.errors.is_empty());
    assert!(p1.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            decision: ReviewGateDecision::Locked { reasons, .. },
            ..
        } if reasons.contains(&ReviewGateBlockReason::ChangesRequested {
            reviewers: vec!["reviewer-a".to_string()]
        })
    )));
}

#[tokio::test]
async fn not_modified_with_link_header_omitting_next_clears_stale_next_page() {
    let head = sha('4');
    let page2_hits = Arc::new(AtomicUsize::new(0));
    let shrink = Arc::new(AtomicUsize::new(0));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");
    let next_url = format!("{base_url}/repos/acme/dispatch/pulls/40/reviews?per_page=100&page=2");

    let head_pr = head.clone();
    let head_rev = head.clone();
    let p2_hits_h = Arc::clone(&page2_hits);
    let shrink_h = Arc::clone(&shrink);

    let app = Router::new()
        .route(
            "/repos/acme/dispatch/pulls/40",
            get(move || {
                let sha_str = head_pr.as_str().to_string();
                async move {
                    Json(json!({
                        "number": 40,
                        "state": "open",
                        "draft": false,
                        "merged": false,
                        "user": { "login": "author-agent" },
                        "head": { "ref": "feat/shrink", "sha": sha_str },
                        "base": { "ref": "main", "sha": sha('9').as_str() }
                    }))
                }
            }),
        )
        .route(
            "/repos/acme/dispatch/commits/{sha}/check-runs",
            get(|| async { Json(json!({ "total_count": 0, "check_runs": [] })) }),
        )
        .route(
            "/repos/acme/dispatch/pulls/40/reviews",
            get(
                move |Query(params): Query<HashMap<String, String>>, headers: HeaderMap| {
                    let sha_str = head_rev.as_str().to_string();
                    let next_url = next_url.clone();
                    let p2_hits = Arc::clone(&p2_hits_h);
                    let shrink = Arc::clone(&shrink_h);
                    async move {
                        if params.get("page").map(String::as_str) == Some("2") {
                            p2_hits.fetch_add(1, Ordering::SeqCst);
                            return Json(json!([])).into_response();
                        }
                        if shrink.load(Ordering::SeqCst) > 0
                            && headers
                                .get(header::IF_NONE_MATCH)
                                .and_then(|v| v.to_str().ok())
                                == Some(r#""p1-v1""#)
                        {
                            let mut resp = StatusCode::NOT_MODIFIED.into_response();
                            resp.headers_mut().insert(
                                header::LINK,
                                HeaderValue::from_static(
                                    r#"<http://127.0.0.1/first>; rel="first""#,
                                ),
                            );
                            return resp;
                        }
                        let mut resp = Json(json!([{
                            "id": 3001,
                            "user": { "login": "reviewer-a" },
                            "state": "APPROVED",
                            "commit_id": sha_str,
                            "body": "ok",
                            "submitted_at": "2026-01-01T00:01:00Z"
                        }]))
                        .into_response();
                        resp.headers_mut()
                            .insert(header::ETAG, HeaderValue::from_static(r#""p1-v1""#));
                        resp.headers_mut().insert(
                            header::LINK,
                            HeaderValue::from_str(&format!(r#"<{next_url}>; rel="next""#)).unwrap(),
                        );
                        resp
                    }
                },
            ),
        );

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) = GitHubPoller::new(mock_config(base_url), store).expect("poller");
    handle.track_pr(tracked(40)).await;

    let p1 = poller.poll_once().await;
    assert!(p1.errors.is_empty());
    assert_eq!(page2_hits.load(Ordering::SeqCst), 1);

    shrink.store(1, Ordering::SeqCst);
    let p2 = poller.poll_once().await;
    assert!(p2.errors.is_empty());
    assert_eq!(
        page2_hits.load(Ordering::SeqCst),
        1,
        "stale cached next_url must be cleared when 304 Link header omits rel=next"
    );
}

#[tokio::test]
async fn deferred_unknown_sha_never_commits_partial_approval_when_rate_limited() {
    let sha_a = sha('a');
    let sha_unknown = sha('f');
    let reset = (Utc::now() + chrono::Duration::seconds(60)).timestamp();

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");

    let sha_a_pr = sha_a.clone();
    let sha_a_rev = sha_a.clone();
    let sha_u_rev = sha_unknown.clone();

    let app = Router::new()
        .route(
            "/repos/acme/dispatch/pulls/41",
            get(move || {
                let sha_str = sha_a_pr.as_str().to_string();
                async move {
                    let mut resp = Json(json!({
                        "number": 41,
                        "state": "open",
                        "draft": false,
                        "merged": false,
                        "user": { "login": "author-agent" },
                        "head": { "ref": "feat/partial", "sha": sha_str },
                        "base": { "ref": "main", "sha": sha('9').as_str() }
                    }))
                    .into_response();
                    resp.headers_mut()
                        .insert(header::ETAG, HeaderValue::from_static(r#""pr-41""#));
                    resp
                }
            }),
        )
        .route(
            "/repos/acme/dispatch/commits/{sha}/check-runs",
            get(|| async { Json(json!({ "total_count": 0, "check_runs": [] })) }),
        )
        .route(
            "/repos/acme/dispatch/pulls/41/reviews",
            get(move || {
                let sha_a = sha_a_rev.clone();
                let sha_u = sha_u_rev.clone();
                async move {
                    let mut resp = Json(json!([
                        {
                            "id": 4101,
                            "user": { "login": "reviewer-a" },
                            "state": "APPROVED",
                            "commit_id": sha_a.as_str(),
                            "body": "approve on A",
                            "submitted_at": "2026-01-01T00:01:00Z"
                        },
                        {
                            "id": 4102,
                            "user": { "login": "reviewer-b" },
                            "state": "CHANGES_REQUESTED",
                            "commit_id": sha_u.as_str(),
                            "body": "blocking on unknown sha",
                            "submitted_at": "2026-01-01T00:02:00Z"
                        }
                    ]))
                    .into_response();
                    resp.headers_mut()
                        .insert(header::ETAG, HeaderValue::from_static(r#""rev-41""#));
                    // Exhaust quota on the reviews response so metadata re-check cannot run now.
                    resp.headers_mut()
                        .insert("x-ratelimit-remaining", HeaderValue::from_static("0"));
                    resp.headers_mut().insert(
                        "x-ratelimit-reset",
                        HeaderValue::from_str(&reset.to_string()).unwrap(),
                    );
                    resp
                }
            }),
        );

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    handle.track_pr(tracked(41)).await;

    let outcome = poller.poll_once().await;
    assert!(outcome.deferred_until.is_some());
    assert!(
        !outcome.events.iter().any(|ev| matches!(
            ev,
            PullRequestEvent::ReviewGateUpdated {
                decision: ReviewGateDecision::Unlocked { .. },
                ..
            }
        )),
        "must not emit Unlocked when unknown-SHA CHANGES_REQUESTED in same batch is deferred"
    );

    let gate = store
        .get_gate(&OrgId::new("org_acme").unwrap(), &pr_ref(41))
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(gate.evaluate(), ReviewGateDecision::Locked { .. }),
        "store must remain Locked and not partially persist approval before unknown-SHA review is resolved"
    );
    assert!(
        handle
            .cached_etag_snapshot(&pr_ref(41))
            .await
            .unwrap()
            .reviews_pages()
            .is_empty(),
        "reviews ETag must not advance while unknown-SHA reviews remain deferred"
    );
}

#[tokio::test]
async fn concurrent_track_pr_narrowing_reviewer_filter_applies_to_inflight_reconcile() {
    let head = sha('8');
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());

    let entered_h = Arc::clone(&entered);
    let release_h = Arc::clone(&release);
    let head_pr = head.clone();
    let head_rev = head.clone();

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");

    let app = Router::new()
        .route(
            "/repos/acme/dispatch/pulls/42",
            get(move || {
                let sha_str = head_pr.as_str().to_string();
                async move {
                    Json(json!({
                        "number": 42,
                        "state": "open",
                        "draft": false,
                        "merged": false,
                        "user": { "login": "author-agent" },
                        "head": { "ref": "feat/filter-sync", "sha": sha_str },
                        "base": { "ref": "main", "sha": sha('9').as_str() }
                    }))
                }
            }),
        )
        .route(
            "/repos/acme/dispatch/commits/{sha}/check-runs",
            get(|| async { Json(json!({ "total_count": 0, "check_runs": [] })) }),
        )
        .route(
            "/repos/acme/dispatch/pulls/42/reviews",
            get(move || {
                let entered = Arc::clone(&entered_h);
                let release = Arc::clone(&release_h);
                let sha_str = head_rev.as_str().to_string();
                async move {
                    entered.notify_one();
                    release.notified().await;
                    Json(json!([{
                        "id": 4201,
                        "user": { "login": "excluded-reviewer" },
                        "state": "APPROVED",
                        "commit_id": sha_str,
                        "body": "should be ignored by updated filter",
                        "submitted_at": "2026-01-01T00:01:00Z"
                    }]))
                }
            }),
        );

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    let poller = Arc::new(poller);
    handle.track_pr(tracked(42)).await;

    let poller_bg = Arc::clone(&poller);
    let inflight = tokio::spawn(async move { poller_bg.poll_pr(&pr_ref(42)).await });

    entered.notified().await;

    // Narrow reviewer_filter in place while Stage 3 HTTP request is in flight.
    handle
        .track_pr(
            tracked(42).with_reviewer_filter(
                ReviewerActorFilter::allowlist(["allowed-reviewer"]).unwrap(),
            ),
        )
        .await;
    release.notify_one();

    let events = inflight.await.expect("join").expect("ok");
    assert!(!events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            decision: ReviewGateDecision::Unlocked { .. },
            ..
        }
    )));

    let gate = store
        .get_gate(&OrgId::new("org_acme").unwrap(), &pr_ref(42))
        .await
        .unwrap()
        .unwrap();
    assert!(gate.reviews().is_empty());
    assert!(matches!(gate.evaluate(), ReviewGateDecision::Locked { .. }));
}

#[tokio::test]
async fn shrinking_check_runs_pagination_on_304_no_next_recomputes_ci_summary() {
    let head = sha('5');
    let shrink = Arc::new(AtomicUsize::new(0));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");
    let next_url = format!(
        "{base_url}/repos/acme/dispatch/commits/{}/check-runs?per_page=100&page=2",
        head.as_str()
    );

    let head_pr = head.clone();
    let head_chk = head.clone();
    let shrink_h = Arc::clone(&shrink);

    let app = Router::new()
        .route(
            "/repos/acme/dispatch/pulls/43",
            get(move || {
                let sha_str = head_pr.as_str().to_string();
                async move {
                    Json(json!({
                        "number": 43,
                        "state": "open",
                        "draft": false,
                        "merged": false,
                        "user": { "login": "author-agent" },
                        "head": { "ref": "feat/ci-shrink", "sha": sha_str },
                        "base": { "ref": "main", "sha": sha('9').as_str() }
                    }))
                }
            }),
        )
        .route(
            "/repos/acme/dispatch/commits/{sha}/check-runs",
            get(
                move |Query(params): Query<HashMap<String, String>>, headers: HeaderMap| {
                    let sha_str = head_chk.as_str().to_string();
                    let next_url = next_url.clone();
                    let shrink = Arc::clone(&shrink_h);
                    async move {
                        if params.get("page").map(String::as_str) == Some("2") {
                            return Json(json!({
                                "total_count": 2,
                                "check_runs": [{
                                    "id": 2,
                                    "name": "trailing-fail",
                                    "head_sha": sha_str,
                                    "status": "completed",
                                    "conclusion": "failure"
                                }]
                            }))
                            .into_response();
                        }
                        if shrink.load(Ordering::SeqCst) > 0
                            && headers
                                .get(header::IF_NONE_MATCH)
                                .and_then(|v| v.to_str().ok())
                                == Some(r#""chk-p1""#)
                        {
                            let mut resp = StatusCode::NOT_MODIFIED.into_response();
                            resp.headers_mut().insert(
                                header::LINK,
                                HeaderValue::from_static(
                                    r#"<http://127.0.0.1/first>; rel="first""#,
                                ),
                            );
                            return resp;
                        }
                        let mut resp = Json(json!({
                            "total_count": 2,
                            "check_runs": [{
                                "id": 1,
                                "name": "core-pass",
                                "head_sha": sha_str,
                                "status": "completed",
                                "conclusion": "success"
                            }]
                        }))
                        .into_response();
                        resp.headers_mut()
                            .insert(header::ETAG, HeaderValue::from_static(r#""chk-p1""#));
                        resp.headers_mut().insert(
                            header::LINK,
                            HeaderValue::from_str(&format!(r#"<{next_url}>; rel="next""#)).unwrap(),
                        );
                        resp
                    }
                },
            ),
        )
        .route(
            "/repos/acme/dispatch/pulls/43/reviews",
            get(|| async { Json(json!([])) }),
        );

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) = GitHubPoller::new(mock_config(base_url), store).expect("poller");
    handle.track_pr(tracked(43)).await;

    // Poll 1: page 1 passing + page 2 failing -> Failing.
    let p1 = poller.poll_once().await;
    assert!(p1.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::CiStatusChanged { summary, .. }
            if summary.status == CiStatus::Failing
                && summary.failing_check_names == vec!["trailing-fail".to_string()]
    )));

    // Poll 2: page 1 returns 304 with Link omitting rel="next" -> drops page 2 and emits Passing!
    shrink.store(1, Ordering::SeqCst);
    let p2 = poller.poll_once().await;
    assert!(p2.errors.is_empty());
    assert!(p2.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::CiStatusChanged { summary, .. }
            if summary.status == CiStatus::Passing
                && summary.total_checks == 1
                && summary.failing_checks == 0
    )));
}

#[tokio::test]
async fn deferred_unknown_sha_still_applies_lock_inducing_updates_when_rate_limited() {
    let sha_a = sha('a');
    let sha_unknown = sha('e');
    let phase = Arc::new(AtomicUsize::new(0));
    let reset = (Utc::now() + chrono::Duration::seconds(60)).timestamp();

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");

    let sha_a_pr = sha_a.clone();
    let sha_a_rev = sha_a.clone();
    let sha_u_rev = sha_unknown.clone();
    let phase_rev = Arc::clone(&phase);

    let app = Router::new()
        .route(
            "/repos/acme/dispatch/pulls/44",
            get(move |headers: HeaderMap| {
                let sha_str = sha_a_pr.as_str().to_string();
                async move {
                    if headers
                        .get(header::IF_NONE_MATCH)
                        .and_then(|v| v.to_str().ok())
                        == Some(r#""pr-44""#)
                    {
                        return StatusCode::NOT_MODIFIED.into_response();
                    }
                    let mut resp = Json(json!({
                        "number": 44,
                        "state": "open",
                        "draft": false,
                        "merged": false,
                        "user": { "login": "author-agent" },
                        "head": { "ref": "feat/lock-only", "sha": sha_str },
                        "base": { "ref": "main", "sha": sha('9').as_str() }
                    }))
                    .into_response();
                    resp.headers_mut()
                        .insert(header::ETAG, HeaderValue::from_static(r#""pr-44""#));
                    resp
                }
            }),
        )
        .route(
            "/repos/acme/dispatch/commits/{sha}/check-runs",
            get(|| async { Json(json!({ "total_count": 0, "check_runs": [] })) }),
        )
        .route(
            "/repos/acme/dispatch/pulls/44/reviews",
            get(move || {
                let sha_a = sha_a_rev.clone();
                let sha_u = sha_u_rev.clone();
                let phase = Arc::clone(&phase_rev);
                async move {
                    if phase.load(Ordering::SeqCst) == 0 {
                        let mut resp = Json(json!([{
                            "id": 4401,
                            "user": { "login": "reviewer-a" },
                            "state": "APPROVED",
                            "commit_id": sha_a.as_str(),
                            "body": "approved A",
                            "submitted_at": "2026-01-01T00:01:00Z"
                        }]))
                        .into_response();
                        resp.headers_mut()
                            .insert(header::ETAG, HeaderValue::from_static(r#""rev-44-v1""#));
                        return resp;
                    }

                    // Phase 1: reviewer-a approval dismissed, reviewer-b requests changes on known A,
                    // AND an unknown-SHA review arrives while rate limit hits 0.
                    let mut resp = Json(json!([
                        {
                            "id": 4401,
                            "user": { "login": "reviewer-a" },
                            "state": "DISMISSED",
                            "commit_id": sha_a.as_str(),
                            "body": "dismissed",
                            "submitted_at": "2026-01-01T00:01:00Z"
                        },
                        {
                            "id": 4402,
                            "user": { "login": "reviewer-b" },
                            "state": "CHANGES_REQUESTED",
                            "commit_id": sha_a.as_str(),
                            "body": "blocking issue on A",
                            "submitted_at": "2026-01-01T00:02:00Z"
                        },
                        {
                            "id": 4403,
                            "user": { "login": "reviewer-c" },
                            "state": "APPROVED",
                            "commit_id": sha_u.as_str(),
                            "body": "approval on unknown sha",
                            "submitted_at": "2026-01-01T00:03:00Z"
                        }
                    ]))
                    .into_response();
                    resp.headers_mut()
                        .insert(header::ETAG, HeaderValue::from_static(r#""rev-44-v2""#));
                    resp.headers_mut()
                        .insert("x-ratelimit-remaining", HeaderValue::from_static("0"));
                    resp.headers_mut().insert(
                        "x-ratelimit-reset",
                        HeaderValue::from_str(&reset.to_string()).unwrap(),
                    );
                    resp
                }
            }),
        );

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    handle.track_pr(tracked(44)).await;

    // Poll 1: gate unlocks via reviewer-a.
    let p1 = poller.poll_once().await;
    assert!(p1.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            decision: ReviewGateDecision::Unlocked {
                valid_approvals: 1,
                ..
            },
            ..
        }
    )));
    let etags_after_p1 = handle.cached_etag_snapshot(&pr_ref(44)).await.unwrap();

    // Poll 2: lock-inducing dismissal & known-SHA RC MUST lock the gate immediately even though
    // unknown-SHA review 4403 is deferred and rate-limit backoff skips Pass 2!
    phase.store(1, Ordering::SeqCst);
    let p2 = poller.poll_once().await;
    assert!(p2.deferred_until.is_some());
    assert!(p2.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            decision: ReviewGateDecision::Locked { reasons, .. },
            ..
        } if reasons.contains(&ReviewGateBlockReason::ChangesRequested {
            reviewers: vec!["reviewer-b".to_string()]
        }) && reasons.contains(&ReviewGateBlockReason::InsufficientApprovals {
            current: 0,
            required: 1,
        })
    )));

    let gate = store
        .get_gate(&OrgId::new("org_acme").unwrap(), &pr_ref(44))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(gate.evaluate(), ReviewGateDecision::Locked { .. }));
    // Reviews ETag must NOT have advanced to "rev-44-v2" while unknown-SHA review is deferred.
    assert_eq!(
        handle
            .cached_etag_snapshot(&pr_ref(44))
            .await
            .unwrap()
            .reviews_pages(),
        etags_after_p1.reviews_pages()
    );
}

#[tokio::test]
async fn widening_reviewer_filter_invalidates_reviews_etag_even_across_inflight_304() {
    let head = sha('6');
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let review_calls = Arc::new(AtomicUsize::new(0));

    let entered_h = Arc::clone(&entered);
    let release_h = Arc::clone(&release);
    let calls_h = Arc::clone(&review_calls);
    let head_pr = head.clone();
    let head_rev = head.clone();

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");

    let app = Router::new()
        .route(
            "/repos/acme/dispatch/pulls/45",
            get(move || {
                let sha_str = head_pr.as_str().to_string();
                async move {
                    Json(json!({
                        "number": 45,
                        "state": "open",
                        "draft": false,
                        "merged": false,
                        "user": { "login": "author-agent" },
                        "head": { "ref": "feat/widen-filter", "sha": sha_str },
                        "base": { "ref": "main", "sha": sha('9').as_str() }
                    }))
                }
            }),
        )
        .route(
            "/repos/acme/dispatch/commits/{sha}/check-runs",
            get(|| async { Json(json!({ "total_count": 0, "check_runs": [] })) }),
        )
        .route(
            "/repos/acme/dispatch/pulls/45/reviews",
            get(move |headers: HeaderMap| {
                let entered = Arc::clone(&entered_h);
                let release = Arc::clone(&release_h);
                let calls = Arc::clone(&calls_h);
                let sha_str = head_rev.as_str().to_string();
                async move {
                    let call_idx = calls.fetch_add(1, Ordering::SeqCst);
                    if call_idx == 1 {
                        // Second call pauses mid-flight before returning 304 Not Modified.
                        assert_eq!(
                            headers
                                .get(header::IF_NONE_MATCH)
                                .and_then(|v| v.to_str().ok()),
                            Some(r#""rev-45-v1""#)
                        );
                        entered.notify_one();
                        release.notified().await;
                        return StatusCode::NOT_MODIFIED.into_response();
                    }
                    if call_idx == 2 {
                        // Third call MUST NOT send stale If-None-Match after reviewer_filter widened.
                        assert!(
                            headers.get(header::IF_NONE_MATCH).is_none(),
                            "widening reviewer_filter must invalidate cached review ETag"
                        );
                    }
                    let mut resp = Json(json!([{
                        "id": 4501,
                        "user": { "login": "reviewer-b" },
                        "state": "CHANGES_REQUESTED",
                        "commit_id": sha_str,
                        "body": "must be ingested once filter widens",
                        "submitted_at": "2026-01-01T00:01:00Z"
                    }]))
                    .into_response();
                    resp.headers_mut()
                        .insert(header::ETAG, HeaderValue::from_static(r#""rev-45-v1""#));
                    resp
                }
            }),
        );

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    let poller = Arc::new(poller);

    // Poll 1: narrow filter skips reviewer-b and caches ETag "rev-45-v1".
    handle
        .track_pr(
            tracked(45)
                .with_reviewer_filter(ReviewerActorFilter::allowlist(["reviewer-a"]).unwrap()),
        )
        .await;
    let p1 = poller.poll_once().await;
    assert!(p1.errors.is_empty());
    assert!(
        !handle
            .cached_etag_snapshot(&pr_ref(45))
            .await
            .unwrap()
            .reviews_pages()
            .is_empty()
    );

    // Poll 2: in-flight poll sends old ETag and will receive 304; widen filter mid-flight!
    let poller_bg = Arc::clone(&poller);
    let inflight = tokio::spawn(async move { poller_bg.poll_pr(&pr_ref(45)).await });
    entered.notified().await;

    handle
        .track_pr(tracked(45).with_reviewer_filter(ReviewerActorFilter::AllNonAuthor))
        .await;
    release.notify_one();
    let _ = inflight.await.expect("join").expect("ok");

    // In-flight 304 MUST NOT restore the cleared reviews ETag.
    assert!(
        handle
            .cached_etag_snapshot(&pr_ref(45))
            .await
            .unwrap()
            .reviews_pages()
            .is_empty()
    );

    // Poll 3: fetches 200 OK without If-None-Match and ingests reviewer-b's CHANGES_REQUESTED!
    let p3 = poller.poll_once().await;
    assert!(p3.errors.is_empty());
    assert!(p3.events.iter().any(|ev| matches!(
        ev,
        PullRequestEvent::ReviewGateUpdated {
            decision: ReviewGateDecision::Locked { reasons, .. },
            ..
        } if reasons.contains(&ReviewGateBlockReason::ChangesRequested {
            reviewers: vec!["reviewer-b".to_string()]
        })
    )));
}

#[tokio::test]
async fn unsolicited_not_modified_on_initial_pr_fetch_returns_http_status_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");

    let app = Router::new().route(
        "/repos/acme/dispatch/pulls/46",
        get(|headers: HeaderMap| async move {
            assert!(
                headers.get(header::IF_NONE_MATCH).is_none(),
                "initial PR fetch must not send If-None-Match"
            );
            StatusCode::NOT_MODIFIED.into_response()
        }),
    );

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    handle.track_pr(tracked(46)).await;

    let outcome = poller.poll_once().await;
    assert!(
        outcome.events.is_empty(),
        "unsolicited 304 must not emit events or skip hydration"
    );
    assert!(
        outcome.errors.iter().any(|(pr, err)| {
            *pr == pr_ref(46) && matches!(err, GitHubPollerError::HttpStatus { status: 304, .. })
        }),
        "expected HttpStatus 304 error, got: {:?}",
        outcome.errors
    );
    assert!(
        store
            .get_gate(&OrgId::new("org_acme").unwrap(), &pr_ref(46))
            .await
            .unwrap()
            .is_none(),
        "store must not be hydrated on unsolicited 304"
    );
}

#[tokio::test]
async fn unsolicited_not_modified_on_newly_discovered_pagination_page_returns_http_status_error() {
    let head = sha('6');

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");
    let next_url = format!("{base_url}/repos/acme/dispatch/pulls/47/reviews?per_page=100&page=2");

    let head_pr = head.clone();
    let head_rev = head.clone();

    let app = Router::new()
        .route(
            "/repos/acme/dispatch/pulls/47",
            get(move || {
                let sha_str = head_pr.as_str().to_string();
                async move {
                    Json(json!({
                        "number": 47,
                        "state": "open",
                        "draft": false,
                        "merged": false,
                        "user": { "login": "author-agent" },
                        "head": { "ref": "feat/unsolicited-304-page2", "sha": sha_str },
                        "base": { "ref": "main", "sha": sha('9').as_str() }
                    }))
                }
            }),
        )
        .route(
            "/repos/acme/dispatch/commits/{sha}/check-runs",
            get(|| async { Json(json!({ "total_count": 0, "check_runs": [] })) }),
        )
        .route(
            "/repos/acme/dispatch/pulls/47/reviews",
            get(
                move |Query(params): Query<HashMap<String, String>>, headers: HeaderMap| {
                    let sha_str = head_rev.as_str().to_string();
                    let next_url = next_url.clone();
                    async move {
                        if params.get("page").map(String::as_str) == Some("2") {
                            assert!(
                                headers.get(header::IF_NONE_MATCH).is_none(),
                                "newly discovered page 2 must not send If-None-Match"
                            );
                            return StatusCode::NOT_MODIFIED.into_response();
                        }
                        let mut resp = Json(json!([{
                            "id": 4701,
                            "user": { "login": "reviewer-a" },
                            "state": "APPROVED",
                            "commit_id": sha_str,
                            "body": "page 1 approval",
                            "submitted_at": "2026-01-01T00:01:00Z"
                        }]))
                        .into_response();
                        resp.headers_mut()
                            .insert(header::ETAG, HeaderValue::from_static(r#""rev-47-p1""#));
                        resp.headers_mut().insert(
                            header::LINK,
                            HeaderValue::from_str(&format!(r#"<{next_url}>; rel="next""#)).unwrap(),
                        );
                        resp
                    }
                },
            ),
        );

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let store = Arc::new(InMemoryReviewGateStore::new());
    let (poller, handle, _rx) =
        GitHubPoller::new(mock_config(base_url), Arc::clone(&store)).expect("poller");
    handle.track_pr(tracked(47)).await;

    let outcome = poller.poll_once().await;
    assert!(
        outcome.errors.iter().any(|(pr, err)| {
            *pr == pr_ref(47) && matches!(err, GitHubPollerError::HttpStatus { status: 304, .. })
        }),
        "expected HttpStatus 304 error for unsolicited page 2 304, got: {:?}",
        outcome.errors
    );
    assert!(
        !outcome.events.iter().any(|ev| matches!(
            ev,
            PullRequestEvent::ReviewGateUpdated {
                decision: ReviewGateDecision::Unlocked { .. },
                ..
            }
        )),
        "must not unlock gate from page 1 alone when page 2 returns unsolicited 304"
    );
    assert!(
        handle
            .cached_etag_snapshot(&pr_ref(47))
            .await
            .unwrap()
            .reviews_pages()
            .is_empty(),
        "reviews ETag cache must not advance when pagination fails with unsolicited 304"
    );
}
