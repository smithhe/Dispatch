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

    // Merged PR is untracked and its ETag cache is cleared; next poll makes zero HTTP requests.
    assert!(handle.tracked_prs().await.is_empty());
    assert!(
        poller
            .client()
            .cached_etag_snapshot(&pr_ref(19))
            .await
            .is_none()
    );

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
