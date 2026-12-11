//! Outbound-only conditional-GET (`If-None-Match` / `ETag`) GitHub REST v3 client.

use chrono::Utc;
use dispatch_core::{GitCommitSha, PullRequestRef};
use reqwest::header::{
    ACCEPT, AUTHORIZATION, ETAG, HeaderMap, HeaderName, HeaderValue, IF_NONE_MATCH, USER_AGENT,
};
use serde::de::DeserializeOwned;
use url::Url;

use super::GitHubPollerError;
use super::config::{GitHubPollerConfig, redact_secret};
use super::http_utils::{
    LinkHeaderNext, compute_rate_limit_backoff, is_rate_limited_response,
    parse_link_next_url_from_headers, parse_rate_limit_headers, read_bounded_body_strict,
    read_bounded_body_truncating, requires_proactive_backoff, truncate_snippet,
};
use super::types::{
    GitHubCheckRun, GitHubCheckRunsPage, GitHubPullRequest, GitHubReview, RateLimitInfo,
};

/// GitHub REST API version header pinned for deterministic payload schemas.
pub const GITHUB_API_VERSION: &str = "2022-11-28";
/// GitHub REST API media type header.
pub const GITHUB_ACCEPT_HEADER: &str = "application/vnd.github+json";

const GITHUB_API_VERSION_HEADER: &str = "x-github-api-version";
const MAX_ERROR_BODY_BYTES: usize = 32 * 1024;
const PER_PAGE: usize = 100;

/// Outcome of a conditional-GET request (`If-None-Match`) for a single resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConditionalFetch<T> {
    /// Server returned `304 Not Modified`; cached data and ETags remain valid untouched.
    NotModified { rate_limit: RateLimitInfo },
    /// Server returned `200 OK` with updated payload and an uncommitted ETag token.
    Modified {
        data: T,
        etag: Option<String>,
        rate_limit: RateLimitInfo,
    },
}

impl<T> ConditionalFetch<T> {
    /// Returns the rate-limit headers observed on this response.
    pub const fn rate_limit(&self) -> &RateLimitInfo {
        match self {
            Self::NotModified { rate_limit } | Self::Modified { rate_limit, .. } => rate_limit,
        }
    }
}

/// Cached conditional-GET page state for a paginated GitHub list endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedPage<T> {
    pub(crate) url: String,
    pub(crate) etag: Option<String>,
    pub(crate) next_url: Option<String>,
    pub(crate) items: Vec<T>,
}

/// Outcome of a paginated conditional-GET request returning uncommitted page caches so callers
/// only advance ETags after reconciliation and persistence succeed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PaginatedConditionalFetch<T> {
    /// All pages returned `304 Not Modified` with no newly discovered pages.
    NotModified {
        pages: Vec<CachedPage<T>>,
        rate_limit: RateLimitInfo,
    },
    /// At least one page returned `200 OK` (or a new page was discovered via `Link`); returns
    /// combined items alongside uncommitted page cache entries.
    Modified {
        items: Vec<T>,
        pages: Vec<CachedPage<T>>,
        rate_limit: RateLimitInfo,
    },
}

impl<T> PaginatedConditionalFetch<T> {
    /// Returns the rate-limit headers observed on the final response of this fetch.
    pub const fn rate_limit(&self) -> &RateLimitInfo {
        match self {
            Self::NotModified { rate_limit, .. } | Self::Modified { rate_limit, .. } => rate_limit,
        }
    }
}

/// Per-PR conditional-GET ETag cache owned by [`super::PullRequestTrackerState`] so ETags only
/// advance after each stage reconciles and persists cleanly.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PullRequestEtagCache {
    pr_etag: Option<String>,
    check_runs_head_sha: Option<GitCommitSha>,
    check_runs_pages: Vec<CachedPage<GitHubCheckRun>>,
    reviews_pages: Vec<CachedPage<GitHubReview>>,
}

impl PullRequestEtagCache {
    /// Returns the cached ETag for the PR metadata endpoint, if any.
    pub fn pr_etag(&self) -> Option<&str> {
        self.pr_etag.as_deref()
    }

    /// Commits a newly observed PR metadata ETag after metadata reconciliation succeeds.
    ///
    /// Passing `None` clears any previously cached ETag so a `200 OK` response without an
    /// `ETag` header does not retain a stale validator.
    pub fn set_pr_etag(&mut self, etag: Option<String>) {
        self.pr_etag = etag;
    }

    /// Returns the head SHA for which check-run ETags are currently cached.
    pub const fn check_runs_head_sha(&self) -> Option<&GitCommitSha> {
        self.check_runs_head_sha.as_ref()
    }

    /// Returns cached check-run pages when they match `head_sha`, or an empty slice otherwise.
    pub fn check_runs_pages_for(&self, head_sha: &GitCommitSha) -> &[CachedPage<GitHubCheckRun>] {
        if self.check_runs_head_sha.as_ref() == Some(head_sha) {
            &self.check_runs_pages
        } else {
            &[]
        }
    }

    /// Commits check-run page ETags for `head_sha` after check-run reconciliation succeeds.
    pub fn set_check_runs_pages(
        &mut self,
        head_sha: &GitCommitSha,
        pages: Vec<CachedPage<GitHubCheckRun>>,
    ) {
        self.check_runs_head_sha = Some(head_sha.clone());
        self.check_runs_pages = pages;
    }

    /// Returns cached review pages for conditional-GET requests.
    pub fn reviews_pages(&self) -> &[CachedPage<GitHubReview>] {
        &self.reviews_pages
    }

    /// Commits review page ETags after review reconciliation and store writes succeed.
    pub fn set_reviews_pages(&mut self, pages: Vec<CachedPage<GitHubReview>>) {
        self.reviews_pages = pages;
    }

    /// Clears cached check-run ETags/pages whenever the PR head SHA changes so the new head's
    /// check-runs endpoint is fetched cleanly without sending a stale `If-None-Match` header.
    pub fn rotate_check_runs_head(&mut self, new_head_sha: &GitCommitSha) {
        if self.check_runs_head_sha.as_ref() != Some(new_head_sha) {
            self.check_runs_head_sha = Some(new_head_sha.clone());
            self.check_runs_pages.clear();
        }
    }
}

/// Pure-Rust `reqwest` conditional-GET client for GitHub REST v3 pull request, check-run,
/// and review endpoints.
///
/// The client itself holds no mutable ETag cache: callers pass cached ETags/pages in and commit
/// the returned cache entries only after downstream reconciliation and store persistence succeed.
#[derive(Clone)]
pub struct GitHubConditionalClient {
    http: reqwest::Client,
    config: GitHubPollerConfig,
    base_url: Url,
}

impl std::fmt::Debug for GitHubConditionalClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitHubConditionalClient")
            .field("config", &self.config)
            .field("base_url", &self.base_url.as_str())
            .finish()
    }
}

impl GitHubConditionalClient {
    /// Builds a validated conditional-GET GitHub REST client using pure-Rust `rustls` TLS.
    pub fn new(config: GitHubPollerConfig) -> Result<Self, GitHubPollerError> {
        let base_url = config.validate()?;

        // Disable automatic redirects so bearer credentials are never forwarded across origins.
        let http = reqwest::Client::builder()
            .timeout(config.request_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|err| {
                GitHubPollerError::Http(redact_secret(&err.to_string(), config.raw_secret()))
            })?;

        Ok(Self {
            http,
            config,
            base_url,
        })
    }

    /// Returns a reference to the client's validated configuration.
    pub const fn config(&self) -> &GitHubPollerConfig {
        &self.config
    }

    /// Conditionally fetches PR metadata (`GET /repos/{owner}/{repo}/pulls/{number}`).
    pub async fn fetch_pull_request(
        &self,
        pr: &PullRequestRef,
        if_none_match: Option<&str>,
    ) -> Result<ConditionalFetch<GitHubPullRequest>, GitHubPollerError> {
        let url = self.endpoint_url(&format!(
            "repos/{}/{}/pulls/{}",
            pr.repository().owner(),
            pr.repository().repo(),
            pr.number()
        ))?;

        let page = self
            .get_json_conditional::<GitHubPullRequest>(url.as_str(), if_none_match)
            .await?;

        match page {
            SinglePageResponse::NotModified { rate_limit, .. } => {
                Ok(ConditionalFetch::NotModified { rate_limit })
            }
            SinglePageResponse::Modified {
                data,
                etag,
                rate_limit,
                ..
            } => Ok(ConditionalFetch::Modified {
                data,
                etag,
                rate_limit,
            }),
        }
    }

    /// Conditionally fetches CI check runs for `head_sha`
    /// (`GET /repos/{owner}/{repo}/commits/{head_sha}/check-runs?per_page=100`) with bounded
    /// same-origin `Link: rel="next"` pagination.
    pub async fn fetch_check_runs(
        &self,
        pr: &PullRequestRef,
        head_sha: &GitCommitSha,
        cached_pages: &[CachedPage<GitHubCheckRun>],
    ) -> Result<PaginatedConditionalFetch<GitHubCheckRun>, GitHubPollerError> {
        let initial_url = self.endpoint_url(&format!(
            "repos/{}/{}/commits/{}/check-runs?per_page={PER_PAGE}",
            pr.repository().owner(),
            pr.repository().repo(),
            head_sha.as_str()
        ))?;

        self.fetch_paginated_conditional(
            "check_runs",
            initial_url.as_str(),
            cached_pages,
            |page: GitHubCheckRunsPage| page.check_runs,
        )
        .await
    }

    /// Conditionally fetches pull request reviews
    /// (`GET /repos/{owner}/{repo}/pulls/{number}/reviews?per_page=100`) with bounded
    /// same-origin `Link: rel="next"` pagination.
    pub async fn fetch_reviews(
        &self,
        pr: &PullRequestRef,
        cached_pages: &[CachedPage<GitHubReview>],
    ) -> Result<PaginatedConditionalFetch<GitHubReview>, GitHubPollerError> {
        let initial_url = self.endpoint_url(&format!(
            "repos/{}/{}/pulls/{}/reviews?per_page={PER_PAGE}",
            pr.repository().owner(),
            pr.repository().repo(),
            pr.number()
        ))?;

        self.fetch_paginated_conditional(
            "reviews",
            initial_url.as_str(),
            cached_pages,
            |page: Vec<GitHubReview>| page,
        )
        .await
    }

    async fn fetch_paginated_conditional<PageDto, Item, F>(
        &self,
        endpoint_label: &'static str,
        initial_url: &str,
        previous_pages: &[CachedPage<Item>],
        extract_items: F,
    ) -> Result<PaginatedConditionalFetch<Item>, GitHubPollerError>
    where
        PageDto: DeserializeOwned,
        Item: Clone,
        F: Fn(PageDto) -> Vec<Item>,
    {
        let mut next_url = Some(initial_url.to_string());
        let mut page_index = 0usize;
        let mut new_pages: Vec<CachedPage<Item>> = Vec::new();
        let mut any_modified = false;
        let mut last_rate_limit = RateLimitInfo::default();

        while let Some(url) = next_url.take() {
            if page_index >= self.config.max_pages {
                return Err(GitHubPollerError::PaginationLimitExceeded {
                    endpoint: endpoint_label,
                    max_pages: self.config.max_pages,
                });
            }

            // Only reuse a cached page ETag/items when the exact page URL matches.
            let prior_page = previous_pages
                .get(page_index)
                .filter(|prev| prev.url == url);
            let if_none_match = prior_page.and_then(|p| p.etag.as_deref());

            match self
                .get_json_conditional::<PageDto>(&url, if_none_match)
                .await?
            {
                SinglePageResponse::NotModified {
                    next_link,
                    rate_limit,
                } => {
                    last_rate_limit = rate_limit;
                    let follow = match next_link {
                        LinkHeaderNext::NextUrl(raw_next) => {
                            Some(self.validate_same_origin_link(&url, &raw_next)?)
                        }
                        LinkHeaderNext::NoNextRel => None,
                        LinkHeaderNext::HeaderAbsent => {
                            prior_page.and_then(|prev| prev.next_url.clone())
                        }
                    };

                    if let Some(prev) = prior_page {
                        let mut updated_prev = prev.clone();
                        updated_prev.next_url = follow.clone();
                        new_pages.push(updated_prev);
                    }
                    next_url = follow;
                }
                SinglePageResponse::Modified {
                    data,
                    etag,
                    next_link,
                    rate_limit,
                } => {
                    any_modified = true;
                    last_rate_limit = rate_limit;
                    let validated_next = match next_link {
                        LinkHeaderNext::NextUrl(raw_next) => {
                            Some(self.validate_same_origin_link(&url, &raw_next)?)
                        }
                        LinkHeaderNext::NoNextRel | LinkHeaderNext::HeaderAbsent => None,
                    };
                    let items = extract_items(data);
                    new_pages.push(CachedPage {
                        url,
                        etag,
                        next_url: validated_next.clone(),
                        items,
                    });
                    next_url = validated_next;
                }
            }

            // Stop immediately before requesting another page if this page exhausted quota or
            // returned a positive Retry-After directive.
            if next_url.is_some() && requires_proactive_backoff(&last_rate_limit) {
                let backoff = compute_rate_limit_backoff(
                    None,
                    &last_rate_limit,
                    Utc::now(),
                    self.config.active_poll_interval,
                    self.config.idle_backoff_max_interval,
                    format!("GitHub API rate limit reached mid-pagination for `{endpoint_label}`"),
                );
                return Err(GitHubPollerError::RateLimited(backoff));
            }

            page_index += 1;
        }

        if !any_modified && new_pages.len() == previous_pages.len() {
            return Ok(PaginatedConditionalFetch::NotModified {
                pages: new_pages,
                rate_limit: last_rate_limit,
            });
        }

        let items = new_pages
            .iter()
            .flat_map(|page| page.items.iter().cloned())
            .collect();

        Ok(PaginatedConditionalFetch::Modified {
            items,
            pages: new_pages,
            rate_limit: last_rate_limit,
        })
    }

    async fn get_json_conditional<T: DeserializeOwned>(
        &self,
        url: &str,
        if_none_match: Option<&str>,
    ) -> Result<SinglePageResponse<T>, GitHubPollerError> {
        let headers = self.build_request_headers(if_none_match)?;
        let sent_if_none_match = if_none_match.is_some() && headers.contains_key(IF_NONE_MATCH);

        let mut response = self
            .http
            .get(url)
            .headers(headers)
            .send()
            .await
            .map_err(|err| {
                GitHubPollerError::Http(redact_secret(&err.to_string(), self.config.raw_secret()))
            })?;

        let status = response.status();
        let now = Utc::now();
        let rate_limit = parse_rate_limit_headers(response.headers(), now);
        let next_link = parse_link_next_url_from_headers(response.headers());

        if status == reqwest::StatusCode::NOT_MODIFIED && sent_if_none_match {
            return Ok(SinglePageResponse::NotModified {
                next_link,
                rate_limit,
            });
        }

        if !status.is_success() {
            let error_bytes = read_bounded_body_truncating(
                &mut response,
                MAX_ERROR_BODY_BYTES,
                self.config.raw_secret(),
            )
            .await?;
            let body_text = String::from_utf8_lossy(&error_bytes);
            let sanitized_snippet =
                truncate_snippet(&redact_secret(&body_text, self.config.raw_secret()), 300);

            if is_rate_limited_response(status.as_u16(), &rate_limit, &body_text) {
                let backoff = compute_rate_limit_backoff(
                    Some(status.as_u16()),
                    &rate_limit,
                    now,
                    self.config.active_poll_interval,
                    self.config.idle_backoff_max_interval,
                    sanitized_snippet,
                );
                return Err(GitHubPollerError::RateLimited(backoff));
            }

            return Err(GitHubPollerError::HttpStatus {
                status: status.as_u16(),
                body_snippet: sanitized_snippet,
            });
        }

        let etag = response
            .headers()
            .get(ETAG)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string);

        let body_bytes = read_bounded_body_strict(
            &mut response,
            self.config.max_response_bytes,
            self.config.raw_secret(),
        )
        .await?;

        let parsed: T = serde_json::from_slice(&body_bytes).map_err(|err| {
            GitHubPollerError::Decode(redact_secret(&err.to_string(), self.config.raw_secret()))
        })?;

        Ok(SinglePageResponse::Modified {
            data: parsed,
            etag,
            next_link,
            rate_limit,
        })
    }

    fn build_request_headers(
        &self,
        if_none_match: Option<&str>,
    ) -> Result<HeaderMap, GitHubPollerError> {
        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT, HeaderValue::from_static(GITHUB_ACCEPT_HEADER));
        headers.insert(
            HeaderName::from_static(GITHUB_API_VERSION_HEADER),
            HeaderValue::from_static(GITHUB_API_VERSION),
        );

        let ua = HeaderValue::from_str(&self.config.user_agent).map_err(|_| {
            GitHubPollerError::InvalidConfig {
                field: "user_agent",
                reason: "invalid User-Agent header value".to_string(),
            }
        })?;
        headers.insert(USER_AGENT, ua);

        if let Some(token) = &self.config.token {
            let auth_val = token.authorization_header_value();
            let header_val =
                HeaderValue::from_str(&auth_val).map_err(|_| GitHubPollerError::InvalidConfig {
                    field: "token",
                    reason: "invalid Authorization header value".to_string(),
                })?;
            headers.insert(AUTHORIZATION, header_val);
        }

        if let Some(etag) = if_none_match
            && let Ok(val) = HeaderValue::from_str(etag)
        {
            headers.insert(IF_NONE_MATCH, val);
        }

        Ok(headers)
    }

    fn endpoint_url(&self, relative: &str) -> Result<Url, GitHubPollerError> {
        let base = self.base_url.as_str().trim_end_matches('/');
        let joined = format!("{base}/{}", relative.trim_start_matches('/'));
        Url::parse(&joined).map_err(|_| GitHubPollerError::InvalidConfig {
            field: "api_base_url",
            reason: "failed to construct GitHub API endpoint URL".to_string(),
        })
    }

    fn validate_same_origin_link(
        &self,
        current_page_url: &str,
        raw_link: &str,
    ) -> Result<String, GitHubPollerError> {
        let current =
            Url::parse(current_page_url).map_err(|_| GitHubPollerError::InvalidPaginationLink {
                reason: "malformed current page URL".to_string(),
            })?;
        let parsed =
            current
                .join(raw_link)
                .map_err(|_| GitHubPollerError::InvalidPaginationLink {
                    reason: "malformed pagination Link URL".to_string(),
                })?;

        if parsed.scheme() != self.base_url.scheme()
            || parsed.host_str() != self.base_url.host_str()
            || parsed.port_or_known_default() != self.base_url.port_or_known_default()
        {
            return Err(GitHubPollerError::InvalidPaginationLink {
                reason: "pagination Link header points to a different origin".to_string(),
            });
        }

        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(GitHubPollerError::InvalidPaginationLink {
                reason: "pagination Link URL must not contain credentials".to_string(),
            });
        }

        Ok(parsed.to_string())
    }
}

enum SinglePageResponse<T> {
    NotModified {
        next_link: LinkHeaderNext,
        rate_limit: RateLimitInfo,
    },
    Modified {
        data: T,
        etag: Option<String>,
        next_link: LinkHeaderNext,
        rate_limit: RateLimitInfo,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_relative_and_rejects_cross_origin_pagination_link() {
        let cfg = GitHubPollerConfig {
            api_base_url: "http://127.0.0.1:9999".to_string(),
            ..GitHubPollerConfig::default()
        };
        let client = GitHubConditionalClient::new(cfg).expect("client");
        let current = "http://127.0.0.1:9999/repos/a/b/pulls/1/reviews?per_page=100";

        assert_eq!(
            client
                .validate_same_origin_link(current, "?per_page=100&page=2")
                .expect("query-relative link"),
            "http://127.0.0.1:9999/repos/a/b/pulls/1/reviews?per_page=100&page=2"
        );
        assert_eq!(
            client
                .validate_same_origin_link(current, "reviews?per_page=100&page=3")
                .expect("path-relative link"),
            "http://127.0.0.1:9999/repos/a/b/pulls/1/reviews?per_page=100&page=3"
        );
        assert_eq!(
            client
                .validate_same_origin_link(
                    current,
                    "http://127.0.0.1:9999/repos/a/b/reviews?page=2"
                )
                .expect("absolute same-origin link"),
            "http://127.0.0.1:9999/repos/a/b/reviews?page=2"
        );
        assert!(
            client
                .validate_same_origin_link(current, "https://evil.example/repos/a/b/reviews?page=2")
                .is_err()
        );
        assert!(
            client
                .validate_same_origin_link(current, "//evil.example/repos/a/b/reviews?page=2")
                .is_err()
        );
        assert!(
            client
                .validate_same_origin_link(
                    current,
                    "http://127.0.0.1:8888/repos/a/b/reviews?page=2"
                )
                .is_err()
        );
    }

    #[test]
    fn set_pr_etag_none_clears_previously_cached_etag() {
        let mut cache = PullRequestEtagCache::default();
        cache.set_pr_etag(Some(r#""pr-v1""#.to_string()));
        assert_eq!(cache.pr_etag(), Some(r#""pr-v1""#));

        cache.set_pr_etag(None);
        assert_eq!(cache.pr_etag(), None);
    }
}
