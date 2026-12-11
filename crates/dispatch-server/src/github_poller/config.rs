//! Configuration, redacted credentials, and reviewer actor filtering for the GitHub poller.

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::time::Duration;

use dispatch_core::ReviewPolicy;
use subtle::ConstantTimeEq as _;
use url::{Host, Url};
use zeroize::{Zeroize as _, Zeroizing};

use super::GitHubPollerError;

/// Default GitHub REST v3 API base URL.
pub const DEFAULT_GITHUB_API_BASE_URL: &str = "https://api.github.com";
/// Default User-Agent header sent on outbound GitHub REST API requests.
pub const DEFAULT_GITHUB_USER_AGENT: &str = concat!("dispatch-server/", env!("CARGO_PKG_VERSION"));
/// Default active polling cadence for open tracked pull requests.
pub const DEFAULT_ACTIVE_POLL_INTERVAL: Duration = Duration::from_secs(20);
/// Default maximum backoff interval when idle or conserving rate-limit quota.
pub const DEFAULT_IDLE_BACKOFF_MAX_INTERVAL: Duration = Duration::from_secs(120);
/// Default maximum response body size (4 MiB) enforced on every GitHub HTTP response.
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
/// Default maximum number of paginated pages fetched per GitHub list endpoint.
pub const DEFAULT_MAX_PAGES: usize = 10;
/// Default HTTP request timeout for outbound GitHub API calls.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
/// Default jitter ratio applied to scheduled poll intervals.
pub const DEFAULT_JITTER_RATIO: f64 = 0.15;
/// Default remaining rate-limit threshold below which cadence stretches toward idle backoff.
pub const DEFAULT_LOW_QUOTA_THRESHOLD: u64 = 50;

const MIN_MAX_RESPONSE_BYTES: usize = 1024;

/// Redacted, zeroizing bearer token wrapper for GitHub API authentication.
///
/// - Never renders secret bytes in [`fmt::Debug`].
/// - Intentionally omits [`fmt::Display`] and `Serialize` so tokens cannot leak into logs or JSON.
/// - Zeroizes backing heap memory on drop via [`zeroize::Zeroizing`].
/// - Compares equality in constant time.
#[derive(Clone)]
pub struct GitHubToken(Zeroizing<String>);

impl GitHubToken {
    /// Creates a new token, normalizing away an optional leading `Bearer ` or `token ` prefix.
    pub fn new(raw: impl Into<String>) -> Self {
        let input = Zeroizing::new(raw.into());
        let trimmed = input.trim();
        let bare = strip_auth_prefix(trimmed);
        Self(Zeroizing::new(bare))
    }

    /// Exposes the bare token string for constructing outbound `Authorization` headers.
    pub fn expose(&self) -> &str {
        self.0.as_str()
    }

    /// Returns `true` when the normalized token contains no non-whitespace characters.
    pub fn is_empty(&self) -> bool {
        self.0.trim().is_empty()
    }

    /// Builds the `Bearer <token>` header value.
    pub(crate) fn authorization_header_value(&self) -> Zeroizing<String> {
        Zeroizing::new(format!("Bearer {}", self.0.as_str()))
    }
}

impl PartialEq for GitHubToken {
    fn eq(&self, other: &Self) -> bool {
        let a = self.0.as_bytes();
        let b = other.0.as_bytes();
        a.len() == b.len() && bool::from(a.ct_eq(b))
    }
}

impl Eq for GitHubToken {}

impl fmt::Debug for GitHubToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

fn strip_auth_prefix(value: &str) -> String {
    for prefix in ["bearer", "token"] {
        if value.eq_ignore_ascii_case(prefix) {
            return String::new();
        }
        let prefix_len = prefix.len();
        let bytes = value.as_bytes();
        if bytes.len() > prefix_len
            && bytes[..prefix_len].eq_ignore_ascii_case(prefix.as_bytes())
            && bytes[prefix_len].is_ascii_whitespace()
        {
            return value[prefix_len..].trim().to_string();
        }
    }
    value.to_string()
}

/// Configurable reviewer actor filter determining which GitHub review authors are ingested.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ReviewerActorFilter {
    /// Ingest all non-author reviews per [`dispatch_core::ReviewGate`] rules.
    #[default]
    AllNonAuthor,
    /// Ingest only reviews submitted by logins in this normalized lowercase allowlist.
    Allowlist(BTreeSet<String>),
}

impl ReviewerActorFilter {
    /// Constructs a validated case-insensitive allowlist of GitHub reviewer logins.
    pub fn allowlist<I, S>(logins: I) -> Result<Self, GitHubPollerError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut normalized = BTreeSet::new();
        for raw in logins {
            let login = normalize_reviewer_login(raw.as_ref())?;
            normalized.insert(login);
        }
        if normalized.is_empty() {
            return Err(GitHubPollerError::InvalidConfig {
                field: "reviewer_filter",
                reason: "reviewer allowlist must contain at least one login".to_string(),
            });
        }
        Ok(Self::Allowlist(normalized))
    }

    /// Returns `true` when `login` (matched case-insensitively) is permitted by this filter.
    pub fn allows(&self, login: &str) -> bool {
        match self {
            Self::AllNonAuthor => true,
            Self::Allowlist(allowed) => allowed.contains(&login.trim().to_ascii_lowercase()),
        }
    }

    /// Validates all configured allowlist entries.
    pub fn validate(&self) -> Result<(), GitHubPollerError> {
        match self {
            Self::AllNonAuthor => Ok(()),
            Self::Allowlist(entries) => {
                if entries.is_empty() {
                    return Err(GitHubPollerError::InvalidConfig {
                        field: "reviewer_filter",
                        reason: "reviewer allowlist must contain at least one login".to_string(),
                    });
                }
                for entry in entries {
                    let normalized = normalize_reviewer_login(entry)?;
                    if &normalized != entry {
                        return Err(GitHubPollerError::InvalidConfig {
                            field: "reviewer_filter",
                            reason: "allowlist entries must be lowercase trimmed logins"
                                .to_string(),
                        });
                    }
                }
                Ok(())
            }
        }
    }
}

pub(crate) fn normalize_reviewer_login(raw: &str) -> Result<String, GitHubPollerError> {
    if raw.bytes().any(|b| b.is_ascii_control() || !b.is_ascii()) {
        return Err(GitHubPollerError::InvalidConfig {
            field: "reviewer_filter",
            reason: "reviewer login contains control or non-ASCII characters".to_string(),
        });
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(GitHubPollerError::InvalidConfig {
            field: "reviewer_filter",
            reason: "reviewer login must be non-empty printable ASCII without whitespace"
                .to_string(),
        });
    }
    Ok(trimmed.to_ascii_lowercase())
}

/// Configuration for the outbound-only adaptive conditional-GET GitHub poller.
#[derive(Clone, PartialEq)]
pub struct GitHubPollerConfig {
    /// GitHub REST API base URL (defaults to `https://api.github.com`).
    ///
    /// HTTPS is strictly enforced for all non-loopback hosts; `http://127.0.0.1`,
    /// `http://localhost`, and `http://[::1]` are permitted for local mock-HTTP testing.
    pub api_base_url: String,
    /// Optional GitHub bearer token (redacted in `Debug`, never logged or serialized).
    pub token: Option<GitHubToken>,
    /// Required `User-Agent` header value sent on every GitHub API request.
    pub user_agent: String,
    /// Active polling cadence when at least one open PR is tracked.
    pub active_poll_interval: Duration,
    /// Maximum backoff interval used when idle or conserving rate-limit quota.
    pub idle_backoff_max_interval: Duration,
    /// Jitter fraction in `[0.0, 0.5]` applied to scheduled polling intervals.
    pub jitter_ratio: f64,
    /// Strict maximum HTTP response body size in bytes to prevent oversized-payload DoS.
    pub max_response_bytes: usize,
    /// Maximum number of paginated pages fetched per GitHub list endpoint.
    pub max_pages: usize,
    /// Per-request HTTP timeout.
    pub request_timeout: Duration,
    /// Remaining primary rate-limit threshold below which cadence stretches adaptively.
    pub low_quota_threshold: u64,
    /// Optional reviewer actor allowlist; defaults to ingesting all non-author reviews.
    pub reviewer_filter: ReviewerActorFilter,
    /// Default [`ReviewPolicy`] applied when bootstrapping a new review gate.
    pub default_review_policy: ReviewPolicy,
}

impl Default for GitHubPollerConfig {
    fn default() -> Self {
        Self {
            api_base_url: DEFAULT_GITHUB_API_BASE_URL.to_string(),
            token: None,
            user_agent: DEFAULT_GITHUB_USER_AGENT.to_string(),
            active_poll_interval: DEFAULT_ACTIVE_POLL_INTERVAL,
            idle_backoff_max_interval: DEFAULT_IDLE_BACKOFF_MAX_INTERVAL,
            jitter_ratio: DEFAULT_JITTER_RATIO,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            max_pages: DEFAULT_MAX_PAGES,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            low_quota_threshold: DEFAULT_LOW_QUOTA_THRESHOLD,
            reviewer_filter: ReviewerActorFilter::AllNonAuthor,
            default_review_policy: ReviewPolicy::default(),
        }
    }
}

impl fmt::Debug for GitHubPollerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GitHubPollerConfig")
            .field("api_base_url", &self.api_base_url)
            .field("token", &self.token.as_ref().map(|_| "[REDACTED]"))
            .field("user_agent", &self.user_agent)
            .field("active_poll_interval", &self.active_poll_interval)
            .field("idle_backoff_max_interval", &self.idle_backoff_max_interval)
            .field("jitter_ratio", &self.jitter_ratio)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("max_pages", &self.max_pages)
            .field("request_timeout", &self.request_timeout)
            .field("low_quota_threshold", &self.low_quota_threshold)
            .field("reviewer_filter", &self.reviewer_filter)
            .field("default_review_policy", &self.default_review_policy)
            .finish()
    }
}

impl GitHubPollerConfig {
    /// Creates a validated default configuration with an optional bearer token.
    pub fn new(token: Option<GitHubToken>) -> Result<Self, GitHubPollerError> {
        let cfg = Self {
            token,
            ..Self::default()
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Loads configuration from process environment variables.
    pub fn from_env() -> Result<Self, GitHubPollerError> {
        let mut map = HashMap::new();
        for key in [
            "GITHUB_API_BASE_URL",
            "GITHUB_TOKEN",
            "GITHUB_USER_AGENT",
            "GITHUB_POLL_INTERVAL_SECS",
            "GITHUB_IDLE_BACKOFF_MAX_SECS",
            "GITHUB_REQUEST_TIMEOUT_SECS",
            "GITHUB_MAX_RESPONSE_BYTES",
            "GITHUB_MAX_PAGES",
            "GITHUB_LOW_QUOTA_THRESHOLD",
            "GITHUB_REVIEWER_LOGINS",
        ] {
            if let Ok(val) = std::env::var(key) {
                map.insert(key.to_string(), val);
            }
        }
        let result = Self::from_map(&map);
        if let Some(mut token) = map.remove("GITHUB_TOKEN") {
            token.zeroize();
        }
        result
    }

    /// Loads configuration from an explicit key-value map (deterministic for tests).
    pub fn from_map(env: &HashMap<String, String>) -> Result<Self, GitHubPollerError> {
        let mut cfg = Self::default();

        if let Some(base_url) = env
            .get("GITHUB_API_BASE_URL")
            .map(String::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            cfg.api_base_url = base_url.to_string();
        }

        if let Some(raw_token) = env.get("GITHUB_TOKEN") {
            if raw_token.bytes().any(|b| b.is_ascii_control()) {
                return Err(GitHubPollerError::InvalidConfig {
                    field: "token",
                    reason: "token must not contain control characters".to_string(),
                });
            }
            if !raw_token.trim().is_empty() {
                cfg.token = Some(GitHubToken::new(raw_token));
            }
        }

        if let Some(user_agent) = env.get("GITHUB_USER_AGENT")
            && !user_agent.trim().is_empty()
        {
            cfg.user_agent = user_agent.clone();
        }

        if let Some(raw) = non_empty_env(env, "GITHUB_POLL_INTERVAL_SECS") {
            let secs = parse_u64_env("active_poll_interval", raw)?;
            cfg.active_poll_interval = Duration::from_secs(secs);
        }

        if let Some(raw) = non_empty_env(env, "GITHUB_IDLE_BACKOFF_MAX_SECS") {
            let secs = parse_u64_env("idle_backoff_max_interval", raw)?;
            cfg.idle_backoff_max_interval = Duration::from_secs(secs);
        }

        if let Some(raw) = non_empty_env(env, "GITHUB_REQUEST_TIMEOUT_SECS") {
            let secs = parse_u64_env("request_timeout", raw)?;
            cfg.request_timeout = Duration::from_secs(secs);
        }

        if let Some(raw) = non_empty_env(env, "GITHUB_MAX_RESPONSE_BYTES") {
            cfg.max_response_bytes =
                raw.parse::<usize>()
                    .map_err(|_| GitHubPollerError::InvalidConfig {
                        field: "max_response_bytes",
                        reason: "must be a valid positive integer".to_string(),
                    })?;
        }

        if let Some(raw) = non_empty_env(env, "GITHUB_MAX_PAGES") {
            cfg.max_pages = raw
                .parse::<usize>()
                .map_err(|_| GitHubPollerError::InvalidConfig {
                    field: "max_pages",
                    reason: "must be a valid positive integer".to_string(),
                })?;
        }

        if let Some(raw) = non_empty_env(env, "GITHUB_LOW_QUOTA_THRESHOLD") {
            cfg.low_quota_threshold = parse_u64_env("low_quota_threshold", raw)?;
        }

        if let Some(raw) = non_empty_env(env, "GITHUB_REVIEWER_LOGINS") {
            let logins: Vec<&str> = raw
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect();
            cfg.reviewer_filter = ReviewerActorFilter::allowlist(logins)?;
        }

        cfg.validate()?;
        Ok(cfg)
    }

    /// Validates all security and scheduling invariants and returns the canonicalized base URL.
    pub fn validate(&self) -> Result<Url, GitHubPollerError> {
        let base_url = validate_api_base_url(&self.api_base_url)?;

        if let Some(token) = &self.token {
            let raw = token.expose();
            if raw.trim().is_empty() {
                return Err(GitHubPollerError::InvalidConfig {
                    field: "token",
                    reason: "configured token must not be empty".to_string(),
                });
            }
            if raw.bytes().any(|b| b.is_ascii_control())
                || http::header::HeaderValue::from_str(&token.authorization_header_value()).is_err()
            {
                return Err(GitHubPollerError::InvalidConfig {
                    field: "token",
                    reason: "token contains invalid HTTP header or control characters".to_string(),
                });
            }
        }

        if self.user_agent.trim().is_empty()
            || self.user_agent.bytes().any(|b| b.is_ascii_control())
            || http::header::HeaderValue::from_str(&self.user_agent).is_err()
        {
            return Err(GitHubPollerError::InvalidConfig {
                field: "user_agent",
                reason: "user_agent must be a non-empty valid HTTP header without control chars"
                    .to_string(),
            });
        }

        if self.active_poll_interval.is_zero() {
            return Err(GitHubPollerError::InvalidConfig {
                field: "active_poll_interval",
                reason: "duration must be strictly greater than zero".to_string(),
            });
        }

        if self.idle_backoff_max_interval.is_zero() {
            return Err(GitHubPollerError::InvalidConfig {
                field: "idle_backoff_max_interval",
                reason: "duration must be strictly greater than zero".to_string(),
            });
        }

        if self.idle_backoff_max_interval < self.active_poll_interval {
            return Err(GitHubPollerError::InvalidConfig {
                field: "idle_backoff_max_interval",
                reason: "must be greater than or equal to active_poll_interval".to_string(),
            });
        }

        if !self.jitter_ratio.is_finite() || !(0.0..=0.5).contains(&self.jitter_ratio) {
            return Err(GitHubPollerError::InvalidConfig {
                field: "jitter_ratio",
                reason: "must be finite and within [0.0, 0.5]".to_string(),
            });
        }

        if self.request_timeout.is_zero() {
            return Err(GitHubPollerError::InvalidConfig {
                field: "request_timeout",
                reason: "duration must be strictly greater than zero".to_string(),
            });
        }

        if self.max_response_bytes < MIN_MAX_RESPONSE_BYTES {
            return Err(GitHubPollerError::InvalidConfig {
                field: "max_response_bytes",
                reason: format!("must be at least {MIN_MAX_RESPONSE_BYTES} bytes"),
            });
        }

        if self.max_pages == 0 {
            return Err(GitHubPollerError::InvalidConfig {
                field: "max_pages",
                reason: "must be at least 1".to_string(),
            });
        }

        self.reviewer_filter.validate()?;

        Ok(base_url)
    }

    /// Returns the raw token secret slice for error redaction when authentication is configured.
    pub(crate) fn raw_secret(&self) -> Option<&str> {
        self.token.as_ref().map(GitHubToken::expose)
    }
}

fn non_empty_env<'a>(env: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    env.get(key)
        .map(String::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
}

fn parse_u64_env(field: &'static str, raw: &str) -> Result<u64, GitHubPollerError> {
    raw.parse::<u64>()
        .map_err(|_| GitHubPollerError::InvalidConfig {
            field,
            reason: "must be a valid unsigned integer".to_string(),
        })
}

pub(crate) fn validate_api_base_url(raw: &str) -> Result<Url, GitHubPollerError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.contains('\\')
        || !trimmed.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err(GitHubPollerError::InvalidConfig {
            field: "api_base_url",
            reason: "URL must contain only printable ASCII characters without control chars"
                .to_string(),
        });
    }

    let parsed = Url::parse(trimmed).map_err(|_| GitHubPollerError::InvalidConfig {
        field: "api_base_url",
        reason: "malformed URL".to_string(),
    })?;

    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || parsed.port() == Some(0)
    {
        return Err(GitHubPollerError::InvalidConfig {
            field: "api_base_url",
            reason: "URL must not contain credentials, query, fragment, or port 0".to_string(),
        });
    }

    let Some(host) = parsed.host() else {
        return Err(GitHubPollerError::InvalidConfig {
            field: "api_base_url",
            reason: "URL must include a host".to_string(),
        });
    };

    match parsed.scheme() {
        "https" => Ok(parsed),
        "http" if is_loopback_host(&host) => Ok(parsed),
        "http" => Err(GitHubPollerError::InvalidConfig {
            field: "api_base_url",
            reason: "plaintext http is only permitted for loopback hosts (localhost, 127.0.0.1, ::1); use https for remote endpoints".to_string(),
        }),
        _ => Err(GitHubPollerError::InvalidConfig {
            field: "api_base_url",
            reason: "scheme must be https (or http for loopback hosts)".to_string(),
        }),
    }
}

fn is_loopback_host(host: &Host<&str>) -> bool {
    match host {
        Host::Domain(domain) => domain.eq_ignore_ascii_case("localhost"),
        Host::Ipv4(ip) => ip.is_loopback(),
        Host::Ipv6(ip) => ip.is_loopback(),
    }
}

/// Replaces any occurrence of `secret` in `text` with `[REDACTED]`.
pub(crate) fn redact_secret(text: &str, secret: Option<&str>) -> String {
    let Some(secret) = secret.filter(|s| !s.is_empty()) else {
        return text.to_string();
    };
    text.replace(secret, "[REDACTED]")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid_and_redacts_token_in_debug() {
        let cfg = GitHubPollerConfig::new(Some(GitHubToken::new("ghp_super_secret_token_123")))
            .expect("valid default config");
        let debug = format!("{cfg:?}");
        assert!(debug.contains("[REDACTED]"));
        assert!(!debug.contains("ghp_super_secret_token_123"));
        assert_eq!(cfg.api_base_url, DEFAULT_GITHUB_API_BASE_URL);
        assert_eq!(cfg.active_poll_interval, Duration::from_secs(20));
    }

    #[test]
    fn token_strips_optional_bearer_prefix() {
        let bearer = GitHubToken::new("Bearer ghp_example_value");
        assert_eq!(bearer.expose(), "ghp_example_value");
        let token = GitHubToken::new("token ghp_example_value");
        assert_eq!(token.expose(), "ghp_example_value");
        assert_eq!(bearer, token);
    }

    #[test]
    fn rejects_non_https_non_loopback_and_accepts_loopback_http() {
        let mut cfg = GitHubPollerConfig {
            api_base_url: "http://api.github.com".to_string(),
            ..GitHubPollerConfig::default()
        };
        assert!(cfg.validate().is_err());

        cfg.api_base_url = "http://10.0.0.5:8080".to_string();
        assert!(cfg.validate().is_err());

        cfg.api_base_url = "http://127.0.0.1:18080".to_string();
        assert!(cfg.validate().is_ok());

        cfg.api_base_url = "http://localhost:18080".to_string();
        assert!(cfg.validate().is_ok());

        cfg.api_base_url = "http://[::1]:18080".to_string();
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn rejects_zero_intervals_and_control_characters() {
        let cfg = GitHubPollerConfig {
            active_poll_interval: Duration::ZERO,
            ..GitHubPollerConfig::default()
        };
        assert!(cfg.validate().is_err());

        let cfg = GitHubPollerConfig {
            idle_backoff_max_interval: Duration::from_secs(5),
            ..GitHubPollerConfig::default()
        };
        assert!(cfg.validate().is_err());

        let cfg = GitHubPollerConfig {
            request_timeout: Duration::ZERO,
            ..GitHubPollerConfig::default()
        };
        assert!(cfg.validate().is_err());

        let cfg = GitHubPollerConfig {
            user_agent: "dispatch\r\nX-Injected: bad".to_string(),
            ..GitHubPollerConfig::default()
        };
        assert!(cfg.validate().is_err());

        let cfg = GitHubPollerConfig {
            token: Some(GitHubToken::new("ghp_bad\ntoken")),
            ..GitHubPollerConfig::default()
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn reviewer_filter_normalizes_and_validates_allowlist() {
        let filter = ReviewerActorFilter::allowlist(["Reviewer-A", "review-bot[bot]"])
            .expect("valid allowlist");
        assert!(filter.allows("reviewer-a"));
        assert!(filter.allows("REVIEWER-A"));
        assert!(filter.allows("review-bot[bot]"));
        assert!(!filter.allows("other-user"));

        assert!(ReviewerActorFilter::allowlist(["bad\nlogin"]).is_err());
        assert!(ReviewerActorFilter::allowlist(Vec::<String>::new()).is_err());
    }

    #[test]
    fn from_map_parses_env_values_and_validates() {
        let mut env = HashMap::new();
        env.insert(
            "GITHUB_API_BASE_URL".to_string(),
            "https://api.github.com".to_string(),
        );
        env.insert(
            "GITHUB_TOKEN".to_string(),
            "Bearer ghp_env_secret".to_string(),
        );
        env.insert(
            "GITHUB_USER_AGENT".to_string(),
            "dispatch-test/1.0".to_string(),
        );
        env.insert("GITHUB_POLL_INTERVAL_SECS".to_string(), "15".to_string());
        env.insert("GITHUB_IDLE_BACKOFF_MAX_SECS".to_string(), "90".to_string());
        env.insert("GITHUB_REQUEST_TIMEOUT_SECS".to_string(), "10".to_string());
        env.insert("GITHUB_MAX_RESPONSE_BYTES".to_string(), "65536".to_string());
        env.insert("GITHUB_MAX_PAGES".to_string(), "5".to_string());
        env.insert("GITHUB_LOW_QUOTA_THRESHOLD".to_string(), "25".to_string());
        env.insert(
            "GITHUB_REVIEWER_LOGINS".to_string(),
            "Reviewer-A, review-bot[bot]".to_string(),
        );

        let cfg = GitHubPollerConfig::from_map(&env).expect("valid map config");
        assert_eq!(
            cfg.token.as_ref().map(GitHubToken::expose),
            Some("ghp_env_secret")
        );
        assert_eq!(cfg.user_agent, "dispatch-test/1.0");
        assert_eq!(cfg.active_poll_interval, Duration::from_secs(15));
        assert_eq!(cfg.idle_backoff_max_interval, Duration::from_secs(90));
        assert_eq!(cfg.request_timeout, Duration::from_secs(10));
        assert_eq!(cfg.max_response_bytes, 65536);
        assert_eq!(cfg.max_pages, 5);
        assert_eq!(cfg.low_quota_threshold, 25);
        assert!(cfg.reviewer_filter.allows("reviewer-a"));
        assert!(cfg.reviewer_filter.allows("review-bot[bot]"));
        assert!(!cfg.reviewer_filter.allows("unlisted"));
    }
}
