//! Self-contained configuration, endpoint URL validation, bounded HTTP response reading,
//! and secret redaction helpers for `linear_identities`.

use std::collections::HashMap;
use std::time::Duration;

use url::{Host, Url};

use crate::linear_subscriptions::redact_secret_occurrences;

use super::LinearIdentityError;

/// Default Linear GraphQL HTTP API endpoint.
pub const DEFAULT_LINEAR_GRAPHQL_URL: &str = "https://api.linear.app/graphql";
/// Default Linear OAuth 2.0 authorization endpoint.
pub const DEFAULT_LINEAR_OAUTH_AUTHORIZE_URL: &str = "https://linear.app/oauth/authorize";
/// Default Linear OAuth 2.0 token exchange and refresh endpoint.
pub const DEFAULT_LINEAR_OAUTH_TOKEN_URL: &str = "https://api.linear.app/oauth/token";
/// Default User-Agent header sent on outbound Linear identity HTTP requests.
pub const DEFAULT_USER_AGENT: &str =
    concat!("dispatch-linear-identities/", env!("CARGO_PKG_VERSION"));
/// Default timeout for standard Linear GraphQL and OAuth HTTP calls.
pub const DEFAULT_HTTP_TIMEOUT: Duration = Duration::from_secs(10);
/// Default immediate `AgentSession` acknowledgement SLA budget (`<2s`).
pub const DEFAULT_ACK_SLA: Duration = Duration::from_secs(2);
/// Default per-ack HTTP timeout (`<1500ms`) so failures surface cleanly inside the 2s SLA budget.
pub const DEFAULT_ACK_HTTP_TIMEOUT: Duration = Duration::from_millis(1_400);
/// Default proactive OAuth token refresh window prior to token expiration.
pub const DEFAULT_TOKEN_REFRESH_LEEWAY: Duration = Duration::from_secs(120);
/// Maximum allowed proactive OAuth token refresh window (7 days), preventing overflow in timestamp
/// arithmetic and avoiding degenerate refresh loops on every request.
pub const MAX_TOKEN_REFRESH_LEEWAY: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// Default maximum HTTP response body size (4 MiB).
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
/// Default bounded capacity for idempotent `AgentSession` ack deduplication.
pub const DEFAULT_ACK_DEDUPE_CAPACITY: usize = 4_096;
/// Default TTL for idempotent `AgentSession` ack deduplication entries.
pub const DEFAULT_ACK_DEDUPE_TTL: Duration = Duration::from_secs(600);

const MIN_MAX_RESPONSE_BYTES: usize = 1024;
pub(crate) const MAX_HTTP_ERROR_BODY_BYTES: usize = 64 * 1024;

/// Configuration for Linear native `actor=app` OAuth exchange, GraphQL attribution, and
/// immediate `<2s` `AgentSession` acknowledgements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinearIdentitiesConfig {
    /// Linear GraphQL HTTP endpoint (HTTPS enforced on non-loopback hosts).
    pub graphql_url: String,
    /// Linear OAuth 2.0 authorization endpoint (HTTPS enforced on non-loopback hosts).
    pub oauth_authorize_url: String,
    /// Linear OAuth 2.0 token endpoint (HTTPS enforced on non-loopback hosts).
    pub oauth_token_url: String,
    /// Standard HTTP timeout for GraphQL mutations and OAuth token exchanges.
    pub http_timeout: Duration,
    /// Bounded HTTP timeout for immediate `AgentSession` acks (must be `<= ack_sla`).
    pub ack_http_timeout: Duration,
    /// End-to-end SLA budget for immediate `AgentSession` acknowledgements (default 2s).
    pub ack_sla: Duration,
    /// Proactive refresh window before an OAuth access token expires.
    pub token_refresh_leeway: Duration,
    /// Maximum allowed HTTP response body size in bytes.
    pub max_response_bytes: usize,
    /// Bounded capacity of the idempotent ack dedupe cache.
    pub ack_dedupe_capacity: usize,
    /// TTL for idempotent ack dedupe entries.
    pub ack_dedupe_ttl: Duration,
    /// Outbound HTTP `User-Agent` header value.
    pub user_agent: String,
}

impl Default for LinearIdentitiesConfig {
    fn default() -> Self {
        Self {
            graphql_url: DEFAULT_LINEAR_GRAPHQL_URL.to_string(),
            oauth_authorize_url: DEFAULT_LINEAR_OAUTH_AUTHORIZE_URL.to_string(),
            oauth_token_url: DEFAULT_LINEAR_OAUTH_TOKEN_URL.to_string(),
            http_timeout: DEFAULT_HTTP_TIMEOUT,
            ack_http_timeout: DEFAULT_ACK_HTTP_TIMEOUT,
            ack_sla: DEFAULT_ACK_SLA,
            token_refresh_leeway: DEFAULT_TOKEN_REFRESH_LEEWAY,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            ack_dedupe_capacity: DEFAULT_ACK_DEDUPE_CAPACITY,
            ack_dedupe_ttl: DEFAULT_ACK_DEDUPE_TTL,
            user_agent: DEFAULT_USER_AGENT.to_string(),
        }
    }
}

impl LinearIdentitiesConfig {
    /// Loads configuration from process environment variables with safe defaults.
    pub fn from_env() -> Result<Self, LinearIdentityError> {
        let mut map = HashMap::new();
        for key in [
            "LINEAR_GRAPHQL_URL",
            "LINEAR_OAUTH_AUTHORIZE_URL",
            "LINEAR_OAUTH_TOKEN_URL",
            "LINEAR_IDENTITIES_HTTP_TIMEOUT_MS",
            "LINEAR_IDENTITIES_ACK_TIMEOUT_MS",
            "LINEAR_IDENTITIES_ACK_SLA_MS",
            "LINEAR_IDENTITIES_REFRESH_LEEWAY_SECS",
            "LINEAR_IDENTITIES_MAX_RESPONSE_BYTES",
            "LINEAR_IDENTITIES_ACK_DEDUPE_CAPACITY",
            "LINEAR_IDENTITIES_ACK_DEDUPE_TTL_SECS",
            "LINEAR_IDENTITIES_USER_AGENT",
        ] {
            if let Ok(val) = std::env::var(key) {
                map.insert(key.to_string(), val);
            }
        }
        Self::from_map(&map)
    }

    /// Loads and validates configuration from a deterministic key-value map.
    pub fn from_map(env: &HashMap<String, String>) -> Result<Self, LinearIdentityError> {
        let mut cfg = Self::default();

        if let Some(val) = non_empty(env, "LINEAR_GRAPHQL_URL") {
            cfg.graphql_url = val.to_string();
        }
        if let Some(val) = non_empty(env, "LINEAR_OAUTH_AUTHORIZE_URL") {
            cfg.oauth_authorize_url = val.to_string();
        }
        if let Some(val) = non_empty(env, "LINEAR_OAUTH_TOKEN_URL") {
            cfg.oauth_token_url = val.to_string();
        }
        if let Some(val) = non_empty(env, "LINEAR_IDENTITIES_HTTP_TIMEOUT_MS") {
            cfg.http_timeout = Duration::from_millis(parse_u64("http_timeout", val)?);
        }
        if let Some(val) = non_empty(env, "LINEAR_IDENTITIES_ACK_TIMEOUT_MS") {
            cfg.ack_http_timeout = Duration::from_millis(parse_u64("ack_http_timeout", val)?);
        }
        if let Some(val) = non_empty(env, "LINEAR_IDENTITIES_ACK_SLA_MS") {
            cfg.ack_sla = Duration::from_millis(parse_u64("ack_sla", val)?);
        }
        if let Some(val) = non_empty(env, "LINEAR_IDENTITIES_REFRESH_LEEWAY_SECS") {
            cfg.token_refresh_leeway = Duration::from_secs(parse_u64("token_refresh_leeway", val)?);
        }
        if let Some(val) = non_empty(env, "LINEAR_IDENTITIES_MAX_RESPONSE_BYTES") {
            cfg.max_response_bytes =
                val.parse::<usize>()
                    .map_err(|_| LinearIdentityError::InvalidConfig {
                        field: "max_response_bytes",
                        reason: "must be a valid unsigned integer".to_string(),
                    })?;
        }
        if let Some(val) = non_empty(env, "LINEAR_IDENTITIES_ACK_DEDUPE_CAPACITY") {
            cfg.ack_dedupe_capacity =
                val.parse::<usize>()
                    .map_err(|_| LinearIdentityError::InvalidConfig {
                        field: "ack_dedupe_capacity",
                        reason: "must be a valid unsigned integer".to_string(),
                    })?;
        }
        if let Some(val) = non_empty(env, "LINEAR_IDENTITIES_ACK_DEDUPE_TTL_SECS") {
            cfg.ack_dedupe_ttl = Duration::from_secs(parse_u64("ack_dedupe_ttl", val)?);
        }
        if let Some(val) = non_empty(env, "LINEAR_IDENTITIES_USER_AGENT") {
            cfg.user_agent = val.to_string();
        }

        cfg.validate()?;
        Ok(cfg)
    }

    /// Validates all endpoint URLs, timeouts, and security bounds.
    pub fn validate(&self) -> Result<(), LinearIdentityError> {
        validate_https_or_loopback_url(&self.graphql_url, "graphql_url")?;
        validate_https_or_loopback_url(&self.oauth_authorize_url, "oauth_authorize_url")?;
        validate_https_or_loopback_url(&self.oauth_token_url, "oauth_token_url")?;

        if self.http_timeout.is_zero() {
            return Err(LinearIdentityError::InvalidConfig {
                field: "http_timeout",
                reason: "duration must be strictly greater than zero".to_string(),
            });
        }
        if self.ack_sla.is_zero() {
            return Err(LinearIdentityError::InvalidConfig {
                field: "ack_sla",
                reason: "duration must be strictly greater than zero".to_string(),
            });
        }
        if self.ack_http_timeout.is_zero() {
            return Err(LinearIdentityError::InvalidConfig {
                field: "ack_http_timeout",
                reason: "duration must be strictly greater than zero".to_string(),
            });
        }
        if self.ack_http_timeout > self.ack_sla {
            return Err(LinearIdentityError::InvalidConfig {
                field: "ack_http_timeout",
                reason: "ack_http_timeout must not exceed ack_sla".to_string(),
            });
        }
        if self.token_refresh_leeway > MAX_TOKEN_REFRESH_LEEWAY {
            return Err(LinearIdentityError::InvalidConfig {
                field: "token_refresh_leeway",
                reason: format!(
                    "must not exceed {} seconds",
                    MAX_TOKEN_REFRESH_LEEWAY.as_secs()
                ),
            });
        }
        if self.max_response_bytes < MIN_MAX_RESPONSE_BYTES {
            return Err(LinearIdentityError::InvalidConfig {
                field: "max_response_bytes",
                reason: format!("must be at least {MIN_MAX_RESPONSE_BYTES} bytes"),
            });
        }
        if self.ack_dedupe_capacity == 0 {
            return Err(LinearIdentityError::InvalidConfig {
                field: "ack_dedupe_capacity",
                reason: "must be at least 1".to_string(),
            });
        }
        if self.ack_dedupe_ttl.is_zero() {
            return Err(LinearIdentityError::InvalidConfig {
                field: "ack_dedupe_ttl",
                reason: "duration must be strictly greater than zero".to_string(),
            });
        }
        if self.user_agent.trim().is_empty()
            || self.user_agent.bytes().any(|b| b.is_ascii_control())
            || http::header::HeaderValue::from_str(&self.user_agent).is_err()
        {
            return Err(LinearIdentityError::InvalidConfig {
                field: "user_agent",
                reason: "must be a non-empty valid HTTP header without control characters"
                    .to_string(),
            });
        }
        Ok(())
    }
}

/// Validates an outbound HTTP URL, enforcing HTTPS on all non-loopback hosts while permitting
/// plaintext HTTP strictly on loopback (`localhost`, `127.0.0.1`, `[::1]`) for local mock tests.
pub fn validate_https_or_loopback_url(
    raw: &str,
    field: &'static str,
) -> Result<Url, LinearIdentityError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.contains('\\')
        || !trimmed.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err(LinearIdentityError::InvalidConfig {
            field,
            reason: "URL must contain only printable ASCII characters without control chars"
                .to_string(),
        });
    }

    let parsed = Url::parse(trimmed).map_err(|_| LinearIdentityError::InvalidConfig {
        field,
        reason: "malformed URL".to_string(),
    })?;

    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || parsed.port() == Some(0)
    {
        return Err(LinearIdentityError::InvalidConfig {
            field,
            reason: "URL must not contain credentials, query, fragment, or port 0".to_string(),
        });
    }

    let Some(host) = parsed.host() else {
        return Err(LinearIdentityError::InvalidConfig {
            field,
            reason: "URL must include a host".to_string(),
        });
    };

    match parsed.scheme() {
        "https" => Ok(parsed),
        "http" if is_loopback_host(&host) => Ok(parsed),
        "http" => Err(LinearIdentityError::InvalidConfig {
            field,
            reason: "plaintext http is only permitted for loopback hosts (localhost, 127.0.0.1, ::1); use https for remote endpoints".to_string(),
        }),
        _ => Err(LinearIdentityError::InvalidConfig {
            field,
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

fn non_empty<'a>(env: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    env.get(key)
        .map(String::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
}

fn parse_u64(field: &'static str, raw: &str) -> Result<u64, LinearIdentityError> {
    raw.parse::<u64>()
        .map_err(|_| LinearIdentityError::InvalidConfig {
            field,
            reason: "must be a valid unsigned integer".to_string(),
        })
}

/// Scrubs all supplied secret slices (longest-first) before running standard Linear / Bearer
/// pattern redaction so dotted/suffixed explicit secrets are never partially leaked.
pub(crate) fn redact_secrets(input: &str, secrets: &[&str]) -> String {
    let mut explicit: Vec<&str> = secrets
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect();
    explicit.sort_by_key(|s| std::cmp::Reverse(s.len()));

    let mut scrubbed = input.to_string();
    for secret in explicit {
        scrubbed = scrubbed.replace(secret, "[REDACTED]");
    }
    redact_secret_occurrences(&scrubbed, "")
}

pub(crate) async fn read_bounded_strict(
    response: &mut reqwest::Response,
    max_bytes: usize,
    secrets: &[&str],
) -> Result<Vec<u8>, LinearIdentityError> {
    if let Some(len) = response.content_length()
        && len > max_bytes as u64
    {
        return Err(LinearIdentityError::ResponseTooLarge { max_bytes });
    }
    let mut buf = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| LinearIdentityError::Http(redact_secrets(&err.to_string(), secrets)))?
    {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(LinearIdentityError::ResponseTooLarge { max_bytes });
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

pub(crate) async fn read_bounded_truncating(
    response: &mut reqwest::Response,
    max_bytes: usize,
    secrets: &[&str],
) -> Result<Vec<u8>, LinearIdentityError> {
    let mut buf = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| LinearIdentityError::Http(redact_secrets(&err.to_string(), secrets)))?
    {
        let remaining = max_bytes.saturating_sub(buf.len());
        if remaining == 0 {
            break;
        }
        let take = chunk.len().min(remaining);
        buf.extend_from_slice(&chunk[..take]);
        if buf.len() >= max_bytes {
            break;
        }
    }
    Ok(buf)
}

pub(crate) fn truncate_snippet(input: &str, max_chars: usize) -> String {
    let mut chars = input.chars();
    let snippet: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{snippet}...")
    } else {
        snippet
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid_with_sub_1500ms_ack_timeout() {
        let cfg = LinearIdentitiesConfig::default();
        cfg.validate().expect("default config must validate");
        assert_eq!(cfg.ack_sla, Duration::from_secs(2));
        assert!(cfg.ack_http_timeout < Duration::from_millis(1_500));
    }

    #[test]
    fn enforces_https_on_non_loopback_and_allows_loopback_http() {
        assert!(
            validate_https_or_loopback_url("https://api.linear.app/oauth/token", "oauth_token_url")
                .is_ok()
        );
        assert!(
            validate_https_or_loopback_url("http://127.0.0.1:9999/oauth/token", "oauth_token_url")
                .is_ok()
        );
        assert!(
            validate_https_or_loopback_url("http://localhost:9999/graphql", "graphql_url").is_ok()
        );
        assert!(validate_https_or_loopback_url("http://[::1]:9999/graphql", "graphql_url").is_ok());

        assert!(
            validate_https_or_loopback_url("http://api.linear.app/oauth/token", "oauth_token_url")
                .is_err()
        );
        assert!(
            validate_https_or_loopback_url("http://10.0.0.5:8080/graphql", "graphql_url").is_err()
        );
        assert!(
            validate_https_or_loopback_url(
                "https://user:pass@api.linear.app/graphql",
                "graphql_url"
            )
            .is_err()
        );
    }

    #[test]
    fn rejects_ack_timeout_exceeding_sla() {
        let cfg = LinearIdentitiesConfig {
            ack_http_timeout: Duration::from_millis(2_500),
            ack_sla: Duration::from_secs(2),
            ..LinearIdentitiesConfig::default()
        };
        assert!(matches!(
            cfg.validate(),
            Err(LinearIdentityError::InvalidConfig {
                field: "ack_http_timeout",
                ..
            })
        ));
    }

    #[test]
    fn rejects_zero_ack_dedupe_capacity() {
        let cfg = LinearIdentitiesConfig {
            ack_dedupe_capacity: 0,
            ..LinearIdentitiesConfig::default()
        };
        assert!(matches!(
            cfg.validate(),
            Err(LinearIdentityError::InvalidConfig {
                field: "ack_dedupe_capacity",
                ..
            })
        ));
    }

    #[test]
    fn rejects_excessive_token_refresh_leeway() {
        let cfg = LinearIdentitiesConfig {
            token_refresh_leeway: MAX_TOKEN_REFRESH_LEEWAY + Duration::from_secs(1),
            ..LinearIdentitiesConfig::default()
        };
        assert!(matches!(
            cfg.validate(),
            Err(LinearIdentityError::InvalidConfig {
                field: "token_refresh_leeway",
                ..
            })
        ));

        let mut env = HashMap::new();
        env.insert(
            "LINEAR_IDENTITIES_REFRESH_LEEWAY_SECS".to_string(),
            u64::MAX.to_string(),
        );
        assert!(matches!(
            LinearIdentitiesConfig::from_map(&env),
            Err(LinearIdentityError::InvalidConfig {
                field: "token_refresh_leeway",
                ..
            })
        ));
    }

    #[test]
    fn redact_secrets_scrubs_all_explicit_and_prefixed_secrets() {
        let raw = "err client_secret=cs_12345 token=Bearer tok_abc dotted=lin_oauth_abc.tail.sig lin_oauth_secret_99";
        let scrubbed = redact_secrets(raw, &["cs_12345", "tok_abc", "lin_oauth_abc.tail.sig"]);
        assert!(!scrubbed.contains("cs_12345"));
        assert!(!scrubbed.contains("tok_abc"));
        assert!(!scrubbed.contains("lin_oauth_abc"));
        assert!(!scrubbed.contains("tail.sig"));
        assert!(!scrubbed.contains("lin_oauth_secret_99"));
        assert!(scrubbed.contains("[REDACTED]"));
    }
}
