//! HTTP header parsing (`X-RateLimit-*`, `Retry-After`, RFC 8288 `Link`) and bounded body
//! readers shared by the conditional-GET GitHub client.

use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use reqwest::header::{HeaderMap, RETRY_AFTER};

use super::GitHubPollerError;
use super::config::redact_secret;
use super::types::{RateLimitBackoff, RateLimitInfo};

const X_RATELIMIT_LIMIT: &str = "x-ratelimit-limit";
const X_RATELIMIT_REMAINING: &str = "x-ratelimit-remaining";
const X_RATELIMIT_RESET: &str = "x-ratelimit-reset";

/// Parses GitHub rate-limit headers (`X-RateLimit-*` and `Retry-After`).
pub(crate) fn parse_rate_limit_headers(headers: &HeaderMap, now: DateTime<Utc>) -> RateLimitInfo {
    let limit = headers
        .get(X_RATELIMIT_LIMIT)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());

    let remaining = headers
        .get(X_RATELIMIT_REMAINING)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());

    let reset_at = headers
        .get(X_RATELIMIT_RESET)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<i64>().ok())
        .and_then(|epoch| DateTime::from_timestamp(epoch, 0));

    let retry_after = headers
        .get(RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| parse_retry_after_value(raw, now));

    RateLimitInfo {
        limit,
        remaining,
        reset_at,
        retry_after,
    }
}

fn parse_retry_after_value(raw: &str, now: DateTime<Utc>) -> Option<Duration> {
    let trimmed = raw.trim();
    if let Ok(secs) = trimmed.parse::<u64>() {
        return Some(Duration::from_secs(secs));
    }
    if let Ok(dt) = DateTime::parse_from_rfc2822(trimmed) {
        let delta = dt.with_timezone(&Utc) - now;
        if let Ok(std_dur) = delta.to_std() {
            return Some(std_dur);
        }
        return Some(Duration::ZERO);
    }
    None
}

pub(crate) fn is_rate_limited_response(
    status: u16,
    rate_limit: &RateLimitInfo,
    body: &str,
) -> bool {
    if status == 429 {
        return true;
    }
    if status != 403 {
        return false;
    }
    if rate_limit.retry_after.is_some() || rate_limit.remaining == Some(0) {
        return true;
    }
    let lower = body.to_ascii_lowercase();
    lower.contains("rate limit") || lower.contains("secondary rate") || lower.contains("abuse")
}

/// Computes a structured [`RateLimitBackoff`] directive from GitHub rate-limit headers.
pub(crate) fn compute_rate_limit_backoff(
    status: Option<u16>,
    rate_limit: &RateLimitInfo,
    now: DateTime<Utc>,
    active_poll_interval: Duration,
    idle_backoff_max_interval: Duration,
    detail: String,
) -> RateLimitBackoff {
    let next_allowed_at = if let Some(retry_after) = rate_limit.retry_after {
        let delta =
            ChronoDuration::from_std(retry_after).unwrap_or_else(|_| ChronoDuration::seconds(60));
        now + delta
    } else if let Some(reset_at) = rate_limit.reset_at
        && reset_at > now
    {
        reset_at
    } else {
        let fallback = active_poll_interval
            .saturating_mul(2)
            .min(idle_backoff_max_interval);
        let delta =
            ChronoDuration::from_std(fallback).unwrap_or_else(|_| ChronoDuration::seconds(60));
        now + delta
    };

    let reason = if detail.trim().is_empty() {
        match status {
            Some(code) => format!("GitHub API rate limit encountered (HTTP {code})"),
            None => "GitHub API primary rate-limit quota exhausted".to_string(),
        }
    } else {
        detail
    };

    RateLimitBackoff {
        next_allowed_at,
        status,
        remaining: rate_limit.remaining,
        reset_at: rate_limit.reset_at,
        retry_after: rate_limit.retry_after,
        reason,
    }
}

/// Extracts the `rel="next"` target URL from an RFC 8288 HTTP `Link` header.
pub(crate) fn parse_link_next_url(link_header: &str) -> Option<String> {
    for part in link_header.split(',') {
        let mut segments = part.split(';');
        let raw_url = segments.next()?.trim();
        let url = raw_url.strip_prefix('<')?.strip_suffix('>')?.trim();
        if url.is_empty() {
            continue;
        }
        let is_next = segments.any(|param| {
            let Some((key, val)) = param.trim().split_once('=') else {
                return false;
            };
            key.trim().eq_ignore_ascii_case("rel")
                && val
                    .trim()
                    .trim_matches('"')
                    .split_whitespace()
                    .any(|rel| rel.eq_ignore_ascii_case("next"))
        });
        if is_next {
            return Some(url.to_string());
        }
    }
    None
}

pub(crate) async fn read_bounded_body_strict(
    response: &mut reqwest::Response,
    max_bytes: usize,
    raw_secret: Option<&str>,
) -> Result<Vec<u8>, GitHubPollerError> {
    if let Some(content_len) = response.content_length()
        && content_len > max_bytes as u64
    {
        return Err(GitHubPollerError::ResponseTooLarge { max_bytes });
    }

    let mut buf = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| GitHubPollerError::Http(redact_secret(&err.to_string(), raw_secret)))?
    {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(GitHubPollerError::ResponseTooLarge { max_bytes });
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

pub(crate) async fn read_bounded_body_truncating(
    response: &mut reqwest::Response,
    max_bytes: usize,
    raw_secret: Option<&str>,
) -> Result<Vec<u8>, GitHubPollerError> {
    let mut buf = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| GitHubPollerError::Http(redact_secret(&err.to_string(), raw_secret)))?
    {
        let remaining = max_bytes.saturating_sub(buf.len());
        if remaining == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
    }
    Ok(buf)
}

pub(crate) fn truncate_snippet(input: &str, max_chars: usize) -> String {
    let mut out = String::new();
    for (idx, ch) in input.chars().enumerate() {
        if idx >= max_chars {
            out.push_str("...");
            break;
        }
        out.push(ch);
    }
    out
}

#[cfg(test)]
mod tests {
    use reqwest::header::HeaderValue;

    use super::*;

    #[test]
    fn parses_rfc8288_link_next_header() {
        let header = r#"<https://api.github.com/repos/org/repo/pulls/1/reviews?page=2>; rel="next", <https://api.github.com/repos/org/repo/pulls/1/reviews?page=4>; rel="last""#;
        assert_eq!(
            parse_link_next_url(header).as_deref(),
            Some("https://api.github.com/repos/org/repo/pulls/1/reviews?page=2")
        );

        let no_next =
            r#"<https://api.github.com/repos/org/repo/pulls/1/reviews?page=1>; rel="prev""#;
        assert_eq!(parse_link_next_url(no_next), None);
    }

    #[test]
    fn parses_rate_limit_headers_and_computes_backoff() {
        let now = DateTime::from_timestamp(1_700_000_000, 0).expect("valid ts");
        let mut headers = HeaderMap::new();
        headers.insert(X_RATELIMIT_LIMIT, HeaderValue::from_static("5000"));
        headers.insert(X_RATELIMIT_REMAINING, HeaderValue::from_static("0"));
        headers.insert(X_RATELIMIT_RESET, HeaderValue::from_static("1700000120"));
        headers.insert(RETRY_AFTER, HeaderValue::from_static("45"));

        let parsed = parse_rate_limit_headers(&headers, now);
        assert_eq!(parsed.limit, Some(5000));
        assert_eq!(parsed.remaining, Some(0));
        assert_eq!(parsed.reset_at, DateTime::from_timestamp(1_700_000_120, 0));
        assert_eq!(parsed.retry_after, Some(Duration::from_secs(45)));

        let backoff = compute_rate_limit_backoff(
            Some(429),
            &parsed,
            now,
            Duration::from_secs(20),
            Duration::from_secs(120),
            "secondary rate limit".to_string(),
        );
        assert_eq!(
            backoff.next_allowed_at,
            DateTime::from_timestamp(1_700_000_045, 0).expect("ts")
        );
    }
}
