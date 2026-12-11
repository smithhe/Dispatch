//! HTTP header parsing (`X-RateLimit-*`, `Retry-After`, RFC 8288 `Link`) and bounded body
//! readers shared by the conditional-GET GitHub client.

use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use reqwest::header::{HeaderMap, LINK, RETRY_AFTER};

use super::GitHubPollerError;
use super::config::redact_secret;
use super::types::{RateLimitBackoff, RateLimitInfo};

const X_RATELIMIT_LIMIT: &str = "x-ratelimit-limit";
const X_RATELIMIT_REMAINING: &str = "x-ratelimit-remaining";
const X_RATELIMIT_RESET: &str = "x-ratelimit-reset";
/// Upper bound applied to parsed `Retry-After` headers to prevent `DateTime` overflow panics
/// or indefinite polling stalls on malformed/hostile values.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(24 * 60 * 60);

/// Result of inspecting HTTP `Link` headers for a `rel="next"` pagination target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LinkHeaderNext {
    /// Response carried no `Link` header at all.
    HeaderAbsent,
    /// Response carried at least one `Link` header, none containing `rel="next"`.
    NoNextRel,
    /// Response carried a `Link` header with a `rel="next"` target URL.
    NextUrl(String),
}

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
        return Some(Duration::from_secs(secs.min(MAX_RETRY_AFTER.as_secs())));
    }
    if let Ok(dt) = DateTime::parse_from_rfc2822(trimmed) {
        let delta = dt.with_timezone(&Utc) - now;
        if let Ok(std_dur) = delta.to_std() {
            return Some(std_dur.min(MAX_RETRY_AFTER));
        }
        return Some(Duration::ZERO);
    }
    None
}

pub(crate) fn requires_proactive_backoff(rate_limit: &RateLimitInfo) -> bool {
    rate_limit.remaining == Some(0) || rate_limit.retry_after.is_some_and(|d| !d.is_zero())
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
///
/// - Uses `Retry-After` only when strictly positive (`!retry_after.is_zero()`).
/// - Uses `X-RateLimit-Reset` only for exhausted primary quotas (`remaining == Some(0)`) with a
///   future reset timestamp, preventing transient secondary rate limits without `Retry-After`
///   from stalling until the hourly primary reset.
/// - Otherwise falls back to a bounded backoff (`min(2 * active_poll_interval, idle_backoff_max_interval)`).
pub(crate) fn compute_rate_limit_backoff(
    status: Option<u16>,
    rate_limit: &RateLimitInfo,
    now: DateTime<Utc>,
    active_poll_interval: Duration,
    idle_backoff_max_interval: Duration,
    detail: String,
) -> RateLimitBackoff {
    let max_deadline = now
        .checked_add_signed(
            ChronoDuration::from_std(MAX_RETRY_AFTER).unwrap_or_else(|_| ChronoDuration::hours(24)),
        )
        .unwrap_or(DateTime::<Utc>::MAX_UTC);

    let next_allowed_at = if let Some(retry_after) = rate_limit.retry_after
        && !retry_after.is_zero()
    {
        let clamped = retry_after.min(MAX_RETRY_AFTER);
        let delta =
            ChronoDuration::from_std(clamped).unwrap_or_else(|_| ChronoDuration::seconds(60));
        now.checked_add_signed(delta)
            .unwrap_or(max_deadline)
            .min(max_deadline)
    } else if rate_limit.remaining == Some(0)
        && let Some(reset_at) = rate_limit.reset_at
        && reset_at > now
    {
        reset_at.min(max_deadline)
    } else {
        let fallback = active_poll_interval
            .saturating_mul(2)
            .min(idle_backoff_max_interval)
            .min(MAX_RETRY_AFTER)
            .max(Duration::from_secs(1));
        let delta =
            ChronoDuration::from_std(fallback).unwrap_or_else(|_| ChronoDuration::seconds(60));
        now.checked_add_signed(delta)
            .unwrap_or(max_deadline)
            .min(max_deadline)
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

/// Inspects all `Link` headers in `headers`, distinguishing absence of `Link` headers from
/// a `Link` header carrying no `rel="next"` entry.
pub(crate) fn parse_link_next_url_from_headers(headers: &HeaderMap) -> LinkHeaderNext {
    let mut saw_any_header = false;
    for value in headers.get_all(LINK) {
        saw_any_header = true;
        if let Ok(raw) = value.to_str()
            && let Some(url) = parse_link_next_url(raw)
        {
            return LinkHeaderNext::NextUrl(url);
        }
    }
    if saw_any_header {
        LinkHeaderNext::NoNextRel
    } else {
        LinkHeaderNext::HeaderAbsent
    }
}

/// Extracts the `rel="next"` target URL from an RFC 8288 HTTP `Link` header value.
///
/// Properly scans `<...>` target URIs and quoted parameter values so commas inside URLs or
/// quoted strings do not split entries, and skips malformed entries without aborting.
pub(crate) fn parse_link_next_url(link_header: &str) -> Option<String> {
    for entry in split_link_entries(link_header) {
        let trimmed = entry.trim();
        let Some(rest) = trimmed.strip_prefix('<') else {
            continue;
        };
        let Some((raw_url, params_raw)) = rest.split_once('>') else {
            continue;
        };
        let url = raw_url.trim();
        if url.is_empty() {
            continue;
        }

        let is_next = split_link_params(params_raw).into_iter().any(|param| {
            let Some((key, val)) = param.trim().split_once('=') else {
                return false;
            };
            if !key.trim().eq_ignore_ascii_case("rel") {
                return false;
            }
            let unquoted = unquote_link_param_value(val.trim());
            unquoted
                .split_whitespace()
                .any(|rel| rel.eq_ignore_ascii_case("next"))
        });

        if is_next {
            return Some(url.to_string());
        }
    }
    None
}

fn split_link_entries(input: &str) -> Vec<&str> {
    let mut entries = Vec::new();
    let mut start = 0usize;
    let mut in_angle = false;
    let mut in_quotes = false;
    let mut escaped = false;

    for (idx, ch) in input.char_indices() {
        if in_quotes {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_quotes = false;
            }
            continue;
        }

        if in_angle {
            if ch == '>' {
                in_angle = false;
            }
            continue;
        }

        match ch {
            '<' => in_angle = true,
            '"' => in_quotes = true,
            ',' => {
                entries.push(&input[start..idx]);
                start = idx + 1;
            }
            _ => {}
        }
    }

    if start <= input.len() {
        entries.push(&input[start..]);
    }
    entries
}

fn split_link_params(input: &str) -> Vec<&str> {
    let mut params = Vec::new();
    let mut start = 0usize;
    let mut in_quotes = false;
    let mut escaped = false;

    for (idx, ch) in input.char_indices() {
        if in_quotes {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_quotes = false;
            }
            continue;
        }

        match ch {
            '"' => in_quotes = true,
            ';' => {
                let piece = input[start..idx].trim();
                if !piece.is_empty() {
                    params.push(piece);
                }
                start = idx + 1;
            }
            _ => {}
        }
    }

    if start < input.len() {
        let tail = input[start..].trim();
        if !tail.is_empty() {
            params.push(tail);
        }
    }
    params
}

fn unquote_link_param_value(raw: &str) -> String {
    let Some(inner) = raw.strip_prefix('"').and_then(|s| s.strip_suffix('"')) else {
        return raw.to_string();
    };
    let mut out = String::with_capacity(inner.len());
    let mut escaped = false;
    for ch in inner.chars() {
        if escaped {
            out.push(ch);
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else {
            out.push(ch);
        }
    }
    out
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
    if max_bytes == 0 {
        return Ok(Vec::new());
    }

    let mut buf = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| GitHubPollerError::Http(redact_secret(&err.to_string(), raw_secret)))?
    {
        let remaining = max_bytes.saturating_sub(buf.len());
        buf.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
        if buf.len() >= max_bytes {
            break;
        }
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
    fn parses_rfc8288_link_next_header_including_commas_malformed_and_multiple_headers() {
        let header = r#"<https://api.github.com/repos/org/repo/pulls/1/reviews?page=2>; rel="next", <https://api.github.com/repos/org/repo/pulls/1/reviews?page=4>; rel="last""#;
        assert_eq!(
            parse_link_next_url(header).as_deref(),
            Some("https://api.github.com/repos/org/repo/pulls/1/reviews?page=2")
        );

        let no_next =
            r#"<https://api.github.com/repos/org/repo/pulls/1/reviews?page=1>; rel="prev""#;
        assert_eq!(parse_link_next_url(no_next), None);

        // Comma inside quoted param + preceding malformed entry + comma inside URL.
        let complex = r#"malformed-entry, <https://api.github.com/p1>; title="a, b; c"; rel="prev", <https://api.github.com/items?ids=1,2&page=2>; rel="first next""#;
        assert_eq!(
            parse_link_next_url(complex).as_deref(),
            Some("https://api.github.com/items?ids=1,2&page=2")
        );

        // Multiple Link header lines.
        let mut headers = HeaderMap::new();
        assert_eq!(
            parse_link_next_url_from_headers(&headers),
            LinkHeaderNext::HeaderAbsent
        );
        headers.append(
            LINK,
            HeaderValue::from_static(r#"<https://api.github.com/p1>; rel="prev""#),
        );
        assert_eq!(
            parse_link_next_url_from_headers(&headers),
            LinkHeaderNext::NoNextRel
        );
        headers.append(
            LINK,
            HeaderValue::from_static(r#"<https://api.github.com/p2>; rel="next""#),
        );
        assert_eq!(
            parse_link_next_url_from_headers(&headers),
            LinkHeaderNext::NextUrl("https://api.github.com/p2".to_string())
        );
    }

    #[test]
    fn parses_rate_limit_headers_and_handles_secondary_and_zero_retry_after_edges() {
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

        // Secondary 403/429 without Retry-After and with remaining > 0 must NOT wait until hourly reset.
        let secondary_no_retry = RateLimitInfo {
            limit: Some(5000),
            remaining: Some(4800),
            reset_at: DateTime::from_timestamp(1_700_003_600, 0),
            retry_after: None,
        };
        let secondary_backoff = compute_rate_limit_backoff(
            Some(403),
            &secondary_no_retry,
            now,
            Duration::from_secs(20),
            Duration::from_secs(120),
            "secondary rate limit".to_string(),
        );
        assert_eq!(
            secondary_backoff.next_allowed_at,
            DateTime::from_timestamp(1_700_000_040, 0).expect("ts")
        );

        // Zero Retry-After must fall back to bounded backoff rather than expiring immediately at `now`.
        let zero_retry = RateLimitInfo {
            limit: Some(5000),
            remaining: Some(4000),
            reset_at: DateTime::from_timestamp(1_700_003_600, 0),
            retry_after: Some(Duration::ZERO),
        };
        let zero_backoff = compute_rate_limit_backoff(
            Some(429),
            &zero_retry,
            now,
            Duration::from_secs(20),
            Duration::from_secs(120),
            "retry-after zero".to_string(),
        );
        assert_eq!(
            zero_backoff.next_allowed_at,
            DateTime::from_timestamp(1_700_000_040, 0).expect("ts")
        );

        // Unbounded Retry-After values (including u64::MAX) clamp safely without panicking.
        let mut huge_headers = HeaderMap::new();
        huge_headers.insert(
            RETRY_AFTER,
            HeaderValue::from_static("18446744073709551615"),
        );
        let huge_parsed = parse_rate_limit_headers(&huge_headers, now);
        assert_eq!(huge_parsed.retry_after, Some(MAX_RETRY_AFTER));
        let huge_backoff = compute_rate_limit_backoff(
            Some(429),
            &huge_parsed,
            now,
            Duration::from_secs(20),
            Duration::from_secs(120),
            "huge retry-after".to_string(),
        );
        assert_eq!(
            huge_backoff.next_allowed_at,
            DateTime::from_timestamp(1_700_000_000 + 24 * 3600, 0).expect("ts")
        );

        // Far-future X-RateLimit-Reset (e.g., millisecond epoch) paired with remaining=0 clamps to 24h.
        let far_future_reset = RateLimitInfo {
            limit: Some(5000),
            remaining: Some(0),
            reset_at: DateTime::from_timestamp(1_700_000_000_000, 0),
            retry_after: None,
        };
        let reset_backoff = compute_rate_limit_backoff(
            Some(403),
            &far_future_reset,
            now,
            Duration::from_secs(20),
            Duration::from_secs(120),
            "malformed reset epoch".to_string(),
        );
        assert_eq!(
            reset_backoff.next_allowed_at,
            DateTime::from_timestamp(1_700_000_000 + 24 * 3600, 0).expect("ts")
        );
    }
}
