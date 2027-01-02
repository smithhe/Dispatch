//! Transport log filtering, credential redaction, and JSON field summaries.

use serde_json::Value;
use tracing_subscriber::EnvFilter;

const PROTECTED_TRANSPORT_CRATES: &[&str] = &[
    "tungstenite",
    "tokio_tungstenite",
    "hyper",
    "hyper_util",
    "reqwest",
    "h2",
    "object_store",
];

/// Builds an `EnvFilter` that honors `raw_rust_log` (or `default_directives`) while unconditionally
/// capping HTTP/WebSocket transport crates at `warn` so cleartext `Authorization` headers and
/// credential-bearing `connection_init` frames can never leak via `tracing-log` even under
/// `RUST_LOG=trace`.
pub fn build_safe_env_filter(raw_rust_log: Option<&str>, default_directives: &str) -> EnvFilter {
    let caps = PROTECTED_TRANSPORT_CRATES
        .iter()
        .map(|crate_name| format!("{crate_name}=warn"))
        .collect::<Vec<_>>()
        .join(",");

    let sanitize = |directives: &str| -> String {
        let kept: Vec<&str> = directives
            .split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty() && !targets_protected_transport_crate(part))
            .collect();
        if kept.is_empty() {
            caps.clone()
        } else {
            format!("{},{caps}", kept.join(","))
        }
    };

    if let Some(raw) = raw_rust_log.map(str::trim).filter(|s| !s.is_empty())
        && let Ok(filter) = EnvFilter::try_new(sanitize(raw))
    {
        return filter;
    }

    EnvFilter::try_new(sanitize(default_directives)).unwrap_or_else(|_| EnvFilter::new(&caps))
}

fn targets_protected_transport_crate(directive: &str) -> bool {
    let before_eq = directive.split('=').next().unwrap_or(directive).trim();
    let target = before_eq.split('[').next().unwrap_or(before_eq).trim();
    PROTECTED_TRANSPORT_CRATES
        .iter()
        .any(|prefix| target.starts_with(prefix))
}

/// Scrubs the configured secret, recognizable Linear token prefixes, and `Bearer <token>` values
/// from diagnostic text.
pub fn redact_secret_occurrences(input: &str, secret: &str) -> String {
    let mut output = if secret.is_empty() {
        input.to_string()
    } else {
        input.replace(secret, "[REDACTED]")
    };

    for prefix in ["lin_api_", "lin_oauth_"] {
        output = redact_prefixed_tokens(&output, prefix);
    }
    output = redact_bearer_tokens(&output);
    output
}

fn redact_bearer_tokens(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let mut rest = input;
    while let Some((_start, token_offset)) = find_bearer_prefix(rest) {
        result.push_str(&rest[..token_offset]);
        let token_start = &rest[token_offset..];
        let token_len = token_start
            .bytes()
            .take_while(|b| {
                !b.is_ascii_whitespace()
                    && *b != b'"'
                    && *b != b'\''
                    && *b != b','
                    && *b != b';'
                    && *b != b'}'
                    && *b != b')'
            })
            .count();
        if token_len > 0 {
            let candidate = &token_start[..token_len];
            let after_candidate = &token_start[token_len..];
            // If an empty `Bearer` marker was followed by another `Bearer <token>` (e.g.
            // `Bearer \nBearer eyJ...`), leave the second `Bearer` intact so the next iteration
            // redacts the actual credential instead of consuming the `Bearer` keyword.
            if candidate.eq_ignore_ascii_case("bearer")
                && after_candidate
                    .as_bytes()
                    .first()
                    .is_some_and(u8::is_ascii_whitespace)
            {
                rest = token_start;
                continue;
            }
            result.push_str("[REDACTED]");
            rest = after_candidate;
        } else {
            rest = token_start;
        }
    }
    result.push_str(rest);
    result
}

/// Finds the next ASCII case-insensitive `"bearer"` followed by ASCII whitespace (including
/// spaces, RFC 9110 tabs, direct newlines, and HTTP `obs-fold` `CRLF` continuations), returning
/// `(start_of_bearer, start_of_token)`.
fn find_bearer_prefix(haystack: &str) -> Option<(usize, usize)> {
    const BEARER: &[u8] = b"bearer";
    let bytes = haystack.as_bytes();
    if bytes.len() <= BEARER.len() {
        return None;
    }
    for i in 0..(bytes.len() - BEARER.len()) {
        if bytes[i..i + BEARER.len()].eq_ignore_ascii_case(BEARER)
            && bytes[i + BEARER.len()].is_ascii_whitespace()
        {
            let mut end = i + BEARER.len() + 1;
            while end < bytes.len() && bytes[end].is_ascii_whitespace() {
                end += 1;
            }
            return Some((i, end));
        }
    }
    None
}

fn redact_prefixed_tokens(input: &str, prefix: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let mut rest = input;

    while let Some(idx) = rest.find(prefix) {
        result.push_str(&rest[..idx]);
        result.push_str("[REDACTED]");
        let after_prefix = &rest[idx + prefix.len()..];
        let token_len = after_prefix
            .bytes()
            .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'-')
            .count();
        rest = &after_prefix[token_len..];
    }
    result.push_str(rest);
    result
}

/// Extracts sorted top-level object keys from a JSON value for schema-shape logging.
pub fn json_field_shape(value: &Value) -> Vec<String> {
    let mut keys: Vec<String> = value
        .as_object()
        .map(|obj| obj.keys().cloned().collect())
        .unwrap_or_default();
    keys.sort();
    keys
}
