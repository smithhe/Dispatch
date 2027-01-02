//! HTTP `Authorization`, `Proxy-Authorization`, sensitive API header, and standalone Bearer/Basic detectors.

use std::sync::LazyLock;

use regex::Regex;

use super::folding::is_structural_closing_continuation;
use super::patterns::ESCAPED_JSON_VALUE_PATTERN;
use super::scanner::{
    EnclosingQuoteTracker, consume_ows_len, contains_obs_fold,
    escaped_quoted_value_closes_on_same_line, is_token_delimiter, is_valid_token_start,
    obs_fold_continuation_len, quoted_value_closes_on_same_line, scan_token_len,
};
use super::{RedactionCategory, RedactionSpan};

static AUTH_QUOTED_RE: LazyLock<Regex> = LazyLock::new(|| {
    let pattern = format!(
        r#"(?i)(?:"(?:proxy-)?authorization"|'(?:proxy-)?authorization'|(?:proxy-)?authorization)(?:[ \t]|\\t)*[:=](?:[ \t]|\\t)*(?:"((?:\\.|[^"\\\r\n])+)"|'((?:\\.|[^'\\\r\n])+)'|\\"{ESCAPED_JSON_VALUE_PATTERN}\\")"#
    );
    Regex::new(&pattern).expect("valid quoted authorization regex")
});

static AUTH_ESCAPED_JSON_RE: LazyLock<Regex> = LazyLock::new(|| {
    let pattern = format!(
        r#"(?i)\\"(?:proxy-)?authorization\\"[ \t]*:[ \t]*\\"{ESCAPED_JSON_VALUE_PATTERN}\\""#
    );
    Regex::new(&pattern).expect("valid double-encoded authorization regex")
});

pub(super) static AUTH_HEADER_PREFIX_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)(?:proxy-)?authorization(?:[ \t]|\\t)*:(?:[ \t]|\\t|\r?\n[ \t]+|(?:\\r\\n|\\n)(?:[ \t]|\\t)+)*",
    )
    .expect("valid authorization header prefix regex")
});

static SENSITIVE_HEADER_QUOTED_RE: LazyLock<Regex> = LazyLock::new(|| {
    let pattern = format!(
        r#"(?i)(?:"(?:x-api-key|x-auth-token|x-amz-security-token|x-csrf-token|x-dispatch-csrf)"|'(?:x-api-key|x-auth-token|x-amz-security-token|x-csrf-token|x-dispatch-csrf)'|(?:x-api-key|x-auth-token|x-amz-security-token|x-csrf-token|x-dispatch-csrf))(?:[ \t]|\\t)*[:=](?:[ \t]|\\t)*(?:"((?:\\.|[^"\\\r\n])+)"|'((?:\\.|[^'\\\r\n])+)'|\\"{ESCAPED_JSON_VALUE_PATTERN}\\")"#
    );
    Regex::new(&pattern).expect("valid quoted sensitive header regex")
});

static SENSITIVE_HEADER_ESCAPED_JSON_RE: LazyLock<Regex> = LazyLock::new(|| {
    let pattern = format!(
        r#"(?i)\\"(?:x-api-key|x-auth-token|x-amz-security-token|x-csrf-token|x-dispatch-csrf)\\"[ \t]*:[ \t]*\\"{ESCAPED_JSON_VALUE_PATTERN}\\""#
    );
    Regex::new(&pattern).expect("valid double-encoded sensitive header regex")
});

pub(super) static SENSITIVE_HEADER_UNQUOTED_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)(?:x-api-key|x-auth-token|x-amz-security-token|x-csrf-token|x-dispatch-csrf)(?:[ \t]|\\t)*:(?:[ \t]|\\t|\r?\n[ \t]+|(?:\\r\\n|\\n)(?:[ \t]|\\t)+)*",
    )
    .expect("valid unquoted sensitive header regex")
});

pub(super) static AUTH_SCHEME_IN_VALUE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)^(bearer|basic|token|digest|negotiate|apikey|api-key|aws4-hmac-sha256|aws|hoba|mutual|scram-sha-256|ssws|oauth|bot|hawk|dpop)(?:[ \t]|\\t|\r?\n[ \t]+|(?:\\r\\n|\\n)(?:[ \t]|\\t)+)+",
    )
    .expect("valid auth scheme regex")
});

static STANDALONE_BASIC_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)basic(?:[ \t]+|\\t+)([A-Za-z0-9+/]{12,}={0,2}|[A-Za-z0-9+/]{4,}={1,2})(?:$|[\s"',;}\)>]|\\[nrt"])"#,
    )
    .expect("valid standalone basic regex")
});

/// Scans an unquoted sensitive header value token while consuming RFC 7230 `obs-fold`
/// continuations (`\r?\n` or JSON-escaped `\r\n`/`\n` followed by horizontal whitespace, even
/// after trailing horizontal spaces), delegating folded continuation lines (quoted, escaped-quoted,
/// or non-delimiter tokens) to `scan_auth_header_value_len`, never consuming a trailing fold that
/// ends at an enclosing container quote, structural delimiter, or EOF, and stopping on single-line
/// whitespace delimiters so trailing same-line text is preserved.
fn scan_token_with_obs_fold_len(
    rest: &str,
    header_start: usize,
    base_offset: usize,
    enclosing_quote: Option<u8>,
    mut crossed_raw_newline: bool,
    quote_tracker: &mut EnclosingQuoteTracker<'_>,
) -> usize {
    let bytes = rest.as_bytes();
    let mut pos = 0;
    let mut last_token_end = 0;
    while pos < bytes.len() {
        let mut ws_end = pos;
        while ws_end < bytes.len() {
            if matches!(bytes[ws_end], b' ' | b'\t') {
                ws_end += 1;
            } else if bytes[ws_end..].starts_with(br"\t") {
                ws_end += 2;
            } else {
                break;
            }
        }
        if let Some(mut fold_len) = obs_fold_continuation_len(bytes, ws_end) {
            let mut after_fold = ws_end;
            loop {
                if matches!(bytes[after_fold], b'\r' | b'\n') {
                    crossed_raw_newline = true;
                }
                after_fold += fold_len;
                if let Some(next_fold) = obs_fold_continuation_len(bytes, after_fold) {
                    fold_len = next_fold;
                } else {
                    break;
                }
            }
            if after_fold >= bytes.len() {
                break;
            }
            if quote_tracker.is_enclosing_quote_close(
                enclosing_quote,
                crossed_raw_newline,
                base_offset + after_fold,
            ) {
                break;
            }
            let in_active_container = enclosing_quote.is_some() && !crossed_raw_newline;
            if !in_active_container
                && is_structural_closing_continuation(
                    quote_tracker.bytes,
                    bytes,
                    header_start,
                    base_offset,
                    after_fold,
                )
            {
                break;
            }
            let sub_len = scan_auth_header_value_len(
                &rest[after_fold..],
                base_offset + after_fold,
                enclosing_quote,
                crossed_raw_newline,
                true,
                quote_tracker,
            );
            if sub_len > 0 {
                return after_fold + sub_len;
            }
            break;
        }
        let b = bytes[pos];
        let in_active_container = enclosing_quote.is_some() && !crossed_raw_newline;
        if in_active_container {
            if b.is_ascii_whitespace() || enclosing_quote == Some(b) {
                break;
            }
        } else if is_token_delimiter(b) {
            break;
        }
        if b == b'\\' && matches!(bytes.get(pos + 1), Some(b'n' | b'r' | b't' | b'"' | b'\'')) {
            break;
        }
        pos += 1;
        last_token_end = pos;
    }
    last_token_end
}

/// Scans an unquoted `Authorization` header value (including single-token, quoted-token like
/// `Bearer "secret"`, multi-parameter schemes like `Digest`/`AWS4-HMAC-SHA256`/`Token token="..."`,
/// RFC 7230 `obs-fold` continuation lines, and non-standard schemes like `SSWS`/`Hawk`/`AWS`) to
/// a non-folded EOL or an unescaped enclosing JSON string quote/brace.
fn scan_auth_header_value_len(
    rest: &str,
    base_offset: usize,
    enclosing_quote: Option<u8>,
    mut crossed_raw_newline: bool,
    mut crossed_obs_fold: bool,
    quote_tracker: &mut EnclosingQuoteTracker<'_>,
) -> usize {
    let bytes = rest.as_bytes();
    let mut pos = 0;
    let mut in_param_quote: Option<u8> = None;
    let mut in_escaped_quote = false;
    let mut after_obs_fold = false;

    while pos < bytes.len() {
        if let Some(fold_len) = obs_fold_continuation_len(bytes, pos) {
            if matches!(bytes[pos], b'\r' | b'\n') {
                crossed_raw_newline = true;
            }
            crossed_obs_fold = true;
            pos += fold_len;
            after_obs_fold = true;
            continue;
        }
        let b = bytes[pos];
        if matches!(b, b'\r' | b'\n') {
            break;
        }
        if b == b'\\' {
            if matches!(bytes.get(pos + 1), Some(b'r' | b'n')) {
                break;
            }
            if matches!(bytes.get(pos + 1), Some(b'\r' | b'\n')) {
                if let Some(fold_len) = obs_fold_continuation_len(bytes, pos + 1) {
                    crossed_raw_newline = true;
                    crossed_obs_fold = true;
                    pos += 1 + fold_len;
                    after_obs_fold = true;
                    continue;
                }
                pos += 1;
                break;
            }
            if in_escaped_quote {
                if bytes[pos..].starts_with(br"\\\\") || bytes[pos..].starts_with(br#"\\\""#) {
                    pos += 4;
                    after_obs_fold = false;
                    continue;
                }
                if bytes[pos..].starts_with(br#"\""#) {
                    in_escaped_quote = false;
                    pos += 2;
                    after_obs_fold = false;
                    continue;
                }
            } else if in_param_quote.is_none() && bytes[pos..].starts_with(br#"\""#) {
                let mut back = pos;
                while back > 0 && matches!(bytes[back - 1], b' ' | b'\t') {
                    back -= 1;
                }
                if pos == 0 || after_obs_fold || (back > 0 && bytes[back - 1] == b'=') {
                    in_escaped_quote = true;
                    pos += 2;
                    after_obs_fold = false;
                    continue;
                }
            }
            if pos + 1 < bytes.len() {
                pos += 2;
                after_obs_fold = false;
                continue;
            }
        }
        if matches!(b, b'"' | b'\'')
            && in_param_quote != Some(b)
            && quote_tracker.is_enclosing_quote_close(
                enclosing_quote,
                crossed_raw_newline,
                base_offset + pos,
            )
        {
            break;
        }
        if let Some(q) = in_param_quote {
            if b == q {
                in_param_quote = None;
            }
            pos += 1;
            after_obs_fold = false;
            continue;
        }
        if matches!(b, b'"' | b'\'') {
            let mut back = pos;
            while back > 0 && matches!(bytes[back - 1], b' ' | b'\t') {
                back -= 1;
            }
            let starts_quoted_value =
                pos == 0 || after_obs_fold || (back > 0 && bytes[back - 1] == b'=');
            if starts_quoted_value && !in_escaped_quote {
                in_param_quote = Some(b);
                pos += 1;
                after_obs_fold = false;
                continue;
            }
            if in_escaped_quote || enclosing_quote.is_some_and(|q| q != b) || crossed_raw_newline {
                // Inside an open escaped-quoted value (`\"...\"`), an opposite-quote byte inside
                // a quoted container (e.g. `'` inside `"..."`), or a raw RFC 7230 `obs-fold`
                // continuation line, continue past mid-value bare quotes until EOL or container
                // close.
                pos += 1;
                continue;
            }
            break;
        }
        if b == b'}' && !in_escaped_quote && enclosing_quote.is_none() && !crossed_obs_fold {
            break;
        }
        if !matches!(b, b' ' | b'\t') {
            after_obs_fold = false;
        }
        pos += 1;
    }

    while pos > 0 && matches!(bytes[pos - 1], b' ' | b'\t') {
        pos -= 1;
    }
    pos
}

fn emit_quoted_auth_value(
    val_start: usize,
    val_end: usize,
    val: &str,
    spans: &mut Vec<RedactionSpan>,
) {
    if let Some(scheme_match) = AUTH_SCHEME_IN_VALUE_RE.find(val) {
        let cred_start = val_start + scheme_match.end();
        if cred_start < val_end {
            spans.push(RedactionSpan {
                start: cred_start,
                end: val_end,
                category: RedactionCategory::AuthorizationHeader,
            });
        }
    } else {
        spans.push(RedactionSpan {
            start: val_start,
            end: val_end,
            category: RedactionCategory::AuthorizationHeader,
        });
    }
}

pub(super) fn collect_authorization_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
    let bytes = input.as_bytes();

    // 1. Quoted Authorization header/JSON field values (single- and double-encoded JSON).
    for caps in AUTH_QUOTED_RE.captures_iter(input) {
        let Some(whole) = caps.get(0) else {
            continue;
        };
        if !matches!(bytes[whole.start()], b'"' | b'\'')
            && !is_valid_token_start(bytes, whole.start())
        {
            continue;
        }
        let Some(val_match) = caps.get(1).or_else(|| caps.get(2)).or_else(|| caps.get(3)) else {
            continue;
        };
        emit_quoted_auth_value(
            val_match.start(),
            val_match.end(),
            val_match.as_str(),
            spans,
        );
    }
    for caps in AUTH_ESCAPED_JSON_RE.captures_iter(input) {
        if let Some(val_match) = caps.get(1) {
            emit_quoted_auth_value(
                val_match.start(),
                val_match.end(),
                val_match.as_str(),
                spans,
            );
        }
    }

    // 2. Unquoted HTTP `Authorization:` / `Proxy-Authorization:` headers (preserving recognized
    //    scheme prefixes when present, redacting the full remainder to EOL/enclosing JSON
    //    delimiter, supporting RFC 9110 tab OWS and RFC 7230 obs-fold, and guarding against
    //    O(n^2) re-scanning on repeated prefixes via `last_covered_end`).
    let mut last_auth_covered_end = 0usize;
    let mut auth_quote_tracker = EnclosingQuoteTracker::new(bytes);
    for mat in AUTH_HEADER_PREFIX_RE.find_iter(input) {
        if mat.start() < last_auth_covered_end || !is_valid_token_start(bytes, mat.start()) {
            continue;
        }
        let rest = &input[mat.end()..];
        let first_byte = match rest.as_bytes().first() {
            Some(b) => *b,
            None => continue,
        };
        if matches!(first_byte, b'\r' | b'\n') {
            continue;
        }
        let has_obs_fold = mat.as_str().contains('\n') || mat.as_str().contains("\\n");
        let crossed_raw_nl = mat.as_str().contains(['\r', '\n']);
        let enclosing_quote = auth_quote_tracker.quote_at(mat.start());
        if matches!(first_byte, b'"' | b'\'') {
            if auth_quote_tracker.is_enclosing_quote_close(
                enclosing_quote,
                crossed_raw_nl,
                mat.end(),
            ) {
                continue;
            }
            if !has_obs_fold && quoted_value_closes_on_same_line(rest) {
                // Let `AUTH_QUOTED_RE` handle single-line `"Authorization": "val"` / `Authorization: "val"`.
                continue;
            }
        } else if !has_obs_fold && escaped_quoted_value_closes_on_same_line(rest) {
            continue;
        }
        if let Some(scheme_match) = AUTH_SCHEME_IN_VALUE_RE.find(rest) {
            let after_scheme = &rest[scheme_match.end()..];
            let cred_start = mat.end() + scheme_match.end();
            let scheme_crossed_raw_nl =
                crossed_raw_nl || scheme_match.as_str().contains(['\r', '\n']);
            let scheme_crossed_fold = has_obs_fold || contains_obs_fold(scheme_match.as_str());
            let len = scan_auth_header_value_len(
                after_scheme,
                cred_start,
                enclosing_quote,
                scheme_crossed_raw_nl,
                scheme_crossed_fold,
                &mut auth_quote_tracker,
            );
            if len > 0 {
                let span_end = cred_start + len;
                spans.push(RedactionSpan {
                    start: cred_start,
                    end: span_end,
                    category: RedactionCategory::AuthorizationHeader,
                });
                last_auth_covered_end = last_auth_covered_end.max(span_end);
            }
        } else {
            let len = scan_auth_header_value_len(
                rest,
                mat.end(),
                enclosing_quote,
                crossed_raw_nl,
                has_obs_fold,
                &mut auth_quote_tracker,
            );
            if len > 0 {
                let span_end = mat.end() + len;
                spans.push(RedactionSpan {
                    start: mat.end(),
                    end: span_end,
                    category: RedactionCategory::AuthorizationHeader,
                });
                last_auth_covered_end = last_auth_covered_end.max(span_end);
            }
        }
    }

    // 3. Additional sensitive API/auth headers (`X-Api-Key`, `X-Auth-Token`, `X-Amz-Security-Token`, etc.).
    for caps in SENSITIVE_HEADER_QUOTED_RE.captures_iter(input) {
        let Some(whole) = caps.get(0) else {
            continue;
        };
        if !matches!(bytes[whole.start()], b'"' | b'\'')
            && !is_valid_token_start(bytes, whole.start())
        {
            continue;
        }
        if let Some(val) = caps.get(1).or_else(|| caps.get(2)).or_else(|| caps.get(3)) {
            spans.push(RedactionSpan {
                start: val.start(),
                end: val.end(),
                category: RedactionCategory::AuthorizationHeader,
            });
        }
    }
    for caps in SENSITIVE_HEADER_ESCAPED_JSON_RE.captures_iter(input) {
        if let Some(val) = caps.get(1) {
            spans.push(RedactionSpan {
                start: val.start(),
                end: val.end(),
                category: RedactionCategory::AuthorizationHeader,
            });
        }
    }
    let mut last_sensitive_covered_end = 0usize;
    let mut sensitive_quote_tracker = EnclosingQuoteTracker::new(bytes);
    for mat in SENSITIVE_HEADER_UNQUOTED_RE.find_iter(input) {
        if mat.start() < last_sensitive_covered_end || !is_valid_token_start(bytes, mat.start()) {
            continue;
        }
        let rest = &input[mat.end()..];
        let first_byte = match rest.as_bytes().first() {
            Some(b) => *b,
            None => continue,
        };
        if matches!(first_byte, b'\r' | b'\n') {
            continue;
        }
        let has_obs_fold = mat.as_str().contains('\n') || mat.as_str().contains("\\n");
        let crossed_raw_nl = mat.as_str().contains(['\r', '\n']);
        let enclosing_quote = sensitive_quote_tracker.quote_at(mat.start());
        if matches!(first_byte, b'"' | b'\'') {
            if sensitive_quote_tracker.is_enclosing_quote_close(
                enclosing_quote,
                crossed_raw_nl,
                mat.end(),
            ) {
                continue;
            }
            if !has_obs_fold && quoted_value_closes_on_same_line(rest) {
                continue;
            }
        } else if !has_obs_fold && escaped_quoted_value_closes_on_same_line(rest) {
            continue;
        }
        let token_len =
            if has_obs_fold || matches!(first_byte, b'"' | b'\'') || rest.starts_with(r#"\""#) {
                scan_auth_header_value_len(
                    rest,
                    mat.end(),
                    enclosing_quote,
                    crossed_raw_nl,
                    has_obs_fold,
                    &mut sensitive_quote_tracker,
                )
            } else {
                scan_token_with_obs_fold_len(
                    rest,
                    mat.start(),
                    mat.end(),
                    enclosing_quote,
                    crossed_raw_nl,
                    &mut sensitive_quote_tracker,
                )
            };
        if token_len > 0 {
            let span_end = mat.end() + token_len;
            spans.push(RedactionSpan {
                start: mat.end(),
                end: span_end,
                category: RedactionCategory::AuthorizationHeader,
            });
            last_sensitive_covered_end = last_sensitive_covered_end.max(span_end);
        }
    }

    // 4. Standalone `Bearer <token>` (including RFC 9110 tab OWS `Bearer\t<tok>`, JSON-escaped
    //    `Bearer\\t<tok>`, and `obs-fold`).
    collect_standalone_bearer_spans(input, spans);

    // 5. Standalone `Basic <base64>` values.
    for caps in STANDALONE_BASIC_RE.captures_iter(input) {
        if let Some(whole) = caps.get(0)
            && is_valid_token_start(bytes, whole.start())
            && let Some(val) = caps.get(1)
        {
            spans.push(RedactionSpan {
                start: val.start(),
                end: val.end(),
                category: RedactionCategory::AuthorizationHeader,
            });
        }
    }
}

fn collect_standalone_bearer_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
    const BEARER: &[u8] = b"bearer";
    let bytes = input.as_bytes();
    let mut i = 0;

    while i + BEARER.len() < bytes.len() {
        if is_valid_token_start(bytes, i) && bytes[i..i + BEARER.len()].eq_ignore_ascii_case(BEARER)
        {
            let ows_len = consume_ows_len(bytes, i + BEARER.len());
            if ows_len == 0 {
                i += 1;
                continue;
            }
            let token_start = i + BEARER.len() + ows_len;
            let token_len = scan_token_len(&bytes[token_start..]);
            if token_len > 0 {
                let candidate = &input[token_start..token_start + token_len];
                let after = token_start + token_len;
                // Do not swallow a consecutive `Bearer` keyword in `Bearer \nBearer <tok>`.
                if candidate.eq_ignore_ascii_case("bearer") && consume_ows_len(bytes, after) > 0 {
                    i = token_start;
                    continue;
                }
                spans.push(RedactionSpan {
                    start: token_start,
                    end: after,
                    category: RedactionCategory::AuthorizationHeader,
                });
                i = after;
                continue;
            }
            i = token_start;
        } else {
            i += 1;
        }
    }
}
