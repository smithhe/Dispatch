//! HTTP `Cookie` and `Set-Cookie` header and value-span redaction detectors.

use std::sync::LazyLock;

use regex::Regex;

use super::patterns::ESCAPED_JSON_VALUE_PATTERN;
use super::scanner::{
    EnclosingQuoteTracker, escaped_quoted_value_closes_on_same_line, is_valid_token_start,
    obs_fold_continuation_len, quoted_value_closes_on_same_line,
};
use super::{RedactionCategory, RedactionSpan};

static COOKIE_QUOTED_RE: LazyLock<Regex> = LazyLock::new(|| {
    let pattern = format!(
        r#"(?i)(?:"(set-cookie|cookie)"|'(set-cookie|cookie)'|(set-cookie|cookie))(?:[ \t]|\\t)*[:=](?:[ \t]|\\t)*(?:"((?:\\.|[^"\\\r\n])+)"|'((?:\\.|[^'\\\r\n])+)'|\\"{ESCAPED_JSON_VALUE_PATTERN}\\")"#
    );
    Regex::new(&pattern).expect("valid quoted cookie regex")
});

static COOKIE_ESCAPED_JSON_RE: LazyLock<Regex> = LazyLock::new(|| {
    let pattern =
        format!(r#"(?i)\\"(set-cookie|cookie)\\"[ \t]*:[ \t]*\\"{ESCAPED_JSON_VALUE_PATTERN}\\""#);
    Regex::new(&pattern).expect("valid double-encoded cookie regex")
});

pub(super) static COOKIE_HEADER_PREFIX_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)(set-cookie|cookie)(?:[ \t]|\\t)*:(?:[ \t]|\\t|\r?\n[ \t]+|(?:\\r\\n|\\n)(?:[ \t]|\\t)+)*",
    )
    .expect("valid cookie header prefix regex")
});

pub(super) fn collect_cookie_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
    let bytes = input.as_bytes();

    for caps in COOKIE_QUOTED_RE.captures_iter(input) {
        let Some(whole) = caps.get(0) else {
            continue;
        };
        if !matches!(bytes[whole.start()], b'"' | b'\'')
            && !is_valid_token_start(bytes, whole.start())
        {
            continue;
        }
        let name = caps
            .get(1)
            .or_else(|| caps.get(2))
            .or_else(|| caps.get(3))
            .map_or("", |m| m.as_str());
        let Some(val) = caps.get(4).or_else(|| caps.get(5)).or_else(|| caps.get(6)) else {
            continue;
        };
        collect_cookie_value_spans(
            val.as_str(),
            val.start(),
            name.eq_ignore_ascii_case("set-cookie"),
            spans,
        );
    }

    for caps in COOKIE_ESCAPED_JSON_RE.captures_iter(input) {
        let name = caps.get(1).map_or("", |m| m.as_str());
        let Some(val) = caps.get(2) else {
            continue;
        };
        collect_cookie_value_spans(
            val.as_str(),
            val.start(),
            name.eq_ignore_ascii_case("set-cookie"),
            spans,
        );
    }

    let mut last_cookie_covered_end = 0usize;
    let mut cookie_quote_tracker = EnclosingQuoteTracker::new(bytes);
    for caps in COOKIE_HEADER_PREFIX_RE.captures_iter(input) {
        let Some(whole) = caps.get(0) else {
            continue;
        };
        if whole.start() < last_cookie_covered_end || !is_valid_token_start(bytes, whole.start()) {
            continue;
        }
        let name = caps.get(1).map_or("", |m| m.as_str());
        let rest = &input[whole.end()..];
        let Some(&first_byte) = rest.as_bytes().first() else {
            continue;
        };
        if matches!(first_byte, b'\r' | b'\n') {
            continue;
        }
        let has_obs_fold = whole.as_str().contains('\n') || whole.as_str().contains("\\n");
        let crossed_raw_nl = whole.as_str().contains(['\r', '\n']);
        let enclosing_quote = cookie_quote_tracker.quote_at(whole.start());
        if !has_obs_fold
            && (quoted_value_closes_on_same_line(rest)
                || escaped_quoted_value_closes_on_same_line(rest))
        {
            // Let `COOKIE_QUOTED_RE` handle single-line `"cookie": "sid=..."` / `cookie: \"sid=...\"` wrappers.
            continue;
        }
        if cookie_quote_tracker.is_enclosing_quote_close(
            enclosing_quote,
            crossed_raw_nl,
            whole.end(),
        ) {
            continue;
        }
        let line_end = find_cookie_header_end(
            rest,
            whole.end(),
            enclosing_quote,
            crossed_raw_nl,
            &mut cookie_quote_tracker,
        );
        if line_end == 0 {
            continue;
        }
        let slice = &rest[..line_end];
        let (walk_slice, walk_offset) = if let Some(inner) =
            slice.strip_prefix('"').and_then(|s| s.strip_suffix('"'))
        {
            (inner, whole.end() + 1)
        } else if let Some(inner) = slice.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
            (inner, whole.end() + 1)
        } else if let Some(inner) = slice
            .strip_prefix("\\\"")
            .and_then(|s| s.strip_suffix("\\\""))
        {
            (inner, whole.end() + 2)
        } else {
            (slice, whole.end())
        };
        collect_cookie_value_spans(
            walk_slice,
            walk_offset,
            name.eq_ignore_ascii_case("set-cookie"),
            spans,
        );
        last_cookie_covered_end = last_cookie_covered_end.max(whole.end() + line_end);
    }
}

/// Finds the end of an unquoted `Cookie:` / `Set-Cookie:` header line while preserving RFC 6265
/// §4.1.1 quoted cookie values (`name="val"`), RFC 7230 `obs-fold` continuations, and valid
/// unquoted cookie-octets (including `,`, `)`, `'`, `<`, `>`, `}`), stopping cleanly at a
/// non-folded raw or JSON-escaped `\r`/`\n` or an unescaped enclosing JSON string quote.
fn find_cookie_header_end(
    raw_val: &str,
    base_offset: usize,
    enclosing_quote: Option<u8>,
    mut crossed_raw_newline: bool,
    quote_tracker: &mut EnclosingQuoteTracker<'_>,
) -> usize {
    let bytes = raw_val.as_bytes();
    let mut pos = 0;
    let mut in_raw_quote = false;
    let mut in_escaped_quote = false;
    let mut after_obs_fold = false;

    while pos < bytes.len() {
        if let Some(fold_len) = obs_fold_continuation_len(bytes, pos) {
            if matches!(bytes[pos], b'\r' | b'\n') {
                crossed_raw_newline = true;
            }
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
            } else if !in_raw_quote && bytes[pos..].starts_with(br#"\""#) {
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
            && !(in_raw_quote && b == b'"')
            && quote_tracker.is_enclosing_quote_close(
                enclosing_quote,
                crossed_raw_newline,
                base_offset + pos,
            )
        {
            break;
        }
        if in_raw_quote {
            if b == b'"' {
                in_raw_quote = false;
            }
            pos += 1;
            after_obs_fold = false;
            continue;
        }
        if b == b'"' {
            let mut back = pos;
            while back > 0 && matches!(bytes[back - 1], b' ' | b'\t') {
                back -= 1;
            }
            let starts_quoted_value =
                pos == 0 || after_obs_fold || (back > 0 && bytes[back - 1] == b'=');
            if starts_quoted_value && !in_escaped_quote {
                in_raw_quote = true;
                pos += 1;
                after_obs_fold = false;
                continue;
            }
            if in_escaped_quote || enclosing_quote == Some(b'\'') || crossed_raw_newline {
                pos += 1;
                continue;
            }
            break;
        }
        if !matches!(b, b' ' | b'\t') {
            after_obs_fold = false;
        }
        pos += 1;
    }
    pos
}

fn scan_cookie_segment_len(rest: &[u8]) -> usize {
    let mut len = 0;
    while len < rest.len() && rest[len] != b';' {
        len += 1;
    }
    while len > 0 && matches!(rest[len - 1], b' ' | b'\t') {
        len -= 1;
    }
    len
}

fn is_http_weekday_before_comma(bytes: &[u8], comma_pos: usize) -> bool {
    if comma_pos < 3 {
        return false;
    }
    let slice = &bytes[comma_pos - 3..comma_pos];
    matches!(
        slice.to_ascii_lowercase().as_slice(),
        b"mon" | b"tue" | b"wed" | b"thu" | b"fri" | b"sat" | b"sun"
    )
}

fn skip_cookie_ows(bytes: &[u8], mut pos: usize) -> usize {
    while pos < bytes.len() {
        if let Some(fold_len) = obs_fold_continuation_len(bytes, pos) {
            pos += fold_len;
        } else if matches!(bytes[pos], b' ' | b'\t') {
            pos += 1;
        } else if bytes[pos..].starts_with(br"\t") {
            pos += 2;
        } else {
            break;
        }
    }
    pos
}

/// Checks whether bytes starting immediately after a `,` look like the start of a combined
/// `Set-Cookie` pair (`<cookie-name>=...`), allowing optional leading horizontal whitespace and
/// RFC 7230 `obs-fold` continuations.
fn looks_like_combined_set_cookie_start(bytes: &[u8], after_comma: usize) -> bool {
    let mut i = skip_cookie_ows(bytes, after_comma);
    let name_start = i;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'=' {
            return i > name_start;
        }
        if b == b';' || b == b',' || b.is_ascii_whitespace() {
            return false;
        }
        i += 1;
    }
    false
}

/// Scans an unquoted `Set-Cookie` value up to `;` or a `, <name>=` boundary that starts a
/// comma-combined second `Set-Cookie` header.
fn scan_set_cookie_value_len(rest: &[u8]) -> usize {
    let mut len = 0;
    while len < rest.len() {
        if rest[len] == b';' {
            break;
        }
        if rest[len] == b',' && looks_like_combined_set_cookie_start(rest, len + 1) {
            break;
        }
        len += 1;
    }
    while len > 0 && matches!(rest[len - 1], b' ' | b'\t') {
        len -= 1;
    }
    len
}

/// Walks a `Cookie` or `Set-Cookie` header value, redacting both unquoted values (to `;`,
/// skipping optional spaces after `=`) and RFC 6265 §4.1.1 quoted values (including `\"...\"`
/// inside single-encoded JSON and `\\\"...\\\"` inside double-encoded JSON), nameless cookie
/// segments, and comma-combined `Set-Cookie` entries while keeping cookie names and `Set-Cookie`
/// attributes (`Expires=<day>, <date>`, `Path`, `HttpOnly`, etc.) intact.
pub(super) fn collect_cookie_value_spans(
    header_val: &str,
    base_offset: usize,
    is_set_cookie: bool,
    spans: &mut Vec<RedactionSpan>,
) {
    let bytes = header_val.as_bytes();
    let mut pos = 0;
    let mut pair_idx = 0usize;

    while pos < bytes.len() {
        // Skip leading whitespace / JSON `\t` / `obs-fold` before cookie name or attribute.
        pos = skip_cookie_ows(bytes, pos);
        if pos >= bytes.len() {
            break;
        }

        // In `Set-Cookie`, attributes follow the first `;` until either EOF or a `, <name>=`
        // separator introducing a comma-combined second `Set-Cookie` entry (distinguishing
        // `Expires=Wed, 21 Oct ...` weekday commas from combined headers).
        if is_set_cookie && pair_idx > 0 {
            let attr_start = pos;
            let is_expires = bytes[attr_start..]
                .get(..8)
                .is_some_and(|p| p.eq_ignore_ascii_case(b"expires="));
            let mut skipped_expires_comma = false;
            let mut found_next_cookie = false;
            while pos < bytes.len() {
                if bytes[pos] == b';' {
                    pos += 1;
                    break;
                }
                if bytes[pos] == b',' {
                    if is_expires
                        && !skipped_expires_comma
                        && is_http_weekday_before_comma(bytes, pos)
                    {
                        skipped_expires_comma = true;
                        pos += 1;
                        continue;
                    }
                    if looks_like_combined_set_cookie_start(bytes, pos + 1) {
                        pos += 1;
                        pair_idx = 0;
                        found_next_cookie = true;
                        break;
                    }
                }
                pos += 1;
            }
            if !found_next_cookie {
                pair_idx += 1;
            }
            continue;
        }

        // Scan until `=` or `;` (or `, <name>=` when `is_set_cookie`).
        let name_start = pos;
        let mut eq_pos = None;
        while pos < bytes.len() && bytes[pos] != b';' {
            if is_set_cookie
                && bytes[pos] == b','
                && looks_like_combined_set_cookie_start(bytes, pos + 1)
            {
                break;
            }
            if bytes[pos] == b'=' {
                eq_pos = Some(pos);
                break;
            }
            pos += 1;
        }

        if let Some(eq) = eq_pos {
            let val_start = skip_cookie_ows(bytes, eq + 1);
            if val_start < bytes.len() {
                if bytes[val_start..].starts_with(br#"\\\""#) {
                    // Double-encoded JSON RFC 6265 quoted cookie value (`name=\\\"secret\\\"`).
                    let inner_start = val_start + 4;
                    let mut cur = inner_start;
                    while cur < bytes.len() {
                        if bytes[cur..].starts_with(br"\\\\\\\\") {
                            cur += 8;
                            continue;
                        }
                        if bytes[cur..].starts_with(br#"\\\\\\\""#) {
                            cur += 8;
                            continue;
                        }
                        if bytes[cur..].starts_with(br"\\\\") {
                            cur += 4;
                            continue;
                        }
                        if bytes[cur..].starts_with(br#"\\\""#) {
                            break;
                        }
                        if bytes[cur] == b'\\' && cur + 1 < bytes.len() {
                            cur += 2;
                            continue;
                        }
                        cur += 1;
                    }
                    if cur > inner_start {
                        spans.push(RedactionSpan {
                            start: base_offset + inner_start,
                            end: base_offset + cur,
                            category: RedactionCategory::CookieHeader,
                        });
                    }
                    pos = if bytes[cur..].starts_with(br#"\\\""#) {
                        cur + 4
                    } else {
                        cur
                    };
                } else if bytes[val_start..].starts_with(br#"\""#) {
                    // Single-encoded JSON RFC 6265 quoted cookie value (`name=\"secret\"`).
                    let inner_start = val_start + 2;
                    let mut cur = inner_start;
                    while cur < bytes.len() {
                        if bytes[cur..].starts_with(br"\\\\") {
                            cur += 4;
                            continue;
                        }
                        if bytes[cur..].starts_with(br#"\\\""#) {
                            cur += 4;
                            continue;
                        }
                        if bytes[cur..].starts_with(br"\\") {
                            cur += 2;
                            continue;
                        }
                        if bytes[cur..].starts_with(br#"\""#) {
                            break;
                        }
                        if bytes[cur] == b'\\' && cur + 1 < bytes.len() {
                            cur += 2;
                            continue;
                        }
                        cur += 1;
                    }
                    if cur > inner_start {
                        spans.push(RedactionSpan {
                            start: base_offset + inner_start,
                            end: base_offset + cur,
                            category: RedactionCategory::CookieHeader,
                        });
                    }
                    pos = if bytes[cur..].starts_with(br#"\""#) {
                        cur + 2
                    } else {
                        cur
                    };
                } else if matches!(bytes[val_start], b'"' | b'\'') {
                    // Raw RFC 6265 quoted cookie value (`name="secret"` or `name='secret'`).
                    let quote = bytes[val_start];
                    let inner_start = val_start + 1;
                    let mut cur = inner_start;
                    while cur < bytes.len() {
                        if bytes[cur] == b'\\' && cur + 1 < bytes.len() {
                            cur += 2;
                            continue;
                        }
                        if bytes[cur] == quote {
                            break;
                        }
                        cur += 1;
                    }
                    if cur > inner_start {
                        spans.push(RedactionSpan {
                            start: base_offset + inner_start,
                            end: base_offset + cur,
                            category: RedactionCategory::CookieHeader,
                        });
                    }
                    pos = if cur < bytes.len() && bytes[cur] == quote {
                        cur + 1
                    } else {
                        cur
                    };
                } else {
                    // Standard unquoted cookie value: consume to `;` (or `, <name>=` for
                    // comma-combined `Set-Cookie`), preserving valid cookie-octets such as
                    // `,`, `)`, `'`, `<`, `>`, and `}`.
                    let val_len = if is_set_cookie {
                        scan_set_cookie_value_len(&bytes[val_start..])
                    } else {
                        scan_cookie_segment_len(&bytes[val_start..])
                    };
                    if val_len > 0 {
                        spans.push(RedactionSpan {
                            start: base_offset + val_start,
                            end: base_offset + val_start + val_len,
                            category: RedactionCategory::CookieHeader,
                        });
                    }
                    pos = val_start + val_len;
                }
            } else {
                pos = val_start;
            }
        } else if !is_set_cookie || pair_idx == 0 {
            let token_len = if is_set_cookie {
                scan_set_cookie_value_len(&bytes[name_start..])
            } else {
                scan_cookie_segment_len(&bytes[name_start..])
            };
            if token_len > 0 {
                spans.push(RedactionSpan {
                    start: base_offset + name_start,
                    end: base_offset + name_start + token_len,
                    category: RedactionCategory::CookieHeader,
                });
            }
            pos = name_start + token_len;
        }

        // Advance past OWS/`obs-fold`; consume `;` or comma-combined `Set-Cookie` delimiter when
        // present, otherwise continue parsing any remaining folded continuation after a quoted
        // cookie value instead of discarding bytes until `;`.
        pos = skip_cookie_ows(bytes, pos);
        if pos >= bytes.len() {
            break;
        }
        if bytes[pos] == b';' {
            pos += 1;
            pair_idx += 1;
        } else if is_set_cookie
            && bytes[pos] == b','
            && looks_like_combined_set_cookie_start(bytes, pos + 1)
        {
            pos += 1;
            pair_idx = 0;
        } else if pos == name_start {
            pos += 1;
        }
    }
}
