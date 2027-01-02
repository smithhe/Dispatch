//! Structural JSON `extra_secrets` leak detection and compact fragment matching.

use serde_json::Value;

use super::Redactor;

impl Redactor {
    pub(super) fn has_structural_extra_secrets(&self) -> bool {
        self.extra_secrets
            .iter()
            .any(|s| !s.is_empty() && s.contains(['{', '}', '[', ']', '"', ':', ',']))
    }

    pub(super) fn parsed_json_extra_secrets(&self) -> Vec<Value> {
        let mut out = Vec::new();
        for secret in &self.extra_secrets {
            let s = secret.as_str();
            if s.trim_start().starts_with(['{', '['])
                && let Ok(val @ (Value::Object(_) | Value::Array(_))) =
                    serde_json::from_str::<Value>(s)
            {
                out.push(val);
            }
        }
        out
    }

    /// Returns `true` if a caller-supplied `extra_secret` containing JSON punctuation was NOT
    /// fully scrubbed by leaf/key redaction:
    /// - still appears in `serialized`, OR
    /// - matched `raw` or compact `serialized`/`parsed` JSON outside any individual JSON key or
    ///   scalar leaf (i.e. spans JSON syntax such as `"note": "opaque_secret"` whose whitespace
    ///   was normalized by `serde_json`), OR
    /// - parses as a JSON object/array whose canonical representation matches pre-redaction
    ///   `parsed` (catching blobs containing built-in sensitive keys whose leaf mutation would
    ///   otherwise mask a post-redaction match).
    pub(super) fn redacted_json_leaks_structural_extra(
        &self,
        raw: &str,
        parsed: &Value,
        serialized: &str,
    ) -> bool {
        if !self.has_structural_extra_secrets() {
            return false;
        }
        let mut canonical_parsed: Option<String> = None;
        let mut raw_scalar_spans: Option<Vec<(usize, usize)>> = None;
        let mut serialized_scalar_spans: Option<Vec<(usize, usize)>> = None;
        let mut parsed_scalar_spans: Option<Vec<(usize, usize)>> = None;
        for secret in &self.extra_secrets {
            let s = secret.as_str();
            if s.is_empty() || !s.contains(['{', '}', '[', ']', '"', ':', ',']) {
                continue;
            }
            if serialized.contains(s) {
                return true;
            }
            if s.trim_start().starts_with(['{', '['])
                && let Ok(secret_val @ (Value::Object(_) | Value::Array(_))) =
                    serde_json::from_str::<Value>(s)
                && let Ok(canonical_secret) = serde_json::to_string(&secret_val)
            {
                if serialized.contains(&canonical_secret) {
                    return true;
                }
                // Check canonical pre-redaction `parsed` only when `secret_val` was not already
                // replaced as a whole subtree inside `redact_json_inner`.
                let pre = canonical_parsed
                    .get_or_insert_with(|| serde_json::to_string(parsed).unwrap_or_default());
                if pre.contains(&canonical_secret)
                    && !json_value_contains_subtree(parsed, &secret_val)
                {
                    return true;
                }
            } else {
                if !raw.is_empty() && raw.contains(s) {
                    let spans = raw_scalar_spans
                        .get_or_insert_with(|| collect_raw_json_scalar_interior_spans(raw));
                    if raw_json_has_structural_match(raw, s, spans) {
                        return true;
                    }
                }
                for compact in compact_json_structural_candidates(s) {
                    if serialized.contains(&compact) {
                        let spans = serialized_scalar_spans.get_or_insert_with(|| {
                            collect_raw_json_scalar_interior_spans(serialized)
                        });
                        if raw_json_has_structural_match(serialized, &compact, spans) {
                            return true;
                        }
                    }
                    let pre = canonical_parsed
                        .get_or_insert_with(|| serde_json::to_string(parsed).unwrap_or_default());
                    if pre.contains(&compact) {
                        let spans = parsed_scalar_spans
                            .get_or_insert_with(|| collect_raw_json_scalar_interior_spans(pre));
                        if raw_json_has_structural_match(pre, &compact, spans) {
                            return true;
                        }
                    }
                }
            }
        }
        false
    }
}

fn json_value_contains_subtree(haystack: &Value, needle: &Value) -> bool {
    if haystack == needle {
        return true;
    }
    match haystack {
        Value::Array(items) => items
            .iter()
            .any(|item| json_value_contains_subtree(item, needle)),
        Value::Object(map) => map
            .values()
            .any(|val| json_value_contains_subtree(val, needle)),
        _ => false,
    }
}

/// Collects sorted, disjoint byte ranges for every JSON string-literal interior (strictly
/// between the opening and closing `"`) and JSON number token in `raw`.
fn collect_raw_json_scalar_interior_spans(raw: &str) -> Vec<(usize, usize)> {
    let bytes = raw.as_bytes();
    let mut spans = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                let start = i + 1;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\\' && i + 1 < bytes.len() {
                        i += 2;
                        continue;
                    }
                    if bytes[i] == b'"' {
                        spans.push((start, i));
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                i += 1;
                while i < bytes.len()
                    && matches!(bytes[i], b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-')
                {
                    i += 1;
                }
                spans.push((start, i));
            }
            _ => i += 1,
        }
    }
    spans
}

/// Normalizes a JSON string-literal interior slice (full or partial) to match
/// `serde_json::to_string`'s output: raw ASCII control bytes (`0x00..=0x1F`) are escaped first,
/// then valid JSON escapes (`\/`, `\uXXXX`, surrogate pairs, etc.) are canonicalized via
/// `serde_json` round-trip.
fn normalize_json_string_interior(interior: &str) -> String {
    let mut escaped = String::with_capacity(interior.len());
    for ch in interior.chars() {
        match ch {
            '\u{0008}' => escaped.push_str(r"\b"),
            '\u{000C}' => escaped.push_str(r"\f"),
            '\n' => escaped.push_str(r"\n"),
            '\r' => escaped.push_str(r"\r"),
            '\t' => escaped.push_str(r"\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write as _;
                let _ = write!(escaped, r"\u{:04x}", c as u32);
            }
            c => escaped.push(c),
        }
    }
    let quoted = format!("\"{escaped}\"");
    if let Ok(decoded) = serde_json::from_str::<String>(&quoted)
        && let Ok(canonical) = serde_json::to_string(&decoded)
        && let Some(inner) = canonical
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
    {
        return inner.to_string();
    }
    escaped.replace(r"\/", "/")
}

fn is_valid_json_non_string_token(token: &str, at_start: bool, at_end: bool) -> bool {
    if token.is_empty() {
        return true;
    }
    if token
        .bytes()
        .all(|b| matches!(b, b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E'))
    {
        return true;
    }
    for kw in ["true", "false", "null"] {
        if token == kw || (at_start && kw.ends_with(token)) || (at_end && kw.starts_with(token)) {
            return true;
        }
    }
    false
}

/// Produces valid compacted forms of a non-JSON structural `extra_secret` fragment by evaluating
/// both initial quote states (`in_string = false` and `in_string = true`), validating that quote
/// transitions and outside-string tokens sit on valid JSON syntax boundaries, dropping
/// insignificant JSON whitespace outside strings, and normalizing string interiors to match
/// `serde_json::to_string`.
fn compact_json_structural_candidates(s: &str) -> Vec<String> {
    fn try_compact(s: &str, starts_in_string: bool) -> Option<String> {
        let bytes = s.as_bytes();
        let mut out = String::with_capacity(s.len());
        let mut in_string = starts_in_string;
        let mut i = 0;
        let mut prev_non_ws: Option<u8> = None;

        while i < bytes.len() {
            if in_string {
                let seg_start = i;
                while i < bytes.len() {
                    if bytes[i] == b'\\' && i + 1 < bytes.len() {
                        i += 2;
                        continue;
                    }
                    if bytes[i] == b'"' {
                        break;
                    }
                    i += 1;
                }
                out.push_str(&normalize_json_string_interior(&s[seg_start..i]));
                if i < bytes.len() && bytes[i] == b'"' {
                    out.push('"');
                    i += 1;
                    in_string = false;
                    let next = skip_ascii_ws(bytes, i);
                    if next < bytes.len() && !matches!(bytes[next], b':' | b',' | b'}' | b']') {
                        return None;
                    }
                    prev_non_ws = Some(b'"');
                }
            } else {
                let b = bytes[i];
                if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
                    i += 1;
                    continue;
                }
                if b == b'"' {
                    if let Some(prev) = prev_non_ws
                        && !matches!(prev, b'{' | b'[' | b':' | b',')
                    {
                        return None;
                    }
                    out.push('"');
                    in_string = true;
                    i += 1;
                    prev_non_ws = Some(b'"');
                    continue;
                }
                if matches!(b, b'{' | b'}' | b'[' | b']' | b':' | b',') {
                    out.push(b as char);
                    prev_non_ws = Some(b);
                    i += 1;
                    continue;
                }
                if let Some(prev) = prev_non_ws
                    && !matches!(prev, b'[' | b':' | b',')
                {
                    return None;
                }
                let tok_start = i;
                while i < bytes.len()
                    && !matches!(
                        bytes[i],
                        b' ' | b'\t'
                            | b'\r'
                            | b'\n'
                            | b'"'
                            | b'{'
                            | b'}'
                            | b'['
                            | b']'
                            | b':'
                            | b','
                    )
                {
                    i += 1;
                }
                let tok = &s[tok_start..i];
                let at_start = prev_non_ws.is_none();
                let next = skip_ascii_ws(bytes, i);
                let at_end = next >= bytes.len();
                if !at_end && !matches!(bytes[next], b',' | b'}' | b']') {
                    return None;
                }
                if !is_valid_json_non_string_token(tok, at_start, at_end) {
                    return None;
                }
                out.push_str(tok);
                prev_non_ws = bytes.get(i - 1).copied();
            }
        }
        (!out.is_empty()).then_some(out)
    }

    let mut candidates = Vec::new();
    for starts_in_string in [false, true] {
        if let Some(compact) = try_compact(s, starts_in_string)
            && !candidates.contains(&compact)
        {
            candidates.push(compact);
        }
    }
    candidates
}

/// Returns `true` if ANY occurrence of `needle` in `raw` spans outside a single JSON string
/// interior or number token (meaning it matched across JSON structural syntax such as quotes,
/// colons, commas, or braces).
fn raw_json_has_structural_match(raw: &str, needle: &str, scalar_spans: &[(usize, usize)]) -> bool {
    let mut span_idx = 0;
    for (start, matched) in raw.match_indices(needle) {
        let end = start + matched.len();
        while span_idx < scalar_spans.len() && scalar_spans[span_idx].1 < end {
            span_idx += 1;
        }
        let contained_in_scalar = scalar_spans
            .get(span_idx)
            .is_some_and(|&(s, e)| s <= start && end <= e);
        if !contained_in_scalar {
            return true;
        }
    }
    false
}

fn skip_ascii_ws(bytes: &[u8], mut pos: usize) -> usize {
    while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
        pos += 1;
    }
    pos
}
