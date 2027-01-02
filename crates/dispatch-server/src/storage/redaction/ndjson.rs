//! Newline-delimited JSON (NDJSON) redaction with multiline raw-line and `obs-fold` preservation.

use std::collections::BTreeSet;

use serde_json::Value;

use super::cookies::COOKIE_HEADER_PREFIX_RE;
use super::headers::{AUTH_HEADER_PREFIX_RE, SENSITIVE_HEADER_UNQUOTED_RE};
use super::scanner::is_valid_token_start;
use super::{
    REDACTED_PLACEHOLDER, RedactionCategory, RedactionResult, RedactionSpan, Redactor, apply_spans,
};

impl Redactor {
    /// Redacts newline-delimited JSON (`application/x-ndjson` / `application/ndjson`).
    ///
    /// Lines that parse as JSON objects, arrays, or strings are scrubbed via structured JSON
    /// redaction ([`Self::redact_json_value`]) and re-serialized so duplicate keys and `\uXXXX`
    /// escape sequences cannot bypass redaction. Contiguous non-JSON lines are accumulated with
    /// their original line endings and passed together to [`Self::redact_str`] so multiline
    /// secrets (such as raw PEM blocks, HTTP `obs-fold` headers, or multiline `extra_secrets`)
    /// remain fully redacted.
    pub fn redact_ndjson_str(&self, input: &str) -> RedactionResult {
        let mut out = String::with_capacity(input.len());
        let mut raw_buf = String::new();
        let mut raw_extra_spans: Vec<RedactionSpan> = Vec::new();
        let mut total_count = 0usize;
        let mut categories = BTreeSet::new();

        // Pre-scan, sort, and merge byte ranges of any registered multiline `extra_secrets` so
        // per-line overlap detection runs in O(1) amortized time and lines spanned by a multiline
        // secret remain contiguous in `raw_buf`.
        let mut multiline_secret_ranges: Vec<(usize, usize)> = Vec::new();
        for secret in &self.extra_secrets {
            let needle = secret.as_str();
            if needle.contains('\n') {
                for (start, matched) in input.match_indices(needle) {
                    multiline_secret_ranges.push((start, start + matched.len()));
                }
            }
        }
        multiline_secret_ranges.sort_unstable_by_key(|&(start, end)| (start, end));
        let mut merged_ranges: Vec<(usize, usize)> =
            Vec::with_capacity(multiline_secret_ranges.len());
        for (start, end) in multiline_secret_ranges {
            if let Some((_, cur_end)) = merged_ranges.last_mut()
                && start <= *cur_end
            {
                if end > *cur_end {
                    *cur_end = end;
                }
            } else {
                merged_ranges.push((start, end));
            }
        }

        let flush_raw = |raw_buf: &mut String,
                         raw_extra_spans: &mut Vec<RedactionSpan>,
                         out: &mut String,
                         total_count: &mut usize,
                         categories: &mut BTreeSet<RedactionCategory>| {
            if raw_buf.is_empty() {
                raw_extra_spans.clear();
                return;
            }
            let mut spans = Vec::new();
            self.collect_all_spans(raw_buf, &mut spans);
            spans.append(raw_extra_spans);
            let res = apply_spans(raw_buf, spans);
            *total_count += res.redaction_count;
            categories.extend(res.redacted_categories);
            let scrubbed = String::from_utf8(res.redacted_bytes)
                .expect("redacting valid UTF-8 always yields valid UTF-8");
            out.push_str(&scrubbed);
            raw_buf.clear();
        };

        let mut seg_start = 0usize;
        let mut range_idx = 0usize;
        let mut raw_buf_in_foldable_header = false;
        for segment in input.split_inclusive('\n') {
            let seg_end = seg_start + segment.len();
            while range_idx < merged_ranges.len() && merged_ranges[range_idx].1 <= seg_start {
                range_idx += 1;
            }
            let overlapping_range = merged_ranges
                .get(range_idx)
                .copied()
                .filter(|&(s, e)| seg_start < e && seg_end > s);

            let (line, trailing) = match segment.strip_suffix("\r\n") {
                Some(stripped) => (stripped, "\r\n"),
                None => match segment.strip_suffix('\n') {
                    Some(stripped) => (stripped, "\n"),
                    None => (segment, ""),
                },
            };
            let line_start = seg_start;
            let line_end = seg_start + line.len();
            seg_start = seg_end;

            if let Some((range_start, range_end)) = overlapping_range {
                let raw_line_start = raw_buf.len();
                raw_buf.push_str(segment);
                raw_buf_in_foldable_header =
                    update_foldable_header_state(raw_buf_in_foldable_header, line);
                let fully_covered = line_start >= range_start && line_end <= range_end;
                if !fully_covered
                    && !line.trim().is_empty()
                    && matches!(
                        serde_json::from_str::<Value>(line),
                        Ok(Value::Object(_) | Value::Array(_) | Value::String(_))
                    )
                {
                    // A valid JSON line only partially overlaps a multiline extra secret:
                    // conservatively redact the entire overlapping line alongside the secret
                    // span so unrelated structured JSON credentials (`\uXXXX` keys, cookie
                    // maps, etc.) on the remainder of the line cannot leak when bypassing
                    // `redact_json_value`.
                    raw_extra_spans.push(RedactionSpan {
                        start: raw_line_start,
                        end: raw_line_start + line.len(),
                        category: RedactionCategory::ExtraSecret,
                    });
                }
            } else if !line.trim().is_empty()
                && let Ok(parsed @ (Value::Object(_) | Value::Array(_) | Value::String(_))) =
                    serde_json::from_str::<Value>(line)
            {
                if raw_buf_in_foldable_header
                    && line.starts_with([' ', '\t'])
                    && matches!(parsed, Value::String(_))
                {
                    let raw_line_start = raw_buf.len();
                    raw_buf.push_str(segment);
                    raw_buf_in_foldable_header =
                        update_foldable_header_state(raw_buf_in_foldable_header, line);
                    // Run structured JSON redaction on every indented JSON string routed to
                    // `raw_buf` so `\uXXXX`-escaped scalars and embedded JSON blobs cannot bypass
                    // JSON decoding when header scanners stop at the leading quote.
                    let (_, decoded_count, decoded_cats) = self.redact_json_value(&parsed);
                    if decoded_count > 0 {
                        let cat = decoded_cats
                            .iter()
                            .copied()
                            .next()
                            .unwrap_or(RedactionCategory::CloudCredential);
                        categories.extend(decoded_cats);
                        raw_extra_spans.push(RedactionSpan {
                            start: raw_line_start,
                            end: raw_line_start + line.len(),
                            category: cat,
                        });
                    }
                    continue;
                }
                flush_raw(
                    &mut raw_buf,
                    &mut raw_extra_spans,
                    &mut out,
                    &mut total_count,
                    &mut categories,
                );
                raw_buf_in_foldable_header = false;
                let (redacted_val, count, mut line_cats) = self.redact_json_value(&parsed);
                match serde_json::to_string(&redacted_val) {
                    Ok(serialized) => {
                        if self.redacted_json_leaks_structural_extra(line, &parsed, &serialized) {
                            self.collect_categories(line, &mut line_cats);
                            line_cats.insert(RedactionCategory::ExtraSecret);
                            total_count += count.max(1);
                            categories.extend(line_cats);
                            out.push_str(
                                &serde_json::to_string(REDACTED_PLACEHOLDER)
                                    .expect("serializing placeholder string"),
                            );
                        } else {
                            total_count += count;
                            categories.extend(line_cats);
                            out.push_str(&serialized);
                        }
                    }
                    Err(_) => {
                        let res = self.redact_str(line);
                        total_count += res.redaction_count;
                        categories.extend(res.redacted_categories);
                        let scrubbed = String::from_utf8(res.redacted_bytes)
                            .expect("redacting valid UTF-8 always yields valid UTF-8");
                        out.push_str(&scrubbed);
                    }
                }
                out.push_str(trailing);
            } else {
                raw_buf.push_str(segment);
                raw_buf_in_foldable_header =
                    update_foldable_header_state(raw_buf_in_foldable_header, line);
            }
        }

        flush_raw(
            &mut raw_buf,
            &mut raw_extra_spans,
            &mut out,
            &mut total_count,
            &mut categories,
        );

        RedactionResult {
            redacted_bytes: out.into_bytes(),
            redaction_count: total_count,
            redacted_categories: categories.into_iter().collect(),
        }
    }
}

fn update_foldable_header_state(currently_in_header: bool, line: &str) -> bool {
    if line.trim().is_empty() {
        return false;
    }
    if currently_in_header && line.starts_with([' ', '\t']) {
        return true;
    }
    let bytes = line.as_bytes();
    AUTH_HEADER_PREFIX_RE
        .find_iter(line)
        .chain(SENSITIVE_HEADER_UNQUOTED_RE.find_iter(line))
        .chain(COOKIE_HEADER_PREFIX_RE.find_iter(line))
        .any(|m| is_valid_token_start(bytes, m.start()))
}
