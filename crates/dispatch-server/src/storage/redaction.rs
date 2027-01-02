//! Mandatory, deterministic secret and token redaction pipeline for Dispatch artifacts.
//!
//! Every text/log/JSON artifact passes through [`Redactor`] **before** SHA-256 hashing or upload
//! to private object storage, and before any diagnostic metadata or backend error is logged.
//!
//! All detectors operate on the original input text and emit byte spans that are merged before a
//! single replacement pass. Span merging prevents partial-prefix `[REDACTED]` suffix collisions
//! (for example `Bearer lin_oauth_abc.def.ghi` or `https://user:ghp_secret@host`), guarantees
//! linear-time execution, and makes re-redaction of already-scrubbed content idempotent.

use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::LazyLock;

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use zeroize::Zeroizing;

/// Canonical replacement marker substituted for every detected secret span.
pub const REDACTED_PLACEHOLDER: &str = "[REDACTED]";

/// Maximum nested recursion depth when parsing and redacting JSON embedded inside JSON strings.
const MAX_EMBEDDED_JSON_DEPTH: usize = 4;

/// Categories of sensitive credentials detected and scrubbed by [`Redactor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RedactionCategory {
    ExtraSecret,
    AuthorizationHeader,
    CookieHeader,
    DispatchToken,
    LinearToken,
    GitHubToken,
    ProviderApiKey,
    CloudCredential,
    Jwt,
    PemPrivateKey,
    UrlUserinfo,
    SensitiveQueryParam,
}

/// Errors returned when raw bytes cannot be safely inspected for text redaction.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum RedactionError {
    #[error("payload is not valid UTF-8 and cannot be safely redacted as text")]
    InvalidUtf8,
}

/// Output of running [`Redactor`] on an artifact payload.
///
/// [`fmt::Debug`] intentionally omits payload bytes so callers cannot accidentally flood logs.
#[derive(Clone, PartialEq, Eq)]
pub struct RedactionResult {
    pub redacted_bytes: Vec<u8>,
    pub redaction_count: usize,
    pub redacted_categories: Vec<RedactionCategory>,
}

impl RedactionResult {
    /// Returns the redacted bytes viewed as UTF-8 text.
    pub fn redacted_str(&self) -> Result<&str, std::str::Utf8Error> {
        std::str::from_utf8(&self.redacted_bytes)
    }
}

impl fmt::Debug for RedactionResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedactionResult")
            .field("redacted_bytes_len", &self.redacted_bytes.len())
            .field("redaction_count", &self.redaction_count)
            .field("redacted_categories", &self.redacted_categories)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RedactionSpan {
    start: usize,
    end: usize,
    category: RedactionCategory,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SensitiveJsonField {
    Authorization,
    SensitiveHeader,
    Cookie { is_set_cookie: bool },
    CookieEntryList,
    CookieArrayItem,
    CookieEntryValue,
    CloudCredential,
}

/// Deterministic secret/token redactor with optional caller-supplied extra secrets.
///
/// Extra secrets are stored in [`Zeroizing`] buffers and never printed in [`fmt::Debug`].
#[derive(Clone, Default)]
pub struct Redactor {
    extra_secrets: Vec<Zeroizing<String>>,
}

impl fmt::Debug for Redactor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Redactor")
            .field("extra_secrets_count", &self.extra_secrets.len())
            .finish()
    }
}

impl Redactor {
    /// Creates a redactor with all built-in credential detectors enabled.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a redactor with built-in detectors plus caller-supplied raw secret strings.
    pub fn with_extra_secrets<I, S>(secrets: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut redactor = Self::new();
        for secret in secrets {
            redactor.push_extra_secret(secret);
        }
        redactor
    }

    /// Registers an additional raw secret value to scrub verbatim from any redacted payload.
    pub fn push_extra_secret(&mut self, secret: impl Into<String>) {
        let raw = Zeroizing::new(secret.into());
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed == REDACTED_PLACEHOLDER {
            return;
        }
        let candidate = Zeroizing::new(trimmed.to_string());
        if !self
            .extra_secrets
            .iter()
            .any(|existing| existing.as_str() == candidate.as_str())
        {
            self.extra_secrets.push(candidate);
        }
    }

    /// Runs the mandatory secret/token redaction pipeline on UTF-8 text.
    pub fn redact_str(&self, input: &str) -> RedactionResult {
        let mut spans = Vec::new();
        self.collect_all_spans(input, &mut spans);
        apply_spans(input, spans)
    }

    fn collect_all_spans(&self, input: &str, spans: &mut Vec<RedactionSpan>) {
        collect_extra_secret_spans(input, &self.extra_secrets, spans);
        collect_pem_private_key_spans(input, spans);
        collect_authorization_spans(input, spans);
        collect_cookie_spans(input, spans);
        collect_prefixed_token_spans(input, spans);
        collect_cloud_credential_spans(input, spans);
        collect_jwt_spans(input, spans);
        collect_url_userinfo_spans(input, spans);
        collect_sensitive_query_param_spans(input, spans);
    }

    /// Validates that `bytes` is UTF-8 and runs [`Self::redact_str`], failing closed on invalid
    /// UTF-8 so uninspectable binary payloads can never silently bypass text redaction.
    pub fn redact_utf8_bytes(&self, bytes: &[u8]) -> Result<RedactionResult, RedactionError> {
        let text = std::str::from_utf8(bytes).map_err(|_| RedactionError::InvalidUtf8)?;
        Ok(self.redact_str(text))
    }

    /// Parses and redacts a JSON document using key-aware structured redaction
    /// ([`Self::redact_json_value`]), always serializing the redacted [`Value`] tree so duplicate
    /// JSON keys collapsed during parsing can never leak raw bytes, and falling back to
    /// [`Self::redact_str`] if the payload is not valid JSON.
    pub fn redact_json_str(&self, input: &str) -> RedactionResult {
        match serde_json::from_str::<Value>(input) {
            Ok(parsed) => {
                let (redacted_val, count, mut categories) = self.redact_json_value(&parsed);
                match serde_json::to_string(&redacted_val) {
                    Ok(serialized) => {
                        if self.redacted_json_leaks_structural_extra(input, &parsed, &serialized) {
                            self.collect_categories(input, &mut categories);
                            categories.insert(RedactionCategory::ExtraSecret);
                            let placeholder = serde_json::to_string(REDACTED_PLACEHOLDER)
                                .expect("serializing placeholder string");
                            return RedactionResult {
                                redacted_bytes: placeholder.into_bytes(),
                                redaction_count: count.max(1),
                                redacted_categories: categories.into_iter().collect(),
                            };
                        }
                        RedactionResult {
                            redacted_bytes: serialized.into_bytes(),
                            redaction_count: count,
                            redacted_categories: categories.into_iter().collect(),
                        }
                    }
                    Err(_) => self.redact_str(input),
                }
            }
            Err(_) => self.redact_str(input),
        }
    }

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

    /// Recursively redacts all keys and string leaves inside a JSON value while preserving object
    /// field-name context so structured headers and credential fields (for example
    /// `{"Authorization": "opaque_tok"}`, `{"Cookie": "sid=..."}`, `{"client_secret": "..."}`)
    /// are always scrubbed before metadata persistence or diagnostic logging.
    pub fn redact_json_value(&self, value: &Value) -> (Value, usize, BTreeSet<RedactionCategory>) {
        let mut total_count = 0;
        let mut categories = BTreeSet::new();
        let json_extra_values = self.parsed_json_extra_secrets();
        let redacted = self.redact_json_inner(
            value,
            None,
            0,
            &json_extra_values,
            &mut total_count,
            &mut categories,
        );
        if matches!(redacted, Value::Object(_) | Value::Array(_))
            && self.has_structural_extra_secrets()
            && let Ok(serialized) = serde_json::to_string(&redacted)
            && self.redacted_json_leaks_structural_extra("", value, &serialized)
        {
            categories.insert(RedactionCategory::ExtraSecret);
            return (
                Value::String(REDACTED_PLACEHOLDER.to_string()),
                total_count.max(1),
                categories,
            );
        }
        (redacted, total_count, categories)
    }

    fn has_structural_extra_secrets(&self) -> bool {
        self.extra_secrets
            .iter()
            .any(|s| !s.is_empty() && s.contains(['{', '}', '[', ']', '"', ':', ',']))
    }

    fn parsed_json_extra_secrets(&self) -> Vec<Value> {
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
    fn redacted_json_leaks_structural_extra(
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

    fn redact_json_inner(
        &self,
        value: &Value,
        field_context: Option<SensitiveJsonField>,
        depth: usize,
        json_extra_values: &[Value],
        total_count: &mut usize,
        categories: &mut BTreeSet<RedactionCategory>,
    ) -> Value {
        if !json_extra_values.is_empty()
            && matches!(value, Value::Object(_) | Value::Array(_))
            && json_extra_values
                .iter()
                .any(|secret_val| value == secret_val)
        {
            *total_count += 1;
            categories.insert(RedactionCategory::ExtraSecret);
            return Value::String(REDACTED_PLACEHOLDER.to_string());
        }
        match value {
            Value::String(text) => {
                let scrubbed = self.redact_json_string(
                    text,
                    field_context,
                    depth,
                    json_extra_values,
                    total_count,
                    categories,
                );
                Value::String(scrubbed)
            }
            Value::Array(items) => {
                let item_ctx = match field_context {
                    Some(SensitiveJsonField::CookieEntryList) => {
                        Some(SensitiveJsonField::CookieArrayItem)
                    }
                    other => other,
                };
                Value::Array(
                    items
                        .iter()
                        .map(|item| {
                            self.redact_json_inner(
                                item,
                                item_ctx,
                                depth,
                                json_extra_values,
                                total_count,
                                categories,
                            )
                        })
                        .collect(),
                )
            }
            Value::Object(map) => {
                // Detect HAR-style header/kv objects such as `{"name": "Authorization", "value": "..."}`,
                // checking all `name`/`key`/`header` fields rather than stopping at the first key.
                let har_ctx = map.iter().find_map(|(k, v)| {
                    if matches!(
                        k.trim().to_ascii_lowercase().as_str(),
                        "name" | "key" | "header"
                    ) {
                        v.as_str().and_then(classify_sensitive_json_key)
                    } else {
                        None
                    }
                });

                // Detect HAR 1.2 / browser cookie entry objects (`{"name": "sid", "value": "...", ...}`)
                // ONLY inside arrays under a `"cookies"` container AND only when every `(key, value)`
                // pair matches the strict cookie metadata schema (name + expected JSON value type).
                // Direct `"cookies": { ... }` objects or array entries with non-metadata fields/types
                // are treated as cookie maps/containers so sibling cookies never lose redaction.
                let in_cookie_container = matches!(
                    field_context,
                    Some(SensitiveJsonField::CookieEntryList | SensitiveJsonField::CookieArrayItem)
                );
                let is_har_cookie_entry = field_context
                    == Some(SensitiveJsonField::CookieArrayItem)
                    && map.iter().any(|(k, v)| {
                        matches!(k.trim().to_ascii_lowercase().as_str(), "name" | "key")
                            && v.is_string()
                    })
                    && map.iter().any(|(k, _)| {
                        matches!(k.trim().to_ascii_lowercase().as_str(), "value" | "values")
                    })
                    && map.iter().all(|(k, v)| is_har_cookie_metadata_field(k, v));

                Value::Object(
                    map.iter()
                        .map(|(k, v)| {
                            let key_res = self.redact_str(k);
                            *total_count += key_res.redaction_count;
                            categories.extend(key_res.redacted_categories.iter().copied());
                            let scrubbed_key = String::from_utf8(key_res.redacted_bytes)
                                .expect("redacting valid UTF-8 always yields valid UTF-8");
                            let lower_k = k.trim().to_ascii_lowercase();
                            let is_har_value = matches!(lower_k.as_str(), "value" | "values");
                            let direct_ctx = classify_sensitive_json_key(k).filter(|ctx| {
                                !(*ctx == SensitiveJsonField::CloudCredential
                                    && v.as_str().is_some_and(|s| is_unix_pwd_path(k, s)))
                            });
                            let child_ctx = if in_cookie_container {
                                if is_har_cookie_entry {
                                    if is_har_value {
                                        Some(SensitiveJsonField::CookieEntryValue)
                                    } else {
                                        direct_ctx
                                    }
                                } else if matches!(v, Value::Object(_) | Value::Array(_)) {
                                    direct_ctx.or(Some(SensitiveJsonField::CookieEntryList))
                                } else {
                                    direct_ctx.or(Some(SensitiveJsonField::CookieEntryValue))
                                }
                            } else {
                                direct_ctx
                                    .or(if is_har_value { har_ctx } else { None })
                                    .or(field_context)
                            };
                            let scrubbed_val = self.redact_json_inner(
                                v,
                                child_ctx,
                                depth,
                                json_extra_values,
                                total_count,
                                categories,
                            );
                            (scrubbed_key, scrubbed_val)
                        })
                        .collect(),
                )
            }
            Value::Number(num) => {
                let num_str = num.to_string();
                let matches_extra = self
                    .extra_secrets
                    .iter()
                    .any(|secret| !secret.is_empty() && num_str.contains(secret.as_str()));
                let sensitive_cat = match field_context {
                    Some(SensitiveJsonField::CloudCredential) => {
                        Some(RedactionCategory::CloudCredential)
                    }
                    Some(
                        SensitiveJsonField::Authorization | SensitiveJsonField::SensitiveHeader,
                    ) => Some(RedactionCategory::AuthorizationHeader),
                    Some(
                        SensitiveJsonField::Cookie { .. }
                        | SensitiveJsonField::CookieEntryList
                        | SensitiveJsonField::CookieArrayItem
                        | SensitiveJsonField::CookieEntryValue,
                    ) => Some(RedactionCategory::CookieHeader),
                    None => None,
                };
                if sensitive_cat.is_some() || matches_extra {
                    *total_count += 1;
                    if let Some(cat) = sensitive_cat {
                        categories.insert(cat);
                    }
                    if matches_extra {
                        categories.insert(RedactionCategory::ExtraSecret);
                    }
                    Value::String(REDACTED_PLACEHOLDER.to_string())
                } else {
                    Value::Number(num.clone())
                }
            }
            Value::Bool(b) => Value::Bool(*b),
            Value::Null => Value::Null,
        }
    }

    fn collect_categories(&self, text: &str, categories: &mut BTreeSet<RedactionCategory>) {
        let mut spans = Vec::new();
        self.collect_all_spans(text, &mut spans);
        for span in spans {
            if span.start < span.end
                && span.end <= text.len()
                && text.is_char_boundary(span.start)
                && text.is_char_boundary(span.end)
                && &text[span.start..span.end] != REDACTED_PLACEHOLDER
            {
                categories.insert(span.category);
            }
        }
    }

    fn redact_json_string(
        &self,
        text: &str,
        field_context: Option<SensitiveJsonField>,
        depth: usize,
        json_extra_values: &[Value],
        total_count: &mut usize,
        categories: &mut BTreeSet<RedactionCategory>,
    ) -> String {
        match field_context {
            None => {
                if text.trim_start().starts_with(['{', '['])
                    && let Ok(embedded) = serde_json::from_str::<Value>(text)
                {
                    if depth >= MAX_EMBEDDED_JSON_DEPTH {
                        // Fail closed on deeply nested embedded JSON blobs so `\uXXXX` keys,
                        // cookie maps, or HAR arrays cannot bypass structured redaction past
                        // the depth cap.
                        *total_count += 1;
                        self.collect_categories(text, categories);
                        categories.insert(RedactionCategory::CloudCredential);
                        return REDACTED_PLACEHOLDER.to_string();
                    }
                    let mut embedded_count = 0usize;
                    let scrubbed_embedded = self.redact_json_inner(
                        &embedded,
                        None,
                        depth + 1,
                        json_extra_values,
                        &mut embedded_count,
                        categories,
                    );
                    if let Ok(serialized) = serde_json::to_string(&scrubbed_embedded) {
                        if self.redacted_json_leaks_structural_extra(text, &embedded, &serialized) {
                            *total_count += embedded_count.max(1);
                            self.collect_categories(text, categories);
                            categories.insert(RedactionCategory::ExtraSecret);
                            return REDACTED_PLACEHOLDER.to_string();
                        }
                        *total_count += embedded_count;
                        return serialized;
                    }
                }
                let res = self.redact_str(text);
                *total_count += res.redaction_count;
                categories.extend(res.redacted_categories.iter().copied());
                String::from_utf8(res.redacted_bytes)
                    .expect("redacting valid UTF-8 always yields valid UTF-8")
            }
            Some(SensitiveJsonField::Authorization) => {
                let trimmed = text.trim();
                if trimmed.is_empty() || trimmed == REDACTED_PLACEHOLDER {
                    return text.to_string();
                }
                if let Some(scheme_match) = AUTH_SCHEME_IN_VALUE_RE.find(text) {
                    let prefix = &text[..scheme_match.end()];
                    let remainder = &text[scheme_match.end()..];
                    if remainder.trim().is_empty() || remainder.trim() == REDACTED_PLACEHOLDER {
                        return text.to_string();
                    }
                    *total_count += 1;
                    categories.insert(RedactionCategory::AuthorizationHeader);
                    self.collect_categories(text, categories);
                    format!("{prefix}{REDACTED_PLACEHOLDER}")
                } else {
                    *total_count += 1;
                    categories.insert(RedactionCategory::AuthorizationHeader);
                    self.collect_categories(text, categories);
                    REDACTED_PLACEHOLDER.to_string()
                }
            }
            Some(SensitiveJsonField::Cookie { is_set_cookie: _ })
            | Some(SensitiveJsonField::CookieEntryList)
            | Some(SensitiveJsonField::CookieArrayItem) => {
                let is_set_cookie = matches!(
                    field_context,
                    Some(SensitiveJsonField::Cookie {
                        is_set_cookie: true
                    })
                );
                let mut spans = Vec::new();
                self.collect_all_spans(text, &mut spans);
                collect_cookie_value_spans(text, 0, is_set_cookie, &mut spans);
                let res = apply_spans(text, spans);
                *total_count += res.redaction_count;
                categories.extend(res.redacted_categories.iter().copied());
                String::from_utf8(res.redacted_bytes)
                    .expect("redacting valid UTF-8 always yields valid UTF-8")
            }
            Some(SensitiveJsonField::CookieEntryValue) => {
                let trimmed = text.trim();
                if trimmed.is_empty() || trimmed == REDACTED_PLACEHOLDER {
                    return text.to_string();
                }
                *total_count += 1;
                categories.insert(RedactionCategory::CookieHeader);
                self.collect_categories(text, categories);
                REDACTED_PLACEHOLDER.to_string()
            }
            Some(SensitiveJsonField::SensitiveHeader) => {
                let trimmed = text.trim();
                if trimmed.is_empty() || trimmed == REDACTED_PLACEHOLDER {
                    return text.to_string();
                }
                *total_count += 1;
                categories.insert(RedactionCategory::AuthorizationHeader);
                self.collect_categories(text, categories);
                REDACTED_PLACEHOLDER.to_string()
            }
            Some(SensitiveJsonField::CloudCredential) => {
                let trimmed = text.trim();
                if trimmed.is_empty() || trimmed == REDACTED_PLACEHOLDER {
                    return text.to_string();
                }
                *total_count += 1;
                categories.insert(RedactionCategory::CloudCredential);
                self.collect_categories(text, categories);
                REDACTED_PLACEHOLDER.to_string()
            }
        }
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

fn apply_spans(input: &str, mut spans: Vec<RedactionSpan>) -> RedactionResult {
    spans.retain(|span| {
        span.start < span.end
            && span.end <= input.len()
            && input.is_char_boundary(span.start)
            && input.is_char_boundary(span.end)
            && &input[span.start..span.end] != REDACTED_PLACEHOLDER
    });

    if spans.is_empty() {
        return RedactionResult {
            redacted_bytes: input.as_bytes().to_vec(),
            redaction_count: 0,
            redacted_categories: Vec::new(),
        };
    }

    spans.sort_unstable_by_key(|span| (span.start, Reverse(span.end)));

    let mut merged: Vec<(usize, usize)> = Vec::with_capacity(spans.len());
    let mut categories = BTreeSet::new();

    for span in spans {
        categories.insert(span.category);
        if let Some((_, cur_end)) = merged.last_mut()
            && span.start <= *cur_end
        {
            if span.end > *cur_end {
                *cur_end = span.end;
            }
        } else {
            merged.push((span.start, span.end));
        }
    }

    let mut out = String::with_capacity(input.len());
    let mut cursor = 0;
    for &(start, end) in &merged {
        out.push_str(&input[cursor..start]);
        out.push_str(REDACTED_PLACEHOLDER);
        cursor = end;
    }
    out.push_str(&input[cursor..]);

    RedactionResult {
        redacted_bytes: out.into_bytes(),
        redaction_count: merged.len(),
        redacted_categories: categories.into_iter().collect(),
    }
}

const CRED_SUFFIXES: &[&str] = &[
    "secret_access_key",
    "access_key_id",
    "session_token",
    "application_key_id",
    "application_key",
    "authorization_token",
    "client_secret",
    "api_key",
    "api_secret",
    "private_key",
    "access_token",
    "refresh_token",
    "id_token",
    "auth_token",
    "host_token",
    "pairing_token",
    "worker_token",
    "bearer_token",
    "password",
    "passwd",
    "pwd",
    "webhook_secret",
    "signing_secret",
];

/// Normalizes camelCase, PascalCase, kebab-case, and snake_case identifiers into lowercase
/// `snake_case` (for example `applicationKeyId` -> `application_key_id`, `dbPassword` ->
/// `db_password`, `APIKey` -> `api_key`, `x-api-key` -> `x_api_key`).
fn normalize_identifier_key(raw: &str) -> String {
    let trimmed = raw.trim();
    let mut out = String::with_capacity(trimmed.len() + 4);
    let mut prev: Option<char> = None;
    let mut chars = trimmed.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '-' {
            out.push('_');
        } else if ch.is_ascii_uppercase() {
            if let Some(p) = prev
                && (p.is_ascii_lowercase()
                    || p.is_ascii_digit()
                    || (p.is_ascii_uppercase()
                        && chars.peek().is_some_and(char::is_ascii_lowercase)))
            {
                out.push('_');
            }
            out.push(ch.to_ascii_lowercase());
        } else {
            out.push(ch.to_ascii_lowercase());
        }
        prev = Some(ch);
    }
    out
}

fn cred_key_regex_fragment() -> String {
    let ci_suffixes = CRED_SUFFIXES
        .iter()
        .map(|s| s.replace('_', "[_-]?"))
        .collect::<Vec<_>>()
        .join("|");
    let camel_suffixes = CRED_SUFFIXES
        .iter()
        .map(|s| {
            let mut chars = s.chars();
            let first = chars.next().expect("non-empty suffix").to_ascii_uppercase();
            let rest = chars.as_str().replace('_', "[_-]?");
            format!("(?-i:{first})(?i:{rest})")
        })
        .collect::<Vec<_>>()
        .join("|");
    format!(
        r"(?:(?:[A-Za-z0-9_-]*[_-])?(?:{ci_suffixes})|(?-i:[A-Za-z0-9_-]*[a-z0-9])(?:{camel_suffixes}))"
    )
}

fn is_har_cookie_metadata_field(raw_key: &str, value: &Value) -> bool {
    let normalized = raw_key.trim().to_ascii_lowercase().replace('-', "_");
    match normalized.as_str() {
        "name" | "key" => value.is_string(),
        "value" | "values" => true,
        "httponly" | "http_only" | "secure" | "session" | "hostonly" | "host_only"
        | "partitioned" | "sameparty" | "same_party" => {
            matches!(value, Value::Bool(_) | Value::Null)
        }
        "size" | "sourceport" | "source_port" | "maxage" | "max_age" | "expirationdate"
        | "expiration_date" => matches!(value, Value::Number(_) | Value::Null),
        "expires" => matches!(value, Value::String(_) | Value::Number(_) | Value::Null),
        "domain" | "path" | "samesite" | "same_site" | "comment" | "priority" | "storeid"
        | "store_id" | "sourcescheme" | "source_scheme" | "url" => {
            matches!(value, Value::String(_) | Value::Null)
        }
        "partitionkey" | "partition_key" => match value {
            Value::String(_) | Value::Null => true,
            Value::Object(obj) => obj.iter().all(|(k, v)| {
                let pk = k.trim().to_ascii_lowercase().replace('-', "_");
                match pk.as_str() {
                    "toplevelsite" | "top_level_site" | "sourceorigin" | "source_origin"
                    | "firstpartydomain" | "first_party_domain" => {
                        matches!(v, Value::String(_) | Value::Null)
                    }
                    "hascrosssiteancestor" | "has_cross_site_ancestor" => {
                        matches!(v, Value::Bool(_) | Value::Null)
                    }
                    _ => false,
                }
            }),
            _ => false,
        },
        _ => false,
    }
}

fn is_unix_pwd_path(key: &str, value: &str) -> bool {
    let trimmed_key = key.trim().trim_matches(|c| matches!(c, '"' | '\'' | '\\'));
    let trimmed_val = value.trim();
    trimmed_key.eq_ignore_ascii_case("pwd") && trimmed_val.starts_with('/')
}

fn classify_sensitive_json_key(raw_key: &str) -> Option<SensitiveJsonField> {
    let normalized = normalize_identifier_key(raw_key);
    match normalized.as_str() {
        "authorization" | "proxy_authorization" => Some(SensitiveJsonField::Authorization),
        "cookie" => Some(SensitiveJsonField::Cookie {
            is_set_cookie: false,
        }),
        "set_cookie" => Some(SensitiveJsonField::Cookie {
            is_set_cookie: true,
        }),
        "cookies" => Some(SensitiveJsonField::CookieEntryList),
        "x_api_key"
        | "x_auth_token"
        | "x_amz_security_token"
        | "x_csrf_token"
        | "x_dispatch_csrf" => Some(SensitiveJsonField::SensitiveHeader),
        other => {
            if CRED_SUFFIXES.iter().any(|suffix| {
                other == *suffix
                    || (other.ends_with(suffix)
                        && other.as_bytes().get(other.len() - suffix.len() - 1) == Some(&b'_'))
            }) {
                Some(SensitiveJsonField::CloudCredential)
            } else {
                None
            }
        }
    }
}

fn collect_extra_secret_spans(
    input: &str,
    extra_secrets: &[Zeroizing<String>],
    spans: &mut Vec<RedactionSpan>,
) {
    for secret in extra_secrets {
        let needle = secret.as_str();
        if needle.is_empty() {
            continue;
        }
        for (start, matched) in input.match_indices(needle) {
            spans.push(RedactionSpan {
                start,
                end: start + matched.len(),
                category: RedactionCategory::ExtraSecret,
            });
        }
    }
}

static PEM_FULL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----",
    )
    .expect("valid PEM full regex")
});

static PEM_TRUNCATED_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----(?:(?:\r?\n|\\r\\n|\\n)(?:[A-Za-z0-9+/=]{16,}[ \t]*|Proc-Type:[^\r\n\\]*|DEK-Info:[^\r\n\\]*|[ \t]*))+",
    )
    .expect("valid PEM truncated regex")
});

fn collect_pem_private_key_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
    for mat in PEM_FULL_RE.find_iter(input) {
        spans.push(RedactionSpan {
            start: mat.start(),
            end: mat.end(),
            category: RedactionCategory::PemPrivateKey,
        });
    }
    for mat in PEM_TRUNCATED_RE.find_iter(input) {
        spans.push(RedactionSpan {
            start: mat.start(),
            end: mat.end(),
            category: RedactionCategory::PemPrivateKey,
        });
    }
}

/// Shared regex capture group for escaped double-quoted values (`\"...\"`) inside single- or
/// double-encoded JSON strings, supporting escaped backslashes (`\\\\`), triple-backslash escape
/// pairs (`\\\n`, `\\\"`, `\\\t`), double-backslash escapes, and single-backslash JSON escapes
/// while terminating cleanly on unescaped closing `\"`.
const ESCAPED_JSON_VALUE_PATTERN: &str =
    r#"((?:\\\\\\\\|\\\\\\[^\\\r\n]|\\\\[^"\\\r\n]|\\[^"\\\r\n]|[^"\\\r\n])+)"#;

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

static AUTH_HEADER_PREFIX_RE: LazyLock<Regex> = LazyLock::new(|| {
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

static SENSITIVE_HEADER_UNQUOTED_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)(?:x-api-key|x-auth-token|x-amz-security-token|x-csrf-token|x-dispatch-csrf)(?:[ \t]|\\t)*:(?:[ \t]|\\t|\r?\n[ \t]+|(?:\\r\\n|\\n)(?:[ \t]|\\t)+)*",
    )
    .expect("valid unquoted sensitive header regex")
});

static AUTH_SCHEME_IN_VALUE_RE: LazyLock<Regex> = LazyLock::new(|| {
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

fn is_token_delimiter(byte: u8) -> bool {
    byte.is_ascii_whitespace()
        || matches!(byte, b'"' | b'\'' | b',' | b';' | b'}' | b')' | b'>' | b'<')
}

fn is_valid_token_start(bytes: &[u8], start: usize) -> bool {
    if start == 0 {
        return true;
    }
    let prev = bytes[start - 1];
    if !(prev.is_ascii_alphanumeric() || prev == b'_') {
        return true;
    }
    start >= 2 && bytes[start - 2] == b'\\' && matches!(prev, b'n' | b'r' | b't')
}

fn scan_token_len(rest: &[u8]) -> usize {
    let mut len = 0;
    while len < rest.len() {
        let b = rest[len];
        if is_token_delimiter(b) {
            break;
        }
        if b == b'\\' && matches!(rest.get(len + 1), Some(b'n' | b'r' | b't' | b'"' | b'\'')) {
            break;
        }
        len += 1;
    }
    len
}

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

fn followed_by_obs_fold_after_ws(bytes: &[u8], pos: usize) -> bool {
    let mut cur = pos;
    while cur < bytes.len() {
        if matches!(bytes[cur], b' ' | b'\t') {
            cur += 1;
        } else if bytes[cur..].starts_with(br"\t") {
            cur += 2;
        } else {
            break;
        }
    }
    obs_fold_continuation_len(bytes, cur).is_some()
}

/// Returns `true` when `rest` starts with `"` or `'` and closes that quote on the same physical
/// line with a sequence accepted by `*_QUOTED_RE` (rejecting backslash-escaped literal `\r`/`\n`
/// and empty quotes immediately followed by an `obs-fold` continuation).
fn quoted_value_closes_on_same_line(rest: &str) -> bool {
    let bytes = rest.as_bytes();
    let Some(&quote) = bytes.first() else {
        return false;
    };
    if !matches!(quote, b'"' | b'\'') {
        return false;
    }
    let mut i = 1;
    while i < bytes.len() {
        let b = bytes[i];
        if matches!(b, b'\r' | b'\n') {
            return false;
        }
        if b == b'\\' {
            let Some(&next) = bytes.get(i + 1) else {
                return false;
            };
            if matches!(next, b'\r' | b'\n') {
                return false;
            }
            i += 2;
            continue;
        }
        if b == quote {
            return !followed_by_obs_fold_after_ws(bytes, i + 1);
        }
        i += 1;
    }
    false
}

/// Returns `true` when `rest` starts with `\"` (JSON-escaped double quote) and closes that
/// escaped quote on the same physical line using ONLY sequences accepted by
/// `ESCAPED_JSON_VALUE_PATTERN`, and is not followed by an `obs-fold`.
fn escaped_quoted_value_closes_on_same_line(rest: &str) -> bool {
    let bytes = rest.as_bytes();
    if !bytes.starts_with(br#"\""#) {
        return false;
    }
    let mut i = 2;
    while i < bytes.len() {
        if bytes[i..].starts_with(br"\\\\") {
            i += 4;
            continue;
        }
        if bytes[i..].starts_with(br"\\\")
            && let Some(&next) = bytes.get(i + 3)
            && !matches!(next, b'\\' | b'\r' | b'\n')
        {
            i += 4;
            continue;
        }
        if bytes[i..].starts_with(br"\\")
            && let Some(&next) = bytes.get(i + 2)
            && !matches!(next, b'"' | b'\\' | b'\r' | b'\n')
        {
            i += 3;
            continue;
        }
        if bytes[i..].starts_with(br#"\""#) {
            return !followed_by_obs_fold_after_ws(bytes, i + 2);
        }
        if bytes[i] == b'\\'
            && let Some(&next) = bytes.get(i + 1)
            && !matches!(next, b'"' | b'\\' | b'\r' | b'\n')
        {
            i += 2;
            continue;
        }
        if !matches!(bytes[i], b'"' | b'\\' | b'\r' | b'\n') {
            i += 1;
            continue;
        }
        return false;
    }
    false
}

fn skip_ascii_ws(bytes: &[u8], mut pos: usize) -> usize {
    while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
        pos += 1;
    }
    pos
}

/// Returns `true` if `bytes[..idx]` ends with an odd number of consecutive backslashes (meaning
/// `bytes[idx]` is escaped rather than preceded by an escaped literal backslash).
fn has_odd_preceding_backslashes(bytes: &[u8], idx: usize) -> bool {
    let mut bs = 0usize;
    let mut i = idx;
    while i > 0 && bytes[i - 1] == b'\\' {
        bs += 1;
        i -= 1;
    }
    bs % 2 == 1
}

/// Counts logical leading indentation `(spaces, tabs)` immediately preceding `abs_pos` back to
/// the nearest raw (`\r`/`\n`) or JSON-escaped (`\r\n`/`\n` with odd backslash parity) line
/// boundary (handling both raw `' '`/`'\t'` and JSON-escaped `\t`). Returns `None` if
/// non-whitespace precedes `abs_pos` on its logical line.
fn logical_line_indent_before(bytes: &[u8], abs_pos: usize) -> Option<(usize, usize)> {
    let mut cur = abs_pos.min(bytes.len());
    let mut spaces = 0usize;
    let mut tabs = 0usize;
    while cur > 0 {
        if bytes[cur - 1] == b' ' {
            spaces += 1;
            cur -= 1;
        } else if bytes[cur - 1] == b'\t' {
            tabs += 1;
            cur -= 1;
        } else if cur >= 2
            && bytes[cur - 1] == b't'
            && has_odd_preceding_backslashes(bytes, cur - 1)
        {
            tabs += 1;
            cur -= 2;
        } else {
            break;
        }
    }
    let at_logical_line_start = cur == 0
        || matches!(bytes[cur - 1], b'\r' | b'\n')
        || (cur >= 2
            && matches!(bytes[cur - 1], b'r' | b'n')
            && has_odd_preceding_backslashes(bytes, cur - 1));
    at_logical_line_start.then_some((spaces, tabs))
}

fn is_strictly_dedented(closer: (usize, usize), header: (usize, usize)) -> bool {
    match (closer, header) {
        ((cs, 0), (hs, 0)) => cs < hs,
        ((0, ct), (0, ht)) => ct < ht,
        ((cs, ct), (hs, ht)) => cs.saturating_add(ct.saturating_mul(8)) < hs.saturating_add(ht),
    }
}

fn skip_logical_hws(bytes: &[u8], mut pos: usize) -> usize {
    while pos < bytes.len() {
        if matches!(bytes[pos], b' ' | b'\t') {
            pos += 1;
        } else if bytes[pos..].starts_with(br"\t") {
            pos += 2;
        } else {
            break;
        }
    }
    pos
}

fn is_logical_eol(bytes: &[u8], pos: usize) -> bool {
    pos >= bytes.len()
        || matches!(bytes[pos], b'\r' | b'\n')
        || (bytes[pos] == b'\\' && matches!(bytes.get(pos + 1), Some(b'r' | b'n')))
}

/// Matches a lone closing-delimiter cluster (`}` / `)` / `]` repeated 1+ times, optional `,` or
/// `;`, and horizontal whitespace) up to raw/JSON-escaped EOL or EOF, returning the EOL offset.
fn match_closing_delimiter_line(bytes: &[u8], start: usize) -> Option<usize> {
    if !matches!(bytes.get(start), Some(b'}' | b')' | b']')) {
        return None;
    }
    let mut cur = start + 1;
    while cur < bytes.len() && matches!(bytes[cur], b'}' | b')' | b']') {
        cur += 1;
    }
    if cur < bytes.len() && matches!(bytes[cur], b',' | b';') {
        cur += 1;
    }
    cur = skip_logical_hws(bytes, cur);
    is_logical_eol(bytes, cur).then_some(cur)
}

/// Parses a structured field key (`"..."`, `'...'`, or `[A-Za-z0-9_-]+`) followed by optional
/// horizontal whitespace and `:`, returning the byte offset immediately after `:`.
fn parse_structured_field_colon(bytes: &[u8], start: usize, limit: usize) -> Option<usize> {
    if start >= limit {
        return None;
    }
    let first = bytes[start];
    let mut i = start;
    if matches!(first, b'"' | b'\'') {
        let q = first;
        i += 1;
        let mut closed = false;
        while i < limit {
            let b = bytes[i];
            if matches!(b, b'\r' | b'\n') {
                return None;
            }
            if b == b'\\' {
                if i + 1 >= limit {
                    return None;
                }
                if matches!(bytes[i + 1], b'\r' | b'\n' | b'r' | b'n') {
                    return None;
                }
                i += 2;
                continue;
            }
            if b == q {
                i += 1;
                closed = true;
                break;
            }
            i += 1;
        }
        if !closed {
            return None;
        }
    } else {
        while i < limit && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'-')) {
            i += 1;
        }
        if i == start {
            return None;
        }
    }
    i = skip_logical_hws(bytes, i).min(limit);
    (i < limit && bytes[i] == b':').then_some(i + 1)
}

fn looks_like_structured_field(bytes: &[u8], start: usize) -> bool {
    parse_structured_field_colon(bytes, start, bytes.len()).is_some()
}

enum SiblingOpenerMatch {
    /// Multi-line container opener whose indented body starts with a structured field.
    OpenStructuredField,
    /// Single- or multi-line container that closes at `closer_start` on a logical line ending at
    /// `eol_pos`; callers must keep validating any further folded lines after `eol_pos`.
    ClosedContainer { closer_start: usize, eol_pos: usize },
}

/// Parses an inline value after `:` inside `{key: val}`: a nested structured container, a
/// single-line quoted string, or a single whitespace-free scalar token.
fn parse_inline_field_value(
    bytes: &[u8],
    start: usize,
    limit: usize,
    depth: usize,
) -> Option<usize> {
    let cur = skip_logical_hws(bytes, start).min(limit);
    if cur >= limit {
        return None;
    }
    match bytes[cur] {
        b'{' | b'[' | b'(' => parse_inline_container(bytes, cur, limit, depth + 1),
        b'"' | b'\'' => {
            let q = bytes[cur];
            let mut i = cur + 1;
            while i < limit {
                let b = bytes[i];
                if matches!(b, b'\r' | b'\n') {
                    return None;
                }
                if b == b'\\' {
                    if i + 1 >= limit || matches!(bytes[i + 1], b'\r' | b'\n' | b'r' | b'n') {
                        return None;
                    }
                    i += 2;
                    continue;
                }
                if b == q {
                    return Some(i + 1);
                }
                i += 1;
            }
            None
        }
        _ => {
            let mut i = cur;
            while i < limit
                && !matches!(
                    bytes[i],
                    b' ' | b'\t'
                        | b'\r'
                        | b'\n'
                        | b','
                        | b'{'
                        | b'['
                        | b'('
                        | b'}'
                        | b']'
                        | b')'
                        | b'\\'
                        | b'"'
                        | b'\''
                )
            {
                i += 1;
            }
            (i > cur).then_some(i)
        }
    }
}

/// Recursively validates an inline structured container (`{...}`, `[...]`, `(...)`) on the same
/// logical line, returning the byte offset immediately after its matching closer.
///
/// - Empty containers (`{}`, `[]`, `()`) are accepted.
/// - Non-empty `{...}` must contain comma-separated `field: value` entries.
/// - Non-empty `[...]` / `(...)` must contain comma-separated nested inline containers.
fn parse_inline_container(bytes: &[u8], start: usize, limit: usize, depth: usize) -> Option<usize> {
    const MAX_INLINE_DEPTH: usize = 8;
    if depth >= MAX_INLINE_DEPTH || start >= limit {
        return None;
    }
    let open = bytes[start];
    let expected_close = match open {
        b'{' => b'}',
        b'[' => b']',
        b'(' => b')',
        _ => return None,
    };
    let mut cur = skip_logical_hws(bytes, start + 1).min(limit);
    if cur >= limit {
        return None;
    }
    if bytes[cur] == expected_close {
        return Some(cur + 1);
    }
    loop {
        if open == b'{' {
            let after_colon = parse_structured_field_colon(bytes, cur, limit)?;
            cur = parse_inline_field_value(bytes, after_colon, limit, depth)?;
        } else {
            cur = parse_inline_container(bytes, cur, limit, depth + 1)?;
        }
        cur = skip_logical_hws(bytes, cur).min(limit);
        if cur >= limit {
            return None;
        }
        if bytes[cur] == expected_close {
            return Some(cur + 1);
        }
        if bytes[cur] != b',' {
            return None;
        }
        cur = skip_logical_hws(bytes, cur + 1).min(limit);
        if cur >= limit {
            return None;
        }
        if bytes[cur] == expected_close {
            return Some(cur + 1);
        }
    }
}

/// Validates that an inline container at `start` (`{...}`, `[...]`, `(...)`) is structurally
/// valid and balanced on the same logical line (bounded to 256 bytes / depth 8) and ends with
/// optional closing delimiters / `,` / `;` + horizontal whitespace before logical EOL.
fn match_inline_balanced_container_line(bytes: &[u8], start: usize) -> Option<usize> {
    const MAX_INLINE_SCAN: usize = 256;
    let limit = start.saturating_add(MAX_INLINE_SCAN).min(bytes.len());
    let after_close = parse_inline_container(bytes, start, limit, 0)?;
    match_closing_delimiter_line(bytes, after_close - 1)
}

fn match_sibling_container_opener(
    bytes: &[u8],
    start: usize,
    depth: usize,
) -> Option<SiblingOpenerMatch> {
    if depth >= 4 {
        return None;
    }
    let open = *bytes.get(start)?;
    let expected_close = match open {
        b'{' => b'}',
        b'[' => b']',
        b'(' => b')',
        _ => return None,
    };
    let inner = skip_logical_hws(bytes, start + 1);
    if is_logical_eol(bytes, inner) {
        let mut eol = inner;
        while let Some(fold_len) = obs_fold_continuation_len(bytes, eol) {
            let next_line = eol + fold_len;
            if open == b'{' && looks_like_structured_field(bytes, next_line) {
                return Some(SiblingOpenerMatch::OpenStructuredField);
            }
            if bytes.get(next_line) == Some(&expected_close)
                && let Some(close_eol) = match_closing_delimiter_line(bytes, next_line)
            {
                return Some(SiblingOpenerMatch::ClosedContainer {
                    closer_start: next_line,
                    eol_pos: close_eol,
                });
            }
            if open == b'{' {
                return None;
            }
            match match_sibling_container_opener(bytes, next_line, depth + 1)? {
                SiblingOpenerMatch::OpenStructuredField => {
                    return Some(SiblingOpenerMatch::OpenStructuredField);
                }
                SiblingOpenerMatch::ClosedContainer { eol_pos, .. } => {
                    eol = eol_pos;
                }
            }
        }
        return None;
    }
    match_inline_balanced_container_line(bytes, start).map(|eol_pos| {
        SiblingOpenerMatch::ClosedContainer {
            closer_start: start,
            eol_pos,
        }
    })
}

/// Determines whether a folded continuation line at `after_fold` is a structural closing-delimiter
/// cluster (e.g. pretty-printed Rust `{:#?}` or list-of-containers `},`) rather than an RFC 7230
/// `obs-fold` continuation carrying secret payload bytes.
fn is_structural_closing_continuation(
    full_bytes: &[u8],
    rest_bytes: &[u8],
    header_start: usize,
    base_offset: usize,
    after_fold: usize,
) -> bool {
    let Some(mut eol_pos) = match_closing_delimiter_line(rest_bytes, after_fold) else {
        return false;
    };
    let Some(header_indent) = logical_line_indent_before(full_bytes, header_start) else {
        return obs_fold_continuation_len(rest_bytes, eol_pos).is_none();
    };
    let Some(mut cur_closer_indent) =
        logical_line_indent_before(full_bytes, base_offset + after_fold)
    else {
        return false;
    };
    while let Some(next_fold_len) = obs_fold_continuation_len(rest_bytes, eol_pos) {
        if !is_strictly_dedented(cur_closer_indent, header_indent) {
            return false;
        }
        let next_start = eol_pos + next_fold_len;
        if let Some(next_eol) = match_closing_delimiter_line(rest_bytes, next_start) {
            let Some(next_indent) =
                logical_line_indent_before(full_bytes, base_offset + next_start)
            else {
                return false;
            };
            cur_closer_indent = next_indent;
            eol_pos = next_eol;
            continue;
        }
        if looks_like_structured_field(rest_bytes, next_start) {
            return true;
        }
        match match_sibling_container_opener(rest_bytes, next_start, 0) {
            Some(SiblingOpenerMatch::OpenStructuredField) => return true,
            Some(SiblingOpenerMatch::ClosedContainer {
                closer_start,
                eol_pos: next_eol,
            }) => {
                let Some(next_indent) =
                    logical_line_indent_before(full_bytes, base_offset + closer_start)
                else {
                    return false;
                };
                cur_closer_indent = next_indent;
                eol_pos = next_eol;
                continue;
            }
            None => return false,
        }
    }
    true
}

fn contains_obs_fold(s: &str) -> bool {
    let bytes = s.as_bytes();
    (0..bytes.len()).any(|i| obs_fold_continuation_len(bytes, i).is_some())
}

fn python_string_prefix_len(bytes: &[u8], val: usize) -> Option<usize> {
    let b0 = bytes.get(val)?.to_ascii_lowercase();
    if matches!(b0, b'b' | b'r' | b'f' | b'u') && matches!(bytes.get(val + 1), Some(b'"' | b'\'')) {
        return Some(1);
    }
    if let (Some(&c1), Some(&c2)) = (bytes.get(val + 1), bytes.get(val + 2))
        && matches!(c2, b'"' | b'\'')
    {
        let pair = [b0, c1.to_ascii_lowercase()];
        if matches!(
            pair,
            [b'b', b'r'] | [b'r', b'b'] | [b'f', b'r'] | [b'r', b'f']
        ) {
            return Some(2);
        }
    }
    None
}

fn is_valid_quote_open_boundary(bytes: &[u8], pos: usize, line_start: usize) -> bool {
    if pos == line_start {
        return true;
    }
    let is_delim = |b: u8| matches!(b, b' ' | b'\t' | b'{' | b'[' | b':' | b',' | b'=' | b'(');
    if is_delim(bytes[pos - 1]) {
        return true;
    }
    // Accept 1-char Python string prefixes (`b`, `r`, `f`, `u`, case-insensitive) preceded by a
    // valid container/wrapper delimiter.
    if matches!(
        bytes[pos - 1].to_ascii_lowercase(),
        b'b' | b'r' | b'f' | b'u'
    ) && (pos - 1 == line_start || is_delim(bytes[pos - 2]))
    {
        return true;
    }
    // Accept 2-char Python string prefixes (`br`, `rb`, `fr`, `rf`, case-insensitive) preceded by
    // a valid container/wrapper delimiter.
    if pos >= line_start + 2 {
        let pair = [
            bytes[pos - 2].to_ascii_lowercase(),
            bytes[pos - 1].to_ascii_lowercase(),
        ];
        if matches!(
            pair,
            [b'b', b'r'] | [b'r', b'b'] | [b'f', b'r'] | [b'r', b'f']
        ) && (pos - 2 == line_start || is_delim(bytes[pos - 3]))
        {
            return true;
        }
    }
    false
}

/// Monotonic $O(n)$ tracker for whether a byte offset inside `bytes` sits within an active
/// single- or double-quoted container wrapper on the current physical line (for example
/// `{"h": "X-Api-Key: ..."}` or `{'h': 'X-Api-Key: ...'}`).
///
/// Resets on raw `\r`/`\n` (never letting a trailing `\` swallow `\r`/`\n`), skips backslash
/// escapes (`\\`, `\"`, `\'`) symmetrically both inside and outside quotes, and only opens a
/// wrapper quote on a plausible container/wrapper boundary (via `is_valid_quote_open_boundary`,
/// supporting Python string prefixes while ignoring English apostrophes like `Don't` and stray
/// unit quotes like `5"`).
struct EnclosingQuoteTracker<'a> {
    bytes: &'a [u8],
    cursor: usize,
    cursor_line_start: usize,
    open_quote: Option<u8>,
    index_line_start: usize,
    index_line_end: usize,
    index_cursor: usize,
    line_closes: Vec<(usize, usize)>,
    line_lookup_idx: usize,
    container_stack: Vec<(usize, u8, usize)>,
}

impl<'a> EnclosingQuoteTracker<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            cursor: 0,
            cursor_line_start: 0,
            open_quote: None,
            index_line_start: 0,
            index_line_end: 0,
            index_cursor: 0,
            line_closes: Vec::new(),
            line_lookup_idx: 0,
            container_stack: Vec::new(),
        }
    }

    fn quote_at(&mut self, target: usize) -> Option<u8> {
        let end = target.min(self.bytes.len());
        while self.cursor < end {
            let b = self.bytes[self.cursor];
            if matches!(b, b'\r' | b'\n') {
                self.open_quote = None;
                self.cursor += 1;
                self.cursor_line_start = self.cursor;
                continue;
            }
            if b == b'\\' {
                if self.cursor + 1 < end && !matches!(self.bytes[self.cursor + 1], b'\r' | b'\n') {
                    self.cursor += 2;
                } else {
                    self.cursor += 1;
                }
                continue;
            }
            if let Some(q) = self.open_quote {
                if b == q {
                    self.open_quote = None;
                }
            } else if matches!(b, b'"' | b'\'')
                && is_valid_quote_open_boundary(self.bytes, self.cursor, self.cursor_line_start)
            {
                self.open_quote = Some(b);
            }
            self.cursor += 1;
        }
        self.open_quote
    }

    fn ensure_line_bounds(&mut self, abs_pos: usize) {
        if abs_pos >= self.index_line_start && abs_pos < self.index_line_end {
            return;
        }
        let clamped = abs_pos.min(self.bytes.len());
        let mut line_start = clamped;
        while line_start > 0 && !matches!(self.bytes[line_start - 1], b'\r' | b'\n') {
            line_start -= 1;
        }
        let mut line_end = clamped;
        while line_end < self.bytes.len() && !matches!(self.bytes[line_end], b'\r' | b'\n') {
            line_end += 1;
        }
        self.index_line_start = line_start;
        self.index_line_end = line_end.max(line_start + 1);
        self.index_cursor = line_start;
        self.line_lookup_idx = 0;
        // `Vec::clear` is O(1) (no capacity memset); release oversized buffers between lines.
        if self.line_closes.capacity() > 4096 {
            self.line_closes = Vec::new();
        } else {
            self.line_closes.clear();
        }
        self.container_stack.clear();
    }

    /// Lazily resolves the matching closing offset for the quote (`"`/`'`) or container opener
    /// (`{`/`[`/`(`) at `val` on the current physical line.
    ///
    /// Advances `self.index_cursor` monotonically only until `val` closes, caching any nested
    /// openers encountered along the way in strictly increasing `open_pos` order so:
    /// - short immediate successors stay $O(1)$ in time and memory,
    /// - nested sibling containers share a single $O(\text{line\_len})$ scan, and
    /// - switching lines resets in $O(1)$ without hash-table clearing overhead.
    fn resolve_close_on_line(&mut self, val: usize) -> Option<usize> {
        self.ensure_line_bounds(val);
        if val < self.index_cursor {
            if self.line_lookup_idx < self.line_closes.len()
                && self.line_closes[self.line_lookup_idx].0 <= val
            {
                while self.line_lookup_idx < self.line_closes.len()
                    && self.line_closes[self.line_lookup_idx].0 < val
                {
                    self.line_lookup_idx += 1;
                }
                if let Some(&(o, c)) = self.line_closes.get(self.line_lookup_idx)
                    && o == val
                {
                    return (c != usize::MAX).then_some(c);
                }
            }
            return self
                .line_closes
                .binary_search_by_key(&val, |&(o, _)| o)
                .ok()
                .and_then(|idx| {
                    let c = self.line_closes[idx].1;
                    (c != usize::MAX).then_some(c)
                });
        }

        let line_start = self.index_line_start;
        let line_end = self.index_line_end.min(self.bytes.len());
        if val >= line_end {
            return None;
        }
        self.index_cursor = val;
        self.container_stack.clear();

        let first = self.bytes[val];
        if matches!(first, b'"' | b'\'') {
            let slot = self.line_closes.len();
            self.line_closes.push((val, usize::MAX));
            let mut i = val + 1;
            while i < line_end {
                let b = self.bytes[i];
                if b == b'\\' {
                    if i + 1 < line_end {
                        i += 2;
                        continue;
                    }
                    self.index_cursor = line_end;
                    return None;
                }
                if b == first {
                    self.line_closes[slot].1 = i;
                    self.index_cursor = i + 1;
                    return Some(i);
                }
                i += 1;
            }
            self.index_cursor = line_end;
            return None;
        }

        let root_slot = self.line_closes.len();
        let mut in_quote: Option<(usize, u8)> = None;
        let mut i = val;
        while i < line_end {
            let b = self.bytes[i];
            if let Some((q_slot, q)) = in_quote {
                if b == b'\\' {
                    if i + 1 < line_end {
                        i += 2;
                        continue;
                    }
                    self.container_stack.clear();
                    self.index_cursor = line_end;
                    return None;
                }
                if b == q {
                    self.line_closes[q_slot].1 = i;
                    in_quote = None;
                }
                i += 1;
                continue;
            }
            if b == b'\\' {
                // Outside-quote backslash inside a container is malformed; invalidate open
                // containers so malformed `{...}` cannot falsely close.
                self.container_stack.clear();
                self.index_cursor = (i + 1).min(line_end);
                return None;
            }
            match b {
                b'"' | b'\'' => {
                    if is_valid_quote_open_boundary(self.bytes, i, line_start) {
                        let q_slot = self.line_closes.len();
                        self.line_closes.push((i, usize::MAX));
                        in_quote = Some((q_slot, b));
                    } else {
                        self.container_stack.clear();
                        self.index_cursor = i + 1;
                        return None;
                    }
                }
                b'{' | b'[' | b'(' => {
                    let expected_close = match b {
                        b'{' => b'}',
                        b'[' => b']',
                        _ => b')',
                    };
                    let slot = self.line_closes.len();
                    self.line_closes.push((i, usize::MAX));
                    self.container_stack.push((i, expected_close, slot));
                }
                b'}' | b']' | b')' => {
                    if let Some(&(_, expected, slot)) = self.container_stack.last()
                        && expected == b
                    {
                        self.container_stack.pop();
                        self.line_closes[slot].1 = i;
                        if self.container_stack.is_empty() {
                            self.index_cursor = i + 1;
                            let c = self.line_closes[root_slot].1;
                            return (c != usize::MAX).then_some(c);
                        }
                    } else {
                        self.container_stack.clear();
                        self.index_cursor = i + 1;
                        return None;
                    }
                }
                _ => {}
            }
            i += 1;
        }
        self.container_stack.clear();
        self.index_cursor = line_end;
        None
    }

    fn is_container_item_end(&self, mut pos: usize) -> bool {
        while pos < self.bytes.len() && matches!(self.bytes[pos], b' ' | b'\t') {
            pos += 1;
        }
        pos >= self.bytes.len()
            || matches!(
                self.bytes[pos],
                b':' | b',' | b'}' | b']' | b')' | b'\r' | b'\n'
            )
    }

    /// Returns `true` when `self.bytes[abs_quote_pos]` closes an active enclosing single- or
    /// double-quoted container string on the same physical line (i.e.
    /// `enclosing_quote == Some(self.bytes[abs_quote_pos])`, no raw `\r`/`\n` has been crossed
    /// since the header began, and horizontal whitespace leads to EOF, `}`, `]`, `)`, EOL, or `,`
    /// followed by a valid JSON/Python container successor).
    fn is_enclosing_quote_close(
        &mut self,
        enclosing_quote: Option<u8>,
        crossed_raw_newline: bool,
        abs_quote_pos: usize,
    ) -> bool {
        let Some(q) = enclosing_quote else {
            return false;
        };
        if crossed_raw_newline || self.bytes.get(abs_quote_pos) != Some(&q) {
            return false;
        }
        let mut next = abs_quote_pos + 1;
        while next < self.bytes.len() && matches!(self.bytes[next], b' ' | b'\t') {
            next += 1;
        }
        if next >= self.bytes.len()
            || matches!(self.bytes[next], b'}' | b']' | b')' | b'\r' | b'\n')
        {
            return true;
        }
        if self.bytes[next] != b',' {
            return false;
        }
        let mut val = next + 1;
        while val < self.bytes.len() && matches!(self.bytes[val], b' ' | b'\t') {
            val += 1;
        }
        if val >= self.bytes.len() || matches!(self.bytes[val], b'\r' | b'\n') {
            return true;
        }
        match self.bytes[val] {
            b'"' | b'\'' | b'{' | b'[' | b'(' => self
                .resolve_close_on_line(val)
                .is_some_and(|close_pos| self.is_container_item_end(close_pos + 1)),
            b'-' | b'0'..=b'9' => {
                let mut i = val + 1;
                while i < self.bytes.len()
                    && matches!(
                        self.bytes[i],
                        b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-'
                    )
                {
                    i += 1;
                }
                self.is_container_item_end(i)
            }
            _ => {
                if let Some(prefix_len) = python_string_prefix_len(self.bytes, val) {
                    return self
                        .resolve_close_on_line(val + prefix_len)
                        .is_some_and(|close_pos| self.is_container_item_end(close_pos + 1));
                }
                ["true", "false", "null", "True", "False", "None"]
                    .iter()
                    .any(|kw| {
                        self.bytes[val..].starts_with(kw.as_bytes())
                            && self.is_container_item_end(val + kw.len())
                    })
            }
        }
    }
}

/// If `bytes[pos..]` starts with an RFC 7230 `obs-fold` continuation (`\r?\n` or JSON-escaped
/// `\r\n`/`\n` followed by at least one horizontal space/tab), returns the total byte length of
/// the newline plus horizontal whitespace to consume; otherwise returns `None`.
fn obs_fold_continuation_len(bytes: &[u8], pos: usize) -> Option<usize> {
    let mut cur = pos;
    if bytes.get(cur) == Some(&b'\r') && bytes.get(cur + 1) == Some(&b'\n') {
        cur += 2;
    } else if bytes.get(cur) == Some(&b'\n') {
        cur += 1;
    } else if bytes[cur..].starts_with(br"\r\n") {
        cur += 4;
    } else if bytes[cur..].starts_with(br"\n") {
        cur += 2;
    } else {
        return None;
    }
    let ws_start = cur;
    while cur < bytes.len() {
        if matches!(bytes[cur], b' ' | b'\t') {
            cur += 1;
        } else if bytes[cur..].starts_with(br"\t") {
            cur += 2;
        } else {
            break;
        }
    }
    (cur > ws_start).then_some(cur - pos)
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

fn consume_ows_len(bytes: &[u8], start: usize) -> usize {
    let mut pos = start;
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
    pos - start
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

fn collect_authorization_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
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

static COOKIE_HEADER_PREFIX_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)(set-cookie|cookie)(?:[ \t]|\\t)*:(?:[ \t]|\\t|\r?\n[ \t]+|(?:\\r\\n|\\n)(?:[ \t]|\\t)+)*",
    )
    .expect("valid cookie header prefix regex")
});

fn collect_cookie_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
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
fn collect_cookie_value_spans(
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

static DISPATCH_TOKEN_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?:dsp_(?:sess|own|wrk|csrf|tx|fv)_|dpair_|dhost_)[A-Za-z0-9_~+/=-]+(?:\.[A-Za-z0-9_~+/=-]+)*",
    )
    .expect("valid dispatch token regex")
});

static LINEAR_TOKEN_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"lin_(?:api|oauth)_[A-Za-z0-9_~+/=-]+(?:\.[A-Za-z0-9_~+/=-]+)*")
        .expect("valid linear token regex")
});

static GITHUB_TOKEN_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:gh[pousr]_|github_pat_)[A-Za-z0-9_~+/=-]+(?:\.[A-Za-z0-9_~+/=-]+)*")
        .expect("valid github token regex")
});

static PROVIDER_NAMED_KEY_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?:sk-(?:ant|proj|svcacct|admin|live|test)-[A-Za-z0-9_~+/=-]+(?:\.[A-Za-z0-9_~+/=-]+)*|xox[baprs]-[0-9A-Za-z-]{10,})",
    )
    .expect("valid named provider key regex")
});

static GOOGLE_API_KEY_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"AIza[0-9A-Za-z_-]{35}").expect("valid google api key regex"));

static PROVIDER_GENERIC_SK_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"sk-[A-Za-z0-9_-]{16,}(?:\.[A-Za-z0-9_-]+)*").expect("valid generic sk key regex")
});

fn collect_prefixed_token_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
    let bytes = input.as_bytes();
    // Dispatch token prefixes (`dsp_*_`, `dpair_`, `dhost_`) are application-specific secret
    // markers; skip `is_valid_token_start` so tokens immediately preceded by ANSI color codes
    // (`\x1b[32mdpair_...`), percent-encoding (`token%3Ddpair_...`), unicode escapes
    // (`\u003ddpair_...`), or underscores (`tok_dhost_...`) are always redacted.
    for mat in DISPATCH_TOKEN_RE.find_iter(input) {
        spans.push(RedactionSpan {
            start: mat.start(),
            end: mat.end(),
            category: RedactionCategory::DispatchToken,
        });
    }

    for (re, category) in [
        (&*LINEAR_TOKEN_RE, RedactionCategory::LinearToken),
        (&*GITHUB_TOKEN_RE, RedactionCategory::GitHubToken),
        (&*PROVIDER_NAMED_KEY_RE, RedactionCategory::ProviderApiKey),
        (&*PROVIDER_GENERIC_SK_RE, RedactionCategory::ProviderApiKey),
    ] {
        for mat in re.find_iter(input) {
            if is_valid_token_start(bytes, mat.start()) {
                spans.push(RedactionSpan {
                    start: mat.start(),
                    end: mat.end(),
                    category,
                });
            }
        }
    }

    for mat in GOOGLE_API_KEY_RE.find_iter(input) {
        let followed_by_word_char = bytes
            .get(mat.end())
            .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_');
        if is_valid_token_start(bytes, mat.start()) && !followed_by_word_char {
            spans.push(RedactionSpan {
                start: mat.start(),
                end: mat.end(),
                category: RedactionCategory::ProviderApiKey,
            });
        }
    }
}

static AWS_ACCESS_KEY_ID_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:AKIA|ASIA|ABIA|ACCA)[0-9A-Z]{16}").expect("valid aws access key id regex")
});

static B2_APPLICATION_KEY_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"K00[0-9][A-Za-z0-9+/=_-]{20,}").expect("valid b2 application key regex")
});

static AWS_SIGV4_CREDENTIAL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)Credential=([A-Za-z0-9_+/=-]{8,})/").expect("valid sigv4 credential regex")
});

static CLOUD_ASSIGNMENT_RE: LazyLock<Regex> = LazyLock::new(|| {
    let key = cred_key_regex_fragment();
    let pattern = format!(
        r#"(?i)(?:"{key}"|'{key}'|{key})(?:[ \t]|\\t)*[:=](?:[ \t]|\\t)*(?:"((?:\\.|[^"\\\r\n])+)"|'((?:\\.|[^'\\\r\n])+)'|\\"{ESCAPED_JSON_VALUE_PATTERN}\\"|([^\s"',;}}\)>&#\\\{{\[]+))"#
    );
    Regex::new(&pattern).expect("valid cloud assignment regex")
});

static CLOUD_ASSIGNMENT_ESCAPED_JSON_RE: LazyLock<Regex> = LazyLock::new(|| {
    let key = cred_key_regex_fragment();
    let pattern = format!(r#"(?i)\\"{key}\\"[ \t]*:[ \t]*\\"{ESCAPED_JSON_VALUE_PATTERN}\\""#);
    Regex::new(&pattern).expect("valid double-encoded cloud assignment regex")
});

fn collect_cloud_credential_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
    let bytes = input.as_bytes();
    for mat in AWS_ACCESS_KEY_ID_RE.find_iter(input) {
        let followed_by_word = bytes
            .get(mat.end())
            .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_');
        if is_valid_token_start(bytes, mat.start()) && !followed_by_word {
            spans.push(RedactionSpan {
                start: mat.start(),
                end: mat.end(),
                category: RedactionCategory::CloudCredential,
            });
        }
    }
    for mat in B2_APPLICATION_KEY_RE.find_iter(input) {
        if is_valid_token_start(bytes, mat.start()) {
            spans.push(RedactionSpan {
                start: mat.start(),
                end: mat.end(),
                category: RedactionCategory::CloudCredential,
            });
        }
    }
    for caps in AWS_SIGV4_CREDENTIAL_RE.captures_iter(input) {
        if let Some(whole) = caps.get(0)
            && is_valid_token_start(bytes, whole.start())
            && let Some(val) = caps.get(1)
        {
            spans.push(RedactionSpan {
                start: val.start(),
                end: val.end(),
                category: RedactionCategory::CloudCredential,
            });
        }
    }
    for caps in CLOUD_ASSIGNMENT_RE.captures_iter(input) {
        let Some(whole) = caps.get(0) else {
            continue;
        };
        if !matches!(bytes[whole.start()], b'"' | b'\'')
            && !is_valid_token_start(bytes, whole.start())
        {
            continue;
        }
        let raw_key = whole.as_str().split([':', '=']).next().unwrap_or("");
        if let Some(val) = caps.get(1).or_else(|| caps.get(2)).or_else(|| caps.get(3)) {
            if !is_unix_pwd_path(raw_key, val.as_str()) {
                spans.push(RedactionSpan {
                    start: val.start(),
                    end: val.end(),
                    category: RedactionCategory::CloudCredential,
                });
            }
        } else if let Some(val) = caps.get(4) {
            let text = val.as_str();
            if !is_unix_pwd_path(raw_key, text)
                && !matches!(
                    text.to_ascii_lowercase().as_str(),
                    "true" | "false" | "null"
                )
            {
                spans.push(RedactionSpan {
                    start: val.start(),
                    end: val.end(),
                    category: RedactionCategory::CloudCredential,
                });
            }
        }
    }
    for caps in CLOUD_ASSIGNMENT_ESCAPED_JSON_RE.captures_iter(input) {
        if let Some(whole) = caps.get(0)
            && let Some(val) = caps.get(1)
        {
            let raw_key = whole
                .as_str()
                .split(':')
                .next()
                .unwrap_or("")
                .trim()
                .trim_matches(|c| matches!(c, '"' | '\'' | '\\'));
            if !is_unix_pwd_path(raw_key, val.as_str()) {
                spans.push(RedactionSpan {
                    start: val.start(),
                    end: val.end(),
                    category: RedactionCategory::CloudCredential,
                });
            }
        }
    }
}

static JWT_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"eyJ[A-Za-z0-9_-]{4,}\.eyJ[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{4,}")
        .expect("valid jwt regex")
});

fn collect_jwt_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
    let bytes = input.as_bytes();
    for mat in JWT_RE.find_iter(input) {
        if is_valid_token_start(bytes, mat.start()) {
            spans.push(RedactionSpan {
                start: mat.start(),
                end: mat.end(),
                category: RedactionCategory::Jwt,
            });
        }
    }
}

static URL_USERINFO_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)\b[a-z][a-z0-9+.-]{1,32}://([^/?#\s@"'<>\\]*:[^/?#\s@"'<>\\]+)@"#)
        .expect("valid url userinfo regex")
});

static URL_HTTP_USERINFO_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)\bhttps?://([^/?#\s@"'<>\\]+)@"#).expect("valid http url userinfo regex")
});

fn collect_url_userinfo_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
    for re in [&*URL_USERINFO_RE, &*URL_HTTP_USERINFO_RE] {
        for caps in re.captures_iter(input) {
            if let Some(val) = caps.get(1) {
                spans.push(RedactionSpan {
                    start: val.start(),
                    end: val.end(),
                    category: RedactionCategory::UrlUserinfo,
                });
            }
        }
    }
}

static SENSITIVE_QUERY_PARAM_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)(?:[?&#]|&amp;|\\u0026)(?:access_token|refresh_token|id_token|token|auth_token|api_key|apikey|secret|client_secret|code|code_verifier|session_token|password|passwd|pwd|signature|sig|x-amz-signature|x-amz-security-token|x-amz-credential|awsaccesskeyid|x-goog-signature|x-goog-credential|authorization)=([^&#\s"'<>}\)\\]+)"#,
    )
    .expect("valid sensitive query param regex")
});

fn collect_sensitive_query_param_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
    for caps in SENSITIVE_QUERY_PARAM_RE.captures_iter(input) {
        if let Some(val) = caps.get(1) {
            spans.push(RedactionSpan {
                start: val.start(),
                end: val.end(),
                category: RedactionCategory::SensitiveQueryParam,
            });
        }
    }
}
