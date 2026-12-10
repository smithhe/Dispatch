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
                let (redacted_val, count, categories) = self.redact_json_value(&parsed);
                match serde_json::to_string(&redacted_val) {
                    Ok(serialized) => RedactionResult {
                        redacted_bytes: serialized.into_bytes(),
                        redaction_count: count,
                        redacted_categories: categories.into_iter().collect(),
                    },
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
                flush_raw(
                    &mut raw_buf,
                    &mut raw_extra_spans,
                    &mut out,
                    &mut total_count,
                    &mut categories,
                );
                let (redacted_val, count, line_cats) = self.redact_json_value(&parsed);
                match serde_json::to_string(&redacted_val) {
                    Ok(serialized) => {
                        total_count += count;
                        categories.extend(line_cats);
                        out.push_str(&serialized);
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
        let redacted = self.redact_json_inner(value, None, &mut total_count, &mut categories);
        (redacted, total_count, categories)
    }

    fn redact_json_inner(
        &self,
        value: &Value,
        field_context: Option<SensitiveJsonField>,
        total_count: &mut usize,
        categories: &mut BTreeSet<RedactionCategory>,
    ) -> Value {
        match value {
            Value::String(text) => {
                let scrubbed =
                    self.redact_json_string(text, field_context, total_count, categories);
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
                        .map(|item| self.redact_json_inner(item, item_ctx, total_count, categories))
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
                            let scrubbed_val =
                                self.redact_json_inner(v, child_ctx, total_count, categories);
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

    fn redact_json_string(
        &self,
        text: &str,
        field_context: Option<SensitiveJsonField>,
        total_count: &mut usize,
        categories: &mut BTreeSet<RedactionCategory>,
    ) -> String {
        match field_context {
            None => {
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
                let general = self.redact_str(text);
                if let Some(scheme_match) = AUTH_SCHEME_IN_VALUE_RE.find(text) {
                    let prefix = &text[..scheme_match.end()];
                    let remainder = &text[scheme_match.end()..];
                    if remainder.trim().is_empty() || remainder.trim() == REDACTED_PLACEHOLDER {
                        return text.to_string();
                    }
                    *total_count += 1;
                    categories.insert(RedactionCategory::AuthorizationHeader);
                    categories.extend(general.redacted_categories.iter().copied());
                    format!("{prefix}{REDACTED_PLACEHOLDER}")
                } else {
                    *total_count += 1;
                    categories.insert(RedactionCategory::AuthorizationHeader);
                    categories.extend(general.redacted_categories.iter().copied());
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
                collect_cookie_value_spans(text, 0, is_set_cookie, true, &mut spans);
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
                let general = self.redact_str(text);
                *total_count += 1;
                categories.insert(RedactionCategory::CookieHeader);
                categories.extend(general.redacted_categories.iter().copied());
                REDACTED_PLACEHOLDER.to_string()
            }
            Some(SensitiveJsonField::SensitiveHeader) => {
                let trimmed = text.trim();
                if trimmed.is_empty() || trimmed == REDACTED_PLACEHOLDER {
                    return text.to_string();
                }
                let general = self.redact_str(text);
                *total_count += 1;
                categories.insert(RedactionCategory::AuthorizationHeader);
                categories.extend(general.redacted_categories.iter().copied());
                REDACTED_PLACEHOLDER.to_string()
            }
            Some(SensitiveJsonField::CloudCredential) => {
                let trimmed = text.trim();
                if trimmed.is_empty() || trimmed == REDACTED_PLACEHOLDER {
                    return text.to_string();
                }
                let general = self.redact_str(text);
                *total_count += 1;
                categories.insert(RedactionCategory::CloudCredential);
                categories.extend(general.redacted_categories.iter().copied());
                REDACTED_PLACEHOLDER.to_string()
            }
        }
    }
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
    "client_secret",
    "api_key",
    "api_secret",
    "private_key",
    "access_token",
    "refresh_token",
    "id_token",
    "auth_token",
    "password",
    "passwd",
    "pwd",
    "webhook_secret",
    "signing_secret",
];

fn cred_key_regex_fragment() -> String {
    let suffixes = CRED_SUFFIXES
        .iter()
        .map(|s| s.replace('_', "[_-]"))
        .collect::<Vec<_>>()
        .join("|");
    format!(r"(?:[A-Za-z0-9_-]*[_-])?(?:{suffixes})")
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
    let lower = raw_key.trim().to_ascii_lowercase();
    let normalized = lower.replace('-', "_");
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
    Regex::new(r"(?i)(?:proxy-)?authorization(?:[ \t]|\\t)*:(?:[ \t]|\\t)*")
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
        r"(?i)(?:x-api-key|x-auth-token|x-amz-security-token|x-csrf-token|x-dispatch-csrf)(?:[ \t]|\\t)*:(?:[ \t]|\\t)*",
    )
    .expect("valid unquoted sensitive header regex")
});

static AUTH_SCHEME_IN_VALUE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)^(bearer|basic|token|digest|negotiate|apikey|api-key|aws4-hmac-sha256|hoba|mutual|scram-sha-256)(?:[ \t]+|\\[tnr]+|(?:\r?\n[ \t]+)+)+",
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

fn is_multi_param_auth_scheme(scheme: &str) -> bool {
    scheme.eq_ignore_ascii_case("aws4-hmac-sha256")
        || scheme.eq_ignore_ascii_case("digest")
        || scheme.eq_ignore_ascii_case("hoba")
        || scheme.eq_ignore_ascii_case("mutual")
        || scheme.eq_ignore_ascii_case("scram-sha-256")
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

fn looks_like_closing_json_quote(bytes: &[u8], quote_pos: usize) -> bool {
    let mut next = quote_pos + 1;
    while next < bytes.len() && bytes[next].is_ascii_whitespace() {
        next += 1;
    }
    next >= bytes.len() || matches!(bytes[next], b',' | b'}' | b']')
}

/// Scans the remainder of a multi-parameter `Authorization` header (such as `Digest` or
/// `AWS4-HMAC-SHA256`), preserving quoted parameter values like `username="Mufasa", response="..."`
/// while stopping cleanly at raw or JSON-escaped newlines (`\r`, `\n`) or an unescaped enclosing
/// JSON string quote.
fn scan_multi_param_auth_len(rest: &str) -> usize {
    let bytes = rest.as_bytes();
    let mut pos = 0;
    let mut in_param_quote = false;

    while pos < bytes.len() {
        let b = bytes[pos];
        if matches!(b, b'\r' | b'\n') {
            break;
        }
        if b == b'\\' {
            if matches!(bytes.get(pos + 1), Some(b'r' | b'n')) {
                break;
            }
            if pos + 1 < bytes.len() {
                pos += 2;
                continue;
            }
        }
        if b == b'"' {
            if in_param_quote {
                in_param_quote = false;
                pos += 1;
                continue;
            }
            if pos > 0 && bytes[pos - 1] == b'=' && !looks_like_closing_json_quote(bytes, pos) {
                in_param_quote = true;
                pos += 1;
                continue;
            }
            break;
        }
        pos += 1;
    }
    pos
}

fn consume_ows_len(bytes: &[u8], start: usize) -> usize {
    let mut pos = start;
    while pos < bytes.len() {
        if bytes[pos].is_ascii_whitespace() {
            pos += 1;
        } else if bytes[pos] == b'\\' && matches!(bytes.get(pos + 1), Some(b't' | b'n' | b'r')) {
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

    // 2. Unquoted HTTP `Authorization:` / `Proxy-Authorization:` headers (including opaque tokens
    //    without a `Bearer`/`Basic` prefix, multi-parameter `Digest`/`AWS4-HMAC-SHA256`, and
    //    RFC 9110 tab OWS).
    for mat in AUTH_HEADER_PREFIX_RE.find_iter(input) {
        if !is_valid_token_start(bytes, mat.start()) {
            continue;
        }
        let rest = &input[mat.end()..];
        let first_byte = match rest.as_bytes().first() {
            Some(b) => *b,
            None => continue,
        };
        if matches!(first_byte, b'"' | b'\'' | b'\r' | b'\n') {
            continue;
        }
        if let Some(scheme_caps) = AUTH_SCHEME_IN_VALUE_RE.captures(rest) {
            let scheme = scheme_caps.get(1).map_or("", |m| m.as_str());
            let scheme_end = scheme_caps.get(0).map_or(0, |m| m.end());
            let after_scheme = &rest[scheme_end..];
            let cred_start = mat.end() + scheme_end;
            if is_multi_param_auth_scheme(scheme) {
                let len = scan_multi_param_auth_len(after_scheme);
                if len > 0 {
                    spans.push(RedactionSpan {
                        start: cred_start,
                        end: cred_start + len,
                        category: RedactionCategory::AuthorizationHeader,
                    });
                }
            } else {
                let token_len = scan_token_len(after_scheme.as_bytes());
                if token_len > 0 {
                    let candidate = &after_scheme[..token_len];
                    let trailing_ows = consume_ows_len(after_scheme.as_bytes(), token_len);
                    // Guard against `Authorization: Bearer \nBearer <real_token>`.
                    if !(candidate.eq_ignore_ascii_case("bearer") && trailing_ows > 0) {
                        spans.push(RedactionSpan {
                            start: cred_start,
                            end: cred_start + token_len,
                            category: RedactionCategory::AuthorizationHeader,
                        });
                    }
                }
            }
        } else {
            // Opaque non-prefixed credential (e.g., `Authorization: opaque_secret_123`).
            let token_len = scan_token_len(rest.as_bytes());
            if token_len > 0 {
                spans.push(RedactionSpan {
                    start: mat.end(),
                    end: mat.end() + token_len,
                    category: RedactionCategory::AuthorizationHeader,
                });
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
    for mat in SENSITIVE_HEADER_UNQUOTED_RE.find_iter(input) {
        if !is_valid_token_start(bytes, mat.start()) {
            continue;
        }
        let rest = &input[mat.end()..];
        let first_byte = match rest.as_bytes().first() {
            Some(b) => *b,
            None => continue,
        };
        if matches!(first_byte, b'"' | b'\'' | b'\r' | b'\n') {
            continue;
        }
        let token_len = scan_token_len(rest.as_bytes());
        if token_len > 0 {
            spans.push(RedactionSpan {
                start: mat.end(),
                end: mat.end() + token_len,
                category: RedactionCategory::AuthorizationHeader,
            });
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

static COOKIE_HEADER_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(set-cookie|cookie)(?:[ \t]|\\t)*:(?:[ \t]|\\t)*([^\r\n]+)")
        .expect("valid cookie header regex")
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
            true,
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
            true,
            spans,
        );
    }

    for caps in COOKIE_HEADER_RE.captures_iter(input) {
        let Some(whole) = caps.get(0) else {
            continue;
        };
        if !is_valid_token_start(bytes, whole.start()) {
            continue;
        }
        let name = caps.get(1).map_or("", |m| m.as_str());
        let Some(val) = caps.get(2) else {
            continue;
        };
        let raw_val = val.as_str();
        // Let `COOKIE_QUOTED_RE` handle `"cookie": "sid=..."` / `cookie: \"sid=...\"` wrappers.
        if raw_val.starts_with('"') || raw_val.starts_with('\'') || raw_val.starts_with("\\\"") {
            continue;
        }
        let line_end = find_cookie_header_end(raw_val);
        collect_cookie_value_spans(
            &raw_val[..line_end],
            val.start(),
            name.eq_ignore_ascii_case("set-cookie"),
            false,
            spans,
        );
    }
}

/// Finds the end of an unquoted `Cookie:` / `Set-Cookie:` header line while preserving RFC 6265
/// §4.1.1 quoted cookie values (`name="val"`) and stopping cleanly at JSON-escaped `\r`/`\n` or
/// an unescaped enclosing JSON string quote/brace.
fn find_cookie_header_end(raw_val: &str) -> usize {
    let bytes = raw_val.as_bytes();
    let mut pos = 0;
    let mut in_raw_quote: Option<u8> = None;

    while pos < bytes.len() {
        let b = bytes[pos];
        if matches!(b, b'\r' | b'\n') {
            break;
        }
        if b == b'\\' {
            if matches!(bytes.get(pos + 1), Some(b'r' | b'n')) {
                break;
            }
            if pos + 1 < bytes.len() {
                pos += 2;
                continue;
            }
        }
        if let Some(q) = in_raw_quote {
            if b == q {
                in_raw_quote = None;
            }
            pos += 1;
            continue;
        }
        if matches!(b, b'"' | b'\'') {
            if pos > 0
                && bytes[pos - 1] == b'='
                && !(b == b'"' && looks_like_closing_json_quote(bytes, pos))
            {
                in_raw_quote = Some(b);
                pos += 1;
                continue;
            }
            break;
        }
        if b == b'}' {
            break;
        }
        pos += 1;
    }
    pos
}

fn scan_quoted_cookie_segment_len(rest: &[u8]) -> usize {
    let mut len = 0;
    while len < rest.len() && rest[len] != b';' {
        len += 1;
    }
    while len > 0 && matches!(rest[len - 1], b' ' | b'\t') {
        len -= 1;
    }
    len
}

/// Walks a `Cookie` or `Set-Cookie` header value, redacting both unquoted values and RFC 6265
/// §4.1.1 quoted values (including `\"...\"` inside single-encoded JSON and `\\\"...\\\"` inside
/// double-encoded JSON) while keeping cookie names and `Set-Cookie` attributes intact.
fn collect_cookie_value_spans(
    header_val: &str,
    base_offset: usize,
    is_set_cookie: bool,
    is_quoted: bool,
    spans: &mut Vec<RedactionSpan>,
) {
    let bytes = header_val.as_bytes();
    let mut pos = 0;
    let mut pair_idx = 0usize;

    while pos < bytes.len() {
        if is_set_cookie && pair_idx > 0 {
            break;
        }

        // Skip leading whitespace / JSON `\t` before cookie name.
        while pos < bytes.len() {
            if bytes[pos] == b' ' || bytes[pos] == b'\t' {
                pos += 1;
            } else if bytes[pos] == b'\\' && bytes.get(pos + 1) == Some(&b't') {
                pos += 2;
            } else {
                break;
            }
        }
        if pos >= bytes.len() {
            break;
        }

        // Scan until `=` or `;`.
        let name_start = pos;
        let mut eq_pos = None;
        while pos < bytes.len() && bytes[pos] != b';' {
            if bytes[pos] == b'=' {
                eq_pos = Some(pos);
                break;
            }
            pos += 1;
        }

        if let Some(eq) = eq_pos {
            let val_start = eq + 1;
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
                    // Standard unquoted cookie value. Inside a quoted header wrapper (`"..."` /
                    // `\"...\"` / JSON string), consume through `;` so embedded escapes like `\n`
                    // cannot truncate redaction.
                    let val_len = if is_quoted {
                        scan_quoted_cookie_segment_len(&bytes[val_start..])
                    } else {
                        scan_token_len(&bytes[val_start..])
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
        } else if pair_idx == 0 {
            let token_len = if is_quoted {
                scan_quoted_cookie_segment_len(&bytes[name_start..])
            } else {
                scan_token_len(&bytes[name_start..])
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

        // Advance to next `;` delimiter.
        while pos < bytes.len() && bytes[pos] != b';' {
            pos += 1;
        }
        if pos < bytes.len() && bytes[pos] == b';' {
            pos += 1;
        }
        pair_idx += 1;
    }
}

static DISPATCH_TOKEN_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"dsp_(?:sess|own|wrk|csrf|tx|fv)_[A-Za-z0-9_~+/=-]+(?:\.[A-Za-z0-9_~+/=-]+)*")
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
    for (re, category) in [
        (&*DISPATCH_TOKEN_RE, RedactionCategory::DispatchToken),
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
    Regex::new(r#"(?i)\b[a-z][a-z0-9+.-]{1,15}://([^/\s@"'<>\\]*:[^/\s@"'<>\\]+)@"#)
        .expect("valid url userinfo regex")
});

fn collect_url_userinfo_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
    for caps in URL_USERINFO_RE.captures_iter(input) {
        if let Some(val) = caps.get(1) {
            spans.push(RedactionSpan {
                start: val.start(),
                end: val.end(),
                category: RedactionCategory::UrlUserinfo,
            });
        }
    }
}

static SENSITIVE_QUERY_PARAM_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)[?&](?:access_token|refresh_token|id_token|token|auth_token|api_key|apikey|secret|client_secret|code|code_verifier|session_token|password|passwd|pwd|signature|sig|x-amz-signature|x-amz-security-token|x-amz-credential|awsaccesskeyid|x-goog-signature|x-goog-credential|authorization)=([^&#\s"'<>}\)\\]+)"#,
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
