//! Mandatory, deterministic secret and token redaction pipeline for Dispatch artifacts.
//!
//! Every text/log/JSON artifact passes through [`Redactor`] **before** SHA-256 hashing or upload
//! to private object storage, and before any diagnostic metadata or backend error is logged.
//!
//! All detectors operate on the original input text and emit byte spans that are merged before a
//! single replacement pass. Span merging prevents partial-prefix `[REDACTED]` suffix collisions
//! (for example `Bearer lin_oauth_abc.def.ghi` or `https://user:ghp_secret@host`), guarantees
//! linear-time execution, and makes re-redaction of already-scrubbed content idempotent.

mod cookies;
mod folding;
mod headers;
mod json;
mod json_structural;
mod ndjson;
mod patterns;
mod scanner;

use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::fmt;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use zeroize::Zeroizing;

use self::cookies::collect_cookie_spans;
use self::headers::collect_authorization_spans;
use self::patterns::{
    collect_cloud_credential_spans, collect_jwt_spans, collect_pem_private_key_spans,
    collect_prefixed_token_spans, collect_sensitive_query_param_spans, collect_url_userinfo_spans,
};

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
