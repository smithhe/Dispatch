//! Key-aware structured JSON redaction, HAR cookie metadata validation, and field classification.

use std::collections::BTreeSet;

use serde_json::Value;

use super::cookies::collect_cookie_value_spans;
use super::headers::AUTH_SCHEME_IN_VALUE_RE;
use super::patterns::{CRED_SUFFIXES, is_unix_pwd_path};
use super::{REDACTED_PLACEHOLDER, RedactionCategory, RedactionResult, Redactor, apply_spans};

/// Maximum nested recursion depth when parsing and redacting JSON embedded inside JSON strings.
const MAX_EMBEDDED_JSON_DEPTH: usize = 4;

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

impl Redactor {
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
