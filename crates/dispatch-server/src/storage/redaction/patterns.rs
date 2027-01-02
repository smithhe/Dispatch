//! Credential, token, PEM private key, JWT, URL userinfo, and sensitive query pattern detectors.

use std::sync::LazyLock;

use regex::Regex;

use super::scanner::is_valid_token_start;
use super::{RedactionCategory, RedactionSpan};

pub(super) const CRED_SUFFIXES: &[&str] = &[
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

pub(super) fn is_unix_pwd_path(key: &str, value: &str) -> bool {
    let trimmed_key = key.trim().trim_matches(|c| matches!(c, '"' | '\'' | '\\'));
    let trimmed_val = value.trim();
    trimmed_key.eq_ignore_ascii_case("pwd") && trimmed_val.starts_with('/')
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

pub(super) fn collect_pem_private_key_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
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
pub(super) const ESCAPED_JSON_VALUE_PATTERN: &str =
    r#"((?:\\\\\\\\|\\\\\\[^\\\r\n]|\\\\[^"\\\r\n]|\\[^"\\\r\n]|[^"\\\r\n])+)"#;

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

pub(super) fn collect_prefixed_token_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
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

pub(super) fn collect_cloud_credential_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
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

pub(super) fn collect_jwt_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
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

pub(super) fn collect_url_userinfo_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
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

pub(super) fn collect_sensitive_query_param_spans(input: &str, spans: &mut Vec<RedactionSpan>) {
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
