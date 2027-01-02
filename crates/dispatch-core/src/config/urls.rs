//! HTTP, HTTPS, and RFC 8252 desktop redirect URL validation helpers.

use url::{Host, Url};

use super::error::ConfigError;

pub(super) struct HttpUrlOptions {
    pub(super) allow_query: bool,
    pub(super) require_https_non_loopback: bool,
    pub(super) preserve_exact: bool,
}

pub(super) fn validate_http_url(
    key: &'static str,
    raw: &str,
    opts: HttpUrlOptions,
) -> Result<String, ConfigError> {
    let invalid = || ConfigError::InvalidValue {
        key,
        value: sanitize_url_for_error(raw),
    };

    if raw.is_empty() || raw.contains('\\') || !raw.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(invalid());
    }

    let (scheme_raw, after_scheme) = raw.split_once("://").ok_or_else(invalid)?;
    let scheme_lower = scheme_raw.to_ascii_lowercase();
    if !matches!(scheme_lower.as_str(), "http" | "https") {
        return Err(invalid());
    }

    let authority_end = after_scheme
        .find(['/', '?', '#'])
        .unwrap_or(after_scheme.len());
    let authority = &after_scheme[..authority_end];
    if authority.is_empty()
        || authority.ends_with(':')
        || authority.contains('\\')
        || authority.contains('@')
        || authority.contains('%')
    {
        return Err(invalid());
    }

    let parsed = Url::parse(raw).map_err(|_| invalid())?;
    if !matches!(parsed.scheme(), "http" | "https")
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
        || (!opts.allow_query && parsed.query().is_some())
        || parsed.port() == Some(0)
    {
        return Err(invalid());
    }

    validate_url_host(&parsed).ok_or_else(invalid)?;

    if opts.require_https_non_loopback && parsed.scheme() == "http" && !is_loopback_host(&parsed) {
        return Err(invalid());
    }

    if opts.preserve_exact {
        return Ok(raw.to_string());
    }

    let serialized = parsed.as_str();
    let canonical = if parsed.path() == "/" && parsed.query().is_none() {
        serialized.strip_suffix('/').unwrap_or(serialized)
    } else {
        serialized
    };
    Ok(canonical.to_string())
}

/// Validates a native/desktop OIDC redirect URI per RFC 8252 while preserving the configured
/// string verbatim for exact IdP matching:
/// - Loopback HTTP (`http://127.0.0.1[:port]/...`, `http://localhost[:port]/...`, `http://[::1][:port]/...`)
/// - HTTPS universal links (`https://...`)
/// - Private-use custom schemes with either validated authority (`dispatch://auth/callback`) or
///   RFC 8252 §7.1 single-slash path (`com.example.app:/oauth2redirect`)
pub(super) fn validate_desktop_redirect_uri(
    key: &'static str,
    raw: &str,
) -> Result<String, ConfigError> {
    let invalid = || ConfigError::InvalidValue {
        key,
        value: sanitize_url_for_error(raw),
    };

    if raw.is_empty() || raw.contains('\\') || !raw.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(invalid());
    }

    let (scheme_raw, rest) = raw.split_once(':').ok_or_else(invalid)?;
    let scheme_lower = scheme_raw.to_ascii_lowercase();
    if !is_valid_uri_scheme(&scheme_lower) || is_disallowed_redirect_scheme(&scheme_lower) {
        return Err(invalid());
    }

    if scheme_lower == "http" {
        return validate_http_url(
            key,
            raw,
            HttpUrlOptions {
                allow_query: true,
                require_https_non_loopback: true,
                preserve_exact: true,
            },
        );
    }

    if scheme_lower == "https" {
        return validate_http_url(
            key,
            raw,
            HttpUrlOptions {
                allow_query: true,
                require_https_non_loopback: false,
                preserve_exact: true,
            },
        );
    }

    let parsed = Url::parse(raw).map_err(|_| invalid())?;
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
        || parsed.port() == Some(0)
    {
        return Err(invalid());
    }

    if let Some(after_slashes) = rest.strip_prefix("//") {
        let authority_end = after_slashes
            .find(['/', '?', '#'])
            .unwrap_or(after_slashes.len());
        let authority = &after_slashes[..authority_end];
        if authority.is_empty()
            || authority.ends_with(':')
            || authority.contains('*')
            || authority.contains('\\')
            || authority.contains('@')
            || authority.contains('%')
        {
            return Err(invalid());
        }
        // Validate the custom scheme's authority through the WHATWG special-scheme host parser.
        let http_probe = Url::parse(&format!("http://{authority}")).map_err(|_| invalid())?;
        validate_url_host(&http_probe).ok_or_else(invalid)?;
    } else if let Some(path_and_query) = rest.strip_prefix('/') {
        // RFC 8252 §7.1 single-slash private-use URI (e.g. `com.example.app:/oauth2redirect`).
        let path_end = path_and_query
            .find(['?', '#'])
            .unwrap_or(path_and_query.len());
        let path_part = &path_and_query[..path_end];
        if path_part.is_empty() || path_part.contains('\\') {
            return Err(invalid());
        }
    } else {
        return Err(invalid());
    }

    Ok(raw.to_string())
}

fn is_valid_uri_scheme(scheme: &str) -> bool {
    let mut bytes = scheme.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    first.is_ascii_alphabetic()
        && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
}

fn is_disallowed_redirect_scheme(scheme: &str) -> bool {
    matches!(
        scheme,
        "javascript"
            | "data"
            | "file"
            | "vbscript"
            | "ftp"
            | "ftps"
            | "ws"
            | "wss"
            | "blob"
            | "about"
            | "ssh"
            | "mailto"
            | "tel"
    )
}

pub(super) fn is_loopback_host(url: &Url) -> bool {
    match url.host() {
        Some(Host::Domain(domain)) => {
            let trimmed = domain.strip_suffix('.').unwrap_or(domain);
            trimmed.eq_ignore_ascii_case("localhost")
        }
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

pub(super) fn sanitize_url_for_error(raw: &str) -> String {
    if raw.contains('@') {
        "<redacted url with userinfo>".to_string()
    } else {
        "<invalid url>".to_string()
    }
}

pub(super) fn validate_url_host(url: &Url) -> Option<()> {
    match url.host()? {
        Host::Domain(domain) => is_valid_domain_host(domain).then_some(()),
        Host::Ipv4(_) | Host::Ipv6(_) => Some(()),
    }
}

fn is_valid_domain_host(domain: &str) -> bool {
    // Allow at most one trailing DNS root dot (e.g. `dispatch.example.org.`).
    let without_root = domain.strip_suffix('.').unwrap_or(domain);
    if without_root.is_empty() || without_root.starts_with('.') || without_root.ends_with('.') {
        return false;
    }
    without_root.split('.').all(|label| {
        !label.is_empty()
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    })
}
