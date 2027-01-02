//! Trusted reverse-proxy IP and strict web-origin parsing and canonicalization.

use std::net::IpAddr;

use url::Url;

use super::error::ConfigError;
use super::urls::{sanitize_url_for_error, validate_url_host};

/// Normalizes IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) into their canonical IPv4 form.
pub fn canonicalize_ip_addr(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
        v4 => v4,
    }
}

/// Parses and deduplicates a comma-separated list of reverse-proxy IP addresses, normalizing
/// IPv4-mapped IPv6 addresses consistently and failing closed on malformed, unspecified, or
/// multicast entries.
pub fn parse_trusted_proxy_ips(key: &'static str, raw: &str) -> Result<Vec<IpAddr>, ConfigError> {
    let mut ips = Vec::new();
    for entry in raw.split(',') {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            return Err(ConfigError::InvalidValue {
                key,
                value: "<invalid ip list>".to_string(),
            });
        }
        let parsed = trimmed
            .parse::<IpAddr>()
            .map_err(|_| ConfigError::InvalidValue {
                key,
                value: if trimmed.chars().any(char::is_control) {
                    "<invalid ip>".to_string()
                } else {
                    trimmed.to_string()
                },
            })?;
        let canonical = canonicalize_ip_addr(parsed);
        if canonical.is_unspecified() || canonical.is_multicast() {
            return Err(ConfigError::InvalidValue {
                key,
                value: trimmed.to_string(),
            });
        }
        if !ips.contains(&canonical) {
            ips.push(canonical);
        }
    }
    Ok(ips)
}

/// Validates and canonicalizes a comma-separated list of strict origins
/// (`http://`, `https://`, or `tauri://`), normalizing scheme/host casing,
/// preserving single trailing-dot FQDNs, serializing IPv6 per WHATWG rules
/// (including `[::ffff:7f00:1]`), and stripping default ports (`:80` for `http`,
/// `:443` for `https`).
pub fn parse_origins(key: &'static str, raw: &str) -> Result<Vec<String>, ConfigError> {
    let mut origins = Vec::new();
    for entry in raw.split(',') {
        let trimmed = entry.trim();
        let canonical =
            canonicalize_strict_origin(trimmed).ok_or_else(|| ConfigError::InvalidValue {
                key,
                value: sanitize_url_for_error(raw),
            })?;
        if !origins.contains(&canonical) {
            origins.push(canonical);
        }
    }
    if origins.is_empty() {
        return Err(ConfigError::InvalidValue {
            key,
            value: sanitize_url_for_error(raw),
        });
    }
    Ok(origins)
}

/// Validates and canonicalizes a strict `<scheme>://<host>[:<port>]` origin using
/// the WHATWG-compliant `url` crate, rejecting wildcards, control characters,
/// backslashes, paths, trailing slashes, empty ports, port 0, userinfo, queries,
/// fragments, and invalid IPv4/domain hosts.
pub fn canonicalize_strict_origin(origin: &str) -> Option<String> {
    if origin.is_empty()
        || origin.contains('*')
        || !origin.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return None;
    }

    let (scheme_raw, authority) = origin.split_once("://")?;
    let scheme = match scheme_raw.to_ascii_lowercase().as_str() {
        "http" => "http",
        "https" => "https",
        "tauri" => "tauri",
        _ => return None,
    };

    if authority.is_empty()
        || authority.ends_with(':')
        || authority.contains('/')
        || authority.contains('\\')
        || authority.contains('?')
        || authority.contains('#')
        || authority.contains('@')
        || authority.contains('%')
    {
        return None;
    }

    let (parsed_for_host, explicit_port) = if scheme == "tauri" {
        // Parse with `tauri://` to preserve explicit ports like `:80`/`:443` (not default for
        // `tauri`), and also parse with `http://` to enforce WHATWG special-scheme host
        // normalization and strict IPv4/IPv6 parsing.
        let tauri_url = Url::parse(&format!("tauri://{authority}")).ok()?;
        let http_probe = Url::parse(&format!("http://{authority}")).ok()?;
        if !tauri_url.path().is_empty()
            || !tauri_url.username().is_empty()
            || tauri_url.password().is_some()
            || tauri_url.query().is_some()
            || tauri_url.fragment().is_some()
        {
            return None;
        }
        (http_probe, tauri_url.port())
    } else {
        let parsed = Url::parse(&format!("{scheme}://{authority}")).ok()?;
        if parsed.path() != "/"
            || !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return None;
        }
        let port = parsed.port();
        (parsed, port)
    };

    if explicit_port == Some(0) {
        return None;
    }

    validate_url_host(&parsed_for_host)?;
    let canonical_host = parsed_for_host.host_str()?;

    Some(match explicit_port {
        Some(port) => format!("{scheme}://{canonical_host}:{port}"),
        None => format!("{scheme}://{canonical_host}"),
    })
}

/// Returns true when `origin` is a valid strict origin.
pub fn is_strict_origin(origin: &str) -> bool {
    canonicalize_strict_origin(origin).is_some()
}
