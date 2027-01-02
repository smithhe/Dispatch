//! Unit tests for web-origin canonicalization, URL validation, and trusted proxy IP parsing.

use std::collections::HashMap;
use std::net::IpAddr;

use super::super::error::ConfigError;
use super::super::network::canonicalize_strict_origin;
use super::super::server::ServerConfig;

#[test]
fn canonicalizes_origin_case_default_ports_fqdn_trailing_dot_and_whatwg_ipv6() {
    let mut env = HashMap::new();
    env.insert(
        "DISPATCH_WEB_ORIGIN".into(),
        "HTTPS://Example.COM:443, http://LOCALHOST:80, http://[0:0:0:0:0:0:0:1]:5173, https://Dispatch.Example.Org., http://[::ffff:127.0.0.1]:8080, TAURI://LOCALHOST, tauri://localhost:80".into(),
    );
    let cfg = ServerConfig::from_map(&env).expect("canonicalized origins");
    assert_eq!(
        cfg.web_origins,
        vec![
            "https://example.com".to_string(),
            "http://localhost".to_string(),
            "http://[::1]:5173".to_string(),
            "https://dispatch.example.org.".to_string(),
            "http://[::ffff:7f00:1]:8080".to_string(),
            "tauri://localhost".to_string(),
            "tauri://localhost:80".to_string(),
        ]
    );
}

#[test]
fn rejects_malformed_or_wildcard_web_origins() {
    for bad in [
        "*",
        "http://localhost:5173/",
        "http://localhost:5173/app",
        "http://localhost:5173\\app",
        "https://example.com?foo=bar",
        "https://example.com#frag",
        "ftp://example.com",
        "http://user:pass@localhost:5173",
        "http://localhost:5173\r\nX-Injected: 1",
        "http://localhost:0",
        "http://localhost:",
        "http://localhost:5173,",
        "http://[abcd]",
        "http://bad..host",
        "https://dispatch.example.org..",
        "http://.example.com",
        "http://999.999.999.999",
        "https://999.999.999.999.",
        "tauri://999.999.999.999",
        "http://-bad.example.com",
    ] {
        let mut env = HashMap::new();
        env.insert("DISPATCH_WEB_ORIGIN".into(), bad.into());
        let err = ServerConfig::from_map(&env).expect_err(bad);
        assert!(
            matches!(
                err,
                ConfigError::InvalidValue {
                    key: "DISPATCH_WEB_ORIGIN",
                    ..
                }
            ),
            "unexpected error for {bad}: {err:?}"
        );
    }
}

#[test]
fn validates_public_oidc_and_object_store_urls_and_redacts_error_credentials() {
    for (key, bad) in [
        ("DISPATCH_PUBLIC_URL", "http://999.999.999.999"),
        ("DISPATCH_PUBLIC_URL", "ftp://dispatch.example.org"),
        (
            "DISPATCH_PUBLIC_URL",
            "https://user:pass@dispatch.example.org",
        ),
        ("DISPATCH_PUBLIC_URL", "https://dispatch.example.org?a=1"),
        ("DISPATCH_PUBLIC_URL", "https://dispatch.example.org#frag"),
        ("DISPATCH_PUBLIC_URL", "https://dispatch.example.org:0"),
        ("OIDC_ISSUER_URL", "not-a-url"),
        ("OIDC_ISSUER_URL", "http://id.example.org"),
        ("OIDC_ISSUER_URL", "https://999.999.999.999"),
        ("OIDC_ISSUER_URL", "https://id.example.org?query=1"),
        ("OIDC_ISSUER_URL", "https://id.example.org/oidc\\v1"),
        ("OIDC_REDIRECT_URI", "https://app.example.org/cb#frag"),
        ("OIDC_REDIRECT_URI", "http://app.example.org/cb"),
        ("OIDC_REDIRECT_URI", "ftp://app.example.org/cb"),
        ("OIDC_DESKTOP_REDIRECT_URI", "javascript://alert(1)"),
        ("OIDC_DESKTOP_REDIRECT_URI", "dispatch://auth\\callback"),
        ("OIDC_DESKTOP_REDIRECT_URI", "ws://localhost:8080/cb"),
        ("OIDC_DESKTOP_REDIRECT_URI", "http://remote.example.org/cb"),
        ("OIDC_DESKTOP_REDIRECT_URI", "dispatch://999.999.999.999/cb"),
        ("OIDC_DESKTOP_REDIRECT_URI", "dispatch://bad..host/cb"),
        ("OIDC_DESKTOP_REDIRECT_URI", "dispatch://auth/callback#frag"),
        ("OIDC_DESKTOP_REDIRECT_URI", "not-a-uri"),
        ("OBJECT_STORE_ENDPOINT", "https://999.999.999.999"),
        ("OBJECT_STORE_ENDPOINT", "s3://bucket-only"),
        (
            "OBJECT_STORE_ENDPOINT",
            "https://key:super-secret@s3.example.org",
        ),
    ] {
        let mut env = HashMap::new();
        env.insert(key.into(), bad.into());
        let err = ServerConfig::from_map(&env).expect_err(bad);
        assert!(
            matches!(err, ConfigError::InvalidValue { key: err_key, .. } if err_key == key),
            "expected InvalidValue for {key}={bad}, got {err:?}"
        );
        let rendered = err.to_string();
        assert!(!rendered.contains("super-secret"));
        assert!(!rendered.contains("user:pass"));
    }

    // OIDC URLs preserve exact configured strings (e.g. explicit `:443`, single-slash RFC 8252
    // native callback), while public_url and endpoint canonicalize consistently (stripping bare `/`).
    let mut valid = HashMap::new();
    valid.insert(
        "DISPATCH_PUBLIC_URL".into(),
        "HTTPS://Dispatch.Example.Org.:443/".into(),
    );
    valid.insert(
        "OIDC_ISSUER_URL".into(),
        "https://id.example.org:443/oidc".into(),
    );
    valid.insert(
        "OIDC_REDIRECT_URI".into(),
        "https://dispatch.example.org:443/auth/callback?provider=oidc".into(),
    );
    valid.insert(
        "OIDC_DESKTOP_REDIRECT_URI".into(),
        "com.example.dispatch:/oauth2redirect".into(),
    );
    valid.insert(
        "OBJECT_STORE_ENDPOINT".into(),
        "https://s3.us-west-004.backblazeb2.com./".into(),
    );

    let cfg = ServerConfig::from_map(&valid).expect("valid urls");
    assert_eq!(cfg.public_url, "https://dispatch.example.org.");
    assert_eq!(
        cfg.oidc.issuer_url.as_deref(),
        Some("https://id.example.org:443/oidc")
    );
    assert_eq!(
        cfg.oidc.redirect_uri,
        "https://dispatch.example.org:443/auth/callback?provider=oidc"
    );
    assert_eq!(
        cfg.oidc.desktop_redirect_uri,
        "com.example.dispatch:/oauth2redirect"
    );
    assert_eq!(
        cfg.object_store.endpoint.as_deref(),
        Some("https://s3.us-west-004.backblazeb2.com.")
    );

    // Loopback HTTP is permitted for both local OIDC issuer and RFC 8252 desktop callback.
    let mut loopback = HashMap::new();
    loopback.insert("OIDC_ISSUER_URL".into(), "http://localhost:8081".into());
    loopback.insert(
        "OIDC_DESKTOP_REDIRECT_URI".into(),
        "http://127.0.0.1:41234/auth/callback".into(),
    );
    let cfg = ServerConfig::from_map(&loopback).expect("loopback oidc valid");
    assert_eq!(
        cfg.oidc.issuer_url.as_deref(),
        Some("http://localhost:8081")
    );
    assert_eq!(
        cfg.oidc.desktop_redirect_uri,
        "http://127.0.0.1:41234/auth/callback"
    );
}

#[test]
fn rejects_percent_encoded_hosts_across_url_validators() {
    assert_eq!(canonicalize_strict_origin("http://%6cocalhost:8081"), None);
    assert_eq!(canonicalize_strict_origin("https://%65xample.com"), None);

    let mut bad_public = HashMap::new();
    bad_public.insert(
        "DISPATCH_PUBLIC_URL".into(),
        "https://%65xample.com/app".into(),
    );
    assert!(ServerConfig::from_map(&bad_public).is_err());

    let mut bad_http_redirect = HashMap::new();
    bad_http_redirect.insert(
        "OIDC_DESKTOP_REDIRECT_URI".into(),
        "http://%6cocalhost:8081/callback".into(),
    );
    assert!(ServerConfig::from_map(&bad_http_redirect).is_err());

    let mut bad_custom_redirect = HashMap::new();
    bad_custom_redirect.insert(
        "OIDC_DESKTOP_REDIRECT_URI".into(),
        "dispatch://%61uth/callback".into(),
    );
    assert!(ServerConfig::from_map(&bad_custom_redirect).is_err());
}

#[test]
fn parses_and_normalizes_trusted_proxy_ips_and_rejects_malformed_entries() {
    // Blank/whitespace value stays empty (opt-in disabled).
    let mut blank = HashMap::new();
    blank.insert("DISPATCH_TRUSTED_PROXY_IPS".into(), "   ".into());
    let blank_cfg = ServerConfig::from_map(&blank).expect("blank trusted proxies valid");
    assert!(blank_cfg.trusted_proxy_ips.is_empty());

    // Comma-separated IPv4, IPv6, and IPv4-mapped IPv6 entries normalize and deduplicate.
    let mut valid = HashMap::new();
    valid.insert(
        "DISPATCH_TRUSTED_PROXY_IPS".into(),
        " 127.0.0.1 , ::ffff:127.0.0.1 , ::ffff:10.0.0.5 , ::1 , 2001:db8::1 ".into(),
    );
    let cfg = ServerConfig::from_map(&valid).expect("valid trusted proxies");
    assert_eq!(
        cfg.trusted_proxy_ips,
        vec![
            "127.0.0.1".parse::<IpAddr>().unwrap(),
            "10.0.0.5".parse::<IpAddr>().unwrap(),
            "::1".parse::<IpAddr>().unwrap(),
            "2001:db8::1".parse::<IpAddr>().unwrap(),
        ]
    );

    for bad in [
        "127.0.0.1,",
        ",127.0.0.1",
        "127.0.0.1,,10.0.0.1",
        "localhost",
        "10.0.0.0/8",
        "127.0.0.1:8080",
        "[::1]",
        "0.0.0.0",
        "::",
        "::ffff:0.0.0.0",
        "224.0.0.1",
        "ff02::1",
        "127.0.0.1\r\n10.0.0.1",
    ] {
        let mut env = HashMap::new();
        env.insert("DISPATCH_TRUSTED_PROXY_IPS".into(), bad.into());
        let err = ServerConfig::from_map(&env).expect_err(bad);
        assert!(
            matches!(
                err,
                ConfigError::InvalidValue {
                    key: "DISPATCH_TRUSTED_PROXY_IPS",
                    ..
                }
            ),
            "expected InvalidValue for DISPATCH_TRUSTED_PROXY_IPS={bad:?}, got {err:?}"
        );
    }
}
