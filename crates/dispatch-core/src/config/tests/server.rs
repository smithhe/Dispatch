//! Unit tests for top-level server configuration, guardrails, and credential redaction.

use std::collections::HashMap;
use std::ffi::OsString;

use crate::guardrails::GuardrailError;

use super::super::error::ConfigError;
use super::super::object_store::ObjectStoreBackend;
use super::super::server::ServerConfig;

#[test]
fn defaults_parse_from_empty_env() {
    let cfg = ServerConfig::from_map(&HashMap::new()).expect("default config");
    assert_eq!(cfg.bind_addr, "127.0.0.1:8080".parse().unwrap());
    assert_eq!(cfg.public_url, "http://localhost:8080");
    assert_eq!(
        cfg.web_origins,
        vec![
            "http://localhost:5173".to_string(),
            "http://tauri.localhost".to_string(),
            "tauri://localhost".to_string(),
        ]
    );
    assert!(cfg.trusted_proxy_ips.is_empty());
    assert_eq!(cfg.object_store.backend, ObjectStoreBackend::Memory);
    assert_eq!(cfg.object_store.log_retention_days, 90);
    assert_eq!(
        cfg.oidc.redirect_uri,
        "http://localhost:5173/api/v1/auth/callback"
    );
    assert_eq!(cfg.oidc.desktop_redirect_uri, "dispatch://auth/callback");
}

#[test]
fn from_os_lookup_and_from_map_share_the_exact_same_key_set() {
    let mut map = HashMap::new();
    map.insert("DISPATCH_BIND_ADDR".into(), "0.0.0.0:9090".into());
    map.insert(
        "DISPATCH_PUBLIC_URL".into(),
        "https://dispatch.example.org".into(),
    );
    map.insert(
        "DISPATCH_TRUSTED_PROXY_IPS".into(),
        "127.0.0.1, ::ffff:10.0.0.2, ::1".into(),
    );
    map.insert("DISPATCH_STALL_TIMEOUT_SECS".into(), "300".into());
    map.insert("DISPATCH_PROJECT_MAX_ATTEMPTS".into(), "20".into());

    let from_map = ServerConfig::from_map(&map).expect("from_map");
    let from_os = ServerConfig::from_os_lookup(|key| map.get(key).map(OsString::from))
        .expect("from_os_lookup");
    assert_eq!(from_map, from_os);
}

#[test]
fn guardrail_env_vars_reject_negative_and_out_of_range_integers() {
    let mut neg = HashMap::new();
    neg.insert("DISPATCH_STALL_TIMEOUT_SECS".into(), "-10".into());
    assert_eq!(
        ServerConfig::from_map(&neg),
        Err(ConfigError::Guardrails(
            GuardrailError::InvalidExecutionOrdering
        ))
    );

    let mut overflow = HashMap::new();
    overflow.insert("DISPATCH_PROJECT_MAX_ATTEMPTS".into(), "2147483648".into());
    assert_eq!(
        ServerConfig::from_map(&overflow),
        Err(ConfigError::InvalidValue {
            key: "DISPATCH_PROJECT_MAX_ATTEMPTS",
            value: "2147483648".to_string(),
        })
    );
}

#[test]
fn legacy_goal_guardrail_env_vars_fail_fast_with_rename_guidance() {
    for (legacy, replacement) in [
        (
            "DISPATCH_GOAL_MAX_ACTIVE_SECS",
            "DISPATCH_PROJECT_MAX_ACTIVE_SECS",
        ),
        (
            "DISPATCH_GOAL_MAX_ATTEMPTS",
            "DISPATCH_PROJECT_MAX_ATTEMPTS",
        ),
        (
            "DISPATCH_GOAL_MAX_REVIEW_ROUNDS",
            "DISPATCH_PROJECT_MAX_REVIEW_ROUNDS",
        ),
    ] {
        let mut env = HashMap::new();
        env.insert(legacy.into(), "5".into());
        let err =
            ServerConfig::from_map(&env).expect_err("legacy goal guardrail env var must fail fast");
        assert_eq!(
            err,
            ConfigError::InvalidValue {
                key: legacy,
                value: format!("legacy variable removed; rename to {replacement}"),
            }
        );
        assert!(err.to_string().contains(replacement));
    }

    // Blank/empty legacy env vars remain ignored (treated as unset).
    let mut blank = HashMap::new();
    blank.insert("DISPATCH_GOAL_MAX_ATTEMPTS".into(), "   ".into());
    assert!(ServerConfig::from_map(&blank).is_ok());
}

#[test]
fn debug_output_redacts_credentials() {
    let mut env = HashMap::new();
    env.insert(
        "DATABASE_URL".into(),
        "postgres://dispatch:db-secret-pw@127.0.0.1:5432/dispatch".into(),
    );
    env.insert("OBJECT_STORE_ACCESS_KEY_ID".into(), "b2-key-id-123".into());
    env.insert(
        "OBJECT_STORE_SECRET_ACCESS_KEY".into(),
        "b2-app-secret-456".into(),
    );

    let cfg = ServerConfig::from_map(&env).expect("valid config");
    let debug = format!("{cfg:?}");
    assert!(!debug.contains("db-secret-pw"));
    assert!(!debug.contains("b2-key-id-123"));
    assert!(!debug.contains("b2-app-secret-456"));
    assert!(debug.contains("[REDACTED]"));
}

#[cfg(unix)]
#[test]
fn from_os_lookup_handles_non_utf8_without_panicking() {
    use std::os::unix::ffi::OsStringExt;

    let bad_os = OsString::from_vec(vec![0xff, 0xfe]);
    let err = ServerConfig::from_os_lookup(|key| {
        if key == "DISPATCH_PUBLIC_URL" {
            Some(bad_os.clone())
        } else {
            None
        }
    })
    .expect_err("non-utf8 dispatch key should error");

    assert_eq!(
        err,
        ConfigError::InvalidValue {
            key: "DISPATCH_PUBLIC_URL",
            value: "<non-utf8>".to_string(),
        }
    );
}
