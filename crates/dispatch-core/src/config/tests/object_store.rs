//! Unit tests for object-store configuration loading, retention bounds, and prefix validation.

use std::collections::HashMap;

use super::super::error::ConfigError;
use super::super::object_store::{
    MAX_OBJECT_STORE_KEY_SEGMENT_LEN, MAX_OBJECT_STORE_LOG_RETENTION_DAYS, ObjectStoreBackend,
};
use super::super::server::ServerConfig;

#[test]
fn parses_b2_s3_and_oidc_configuration() {
    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "s3".into());
    env.insert(
        "OBJECT_STORE_ENDPOINT".into(),
        "https://s3.us-west-004.backblazeb2.com".into(),
    );
    env.insert("OBJECT_STORE_REGION".into(), "us-west-004".into());
    env.insert("OBJECT_STORE_BUCKET".into(), "dispatch-artifacts".into());
    env.insert("OBJECT_STORE_ACCESS_KEY_ID".into(), "b2-key-id".into());
    env.insert(
        "OBJECT_STORE_SECRET_ACCESS_KEY".into(),
        "b2-application-key".into(),
    );
    env.insert("OBJECT_STORE_PREFIX".into(), "artifacts/".into());
    env.insert(
        "OIDC_ISSUER_URL".into(),
        "https://id.example.internal".into(),
    );
    env.insert("OIDC_CLIENT_ID".into(), "dispatch-web".into());

    let cfg = ServerConfig::from_map(&env).expect("parse s3 + oidc");
    assert_eq!(cfg.object_store.backend, ObjectStoreBackend::S3);
    assert_eq!(
        cfg.object_store.endpoint.as_deref(),
        Some("https://s3.us-west-004.backblazeb2.com")
    );
    assert_eq!(cfg.object_store.region.as_deref(), Some("us-west-004"));
    assert_eq!(
        cfg.object_store.bucket.as_deref(),
        Some("dispatch-artifacts")
    );
    assert_eq!(cfg.object_store.prefix, "artifacts");
    assert_eq!(
        cfg.oidc.issuer_url.as_deref(),
        Some("https://id.example.internal")
    );
}

#[test]
fn object_store_validation_rejects_zero_retention_non_loopback_http_bad_prefix_and_missing_s3_fields()
 {
    // Zero log retention days must fail closed.
    let mut zero_retention = HashMap::new();
    zero_retention.insert("OBJECT_STORE_LOG_RETENTION_DAYS".into(), "0".into());
    assert!(matches!(
        ServerConfig::from_map(&zero_retention),
        Err(ConfigError::InvalidValue {
            key: "OBJECT_STORE_LOG_RETENTION_DAYS",
            ..
        })
    ));

    // Non-loopback plaintext HTTP endpoint must fail closed, while loopback HTTP is permitted.
    let mut remote_http = HashMap::new();
    remote_http.insert(
        "OBJECT_STORE_ENDPOINT".into(),
        "http://s3.us-west-004.backblazeb2.com".into(),
    );
    assert!(matches!(
        ServerConfig::from_map(&remote_http),
        Err(ConfigError::InvalidValue {
            key: "OBJECT_STORE_ENDPOINT",
            ..
        })
    ));

    let mut loopback_s3 = HashMap::new();
    loopback_s3.insert("OBJECT_STORE_BACKEND".into(), "b2".into());
    loopback_s3.insert(
        "OBJECT_STORE_ENDPOINT".into(),
        "http://127.0.0.1:9000".into(),
    );
    loopback_s3.insert("OBJECT_STORE_REGION".into(), "us-west-004".into());
    loopback_s3.insert("OBJECT_STORE_BUCKET".into(), "local-test".into());
    loopback_s3.insert("OBJECT_STORE_ACCESS_KEY_ID".into(), "test-key".into());
    loopback_s3.insert(
        "OBJECT_STORE_SECRET_ACCESS_KEY".into(),
        "test-secret".into(),
    );
    let parsed = ServerConfig::from_map(&loopback_s3).expect("loopback s3 valid");
    assert_eq!(parsed.object_store.backend, ObjectStoreBackend::S3);
    assert!(parsed.object_store.is_loopback_http_endpoint());

    // Missing any required S3/B2 field fails closed.
    for missing_key in [
        "OBJECT_STORE_ENDPOINT",
        "OBJECT_STORE_REGION",
        "OBJECT_STORE_BUCKET",
        "OBJECT_STORE_ACCESS_KEY_ID",
        "OBJECT_STORE_SECRET_ACCESS_KEY",
    ] {
        let mut env = loopback_s3.clone();
        env.remove(missing_key);
        let err = ServerConfig::from_map(&env).expect_err(missing_key);
        assert!(
            matches!(err, ConfigError::InvalidValue { key, .. } if key == missing_key),
            "expected missing {missing_key} error, got {err:?}"
        );
    }

    // Local backend defaults local_dir when omitted and rejects blank / control-char paths.
    let mut max_retention = HashMap::new();
    max_retention.insert(
        "OBJECT_STORE_LOG_RETENTION_DAYS".into(),
        MAX_OBJECT_STORE_LOG_RETENTION_DAYS.to_string(),
    );
    let max_cfg = ServerConfig::from_map(&max_retention).expect("max retention valid");
    assert_eq!(
        max_cfg.object_store.log_retention_days,
        MAX_OBJECT_STORE_LOG_RETENTION_DAYS
    );

    let mut over_retention = HashMap::new();
    over_retention.insert(
        "OBJECT_STORE_LOG_RETENTION_DAYS".into(),
        (MAX_OBJECT_STORE_LOG_RETENTION_DAYS + 1).to_string(),
    );
    assert_eq!(
        ServerConfig::from_map(&over_retention),
        Err(ConfigError::InvalidValue {
            key: "OBJECT_STORE_LOG_RETENTION_DAYS",
            value: (MAX_OBJECT_STORE_LOG_RETENTION_DAYS + 1).to_string(),
        })
    );
    let mut mutated = max_cfg.object_store;
    mutated.log_retention_days = MAX_OBJECT_STORE_LOG_RETENTION_DAYS + 1;
    assert_eq!(
        mutated.validate(),
        Err(ConfigError::InvalidValue {
            key: "OBJECT_STORE_LOG_RETENTION_DAYS",
            value: (MAX_OBJECT_STORE_LOG_RETENTION_DAYS + 1).to_string(),
        })
    );

    let mut local_default = HashMap::new();
    local_default.insert("OBJECT_STORE_BACKEND".into(), "local".into());
    let cfg = ServerConfig::from_map(&local_default).expect("local default dir");
    assert_eq!(
        cfg.object_store.local_dir.as_deref(),
        Some("./.data/artifacts")
    );

    for bad_dir in [
        "",
        "   ",
        "./artifacts\nnext",
        "./artifacts\0bad",
        "\t./dir",
    ] {
        let mut env = HashMap::new();
        env.insert("OBJECT_STORE_BACKEND".into(), "local".into());
        env.insert("OBJECT_STORE_LOCAL_DIR".into(), bad_dir.into());
        assert!(
            matches!(
                ServerConfig::from_map(&env),
                Err(ConfigError::InvalidValue {
                    key: "OBJECT_STORE_LOCAL_DIR",
                    ..
                })
            ),
            "expected invalid local_dir for {bad_dir:?}"
        );
    }

    // Prefix normalization and traversal/control-char rejection.
    let mut norm_env = HashMap::new();
    norm_env.insert("OBJECT_STORE_PREFIX".into(), "dispatch/prod/".into());
    let cfg = ServerConfig::from_map(&norm_env).expect("valid nested prefix");
    assert_eq!(cfg.object_store.prefix, "dispatch/prod");

    for bad_prefix in [
        "/",
        "/artifacts",
        "../secrets",
        "artifacts/../secrets",
        "..",
        ".",
        "artifacts/./logs",
        "artifacts\\logs",
        "artifacts//logs",
        "artifacts\nlogs",
        "artifacts\0logs",
        "artifacts\tlogs",
        "artifacts logs",
        ".hidden/artifacts",
    ] {
        let mut env = HashMap::new();
        env.insert("OBJECT_STORE_PREFIX".into(), bad_prefix.into());
        assert!(
            matches!(
                ServerConfig::from_map(&env),
                Err(ConfigError::InvalidValue {
                    key: "OBJECT_STORE_PREFIX",
                    ..
                })
            ),
            "expected invalid prefix for {bad_prefix:?}"
        );
    }

    // Single prefix segment exceeding `MAX_OBJECT_STORE_KEY_SEGMENT_LEN` (128) must fail closed
    // at config load time rather than later during key construction.
    let mut long_seg_env = HashMap::new();
    long_seg_env.insert(
        "OBJECT_STORE_PREFIX".into(),
        "a".repeat(MAX_OBJECT_STORE_KEY_SEGMENT_LEN + 1),
    );
    assert!(matches!(
        ServerConfig::from_map(&long_seg_env),
        Err(ConfigError::InvalidValue {
            key: "OBJECT_STORE_PREFIX",
            ..
        })
    ));
}
