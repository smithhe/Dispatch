//! `object_store` backend client construction for Backblaze B2 (S3-compatible), local disk,
//! and in-memory backends using pure-Rust TLS (`rustls` with zero OpenSSL dependencies).

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use dispatch_core::{ObjectStoreBackend, ObjectStoreConfig};
use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::{ClientOptions, ObjectStore, RetryConfig};
use url::{Host, Url};

use super::StorageError;
use super::redaction::Redactor;

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Builds a configured `object_store::ObjectStore` instance from [`ObjectStoreConfig`], failing
/// closed on missing/invalid configuration or non-loopback plaintext HTTP endpoints.
pub fn build_object_store(
    config: &ObjectStoreConfig,
    redactor: &Redactor,
) -> Result<Arc<dyn ObjectStore>, StorageError> {
    config
        .validate()
        .map_err(|err| StorageError::InvalidConfig(sanitize_error(&err.to_string(), redactor)))?;

    match config.backend {
        ObjectStoreBackend::Memory => Ok(Arc::new(InMemory::new())),
        ObjectStoreBackend::Local => build_local_store(config, redactor),
        ObjectStoreBackend::S3 => build_s3_store(config, redactor),
    }
}

fn build_local_store(
    config: &ObjectStoreConfig,
    redactor: &Redactor,
) -> Result<Arc<dyn ObjectStore>, StorageError> {
    let raw_dir = config.local_dir.as_deref().ok_or_else(|| {
        StorageError::InvalidConfig("OBJECT_STORE_LOCAL_DIR is required for local backend".into())
    })?;
    let trimmed = raw_dir.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return Err(StorageError::InvalidConfig(
            "OBJECT_STORE_LOCAL_DIR must be a non-empty path without control characters".into(),
        ));
    }

    let path = PathBuf::from(trimmed);
    fs::create_dir_all(&path).map_err(|err| {
        StorageError::Backend(format!(
            "failed to create local artifact directory: {}",
            sanitize_error(&err.to_string(), redactor)
        ))
    })?;

    let store = LocalFileSystem::new_with_prefix(&path).map_err(|err| {
        StorageError::Backend(format!(
            "failed to initialize local filesystem object store: {}",
            sanitize_error(&err.to_string(), redactor)
        ))
    })?;
    Ok(Arc::new(store))
}

fn build_s3_store(
    config: &ObjectStoreConfig,
    redactor: &Redactor,
) -> Result<Arc<dyn ObjectStore>, StorageError> {
    let endpoint = config.endpoint.as_deref().ok_or_else(|| {
        StorageError::InvalidConfig("OBJECT_STORE_ENDPOINT is required for s3 backend".into())
    })?;
    let region = config.region.as_deref().ok_or_else(|| {
        StorageError::InvalidConfig("OBJECT_STORE_REGION is required for s3 backend".into())
    })?;
    let bucket = config.bucket.as_deref().ok_or_else(|| {
        StorageError::InvalidConfig("OBJECT_STORE_BUCKET is required for s3 backend".into())
    })?;
    let access_key_id = config.access_key_id.as_deref().ok_or_else(|| {
        StorageError::InvalidConfig("OBJECT_STORE_ACCESS_KEY_ID is required for s3 backend".into())
    })?;
    let secret_access_key = config.secret_access_key.as_deref().ok_or_else(|| {
        StorageError::InvalidConfig(
            "OBJECT_STORE_SECRET_ACCESS_KEY is required for s3 backend".into(),
        )
    })?;

    let parsed = Url::parse(endpoint).map_err(|_| {
        StorageError::InvalidConfig("OBJECT_STORE_ENDPOINT is not a valid URL".into())
    })?;
    let allow_http = match parsed.scheme() {
        "https" => false,
        "http" if is_loopback_host(&parsed) => true,
        _ => {
            return Err(StorageError::InvalidConfig(
                "OBJECT_STORE_ENDPOINT must use https (plaintext http is allowed only for loopback test endpoints)".into(),
            ));
        }
    };

    let client_options = ClientOptions::new()
        .with_allow_http(allow_http)
        .with_connect_timeout(DEFAULT_CONNECT_TIMEOUT)
        .with_timeout(DEFAULT_REQUEST_TIMEOUT);

    let retry_config = RetryConfig {
        max_retries: 2,
        ..RetryConfig::default()
    };

    let store = AmazonS3Builder::new()
        .with_endpoint(endpoint)
        .with_region(region)
        .with_bucket_name(bucket)
        .with_access_key_id(access_key_id)
        .with_secret_access_key(secret_access_key)
        .with_allow_http(allow_http)
        .with_virtual_hosted_style_request(false)
        .with_client_options(client_options)
        .with_retry(retry_config)
        .build()
        .map_err(|err| {
            StorageError::Backend(format!(
                "failed to build S3/B2 object store client: {}",
                sanitize_error(&err.to_string(), redactor)
            ))
        })?;

    Ok(Arc::new(store))
}

fn is_loopback_host(url: &Url) -> bool {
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

pub(crate) fn sanitize_error(raw: &str, redactor: &Redactor) -> String {
    let scrubbed = redactor.redact_str(raw);
    String::from_utf8(scrubbed.redacted_bytes)
        .unwrap_or_else(|_| "storage backend error".to_string())
}
