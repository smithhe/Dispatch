//! Private artifact storage service backed by Apache Arrow's `object_store` crate with
//! mandatory pre-upload secret/token redaction, strict retention prefix separation, size bounds,
//! and SHA-256 integrity verification.

mod binary;
pub mod client;
pub mod keys;
pub mod redaction;

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use dispatch_core::{ObjectStoreBackend, ObjectStoreConfig, Sha256Digest};
use futures_util::StreamExt;
use object_store::{Attribute, Attributes, ObjectStore, ObjectStoreExt, PutOptions, PutPayload};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest as _, Sha256};
use thiserror::Error;
use tokio::sync::Semaphore;
use zeroize::Zeroizing;

use crate::auth::crypto::generate_public_id;
use crate::db::artifacts::ArtifactReference;

use self::client::{build_object_store, sanitize_error};
pub use self::keys::{
    ArtifactKind, ArtifactRetentionClass, ArtifactScope, build_artifact_key, validate_key_segment,
    validate_object_key_within_prefix,
};
pub use self::redaction::{
    REDACTED_PLACEHOLDER, RedactionCategory, RedactionError, RedactionResult, Redactor,
};

/// Default maximum artifact payload size (16 MiB).
pub const DEFAULT_MAX_ARTIFACT_BYTES: usize = 16 * 1024 * 1024;
/// Default maximum explicit binary artifact size (8 MiB).
pub const DEFAULT_MAX_BINARY_ARTIFACT_BYTES: usize = 8 * 1024 * 1024;
/// Default maximum concurrent blocking binary image sanitization jobs per [`ArtifactStore`].
pub const DEFAULT_MAX_CONCURRENT_BINARY_SANITIZATIONS: usize = 4;

/// Text payloads at or above this threshold are redacted on `tokio::task::spawn_blocking` so
/// large artifact uploads (up to 16 MiB) never starve the async executor.
const LARGE_TEXT_REDACTION_OFFLOAD_BYTES: usize = 64 * 1024;

/// Upper bound for pre-allocating download buffers from remote `Content-Length` metadata.
const MAX_INITIAL_DOWNLOAD_CAPACITY_BYTES: usize = 256 * 1024;

const ALLOWED_TEXT_MEDIA_TYPES: &[&str] = &[
    "text/plain",
    "text/markdown",
    "text/csv",
    "text/x-diff",
    "text/x-patch",
    "application/json",
    "application/x-ndjson",
    "application/ndjson",
    "application/yaml",
    "application/x-yaml",
    "text/yaml",
];

const ALLOWED_BINARY_MEDIA_TYPES: &[&str] = &["image/png", "image/jpeg", "image/webp", "image/gif"];

/// Errors produced by [`ArtifactStore`]. Error messages are scrubbed so raw secrets never leak.
#[derive(Debug, Error)]
pub enum StorageError {
    #[error("invalid object store configuration: {0}")]
    InvalidConfig(String),
    #[error("invalid artifact scope: {0}")]
    InvalidScope(String),
    #[error("invalid object key: {0}")]
    InvalidObjectKey(String),
    #[error("unsupported content type `{content_type}` for {payload_kind} artifact")]
    UnsupportedContentType {
        payload_kind: &'static str,
        content_type: String,
    },
    #[error("binary artifacts are not permitted for verbose log retention class")]
    BinaryNotAllowedForLogs,
    #[error("binary payload bytes do not match declared content type `{content_type}`")]
    BinarySignatureMismatch { content_type: String },
    #[error(transparent)]
    Redaction(#[from] RedactionError),
    #[error("artifact payload size {actual_bytes} bytes exceeds maximum allowed {max_bytes} bytes")]
    PayloadTooLarge {
        actual_bytes: usize,
        max_bytes: usize,
    },
    #[error("artifact not found: {key}")]
    NotFound { key: String },
    #[error("artifact integrity check failed: expected sha256 {expected}, got {actual}")]
    IntegrityMismatch {
        expected: Sha256Digest,
        actual: Sha256Digest,
    },
    #[error("failed to generate artifact identifier")]
    IdGeneration,
    #[error("object store backend error: {0}")]
    Backend(String),
}

/// Tuning knobs for [`ArtifactStore`].
#[derive(Clone)]
pub struct ArtifactStoreOptions {
    pub max_artifact_bytes: usize,
    pub max_binary_artifact_bytes: usize,
    pub max_concurrent_binary_sanitizations: usize,
    pub extra_secrets: Vec<Zeroizing<String>>,
}

impl ArtifactStoreOptions {
    pub fn with_extra_secrets<I, S>(mut self, secrets: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.extra_secrets = secrets
            .into_iter()
            .map(|s| Zeroizing::new(s.into()))
            .collect();
        self
    }
}

impl Default for ArtifactStoreOptions {
    fn default() -> Self {
        Self {
            max_artifact_bytes: DEFAULT_MAX_ARTIFACT_BYTES,
            max_binary_artifact_bytes: DEFAULT_MAX_BINARY_ARTIFACT_BYTES,
            max_concurrent_binary_sanitizations: DEFAULT_MAX_CONCURRENT_BINARY_SANITIZATIONS,
            extra_secrets: Vec::new(),
        }
    }
}

impl fmt::Debug for ArtifactStoreOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ArtifactStoreOptions")
            .field("max_artifact_bytes", &self.max_artifact_bytes)
            .field("max_binary_artifact_bytes", &self.max_binary_artifact_bytes)
            .field(
                "max_concurrent_binary_sanitizations",
                &self.max_concurrent_binary_sanitizations,
            )
            .field("extra_secrets_count", &self.extra_secrets.len())
            .finish()
    }
}

/// Explicit artifact payload discrimination so raw text/logs/JSON can never bypass mandatory
/// redaction by pretending to be opaque binary bytes.
#[derive(Clone)]
pub enum ArtifactPayload {
    /// Text, log, diff, markdown, or JSON artifact that MUST be valid UTF-8 and ALWAYS passes
    /// through [`Redactor`] before hashing and upload.
    Text {
        bytes: Vec<u8>,
        content_type: String,
    },
    /// Explicit binary evidence artifact (raster screenshots only) validated against an explicit
    /// content-type allowlist, size ceiling, forbidden-metadata/trailing-byte checks, and full
    /// pixel decode + clean metadata-free re-encoding. Disallowed for logs.
    Binary {
        bytes: Vec<u8>,
        content_type: String,
    },
}

impl ArtifactPayload {
    pub fn plain_text(text: impl Into<String>) -> Self {
        Self::Text {
            bytes: text.into().into_bytes(),
            content_type: "text/plain; charset=utf-8".to_string(),
        }
    }

    pub fn json(json_text: impl Into<String>) -> Self {
        Self::Text {
            bytes: json_text.into().into_bytes(),
            content_type: "application/json; charset=utf-8".to_string(),
        }
    }

    pub fn markdown(md: impl Into<String>) -> Self {
        Self::Text {
            bytes: md.into().into_bytes(),
            content_type: "text/markdown; charset=utf-8".to_string(),
        }
    }

    pub fn ndjson(ndjson: impl Into<String>) -> Self {
        Self::Text {
            bytes: ndjson.into().into_bytes(),
            content_type: "application/x-ndjson; charset=utf-8".to_string(),
        }
    }

    pub fn text_bytes(bytes: Vec<u8>, content_type: impl Into<String>) -> Self {
        Self::Text {
            bytes,
            content_type: content_type.into(),
        }
    }

    pub fn binary(bytes: Vec<u8>, content_type: impl Into<String>) -> Self {
        Self::Binary {
            bytes,
            content_type: content_type.into(),
        }
    }
}

impl fmt::Debug for ArtifactPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Text {
                bytes,
                content_type,
            } => f
                .debug_struct("ArtifactPayload::Text")
                .field("bytes_len", &bytes.len())
                .field("content_type", content_type)
                .finish(),
            Self::Binary {
                bytes,
                content_type,
            } => f
                .debug_struct("ArtifactPayload::Binary")
                .field("bytes_len", &bytes.len())
                .field("content_type", content_type)
                .finish(),
        }
    }
}

/// Request to store an artifact after mandatory redaction, validation, and post-redaction hashing.
#[derive(Clone)]
pub struct PutArtifactRequest {
    /// Optional explicit artifact ID; generated with OS CSPRNG (`art_<hex>`) when omitted.
    pub artifact_id: Option<String>,
    pub scope: ArtifactScope,
    pub kind: ArtifactKind,
    pub file_name: String,
    pub payload: ArtifactPayload,
    pub metadata: Value,
    /// Optional per-request extra secrets to scrub in addition to the store-wide redactor.
    pub extra_secrets: Vec<Zeroizing<String>>,
    /// Optional timestamp override (defaults to `Utc::now()`).
    pub created_at: Option<DateTime<Utc>>,
}

impl PutArtifactRequest {
    pub fn new(
        scope: ArtifactScope,
        kind: ArtifactKind,
        file_name: impl Into<String>,
        payload: ArtifactPayload,
    ) -> Self {
        Self {
            artifact_id: None,
            scope,
            kind,
            file_name: file_name.into(),
            payload,
            metadata: Value::Object(Map::new()),
            extra_secrets: Vec::new(),
            created_at: None,
        }
    }

    pub fn with_artifact_id(mut self, id: impl Into<String>) -> Self {
        self.artifact_id = Some(id.into());
        self
    }

    pub fn with_metadata(mut self, metadata: Value) -> Self {
        self.metadata = metadata;
        self
    }

    pub fn with_extra_secrets<I, S>(mut self, secrets: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.extra_secrets = secrets
            .into_iter()
            .map(|s| Zeroizing::new(s.into()))
            .collect();
        self
    }

    pub fn with_created_at(mut self, created_at: DateTime<Utc>) -> Self {
        self.created_at = Some(created_at);
        self
    }
}

impl fmt::Debug for PutArtifactRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PutArtifactRequest")
            .field("artifact_id", &self.artifact_id)
            .field("scope", &self.scope)
            .field("kind", &self.kind)
            .field("file_name", &self.file_name)
            .field("payload", &self.payload)
            .field("extra_secrets_count", &self.extra_secrets.len())
            .field("created_at", &self.created_at)
            .finish()
    }
}

/// Summary of an artifact stored in object storage, ready to persist in PostgreSQL via
/// [`Self::to_artifact_reference`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredArtifact {
    pub id: String,
    pub scope: ArtifactScope,
    pub kind: ArtifactKind,
    pub retention_class: ArtifactRetentionClass,
    pub object_key: String,
    pub content_type: String,
    pub size_bytes: u64,
    pub sha256: Sha256Digest,
    pub redaction_count: usize,
    pub redacted_categories: Vec<RedactionCategory>,
    pub e_tag: Option<String>,
    pub metadata: Value,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
}

impl StoredArtifact {
    /// Builds an [`ArtifactReference`] ready to insert via [`crate::db::artifacts::ArtifactRepository`].
    pub fn to_artifact_reference(&self) -> Result<ArtifactReference, StorageError> {
        let size_bytes =
            i64::try_from(self.size_bytes).map_err(|_| StorageError::PayloadTooLarge {
                actual_bytes: usize::MAX,
                max_bytes: usize::try_from(i64::MAX).unwrap_or(usize::MAX),
            })?;
        Ok(ArtifactReference {
            id: self.id.clone(),
            org_id: self.scope.org_id.clone(),
            project_id: Some(self.scope.project_id.clone()),
            goal_id: self.scope.goal_id.clone(),
            ticket_id: self.scope.ticket_id.clone(),
            execution_id: self.scope.execution_id.clone(),
            kind: self.kind.as_str().to_string(),
            object_key: self.object_key.clone(),
            content_type: self.content_type.clone(),
            size_bytes,
            sha256: self.sha256.clone(),
            metadata: self.metadata.clone(),
            created_at: self.created_at,
            expires_at: self.expires_at,
        })
    }
}

/// Metadata returned by `HEAD` / existence probes against object storage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactObjectMeta {
    pub object_key: String,
    pub size_bytes: u64,
    pub last_modified: DateTime<Utc>,
    pub e_tag: Option<String>,
}

/// Artifact bytes downloaded from object storage along with verified post-read SHA-256 digest.
#[derive(Clone, PartialEq, Eq)]
pub struct RetrievedArtifact {
    pub object_key: String,
    pub bytes: Bytes,
    pub sha256: Sha256Digest,
    pub size_bytes: u64,
    pub last_modified: DateTime<Utc>,
    pub e_tag: Option<String>,
}

impl RetrievedArtifact {
    pub fn as_utf8(&self) -> Result<&str, std::str::Utf8Error> {
        std::str::from_utf8(&self.bytes)
    }
}

impl fmt::Debug for RetrievedArtifact {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RetrievedArtifact")
            .field("object_key", &self.object_key)
            .field("bytes_len", &self.bytes.len())
            .field("sha256", &self.sha256)
            .field("size_bytes", &self.size_bytes)
            .field("last_modified", &self.last_modified)
            .field("e_tag", &self.e_tag)
            .finish()
    }
}

/// Private artifact storage service encapsulating `object_store` and mandatory secret redaction.
#[derive(Clone)]
pub struct ArtifactStore {
    backend: ObjectStoreBackend,
    store: Arc<dyn ObjectStore>,
    prefix: String,
    log_retention_days: u32,
    max_artifact_bytes: usize,
    max_binary_artifact_bytes: usize,
    binary_sanitize_semaphore: Arc<Semaphore>,
    redactor: Redactor,
}

impl fmt::Debug for ArtifactStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ArtifactStore")
            .field("backend", &self.backend)
            .field("prefix", &self.prefix)
            .field("log_retention_days", &self.log_retention_days)
            .field("max_artifact_bytes", &self.max_artifact_bytes)
            .field("max_binary_artifact_bytes", &self.max_binary_artifact_bytes)
            .field("redactor", &self.redactor)
            .finish()
    }
}

impl ArtifactStore {
    /// Initializes an [`ArtifactStore`] with default size limits from [`ObjectStoreConfig`].
    pub fn from_config(config: &ObjectStoreConfig) -> Result<Self, StorageError> {
        Self::from_config_with_options(config, ArtifactStoreOptions::default())
    }

    /// Initializes an [`ArtifactStore`] with custom size limits and optional extra secrets.
    ///
    /// Any configured S3/B2 `access_key_id` and `secret_access_key` are automatically registered
    /// in the internal [`Redactor`] so storage credentials can never leak into uploaded artifacts
    /// or backend error messages.
    pub fn from_config_with_options(
        config: &ObjectStoreConfig,
        options: ArtifactStoreOptions,
    ) -> Result<Self, StorageError> {
        let ArtifactStoreOptions {
            max_artifact_bytes,
            max_binary_artifact_bytes,
            max_concurrent_binary_sanitizations,
            extra_secrets,
        } = options;

        if max_artifact_bytes == 0 {
            return Err(StorageError::InvalidConfig(
                "max_artifact_bytes must be >= 1".to_string(),
            ));
        }
        if max_binary_artifact_bytes == 0 || max_binary_artifact_bytes > max_artifact_bytes {
            return Err(StorageError::InvalidConfig(
                "max_binary_artifact_bytes must be in 1..=max_artifact_bytes".to_string(),
            ));
        }
        if max_concurrent_binary_sanitizations == 0 {
            return Err(StorageError::InvalidConfig(
                "max_concurrent_binary_sanitizations must be >= 1".to_string(),
            ));
        }

        let mut redactor = Redactor::new();
        for secret in extra_secrets {
            redactor.push_extra_secret(secret.as_str());
        }
        if let Some(ak) = config.access_key_id.as_deref() {
            redactor.push_extra_secret(ak);
        }
        if let Some(sk) = config.secret_access_key.as_deref() {
            redactor.push_extra_secret(sk);
        }

        let prefix = config.normalized_prefix().map_err(|err| {
            StorageError::InvalidConfig(sanitize_error(&err.to_string(), &redactor))
        })?;
        let store = build_object_store(config, &redactor)?;

        Ok(Self {
            backend: config.backend,
            store,
            prefix,
            log_retention_days: config.log_retention_days,
            max_artifact_bytes,
            max_binary_artifact_bytes,
            binary_sanitize_semaphore: Arc::new(Semaphore::new(
                max_concurrent_binary_sanitizations,
            )),
            redactor,
        })
    }

    pub const fn backend(&self) -> ObjectStoreBackend {
        self.backend
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    pub const fn log_retention_days(&self) -> u32 {
        self.log_retention_days
    }

    pub const fn max_artifact_bytes(&self) -> usize {
        self.max_artifact_bytes
    }

    /// Runs mandatory redaction, enforces size/content-type/key-layout invariants, computes the
    /// post-redaction SHA-256 digest, and uploads the artifact to the configured object store.
    pub async fn put_artifact(
        &self,
        request: PutArtifactRequest,
    ) -> Result<StoredArtifact, StorageError> {
        let retention_class = request.kind.retention_class();
        let created_at = request.created_at.unwrap_or_else(Utc::now);
        let expires_at = retention_class.expires_at(created_at, self.log_retention_days)?;

        let artifact_id = match request.artifact_id {
            Some(id) => id,
            None => generate_public_id("art_", 16).map_err(|_| StorageError::IdGeneration)?,
        };
        let object_key = build_artifact_key(
            &self.prefix,
            &request.scope,
            request.kind,
            &artifact_id,
            &request.file_name,
        )?;
        let object_path = validate_object_key_within_prefix(&self.prefix, &object_key)?;

        let mut effective_redactor = self.redactor.clone();
        for secret in &request.extra_secrets {
            effective_redactor.push_extra_secret(secret.as_str());
        }

        let (upload_bytes, normalized_content_type, redaction_count, mut categories) = match request
            .payload
        {
            ArtifactPayload::Text {
                bytes,
                content_type,
            } => {
                let normalized_ct = normalize_and_validate_content_type(
                    &content_type,
                    ALLOWED_TEXT_MEDIA_TYPES,
                    "text",
                )?;
                if bytes.len() > self.max_artifact_bytes {
                    return Err(StorageError::PayloadTooLarge {
                        actual_bytes: bytes.len(),
                        max_bytes: self.max_artifact_bytes,
                    });
                }
                let text = String::from_utf8(bytes).map_err(|_| RedactionError::InvalidUtf8)?;
                let media_type = normalized_ct
                    .split(';')
                    .next()
                    .unwrap_or("")
                    .trim()
                    .to_string();
                let redacted = if text.len() >= LARGE_TEXT_REDACTION_OFFLOAD_BYTES {
                    let redactor_for_task = effective_redactor.clone();
                    tokio::task::spawn_blocking(move || match media_type.as_str() {
                        "application/json" => redactor_for_task.redact_json_str(&text),
                        "application/x-ndjson" | "application/ndjson" => {
                            redactor_for_task.redact_ndjson_str(&text)
                        }
                        _ => redactor_for_task.redact_str(&text),
                    })
                    .await
                    .map_err(|_| StorageError::Backend("text redaction task failed".to_string()))?
                } else {
                    match media_type.as_str() {
                        "application/json" => effective_redactor.redact_json_str(&text),
                        "application/x-ndjson" | "application/ndjson" => {
                            effective_redactor.redact_ndjson_str(&text)
                        }
                        _ => effective_redactor.redact_str(&text),
                    }
                };
                if redacted.redacted_bytes.len() > self.max_artifact_bytes {
                    return Err(StorageError::PayloadTooLarge {
                        actual_bytes: redacted.redacted_bytes.len(),
                        max_bytes: self.max_artifact_bytes,
                    });
                }
                (
                    redacted.redacted_bytes,
                    normalized_ct,
                    redacted.redaction_count,
                    redacted.redacted_categories,
                )
            }
            ArtifactPayload::Binary {
                bytes,
                content_type,
            } => {
                if retention_class == ArtifactRetentionClass::VerboseLog {
                    return Err(StorageError::BinaryNotAllowedForLogs);
                }
                let normalized_ct = normalize_and_validate_content_type(
                    &content_type,
                    ALLOWED_BINARY_MEDIA_TYPES,
                    "binary",
                )?;
                if bytes.len() > self.max_binary_artifact_bytes {
                    return Err(StorageError::PayloadTooLarge {
                        actual_bytes: bytes.len(),
                        max_bytes: self.max_binary_artifact_bytes,
                    });
                }
                let permit = Arc::clone(&self.binary_sanitize_semaphore)
                    .acquire_owned()
                    .await
                    .map_err(|_| {
                        StorageError::Backend(
                            "binary image sanitization semaphore closed".to_string(),
                        )
                    })?;
                let max_binary_bytes = self.max_binary_artifact_bytes;
                let ct_for_task = normalized_ct.clone();
                let sanitized_bytes = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    binary::sanitize_binary_image(&bytes, &ct_for_task, max_binary_bytes)
                })
                .await
                .map_err(|_| {
                    StorageError::Backend("binary image sanitization task failed".to_string())
                })??;
                (sanitized_bytes, normalized_ct, 0, Vec::new())
            }
        };

        let (redacted_metadata, meta_redactions, meta_categories) =
            effective_redactor.redact_json_value(&request.metadata);
        let total_redactions = redaction_count + meta_redactions;
        if !meta_categories.is_empty() {
            let mut merged_cats: std::collections::BTreeSet<RedactionCategory> =
                categories.into_iter().collect();
            merged_cats.extend(meta_categories);
            categories = merged_cats.into_iter().collect();
        }

        let mut metadata_obj = match redacted_metadata {
            Value::Object(map) => map,
            other => {
                let mut map = Map::new();
                map.insert("value".to_string(), other);
                map
            }
        };
        metadata_obj.insert(
            "retention_class".to_string(),
            serde_json::to_value(retention_class).expect("serialize retention class"),
        );
        metadata_obj.insert(
            "redaction_count".to_string(),
            Value::from(total_redactions as u64),
        );
        metadata_obj.insert(
            "redacted_categories".to_string(),
            serde_json::to_value(&categories).expect("serialize redaction categories"),
        );

        let sha256 = compute_sha256_digest(&upload_bytes);
        let size_bytes = upload_bytes.len() as u64;
        let payload = PutPayload::from_bytes(Bytes::from(upload_bytes));

        let put_result = if self.backend == ObjectStoreBackend::Local {
            // `object_store::local::LocalFileSystem` rejects non-empty `PutOptions.attributes`.
            self.store.put(&object_path, payload).await
        } else {
            let mut attributes = Attributes::new();
            attributes.insert(
                Attribute::ContentType,
                normalized_content_type.clone().into(),
            );
            let opts = PutOptions::from(attributes);
            self.store.put_opts(&object_path, payload, opts).await
        }
        .map_err(|err| self.map_backend_error(&object_key, err))?;

        Ok(StoredArtifact {
            id: artifact_id,
            scope: request.scope,
            kind: request.kind,
            retention_class,
            object_key,
            content_type: normalized_content_type,
            size_bytes,
            sha256,
            redaction_count: total_redactions,
            redacted_categories: categories,
            e_tag: put_result.e_tag,
            metadata: Value::Object(metadata_obj),
            created_at,
            expires_at,
        })
    }

    /// Downloads an artifact by validated object key, enforcing `max_artifact_bytes` while
    /// streaming and verifying SHA-256 integrity when `expected_sha256` is supplied.
    pub async fn get_artifact(
        &self,
        object_key: &str,
        expected_sha256: Option<&Sha256Digest>,
    ) -> Result<RetrievedArtifact, StorageError> {
        let object_path = validate_object_key_within_prefix(&self.prefix, object_key)?;
        let result = self
            .store
            .get(&object_path)
            .await
            .map_err(|err| self.map_backend_error(object_key, err))?;

        let meta = result.meta.clone();
        if meta.size > self.max_artifact_bytes as u64 {
            return Err(StorageError::PayloadTooLarge {
                actual_bytes: usize::try_from(meta.size).unwrap_or(usize::MAX),
                max_bytes: self.max_artifact_bytes,
            });
        }

        let capacity = usize::try_from(meta.size)
            .unwrap_or(0)
            .min(self.max_artifact_bytes)
            .min(MAX_INITIAL_DOWNLOAD_CAPACITY_BYTES);
        let mut collected = Vec::with_capacity(capacity);
        let mut stream = result.into_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|err| self.map_backend_error(object_key, err))?;
            let new_len = collected.len().saturating_add(chunk.len());
            if new_len > self.max_artifact_bytes {
                return Err(StorageError::PayloadTooLarge {
                    actual_bytes: new_len,
                    max_bytes: self.max_artifact_bytes,
                });
            }
            collected.extend_from_slice(&chunk);
        }

        let actual_sha256 = compute_sha256_digest(&collected);
        if let Some(expected) = expected_sha256
            && &actual_sha256 != expected
        {
            return Err(StorageError::IntegrityMismatch {
                expected: expected.clone(),
                actual: actual_sha256,
            });
        }

        let size_bytes = collected.len() as u64;
        Ok(RetrievedArtifact {
            object_key: object_key.to_string(),
            bytes: Bytes::from(collected),
            sha256: actual_sha256,
            size_bytes,
            last_modified: meta.last_modified,
            e_tag: meta.e_tag,
        })
    }

    /// Probes metadata (`HEAD`) for a validated object key, returning `Ok(None)` if not found.
    pub async fn head_artifact(
        &self,
        object_key: &str,
    ) -> Result<Option<ArtifactObjectMeta>, StorageError> {
        let object_path = validate_object_key_within_prefix(&self.prefix, object_key)?;
        match self.store.head(&object_path).await {
            Ok(meta) => Ok(Some(ArtifactObjectMeta {
                object_key: object_key.to_string(),
                size_bytes: meta.size,
                last_modified: meta.last_modified,
                e_tag: meta.e_tag,
            })),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(err) => Err(self.map_backend_error(object_key, err)),
        }
    }

    /// Returns true if the artifact exists in object storage.
    pub async fn exists(&self, object_key: &str) -> Result<bool, StorageError> {
        Ok(self.head_artifact(object_key).await?.is_some())
    }

    /// Deletes an artifact by validated object key.
    pub async fn delete_artifact(&self, object_key: &str) -> Result<(), StorageError> {
        let object_path = validate_object_key_within_prefix(&self.prefix, object_key)?;
        self.store
            .delete(&object_path)
            .await
            .map_err(|err| self.map_backend_error(object_key, err))
    }

    fn map_backend_error(&self, object_key: &str, err: object_store::Error) -> StorageError {
        match err {
            object_store::Error::NotFound { .. } => StorageError::NotFound {
                key: object_key.to_string(),
            },
            other => StorageError::Backend(sanitize_error(&other.to_string(), &self.redactor)),
        }
    }
}

/// Computes a canonical lowercase 64-hex [`Sha256Digest`] for `bytes`.
pub fn compute_sha256_digest(bytes: &[u8]) -> Sha256Digest {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    Sha256Digest::parse(hex).expect("SHA-256 hex digest is always valid")
}

fn normalize_and_validate_content_type(
    raw: &str,
    allowlist: &[&str],
    payload_kind: &'static str,
) -> Result<String, StorageError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return Err(StorageError::UnsupportedContentType {
            payload_kind,
            content_type: "<invalid>".to_string(),
        });
    }

    let media_type = trimmed
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if !allowlist.contains(&media_type.as_str()) {
        return Err(StorageError::UnsupportedContentType {
            payload_kind,
            content_type: media_type,
        });
    }

    if payload_kind == "text" {
        Ok(format!("{media_type}; charset=utf-8"))
    } else {
        Ok(media_type)
    }
}
