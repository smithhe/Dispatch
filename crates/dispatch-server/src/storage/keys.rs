//! Strict artifact retention classification, key layout, and path-traversal guards.
//!
//! Object keys are strictly partitioned by retention class so Backblaze B2 lifecycle rules can
//! expire verbose tool logs (`<prefix>/logs/...`) without ever touching indefinite evidence
//! (`<prefix>/evidence/...`):
//! - Indefinite evidence (`decisions`, `reviews`, `final_evidence`):
//!   `<prefix>/evidence/<org_id>/<product_id>/<kind>/<artifact_id>/<file_name>`
//! - Verbose tool logs (`verbose_tool_log`):
//!   `<prefix>/logs/<org_id>/<product_id>/<kind>/<artifact_id>/<file_name>`

use chrono::{DateTime, TimeDelta, Utc};
use dispatch_core::config::MAX_OBJECT_STORE_KEY_SEGMENT_LEN;
use dispatch_core::{ExecutionId, OrgId, ProductId, ProjectId, TicketId};
use object_store::path::Path as ObjectPath;
use serde::{Deserialize, Serialize};

use super::StorageError;

const MAX_KEY_SEGMENT_LEN: usize = MAX_OBJECT_STORE_KEY_SEGMENT_LEN;
const MAX_OBJECT_KEY_LEN: usize = 1024;

/// Retention classification governing both the object key prefix and `expires_at` metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactRetentionClass {
    /// Indefinite retention for decisions, reviews, and final evidence (`<prefix>/evidence/...`).
    IndefiniteEvidence,
    /// Bounded retention governed by Backblaze B2 lifecycle rules (`<prefix>/logs/...`).
    VerboseLog,
}

impl ArtifactRetentionClass {
    /// Returns the strict top-level partition segment under the configured prefix.
    pub const fn path_segment(self) -> &'static str {
        match self {
            Self::IndefiniteEvidence => "evidence",
            Self::VerboseLog => "logs",
        }
    }

    /// Computes the metadata expiration timestamp aligned with the retention class.
    pub fn expires_at(
        self,
        created_at: DateTime<Utc>,
        log_retention_days: u32,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        match self {
            Self::IndefiniteEvidence => Ok(None),
            Self::VerboseLog => {
                if log_retention_days == 0 {
                    return Err(StorageError::InvalidConfig(
                        "OBJECT_STORE_LOG_RETENTION_DAYS must be >= 1".to_string(),
                    ));
                }
                let delta =
                    TimeDelta::try_days(i64::from(log_retention_days)).ok_or_else(|| {
                        StorageError::InvalidConfig(
                            "OBJECT_STORE_LOG_RETENTION_DAYS overflows timestamp range".to_string(),
                        )
                    })?;
                let expiry = created_at.checked_add_signed(delta).ok_or_else(|| {
                    StorageError::InvalidConfig("log expiration timestamp overflow".to_string())
                })?;
                Ok(Some(expiry))
            }
        }
    }
}

/// Well-known artifact types with deterministic mapping to [`ArtifactRetentionClass`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactKind {
    /// Decision Inbox approval/resolution evidence (retained indefinitely).
    Decisions,
    /// Pull-request review evidence (retained indefinitely).
    Reviews,
    /// Final completion evidence bundle (retained indefinitely).
    FinalEvidence,
    /// Verbose tool/runtime execution logs (expired after `OBJECT_STORE_LOG_RETENTION_DAYS`).
    VerboseToolLog,
}

impl ArtifactKind {
    /// Canonical string persisted in `artifact_references.kind` and encoded in the object key.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Decisions => "decisions",
            Self::Reviews => "reviews",
            Self::FinalEvidence => "final_evidence",
            Self::VerboseToolLog => "verbose_tool_log",
        }
    }

    /// Retention class enforced for this artifact kind.
    pub const fn retention_class(self) -> ArtifactRetentionClass {
        match self {
            Self::Decisions | Self::Reviews | Self::FinalEvidence => {
                ArtifactRetentionClass::IndefiniteEvidence
            }
            Self::VerboseToolLog => ArtifactRetentionClass::VerboseLog,
        }
    }
}

/// Tenant and work-hierarchy scope bound to an uploaded artifact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactScope {
    pub org_id: OrgId,
    pub product_id: ProductId,
    pub project_id: Option<ProjectId>,
    pub ticket_id: Option<TicketId>,
    pub execution_id: Option<ExecutionId>,
}

impl ArtifactScope {
    /// Creates a product-scoped artifact location.
    pub fn for_product(org_id: OrgId, product_id: ProductId) -> Self {
        Self {
            org_id,
            product_id,
            project_id: None,
            ticket_id: None,
            execution_id: None,
        }
    }

    /// Validates the same parent-child hierarchy constraints enforced by PostgreSQL
    /// `artifact_references`.
    pub fn validate(&self) -> Result<(), StorageError> {
        if self.ticket_id.is_some() && self.project_id.is_none() {
            return Err(StorageError::InvalidScope(
                "ticket_id requires project_id".to_string(),
            ));
        }
        if self.execution_id.is_some() && (self.project_id.is_none() || self.ticket_id.is_none()) {
            return Err(StorageError::InvalidScope(
                "execution_id requires both project_id and ticket_id".to_string(),
            ));
        }
        Ok(())
    }
}

/// Validates a single key path segment against traversal, control characters, and backend-unsafe
/// characters (including `#`, which `object_store::local::LocalFileSystem` reserves for staging).
pub fn validate_key_segment(label: &'static str, segment: &str) -> Result<(), StorageError> {
    if segment.is_empty()
        || segment.len() > MAX_KEY_SEGMENT_LEN
        || segment == "."
        || segment == ".."
        || segment.starts_with('.')
        || segment.ends_with('.')
        || segment.contains("..")
        || !segment
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(StorageError::InvalidObjectKey(format!(
            "invalid {label} key segment"
        )));
    }
    Ok(())
}

/// Constructs a canonical, traversal-safe object key partitioned strictly under
/// `<prefix>/evidence/<org_id>/<product_id>/...` or `<prefix>/logs/<org_id>/<product_id>/...`.
pub fn build_artifact_key(
    normalized_prefix: &str,
    scope: &ArtifactScope,
    kind: ArtifactKind,
    artifact_id: &str,
    file_name: &str,
) -> Result<String, StorageError> {
    scope.validate()?;
    validate_key_segment("org_id", scope.org_id.as_str())?;
    validate_key_segment("product_id", scope.product_id.as_str())?;
    validate_key_segment("artifact_id", artifact_id)?;
    validate_key_segment("file_name", file_name)?;

    let key = format!(
        "{}/{}/{}/{}/{}/{}/{}",
        normalized_prefix,
        kind.retention_class().path_segment(),
        scope.org_id.as_str(),
        scope.product_id.as_str(),
        kind.as_str(),
        artifact_id,
        file_name,
    );

    let _ = validate_object_key_within_prefix(normalized_prefix, &key)?;
    Ok(key)
}

/// Validates an object key before any read, head, or delete call and converts it into an
/// `object_store::path::Path`. Rejects traversal segments, control chars, backslashes, and any
/// key outside `<normalized_prefix>/evidence/` or `<normalized_prefix>/logs/`.
pub fn validate_object_key_within_prefix(
    normalized_prefix: &str,
    object_key: &str,
) -> Result<ObjectPath, StorageError> {
    if object_key.is_empty()
        || object_key.len() > MAX_OBJECT_KEY_LEN
        || object_key.starts_with('/')
        || object_key.ends_with('/')
        || object_key.contains('\\')
        || object_key.contains("..")
        || object_key.chars().any(char::is_control)
    {
        return Err(StorageError::InvalidObjectKey(
            "object key failed path safety validation".to_string(),
        ));
    }

    let evidence_prefix = format!("{normalized_prefix}/evidence/");
    let logs_prefix = format!("{normalized_prefix}/logs/");
    if !object_key.starts_with(&evidence_prefix) && !object_key.starts_with(&logs_prefix) {
        return Err(StorageError::InvalidObjectKey(
            "object key is outside configured evidence/logs prefix".to_string(),
        ));
    }

    for segment in object_key.split('/') {
        validate_key_segment("path", segment)?;
    }

    ObjectPath::parse(object_key).map_err(|_| {
        StorageError::InvalidObjectKey("object_store rejected object key path".to_string())
    })
}
