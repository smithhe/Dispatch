//! Linear resource kinds, event snapshots, normalized events, and action predicates.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceKind {
    Issue,
    Comment,
    Project,
    AgentSession,
    AgentActivity,
    Unknown,
}

impl ResourceKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Issue => "issue",
            Self::Comment => "comment",
            Self::Project => "project",
            Self::AgentSession => "agent_session",
            Self::AgentActivity => "agent_activity",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventSource {
    Subscription,
    CatchUpQuery,
}

/// Typed snapshot of workflow-relevant fields extracted from a Linear `Issue` event payload.
///
/// Kept off [`RedactedEventSummary`](self::RedactedEventSummary) so diagnostic reports remain free of issue metadata while
/// allowing bidirectional sync to consume [`NormalizedLinearEvent`](self::NormalizedLinearEvent) streams directly.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearIssueEventSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee_id: Option<String>,
    /// True when the payload explicitly included an `assignee` key (distinguishing `null` from omitted).
    #[serde(default)]
    pub has_assignee_field: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegate_id: Option<String>,
    /// True when the payload explicitly included a `delegate` key (distinguishing `null` from omitted).
    #[serde(default)]
    pub has_delegate_field: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// True when the payload explicitly included a `description` key (distinguishing `null` from omitted).
    #[serde(default)]
    pub has_description_field: bool,
    /// True when the event envelope carried a `updatedFrom` change map.
    #[serde(default)]
    pub has_updated_from: bool,
    /// True when `updatedFrom` indicates `delegate` / `delegateId` changed in this update.
    #[serde(default)]
    pub updated_from_delegate: bool,
    /// True when `updatedFrom` indicates `description` changed in this update.
    #[serde(default)]
    pub updated_from_description: bool,
}

/// Typed snapshot of routing-relevant fields extracted from a Linear `Comment` event payload.
///
/// Kept off [`RedactedEventSummary`](self::RedactedEventSummary) so diagnostic reports remain free of comment text while
/// allowing agent mention routing to consume [`NormalizedLinearEvent`](self::NormalizedLinearEvent) streams directly.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearCommentEventSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue_assignee_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue_delegate_id: Option<String>,
}

/// Typed snapshot of routing and acknowledgement fields extracted from a Linear `AgentSession`
/// event payload.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearAgentSessionEventSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_user_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_body: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegate_id: Option<String>,
}

/// Normalized event produced from either a live GraphQL subscription frame or a catch-up query.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedLinearEvent {
    pub dedupe_key: String,
    pub resource: ResourceKind,
    pub action: String,
    pub entity_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
    #[serde(default = "default_true")]
    pub has_server_timestamp: bool,
    /// True only when an explicit `updatedAt` timestamp was parsed (distinct from `createdAt`
    /// fallback used for dedupe/watermarks).
    #[serde(default = "default_true")]
    pub has_updated_at: bool,
    pub observed_at: DateTime<Utc>,
    pub source: EventSource,
    /// Sorted top-level JSON field names captured for schema coverage verification without PII.
    pub field_shape: Vec<String>,
    /// Workflow-relevant fields extracted when `resource == ResourceKind::Issue`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue: Option<LinearIssueEventSnapshot>,
    /// Routing-relevant fields extracted when `resource == ResourceKind::Comment`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<LinearCommentEventSnapshot>,
    /// Routing and prompt fields extracted when `resource == ResourceKind::AgentSession`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session: Option<LinearAgentSessionEventSnapshot>,
}

/// Redacted view of a [`NormalizedLinearEvent`](self::NormalizedLinearEvent) safe for diagnostic reports and ticket comments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedactedEventSummary {
    pub resource: ResourceKind,
    pub action: String,
    pub updated_at: DateTime<Utc>,
    pub observed_at: DateTime<Utc>,
    pub delivery_latency_ms: i64,
    pub source: EventSource,
    pub field_shape: Vec<String>,
}

impl NormalizedLinearEvent {
    pub fn build_dedupe_key(
        resource: ResourceKind,
        entity_id: &str,
        updated_at: DateTime<Utc>,
    ) -> String {
        format!(
            "{}:{}:{}",
            resource.as_str(),
            entity_id,
            updated_at.to_rfc3339()
        )
    }

    pub fn redacted_summary(&self) -> RedactedEventSummary {
        RedactedEventSummary {
            resource: self.resource,
            action: self.action.clone(),
            updated_at: self.updated_at,
            observed_at: self.observed_at,
            delivery_latency_ms: (self.observed_at - self.updated_at).num_milliseconds(),
            source: self.source,
            field_shape: self.field_shape.clone(),
        }
    }
}

/// Returns `true` if a normalized or envelope action represents resource creation
/// (matching both `"create"` and Linear's `"created"` event action).
pub fn is_create_action(action: &str) -> bool {
    action.eq_ignore_ascii_case("create") || action.eq_ignore_ascii_case("created")
}

/// Returns `true` if a normalized or envelope action represents a follow-up user prompt.
pub fn is_prompted_action(action: &str) -> bool {
    action.eq_ignore_ascii_case("prompted")
}

pub(super) const fn default_true() -> bool {
    true
}
