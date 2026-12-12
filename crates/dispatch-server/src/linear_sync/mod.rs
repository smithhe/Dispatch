//! Production bidirectional Linear synchronization service.
//!
//! Coordinates per-team 6-stage workflow state mapping (including automatic `Blocked` state
//! provisioning), outbound Dispatch-to-Linear mutations with short-lived echo suppression,
//! inbound subscription/catch-up event consumption, external-edit `Stop Ticket` cancellation
//! and hold propagation, and Linear outage buffering with conflict-aware catch-up reconciliation.

pub mod engine;
pub mod graphql;
pub mod mapping;
pub mod memory;
pub mod outage;
pub mod reconcile;
pub mod store;

use std::fmt;
use std::time::Duration;

use chrono::{DateTime, Utc};
use dispatch_core::{ExecutionError, OrgId, TeamId, TicketId, TicketStage, WorkflowError};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::db::DbError;
use crate::linear_subscriptions::{
    DEFAULT_CATCHUP_MAX_PAGES_PER_RESOURCE, DEFAULT_CATCHUP_OVERLAP, LinearSyncError,
};

pub use engine::{
    InboundSyncOutcome, LinearSyncEngine, OutboundSyncOutcome, RehydrationSummary,
    TicketAssignmentExpectation,
};
pub use graphql::{
    CreateWorkflowStateInput, LinearGraphqlClient, LinearIssueSnapshot, LinearIssueUpdateResult,
    LinearWorkflowState, ReqwestLinearGraphqlClient, UpdateLinearIssueInput,
};
pub use mapping::{
    BlockerContext, TeamMappingOverrides, TeamMappingSummary, plan_stage_transition_steps,
    provision_team_mappings, resolve_six_stage_mappings, upsert_stage_mapping,
};
pub use memory::{InMemoryLinearGraphqlClient, InMemorySyncStore};
pub use outage::{
    BufferedOutboundMutation, EchoMatchResult, EchoSuppressionCache, EnqueueOutcome,
    OutageMutationQueue, OutageOverflowPolicy,
};
pub use reconcile::{
    FailedOutboundFlush, OutageConflict, OutageConflictReason, ReconciliationReport,
};
pub use store::{PostgresSyncStore, SyncStore, TeamBindingRecord};

/// Default TTL for short-lived outbound echo/correlation markers.
pub const DEFAULT_ECHO_MARKER_TTL: Duration = Duration::from_secs(60);
/// Default maximum number of echo suppression markers retained in memory.
pub const DEFAULT_ECHO_MARKER_CAPACITY: usize = 4_096;
/// Default maximum number of outbound mutations buffered during a Linear outage.
pub const DEFAULT_OUTAGE_QUEUE_CAPACITY: usize = 1_024;
/// Default color used when provisioning a missing dedicated `Blocked` workflow state in Linear.
pub const DEFAULT_BLOCKED_STATE_COLOR: &str = "#E5484D";
/// Default Linear workflow state type used when provisioning a missing `Blocked` state.
pub const DEFAULT_BLOCKED_STATE_TYPE: &str = "started";

/// Runtime configuration for [`LinearSyncEngine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinearSyncConfig {
    /// Duration to retain outbound write correlation markers for echo suppression.
    pub echo_marker_ttl: Duration,
    /// Maximum number of active echo correlation markers kept in memory.
    pub echo_marker_capacity: usize,
    /// Maximum number of outbound ticket mutations buffered while Linear is unavailable.
    pub outage_queue_capacity: usize,
    /// Backpressure policy applied when the outage buffer reaches capacity.
    pub outage_overflow_policy: OutageOverflowPolicy,
    /// Hex color used when provisioning a dedicated `Blocked` workflow state in Linear.
    pub blocked_state_color: String,
    /// Linear workflow state type used when provisioning a dedicated `Blocked` state.
    pub blocked_state_type: String,
    /// Optional Linear actor/app ID that represents Dispatch's managed delegate for actively
    /// executing tickets without an explicit per-ticket override.
    pub dispatch_actor_id: Option<String>,
    /// Maximum number of issues fetched per page during reconnect catch-up.
    pub catchup_limit_per_resource: usize,
    /// Maximum number of pagination pages fetched during reconnect catch-up.
    pub catchup_max_pages_per_resource: usize,
    /// Overlap lookback subtracted from the issue watermark when running reconnect catch-up.
    pub catchup_overlap: Duration,
    /// Whether inbound events missing state/team fields should fetch the full issue over GraphQL.
    pub fetch_missing_inbound_fields: bool,
}

impl Default for LinearSyncConfig {
    fn default() -> Self {
        Self {
            echo_marker_ttl: DEFAULT_ECHO_MARKER_TTL,
            echo_marker_capacity: DEFAULT_ECHO_MARKER_CAPACITY,
            outage_queue_capacity: DEFAULT_OUTAGE_QUEUE_CAPACITY,
            outage_overflow_policy: OutageOverflowPolicy::RejectNew,
            blocked_state_color: DEFAULT_BLOCKED_STATE_COLOR.to_string(),
            blocked_state_type: DEFAULT_BLOCKED_STATE_TYPE.to_string(),
            dispatch_actor_id: None,
            catchup_limit_per_resource: 50,
            catchup_max_pages_per_resource: DEFAULT_CATCHUP_MAX_PAGES_PER_RESOURCE,
            catchup_overlap: DEFAULT_CATCHUP_OVERLAP,
            fetch_missing_inbound_fields: true,
        }
    }
}

impl LinearSyncConfig {
    pub fn validate(&self) -> Result<(), LinearBidirectionalError> {
        if self.echo_marker_ttl.is_zero() {
            return Err(LinearBidirectionalError::InvalidConfig {
                field: "echo_marker_ttl",
                reason: "must be strictly greater than zero".to_string(),
            });
        }
        if self.echo_marker_capacity == 0 {
            return Err(LinearBidirectionalError::InvalidConfig {
                field: "echo_marker_capacity",
                reason: "must be at least 1".to_string(),
            });
        }
        if self.outage_queue_capacity == 0 {
            return Err(LinearBidirectionalError::InvalidConfig {
                field: "outage_queue_capacity",
                reason: "must be at least 1".to_string(),
            });
        }
        if self.blocked_state_color.trim().is_empty() {
            return Err(LinearBidirectionalError::InvalidConfig {
                field: "blocked_state_color",
                reason: "must be non-empty".to_string(),
            });
        }
        if self.blocked_state_type.trim().is_empty() {
            return Err(LinearBidirectionalError::InvalidConfig {
                field: "blocked_state_type",
                reason: "must be non-empty".to_string(),
            });
        }
        if self.catchup_limit_per_resource == 0 {
            return Err(LinearBidirectionalError::InvalidConfig {
                field: "catchup_limit_per_resource",
                reason: "must be at least 1".to_string(),
            });
        }
        if self.catchup_max_pages_per_resource == 0 {
            return Err(LinearBidirectionalError::InvalidConfig {
                field: "catchup_max_pages_per_resource",
                reason: "must be at least 1".to_string(),
            });
        }
        Ok(())
    }
}

/// Sync connectivity and reconciliation health state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncHealth {
    /// Connected and caught up; outbound writes push immediately and new dispatch is admitted.
    Healthy,
    /// Linear is unreachable or disconnected; outbound mutations are buffered and new dispatch is paused.
    Degraded,
    /// Reconnected and reconciling catch-up + buffered mutations; new dispatch remains paused until complete.
    Reconciling,
}

impl SyncHealth {
    /// Returns `true` only when sync is [`SyncHealth::Healthy`] and new work may be dispatched.
    pub const fn can_dispatch_new_work(self) -> bool {
        matches!(self, Self::Healthy)
    }
}

/// Direction of a synchronized ticket stage update.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncDirection {
    Outbound,
    Inbound,
}

/// Cause of an external Linear edit that triggered `Stop Ticket` cancellation and hold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalStopReason {
    StageMovedOutOfInProgress {
        previous: TicketStage,
        observed: TicketStage,
        linear_state_id: String,
    },
    MovedToUnmappedState {
        previous: TicketStage,
        linear_state_id: String,
        linear_state_name: Option<String>,
    },
    RemoteIssueDeleted {
        previous: TicketStage,
    },
    DelegateReassigned {
        expected_delegate: Option<String>,
        observed_delegate: Option<String>,
    },
    AssigneeReassigned {
        expected_assignee: Option<String>,
        observed_assignee: Option<String>,
    },
}

impl fmt::Display for ExternalStopReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StageMovedOutOfInProgress {
                previous,
                observed,
                linear_state_id,
            } => write!(
                f,
                "external Linear edit moved ticket from {:?} to {:?} (state `{linear_state_id}`)",
                previous, observed
            ),
            Self::MovedToUnmappedState {
                previous,
                linear_state_id,
                linear_state_name,
            } => write!(
                f,
                "external Linear edit moved ticket from {:?} to unmapped state `{linear_state_id}` ({:?})",
                previous, linear_state_name
            ),
            Self::RemoteIssueDeleted { previous } => write!(
                f,
                "linked Linear issue was deleted while ticket was {:?}",
                previous
            ),
            Self::DelegateReassigned {
                expected_delegate,
                observed_delegate,
            } => write!(
                f,
                "external Linear edit reassigned delegate from {:?} to {:?}",
                expected_delegate, observed_delegate
            ),
            Self::AssigneeReassigned {
                expected_assignee,
                observed_assignee,
            } => write!(
                f,
                "external Linear edit reassigned assignee from {:?} to {:?}",
                expected_assignee, observed_assignee
            ),
        }
    }
}

/// Structured event emitted whenever an external Linear edit triggers `Stop Ticket` cancellation + hold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalStopTriggered {
    pub org_id: OrgId,
    pub ticket_id: TicketId,
    pub linear_issue_id: String,
    pub reason: ExternalStopReason,
    pub affected_executions: u64,
    pub triggered_at: DateTime<Utc>,
}

/// Notifications emitted by [`LinearSyncEngine`] for execution supervisors and operators.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncNotification {
    HealthChanged {
        previous: SyncHealth,
        current: SyncHealth,
        reason: String,
    },
    ExternalStopTriggered(ExternalStopTriggered),
    TicketStageSynced {
        org_id: OrgId,
        ticket_id: TicketId,
        linear_issue_id: String,
        from: TicketStage,
        to: TicketStage,
        direction: SyncDirection,
    },
    OutageConflictDetected {
        org_id: OrgId,
        ticket_id: TicketId,
        linear_issue_id: String,
        buffered_target: TicketStage,
        external_stage: Option<TicketStage>,
        reason: String,
    },
}

/// Errors produced by production Linear bidirectional synchronization.
#[derive(Debug, Error)]
pub enum LinearBidirectionalError {
    #[error("invalid Linear sync configuration for `{field}`: {reason}")]
    InvalidConfig { field: &'static str, reason: String },
    #[error("Linear transport/GraphQL error: {0}")]
    Transport(#[from] LinearSyncError),
    #[error("persistence error: {0}")]
    Store(#[from] DbError),
    #[error("workflow error: {0}")]
    Workflow(#[from] WorkflowError),
    #[error("execution error: {0}")]
    Execution(#[from] ExecutionError),
    #[error("ticket `{ticket_id}` not found in organization `{org_id}`")]
    TicketNotFound { org_id: OrgId, ticket_id: TicketId },
    #[error("missing Linear status mapping for team `{team_id}` stage `{stage:?}`")]
    MissingStageMapping { team_id: TeamId, stage: TicketStage },
    #[error(
        "Linear team `{linear_team_id}` is missing distinct workflow states for stages: {missing_stages:?}"
    )]
    IncompleteTeamStates {
        linear_team_id: String,
        missing_stages: Vec<TicketStage>,
    },
    #[error("invalid team mapping override for stage `{stage:?}`: {reason}")]
    InvalidMappingOverride { stage: TicketStage, reason: String },
    #[error("Linear outage outbound buffer is full (capacity {capacity})")]
    OutageQueueFull { capacity: usize },
}

impl LinearBidirectionalError {
    /// Returns `true` when the error reflects a transient Linear connectivity/server outage
    /// (including transient HTTP-200 GraphQL rate-limit or server-side errors) rather than a
    /// confirmed permanent auth, schema, validation, or local domain failure.
    pub fn is_transient_transport_error(&self) -> bool {
        match self {
            Self::Transport(err) => match err {
                LinearSyncError::Http(_)
                | LinearSyncError::WebSocket(_)
                | LinearSyncError::HandshakeTimeout(_)
                | LinearSyncError::KeepaliveTimeout(_) => true,
                LinearSyncError::HttpStatus { status, .. } => *status == 429 || *status >= 500,
                LinearSyncError::GraphQl(msg) => is_transient_graphql_error_message(msg),
                _ => false,
            },
            _ => false,
        }
    }
}

/// Classifies an HTTP-200 GraphQL error message (enriched with any structured `extensions.code`,
/// `extensions.type`, or `extensions.statusCode` tags by `extract_graphql_errors`) as transient vs.
/// permanent. Each `;`-delimited segment is classified independently: explicit structured
/// `[code=..., type=..., status=...]` tags take precedence over that segment's free-text body so
/// permanent errors mentioning words like `"unavailable"` or `"timeout"` are not misclassified as
/// transient, while transient or unknown-tagged sibling errors still fail closed (`true`).
pub(crate) fn is_transient_graphql_error_message(msg: &str) -> bool {
    let mut saw_permanent = false;

    for segment in msg.split(';') {
        let trimmed = segment.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some((tags, body)) = parse_structured_tag_header(trimmed) {
            let mut header_transient = false;
            let mut header_permanent = false;
            for (key, val) in tags {
                match classify_single_graphql_tag(&key, val) {
                    Some(true) => header_transient = true,
                    Some(false) => header_permanent = true,
                    None => {}
                }
            }
            if header_transient {
                return true;
            }
            if header_permanent {
                saw_permanent = true;
                continue;
            }
            // All tags in this error's structured header were unrecognized: fall back to the
            // segment body substrings and fail closed (`true`) if still unrecognized.
            match classify_untagged_graphql_text(body) {
                Some(false) => saw_permanent = true,
                Some(true) | None => return true,
            }
        } else {
            // Untagged segment: check narrow transient/permanent substrings without fail-closing
            // immediately so benign semicolons inside a single permanent error's message do not
            // override its classification.
            match classify_untagged_graphql_text(trimmed) {
                Some(true) => return true,
                Some(false) => saw_permanent = true,
                None => {}
            }
        }
    }

    // Fail closed: treat unrecognized GraphQL errors as transient so outbox rows stay durable.
    !saw_permanent
}

fn classify_untagged_graphql_text(text: &str) -> Option<bool> {
    let lower = text.to_ascii_lowercase();

    // Known transient rate-limit, timeout, or server-side message substrings when no structured
    // tag applies.
    const TRANSIENT_MARKERS: &[&str] = &[
        "ratelimited",
        "rate_limited",
        "rate limit",
        "too_many_requests",
        "too many requests",
        "internal_server_error",
        "internal server error",
        "internal_error",
        "service_unavailable",
        "service unavailable",
        "temporarily unavailable",
        "temporarily_unavailable",
        "bad_gateway",
        "bad gateway",
        "gateway_timeout",
        "gateway timeout",
        "request_timeout",
        "request timeout",
        "timed out",
        "overloaded",
        "try again later",
    ];
    if TRANSIENT_MARKERS.iter().any(|m| lower.contains(m)) {
        return Some(true);
    }

    // Confirmed permanent client/domain/schema/auth message substrings when no structured tag applies.
    const PERMANENT_MARKERS: &[&str] = &[
        "authentication",
        "unauthenticated",
        "unauthorized",
        "forbidden",
        "permission",
        "graphql_validation_failed",
        "graphql_parse_failed",
        "bad_user_input",
        "invalid_input",
        "invalid input",
        "input_error",
        "validation",
        "syntax error",
        "parse error",
        "schema",
        "unknown field",
        "cannot query field",
        "entity_not_found",
        "entitynotfound",
        "entity not found",
        "not_found",
        "not found",
        "complexity",
        "usage_limit",
        "usagelimitexceeded",
        "feature_not_enabled",
        "featurenotenabled",
        "issueupdate returned success=false",
        "workflowstatecreate returned success=false",
        "conflict",
        "invalid_argument",
        "invalid state",
        "unsupported",
    ];
    if PERMANENT_MARKERS.iter().any(|m| lower.contains(m)) {
        return Some(false);
    }

    None
}

fn parse_structured_tag_header(trimmed: &str) -> Option<(Vec<(String, &str)>, &str)> {
    let rest = trimmed.strip_prefix('[')?;
    let close_idx = rest.find(']')?;
    let header = &rest[..close_idx];
    let body = &rest[close_idx + 1..];
    let mut parsed_tags = Vec::new();
    for part in header.split(',') {
        let (raw_key, raw_val) = part.trim().split_once('=')?;
        let key = raw_key.trim().to_ascii_lowercase();
        let val = raw_val.trim();
        if val.is_empty() || !matches!(key.as_str(), "code" | "type" | "status") {
            return None;
        }
        parsed_tags.push((key, val));
    }
    if parsed_tags.is_empty() {
        return None;
    }
    Some((parsed_tags, body))
}

fn classify_single_graphql_tag(key: &str, val: &str) -> Option<bool> {
    match key {
        "status" => {
            let code = val.parse::<u16>().ok()?;
            if matches!(code, 408 | 429) || (500..600).contains(&code) {
                Some(true)
            } else if (400..500).contains(&code) {
                Some(false)
            } else {
                None
            }
        }
        "code" | "type" => {
            let normalized: String = val
                .chars()
                .filter(|c| !matches!(c, '_' | '-'))
                .map(|c| c.to_ascii_lowercase())
                .collect();
            match normalized.as_str() {
                "ratelimited"
                | "toomanyrequests"
                | "internalservererror"
                | "internalerror"
                | "serviceunavailable"
                | "temporarilyunavailable"
                | "badgateway"
                | "gatewaytimeout"
                | "requesttimeout"
                | "timeout"
                | "overloaded" => Some(true),
                "baduserinput"
                | "invalidinput"
                | "inputerror"
                | "graphqlvalidationfailed"
                | "graphqlparsefailed"
                | "validationerror"
                | "forbidden"
                | "unauthenticated"
                | "unauthorized"
                | "authenticationerror"
                | "permissiondenied"
                | "entitynotfound"
                | "notfound"
                | "usagelimitexceeded"
                | "usagelimit"
                | "featurenotenabled"
                | "complexitylimitexceeded"
                | "conflict"
                | "invalidargument"
                | "unsupported" => Some(false),
                _ => None,
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::is_transient_graphql_error_message;

    #[test]
    fn structured_tags_take_precedence_over_misleading_message_substrings() {
        assert!(!is_transient_graphql_error_message(
            "[code=FORBIDDEN, status=403] Feature unavailable"
        ));
        assert!(!is_transient_graphql_error_message(
            "[code=BAD_USER_INPUT, status=400] timeout must be positive"
        ));
        assert!(!is_transient_graphql_error_message(
            "[code=BAD_USER_INPUT, status=400] invalid field; must be positive"
        ));
        assert!(!is_transient_graphql_error_message(
            "[type=EntityNotFound] Resource temporarily unavailable"
        ));
        assert!(!is_transient_graphql_error_message(
            "[type=UsageLimitExceeded] Rate limit exceeded for plan"
        ));
        assert!(!is_transient_graphql_error_message(
            "[code=FEATURE_NOT_ENABLED] Service unavailable on this tier"
        ));
        assert!(!is_transient_graphql_error_message(
            "[code=INVALID_INPUT] timeout value out of range"
        ));
        assert!(!is_transient_graphql_error_message(
            "[code=UNAUTHENTICATED, status=401] upstream unavailable"
        ));
        assert!(!is_transient_graphql_error_message(
            "[code=CUSTOM_CLIENT_ERROR, status=422] timeout must be >= 1"
        ));
    }

    #[test]
    fn structured_transient_tags_win_even_with_permanent_words_or_mixed_errors() {
        assert!(is_transient_graphql_error_message(
            "[code=RATELIMITED, status=429] Validation failed due to quota"
        ));
        assert!(is_transient_graphql_error_message(
            "[status=408] Request Timeout"
        ));
        assert!(is_transient_graphql_error_message(
            "[code=CUSTOM_CLIENT, status=408] Invalid state"
        ));
        assert!(is_transient_graphql_error_message(
            "[code=INTERNAL_SERVER_ERROR, status=500] Invalid state"
        ));
        assert!(is_transient_graphql_error_message(
            "[code=CUSTOM_UPSTREAM, status=503] Bad user input"
        ));
        assert!(is_transient_graphql_error_message(
            "[code=FORBIDDEN, status=403] Denied; [code=INTERNAL_SERVER_ERROR, status=500] Upstream down"
        ));
        // Mixed permanent + untagged transient sibling MUST retry.
        assert!(is_transient_graphql_error_message(
            "[code=FORBIDDEN, status=403] Denied; Rate limit exceeded"
        ));
        // Mixed permanent + unknown-tagged transient or unrecognized sibling MUST retry (fail closed).
        assert!(is_transient_graphql_error_message(
            "[code=FORBIDDEN, status=403] Denied; [code=UNKNOWN_UPSTREAM_CODE] Request timed out"
        ));
        assert!(is_transient_graphql_error_message(
            "[code=FORBIDDEN, status=403] Denied; [code=UNKNOWN_FUTURE_CODE] Mystery failure"
        ));
        // Mixed permanent + unknown-tagged sibling with confirmed permanent body stays permanent.
        assert!(!is_transient_graphql_error_message(
            "[code=FORBIDDEN, status=403] Denied; [code=UNKNOWN_CUSTOM_CODE] Entity not found"
        ));
    }

    #[test]
    fn fallback_substrings_and_fail_closed_behavior_when_no_structured_tag_applies() {
        assert!(is_transient_graphql_error_message("Rate limit exceeded"));
        assert!(is_transient_graphql_error_message(
            "Service temporarily unavailable"
        ));
        assert!(is_transient_graphql_error_message(
            "[code=UNKNOWN_CUSTOM_CODE] Request timed out"
        ));
        assert!(!is_transient_graphql_error_message("Entity not found"));
        assert!(!is_transient_graphql_error_message(
            "schema error: unknown field"
        ));
        assert!(!is_transient_graphql_error_message(
            "issueUpdate returned success=false"
        ));
        // Unknown errors with or without unrecognized structured tags fail closed (transient).
        assert!(is_transient_graphql_error_message(
            "Unexpected server-side anomaly"
        ));
        assert!(is_transient_graphql_error_message(
            "[code=UNKNOWN_FUTURE_CODE] Mystery failure"
        ));
    }
}
