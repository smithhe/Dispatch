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
/// permanent. Fails closed (`true`, transient) on unrecognized errors so durable outbox rows are
/// never silently dropped during an unfamiliar server-side incident.
pub(crate) fn is_transient_graphql_error_message(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();

    // Known transient rate-limit, timeout, or server-side errors always retry.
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
        "timeout",
        "timed out",
        "overloaded",
        "unavailable",
        "try again later",
        "status=429",
        "status=500",
        "status=502",
        "status=503",
        "status=504",
    ];
    if TRANSIENT_MARKERS.iter().any(|m| lower.contains(m)) {
        return true;
    }

    // Confirmed permanent client/domain/schema/auth errors do not retry.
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
        "argument",
        "entity_not_found",
        "entitynotfound",
        "entity not found",
        "not_found",
        "not found",
        "complexity",
        "usage_limit",
        "feature_not_enabled",
        "issueupdate returned success=false",
        "conflict",
        "invalid_argument",
        "invalid state",
        "unsupported",
        "status=400",
        "status=401",
        "status=403",
        "status=404",
        "status=409",
        "status=422",
    ];
    if PERMANENT_MARKERS.iter().any(|m| lower.contains(m)) {
        return false;
    }

    // Fail closed: treat unrecognized GraphQL errors as transient so outbox rows stay durable.
    true
}
