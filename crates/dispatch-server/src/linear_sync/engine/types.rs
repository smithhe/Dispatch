//! Linear sync coordinator, shared runtime state, and sync outcomes.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use dispatch_core::{OrgId, TeamId, TicketId, TicketStage, TicketWorkflow};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc};

use crate::linear_sync::outage::{EchoSuppressionCache, OutageMutationQueue};
use crate::linear_sync::{ExternalStopTriggered, LinearSyncConfig, SyncHealth, SyncNotification};

/// Expected Linear delegate/assignee identity tracked for a linked ticket to detect external
/// mid-run reassignments.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TicketAssignmentExpectation {
    pub expected_delegate_id: Option<String>,
    pub expected_assignee_id: Option<String>,
}

/// Result of pushing a Dispatch ticket workflow change toward Linear.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutboundSyncOutcome {
    /// Ticket has no linked `linear_issue_id`; updated locally only.
    LocalOnly { stage: TicketStage },
    /// Successfully pushed to Linear via `issueUpdate` and recorded an echo suppression marker.
    Pushed {
        stage: TicketStage,
        linear_state_id: String,
        updated_at: Option<DateTime<Utc>>,
    },
    /// Sync was already `Degraded` or `Reconciling`; mutation was buffered locally.
    BufferedDuringOutage {
        stage: TicketStage,
        linear_state_id: String,
        coalesced: bool,
    },
    /// Outbound push hit a transient Linear transport failure; sync transitioned to `Degraded`
    /// and the mutation was buffered for reconnect reconciliation.
    BufferedAfterTransientFailure {
        stage: TicketStage,
        linear_state_id: String,
        coalesced: bool,
        error: String,
    },
}

/// Result of processing an inbound
/// [`NormalizedLinearEvent`](crate::linear_subscriptions::NormalizedLinearEvent) from subscriptions
/// or catch-up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboundSyncOutcome {
    IgnoredNonIssue,
    IgnoredMissingIssueState,
    IgnoredStaleEvent {
        linear_issue_id: String,
        event_updated_at: DateTime<Utc>,
    },
    IgnoredUnenrolledTeam {
        linear_team_id: Option<String>,
    },
    IgnoredUnlinkedIssue {
        linear_issue_id: String,
    },
    /// Linear issue moved into a state not mapped to Dispatch's 6 stages (e.g. `Canceled` or
    /// `Duplicate`). Any active execution on the ticket or its subtree is still stopped.
    IgnoredUnmappedState {
        linear_state_id: String,
        external_stop: Option<ExternalStopTriggered>,
    },
    /// Linked Linear issue was deleted/removed remotely. Any active execution on the ticket or its
    /// subtree was stopped with
    /// [`ExternalStopReason::RemoteIssueDeleted`](crate::linear_sync::ExternalStopReason::RemoteIssueDeleted).
    RemoteIssueDeleted {
        ticket_id: TicketId,
        linear_issue_id: String,
        external_stop: Option<ExternalStopTriggered>,
    },
    /// Inbound event matched Dispatch's own recent outbound write and was suppressed as an echo.
    SuppressedEcho {
        ticket_id: TicketId,
        linear_issue_id: String,
        stage: TicketStage,
    },
    /// External Linear edit applied cleanly against the local ticket (and stopped any active run
    /// if the ticket moved out of `InProgress` or its delegate/assignee was reassigned mid-run).
    Applied {
        ticket_id: TicketId,
        linear_issue_id: String,
        previous_stage: TicketStage,
        current_stage: TicketStage,
        metadata_updated: bool,
        external_stop: Option<ExternalStopTriggered>,
        stage_update_rejected: Option<String>,
    },
}

/// Deferred local workflow repair recorded when Linear's `issueUpdate` succeeded on the healthy
/// path but local DB persistence still failed after bounded retryable retries.
#[derive(Debug, Clone)]
pub(crate) struct PendingLocalRepair {
    pub(crate) org_id: OrgId,
    pub(crate) ticket_id: TicketId,
    pub(crate) linear_state_id: String,
    pub(crate) previous_stage: TicketStage,
    pub(crate) target_stage: TicketStage,
    pub(crate) steps: Vec<TicketWorkflow>,
    pub(crate) pushed_updated_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct TrackedAssignment {
    pub(crate) expectation: TicketAssignmentExpectation,
    pub(crate) delegate_from_default_actor: bool,
}

pub(crate) struct EngineRuntimeState {
    pub(crate) health: SyncHealth,
    pub(crate) degraded_epoch: u64,
    pub(crate) outage_queue: OutageMutationQueue,
    pub(crate) echo_cache: EchoSuppressionCache,
    pub(crate) pending_local_repairs: HashMap<String, PendingLocalRepair>,
    pub(crate) last_issue_watermark: Option<DateTime<Utc>>,
    pub(crate) last_applied_updated_at: HashMap<String, DateTime<Utc>>,
    pub(crate) team_by_linear_team: HashMap<String, (OrgId, TeamId)>,
    pub(crate) expected_assignments: HashMap<String, TrackedAssignment>,
}

/// Production bidirectional Linear synchronization coordinator.
pub struct LinearSyncEngine<G, S> {
    pub(crate) config: LinearSyncConfig,
    pub(crate) graphql: Arc<G>,
    pub(crate) store: Arc<S>,
    pub(crate) state: Arc<Mutex<EngineRuntimeState>>,
    pub(crate) reconcile_lock: Arc<tokio::sync::Mutex<()>>,
    pub(crate) issue_locks: Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    pub(crate) outage_reservation_notify: Arc<Notify>,
    pub(crate) notifications_tx: Option<mpsc::Sender<SyncNotification>>,
}

impl<G, S> Clone for LinearSyncEngine<G, S> {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            graphql: Arc::clone(&self.graphql),
            store: Arc::clone(&self.store),
            state: Arc::clone(&self.state),
            reconcile_lock: Arc::clone(&self.reconcile_lock),
            issue_locks: Arc::clone(&self.issue_locks),
            outage_reservation_notify: Arc::clone(&self.outage_reservation_notify),
            notifications_tx: self.notifications_tx.clone(),
        }
    }
}
