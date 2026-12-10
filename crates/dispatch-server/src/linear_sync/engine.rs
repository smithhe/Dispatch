//! Production bidirectional Linear sync engine: outbound mutations with echo suppression,
//! inbound event application, and external-edit `Stop Ticket` cancellation + hold propagation.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use dispatch_core::{OrgId, StopControl, StopScope, TeamId, TicketId, TicketStage};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::linear_subscriptions::{LinearIssueEventSnapshot, NormalizedLinearEvent, ResourceKind};

use super::graphql::{LinearGraphqlClient, UpdateLinearIssueInput};
use super::mapping::{
    BlockerContext, TeamMappingOverrides, TeamMappingSummary, plan_stage_transition_steps,
    provision_team_mappings,
};
use super::outage::{
    BufferedOutboundMutation, EchoMatchResult, EchoSuppressionCache, OutageMutationQueue,
};
use super::store::SyncStore;
use super::{
    ExternalStopReason, ExternalStopTriggered, LinearBidirectionalError, LinearSyncConfig,
    SyncDirection, SyncHealth, SyncNotification,
};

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

/// Result of processing an inbound [`NormalizedLinearEvent`] from subscriptions or catch-up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboundSyncOutcome {
    IgnoredNonIssue,
    IgnoredMissingIssueState,
    IgnoredUnenrolledTeam {
        linear_team_id: Option<String>,
    },
    IgnoredUnlinkedIssue {
        linear_issue_id: String,
    },
    IgnoredUnmappedState {
        linear_state_id: String,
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

pub(crate) struct EngineRuntimeState {
    pub(crate) health: SyncHealth,
    pub(crate) outage_queue: OutageMutationQueue,
    pub(crate) echo_cache: EchoSuppressionCache,
    pub(crate) last_issue_watermark: Option<DateTime<Utc>>,
    pub(crate) team_by_linear_team: HashMap<String, (OrgId, TeamId)>,
    pub(crate) expected_assignments: HashMap<String, TicketAssignmentExpectation>,
}

/// Production bidirectional Linear synchronization coordinator.
#[derive(Clone)]
pub struct LinearSyncEngine<G, S> {
    pub(crate) config: LinearSyncConfig,
    pub(crate) graphql: Arc<G>,
    pub(crate) store: Arc<S>,
    pub(crate) state: Arc<Mutex<EngineRuntimeState>>,
    pub(crate) notifications_tx: Option<mpsc::Sender<SyncNotification>>,
}

impl<G, S> LinearSyncEngine<G, S>
where
    G: LinearGraphqlClient,
    S: SyncStore,
{
    pub fn new(
        config: LinearSyncConfig,
        graphql: Arc<G>,
        store: Arc<S>,
    ) -> Result<Self, LinearBidirectionalError> {
        config.validate()?;
        let runtime = EngineRuntimeState {
            health: SyncHealth::Healthy,
            outage_queue: OutageMutationQueue::new(
                config.outage_queue_capacity,
                config.outage_overflow_policy,
            ),
            echo_cache: EchoSuppressionCache::new(
                config.echo_marker_capacity,
                config.echo_marker_ttl,
            ),
            last_issue_watermark: None,
            team_by_linear_team: HashMap::new(),
            expected_assignments: HashMap::new(),
        };
        Ok(Self {
            config,
            graphql,
            store,
            state: Arc::new(Mutex::new(runtime)),
            notifications_tx: None,
        })
    }

    /// Attaches a bounded notification channel for execution supervisors and observers.
    pub fn with_notifications(mut self, tx: mpsc::Sender<SyncNotification>) -> Self {
        self.notifications_tx = Some(tx);
        self
    }

    pub fn config(&self) -> &LinearSyncConfig {
        &self.config
    }

    pub fn graphql(&self) -> &Arc<G> {
        &self.graphql
    }

    pub fn store(&self) -> &Arc<S> {
        &self.store
    }

    /// Returns current sync connectivity and reconciliation health.
    pub fn health(&self) -> SyncHealth {
        self.state.lock().expect("lock sync state").health
    }

    /// Returns `true` only when sync is [`SyncHealth::Healthy`]; pauses new dispatch admission
    /// while [`SyncHealth::Degraded`] or [`SyncHealth::Reconciling`].
    pub fn can_dispatch_new_work(&self) -> bool {
        self.health().can_dispatch_new_work()
    }

    /// Returns the number of outbound ticket mutations currently buffered in the outage queue.
    pub fn buffered_outbound_count(&self) -> usize {
        self.state
            .lock()
            .expect("lock sync state")
            .outage_queue
            .len()
    }

    /// Returns the latest observed server `updatedAt` watermark for Linear issues.
    pub fn last_issue_watermark(&self) -> Option<DateTime<Utc>> {
        self.state
            .lock()
            .expect("lock sync state")
            .last_issue_watermark
    }

    /// Enrolls a Linear team by provisioning (or detecting) its dedicated `Blocked` state,
    /// mapping all 6 canonical stages, persisting mappings via [`SyncStore`], and binding
    /// `linear_team_id -> (org_id, team_id)` for inbound event routing.
    pub async fn enroll_team(
        &self,
        org_id: OrgId,
        team_id: TeamId,
        linear_team_id: impl Into<String>,
        overrides: Option<&TeamMappingOverrides>,
    ) -> Result<TeamMappingSummary, LinearBidirectionalError> {
        let linear_team_id = linear_team_id.into();
        let summary = provision_team_mappings(
            &org_id,
            &team_id,
            &linear_team_id,
            self.graphql.as_ref(),
            self.store.as_ref(),
            &self.config,
            overrides,
        )
        .await?;
        self.register_team_binding(org_id, team_id, linear_team_id);
        Ok(summary)
    }

    /// Registers an already-persisted Linear team ID binding for inbound event routing.
    pub fn register_team_binding(
        &self,
        org_id: OrgId,
        team_id: TeamId,
        linear_team_id: impl Into<String>,
    ) {
        self.state
            .lock()
            .expect("lock sync state")
            .team_by_linear_team
            .insert(linear_team_id.into(), (org_id, team_id));
    }

    /// Records the Linear delegate/assignee identity expected for an active ticket so external
    /// mid-run reassignment triggers `Stop Ticket` cancellation + hold.
    pub fn register_ticket_assignment(
        &self,
        linear_issue_id: impl Into<String>,
        expectation: TicketAssignmentExpectation,
    ) {
        self.state
            .lock()
            .expect("lock sync state")
            .expected_assignments
            .insert(linear_issue_id.into(), expectation);
    }

    /// Transitions sync health to [`SyncHealth::Degraded`] on transport disconnect/outage.
    ///
    /// Already-authorized in-flight runs are intentionally NOT stopped; new dispatch admission is
    /// paused (`can_dispatch_new_work() == false`) and outbound mutations are buffered locally.
    pub fn mark_degraded(&self, reason: impl Into<String>) {
        self.transition_health(SyncHealth::Degraded, reason.into());
    }

    /// Pushes a canonical active/completion stage transition from Dispatch to Linear.
    pub async fn push_stage_transition(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        ticket_id: &TicketId,
        target_stage: TicketStage,
    ) -> Result<OutboundSyncOutcome, LinearBidirectionalError> {
        let ticket = self
            .store
            .get_ticket(org_id, ticket_id)
            .await?
            .ok_or_else(|| LinearBidirectionalError::TicketNotFound {
                org_id: org_id.clone(),
                ticket_id: ticket_id.clone(),
            })?;
        let previous_stage = ticket.workflow.stage();
        let steps = plan_stage_transition_steps(&ticket.workflow, target_stage, None)?;
        for step in &steps {
            self.store
                .update_ticket_workflow(org_id, ticket_id, step)
                .await?;
        }
        self.sync_outbound_stage(
            org_id,
            team_id,
            ticket_id,
            ticket.linear_issue_id.as_deref(),
            previous_stage,
            target_stage,
        )
        .await
    }

    /// Blocks a ticket locally (recording `prior_stage` in `BlockerState`) and pushes the team's
    /// mapped `Blocked` workflow state to Linear (or buffers during an outage).
    pub async fn push_block_ticket(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        ticket_id: &TicketId,
        blocker: BlockerContext,
    ) -> Result<OutboundSyncOutcome, LinearBidirectionalError> {
        let ticket = self
            .store
            .get_ticket(org_id, ticket_id)
            .await?
            .ok_or_else(|| LinearBidirectionalError::TicketNotFound {
                org_id: org_id.clone(),
                ticket_id: ticket_id.clone(),
            })?;
        let previous_stage = ticket.workflow.stage();
        let mut next_workflow = ticket.workflow.clone();
        next_workflow.block(blocker.reason, blocker.owner, blocker.next_action)?;
        self.store
            .update_ticket_workflow(org_id, ticket_id, &next_workflow)
            .await?;

        self.sync_outbound_stage(
            org_id,
            team_id,
            ticket_id,
            ticket.linear_issue_id.as_deref(),
            previous_stage,
            TicketStage::Blocked,
        )
        .await
    }

    /// Unblocks a ticket locally (restoring its recorded `prior_stage`) and pushes that restored
    /// stage's mapped workflow state back to Linear (or buffers during an outage).
    pub async fn push_unblock_ticket(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        ticket_id: &TicketId,
    ) -> Result<OutboundSyncOutcome, LinearBidirectionalError> {
        let ticket = self
            .store
            .get_ticket(org_id, ticket_id)
            .await?
            .ok_or_else(|| LinearBidirectionalError::TicketNotFound {
                org_id: org_id.clone(),
                ticket_id: ticket_id.clone(),
            })?;
        let previous_stage = ticket.workflow.stage();
        let mut next_workflow = ticket.workflow.clone();
        let restored_stage = next_workflow.unblock()?;
        self.store
            .update_ticket_workflow(org_id, ticket_id, &next_workflow)
            .await?;

        self.sync_outbound_stage(
            org_id,
            team_id,
            ticket_id,
            ticket.linear_issue_id.as_deref(),
            previous_stage,
            restored_stage,
        )
        .await
    }

    async fn sync_outbound_stage(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        ticket_id: &TicketId,
        linear_issue_id: Option<&str>,
        previous_stage: TicketStage,
        target_stage: TicketStage,
    ) -> Result<OutboundSyncOutcome, LinearBidirectionalError> {
        let Some(linear_issue_id) = linear_issue_id else {
            return Ok(OutboundSyncOutcome::LocalOnly {
                stage: target_stage,
            });
        };
        let mapping = self
            .store
            .find_mapping_by_stage(org_id, team_id, target_stage)
            .await?
            .ok_or_else(|| LinearBidirectionalError::MissingStageMapping {
                team_id: team_id.clone(),
                stage: target_stage,
            })?;

        let echo_seq = {
            let mut state = self.state.lock().expect("lock sync state");
            if state.health != SyncHealth::Healthy {
                let coalesced = state.outage_queue.enqueue(BufferedOutboundMutation {
                    org_id: org_id.clone(),
                    team_id: team_id.clone(),
                    ticket_id: ticket_id.clone(),
                    linear_issue_id: linear_issue_id.to_string(),
                    target_stage,
                    target_linear_state_id: mapping.linear_state_id.clone(),
                    expected_prior_stage: Some(previous_stage),
                    enqueued_at: Utc::now(),
                    coalesced_count: 0,
                })?;
                return Ok(OutboundSyncOutcome::BufferedDuringOutage {
                    stage: target_stage,
                    linear_state_id: mapping.linear_state_id,
                    coalesced,
                });
            }
            state
                .echo_cache
                .record_pending(linear_issue_id, &mapping.linear_state_id)
        };

        match self
            .graphql
            .update_issue(UpdateLinearIssueInput::state_transition(
                linear_issue_id,
                &mapping.linear_state_id,
            ))
            .await
        {
            Ok(result) => {
                {
                    let mut state = self.state.lock().expect("lock sync state");
                    state
                        .echo_cache
                        .confirm(linear_issue_id, echo_seq, result.updated_at);
                    if let Some(ts) = result.updated_at {
                        advance_watermark(&mut state.last_issue_watermark, ts);
                    }
                }
                self.notify(SyncNotification::TicketStageSynced {
                    org_id: org_id.clone(),
                    ticket_id: ticket_id.clone(),
                    linear_issue_id: linear_issue_id.to_string(),
                    from: previous_stage,
                    to: target_stage,
                    direction: SyncDirection::Outbound,
                });
                Ok(OutboundSyncOutcome::Pushed {
                    stage: target_stage,
                    linear_state_id: mapping.linear_state_id,
                    updated_at: result.updated_at,
                })
            }
            Err(err) if err.is_transient_transport_error() => {
                let reason = err.to_string();
                let (previous_health, coalesced) = {
                    let mut state = self.state.lock().expect("lock sync state");
                    state.echo_cache.cancel(linear_issue_id, echo_seq);
                    let prev = state.health;
                    state.health = SyncHealth::Degraded;
                    let coalesced = state.outage_queue.enqueue(BufferedOutboundMutation {
                        org_id: org_id.clone(),
                        team_id: team_id.clone(),
                        ticket_id: ticket_id.clone(),
                        linear_issue_id: linear_issue_id.to_string(),
                        target_stage,
                        target_linear_state_id: mapping.linear_state_id.clone(),
                        expected_prior_stage: Some(previous_stage),
                        enqueued_at: Utc::now(),
                        coalesced_count: 0,
                    })?;
                    (prev, coalesced)
                };
                if previous_health != SyncHealth::Degraded {
                    self.notify(SyncNotification::HealthChanged {
                        previous: previous_health,
                        current: SyncHealth::Degraded,
                        reason: reason.clone(),
                    });
                }
                Ok(OutboundSyncOutcome::BufferedAfterTransientFailure {
                    stage: target_stage,
                    linear_state_id: mapping.linear_state_id,
                    coalesced,
                    error: reason,
                })
            }
            Err(err) => {
                self.state
                    .lock()
                    .expect("lock sync state")
                    .echo_cache
                    .cancel(linear_issue_id, echo_seq);
                Err(err)
            }
        }
    }

    /// Consumes a single [`NormalizedLinearEvent`] from either live `linear_subscriptions`
    /// delivery or HTTP catch-up, suppressing Dispatch's own echoes and applying external edits
    /// (including `Stop Ticket` cancellation + hold when an active run is interrupted).
    pub async fn handle_inbound_event(
        &self,
        event: &NormalizedLinearEvent,
    ) -> Result<InboundSyncOutcome, LinearBidirectionalError> {
        if event.resource != ResourceKind::Issue {
            return Ok(InboundSyncOutcome::IgnoredNonIssue);
        }

        if event.has_server_timestamp {
            let mut state = self.state.lock().expect("lock sync state");
            advance_watermark(&mut state.last_issue_watermark, event.updated_at);
        }

        let mut snapshot = event.issue.clone();
        let needs_hydration = snapshot
            .as_ref()
            .is_none_or(|s| s.state_id.is_none() || s.team_id.is_none());
        if needs_hydration
            && self.config.fetch_missing_inbound_fields
            && let Some(fetched) = self.graphql.get_issue(&event.entity_id).await?
        {
            snapshot = Some(fetched.to_event_snapshot());
        }

        let Some(snapshot) = snapshot else {
            return Ok(InboundSyncOutcome::IgnoredMissingIssueState);
        };
        let Some(ref linear_state_id) = snapshot.state_id else {
            return Ok(InboundSyncOutcome::IgnoredMissingIssueState);
        };

        let team_binding = snapshot.team_id.as_ref().and_then(|linear_team_id| {
            self.state
                .lock()
                .expect("lock sync state")
                .team_by_linear_team
                .get(linear_team_id)
                .cloned()
        });
        let Some((org_id, team_id)) = team_binding else {
            return Ok(InboundSyncOutcome::IgnoredUnenrolledTeam {
                linear_team_id: snapshot.team_id,
            });
        };

        let Some(ticket) = self
            .store
            .get_ticket_by_linear_issue_id(&org_id, &event.entity_id)
            .await?
        else {
            return Ok(InboundSyncOutcome::IgnoredUnlinkedIssue {
                linear_issue_id: event.entity_id.clone(),
            });
        };

        let Some(mapping) = self
            .store
            .find_mapping_by_linear_state(&org_id, &team_id, linear_state_id)
            .await?
        else {
            return Ok(InboundSyncOutcome::IgnoredUnmappedState {
                linear_state_id: linear_state_id.clone(),
            });
        };

        let observed_stage = mapping.stage;
        let current_stage = ticket.workflow.stage();

        // Check delegate/assignee reassignment before deciding echo suppression so a human
        // reassigning an issue without changing state is never misclassified as an echo.
        let reassignment_reason = self.detect_assignment_change(&event.entity_id, &snapshot);

        let is_echo = if reassignment_reason.is_none() {
            let mut state = self.state.lock().expect("lock sync state");
            let matched = state.echo_cache.check_echo(
                &event.entity_id,
                linear_state_id,
                event.updated_at,
                event.has_server_timestamp,
            );
            if matched == EchoMatchResult::External && observed_stage != current_stage {
                state.echo_cache.invalidate(&event.entity_id);
            }
            matched == EchoMatchResult::Echo
        } else {
            false
        };

        if is_echo {
            let _ = self
                .apply_metadata_updates(&org_id, &ticket.id, &ticket, &snapshot)
                .await?;
            return Ok(InboundSyncOutcome::SuppressedEcho {
                ticket_id: ticket.id,
                linear_issue_id: event.entity_id.clone(),
                stage: observed_stage,
            });
        }

        // External edit: evaluate `Stop Ticket` cancellation + hold if an execution is active.
        let has_active_execution = self.store.has_active_execution(&org_id, &ticket.id).await?;
        let stop_reason = if has_active_execution {
            if current_stage == TicketStage::InProgress && observed_stage != TicketStage::InProgress
            {
                Some(ExternalStopReason::StageMovedOutOfInProgress {
                    previous: current_stage,
                    observed: observed_stage,
                    linear_state_id: linear_state_id.clone(),
                })
            } else {
                reassignment_reason.clone()
            }
        } else {
            None
        };

        let mut external_stop = None;
        if let Some(reason) = stop_reason {
            let control = StopControl::new(StopScope::Ticket, reason.to_string())?;
            let affected = self
                .store
                .set_ticket_stop(&org_id, &ticket.id, &control)
                .await?;
            let triggered = ExternalStopTriggered {
                org_id: org_id.clone(),
                ticket_id: ticket.id.clone(),
                linear_issue_id: event.entity_id.clone(),
                reason,
                affected_executions: affected,
                triggered_at: Utc::now(),
            };
            self.notify(SyncNotification::ExternalStopTriggered(triggered.clone()));
            external_stop = Some(triggered);
        }

        if reassignment_reason.is_some() {
            self.update_assignment_expectation_from_snapshot(&event.entity_id, &snapshot);
        }

        let metadata_updated = self
            .apply_metadata_updates(&org_id, &ticket.id, &ticket, &snapshot)
            .await?;

        let mut final_stage = current_stage;
        let mut stage_update_rejected = None;
        if observed_stage != current_stage {
            match plan_stage_transition_steps(&ticket.workflow, observed_stage, None) {
                Ok(steps) => {
                    for step in &steps {
                        self.store
                            .update_ticket_workflow(&org_id, &ticket.id, step)
                            .await?;
                    }
                    final_stage = observed_stage;
                    self.notify(SyncNotification::TicketStageSynced {
                        org_id: org_id.clone(),
                        ticket_id: ticket.id.clone(),
                        linear_issue_id: event.entity_id.clone(),
                        from: current_stage,
                        to: observed_stage,
                        direction: SyncDirection::Inbound,
                    });
                }
                Err(err) => {
                    tracing::warn!(
                        ticket_id = %ticket.id,
                        linear_issue_id = %event.entity_id,
                        from = ?current_stage,
                        to = ?observed_stage,
                        error = %err,
                        "external Linear stage move rejected by local TicketWorkflow invariant"
                    );
                    stage_update_rejected = Some(err.to_string());
                }
            }
        }

        Ok(InboundSyncOutcome::Applied {
            ticket_id: ticket.id,
            linear_issue_id: event.entity_id.clone(),
            previous_stage: current_stage,
            current_stage: final_stage,
            metadata_updated,
            external_stop,
            stage_update_rejected,
        })
    }

    /// Runs a continuous bridge consuming [`NormalizedLinearEvent`]s emitted by
    /// `LinearSubscriptionClient::run_with_reconnect` until the channel closes.
    pub async fn run_event_stream(
        &self,
        mut event_rx: mpsc::Receiver<NormalizedLinearEvent>,
    ) -> Result<u64, LinearBidirectionalError> {
        let mut processed = 0_u64;
        while let Some(event) = event_rx.recv().await {
            let _ = self.handle_inbound_event(&event).await?;
            processed = processed.saturating_add(1);
        }
        Ok(processed)
    }

    pub(crate) fn detect_assignment_change(
        &self,
        linear_issue_id: &str,
        snapshot: &LinearIssueEventSnapshot,
    ) -> Option<ExternalStopReason> {
        let tracked = self
            .state
            .lock()
            .expect("lock sync state")
            .expected_assignments
            .get(linear_issue_id)
            .cloned();

        let expected_delegate = tracked
            .as_ref()
            .and_then(|t| t.expected_delegate_id.clone())
            .or_else(|| self.config.dispatch_actor_id.clone());

        if snapshot.has_delegate_field
            && expected_delegate.is_some()
            && snapshot.delegate_id != expected_delegate
        {
            return Some(ExternalStopReason::DelegateReassigned {
                expected_delegate,
                observed_delegate: snapshot.delegate_id.clone(),
            });
        }

        if let Some(ref exp) = tracked
            && snapshot.has_assignee_field
            && exp.expected_assignee_id.is_some()
            && snapshot.assignee_id != exp.expected_assignee_id
        {
            return Some(ExternalStopReason::AssigneeReassigned {
                expected_assignee: exp.expected_assignee_id.clone(),
                observed_assignee: snapshot.assignee_id.clone(),
            });
        }

        None
    }

    fn update_assignment_expectation_from_snapshot(
        &self,
        linear_issue_id: &str,
        snapshot: &LinearIssueEventSnapshot,
    ) {
        let mut state = self.state.lock().expect("lock sync state");
        let entry = state
            .expected_assignments
            .entry(linear_issue_id.to_string())
            .or_default();
        if snapshot.has_delegate_field {
            entry.expected_delegate_id = snapshot.delegate_id.clone();
        }
        if snapshot.has_assignee_field {
            entry.expected_assignee_id = snapshot.assignee_id.clone();
        }
    }

    async fn apply_metadata_updates(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        ticket: &crate::db::TicketRecord,
        snapshot: &LinearIssueEventSnapshot,
    ) -> Result<bool, LinearBidirectionalError> {
        let title_update = snapshot
            .title
            .as_deref()
            .filter(|t| !t.trim().is_empty() && *t != ticket.title.as_str());
        let desc_update = snapshot
            .description
            .as_deref()
            .filter(|d| *d != ticket.description.as_str());
        if title_update.is_none() && desc_update.is_none() {
            return Ok(false);
        }
        self.store
            .update_ticket_metadata(org_id, ticket_id, title_update, desc_update)
            .await?;
        Ok(true)
    }

    pub(crate) fn transition_health(&self, next: SyncHealth, reason: String) {
        let previous = {
            let mut state = self.state.lock().expect("lock sync state");
            let prev = state.health;
            state.health = next;
            prev
        };
        if previous != next {
            self.notify(SyncNotification::HealthChanged {
                previous,
                current: next,
                reason,
            });
        }
    }

    pub(crate) fn notify(&self, event: SyncNotification) {
        if let Some(ref tx) = self.notifications_tx
            && let Err(err) = tx.try_send(event)
        {
            tracing::warn!(error = %err, "dropping Linear sync notification (channel full or closed)");
        }
    }
}

pub(crate) fn advance_watermark(slot: &mut Option<DateTime<Utc>>, ts: DateTime<Utc>) {
    *slot = Some(match *slot {
        Some(existing) if existing > ts => existing,
        _ => ts,
    });
}
