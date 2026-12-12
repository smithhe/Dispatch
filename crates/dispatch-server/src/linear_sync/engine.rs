//! Production bidirectional Linear sync engine: per-issue serialized outbound mutations with
//! echo suppression, monotonic inbound event application, durable startup rehydration, and
//! external-edit `Stop Ticket` cancellation + hold propagation.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use dispatch_core::{
    GitCommitSha, OrgId, PullRequestRef, ReviewGate, ReviewPolicy, StopControl, StopScope, TeamId,
    TicketId, TicketStage, TicketWorkflow,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, OwnedMutexGuard, mpsc};

use crate::db::DbError;
use crate::linear_subscriptions::{LinearIssueEventSnapshot, NormalizedLinearEvent, ResourceKind};

use super::graphql::{LinearGraphqlClient, UpdateLinearIssueInput};
use super::mapping::{
    BlockerContext, TeamMappingOverrides, TeamMappingSummary, plan_stage_transition_steps,
    prepare_team_mappings,
};
use super::outage::{
    BufferedOutboundMutation, EchoMatchResult, EchoSuppressionCache, OutageMutationQueue,
};
use super::store::{SyncStore, TeamBindingRecord};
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

/// Summary returned by [`LinearSyncEngine::rehydrate_from_store`] on startup.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RehydrationSummary {
    pub team_bindings_loaded: usize,
    pub outage_mutations_loaded: usize,
    pub watermark_loaded: Option<DateTime<Utc>>,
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
    /// Linked Linear issue was deleted/removed remotely. Any active execution on the ticket or
    /// its subtree was stopped with [`ExternalStopReason::RemoteIssueDeleted`].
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

struct OutageSlotReservationGuard {
    state: Arc<Mutex<EngineRuntimeState>>,
    notify: Arc<Notify>,
    org_id: OrgId,
    ticket_id: TicketId,
    disarmed: bool,
}

impl OutageSlotReservationGuard {
    fn new(
        state: Arc<Mutex<EngineRuntimeState>>,
        notify: Arc<Notify>,
        org_id: OrgId,
        ticket_id: TicketId,
    ) -> Self {
        Self {
            state,
            notify,
            org_id,
            ticket_id,
            disarmed: false,
        }
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for OutageSlotReservationGuard {
    fn drop(&mut self) {
        if !self.disarmed {
            if let Ok(mut state) = self.state.lock() {
                state
                    .outage_queue
                    .cancel_reservation(&self.org_id, &self.ticket_id);
            }
            self.notify.notify_waiters();
        }
    }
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
            degraded_epoch: 0,
            outage_queue: OutageMutationQueue::new(
                config.outage_queue_capacity,
                config.outage_overflow_policy,
            ),
            echo_cache: EchoSuppressionCache::new(
                config.echo_marker_capacity,
                config.echo_marker_ttl,
            ),
            pending_local_repairs: HashMap::new(),
            last_issue_watermark: None,
            last_applied_updated_at: HashMap::new(),
            team_by_linear_team: HashMap::new(),
            expected_assignments: HashMap::new(),
        };
        Ok(Self {
            config,
            graphql,
            store,
            state: Arc::new(Mutex::new(runtime)),
            reconcile_lock: Arc::new(tokio::sync::Mutex::new(())),
            issue_locks: Arc::new(Mutex::new(HashMap::new())),
            outage_reservation_notify: Arc::new(Notify::new()),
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

    /// Rehydrates persisted team bindings, issue watermark, and buffered outage outbox entries
    /// from [`SyncStore`] on startup. If any buffered outage mutations remain, health starts in
    /// [`SyncHealth::Degraded`] until [`Self::reconcile_after_reconnect`] flushes them.
    pub async fn rehydrate_from_store(
        &self,
    ) -> Result<RehydrationSummary, LinearBidirectionalError> {
        let bindings = self.store.list_team_bindings().await?;
        let watermark = self.store.load_issue_watermark().await?;
        let outbox = self.store.list_outage_mutations().await?;

        let (loaded_outbox, transitioned_degraded) = {
            let mut state = self.state.lock().expect("lock sync state");
            for binding in &bindings {
                state
                    .team_by_linear_team
                    .retain(|_, (existing_org, existing_team)| {
                        existing_org != &binding.org_id || existing_team != &binding.team_id
                    });
                state.team_by_linear_team.insert(
                    binding.linear_team_id.clone(),
                    (binding.org_id.clone(), binding.team_id.clone()),
                );
            }
            if let Some(ts) = watermark {
                advance_watermark(&mut state.last_issue_watermark, ts);
            }
            let loaded = state.outage_queue.rehydrate(outbox);
            let transitioned =
                if !state.outage_queue.is_empty() && state.health == SyncHealth::Healthy {
                    state.health = SyncHealth::Degraded;
                    state.degraded_epoch = state.degraded_epoch.wrapping_add(1);
                    true
                } else {
                    false
                };
            (loaded, transitioned)
        };

        if transitioned_degraded {
            self.notify(SyncNotification::HealthChanged {
                previous: SyncHealth::Healthy,
                current: SyncHealth::Degraded,
                reason: format!(
                    "rehydrated {loaded_outbox} pending outage mutation(s); reconciliation required"
                ),
            });
        }

        Ok(RehydrationSummary {
            team_bindings_loaded: bindings.len(),
            outage_mutations_loaded: loaded_outbox,
            watermark_loaded: watermark,
        })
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

    /// Enrolls a Linear team by validating binding uniqueness and mapping overrides, provisioning
    /// (or detecting) its dedicated `Blocked` state, mapping all 6 canonical stages, atomically
    /// persisting mappings and team binding via [`SyncStore::save_team_enrollment`], and binding
    /// `linear_team_id -> (org_id, team_id)` for inbound event routing.
    pub async fn enroll_team(
        &self,
        org_id: OrgId,
        team_id: TeamId,
        linear_team_id: impl Into<String>,
        overrides: Option<&TeamMappingOverrides>,
    ) -> Result<TeamMappingSummary, LinearBidirectionalError> {
        let linear_team_id = linear_team_id.into();

        // Fail fast BEFORE making any remote Linear state-creation call if another team already
        // owns `linear_team_id`.
        let existing_bindings = self.store.list_team_bindings().await?;
        if existing_bindings.iter().any(|existing| {
            existing.linear_team_id == linear_team_id
                && (existing.org_id != org_id || existing.team_id != team_id)
        }) {
            return Err(DbError::Conflict(format!(
                "linear_team_id `{linear_team_id}` already bound to another team"
            ))
            .into());
        }

        let summary = prepare_team_mappings(
            &org_id,
            &team_id,
            &linear_team_id,
            self.graphql.as_ref(),
            &self.config,
            overrides,
        )
        .await?;
        let binding = TeamBindingRecord {
            org_id: org_id.clone(),
            team_id: team_id.clone(),
            linear_team_id: linear_team_id.clone(),
        };
        self.store
            .save_team_enrollment(&binding, &summary.mappings)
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
        let mut state = self.state.lock().expect("lock sync state");
        state
            .team_by_linear_team
            .retain(|_, (existing_org, existing_team)| {
                existing_org != &org_id || existing_team != &team_id
            });
        state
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
            .insert(
                linear_issue_id.into(),
                TrackedAssignment {
                    expectation,
                    delegate_from_default_actor: false,
                },
            );
    }

    /// Transitions sync health to [`SyncHealth::Degraded`] on transport disconnect/outage.
    ///
    /// Already-authorized in-flight runs are intentionally NOT stopped; new dispatch admission is
    /// paused (`can_dispatch_new_work() == false`) and outbound mutations are buffered locally.
    pub fn mark_degraded(&self, reason: impl Into<String>) {
        self.transition_health(SyncHealth::Degraded, reason.into());
    }

    /// Pushes a canonical active-stage transition (`Backlog <-> Ready <-> InProgress <-> InReview`)
    /// from Dispatch to Linear. Transitions to `Done` must use [`Self::push_complete_code_ticket`]
    /// or [`Self::push_complete_non_code_ticket`].
    pub async fn push_stage_transition(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        ticket_id: &TicketId,
        target_stage: TicketStage,
    ) -> Result<OutboundSyncOutcome, LinearBidirectionalError> {
        self.execute_outbound_transition(org_id, team_id, ticket_id, |workflow| {
            let steps = plan_stage_transition_steps(workflow, target_stage, None)?;
            Ok((steps, target_stage))
        })
        .await
    }

    /// Blocks a ticket (recording `prior_stage` in `BlockerState`) and pushes the team's mapped
    /// `Blocked` workflow state to Linear (or buffers during an outage).
    pub async fn push_block_ticket(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        ticket_id: &TicketId,
        blocker: BlockerContext,
    ) -> Result<OutboundSyncOutcome, LinearBidirectionalError> {
        self.execute_outbound_transition(org_id, team_id, ticket_id, move |workflow| {
            let mut next = workflow.clone();
            next.block(blocker.reason, blocker.owner, blocker.next_action)?;
            Ok((vec![next], TicketStage::Blocked))
        })
        .await
    }

    /// Unblocks a ticket (restoring its recorded `prior_stage`) and pushes that restored stage's
    /// mapped workflow state back to Linear (or buffers during an outage).
    pub async fn push_unblock_ticket(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        ticket_id: &TicketId,
    ) -> Result<OutboundSyncOutcome, LinearBidirectionalError> {
        self.execute_outbound_transition(org_id, team_id, ticket_id, |workflow| {
            let mut next = workflow.clone();
            let restored = next.unblock()?;
            Ok((vec![next], restored))
        })
        .await
    }

    /// Completes a [`dispatch_core::TicketKind::Code`] ticket through
    /// [`TicketWorkflow::complete_code_with_gate`] and pushes `Done` to Linear.
    #[allow(clippy::too_many_arguments)]
    pub async fn push_complete_code_ticket(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        ticket_id: &TicketId,
        expected_pr: &PullRequestRef,
        expected_head_sha: &GitCommitSha,
        required_policy: ReviewPolicy,
        gate: &ReviewGate,
        pr_merged: bool,
        verified: bool,
    ) -> Result<OutboundSyncOutcome, LinearBidirectionalError> {
        self.execute_outbound_transition(org_id, team_id, ticket_id, |workflow| {
            let mut next = workflow.clone();
            next.complete_code_with_gate(
                expected_pr,
                expected_head_sha,
                required_policy,
                gate,
                pr_merged,
                verified,
            )?;
            Ok((vec![next], TicketStage::Done))
        })
        .await
    }

    /// Completes a [`dispatch_core::TicketKind::NonCode`] ticket through
    /// [`TicketWorkflow::complete_non_code`] and pushes `Done` to Linear.
    pub async fn push_complete_non_code_ticket(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        ticket_id: &TicketId,
        verified: bool,
    ) -> Result<OutboundSyncOutcome, LinearBidirectionalError> {
        self.execute_outbound_transition(org_id, team_id, ticket_id, |workflow| {
            let mut next = workflow.clone();
            next.complete_non_code(verified)?;
            Ok((vec![next], TicketStage::Done))
        })
        .await
    }

    /// Validates mapping, workflow transitions, and queue capacity / Linear RPC before committing
    /// local workflow state so failures (`MissingStageMapping`, `OutageQueueFull`, or permanent
    /// GraphQL errors) never leave local and remote state diverged.
    async fn execute_outbound_transition<F>(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        ticket_id: &TicketId,
        plan_fn: F,
    ) -> Result<OutboundSyncOutcome, LinearBidirectionalError>
    where
        F: FnOnce(
            &TicketWorkflow,
        ) -> Result<(Vec<TicketWorkflow>, TicketStage), LinearBidirectionalError>,
    {
        let initial_ticket = self
            .store
            .get_ticket(org_id, ticket_id)
            .await?
            .ok_or_else(|| LinearBidirectionalError::TicketNotFound {
                org_id: org_id.clone(),
                ticket_id: ticket_id.clone(),
            })?;

        // Serialize per Linear issue with concurrent inbound/reconcile work before re-reading state.
        let issue_guard = match initial_ticket.linear_issue_id.as_deref() {
            Some(issue_id) => Some(self.lock_issue(issue_id).await),
            None => None,
        };

        let ticket = self
            .store
            .get_ticket(org_id, ticket_id)
            .await?
            .ok_or_else(|| LinearBidirectionalError::TicketNotFound {
                org_id: org_id.clone(),
                ticket_id: ticket_id.clone(),
            })?;

        let previous_stage = ticket.workflow.stage();
        let (steps, target_stage) = plan_fn(&ticket.workflow)?;

        let Some(linear_issue_id) = ticket.linear_issue_id.as_deref() else {
            self.store
                .apply_ticket_workflow_steps(org_id, ticket_id, &steps)
                .await?;
            return Ok(OutboundSyncOutcome::LocalOnly {
                stage: target_stage,
            });
        };

        // Validate team stage mapping BEFORE mutating local state.
        let mapping = self
            .store
            .find_mapping_by_stage(org_id, team_id, target_stage)
            .await?
            .ok_or_else(|| LinearBidirectionalError::MissingStageMapping {
                team_id: team_id.clone(),
                stage: target_stage,
            })?;

        // Check health: if degraded/reconciling, reserve outage-queue capacity BEFORE committing locally.
        let maybe_echo_seq = {
            let mut state = self.state.lock().expect("lock sync state");
            if state.health != SyncHealth::Healthy {
                state.outage_queue.reserve_slot(org_id, ticket_id)?;
                None
            } else {
                Some(
                    state
                        .echo_cache
                        .record_pending(linear_issue_id, &mapping.linear_state_id),
                )
            }
        };

        let Some(echo_seq) = maybe_echo_seq else {
            let reservation_guard = OutageSlotReservationGuard::new(
                Arc::clone(&self.state),
                Arc::clone(&self.outage_reservation_notify),
                org_id.clone(),
                ticket_id.clone(),
            );
            let had_active_execution = if previous_stage == TicketStage::InProgress {
                self.store.has_active_execution(org_id, ticket_id).await?
            } else {
                false
            };
            let outcome = self
                .commit_outage_workflow_and_mutation(
                    org_id,
                    ticket_id,
                    &steps,
                    BufferedOutboundMutation {
                        org_id: org_id.clone(),
                        team_id: team_id.clone(),
                        ticket_id: ticket_id.clone(),
                        linear_issue_id: linear_issue_id.to_string(),
                        target_stage,
                        target_linear_state_id: mapping.linear_state_id.clone(),
                        expected_prior_stage: Some(previous_stage),
                        had_active_execution,
                        enqueued_at: Utc::now(),
                        coalesced_count: 0,
                    },
                    reservation_guard,
                )
                .await?;
            if target_stage == TicketStage::InProgress {
                self.rearm_default_actor_on_enter_in_progress(linear_issue_id);
            }
            drop(issue_guard);
            for evicted in outcome.evicted {
                self.delete_evicted_outbox_if_still_absent(&evicted).await;
            }
            return Ok(OutboundSyncOutcome::BufferedDuringOutage {
                stage: target_stage,
                linear_state_id: mapping.linear_state_id,
                coalesced: outcome.coalesced,
            });
        };

        // Healthy path: push to Linear first so non-transient GraphQL failures never diverge local DB.
        match self
            .graphql
            .update_issue(UpdateLinearIssueInput::state_transition(
                linear_issue_id,
                &mapping.linear_state_id,
            ))
            .await
        {
            Ok(result) => {
                match self
                    .apply_ticket_workflow_steps_with_retry(org_id, ticket_id, &steps)
                    .await
                {
                    Ok(true) => {
                        {
                            let mut state = self.state.lock().expect("lock sync state");
                            state.pending_local_repairs.remove(linear_issue_id);
                            state
                                .echo_cache
                                .confirm(linear_issue_id, echo_seq, result.updated_at);
                            if let Some(ts) = result.updated_at {
                                advance_watermark(&mut state.last_issue_watermark, ts);
                                record_applied_timestamp(
                                    &mut state.last_applied_updated_at,
                                    linear_issue_id,
                                    ts,
                                    self.config.echo_marker_capacity,
                                );
                            }
                        }
                        if target_stage == TicketStage::InProgress {
                            self.rearm_default_actor_on_enter_in_progress(linear_issue_id);
                        }
                        if let Some(ts) = result.updated_at {
                            let _ = self.store.save_issue_watermark(ts).await;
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
                    Ok(false) => {
                        {
                            let mut state = self.state.lock().expect("lock sync state");
                            state.echo_cache.cancel(linear_issue_id, echo_seq);
                            state.pending_local_repairs.remove(linear_issue_id);
                        }
                        Err(LinearBidirectionalError::TicketNotFound {
                            org_id: org_id.clone(),
                            ticket_id: ticket_id.clone(),
                        })
                    }
                    Err(db_err) if is_retryable_db_error(&db_err) => {
                        // Linear already applied `target_stage`, but local DB failed after
                        // bounded retries. Keep the echo confirmed (preventing false `Stop Ticket`),
                        // record `result.updated_at` in `last_applied_updated_at` so delayed
                        // pre-push frames stay `IgnoredStaleEvent` even after echo TTL expiry,
                        // and register a pending local repair so the arriving echo or next
                        // reconciliation heals local DB cleanly.
                        {
                            let mut state = self.state.lock().expect("lock sync state");
                            state
                                .echo_cache
                                .confirm(linear_issue_id, echo_seq, result.updated_at);
                            // Prune older in-TTL echo markers targeting earlier stages so an
                            // untimestamped external revert cannot be falsely suppressed as Echo
                            // while this repair is armed.
                            state
                                .echo_cache
                                .retain_only_state(linear_issue_id, &mapping.linear_state_id);
                            if let Some(ts) = result.updated_at {
                                record_applied_timestamp(
                                    &mut state.last_applied_updated_at,
                                    linear_issue_id,
                                    ts,
                                    self.config.echo_marker_capacity,
                                );
                            }
                            state.pending_local_repairs.insert(
                                linear_issue_id.to_string(),
                                PendingLocalRepair {
                                    org_id: org_id.clone(),
                                    ticket_id: ticket_id.clone(),
                                    linear_state_id: mapping.linear_state_id.clone(),
                                    previous_stage,
                                    target_stage,
                                    steps,
                                    pushed_updated_at: result.updated_at,
                                },
                            );
                        }
                        if target_stage == TicketStage::InProgress {
                            self.rearm_default_actor_on_enter_in_progress(linear_issue_id);
                        }
                        Err(db_err.into())
                    }
                    Err(db_err) => {
                        // Non-retryable DB failure: cancel the pending echo marker so inbound
                        // events are not suppressed for the full echo TTL while local state is
                        // out of sync with Linear.
                        {
                            let mut state = self.state.lock().expect("lock sync state");
                            state.echo_cache.cancel(linear_issue_id, echo_seq);
                            state.pending_local_repairs.remove(linear_issue_id);
                        }
                        Err(db_err.into())
                    }
                }
            }
            Err(err) if err.is_transient_transport_error() => {
                let reason = err.to_string();
                let (previous_health, reserve_result) = {
                    let mut state = self.state.lock().expect("lock sync state");
                    state.echo_cache.cancel(linear_issue_id, echo_seq);
                    let prev = state.health;
                    state.health = SyncHealth::Degraded;
                    state.degraded_epoch = state.degraded_epoch.wrapping_add(1);
                    let reserved = state.outage_queue.reserve_slot(org_id, ticket_id);
                    (prev, reserved)
                };
                // Always emit HealthChanged after releasing the lock even if reserve_slot failed!
                if previous_health != SyncHealth::Degraded {
                    self.notify(SyncNotification::HealthChanged {
                        previous: previous_health,
                        current: SyncHealth::Degraded,
                        reason: reason.clone(),
                    });
                }
                reserve_result?;
                let reservation_guard = OutageSlotReservationGuard::new(
                    Arc::clone(&self.state),
                    Arc::clone(&self.outage_reservation_notify),
                    org_id.clone(),
                    ticket_id.clone(),
                );
                let had_active_execution = if previous_stage == TicketStage::InProgress {
                    self.store.has_active_execution(org_id, ticket_id).await?
                } else {
                    false
                };

                let outcome = self
                    .commit_outage_workflow_and_mutation(
                        org_id,
                        ticket_id,
                        &steps,
                        BufferedOutboundMutation {
                            org_id: org_id.clone(),
                            team_id: team_id.clone(),
                            ticket_id: ticket_id.clone(),
                            linear_issue_id: linear_issue_id.to_string(),
                            target_stage,
                            target_linear_state_id: mapping.linear_state_id.clone(),
                            expected_prior_stage: Some(previous_stage),
                            had_active_execution,
                            enqueued_at: Utc::now(),
                            coalesced_count: 0,
                        },
                        reservation_guard,
                    )
                    .await?;
                if target_stage == TicketStage::InProgress {
                    self.rearm_default_actor_on_enter_in_progress(linear_issue_id);
                }
                drop(issue_guard);
                for evicted in outcome.evicted {
                    self.delete_evicted_outbox_if_still_absent(&evicted).await;
                }
                Ok(OutboundSyncOutcome::BufferedAfterTransientFailure {
                    stage: target_stage,
                    linear_state_id: mapping.linear_state_id,
                    coalesced: outcome.coalesced,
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

    pub(crate) async fn apply_ticket_workflow_steps_with_retry(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
    ) -> Result<bool, DbError> {
        const RETRY_DELAYS_MS: [u64; 2] = [10, 30];
        let mut attempt = 0_usize;
        loop {
            match self
                .store
                .apply_ticket_workflow_steps(org_id, ticket_id, steps)
                .await
            {
                Ok(applied) => return Ok(applied),
                Err(err) if is_retryable_db_error(&err) && attempt < RETRY_DELAYS_MS.len() => {
                    tokio::time::sleep(Duration::from_millis(RETRY_DELAYS_MS[attempt])).await;
                    attempt += 1;
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn commit_outage_workflow_and_mutation(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
        mutation: BufferedOutboundMutation,
        mut reservation_guard: OutageSlotReservationGuard,
    ) -> Result<super::outage::EnqueueOutcome, LinearBidirectionalError> {
        let applied = self
            .store
            .apply_ticket_workflow_steps_with_outbox(org_id, ticket_id, steps, &mutation)
            .await?;
        if !applied {
            return Err(LinearBidirectionalError::TicketNotFound {
                org_id: org_id.clone(),
                ticket_id: ticket_id.clone(),
            });
        }

        let outcome = {
            let mut state = self.state.lock().expect("lock sync state");
            state
                .pending_local_repairs
                .remove(&mutation.linear_issue_id);
            reservation_guard.disarm();
            state.outage_queue.enqueue(mutation)
        };
        self.outage_reservation_notify.notify_waiters();
        outcome
    }

    async fn delete_evicted_outbox_if_still_absent(&self, evicted: &BufferedOutboundMutation) {
        // Synchronize on the evicted issue's lock (after dropping the caller's own issue lock to
        // preserve strict single-lock ordering) and verify the key is still absent from memory and
        // neither reserved nor pinned by reconciliation before deleting its durable outbox row.
        let _evicted_guard = self.lock_issue(&evicted.linear_issue_id).await;
        let still_absent = {
            let state = self.state.lock().expect("lock sync state");
            state
                .outage_queue
                .get(&evicted.org_id, &evicted.ticket_id)
                .is_none()
                && !state
                    .outage_queue
                    .is_protected(&evicted.org_id, &evicted.ticket_id)
        };
        if still_absent
            && let Err(err) = self
                .store
                .delete_outage_mutation(&evicted.org_id, &evicted.ticket_id)
                .await
        {
            tracing::warn!(
                org_id = %evicted.org_id,
                ticket_id = %evicted.ticket_id,
                linear_issue_id = %evicted.linear_issue_id,
                error = %err,
                "failed to delete evicted durable outbox row after DropOldest eviction"
            );
        }
    }

    /// Consumes a single [`NormalizedLinearEvent`] from either live `linear_subscriptions`
    /// delivery or HTTP catch-up, serializing per Linear issue, enforcing per-issue timestamp
    /// monotonicity, suppressing Dispatch's own echoes, and applying external edits (including
    /// `Stop Ticket` cancellation + hold when an active run or descendant run is interrupted).
    pub async fn handle_inbound_event(
        &self,
        event: &NormalizedLinearEvent,
    ) -> Result<InboundSyncOutcome, LinearBidirectionalError> {
        if event.resource != ResourceKind::Issue {
            return Ok(InboundSyncOutcome::IgnoredNonIssue);
        }
        let _issue_guard = self.lock_issue(&event.entity_id).await;
        self.handle_inbound_event_locked(event, false, true).await
    }

    pub(crate) async fn handle_inbound_event_locked(
        &self,
        event: &NormalizedLinearEvent,
        defer_assignment_expectation_update: bool,
        commit_watermark: bool,
    ) -> Result<InboundSyncOutcome, LinearBidirectionalError> {
        if event.resource != ResourceKind::Issue {
            return Ok(InboundSyncOutcome::IgnoredNonIssue);
        }

        let mut effective_updated_at = event.updated_at;
        let mut has_authoritative_ts = has_authoritative_update_timestamp(event);

        if self.is_timestamp_stale(&event.entity_id, effective_updated_at, has_authoritative_ts) {
            return Ok(InboundSyncOutcome::IgnoredStaleEvent {
                linear_issue_id: event.entity_id.clone(),
                event_updated_at: effective_updated_at,
            });
        }

        let mut snapshot = event.issue.clone();
        if is_delete_action(&event.action) {
            return self
                .handle_remote_issue_deleted_locked(
                    event,
                    snapshot.as_ref(),
                    effective_updated_at,
                    has_authoritative_ts,
                    commit_watermark,
                )
                .await;
        }

        let has_prior_applied_or_confirmed_ts = !has_authoritative_ts && {
            let state = self.state.lock().expect("lock sync state");
            state.last_applied_updated_at.contains_key(&event.entity_id)
                || state
                    .pending_local_repairs
                    .get(&event.entity_id)
                    .and_then(|r| r.pushed_updated_at)
                    .is_some()
                || state.echo_cache.has_confirmed_marker(&event.entity_id)
        };
        let needs_hydration = snapshot
            .as_ref()
            .is_none_or(|s| s.state_id.is_none() || s.team_id.is_none())
            || has_prior_applied_or_confirmed_ts;
        if needs_hydration && self.config.fetch_missing_inbound_fields {
            match self.graphql.get_issue(&event.entity_id).await? {
                Some(fetched) => {
                    snapshot = Some(fetched.to_event_snapshot());
                    effective_updated_at = if has_authoritative_ts {
                        fetched.updated_at.max(effective_updated_at)
                    } else {
                        fetched.updated_at
                    };
                    has_authoritative_ts = true;
                    if self.is_timestamp_stale(
                        &event.entity_id,
                        effective_updated_at,
                        has_authoritative_ts,
                    ) {
                        return Ok(InboundSyncOutcome::IgnoredStaleEvent {
                            linear_issue_id: event.entity_id.clone(),
                            event_updated_at: effective_updated_at,
                        });
                    }
                }
                None => {
                    return self
                        .handle_remote_issue_deleted_locked(
                            event,
                            snapshot.as_ref(),
                            effective_updated_at,
                            has_authoritative_ts,
                            commit_watermark,
                        )
                        .await;
                }
            }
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
            if commit_watermark {
                self.commit_issue_watermark_ts(effective_updated_at, has_authoritative_ts)
                    .await;
            }
            return Ok(InboundSyncOutcome::IgnoredUnlinkedIssue {
                linear_issue_id: event.entity_id.clone(),
            });
        };

        let current_stage = ticket.workflow.stage();
        let has_active_execution = self.store.has_active_execution(&org_id, &ticket.id).await?;
        let buffered_outage = self
            .state
            .lock()
            .expect("lock sync state")
            .outage_queue
            .find_by_linear_issue_id(&event.entity_id)
            .cloned();
        // Branch on `buffered_outage` so the predicate matches `reconcile.rs` identically: when an
        // outage mutation is buffered, only enforce `config.dispatch_actor_id` if the pre-outage
        // Linear baseline was already `InProgress` (so buffered `Ready -> InProgress` transitions
        // on unassigned `Ready` issues with `delegate_id: None` never falsely anchor
        // `expected_assignments` or trigger false `DelegateReassigned` stops).
        let enforce_default_actor = match buffered_outage.as_ref() {
            Some(m) => {
                m.expected_prior_stage == Some(TicketStage::InProgress)
                    && (has_active_execution || m.had_active_execution)
            }
            None => current_stage == TicketStage::InProgress && has_active_execution,
        };
        let reassignment_reason =
            self.detect_assignment_change(&event.entity_id, &snapshot, enforce_default_actor);
        let defer_assignment_update =
            defer_assignment_expectation_update || buffered_outage.is_some();

        let echo_match = self
            .state
            .lock()
            .expect("lock sync state")
            .echo_cache
            .check_echo(
                &event.entity_id,
                linear_state_id,
                effective_updated_at,
                has_authoritative_ts,
            );
        if echo_match == EchoMatchResult::Stale {
            return Ok(InboundSyncOutcome::IgnoredStaleEvent {
                linear_issue_id: event.entity_id.clone(),
                event_updated_at: effective_updated_at,
            });
        }
        if defer_assignment_update && enforce_default_actor && reassignment_reason.is_some() {
            self.anchor_default_actor_expectation(&event.entity_id);
        }

        // Unmapped Linear state (e.g. `Canceled` / `Duplicate`): stop any active execution on the
        // ticket or its descendant subtree regardless of stage before returning
        // `IgnoredUnmappedState`.
        let Some(mapping) = self
            .store
            .find_mapping_by_linear_state(&org_id, &team_id, linear_state_id)
            .await?
        else {
            let mut external_stop = None;
            if has_active_execution {
                let reason = ExternalStopReason::MovedToUnmappedState {
                    previous: current_stage,
                    linear_state_id: linear_state_id.clone(),
                    linear_state_name: snapshot.state_name.clone(),
                };
                external_stop = Some(
                    self.trigger_ticket_stop(&org_id, &ticket.id, &event.entity_id, reason)
                        .await?,
                );
            }
            if !defer_assignment_update {
                if reassignment_reason.is_some() {
                    self.update_assignment_expectation_from_snapshot(&event.entity_id, &snapshot);
                }
                self.rearm_default_actor_from_snapshot(&event.entity_id, &snapshot);
            }
            {
                let mut state = self.state.lock().expect("lock sync state");
                state.echo_cache.invalidate(&event.entity_id);
                state.pending_local_repairs.remove(&event.entity_id);
                if has_authoritative_ts {
                    record_applied_timestamp(
                        &mut state.last_applied_updated_at,
                        &event.entity_id,
                        effective_updated_at,
                        self.config.echo_marker_capacity,
                    );
                }
            }
            if commit_watermark {
                self.commit_issue_watermark_ts(effective_updated_at, has_authoritative_ts)
                    .await;
            }
            return Ok(InboundSyncOutcome::IgnoredUnmappedState {
                linear_state_id: linear_state_id.clone(),
                external_stop,
            });
        };

        let observed_stage = mapping.stage;
        let mut current_stage = current_stage;

        // Check for a matching `PendingLocalRepair` BEFORE gating on `EchoMatchResult::Echo` so an
        // expired/evicted echo marker or metadata edit bumping `updated_at` never misclassifies
        // Dispatch's own already-pushed transition as an external edit (preventing false
        // `Stop Ticket`, `UseCompleteForDone` rejections, or lost `BlockerContext`).
        let pending_repair = self
            .state
            .lock()
            .expect("lock sync state")
            .pending_local_repairs
            .get(&event.entity_id)
            .filter(|r| {
                r.linear_state_id == *linear_state_id
                    && (!has_authoritative_ts
                        || r.pushed_updated_at
                            .is_none_or(|ts| effective_updated_at >= ts))
            })
            .cloned();
        let mut matched_local_repair = false;
        if let Some(repair) = pending_repair {
            if current_stage != repair.target_stage {
                match self
                    .apply_ticket_workflow_steps_with_retry(
                        &repair.org_id,
                        &repair.ticket_id,
                        &repair.steps,
                    )
                    .await
                {
                    Ok(true) => {
                        matched_local_repair = true;
                        current_stage = repair.target_stage;
                        self.state
                            .lock()
                            .expect("lock sync state")
                            .pending_local_repairs
                            .remove(&event.entity_id);
                        if repair.target_stage == TicketStage::InProgress {
                            self.rearm_default_actor_on_enter_in_progress(&event.entity_id);
                        }
                        self.notify(SyncNotification::TicketStageSynced {
                            org_id: repair.org_id.clone(),
                            ticket_id: repair.ticket_id.clone(),
                            linear_issue_id: event.entity_id.clone(),
                            from: repair.previous_stage,
                            to: repair.target_stage,
                            direction: SyncDirection::Outbound,
                        });
                    }
                    Ok(false) => {
                        // Local ticket no longer exists; drop repair without emitting notification.
                        matched_local_repair = true;
                        self.state
                            .lock()
                            .expect("lock sync state")
                            .pending_local_repairs
                            .remove(&event.entity_id);
                    }
                    Err(db_err) if is_retryable_db_error(&db_err) => {
                        return Err(db_err.into());
                    }
                    Err(db_err) => {
                        // Remote still holds Dispatch's own pushed state: drop the unrecoverable
                        // repair but preserve the confirmed echo marker (consistent with
                        // `reconcile_pending_local_repairs`) so Dispatch's own push does not
                        // trigger a false `Stop Ticket`.
                        tracing::warn!(
                            ticket_id = %repair.ticket_id,
                            linear_issue_id = %event.entity_id,
                            error = %db_err,
                            "dropping unrecoverable pending local repair after non-retryable DB error"
                        );
                        self.state
                            .lock()
                            .expect("lock sync state")
                            .pending_local_repairs
                            .remove(&event.entity_id);
                    }
                }
            } else {
                matched_local_repair = true;
                self.state
                    .lock()
                    .expect("lock sync state")
                    .pending_local_repairs
                    .remove(&event.entity_id);
            }
        }

        let has_conflicting_pending_repair = !matched_local_repair
            && self
                .state
                .lock()
                .expect("lock sync state")
                .pending_local_repairs
                .get(&event.entity_id)
                .is_some_and(|r| r.linear_state_id != *linear_state_id);

        if reassignment_reason.is_none()
            && (matched_local_repair
                || (echo_match == EchoMatchResult::Echo && !has_conflicting_pending_repair))
        {
            let _ = self
                .apply_metadata_updates(&org_id, &ticket.id, &ticket, &snapshot)
                .await?;
            if !defer_assignment_update {
                self.rearm_default_actor_from_snapshot(&event.entity_id, &snapshot);
            }
            if has_authoritative_ts {
                let mut state = self.state.lock().expect("lock sync state");
                record_applied_timestamp(
                    &mut state.last_applied_updated_at,
                    &event.entity_id,
                    effective_updated_at,
                    self.config.echo_marker_capacity,
                );
            }
            if commit_watermark {
                self.commit_issue_watermark_ts(effective_updated_at, has_authoritative_ts)
                    .await;
            }
            return Ok(InboundSyncOutcome::SuppressedEcho {
                ticket_id: ticket.id,
                linear_issue_id: event.entity_id.clone(),
                stage: observed_stage,
            });
        }

        // Preserve buffered outage transitions when a live non-stage edit arrives while Linear
        // still reflects `expected_prior_stage` and local state still holds `target_stage`: apply
        // metadata and advance timestamps/watermarks without reverting local stage or firing a
        // false `StageMovedOutOfInProgress` stop.
        if !defer_assignment_expectation_update
            && reassignment_reason.is_none()
            && buffered_outage.as_ref().is_some_and(|m| {
                m.expected_prior_stage == Some(observed_stage) && current_stage == m.target_stage
            })
        {
            let metadata_updated = self
                .apply_metadata_updates(&org_id, &ticket.id, &ticket, &snapshot)
                .await?;
            if has_authoritative_ts {
                let mut state = self.state.lock().expect("lock sync state");
                record_applied_timestamp(
                    &mut state.last_applied_updated_at,
                    &event.entity_id,
                    effective_updated_at,
                    self.config.echo_marker_capacity,
                );
            }
            if commit_watermark {
                self.commit_issue_watermark_ts(effective_updated_at, has_authoritative_ts)
                    .await;
            }
            return Ok(InboundSyncOutcome::Applied {
                ticket_id: ticket.id,
                linear_issue_id: event.entity_id.clone(),
                previous_stage: current_stage,
                current_stage,
                metadata_updated,
                external_stop: None,
                stage_update_rejected: None,
            });
        }

        if observed_stage != current_stage {
            let mut state = self.state.lock().expect("lock sync state");
            state.echo_cache.invalidate(&event.entity_id);
            state.pending_local_repairs.remove(&event.entity_id);
        } else if !matched_local_repair
            && (echo_match == EchoMatchResult::External || has_conflicting_pending_repair)
        {
            // A non-stale external move back to the unhealed local stage (`observed_stage ==
            // current_stage`) supersedes any armed `PendingLocalRepair` for a different state so
            // a later genuine external move cannot match a stale repair or a still-live echo
            // marker and bypass `Stop Ticket` or completion gates.
            let mut state = self.state.lock().expect("lock sync state");
            if state
                .pending_local_repairs
                .get(&event.entity_id)
                .is_some_and(|r| r.linear_state_id != *linear_state_id)
            {
                state.echo_cache.invalidate(&event.entity_id);
                state.pending_local_repairs.remove(&event.entity_id);
            }
        }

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
            external_stop = Some(
                self.trigger_ticket_stop(&org_id, &ticket.id, &event.entity_id, reason)
                    .await?,
            );
        }

        let metadata_updated = self
            .apply_metadata_updates(&org_id, &ticket.id, &ticket, &snapshot)
            .await?;

        let mut final_stage = current_stage;
        let mut stage_update_rejected = None;
        if observed_stage != current_stage {
            match plan_stage_transition_steps(&ticket.workflow, observed_stage, None) {
                Ok(steps) => {
                    self.store
                        .apply_ticket_workflow_steps(&org_id, &ticket.id, &steps)
                        .await?;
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

        if !defer_assignment_update {
            if reassignment_reason.is_some() {
                self.update_assignment_expectation_from_snapshot(&event.entity_id, &snapshot);
            }
            self.rearm_default_actor_from_snapshot(&event.entity_id, &snapshot);
        }

        if has_authoritative_ts {
            let mut state = self.state.lock().expect("lock sync state");
            record_applied_timestamp(
                &mut state.last_applied_updated_at,
                &event.entity_id,
                effective_updated_at,
                self.config.echo_marker_capacity,
            );
        }
        if commit_watermark {
            self.commit_issue_watermark_ts(effective_updated_at, has_authoritative_ts)
                .await;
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

    async fn resolve_ticket_for_deleted_issue(
        &self,
        linear_issue_id: &str,
        snapshot: Option<&LinearIssueEventSnapshot>,
    ) -> Result<Option<(OrgId, crate::db::TicketRecord)>, LinearBidirectionalError> {
        let mut candidate_orgs: Vec<OrgId> = Vec::new();
        {
            let state = self.state.lock().expect("lock sync state");
            if let Some(team_id) = snapshot.and_then(|s| s.team_id.as_ref())
                && let Some((org_id, _)) = state.team_by_linear_team.get(team_id)
            {
                candidate_orgs.push(org_id.clone());
            }
            if let Some(buffered) = state.outage_queue.find_by_linear_issue_id(linear_issue_id)
                && !candidate_orgs.contains(&buffered.org_id)
            {
                candidate_orgs.push(buffered.org_id.clone());
            }
            if let Some(repair) = state.pending_local_repairs.get(linear_issue_id)
                && !candidate_orgs.contains(&repair.org_id)
            {
                candidate_orgs.push(repair.org_id.clone());
            }
            let mut enrolled_orgs: Vec<OrgId> = state
                .team_by_linear_team
                .values()
                .map(|(org_id, _)| org_id.clone())
                .collect();
            enrolled_orgs.sort_by(|a, b| a.as_str().cmp(b.as_str()));
            for org_id in enrolled_orgs {
                if !candidate_orgs.contains(&org_id) {
                    candidate_orgs.push(org_id);
                }
            }
        }

        for org_id in &candidate_orgs {
            if let Some(ticket) = self
                .store
                .get_ticket_by_linear_issue_id(org_id, linear_issue_id)
                .await?
            {
                return Ok(Some((org_id.clone(), ticket)));
            }
        }

        let persisted_bindings = self.store.list_team_bindings().await?;
        for binding in persisted_bindings {
            if candidate_orgs.contains(&binding.org_id) {
                continue;
            }
            candidate_orgs.push(binding.org_id.clone());
            if let Some(ticket) = self
                .store
                .get_ticket_by_linear_issue_id(&binding.org_id, linear_issue_id)
                .await?
            {
                return Ok(Some((binding.org_id, ticket)));
            }
        }

        Ok(None)
    }

    async fn handle_remote_issue_deleted_locked(
        &self,
        event: &NormalizedLinearEvent,
        snapshot: Option<&LinearIssueEventSnapshot>,
        effective_updated_at: DateTime<Utc>,
        has_authoritative_ts: bool,
        commit_watermark: bool,
    ) -> Result<InboundSyncOutcome, LinearBidirectionalError> {
        let Some((org_id, ticket)) = self
            .resolve_ticket_for_deleted_issue(&event.entity_id, snapshot)
            .await?
        else {
            if commit_watermark {
                self.commit_issue_watermark_ts(effective_updated_at, has_authoritative_ts)
                    .await;
            }
            return Ok(InboundSyncOutcome::IgnoredUnlinkedIssue {
                linear_issue_id: event.entity_id.clone(),
            });
        };

        let buffered_outage = self
            .state
            .lock()
            .expect("lock sync state")
            .outage_queue
            .get(&org_id, &ticket.id)
            .cloned();
        let previous = buffered_outage
            .as_ref()
            .and_then(|m| m.expected_prior_stage)
            .unwrap_or_else(|| ticket.workflow.stage());

        let has_active_execution = self.store.has_active_execution(&org_id, &ticket.id).await?;
        let external_stop = if has_active_execution {
            Some(
                self.trigger_ticket_stop(
                    &org_id,
                    &ticket.id,
                    &event.entity_id,
                    ExternalStopReason::RemoteIssueDeleted { previous },
                )
                .await?,
            )
        } else {
            None
        };

        if buffered_outage.is_some() {
            self.store
                .delete_outage_mutation(&org_id, &ticket.id)
                .await?;
        }
        {
            let mut state = self.state.lock().expect("lock sync state");
            state.outage_queue.remove(&org_id, &ticket.id);
            state.echo_cache.invalidate(&event.entity_id);
            state.pending_local_repairs.remove(&event.entity_id);
            state.expected_assignments.remove(&event.entity_id);
            if has_authoritative_ts {
                record_applied_timestamp(
                    &mut state.last_applied_updated_at,
                    &event.entity_id,
                    effective_updated_at,
                    self.config.echo_marker_capacity,
                );
            }
        }
        if commit_watermark {
            self.commit_issue_watermark_ts(effective_updated_at, has_authoritative_ts)
                .await;
        }

        Ok(InboundSyncOutcome::RemoteIssueDeleted {
            ticket_id: ticket.id,
            linear_issue_id: event.entity_id.clone(),
            external_stop,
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

    pub(crate) async fn lock_issue(&self, linear_issue_id: &str) -> OwnedMutexGuard<()> {
        let mutex = {
            let mut locks = self.issue_locks.lock().expect("lock issue_locks");
            if locks.len() > 256 {
                locks.retain(|_, v| Arc::strong_count(v) > 1);
            }
            Arc::clone(
                locks
                    .entry(linear_issue_id.to_string())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
            )
        };
        mutex.lock_owned().await
    }

    pub(crate) async fn trigger_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        linear_issue_id: &str,
        reason: ExternalStopReason,
    ) -> Result<ExternalStopTriggered, LinearBidirectionalError> {
        let control = StopControl::new(StopScope::Ticket, reason.to_string())?;
        let affected = self
            .store
            .set_ticket_stop(org_id, ticket_id, &control)
            .await?;
        let triggered = ExternalStopTriggered {
            org_id: org_id.clone(),
            ticket_id: ticket_id.clone(),
            linear_issue_id: linear_issue_id.to_string(),
            reason,
            affected_executions: affected,
            triggered_at: Utc::now(),
        };
        self.notify(SyncNotification::ExternalStopTriggered(triggered.clone()));
        Ok(triggered)
    }

    pub(crate) fn detect_assignment_change(
        &self,
        linear_issue_id: &str,
        snapshot: &LinearIssueEventSnapshot,
        enforce_default_actor: bool,
    ) -> Option<ExternalStopReason> {
        let tracked = self
            .state
            .lock()
            .expect("lock sync state")
            .expected_assignments
            .get(linear_issue_id)
            .cloned();

        // Distinguish a tracked ticket (explicitly registered or previously derived from the
        // default actor) from an untracked ticket (which falls back to `config.dispatch_actor_id`
        // while actively executing in `InProgress`).
        let expected_delegate = match tracked.as_ref() {
            Some(t) => t.expectation.expected_delegate_id.clone(),
            None if enforce_default_actor => self.config.dispatch_actor_id.clone(),
            None => None,
        };

        if snapshot.has_delegate_field
            && expected_delegate.is_some()
            && snapshot.delegate_id != expected_delegate
        {
            return Some(ExternalStopReason::DelegateReassigned {
                expected_delegate,
                observed_delegate: snapshot.delegate_id.clone(),
            });
        }

        if let Some(ref t) = tracked
            && snapshot.has_assignee_field
            && t.expectation.expected_assignee_id.is_some()
            && snapshot.assignee_id != t.expectation.expected_assignee_id
        {
            return Some(ExternalStopReason::AssigneeReassigned {
                expected_assignee: t.expectation.expected_assignee_id.clone(),
                observed_assignee: snapshot.assignee_id.clone(),
            });
        }

        None
    }

    pub(crate) fn anchor_default_actor_expectation(&self, linear_issue_id: &str) {
        if let Some(ref actor_id) = self.config.dispatch_actor_id {
            self.state
                .lock()
                .expect("lock sync state")
                .expected_assignments
                .entry(linear_issue_id.to_string())
                .or_insert_with(|| TrackedAssignment {
                    expectation: TicketAssignmentExpectation {
                        expected_delegate_id: Some(actor_id.clone()),
                        expected_assignee_id: None,
                    },
                    delegate_from_default_actor: true,
                });
        }
    }

    pub(crate) fn is_event_stale(&self, event: &NormalizedLinearEvent) -> bool {
        self.is_timestamp_stale(
            &event.entity_id,
            event.updated_at,
            has_authoritative_update_timestamp(event),
        )
    }

    pub(crate) fn is_timestamp_stale(
        &self,
        linear_issue_id: &str,
        ts: DateTime<Utc>,
        has_authoritative_ts: bool,
    ) -> bool {
        if !has_authoritative_ts {
            return false;
        }
        let state = self.state.lock().expect("lock sync state");
        state
            .last_applied_updated_at
            .get(linear_issue_id)
            .is_some_and(|&last| ts < last)
            || state
                .pending_local_repairs
                .get(linear_issue_id)
                .and_then(|r| r.pushed_updated_at)
                .is_some_and(|pushed_ts| ts < pushed_ts)
            || state
                .echo_cache
                .is_older_than_confirmed(linear_issue_id, ts)
    }

    pub(crate) fn update_assignment_expectation_from_snapshot(
        &self,
        linear_issue_id: &str,
        snapshot: &LinearIssueEventSnapshot,
    ) {
        let mut state = self.state.lock().expect("lock sync state");
        let existing = state.expected_assignments.get(linear_issue_id);
        let delegate_enforced = existing.map_or(self.config.dispatch_actor_id.is_some(), |t| {
            t.expectation.expected_delegate_id.is_some()
        });
        let assignee_enforced =
            existing.is_some_and(|t| t.expectation.expected_assignee_id.is_some());

        if !delegate_enforced && !assignee_enforced {
            return;
        }

        let from_default_actor = existing.map_or(self.config.dispatch_actor_id.is_some(), |t| {
            t.delegate_from_default_actor
        });
        let entry = state
            .expected_assignments
            .entry(linear_issue_id.to_string())
            .or_insert_with(|| TrackedAssignment {
                expectation: TicketAssignmentExpectation::default(),
                delegate_from_default_actor: from_default_actor,
            });
        if snapshot.has_delegate_field && delegate_enforced {
            entry.expectation.expected_delegate_id = snapshot.delegate_id.clone();
        }
        if snapshot.has_assignee_field && assignee_enforced {
            entry.expectation.expected_assignee_id = snapshot.assignee_id.clone();
        }
    }

    pub(crate) fn rearm_default_actor_on_enter_in_progress(&self, linear_issue_id: &str) {
        let Some(ref actor_id) = self.config.dispatch_actor_id else {
            return;
        };
        let mut state = self.state.lock().expect("lock sync state");
        let should_remove = match state.expected_assignments.get_mut(linear_issue_id) {
            Some(tracked) if tracked.delegate_from_default_actor => {
                if tracked.expectation.expected_assignee_id.is_none() {
                    true
                } else {
                    tracked.expectation.expected_delegate_id = Some(actor_id.clone());
                    false
                }
            }
            _ => false,
        };
        if should_remove {
            state.expected_assignments.remove(linear_issue_id);
        }
    }

    pub(crate) fn rearm_default_actor_from_snapshot(
        &self,
        linear_issue_id: &str,
        snapshot: &LinearIssueEventSnapshot,
    ) {
        let Some(ref actor_id) = self.config.dispatch_actor_id else {
            return;
        };
        if !snapshot.has_delegate_field
            || snapshot.delegate_id.as_deref() != Some(actor_id.as_str())
        {
            return;
        }
        let mut state = self.state.lock().expect("lock sync state");
        let should_remove = match state.expected_assignments.get_mut(linear_issue_id) {
            Some(tracked) if tracked.delegate_from_default_actor => {
                if tracked.expectation.expected_assignee_id.is_none() {
                    true
                } else {
                    tracked.expectation.expected_delegate_id = Some(actor_id.clone());
                    false
                }
            }
            _ => false,
        };
        if should_remove {
            state.expected_assignments.remove(linear_issue_id);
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
        // Distinguish explicit `"description": null` (`has_description_field && description.is_none()`)
        // from an omitted description field so clearing a description in Linear clears it locally.
        let desc_candidate = if snapshot.has_description_field {
            Some(snapshot.description.as_deref().unwrap_or(""))
        } else {
            snapshot.description.as_deref()
        };
        let desc_update = desc_candidate.filter(|d| *d != ticket.description.as_str());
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
            if next == SyncHealth::Degraded {
                state.degraded_epoch = state.degraded_epoch.wrapping_add(1);
            }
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

    pub(crate) async fn commit_issue_watermark_ts(
        &self,
        ts: DateTime<Utc>,
        has_authoritative_ts: bool,
    ) {
        if !has_authoritative_ts {
            return;
        }
        {
            let mut state = self.state.lock().expect("lock sync state");
            advance_watermark(&mut state.last_issue_watermark, ts);
        }
        let _ = self.store.save_issue_watermark(ts).await;
    }

    pub(crate) fn notify(&self, event: SyncNotification) {
        if let Some(ref tx) = self.notifications_tx
            && let Err(err) = tx.try_send(event)
        {
            tracing::warn!(error = %err, "dropping Linear sync notification (channel full or closed)");
        }
    }
}

pub(crate) fn is_create_action(action: &str) -> bool {
    crate::linear_subscriptions::is_create_action(action.trim())
}

pub(crate) fn is_delete_action(action: &str) -> bool {
    let trimmed = action.trim();
    trimmed.eq_ignore_ascii_case("delete")
        || trimmed.eq_ignore_ascii_case("deleted")
        || trimmed.eq_ignore_ascii_case("remove")
        || trimmed.eq_ignore_ascii_case("removed")
}

/// Returns `true` only when `event.updated_at` is an authoritative server modification timestamp
/// for this action (never treating `createdAt`-fallback `update` payloads as authoritative).
pub(crate) fn has_authoritative_update_timestamp(event: &NormalizedLinearEvent) -> bool {
    event.has_server_timestamp && (event.has_updated_at || is_create_action(&event.action))
}

pub(crate) fn is_transient_pg_sqlstate(code: &str) -> bool {
    code.starts_with("08")
        || code.starts_with("53")
        || matches!(
            code,
            "40001" | "40P01" | "55P03" | "57014" | "57P01" | "57P02" | "57P03"
        )
}

pub(crate) fn is_retryable_db_error(err: &DbError) -> bool {
    match err {
        DbError::Retryable(_) => true,
        DbError::Sqlx(
            sqlx::Error::PoolTimedOut
            | sqlx::Error::Io(_)
            | sqlx::Error::PoolClosed
            | sqlx::Error::WorkerCrashed,
        ) => true,
        DbError::Sqlx(sqlx::Error::Database(db_err)) => db_err
            .code()
            .as_deref()
            .is_some_and(is_transient_pg_sqlstate),
        _ => false,
    }
}

pub(crate) fn advance_watermark(slot: &mut Option<DateTime<Utc>>, ts: DateTime<Utc>) {
    *slot = Some(match *slot {
        Some(existing) if existing > ts => existing,
        _ => ts,
    });
}

pub(crate) fn record_applied_timestamp(
    map: &mut HashMap<String, DateTime<Utc>>,
    linear_issue_id: &str,
    ts: DateTime<Utc>,
    max_entries: usize,
) {
    let cap = max_entries.max(256);
    if !map.contains_key(linear_issue_id)
        && map.len() >= cap
        && let Some(oldest_key) = map.iter().min_by_key(|(_, v)| **v).map(|(k, _)| k.clone())
    {
        map.remove(&oldest_key);
    }
    let entry = map.entry(linear_issue_id.to_string()).or_insert(ts);
    if ts > *entry {
        *entry = ts;
    }
}

#[cfg(test)]
mod tests {
    use super::{is_create_action, is_delete_action, is_transient_pg_sqlstate};

    #[test]
    fn action_helpers_match_trimmed_case_insensitive_create_and_delete_variants() {
        for action in ["create", "CREATE", "created", " Created ", "\tCREATED\n"] {
            assert!(
                is_create_action(action),
                "expected `{action}` to match create action"
            );
            assert!(
                !is_delete_action(action),
                "expected `{action}` not to match delete action"
            );
        }

        for action in [
            "delete",
            "DELETE",
            "deleted",
            " Deleted ",
            "remove",
            "REMOVE",
            "removed",
            " Removed ",
        ] {
            assert!(
                is_delete_action(action),
                "expected `{action}` to match delete action"
            );
            assert!(
                !is_create_action(action),
                "expected `{action}` not to match create action"
            );
        }

        for action in ["", " ", "update", "updated", "restore", "archive"] {
            assert!(!is_create_action(action));
            assert!(!is_delete_action(action));
        }
    }

    #[test]
    fn transient_pg_sqlstate_classifies_connection_resource_lock_and_operator_codes() {
        for code in [
            "08000", "08003", "08006", "40001", "40P01", "53300", "55P03", "57014", "57P01",
            "57P02", "57P03",
        ] {
            assert!(
                is_transient_pg_sqlstate(code),
                "expected {code} to be classified as transient"
            );
        }
        for code in ["22P02", "23505", "23503", "23514", "42601"] {
            assert!(
                !is_transient_pg_sqlstate(code),
                "expected {code} NOT to be classified as transient"
            );
        }
    }
}
