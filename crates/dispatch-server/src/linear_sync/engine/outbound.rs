//! Outbound workflow transitions, echo tracking, and outage queue reservations.

use std::sync::{Arc, Mutex};

use chrono::Utc;
use dispatch_core::{
    GitCommitSha, OrgId, PullRequestRef, ReviewGate, ReviewPolicy, TeamId, TicketId, TicketStage,
    TicketWorkflow,
};
use tokio::sync::Notify;

use crate::linear_sync::graphql::{LinearGraphqlClient, UpdateLinearIssueInput};
use crate::linear_sync::mapping::{BlockerContext, plan_stage_transition_steps};
use crate::linear_sync::outage::{BufferedOutboundMutation, EnqueueOutcome};
use crate::linear_sync::store::SyncStore;
use crate::linear_sync::{LinearBidirectionalError, SyncDirection, SyncHealth, SyncNotification};

use super::retry::is_retryable_db_error;
use super::timestamps::{advance_watermark, record_applied_timestamp};
use super::types::{EngineRuntimeState, LinearSyncEngine, OutboundSyncOutcome, PendingLocalRepair};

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
    /// [`TicketWorkflow::complete_code_with_gate`](dispatch_core::TicketWorkflow::complete_code_with_gate)
    /// and pushes `Done` to Linear.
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
    /// [`TicketWorkflow::complete_non_code`](dispatch_core::TicketWorkflow::complete_non_code) and
    /// pushes `Done` to Linear.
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

    async fn commit_outage_workflow_and_mutation(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
        mutation: BufferedOutboundMutation,
        mut reservation_guard: OutageSlotReservationGuard,
    ) -> Result<EnqueueOutcome, LinearBidirectionalError> {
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
}
