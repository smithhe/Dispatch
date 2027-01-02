//! Inbound event processing, echo suppression, and ticket stops for external edits and deletions.

use chrono::{DateTime, Utc};
use dispatch_core::{OrgId, StopControl, StopScope, TicketId, TicketStage};
use tokio::sync::mpsc;

use crate::linear_subscriptions::{LinearIssueEventSnapshot, NormalizedLinearEvent, ResourceKind};
use crate::linear_sync::graphql::LinearGraphqlClient;
use crate::linear_sync::mapping::plan_stage_transition_steps;
use crate::linear_sync::outage::EchoMatchResult;
use crate::linear_sync::store::SyncStore;
use crate::linear_sync::{
    ExternalStopReason, ExternalStopTriggered, LinearBidirectionalError, SyncDirection,
    SyncNotification,
};

use super::retry::is_retryable_db_error;
use super::timestamps::{
    has_authoritative_update_timestamp, is_delete_action, record_applied_timestamp,
};
use super::types::{InboundSyncOutcome, LinearSyncEngine};

impl<G, S> LinearSyncEngine<G, S>
where
    G: LinearGraphqlClient,
    S: SyncStore,
{
    /// Consumes a single
    /// [`NormalizedLinearEvent`](crate::linear_subscriptions::NormalizedLinearEvent) from either
    /// live `linear_subscriptions` delivery or HTTP catch-up, serializing per Linear issue,
    /// enforcing per-issue timestamp monotonicity, suppressing Dispatch's own echoes, and applying
    /// external edits (including `Stop Ticket` cancellation + hold when an active run or descendant
    /// run is interrupted).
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

    /// Runs a continuous bridge consuming
    /// [`NormalizedLinearEvent`](crate::linear_subscriptions::NormalizedLinearEvent)s emitted by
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
}
