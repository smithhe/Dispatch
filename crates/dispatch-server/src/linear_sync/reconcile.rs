//! Serialized post-outage catch-up reconciliation and conflict-checked outbound buffer flushing.

use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use dispatch_core::{OrgId, TicketId, TicketStage};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::linear_subscriptions::{EventSource, NormalizedLinearEvent, ResourceKind};

use super::engine::{
    EngineRuntimeState, InboundSyncOutcome, LinearSyncEngine, advance_watermark, is_delete_action,
    is_retryable_db_error, record_applied_timestamp,
};
use super::graphql::{LinearGraphqlClient, UpdateLinearIssueInput};
use super::outage::BufferedOutboundMutation;
use super::store::SyncStore;
use super::{
    ExternalStopReason, ExternalStopTriggered, LinearBidirectionalError, SyncDirection, SyncHealth,
    SyncNotification,
};

/// Specific reason a buffered outbound outage mutation conflicted with remote Linear state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutageConflictReason {
    StageChangedExternally {
        external_stage: TicketStage,
    },
    MovedToUnmappedState {
        linear_state_id: String,
        linear_state_name: Option<String>,
    },
    RemoteIssueMissing,
    AssignmentReassigned {
        detail: String,
    },
}

/// Describes a conflict discovered during reconnect reconciliation where Linear changed externally
/// while Dispatch had a buffered outbound mutation for the same ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutageConflict {
    pub ticket_id: TicketId,
    pub linear_issue_id: String,
    pub buffered_target: TicketStage,
    pub external_stage: Option<TicketStage>,
    pub reason: OutageConflictReason,
    pub external_stop: Option<ExternalStopTriggered>,
}

/// Records a per-ticket non-transient failure isolated during outbound flush so sibling tickets
/// continue flushing cleanly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailedOutboundFlush {
    pub ticket_id: TicketId,
    pub linear_issue_id: String,
    pub target_stage: TicketStage,
    pub error: String,
}

/// Summary returned by [`LinearSyncEngine::reconcile_after_reconnect`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReconciliationReport {
    pub catchup_events_fetched: usize,
    pub inbound_applied: usize,
    pub inbound_echoes_suppressed: usize,
    pub outbound_flushed: usize,
    pub outbound_already_converged: usize,
    pub conflicts: Vec<OutageConflict>,
    pub external_stops: Vec<ExternalStopTriggered>,
    pub permanent_failures: Vec<FailedOutboundFlush>,
}

struct OutageReconcilePinGuard {
    state: Arc<Mutex<EngineRuntimeState>>,
    org_id: OrgId,
    ticket_id: TicketId,
}

impl OutageReconcilePinGuard {
    fn new(state: Arc<Mutex<EngineRuntimeState>>, org_id: OrgId, ticket_id: TicketId) -> Self {
        Self {
            state,
            org_id,
            ticket_id,
        }
    }
}

impl Drop for OutageReconcilePinGuard {
    fn drop(&mut self) {
        if let Ok(mut state) = self.state.lock() {
            state
                .outage_queue
                .unpin_reconciling(&self.org_id, &self.ticket_id);
        }
    }
}

struct ReconcilingHealthGuard {
    state: Arc<Mutex<EngineRuntimeState>>,
    notifications_tx: Option<mpsc::Sender<SyncNotification>>,
    disarmed: bool,
}

impl ReconcilingHealthGuard {
    fn new(
        state: Arc<Mutex<EngineRuntimeState>>,
        notifications_tx: Option<mpsc::Sender<SyncNotification>>,
    ) -> Self {
        Self {
            state,
            notifications_tx,
            disarmed: false,
        }
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for ReconcilingHealthGuard {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        let transitioned = if let Ok(mut state) = self.state.lock() {
            if state.health == SyncHealth::Reconciling {
                state.health = SyncHealth::Degraded;
                state.degraded_epoch = state.degraded_epoch.wrapping_add(1);
                true
            } else {
                false
            }
        } else {
            false
        };
        if transitioned
            && let Some(ref tx) = self.notifications_tx
            && let Err(err) = tx.try_send(SyncNotification::HealthChanged {
                previous: SyncHealth::Reconciling,
                current: SyncHealth::Degraded,
                reason: "reconciliation cancelled".to_string(),
            })
        {
            tracing::warn!(
                error = %err,
                "dropping Linear sync notification (channel full or closed)"
            );
        }
    }
}

impl<G, S> LinearSyncEngine<G, S>
where
    G: LinearGraphqlClient,
    S: SyncStore,
{
    /// Reconciles missed inbound updates via catch-up query and flushes buffered outbound
    /// mutations one at a time (re-checking for external edits, unmapped/canceled states, deleted
    /// issues, and assignment reassignments) before atomically transitioning to
    /// [`SyncHealth::Healthy`] once the outage queue is confirmed empty.
    ///
    /// Serialized across concurrent callers via `reconcile_lock`. Any error exit always restores
    /// [`SyncHealth::Degraded`] so health never wedges in [`SyncHealth::Reconciling`].
    pub async fn reconcile_after_reconnect(
        &self,
        since_override: Option<DateTime<Utc>>,
    ) -> Result<ReconciliationReport, LinearBidirectionalError> {
        let _reconcile_guard = self.reconcile_lock.lock().await;
        let (previous_health, start_epoch) = {
            let mut state = self.state.lock().expect("lock sync state");
            let prev = state.health;
            state.health = SyncHealth::Reconciling;
            (prev, state.degraded_epoch)
        };
        if previous_health != SyncHealth::Reconciling {
            self.notify(SyncNotification::HealthChanged {
                previous: previous_health,
                current: SyncHealth::Reconciling,
                reason: "Linear reconnected; starting catch-up and outbound reconciliation"
                    .to_string(),
            });
        }
        let mut health_guard =
            ReconcilingHealthGuard::new(Arc::clone(&self.state), self.notifications_tx.clone());

        match self.reconcile_inner(since_override, start_epoch).await {
            Ok(report) => {
                health_guard.disarm();
                Ok(report)
            }
            Err(err) => {
                health_guard.disarm();
                // Never leave health wedged in `Reconciling` on any error path.
                self.transition_health(
                    SyncHealth::Degraded,
                    format!("reconciliation aborted: {err}"),
                );
                Err(err)
            }
        }
    }

    async fn reconcile_inner(
        &self,
        since_override: Option<DateTime<Utc>>,
        start_epoch: u64,
    ) -> Result<ReconciliationReport, LinearBidirectionalError> {
        // Compute `catchup_since` BEFORE applying pending local repairs so a repaired issue's
        // newer `updatedAt` cannot jump `last_issue_watermark` past unrelated issues updated
        // during the disconnect.
        let catchup_since = {
            let state = self.state.lock().expect("lock sync state");
            let base = since_override
                .or(state.last_issue_watermark)
                .unwrap_or_else(Utc::now);
            let overlap = ChronoDuration::from_std(self.config.catchup_overlap)
                .unwrap_or_else(|_| ChronoDuration::zero());
            base - overlap
        };

        let mut report = ReconciliationReport::default();

        // Reconcile pending local repairs BEFORE fetching catch-up issues so any diverged remote
        // state is applied immediately (even when outside `catchup_since`) and advances
        // `last_applied_updated_at` ahead of catch-up so pre-divergence snapshots cannot replay.
        // Defer committing `last_issue_watermark` from repairs until `fetch_catchup_issues` and
        // the catch-up loop succeed so a transient failure or restart cannot jump `catchup_since`
        // past earlier outage events.
        let deferred_repair_watermark = self.reconcile_pending_local_repairs(&mut report).await?;

        let catchup_events = self
            .graphql
            .fetch_catchup_issues(
                catchup_since,
                self.config.catchup_limit_per_resource,
                self.config.catchup_max_pages_per_resource,
            )
            .await?;

        report.catchup_events_fetched = catchup_events.len();

        for event in &catchup_events {
            self.reconcile_catchup_event(event, &mut report).await?;
        }

        if let Some(ts) = deferred_repair_watermark {
            self.commit_issue_watermark_ts(ts, true).await;
        }

        // Peek buffered mutations one at a time, lock per-issue BEFORE reading/removing so
        // concurrent writes while Reconciling never lose their slot or have newer durable outbox
        // rows deleted, wait for any in-flight slot reservations before transitioning to Healthy,
        // and only remove an entry once conflict handling or remote push has succeeded.
        loop {
            let notified = self.outage_reservation_notify.notified();
            tokio::pin!(notified);
            let front_key = {
                let mut state = self.state.lock().expect("lock sync state");
                if let Some(front) = state.outage_queue.peek_front() {
                    Some((
                        front.org_id.clone(),
                        front.ticket_id.clone(),
                        front.linear_issue_id.clone(),
                    ))
                } else if state.outage_queue.has_pending_reservations() {
                    // Register waiter BEFORE releasing `state` so no `notify_waiters()` can be missed.
                    notified.as_mut().enable();
                    None
                } else {
                    if state.health == SyncHealth::Reconciling
                        && state.degraded_epoch == start_epoch
                    {
                        let prev = state.health;
                        state.health = SyncHealth::Healthy;
                        drop(state);
                        if prev != SyncHealth::Healthy {
                            self.notify(SyncNotification::HealthChanged {
                                previous: prev,
                                current: SyncHealth::Healthy,
                                reason: "Linear catch-up and outbound reconciliation complete"
                                    .to_string(),
                            });
                        }
                    } else {
                        state.health = SyncHealth::Degraded;
                    }
                    break;
                }
            };

            let Some((org_id, ticket_id, linear_issue_id)) = front_key else {
                notified.await;
                continue;
            };

            self.flush_buffered_ticket(&org_id, &ticket_id, &linear_issue_id, &mut report)
                .await?;
        }

        Ok(report)
    }

    async fn reconcile_pending_local_repairs(
        &self,
        report: &mut ReconciliationReport,
    ) -> Result<Option<DateTime<Utc>>, LinearBidirectionalError> {
        let mut deferred_watermark: Option<DateTime<Utc>> = None;
        let issue_ids: Vec<String> = self
            .state
            .lock()
            .expect("lock sync state")
            .pending_local_repairs
            .keys()
            .cloned()
            .collect();

        for issue_id in issue_ids {
            let _issue_guard = self.lock_issue(&issue_id).await;
            let repair = self
                .state
                .lock()
                .expect("lock sync state")
                .pending_local_repairs
                .get(&issue_id)
                .cloned();
            let Some(repair) = repair else {
                continue;
            };
            let remote = match self.graphql.get_issue(&issue_id).await {
                Ok(remote) => remote,
                Err(err) if err.is_transient_transport_error() => return Err(err),
                Err(err) => {
                    tracing::warn!(
                        ticket_id = %repair.ticket_id,
                        linear_issue_id = %issue_id,
                        error = %err,
                        "dropping unrecoverable pending local repair after permanent GraphQL error"
                    );
                    let mut state = self.state.lock().expect("lock sync state");
                    state.echo_cache.invalidate(&issue_id);
                    state.pending_local_repairs.remove(&issue_id);
                    continue;
                }
            };
            let remote_matches_repair = remote.as_ref().and_then(|r| r.state_id.as_deref())
                == Some(repair.linear_state_id.as_str());
            let mut preserve_echo_marker = false;
            if remote_matches_repair {
                let current_stage = match self
                    .store
                    .get_ticket(&repair.org_id, &repair.ticket_id)
                    .await
                {
                    Ok(ticket) => ticket.map(|t| t.workflow.stage()),
                    Err(db_err) if is_retryable_db_error(&db_err) => return Err(db_err.into()),
                    Err(db_err) => {
                        // Remote still holds Dispatch's own pushed state: drop the unrecoverable
                        // repair but preserve the confirmed echo marker (matching the inbound
                        // non-retryable repair drop path) so Dispatch's own push does not trigger
                        // a false `Stop Ticket` during catch-up.
                        tracing::warn!(
                            ticket_id = %repair.ticket_id,
                            linear_issue_id = %issue_id,
                            error = %db_err,
                            "dropping unrecoverable pending local repair after non-retryable DB read error"
                        );
                        self.state
                            .lock()
                            .expect("lock sync state")
                            .pending_local_repairs
                            .remove(&issue_id);
                        continue;
                    }
                };
                if let Some(stage) = current_stage {
                    // Local ticket exists and remote still matches our pushed state: preserve the
                    // confirmed echo marker whether local apply succeeds or hits a non-retryable
                    // DB error (consistent with `handle_inbound_event_locked`).
                    preserve_echo_marker = true;
                    if stage != repair.target_stage {
                        match self
                            .apply_ticket_workflow_steps_with_retry(
                                &repair.org_id,
                                &repair.ticket_id,
                                &repair.steps,
                            )
                            .await
                        {
                            Ok(true) => {
                                if repair.target_stage == TicketStage::InProgress {
                                    self.rearm_default_actor_on_enter_in_progress(&issue_id);
                                }
                                self.notify(SyncNotification::TicketStageSynced {
                                    org_id: repair.org_id.clone(),
                                    ticket_id: repair.ticket_id.clone(),
                                    linear_issue_id: issue_id.clone(),
                                    from: repair.previous_stage,
                                    to: repair.target_stage,
                                    direction: SyncDirection::Outbound,
                                });
                            }
                            Ok(false) => {
                                // Local ticket was deleted concurrently; clear echo markers too.
                                preserve_echo_marker = false;
                            }
                            Err(db_err) if is_retryable_db_error(&db_err) => {
                                return Err(db_err.into());
                            }
                            Err(db_err) => {
                                tracing::warn!(
                                    ticket_id = %repair.ticket_id,
                                    linear_issue_id = %issue_id,
                                    error = %db_err,
                                    "dropping unrecoverable pending local repair after non-retryable DB write error"
                                );
                            }
                        }
                    }
                }
            } else if let Some(ref remote_issue) = remote {
                // Linear diverged away from our unhealed pushed state: apply the remote issue
                // directly so external edits (and active-run stops) are never dropped even if
                // `remote_issue.updated_at < catchup_since`.
                let synthetic = build_synthetic_issue_event(remote_issue);
                let outcome = self
                    .handle_inbound_event_locked(&synthetic, false, false)
                    .await?;
                match outcome {
                    InboundSyncOutcome::SuppressedEcho { .. } => {
                        report.inbound_echoes_suppressed =
                            report.inbound_echoes_suppressed.saturating_add(1);
                        advance_watermark(&mut deferred_watermark, remote_issue.updated_at);
                    }
                    InboundSyncOutcome::Applied { external_stop, .. } => {
                        report.inbound_applied = report.inbound_applied.saturating_add(1);
                        if let Some(stop) = external_stop {
                            report.external_stops.push(stop);
                        }
                        advance_watermark(&mut deferred_watermark, remote_issue.updated_at);
                    }
                    InboundSyncOutcome::IgnoredUnmappedState { external_stop, .. }
                    | InboundSyncOutcome::RemoteIssueDeleted { external_stop, .. } => {
                        if let Some(stop) = external_stop {
                            report.external_stops.push(stop);
                        }
                        advance_watermark(&mut deferred_watermark, remote_issue.updated_at);
                    }
                    InboundSyncOutcome::IgnoredUnlinkedIssue { .. } => {
                        advance_watermark(&mut deferred_watermark, remote_issue.updated_at);
                    }
                    _ => {}
                }
            } else {
                // Remote issue was deleted in Linear while local repair was pending: stop any
                // active execution on the ticket or its subtree before clearing repair state.
                if self
                    .store
                    .has_active_execution(&repair.org_id, &repair.ticket_id)
                    .await?
                {
                    let previous = self
                        .store
                        .get_ticket(&repair.org_id, &repair.ticket_id)
                        .await?
                        .map(|t| t.workflow.stage())
                        .unwrap_or(repair.previous_stage);
                    let stop = self
                        .trigger_ticket_stop(
                            &repair.org_id,
                            &repair.ticket_id,
                            &issue_id,
                            ExternalStopReason::RemoteIssueDeleted { previous },
                        )
                        .await?;
                    report.external_stops.push(stop);
                }
                let has_buffered = self
                    .state
                    .lock()
                    .expect("lock sync state")
                    .outage_queue
                    .get(&repair.org_id, &repair.ticket_id)
                    .is_some();
                if has_buffered {
                    self.complete_buffered_ticket(&repair.org_id, &repair.ticket_id)
                        .await?;
                }
                self.state
                    .lock()
                    .expect("lock sync state")
                    .expected_assignments
                    .remove(&issue_id);
            }
            let mut state = self.state.lock().expect("lock sync state");
            if !preserve_echo_marker {
                state.echo_cache.invalidate(&issue_id);
                // If Linear diverged to a newer state, ensure `last_applied_updated_at` advances
                // to the remote issue's timestamp so delayed pre-divergence echoes stay stale.
                if !remote_matches_repair && let Some(ref remote_issue) = remote {
                    record_applied_timestamp(
                        &mut state.last_applied_updated_at,
                        &issue_id,
                        remote_issue.updated_at,
                        self.config.echo_marker_capacity,
                    );
                }
            }
            state.pending_local_repairs.remove(&issue_id);
        }
        Ok(deferred_watermark)
    }

    async fn complete_buffered_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<(), LinearBidirectionalError> {
        self.store.delete_outage_mutation(org_id, ticket_id).await?;
        self.state
            .lock()
            .expect("lock sync state")
            .outage_queue
            .remove(org_id, ticket_id);
        Ok(())
    }

    async fn flush_buffered_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        linear_issue_id: &str,
        report: &mut ReconciliationReport,
    ) -> Result<(), LinearBidirectionalError> {
        let _issue_guard = self.lock_issue(linear_issue_id).await;

        let Some((mutation, _pin_guard)) = ({
            let mut state = self.state.lock().expect("lock sync state");
            state.outage_queue.get(org_id, ticket_id).cloned().map(|m| {
                state.outage_queue.pin_reconciling(&m.org_id, &m.ticket_id);
                let guard = OutageReconcilePinGuard::new(
                    Arc::clone(&self.state),
                    m.org_id.clone(),
                    m.ticket_id.clone(),
                );
                (m, guard)
            })
        }) else {
            return Ok(());
        };

        let remote_issue = match self.graphql.get_issue(&mutation.linear_issue_id).await {
            Ok(issue) => issue,
            Err(err) if err.is_transient_transport_error() => {
                // Entry remains intact at the front of both memory and durable outbox.
                return Err(err);
            }
            Err(err) => {
                // Isolate non-transient per-ticket GraphQL errors without discarding siblings.
                self.complete_buffered_ticket(&mutation.org_id, &mutation.ticket_id)
                    .await?;
                report.permanent_failures.push(FailedOutboundFlush {
                    ticket_id: mutation.ticket_id,
                    linear_issue_id: mutation.linear_issue_id,
                    target_stage: mutation.target_stage,
                    error: err.to_string(),
                });
                return Ok(());
            }
        };

        let Some(remote) = remote_issue else {
            // Remote issue was deleted in Linear during the outage: never call `update_issue`.
            let stop = if self
                .store
                .has_active_execution(&mutation.org_id, &mutation.ticket_id)
                .await?
            {
                let prev = mutation
                    .expected_prior_stage
                    .unwrap_or(TicketStage::InProgress);
                Some(
                    self.trigger_ticket_stop(
                        &mutation.org_id,
                        &mutation.ticket_id,
                        &mutation.linear_issue_id,
                        ExternalStopReason::RemoteIssueDeleted { previous: prev },
                    )
                    .await?,
                )
            } else {
                None
            };
            self.complete_buffered_ticket(&mutation.org_id, &mutation.ticket_id)
                .await?;
            if let Some(ref s) = stop {
                report.external_stops.push(s.clone());
            }
            self.record_conflict(
                report,
                &mutation,
                None,
                OutageConflictReason::RemoteIssueMissing,
                stop,
                "linked Linear issue no longer exists".to_string(),
            );
            return Ok(());
        };

        let remote_snapshot = remote.to_event_snapshot();
        let has_active_execution = self
            .store
            .has_active_execution(&mutation.org_id, &mutation.ticket_id)
            .await?;
        // Only enforce `config.dispatch_actor_id` when the pre-outage Linear baseline was already
        // `InProgress` (so coalesced `Ready -> InProgress -> InReview` transitions on unassigned
        // `Ready` Linear issues with `delegate_id: None` do not false-conflict on reconnect).
        let enforce_default_actor = mutation.expected_prior_stage == Some(TicketStage::InProgress)
            && (has_active_execution || mutation.had_active_execution);
        let reassignment =
            self.detect_assignment_change(&remote.id, &remote_snapshot, enforce_default_actor);
        if enforce_default_actor && reassignment.is_some() {
            // Anchor the default actor expectation before stopping any active execution so a
            // retry after `complete_buffered_ticket` fails still detects the reassignment even if
            // the stopped run has already transitioned to a terminal outcome.
            self.anchor_default_actor_expectation(&remote.id);
        }

        // Resolve remote Linear state mapping.
        let remote_mapping = match remote.state_id.as_deref() {
            Some(state_id) => {
                self.store
                    .find_mapping_by_linear_state(&mutation.org_id, &mutation.team_id, state_id)
                    .await?
            }
            None => None,
        };

        // 1. Remote moved to an unmapped Linear state (e.g. `Canceled` / `Duplicate`): never
        //    overwrite/resurrect it; stop any active execution and record a conflict.
        if let Some(ref remote_state_id) = remote.state_id
            && remote_mapping.is_none()
        {
            let stop = if has_active_execution {
                let prev = mutation
                    .expected_prior_stage
                    .unwrap_or(TicketStage::InProgress);
                Some(
                    self.trigger_ticket_stop(
                        &mutation.org_id,
                        &mutation.ticket_id,
                        &mutation.linear_issue_id,
                        ExternalStopReason::MovedToUnmappedState {
                            previous: prev,
                            linear_state_id: remote_state_id.clone(),
                            linear_state_name: remote.state_name.clone(),
                        },
                    )
                    .await?,
                )
            } else {
                None
            };
            self.complete_buffered_ticket(&mutation.org_id, &mutation.ticket_id)
                .await?;
            if reassignment.is_some() {
                self.update_assignment_expectation_from_snapshot(&remote.id, &remote_snapshot);
            }
            self.rearm_default_actor_from_snapshot(&remote.id, &remote_snapshot);
            if let Some(ref s) = stop {
                report.external_stops.push(s.clone());
            }
            let reason = OutageConflictReason::MovedToUnmappedState {
                linear_state_id: remote_state_id.clone(),
                linear_state_name: remote.state_name.clone(),
            };
            let detail = format!("remote issue moved to unmapped state `{remote_state_id}`");
            self.record_conflict(report, &mutation, None, reason, stop, detail);
            return Ok(());
        }

        // 2. External delegate/assignee reassignment during outage: reconcile inbound and stop.
        if let Some(reassign_reason) = reassignment {
            let synthetic_event = build_synthetic_issue_event(&remote);
            let mut stop = match self
                .handle_inbound_event_locked(&synthetic_event, true, true)
                .await?
            {
                InboundSyncOutcome::Applied { external_stop, .. } => external_stop,
                _ => None,
            };
            if stop.is_none() && has_active_execution {
                stop = Some(
                    self.trigger_ticket_stop(
                        &mutation.org_id,
                        &mutation.ticket_id,
                        &mutation.linear_issue_id,
                        reassign_reason.clone(),
                    )
                    .await?,
                );
            }
            self.complete_buffered_ticket(&mutation.org_id, &mutation.ticket_id)
                .await?;
            self.update_assignment_expectation_from_snapshot(&remote.id, &remote_snapshot);
            self.rearm_default_actor_from_snapshot(&remote.id, &remote_snapshot);
            if let Some(ref s) = stop {
                report.external_stops.push(s.clone());
            }
            let detail = reassign_reason.to_string();
            self.record_conflict(
                report,
                &mutation,
                remote_mapping.as_ref().map(|m| m.stage),
                OutageConflictReason::AssignmentReassigned {
                    detail: detail.clone(),
                },
                stop,
                detail,
            );
            return Ok(());
        }

        // 3. Already converged remotely to our target state without any assignment conflict.
        if remote.state_id.as_deref() == Some(mutation.target_linear_state_id.as_str()) {
            self.rearm_default_actor_from_snapshot(&remote.id, &remote_snapshot);
            self.complete_buffered_ticket(&mutation.org_id, &mutation.ticket_id)
                .await?;
            report.outbound_already_converged = report.outbound_already_converged.saturating_add(1);
            return Ok(());
        }

        // 4. Remote stage changed externally away from `expected_prior_stage`.
        if let Some(ref remote_state_id) = remote.state_id
            && let Some(ref mapping) = remote_mapping
            && mutation
                .expected_prior_stage
                .is_some_and(|expected| mapping.stage != expected)
        {
            let synthetic_event = build_synthetic_issue_event(&remote);
            let mut stop = match self
                .handle_inbound_event_locked(&synthetic_event, true, true)
                .await?
            {
                InboundSyncOutcome::Applied { external_stop, .. } => external_stop,
                _ => None,
            };
            if stop.is_none() {
                stop = self
                    .maybe_trigger_outage_in_progress_stop(
                        &mutation.org_id,
                        &mutation.ticket_id,
                        &mutation.linear_issue_id,
                        mutation.expected_prior_stage,
                        mapping.stage,
                        remote_state_id,
                    )
                    .await?;
            }
            self.complete_buffered_ticket(&mutation.org_id, &mutation.ticket_id)
                .await?;
            self.rearm_default_actor_from_snapshot(&remote.id, &remote_snapshot);
            if let Some(ref s) = stop {
                report.external_stops.push(s.clone());
            }
            let detail = format!("remote issue moved externally to {:?}", mapping.stage);
            self.record_conflict(
                report,
                &mutation,
                Some(mapping.stage),
                OutageConflictReason::StageChangedExternally {
                    external_stage: mapping.stage,
                },
                stop,
                detail,
            );
            return Ok(());
        }

        // 5. No conflict: verify the local ticket still targets `mutation.target_stage` (e.g. a
        //    prior conflict retry whose local state already reverted before outbox deletion failed
        //    must never push the discarded mutation to Linear), then push with echo suppression.
        let local_stage = self
            .store
            .get_ticket(&mutation.org_id, &mutation.ticket_id)
            .await?
            .map(|t| t.workflow.stage());
        if local_stage != Some(mutation.target_stage) {
            self.complete_buffered_ticket(&mutation.org_id, &mutation.ticket_id)
                .await?;
            self.rearm_default_actor_from_snapshot(&remote.id, &remote_snapshot);
            report.outbound_already_converged = report.outbound_already_converged.saturating_add(1);
            return Ok(());
        }

        let echo_seq = self
            .state
            .lock()
            .expect("lock sync state")
            .echo_cache
            .record_pending(&mutation.linear_issue_id, &mutation.target_linear_state_id);

        match self
            .graphql
            .update_issue(UpdateLinearIssueInput::state_transition(
                &mutation.linear_issue_id,
                &mutation.target_linear_state_id,
            ))
            .await
        {
            Ok(res) => {
                {
                    let mut state = self.state.lock().expect("lock sync state");
                    state
                        .echo_cache
                        .confirm(&mutation.linear_issue_id, echo_seq, res.updated_at);
                    if let Some(ts) = res.updated_at {
                        advance_watermark(&mut state.last_issue_watermark, ts);
                        record_applied_timestamp(
                            &mut state.last_applied_updated_at,
                            &mutation.linear_issue_id,
                            ts,
                            self.config.echo_marker_capacity,
                        );
                    }
                }
                if let Some(ts) = res.updated_at {
                    let _ = self.store.save_issue_watermark(ts).await;
                }
                self.complete_buffered_ticket(&mutation.org_id, &mutation.ticket_id)
                    .await?;
                if mutation.target_stage == TicketStage::InProgress {
                    self.rearm_default_actor_on_enter_in_progress(&mutation.linear_issue_id);
                }
                self.rearm_default_actor_from_snapshot(&remote.id, &remote_snapshot);
                report.outbound_flushed = report.outbound_flushed.saturating_add(1);
                Ok(())
            }
            Err(err) if err.is_transient_transport_error() => {
                self.state
                    .lock()
                    .expect("lock sync state")
                    .echo_cache
                    .cancel(&mutation.linear_issue_id, echo_seq);
                // Entry remains intact at the front of both memory and durable outbox.
                Err(err)
            }
            Err(err) => {
                self.state
                    .lock()
                    .expect("lock sync state")
                    .echo_cache
                    .cancel(&mutation.linear_issue_id, echo_seq);
                self.complete_buffered_ticket(&mutation.org_id, &mutation.ticket_id)
                    .await?;
                report.permanent_failures.push(FailedOutboundFlush {
                    ticket_id: mutation.ticket_id,
                    linear_issue_id: mutation.linear_issue_id,
                    target_stage: mutation.target_stage,
                    error: err.to_string(),
                });
                Ok(())
            }
        }
    }

    async fn reconcile_catchup_event(
        &self,
        event: &NormalizedLinearEvent,
        report: &mut ReconciliationReport,
    ) -> Result<(), LinearBidirectionalError> {
        if event.resource != ResourceKind::Issue {
            return Ok(());
        }
        let _issue_guard = self.lock_issue(&event.entity_id).await;
        if self.is_event_stale(event) {
            return Ok(());
        }

        let buffered_match = {
            let mut state = self.state.lock().expect("lock sync state");
            state
                .outage_queue
                .find_by_linear_issue_id(&event.entity_id)
                .cloned()
                .map(|m| {
                    state.outage_queue.pin_reconciling(&m.org_id, &m.ticket_id);
                    let guard = OutageReconcilePinGuard::new(
                        Arc::clone(&self.state),
                        m.org_id.clone(),
                        m.ticket_id.clone(),
                    );
                    (m, guard)
                })
        };

        if let Some((ref buffered_mut, ref _pin_guard)) = buffered_match
            && is_delete_action(&event.action)
        {
            let stop = match self.handle_inbound_event_locked(event, false, true).await? {
                InboundSyncOutcome::RemoteIssueDeleted { external_stop, .. } => external_stop,
                _ => None,
            };
            if let Some(ref triggered) = stop {
                report.external_stops.push(triggered.clone());
            }
            self.record_conflict(
                report,
                buffered_mut,
                None,
                OutageConflictReason::RemoteIssueMissing,
                stop,
                "linked Linear issue was deleted".to_string(),
            );
            return Ok(());
        }

        if let Some((ref buffered_mut, ref _pin_guard)) = buffered_match
            && let Some(ref snap) = event.issue
            && let Some(ref state_id) = snap.state_id
        {
            let has_active_execution = self
                .store
                .has_active_execution(&buffered_mut.org_id, &buffered_mut.ticket_id)
                .await?;
            // Match `flush_buffered_ticket` and `handle_inbound_event_locked` exactly: require
            // `expected_prior_stage == Some(InProgress)` so unassigned `Ready` issues coalesced
            // across an outage do not false-conflict on reconnect.
            let enforce_default_actor = buffered_mut.expected_prior_stage
                == Some(TicketStage::InProgress)
                && (has_active_execution || buffered_mut.had_active_execution);
            let reassignment =
                self.detect_assignment_change(&event.entity_id, snap, enforce_default_actor);
            if enforce_default_actor && reassignment.is_some() {
                self.anchor_default_actor_expectation(&event.entity_id);
            }
            let mapped_stage = self
                .store
                .find_mapping_by_linear_state(&buffered_mut.org_id, &buffered_mut.team_id, state_id)
                .await?
                .map(|m| m.stage);

            if reassignment.is_none() {
                if mapped_stage == buffered_mut.expected_prior_stage {
                    self.rearm_default_actor_from_snapshot(&event.entity_id, snap);
                    // Pre-outage state caught in overlap window: let outbound flush push target.
                    return Ok(());
                }
                if mapped_stage == Some(buffered_mut.target_stage) {
                    self.rearm_default_actor_from_snapshot(&event.entity_id, snap);
                    self.complete_buffered_ticket(&buffered_mut.org_id, &buffered_mut.ticket_id)
                        .await?;
                    report.outbound_already_converged =
                        report.outbound_already_converged.saturating_add(1);
                    return Ok(());
                }
            }

            // External conflict during outage: apply inbound conflict & stop FIRST, then remove
            // the buffered mutation so a transient DB error never drops the outbox entry or stop.
            let mut stop = match self.handle_inbound_event_locked(event, true, true).await? {
                InboundSyncOutcome::IgnoredStaleEvent { .. } => return Ok(()),
                InboundSyncOutcome::Applied { external_stop, .. } => {
                    report.inbound_applied = report.inbound_applied.saturating_add(1);
                    external_stop
                }
                InboundSyncOutcome::IgnoredUnmappedState { external_stop, .. } => external_stop,
                InboundSyncOutcome::SuppressedEcho { .. } => {
                    report.inbound_echoes_suppressed =
                        report.inbound_echoes_suppressed.saturating_add(1);
                    None
                }
                _ => None,
            };

            let (reason, detail) = if let Some(ref reassign_reason) = reassignment {
                if stop.is_none() && has_active_execution {
                    stop = Some(
                        self.trigger_ticket_stop(
                            &buffered_mut.org_id,
                            &buffered_mut.ticket_id,
                            &buffered_mut.linear_issue_id,
                            reassign_reason.clone(),
                        )
                        .await?,
                    );
                }
                let text = reassign_reason.to_string();
                (
                    OutageConflictReason::AssignmentReassigned {
                        detail: text.clone(),
                    },
                    text,
                )
            } else if let Some(external_stage) = mapped_stage {
                if stop.is_none() {
                    stop = self
                        .maybe_trigger_outage_in_progress_stop(
                            &buffered_mut.org_id,
                            &buffered_mut.ticket_id,
                            &buffered_mut.linear_issue_id,
                            buffered_mut.expected_prior_stage,
                            external_stage,
                            state_id,
                        )
                        .await?;
                }
                (
                    OutageConflictReason::StageChangedExternally { external_stage },
                    format!("remote issue moved externally to {external_stage:?}"),
                )
            } else {
                if stop.is_none() && has_active_execution {
                    let prev = buffered_mut
                        .expected_prior_stage
                        .unwrap_or(TicketStage::InProgress);
                    stop = Some(
                        self.trigger_ticket_stop(
                            &buffered_mut.org_id,
                            &buffered_mut.ticket_id,
                            &buffered_mut.linear_issue_id,
                            ExternalStopReason::MovedToUnmappedState {
                                previous: prev,
                                linear_state_id: state_id.clone(),
                                linear_state_name: snap.state_name.clone(),
                            },
                        )
                        .await?,
                    );
                }
                (
                    OutageConflictReason::MovedToUnmappedState {
                        linear_state_id: state_id.clone(),
                        linear_state_name: snap.state_name.clone(),
                    },
                    format!("remote issue moved to unmapped state `{state_id}`"),
                )
            };

            self.complete_buffered_ticket(&buffered_mut.org_id, &buffered_mut.ticket_id)
                .await?;
            if reassignment.is_some() {
                self.update_assignment_expectation_from_snapshot(&event.entity_id, snap);
            }
            self.rearm_default_actor_from_snapshot(&event.entity_id, snap);
            if let Some(ref triggered) = stop {
                report.external_stops.push(triggered.clone());
            }
            self.record_conflict(report, buffered_mut, mapped_stage, reason, stop, detail);
            return Ok(());
        }

        match self.handle_inbound_event_locked(event, false, true).await? {
            InboundSyncOutcome::SuppressedEcho { .. } => {
                report.inbound_echoes_suppressed =
                    report.inbound_echoes_suppressed.saturating_add(1);
            }
            InboundSyncOutcome::Applied { external_stop, .. } => {
                report.inbound_applied = report.inbound_applied.saturating_add(1);
                if let Some(stop) = external_stop {
                    report.external_stops.push(stop);
                }
            }
            InboundSyncOutcome::IgnoredUnmappedState {
                external_stop: Some(stop),
                ..
            }
            | InboundSyncOutcome::RemoteIssueDeleted {
                external_stop: Some(stop),
                ..
            } => {
                report.external_stops.push(stop);
            }
            _ => {}
        }
        Ok(())
    }

    fn record_conflict(
        &self,
        report: &mut ReconciliationReport,
        mutation: &BufferedOutboundMutation,
        external_stage: Option<TicketStage>,
        reason: OutageConflictReason,
        external_stop: Option<ExternalStopTriggered>,
        detail: String,
    ) {
        self.notify(SyncNotification::OutageConflictDetected {
            org_id: mutation.org_id.clone(),
            ticket_id: mutation.ticket_id.clone(),
            linear_issue_id: mutation.linear_issue_id.clone(),
            buffered_target: mutation.target_stage,
            external_stage,
            reason: detail,
        });
        report.conflicts.push(OutageConflict {
            ticket_id: mutation.ticket_id.clone(),
            linear_issue_id: mutation.linear_issue_id.clone(),
            buffered_target: mutation.target_stage,
            external_stage,
            reason,
            external_stop,
        });
    }

    async fn maybe_trigger_outage_in_progress_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        linear_issue_id: &str,
        expected_prior_stage: Option<TicketStage>,
        external_stage: TicketStage,
        linear_state_id: &str,
    ) -> Result<Option<ExternalStopTriggered>, LinearBidirectionalError> {
        if expected_prior_stage != Some(TicketStage::InProgress)
            || external_stage == TicketStage::InProgress
            || !self.store.has_active_execution(org_id, ticket_id).await?
        {
            return Ok(None);
        }
        let triggered = self
            .trigger_ticket_stop(
                org_id,
                ticket_id,
                linear_issue_id,
                ExternalStopReason::StageMovedOutOfInProgress {
                    previous: TicketStage::InProgress,
                    observed: external_stage,
                    linear_state_id: linear_state_id.to_string(),
                },
            )
            .await?;
        Ok(Some(triggered))
    }
}

fn build_synthetic_issue_event(
    remote: &super::graphql::LinearIssueSnapshot,
) -> NormalizedLinearEvent {
    NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            &remote.id,
            remote.updated_at,
        ),
        resource: ResourceKind::Issue,
        action: "update".to_string(),
        entity_id: remote.id.clone(),
        created_at: None,
        updated_at: remote.updated_at,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::CatchUpQuery,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(remote.to_event_snapshot()),
        comment: None,
        agent_session: None,
    }
}
