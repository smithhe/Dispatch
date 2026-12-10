//! Post-outage catch-up reconciliation and conflict-checked outbound buffer flushing.

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use dispatch_core::{OrgId, StopControl, StopScope, TicketId, TicketStage};
use serde::{Deserialize, Serialize};

use crate::linear_subscriptions::{EventSource, NormalizedLinearEvent, ResourceKind};

use super::engine::{InboundSyncOutcome, LinearSyncEngine, advance_watermark};
use super::graphql::{LinearGraphqlClient, UpdateLinearIssueInput};
use super::store::SyncStore;
use super::{
    ExternalStopReason, ExternalStopTriggered, LinearBidirectionalError, SyncHealth,
    SyncNotification,
};

/// Describes a conflict discovered during reconnect reconciliation where Linear changed externally
/// while Dispatch had a buffered outbound mutation for the same ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutageConflict {
    pub ticket_id: TicketId,
    pub linear_issue_id: String,
    pub buffered_target: TicketStage,
    pub external_stage: TicketStage,
    pub external_stop: Option<ExternalStopTriggered>,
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
}

impl<G, S> LinearSyncEngine<G, S>
where
    G: LinearGraphqlClient,
    S: SyncStore,
{
    /// Reconciles missed inbound updates via catch-up query and flushes buffered outbound
    /// mutations (re-checking for external conflicts) before transitioning back to
    /// [`SyncHealth::Healthy`].
    pub async fn reconcile_after_reconnect(
        &self,
        since_override: Option<DateTime<Utc>>,
    ) -> Result<ReconciliationReport, LinearBidirectionalError> {
        self.transition_health(
            SyncHealth::Reconciling,
            "Linear reconnected; starting catch-up and outbound reconciliation".to_string(),
        );

        let catchup_since = {
            let state = self.state.lock().expect("lock sync state");
            let base = since_override
                .or(state.last_issue_watermark)
                .unwrap_or_else(Utc::now);
            let overlap = ChronoDuration::from_std(self.config.catchup_overlap)
                .unwrap_or_else(|_| ChronoDuration::zero());
            base - overlap
        };

        let catchup_events = match self
            .graphql
            .fetch_catchup_issues(
                catchup_since,
                self.config.catchup_limit_per_resource,
                self.config.catchup_max_pages_per_resource,
            )
            .await
        {
            Ok(events) => events,
            Err(err) => {
                if err.is_transient_transport_error() {
                    self.transition_health(
                        SyncHealth::Degraded,
                        format!("reconnect catch-up failed: {err}"),
                    );
                }
                return Err(err);
            }
        };

        let mut report = ReconciliationReport {
            catchup_events_fetched: catchup_events.len(),
            ..Default::default()
        };

        for event in &catchup_events {
            self.reconcile_catchup_event(event, &mut report).await?;
        }

        // Drain remaining buffered outbound mutations and flush while checking for external outage
        // conflicts against remote issue state.
        let buffered = self
            .state
            .lock()
            .expect("lock sync state")
            .outage_queue
            .drain_all();

        let mut iter = buffered.into_iter();
        while let Some(mutation) = iter.next() {
            let remote_issue = match self.graphql.get_issue(&mutation.linear_issue_id).await {
                Ok(issue) => issue,
                Err(err) if err.is_transient_transport_error() => {
                    let mut remaining = vec![mutation];
                    remaining.extend(iter);
                    self.state
                        .lock()
                        .expect("lock sync state")
                        .outage_queue
                        .requeue_front(remaining);
                    self.transition_health(
                        SyncHealth::Degraded,
                        format!("transient failure checking remote issue during flush: {err}"),
                    );
                    return Err(err);
                }
                Err(err) => return Err(err),
            };

            if let Some(remote) = remote_issue {
                if remote.state_id.as_deref() == Some(mutation.target_linear_state_id.as_str()) {
                    report.outbound_already_converged =
                        report.outbound_already_converged.saturating_add(1);
                    continue;
                }
                if let Some(ref remote_state_id) = remote.state_id
                    && let Some(remote_mapping) = self
                        .store
                        .find_mapping_by_linear_state(
                            &mutation.org_id,
                            &mutation.team_id,
                            remote_state_id,
                        )
                        .await?
                {
                    let external_changed = mutation
                        .expected_prior_stage
                        .is_some_and(|expected| remote_mapping.stage != expected);
                    if external_changed {
                        let synthetic_event = NormalizedLinearEvent {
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
                        };
                        let mut stop_result =
                            match self.handle_inbound_event(&synthetic_event).await? {
                                InboundSyncOutcome::Applied { external_stop, .. } => external_stop,
                                _ => None,
                            };
                        if stop_result.is_none() {
                            stop_result = self
                                .maybe_trigger_outage_in_progress_stop(
                                    &mutation.org_id,
                                    &mutation.ticket_id,
                                    &mutation.linear_issue_id,
                                    mutation.expected_prior_stage,
                                    remote_mapping.stage,
                                    remote_state_id,
                                )
                                .await?;
                        }
                        if let Some(ref stop) = stop_result {
                            report.external_stops.push(stop.clone());
                        }
                        self.notify(SyncNotification::OutageConflictDetected {
                            org_id: mutation.org_id.clone(),
                            ticket_id: mutation.ticket_id.clone(),
                            linear_issue_id: mutation.linear_issue_id.clone(),
                            buffered_target: mutation.target_stage,
                            external_stage: remote_mapping.stage,
                        });
                        report.conflicts.push(OutageConflict {
                            ticket_id: mutation.ticket_id,
                            linear_issue_id: mutation.linear_issue_id,
                            buffered_target: mutation.target_stage,
                            external_stage: remote_mapping.stage,
                            external_stop: stop_result,
                        });
                        continue;
                    }
                }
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
                    let mut state = self.state.lock().expect("lock sync state");
                    state
                        .echo_cache
                        .confirm(&mutation.linear_issue_id, echo_seq, res.updated_at);
                    if let Some(ts) = res.updated_at {
                        advance_watermark(&mut state.last_issue_watermark, ts);
                    }
                    report.outbound_flushed = report.outbound_flushed.saturating_add(1);
                }
                Err(err) if err.is_transient_transport_error() => {
                    let mut remaining = vec![mutation];
                    remaining.extend(iter);
                    {
                        let mut state = self.state.lock().expect("lock sync state");
                        state
                            .echo_cache
                            .cancel(&remaining[0].linear_issue_id, echo_seq);
                        state.outage_queue.requeue_front(remaining);
                    }
                    self.transition_health(
                        SyncHealth::Degraded,
                        format!("transient failure flushing buffered mutation: {err}"),
                    );
                    return Err(err);
                }
                Err(err) => {
                    self.state
                        .lock()
                        .expect("lock sync state")
                        .echo_cache
                        .cancel(&mutation.linear_issue_id, echo_seq);
                    return Err(err);
                }
            }
        }

        self.transition_health(
            SyncHealth::Healthy,
            "Linear catch-up and outbound reconciliation complete".to_string(),
        );
        Ok(report)
    }

    async fn reconcile_catchup_event(
        &self,
        event: &NormalizedLinearEvent,
        report: &mut ReconciliationReport,
    ) -> Result<(), LinearBidirectionalError> {
        let buffered_match = if event.resource == ResourceKind::Issue {
            self.state
                .lock()
                .expect("lock sync state")
                .outage_queue
                .find_by_linear_issue_id(&event.entity_id)
                .cloned()
        } else {
            None
        };

        if let Some(ref buffered_mut) = buffered_match
            && let Some(ref snap) = event.issue
            && let Some(ref state_id) = snap.state_id
        {
            let reassignment = self.detect_assignment_change(&event.entity_id, snap);
            let mapped_stage = self
                .store
                .find_mapping_by_linear_state(&buffered_mut.org_id, &buffered_mut.team_id, state_id)
                .await?
                .map(|m| m.stage);

            if reassignment.is_none() {
                if mapped_stage == buffered_mut.expected_prior_stage {
                    // Pre-outage state caught in overlap window: wait for buffered flush.
                    return Ok(());
                }
                if mapped_stage == Some(buffered_mut.target_stage) {
                    self.state
                        .lock()
                        .expect("lock sync state")
                        .outage_queue
                        .remove_by_linear_issue_id(&event.entity_id);
                    report.outbound_already_converged =
                        report.outbound_already_converged.saturating_add(1);
                    return Ok(());
                }
            }

            // Genuine external conflict during outage: drop buffered write so Linear wins.
            self.state
                .lock()
                .expect("lock sync state")
                .outage_queue
                .remove_by_linear_issue_id(&event.entity_id);

            let mut stop = match self.handle_inbound_event(event).await? {
                InboundSyncOutcome::Applied { external_stop, .. } => {
                    report.inbound_applied = report.inbound_applied.saturating_add(1);
                    external_stop
                }
                InboundSyncOutcome::SuppressedEcho { .. } => {
                    report.inbound_echoes_suppressed =
                        report.inbound_echoes_suppressed.saturating_add(1);
                    None
                }
                _ => None,
            };

            if let Some(external_stage) = mapped_stage {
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
                if let Some(ref triggered) = stop {
                    report.external_stops.push(triggered.clone());
                }
                self.notify(SyncNotification::OutageConflictDetected {
                    org_id: buffered_mut.org_id.clone(),
                    ticket_id: buffered_mut.ticket_id.clone(),
                    linear_issue_id: buffered_mut.linear_issue_id.clone(),
                    buffered_target: buffered_mut.target_stage,
                    external_stage,
                });
                report.conflicts.push(OutageConflict {
                    ticket_id: buffered_mut.ticket_id.clone(),
                    linear_issue_id: buffered_mut.linear_issue_id.clone(),
                    buffered_target: buffered_mut.target_stage,
                    external_stage,
                    external_stop: stop,
                });
            }
            return Ok(());
        }

        match self.handle_inbound_event(event).await? {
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
            _ => {}
        }
        Ok(())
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
        let reason = ExternalStopReason::StageMovedOutOfInProgress {
            previous: TicketStage::InProgress,
            observed: external_stage,
            linear_state_id: linear_state_id.to_string(),
        };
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
        Ok(Some(triggered))
    }
}
