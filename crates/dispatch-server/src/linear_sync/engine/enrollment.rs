//! Startup rehydration, team enrollment, and inbound routing bindings.

use chrono::{DateTime, Utc};
use dispatch_core::{OrgId, TeamId};

use crate::db::DbError;
use crate::linear_sync::graphql::LinearGraphqlClient;
use crate::linear_sync::mapping::{
    TeamMappingOverrides, TeamMappingSummary, prepare_team_mappings,
};
use crate::linear_sync::store::{SyncStore, TeamBindingRecord};
use crate::linear_sync::{LinearBidirectionalError, SyncHealth, SyncNotification};

use super::timestamps::advance_watermark;
use super::types::LinearSyncEngine;

/// Summary returned by
/// [`LinearSyncEngine::rehydrate_from_store`](super::types::LinearSyncEngine::rehydrate_from_store)
/// on startup.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RehydrationSummary {
    pub team_bindings_loaded: usize,
    pub outage_mutations_loaded: usize,
    pub watermark_loaded: Option<DateTime<Utc>>,
}

impl<G, S> LinearSyncEngine<G, S>
where
    G: LinearGraphqlClient,
    S: SyncStore,
{
    /// Rehydrates persisted team bindings, issue watermark, and buffered outage outbox entries from
    /// [`SyncStore`](crate::linear_sync::store::SyncStore) on startup. If any buffered outage
    /// mutations remain, health starts in
    /// [`SyncHealth::Degraded`](crate::linear_sync::SyncHealth::Degraded) until
    /// [`Self::reconcile_after_reconnect`] flushes them.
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

    /// Enrolls a Linear team by validating binding uniqueness and mapping overrides, provisioning
    /// (or detecting) its dedicated `Blocked` state, mapping all 6 canonical stages, atomically
    /// persisting mappings and team binding via
    /// [`SyncStore::save_team_enrollment`](crate::linear_sync::store::SyncStore::save_team_enrollment),
    /// and binding `linear_team_id -> (org_id, team_id)` for inbound event routing.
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
}
