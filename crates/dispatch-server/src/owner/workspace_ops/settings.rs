//! Owner workspace settings inspection and Linear team status mapping updates.

use std::collections::{HashMap, HashSet};

use dispatch_core::{TeamId, TicketStage};

use crate::db::LinearTeamStatusMapping;
use crate::writing::WritingPipeline;

use super::super::OwnerError;
use super::super::service::{OwnerService, validate_non_empty_bounded};
use super::super::types::{
    GuardrailDefaultsSummary, LinearStageMappingEntry, OidcSettingsSummary, OwnerSettingsResponse,
    TeamLinearMappingsItem, UpdateLinearMappingsRequest, WritingPipelineStatusSummary,
};

const MAX_LINEAR_FIELD_LEN: usize = 128;

impl OwnerService {
    /// `GET /api/v1/settings`
    pub async fn get_settings(
        &self,
        writing_pipeline: Option<&WritingPipeline>,
        requested_org_id: Option<&str>,
    ) -> Result<OwnerSettingsResponse, OwnerError> {
        let org = self.resolve_org(requested_org_id).await?;
        let oidc = OidcSettingsSummary {
            configured: self.config.oidc.is_configured(),
            issuer_configured: self
                .config
                .oidc
                .issuer_url
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty()),
            desktop_redirect_configured: !self.config.oidc.desktop_redirect_uri.trim().is_empty(),
            allowed_web_origins: self.config.web_origins.clone(),
        };
        let guardrail_defaults = GuardrailDefaultsSummary {
            execution_guardrails: self.config.execution_guardrails,
            project_guardrails: self.config.project_guardrails,
            object_store_backend: self.config.object_store.backend,
            log_retention_days: self.config.object_store.log_retention_days,
        };
        let writing_status = match writing_pipeline {
            Some(pipeline) => WritingPipelineStatusSummary {
                enabled: pipeline.config().enabled,
                configured: pipeline.config().enabled
                    && pipeline.init_error().is_none()
                    && !pipeline.stage_names().is_empty(),
                stages: pipeline
                    .stage_names()
                    .into_iter()
                    .map(str::to_string)
                    .collect(),
                fallback_tag: pipeline.config().fallback_tag.clone(),
                degraded_reason: pipeline.init_error().map(str::to_string),
            },
            None => WritingPipelineStatusSummary {
                enabled: false,
                configured: false,
                stages: Vec::new(),
                fallback_tag: crate::writing::config::DEFAULT_FALLBACK_TAG.to_string(),
                degraded_reason: None,
            },
        };

        let Some((org_id, org_name)) = org else {
            return Ok(OwnerSettingsResponse {
                org_id: None,
                org_name: None,
                oidc,
                guardrail_defaults,
                writing_pipeline: writing_status,
                linear_team_mappings: Vec::new(),
            });
        };

        let teams = self.backend.list_teams_for_org(&org_id).await?;
        let mappings = self.backend.list_linear_mappings_for_org(&org_id).await?;
        let mut by_team: HashMap<TeamId, Vec<LinearStageMappingEntry>> = HashMap::new();
        for m in mappings {
            by_team
                .entry(m.team_id)
                .or_default()
                .push(LinearStageMappingEntry {
                    stage: m.stage,
                    linear_state_id: m.linear_state_id,
                    linear_state_name: m.linear_state_name,
                    linear_state_type: m.linear_state_type,
                });
        }
        for entries in by_team.values_mut() {
            entries.sort_by_key(|e| stage_sort_rank(e.stage));
        }

        let linear_team_mappings = teams
            .into_iter()
            .map(|team| {
                let team_id = team.id().clone();
                TeamLinearMappingsItem {
                    team_name: team.name().to_string(),
                    team_key: team.key().to_string(),
                    mappings: by_team.remove(&team_id).unwrap_or_default(),
                    team_id,
                }
            })
            .collect();

        Ok(OwnerSettingsResponse {
            org_id: Some(org_id),
            org_name: Some(org_name),
            oidc,
            guardrail_defaults,
            writing_pipeline: writing_status,
            linear_team_mappings,
        })
    }

    /// `PATCH /api/v1/settings/linear-mappings/{team_id}`
    pub async fn update_linear_mappings(
        &self,
        requested_org_id: Option<&str>,
        team_id: &TeamId,
        req: UpdateLinearMappingsRequest,
    ) -> Result<TeamLinearMappingsItem, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("team not found"));
        };

        let teams = self.backend.list_teams_for_org(&org_id).await?;
        let team = teams
            .into_iter()
            .find(|t| t.id() == team_id)
            .ok_or(OwnerError::NotFound("team not found in organization"))?;

        let mut seen_stages = HashSet::new();
        let mut seen_state_ids = HashSet::new();
        let mut validated = Vec::with_capacity(req.mappings.len());

        for entry in req.mappings {
            if !seen_stages.insert(entry.stage) {
                return Err(OwnerError::BadRequest(
                    "duplicate canonical stage in linear mappings",
                ));
            }
            let state_id = validate_non_empty_bounded(
                &entry.linear_state_id,
                MAX_LINEAR_FIELD_LEN,
                "linear_state_id must not be empty",
                "linear_state_id exceeds maximum length",
            )?;
            let state_name = validate_non_empty_bounded(
                &entry.linear_state_name,
                MAX_LINEAR_FIELD_LEN,
                "linear_state_name must not be empty",
                "linear_state_name exceeds maximum length",
            )?;
            let state_type = validate_non_empty_bounded(
                &entry.linear_state_type,
                MAX_LINEAR_FIELD_LEN,
                "linear_state_type must not be empty",
                "linear_state_type exceeds maximum length",
            )?;
            if state_id.bytes().any(|b| b.is_ascii_control())
                || state_name.bytes().any(|b| b.is_ascii_control())
                || state_type.bytes().any(|b| b.is_ascii_control())
            {
                return Err(OwnerError::BadRequest(
                    "linear mapping fields must not contain ASCII control characters",
                ));
            }
            if !seen_state_ids.insert(state_id.clone()) {
                return Err(OwnerError::BadRequest(
                    "duplicate linear_state_id in linear mappings",
                ));
            }
            validated.push(LinearTeamStatusMapping {
                org_id: org_id.clone(),
                team_id: team_id.clone(),
                stage: entry.stage,
                linear_state_id: state_id,
                linear_state_name: state_name,
                linear_state_type: state_type,
            });
        }

        validated.sort_by_key(|m| stage_sort_rank(m.stage));
        self.backend
            .replace_linear_mappings_for_team(&org_id, team_id, &validated)
            .await?;

        Ok(TeamLinearMappingsItem {
            team_id: team_id.clone(),
            team_name: team.name().to_string(),
            team_key: team.key().to_string(),
            mappings: validated
                .into_iter()
                .map(|m| LinearStageMappingEntry {
                    stage: m.stage,
                    linear_state_id: m.linear_state_id,
                    linear_state_name: m.linear_state_name,
                    linear_state_type: m.linear_state_type,
                })
                .collect(),
        })
    }
}

const fn stage_sort_rank(stage: TicketStage) -> u8 {
    match stage {
        TicketStage::Backlog => 0,
        TicketStage::Ready => 1,
        TicketStage::InProgress => 2,
        TicketStage::Blocked => 3,
        TicketStage::InReview => 4,
        TicketStage::Done => 5,
    }
}
