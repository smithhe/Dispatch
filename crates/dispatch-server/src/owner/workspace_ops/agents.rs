//! Owner workspace Agents & Teams management and worker token rotation operations.

use std::collections::HashMap;

use chrono::Utc;
use dispatch_core::{Agent, AgentId, AgentStatus, TeamId};

use crate::auth::{AuthError, AuthService};

use super::super::OwnerError;
use super::super::backend::AgentConfigMutation;
use super::super::service::{OwnerService, generate_random_hex_id, validate_non_empty_bounded};
use super::super::types::{
    ActiveExecutionSummary, AgentPresenceState, AgentWorkerTokenMetadata, AgentsTeamsResponse,
    CreateAgentRequest, OwnerAgentDetail, OwnerTeamItem, RotateAgentTokenRequest,
    RotateAgentTokenResponse, UpdateAgentConfigRequest,
};
use super::shared::MAX_SHORT_LABEL_LEN;

impl OwnerService {
    /// `GET /api/v1/agents`
    pub async fn list_agents_and_teams(
        &self,
        auth: &AuthService,
        requested_org_id: Option<&str>,
    ) -> Result<AgentsTeamsResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Ok(AgentsTeamsResponse {
                org_id: None,
                teams: Vec::new(),
                agents: Vec::new(),
            });
        };

        let teams_raw = self.backend.list_teams_for_org(&org_id).await?;
        let agents_raw = self.backend.list_agents_for_org(&org_id).await?;
        let meta_map = self.backend.list_agent_metadata_for_org(&org_id).await?;
        let executions = self
            .backend
            .list_active_execution_runs_for_org(&org_id)
            .await?;
        let tickets = self.backend.list_tickets_for_org(&org_id).await?;

        let team_name_by_id: HashMap<&TeamId, &str> =
            teams_raw.iter().map(|t| (t.id(), t.name())).collect();
        let ticket_title_by_id: HashMap<&dispatch_core::TicketId, &str> =
            tickets.iter().map(|t| (&t.id, t.title.as_str())).collect();

        let mut agent_count_by_team: HashMap<&TeamId, u64> = HashMap::new();
        let mut direct_reports_by_manager: HashMap<&AgentId, Vec<AgentId>> = HashMap::new();
        for agent in &agents_raw {
            *agent_count_by_team.entry(agent.team_id()).or_default() += 1;
            if let Some(manager_id) = agent.reports_to() {
                direct_reports_by_manager
                    .entry(manager_id)
                    .or_default()
                    .push(agent.id().clone());
            }
        }
        for reports in direct_reports_by_manager.values_mut() {
            reports.sort();
        }

        let mut active_run_by_agent: HashMap<&AgentId, &crate::db::ExecutionRunRecord> =
            HashMap::new();
        for run in &executions {
            if run.record.outcome().holds_ownership_lock() {
                active_run_by_agent
                    .entry(run.record.agent_id())
                    .or_insert(run);
            }
        }

        let live_activities = self
            .collect_live_activities(&org_id, &agents_raw, &executions, &tickets)
            .await?;

        let now = Utc::now();
        let mut agents = Vec::with_capacity(agents_raw.len());
        for agent in &agents_raw {
            let active_run = active_run_by_agent.get(agent.id()).copied();
            let active_activity = live_activities.primary_by_agent.get(agent.id()).cloned();
            let presence = match (agent.status(), active_activity.as_ref()) {
                (_, Some(_)) => AgentPresenceState::Busy,
                (AgentStatus::Active, None) => AgentPresenceState::Idle,
                (AgentStatus::Paused | AgentStatus::Disabled, None) => AgentPresenceState::Offline,
            };
            let active_execution = active_run.map(|run| ActiveExecutionSummary {
                execution_id: run.record.execution_id().clone(),
                ticket_id: run.record.ticket_id().clone(),
                ticket_title: ticket_title_by_id
                    .get(run.record.ticket_id())
                    .copied()
                    .unwrap_or_else(|| run.record.ticket_id().as_str())
                    .to_string(),
                project_id: run.record.project_id().clone(),
                agent_id: agent.id().clone(),
                agent_name: agent.name().to_string(),
                runtime: agent.runtime(),
                outcome: run.record.outcome(),
                stop_requested: run.record.stop_requested(),
                hold_reason: run.record.hold_reason().map(str::to_string),
                started_at: run.started_at,
            });
            let meta = meta_map.get(agent.id());
            let last_heartbeat_at = active_run
                .map(|r| r.updated_at)
                .or_else(|| active_activity.as_ref().map(|a| a.started_at))
                .or_else(|| meta.and_then(|m| m.updated_at));

            let token_records = auth
                .list_worker_tokens_for_agent(&org_id, agent.id())
                .await
                .map_err(|_| OwnerError::Internal)?;
            let tokens: Vec<AgentWorkerTokenMetadata> = token_records
                .into_iter()
                .map(|tok| {
                    let active = tok.is_active_at(now);
                    AgentWorkerTokenMetadata {
                        token_id: tok.token_id,
                        label: tok.label,
                        created_at: tok.created_at,
                        expires_at: tok.expires_at,
                        revoked_at: tok.revoked_at,
                        active,
                    }
                })
                .collect();

            agents.push(OwnerAgentDetail {
                id: agent.id().clone(),
                org_id: agent.org_id().clone(),
                team_id: agent.team_id().clone(),
                team_name: team_name_by_id
                    .get(agent.team_id())
                    .copied()
                    .unwrap_or_else(|| agent.team_id().as_str())
                    .to_string(),
                name: agent.name().to_string(),
                role: agent.role().to_string(),
                runtime: agent.runtime(),
                host_id: Some(
                    agent
                        .host_id()
                        .cloned()
                        .unwrap_or_else(dispatch_core::HostId::local),
                ),
                host_name: None,
                host_kind: None,
                host_status: None,
                harness_auth_status: None,
                harness_account_hint: None,
                reports_to: agent.reports_to().cloned(),
                direct_report_ids: direct_reports_by_manager
                    .get(agent.id())
                    .cloned()
                    .unwrap_or_default(),
                status: agent.status().into(),
                chat_autonomy_mode: agent.chat_autonomy_mode(),
                presence,
                model: meta.and_then(|m| m.model.clone()),
                profile: meta.and_then(|m| m.profile.clone()),
                active_execution,
                active_activity,
                last_heartbeat_at,
                credential_grants: agent.credential_grants().iter().cloned().collect(),
                execution_permissions: agent.execution_permissions().iter().copied().collect(),
                tokens,
            });
        }

        let teams: Vec<OwnerTeamItem> = teams_raw
            .iter()
            .map(|t| OwnerTeamItem {
                id: t.id().clone(),
                org_id: t.org_id().clone(),
                name: t.name().to_string(),
                key: t.key().to_string(),
                lead_agent_id: t.lead_agent_id().cloned(),
                agent_count: agent_count_by_team.get(t.id()).copied().unwrap_or(0),
            })
            .collect();

        Ok(AgentsTeamsResponse {
            org_id: Some(org_id),
            teams,
            agents,
        })
    }

    /// `POST /api/v1/agents`
    pub async fn create_agent(
        &self,
        auth: &AuthService,
        req: CreateAgentRequest,
    ) -> Result<OwnerAgentDetail, OwnerError> {
        let org_id = self.resolve_required_org(req.org_id.as_ref()).await?;

        let name = validate_non_empty_bounded(
            &req.name,
            MAX_SHORT_LABEL_LEN,
            "name must not be empty",
            "name exceeds maximum length",
        )?;
        if name.bytes().any(|b| b.is_ascii_control()) {
            return Err(OwnerError::BadRequest(
                "name must not contain control characters",
            ));
        }

        let role = validate_non_empty_bounded(
            &req.role,
            MAX_SHORT_LABEL_LEN,
            "role must not be empty",
            "role exceeds maximum length",
        )?;
        if role.bytes().any(|b| b.is_ascii_control()) {
            return Err(OwnerError::BadRequest(
                "role must not contain control characters",
            ));
        }

        let model = match req.model {
            Some(raw) => {
                let trimmed = validate_non_empty_bounded(
                    &raw,
                    crate::hosts::MAX_MODEL_ID_LEN,
                    "model must not be empty",
                    "model exceeds maximum length",
                )?;
                if trimmed.bytes().any(|b| b.is_ascii_control()) {
                    return Err(OwnerError::BadRequest(
                        "model must not contain control characters",
                    ));
                }
                if let Err(msg) = crate::hosts::validate_parameterized_model_params(&trimmed) {
                    return Err(OwnerError::BadRequest(msg));
                }
                Some(trimmed)
            }
            None => None,
        };
        let profile = match req.profile {
            Some(raw) => {
                let trimmed = validate_non_empty_bounded(
                    &raw,
                    MAX_SHORT_LABEL_LEN,
                    "profile must not be empty",
                    "profile exceeds maximum length",
                )?;
                if trimmed.bytes().any(|b| b.is_ascii_control()) {
                    return Err(OwnerError::BadRequest(
                        "profile must not contain control characters",
                    ));
                }
                Some(trimmed)
            }
            None => None,
        };

        let agent_id =
            AgentId::new(generate_random_hex_id("agent_")?).map_err(|_| OwnerError::Internal)?;
        super::super::validate_runtime_chat_autonomy(req.runtime_kind, req.chat_autonomy_mode)?;
        let assigned_host_id = req.host_id.unwrap_or_else(dispatch_core::HostId::local);
        let mut agent = Agent::new_with_host(
            agent_id.clone(),
            org_id.clone(),
            req.team_id,
            name,
            role,
            req.runtime_kind,
            assigned_host_id,
        )
        .map_err(|_| OwnerError::BadRequest("invalid agent attributes"))?
        .with_chat_autonomy_mode(req.chat_autonomy_mode);

        if let Some(manager_id) = req.reports_to {
            agent = agent
                .with_manager(manager_id)
                .map_err(|_| OwnerError::BadRequest("invalid reports_to manager"))?;
        }

        self.backend
            .create_agent(&agent, model.as_deref(), profile.as_deref())
            .await?;

        let full = self
            .list_agents_and_teams(auth, Some(org_id.as_str()))
            .await?;
        full.agents
            .into_iter()
            .find(|a| a.id == agent_id)
            .ok_or(OwnerError::Internal)
    }

    /// `PATCH /api/v1/agents/{agent_id}`
    pub async fn update_agent_config(
        &self,
        auth: &AuthService,
        requested_org_id: Option<&str>,
        agent_id: &AgentId,
        req: UpdateAgentConfigRequest,
    ) -> Result<OwnerAgentDetail, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("agent not found"));
        };

        if req.clear_host_id && req.host_id.is_some() {
            return Err(OwnerError::BadRequest(
                "cannot set both host_id and clear_host_id",
            ));
        }
        if req.clear_reports_to && req.reports_to.is_some() {
            return Err(OwnerError::BadRequest(
                "cannot set both reports_to and clear_reports_to",
            ));
        }
        if req.clear_model && req.model.is_some() {
            return Err(OwnerError::BadRequest(
                "cannot set both model and clear_model",
            ));
        }
        if req.clear_profile && req.profile.is_some() {
            return Err(OwnerError::BadRequest(
                "cannot set both profile and clear_profile",
            ));
        }

        let name_update = if let Some(raw) = req.name {
            let trimmed = validate_non_empty_bounded(
                &raw,
                MAX_SHORT_LABEL_LEN,
                "name must not be empty",
                "name exceeds maximum length",
            )?;
            if trimmed.bytes().any(|b| b.is_ascii_control()) {
                return Err(OwnerError::BadRequest(
                    "name must not contain control characters",
                ));
            }
            Some(trimmed)
        } else {
            None
        };

        let role_update = if let Some(raw) = req.role {
            let trimmed = validate_non_empty_bounded(
                &raw,
                MAX_SHORT_LABEL_LEN,
                "role must not be empty",
                "role exceeds maximum length",
            )?;
            if trimmed.bytes().any(|b| b.is_ascii_control()) {
                return Err(OwnerError::BadRequest(
                    "role must not contain control characters",
                ));
            }
            Some(trimmed)
        } else {
            None
        };

        let model_update = if req.clear_model {
            Some(None)
        } else if let Some(raw) = req.model {
            let trimmed = validate_non_empty_bounded(
                &raw,
                crate::hosts::MAX_MODEL_ID_LEN,
                "model must not be empty",
                "model exceeds maximum length",
            )?;
            if trimmed.bytes().any(|b| b.is_ascii_control()) {
                return Err(OwnerError::BadRequest(
                    "model must not contain control characters",
                ));
            }
            if let Err(msg) = crate::hosts::validate_parameterized_model_params(&trimmed) {
                return Err(OwnerError::BadRequest(msg));
            }
            Some(Some(trimmed))
        } else {
            None
        };

        let profile_update = if req.clear_profile {
            Some(None)
        } else if let Some(raw) = req.profile {
            let trimmed = validate_non_empty_bounded(
                &raw,
                MAX_SHORT_LABEL_LEN,
                "profile must not be empty",
                "profile exceeds maximum length",
            )?;
            if trimmed.bytes().any(|b| b.is_ascii_control()) {
                return Err(OwnerError::BadRequest(
                    "profile must not contain control characters",
                ));
            }
            Some(Some(trimmed))
        } else {
            None
        };

        let host_update = if req.clear_host_id {
            Some(None)
        } else {
            req.host_id.map(Some)
        };
        let reports_to_update = if req.clear_reports_to {
            Some(None)
        } else {
            req.reports_to.map(Some)
        };

        let mutation = AgentConfigMutation {
            name: name_update,
            role: role_update,
            team_id: req.team_id,
            runtime_kind: req.runtime_kind,
            host_id: host_update,
            reports_to: reports_to_update,
            status: req.availability.map(Into::into),
            model: model_update,
            profile: profile_update,
            chat_autonomy_mode: req.chat_autonomy_mode,
        };

        let updated = self
            .backend
            .mutate_agent_config(&org_id, agent_id, &mutation)
            .await?;
        if !updated {
            return Err(OwnerError::NotFound("agent not found"));
        }

        let full = self
            .list_agents_and_teams(auth, Some(org_id.as_str()))
            .await?;
        full.agents
            .into_iter()
            .find(|a| &a.id == agent_id)
            .ok_or(OwnerError::NotFound("agent not found"))
    }

    /// `PATCH /api/v1/teams/{team_id}`
    pub async fn update_team(
        &self,
        requested_org_id: Option<&str>,
        team_id: &TeamId,
        req: super::super::comms_types::UpdateTeamRequest,
    ) -> Result<OwnerTeamItem, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("team not found"));
        };
        if req.clear_lead_agent_id && req.lead_agent_id.is_some() {
            return Err(OwnerError::BadRequest(
                "cannot set both lead_agent_id and clear_lead_agent_id",
            ));
        }
        let name_update = if let Some(raw) = req.name {
            let trimmed = validate_non_empty_bounded(
                &raw,
                MAX_SHORT_LABEL_LEN,
                "team name must not be empty",
                "team name exceeds maximum length",
            )?;
            if trimmed.bytes().any(|b| b.is_ascii_control()) {
                return Err(OwnerError::BadRequest(
                    "team name must not contain control characters",
                ));
            }
            Some(trimmed)
        } else {
            None
        };
        let lead_update = if req.clear_lead_agent_id {
            Some(None)
        } else {
            req.lead_agent_id.map(Some)
        };
        let mutation = super::super::backend::TeamMutation {
            name: name_update,
            lead_agent_id: lead_update,
        };
        let Some(updated) = self
            .backend
            .mutate_team(&org_id, team_id, &mutation)
            .await?
        else {
            return Err(OwnerError::NotFound("team not found"));
        };
        let agents = self.backend.list_agents_for_org(&org_id).await?;
        let agent_count = agents.iter().filter(|a| a.team_id() == team_id).count() as u64;
        Ok(OwnerTeamItem {
            id: updated.id().clone(),
            org_id: updated.org_id().clone(),
            name: updated.name().to_string(),
            key: updated.key().to_string(),
            lead_agent_id: updated.lead_agent_id().cloned(),
            agent_count,
        })
    }

    /// `POST /api/v1/agents/{agent_id}/tokens/rotate`
    pub async fn rotate_agent_token(
        &self,
        auth: &AuthService,
        requested_org_id: Option<&str>,
        agent_id: &AgentId,
        req: RotateAgentTokenRequest,
    ) -> Result<RotateAgentTokenResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("agent not found"));
        };

        let Some(_agent) = self.backend.get_agent(&org_id, agent_id).await? else {
            return Err(OwnerError::NotFound("agent not found"));
        };

        let (revoked_count, issued) = auth
            .rotate_worker_token_for_agent(
                org_id.clone(),
                agent_id.clone(),
                req.label,
                req.ttl_secs,
            )
            .await
            .map_err(|err| match err {
                AuthError::BadRequest => {
                    OwnerError::BadRequest("invalid worker token rotation parameters")
                }
                _ => OwnerError::Internal,
            })?;

        Ok(RotateAgentTokenResponse {
            org_id,
            agent_id: agent_id.clone(),
            revoked_count,
            token_id: issued.record.token_id,
            label: issued.record.label,
            bearer_token: issued.bearer_token.expose().to_string(),
            token_type: "Bearer".to_string(),
            created_at: issued.record.created_at,
            expires_at: issued.record.expires_at,
        })
    }
}
