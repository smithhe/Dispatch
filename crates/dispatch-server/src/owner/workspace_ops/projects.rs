//! Owner workspace Project listing, creation, scope derivation, and stop/resume controls.

use std::collections::HashMap;

use chrono::Utc;
use dispatch_core::{
    PolicyScope, ProductId, ProductPolicy, ProjectId, ProjectScope, ProjectUsage, RepoIdentifier,
    StopControl, StopScope, TicketStage,
};

use crate::db::{ProjectRecord, ProjectStatus};

use super::super::OwnerError;
use super::super::backend::effective_project_guardrails;
use super::super::service::{
    OwnerService, generate_random_hex_id, parse_optional_product_id, validate_non_empty_bounded,
};
use super::super::types::{
    CreateProjectRequest, OwnerProjectDetail, PolicyScopeSummary, ProjectListQuery,
    ProjectListResponse, ResumeProjectResponse, StopProjectRequest, StopProjectResponse,
};
use super::shared::MAX_TITLE_LEN;

const MAX_DESCRIPTION_LEN: usize = 16_384;
const MAX_STOP_REASON_LEN: usize = 512;

impl OwnerService {
    /// `GET /api/v1/projects`
    pub async fn list_projects(
        &self,
        query: ProjectListQuery,
    ) -> Result<ProjectListResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(query.org_id.as_deref()).await? else {
            return Ok(ProjectListResponse {
                org_id: None,
                projects: Vec::new(),
            });
        };

        let product_filter = parse_optional_product_id(query.product_id.as_deref())?;
        let products = self.backend.list_products_for_org(&org_id).await?;
        let projects = self.backend.list_projects_for_org(&org_id).await?;
        let policies = self.backend.list_product_policies_for_org(&org_id).await?;
        let project_scopes = self.backend.list_project_scopes_for_org(&org_id).await?;
        let project_guardrails_map = self
            .backend
            .list_project_guardrails_for_org(&org_id)
            .await?;
        let tickets = self.backend.list_tickets_for_org(&org_id).await?;
        let stops = self.backend.list_stop_controls(&org_id).await?;

        let product_name_by_id: HashMap<&ProductId, &str> = products
            .iter()
            .map(|p| (p.product.id(), p.product.name()))
            .collect();
        let policy_by_product: HashMap<&ProductId, &ProductPolicy> =
            policies.iter().map(|p| (&p.product_id, p)).collect();
        let stop_by_project: HashMap<&ProjectId, &StopControl> =
            stops.projects.iter().map(|(id, ctrl)| (id, ctrl)).collect();

        let mut ticket_stats: HashMap<&ProjectId, (u64, u64, u64, u64)> = HashMap::new();
        for t in &tickets {
            let entry = ticket_stats.entry(&t.project_id).or_default();
            entry.0 += 1;
            match t.workflow.stage() {
                TicketStage::Done => entry.1 += 1,
                TicketStage::Blocked => entry.2 += 1,
                TicketStage::InProgress => entry.3 += 1,
                TicketStage::Backlog | TicketStage::Ready | TicketStage::InReview => {}
            }
        }

        let mut out = Vec::new();
        for project in &projects {
            if let Some(ref pid) = product_filter
                && &project.product_id != pid
            {
                continue;
            }
            let status: super::super::types::OwnerProjectStatus = project.status.into();
            if let Some(status_filter) = query.status
                && status != status_filter
            {
                continue;
            }

            let product_policy = policy_by_product.get(&project.product_id).copied();
            let product_ceiling = product_policy
                .map(|p| p.project_guardrails)
                .unwrap_or(self.config.project_guardrails);
            let guardrails = effective_project_guardrails(
                project_guardrails_map.get(&project.id).copied(),
                product_ceiling,
            );
            let guardrail_status = guardrails
                .evaluate(project.usage)
                .map_err(|_| OwnerError::Internal)?;

            let scope = match project_scopes.get(&project.id) {
                Some(gs) => scope_to_summary(gs.scope(), false),
                None => match product_policy {
                    Some(pp) => scope_to_summary(&pp.scope, true),
                    None => PolicyScopeSummary {
                        allowed_repositories: Vec::new(),
                        allowed_environments: Vec::new(),
                        allowed_actions: Vec::new(),
                        inherited_from_product: true,
                    },
                },
            };

            let (total_tickets, done_tickets, blocked_tickets, in_progress_tickets) =
                ticket_stats.get(&project.id).copied().unwrap_or_default();
            let stop = stop_by_project.get(&project.id).copied();

            out.push(OwnerProjectDetail {
                id: project.id.clone(),
                org_id: project.org_id.clone(),
                product_id: project.product_id.clone(),
                product_name: product_name_by_id
                    .get(&project.product_id)
                    .map(|name| (*name).to_string()),
                title: project.title.clone(),
                description: project.description.clone(),
                status,
                scope,
                usage: project.usage,
                guardrails,
                guardrail_status,
                total_tickets,
                done_tickets,
                blocked_tickets,
                in_progress_tickets,
                stopped: stop.is_some(),
                stop_reason: stop.map(|s| s.reason().to_string()),
                created_at: project.created_at,
                updated_at: project.updated_at,
            });
        }

        Ok(ProjectListResponse {
            org_id: Some(org_id),
            projects: out,
        })
    }

    /// `POST /api/v1/projects`
    pub async fn create_project(
        &self,
        req: CreateProjectRequest,
    ) -> Result<OwnerProjectDetail, OwnerError> {
        let org_id = self.resolve_required_org(req.org_id.as_ref()).await?;

        let title = validate_non_empty_bounded(
            &req.title,
            MAX_TITLE_LEN,
            "project title must not be empty",
            "project title exceeds maximum length",
        )?;
        let description = match req.description {
            Some(raw) => {
                if raw.len() > MAX_DESCRIPTION_LEN {
                    return Err(OwnerError::BadRequest(
                        "project description exceeds maximum length",
                    ));
                }
                raw
            }
            None => String::new(),
        };

        let product_record = self
            .backend
            .get_product(&org_id, &req.product_id)
            .await?
            .ok_or(OwnerError::NotFound("product not found in organization"))?;
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create projects under an archived product",
            ));
        }

        let product = self
            .backend
            .get_product_policy(&org_id, &req.product_id)
            .await?
            .ok_or(OwnerError::NotFound("product not found in organization"))?;

        if let Some(custom_guardrails) = req.guardrails
            && (custom_guardrails.max_active_secs() > product.project_guardrails.max_active_secs()
                || custom_guardrails.max_attempts() > product.project_guardrails.max_attempts()
                || custom_guardrails.max_review_rounds()
                    > product.project_guardrails.max_review_rounds())
        {
            return Err(OwnerError::BadRequest(
                "project guardrails cannot exceed the parent product's guardrail ceilings",
            ));
        }

        let project_id = ProjectId::new(generate_random_hex_id("project_")?)
            .map_err(|_| OwnerError::Internal)?;

        let has_explicit_scope = req.allowed_repositories.is_some()
            || req.allowed_environments.is_some()
            || req.allowed_actions.is_some();

        let project_scope = if has_explicit_scope {
            let repos: Vec<RepoIdentifier> = match req.allowed_repositories {
                Some(raw_repos) => {
                    let mut parsed = Vec::with_capacity(raw_repos.len());
                    for raw in raw_repos {
                        let repo = RepoIdentifier::parse(raw.trim()).map_err(|_| {
                            OwnerError::BadRequest("invalid repository identifier in project scope")
                        })?;
                        parsed.push(repo);
                    }
                    parsed
                }
                None => product.scope.repositories().iter().cloned().collect(),
            };
            let envs = req
                .allowed_environments
                .unwrap_or_else(|| product.scope.environments().iter().cloned().collect());
            let actions = req
                .allowed_actions
                .unwrap_or_else(|| product.scope.actions().iter().copied().collect());

            let requested_scope = PolicyScope::new(repos, envs, actions)
                .map_err(|_| OwnerError::BadRequest("invalid project policy scope"))?;
            let derived = ProjectScope::derive(project_id.clone(), &product, requested_scope)
                .map_err(|_| OwnerError::BadRequest("project scope cannot widen product policy"))?;
            Some(derived)
        } else {
            None
        };

        let now = Utc::now();
        let project_record = ProjectRecord {
            id: project_id.clone(),
            org_id: org_id.clone(),
            product_id: req.product_id.clone(),
            title,
            description,
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        };

        self.backend
            .create_project_with_scope(&project_record, project_scope.as_ref(), req.guardrails)
            .await?;

        let guardrails = effective_project_guardrails(req.guardrails, product.project_guardrails);
        let guardrail_status = guardrails
            .evaluate(project_record.usage)
            .map_err(|_| OwnerError::Internal)?;
        let scope = match project_scope {
            Some(ref gs) => scope_to_summary(gs.scope(), false),
            None => scope_to_summary(&product.scope, true),
        };

        Ok(OwnerProjectDetail {
            id: project_record.id,
            org_id: project_record.org_id,
            product_id: project_record.product_id,
            product_name: Some(product_record.product.name().to_string()),
            title: project_record.title,
            description: project_record.description,
            status: project_record.status.into(),
            scope,
            usage: project_record.usage,
            guardrails,
            guardrail_status,
            total_tickets: 0,
            done_tickets: 0,
            blocked_tickets: 0,
            in_progress_tickets: 0,
            stopped: false,
            stop_reason: None,
            created_at: project_record.created_at,
            updated_at: project_record.updated_at,
        })
    }

    /// `POST /api/v1/projects/{project_id}/stop`
    pub async fn stop_project(
        &self,
        requested_org_id: Option<&str>,
        project_id: &ProjectId,
        req: StopProjectRequest,
    ) -> Result<StopProjectResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("project not found"));
        };

        let reason = match req.reason.as_deref() {
            Some(raw) => validate_non_empty_bounded(
                raw,
                MAX_STOP_REASON_LEN,
                "stop reason must not be empty",
                "stop reason exceeds maximum length",
            )?,
            None => "Stopped by workspace owner".to_string(),
        };

        let control = StopControl::new(StopScope::Project, reason.clone())
            .map_err(|_| OwnerError::BadRequest("invalid stop reason"))?;
        let mut affected_executions = self
            .backend
            .set_project_stop(&org_id, project_id, &control)
            .await?;

        if let Some(ref supervisor) = self.supervisor {
            match supervisor
                .stop_project(&org_id, project_id, reason.clone())
                .await
            {
                Ok(outcome) => {
                    let sup_affected = (outcome.confirmed_cancelled.len()
                        + outcome.entered_unknown_hold.len()
                        + outcome.already_held_unknown.len())
                        as u64;
                    affected_executions = affected_executions.max(sup_affected);
                }
                Err(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        project_id = %project_id,
                        error = %err,
                        "ExecutionSupervisor::stop_project failed after durable stop persistence"
                    );
                }
            }
        }

        Ok(StopProjectResponse {
            project_id: project_id.clone(),
            scope: StopScope::Project,
            reason,
            affected_executions,
            stopped_at: Utc::now(),
        })
    }

    /// `DELETE /api/v1/projects/{project_id}/stop`
    pub async fn resume_project(
        &self,
        requested_org_id: Option<&str>,
        project_id: &ProjectId,
    ) -> Result<ResumeProjectResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("project not found"));
        };

        let mut resumed = self.backend.clear_project_stop(&org_id, project_id).await?;

        if let Some(ref supervisor) = self.supervisor {
            match supervisor.resume_project(&org_id, project_id).await {
                Ok(cleared) => {
                    resumed = resumed || cleared;
                }
                Err(err) => {
                    let cleared_lock = supervisor.clear_project_stop_lock(project_id).await;
                    resumed = resumed || cleared_lock;
                    tracing::warn!(
                        org_id = %org_id,
                        project_id = %project_id,
                        cleared_lock,
                        error = %err,
                        "ExecutionSupervisor::resume_project store clear failed after durable stop clearance; released in-memory lock"
                    );
                }
            }
        }

        Ok(ResumeProjectResponse {
            project_id: project_id.clone(),
            resumed,
            resumed_at: Utc::now(),
        })
    }
}

fn scope_to_summary(scope: &PolicyScope, inherited: bool) -> PolicyScopeSummary {
    PolicyScopeSummary {
        allowed_repositories: scope
            .repositories()
            .iter()
            .map(|r| r.as_str().to_string())
            .collect(),
        allowed_environments: scope.environments().iter().cloned().collect(),
        allowed_actions: scope.actions().iter().copied().collect(),
        inherited_from_product: inherited,
    }
}
