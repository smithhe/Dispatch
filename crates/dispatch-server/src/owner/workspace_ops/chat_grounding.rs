//! Org- and scope-grounded persona and workspace context assembly for Agent Chat.

use std::collections::HashMap;

use dispatch_core::{ChatScopeKind, OrgId, ProductId, TeamId, TicketStage};

use crate::db::{ProjectRecord, ProjectStatus, TicketRecord};

use super::super::OwnerError;
use super::super::ai::{AgentChatPersona, WorkspaceAiService};
use super::super::backend::{AgentChatSessionRecord, OwnerBackend};
use super::super::service::OwnerService;
use super::shared::{MAX_AI_CONTEXT_BYTES, MAX_AI_CONTEXT_REPOS, truncate_utf8_bytes};

const MAX_AGENT_CHAT_CONTEXT_PROJECTS: usize = 12;
const MAX_AGENT_CHAT_CONTEXT_TICKETS: usize = 10;

impl OwnerService {
    pub(in crate::owner) async fn build_agent_chat_grounding(
        backend: &dyn OwnerBackend,
        ai_service: &WorkspaceAiService,
        org_id: &OrgId,
        org_name: &str,
        session: &AgentChatSessionRecord,
    ) -> Result<(AgentChatPersona, String), OwnerError> {
        let agents = backend.list_agents_for_org(org_id).await?;
        let teams = backend.list_teams_for_org(org_id).await?;
        let agent_meta = backend.list_agent_metadata_for_org(org_id).await?;

        let agent = agents
            .iter()
            .find(|a| a.id() == &session.agent_id)
            .ok_or(OwnerError::NotFound("agent not found in organization"))?;
        let meta = agent_meta.get(agent.id());
        let team_name = teams
            .iter()
            .find(|t| t.id() == agent.team_id())
            .map(|t| t.name().to_string());
        let reports_to_name = agent.reports_to().and_then(|mgr_id| {
            agents
                .iter()
                .find(|a| a.id() == mgr_id)
                .map(|a| a.name().to_string())
        });

        let mut context_lines = Vec::new();
        context_lines.push(format!("Organization: {org_name} ({})", org_id.as_str()));
        context_lines.push(format!(
            "Target Agent: {} (id={}, role='{}', runtime={}, status={:?})",
            agent.name(),
            agent.id(),
            agent.role(),
            crate::db::runtime_kind_to_str(agent.runtime()),
            agent.status()
        ));
        if let Some(ref t_name) = team_name {
            context_lines.push(format!("Agent Team: {t_name}"));
        }
        if let Some(ref mgr) = reports_to_name {
            context_lines.push(format!("Agent Reports To: {mgr}"));
        }
        if let Some(host_id) = agent.host_id() {
            context_lines.push(format!("Agent Host: {host_id}"));
        }
        if let Some(p) = meta.and_then(|m| m.profile.as_deref()) {
            context_lines.push(format!("Agent Profile: {p}"));
        }

        // Inject compact allowed-contacts summary so agents know who they can reach via
        // `list_reachable_agents` / `open_agent_room` without leaking out-of-topology agents.
        if let Ok(Some(org_obj)) = backend.get_organization(org_id).await
            && let Ok(roster) =
                super::super::comms_engine::build_org_roster_from_parts(&org_obj, &teams, &agents)
            && let Ok(contacts) = roster.reachable_agents_for(agent.id())
            && !contacts.is_empty()
        {
            const MAX_GROUNDED_CONTACTS: usize = 12;
            let team_name_lookup: HashMap<&TeamId, &str> =
                teams.iter().map(|t| (t.id(), t.name())).collect();
            let formatted: Vec<String> = contacts
                .iter()
                .take(MAX_GROUNDED_CONTACTS)
                .map(|c| {
                    let t_name = team_name_lookup
                        .get(c.team_id())
                        .copied()
                        .unwrap_or_else(|| c.team_id().as_str());
                    let lead_tag = if roster.is_team_lead(c.id()) {
                        " [Team Lead]"
                    } else {
                        ""
                    };
                    format!(
                        "{} ({}, {}, {}{})",
                        c.name(),
                        c.id(),
                        c.role(),
                        t_name,
                        lead_tag
                    )
                })
                .collect();
            let extra = contacts.len().saturating_sub(MAX_GROUNDED_CONTACTS);
            let suffix = if extra > 0 {
                format!(" (+{extra} more via list_reachable_agents)")
            } else {
                String::new()
            };
            context_lines.push(format!(
                "Allowed Agent Contacts (use list_reachable_agents / open_agent_room for read-only multi-agent rooms): {}{}",
                formatted.join("; "),
                suffix
            ));
        }

        let scope_label = match session.scope_kind {
            ChatScopeKind::Workspace => {
                let products = backend.list_products_for_org(org_id).await?;
                let projects = backend.list_projects_for_org(org_id).await?;
                let tickets = backend.list_tickets_for_org(org_id).await?;
                let pending_cards = backend.list_pending_decision_cards(org_id).await?;
                let blocked_count = tickets
                    .iter()
                    .filter(|t| t.workflow.stage() == TicketStage::Blocked)
                    .count();
                context_lines.push(format!(
                    "Workspace Overview: {} products, {} projects, {} tickets ({} blocked), {} agents, {} pending inbox decisions.",
                    products.len(),
                    projects.len(),
                    tickets.len(),
                    blocked_count,
                    agents.len(),
                    pending_cards.len()
                ));
                format!("Workspace ({org_name})")
            }
            ChatScopeKind::Product => {
                let mut label = "Product".to_string();
                if let Some(ref product_id) = session.product_id {
                    Self::append_product_grounding_lines(
                        backend,
                        ai_service,
                        org_id,
                        product_id,
                        None,
                        &mut context_lines,
                        &mut label,
                    )
                    .await?;
                }
                label
            }
            ChatScopeKind::Project => {
                let mut label = "Project".to_string();
                let mut loaded_tickets: Option<Vec<TicketRecord>> = None;
                // Place the most specific scoped entity (Project) FIRST so 8 KiB context
                // truncation preserves the active project details over broader product rollups.
                if let Some(ref project_id) = session.project_id
                    && let Some(project) = backend.get_project(org_id, project_id).await?
                {
                    label = format!("Project: {} ({})", project.title, project.id);
                    context_lines.push(format!(
                        "Scoped Project {} ('{}', status={:?}, active_secs={}, attempts={}, review_rounds={})",
                        project.id,
                        project.title,
                        project.status,
                        project.usage.active_secs,
                        project.usage.attempts,
                        project.usage.review_rounds
                    ));
                    if !project.description.trim().is_empty() {
                        let (safe_desc, _) = ai_service.redact_text(&project.description);
                        let snippet: String = safe_desc.chars().take(600).collect();
                        context_lines.push(format!("Project Description: {snippet}"));
                    }
                    let tickets = backend.list_tickets_for_org(org_id).await?;
                    let project_tickets: Vec<&TicketRecord> = tickets
                        .iter()
                        .filter(|t| &t.project_id == project_id)
                        .collect();
                    let blocked = project_tickets
                        .iter()
                        .filter(|t| t.workflow.stage() == TicketStage::Blocked)
                        .count();
                    let in_progress = project_tickets
                        .iter()
                        .filter(|t| t.workflow.stage() == TicketStage::InProgress)
                        .count();
                    let done = project_tickets
                        .iter()
                        .filter(|t| t.workflow.stage() == TicketStage::Done)
                        .count();
                    context_lines.push(format!(
                        "Project Ticket Rollup: {} total ({} in_progress, {} blocked, {} done)",
                        project_tickets.len(),
                        in_progress,
                        blocked,
                        done
                    ));
                    for tkt in project_tickets.iter().take(MAX_AGENT_CHAT_CONTEXT_TICKETS) {
                        context_lines.push(format!(
                            "- Ticket {} [{}]: {}",
                            tkt.id,
                            tkt.workflow.stage().as_str(),
                            tkt.title
                        ));
                    }
                    loaded_tickets = Some(tickets);
                }
                if let Some(ref product_id) = session.product_id {
                    let mut prod_label = String::new();
                    Self::append_product_grounding_lines(
                        backend,
                        ai_service,
                        org_id,
                        product_id,
                        loaded_tickets.as_deref(),
                        &mut context_lines,
                        &mut prod_label,
                    )
                    .await?;
                }
                label
            }
            ChatScopeKind::Ticket => {
                let mut label = "Ticket".to_string();
                // Place most specific entity first: Ticket -> Project -> Product.
                if let Some(ref ticket_id) = session.ticket_id
                    && let Some(ticket) = backend.get_ticket(org_id, ticket_id).await?
                {
                    label = format!("Ticket: {} ({})", ticket.title, ticket.id);
                    context_lines.push(format!(
                        "Scoped Ticket {} ('{}', stage={}, kind={:?})",
                        ticket.id,
                        ticket.title,
                        ticket.workflow.stage().as_str(),
                        ticket.workflow.kind()
                    ));
                    if let Some(blocker) = ticket.workflow.blocker() {
                        context_lines.push(format!(
                            "Ticket Blocker: reason='{}', owner='{}', next_action='{}', prior_stage='{}'",
                            blocker.reason,
                            blocker.owner,
                            blocker.next_action,
                            blocker.prior_stage.as_str()
                        ));
                    }
                    if !ticket.description.trim().is_empty() {
                        let (safe_desc, _) = ai_service.redact_text(&ticket.description);
                        let snippet: String = safe_desc.chars().take(600).collect();
                        context_lines.push(format!("Ticket Description: {snippet}"));
                    }
                }
                if let Some(ref project_id) = session.project_id
                    && let Some(project) = backend.get_project(org_id, project_id).await?
                {
                    context_lines.push(format!(
                        "Scoped Project {} ('{}', status={:?})",
                        project.id, project.title, project.status
                    ));
                }
                if let Some(ref product_id) = session.product_id {
                    let mut prod_label = String::new();
                    Self::append_product_grounding_lines(
                        backend,
                        ai_service,
                        org_id,
                        product_id,
                        None,
                        &mut context_lines,
                        &mut prod_label,
                    )
                    .await?;
                }
                label
            }
        };

        let persona = AgentChatPersona {
            agent_id: agent.id().as_str().to_string(),
            name: agent.name().to_string(),
            role: agent.role().to_string(),
            runtime: crate::db::runtime_kind_to_str(agent.runtime()).to_string(),
            model: meta.and_then(|m| m.model.clone()),
            profile: meta.and_then(|m| m.profile.clone()),
            team_name,
            reports_to_name,
            scope_label,
        };
        let (safe_context_joined, _) = ai_service.redact_text(&context_lines.join("\n"));
        let grounded_context = truncate_utf8_bytes(&safe_context_joined, MAX_AI_CONTEXT_BYTES);
        Ok((persona, grounded_context))
    }

    async fn append_product_grounding_lines(
        backend: &dyn OwnerBackend,
        ai_service: &WorkspaceAiService,
        org_id: &OrgId,
        product_id: &ProductId,
        preloaded_tickets: Option<&[TicketRecord]>,
        context_lines: &mut Vec<String>,
        scope_label: &mut String,
    ) -> Result<(), OwnerError> {
        let product_record = backend.get_product(org_id, product_id).await?;
        let policy = backend.get_product_policy(org_id, product_id).await?;
        let projects = backend.list_projects_for_org(org_id).await?;
        let owned_tickets;
        let tickets: &[TicketRecord] = match preloaded_tickets {
            Some(existing) => existing,
            None => {
                owned_tickets = backend.list_tickets_for_org(org_id).await?;
                &owned_tickets
            }
        };

        let repos_summary = match policy {
            Some(ref p) => {
                let all_repos = p.scope.repositories();
                let mut repos: Vec<String> = all_repos
                    .iter()
                    .take(MAX_AI_CONTEXT_REPOS)
                    .map(|r| r.as_str().to_string())
                    .collect();
                if all_repos.len() > MAX_AI_CONTEXT_REPOS {
                    repos.push(format!(
                        "... (+{} more)",
                        all_repos.len() - MAX_AI_CONTEXT_REPOS
                    ));
                }
                repos.join(", ")
            }
            None => String::new(),
        };

        if let Some(ref rec) = product_record {
            let prod = &rec.product;
            *scope_label = format!("Product: {} ({})", prod.name(), prod.slug());
            context_lines.push(format!(
                "Scoped Product {} ('{}', slug='{}', status='{}'): linked_repositories=[{}]",
                prod.id(),
                prod.name(),
                prod.slug(),
                prod.status().as_str(),
                repos_summary
            ));
            if !prod.description().trim().is_empty() {
                let (safe_desc, _) = ai_service.redact_text(prod.description());
                let snippet: String = safe_desc.chars().take(600).collect();
                context_lines.push(format!("Product Description: {snippet}"));
            }
        } else {
            *scope_label = format!("Product ({product_id})");
            context_lines.push(format!(
                "Scoped Product {product_id}: linked_repositories=[{repos_summary}]"
            ));
        }

        let product_projects: Vec<&ProjectRecord> = projects
            .iter()
            .filter(|p| &p.product_id == product_id)
            .collect();
        let active_projects = product_projects
            .iter()
            .filter(|p| p.status == ProjectStatus::Active)
            .count();
        context_lines.push(format!(
            "Product Projects: {} total ({} active)",
            product_projects.len(),
            active_projects
        ));
        for proj in product_projects
            .iter()
            .take(MAX_AGENT_CHAT_CONTEXT_PROJECTS)
        {
            context_lines.push(format!(
                "- Project {} [{:?}]: {}",
                proj.id, proj.status, proj.title
            ));
        }

        let product_tickets: Vec<&TicketRecord> = tickets
            .iter()
            .filter(|t| &t.product_id == product_id)
            .collect();
        let in_progress = product_tickets
            .iter()
            .filter(|t| t.workflow.stage() == TicketStage::InProgress)
            .count();
        let blocked = product_tickets
            .iter()
            .filter(|t| t.workflow.stage() == TicketStage::Blocked)
            .count();
        let in_review = product_tickets
            .iter()
            .filter(|t| t.workflow.stage() == TicketStage::InReview)
            .count();
        let done = product_tickets
            .iter()
            .filter(|t| t.workflow.stage() == TicketStage::Done)
            .count();
        context_lines.push(format!(
            "Product Tickets: {} total ({} in_progress, {} blocked, {} in_review, {} done)",
            product_tickets.len(),
            in_progress,
            blocked,
            in_review,
            done
        ));
        for tkt in product_tickets
            .iter()
            .filter(|t| t.workflow.stage() == TicketStage::Blocked)
            .take(MAX_AGENT_CHAT_CONTEXT_TICKETS)
        {
            context_lines.push(format!("- Blocked Ticket {}: {}", tkt.id, tkt.title));
        }
        Ok(())
    }
}
