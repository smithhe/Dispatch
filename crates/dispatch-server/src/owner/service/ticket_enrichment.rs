//! Ticket enrichment context loading and summary projection for board and detail views.

use std::collections::{HashMap, HashSet};

use dispatch_core::{Agent, AgentId, ExecutionOutcome, OrgId, ProductId, ProjectId, TicketId};

use crate::db::{PendingQuestionStatus, PersistedStopControls, ProjectStatus, TicketRecord};
use crate::owner::OwnerError;
use crate::owner::types::OwnerTicketSummary;

use super::core::OwnerService;

impl OwnerService {
    pub(super) async fn summarize_single_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<OwnerTicketSummary, OwnerError> {
        let ticket = self
            .backend
            .get_ticket(org_id, ticket_id)
            .await?
            .ok_or(OwnerError::NotFound("ticket not found"))?;
        let all_tickets = self.backend.list_tickets_for_org(org_id).await?;
        let ctx = self.load_ticket_enrichment(org_id, &all_tickets).await?;
        Ok(ctx.summarize(&ticket))
    }

    pub(super) async fn load_ticket_enrichment(
        &self,
        org_id: &OrgId,
        all_tickets: &[TicketRecord],
    ) -> Result<TicketEnrichmentContext, OwnerError> {
        let agents = self.backend.list_agents_for_org(org_id).await?;
        let products = self.backend.list_products_for_org(org_id).await?;
        let projects = self.backend.list_projects_for_org(org_id).await?;
        let executions = self
            .backend
            .list_active_execution_runs_for_org(org_id)
            .await?;
        let stops = self.backend.list_stop_controls(org_id).await?;
        let pending_questions = self.backend.list_pending_questions(org_id).await?;

        let agent_by_id: HashMap<AgentId, Agent> =
            agents.into_iter().map(|a| (a.id().clone(), a)).collect();
        let product_name_by_id: HashMap<ProductId, String> = products
            .into_iter()
            .map(|p| (p.product.id().clone(), p.product.name().to_string()))
            .collect();
        let active_project_ids: HashSet<ProjectId> = projects
            .iter()
            .filter(|g| matches!(g.status, ProjectStatus::Active | ProjectStatus::Paused))
            .map(|g| g.id.clone())
            .collect();
        let project_title_by_id: HashMap<ProjectId, String> =
            projects.into_iter().map(|g| (g.id, g.title)).collect();
        let mut active_outcome_by_ticket: HashMap<TicketId, ExecutionOutcome> = HashMap::new();
        for run in &executions {
            if run.record.outcome().holds_ownership_lock() {
                active_outcome_by_ticket
                    .entry(run.record.ticket_id().clone())
                    .or_insert(run.record.outcome());
            }
        }
        let mut pending_question_count_by_ticket: HashMap<TicketId, u64> = HashMap::new();
        for q in &pending_questions {
            if q.status == PendingQuestionStatus::Pending
                && let Some(ref tid) = q.ticket_id
            {
                *pending_question_count_by_ticket
                    .entry(tid.clone())
                    .or_default() += 1;
            }
        }
        let mut child_count_by_ticket: HashMap<TicketId, u64> = HashMap::new();
        let mut parent_by_ticket: HashMap<TicketId, TicketId> = HashMap::new();
        for t in all_tickets {
            if let Some(ref parent_id) = t.parent_ticket_id {
                *child_count_by_ticket.entry(parent_id.clone()).or_default() += 1;
                parent_by_ticket.insert(t.id.clone(), parent_id.clone());
            }
        }
        let stopped_projects: HashSet<ProjectId> =
            stops.projects.iter().map(|(id, _)| id.clone()).collect();
        let stopped_tickets: HashSet<TicketId> =
            stops.tickets.iter().map(|(id, _)| id.clone()).collect();

        Ok(TicketEnrichmentContext {
            agent_by_id,
            product_name_by_id,
            active_project_ids,
            project_title_by_id,
            active_outcome_by_ticket,
            pending_question_count_by_ticket,
            child_count_by_ticket,
            parent_by_ticket,
            stopped_projects,
            stopped_tickets,
            stops,
        })
    }
}

pub(super) struct TicketEnrichmentContext {
    pub(super) agent_by_id: HashMap<AgentId, Agent>,
    product_name_by_id: HashMap<ProductId, String>,
    pub(super) active_project_ids: HashSet<ProjectId>,
    project_title_by_id: HashMap<ProjectId, String>,
    active_outcome_by_ticket: HashMap<TicketId, ExecutionOutcome>,
    pending_question_count_by_ticket: HashMap<TicketId, u64>,
    child_count_by_ticket: HashMap<TicketId, u64>,
    parent_by_ticket: HashMap<TicketId, TicketId>,
    stopped_projects: HashSet<ProjectId>,
    stopped_tickets: HashSet<TicketId>,
    pub(super) stops: PersistedStopControls,
}

impl TicketEnrichmentContext {
    fn is_ticket_stopped(&self, ticket: &TicketRecord) -> bool {
        if self.stopped_projects.contains(&ticket.project_id)
            || self.stopped_tickets.contains(&ticket.id)
        {
            return true;
        }
        let mut visited = HashSet::new();
        visited.insert(ticket.id.clone());
        let mut cursor = ticket.parent_ticket_id.clone();
        while let Some(ancestor) = cursor {
            if !visited.insert(ancestor.clone()) {
                break;
            }
            if self.stopped_tickets.contains(&ancestor) {
                return true;
            }
            cursor = self.parent_by_ticket.get(&ancestor).cloned();
        }
        false
    }

    pub(super) fn summarize(&self, ticket: &TicketRecord) -> OwnerTicketSummary {
        let agent = ticket
            .assigned_agent_id
            .as_ref()
            .and_then(|id| self.agent_by_id.get(id));

        OwnerTicketSummary {
            id: ticket.id.clone(),
            org_id: ticket.org_id.clone(),
            product_id: ticket.product_id.clone(),
            product_name: self.product_name_by_id.get(&ticket.product_id).cloned(),
            project_id: ticket.project_id.clone(),
            project_title: self.project_title_by_id.get(&ticket.project_id).cloned(),
            parent_ticket_id: ticket.parent_ticket_id.clone(),
            assigned_agent_id: ticket.assigned_agent_id.clone(),
            assigned_agent_name: agent.map(|a| a.name().to_string()),
            assigned_agent_runtime: agent.map(|a| a.runtime()),
            linear_issue_id: ticket.linear_issue_id.clone(),
            title: ticket.title.clone(),
            description: ticket.description.clone(),
            kind: ticket.workflow.kind(),
            stage: ticket.workflow.stage(),
            blocker: ticket.workflow.blocker().cloned(),
            stopped: self.is_ticket_stopped(ticket),
            active_execution_outcome: self.active_outcome_by_ticket.get(&ticket.id).copied(),
            pending_question_count: self
                .pending_question_count_by_ticket
                .get(&ticket.id)
                .copied()
                .unwrap_or(0),
            child_ticket_count: self
                .child_count_by_ticket
                .get(&ticket.id)
                .copied()
                .unwrap_or(0),
            created_at: ticket.created_at,
            updated_at: ticket.updated_at,
        }
    }
}
