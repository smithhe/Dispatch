//! Kanban board ticket list queries, filtering, and ticket detail inspection.

use std::collections::{HashMap, HashSet};

use dispatch_core::{
    ReviewGate, ReviewGateBlockReason, ReviewGateDecision, RuntimeKind, StopScope, TicketId,
    TicketStage,
};

use crate::db::{PersistedStopControls, TicketRecord};
use crate::owner::OwnerError;
use crate::owner::types::{
    OwnerTicketDetailResponse, OwnerTicketSummary, ReviewGateStatusKind, StageCount,
    TicketExecutionItem, TicketListQuery, TicketListResponse, TicketPendingQuestionItem,
    TicketReviewGateItem, TicketStopControlItem,
};

use super::core::OwnerService;
use super::helpers::{
    empty_stage_counts, normalize_optional_search_filter, parse_optional_agent_id,
    parse_optional_product_id, parse_optional_project_id, ticket_matches_query,
};

impl OwnerService {
    /// `GET /api/v1/tickets`
    pub async fn list_tickets(
        &self,
        query: TicketListQuery,
    ) -> Result<TicketListResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(query.org_id.as_deref()).await? else {
            return Ok(TicketListResponse {
                org_id: None,
                tickets: Vec::new(),
                stage_counts: empty_stage_counts(),
                total: 0,
            });
        };

        let product_filter = parse_optional_product_id(query.product_id.as_deref())?;
        let project_filter = parse_optional_project_id(query.project_id.as_deref())?;
        let agent_filter = parse_optional_agent_id(query.agent_id.as_deref())?;
        let text_filter = normalize_optional_search_filter(query.q.as_deref())?;
        let blocked_only = query.blocked_only.unwrap_or(false);
        let include_completed =
            query.include_completed.unwrap_or(false) || project_filter.is_some();

        let all_tickets = self.backend.list_tickets_for_org(&org_id).await?;
        let ctx = self.load_ticket_enrichment(&org_id, &all_tickets).await?;

        let mut filtered: Vec<OwnerTicketSummary> = all_tickets
            .iter()
            .filter(|ticket| {
                if !include_completed && !ctx.active_project_ids.contains(&ticket.project_id) {
                    return false;
                }
                if let Some(ref product_id) = product_filter
                    && &ticket.product_id != product_id
                {
                    return false;
                }
                if let Some(ref project_id) = project_filter
                    && &ticket.project_id != project_id
                {
                    return false;
                }
                if let Some(stage) = query.stage
                    && ticket.workflow.stage() != stage
                {
                    return false;
                }
                if blocked_only && ticket.workflow.stage() != TicketStage::Blocked {
                    return false;
                }
                if let Some(ref agent_id) = agent_filter
                    && ticket.assigned_agent_id.as_ref() != Some(agent_id)
                {
                    return false;
                }
                if let Some(kind) = query.kind
                    && ticket.workflow.kind() != kind
                {
                    return false;
                }
                if let Some(ref needle) = text_filter
                    && !ticket_matches_query(ticket, needle)
                {
                    return false;
                }
                true
            })
            .map(|t| ctx.summarize(t))
            .collect();

        // Keep deterministic ordering: newest updated first, then ID.
        filtered.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| a.id.cmp(&b.id))
        });

        let stage_counts = compute_summary_stage_counts(&filtered);
        let total = filtered.len() as u64;

        Ok(TicketListResponse {
            org_id: Some(org_id),
            tickets: filtered,
            stage_counts,
            total,
        })
    }

    /// `GET /api/v1/tickets/{ticket_id}`
    pub async fn get_ticket_detail(
        &self,
        requested_org_id: Option<&str>,
        ticket_id: &TicketId,
    ) -> Result<OwnerTicketDetailResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("ticket not found"));
        };

        let ticket = self
            .backend
            .get_ticket(&org_id, ticket_id)
            .await?
            .ok_or(OwnerError::NotFound("ticket not found"))?;

        let all_tickets = self.backend.list_tickets_for_org(&org_id).await?;
        let ctx = self.load_ticket_enrichment(&org_id, &all_tickets).await?;

        let executions_raw = self
            .backend
            .list_execution_runs_for_ticket(&org_id, ticket_id)
            .await?;
        let questions_raw = self
            .backend
            .list_questions_for_ticket(&org_id, ticket_id)
            .await?;
        let gates_raw = self
            .backend
            .list_review_gates_for_ticket(&org_id, ticket_id)
            .await?;
        let children_raw = self.backend.list_child_tickets(&org_id, ticket_id).await?;

        let executions: Vec<TicketExecutionItem> = executions_raw
            .into_iter()
            .map(|run| {
                let agent = ctx.agent_by_id.get(run.record.agent_id());
                TicketExecutionItem {
                    execution_id: run.record.execution_id().clone(),
                    agent_id: run.record.agent_id().clone(),
                    agent_name: agent
                        .map(|a| a.name().to_string())
                        .unwrap_or_else(|| run.record.agent_id().as_str().to_string()),
                    runtime: agent.map(|a| a.runtime()).unwrap_or(RuntimeKind::Codex),
                    outcome: run.record.outcome(),
                    stop_requested: run.record.stop_requested(),
                    hold_reason: run.record.hold_reason().map(str::to_string),
                    reconciliation_note: run.record.reconciliation_note().map(str::to_string),
                    started_at: run.started_at,
                    updated_at: run.updated_at,
                    finished_at: run.finished_at,
                }
            })
            .collect();

        let pending_questions: Vec<TicketPendingQuestionItem> = questions_raw
            .into_iter()
            .map(|q| TicketPendingQuestionItem {
                id: q.id,
                decision_card_id: q.decision_card_id,
                asked_by: q.asked_by,
                question: q.question,
                options: q.options,
                status: q.status.into(),
                answer: q.answer,
                answered_by: q.answered_by,
                created_at: q.created_at,
            })
            .collect();

        let review_gates: Vec<TicketReviewGateItem> =
            gates_raw.iter().map(summarize_review_gate).collect();

        let stop_controls = collect_effective_stop_controls(&ticket, &all_tickets, &ctx.stops);
        let child_tickets: Vec<OwnerTicketSummary> =
            children_raw.iter().map(|c| ctx.summarize(c)).collect();

        Ok(OwnerTicketDetailResponse {
            ticket: ctx.summarize(&ticket),
            executions,
            pending_questions,
            review_gates,
            stop_controls,
            child_tickets,
        })
    }
}

fn compute_summary_stage_counts(tickets: &[OwnerTicketSummary]) -> Vec<StageCount> {
    let mut counts: HashMap<TicketStage, u64> = HashMap::new();
    for t in tickets {
        *counts.entry(t.stage).or_default() += 1;
    }
    TicketStage::ALL
        .into_iter()
        .map(|stage| StageCount {
            stage,
            count: counts.get(&stage).copied().unwrap_or(0),
        })
        .collect()
}

fn collect_effective_stop_controls(
    ticket: &TicketRecord,
    all_tickets: &[TicketRecord],
    stops: &PersistedStopControls,
) -> Vec<TicketStopControlItem> {
    let mut out = Vec::new();
    for (project_id, ctrl) in &stops.projects {
        if project_id == &ticket.project_id {
            out.push(TicketStopControlItem {
                scope: StopScope::Project,
                target_id: project_id.as_str().to_string(),
                reason: ctrl.reason().to_string(),
            });
        }
    }

    let parent_map: HashMap<&TicketId, &TicketId> = all_tickets
        .iter()
        .filter_map(|t| t.parent_ticket_id.as_ref().map(|p| (&t.id, p)))
        .collect();
    let mut chain = HashSet::new();
    chain.insert(&ticket.id);
    let mut cursor = ticket.parent_ticket_id.as_ref();
    while let Some(ancestor) = cursor {
        if !chain.insert(ancestor) {
            break;
        }
        cursor = parent_map.get(ancestor).copied();
    }

    for (stopped_id, ctrl) in &stops.tickets {
        if chain.contains(stopped_id) {
            out.push(TicketStopControlItem {
                scope: StopScope::Ticket,
                target_id: stopped_id.as_str().to_string(),
                reason: ctrl.reason().to_string(),
            });
        }
    }
    out
}

fn summarize_review_gate(gate: &ReviewGate) -> TicketReviewGateItem {
    let decision = gate.evaluate();
    let status = match decision {
        ReviewGateDecision::Unlocked { .. } => ReviewGateStatusKind::Approved,
        ReviewGateDecision::Locked { ref reasons, .. } => {
            if reasons
                .iter()
                .any(|r| matches!(r, ReviewGateBlockReason::ChangesRequested { .. }))
            {
                ReviewGateStatusKind::ChangesRequested
            } else {
                ReviewGateStatusKind::PendingApprovals
            }
        }
    };
    TicketReviewGateItem {
        repository: gate.pr().repository().as_str().to_string(),
        pr_number: gate.pr().number(),
        author: gate.author().to_string(),
        head_sha: gate.head_sha().clone(),
        head_generation: gate.head_generation(),
        required_approvals: gate.policy().required_approvals(),
        current_approvals: gate.active_approvers_for_head().len() as u64,
        block_on_request_changes: gate.policy().block_on_request_changes(),
        status,
    }
}
