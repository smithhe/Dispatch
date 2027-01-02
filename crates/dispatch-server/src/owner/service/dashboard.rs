//! Owner workspace dashboard aggregation across agent pulse, projects, stages, and attention items.

use std::collections::{HashMap, HashSet};

use dispatch_core::{
    Agent, AgentId, AgentStatus, ExecutionOutcome, ProductId, ProjectGuardrails, ProjectId,
    RuntimeKind, TicketId, TicketStage,
};

use crate::db::{ExecutionRunRecord, ProjectStatus, TicketRecord};
use crate::owner::OwnerError;
use crate::owner::types::{
    ActiveExecutionSummary, AgentPresenceState, AgentPulseSummary, AttentionItem,
    AttentionItemKind, AttentionSeverity, DashboardAttentionSummary, DashboardProjectSummary,
    DashboardResponse, OwnerAgentSummary, OwnerProductSummary, RuntimePulseSummary, StageCount,
};

use super::core::OwnerService;
use super::helpers::empty_stage_counts;

const MAX_DASHBOARD_ATTENTION_ITEMS: usize = 25;

impl OwnerService {
    /// `GET /api/v1/dashboard`
    pub async fn get_dashboard(
        &self,
        requested_org_id: Option<&str>,
    ) -> Result<DashboardResponse, OwnerError> {
        let Some((org_id, org_name)) = self.resolve_org(requested_org_id).await? else {
            return Ok(empty_dashboard());
        };

        let agents = self.backend.list_agents_for_org(&org_id).await?;
        let product_records = self.backend.list_products_for_org(&org_id).await?;
        let policies = self.backend.list_product_policies_for_org(&org_id).await?;
        let projects = self.backend.list_projects_for_org(&org_id).await?;
        let tickets = self.backend.list_tickets_for_org(&org_id).await?;
        let executions = self
            .backend
            .list_active_execution_runs_for_org(&org_id)
            .await?;
        let stops = self.backend.list_stop_controls(&org_id).await?;
        let decision_cards = self.backend.list_pending_decision_cards(&org_id).await?;
        let pending_questions = self.backend.list_pending_questions(&org_id).await?;
        let pending_agent_questions = self
            .backend
            .list_pending_agent_questions_for_org(&org_id)
            .await?;

        let agent_by_id: HashMap<&AgentId, &Agent> = agents.iter().map(|a| (a.id(), a)).collect();
        let ticket_by_id: HashMap<&TicketId, &TicketRecord> =
            tickets.iter().map(|t| (&t.id, t)).collect();
        let product_by_id: HashMap<&ProductId, &crate::db::ProductRecord> = product_records
            .iter()
            .map(|p| (p.product.id(), p))
            .collect();
        let product_name_by_id: HashMap<&ProductId, &str> = product_records
            .iter()
            .map(|p| (p.product.id(), p.product.name()))
            .collect();
        let policy_by_product: HashMap<&ProductId, &dispatch_core::ProductPolicy> =
            policies.iter().map(|p| (&p.product_id, p)).collect();
        let stopped_project_ids: HashSet<&ProjectId> =
            stops.projects.iter().map(|(id, _)| id).collect();
        let stopped_ticket_ids: HashSet<&TicketId> =
            stops.tickets.iter().map(|(id, _)| id).collect();

        // Active executions (non-terminal runs holding ownership locks).
        let mut active_exec_by_agent: HashMap<&AgentId, &ExecutionRunRecord> = HashMap::new();
        let mut active_executions = Vec::new();
        let mut active_holds = 0u64;

        for run in &executions {
            let outcome = run.record.outcome();
            if outcome.holds_ownership_lock() {
                active_exec_by_agent
                    .entry(run.record.agent_id())
                    .or_insert(run);
                if outcome == ExecutionOutcome::UnknownHold {
                    active_holds += 1;
                }
                let agent = agent_by_id.get(run.record.agent_id()).copied();
                let ticket = ticket_by_id.get(run.record.ticket_id()).copied();
                active_executions.push(ActiveExecutionSummary {
                    execution_id: run.record.execution_id().clone(),
                    ticket_id: run.record.ticket_id().clone(),
                    ticket_title: ticket
                        .map(|t| t.title.clone())
                        .unwrap_or_else(|| run.record.ticket_id().as_str().to_string()),
                    project_id: run.record.project_id().clone(),
                    agent_id: run.record.agent_id().clone(),
                    agent_name: agent
                        .map(|a| a.name().to_string())
                        .unwrap_or_else(|| run.record.agent_id().as_str().to_string()),
                    runtime: agent.map(|a| a.runtime()).unwrap_or(RuntimeKind::Codex),
                    outcome,
                    stop_requested: run.record.stop_requested(),
                    hold_reason: run.record.hold_reason().map(str::to_string),
                    started_at: run.started_at,
                });
            }
        }

        let live_activities = self
            .collect_live_activities(&org_id, &agents, &executions, &tickets)
            .await?;

        // Agent Pulse across the 3 first-class runtimes.
        let mut runtime_map: HashMap<RuntimeKind, RuntimePulseSummary> = RuntimeKind::ALL
            .into_iter()
            .map(|rt| {
                (
                    rt,
                    RuntimePulseSummary {
                        runtime: rt,
                        total: 0,
                        online: 0,
                        busy: 0,
                        idle: 0,
                        offline: 0,
                    },
                )
            })
            .collect();

        let mut agent_summaries = Vec::with_capacity(agents.len());
        let mut total_online = 0u64;
        let mut total_busy = 0u64;
        let mut total_idle = 0u64;
        let mut total_offline = 0u64;

        for agent in &agents {
            let active_run = active_exec_by_agent.get(agent.id()).copied();
            let primary_activity = live_activities.primary_by_agent.get(agent.id());
            let presence = match (agent.status(), primary_activity) {
                (_, Some(_)) => AgentPresenceState::Busy,
                (AgentStatus::Active, None) => AgentPresenceState::Idle,
                (AgentStatus::Paused | AgentStatus::Disabled, None) => AgentPresenceState::Offline,
            };

            let bucket = runtime_map.get_mut(&agent.runtime());
            if let Some(bucket) = bucket {
                bucket.total += 1;
                match presence {
                    AgentPresenceState::Busy => {
                        bucket.online += 1;
                        bucket.busy += 1;
                        total_online += 1;
                        total_busy += 1;
                    }
                    AgentPresenceState::Idle => {
                        bucket.online += 1;
                        bucket.idle += 1;
                        total_online += 1;
                        total_idle += 1;
                    }
                    AgentPresenceState::Offline => {
                        bucket.offline += 1;
                        total_offline += 1;
                    }
                }
            }

            agent_summaries.push(OwnerAgentSummary {
                id: agent.id().clone(),
                name: agent.name().to_string(),
                role: agent.role().to_string(),
                runtime: agent.runtime(),
                status: agent.status().into(),
                chat_autonomy_mode: agent.chat_autonomy_mode(),
                presence,
                active_ticket_id: active_run.map(|r| r.record.ticket_id().clone()),
                active_activity_kind: primary_activity.map(|a| a.kind),
            });
        }

        let by_runtime: Vec<RuntimePulseSummary> = RuntimeKind::ALL
            .into_iter()
            .filter_map(|rt| runtime_map.remove(&rt))
            .collect();

        // Stage counts across active/paused projects so completed or cancelled work
        // does not bloat live pipeline metrics.
        let active_project_ids: HashSet<&ProjectId> = projects
            .iter()
            .filter(|g| matches!(g.status, ProjectStatus::Active | ProjectStatus::Paused))
            .map(|g| &g.id)
            .collect();
        let stage_counts = compute_stage_counts(
            tickets
                .iter()
                .filter(|t| active_project_ids.contains(&t.project_id)),
        );

        let mut project_ticket_stats: HashMap<&ProjectId, (u64, u64, u64, u64)> = HashMap::new();
        let mut product_ticket_counts: HashMap<&ProductId, u64> = HashMap::new();
        for ticket in &tickets {
            if active_project_ids.contains(&ticket.project_id) {
                *product_ticket_counts.entry(&ticket.product_id).or_default() += 1;
            }
            let entry = project_ticket_stats.entry(&ticket.project_id).or_default();
            entry.0 += 1;
            match ticket.workflow.stage() {
                TicketStage::Done => entry.1 += 1,
                TicketStage::Blocked => entry.2 += 1,
                TicketStage::InProgress => entry.3 += 1,
                TicketStage::Backlog | TicketStage::Ready | TicketStage::InReview => {}
            }
        }

        let project_guardrails_map = self
            .backend
            .list_project_guardrails_for_org(&org_id)
            .await?;
        let mut product_project_counts: HashMap<&ProductId, u64> = HashMap::new();
        let mut active_projects = Vec::new();
        for project in &projects {
            *product_project_counts
                .entry(&project.product_id)
                .or_default() += 1;
            if project.status != ProjectStatus::Active && project.status != ProjectStatus::Paused {
                continue;
            }
            let product_ceiling: ProjectGuardrails = policy_by_product
                .get(&project.product_id)
                .map(|p| p.project_guardrails)
                .unwrap_or(self.config.project_guardrails);
            let guardrails = crate::owner::backend::effective_project_guardrails(
                project_guardrails_map.get(&project.id).copied(),
                product_ceiling,
            );
            let guardrail_status = guardrails
                .evaluate(project.usage)
                .map_err(|_| OwnerError::Internal)?;
            let (total_tickets, done_tickets, blocked_tickets, in_progress_tickets) =
                project_ticket_stats
                    .get(&project.id)
                    .copied()
                    .unwrap_or_default();
            active_projects.push(DashboardProjectSummary {
                id: project.id.clone(),
                product_id: project.product_id.clone(),
                product_name: product_name_by_id
                    .get(&project.product_id)
                    .map(|name| (*name).to_string()),
                title: project.title.clone(),
                description: project.description.clone(),
                status: project.status.into(),
                usage: project.usage,
                guardrails,
                guardrail_status,
                total_tickets,
                done_tickets,
                blocked_tickets,
                in_progress_tickets,
                stopped: stopped_project_ids.contains(&project.id),
                updated_at: project.updated_at,
            });
        }

        let products: Vec<OwnerProductSummary> = product_records
            .iter()
            .map(|rec| {
                let prod = &rec.product;
                let policy = policy_by_product.get(prod.id()).copied();
                OwnerProductSummary {
                    product_id: prod.id().clone(),
                    name: prod.name().to_string(),
                    slug: prod.slug().to_string(),
                    description: prod.description().to_string(),
                    status: prod.status(),
                    allowed_repositories: policy
                        .map(|p| {
                            p.scope
                                .repositories()
                                .iter()
                                .map(|r| r.as_str().to_string())
                                .collect()
                        })
                        .unwrap_or_default(),
                    execution_guardrails: policy
                        .map(|p| p.execution_guardrails)
                        .unwrap_or(self.config.execution_guardrails),
                    project_guardrails: policy
                        .map(|p| p.project_guardrails)
                        .unwrap_or(self.config.project_guardrails),
                    project_count: product_project_counts.get(prod.id()).copied().unwrap_or(0),
                    ticket_count: product_ticket_counts.get(prod.id()).copied().unwrap_or(0),
                }
            })
            .collect();
        let _ = product_by_id;

        // Build Attention Required items (highest priority first).
        let mut attention_items = Vec::new();

        for run in &executions {
            if run.record.outcome() == ExecutionOutcome::UnknownHold {
                let ticket = ticket_by_id.get(run.record.ticket_id()).copied();
                attention_items.push(AttentionItem {
                    id: format!("hold:{}", run.record.execution_id().as_str()),
                    kind: AttentionItemKind::ExecutionHold,
                    severity: AttentionSeverity::High,
                    title: format!(
                        "Execution hold on {}",
                        ticket
                            .map(|t| t.title.as_str())
                            .unwrap_or_else(|| run.record.ticket_id().as_str())
                    ),
                    summary: run
                        .record
                        .hold_reason()
                        .unwrap_or("Requires explicit operator reconciliation before lock release.")
                        .to_string(),
                    product_id: ticket.map(|t| t.product_id.clone()),
                    product_name: ticket
                        .and_then(|t| product_name_by_id.get(&t.product_id).copied())
                        .map(str::to_string),
                    project_id: Some(run.record.project_id().clone()),
                    ticket_id: Some(run.record.ticket_id().clone()),
                    decision_card_id: None,
                    created_at: Some(run.updated_at),
                });
            }
        }

        let mut blocked_count = 0u64;
        for ticket in &tickets {
            if !active_project_ids.contains(&ticket.project_id) {
                continue;
            }
            if let Some(blocker) = ticket.workflow.blocker() {
                blocked_count += 1;
                attention_items.push(AttentionItem {
                    id: format!("blocked:{}", ticket.id.as_str()),
                    kind: AttentionItemKind::BlockedTicket,
                    severity: AttentionSeverity::High,
                    title: ticket.title.clone(),
                    summary: format!(
                        "{} — Owner: {} · Next: {}",
                        blocker.reason, blocker.owner, blocker.next_action
                    ),
                    product_id: Some(ticket.product_id.clone()),
                    product_name: product_name_by_id
                        .get(&ticket.product_id)
                        .map(|n| (*n).to_string()),
                    project_id: Some(ticket.project_id.clone()),
                    ticket_id: Some(ticket.id.clone()),
                    decision_card_id: None,
                    created_at: Some(ticket.updated_at),
                });
            }
        }

        for card in &decision_cards {
            attention_items.push(AttentionItem {
                id: format!("decision:{}", card.id().as_str()),
                kind: AttentionItemKind::PendingDecision,
                severity: AttentionSeverity::High,
                title: card.title().to_string(),
                summary: "Pending owner decision card in Inbox.".to_string(),
                product_id: Some(card.product_id().clone()),
                product_name: product_name_by_id
                    .get(card.product_id())
                    .map(|n| (*n).to_string()),
                project_id: card.project_id().cloned(),
                ticket_id: card.ticket_id().cloned(),
                decision_card_id: Some(card.id().clone()),
                created_at: None,
            });
        }

        for (project_id, ctrl) in &stops.projects {
            let project = projects.iter().find(|g| &g.id == project_id);
            attention_items.push(AttentionItem {
                id: format!("stop_project:{}", project_id.as_str()),
                kind: AttentionItemKind::StopControl,
                severity: AttentionSeverity::High,
                title: format!(
                    "Project stopped: {}",
                    project
                        .map(|g| g.title.as_str())
                        .unwrap_or_else(|| project_id.as_str())
                ),
                summary: ctrl.reason().to_string(),
                product_id: project.map(|g| g.product_id.clone()),
                product_name: project
                    .and_then(|g| product_name_by_id.get(&g.product_id).copied())
                    .map(str::to_string),
                project_id: Some(project_id.clone()),
                ticket_id: None,
                decision_card_id: None,
                created_at: None,
            });
        }

        for question in &pending_questions {
            attention_items.push(AttentionItem {
                id: format!("question:{}", question.id),
                kind: AttentionItemKind::PendingQuestion,
                severity: AttentionSeverity::Medium,
                title: question.question.clone(),
                summary: question
                    .asked_by
                    .as_ref()
                    .map(|a| format!("Clarification requested by {}", a.as_str()))
                    .unwrap_or_else(|| "Clarification question awaiting owner reply.".to_string()),
                product_id: Some(question.product_id.clone()),
                product_name: product_name_by_id
                    .get(&question.product_id)
                    .map(|n| (*n).to_string()),
                project_id: question.project_id.clone(),
                ticket_id: question.ticket_id.clone(),
                decision_card_id: question.decision_card_id.clone(),
                created_at: Some(question.created_at),
            });
        }

        for (ticket_id, ctrl) in &stops.tickets {
            let ticket = ticket_by_id.get(ticket_id).copied();
            attention_items.push(AttentionItem {
                id: format!("stop_ticket:{}", ticket_id.as_str()),
                kind: AttentionItemKind::StopControl,
                severity: AttentionSeverity::Medium,
                title: format!(
                    "Ticket stopped: {}",
                    ticket
                        .map(|t| t.title.as_str())
                        .unwrap_or_else(|| ticket_id.as_str())
                ),
                summary: ctrl.reason().to_string(),
                product_id: ticket.map(|t| t.product_id.clone()),
                product_name: ticket
                    .and_then(|t| product_name_by_id.get(&t.product_id).copied())
                    .map(str::to_string),
                project_id: ticket.map(|t| t.project_id.clone()),
                ticket_id: Some(ticket_id.clone()),
                decision_card_id: None,
                created_at: None,
            });
        }

        let pending_decision_card_ids: HashSet<&dispatch_core::DecisionCardId> = decision_cards
            .iter()
            .map(dispatch_core::DecisionCard::id)
            .collect();
        let unlinked_agent_questions: Vec<_> = pending_agent_questions
            .iter()
            .filter(|q| {
                !q.escalation_card_id
                    .as_ref()
                    .is_some_and(|cid| pending_decision_card_ids.contains(cid))
            })
            .collect();

        for aq in &unlinked_agent_questions {
            attention_items.push(AttentionItem {
                id: format!("agent_question:{}", aq.id),
                kind: AttentionItemKind::PendingQuestion,
                severity: AttentionSeverity::Medium,
                title: aq.title.clone(),
                summary: aq
                    .context
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| {
                        format!("Inline question requested by {}", aq.asked_by_agent_name)
                    }),
                product_id: None,
                product_name: None,
                project_id: None,
                ticket_id: None,
                decision_card_id: None,
                created_at: Some(aq.created_at),
            });
        }

        // Guarantee High-severity items always precede Medium-severity items before truncating.
        attention_items.sort_by_key(|item| match item.severity {
            AttentionSeverity::High => 0u8,
            AttentionSeverity::Medium => 1u8,
        });

        let stopped_tickets_count = stopped_ticket_ids.len() as u64;
        let stopped_projects_count = stopped_project_ids.len() as u64;
        let pending_decisions_count = decision_cards.len() as u64;
        let pending_questions_count =
            (pending_questions.len() + unlinked_agent_questions.len()) as u64;
        let total_attention_count = blocked_count
            + pending_decisions_count
            + pending_questions_count
            + active_holds
            + stopped_tickets_count
            + stopped_projects_count;

        attention_items.truncate(MAX_DASHBOARD_ATTENTION_ITEMS);

        Ok(DashboardResponse {
            org_id: Some(org_id),
            org_name: Some(org_name),
            attention: DashboardAttentionSummary {
                total_attention_count,
                blocked_tickets: blocked_count,
                pending_decisions: pending_decisions_count,
                pending_questions: pending_questions_count,
                active_holds,
                stopped_tickets: stopped_tickets_count,
                stopped_projects: stopped_projects_count,
                items: attention_items,
            },
            agent_pulse: AgentPulseSummary {
                total_agents: agents.len() as u64,
                online: total_online,
                busy: total_busy,
                idle: total_idle,
                offline: total_offline,
                by_runtime,
                active_executions,
                active_activities: live_activities.active_activities,
            },
            active_projects,
            stage_counts,
            products,
            agents: agent_summaries,
        })
    }
}

fn empty_dashboard() -> DashboardResponse {
    DashboardResponse {
        org_id: None,
        org_name: None,
        attention: DashboardAttentionSummary {
            total_attention_count: 0,
            blocked_tickets: 0,
            pending_decisions: 0,
            pending_questions: 0,
            active_holds: 0,
            stopped_tickets: 0,
            stopped_projects: 0,
            items: Vec::new(),
        },
        agent_pulse: AgentPulseSummary {
            total_agents: 0,
            online: 0,
            busy: 0,
            idle: 0,
            offline: 0,
            by_runtime: RuntimeKind::ALL
                .into_iter()
                .map(|runtime| RuntimePulseSummary {
                    runtime,
                    total: 0,
                    online: 0,
                    busy: 0,
                    idle: 0,
                    offline: 0,
                })
                .collect(),
            active_executions: Vec::new(),
            active_activities: Vec::new(),
        },
        active_projects: Vec::new(),
        stage_counts: empty_stage_counts(),
        products: Vec::new(),
        agents: Vec::new(),
    }
}

fn compute_stage_counts<'a>(
    tickets: impl IntoIterator<Item = &'a TicketRecord>,
) -> Vec<StageCount> {
    let mut counts: HashMap<TicketStage, u64> = HashMap::new();
    for t in tickets {
        *counts.entry(t.workflow.stage()).or_default() += 1;
    }
    TicketStage::ALL
        .into_iter()
        .map(|stage| StageCount {
            stage,
            count: counts.get(&stage).copied().unwrap_or(0),
        })
        .collect()
}
