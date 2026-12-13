//! Owner workspace API business logic: Dashboard aggregation, Kanban board queries/mutations,
//! TicketWorkflow stage transitions, Stop Ticket controls, Global Search, and Saved Views.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::Utc;
use dispatch_core::{
    Agent, AgentId, AgentStatus, ExecutionOutcome, GoalGuardrails, GoalId, OrgId, ProjectId,
    ReviewGate, ReviewGateBlockReason, ReviewGateDecision, RuntimeKind, ServerConfig, StopControl,
    StopScope, TicketId, TicketKind, TicketStage, TicketWorkflow, WorkflowError,
};
use rand::TryRngCore as _;
use rand::rngs::OsRng;

use crate::db::{
    ExecutionRunRecord, GoalStatus, PendingQuestionStatus, PersistedStopControls, SavedViewRecord,
    TicketRecord,
};

use super::OwnerError;
use super::backend::OwnerBackend;
use super::types::{
    ActiveExecutionSummary, AgentPresenceState, AgentPulseSummary, AttentionItem,
    AttentionItemKind, AttentionSeverity, BlockerInput, CreateSavedViewRequest,
    CreateTicketRequest, DashboardAttentionSummary, DashboardGoalSummary, DashboardResponse,
    DeleteSavedViewResponse, OwnerAgentSummary, OwnerProjectSummary, OwnerTicketDetailResponse,
    OwnerTicketSummary, ReviewGateStatusKind, RuntimePulseSummary, SavedViewItem,
    SavedViewListResponse, SearchAgentHit, SearchGoalHit, SearchProjectHit, SearchTicketHit,
    StageCount, StopTicketRequest, StopTicketResponse, TicketExecutionItem, TicketListQuery,
    TicketListResponse, TicketPendingQuestionItem, TicketReviewGateItem, TicketStopControlItem,
    TransitionTicketStageRequest, UpdateTicketRequest, WorkspaceSearchQuery,
    WorkspaceSearchResponse,
};

const MAX_TITLE_LEN: usize = 256;
const MAX_DESCRIPTION_LEN: usize = 16_384;
const MAX_BLOCKER_FIELD_LEN: usize = 512;
const MAX_STOP_REASON_LEN: usize = 512;
const MAX_SEARCH_QUERY_LEN: usize = 256;
const MAX_SAVED_VIEW_NAME_LEN: usize = 120;
const MAX_SAVED_VIEW_ID_LEN: usize = 128;
const DEFAULT_SEARCH_LIMIT: usize = 20;
const MAX_SEARCH_LIMIT: usize = 50;
const MAX_DASHBOARD_ATTENTION_ITEMS: usize = 25;

/// Coordinates authenticated owner workspace operations over an [`OwnerBackend`].
#[derive(Clone)]
pub struct OwnerService {
    backend: Arc<dyn OwnerBackend>,
    config: Arc<ServerConfig>,
}

impl OwnerService {
    pub fn new(backend: Arc<dyn OwnerBackend>, config: Arc<ServerConfig>) -> Self {
        Self { backend, config }
    }

    pub fn backend(&self) -> &Arc<dyn OwnerBackend> {
        &self.backend
    }

    /// Resolves the target organization for an owner request.
    ///
    /// When `requested` is `Some`, validates its format and verifies the organization exists
    /// (failing closed with `404` when absent). When `None`, deterministically selects the first
    /// organization by sorted ID, or `Ok(None)` when the workspace has no organizations yet.
    async fn resolve_org(
        &self,
        requested: Option<&str>,
    ) -> Result<Option<(OrgId, String)>, OwnerError> {
        if let Some(raw) = requested {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(OwnerError::BadRequest("org_id must not be empty"));
            }
            let org_id = OrgId::new(trimmed)
                .map_err(|_| OwnerError::BadRequest("invalid org_id identifier"))?;
            let org = self
                .backend
                .get_organization(&org_id)
                .await?
                .ok_or(OwnerError::NotFound("organization not found"))?;
            return Ok(Some((org.id().clone(), org.name().to_string())));
        }

        let orgs = self.backend.list_organizations().await?;
        Ok(orgs
            .into_iter()
            .next()
            .map(|o| (o.id().clone(), o.name().to_string())))
    }

    async fn resolve_required_org(&self, requested: Option<&OrgId>) -> Result<OrgId, OwnerError> {
        if let Some(org_id) = requested {
            let exists = self.backend.get_organization(org_id).await?.is_some();
            if !exists {
                return Err(OwnerError::NotFound("organization not found"));
            }
            return Ok(org_id.clone());
        }

        let orgs = self.backend.list_organizations().await?;
        orgs.into_iter()
            .next()
            .map(|o| o.id().clone())
            .ok_or(OwnerError::NotFound("no organization configured"))
    }

    /// `GET /api/v1/dashboard`
    pub async fn get_dashboard(
        &self,
        requested_org_id: Option<&str>,
    ) -> Result<DashboardResponse, OwnerError> {
        let Some((org_id, org_name)) = self.resolve_org(requested_org_id).await? else {
            return Ok(empty_dashboard());
        };

        let agents = self.backend.list_agents_for_org(&org_id).await?;
        let policies = self.backend.list_project_policies_for_org(&org_id).await?;
        let goals = self.backend.list_goals_for_org(&org_id).await?;
        let tickets = self.backend.list_tickets_for_org(&org_id).await?;
        let executions = self.backend.list_execution_runs_for_org(&org_id).await?;
        let stops = self.backend.list_stop_controls(&org_id).await?;
        let decision_cards = self.backend.list_pending_decision_cards(&org_id).await?;
        let pending_questions = self.backend.list_pending_questions(&org_id).await?;

        let agent_by_id: HashMap<&AgentId, &Agent> = agents.iter().map(|a| (a.id(), a)).collect();
        let ticket_by_id: HashMap<&TicketId, &TicketRecord> =
            tickets.iter().map(|t| (&t.id, t)).collect();
        let policy_by_project: HashMap<&ProjectId, &dispatch_core::ProjectPolicy> =
            policies.iter().map(|p| (&p.project_id, p)).collect();
        let stopped_goal_ids: HashSet<&GoalId> = stops.goals.iter().map(|(id, _)| id).collect();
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
                    goal_id: run.record.goal_id().clone(),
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
            let presence = match (agent.status(), active_run) {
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
                presence,
                active_ticket_id: active_run.map(|r| r.record.ticket_id().clone()),
            });
        }

        let by_runtime: Vec<RuntimePulseSummary> = RuntimeKind::ALL
            .into_iter()
            .filter_map(|rt| runtime_map.remove(&rt))
            .collect();

        // Stage counts across org + per-goal ticket stats.
        let stage_counts = compute_stage_counts(&tickets);

        let mut goal_ticket_stats: HashMap<&GoalId, (u64, u64, u64, u64)> = HashMap::new();
        let mut project_ticket_counts: HashMap<&ProjectId, u64> = HashMap::new();
        for ticket in &tickets {
            *project_ticket_counts.entry(&ticket.project_id).or_default() += 1;
            let entry = goal_ticket_stats.entry(&ticket.goal_id).or_default();
            entry.0 += 1;
            match ticket.workflow.stage() {
                TicketStage::Done => entry.1 += 1,
                TicketStage::Blocked => entry.2 += 1,
                TicketStage::InProgress => entry.3 += 1,
                TicketStage::Backlog | TicketStage::Ready | TicketStage::InReview => {}
            }
        }

        let mut project_goal_counts: HashMap<&ProjectId, u64> = HashMap::new();
        let mut active_goals = Vec::new();
        for goal in &goals {
            *project_goal_counts.entry(&goal.project_id).or_default() += 1;
            if goal.status != GoalStatus::Active && goal.status != GoalStatus::Paused {
                continue;
            }
            let guardrails: GoalGuardrails = policy_by_project
                .get(&goal.project_id)
                .map(|p| p.goal_guardrails)
                .unwrap_or(self.config.goal_guardrails);
            let guardrail_status = guardrails
                .evaluate(goal.usage)
                .map_err(|_| OwnerError::Internal)?;
            let (total_tickets, done_tickets, blocked_tickets, in_progress_tickets) =
                goal_ticket_stats.get(&goal.id).copied().unwrap_or_default();
            active_goals.push(DashboardGoalSummary {
                id: goal.id.clone(),
                project_id: goal.project_id.clone(),
                title: goal.title.clone(),
                description: goal.description.clone(),
                status: goal.status.into(),
                usage: goal.usage,
                guardrails,
                guardrail_status,
                total_tickets,
                done_tickets,
                blocked_tickets,
                in_progress_tickets,
                stopped: stopped_goal_ids.contains(&goal.id),
                updated_at: goal.updated_at,
            });
        }

        let projects: Vec<OwnerProjectSummary> = policies
            .iter()
            .map(|p| OwnerProjectSummary {
                project_id: p.project_id.clone(),
                allowed_repositories: p
                    .scope
                    .repositories()
                    .iter()
                    .map(|r| r.as_str().to_string())
                    .collect(),
                execution_guardrails: p.execution_guardrails,
                goal_guardrails: p.goal_guardrails,
                goal_count: project_goal_counts.get(&p.project_id).copied().unwrap_or(0),
                ticket_count: project_ticket_counts
                    .get(&p.project_id)
                    .copied()
                    .unwrap_or(0),
            })
            .collect();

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
                    project_id: ticket.map(|t| t.project_id.clone()),
                    goal_id: Some(run.record.goal_id().clone()),
                    ticket_id: Some(run.record.ticket_id().clone()),
                    decision_card_id: None,
                    created_at: Some(run.updated_at),
                });
            }
        }

        let mut blocked_count = 0u64;
        for ticket in &tickets {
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
                    project_id: Some(ticket.project_id.clone()),
                    goal_id: Some(ticket.goal_id.clone()),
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
                project_id: Some(card.project_id().clone()),
                goal_id: card.goal_id().cloned(),
                ticket_id: card.ticket_id().cloned(),
                decision_card_id: Some(card.id().clone()),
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
                project_id: Some(question.project_id.clone()),
                goal_id: question.goal_id.clone(),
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
                project_id: ticket.map(|t| t.project_id.clone()),
                goal_id: ticket.map(|t| t.goal_id.clone()),
                ticket_id: Some(ticket_id.clone()),
                decision_card_id: None,
                created_at: None,
            });
        }

        for (goal_id, ctrl) in &stops.goals {
            let goal = goals.iter().find(|g| &g.id == goal_id);
            attention_items.push(AttentionItem {
                id: format!("stop_goal:{}", goal_id.as_str()),
                kind: AttentionItemKind::StopControl,
                severity: AttentionSeverity::High,
                title: format!(
                    "Goal stopped: {}",
                    goal.map(|g| g.title.as_str())
                        .unwrap_or_else(|| goal_id.as_str())
                ),
                summary: ctrl.reason().to_string(),
                project_id: goal.map(|g| g.project_id.clone()),
                goal_id: Some(goal_id.clone()),
                ticket_id: None,
                decision_card_id: None,
                created_at: None,
            });
        }

        let stopped_tickets_count = stopped_ticket_ids.len() as u64;
        let stopped_goals_count = stopped_goal_ids.len() as u64;
        let pending_decisions_count = decision_cards.len() as u64;
        let pending_questions_count = pending_questions.len() as u64;
        let total_attention_count = blocked_count
            + pending_decisions_count
            + pending_questions_count
            + active_holds
            + stopped_tickets_count
            + stopped_goals_count;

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
                stopped_goals: stopped_goals_count,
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
            },
            active_goals,
            stage_counts,
            projects,
            agents: agent_summaries,
        })
    }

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

        let project_filter = parse_optional_project_id(query.project_id.as_deref())?;
        let goal_filter = parse_optional_goal_id(query.goal_id.as_deref())?;
        let agent_filter = parse_optional_agent_id(query.agent_id.as_deref())?;
        let text_filter = normalize_optional_search_filter(query.q.as_deref())?;
        let blocked_only = query.blocked_only.unwrap_or(false);

        let all_tickets = self.backend.list_tickets_for_org(&org_id).await?;
        let ctx = self.load_ticket_enrichment(&org_id, &all_tickets).await?;

        let mut filtered: Vec<OwnerTicketSummary> = all_tickets
            .iter()
            .filter(|ticket| {
                if let Some(ref project_id) = project_filter
                    && &ticket.project_id != project_id
                {
                    return false;
                }
                if let Some(ref goal_id) = goal_filter
                    && &ticket.goal_id != goal_id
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

    /// `POST /api/v1/tickets`
    pub async fn create_ticket(
        &self,
        req: CreateTicketRequest,
    ) -> Result<OwnerTicketSummary, OwnerError> {
        let org_id = self.resolve_required_org(req.org_id.as_ref()).await?;

        let title = validate_non_empty_bounded(
            &req.title,
            MAX_TITLE_LEN,
            "ticket title must not be empty",
            "ticket title exceeds maximum length",
        )?;
        let description = match req.description {
            Some(raw) => {
                if raw.len() > MAX_DESCRIPTION_LEN {
                    return Err(OwnerError::BadRequest(
                        "ticket description exceeds maximum length",
                    ));
                }
                raw
            }
            None => String::new(),
        };

        let initial_stage = req.stage.unwrap_or(TicketStage::Backlog);
        if !matches!(initial_stage, TicketStage::Backlog | TicketStage::Ready) {
            return Err(OwnerError::BadRequest(
                "new tickets may only be created in backlog or ready stage",
            ));
        }
        let kind = req.kind.unwrap_or(TicketKind::Code);
        let workflow = TicketWorkflow::new_with_kind(initial_stage, kind)
            .map_err(|_| OwnerError::BadRequest("invalid initial ticket workflow"))?;

        // Validate project and goal belong to org and match.
        let project = self
            .backend
            .get_project_policy(&org_id, &req.project_id)
            .await?;
        if project.is_none() {
            return Err(OwnerError::NotFound("project not found in organization"));
        }

        let goal = self
            .backend
            .get_goal(&org_id, &req.goal_id)
            .await?
            .ok_or(OwnerError::NotFound("goal not found in organization"))?;
        if goal.project_id != req.project_id {
            return Err(OwnerError::BadRequest(
                "goal does not belong to the specified project",
            ));
        }

        if let Some(ref agent_id) = req.assigned_agent_id {
            let agent = self.backend.get_agent(&org_id, agent_id).await?;
            if agent.is_none() {
                return Err(OwnerError::BadRequest(
                    "assigned agent does not exist in organization",
                ));
            }
        }

        if let Some(ref parent_id) = req.parent_ticket_id {
            let parent = self
                .backend
                .get_ticket(&org_id, parent_id)
                .await?
                .ok_or(OwnerError::NotFound("parent ticket not found"))?;
            if parent.project_id != req.project_id || parent.goal_id != req.goal_id {
                return Err(OwnerError::BadRequest(
                    "parent ticket must belong to the same project and goal",
                ));
            }
        }

        let now = Utc::now();
        let ticket_id = generate_ticket_id()?;
        let record = TicketRecord {
            id: ticket_id.clone(),
            org_id: org_id.clone(),
            project_id: req.project_id,
            goal_id: req.goal_id,
            parent_ticket_id: req.parent_ticket_id,
            assigned_agent_id: req.assigned_agent_id,
            linear_issue_id: None,
            title,
            description,
            workflow,
            created_at: now,
            updated_at: now,
        };

        self.backend.create_ticket(&record).await?;
        self.summarize_single_ticket(&org_id, &ticket_id).await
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

    /// `PATCH /api/v1/tickets/{ticket_id}`
    pub async fn update_ticket(
        &self,
        requested_org_id: Option<&str>,
        ticket_id: &TicketId,
        req: UpdateTicketRequest,
    ) -> Result<OwnerTicketSummary, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("ticket not found"));
        };

        if req.clear_assigned_agent && req.assigned_agent_id.is_some() {
            return Err(OwnerError::BadRequest(
                "cannot set both assigned_agent_id and clear_assigned_agent",
            ));
        }

        let validated_title = match req.title.as_deref() {
            Some(raw) => Some(validate_non_empty_bounded(
                raw,
                MAX_TITLE_LEN,
                "ticket title must not be empty",
                "ticket title exceeds maximum length",
            )?),
            None => None,
        };
        if let Some(ref desc) = req.description
            && desc.len() > MAX_DESCRIPTION_LEN
        {
            return Err(OwnerError::BadRequest(
                "ticket description exceeds maximum length",
            ));
        }

        let existing = self
            .backend
            .get_ticket(&org_id, ticket_id)
            .await?
            .ok_or(OwnerError::NotFound("ticket not found"))?;

        if let Some(ref agent_id) = req.assigned_agent_id {
            let exists = self.backend.get_agent(&org_id, agent_id).await?.is_some();
            if !exists {
                return Err(OwnerError::BadRequest(
                    "assigned agent does not exist in organization",
                ));
            }
        }

        // Validate stage / blocker transition upfront before mutating metadata so failures are
        // atomic from the caller's perspective.
        let planned_workflow_action = self
            .plan_patch_workflow_action(
                &org_id,
                &existing,
                req.stage,
                req.blocker.as_ref(),
                req.verified.unwrap_or(false),
                req.pr_merged.unwrap_or(false),
            )
            .await?;

        if validated_title.is_some() || req.description.is_some() {
            let updated = self
                .backend
                .update_ticket_metadata(
                    &org_id,
                    ticket_id,
                    validated_title.as_deref(),
                    req.description.as_deref(),
                )
                .await?;
            if !updated {
                return Err(OwnerError::NotFound("ticket not found"));
            }
        }

        if req.clear_assigned_agent {
            let updated = self
                .backend
                .assign_ticket_agent(&org_id, ticket_id, None)
                .await?;
            if !updated {
                return Err(OwnerError::NotFound("ticket not found"));
            }
        } else if let Some(ref agent_id) = req.assigned_agent_id {
            let updated = self
                .backend
                .assign_ticket_agent(&org_id, ticket_id, Some(agent_id))
                .await?;
            if !updated {
                return Err(OwnerError::NotFound("ticket not found"));
            }
        }

        match planned_workflow_action {
            PatchWorkflowAction::None => {}
            PatchWorkflowAction::Steps(steps) => {
                if !steps.is_empty() {
                    let applied = self
                        .backend
                        .apply_ticket_workflow_steps(&org_id, ticket_id, &steps)
                        .await?;
                    if !applied {
                        return Err(OwnerError::NotFound("ticket not found"));
                    }
                }
            }
            PatchWorkflowAction::UpdateBlocker {
                reason,
                owner,
                next_action,
            } => {
                let updated = self
                    .backend
                    .update_ticket_blocker(&org_id, ticket_id, &reason, &owner, &next_action)
                    .await?;
                if !updated {
                    return Err(OwnerError::NotFound("ticket not found"));
                }
            }
        }

        self.summarize_single_ticket(&org_id, ticket_id).await
    }

    /// `POST /api/v1/tickets/{ticket_id}/stage`
    pub async fn transition_ticket_stage(
        &self,
        requested_org_id: Option<&str>,
        ticket_id: &TicketId,
        req: TransitionTicketStageRequest,
    ) -> Result<OwnerTicketSummary, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("ticket not found"));
        };

        let existing = self
            .backend
            .get_ticket(&org_id, ticket_id)
            .await?
            .ok_or(OwnerError::NotFound("ticket not found"))?;

        let target_stage = match req.target_stage {
            Some(stage) => stage,
            None => match existing.workflow.blocker() {
                Some(blocker) => blocker.prior_stage,
                None => {
                    return Err(OwnerError::BadRequest(
                        "target_stage is required unless unblocking a Blocked ticket",
                    ));
                }
            },
        };

        let steps = self
            .plan_stage_transition(
                &org_id,
                &existing,
                target_stage,
                req.blocker.as_ref(),
                req.verified.unwrap_or(false),
                req.pr_merged.unwrap_or(false),
            )
            .await?;

        if !steps.is_empty() {
            let applied = self
                .backend
                .apply_ticket_workflow_steps(&org_id, ticket_id, &steps)
                .await?;
            if !applied {
                return Err(OwnerError::NotFound("ticket not found"));
            }
        }

        self.summarize_single_ticket(&org_id, ticket_id).await
    }

    /// `POST /api/v1/tickets/{ticket_id}/stop`
    pub async fn stop_ticket(
        &self,
        requested_org_id: Option<&str>,
        ticket_id: &TicketId,
        req: StopTicketRequest,
    ) -> Result<StopTicketResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("ticket not found"));
        };

        let reason = match req.reason {
            Some(raw) => validate_non_empty_bounded(
                &raw,
                MAX_STOP_REASON_LEN,
                "stop reason must not be empty",
                "stop reason exceeds maximum length",
            )?,
            None => "Stopped by owner".to_string(),
        };

        let control = StopControl::new(StopScope::Ticket, reason.clone())
            .map_err(|_| OwnerError::BadRequest("invalid stop reason"))?;
        let affected_executions = self
            .backend
            .set_ticket_stop(&org_id, ticket_id, &control)
            .await?;

        Ok(StopTicketResponse {
            ticket_id: ticket_id.clone(),
            scope: StopScope::Ticket,
            reason,
            affected_executions,
            stopped_at: Utc::now(),
        })
    }

    /// `GET /api/v1/search`
    pub async fn search_workspace(
        &self,
        query: WorkspaceSearchQuery,
    ) -> Result<WorkspaceSearchResponse, OwnerError> {
        let raw_q = query
            .q
            .as_deref()
            .ok_or(OwnerError::BadRequest("search query `q` is required"))?;
        let trimmed_q = validate_non_empty_bounded(
            raw_q,
            MAX_SEARCH_QUERY_LEN,
            "search query `q` must not be empty",
            "search query `q` exceeds maximum length",
        )?;

        let limit = match query.limit {
            Some(0) => return Err(OwnerError::BadRequest("limit must be between 1 and 50")),
            Some(n) if n > MAX_SEARCH_LIMIT => {
                return Err(OwnerError::BadRequest("limit must be between 1 and 50"));
            }
            Some(n) => n,
            None => DEFAULT_SEARCH_LIMIT,
        };

        let Some((org_id, _)) = self.resolve_org(query.org_id.as_deref()).await? else {
            return Ok(WorkspaceSearchResponse {
                org_id: None,
                query: trimmed_q,
                tickets: Vec::new(),
                goals: Vec::new(),
                projects: Vec::new(),
                agents: Vec::new(),
            });
        };

        let needle = trimmed_q.to_ascii_lowercase();

        let tickets: Vec<SearchTicketHit> = self
            .backend
            .list_tickets_for_org(&org_id)
            .await?
            .into_iter()
            .filter(|t| ticket_matches_query(t, &needle))
            .take(limit)
            .map(|t| SearchTicketHit {
                id: t.id,
                project_id: t.project_id,
                goal_id: t.goal_id,
                title: t.title,
                stage: t.workflow.stage(),
                kind: t.workflow.kind(),
            })
            .collect();

        let goals: Vec<SearchGoalHit> = self
            .backend
            .list_goals_for_org(&org_id)
            .await?
            .into_iter()
            .filter(|g| {
                contains_ci(g.id.as_str(), &needle)
                    || contains_ci(&g.title, &needle)
                    || contains_ci(&g.description, &needle)
                    || contains_ci(g.project_id.as_str(), &needle)
            })
            .take(limit)
            .map(|g| SearchGoalHit {
                id: g.id,
                project_id: g.project_id,
                title: g.title,
                status: g.status.into(),
            })
            .collect();

        let projects: Vec<SearchProjectHit> = self
            .backend
            .list_project_policies_for_org(&org_id)
            .await?
            .into_iter()
            .filter(|p| {
                contains_ci(p.project_id.as_str(), &needle)
                    || p.scope
                        .repositories()
                        .iter()
                        .any(|r| contains_ci(r.as_str(), &needle))
            })
            .take(limit)
            .map(|p| SearchProjectHit {
                project_id: p.project_id,
                allowed_repositories: p
                    .scope
                    .repositories()
                    .iter()
                    .map(|r| r.as_str().to_string())
                    .collect(),
            })
            .collect();

        let agents: Vec<SearchAgentHit> = self
            .backend
            .list_agents_for_org(&org_id)
            .await?
            .into_iter()
            .filter(|a| {
                contains_ci(a.id().as_str(), &needle)
                    || contains_ci(a.name(), &needle)
                    || contains_ci(a.role(), &needle)
                    || contains_ci(runtime_label(a.runtime()), &needle)
            })
            .take(limit)
            .map(|a| SearchAgentHit {
                id: a.id().clone(),
                name: a.name().to_string(),
                role: a.role().to_string(),
                runtime: a.runtime(),
                status: a.status().into(),
            })
            .collect();

        Ok(WorkspaceSearchResponse {
            org_id: Some(org_id),
            query: trimmed_q,
            tickets,
            goals,
            projects,
            agents,
        })
    }

    /// `GET /api/v1/saved-views`
    pub async fn list_saved_views(
        &self,
        requested_org_id: Option<&str>,
    ) -> Result<SavedViewListResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Ok(SavedViewListResponse {
                org_id: None,
                views: Vec::new(),
            });
        };

        let views = self
            .backend
            .list_saved_views_for_org(&org_id)
            .await?
            .into_iter()
            .map(saved_view_to_item)
            .collect();

        Ok(SavedViewListResponse {
            org_id: Some(org_id),
            views,
        })
    }

    /// `POST /api/v1/saved-views`
    pub async fn create_saved_view(
        &self,
        req: CreateSavedViewRequest,
    ) -> Result<SavedViewItem, OwnerError> {
        let org_id = self.resolve_required_org(req.org_id.as_ref()).await?;
        let name = validate_non_empty_bounded(
            &req.name,
            MAX_SAVED_VIEW_NAME_LEN,
            "saved view name must not be empty",
            "saved view name exceeds maximum length",
        )?;

        let mut filters = req.filters;
        if let Some(ref q) = filters.q {
            let trimmed = q.trim();
            if trimmed.len() > MAX_SEARCH_QUERY_LEN {
                return Err(OwnerError::BadRequest(
                    "saved view search query exceeds maximum length",
                ));
            }
            filters.q = if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            };
        }

        let now = Utc::now();
        let record = SavedViewRecord {
            id: generate_saved_view_id()?,
            org_id,
            name,
            layout: req.layout,
            filters,
            created_at: now,
            updated_at: now,
        };
        self.backend.create_saved_view(&record).await?;
        Ok(saved_view_to_item(record))
    }

    /// `DELETE /api/v1/saved-views/{view_id}`
    pub async fn delete_saved_view(
        &self,
        requested_org_id: Option<&str>,
        view_id: &str,
    ) -> Result<DeleteSavedViewResponse, OwnerError> {
        validate_saved_view_id(view_id)?;
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("saved view not found"));
        };
        let deleted = self.backend.delete_saved_view(&org_id, view_id).await?;
        if !deleted {
            return Err(OwnerError::NotFound("saved view not found"));
        }
        Ok(DeleteSavedViewResponse {
            view_id: view_id.to_string(),
            deleted: true,
        })
    }

    async fn plan_patch_workflow_action(
        &self,
        org_id: &OrgId,
        existing: &TicketRecord,
        requested_stage: Option<TicketStage>,
        blocker: Option<&BlockerInput>,
        verified: bool,
        pr_merged: bool,
    ) -> Result<PatchWorkflowAction, OwnerError> {
        match (requested_stage, blocker) {
            (None, None) => Ok(PatchWorkflowAction::None),
            (None, Some(b)) => {
                if existing.workflow.stage() != TicketStage::Blocked {
                    return Err(OwnerError::BadRequest(
                        "blocker metadata can only be updated while ticket is in blocked stage",
                    ));
                }
                let (reason, owner, next_action) = validate_blocker_input(b)?;
                Ok(PatchWorkflowAction::UpdateBlocker {
                    reason,
                    owner,
                    next_action,
                })
            }
            (Some(TicketStage::Blocked), Some(b))
                if existing.workflow.stage() == TicketStage::Blocked =>
            {
                let (reason, owner, next_action) = validate_blocker_input(b)?;
                Ok(PatchWorkflowAction::UpdateBlocker {
                    reason,
                    owner,
                    next_action,
                })
            }
            (Some(target), b) => {
                let steps = self
                    .plan_stage_transition(org_id, existing, target, b, verified, pr_merged)
                    .await?;
                Ok(PatchWorkflowAction::Steps(steps))
            }
        }
    }

    async fn plan_stage_transition(
        &self,
        org_id: &OrgId,
        existing: &TicketRecord,
        target: TicketStage,
        blocker: Option<&BlockerInput>,
        verified: bool,
        pr_merged: bool,
    ) -> Result<Vec<TicketWorkflow>, OwnerError> {
        let current = &existing.workflow;
        if current.stage() == target {
            if target == TicketStage::Blocked && blocker.is_some() {
                return Err(OwnerError::Conflict(
                    "ticket is already blocked; use PATCH to update blocker metadata",
                ));
            }
            return Ok(Vec::new());
        }
        if current.stage() == TicketStage::Done {
            return Err(OwnerError::Conflict(
                "completed tickets cannot transition out of done",
            ));
        }

        let mut steps = Vec::new();
        let mut cursor = current.clone();

        if target == TicketStage::Blocked {
            let input = blocker.ok_or(OwnerError::BadRequest(
                "moving a ticket to blocked requires non-empty blocker reason, owner, and next_action",
            ))?;
            let (reason, owner, next_action) = validate_blocker_input(input)?;
            cursor
                .block(reason, owner, next_action)
                .map_err(map_workflow_error)?;
            steps.push(cursor);
            return Ok(steps);
        }

        if cursor.stage() == TicketStage::Blocked {
            let restored = cursor.unblock().map_err(map_workflow_error)?;
            steps.push(cursor.clone());
            if restored == target {
                return Ok(steps);
            }
        }

        if target == TicketStage::Done {
            match cursor.kind() {
                TicketKind::NonCode => {
                    cursor
                        .complete_non_code(verified)
                        .map_err(map_workflow_error)?;
                    steps.push(cursor);
                    return Ok(steps);
                }
                TicketKind::Code => {
                    if cursor.stage() != TicketStage::InReview {
                        return Err(OwnerError::Conflict(
                            "code tickets must be in in_review stage before completing",
                        ));
                    }
                    if !pr_merged || !verified {
                        return Err(OwnerError::Conflict(
                            "code ticket completion requires both pr_merged and verified confirmation",
                        ));
                    }
                    let gates = self
                        .backend
                        .list_review_gates_for_ticket(org_id, &existing.id)
                        .await?;
                    if gates.is_empty() {
                        return Err(OwnerError::Conflict(
                            "code ticket requires an approved pull request review gate before completion",
                        ));
                    }
                    let mut completed = false;
                    for gate in &gates {
                        let mut candidate = cursor.clone();
                        if candidate
                            .complete_code_with_gate(
                                gate.pr(),
                                gate.head_sha(),
                                gate.policy(),
                                gate,
                                pr_merged,
                                verified,
                            )
                            .is_ok()
                        {
                            cursor = candidate;
                            completed = true;
                            break;
                        }
                    }
                    if !completed {
                        return Err(OwnerError::Conflict(
                            "pull request review gate has not unlocked merge for this ticket",
                        ));
                    }
                    steps.push(cursor);
                    return Ok(steps);
                }
            }
        }

        // Canonical active stages: Backlog (0) <-> Ready (1) <-> InProgress (2) <-> InReview (3).
        const ACTIVE_ORDER: [TicketStage; 4] = [
            TicketStage::Backlog,
            TicketStage::Ready,
            TicketStage::InProgress,
            TicketStage::InReview,
        ];
        let from_idx = ACTIVE_ORDER
            .iter()
            .position(|&s| s == cursor.stage())
            .ok_or(OwnerError::Conflict("invalid stage transition"))?;
        let to_idx = ACTIVE_ORDER
            .iter()
            .position(|&s| s == target)
            .ok_or(OwnerError::Conflict("invalid stage transition"))?;

        if from_idx < to_idx {
            for next_stage in &ACTIVE_ORDER[(from_idx + 1)..=to_idx] {
                cursor
                    .transition_to(*next_stage)
                    .map_err(map_workflow_error)?;
                steps.push(cursor.clone());
            }
        } else {
            for next_stage in ACTIVE_ORDER[to_idx..from_idx].iter().rev() {
                cursor
                    .transition_to(*next_stage)
                    .map_err(map_workflow_error)?;
                steps.push(cursor.clone());
            }
        }

        Ok(steps)
    }

    async fn summarize_single_ticket(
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

    async fn load_ticket_enrichment(
        &self,
        org_id: &OrgId,
        all_tickets: &[TicketRecord],
    ) -> Result<TicketEnrichmentContext, OwnerError> {
        let agents = self.backend.list_agents_for_org(org_id).await?;
        let goals = self.backend.list_goals_for_org(org_id).await?;
        let executions = self.backend.list_execution_runs_for_org(org_id).await?;
        let stops = self.backend.list_stop_controls(org_id).await?;
        let pending_questions = self.backend.list_pending_questions(org_id).await?;

        let agent_by_id: HashMap<AgentId, Agent> =
            agents.into_iter().map(|a| (a.id().clone(), a)).collect();
        let goal_title_by_id: HashMap<GoalId, String> =
            goals.into_iter().map(|g| (g.id, g.title)).collect();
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
        let stopped_goals: HashSet<GoalId> = stops.goals.iter().map(|(id, _)| id.clone()).collect();
        let stopped_tickets: HashSet<TicketId> =
            stops.tickets.iter().map(|(id, _)| id.clone()).collect();

        Ok(TicketEnrichmentContext {
            agent_by_id,
            goal_title_by_id,
            active_outcome_by_ticket,
            pending_question_count_by_ticket,
            child_count_by_ticket,
            parent_by_ticket,
            stopped_goals,
            stopped_tickets,
            stops,
        })
    }
}

enum PatchWorkflowAction {
    None,
    Steps(Vec<TicketWorkflow>),
    UpdateBlocker {
        reason: String,
        owner: String,
        next_action: String,
    },
}

struct TicketEnrichmentContext {
    agent_by_id: HashMap<AgentId, Agent>,
    goal_title_by_id: HashMap<GoalId, String>,
    active_outcome_by_ticket: HashMap<TicketId, ExecutionOutcome>,
    pending_question_count_by_ticket: HashMap<TicketId, u64>,
    child_count_by_ticket: HashMap<TicketId, u64>,
    parent_by_ticket: HashMap<TicketId, TicketId>,
    stopped_goals: HashSet<GoalId>,
    stopped_tickets: HashSet<TicketId>,
    stops: PersistedStopControls,
}

impl TicketEnrichmentContext {
    fn is_ticket_stopped(&self, ticket: &TicketRecord) -> bool {
        if self.stopped_goals.contains(&ticket.goal_id) || self.stopped_tickets.contains(&ticket.id)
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

    fn summarize(&self, ticket: &TicketRecord) -> OwnerTicketSummary {
        let agent = ticket
            .assigned_agent_id
            .as_ref()
            .and_then(|id| self.agent_by_id.get(id));

        OwnerTicketSummary {
            id: ticket.id.clone(),
            org_id: ticket.org_id.clone(),
            project_id: ticket.project_id.clone(),
            goal_id: ticket.goal_id.clone(),
            goal_title: self.goal_title_by_id.get(&ticket.goal_id).cloned(),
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
            stopped_goals: 0,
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
        },
        active_goals: Vec::new(),
        stage_counts: empty_stage_counts(),
        projects: Vec::new(),
        agents: Vec::new(),
    }
}

fn empty_stage_counts() -> Vec<StageCount> {
    TicketStage::ALL
        .into_iter()
        .map(|stage| StageCount { stage, count: 0 })
        .collect()
}

fn compute_stage_counts(tickets: &[TicketRecord]) -> Vec<StageCount> {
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
    for (goal_id, ctrl) in &stops.goals {
        if goal_id == &ticket.goal_id {
            out.push(TicketStopControlItem {
                scope: StopScope::Goal,
                target_id: goal_id.as_str().to_string(),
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

fn saved_view_to_item(record: SavedViewRecord) -> SavedViewItem {
    SavedViewItem {
        id: record.id,
        org_id: record.org_id,
        name: record.name,
        layout: record.layout,
        filters: record.filters,
        created_at: record.created_at,
        updated_at: record.updated_at,
    }
}

fn validate_non_empty_bounded(
    raw: &str,
    max_len: usize,
    empty_msg: &'static str,
    too_long_msg: &'static str,
) -> Result<String, OwnerError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(OwnerError::BadRequest(empty_msg));
    }
    if trimmed.len() > max_len {
        return Err(OwnerError::BadRequest(too_long_msg));
    }
    Ok(trimmed.to_string())
}

fn validate_blocker_input(input: &BlockerInput) -> Result<(String, String, String), OwnerError> {
    let reason = validate_non_empty_bounded(
        &input.reason,
        MAX_BLOCKER_FIELD_LEN,
        "blocker reason must not be empty",
        "blocker reason exceeds maximum length",
    )?;
    let owner = validate_non_empty_bounded(
        &input.owner,
        MAX_BLOCKER_FIELD_LEN,
        "blocker owner must not be empty",
        "blocker owner exceeds maximum length",
    )?;
    let next_action = validate_non_empty_bounded(
        &input.next_action,
        MAX_BLOCKER_FIELD_LEN,
        "blocker next_action must not be empty",
        "blocker next_action exceeds maximum length",
    )?;
    Ok((reason, owner, next_action))
}

fn parse_optional_project_id(raw: Option<&str>) -> Result<Option<ProjectId>, OwnerError> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => ProjectId::new(s)
            .map(Some)
            .map_err(|_| OwnerError::BadRequest("invalid project_id filter")),
        None => Ok(None),
    }
}

fn parse_optional_goal_id(raw: Option<&str>) -> Result<Option<GoalId>, OwnerError> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => GoalId::new(s)
            .map(Some)
            .map_err(|_| OwnerError::BadRequest("invalid goal_id filter")),
        None => Ok(None),
    }
}

fn parse_optional_agent_id(raw: Option<&str>) -> Result<Option<AgentId>, OwnerError> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => AgentId::new(s)
            .map(Some)
            .map_err(|_| OwnerError::BadRequest("invalid agent_id filter")),
        None => Ok(None),
    }
}

fn normalize_optional_search_filter(raw: Option<&str>) -> Result<Option<String>, OwnerError> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) if s.len() > MAX_SEARCH_QUERY_LEN => Err(OwnerError::BadRequest(
            "search query exceeds maximum length",
        )),
        Some(s) => Ok(Some(s.to_ascii_lowercase())),
        None => Ok(None),
    }
}

fn validate_saved_view_id(raw: &str) -> Result<(), OwnerError> {
    if raw.is_empty()
        || raw.len() > MAX_SAVED_VIEW_ID_LEN
        || !raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(OwnerError::BadRequest("invalid saved view identifier"));
    }
    Ok(())
}

fn contains_ci(haystack: &str, needle_lower: &str) -> bool {
    haystack.to_ascii_lowercase().contains(needle_lower)
}

fn ticket_matches_query(ticket: &TicketRecord, needle_lower: &str) -> bool {
    contains_ci(ticket.id.as_str(), needle_lower)
        || contains_ci(&ticket.title, needle_lower)
        || contains_ci(&ticket.description, needle_lower)
        || contains_ci(ticket.project_id.as_str(), needle_lower)
        || contains_ci(ticket.goal_id.as_str(), needle_lower)
        || ticket
            .linear_issue_id
            .as_deref()
            .is_some_and(|id| contains_ci(id, needle_lower))
        || ticket.workflow.blocker().is_some_and(|b| {
            contains_ci(&b.reason, needle_lower)
                || contains_ci(&b.owner, needle_lower)
                || contains_ci(&b.next_action, needle_lower)
        })
}

const fn runtime_label(runtime: RuntimeKind) -> &'static str {
    match runtime {
        RuntimeKind::Codex => "codex",
        RuntimeKind::CursorCloud => "cursor_cloud cursor cloud",
        RuntimeKind::Antigravity => "antigravity",
    }
}

fn map_workflow_error(err: WorkflowError) -> OwnerError {
    match err {
        WorkflowError::IncompleteBlockerMetadata
        | WorkflowError::BlockedRequiresMetadata
        | WorkflowError::UnexpectedBlockerMetadata => {
            OwnerError::BadRequest("blocker reason, owner, and next_action must not be empty")
        }
        WorkflowError::AlreadyBlocked => OwnerError::Conflict("ticket is already blocked"),
        WorkflowError::CannotBlockDone => OwnerError::Conflict("cannot block a completed ticket"),
        WorkflowError::NotBlocked => OwnerError::Conflict("ticket is not currently blocked"),
        WorkflowError::InvalidPriorStage => OwnerError::Conflict("invalid blocker prior stage"),
        WorkflowError::MustUnblockFirst => {
            OwnerError::Conflict("blocked ticket must be unblocked first")
        }
        WorkflowError::CompletionRequirementsUnmet => {
            OwnerError::Conflict("ticket completion requirements are unmet")
        }
        WorkflowError::InvalidCompletionStage { .. } => {
            OwnerError::Conflict("ticket is not in a valid stage for completion")
        }
        WorkflowError::CodeTicketRequiresPrMerge => {
            OwnerError::Conflict("code ticket completion requires merged PR and verification")
        }
        WorkflowError::NonCodeTicketCannotUseReviewGate => {
            OwnerError::Conflict("non-code ticket cannot use PR review gate")
        }
        WorkflowError::InvalidTransition { .. }
        | WorkflowError::UseCompleteForDone
        | WorkflowError::PullRequestMismatch { .. }
        | WorkflowError::ReviewGate(_) => OwnerError::Conflict("invalid ticket stage transition"),
    }
}

fn generate_random_hex_id(prefix: &str) -> Result<String, OwnerError> {
    let mut bytes = [0u8; 8];
    OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(|_| OwnerError::Internal)?;
    let mut out = String::with_capacity(prefix.len() + 16);
    out.push_str(prefix);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    Ok(out)
}

fn generate_ticket_id() -> Result<TicketId, OwnerError> {
    let raw = generate_random_hex_id("tkt_")?;
    TicketId::new(raw).map_err(|_| OwnerError::Internal)
}

fn generate_saved_view_id() -> Result<String, OwnerError> {
    generate_random_hex_id("view_")
}
