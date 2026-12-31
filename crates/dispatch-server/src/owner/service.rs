//! Owner workspace API business logic: Dashboard aggregation, Kanban board queries/mutations,
//! TicketWorkflow stage transitions, Stop Ticket controls, Global Search, and Saved Views.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex};

use chrono::Utc;
use dispatch_core::{
    Agent, AgentId, AgentStatus, ChatSessionId, ChatTurnStatus, CommsTurnStatus, ExecutionOutcome,
    OrgId, ProductId, ProjectGuardrails, ProjectId, ReviewGate, ReviewGateBlockReason,
    ReviewGateDecision, RoomId, RuntimeKind, ServerConfig, StopControl, StopScope, TicketId,
    TicketKind, TicketStage, TicketWorkflow,
};
use rand::TryRngCore as _;
use rand::rngs::OsRng;

use crate::db::{
    ExecutionRunRecord, PendingQuestionStatus, PersistedStopControls, ProjectStatus,
    SavedViewRecord, TicketRecord,
};
use crate::runtime::ExecutionSupervisor;

use super::OwnerError;
use super::backend::{
    AgentChatSessionRecord, CommsRoomRecord, OwnerBackend, TicketMutation, TicketWorkflowMutation,
    ValidatedBlocker,
};
use super::types::{
    ActiveExecutionSummary, AgentPresenceState, AgentPulseSummary, AttentionItem,
    AttentionItemKind, AttentionSeverity, BlockerInput, CreateSavedViewRequest,
    CreateTicketRequest, DashboardAttentionSummary, DashboardProjectSummary, DashboardResponse,
    DeleteSavedViewResponse, LiveActivityKind, LiveActivitySummary, OwnerAgentSummary,
    OwnerProductSummary, OwnerTicketDetailResponse, OwnerTicketSummary, ResumeTicketResponse,
    ReviewGateStatusKind, RuntimePulseSummary, SavedViewItem, SavedViewListResponse,
    SearchAgentHit, SearchProductHit, SearchProjectHit, SearchTicketHit, StageCount,
    StopTicketRequest, StopTicketResponse, TicketExecutionItem, TicketListQuery,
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
    pub(super) backend: Arc<dyn OwnerBackend>,
    pub(super) config: Arc<ServerConfig>,
    pub(super) supervisor: Option<Arc<ExecutionSupervisor>>,
    pub(super) in_flight_chat_turns: Arc<StdMutex<HashSet<(OrgId, ChatSessionId)>>>,
}

impl OwnerService {
    pub fn new(backend: Arc<dyn OwnerBackend>, config: Arc<ServerConfig>) -> Self {
        Self {
            backend,
            config,
            supervisor: None,
            in_flight_chat_turns: Arc::new(StdMutex::new(HashSet::new())),
        }
    }

    /// Attaches an [`ExecutionSupervisor`] so owner unknown-outcome hold reconciliations also
    /// release live in-memory supervisor locks and adapter slots.
    pub fn with_execution_supervisor(mut self, supervisor: Arc<ExecutionSupervisor>) -> Self {
        self.supervisor = Some(supervisor);
        self
    }

    /// Replaces the backing [`OwnerBackend`] while preserving server config and any attached
    /// [`ExecutionSupervisor`].
    pub(crate) fn with_backend(mut self, backend: Arc<dyn OwnerBackend>) -> Self {
        self.backend = backend;
        self
    }

    /// Returns any attached [`ExecutionSupervisor`].
    pub fn execution_supervisor(&self) -> Option<&Arc<ExecutionSupervisor>> {
        self.supervisor.as_ref()
    }

    pub fn backend(&self) -> &Arc<dyn OwnerBackend> {
        &self.backend
    }

    pub fn public_url(&self) -> &str {
        &self.config.public_url
    }

    /// Resolves the target organization for an owner request.
    ///
    /// When `requested` is `Some`, validates its format and verifies the organization exists
    /// (failing closed with `404` when absent). When `None`, deterministically selects the first
    /// organization by sorted ID, or `Ok(None)` when the workspace has no organizations yet.
    pub(crate) async fn resolve_org(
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

    pub(crate) async fn resolve_required_org(
        &self,
        requested: Option<&OrgId>,
    ) -> Result<OrgId, OwnerError> {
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
            let guardrails = super::backend::effective_project_guardrails(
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

        // Validate product and project belong to org, are active/paused, and match.
        let product_record = self
            .backend
            .get_product(&org_id, &req.product_id)
            .await?
            .ok_or(OwnerError::NotFound("product not found in organization"))?;
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create tickets under an archived product",
            ));
        }
        let product = self
            .backend
            .get_product_policy(&org_id, &req.product_id)
            .await?;
        if product.is_none() {
            return Err(OwnerError::NotFound("product not found in organization"));
        }

        let project = self
            .backend
            .get_project(&org_id, &req.project_id)
            .await?
            .ok_or(OwnerError::NotFound("project not found in organization"))?;
        if project.product_id != req.product_id {
            return Err(OwnerError::BadRequest(
                "project does not belong to the specified product",
            ));
        }
        // Reject ticket creation against terminal projects (`Completed` / `Cancelled`).
        // `Paused` projects remain open to owner backlog/ready planning (matching QuickAddModal).
        if matches!(
            project.status,
            ProjectStatus::Completed | ProjectStatus::Cancelled
        ) {
            return Err(OwnerError::Conflict(
                "cannot create tickets under a completed or cancelled project",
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
            if parent.product_id != req.product_id || parent.project_id != req.project_id {
                return Err(OwnerError::BadRequest(
                    "parent ticket must belong to the same product and project",
                ));
            }
        }

        let now = Utc::now();
        let ticket_id = generate_ticket_id()?;
        let record = TicketRecord {
            id: ticket_id.clone(),
            org_id: org_id.clone(),
            product_id: req.product_id,
            project_id: req.project_id,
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
        let validated_blocker = req
            .blocker
            .as_ref()
            .map(validate_blocker_input)
            .transpose()?;

        let assign_agent = if req.clear_assigned_agent {
            Some(None)
        } else {
            req.assigned_agent_id.map(Some)
        };

        let workflow = if req.stage.is_none() && validated_blocker.is_none() {
            TicketWorkflowMutation::None
        } else {
            TicketWorkflowMutation::Patch {
                stage: req.stage,
                blocker: validated_blocker,
                verified: req.verified.unwrap_or(false),
                pr_merged: req.pr_merged.unwrap_or(false),
            }
        };

        let mutation = TicketMutation {
            title: validated_title,
            description: req.description,
            assign_agent,
            workflow,
        };

        // Atomically locks ticket (and linked review gates when targeting Done), validates all
        // invariants against the live locked row, and commits metadata/assignee/workflow together.
        let found = self
            .backend
            .mutate_ticket(&org_id, ticket_id, &mutation)
            .await?;
        if !found {
            return Err(OwnerError::NotFound("ticket not found"));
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

        let validated_blocker = req
            .blocker
            .as_ref()
            .map(validate_blocker_input)
            .transpose()?;

        let mutation = TicketMutation {
            title: None,
            description: None,
            assign_agent: None,
            workflow: TicketWorkflowMutation::TransitionStage {
                target_stage: req.target_stage,
                blocker: validated_blocker,
                verified: req.verified.unwrap_or(false),
                pr_merged: req.pr_merged.unwrap_or(false),
            },
        };

        let found = self
            .backend
            .mutate_ticket(&org_id, ticket_id, &mutation)
            .await?;
        if !found {
            return Err(OwnerError::NotFound("ticket not found"));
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
        let mut affected_executions = self
            .backend
            .set_ticket_stop(&org_id, ticket_id, &control)
            .await?;

        if let Some(ref supervisor) = self.supervisor {
            match supervisor
                .stop_ticket(&org_id, ticket_id, reason.clone())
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
                        ticket_id = %ticket_id,
                        error = %err,
                        "ExecutionSupervisor::stop_ticket failed after durable stop persistence"
                    );
                }
            }
        }

        Ok(StopTicketResponse {
            ticket_id: ticket_id.clone(),
            scope: StopScope::Ticket,
            reason,
            affected_executions,
            stopped_at: Utc::now(),
        })
    }

    /// `DELETE /api/v1/tickets/{ticket_id}/stop`
    pub async fn resume_ticket(
        &self,
        requested_org_id: Option<&str>,
        ticket_id: &TicketId,
    ) -> Result<ResumeTicketResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("ticket not found"));
        };

        let mut resumed = self.backend.clear_ticket_stop(&org_id, ticket_id).await?;

        if let Some(ref supervisor) = self.supervisor {
            match supervisor.resume_ticket(&org_id, ticket_id).await {
                Ok(cleared) => {
                    resumed = resumed || cleared;
                }
                Err(err) => {
                    let cleared_lock = supervisor.clear_ticket_stop_lock(ticket_id).await;
                    resumed = resumed || cleared_lock;
                    tracing::warn!(
                        org_id = %org_id,
                        ticket_id = %ticket_id,
                        cleared_lock,
                        error = %err,
                        "ExecutionSupervisor::resume_ticket store clear failed after durable stop clearance; released in-memory lock"
                    );
                }
            }
        }

        Ok(ResumeTicketResponse {
            ticket_id: ticket_id.clone(),
            resumed,
            resumed_at: Utc::now(),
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
                projects: Vec::new(),
                products: Vec::new(),
                agents: Vec::new(),
            });
        };

        let needle = trimmed_q.to_ascii_lowercase();

        let product_records = self.backend.list_products_for_org(&org_id).await?;
        let product_policies = self.backend.list_product_policies_for_org(&org_id).await?;
        let policy_by_product: HashMap<&ProductId, &dispatch_core::ProductPolicy> =
            product_policies
                .iter()
                .map(|p| (&p.product_id, p))
                .collect();
        let product_name_by_id: HashMap<&ProductId, &str> = product_records
            .iter()
            .map(|p| (p.product.id(), p.product.name()))
            .collect();

        let tickets: Vec<SearchTicketHit> = self
            .backend
            .list_tickets_for_org(&org_id)
            .await?
            .into_iter()
            .filter(|t| ticket_matches_query(t, &needle))
            .take(limit)
            .map(|t| SearchTicketHit {
                product_name: product_name_by_id
                    .get(&t.product_id)
                    .map(|name| (*name).to_string()),
                id: t.id,
                product_id: t.product_id,
                project_id: t.project_id,
                title: t.title,
                stage: t.workflow.stage(),
                kind: t.workflow.kind(),
            })
            .collect();

        let projects: Vec<SearchProjectHit> = self
            .backend
            .list_projects_for_org(&org_id)
            .await?
            .into_iter()
            .filter(|g| {
                let prod_name_matches = product_name_by_id
                    .get(&g.product_id)
                    .is_some_and(|name| contains_ci(name, &needle));
                contains_ci(g.id.as_str(), &needle)
                    || contains_ci(&g.title, &needle)
                    || contains_ci(&g.description, &needle)
                    || contains_ci(g.product_id.as_str(), &needle)
                    || prod_name_matches
            })
            .take(limit)
            .map(|g| SearchProjectHit {
                product_name: product_name_by_id
                    .get(&g.product_id)
                    .map(|name| (*name).to_string()),
                id: g.id,
                product_id: g.product_id,
                title: g.title,
                status: g.status.into(),
            })
            .collect();

        let products: Vec<SearchProductHit> = product_records
            .iter()
            .filter(|rec| {
                let prod = &rec.product;
                let repos_match = policy_by_product.get(prod.id()).is_some_and(|p| {
                    p.scope
                        .repositories()
                        .iter()
                        .any(|r| contains_ci(r.as_str(), &needle))
                });
                contains_ci(prod.id().as_str(), &needle)
                    || contains_ci(prod.name(), &needle)
                    || contains_ci(prod.slug(), &needle)
                    || contains_ci(prod.description(), &needle)
                    || repos_match
            })
            .take(limit)
            .map(|rec| {
                let prod = &rec.product;
                SearchProductHit {
                    product_id: prod.id().clone(),
                    name: prod.name().to_string(),
                    slug: prod.slug().to_string(),
                    status: prod.status(),
                    allowed_repositories: policy_by_product
                        .get(prod.id())
                        .map(|p| {
                            p.scope
                                .repositories()
                                .iter()
                                .map(|r| r.as_str().to_string())
                                .collect()
                        })
                        .unwrap_or_default(),
                }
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
            projects,
            products,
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

struct TicketEnrichmentContext {
    agent_by_id: HashMap<AgentId, Agent>,
    product_name_by_id: HashMap<ProductId, String>,
    active_project_ids: HashSet<ProjectId>,
    project_title_by_id: HashMap<ProjectId, String>,
    active_outcome_by_ticket: HashMap<TicketId, ExecutionOutcome>,
    pending_question_count_by_ticket: HashMap<TicketId, u64>,
    child_count_by_ticket: HashMap<TicketId, u64>,
    parent_by_ticket: HashMap<TicketId, TicketId>,
    stopped_projects: HashSet<ProjectId>,
    stopped_tickets: HashSet<TicketId>,
    stops: PersistedStopControls,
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

    fn summarize(&self, ticket: &TicketRecord) -> OwnerTicketSummary {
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

pub(super) struct CollectedLiveActivities {
    pub(super) active_activities: Vec<LiveActivitySummary>,
    pub(super) primary_by_agent: HashMap<AgentId, LiveActivitySummary>,
}

impl OwnerService {
    /// Assembles unified live agent activities across active ticket executions,
    /// active/queued `/chat` turns, and active/queued `/comms` room turns for `org_id`.
    pub(super) async fn collect_live_activities(
        &self,
        org_id: &OrgId,
        agents: &[Agent],
        executions: &[ExecutionRunRecord],
        tickets: &[TicketRecord],
    ) -> Result<CollectedLiveActivities, OwnerError> {
        let agent_by_id: HashMap<&AgentId, &Agent> = agents.iter().map(|a| (a.id(), a)).collect();
        let ticket_by_id: HashMap<&TicketId, &TicketRecord> =
            tickets.iter().map(|t| (&t.id, t)).collect();

        let mut active_activities = Vec::new();

        // 1. Active ticket executions holding ownership locks.
        for run in executions {
            let outcome = run.record.outcome();
            if !outcome.holds_ownership_lock() {
                continue;
            }
            let agent = agent_by_id.get(run.record.agent_id()).copied();
            let ticket = ticket_by_id.get(run.record.ticket_id()).copied();
            let status =
                if outcome == ExecutionOutcome::UnknownHold || run.record.hold_reason().is_some() {
                    "held"
                } else if outcome == ExecutionOutcome::Cancelling
                    || run.record.stop_requested().is_some()
                {
                    "stopping"
                } else {
                    "running"
                };
            active_activities.push(LiveActivitySummary {
                id: run.record.execution_id().as_str().to_string(),
                kind: LiveActivityKind::Ticket,
                title: ticket
                    .map(|t| t.title.clone())
                    .unwrap_or_else(|| run.record.ticket_id().as_str().to_string()),
                agent_id: run.record.agent_id().clone(),
                agent_name: agent
                    .map(|a| a.name().to_string())
                    .unwrap_or_else(|| run.record.agent_id().as_str().to_string()),
                runtime: agent.map(|a| a.runtime()).unwrap_or(RuntimeKind::Codex),
                status: status.to_string(),
                started_at: run.started_at,
                ticket_id: Some(run.record.ticket_id().clone()),
                project_id: Some(run.record.project_id().clone()),
                chat_session_id: None,
                comms_room_id: None,
                hold_reason: run.record.hold_reason().map(str::to_string),
            });
        }

        // 2. Active or queued `/chat` turns strictly scoped to `org_id`.
        let active_chat_turns = self.backend.list_active_chat_turns().await?;
        let mut chat_session_cache: HashMap<ChatSessionId, Option<AgentChatSessionRecord>> =
            HashMap::new();
        for turn in active_chat_turns {
            if &turn.org_id != org_id || !turn.status.is_active() {
                continue;
            }
            let status = match turn.status {
                ChatTurnStatus::Running => "running",
                ChatTurnStatus::Queued => "queued",
                _ => continue,
            };
            let session = if let Some(cached) = chat_session_cache.get(&turn.session_id) {
                cached.as_ref()
            } else {
                let fetched = self
                    .backend
                    .get_chat_session(org_id, &turn.session_id)
                    .await?;
                chat_session_cache.insert(turn.session_id.clone(), fetched);
                chat_session_cache
                    .get(&turn.session_id)
                    .and_then(Option::as_ref)
            };
            let Some(session) = session else {
                continue;
            };
            let Some(agent) = agent_by_id.get(&session.agent_id).copied() else {
                continue;
            };
            let title = {
                let trimmed = session.title.trim();
                if trimmed.is_empty() {
                    "Agent Chat".to_string()
                } else {
                    trimmed.to_string()
                }
            };
            active_activities.push(LiveActivitySummary {
                id: turn.id.as_str().to_string(),
                kind: LiveActivityKind::Chat,
                title,
                agent_id: agent.id().clone(),
                agent_name: agent.name().to_string(),
                runtime: agent.runtime(),
                status: status.to_string(),
                started_at: turn.started_at.unwrap_or(turn.created_at),
                ticket_id: session.ticket_id.clone(),
                project_id: session.project_id.clone(),
                chat_session_id: Some(turn.session_id.clone()),
                comms_room_id: None,
                hold_reason: None,
            });
        }

        // 3. Active or queued `/comms` room turns strictly scoped to `org_id`.
        let active_comms_turns = self.backend.list_active_comms_turns().await?;
        let mut comms_room_cache: HashMap<RoomId, Option<CommsRoomRecord>> = HashMap::new();
        for turn in active_comms_turns {
            if &turn.org_id != org_id || !turn.status.is_active() {
                continue;
            }
            let status = match turn.status {
                CommsTurnStatus::Running => "running",
                CommsTurnStatus::Queued => "queued",
                _ => continue,
            };
            let Some(agent) = agent_by_id.get(&turn.target_agent_id).copied() else {
                continue;
            };
            let room = if let Some(cached) = comms_room_cache.get(&turn.room_id) {
                cached.as_ref()
            } else {
                let fetched = self.backend.get_comms_room(org_id, &turn.room_id).await?;
                comms_room_cache.insert(turn.room_id.clone(), fetched);
                comms_room_cache.get(&turn.room_id).and_then(Option::as_ref)
            };
            let title = room
                .map(|r| r.title.trim())
                .filter(|t| !t.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| "Agent Room".to_string());
            active_activities.push(LiveActivitySummary {
                id: turn.id.as_str().to_string(),
                kind: LiveActivityKind::Comms,
                title,
                agent_id: agent.id().clone(),
                agent_name: agent.name().to_string(),
                runtime: agent.runtime(),
                status: status.to_string(),
                started_at: turn.started_at.unwrap_or(turn.created_at),
                ticket_id: room.and_then(|r| r.ticket_id.clone()),
                project_id: room.and_then(|r| r.project_id.clone()),
                chat_session_id: None,
                comms_room_id: Some(turn.room_id.clone()),
                hold_reason: None,
            });
        }

        active_activities.sort_by(|a, b| {
            activity_sort_rank(a)
                .cmp(&activity_sort_rank(b))
                .then_with(|| b.started_at.cmp(&a.started_at))
                .then_with(|| a.id.cmp(&b.id))
        });

        let mut primary_by_agent: HashMap<AgentId, LiveActivitySummary> = HashMap::new();
        for activity in &active_activities {
            match primary_by_agent.get(&activity.agent_id) {
                Some(existing) if !activity_outranks_for_agent(activity, existing) => {}
                _ => {
                    primary_by_agent.insert(activity.agent_id.clone(), activity.clone());
                }
            }
        }

        Ok(CollectedLiveActivities {
            active_activities,
            primary_by_agent,
        })
    }
}

fn activity_sort_rank(activity: &LiveActivitySummary) -> u8 {
    match activity.status.as_str() {
        "held" => 0,
        "stopping" => 1,
        "running" => 2,
        "queued" => 3,
        _ => 4,
    }
}

fn agent_primary_activity_rank(activity: &LiveActivitySummary) -> (u8, u8) {
    match (activity.kind, activity.status.as_str()) {
        (LiveActivityKind::Ticket, "held") => (0, 0),
        (LiveActivityKind::Ticket, "stopping") => (0, 1),
        (LiveActivityKind::Ticket, _) => (0, 2),
        (LiveActivityKind::Chat | LiveActivityKind::Comms, "running") => (1, 0),
        (LiveActivityKind::Chat | LiveActivityKind::Comms, "queued") => (2, 0),
        _ => (3, 0),
    }
}

fn activity_outranks_for_agent(
    candidate: &LiveActivitySummary,
    existing: &LiveActivitySummary,
) -> bool {
    agent_primary_activity_rank(candidate)
        .cmp(&agent_primary_activity_rank(existing))
        .then_with(|| existing.started_at.cmp(&candidate.started_at))
        .then_with(|| candidate.id.cmp(&existing.id))
        .is_lt()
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

fn empty_stage_counts() -> Vec<StageCount> {
    TicketStage::ALL
        .into_iter()
        .map(|stage| StageCount { stage, count: 0 })
        .collect()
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

pub(super) fn validate_non_empty_bounded(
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

fn validate_blocker_input(input: &BlockerInput) -> Result<ValidatedBlocker, OwnerError> {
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
    Ok(ValidatedBlocker {
        reason,
        owner,
        next_action,
    })
}

pub(super) fn parse_optional_product_id(
    raw: Option<&str>,
) -> Result<Option<ProductId>, OwnerError> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => ProductId::new(s)
            .map(Some)
            .map_err(|_| OwnerError::BadRequest("invalid product_id filter")),
        None => Ok(None),
    }
}

pub(super) fn parse_optional_project_id(
    raw: Option<&str>,
) -> Result<Option<ProjectId>, OwnerError> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => ProjectId::new(s)
            .map(Some)
            .map_err(|_| OwnerError::BadRequest("invalid project_id filter")),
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
        || contains_ci(ticket.product_id.as_str(), needle_lower)
        || contains_ci(ticket.project_id.as_str(), needle_lower)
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

pub(super) fn generate_random_hex_id(prefix: &str) -> Result<String, OwnerError> {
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
