//! Extended owner workspace business logic: Decision Inbox, Agents & Teams,
//! Projects & Routines, Products & Settings, and grounded Workspace AI Chat.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex};

use chrono::Utc;
use dispatch_core::{
    ActionType, Agent, AgentId, AgentStatus, ChatAutonomyMode, ChatMessageId, ChatMessageRole,
    ChatMessageStatus, ChatScopeKind, ChatSessionId, DecisionCard, DecisionCardId,
    DecisionCardKind, DecisionResolution, MAX_PRODUCT_DESCRIPTION_LEN, MAX_PRODUCT_NAME_LEN,
    OperatorId, OrgId, PolicyScope, Product, ProductId, ProductPolicy, ProductStatus, ProjectId,
    ProjectScope, ProjectUsage, RepoIdentifier, RuntimeKind, StopControl, StopScope, TeamId,
    TicketId, TicketStage, compute_effective_chat_autonomy, default_chat_session_title,
    slugify_product_name, validate_chat_base_ref, validate_chat_message_content,
    validate_chat_scope_binding, validate_chat_session_title, validate_product_slug,
};
use serde_json::{Value, json};

use crate::auth::{AuthError, AuthService, OwnerPrincipal};
use crate::db::{
    ArtifactReference, LinearTeamStatusMapping, ProjectRecord, ProjectStatus, RoutineRecord,
    TicketRecord,
};
use crate::storage::Redactor;
use crate::writing::WritingPipeline;

use super::OwnerError;
use super::ai::{AgentChatPersona, WorkspaceAiHarnessError, WorkspaceAiService};
use super::backend::{
    AgentChatMessageRecord, AgentChatSessionRecord, AgentConfigMutation, AppendChatMessageInput,
    ChatSessionMutation, DecisionCardRecord, DecisionCardResolutionPlan, NewChatSessionInput,
    OwnerBackend, ProductMutation, ProductPolicyMutation, ResolveDecisionCardInput,
    RoutineMutation, effective_project_guardrails, extract_card_options,
    resolve_locked_decision_card,
};
use super::service::{
    OwnerService, generate_random_hex_id, parse_optional_product_id, parse_optional_project_id,
    validate_non_empty_bounded,
};
use super::types::{
    ActiveExecutionSummary, AgentChatMessageItem, AgentChatSessionDetailResponse,
    AgentChatSessionSummary, AgentPresenceState, AgentWorkerTokenMetadata, AgentsTeamsResponse,
    AiChatRole, ChatContextUsage, ChatSessionListQuery, ChatSessionListResponse, ChatSubAgentItem,
    ChatSubAgentStatus, CreateAgentRequest, CreateChatSessionRequest, CreateProductRequest,
    CreateProjectRequest, CreateRosterRequest, CreateRosterRequestResponse, CreateRoutineRequest,
    GuardrailDefaultsSummary, InboxCardItem, InboxCardStatus, InboxEvidenceItem,
    InboxFollowUpQuestion, InboxListQuery, InboxListResponse, InboxResolutionAction,
    InboxResolutionSummary, InboxStatusFilter, LinearStageMappingEntry, OidcSettingsSummary,
    OwnerAgentDetail, OwnerAgentStatus, OwnerDecisionCardKind, OwnerProductDetail,
    OwnerProjectDetail, OwnerRoutineItem, OwnerSettingsResponse, OwnerTeamItem, PolicyScopeSummary,
    PostChatMessageRequest, PostChatMessageResponse, ProductListResponse, ProjectListQuery,
    ProjectListResponse, ResolveInboxCardRequest, ResolveInboxCardResponse, ResumeProjectResponse,
    RosterChangeAction, RotateAgentTokenRequest, RotateAgentTokenResponse, RoutineListResponse,
    StopProjectRequest, StopProjectResponse, TeamLinearMappingsItem, UpdateAgentConfigRequest,
    UpdateChatSessionRequest, UpdateLinearMappingsRequest, UpdateProductPolicyRequest,
    UpdateProductRequest, UpdateRoutineRequest, WorkspaceAiChatRequest, WorkspaceAiChatResponse,
    WorkspaceAiChatStatus, WritingPipelineStatusSummary,
};

const MAX_SHORT_LABEL_LEN: usize = 128;
const MAX_NOTE_LEN: usize = 4096;
const MAX_TITLE_LEN: usize = 256;
const MAX_DESCRIPTION_LEN: usize = 16_384;
const MAX_CRON_LEN: usize = 120;
const MAX_PROMPT_TEMPLATE_LEN: usize = 16_384;
const MAX_STOP_REASON_LEN: usize = 512;
const MAX_AI_MESSAGE_LEN: usize = 4096;
const MAX_AI_HISTORY_TURNS: usize = 10;
const MAX_AI_CONTEXT_REPOS: usize = 25;
const MAX_AI_CONTEXT_BYTES: usize = 8192;
const MAX_AI_HISTORY_TURN_LEN: usize = 4096;
const MAX_LINEAR_FIELD_LEN: usize = 128;
const MAX_ROUTINE_ID_LEN: usize = 128;
const MAX_AGENT_CHAT_HISTORY_TURNS: usize = 16;
const MAX_AGENT_CHAT_CONTEXT_PROJECTS: usize = 12;
const MAX_AGENT_CHAT_CONTEXT_TICKETS: usize = 10;

impl OwnerService {
    // -----------------------------------------------------------------------
    // 1. Decision Inbox (`/api/v1/inbox/*`)
    // -----------------------------------------------------------------------

    /// `GET /api/v1/inbox`
    pub async fn list_inbox(&self, query: InboxListQuery) -> Result<InboxListResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(query.org_id.as_deref()).await? else {
            return Ok(InboxListResponse {
                org_id: None,
                cards: Vec::new(),
                pending_count: 0,
                resolved_count: 0,
                total: 0,
            });
        };

        let product_filter = parse_optional_product_id(query.product_id.as_deref())?;
        let project_filter = parse_optional_project_id(query.project_id.as_deref())?;
        let status_filter = query.status.unwrap_or_default();

        let records = self.backend.list_decision_cards_for_org(&org_id).await?;
        let pending_agent_questions = self
            .backend
            .list_pending_agent_questions_for_org(&org_id)
            .await?;
        let ctx = self.load_inbox_enrichment(&org_id).await?;

        let question_by_card_id: HashMap<&DecisionCardId, &super::types::AgentQuestionItem> =
            pending_agent_questions
                .iter()
                .filter_map(|q| q.escalation_card_id.as_ref().map(|cid| (cid, q)))
                .collect();
        let existing_card_ids: std::collections::HashSet<&DecisionCardId> =
            records.iter().map(|r| r.card.id()).collect();

        let mut pending_count = 0u64;
        let mut resolved_count = 0u64;
        let mut cards = Vec::new();

        for rec in &records {
            let is_pending = rec.card.is_pending();
            if is_pending {
                pending_count += 1;
            } else {
                resolved_count += 1;
            }

            let status_matches = match status_filter {
                InboxStatusFilter::Pending => is_pending,
                InboxStatusFilter::Resolved => !is_pending,
                InboxStatusFilter::All => true,
            };
            if !status_matches {
                continue;
            }
            if let Some(kind_filter) = query.kind
                && map_card_kind(rec.card.kind()) != kind_filter
            {
                continue;
            }
            if let Some(ref product_id) = product_filter
                && rec.card.product_id() != product_id
            {
                continue;
            }
            if let Some(ref project_id) = project_filter
                && rec.card.project_id() != Some(project_id)
            {
                continue;
            }

            let mut item = ctx.format_card(rec);
            if let Some(ref rid) = item.comms_room_id {
                item.source_kind = Some("comms".to_string());
                item.chat_session_id = None;
                if let Some(linked_q) = question_by_card_id.get(rec.card.id()) {
                    item.question_id = Some(linked_q.id.clone());
                    item.deep_link_url = Some(format!(
                        "/comms?room={}&question={}",
                        rid.as_str(),
                        linked_q.id
                    ));
                } else {
                    item.deep_link_url = Some(format!("/comms?room={}", rid.as_str()));
                }
            } else {
                item.source_kind = Some("ticket".to_string());
            }
            cards.push(item);
        }

        // Option A lightweight triage projection: project pending `agent_questions` that are NOT
        // already represented by an existing `DecisionCard` (including workspace-scoped `/chat`
        // questions with `product_id: None`) so `/inbox` surfaces every pending owner question
        // with zero double-counting.
        let unlinked_questions: Vec<&super::types::AgentQuestionItem> = pending_agent_questions
            .iter()
            .filter(|q| {
                !q.escalation_card_id
                    .as_ref()
                    .is_some_and(|cid| existing_card_ids.contains(cid))
            })
            .collect();

        if !unlinked_questions.is_empty() {
            let chat_sessions = self.backend.list_chat_sessions_for_org(&org_id).await?;
            let chat_by_id: HashMap<&ChatSessionId, &super::backend::AgentChatSessionRecord> =
                chat_sessions.iter().map(|s| (&s.id, s)).collect();
            let mut room_by_id: HashMap<dispatch_core::RoomId, super::backend::CommsRoomRecord> =
                HashMap::new();
            let mut seen_room_ids: HashSet<&dispatch_core::RoomId> = HashSet::new();
            for q in &unlinked_questions {
                if let Some(ref rid) = q.comms_room_id
                    && seen_room_ids.insert(rid)
                    && let Some(room) = self.backend.get_comms_room(&org_id, rid).await?
                {
                    room_by_id.insert(rid.clone(), room);
                }
            }

            for q in unlinked_questions {
                pending_count += 1;

                if !matches!(
                    status_filter,
                    InboxStatusFilter::Pending | InboxStatusFilter::All
                ) {
                    continue;
                }
                if let Some(kind_filter) = query.kind
                    && kind_filter != OwnerDecisionCardKind::ClarificationQuestion
                {
                    continue;
                }

                let (resolved_product_id, resolved_project_id, resolved_ticket_id) =
                    if let Some(ref rid) = q.comms_room_id
                        && let Some(room) = room_by_id.get(rid)
                    {
                        (
                            room.product_id.clone(),
                            room.project_id.clone(),
                            room.ticket_id.clone(),
                        )
                    } else if let Some(ref sid) = q.chat_session_id
                        && let Some(session) = chat_by_id.get(sid)
                    {
                        (
                            session.product_id.clone(),
                            session.project_id.clone(),
                            session.ticket_id.clone(),
                        )
                    } else {
                        (None, None, None)
                    };

                if let Some(ref filter_pid) = product_filter
                    && resolved_product_id.as_ref() != Some(filter_pid)
                {
                    continue;
                }
                if let Some(ref filter_proj) = project_filter
                    && resolved_project_id.as_ref() != Some(filter_proj)
                {
                    continue;
                }

                let Ok(card_id) = DecisionCardId::new(q.id.clone()) else {
                    continue;
                };
                let product_name = resolved_product_id
                    .as_ref()
                    .and_then(|pid| ctx.product_name_by_id.get(pid).cloned())
                    .or_else(|| Some("Workspace".to_string()));
                let product_id = resolved_product_id
                    .unwrap_or_else(|| ProductId::new("workspace").expect("valid workspace id"));
                let project_title = resolved_project_id
                    .as_ref()
                    .and_then(|pid| ctx.project_title_by_id.get(pid).cloned());
                let ticket = resolved_ticket_id
                    .as_ref()
                    .and_then(|tid| ctx.ticket_by_id.get(tid));

                let (projected_chat_session_id, deep_link_url) = match q.source_kind {
                    super::types::AgentQuestionSourceKind::Chat => (
                        q.chat_session_id.clone(),
                        q.chat_session_id
                            .as_ref()
                            .map(|sid| format!("/chat?session={}&question={}", sid.as_str(), q.id)),
                    ),
                    super::types::AgentQuestionSourceKind::Comms => (
                        None,
                        q.comms_room_id
                            .as_ref()
                            .map(|rid| format!("/comms?room={}&question={}", rid.as_str(), q.id)),
                    ),
                };

                let why_you = q
                    .context
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .or_else(|| q.questions.first().map(|p| p.prompt.clone()))
                    .unwrap_or_else(|| q.title.clone());
                let recommendation = q
                    .questions
                    .first()
                    .and_then(|p| p.options.iter().find(|o| o.recommended))
                    .map(|o| format!("Recommended: {}", o.label))
                    .unwrap_or_else(|| {
                        "Open the conversation to answer this structured question.".to_string()
                    });
                let options = if q.questions.len() == 1 {
                    q.questions[0]
                        .options
                        .iter()
                        .map(|o| o.label.clone())
                        .collect()
                } else {
                    Vec::new()
                };
                let evidence = q
                    .questions
                    .iter()
                    .map(|p| InboxEvidenceItem {
                        kind: "question".to_string(),
                        label: p.header.clone().unwrap_or_else(|| "Question".to_string()),
                        reference: p.prompt.clone(),
                    })
                    .collect();
                let impact = q
                    .comms_room_title
                    .as_ref()
                    .map(|t| format!("Room: {t}"))
                    .unwrap_or_else(|| "Inline agent question awaiting your response.".to_string());

                cards.push(InboxCardItem {
                    id: card_id,
                    org_id: q.org_id.clone(),
                    product_id,
                    product_name,
                    project_id: resolved_project_id,
                    project_title,
                    ticket_id: resolved_ticket_id,
                    ticket_title: ticket.map(|t| t.title.clone()),
                    ticket_stage: ticket.map(|t| t.workflow.stage()),
                    requested_by: Some(q.asked_by_agent_id.clone()),
                    requested_by_name: Some(q.asked_by_agent_name.clone()),
                    title: q.title.clone(),
                    kind: OwnerDecisionCardKind::ClarificationQuestion,
                    status: InboxCardStatus::Pending,
                    why_you,
                    recommendation,
                    evidence,
                    impact,
                    after_your_answer:
                        "Your answer is delivered directly back to the agent so it can continue."
                            .to_string(),
                    options,
                    target_environment: None,
                    repository: None,
                    plan_sha256: None,
                    execution_id: None,
                    comms_room_id: q.comms_room_id.clone(),
                    source_kind: Some(q.source_kind.as_str().to_string()),
                    chat_session_id: projected_chat_session_id,
                    question_id: Some(q.id.clone()),
                    deep_link_url,
                    is_unknown_outcome_hold: false,
                    follow_up_questions: Vec::new(),
                    resolution: None,
                    created_at: q.created_at,
                    resolved_at: None,
                });
            }
        }

        // Pending cards oldest-first for FIFO triage; resolved cards newest-first.
        cards.sort_by(|a, b| match (a.status, b.status) {
            (InboxCardStatus::Pending, InboxCardStatus::Resolved) => std::cmp::Ordering::Less,
            (InboxCardStatus::Resolved, InboxCardStatus::Pending) => std::cmp::Ordering::Greater,
            (InboxCardStatus::Pending, InboxCardStatus::Pending) => {
                (a.created_at, a.id.as_str()).cmp(&(b.created_at, b.id.as_str()))
            }
            (InboxCardStatus::Resolved, InboxCardStatus::Resolved) => b
                .resolved_at
                .cmp(&a.resolved_at)
                .then_with(|| a.id.cmp(&b.id)),
        });

        let total = cards.len() as u64;
        Ok(InboxListResponse {
            org_id: Some(org_id),
            cards,
            pending_count,
            resolved_count,
            total,
        })
    }

    /// `POST /api/v1/inbox/{card_id}/resolve`
    pub async fn resolve_inbox_card(
        &self,
        owner: &OwnerPrincipal,
        requested_org_id: Option<&str>,
        card_id: &DecisionCardId,
        req: ResolveInboxCardRequest,
    ) -> Result<ResolveInboxCardResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("decision card not found"));
        };

        if let Some(ref note) = req.note
            && note.len() > MAX_NOTE_LEN
        {
            return Err(OwnerError::BadRequest(
                "resolution note exceeds maximum length",
            ));
        }
        if let Some(ref opt) = req.selected_option
            && opt.len() > MAX_NOTE_LEN
        {
            return Err(OwnerError::BadRequest(
                "selected_option exceeds maximum length",
            ));
        }

        let operator_id = derive_operator_id(owner);
        let input = ResolveDecisionCardInput {
            action: req.action,
            selected_option: req.selected_option,
            note: req.note,
            terminal_outcome: req.terminal_outcome,
            operator_id,
        };

        // If an ExecutionSupervisor is attached, pre-validate resolution eligibility against the
        // current card BEFORE touching the supervisor so invalid payloads (already resolved,
        // self-resolution, unexpected selected_option/terminal_outcome, etc.) never prematurely
        // release live holds. When the validated plan reconciles an unknown-outcome hold, reconcile
        // matching live supervisor execution(s) — both execution-scoped and ticket-scoped — before
        // committing the card resolution (leaving the card pending if reconciliation fails).
        if let Some(ref supervisor) = self.supervisor
            && let Some(existing) = self
                .backend
                .get_decision_card_record(&org_id, card_id)
                .await?
        {
            let pre_plan = resolve_locked_decision_card(
                &existing.card,
                &existing.inbox_metadata,
                &input,
                Utc::now(),
            )?;
            if let DecisionCardResolutionPlan::Resolved {
                hold_reconciliation: Some(target),
                ..
            } = pre_plan
            {
                let mut live_holds = Vec::new();
                if let Some(ref exec_id) = target.execution_id {
                    if let Some(sup_record) = supervisor.execution_record(exec_id).await
                        && sup_record.org_id() == &org_id
                        && sup_record.outcome() == dispatch_core::ExecutionOutcome::UnknownHold
                    {
                        live_holds.push(sup_record);
                    }
                } else if let Some(ticket_id) = existing.card.ticket_id() {
                    for exec_id in supervisor.unknown_hold_executions().await {
                        if let Some(sup_record) = supervisor.execution_record(&exec_id).await
                            && sup_record.org_id() == &org_id
                            && sup_record.ticket_id() == ticket_id
                            && sup_record.outcome() == dispatch_core::ExecutionOutcome::UnknownHold
                        {
                            live_holds.push(sup_record);
                        }
                    }
                }

                if !live_holds.is_empty() {
                    let agents = self.backend.list_agents_for_org(&org_id).await?;
                    let resolution_note = input
                        .note
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .unwrap_or_else(|| {
                            format!(
                                "Owner manually reconciled unknown-outcome hold as {}",
                                super::backend::terminal_outcome_str(target.terminal_outcome)
                            )
                        });
                    for sup_record in live_holds {
                        let runtime = agents
                            .iter()
                            .find(|a| a.id() == sup_record.agent_id())
                            .map(|a| a.runtime())
                            .ok_or(OwnerError::Conflict(
                                "agent for linked unknown-outcome hold execution was not found",
                            ))?;
                        supervisor
                            .reconcile_unknown_hold_manually(
                                sup_record.execution_id(),
                                runtime,
                                target.terminal_outcome,
                                resolution_note.clone(),
                            )
                            .await
                            .map_err(|_| {
                                OwnerError::Conflict(
                                    "failed to reconcile unknown-outcome hold execution; decision card remains pending",
                                )
                            })?;
                    }
                }
            }
        }

        let outcome = self
            .backend
            .resolve_decision_card_atomic(&org_id, card_id, &input)
            .await?;

        let ctx = self.load_inbox_enrichment(&org_id).await?;
        let card = ctx.format_card(&outcome.record);

        Ok(ResolveInboxCardResponse {
            card,
            answered_questions: outcome.answered_questions,
            ticket_unblocked: outcome.ticket_unblocked,
            comms_room_delivered: None,
        })
    }

    // -----------------------------------------------------------------------
    // 2. Agents & Teams (`/api/v1/agents*`)
    // -----------------------------------------------------------------------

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
        super::validate_runtime_chat_autonomy(req.runtime_kind, req.chat_autonomy_mode)?;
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
        req: super::comms_types::UpdateTeamRequest,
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
        let mutation = super::backend::TeamMutation {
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

    /// `POST /api/v1/agents/roster-requests`
    pub async fn create_roster_request(
        &self,
        req: CreateRosterRequest,
    ) -> Result<CreateRosterRequestResponse, OwnerError> {
        let org_id = self.resolve_required_org(req.org_id.as_ref()).await?;

        let justification = validate_non_empty_bounded(
            &req.justification,
            MAX_NOTE_LEN,
            "justification must not be empty",
            "justification exceeds maximum length",
        )?;

        let product_id = match req.product_id {
            Some(pid) => {
                let product_record = self
                    .backend
                    .get_product(&org_id, &pid)
                    .await?
                    .ok_or(OwnerError::NotFound("product not found in organization"))?;
                if product_record.product.status().is_archived() {
                    return Err(OwnerError::Conflict(
                        "cannot create roster request under an archived product",
                    ));
                }
                if self
                    .backend
                    .get_product_policy(&org_id, &pid)
                    .await?
                    .is_none()
                {
                    return Err(OwnerError::NotFound("product not found in organization"));
                }
                pid
            }
            None => {
                let products = self.backend.list_products_for_org(&org_id).await?;
                if products.is_empty() {
                    return Err(OwnerError::NotFound(
                        "no product configured in organization for decision card routing",
                    ));
                }
                products
                    .into_iter()
                    .find(|p| !p.product.status().is_archived())
                    .map(|p| p.product.id().clone())
                    .ok_or(OwnerError::Conflict(
                        "cannot create roster request because all organization products are archived",
                    ))?
            }
        };

        let target_agent = match req.target_agent_id {
            Some(ref agent_id) => {
                let agent = self.backend.get_agent(&org_id, agent_id).await?.ok_or(
                    OwnerError::NotFound("target agent not found in organization"),
                )?;
                Some(agent)
            }
            None => None,
        };

        let target_team =
            match req.target_team_id {
                Some(ref team_id) => {
                    let teams = self.backend.list_teams_for_org(&org_id).await?;
                    let team = teams.into_iter().find(|t| t.id() == team_id).ok_or(
                        OwnerError::NotFound("target team not found in organization"),
                    )?;
                    Some(team)
                }
                None => None,
            };

        let proposed_name = match req.proposed_name.as_deref() {
            Some(raw) => Some(validate_non_empty_bounded(
                raw,
                MAX_SHORT_LABEL_LEN,
                "proposed_name must not be empty",
                "proposed_name exceeds maximum length",
            )?),
            None => None,
        };
        let proposed_role = match req.proposed_role.as_deref() {
            Some(raw) => Some(validate_non_empty_bounded(
                raw,
                MAX_SHORT_LABEL_LEN,
                "proposed_role must not be empty",
                "proposed_role exceeds maximum length",
            )?),
            None => None,
        };

        let (title, summary, recommendation, impact, after_answer) = match req.action {
            RosterChangeAction::Hire => {
                let name = proposed_name.as_deref().ok_or(OwnerError::BadRequest(
                    "proposed_name is required for a hire roster request",
                ))?;
                let role = proposed_role.as_deref().ok_or(OwnerError::BadRequest(
                    "proposed_role is required for a hire roster request",
                ))?;
                let runtime_str = req
                    .proposed_runtime
                    .map(runtime_display_name)
                    .unwrap_or("Codex");
                let team_str = target_team
                    .as_ref()
                    .map(|t| t.name())
                    .unwrap_or("default team");
                (
                    format!("Roster Request: Hire {name} ({role})"),
                    format!(
                        "Hire new agent `{name}` as `{role}` on {team_str} running {runtime_str}. Justification: {justification}"
                    ),
                    format!(
                        "Approve onboarding `{name}` on {runtime_str} with explicit least-privilege credentials."
                    ),
                    format!(
                        "Adds a persistent `{runtime_str}` agent slot to {team_str}; credentials remain isolated until granted."
                    ),
                    "Approving records owner authorization in the decision audit trail for manual onboarding in Agents & Teams; no agent or token is provisioned automatically."
                        .to_string(),
                )
            }
            RosterChangeAction::Promote => {
                let agent = target_agent.as_ref().ok_or(OwnerError::BadRequest(
                    "target_agent_id is required for a promote roster request",
                ))?;
                let role = proposed_role.as_deref().ok_or(OwnerError::BadRequest(
                    "proposed_role is required for a promote roster request",
                ))?;
                (
                    format!("Roster Request: Promote {} to {role}", agent.name()),
                    format!(
                        "Promote agent `{}` ({}) from `{}` to `{role}`. Justification: {justification}",
                        agent.name(),
                        agent.id(),
                        agent.role()
                    ),
                    format!("Approve promoting `{}` to `{role}`.", agent.name()),
                    "Updates organizational reporting scope; credential grants are never inherited automatically."
                        .to_string(),
                    "Approving records owner authorization in the decision audit trail for follow-up role updates; no roster changes are applied automatically.".to_string(),
                )
            }
            RosterChangeAction::Reassign => {
                let agent = target_agent.as_ref().ok_or(OwnerError::BadRequest(
                    "target_agent_id is required for a reassign roster request",
                ))?;
                let dest = target_team
                    .as_ref()
                    .map(|t| format!("team `{}`", t.name()))
                    .or_else(|| {
                        req.proposed_runtime
                            .map(|rt| format!("runtime `{}`", runtime_display_name(rt)))
                    })
                    .unwrap_or_else(|| "updated assignment".to_string());
                (
                    format!("Roster Request: Reassign {}", agent.name()),
                    format!(
                        "Reassign agent `{}` ({}) to {dest}. Justification: {justification}",
                        agent.name(),
                        agent.id()
                    ),
                    format!("Approve reassigning `{}` to {dest}.", agent.name()),
                    "Changes team or runtime binding after active executions drain cleanly."
                        .to_string(),
                    "Approving records owner authorization in the decision audit trail for follow-up reassignment in Agents & Teams; no runtime or team bindings change automatically."
                        .to_string(),
                )
            }
            RosterChangeAction::Retire => {
                let agent = target_agent.as_ref().ok_or(OwnerError::BadRequest(
                    "target_agent_id is required for a retire roster request",
                ))?;
                (
                    format!("Roster Request: Retire {}", agent.name()),
                    format!(
                        "Retire agent `{}` ({}) from active roster. Justification: {justification}",
                        agent.name(),
                        agent.id()
                    ),
                    format!(
                        "Approve disabling `{}` and revoking its active worker tokens.",
                        agent.name()
                    ),
                    "Prevents new ticket assignments and revokes worker credentials without losing audit history."
                        .to_string(),
                    "Approving records owner authorization in the decision audit trail for manual retirement in Agents & Teams; no agent status or worker tokens are modified automatically."
                        .to_string(),
                )
            }
        };

        let card_id = DecisionCardId::new(generate_random_hex_id("card_")?)
            .map_err(|_| OwnerError::Internal)?;
        let card = DecisionCard::new(
            card_id.clone(),
            org_id.clone(),
            product_id,
            title,
            DecisionCardKind::PlanActionApproval {
                summary: summary.clone(),
                action: ActionType::ManageTickets,
                target_environment: None,
                repository: None,
            },
        )
        .map_err(|_| OwnerError::Internal)?;

        let mut evidence = vec![json!({
            "label": "Roster Change Justification",
            "kind": "roster_request",
            "reference": redact_text_for_inbox(&justification),
        })];
        if let Some(ref agent) = target_agent {
            evidence.push(json!({
                "label": "Target Agent",
                "kind": "agent",
                "reference": format!("{} ({})", agent.name(), agent.id()),
            }));
        }
        if let Some(ref team) = target_team {
            evidence.push(json!({
                "label": "Target Team",
                "kind": "team",
                "reference": format!("{} ({})", team.name(), team.key()),
            }));
        }

        let inbox_metadata = json!({
            "why_you": "Roster changes alter persistent agent capacity, reporting oversight, and credential boundaries, requiring explicit owner approval.",
            "recommendation": recommendation,
            "evidence": evidence,
            "impact": impact,
            "after_your_answer": after_answer,
            "options": [
                "Approve roster change",
                "Defer until next cycle",
                "Reject request"
            ],
            "option_outcomes": {
                "Approve roster change": "approve",
                "Defer until next cycle": "reject",
                "Reject request": "reject"
            },
            "roster_change": {
                "action": req.action,
                "target_agent_id": target_agent.as_ref().map(|a| a.id().as_str()),
                "proposed_name": proposed_name,
                "proposed_role": proposed_role,
                "target_team_id": target_team.as_ref().map(|t| t.id().as_str()),
                "proposed_runtime": req.proposed_runtime,
                "proposed_chat_autonomy_mode": req.proposed_chat_autonomy_mode,
            }
        });

        self.backend
            .create_decision_card_with_metadata(&card, &inbox_metadata)
            .await?;

        let record = self
            .backend
            .get_decision_card_record(&org_id, &card_id)
            .await?
            .ok_or(OwnerError::Internal)?;
        let ctx = self.load_inbox_enrichment(&org_id).await?;
        Ok(CreateRosterRequestResponse {
            decision_card: ctx.format_card(&record),
        })
    }

    // -----------------------------------------------------------------------
    // 3. Projects & Schedules (`/api/v1/projects*`, `/api/v1/routines*`)
    // -----------------------------------------------------------------------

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
            let status: super::types::OwnerProjectStatus = project.status.into();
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

    /// `GET /api/v1/routines`
    pub async fn list_routines(
        &self,
        requested_org_id: Option<&str>,
    ) -> Result<RoutineListResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Ok(RoutineListResponse {
                org_id: None,
                routines: Vec::new(),
            });
        };

        let routines = self.backend.list_routines_for_org(&org_id).await?;
        let products = self.backend.list_products_for_org(&org_id).await?;
        let agents = self.backend.list_agents_for_org(&org_id).await?;
        let product_names: HashMap<ProductId, String> = products
            .into_iter()
            .map(|p| (p.product.id().clone(), p.product.name().to_string()))
            .collect();
        let agent_names: HashMap<AgentId, String> = agents
            .into_iter()
            .map(|a| (a.id().clone(), a.name().to_string()))
            .collect();

        let items = routines
            .into_iter()
            .map(|r| routine_to_item(r, &product_names, &agent_names))
            .collect();

        Ok(RoutineListResponse {
            org_id: Some(org_id),
            routines: items,
        })
    }

    /// `POST /api/v1/routines`
    pub async fn create_routine(
        &self,
        req: CreateRoutineRequest,
    ) -> Result<OwnerRoutineItem, OwnerError> {
        let org_id = self.resolve_required_org(req.org_id.as_ref()).await?;

        let name = validate_non_empty_bounded(
            &req.name,
            MAX_TITLE_LEN,
            "routine name must not be empty",
            "routine name exceeds maximum length",
        )?;
        let schedule_cron = validate_cron_expression(&req.schedule_cron)?;
        let prompt_template = validate_non_empty_bounded(
            &req.prompt_template,
            MAX_PROMPT_TEMPLATE_LEN,
            "prompt_template must not be empty",
            "prompt_template exceeds maximum length",
        )?;

        let product_record = self
            .backend
            .get_product(&org_id, &req.product_id)
            .await?
            .ok_or(OwnerError::NotFound("product not found in organization"))?;
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create routines under an archived product",
            ));
        }

        if self
            .backend
            .get_product_policy(&org_id, &req.product_id)
            .await?
            .is_none()
        {
            return Err(OwnerError::NotFound("product not found in organization"));
        }

        if let Some(ref project_id) = req.project_id {
            let project = self
                .backend
                .get_project(&org_id, project_id)
                .await?
                .ok_or(OwnerError::NotFound("project not found in organization"))?;
            if project.product_id != req.product_id {
                return Err(OwnerError::BadRequest(
                    "project does not belong to the specified product",
                ));
            }
            if matches!(
                project.status,
                ProjectStatus::Completed | ProjectStatus::Cancelled
            ) {
                return Err(OwnerError::Conflict(
                    "cannot attach routine to a completed or cancelled project",
                ));
            }
        }

        let mut agent_names = HashMap::new();
        if let Some(ref agent_id) = req.assigned_agent_id {
            let agent =
                self.backend
                    .get_agent(&org_id, agent_id)
                    .await?
                    .ok_or(OwnerError::BadRequest(
                        "assigned agent does not exist in organization",
                    ))?;
            agent_names.insert(agent.id().clone(), agent.name().to_string());
        }

        let now = Utc::now();
        let record = RoutineRecord {
            id: generate_random_hex_id("rtn_")?,
            org_id,
            product_id: req.product_id,
            project_id: req.project_id,
            assigned_agent_id: req.assigned_agent_id,
            name,
            schedule_cron,
            prompt_template,
            enabled: req.enabled.unwrap_or(true),
            last_run_at: None,
            next_run_at: None,
            created_at: now,
            updated_at: now,
        };

        let mut product_names = HashMap::new();
        product_names.insert(
            product_record.product.id().clone(),
            product_record.product.name().to_string(),
        );
        self.backend.create_routine(&record).await?;
        Ok(routine_to_item(record, &product_names, &agent_names))
    }

    /// `PATCH /api/v1/routines/{routine_id}`
    pub async fn update_routine(
        &self,
        requested_org_id: Option<&str>,
        routine_id: &str,
        req: UpdateRoutineRequest,
    ) -> Result<OwnerRoutineItem, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("routine not found"));
        };
        validate_routine_id(routine_id)?;

        if req.clear_project_id && req.project_id.is_some() {
            return Err(OwnerError::BadRequest(
                "cannot set both project_id and clear_project_id",
            ));
        }
        if req.clear_assigned_agent_id && req.assigned_agent_id.is_some() {
            return Err(OwnerError::BadRequest(
                "cannot set both assigned_agent_id and clear_assigned_agent_id",
            ));
        }

        let name = match req.name.as_deref() {
            Some(raw) => Some(validate_non_empty_bounded(
                raw,
                MAX_TITLE_LEN,
                "routine name must not be empty",
                "routine name exceeds maximum length",
            )?),
            None => None,
        };
        let schedule_cron = match req.schedule_cron.as_deref() {
            Some(raw) => Some(validate_cron_expression(raw)?),
            None => None,
        };
        let prompt_template = match req.prompt_template.as_deref() {
            Some(raw) => Some(validate_non_empty_bounded(
                raw,
                MAX_PROMPT_TEMPLATE_LEN,
                "prompt_template must not be empty",
                "prompt_template exceeds maximum length",
            )?),
            None => None,
        };

        let mutation = RoutineMutation {
            name,
            schedule_cron,
            prompt_template,
            enabled: req.enabled,
            project_id: if req.clear_project_id {
                Some(None)
            } else {
                req.project_id.map(Some)
            },
            assigned_agent_id: if req.clear_assigned_agent_id {
                Some(None)
            } else {
                req.assigned_agent_id.map(Some)
            },
        };

        let updated = self
            .backend
            .mutate_routine(&org_id, routine_id, &mutation)
            .await?;
        if !updated {
            return Err(OwnerError::NotFound("routine not found"));
        }

        let record = self
            .backend
            .get_routine(&org_id, routine_id)
            .await?
            .ok_or(OwnerError::NotFound("routine not found"))?;
        let products = self.backend.list_products_for_org(&org_id).await?;
        let product_names: HashMap<ProductId, String> = products
            .into_iter()
            .map(|p| (p.product.id().clone(), p.product.name().to_string()))
            .collect();
        let agents = self.backend.list_agents_for_org(&org_id).await?;
        let agent_names: HashMap<AgentId, String> = agents
            .into_iter()
            .map(|a| (a.id().clone(), a.name().to_string()))
            .collect();
        Ok(routine_to_item(record, &product_names, &agent_names))
    }

    // -----------------------------------------------------------------------
    // 4. Products & Settings (`/api/v1/products*`, `/api/v1/settings*`)
    // -----------------------------------------------------------------------

    /// `GET /api/v1/products`
    pub async fn list_products(
        &self,
        requested_org_id: Option<&str>,
    ) -> Result<ProductListResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Ok(ProductListResponse {
                org_id: None,
                products: Vec::new(),
            });
        };

        let product_records = self.backend.list_products_for_org(&org_id).await?;
        let policies = self.backend.list_product_policies_for_org(&org_id).await?;
        let auto_merge_map = self.backend.list_product_auto_merge_repos(&org_id).await?;
        let projects = self.backend.list_projects_for_org(&org_id).await?;
        let tickets = self.backend.list_tickets_for_org(&org_id).await?;
        let routines = self.backend.list_routines_for_org(&org_id).await?;

        let policy_by_product: HashMap<&ProductId, &ProductPolicy> =
            policies.iter().map(|p| (&p.product_id, p)).collect();

        let mut project_counts: HashMap<&ProductId, (u64, u64)> = HashMap::new();
        for g in &projects {
            let entry = project_counts.entry(&g.product_id).or_default();
            entry.0 += 1;
            if g.status == ProjectStatus::Active {
                entry.1 += 1;
            }
        }
        let mut ticket_counts: HashMap<&ProductId, (u64, u64, u64, u64)> = HashMap::new();
        for t in &tickets {
            let entry = ticket_counts.entry(&t.product_id).or_default();
            entry.0 += 1;
            match t.workflow.stage() {
                TicketStage::InProgress => entry.1 += 1,
                TicketStage::Blocked => entry.2 += 1,
                TicketStage::Done => entry.3 += 1,
                TicketStage::Backlog | TicketStage::Ready | TicketStage::InReview => {}
            }
        }
        let mut routine_counts: HashMap<&ProductId, u64> = HashMap::new();
        for r in &routines {
            *routine_counts.entry(&r.product_id).or_default() += 1;
        }

        let products = product_records
            .iter()
            .map(|rec| {
                let prod = &rec.product;
                let policy = policy_by_product.get(prod.id()).copied();
                let allowed_repositories: Vec<String> = policy
                    .map(|p| {
                        p.scope
                            .repositories()
                            .iter()
                            .map(|r| r.as_str().to_string())
                            .collect()
                    })
                    .unwrap_or_default();
                let allowed_set: HashSet<&str> =
                    allowed_repositories.iter().map(String::as_str).collect();
                let mut auto_merge: Vec<String> = auto_merge_map
                    .get(prod.id())
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|r| allowed_set.contains(r.as_str()))
                    .collect();
                auto_merge.sort();
                auto_merge.dedup();
                let (project_count, active_project_count) =
                    project_counts.get(prod.id()).copied().unwrap_or_default();
                let (ticket_count, in_progress_tickets, blocked_tickets, done_tickets) =
                    ticket_counts.get(prod.id()).copied().unwrap_or_default();
                OwnerProductDetail {
                    product_id: prod.id().clone(),
                    org_id: prod.org_id().clone(),
                    name: prod.name().to_string(),
                    slug: prod.slug().to_string(),
                    description: prod.description().to_string(),
                    status: prod.status(),
                    created_at: rec.created_at,
                    updated_at: rec.updated_at,
                    allowed_repositories,
                    auto_merge_repositories: auto_merge,
                    allowed_environments: policy
                        .map(|p| p.scope.environments().iter().cloned().collect())
                        .unwrap_or_default(),
                    allowed_actions: policy
                        .map(|p| p.scope.actions().iter().copied().collect())
                        .unwrap_or_default(),
                    execution_guardrails: policy
                        .map(|p| p.execution_guardrails)
                        .unwrap_or(self.config.execution_guardrails),
                    project_guardrails: policy
                        .map(|p| p.project_guardrails)
                        .unwrap_or(self.config.project_guardrails),
                    project_count,
                    active_project_count,
                    ticket_count,
                    in_progress_tickets,
                    blocked_tickets,
                    done_tickets,
                    routine_count: routine_counts.get(prod.id()).copied().unwrap_or(0),
                }
            })
            .collect();

        Ok(ProductListResponse {
            org_id: Some(org_id),
            products,
        })
    }

    /// `POST /api/v1/products`
    pub async fn create_product(
        &self,
        req: CreateProductRequest,
    ) -> Result<OwnerProductDetail, OwnerError> {
        let org_id = self.resolve_required_org(req.org_id.as_ref()).await?;

        let name = {
            let trimmed = req.name.trim();
            if trimmed.is_empty() {
                return Err(OwnerError::BadRequest("product name must not be empty"));
            }
            if trimmed.chars().count() > MAX_PRODUCT_NAME_LEN {
                return Err(OwnerError::BadRequest(
                    "product name exceeds maximum length",
                ));
            }
            trimmed.to_string()
        };
        let slug = match req.slug.as_deref() {
            Some(raw) => {
                let trimmed = raw.trim();
                validate_product_slug(trimmed).map_err(|_| {
                    OwnerError::BadRequest(
                        "product slug must be lowercase ASCII alphanumeric with optional single hyphens",
                    )
                })?;
                trimmed.to_string()
            }
            None => slugify_product_name(&name),
        };
        let description = match req.description {
            Some(raw) => {
                if raw.chars().count() > MAX_PRODUCT_DESCRIPTION_LEN {
                    return Err(OwnerError::BadRequest(
                        "product description exceeds maximum length",
                    ));
                }
                raw
            }
            None => String::new(),
        };
        let status = req.status.unwrap_or(ProductStatus::Active);

        let mut allowed_repos = BTreeSet::new();
        if let Some(raw_repos) = req.allowed_repositories {
            for raw in raw_repos {
                let parsed = RepoIdentifier::parse(raw.trim()).map_err(|_| {
                    OwnerError::BadRequest(
                        "allowed_repositories must use canonical `<owner>/<repo>` format",
                    )
                })?;
                allowed_repos.insert(parsed);
            }
        }

        let mut auto_merge_set = BTreeSet::new();
        if let Some(raw_auto_merge) = req.auto_merge_repositories {
            for raw in raw_auto_merge {
                let parsed = RepoIdentifier::parse(raw.trim()).map_err(|_| {
                    OwnerError::BadRequest(
                        "auto_merge_repositories must use canonical `<owner>/<repo>` format",
                    )
                })?;
                if !allowed_repos.contains(&parsed) {
                    return Err(OwnerError::BadRequest(
                        "auto_merge_repositories must be a subset of allowed_repositories",
                    ));
                }
                auto_merge_set.insert(parsed.as_str().to_string());
            }
        }
        let auto_merge_repos: Vec<String> = auto_merge_set.into_iter().collect();

        let allowed_envs = req.allowed_environments.unwrap_or_default();
        let allowed_actions = req.allowed_actions.unwrap_or_default();
        let scope = PolicyScope::new(allowed_repos, allowed_envs, allowed_actions)
            .map_err(|_| OwnerError::BadRequest("invalid product policy scope"))?;

        let execution_guardrails = req
            .execution_guardrails
            .unwrap_or(self.config.execution_guardrails);
        let project_guardrails = req
            .project_guardrails
            .unwrap_or(self.config.project_guardrails);

        let product_id =
            ProductId::new(generate_random_hex_id("prod_")?).map_err(|_| OwnerError::Internal)?;

        let product = Product::new(
            product_id.clone(),
            org_id.clone(),
            name,
            slug,
            description,
            status,
        )
        .map_err(|_| OwnerError::BadRequest("invalid product attributes"))?;

        let policy = ProductPolicy {
            org_id: org_id.clone(),
            product_id: product_id.clone(),
            scope,
            execution_guardrails,
            project_guardrails,
        };

        let record = self
            .backend
            .create_product_with_policy(&product, &policy, &auto_merge_repos)
            .await?;

        Ok(OwnerProductDetail {
            product_id: record.product.id().clone(),
            org_id: record.product.org_id().clone(),
            name: record.product.name().to_string(),
            slug: record.product.slug().to_string(),
            description: record.product.description().to_string(),
            status: record.product.status(),
            created_at: record.created_at,
            updated_at: record.updated_at,
            allowed_repositories: policy
                .scope
                .repositories()
                .iter()
                .map(|r| r.as_str().to_string())
                .collect(),
            auto_merge_repositories: auto_merge_repos,
            allowed_environments: policy.scope.environments().iter().cloned().collect(),
            allowed_actions: policy.scope.actions().iter().copied().collect(),
            execution_guardrails: policy.execution_guardrails,
            project_guardrails: policy.project_guardrails,
            project_count: 0,
            active_project_count: 0,
            ticket_count: 0,
            in_progress_tickets: 0,
            blocked_tickets: 0,
            done_tickets: 0,
            routine_count: 0,
        })
    }

    /// `PATCH /api/v1/products/{product_id}`
    pub async fn update_product(
        &self,
        requested_org_id: Option<&str>,
        product_id: &ProductId,
        req: UpdateProductRequest,
    ) -> Result<OwnerProductDetail, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("product not found"));
        };

        let name = match req.name.as_deref() {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Err(OwnerError::BadRequest("product name must not be empty"));
                }
                if trimmed.chars().count() > MAX_PRODUCT_NAME_LEN {
                    return Err(OwnerError::BadRequest(
                        "product name exceeds maximum length",
                    ));
                }
                Some(trimmed.to_string())
            }
            None => None,
        };
        let description = match req.description {
            Some(raw) => {
                if raw.chars().count() > MAX_PRODUCT_DESCRIPTION_LEN {
                    return Err(OwnerError::BadRequest(
                        "product description exceeds maximum length",
                    ));
                }
                Some(raw)
            }
            None => None,
        };

        let mutation = ProductMutation {
            name,
            description,
            status: req.status,
        };

        let Some(_) = self
            .backend
            .mutate_product(&org_id, product_id, &mutation)
            .await?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };

        let list = self.list_products(Some(org_id.as_str())).await?;
        list.products
            .into_iter()
            .find(|p| &p.product_id == product_id)
            .ok_or(OwnerError::NotFound("product not found"))
    }

    /// `PATCH /api/v1/products/{product_id}/policy`
    pub async fn update_product_policy(
        &self,
        requested_org_id: Option<&str>,
        product_id: &ProductId,
        req: UpdateProductPolicyRequest,
    ) -> Result<OwnerProductDetail, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("product not found"));
        };

        let allowed_repositories = match req.allowed_repositories {
            Some(raw_list) => {
                let mut set = BTreeSet::new();
                for raw in raw_list {
                    let parsed = RepoIdentifier::parse(raw.trim()).map_err(|_| {
                        OwnerError::BadRequest(
                            "allowed_repositories must use canonical `<owner>/<repo>` format",
                        )
                    })?;
                    set.insert(parsed);
                }
                Some(set)
            }
            None => None,
        };

        let mutation = ProductPolicyMutation {
            allowed_repositories,
            allowed_environments: req.allowed_environments,
            allowed_actions: req.allowed_actions,
            auto_merge_repositories: req.auto_merge_repositories,
            execution_guardrails: req.execution_guardrails,
            project_guardrails: req.project_guardrails,
        };

        let Some(_) = self
            .backend
            .mutate_product_policy(&org_id, product_id, &mutation)
            .await?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };

        let list = self.list_products(Some(org_id.as_str())).await?;
        list.products
            .into_iter()
            .find(|p| &p.product_id == product_id)
            .ok_or(OwnerError::NotFound("product not found"))
    }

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

    // -----------------------------------------------------------------------
    // 5. Workspace AI Assistant (`POST /api/v1/ai/chat`)
    // -----------------------------------------------------------------------

    /// `POST /api/v1/ai/chat`
    pub async fn workspace_ai_chat(
        &self,
        ai_service: &WorkspaceAiService,
        req: WorkspaceAiChatRequest,
    ) -> Result<WorkspaceAiChatResponse, OwnerError> {
        let message = validate_non_empty_bounded(
            &req.message,
            MAX_AI_MESSAGE_LEN,
            "message must not be empty",
            "message exceeds maximum length",
        )?;

        if req.history.len() > MAX_AI_HISTORY_TURNS {
            return Err(OwnerError::BadRequest(
                "conversation history exceeds maximum turn limit",
            ));
        }
        let mut history = Vec::with_capacity(req.history.len());
        for turn in req.history {
            let content = validate_non_empty_bounded(
                &turn.content,
                MAX_AI_HISTORY_TURN_LEN,
                "history turn content must not be empty",
                "history turn content exceeds maximum length",
            )?;
            let role_label = match turn.role {
                AiChatRole::User => "owner",
                AiChatRole::Assistant => "assistant",
            };
            history.push((role_label.to_string(), content));
        }

        let org = self
            .resolve_org(req.org_id.as_ref().map(OrgId::as_str))
            .await?;
        let Some((org_id, org_name)) = org else {
            return Ok(WorkspaceAiChatResponse {
                status: WorkspaceAiChatStatus::Unconfigured,
                reply: "No organization is configured in Dispatch yet.".to_string(),
                model: None,
                grounded_entities: Vec::new(),
                redaction_applied: false,
            });
        };

        let ctx_hint = req.context.unwrap_or_default();
        let route = match ctx_hint
            .route
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => {
                if raw.len() > 128
                    || !raw.starts_with('/')
                    || !raw.bytes().all(|b| {
                        b.is_ascii_alphanumeric()
                            || matches!(b, b'/' | b'-' | b'_' | b'.' | b'?' | b'=' | b'&' | b':')
                    })
                {
                    return Err(OwnerError::BadRequest(
                        "context.route must be a single-line ASCII workspace path starting with `/`",
                    ));
                }
                Some(raw.to_string())
            }
            None => None,
        };

        // Assemble strictly org-scoped workspace grounding summary.
        let mut grounded_entities = Vec::new();
        let mut context_lines = Vec::new();
        context_lines.push(format!("Organization: {org_name} ({})", org_id.as_str()));

        let tickets = self.backend.list_tickets_for_org(&org_id).await?;
        let projects = self.backend.list_projects_for_org(&org_id).await?;
        let agents = self.backend.list_agents_for_org(&org_id).await?;
        let pending_cards = self.backend.list_pending_decision_cards(&org_id).await?;
        let blocked_count = tickets
            .iter()
            .filter(|t| t.workflow.stage() == TicketStage::Blocked)
            .count();

        context_lines.push(format!(
            "Workspace summary: {} tickets ({} blocked), {} projects, {} agents, {} pending inbox decisions.",
            tickets.len(),
            blocked_count,
            projects.len(),
            agents.len(),
            pending_cards.len()
        ));

        if let Some(ref ticket_id) = ctx_hint.ticket_id
            && let Some(ticket) = self.backend.get_ticket(&org_id, ticket_id).await?
        {
            grounded_entities.push(format!("ticket:{}", ticket.id.as_str()));
            context_lines.push(format!(
                "Selected Ticket {}: '{}' (stage: {}, kind: {:?}, project: {}, product: {})",
                ticket.id,
                ticket.title,
                ticket.workflow.stage().as_str(),
                ticket.workflow.kind(),
                ticket.project_id,
                ticket.product_id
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
                let snippet: String = ticket.description.chars().take(600).collect();
                context_lines.push(format!("Ticket Description: {snippet}"));
            }
        }

        if let Some(ref project_id) = ctx_hint.project_id
            && let Some(project) = self.backend.get_project(&org_id, project_id).await?
        {
            grounded_entities.push(format!("project:{}", project.id.as_str()));
            context_lines.push(format!(
                "Selected Project {}: '{}' (status: {:?}, active_secs: {}, attempts: {}, review_rounds: {})",
                project.id,
                project.title,
                project.status,
                project.usage.active_secs,
                project.usage.attempts,
                project.usage.review_rounds
            ));
        }

        if let Some(ref product_id) = ctx_hint.product_id {
            let product_record = self.backend.get_product(&org_id, product_id).await?;
            let policy = self.backend.get_product_policy(&org_id, product_id).await?;
            if product_record.is_some() || policy.is_some() {
                grounded_entities.push(format!("product:{}", product_id.as_str()));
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
                    context_lines.push(format!(
                        "Selected Product {} ('{}', slug='{}', status='{}'): allowed_repositories=[{}]",
                        prod.id(),
                        prod.name(),
                        prod.slug(),
                        prod.status().as_str(),
                        repos_summary
                    ));
                    if !prod.description().trim().is_empty() {
                        let snippet: String = prod.description().chars().take(600).collect();
                        context_lines.push(format!("Product Description: {snippet}"));
                    }
                } else {
                    context_lines.push(format!(
                        "Selected Product {}: allowed_repositories=[{}]",
                        product_id, repos_summary
                    ));
                }
            }
        }

        if let Some(ref card_id) = ctx_hint.decision_card_id
            && let Some(card_rec) = self
                .backend
                .get_decision_card_record(&org_id, card_id)
                .await?
        {
            grounded_entities.push(format!("decision_card:{}", card_rec.card.id().as_str()));
            context_lines.push(format!(
                "Selected Decision Card {}: '{}' (pending: {})",
                card_rec.card.id(),
                card_rec.card.title(),
                card_rec.card.is_pending()
            ));
        }

        let workspace_context =
            truncate_utf8_bytes(&context_lines.join("\n"), MAX_AI_CONTEXT_BYTES);
        let (result, redaction_applied) = ai_service
            .ask(
                org_id.as_str().to_string(),
                route,
                workspace_context,
                history,
                message,
            )
            .await;

        match result {
            Ok(resp) => Ok(WorkspaceAiChatResponse {
                status: WorkspaceAiChatStatus::Answered,
                reply: resp.reply,
                model: resp.model,
                grounded_entities,
                redaction_applied,
            }),
            Err(WorkspaceAiHarnessError::Unconfigured) => Ok(WorkspaceAiChatResponse {
                status: WorkspaceAiChatStatus::Unconfigured,
                reply: "The workspace AI assistant is not configured on this server. Set DISPATCH_AI_CHAT_ENABLED=true with a local ACP binary to enable interactive answers.".to_string(),
                model: None,
                grounded_entities,
                redaction_applied,
            }),
            Err(WorkspaceAiHarnessError::Timeout) => Ok(WorkspaceAiChatResponse {
                status: WorkspaceAiChatStatus::Unavailable,
                reply: "The workspace AI assistant timed out before completing a reply. Please try again with a shorter question.".to_string(),
                model: None,
                grounded_entities,
                redaction_applied,
            }),
            Err(WorkspaceAiHarnessError::Saturated) => Ok(WorkspaceAiChatResponse {
                status: WorkspaceAiChatStatus::Unavailable,
                reply: "The workspace AI assistant is busy handling other requests. Please retry shortly.".to_string(),
                model: None,
                grounded_entities,
                redaction_applied,
            }),
            Err(WorkspaceAiHarnessError::Unavailable { reason }) => {
                tracing::warn!(
                    org_id = %org_id,
                    reason = %reason,
                    "workspace AI assistant unavailable"
                );
                Ok(WorkspaceAiChatResponse {
                    status: WorkspaceAiChatStatus::Unavailable,
                    reply: "The workspace AI assistant is temporarily unavailable. Check server ACP harness configuration and logs.".to_string(),
                    model: None,
                    grounded_entities,
                    redaction_applied,
                })
            }
        }
    }

    // -----------------------------------------------------------------------
    // 6. Interactive Agent Chat Sessions (`/api/v1/chat/sessions*`)
    // -----------------------------------------------------------------------

    /// `GET /api/v1/chat/sessions`
    pub async fn list_chat_sessions(
        &self,
        query: ChatSessionListQuery,
    ) -> Result<ChatSessionListResponse, OwnerError> {
        let agent_filter = match query
            .agent_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => {
                Some(AgentId::new(raw).map_err(|_| OwnerError::BadRequest("invalid agent_id"))?)
            }
            None => None,
        };
        let product_filter = parse_optional_product_id(query.product_id.as_deref())?;
        let project_filter = parse_optional_project_id(query.project_id.as_deref())?;
        let ticket_filter = match query
            .ticket_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => {
                Some(TicketId::new(raw).map_err(|_| OwnerError::BadRequest("invalid ticket_id"))?)
            }
            None => None,
        };
        let include_archived = query.include_archived.unwrap_or(false);

        let Some((org_id, _)) = self.resolve_org(query.org_id.as_deref()).await? else {
            return Ok(ChatSessionListResponse {
                org_id: None,
                sessions: Vec::new(),
            });
        };

        let records = self.backend.list_chat_sessions_for_org(&org_id).await?;
        let enrichment = self.load_chat_enrichment(&org_id).await?;

        let mut sessions = Vec::new();
        for rec in &records {
            if !include_archived && rec.status.is_archived() {
                continue;
            }
            if let Some(ref agent_id) = agent_filter
                && &rec.agent_id != agent_id
            {
                continue;
            }
            if let Some(scope_kind) = query.scope_kind
                && rec.scope_kind != scope_kind
            {
                continue;
            }
            if let Some(ref product_id) = product_filter
                && rec.product_id.as_ref() != Some(product_id)
            {
                continue;
            }
            if let Some(ref project_id) = project_filter
                && rec.project_id.as_ref() != Some(project_id)
            {
                continue;
            }
            if let Some(ref ticket_id) = ticket_filter
                && rec.ticket_id.as_ref() != Some(ticket_id)
            {
                continue;
            }
            sessions.push(enrichment.format_session(rec));
        }

        Ok(ChatSessionListResponse {
            org_id: Some(org_id),
            sessions,
        })
    }

    /// `POST /api/v1/chat/sessions`
    pub async fn create_chat_session(
        &self,
        req: CreateChatSessionRequest,
    ) -> Result<AgentChatSessionDetailResponse, OwnerError> {
        validate_chat_scope_binding(
            req.scope_kind,
            req.product_id.as_ref(),
            req.project_id.as_ref(),
            req.ticket_id.as_ref(),
        )
        .map_err(|_| OwnerError::BadRequest("invalid chat session scope binding"))?;

        let explicit_title = match req.title.as_deref() {
            Some(raw) => Some(
                validate_chat_session_title(raw)
                    .map_err(|_| OwnerError::BadRequest("invalid chat session title"))?,
            ),
            None => None,
        };
        let validated_repo = match req.repository.as_deref() {
            Some(raw) => {
                if req.product_id.is_none() {
                    return Err(OwnerError::BadRequest(
                        "repository binding requires a product-scoped, project-scoped, or ticket-scoped chat session",
                    ));
                }
                Some(
                    RepoIdentifier::parse(raw.trim())
                        .map_err(|_| {
                            OwnerError::BadRequest(
                                "repository must use canonical `<owner>/<repo>` format",
                            )
                        })?
                        .as_str()
                        .to_string(),
                )
            }
            None => None,
        };
        let validated_base_ref = match req.base_ref.as_deref() {
            Some(raw) => {
                if validated_repo.is_none() {
                    return Err(OwnerError::BadRequest(
                        "base_ref requires repository to be specified",
                    ));
                }
                Some(
                    validate_chat_base_ref(raw)
                        .map_err(|_| OwnerError::BadRequest("invalid chat base_ref"))?,
                )
            }
            None => None,
        };

        let Some((org_id, _)) = self
            .resolve_org(req.org_id.as_ref().map(OrgId::as_str))
            .await?
        else {
            return Err(OwnerError::NotFound("organization not found"));
        };

        let agent = self
            .backend
            .get_agent(&org_id, &req.agent_id)
            .await?
            .ok_or(OwnerError::NotFound("agent not found in organization"))?;
        if let Some(requested_override) = req.autonomy_override {
            super::validate_runtime_chat_autonomy(agent.runtime(), requested_override)?;
        }

        let scope_label = match req.scope_kind {
            ChatScopeKind::Workspace => None,
            ChatScopeKind::Product => {
                if let Some(ref pid) = req.product_id {
                    self.backend
                        .get_product(&org_id, pid)
                        .await?
                        .map(|p| p.product.name().to_string())
                } else {
                    None
                }
            }
            ChatScopeKind::Project => {
                if let Some(ref proj_id) = req.project_id {
                    self.backend
                        .get_project(&org_id, proj_id)
                        .await?
                        .map(|p| p.title)
                } else {
                    None
                }
            }
            ChatScopeKind::Ticket => {
                if let Some(ref tkt_id) = req.ticket_id {
                    self.backend
                        .get_ticket(&org_id, tkt_id)
                        .await?
                        .map(|t| t.title)
                } else {
                    None
                }
            }
        };

        let title = explicit_title
            .unwrap_or_else(|| default_chat_session_title(agent.name(), scope_label.as_deref()));
        let session_id = ChatSessionId::new(generate_random_hex_id("chat_")?)
            .map_err(|_| OwnerError::Internal)?;

        let input = NewChatSessionInput {
            id: session_id,
            org_id: org_id.clone(),
            agent_id: req.agent_id,
            scope_kind: req.scope_kind,
            product_id: req.product_id,
            project_id: req.project_id,
            ticket_id: req.ticket_id,
            title,
            pinned: req.pinned.unwrap_or(false),
            repository: validated_repo,
            base_ref: validated_base_ref,
            autonomy_override: req.autonomy_override,
        };
        let created = self.backend.create_chat_session(&input).await?;
        let enrichment = self.load_chat_enrichment(&org_id).await?;

        Ok(AgentChatSessionDetailResponse {
            session: enrichment.format_session(&created),
            messages: Vec::new(),
            has_more: false,
            oldest_seq: None,
            context_usage: None,
            sub_agents: Vec::new(),
            questions: Vec::new(),
        })
    }

    /// `GET /api/v1/chat/sessions/{session_id}`
    pub async fn get_chat_session(
        &self,
        requested_org_id: Option<&str>,
        session_id: &ChatSessionId,
        limit: Option<usize>,
        before_seq: Option<i64>,
    ) -> Result<AgentChatSessionDetailResponse, OwnerError> {
        if let Some(cursor) = before_seq
            && cursor <= 0
        {
            return Err(OwnerError::BadRequest("before_seq must be greater than 0"));
        }

        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };

        let Some(session_rec) = self.backend.get_chat_session(&org_id, session_id).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        let (messages_raw, has_more) = if limit.is_some() || before_seq.is_some() {
            let clamped = limit.unwrap_or(30).clamp(1, 200);
            self.backend
                .list_chat_messages_page(&org_id, session_id, clamped, before_seq)
                .await?
        } else {
            let all = self
                .backend
                .list_chat_messages_for_session(&org_id, session_id)
                .await?;
            (all, false)
        };
        let (context_usage, sub_agents) = if before_seq.is_some() {
            (None, Vec::new())
        } else {
            let telemetry_events = self
                .backend
                .list_chat_telemetry_events(&org_id, session_id)
                .await?;
            fold_chat_session_telemetry(&telemetry_events)
        };
        let enrichment = self.load_chat_enrichment(&org_id).await?;
        let questions = self
            .backend
            .list_agent_questions_for_chat(&org_id, session_id)
            .await?;
        let messages: Vec<AgentChatMessageItem> =
            messages_raw.into_iter().map(format_chat_message).collect();
        let oldest_seq = messages.first().map(|m| m.seq);

        Ok(AgentChatSessionDetailResponse {
            session: enrichment.format_session(&session_rec),
            messages,
            has_more,
            oldest_seq,
            context_usage,
            sub_agents,
            questions,
        })
    }

    /// `PATCH /api/v1/chat/sessions/{session_id}`
    pub async fn update_chat_session(
        &self,
        requested_org_id: Option<&str>,
        session_id: &ChatSessionId,
        req: UpdateChatSessionRequest,
    ) -> Result<AgentChatSessionSummary, OwnerError> {
        if req.clear_snoozed_until && req.snoozed_until.is_some() {
            return Err(OwnerError::BadRequest(
                "cannot set both snoozed_until and clear_snoozed_until",
            ));
        }
        if req.clear_autonomy_override && req.autonomy_override.is_some() {
            return Err(OwnerError::BadRequest(
                "cannot set both autonomy_override and clear_autonomy_override",
            ));
        }
        let snoozed_update = if req.clear_snoozed_until {
            Some(None)
        } else {
            req.snoozed_until.map(Some)
        };
        let autonomy_update = if req.clear_autonomy_override {
            Some(None)
        } else {
            req.autonomy_override.map(Some)
        };

        if req.title.is_none()
            && req.pinned.is_none()
            && req.status.is_none()
            && snoozed_update.is_none()
            && req.needs_attention.is_none()
            && autonomy_update.is_none()
        {
            return Err(OwnerError::BadRequest(
                "at least one updatable session field must be provided",
            ));
        }

        let validated_title = match req.title.as_deref() {
            Some(raw) => Some(
                validate_chat_session_title(raw)
                    .map_err(|_| OwnerError::BadRequest("invalid chat session title"))?,
            ),
            None => None,
        };

        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };

        let mutation = ChatSessionMutation {
            title: validated_title,
            pinned: req.pinned,
            status: req.status,
            snoozed_until: snoozed_update,
            needs_attention: req.needs_attention,
            autonomy_override: autonomy_update,
        };
        let Some(updated) = self
            .backend
            .mutate_chat_session(&org_id, session_id, &mutation)
            .await?
        else {
            return Err(OwnerError::NotFound("chat session not found"));
        };

        let enrichment = self.load_chat_enrichment(&org_id).await?;
        Ok(enrichment.format_session(&updated))
    }

    /// `POST /api/v1/chat/sessions/{session_id}/messages`
    pub async fn post_chat_message(
        &self,
        ai_service: &WorkspaceAiService,
        chat_runtime: &super::chat_engine::ChatRuntimeEngine,
        requested_org_id: Option<&str>,
        session_id: &ChatSessionId,
        req: PostChatMessageRequest,
    ) -> Result<PostChatMessageResponse, OwnerError> {
        let content = validate_chat_message_content(&req.content).map_err(|err| match err {
            dispatch_core::ChatError::EmptyField { .. } => {
                OwnerError::BadRequest("message content must not be empty")
            }
            dispatch_core::ChatError::TooLong { .. } => {
                OwnerError::BadRequest("message content exceeds maximum length")
            }
            _ => OwnerError::BadRequest("invalid chat message content"),
        })?;

        let Some((org_id, org_name)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };

        // Serialize turns per `(org_id, session_id)` across BOTH legacy `POST /messages` and
        // `ChatRuntimeEngine` (`POST /turns`) so overlapping turns never interleave.
        let runtime_slot_guard = chat_runtime
            .try_acquire_legacy_session_slot(&org_id, session_id)
            .ok_or(OwnerError::Conflict(
                "a live chat turn is already in progress for this session",
            ))?;
        let turn_guard =
            ChatTurnGuard::try_acquire(&self.in_flight_chat_turns, &org_id, session_id).ok_or(
                OwnerError::Conflict("a chat turn is already in progress for this session"),
            )?;

        // Also reject if any durable `queued` or `running` turn exists on this session.
        if self
            .backend
            .list_chat_turns_for_session(&org_id, session_id)
            .await?
            .iter()
            .any(|t| t.status.is_active())
        {
            return Err(OwnerError::Conflict(
                "a durable chat turn is currently queued or running for this session",
            ));
        }

        // Redact secrets BEFORE durable persistence so raw credentials never enter
        // `agent_chat_messages.content`, `owner_message`, `GET` transcripts, or previews.
        let (redacted_owner_content, _) = ai_service.redact_text(&content);
        let safe_owner_content = truncate_utf8_bytes(
            redacted_owner_content.replace('\0', "").trim(),
            dispatch_core::MAX_CHAT_MESSAGE_CONTENT_LEN,
        );

        // 1-4. Execute owner persistence, bounded history/grounding assembly, sandboxed AI turn,
        // and paired agent reply persistence inside a single detached tokio task holding
        // `turn_guard`. Running `append_owner_chat_message` inside the spawned task eliminates
        // the cancellation window between committing the owner row and spawning the completion
        // task: validation/404/409 errors return immediately without persisting anything, while
        // any committed owner message always completes with a paired reply (or honest error turn)
        // before `turn_guard` is released.
        let owner_msg_id = ChatMessageId::new(generate_random_hex_id("cmsg_")?)
            .map_err(|_| OwnerError::Internal)?;
        let task_ai = ai_service.clone();
        let task_backend = Arc::clone(&self.backend);
        let task_org_id = org_id.clone();
        let task_org_name = org_name.clone();
        let task_session_id = session_id.clone();
        let task_runtime = chat_runtime.clone();
        let completion_handle = tokio::spawn(async move {
            let _runtime_slot_guard = runtime_slot_guard;
            let _turn_guard = turn_guard;

            let (session_after_owner, owner_msg_rec) = task_backend
                .append_owner_chat_message(&AppendChatMessageInput {
                    id: owner_msg_id,
                    org_id: task_org_id.clone(),
                    session_id: task_session_id.clone(),
                    role: ChatMessageRole::Owner,
                    content: safe_owner_content.clone(),
                    model: None,
                    status: ChatMessageStatus::Completed,
                })
                .await?;
            let owner_msg_seq = owner_msg_rec.seq;

            struct PreparedAgentChatTurn {
                history: Vec<(String, String)>,
                persona: AgentChatPersona,
                grounded_context: String,
            }

            let prep_result: Result<PreparedAgentChatTurn, OwnerError> = async {
                let all_messages = task_backend
                    .list_chat_messages_for_session(&task_org_id, &task_session_id)
                    .await?;
                let history: Vec<(String, String)> = all_messages
                    .iter()
                    .filter(|m| {
                        m.seq < owner_msg_seq
                            && !(m.role == ChatMessageRole::Agent
                                && m.status != ChatMessageStatus::Completed)
                    })
                    .rev()
                    .take(MAX_AGENT_CHAT_HISTORY_TURNS)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .map(|m| {
                        let role_label = match m.role {
                            ChatMessageRole::Owner => "owner",
                            ChatMessageRole::Agent => "agent",
                            ChatMessageRole::System => "system",
                        };
                        let (safe_hist_content, _) = task_ai.redact_text(&m.content);
                        (
                            role_label.to_string(),
                            truncate_utf8_bytes(&safe_hist_content, MAX_AI_HISTORY_TURN_LEN),
                        )
                    })
                    .collect();

                let (persona, grounded_context) = Self::build_agent_chat_grounding(
                    task_backend.as_ref(),
                    &task_ai,
                    &task_org_id,
                    &task_org_name,
                    &session_after_owner,
                )
                .await?;
                Ok(PreparedAgentChatTurn {
                    history,
                    persona,
                    grounded_context,
                })
            }
            .await;

            let (assistant_status, reply_status, reply_text, reply_model) = match prep_result {
                Ok(PreparedAgentChatTurn {
                    history,
                    persona,
                    grounded_context,
                }) => {
                    let (ai_result, _redacted) = task_ai
                        .ask_agent(
                            task_org_id.as_str().to_string(),
                            persona,
                            grounded_context,
                            history,
                            safe_owner_content,
                        )
                        .await;

                    match ai_result {
                        Ok(resp) => (
                            WorkspaceAiChatStatus::Answered,
                            ChatMessageStatus::Completed,
                            resp.reply,
                            resp.model,
                        ),
                        Err(WorkspaceAiHarnessError::Unconfigured) => (
                            WorkspaceAiChatStatus::Unconfigured,
                            ChatMessageStatus::Unavailable,
                            "Interactive agent chat is not configured on this server. Set DISPATCH_AI_CHAT_ENABLED=true with a local ACP binary to enable live agent replies.".to_string(),
                            None,
                        ),
                        Err(WorkspaceAiHarnessError::Saturated) => (
                            WorkspaceAiChatStatus::Unavailable,
                            ChatMessageStatus::Unavailable,
                            "The agent chat runtime is currently busy handling other requests. Your message was saved; please retry shortly.".to_string(),
                            None,
                        ),
                        Err(WorkspaceAiHarnessError::Timeout) => (
                            WorkspaceAiChatStatus::Unavailable,
                            ChatMessageStatus::Error,
                            "The agent timed out before completing a reply. Your message was saved; please try again with a shorter prompt.".to_string(),
                            None,
                        ),
                        Err(WorkspaceAiHarnessError::Unavailable { reason }) => {
                            tracing::warn!(
                                org_id = %task_org_id,
                                session_id = %task_session_id,
                                reason = %reason,
                                "interactive agent chat harness unavailable"
                            );
                            (
                                WorkspaceAiChatStatus::Unavailable,
                                ChatMessageStatus::Unavailable,
                                "The agent chat runtime is temporarily unavailable. Your message was saved; check server ACP harness configuration and logs.".to_string(),
                                None,
                            )
                        }
                    }
                }
                Err(prep_err) => {
                    tracing::error!(
                        org_id = %task_org_id,
                        session_id = %task_session_id,
                        error = ?prep_err,
                        "failed to load chat history or grounding after persisting owner message"
                    );
                    (
                        WorkspaceAiChatStatus::Unavailable,
                        ChatMessageStatus::Error,
                        "The server could not assemble conversation context for this turn. Your message was saved; please retry shortly.".to_string(),
                        None,
                    )
                }
            };

            let agent_msg_id = match generate_random_hex_id("cmsg_")
                .and_then(|raw| ChatMessageId::new(raw).map_err(|_| OwnerError::Internal))
            {
                Ok(id) => id,
                Err(err) => {
                    tracing::error!(
                        org_id = %task_org_id,
                        session_id = %task_session_id,
                        error = ?err,
                        "failed to allocate agent chat reply message id before releasing turn guard"
                    );
                    return Err(err);
                }
            };
            let (final_session, agent_msg_rec) = match task_backend
                .append_agent_chat_reply(&AppendChatMessageInput {
                    id: agent_msg_id,
                    org_id: task_org_id.clone(),
                    session_id: task_session_id.clone(),
                    role: ChatMessageRole::Agent,
                    content: reply_text,
                    model: reply_model,
                    status: reply_status,
                })
                .await
            {
                Ok(persisted) => persisted,
                Err(err) => {
                    tracing::error!(
                        org_id = %task_org_id,
                        session_id = %task_session_id,
                        error = ?err,
                        "failed to persist paired agent chat reply before releasing turn guard"
                    );
                    return Err(err);
                }
            };
            task_runtime.publish_session_lifecycle_event(&final_session, "message_completed");
            Ok::<_, OwnerError>((
                owner_msg_rec,
                final_session,
                agent_msg_rec,
                assistant_status,
            ))
        });

        let (owner_msg_rec, final_session, agent_msg_rec, assistant_status) = completion_handle
            .await
            .map_err(|_| OwnerError::Internal)??;

        let enrichment = self.load_chat_enrichment(&org_id).await?;
        Ok(PostChatMessageResponse {
            session: enrichment.format_session(&final_session),
            owner_message: format_chat_message(owner_msg_rec),
            agent_message: format_chat_message(agent_msg_rec),
            assistant_status,
        })
    }

    pub(super) async fn format_chat_session(
        &self,
        org_id: &OrgId,
        rec: &AgentChatSessionRecord,
    ) -> Result<AgentChatSessionSummary, OwnerError> {
        let enrichment = self.load_chat_enrichment(org_id).await?;
        Ok(enrichment.format_session(rec))
    }

    async fn load_chat_enrichment(
        &self,
        org_id: &OrgId,
    ) -> Result<ChatEnrichmentContext, OwnerError> {
        let agents = self.backend.list_agents_for_org(org_id).await?;
        let agent_metadata = self.backend.list_agent_metadata_for_org(org_id).await?;
        let products = self.backend.list_products_for_org(org_id).await?;
        let policies = self.backend.list_product_policies_for_org(org_id).await?;
        let auto_merge = self.backend.list_product_auto_merge_repos(org_id).await?;

        let agent_by_id: HashMap<AgentId, dispatch_core::Agent> =
            agents.into_iter().map(|a| (a.id().clone(), a)).collect();
        let product_name_by_id: HashMap<ProductId, String> = products
            .into_iter()
            .map(|p| (p.product.id().clone(), p.product.name().to_string()))
            .collect();
        let policy_by_product: HashMap<ProductId, ProductPolicy> = policies
            .into_iter()
            .map(|p| (p.product_id.clone(), p))
            .collect();

        Ok(ChatEnrichmentContext {
            agent_by_id,
            agent_metadata,
            product_name_by_id,
            policy_by_product,
            auto_merge_by_product: auto_merge,
        })
    }

    pub(super) async fn build_agent_chat_grounding(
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
                super::comms_engine::build_org_roster_from_parts(&org_obj, &teams, &agents)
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

    // -----------------------------------------------------------------------
    // Private enrichment helpers
    // -----------------------------------------------------------------------

    async fn load_inbox_enrichment(
        &self,
        org_id: &OrgId,
    ) -> Result<InboxEnrichmentContext, OwnerError> {
        let products = self.backend.list_products_for_org(org_id).await?;
        let projects = self.backend.list_projects_for_org(org_id).await?;
        let tickets = self.backend.list_tickets_for_org(org_id).await?;
        let agents = self.backend.list_agents_for_org(org_id).await?;
        let artifacts = self.backend.list_artifacts_for_org(org_id).await?;

        let product_name_by_id: HashMap<ProductId, String> = products
            .into_iter()
            .map(|p| (p.product.id().clone(), p.product.name().to_string()))
            .collect();
        let project_title_by_id: HashMap<ProjectId, String> =
            projects.into_iter().map(|g| (g.id, g.title)).collect();
        let ticket_by_id: HashMap<dispatch_core::TicketId, TicketRecord> =
            tickets.into_iter().map(|t| (t.id.clone(), t)).collect();
        let agent_name_by_id: HashMap<AgentId, String> = agents
            .into_iter()
            .map(|a| (a.id().clone(), a.name().to_string()))
            .collect();
        let mut artifacts_by_ticket: HashMap<dispatch_core::TicketId, Vec<ArtifactReference>> =
            HashMap::new();
        for art in artifacts {
            if let Some(ref tid) = art.ticket_id {
                artifacts_by_ticket
                    .entry(tid.clone())
                    .or_default()
                    .push(art);
            }
        }

        Ok(InboxEnrichmentContext {
            product_name_by_id,
            project_title_by_id,
            ticket_by_id,
            agent_name_by_id,
            artifacts_by_ticket,
        })
    }
}

struct ChatTurnGuard {
    in_flight: Arc<StdMutex<HashSet<(OrgId, ChatSessionId)>>>,
    key: (OrgId, ChatSessionId),
}

impl ChatTurnGuard {
    fn try_acquire(
        in_flight: &Arc<StdMutex<HashSet<(OrgId, ChatSessionId)>>>,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Option<Self> {
        let key = (org_id.clone(), session_id.clone());
        let mut guard = in_flight.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.insert(key.clone()) {
            return None;
        }
        Some(Self {
            in_flight: Arc::clone(in_flight),
            key,
        })
    }
}

impl Drop for ChatTurnGuard {
    fn drop(&mut self) {
        let mut guard = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(&self.key);
    }
}

struct ChatEnrichmentContext {
    agent_by_id: HashMap<AgentId, dispatch_core::Agent>,
    agent_metadata: HashMap<AgentId, super::backend::AgentMetadata>,
    product_name_by_id: HashMap<ProductId, String>,
    policy_by_product: HashMap<ProductId, ProductPolicy>,
    auto_merge_by_product: HashMap<ProductId, Vec<String>>,
}

impl ChatEnrichmentContext {
    fn format_session(&self, rec: &AgentChatSessionRecord) -> AgentChatSessionSummary {
        let agent = self.agent_by_id.get(&rec.agent_id);
        let agent_name = agent
            .map(|a| a.name().to_string())
            .unwrap_or_else(|| rec.agent_id.as_str().to_string());
        let agent_role = agent
            .map(|a| a.role().to_string())
            .unwrap_or_else(|| "agent".to_string());
        let agent_runtime_kind = agent.map(|a| a.runtime()).unwrap_or(RuntimeKind::Codex);
        let agent_status = agent
            .map(|a| OwnerAgentStatus::from(a.status()))
            .unwrap_or(OwnerAgentStatus::Disabled);
        let agent_chat_autonomy_mode = agent
            .map(|a| a.chat_autonomy_mode())
            .unwrap_or(ChatAutonomyMode::PlanReadOnly);
        let policy = rec
            .product_id
            .as_ref()
            .and_then(|pid| self.policy_by_product.get(pid));
        let auto_merge = rec
            .product_id
            .as_ref()
            .and_then(|pid| self.auto_merge_by_product.get(pid))
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let parsed_repo = rec
            .repository
            .as_deref()
            .and_then(|r| RepoIdentifier::parse(r).ok());
        let effective = compute_effective_chat_autonomy(
            agent_chat_autonomy_mode,
            rec.autonomy_override
                .map(|ov| dispatch_core::clamp_autonomy_for_runtime(agent_runtime_kind, ov)),
            policy,
            auto_merge,
            parsed_repo.as_ref(),
        );
        let effective_mode =
            dispatch_core::clamp_autonomy_for_runtime(agent_runtime_kind, effective.effective_mode);
        let agent_model = self
            .agent_metadata
            .get(&rec.agent_id)
            .and_then(|m| m.model.clone());
        let product_name = rec
            .product_id
            .as_ref()
            .and_then(|pid| self.product_name_by_id.get(pid).cloned());

        // Elide any stale override that now exceeds the agent's lowered hire-time ceiling,
        // and defensively clamp runtime-unsupported overrides.
        let visible_override = rec
            .autonomy_override
            .map(|ov| dispatch_core::clamp_autonomy_for_runtime(agent_runtime_kind, ov))
            .filter(|ov| agent_chat_autonomy_mode.allows_step_down_to(*ov));
        let unread_count = (rec.latest_event_seq - rec.last_read_seq).max(0) as u64;

        AgentChatSessionSummary {
            id: rec.id.clone(),
            org_id: rec.org_id.clone(),
            agent_id: rec.agent_id.clone(),
            agent_name,
            agent_role,
            agent_runtime_kind,
            agent_status,
            agent_chat_autonomy_mode,
            autonomy_override: visible_override,
            effective_autonomy_mode: effective_mode,
            agent_model,
            scope_kind: rec.scope_kind,
            product_id: rec.product_id.clone(),
            product_name,
            project_id: rec.project_id.clone(),
            ticket_id: rec.ticket_id.clone(),
            title: rec.title.clone(),
            pinned: rec.pinned,
            status: rec.status,
            snoozed_until: rec.snoozed_until,
            last_read_seq: rec.last_read_seq,
            latest_event_seq: rec.latest_event_seq,
            unread_count,
            needs_attention: rec.needs_attention,
            pending_approval_count: rec.pending_approval_count,
            pending_question_count: rec.pending_question_count,
            repository: rec.repository.clone(),
            base_ref: rec.base_ref.clone(),
            worktree_active: rec.worktree_path.is_some(),
            message_count: rec.message_count,
            last_message_preview: rec.last_message_preview.clone(),
            created_at: rec.created_at,
            updated_at: rec.updated_at,
            last_message_at: rec.last_message_at,
        }
    }
}

/// Folds event-sourced context window telemetry and sub-agent status entries from
/// persisted `agent_chat_events` without requiring additional database tables.
pub(crate) fn fold_chat_session_telemetry(
    events: &[super::backend::AgentChatEventRecord],
) -> (Option<ChatContextUsage>, Vec<ChatSubAgentItem>) {
    let mut context_usage: Option<ChatContextUsage> = None;
    let mut sub_agent_order: Vec<String> = Vec::new();
    let mut sub_agents_by_id: std::collections::HashMap<String, ChatSubAgentItem> =
        std::collections::HashMap::new();

    for ev in events {
        match ev.event_type.as_str() {
            "context_usage_updated" => {
                let used = ev
                    .payload_json
                    .get("used_tokens")
                    .and_then(serde_json::Value::as_u64);
                let max = ev
                    .payload_json
                    .get("max_tokens")
                    .and_then(serde_json::Value::as_u64)
                    .filter(|v| *v > 0);
                if let (Some(used_tokens), Some(max_tokens)) = (used, max) {
                    let percent_used =
                        ((used_tokens as f64 / max_tokens as f64) * 100.0).clamp(0.0, 100.0) as f32;
                    let compacted_at = context_usage.as_ref().and_then(|u| u.compacted_at);
                    context_usage = Some(ChatContextUsage {
                        used_tokens,
                        max_tokens,
                        percent_used,
                        compacted_at,
                    });
                }
            }
            "context_compacted" => {
                let used_tokens = ev
                    .payload_json
                    .get("used_tokens")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0);
                let max_tokens = ev
                    .payload_json
                    .get("max_tokens")
                    .and_then(serde_json::Value::as_u64)
                    .filter(|v| *v > 0)
                    .unwrap_or(200_000);
                let percent_used =
                    ((used_tokens as f64 / max_tokens as f64) * 100.0).clamp(0.0, 100.0) as f32;
                let compacted_at = ev
                    .payload_json
                    .get("compacted_at")
                    .and_then(serde_json::Value::as_str)
                    .and_then(|s| s.parse::<chrono::DateTime<chrono::Utc>>().ok())
                    .unwrap_or(ev.created_at);
                context_usage = Some(ChatContextUsage {
                    used_tokens,
                    max_tokens,
                    percent_used,
                    compacted_at: Some(compacted_at),
                });
            }
            "sub_agent_updated" => {
                let Some(id) = ev
                    .payload_json
                    .get("sub_agent_id")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                let role = ev
                    .payload_json
                    .get("role")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("Sub-agent")
                    .to_string();
                let status = match ev
                    .payload_json
                    .get("status")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("running")
                {
                    "completed" => ChatSubAgentStatus::Completed,
                    "failed" => ChatSubAgentStatus::Failed,
                    _ => ChatSubAgentStatus::Running,
                };
                let summary = ev
                    .payload_json
                    .get("summary")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let is_terminal = !matches!(status, ChatSubAgentStatus::Running);

                if let Some(existing) = sub_agents_by_id.get_mut(id) {
                    existing.role = role;
                    existing.status = status;
                    if summary.is_some() {
                        existing.summary = summary;
                    }
                    if is_terminal {
                        existing.completed_at = Some(ev.created_at);
                    }
                } else {
                    sub_agent_order.push(id.to_string());
                    sub_agents_by_id.insert(
                        id.to_string(),
                        ChatSubAgentItem {
                            id: id.to_string(),
                            role,
                            status,
                            summary,
                            started_at: ev.created_at,
                            completed_at: is_terminal.then_some(ev.created_at),
                        },
                    );
                }
            }
            _ => {}
        }
    }

    let sub_agents = sub_agent_order
        .into_iter()
        .filter_map(|id| sub_agents_by_id.remove(&id))
        .collect();
    (context_usage, sub_agents)
}

fn format_chat_message(rec: AgentChatMessageRecord) -> AgentChatMessageItem {
    AgentChatMessageItem {
        id: rec.id,
        session_id: rec.session_id,
        seq: rec.seq,
        role: rec.role,
        content: rec.content,
        model: rec.model,
        status: rec.status,
        created_at: rec.created_at,
    }
}

struct InboxEnrichmentContext {
    product_name_by_id: HashMap<ProductId, String>,
    project_title_by_id: HashMap<ProjectId, String>,
    ticket_by_id: HashMap<dispatch_core::TicketId, TicketRecord>,
    agent_name_by_id: HashMap<AgentId, String>,
    artifacts_by_ticket: HashMap<dispatch_core::TicketId, Vec<ArtifactReference>>,
}

impl InboxEnrichmentContext {
    fn format_card(&self, rec: &DecisionCardRecord) -> InboxCardItem {
        let card = &rec.card;
        let meta = &rec.inbox_metadata;
        let kind = map_card_kind(card.kind());
        let status = if card.is_pending() {
            InboxCardStatus::Pending
        } else {
            InboxCardStatus::Resolved
        };

        let ticket = card.ticket_id().and_then(|id| self.ticket_by_id.get(id));
        let project_title = card
            .project_id()
            .and_then(|id| self.project_title_by_id.get(id).cloned());
        let requested_by_name = card
            .requested_by()
            .and_then(|id| self.agent_name_by_id.get(id).cloned());

        let (
            default_why_you,
            default_rec,
            default_impact,
            default_after,
            target_environment,
            repository,
            plan_sha256,
            execution_id,
            is_unknown_outcome_hold,
            mut evidence,
        ) = match card.kind() {
            DecisionCardKind::ClarificationQuestion { question, options } => {
                let rec_text = options
                    .first()
                    .map(|opt| format!("Recommended option: {opt}"))
                    .unwrap_or_else(|| {
                        "Provide a clear answer so the assigned agent can continue.".to_string()
                    });
                (
                    format!("Agent requested owner clarification: {question}"),
                    rec_text,
                    "Keeps linked ticket paused until requirements are unambiguous.".to_string(),
                    "Your answer records the decision on the linked ticket and unblocks work."
                        .to_string(),
                    None,
                    None,
                    None,
                    None,
                    false,
                    vec![InboxEvidenceItem {
                        label: "Clarification Question".to_string(),
                        kind: "question".to_string(),
                        reference: redact_text_for_inbox(question),
                    }],
                )
            }
            DecisionCardKind::PlanActionApproval {
                summary,
                action,
                target_environment,
                repository,
            } => (
                format!("Guarded action `{action:?}` requires explicit human owner approval."),
                redact_text_for_inbox(summary),
                "Authorizes the proposed guarded action within product policy boundaries."
                    .to_string(),
                "Approving unlocks execution of this plan; requesting changes pauses execution."
                    .to_string(),
                target_environment.clone(),
                repository.as_ref().map(|r| r.as_str().to_string()),
                None,
                None,
                false,
                vec![InboxEvidenceItem {
                    label: "Proposed Plan".to_string(),
                    kind: "plan".to_string(),
                    reference: redact_text_for_inbox(summary),
                }],
            ),
            DecisionCardKind::InfraExactPlanApproval {
                summary,
                target_environment,
                plan_sha256,
                artifact_ref,
            } => {
                let mut ev = vec![InboxEvidenceItem {
                    label: "Exact Plan SHA-256".to_string(),
                    kind: "sha256".to_string(),
                    reference: plan_sha256.as_str().to_string(),
                }];
                if let Some(art_ref) = artifact_ref {
                    ev.push(InboxEvidenceItem {
                        label: "Plan Artifact".to_string(),
                        kind: "artifact".to_string(),
                        reference: redact_text_for_inbox(art_ref),
                    });
                }
                (
                    format!(
                        "Infrastructure mutation targeting `{}` ({:?}) requires exact-plan SHA approval.",
                        target_environment.name(),
                        target_environment.tier()
                    ),
                    redact_text_for_inbox(summary),
                    "Applies infrastructure changes bound strictly to the reviewed plan digest."
                        .to_string(),
                    "Approving binds approval to this exact SHA-256; any drift invalidates approval."
                        .to_string(),
                    Some(target_environment.clone()),
                    None,
                    Some(plan_sha256.clone()),
                    None,
                    false,
                    ev,
                )
            }
            DecisionCardKind::EscalationHoldResolution {
                execution_id,
                reason,
                is_unknown_outcome_hold,
            } => (
                if *is_unknown_outcome_hold {
                    "Execution entered an unknown-outcome hold and retains ownership locks until reconciled by the owner."
                        .to_string()
                } else {
                    "Guardrail or workflow escalation requires owner decision before proceeding."
                        .to_string()
                },
                if *is_unknown_outcome_hold {
                    "Verify external side effects and confirm the true terminal outcome before releasing locks."
                        .to_string()
                } else {
                    "Review escalation details and approve continuation or request changes."
                        .to_string()
                },
                if *is_unknown_outcome_hold {
                    "Agent and ticket ownership locks remain held until explicitly reconciled."
                        .to_string()
                } else {
                    "Affects project budget and continuation policy for linked tickets.".to_string()
                },
                if *is_unknown_outcome_hold {
                    "Reconciling records the confirmed outcome and allows safe lock release."
                        .to_string()
                } else {
                    "Resolving updates the escalation status and resumes or halts linked work."
                        .to_string()
                },
                None,
                None,
                None,
                execution_id.clone(),
                *is_unknown_outcome_hold,
                vec![InboxEvidenceItem {
                    label: "Escalation Reason".to_string(),
                    kind: "escalation".to_string(),
                    reference: redact_text_for_inbox(reason),
                }],
            ),
        };

        // Append metadata evidence if explicitly stored.
        if let Some(meta_evidence) = meta.get("evidence").and_then(Value::as_array) {
            let parsed: Vec<InboxEvidenceItem> = meta_evidence
                .iter()
                .filter_map(|item| {
                    let obj = item.as_object()?;
                    let label = obj.get("label")?.as_str()?.trim();
                    let kind = obj.get("kind")?.as_str()?.trim();
                    let reference = obj.get("reference")?.as_str()?.trim();
                    if label.is_empty() || reference.is_empty() {
                        return None;
                    }
                    Some(InboxEvidenceItem {
                        label: label.to_string(),
                        kind: kind.to_string(),
                        reference: redact_text_for_inbox(reference),
                    })
                })
                .collect();
            if !parsed.is_empty() {
                evidence = parsed;
            }
        }

        // Attach redacted artifact references linked to the card's ticket.
        if let Some(tid) = card.ticket_id()
            && let Some(ticket_artifacts) = self.artifacts_by_ticket.get(tid)
        {
            for art in ticket_artifacts.iter().take(5) {
                evidence.push(InboxEvidenceItem {
                    label: format!("Artifact ({})", art.kind),
                    kind: "artifact".to_string(),
                    reference: format!("{} (sha256: {})", art.object_key, art.sha256),
                });
            }
        }

        let why_you = meta_string(meta, "why_you").unwrap_or(default_why_you);
        let recommendation = meta_string(meta, "recommendation").unwrap_or(default_rec);
        let impact = meta_string(meta, "impact").unwrap_or(default_impact);
        let after_your_answer = meta_string(meta, "after_your_answer").unwrap_or(default_after);
        let options = extract_card_options(card, meta);

        let resolution = card.resolution().map(|res_rec| {
            let inferred_action = meta
                .get("resolution_action")
                .and_then(|v| serde_json::from_value::<InboxResolutionAction>(v.clone()).ok())
                .unwrap_or_else(|| infer_resolution_action(&res_rec.resolution));
            let selected_option = meta_string(meta, "resolution_selected_option");
            let note = meta_string(meta, "resolution_note");
            InboxResolutionSummary {
                action: inferred_action,
                summary: summarize_resolution(&res_rec.resolution),
                selected_option,
                note,
                resolved_by: res_rec.resolved_by.as_ref().map(|a| a.as_str().to_string()),
                resolved_at: rec.resolved_at,
            }
        });

        let follow_up_questions: Vec<InboxFollowUpQuestion> = meta
            .get("follow_up_questions")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| {
                        let obj = item.as_object()?;
                        let asked_by = obj.get("asked_by")?.as_str()?.trim();
                        let question = obj.get("question")?.as_str()?.trim();
                        let asked_at_raw = obj.get("asked_at")?.as_str()?.trim();
                        let asked_at = chrono::DateTime::parse_from_rfc3339(asked_at_raw)
                            .ok()?
                            .with_timezone(&Utc);
                        if asked_by.is_empty() || question.is_empty() {
                            return None;
                        }
                        Some(InboxFollowUpQuestion {
                            asked_by: asked_by.to_string(),
                            question: redact_text_for_inbox(question),
                            asked_at,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();

        InboxCardItem {
            id: card.id().clone(),
            org_id: card.org_id().clone(),
            product_id: card.product_id().clone(),
            product_name: self.product_name_by_id.get(card.product_id()).cloned(),
            project_id: card.project_id().cloned(),
            project_title,
            ticket_id: card.ticket_id().cloned(),
            ticket_title: ticket.map(|t| t.title.clone()),
            ticket_stage: ticket.map(|t| t.workflow.stage()),
            requested_by: card.requested_by().cloned(),
            requested_by_name,
            title: card.title().to_string(),
            kind,
            status,
            why_you,
            recommendation,
            evidence,
            impact,
            after_your_answer,
            options,
            target_environment,
            repository,
            plan_sha256,
            execution_id,
            comms_room_id: meta_string(meta, "comms_room_id")
                .and_then(|raw| dispatch_core::RoomId::new(raw).ok()),
            source_kind: None,
            chat_session_id: None,
            question_id: None,
            deep_link_url: None,
            is_unknown_outcome_hold,
            follow_up_questions,
            resolution,
            created_at: rec.created_at,
            resolved_at: rec.resolved_at,
        }
    }
}

fn meta_string(meta: &Value, key: &str) -> Option<String> {
    meta.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(redact_text_for_inbox)
}

fn redact_text_for_inbox(input: &str) -> String {
    let res = Redactor::new().redact_str(input);
    res.redacted_str()
        .map(str::to_string)
        .unwrap_or_else(|_| String::from_utf8_lossy(&res.redacted_bytes).into_owned())
}

const fn map_card_kind(kind: &DecisionCardKind) -> OwnerDecisionCardKind {
    match kind {
        DecisionCardKind::ClarificationQuestion { .. } => {
            OwnerDecisionCardKind::ClarificationQuestion
        }
        DecisionCardKind::PlanActionApproval { .. } => OwnerDecisionCardKind::PlanActionApproval,
        DecisionCardKind::InfraExactPlanApproval { .. } => {
            OwnerDecisionCardKind::InfraExactPlanApproval
        }
        DecisionCardKind::EscalationHoldResolution { .. } => {
            OwnerDecisionCardKind::EscalationHoldResolution
        }
    }
}

const fn infer_resolution_action(resolution: &DecisionResolution) -> InboxResolutionAction {
    match resolution {
        DecisionResolution::Answered { .. }
        | DecisionResolution::Approved { .. }
        | DecisionResolution::ExactPlanApproved { .. }
        | DecisionResolution::HoldReconciled { .. }
        | DecisionResolution::EscalationResolved { .. } => InboxResolutionAction::Accept,
        DecisionResolution::Rejected { .. }
        | DecisionResolution::Superseded { .. }
        | DecisionResolution::Expired => InboxResolutionAction::RequestChanges,
    }
}

fn summarize_resolution(resolution: &DecisionResolution) -> String {
    match resolution {
        DecisionResolution::Answered { answer } => answer.clone(),
        DecisionResolution::Approved { note } => note
            .clone()
            .unwrap_or_else(|| "Approved by owner".to_string()),
        DecisionResolution::ExactPlanApproved {
            approved_plan_sha256,
            note,
        } => match note {
            Some(n) => format!("Approved plan {approved_plan_sha256}: {n}"),
            None => format!("Approved exact plan {approved_plan_sha256}"),
        },
        DecisionResolution::HoldReconciled { outcome, note } => {
            format!("Reconciled as {outcome:?}: {note}")
        }
        DecisionResolution::EscalationResolved { note } => note.clone(),
        DecisionResolution::Rejected { reason } => reason.clone(),
        DecisionResolution::Superseded { reason } => format!("Superseded: {reason}"),
        DecisionResolution::Expired => "Expired".to_string(),
    }
}

fn derive_operator_id(owner: &OwnerPrincipal) -> String {
    let raw = owner.subject.trim();
    let sanitized: String = raw
        .chars()
        .map(|ch| if ch.is_ascii_graphic() { ch } else { '_' })
        .take(96)
        .collect();
    if let Ok(op) = OperatorId::new(sanitized) {
        op.as_str().to_string()
    } else {
        "owner".to_string()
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

fn routine_to_item(
    record: RoutineRecord,
    product_names: &HashMap<ProductId, String>,
    agent_names: &HashMap<AgentId, String>,
) -> OwnerRoutineItem {
    let product_name = product_names.get(&record.product_id).cloned();
    let assigned_agent_name = record
        .assigned_agent_id
        .as_ref()
        .and_then(|id| agent_names.get(id).cloned());
    OwnerRoutineItem {
        id: record.id,
        org_id: record.org_id,
        product_id: record.product_id,
        product_name,
        project_id: record.project_id,
        assigned_agent_id: record.assigned_agent_id,
        assigned_agent_name,
        name: record.name,
        schedule_cron: record.schedule_cron,
        prompt_template: record.prompt_template,
        enabled: record.enabled,
        last_run_at: record.last_run_at,
        next_run_at: record.next_run_at,
        created_at: record.created_at,
        updated_at: record.updated_at,
    }
}

const fn runtime_display_name(rt: RuntimeKind) -> &'static str {
    match rt {
        RuntimeKind::Codex => "Codex",
        RuntimeKind::CursorCloud => "CursorCloud",
        RuntimeKind::Antigravity => "Antigravity",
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

fn validate_routine_id(raw: &str) -> Result<(), OwnerError> {
    if raw.is_empty()
        || raw.len() > MAX_ROUTINE_ID_LEN
        || !raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(OwnerError::BadRequest("invalid routine identifier"));
    }
    Ok(())
}

/// Validates a standard 5-field cron expression (`min hour dom month dow`).
pub(crate) fn validate_cron_expression(raw: &str) -> Result<String, OwnerError> {
    let trimmed = validate_non_empty_bounded(
        raw,
        MAX_CRON_LEN,
        "schedule_cron must not be empty",
        "schedule_cron exceeds maximum length",
    )?;
    if !trimmed.is_ascii() {
        return Err(OwnerError::BadRequest(
            "schedule_cron must be a valid 5-field ASCII cron expression",
        ));
    }
    let fields: Vec<&str> = trimmed.split_ascii_whitespace().collect();
    if fields.len() != 5 {
        return Err(OwnerError::BadRequest(
            "schedule_cron must have exactly 5 fields (minute hour day-of-month month day-of-week)",
        ));
    }

    const BOUNDS: [(u32, u32); 5] = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 7)];
    for (field, (min, max)) in fields.iter().zip(BOUNDS.iter()) {
        for part in field.split(',') {
            if part.is_empty() {
                return Err(OwnerError::BadRequest("invalid cron expression field"));
            }
            let (range_part, step_part) = match part.split_once('/') {
                Some((r, s)) => (r, Some(s)),
                None => (part, None),
            };
            if let Some(step_raw) = step_part {
                let step = parse_cron_uint(step_raw, "invalid cron step value")?;
                if step == 0 || step > *max {
                    return Err(OwnerError::BadRequest("cron step value out of range"));
                }
            }
            if range_part == "*" {
                continue;
            }
            if let Some((start_raw, end_raw)) = range_part.split_once('-') {
                let start = parse_cron_uint(start_raw, "invalid cron range start")?;
                let end = parse_cron_uint(end_raw, "invalid cron range end")?;
                if start < *min || end > *max || start > end {
                    return Err(OwnerError::BadRequest("cron range out of bounds"));
                }
            } else {
                let value = parse_cron_uint(range_part, "invalid cron numeric value")?;
                if value < *min || value > *max {
                    return Err(OwnerError::BadRequest("cron value out of bounds"));
                }
            }
        }
    }

    Ok(fields.join(" "))
}

fn parse_cron_uint(raw: &str, err_msg: &'static str) -> Result<u32, OwnerError> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(OwnerError::BadRequest(err_msg));
    }
    raw.parse::<u32>()
        .map_err(|_| OwnerError::BadRequest(err_msg))
}

fn truncate_utf8_bytes(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_string();
    }
    const SUFFIX: &str = "…";
    let budget = max_bytes.saturating_sub(SUFFIX.len());
    let mut end = budget.min(input.len());
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = String::with_capacity(end + SUFFIX.len());
    out.push_str(&input[..end]);
    out.push_str(SUFFIX);
    out
}

#[cfg(test)]
mod tests {
    use super::validate_cron_expression;

    #[test]
    fn cron_validator_accepts_valid_5_field_expressions_and_rejects_malformed() {
        assert_eq!(
            validate_cron_expression("  0 9 * * 1-5 ").unwrap(),
            "0 9 * * 1-5"
        );
        assert_eq!(
            validate_cron_expression("*/15 0-23 1,15 * 0").unwrap(),
            "*/15 0-23 1,15 * 0"
        );

        for invalid in [
            "",
            "* * * *",
            "* * * * * *",
            "60 * * * *",
            "* 24 * * *",
            "* * 0 * *",
            "*/0 * * * *",
            "5-2 * * * *",
            "foo * * * *",
            "+5 * * * *",
            "*/+5 * * * *",
            "1-+5 * * * *",
        ] {
            assert!(
                validate_cron_expression(invalid).is_err(),
                "expected invalid cron `{invalid}` to fail"
            );
        }
    }
}
