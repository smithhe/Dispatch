//! Decision Inbox listing, triage projections, and atomic card resolution operations.

use std::collections::{HashMap, HashSet};

use chrono::Utc;
use dispatch_core::{ChatSessionId, DecisionCardId, OperatorId, ProductId};

use crate::auth::OwnerPrincipal;

use super::super::OwnerError;
use super::super::backend::{
    DecisionCardResolutionPlan, ResolveDecisionCardInput, resolve_locked_decision_card,
};
use super::super::service::{OwnerService, parse_optional_product_id, parse_optional_project_id};
use super::super::types::{
    InboxCardItem, InboxCardStatus, InboxEvidenceItem, InboxListQuery, InboxListResponse,
    InboxStatusFilter, OwnerDecisionCardKind, ResolveInboxCardRequest, ResolveInboxCardResponse,
};
use super::inbox_enrichment::map_card_kind;
use super::shared::MAX_NOTE_LEN;

impl OwnerService {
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

        let question_by_card_id: HashMap<&DecisionCardId, &super::super::types::AgentQuestionItem> =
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
        let unlinked_questions: Vec<&super::super::types::AgentQuestionItem> =
            pending_agent_questions
                .iter()
                .filter(|q| {
                    !q.escalation_card_id
                        .as_ref()
                        .is_some_and(|cid| existing_card_ids.contains(cid))
                })
                .collect();

        if !unlinked_questions.is_empty() {
            let chat_sessions = self.backend.list_chat_sessions_for_org(&org_id).await?;
            let chat_by_id: HashMap<
                &ChatSessionId,
                &super::super::backend::AgentChatSessionRecord,
            > = chat_sessions.iter().map(|s| (&s.id, s)).collect();
            let mut room_by_id: HashMap<
                dispatch_core::RoomId,
                super::super::backend::CommsRoomRecord,
            > = HashMap::new();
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
                    super::super::types::AgentQuestionSourceKind::Chat => (
                        q.chat_session_id.clone(),
                        q.chat_session_id
                            .as_ref()
                            .map(|sid| format!("/chat?session={}&question={}", sid.as_str(), q.id)),
                    ),
                    super::super::types::AgentQuestionSourceKind::Comms => (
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
                                super::super::backend::terminal_outcome_str(
                                    target.terminal_outcome
                                )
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
