//! Interactive Agent Chat session listing, creation, inspection, and metadata updates.

use dispatch_core::{
    AgentId, ChatScopeKind, ChatSessionId, OrgId, RepoIdentifier, TicketId,
    default_chat_session_title, validate_chat_base_ref, validate_chat_scope_binding,
    validate_chat_session_title,
};

use super::super::OwnerError;
use super::super::backend::{ChatSessionMutation, NewChatSessionInput};
use super::super::service::{
    OwnerService, generate_random_hex_id, parse_optional_product_id, parse_optional_project_id,
};
use super::super::types::{
    AgentChatMessageItem, AgentChatSessionDetailResponse, AgentChatSessionSummary,
    ChatSessionListQuery, ChatSessionListResponse, CreateChatSessionRequest,
    UpdateChatSessionRequest,
};
use super::chat_enrichment::{fold_chat_session_telemetry, format_chat_message};

impl OwnerService {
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
            super::super::validate_runtime_chat_autonomy(agent.runtime(), requested_override)?;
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
}
