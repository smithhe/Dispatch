//! Grounded Workspace AI Assistant chat endpoint logic.

use dispatch_core::{OrgId, TicketStage};

use super::super::OwnerError;
use super::super::ai::{WorkspaceAiHarnessError, WorkspaceAiService};
use super::super::service::{OwnerService, validate_non_empty_bounded};
use super::super::types::{
    AiChatRole, WorkspaceAiChatRequest, WorkspaceAiChatResponse, WorkspaceAiChatStatus,
};
use super::shared::{
    MAX_AI_CONTEXT_BYTES, MAX_AI_CONTEXT_REPOS, MAX_AI_HISTORY_TURN_LEN, truncate_utf8_bytes,
};

const MAX_AI_MESSAGE_LEN: usize = 4096;
const MAX_AI_HISTORY_TURNS: usize = 10;

impl OwnerService {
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
}
