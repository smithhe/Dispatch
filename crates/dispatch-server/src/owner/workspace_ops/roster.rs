//! Agent roster change decision card creation (hire, promote, reassign, and retire).

use dispatch_core::{ActionType, DecisionCard, DecisionCardId, DecisionCardKind, RuntimeKind};
use serde_json::json;

use super::super::OwnerError;
use super::super::service::{OwnerService, generate_random_hex_id, validate_non_empty_bounded};
use super::super::types::{CreateRosterRequest, CreateRosterRequestResponse, RosterChangeAction};
use super::inbox_enrichment::redact_text_for_inbox;
use super::shared::{MAX_NOTE_LEN, MAX_SHORT_LABEL_LEN};

impl OwnerService {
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
}

const fn runtime_display_name(rt: RuntimeKind) -> &'static str {
    match rt {
        RuntimeKind::Codex => "Codex",
        RuntimeKind::CursorCloud => "CursorCloud",
        RuntimeKind::Antigravity => "Antigravity",
    }
}
