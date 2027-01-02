//! Decision Inbox enrichment loading, card formatting, and metadata redaction helpers.

use std::collections::HashMap;

use chrono::Utc;
use dispatch_core::{AgentId, DecisionCardKind, DecisionResolution, OrgId, ProductId, ProjectId};
use serde_json::Value;

use crate::db::{ArtifactReference, TicketRecord};
use crate::storage::Redactor;

use super::super::OwnerError;
use super::super::backend::{DecisionCardRecord, extract_card_options};
use super::super::service::OwnerService;
use super::super::types::{
    InboxCardItem, InboxCardStatus, InboxEvidenceItem, InboxFollowUpQuestion,
    InboxResolutionAction, InboxResolutionSummary, OwnerDecisionCardKind,
};

impl OwnerService {
    pub(super) async fn load_inbox_enrichment(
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

pub(super) struct InboxEnrichmentContext {
    pub(super) product_name_by_id: HashMap<ProductId, String>,
    pub(super) project_title_by_id: HashMap<ProjectId, String>,
    pub(super) ticket_by_id: HashMap<dispatch_core::TicketId, TicketRecord>,
    agent_name_by_id: HashMap<AgentId, String>,
    artifacts_by_ticket: HashMap<dispatch_core::TicketId, Vec<ArtifactReference>>,
}

impl InboxEnrichmentContext {
    pub(super) fn format_card(&self, rec: &DecisionCardRecord) -> InboxCardItem {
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

pub(super) fn redact_text_for_inbox(input: &str) -> String {
    let res = Redactor::new().redact_str(input);
    res.redacted_str()
        .map(str::to_string)
        .unwrap_or_else(|_| String::from_utf8_lossy(&res.redacted_bytes).into_owned())
}

pub(super) const fn map_card_kind(kind: &DecisionCardKind) -> OwnerDecisionCardKind {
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
