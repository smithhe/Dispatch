//! Ticket creation, metadata patching, and `TicketWorkflow` stage transitions.

use chrono::Utc;
use dispatch_core::{TicketId, TicketKind, TicketStage, TicketWorkflow};

use crate::db::{ProjectStatus, TicketRecord};
use crate::owner::OwnerError;
use crate::owner::backend::{TicketMutation, TicketWorkflowMutation, ValidatedBlocker};
use crate::owner::types::{
    BlockerInput, CreateTicketRequest, OwnerTicketSummary, TransitionTicketStageRequest,
    UpdateTicketRequest,
};

use super::core::OwnerService;
use super::helpers::{generate_random_hex_id, validate_non_empty_bounded};

const MAX_TITLE_LEN: usize = 256;
const MAX_DESCRIPTION_LEN: usize = 16_384;
const MAX_BLOCKER_FIELD_LEN: usize = 512;

impl OwnerService {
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

fn generate_ticket_id() -> Result<TicketId, OwnerError> {
    let raw = generate_random_hex_id("tkt_")?;
    TicketId::new(raw).map_err(|_| OwnerError::Internal)
}
