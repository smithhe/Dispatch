//! Ticket stop and resume controls with durable persistence and supervisor fan-out.

use chrono::Utc;
use dispatch_core::{StopControl, StopScope, TicketId};

use crate::owner::OwnerError;
use crate::owner::types::{ResumeTicketResponse, StopTicketRequest, StopTicketResponse};

use super::core::OwnerService;
use super::helpers::validate_non_empty_bounded;

const MAX_STOP_REASON_LEN: usize = 512;

impl OwnerService {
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
}
