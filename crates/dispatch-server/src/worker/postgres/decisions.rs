//! Atomic decision card and pending question creation under product locks.

use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, DecisionCard, DecisionCardKind, ExecutionId, ProjectId, TicketId};
use sqlx::Row;

use crate::db::{DbError, PendingQuestionRecord, map_write_error};
use crate::worker::WorkerError;

use super::backend::PostgresWorkerBackend;
use super::errors::map_db_error;

impl PostgresWorkerBackend {
    pub(super) async fn create_decision_card_and_question_inner(
        &self,
        card: &DecisionCard,
        question: &PendingQuestionRecord,
    ) -> Result<(), WorkerError> {
        let payload = serde_json::to_value(card.kind()).map_err(|_| WorkerError::Internal)?;
        let resolution = card
            .resolution()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|_| WorkerError::Internal)?;
        let resolved_at: Option<DateTime<Utc>> = resolution.as_ref().map(|_| Utc::now());

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|err| map_db_error(DbError::from(err)))?;

        // Lock the parent product `FOR SHARE` first (strict top-down lock order: `products` ->
        // `decision_cards` -> `pending_questions`) and reject inserting decision cards or
        // questions under an archived product.
        if question.org_id != *card.org_id() || question.product_id != *card.product_id() {
            return Err(WorkerError::ScopeViolation(
                "question org/product does not match decision card",
            ));
        }
        let product_row = sqlx::query(
            r#"
            SELECT status
            FROM products
            WHERE org_id = $1 AND id = $2
            FOR SHARE
            "#,
        )
        .bind(card.org_id().as_str())
        .bind(card.product_id().as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| map_db_error(DbError::from(err)))?;
        let Some(product_row) = product_row else {
            return Err(WorkerError::ScopeViolation(
                "product does not exist for decision card",
            ));
        };
        let product_status: String = product_row
            .try_get("status")
            .map_err(|err| map_db_error(DbError::from(err)))?;
        if product_status == "archived" {
            return Err(WorkerError::ScopeViolation(
                "cannot create decision cards under an archived product",
            ));
        }

        sqlx::query(
            r#"
            INSERT INTO decision_cards (
                id,
                org_id,
                product_id,
                project_id,
                ticket_id,
                requested_by,
                title,
                card_kind,
                payload,
                resolution,
                resolved_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            "#,
        )
        .bind(card.id().as_str())
        .bind(card.org_id().as_str())
        .bind(card.product_id().as_str())
        .bind(card.project_id().map(ProjectId::as_str))
        .bind(card.ticket_id().map(TicketId::as_str))
        .bind(card.requested_by().map(AgentId::as_str))
        .bind(card.title())
        .bind(decision_card_kind_str(card.kind()))
        .bind(sqlx::types::Json(payload))
        .bind(resolution.map(sqlx::types::Json))
        .bind(resolved_at)
        .execute(&mut *tx)
        .await
        .map_err(|err| map_db_error(map_write_error(err)))?;

        sqlx::query(
            r#"
            INSERT INTO pending_questions (
                id,
                org_id,
                product_id,
                project_id,
                ticket_id,
                execution_id,
                decision_card_id,
                asked_by,
                question,
                options,
                status,
                answer,
                answered_by,
                answered_at,
                created_at,
                updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
            "#,
        )
        .bind(&question.id)
        .bind(question.org_id.as_str())
        .bind(question.product_id.as_str())
        .bind(question.project_id.as_ref().map(ProjectId::as_str))
        .bind(question.ticket_id.as_ref().map(TicketId::as_str))
        .bind(question.execution_id.as_ref().map(ExecutionId::as_str))
        .bind(question.decision_card_id.as_ref().map(|id| id.as_str()))
        .bind(question.asked_by.as_ref().map(AgentId::as_str))
        .bind(&question.question)
        .bind(&question.options)
        .bind(question.status.as_str())
        .bind(question.answer.as_deref())
        .bind(question.answered_by.as_deref())
        .bind(question.answered_at)
        .bind(question.created_at)
        .bind(question.updated_at)
        .execute(&mut *tx)
        .await
        .map_err(|err| map_db_error(map_write_error(err)))?;

        tx.commit()
            .await
            .map_err(|err| map_db_error(DbError::from(err)))?;
        Ok(())
    }
}

fn decision_card_kind_str(kind: &DecisionCardKind) -> &'static str {
    match kind {
        DecisionCardKind::ClarificationQuestion { .. } => "clarification_question",
        DecisionCardKind::PlanActionApproval { .. } => "plan_action_approval",
        DecisionCardKind::InfraExactPlanApproval { .. } => "infra_exact_plan_approval",
        DecisionCardKind::EscalationHoldResolution { .. } => "escalation_hold_resolution",
    }
}
