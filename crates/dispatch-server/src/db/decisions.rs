//! Decision Inbox cards and pending clarification questions repository.

use chrono::{DateTime, Utc};
use dispatch_core::{
    AgentId, DecisionCard, DecisionCardId, DecisionCardKind, ExecutionId, GoalId, OrgId, ProjectId,
    TicketId,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use super::{DbError, map_write_error};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PendingQuestionStatus {
    #[default]
    Pending,
    Answered,
    Dismissed,
    Expired,
}

impl PendingQuestionStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Answered => "answered",
            Self::Dismissed => "dismissed",
            Self::Expired => "expired",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, DbError> {
        match raw {
            "pending" => Ok(Self::Pending),
            "answered" => Ok(Self::Answered),
            "dismissed" => Ok(Self::Dismissed),
            "expired" => Ok(Self::Expired),
            other => Err(DbError::InvalidData(format!(
                "unknown pending question status `{other}`"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingQuestionRecord {
    pub id: String,
    pub org_id: OrgId,
    pub project_id: ProjectId,
    pub goal_id: Option<GoalId>,
    pub ticket_id: Option<TicketId>,
    pub execution_id: Option<ExecutionId>,
    pub decision_card_id: Option<DecisionCardId>,
    pub asked_by: Option<AgentId>,
    pub question: String,
    pub options: Vec<String>,
    pub status: PendingQuestionStatus,
    pub answer: Option<String>,
    pub answered_by: Option<String>,
    pub answered_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct DecisionRepository {
    pool: PgPool,
}

impl DecisionRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn create_decision_card(&self, card: &DecisionCard) -> Result<(), DbError> {
        let payload = serde_json::to_value(card.kind())?;
        let resolution = card.resolution().map(serde_json::to_value).transpose()?;
        let resolved_at: Option<DateTime<Utc>> = resolution.as_ref().map(|_| Utc::now());

        sqlx::query(
            r#"
            INSERT INTO decision_cards (
                id,
                org_id,
                project_id,
                goal_id,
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
        .bind(card.project_id().as_str())
        .bind(card.goal_id().map(GoalId::as_str))
        .bind(card.ticket_id().map(TicketId::as_str))
        .bind(card.requested_by().map(AgentId::as_str))
        .bind(card.title())
        .bind(card_kind_str(card.kind()))
        .bind(sqlx::types::Json(payload))
        .bind(resolution.map(sqlx::types::Json))
        .bind(resolved_at)
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;
        Ok(())
    }

    pub async fn get_decision_card(
        &self,
        id: &DecisionCardId,
    ) -> Result<Option<DecisionCard>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, project_id, goal_id, ticket_id, requested_by,
                title, payload, resolution
            FROM decision_cards
            WHERE id = $1
            "#,
        )
        .bind(id.as_str())
        .fetch_optional(&self.pool)
        .await?;

        row.as_ref().map(map_decision_card_row).transpose()
    }

    pub async fn list_pending_decision_cards(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<DecisionCard>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, project_id, goal_id, ticket_id, requested_by,
                title, payload, resolution
            FROM decision_cards
            WHERE org_id = $1 AND resolution IS NULL
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_decision_card_row).collect()
    }

    /// Atomically persists the resolution recorded on `card` only if the stored row is still
    /// unresolved (`resolution IS NULL`) and its immutable fields (`org_id`, `project_id`,
    /// `goal_id`, `ticket_id`, `requested_by`, `title`, and `kind`) match the authoritative
    /// persisted card. Returns `Ok(true)` if transitioned or `Ok(false)` if already resolved or
    /// absent.
    pub async fn resolve_decision_card(
        &self,
        card: &DecisionCard,
        resolved_at: DateTime<Utc>,
    ) -> Result<bool, DbError> {
        let Some(record) = card.resolution() else {
            return Err(DbError::InvalidData(
                "cannot persist resolution for an unresolved DecisionCard".to_string(),
            ));
        };
        let resolution_json = serde_json::to_value(record)?;

        let mut tx = self.pool.begin().await?;
        let existing_row = sqlx::query(
            r#"
            SELECT
                id, org_id, project_id, goal_id, ticket_id, requested_by,
                title, payload, resolution
            FROM decision_cards
            WHERE id = $1
              AND org_id = $2
            FOR UPDATE
            "#,
        )
        .bind(card.id().as_str())
        .bind(card.org_id().as_str())
        .fetch_optional(&mut *tx)
        .await?;

        let Some(existing_row) = existing_row else {
            return Ok(false);
        };
        let stored = map_decision_card_row(&existing_row)?;

        if stored.project_id() != card.project_id()
            || stored.goal_id() != card.goal_id()
            || stored.ticket_id() != card.ticket_id()
            || stored.requested_by() != card.requested_by()
            || stored.title() != card.title()
            || stored.kind() != card.kind()
        {
            return Err(DbError::Conflict(format!(
                "decision card `{}` immutable fields do not match persisted row",
                card.id()
            )));
        }

        if stored.resolution().is_some() {
            return Ok(false);
        }

        // Re-validate the resolution against the authoritative persisted card payload and metadata.
        let validated_value = json!({
            "id": stored.id(),
            "org_id": stored.org_id(),
            "project_id": stored.project_id(),
            "goal_id": stored.goal_id(),
            "ticket_id": stored.ticket_id(),
            "requested_by": stored.requested_by(),
            "title": stored.title(),
            "kind": stored.kind(),
            "resolution": resolution_json,
        });
        let _: DecisionCard = serde_json::from_value(validated_value)?;

        let res = sqlx::query(
            r#"
            UPDATE decision_cards
            SET resolution = $2, resolved_at = $3, updated_at = NOW()
            WHERE id = $1
              AND resolution IS NULL
            "#,
        )
        .bind(card.id().as_str())
        .bind(sqlx::types::Json(resolution_json))
        .bind(resolved_at)
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)?;

        tx.commit().await?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn create_pending_question(
        &self,
        question: &PendingQuestionRecord,
    ) -> Result<(), DbError> {
        sqlx::query(
            r#"
            INSERT INTO pending_questions (
                id,
                org_id,
                project_id,
                goal_id,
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
        .bind(question.project_id.as_str())
        .bind(question.goal_id.as_ref().map(GoalId::as_str))
        .bind(question.ticket_id.as_ref().map(TicketId::as_str))
        .bind(question.execution_id.as_ref().map(ExecutionId::as_str))
        .bind(
            question
                .decision_card_id
                .as_ref()
                .map(DecisionCardId::as_str),
        )
        .bind(question.asked_by.as_ref().map(AgentId::as_str))
        .bind(&question.question)
        .bind(&question.options)
        .bind(question.status.as_str())
        .bind(question.answer.as_deref())
        .bind(question.answered_by.as_deref())
        .bind(question.answered_at)
        .bind(question.created_at)
        .bind(question.updated_at)
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;
        Ok(())
    }

    pub async fn get_pending_question(
        &self,
        id: &str,
    ) -> Result<Option<PendingQuestionRecord>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, project_id, goal_id, ticket_id, execution_id,
                decision_card_id, asked_by, question, options, status,
                answer, answered_by, answered_at, created_at, updated_at
            FROM pending_questions
            WHERE id = $1
            "#,
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;

        row.as_ref().map(map_pending_question_row).transpose()
    }

    pub async fn list_pending_questions(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<PendingQuestionRecord>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, project_id, goal_id, ticket_id, execution_id,
                decision_card_id, asked_by, question, options, status,
                answer, answered_by, answered_at, created_at, updated_at
            FROM pending_questions
            WHERE org_id = $1 AND status = 'pending'
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_pending_question_row).collect()
    }

    pub async fn answer_pending_question(
        &self,
        id: &str,
        answer: &str,
        answered_by: &str,
        answered_at: DateTime<Utc>,
    ) -> Result<bool, DbError> {
        let res = sqlx::query(
            r#"
            UPDATE pending_questions
            SET
                status = 'answered',
                answer = $2,
                answered_by = $3,
                answered_at = $4,
                updated_at = NOW()
            WHERE id = $1
              AND status = 'pending'
            "#,
        )
        .bind(id)
        .bind(answer)
        .bind(answered_by)
        .bind(answered_at)
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;

        Ok(res.rows_affected() > 0)
    }

    pub async fn update_pending_question_status(
        &self,
        id: &str,
        status: PendingQuestionStatus,
    ) -> Result<bool, DbError> {
        if status == PendingQuestionStatus::Answered {
            return Err(DbError::InvalidData(
                "use answer_pending_question() to transition a question to answered".to_string(),
            ));
        }
        let res = sqlx::query(
            r#"
            UPDATE pending_questions
            SET
                status = $2,
                answer = NULL,
                answered_by = NULL,
                answered_at = NULL,
                updated_at = NOW()
            WHERE id = $1
              AND status = 'pending'
            "#,
        )
        .bind(id)
        .bind(status.as_str())
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;

        Ok(res.rows_affected() > 0)
    }
}

const fn card_kind_str(kind: &DecisionCardKind) -> &'static str {
    match kind {
        DecisionCardKind::ClarificationQuestion { .. } => "clarification_question",
        DecisionCardKind::PlanActionApproval { .. } => "plan_action_approval",
        DecisionCardKind::InfraExactPlanApproval { .. } => "infra_exact_plan_approval",
        DecisionCardKind::EscalationHoldResolution { .. } => "escalation_hold_resolution",
    }
}

fn map_decision_card_row(row: &sqlx::postgres::PgRow) -> Result<DecisionCard, DbError> {
    let id: String = row.try_get("id")?;
    let org_id: String = row.try_get("org_id")?;
    let project_id: String = row.try_get("project_id")?;
    let goal_id: Option<String> = row.try_get("goal_id")?;
    let ticket_id: Option<String> = row.try_get("ticket_id")?;
    let requested_by: Option<String> = row.try_get("requested_by")?;
    let title: String = row.try_get("title")?;
    let payload: sqlx::types::Json<Value> = row.try_get("payload")?;
    let resolution: Option<sqlx::types::Json<Value>> = row.try_get("resolution")?;

    // Deserializing through `DecisionCard` invokes `TryFrom<RawDecisionCard>`, re-validating
    // all kind-specific invariants and resolution actor rules on load.
    let value = json!({
        "id": id,
        "org_id": org_id,
        "project_id": project_id,
        "goal_id": goal_id,
        "ticket_id": ticket_id,
        "requested_by": requested_by,
        "title": title,
        "kind": payload.0,
        "resolution": resolution.map(|r| r.0),
    });
    Ok(serde_json::from_value(value)?)
}

fn map_pending_question_row(row: &sqlx::postgres::PgRow) -> Result<PendingQuestionRecord, DbError> {
    Ok(PendingQuestionRecord {
        id: row.try_get("id")?,
        org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
        project_id: ProjectId::new(row.try_get::<String, _>("project_id")?)?,
        goal_id: row
            .try_get::<Option<String>, _>("goal_id")?
            .map(GoalId::new)
            .transpose()?,
        ticket_id: row
            .try_get::<Option<String>, _>("ticket_id")?
            .map(TicketId::new)
            .transpose()?,
        execution_id: row
            .try_get::<Option<String>, _>("execution_id")?
            .map(ExecutionId::new)
            .transpose()?,
        decision_card_id: row
            .try_get::<Option<String>, _>("decision_card_id")?
            .map(DecisionCardId::new)
            .transpose()?,
        asked_by: row
            .try_get::<Option<String>, _>("asked_by")?
            .map(AgentId::new)
            .transpose()?,
        question: row.try_get("question")?,
        options: row.try_get("options")?,
        status: PendingQuestionStatus::parse(&row.try_get::<String, _>("status")?)?,
        answer: row.try_get("answer")?,
        answered_by: row.try_get("answered_by")?,
        answered_at: row.try_get("answered_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}
