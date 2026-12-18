//! Decision Inbox cards and pending clarification questions repository.

use chrono::{DateTime, Utc};
use dispatch_core::{
    AgentId, DecisionCard, DecisionCardId, DecisionCardKind, DecisionError, ExecutionId,
    OperatorId, OrgId, ProductId, ProjectId, TicketId,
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
    pub product_id: ProductId,
    pub project_id: Option<ProjectId>,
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
        org_id: &OrgId,
        id: &DecisionCardId,
    ) -> Result<Option<DecisionCard>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, ticket_id, requested_by,
                title, payload, resolution
            FROM decision_cards
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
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
                id, org_id, product_id, project_id, ticket_id, requested_by,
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
    /// unresolved (`resolution IS NULL`) and its immutable fields (`org_id`, `product_id`,
    /// `project_id`, `ticket_id`, `requested_by`, `title`, and `kind`) match the authoritative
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
                id, org_id, product_id, project_id, ticket_id, requested_by,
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

        if stored.product_id() != card.product_id()
            || stored.project_id() != card.project_id()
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
            "product_id": stored.product_id(),
            "project_id": stored.project_id(),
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
            SET resolution = $3, resolved_at = $4, updated_at = NOW()
            WHERE org_id = $1
              AND id = $2
              AND resolution IS NULL
            "#,
        )
        .bind(card.org_id().as_str())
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
        if question.id.trim().is_empty() {
            return Err(DecisionError::EmptyField { field: "id" }.into());
        }
        if question.question.trim().is_empty() {
            return Err(DecisionError::EmptyField { field: "question" }.into());
        }
        validate_pending_question_answer_fields(
            &question.id,
            question.status,
            question.asked_by.as_ref(),
            question.answer.as_deref(),
            question.answered_by.as_deref(),
            question.answered_at,
            false,
        )?;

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
        org_id: &OrgId,
        id: &str,
    ) -> Result<Option<PendingQuestionRecord>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, ticket_id, execution_id,
                decision_card_id, asked_by, question, options, status,
                answer, answered_by, answered_at, created_at, updated_at
            FROM pending_questions
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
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
                id, org_id, product_id, project_id, ticket_id, execution_id,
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

    pub async fn list_questions_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<PendingQuestionRecord>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, ticket_id, execution_id,
                decision_card_id, asked_by, question, options, status,
                answer, answered_by, answered_at, created_at, updated_at
            FROM pending_questions
            WHERE org_id = $1 AND ticket_id = $2
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_pending_question_row).collect()
    }

    pub async fn answer_pending_question(
        &self,
        org_id: &OrgId,
        id: &str,
        answer: &str,
        answered_by: &str,
        answered_at: DateTime<Utc>,
    ) -> Result<bool, DbError> {
        let answer_trimmed = answer.trim();
        if answer_trimmed.is_empty() {
            return Err(DecisionError::EmptyField { field: "answer" }.into());
        }
        let operator = OperatorId::new(answered_by)?;

        let mut tx = self.pool.begin().await?;
        let existing = sqlx::query(
            r#"
            SELECT status, asked_by
            FROM pending_questions
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;

        let Some(existing) = existing else {
            return Ok(false);
        };
        let status = PendingQuestionStatus::parse(&existing.try_get::<String, _>("status")?)?;
        if status != PendingQuestionStatus::Pending {
            return Ok(false);
        }
        let asked_by: Option<String> = existing.try_get("asked_by")?;
        if let Some(ref asker) = asked_by
            && asker.eq_ignore_ascii_case(operator.as_str())
        {
            return Err(DbError::Conflict(format!(
                "pending question `{id}` cannot be self-answered by requester `{}`",
                operator.as_str()
            )));
        }

        let res = sqlx::query(
            r#"
            UPDATE pending_questions
            SET
                status = 'answered',
                answer = $3,
                answered_by = $4,
                answered_at = $5,
                updated_at = NOW()
            WHERE org_id = $1
              AND id = $2
              AND status = 'pending'
              AND (asked_by IS NULL OR lower(asked_by) <> lower($4))
            "#,
        )
        .bind(org_id.as_str())
        .bind(id)
        .bind(answer_trimmed)
        .bind(operator.as_str())
        .bind(answered_at)
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)?;

        tx.commit().await?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn update_pending_question_status(
        &self,
        org_id: &OrgId,
        id: &str,
        status: PendingQuestionStatus,
    ) -> Result<bool, DbError> {
        if matches!(
            status,
            PendingQuestionStatus::Answered | PendingQuestionStatus::Pending
        ) {
            return Err(DbError::InvalidData(
                "pending question status transition must target dismissed or expired (use answer_pending_question() for answered)".to_string(),
            ));
        }
        let res = sqlx::query(
            r#"
            UPDATE pending_questions
            SET
                status = $3,
                answer = NULL,
                answered_by = NULL,
                answered_at = NULL,
                updated_at = NOW()
            WHERE org_id = $1
              AND id = $2
              AND status = 'pending'
            "#,
        )
        .bind(org_id.as_str())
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
    let product_id: String = row.try_get("product_id")?;
    let project_id: Option<String> = row.try_get("project_id")?;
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
        "product_id": product_id,
        "project_id": project_id,
        "ticket_id": ticket_id,
        "requested_by": requested_by,
        "title": title,
        "kind": payload.0,
        "resolution": resolution.map(|r| r.0),
    });
    Ok(serde_json::from_value(value)?)
}

fn validate_pending_question_answer_fields(
    id: &str,
    status: PendingQuestionStatus,
    asked_by: Option<&AgentId>,
    answer: Option<&str>,
    answered_by: Option<&str>,
    answered_at: Option<DateTime<Utc>>,
    from_storage: bool,
) -> Result<(), DbError> {
    match status {
        PendingQuestionStatus::Answered => {
            let Some(ans) = answer else {
                return Err(if from_storage {
                    DbError::InvalidData("answered pending_question row missing answer".to_string())
                } else {
                    DecisionError::EmptyField { field: "answer" }.into()
                });
            };
            if ans.trim().is_empty() {
                return Err(if from_storage {
                    DbError::InvalidData(
                        "answered pending_question row has blank answer".to_string(),
                    )
                } else {
                    DecisionError::EmptyField { field: "answer" }.into()
                });
            }
            let Some(by) = answered_by else {
                return Err(if from_storage {
                    DbError::InvalidData(
                        "answered pending_question row missing answered_by".to_string(),
                    )
                } else {
                    DecisionError::EmptyField {
                        field: "answered_by",
                    }
                    .into()
                });
            };
            let operator = match OperatorId::new(by) {
                Ok(op) if by == op.as_str() => op,
                Ok(_) => {
                    return Err(if from_storage {
                        DbError::InvalidData(
                            "answered pending_question row has untrimmed answered_by".to_string(),
                        )
                    } else {
                        DecisionError::InvalidOperatorId.into()
                    });
                }
                Err(err) => {
                    return Err(if from_storage {
                        DbError::InvalidData(format!(
                            "answered pending_question row has invalid answered_by: {err}"
                        ))
                    } else {
                        err.into()
                    });
                }
            };
            if answered_at.is_none() {
                return Err(DbError::InvalidData(
                    "answered pending_question missing answered_at".to_string(),
                ));
            }
            if let Some(asker) = asked_by
                && asker.as_str().eq_ignore_ascii_case(operator.as_str())
            {
                return Err(if from_storage {
                    DbError::InvalidData(format!(
                        "pending_question `{id}` was self-answered by requester `{}`",
                        operator.as_str()
                    ))
                } else {
                    DbError::Conflict(format!(
                        "pending question `{id}` cannot be self-answered by requester `{}`",
                        operator.as_str()
                    ))
                });
            }
        }
        PendingQuestionStatus::Pending
        | PendingQuestionStatus::Dismissed
        | PendingQuestionStatus::Expired => {
            if answer.is_some() || answered_by.is_some() || answered_at.is_some() {
                return Err(DbError::InvalidData(
                    "non-answered pending_question unexpectedly contains answer metadata"
                        .to_string(),
                ));
            }
        }
    }
    Ok(())
}

fn map_pending_question_row(row: &sqlx::postgres::PgRow) -> Result<PendingQuestionRecord, DbError> {
    let id: String = row.try_get("id")?;
    let status = PendingQuestionStatus::parse(&row.try_get::<String, _>("status")?)?;
    let asked_by = row
        .try_get::<Option<String>, _>("asked_by")?
        .map(AgentId::new)
        .transpose()?;
    let answer: Option<String> = row.try_get("answer")?;
    let answered_by: Option<String> = row.try_get("answered_by")?;
    let answered_at: Option<DateTime<Utc>> = row.try_get("answered_at")?;

    validate_pending_question_answer_fields(
        &id,
        status,
        asked_by.as_ref(),
        answer.as_deref(),
        answered_by.as_deref(),
        answered_at,
        true,
    )?;

    Ok(PendingQuestionRecord {
        id,
        org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
        product_id: ProductId::new(row.try_get::<String, _>("product_id")?)?,
        project_id: row
            .try_get::<Option<String>, _>("project_id")?
            .map(ProjectId::new)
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
        asked_by,
        question: row.try_get("question")?,
        options: row.try_get("options")?,
        status,
        answer,
        answered_by,
        answered_at,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}
