//! Pull request review gate lookup, creation, head advancement, and row hydration.

use dispatch_core::{
    GitCommitSha, OrgId, PullRequestRef, ReviewGate, ReviewId, ReviewPolicy, ReviewRecord, TicketId,
};
use sqlx::Row;

use crate::db::{DbError, map_write_error, review_verdict_from_str};
use crate::worker::{REVIEW_GATE_CONFLICT_MSG, StoredReviewGate, WorkerError};

use super::backend::PostgresWorkerBackend;
use super::errors::map_db_error;

impl PostgresWorkerBackend {
    pub(super) async fn get_review_gate_inner(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
    ) -> Result<Option<StoredReviewGate>, WorkerError> {
        let owner_row = sqlx::query(
            r#"
            SELECT org_id, ticket_id
            FROM review_gates
            WHERE repository = $1 AND pr_number = $2
            "#,
        )
        .bind(pr.repository().as_str())
        .bind(pr.number())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|err| map_db_error(DbError::from(err)))?;

        let Some(owner_row) = owner_row else {
            return Ok(None);
        };

        let stored_org = OrgId::new(
            owner_row
                .try_get::<String, _>("org_id")
                .map_err(|err| map_db_error(DbError::from(err)))?,
        )
        .map_err(|_| WorkerError::Internal)?;
        if &stored_org != org_id {
            return Err(WorkerError::Conflict(REVIEW_GATE_CONFLICT_MSG));
        }
        let ticket_id = owner_row
            .try_get::<Option<String>, _>("ticket_id")
            .map_err(|err| map_db_error(DbError::from(err)))?
            .map(TicketId::new)
            .transpose()
            .map_err(|_| WorkerError::Internal)?;

        let Some(gate) = self
            .repos
            .review_gates()
            .get_gate(org_id, pr)
            .await
            .map_err(map_db_error)?
        else {
            return Ok(None);
        };

        Ok(Some(StoredReviewGate { gate, ticket_id }))
    }

    pub(super) async fn create_review_gate_inner(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        gate: &ReviewGate,
    ) -> Result<(), WorkerError> {
        self.repos
            .review_gates()
            .create_gate(org_id, Some(ticket_id), gate)
            .await
            .map_err(map_db_error)
    }

    pub(super) async fn advance_review_gate_head_inner(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        pr: &PullRequestRef,
        new_head_sha: GitCommitSha,
    ) -> Result<(ReviewGate, bool), WorkerError> {
        // Lock the gate row `FOR UPDATE` and verify `ticket_id` ownership atomically before
        // advancing `head_sha` / `head_generation`.
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|err| map_db_error(DbError::from(err)))?;

        let row = sqlx::query(
            r#"
            SELECT
                org_id,
                ticket_id,
                repository,
                pr_number,
                author,
                head_sha,
                head_generation,
                head_history,
                required_approvals,
                block_on_request_changes
            FROM review_gates
            WHERE repository = $1 AND pr_number = $2
            FOR UPDATE
            "#,
        )
        .bind(pr.repository().as_str())
        .bind(pr.number())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| map_db_error(DbError::from(err)))?
        .ok_or(WorkerError::NotFound)?;

        let stored_org: String = row
            .try_get("org_id")
            .map_err(|err| map_db_error(DbError::from(err)))?;
        if stored_org != org_id.as_str() {
            return Err(WorkerError::Conflict(REVIEW_GATE_CONFLICT_MSG));
        }
        let stored_ticket: Option<String> = row
            .try_get("ticket_id")
            .map_err(|err| map_db_error(DbError::from(err)))?;
        if stored_ticket.as_deref() != Some(ticket_id.as_str()) {
            return Err(WorkerError::Conflict(REVIEW_GATE_CONFLICT_MSG));
        }

        let mut gate = hydrate_review_gate_in_tx(&mut tx, &row, pr)
            .await
            .map_err(map_db_error)?;
        let changed = gate
            .advance_head(new_head_sha)
            .map_err(|_| WorkerError::Conflict("failed to advance pull request head"))?;

        if changed {
            let head_history: Vec<String> = gate
                .head_history()
                .iter()
                .map(|sha| sha.as_str().to_string())
                .collect();
            sqlx::query(
                r#"
                UPDATE review_gates
                SET
                    head_sha = $4,
                    head_generation = $5,
                    head_history = $6,
                    updated_at = NOW()
                WHERE org_id = $1 AND repository = $2 AND pr_number = $3
                "#,
            )
            .bind(org_id.as_str())
            .bind(pr.repository().as_str())
            .bind(pr.number())
            .bind(gate.head_sha().as_str())
            .bind(gate.head_generation())
            .bind(&head_history)
            .execute(&mut *tx)
            .await
            .map_err(|err| map_db_error(map_write_error(err)))?;
        }

        tx.commit()
            .await
            .map_err(|err| map_db_error(DbError::from(err)))?;
        Ok((gate, changed))
    }
}

async fn hydrate_review_gate_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    row: &sqlx::postgres::PgRow,
    pr: &PullRequestRef,
) -> Result<ReviewGate, DbError> {
    let author: String = row.try_get("author")?;
    let head_sha = GitCommitSha::parse(row.try_get::<String, _>("head_sha")?)?;
    let head_generation: i64 = row.try_get("head_generation")?;
    let head_history_raw: Vec<String> = row.try_get("head_history")?;
    let policy = ReviewPolicy::new(
        row.try_get("required_approvals")?,
        row.try_get("block_on_request_changes")?,
    )?;

    if head_history_raw.is_empty() {
        return Err(dispatch_core::ReviewGateError::InvalidHeadHistory.into());
    }
    let mut head_history = Vec::with_capacity(head_history_raw.len());
    for sha in head_history_raw {
        head_history.push(GitCommitSha::parse(sha)?);
    }

    let mut gate = ReviewGate::new(pr.clone(), author, head_history[0].clone(), policy)?;
    for sha in &head_history[1..] {
        let changed = gate.advance_head(sha.clone())?;
        if !changed {
            return Err(dispatch_core::ReviewGateError::InvalidHeadHistory.into());
        }
    }
    if gate.head_generation() != head_generation || gate.head_sha() != &head_sha {
        return Err(dispatch_core::ReviewGateError::InvalidHeadHistory.into());
    }

    let review_rows = sqlx::query(
        r#"
        SELECT id, reviewer, commit_sha, verdict, submitted_seq, head_generation, summary, dismissed
        FROM review_records
        WHERE repository = $1 AND pr_number = $2
        ORDER BY head_generation ASC, submitted_seq ASC, id ASC
        "#,
    )
    .bind(pr.repository().as_str())
    .bind(pr.number())
    .fetch_all(&mut **tx)
    .await?;

    for r_row in review_rows {
        let review_id = ReviewId::new(r_row.try_get::<String, _>("id")?)?;
        let review = ReviewRecord::new(
            review_id.clone(),
            pr.clone(),
            r_row.try_get::<String, _>("reviewer")?,
            GitCommitSha::parse(r_row.try_get::<String, _>("commit_sha")?)?,
            review_verdict_from_str(&r_row.try_get::<String, _>("verdict")?)?,
            r_row.try_get("submitted_seq")?,
            r_row.try_get::<String, _>("summary")?,
        )?;
        let recorded_gen: i64 = r_row.try_get("head_generation")?;
        let dismissed: bool = r_row.try_get("dismissed")?;
        gate.record_review_at_generation(review, recorded_gen)?;
        if dismissed {
            gate.dismiss_review(&review_id)?;
        }
    }

    Ok(gate)
}
