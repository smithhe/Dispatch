//! SHA- and generation-bound pull-request [`ReviewGate`] and [`ReviewRecord`] repository.
//!
//! Uses `SELECT ... FOR UPDATE` row locking on `review_gates` so `head_generation` advancement
//! and review recording are strictly serialized and atomic across concurrent webhook deliveries.

use dispatch_core::{
    GitCommitSha, OrgId, PullRequestRef, RepoIdentifier, ReviewGate, ReviewGateError, ReviewId,
    ReviewPolicy, ReviewRecord, TicketId,
};
use sqlx::{PgPool, Row};

use super::{DbError, map_write_error, review_verdict_from_str, review_verdict_to_str};

#[derive(Debug, Clone)]
pub struct ReviewGateRepository {
    pool: PgPool,
}

impl ReviewGateRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Persists a newly created [`ReviewGate`] (and any pre-recorded reviews) atomically.
    pub async fn create_gate(
        &self,
        org_id: &OrgId,
        ticket_id: Option<&TicketId>,
        gate: &ReviewGate,
    ) -> Result<(), DbError> {
        let head_history: Vec<String> = gate
            .head_history()
            .iter()
            .map(|sha| sha.as_str().to_string())
            .collect();

        let mut tx = self.pool.begin().await?;

        sqlx::query(
            r#"
            INSERT INTO review_gates (
                repository,
                pr_number,
                org_id,
                ticket_id,
                author,
                head_sha,
                head_generation,
                head_history,
                required_approvals,
                block_on_request_changes
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            "#,
        )
        .bind(gate.pr().repository().as_str())
        .bind(gate.pr().number())
        .bind(org_id.as_str())
        .bind(ticket_id.map(TicketId::as_str))
        .bind(gate.author())
        .bind(gate.head_sha().as_str())
        .bind(gate.head_generation())
        .bind(&head_history)
        .bind(gate.policy().required_approvals())
        .bind(gate.policy().block_on_request_changes())
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)?;

        for recorded in gate.reviews() {
            insert_review_record_in_tx(
                &mut tx,
                recorded.review(),
                recorded.head_generation(),
                recorded.is_dismissed(),
            )
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }

    pub async fn get_gate(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
    ) -> Result<Option<ReviewGate>, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let gate = load_gate_in_tx(&mut tx, org_id, pr, false).await?;
        tx.commit().await?;
        Ok(gate)
    }

    pub async fn list_gates_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ReviewGate>, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let gates = load_gates_for_ticket_in_tx(&mut tx, org_id, ticket_id, false).await?;
        tx.commit().await?;
        Ok(gates)
    }

    /// Atomically advances `head_sha` and increments monotonic `head_generation` (`BIGINT`) under
    /// a `FOR UPDATE` row lock on `review_gates`.
    ///
    /// Returns the updated [`ReviewGate`] and a boolean indicating whether `head_sha` changed
    /// (`false` on a no-op repeat of the current head SHA).
    pub async fn advance_head(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
        new_head_sha: GitCommitSha,
    ) -> Result<(ReviewGate, bool), DbError> {
        let mut tx = self.pool.begin().await?;

        let mut gate = load_gate_in_tx(&mut tx, org_id, pr, true)
            .await?
            .ok_or_else(|| DbError::NotFound {
                entity: "review_gate",
                id: format!("{}#{}", pr.repository(), pr.number()),
            })?;

        let changed = gate.advance_head(new_head_sha)?;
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
            .map_err(map_write_error)?;
        }

        tx.commit().await?;
        Ok((gate, changed))
    }

    /// Atomically validates and appends a [`ReviewRecord`] to `pr` under a `FOR UPDATE` lock on
    /// `review_gates`.
    ///
    /// Pass `Some(generation)` for out-of-order ingestion pipelines that know the authoritative
    /// submission-time `head_generation`, or `None` to bind to the gate's current
    /// `head_generation`.
    pub async fn record_review(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
        review: ReviewRecord,
        submitted_head_generation: Option<i64>,
    ) -> Result<ReviewGate, DbError> {
        let mut tx = self.pool.begin().await?;

        let mut gate = load_gate_in_tx(&mut tx, org_id, pr, true)
            .await?
            .ok_or_else(|| DbError::NotFound {
                entity: "review_gate",
                id: format!("{}#{}", pr.repository(), pr.number()),
            })?;

        let target_generation = submitted_head_generation.unwrap_or_else(|| gate.head_generation());
        gate.record_review_at_generation(review.clone(), target_generation)?;
        insert_review_record_in_tx(&mut tx, &review, target_generation, false).await?;

        tx.commit().await?;
        Ok(gate)
    }

    /// Atomically marks an existing [`ReviewRecord`] as dismissed under a `FOR UPDATE` lock on
    /// `review_gates`, returning the updated [`ReviewGate`] and whether the dismissal flag changed.
    pub async fn dismiss_review(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
        review_id: &ReviewId,
    ) -> Result<(ReviewGate, bool), DbError> {
        let mut tx = self.pool.begin().await?;

        let mut gate = load_gate_in_tx(&mut tx, org_id, pr, true)
            .await?
            .ok_or_else(|| DbError::NotFound {
                entity: "review_gate",
                id: format!("{}#{}", pr.repository(), pr.number()),
            })?;

        let changed = gate.dismiss_review(review_id)?;
        if changed {
            sqlx::query(
                r#"
                UPDATE review_records
                SET dismissed = TRUE
                WHERE repository = $1 AND pr_number = $2 AND id = $3
                "#,
            )
            .bind(pr.repository().as_str())
            .bind(pr.number())
            .bind(review_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(map_write_error)?;
        }

        tx.commit().await?;
        Ok((gate, changed))
    }
}

async fn insert_review_record_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    review: &ReviewRecord,
    head_generation: i64,
    dismissed: bool,
) -> Result<(), DbError> {
    sqlx::query(
        r#"
        INSERT INTO review_records (
            id,
            repository,
            pr_number,
            reviewer,
            commit_sha,
            verdict,
            submitted_seq,
            head_generation,
            summary,
            dismissed
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        "#,
    )
    .bind(review.id().as_str())
    .bind(review.pr().repository().as_str())
    .bind(review.pr().number())
    .bind(review.reviewer())
    .bind(review.commit_sha().as_str())
    .bind(review_verdict_to_str(review.verdict()))
    .bind(review.submitted_seq())
    .bind(head_generation)
    .bind(review.summary())
    .bind(dismissed)
    .execute(&mut **tx)
    .await
    .map_err(map_write_error)?;
    Ok(())
}

pub(crate) async fn load_gates_for_ticket_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    ticket_id: &TicketId,
    for_update: bool,
) -> Result<Vec<ReviewGate>, DbError> {
    let sql = if for_update {
        r#"
        SELECT repository, pr_number
        FROM review_gates
        WHERE org_id = $1 AND ticket_id = $2
        ORDER BY repository ASC, pr_number ASC
        FOR UPDATE
        "#
    } else {
        r#"
        SELECT repository, pr_number
        FROM review_gates
        WHERE org_id = $1 AND ticket_id = $2
        ORDER BY repository ASC, pr_number ASC
        "#
    };

    let pr_rows = sqlx::query(sql)
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_all(&mut **tx)
        .await?;

    let mut gates = Vec::with_capacity(pr_rows.len());
    for row in pr_rows {
        let repo = RepoIdentifier::parse(row.try_get::<String, _>("repository")?)?;
        let pr_number: i64 = row.try_get("pr_number")?;
        let pr = PullRequestRef::new(repo, pr_number)?;
        if let Some(gate) = load_gate_in_tx(tx, org_id, &pr, for_update).await? {
            gates.push(gate);
        }
    }
    Ok(gates)
}

async fn load_gate_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    pr: &PullRequestRef,
    for_update: bool,
) -> Result<Option<ReviewGate>, DbError> {
    let gate_sql = if for_update {
        r#"
        SELECT
            repository,
            pr_number,
            author,
            head_sha,
            head_generation,
            head_history,
            required_approvals,
            block_on_request_changes
        FROM review_gates
        WHERE org_id = $1 AND repository = $2 AND pr_number = $3
        FOR UPDATE
        "#
    } else {
        r#"
        SELECT
            repository,
            pr_number,
            author,
            head_sha,
            head_generation,
            head_history,
            required_approvals,
            block_on_request_changes
        FROM review_gates
        WHERE org_id = $1 AND repository = $2 AND pr_number = $3
        "#
    };

    let row = sqlx::query(gate_sql)
        .bind(org_id.as_str())
        .bind(pr.repository().as_str())
        .bind(pr.number())
        .fetch_optional(&mut **tx)
        .await?;

    let Some(row) = row else {
        return Ok(None);
    };

    let repo = RepoIdentifier::parse(row.try_get::<String, _>("repository")?)?;
    let pr_number: i64 = row.try_get("pr_number")?;
    let parsed_pr = PullRequestRef::new(repo, pr_number)?;
    let author: String = row.try_get("author")?;
    let head_sha = GitCommitSha::parse(row.try_get::<String, _>("head_sha")?)?;
    let head_generation: i64 = row.try_get("head_generation")?;
    let head_history_raw: Vec<String> = row.try_get("head_history")?;
    let policy = ReviewPolicy::new(
        row.try_get("required_approvals")?,
        row.try_get("block_on_request_changes")?,
    )?;

    if head_history_raw.is_empty() {
        return Err(ReviewGateError::InvalidHeadHistory.into());
    }
    let mut head_history = Vec::with_capacity(head_history_raw.len());
    for sha in head_history_raw {
        head_history.push(GitCommitSha::parse(sha)?);
    }

    let mut gate = ReviewGate::new(parsed_pr.clone(), author, head_history[0].clone(), policy)?;
    for sha in &head_history[1..] {
        let changed = gate.advance_head(sha.clone())?;
        if !changed {
            return Err(ReviewGateError::InvalidHeadHistory.into());
        }
    }
    if gate.head_generation() != head_generation || gate.head_sha() != &head_sha {
        return Err(ReviewGateError::InvalidHeadHistory.into());
    }

    let review_rows = sqlx::query(
        r#"
        SELECT id, reviewer, commit_sha, verdict, submitted_seq, head_generation, summary, dismissed
        FROM review_records
        WHERE repository = $1 AND pr_number = $2
        ORDER BY head_generation ASC, submitted_seq ASC, id ASC
        "#,
    )
    .bind(parsed_pr.repository().as_str())
    .bind(parsed_pr.number())
    .fetch_all(&mut **tx)
    .await?;

    for r_row in review_rows {
        let review_id = ReviewId::new(r_row.try_get::<String, _>("id")?)?;
        let review = ReviewRecord::new(
            review_id.clone(),
            parsed_pr.clone(),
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

    Ok(Some(gate))
}
