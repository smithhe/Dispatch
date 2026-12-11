//! Persistence abstraction bridging the GitHub poller to [`dispatch_core::ReviewGate`]
//! and [`crate::db::ReviewGateRepository`].

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use dispatch_core::{
    GitCommitSha, OrgId, PullRequestRef, ReviewGate, ReviewGateError, ReviewId, ReviewRecord,
    TicketId,
};
use thiserror::Error;
use tokio::sync::RwLock;

use crate::db::{DbError, ReviewGateRepository};

/// Errors returned by [`ReviewGateStore`] operations.
#[derive(Debug, Error)]
pub enum ReviewGateStoreError {
    #[error("review gate already exists for {0}")]
    AlreadyExists(String),
    #[error("review gate not found for {0}")]
    NotFound(String),
    #[error(transparent)]
    ReviewGate(#[from] ReviewGateError),
    #[error(transparent)]
    Db(DbError),
}

impl From<DbError> for ReviewGateStoreError {
    fn from(err: DbError) -> Self {
        match err {
            DbError::ReviewGate(gate_err) => Self::ReviewGate(gate_err),
            DbError::NotFound { id, .. } => Self::NotFound(id),
            DbError::Conflict(msg) if msg.contains("unique constraint") => Self::AlreadyExists(msg),
            other => Self::Db(other),
        }
    }
}

/// Async persistence contract for SHA- and generation-bound [`ReviewGate`] state.
#[async_trait]
pub trait ReviewGateStore: Send + Sync {
    /// Loads the persisted [`ReviewGate`] for `(org_id, pr)`, if one exists.
    async fn get_gate(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
    ) -> Result<Option<ReviewGate>, ReviewGateStoreError>;

    /// Persists a newly initialized [`ReviewGate`].
    async fn create_gate(
        &self,
        org_id: &OrgId,
        ticket_id: Option<&TicketId>,
        gate: &ReviewGate,
    ) -> Result<(), ReviewGateStoreError>;

    /// Atomically advances the pull request's head commit SHA, returning the updated gate and
    /// whether the head SHA actually changed (`false` on no-op repeat).
    async fn advance_head(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
        new_head_sha: GitCommitSha,
    ) -> Result<(ReviewGate, bool), ReviewGateStoreError>;

    /// Atomically validates and appends a [`ReviewRecord`] bound to `submitted_head_generation`
    /// (or the gate's current `head_generation` when `None`).
    async fn record_review(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
        review: ReviewRecord,
        submitted_head_generation: Option<i64>,
    ) -> Result<ReviewGate, ReviewGateStoreError>;

    /// Atomically marks an existing review as dismissed/revoked, returning the updated gate and
    /// whether the dismissal state changed.
    async fn dismiss_review(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
        review_id: &ReviewId,
    ) -> Result<(ReviewGate, bool), ReviewGateStoreError>;
}

/// PostgreSQL-backed [`ReviewGateStore`] delegating to [`ReviewGateRepository`].
#[derive(Debug, Clone)]
pub struct PostgresReviewGateStore {
    repo: ReviewGateRepository,
}

impl PostgresReviewGateStore {
    /// Wraps a [`ReviewGateRepository`].
    pub const fn new(repo: ReviewGateRepository) -> Self {
        Self { repo }
    }

    /// Returns a reference to the underlying [`ReviewGateRepository`].
    pub const fn repository(&self) -> &ReviewGateRepository {
        &self.repo
    }
}

#[async_trait]
impl ReviewGateStore for PostgresReviewGateStore {
    async fn get_gate(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
    ) -> Result<Option<ReviewGate>, ReviewGateStoreError> {
        Ok(self.repo.get_gate(org_id, pr).await?)
    }

    async fn create_gate(
        &self,
        org_id: &OrgId,
        ticket_id: Option<&TicketId>,
        gate: &ReviewGate,
    ) -> Result<(), ReviewGateStoreError> {
        Ok(self.repo.create_gate(org_id, ticket_id, gate).await?)
    }

    async fn advance_head(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
        new_head_sha: GitCommitSha,
    ) -> Result<(ReviewGate, bool), ReviewGateStoreError> {
        Ok(self.repo.advance_head(org_id, pr, new_head_sha).await?)
    }

    async fn record_review(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
        review: ReviewRecord,
        submitted_head_generation: Option<i64>,
    ) -> Result<ReviewGate, ReviewGateStoreError> {
        Ok(self
            .repo
            .record_review(org_id, pr, review, submitted_head_generation)
            .await?)
    }

    async fn dismiss_review(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
        review_id: &ReviewId,
    ) -> Result<(ReviewGate, bool), ReviewGateStoreError> {
        Ok(self.repo.dismiss_review(org_id, pr, review_id).await?)
    }
}

/// Thread-safe in-memory [`ReviewGateStore`] enforcing identical [`ReviewGate`] invariants for
/// unit and mock-HTTP integration tests.
#[derive(Debug, Default, Clone)]
pub struct InMemoryReviewGateStore {
    gates: Arc<RwLock<BTreeMap<(OrgId, PullRequestRef), ReviewGate>>>,
}

impl InMemoryReviewGateStore {
    /// Creates an empty in-memory review-gate store.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ReviewGateStore for InMemoryReviewGateStore {
    async fn get_gate(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
    ) -> Result<Option<ReviewGate>, ReviewGateStoreError> {
        let guard = self.gates.read().await;
        Ok(guard.get(&(org_id.clone(), pr.clone())).cloned())
    }

    async fn create_gate(
        &self,
        org_id: &OrgId,
        _ticket_id: Option<&TicketId>,
        gate: &ReviewGate,
    ) -> Result<(), ReviewGateStoreError> {
        let mut guard = self.gates.write().await;
        let key = (org_id.clone(), gate.pr().clone());
        if guard.contains_key(&key) {
            return Err(ReviewGateStoreError::AlreadyExists(format!(
                "{}#{}",
                gate.pr().repository(),
                gate.pr().number()
            )));
        }
        guard.insert(key, gate.clone());
        Ok(())
    }

    async fn advance_head(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
        new_head_sha: GitCommitSha,
    ) -> Result<(ReviewGate, bool), ReviewGateStoreError> {
        let mut guard = self.gates.write().await;
        let key = (org_id.clone(), pr.clone());
        let gate = guard.get_mut(&key).ok_or_else(|| {
            ReviewGateStoreError::NotFound(format!("{}#{}", pr.repository(), pr.number()))
        })?;
        let changed = gate.advance_head(new_head_sha)?;
        Ok((gate.clone(), changed))
    }

    async fn record_review(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
        review: ReviewRecord,
        submitted_head_generation: Option<i64>,
    ) -> Result<ReviewGate, ReviewGateStoreError> {
        let mut guard = self.gates.write().await;
        let key = (org_id.clone(), pr.clone());
        let gate = guard.get_mut(&key).ok_or_else(|| {
            ReviewGateStoreError::NotFound(format!("{}#{}", pr.repository(), pr.number()))
        })?;
        let target_gen = submitted_head_generation.unwrap_or_else(|| gate.head_generation());
        gate.record_review_at_generation(review, target_gen)?;
        Ok(gate.clone())
    }

    async fn dismiss_review(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
        review_id: &ReviewId,
    ) -> Result<(ReviewGate, bool), ReviewGateStoreError> {
        let mut guard = self.gates.write().await;
        let key = (org_id.clone(), pr.clone());
        let gate = guard.get_mut(&key).ok_or_else(|| {
            ReviewGateStoreError::NotFound(format!("{}#{}", pr.repository(), pr.number()))
        })?;
        let changed = gate.dismiss_review(review_id)?;
        Ok((gate.clone(), changed))
    }
}
