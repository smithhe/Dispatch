//! Bounded retries for local workflow writes and transient database error classification.

use std::time::Duration;

use dispatch_core::{OrgId, TicketId, TicketWorkflow};

use crate::db::DbError;
use crate::linear_sync::graphql::LinearGraphqlClient;
use crate::linear_sync::store::SyncStore;

use super::types::LinearSyncEngine;

impl<G, S> LinearSyncEngine<G, S>
where
    G: LinearGraphqlClient,
    S: SyncStore,
{
    pub(crate) async fn apply_ticket_workflow_steps_with_retry(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
    ) -> Result<bool, DbError> {
        const RETRY_DELAYS_MS: [u64; 2] = [10, 30];
        let mut attempt = 0_usize;
        loop {
            match self
                .store
                .apply_ticket_workflow_steps(org_id, ticket_id, steps)
                .await
            {
                Ok(applied) => return Ok(applied),
                Err(err) if is_retryable_db_error(&err) && attempt < RETRY_DELAYS_MS.len() => {
                    tokio::time::sleep(Duration::from_millis(RETRY_DELAYS_MS[attempt])).await;
                    attempt += 1;
                }
                Err(err) => return Err(err),
            }
        }
    }
}

pub(crate) fn is_transient_pg_sqlstate(code: &str) -> bool {
    code.starts_with("08")
        || code.starts_with("53")
        || matches!(
            code,
            "40001" | "40P01" | "55P03" | "57014" | "57P01" | "57P02" | "57P03"
        )
}

pub(crate) fn is_retryable_db_error(err: &DbError) -> bool {
    match err {
        DbError::Retryable(_) => true,
        DbError::Sqlx(
            sqlx::Error::PoolTimedOut
            | sqlx::Error::Io(_)
            | sqlx::Error::PoolClosed
            | sqlx::Error::WorkerCrashed,
        ) => true,
        DbError::Sqlx(sqlx::Error::Database(db_err)) => db_err
            .code()
            .as_deref()
            .is_some_and(is_transient_pg_sqlstate),
        _ => false,
    }
}
