//! Database-to-worker error mapping helpers.

use crate::db::DbError;
use crate::worker::WorkerError;

pub(super) fn map_db_error(err: DbError) -> WorkerError {
    match err {
        DbError::NotFound { .. } => WorkerError::NotFound,
        DbError::Conflict(_) | DbError::ActiveExecutionConflict { .. } => {
            WorkerError::Conflict("operation conflicted with current persisted state")
        }
        DbError::Policy(_) => {
            WorkerError::ScopeViolation("operation violates effective policy scope")
        }
        DbError::Roster(_) => {
            WorkerError::DelegationRejected("roster boundary or delegation check failed")
        }
        DbError::Execution(_) => {
            WorkerError::TicketStopped("execution is stopped or cannot proceed")
        }
        DbError::Guardrail(_)
        | DbError::Decision(_)
        | DbError::Id(_)
        | DbError::Digest(_)
        | DbError::Product(_)
        | DbError::Chat(_) => WorkerError::BadRequest("invalid worker domain input"),
        DbError::ReviewGate(_) | DbError::Workflow(_) => {
            WorkerError::Conflict("workflow or review gate invariant violation")
        }
        DbError::Sqlx(_)
        | DbError::Migrate(_)
        | DbError::Retryable(_)
        | DbError::InvalidData(_)
        | DbError::Json(_) => WorkerError::Internal,
    }
}
