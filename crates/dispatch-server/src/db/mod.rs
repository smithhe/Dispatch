//! PostgreSQL + SQLx persistence layer, migrations, and domain repositories.
//!
//! All queries use runtime SQLx queries (`sqlx::query`) paired with embedded compile-time
//! migrations (`sqlx::migrate!("./migrations")`) so the workspace compiles and tests cleanly
//! offline without requiring a live database connection at build time.

pub mod artifacts;
pub mod auth;
pub mod decisions;
pub mod linear_mappings;
pub mod policy;
pub mod review;
pub mod roster;
pub mod saved_views;
pub mod work;

use std::time::Duration;

use dispatch_core::{
    ActionType, AgentStatus, ChatError, DecisionError, DigestError, EnvironmentTier,
    ExecutionError, ExecutionOutcome, GuardrailError, IdError, PolicyError, ProductError,
    ReviewGateError, ReviewVerdict, RosterError, RuntimeKind, StopScope, TicketKind, TicketStage,
    WorkflowError,
};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use thiserror::Error;
use url::Url;

pub use artifacts::{ArtifactReference, ArtifactRepository};
pub use auth::{PostgresSessionStore, PostgresWorkerTokenStore};
pub use decisions::{DecisionRepository, PendingQuestionRecord, PendingQuestionStatus};
pub use linear_mappings::{LinearStatusMappingRepository, LinearTeamStatusMapping};
pub use policy::{PolicyRepository, ProductRecord};
pub use review::ReviewGateRepository;
pub use roster::RosterRepository;
pub use saved_views::{BoardLayoutMode, SavedViewFilters, SavedViewRecord, SavedViewRepository};
pub use work::{
    ExecutionRunRecord, PersistedStopControls, ProjectRecord, ProjectStatus, RoutineRecord,
    TicketRecord, WorkRepository,
};

/// Embedded SQLx migrator for `crates/dispatch-server/migrations`.
pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

/// Connection pool tuning options for [`connect_pool_with_config`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DbPoolConfig {
    pub max_connections: u32,
    pub min_connections: u32,
    pub acquire_timeout: Duration,
}

impl Default for DbPoolConfig {
    fn default() -> Self {
        Self {
            max_connections: 16,
            min_connections: 1,
            acquire_timeout: Duration::from_secs(10),
        }
    }
}

/// Errors returned by PostgreSQL pool bootstrap, migrations, and repositories.
#[derive(Debug, Error)]
pub enum DbError {
    #[error("database error: {0}")]
    Sqlx(sqlx::Error),
    #[error("database migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
    #[error("record not found: {entity} `{id}`")]
    NotFound { entity: &'static str, id: String },
    #[error("active execution lock conflict on {constraint}")]
    ActiveExecutionConflict { constraint: String },
    #[error("retryable database contention error: {0}")]
    Retryable(String),
    #[error("constraint violation: {0}")]
    Conflict(String),
    #[error("corrupted or unrecognized persisted data: {0}")]
    InvalidData(String),
    #[error(transparent)]
    Id(#[from] IdError),
    #[error(transparent)]
    Digest(#[from] DigestError),
    #[error(transparent)]
    Roster(#[from] RosterError),
    #[error(transparent)]
    Policy(#[from] PolicyError),
    #[error(transparent)]
    Product(#[from] ProductError),
    #[error(transparent)]
    Chat(#[from] ChatError),
    #[error(transparent)]
    Execution(#[from] ExecutionError),
    #[error(transparent)]
    Workflow(#[from] WorkflowError),
    #[error(transparent)]
    Decision(#[from] DecisionError),
    #[error(transparent)]
    ReviewGate(#[from] ReviewGateError),
    #[error(transparent)]
    Guardrail(#[from] GuardrailError),
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
}

impl From<sqlx::Error> for DbError {
    fn from(err: sqlx::Error) -> Self {
        if let Some(reason) = retryable_sqlstate(&err) {
            Self::Retryable(reason.to_string())
        } else {
            Self::Sqlx(err)
        }
    }
}

/// Allowed query parameter keys on PostgreSQL connection URLs (restricted to parameters actively
/// parsed by `sqlx-postgres` without forwarding arbitrary runtime GUC flags).
const ALLOWED_DATABASE_URL_QUERY_KEYS: &[&str] = &[
    "application_name",
    "ssl-cert",
    "ssl-key",
    "ssl-mode",
    "ssl-root-cert",
    "sslcert",
    "sslkey",
    "sslmode",
    "sslrootcert",
    "statement-cache-capacity",
];

/// Validates `database_url` syntax, scheme, and query parameters before handing it to SQLx.
///
/// Rejecting unknown query keys fails closed instead of forwarding arbitrary runtime GUC
/// parameters or silently accepting mistyped TLS options. Error messages never include credentials
/// or query values.
pub fn validate_database_url(database_url: &str) -> Result<(), DbError> {
    let parsed = Url::parse(database_url.trim())
        .map_err(|_| DbError::InvalidData("invalid PostgreSQL connection URL".to_string()))?;
    if !matches!(parsed.scheme(), "postgres" | "postgresql") {
        return Err(DbError::InvalidData(format!(
            "unsupported database URL scheme `{}` (expected postgres or postgresql)",
            parsed.scheme()
        )));
    }
    for (key, _) in parsed.query_pairs() {
        if !ALLOWED_DATABASE_URL_QUERY_KEYS.contains(&key.as_ref()) {
            return Err(DbError::InvalidData(format!(
                "unsupported PostgreSQL connection URL query parameter `{key}`"
            )));
        }
    }
    Ok(())
}

/// Opens a PostgreSQL connection pool using [`DbPoolConfig::default`].
pub async fn connect_pool(database_url: &str) -> Result<PgPool, DbError> {
    connect_pool_with_config(database_url, DbPoolConfig::default()).await
}

/// Opens a PostgreSQL connection pool with explicit sizing and timeout settings.
pub async fn connect_pool_with_config(
    database_url: &str,
    config: DbPoolConfig,
) -> Result<PgPool, DbError> {
    let trimmed = database_url.trim();
    validate_database_url(trimmed)?;
    let pool = PgPoolOptions::new()
        .max_connections(config.max_connections)
        .min_connections(config.min_connections)
        .acquire_timeout(config.acquire_timeout)
        .connect(trimmed)
        .await?;
    Ok(pool)
}

/// Runs all embedded SQLx migrations idempotently against `pool`.
pub async fn run_migrations(pool: &PgPool) -> Result<(), DbError> {
    MIGRATOR.run(pool).await?;
    Ok(())
}

/// Top-level repository bundle sharing a single PostgreSQL [`PgPool`].
#[derive(Debug, Clone)]
pub struct Repositories {
    pool: PgPool,
}

impl Repositories {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub fn roster(&self) -> RosterRepository {
        RosterRepository::new(self.pool.clone())
    }

    pub fn policy(&self) -> PolicyRepository {
        PolicyRepository::new(self.pool.clone())
    }

    pub fn linear_status_mappings(&self) -> LinearStatusMappingRepository {
        LinearStatusMappingRepository::new(self.pool.clone())
    }

    pub fn work(&self) -> WorkRepository {
        WorkRepository::new(self.pool.clone())
    }

    pub fn decisions(&self) -> DecisionRepository {
        DecisionRepository::new(self.pool.clone())
    }

    pub fn review_gates(&self) -> ReviewGateRepository {
        ReviewGateRepository::new(self.pool.clone())
    }

    pub fn artifacts(&self) -> ArtifactRepository {
        ArtifactRepository::new(self.pool.clone())
    }

    pub fn sessions(&self) -> PostgresSessionStore {
        PostgresSessionStore::new(self.pool.clone())
    }

    pub fn worker_tokens(&self) -> PostgresWorkerTokenStore {
        PostgresWorkerTokenStore::new(self.pool.clone())
    }

    pub fn saved_views(&self) -> SavedViewRepository {
        SavedViewRepository::new(self.pool.clone())
    }
}

pub(crate) fn is_unique_violation(err: &sqlx::Error) -> bool {
    err.as_database_error()
        .is_some_and(|e| e.code().as_deref() == Some("23505"))
}

pub(crate) fn is_foreign_key_violation(err: &sqlx::Error) -> bool {
    err.as_database_error()
        .is_some_and(|e| e.code().as_deref() == Some("23503"))
}

pub(crate) fn is_check_violation(err: &sqlx::Error) -> bool {
    err.as_database_error()
        .is_some_and(|e| e.code().as_deref() == Some("23514"))
}

pub(crate) fn retryable_sqlstate(err: &sqlx::Error) -> Option<&str> {
    err.as_database_error()
        .and_then(|e| match e.code().as_deref() {
            Some("40001") => Some("serialization_failure (40001)"),
            Some("40P01") => Some("deadlock_detected (40P01)"),
            _ => None,
        })
}

pub(crate) fn constraint_name(err: &sqlx::Error) -> Option<&str> {
    err.as_database_error().and_then(|e| e.constraint())
}

pub(crate) fn map_write_error(err: sqlx::Error) -> DbError {
    if let Some(reason) = retryable_sqlstate(&err) {
        return DbError::Retryable(reason.to_string());
    }
    if is_unique_violation(&err) {
        let name = constraint_name(&err).unwrap_or("unique_constraint");
        if matches!(
            name,
            "idx_execution_runs_active_agent" | "idx_execution_runs_active_ticket"
        ) {
            return DbError::ActiveExecutionConflict {
                constraint: name.to_string(),
            };
        }
        return DbError::Conflict(format!("unique constraint violated: {name}"));
    }
    if is_foreign_key_violation(&err) {
        let name = constraint_name(&err).unwrap_or("foreign_key");
        return DbError::Conflict(format!("foreign key constraint violated: {name}"));
    }
    if is_check_violation(&err) {
        let name = constraint_name(&err).unwrap_or("check_constraint");
        return DbError::Conflict(format!("check constraint violated: {name}"));
    }
    DbError::Sqlx(err)
}

pub(crate) const fn runtime_kind_to_str(kind: RuntimeKind) -> &'static str {
    match kind {
        RuntimeKind::Codex => "codex",
        RuntimeKind::CursorCloud => "cursor_cloud",
        RuntimeKind::Antigravity => "antigravity",
    }
}

pub(crate) fn runtime_kind_from_str(raw: &str) -> Result<RuntimeKind, DbError> {
    match raw {
        "codex" => Ok(RuntimeKind::Codex),
        "cursor_cloud" => Ok(RuntimeKind::CursorCloud),
        "antigravity" => Ok(RuntimeKind::Antigravity),
        other => Err(DbError::InvalidData(format!(
            "unknown runtime_kind `{other}`"
        ))),
    }
}

pub(crate) const fn agent_status_to_str(status: AgentStatus) -> &'static str {
    match status {
        AgentStatus::Active => "active",
        AgentStatus::Paused => "paused",
        AgentStatus::Disabled => "disabled",
    }
}

pub(crate) fn agent_status_from_str(raw: &str) -> Result<AgentStatus, DbError> {
    match raw {
        "active" => Ok(AgentStatus::Active),
        "paused" => Ok(AgentStatus::Paused),
        "disabled" => Ok(AgentStatus::Disabled),
        other => Err(DbError::InvalidData(format!(
            "unknown agent status `{other}`"
        ))),
    }
}

pub(crate) const fn action_type_to_str(action: ActionType) -> &'static str {
    match action {
        ActionType::ReadRepo => "read_repo",
        ActionType::CreateBranch => "create_branch",
        ActionType::PushCode => "push_code",
        ActionType::OpenPullRequest => "open_pull_request",
        ActionType::CommentPullRequest => "comment_pull_request",
        ActionType::MergePullRequest => "merge_pull_request",
        ActionType::RunTests => "run_tests",
        ActionType::DeployStaging => "deploy_staging",
        ActionType::DeployProduction => "deploy_production",
        ActionType::ModifyInfrastructure => "modify_infrastructure",
        ActionType::ManageTickets => "manage_tickets",
    }
}

pub(crate) fn action_type_from_str(raw: &str) -> Result<ActionType, DbError> {
    match raw {
        "read_repo" => Ok(ActionType::ReadRepo),
        "create_branch" => Ok(ActionType::CreateBranch),
        "push_code" => Ok(ActionType::PushCode),
        "open_pull_request" => Ok(ActionType::OpenPullRequest),
        "comment_pull_request" => Ok(ActionType::CommentPullRequest),
        "merge_pull_request" => Ok(ActionType::MergePullRequest),
        "run_tests" => Ok(ActionType::RunTests),
        "deploy_staging" => Ok(ActionType::DeployStaging),
        "deploy_production" => Ok(ActionType::DeployProduction),
        "modify_infrastructure" => Ok(ActionType::ModifyInfrastructure),
        "manage_tickets" => Ok(ActionType::ManageTickets),
        other => Err(DbError::InvalidData(format!(
            "unknown action_type `{other}`"
        ))),
    }
}

pub(crate) fn environment_tier_from_str(raw: &str) -> Result<EnvironmentTier, DbError> {
    match raw {
        "development" => Ok(EnvironmentTier::Development),
        "staging" => Ok(EnvironmentTier::Staging),
        "production" => Ok(EnvironmentTier::Production),
        other => Err(DbError::InvalidData(format!(
            "unknown environment_tier `{other}`"
        ))),
    }
}

pub(crate) fn ticket_stage_from_str(raw: &str) -> Result<TicketStage, DbError> {
    match raw {
        "backlog" => Ok(TicketStage::Backlog),
        "ready" => Ok(TicketStage::Ready),
        "in_progress" => Ok(TicketStage::InProgress),
        "blocked" => Ok(TicketStage::Blocked),
        "in_review" => Ok(TicketStage::InReview),
        "done" => Ok(TicketStage::Done),
        other => Err(DbError::InvalidData(format!(
            "unknown ticket stage `{other}`"
        ))),
    }
}

pub(crate) const fn ticket_kind_to_str(kind: TicketKind) -> &'static str {
    match kind {
        TicketKind::Code => "code",
        TicketKind::NonCode => "non_code",
    }
}

pub(crate) fn ticket_kind_from_str(raw: &str) -> Result<TicketKind, DbError> {
    match raw {
        "code" => Ok(TicketKind::Code),
        "non_code" => Ok(TicketKind::NonCode),
        other => Err(DbError::InvalidData(format!(
            "unknown ticket kind `{other}`"
        ))),
    }
}

pub(crate) const fn execution_outcome_to_str(outcome: ExecutionOutcome) -> &'static str {
    match outcome {
        ExecutionOutcome::Running => "running",
        ExecutionOutcome::Cancelling => "cancelling",
        ExecutionOutcome::Completed => "completed",
        ExecutionOutcome::Failed => "failed",
        ExecutionOutcome::Cancelled => "cancelled",
        ExecutionOutcome::UnknownHold => "unknown_hold",
    }
}

pub(crate) fn execution_outcome_from_str(raw: &str) -> Result<ExecutionOutcome, DbError> {
    match raw {
        "running" => Ok(ExecutionOutcome::Running),
        "cancelling" => Ok(ExecutionOutcome::Cancelling),
        "completed" => Ok(ExecutionOutcome::Completed),
        "failed" => Ok(ExecutionOutcome::Failed),
        "cancelled" => Ok(ExecutionOutcome::Cancelled),
        "unknown_hold" => Ok(ExecutionOutcome::UnknownHold),
        other => Err(DbError::InvalidData(format!(
            "unknown execution outcome `{other}`"
        ))),
    }
}

pub(crate) const fn stop_scope_to_str(scope: StopScope) -> &'static str {
    match scope {
        StopScope::Project => "project",
        StopScope::Ticket => "ticket",
    }
}

pub(crate) fn stop_scope_from_str(raw: &str) -> Result<StopScope, DbError> {
    match raw {
        "project" => Ok(StopScope::Project),
        "ticket" => Ok(StopScope::Ticket),
        other => Err(DbError::InvalidData(format!(
            "unknown stop scope `{other}`"
        ))),
    }
}

pub(crate) const fn review_verdict_to_str(verdict: ReviewVerdict) -> &'static str {
    match verdict {
        ReviewVerdict::Approve => "APPROVE",
        ReviewVerdict::Comment => "COMMENT",
        ReviewVerdict::RequestChanges => "REQUEST_CHANGES",
    }
}

pub(crate) fn review_verdict_from_str(raw: &str) -> Result<ReviewVerdict, DbError> {
    match raw {
        "APPROVE" => Ok(ReviewVerdict::Approve),
        "COMMENT" => Ok(ReviewVerdict::Comment),
        "REQUEST_CHANGES" => Ok(ReviewVerdict::RequestChanges),
        other => Err(DbError::InvalidData(format!(
            "unknown review verdict `{other}`"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_database_url_accepts_allowed_postgres_params() {
        validate_database_url(
            "postgres://user:secret@localhost:5432/dispatch?sslmode=require&application_name=dispatch",
        )
        .unwrap();
        validate_database_url("postgresql://localhost/dispatch?statement-cache-capacity=64")
            .unwrap();
    }

    #[test]
    fn validate_database_url_rejects_unknown_query_param_without_leaking_credentials() {
        for forbidden in [
            "unknown_guc=badval",
            "options=-csearch_path=evil",
            "channel_binding=require",
            "connect_timeout=5",
            "target_session_attrs=read-write",
        ] {
            let err = validate_database_url(&format!(
                "postgres://user:supersecretpassword@localhost:5432/dispatch?sslmode=require&{forbidden}"
            ))
            .unwrap_err();
            let msg = err.to_string();
            let key = forbidden.split('=').next().unwrap();
            assert!(msg.contains(key), "error should name `{key}`: {msg}");
            assert!(!msg.contains("supersecretpassword"));
            assert!(!msg.contains("badval"));
        }
    }

    #[test]
    fn validate_database_url_rejects_non_postgres_scheme() {
        let err = validate_database_url("mysql://user:pass@localhost/dispatch").unwrap_err();
        assert!(matches!(err, DbError::InvalidData(_)));
    }
}
