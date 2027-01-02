use dispatch_kernels::domain::guardrails as kernels;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use utoipa::ToSchema;

#[derive(Deserialize)]
struct RawExecutionGuardrails {
    stall_timeout_secs: i64,
    soft_checkpoint_secs: i64,
    hard_ceiling_secs: i64,
}

/// Per-execution time guardrails (waiting time excluded; branch/session preserved).
///
/// Uses signed `i64` seconds so all validated values fit natively in PostgreSQL `BIGINT` / SQLx.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(try_from = "RawExecutionGuardrails")]
pub struct ExecutionGuardrails {
    /// Cancel after zero heartbeats/events for this duration (default: 10m).
    stall_timeout_secs: i64,
    /// Soft checkpoint/yield threshold for auto-continuation (default: 45m).
    soft_checkpoint_secs: i64,
    /// Hard ceiling to force-stop runaway loops (default: 90m).
    hard_ceiling_secs: i64,
}

impl Default for ExecutionGuardrails {
    fn default() -> Self {
        Self {
            stall_timeout_secs: 600,
            soft_checkpoint_secs: 2_700,
            hard_ceiling_secs: 5_400,
        }
    }
}

impl TryFrom<RawExecutionGuardrails> for ExecutionGuardrails {
    type Error = GuardrailError;

    fn try_from(raw: RawExecutionGuardrails) -> Result<Self, Self::Error> {
        Self::new(
            raw.stall_timeout_secs,
            raw.soft_checkpoint_secs,
            raw.hard_ceiling_secs,
        )
    }
}

#[derive(Deserialize)]
struct RawProjectGuardrails {
    max_active_secs: i64,
    max_attempts: i32,
    max_review_rounds: i32,
}

/// Project-wide default allowances before pausing to the Decision Inbox.
///
/// Uses signed `i64`/`i32` bounds so all validated values fit natively in PostgreSQL / SQLx.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(try_from = "RawProjectGuardrails")]
pub struct ProjectGuardrails {
    /// Maximum active execution time across subtasks (default: 4h).
    max_active_secs: i64,
    /// Maximum scheduled execution attempts across subtasks (default: 15).
    max_attempts: i32,
    /// Maximum unsuccessful review-and-fix rounds before escalation (default: 3).
    max_review_rounds: i32,
}

impl Default for ProjectGuardrails {
    fn default() -> Self {
        Self {
            max_active_secs: 14_400,
            max_attempts: 15,
            max_review_rounds: 3,
        }
    }
}

impl TryFrom<RawProjectGuardrails> for ProjectGuardrails {
    type Error = GuardrailError;

    fn try_from(raw: RawProjectGuardrails) -> Result<Self, Self::Error> {
        Self::new(raw.max_active_secs, raw.max_attempts, raw.max_review_rounds)
    }
}

/// Result of evaluating an active execution's timers against [`ExecutionGuardrails`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionGuardrailStatus {
    Healthy,
    SoftCheckpointReached,
    Stalled,
    HardCeilingReached,
}

/// Cumulative active usage recorded for a project across all subtasks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ProjectUsage {
    pub active_secs: i64,
    pub attempts: i32,
    pub review_rounds: i32,
}

/// Individual project guardrail limit reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ProjectLimitExceeded {
    MaxActiveSecs,
    MaxAttempts,
    MaxReviewRounds,
}

/// Result of evaluating cumulative project usage against [`ProjectGuardrails`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ProjectGuardrailStatus {
    WithinAllowance,
    Exceeded { reasons: Vec<ProjectLimitExceeded> },
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum GuardrailError {
    #[error("execution guardrail durations must be positive and ordered: stall < soft <= hard")]
    InvalidExecutionOrdering,
    #[error("project guardrail allowances must all be greater than zero")]
    InvalidProjectAllowances,
    #[error("guardrail usage measurements must not be negative")]
    NegativeMeasurement,
}

impl From<kernels::GuardrailKernelError> for GuardrailError {
    fn from(value: kernels::GuardrailKernelError) -> Self {
        match value {
            kernels::GuardrailKernelError::InvalidExecutionOrdering => {
                Self::InvalidExecutionOrdering
            }
            kernels::GuardrailKernelError::InvalidProjectAllowances => {
                Self::InvalidProjectAllowances
            }
            kernels::GuardrailKernelError::NegativeMeasurement => Self::NegativeMeasurement,
        }
    }
}

impl From<kernels::ExecutionGuardrailStatus> for ExecutionGuardrailStatus {
    fn from(value: kernels::ExecutionGuardrailStatus) -> Self {
        match value {
            kernels::ExecutionGuardrailStatus::Healthy => Self::Healthy,
            kernels::ExecutionGuardrailStatus::SoftCheckpointReached => Self::SoftCheckpointReached,
            kernels::ExecutionGuardrailStatus::Stalled => Self::Stalled,
            kernels::ExecutionGuardrailStatus::HardCeilingReached => Self::HardCeilingReached,
        }
    }
}

impl ExecutionGuardrails {
    pub fn new(
        stall_timeout_secs: i64,
        soft_checkpoint_secs: i64,
        hard_ceiling_secs: i64,
    ) -> Result<Self, GuardrailError> {
        let validated = kernels::validate_execution_guardrails(
            stall_timeout_secs,
            soft_checkpoint_secs,
            hard_ceiling_secs,
        )?;
        Ok(Self {
            stall_timeout_secs: validated.stall_timeout_secs(),
            soft_checkpoint_secs: validated.soft_checkpoint_secs(),
            hard_ceiling_secs: validated.hard_ceiling_secs(),
        })
    }

    pub const fn stall_timeout_secs(self) -> i64 {
        self.stall_timeout_secs
    }

    pub const fn soft_checkpoint_secs(self) -> i64 {
        self.soft_checkpoint_secs
    }

    pub const fn hard_ceiling_secs(self) -> i64 {
        self.hard_ceiling_secs
    }

    pub fn validate(self) -> Result<(), GuardrailError> {
        kernels::validate_execution_guardrails(
            self.stall_timeout_secs,
            self.soft_checkpoint_secs,
            self.hard_ceiling_secs,
        )?;
        Ok(())
    }

    /// Evaluates active and idle elapsed seconds against this guardrail policy.
    ///
    /// Priority: `HardCeilingReached` > `Stalled` > `SoftCheckpointReached` > `Healthy`.
    pub fn evaluate(
        self,
        idle_secs: i64,
        active_secs: i64,
    ) -> Result<ExecutionGuardrailStatus, GuardrailError> {
        let policy = kernels::validate_execution_guardrails(
            self.stall_timeout_secs,
            self.soft_checkpoint_secs,
            self.hard_ceiling_secs,
        )?;
        Ok(kernels::evaluate_execution_guardrails(policy, idle_secs, active_secs)?.into())
    }
}

impl ProjectGuardrails {
    pub fn new(
        max_active_secs: i64,
        max_attempts: i32,
        max_review_rounds: i32,
    ) -> Result<Self, GuardrailError> {
        let validated =
            kernels::validate_project_guardrails(max_active_secs, max_attempts, max_review_rounds)?;
        Ok(Self {
            max_active_secs: validated.max_active_secs(),
            max_attempts: validated.max_attempts(),
            max_review_rounds: validated.max_review_rounds(),
        })
    }

    pub const fn max_active_secs(self) -> i64 {
        self.max_active_secs
    }

    pub const fn max_attempts(self) -> i32 {
        self.max_attempts
    }

    pub const fn max_review_rounds(self) -> i32 {
        self.max_review_rounds
    }

    pub fn validate(self) -> Result<(), GuardrailError> {
        kernels::validate_project_guardrails(
            self.max_active_secs,
            self.max_attempts,
            self.max_review_rounds,
        )?;
        Ok(())
    }

    /// Evaluates cumulative project usage against configured project-wide allowances.
    pub fn evaluate(self, usage: ProjectUsage) -> Result<ProjectGuardrailStatus, GuardrailError> {
        let policy = kernels::validate_project_guardrails(
            self.max_active_secs,
            self.max_attempts,
            self.max_review_rounds,
        )?;
        let mask = kernels::evaluate_project_guardrails_mask(
            policy,
            kernels::ProjectUsageKernel {
                active_secs: usage.active_secs,
                attempts: usage.attempts,
                review_rounds: usage.review_rounds,
            },
        )?;

        if mask == 0 {
            return Ok(ProjectGuardrailStatus::WithinAllowance);
        }

        let mut reasons = Vec::with_capacity(3);
        if (mask & kernels::LIMIT_MAX_ACTIVE_SECS) != 0 {
            reasons.push(ProjectLimitExceeded::MaxActiveSecs);
        }
        if (mask & kernels::LIMIT_MAX_ATTEMPTS) != 0 {
            reasons.push(ProjectLimitExceeded::MaxAttempts);
        }
        if (mask & kernels::LIMIT_MAX_REVIEW_ROUNDS) != 0 {
            reasons.push(ProjectLimitExceeded::MaxReviewRounds);
        }
        Ok(ProjectGuardrailStatus::Exceeded { reasons })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_guardrails_match_spec_and_validate() {
        let exec = ExecutionGuardrails::default();
        assert_eq!(exec.stall_timeout_secs(), 600);
        assert_eq!(exec.soft_checkpoint_secs(), 2_700);
        assert_eq!(exec.hard_ceiling_secs(), 5_400);
        exec.validate().expect("default execution guardrails valid");

        let project = ProjectGuardrails::default();
        assert_eq!(project.max_active_secs(), 14_400);
        assert_eq!(project.max_attempts(), 15);
        assert_eq!(project.max_review_rounds(), 3);
        project
            .validate()
            .expect("default project guardrails valid");
    }

    #[test]
    fn invalid_guardrails_fail_construction_and_deserialization() {
        assert_eq!(
            ExecutionGuardrails::new(3_000, 2_700, 5_400),
            Err(GuardrailError::InvalidExecutionOrdering)
        );
        assert_eq!(
            ExecutionGuardrails::new(-10, 2_700, 5_400),
            Err(GuardrailError::InvalidExecutionOrdering)
        );
        assert_eq!(
            ProjectGuardrails::new(14_400, 0, 3),
            Err(GuardrailError::InvalidProjectAllowances)
        );
        assert_eq!(
            ProjectGuardrails::new(14_400, -1, 3),
            Err(GuardrailError::InvalidProjectAllowances)
        );

        let bad_exec_json =
            r#"{"stall_timeout_secs":3000,"soft_checkpoint_secs":2700,"hard_ceiling_secs":5400}"#;
        assert!(serde_json::from_str::<ExecutionGuardrails>(bad_exec_json).is_err());

        let neg_exec_json =
            r#"{"stall_timeout_secs":-5,"soft_checkpoint_secs":2700,"hard_ceiling_secs":5400}"#;
        assert!(serde_json::from_str::<ExecutionGuardrails>(neg_exec_json).is_err());

        let overflow_exec_json = r#"{"stall_timeout_secs":600,"soft_checkpoint_secs":2700,"hard_ceiling_secs":9223372036854775808}"#;
        assert!(serde_json::from_str::<ExecutionGuardrails>(overflow_exec_json).is_err());

        let bad_project_json =
            r#"{"max_active_secs":14400,"max_attempts":0,"max_review_rounds":3}"#;
        assert!(serde_json::from_str::<ProjectGuardrails>(bad_project_json).is_err());

        let overflow_project_json =
            r#"{"max_active_secs":14400,"max_attempts":2147483648,"max_review_rounds":3}"#;
        assert!(serde_json::from_str::<ProjectGuardrails>(overflow_project_json).is_err());
    }

    #[test]
    fn valid_guardrails_roundtrip_json() {
        let exec = ExecutionGuardrails::default();
        let json = serde_json::to_string(&exec).expect("serialize exec");
        let parsed: ExecutionGuardrails = serde_json::from_str(&json).expect("deserialize exec");
        assert_eq!(parsed, exec);

        let project = ProjectGuardrails::default();
        let json = serde_json::to_string(&project).expect("serialize project");
        let parsed: ProjectGuardrails = serde_json::from_str(&json).expect("deserialize project");
        assert_eq!(parsed, project);
    }

    #[test]
    fn execution_and_project_guardrail_evaluation_prioritizes_correctly() {
        let exec = ExecutionGuardrails::default();
        assert_eq!(
            exec.evaluate(100, 1_000).expect("healthy"),
            ExecutionGuardrailStatus::Healthy
        );
        assert_eq!(
            exec.evaluate(100, 2_700).expect("soft checkpoint"),
            ExecutionGuardrailStatus::SoftCheckpointReached
        );
        assert_eq!(
            exec.evaluate(600, 3_000).expect("stalled beats soft"),
            ExecutionGuardrailStatus::Stalled
        );
        assert_eq!(
            exec.evaluate(600, 5_400).expect("hard ceiling beats stall"),
            ExecutionGuardrailStatus::HardCeilingReached
        );
        assert_eq!(
            exec.evaluate(-1, 0),
            Err(GuardrailError::NegativeMeasurement)
        );

        let project = ProjectGuardrails::default();
        assert_eq!(
            project
                .evaluate(ProjectUsage {
                    active_secs: 100,
                    attempts: 2,
                    review_rounds: 1,
                })
                .expect("within"),
            ProjectGuardrailStatus::WithinAllowance
        );
        assert_eq!(
            project
                .evaluate(ProjectUsage {
                    active_secs: 14_400,
                    attempts: 15,
                    review_rounds: 2,
                })
                .expect("exceeded"),
            ProjectGuardrailStatus::Exceeded {
                reasons: vec![
                    ProjectLimitExceeded::MaxActiveSecs,
                    ProjectLimitExceeded::MaxAttempts,
                ],
            }
        );
    }
}
