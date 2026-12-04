use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Per-execution time guardrails (waiting time excluded; branch/session preserved).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionGuardrails {
    /// Cancel after zero heartbeats/events for this duration (default: 10m).
    pub stall_timeout_secs: u64,
    /// Soft checkpoint/yield threshold for auto-continuation (default: 45m).
    pub soft_checkpoint_secs: u64,
    /// Hard ceiling to force-stop runaway loops (default: 90m).
    pub hard_ceiling_secs: u64,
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

/// Goal-wide default allowances before pausing to the Decision Inbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GoalGuardrails {
    /// Maximum active execution time across subtasks (default: 4h).
    pub max_active_secs: u64,
    /// Maximum scheduled execution attempts across subtasks (default: 15).
    pub max_attempts: u32,
    /// Maximum unsuccessful review-and-fix rounds before escalation (default: 3).
    pub max_review_rounds: u32,
}

impl Default for GoalGuardrails {
    fn default() -> Self {
        Self {
            max_active_secs: 14_400,
            max_attempts: 15,
            max_review_rounds: 3,
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum GuardrailError {
    #[error("execution guardrail durations must be positive and ordered: stall < soft <= hard")]
    InvalidExecutionOrdering,
    #[error("goal guardrail allowances must all be greater than zero")]
    InvalidGoalAllowances,
}

impl ExecutionGuardrails {
    pub fn validate(self) -> Result<(), GuardrailError> {
        if self.stall_timeout_secs == 0
            || self.stall_timeout_secs >= self.soft_checkpoint_secs
            || self.soft_checkpoint_secs > self.hard_ceiling_secs
        {
            return Err(GuardrailError::InvalidExecutionOrdering);
        }
        Ok(())
    }
}

impl GoalGuardrails {
    pub fn validate(self) -> Result<(), GuardrailError> {
        if self.max_active_secs == 0 || self.max_attempts == 0 || self.max_review_rounds == 0 {
            return Err(GuardrailError::InvalidGoalAllowances);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_guardrails_match_spec_and_validate() {
        let exec = ExecutionGuardrails::default();
        assert_eq!(exec.stall_timeout_secs, 600);
        assert_eq!(exec.soft_checkpoint_secs, 2_700);
        assert_eq!(exec.hard_ceiling_secs, 5_400);
        exec.validate().expect("default execution guardrails valid");

        let goal = GoalGuardrails::default();
        assert_eq!(goal.max_active_secs, 14_400);
        assert_eq!(goal.max_attempts, 15);
        assert_eq!(goal.max_review_rounds, 3);
        goal.validate().expect("default goal guardrails valid");
    }

    #[test]
    fn invalid_guardrails_fail_validation() {
        let bad_exec = ExecutionGuardrails {
            stall_timeout_secs: 3_000,
            soft_checkpoint_secs: 2_700,
            hard_ceiling_secs: 5_400,
        };
        assert_eq!(
            bad_exec.validate(),
            Err(GuardrailError::InvalidExecutionOrdering)
        );

        let bad_goal = GoalGuardrails {
            max_active_secs: 14_400,
            max_attempts: 0,
            max_review_rounds: 3,
        };
        assert_eq!(
            bad_goal.validate(),
            Err(GuardrailError::InvalidGoalAllowances)
        );
    }
}
