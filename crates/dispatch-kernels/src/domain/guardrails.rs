//! Pure, allocation-free execution and project guardrail validation and evaluation kernels.

/// Result of evaluating an active execution's timers against execution guardrails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionGuardrailStatus {
    Healthy,
    SoftCheckpointReached,
    Stalled,
    HardCeilingReached,
}

/// Failure modes for guardrail policy validation and usage evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuardrailKernelError {
    InvalidExecutionOrdering,
    InvalidProjectAllowances,
    NegativeMeasurement,
}

/// Validated `Copy` per-execution time guardrails (`0 < stall < soft <= hard`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionGuardrailsKernel {
    stall_timeout_secs: i64,
    soft_checkpoint_secs: i64,
    hard_ceiling_secs: i64,
}

impl ExecutionGuardrailsKernel {
    pub const fn stall_timeout_secs(self) -> i64 {
        self.stall_timeout_secs
    }

    pub const fn soft_checkpoint_secs(self) -> i64 {
        self.soft_checkpoint_secs
    }

    pub const fn hard_ceiling_secs(self) -> i64 {
        self.hard_ceiling_secs
    }
}

/// Validates and constructs [`ExecutionGuardrailsKernel`].
pub const fn validate_execution_guardrails(
    stall_timeout_secs: i64,
    soft_checkpoint_secs: i64,
    hard_ceiling_secs: i64,
) -> Result<ExecutionGuardrailsKernel, GuardrailKernelError> {
    if stall_timeout_secs <= 0
        || soft_checkpoint_secs <= 0
        || hard_ceiling_secs <= 0
        || stall_timeout_secs >= soft_checkpoint_secs
        || soft_checkpoint_secs > hard_ceiling_secs
    {
        return Err(GuardrailKernelError::InvalidExecutionOrdering);
    }
    Ok(ExecutionGuardrailsKernel {
        stall_timeout_secs,
        soft_checkpoint_secs,
        hard_ceiling_secs,
    })
}

/// Evaluates active and idle elapsed seconds against `policy`.
///
/// Priority: `HardCeilingReached` > `Stalled` > `SoftCheckpointReached` > `Healthy`.
pub const fn evaluate_execution_guardrails(
    policy: ExecutionGuardrailsKernel,
    idle_secs: i64,
    active_secs: i64,
) -> Result<ExecutionGuardrailStatus, GuardrailKernelError> {
    if idle_secs < 0 || active_secs < 0 {
        return Err(GuardrailKernelError::NegativeMeasurement);
    }
    if active_secs >= policy.hard_ceiling_secs {
        return Ok(ExecutionGuardrailStatus::HardCeilingReached);
    }
    if idle_secs >= policy.stall_timeout_secs {
        return Ok(ExecutionGuardrailStatus::Stalled);
    }
    if active_secs >= policy.soft_checkpoint_secs {
        return Ok(ExecutionGuardrailStatus::SoftCheckpointReached);
    }
    Ok(ExecutionGuardrailStatus::Healthy)
}

/// Validated `Copy` project-wide allowance thresholds (all strictly positive).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProjectGuardrailsKernel {
    max_active_secs: i64,
    max_attempts: i32,
    max_review_rounds: i32,
}

impl ProjectGuardrailsKernel {
    pub const fn max_active_secs(self) -> i64 {
        self.max_active_secs
    }

    pub const fn max_attempts(self) -> i32 {
        self.max_attempts
    }

    pub const fn max_review_rounds(self) -> i32 {
        self.max_review_rounds
    }
}

/// Cumulative project usage evaluated against [`ProjectGuardrailsKernel`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProjectUsageKernel {
    pub active_secs: i64,
    pub attempts: i32,
    pub review_rounds: i32,
}

/// Bitmask flags returned by [`evaluate_project_guardrails_mask`] (zero means within allowance).
pub const LIMIT_MAX_ACTIVE_SECS: u8 = 1 << 0;
pub const LIMIT_MAX_ATTEMPTS: u8 = 1 << 1;
pub const LIMIT_MAX_REVIEW_ROUNDS: u8 = 1 << 2;

/// Validates and constructs [`ProjectGuardrailsKernel`].
pub const fn validate_project_guardrails(
    max_active_secs: i64,
    max_attempts: i32,
    max_review_rounds: i32,
) -> Result<ProjectGuardrailsKernel, GuardrailKernelError> {
    if max_active_secs <= 0 || max_attempts <= 0 || max_review_rounds <= 0 {
        return Err(GuardrailKernelError::InvalidProjectAllowances);
    }
    Ok(ProjectGuardrailsKernel {
        max_active_secs,
        max_attempts,
        max_review_rounds,
    })
}

/// Evaluates cumulative project usage against `policy` and returns a `Copy` exceeded-limits
/// bitmask (`0` means within allowance; non-zero bits combine [`LIMIT_MAX_ACTIVE_SECS`],
/// [`LIMIT_MAX_ATTEMPTS`], and [`LIMIT_MAX_REVIEW_ROUNDS`]) with zero heap allocation.
pub const fn evaluate_project_guardrails_mask(
    policy: ProjectGuardrailsKernel,
    usage: ProjectUsageKernel,
) -> Result<u8, GuardrailKernelError> {
    if usage.active_secs < 0 || usage.attempts < 0 || usage.review_rounds < 0 {
        return Err(GuardrailKernelError::NegativeMeasurement);
    }
    let mut mask: u8 = 0;
    if usage.active_secs >= policy.max_active_secs {
        mask |= LIMIT_MAX_ACTIVE_SECS;
    }
    if usage.attempts >= policy.max_attempts {
        mask |= LIMIT_MAX_ATTEMPTS;
    }
    if usage.review_rounds >= policy.max_review_rounds {
        mask |= LIMIT_MAX_REVIEW_ROUNDS;
    }
    Ok(mask)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guardrails_kernels_match_priority_and_bitmask() {
        let exec = validate_execution_guardrails(600, 2_700, 5_400).expect("valid exec");
        assert_eq!(
            evaluate_execution_guardrails(exec, 600, 5_400),
            Ok(ExecutionGuardrailStatus::HardCeilingReached)
        );
        assert_eq!(
            evaluate_execution_guardrails(exec, 600, 3_000),
            Ok(ExecutionGuardrailStatus::Stalled)
        );

        let proj = validate_project_guardrails(14_400, 15, 3).expect("valid project");
        let mask = evaluate_project_guardrails_mask(
            proj,
            ProjectUsageKernel {
                active_secs: 14_400,
                attempts: 15,
                review_rounds: 2,
            },
        )
        .expect("mask");
        assert_eq!(mask, LIMIT_MAX_ACTIVE_SECS | LIMIT_MAX_ATTEMPTS);
    }
}
