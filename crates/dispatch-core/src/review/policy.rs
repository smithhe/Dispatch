//! Review gate approval policy validation and kernel conversion.

use dispatch_kernels::domain::review_gate as kernels;
use serde::{Deserialize, Serialize};

use super::types::ReviewGateError;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawReviewPolicy {
    required_approvals: i32,
    #[serde(default = "default_true")]
    block_on_request_changes: bool,
}

const fn default_true() -> bool {
    true
}

/// Review gate policy controlling how many unique SHA-bound approvals are required.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawReviewPolicy")]
pub struct ReviewPolicy {
    required_approvals: i32,
    block_on_request_changes: bool,
}

impl Default for ReviewPolicy {
    fn default() -> Self {
        Self {
            required_approvals: 1,
            block_on_request_changes: true,
        }
    }
}

impl TryFrom<RawReviewPolicy> for ReviewPolicy {
    type Error = ReviewGateError;

    fn try_from(raw: RawReviewPolicy) -> Result<Self, Self::Error> {
        Self::new(raw.required_approvals, raw.block_on_request_changes)
    }
}

impl ReviewPolicy {
    pub fn new(
        required_approvals: i32,
        block_on_request_changes: bool,
    ) -> Result<Self, ReviewGateError> {
        let validated =
            kernels::validate_review_policy(required_approvals, block_on_request_changes).map_err(
                |err| match err {
                    kernels::ReviewPolicyError::InvalidRequiredApprovals => {
                        ReviewGateError::InvalidRequiredApprovals
                    }
                },
            )?;
        Ok(Self {
            required_approvals: validated.required_approvals(),
            block_on_request_changes: validated.block_on_request_changes(),
        })
    }

    pub(crate) fn to_kernel(self) -> kernels::ReviewPolicyKernel {
        kernels::validate_review_policy(self.required_approvals, self.block_on_request_changes)
            .expect("ReviewPolicy maintains required_approvals >= 1")
    }

    pub const fn required_approvals(self) -> i32 {
        self.required_approvals
    }

    pub const fn block_on_request_changes(self) -> bool {
        self.block_on_request_changes
    }
}
