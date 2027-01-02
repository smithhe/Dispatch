//! Core writing harness request, response, error, trait, and error-redaction definitions.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use async_trait::async_trait;
use thiserror::Error;

use crate::storage::Redactor;

use super::super::policy::{AttributionContext, HumanChannel};

/// Input passed to [`WritingHarness::refine_stage`] for a single sequential writing stage.
#[derive(Debug, Clone)]
pub struct StageRefineRequest {
    pub stage_name: String,
    pub stage_index: usize,
    pub total_stages: usize,
    pub instructions: String,
    pub input_text: String,
    pub channel: HumanChannel,
    pub attribution: AttributionContext,
    pub timeout: Duration,
    /// Cooperative cancellation flag set by the pipeline when the stage budget elapses so
    /// harnesses can run clean teardown while holding their concurrency permit.
    pub cancel_flag: Arc<AtomicBool>,
}

/// Output returned by [`WritingHarness::refine_stage`] on success.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageRefineResponse {
    pub refined_text: String,
    pub model: Option<String>,
}

/// Errors produced by a [`WritingHarness`] implementation.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum WritingHarnessError {
    #[error("writing harness is unconfigured")]
    Unconfigured,
    #[error("writing harness timed out after {elapsed:?}")]
    Timeout { elapsed: Duration },
    #[error("writing harness transport error: {message}")]
    Transport { message: String, retryable: bool },
    #[error("writing harness protocol error: {message}")]
    Protocol { message: String },
    #[error("writing harness refused prompt: {reason}")]
    Refused { reason: String },
    #[error("writing harness cancelled")]
    Cancelled,
}

impl WritingHarnessError {
    /// Returns `true` when this error is transient and eligible for a brief bounded retry.
    pub const fn is_retryable(&self) -> bool {
        match self {
            Self::Timeout { .. } | Self::Protocol { .. } => true,
            Self::Transport { retryable, .. } => *retryable,
            Self::Unconfigured | Self::Refused { .. } | Self::Cancelled => false,
        }
    }
}

/// Pluggable backend executing a single writing-refinement stage.
#[async_trait]
pub trait WritingHarness: Send + Sync {
    async fn refine_stage(
        &self,
        req: StageRefineRequest,
    ) -> Result<StageRefineResponse, WritingHarnessError>;
}

pub(super) fn redact_error_message(raw: &str) -> String {
    let result = Redactor::new().redact_str(raw);
    result
        .redacted_str()
        .unwrap_or("[redaction unavailable]")
        .chars()
        .take(384)
        .collect()
}
