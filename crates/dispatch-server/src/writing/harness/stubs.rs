//! No-op and in-memory mock writing harness implementations.

use std::fmt;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;

use super::types::{StageRefineRequest, StageRefineResponse, WritingHarness, WritingHarnessError};

/// No-op writing harness for tests and unconfigured/disabled deployments.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopWritingHarness {
    unconfigured: bool,
}

impl NoopWritingHarness {
    /// Returns a passthrough no-op harness that echoes `input_text` unchanged.
    pub const fn passthrough() -> Self {
        Self {
            unconfigured: false,
        }
    }

    /// Returns an unconfigured harness that always returns [`WritingHarnessError::Unconfigured`],
    /// causing the pipeline to fail open with the configured visible fallback tag.
    pub const fn unconfigured() -> Self {
        Self { unconfigured: true }
    }
}

#[async_trait]
impl WritingHarness for NoopWritingHarness {
    async fn refine_stage(
        &self,
        req: StageRefineRequest,
    ) -> Result<StageRefineResponse, WritingHarnessError> {
        if self.unconfigured {
            return Err(WritingHarnessError::Unconfigured);
        }
        Ok(StageRefineResponse {
            refined_text: req.input_text,
            model: None,
        })
    }
}

type MockHandler =
    dyn Fn(&StageRefineRequest) -> Result<StageRefineResponse, WritingHarnessError> + Send + Sync;

/// In-memory mock harness for deterministic unit and integration testing.
pub struct MockWritingHarness {
    handler: Arc<MockHandler>,
    delay: Duration,
    calls: Arc<StdMutex<Vec<StageRefineRequest>>>,
}

impl fmt::Debug for MockWritingHarness {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = self.calls.lock().unwrap_or_else(|e| e.into_inner()).len();
        f.debug_struct("MockWritingHarness")
            .field("delay", &self.delay)
            .field("recorded_calls", &count)
            .finish()
    }
}

impl MockWritingHarness {
    /// Creates a mock harness backed by a custom synchronous stage transformation closure.
    pub fn new<F>(handler: F) -> Self
    where
        F: Fn(&StageRefineRequest) -> Result<StageRefineResponse, WritingHarnessError>
            + Send
            + Sync
            + 'static,
    {
        Self {
            handler: Arc::new(handler),
            delay: Duration::ZERO,
            calls: Arc::new(StdMutex::new(Vec::new())),
        }
    }

    /// Adds an artificial async delay before evaluating each stage call (useful for timeout tests).
    pub const fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    /// Returns a snapshot of every [`StageRefineRequest`] observed so far, in call order.
    pub fn calls(&self) -> Vec<StageRefineRequest> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Returns the total number of stage invocations recorded.
    pub fn call_count(&self) -> usize {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

#[async_trait]
impl WritingHarness for MockWritingHarness {
    async fn refine_stage(
        &self,
        req: StageRefineRequest,
    ) -> Result<StageRefineResponse, WritingHarnessError> {
        self.calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(req.clone());
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        (self.handler)(&req)
    }
}
