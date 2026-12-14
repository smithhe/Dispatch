//! Central sequential human-facing writing pipeline with pre-harness secret redaction,
//! structural invariant verification, bounded concurrency and retries, and fail-open fallback
//! tagging.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::{Semaphore, oneshot};
use zeroize::Zeroizing;

use crate::storage::Redactor;

use super::WritingError;
use super::config::{MAX_CONCURRENT_STAGES, WritingPipelineConfig};
use super::harness::{NoopWritingHarness, StageRefineRequest, WritingHarness};
use super::policy::{AttributionContext, AudienceScope, StructuralSnapshot, append_fallback_tag};
use super::stages::{LoadedStage, resolve_stages};

/// Minimum remaining budget required after backoff to justify starting a retry attempt.
const MIN_RETRY_ATTEMPT_BUDGET: Duration = Duration::from_millis(10);

struct CancelFlagOnDrop {
    flag: Arc<AtomicBool>,
    armed: bool,
}

impl CancelFlagOnDrop {
    fn new(flag: Arc<AtomicBool>) -> Self {
        Self { flag, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CancelFlagOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.flag.store(true, Ordering::SeqCst);
        }
    }
}

/// Input request submitted to [`WritingPipeline::process`].
#[derive(Clone)]
pub struct WritingRequest {
    pub text: String,
    pub audience: AudienceScope,
    pub attribution: AttributionContext,
    pub extra_secrets: Vec<Zeroizing<String>>,
    /// Optional hard output byte ceiling enforced during [`StructuralSnapshot::validate_output`]
    /// (for example `MAX_NOTE_LEN` on Decision Inbox questions) so oversized rewrites trigger
    /// fail-open fallback rather than post-validation truncation.
    pub max_output_bytes: Option<usize>,
    /// Optional tighter end-to-end wall-clock budget for latency-sensitive synchronous callers
    /// (clamped to `<= config.total_timeout`).
    pub timeout_override: Option<Duration>,
}

impl fmt::Debug for WritingRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WritingRequest")
            .field("text_len", &self.text.len())
            .field("audience", &self.audience)
            .field("attribution", &self.attribution)
            .field("extra_secrets_count", &self.extra_secrets.len())
            .field("max_output_bytes", &self.max_output_bytes)
            .field("timeout_override", &self.timeout_override)
            .finish()
    }
}

impl WritingRequest {
    pub fn new(text: impl Into<String>, audience: AudienceScope) -> Self {
        Self {
            text: text.into(),
            audience,
            attribution: AttributionContext::default(),
            extra_secrets: Vec::new(),
            max_output_bytes: None,
            timeout_override: None,
        }
    }

    pub fn with_attribution(mut self, attribution: AttributionContext) -> Self {
        self.attribution = attribution;
        self
    }

    pub fn with_extra_secrets<I, S>(mut self, secrets: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.extra_secrets = secrets
            .into_iter()
            .map(|s| Zeroizing::new(s.into()))
            .collect();
        self
    }

    /// Sets a strict maximum output byte ceiling enforced before accepting any stage rewrite.
    pub const fn with_max_output_bytes(mut self, max_bytes: usize) -> Self {
        self.max_output_bytes = Some(max_bytes);
        self
    }

    /// Sets an optional tighter total timeout budget for this request (clamped to the pipeline's
    /// configured `total_timeout`).
    pub const fn with_timeout_override(mut self, timeout: Duration) -> Self {
        self.timeout_override = Some(timeout);
        self
    }
}

/// Per-stage execution outcome recorded for diagnostics and testing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StageExecutionStatus {
    Succeeded,
    Failed { reason: String },
    SkippedOptional { reason: String },
}

/// Telemetry record for a single stage executed by [`WritingPipeline`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageExecutionRecord {
    pub stage_name: String,
    pub attempts: usize,
    pub elapsed: Duration,
    pub status: StageExecutionStatus,
}

/// Outcome returned by [`WritingPipeline::process`].
///
/// The pipeline **never** fails closed on human-facing escalations: every call returns safe text
/// ready for delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipelineOutcome {
    /// `AudienceScope::AgentOnly` message — bypassed pipeline verbatim with zero harness calls.
    Exempt { text: String },
    /// All required stages completed and passed structural & redaction guards.
    Refined {
        text: String,
        stages_applied: Vec<String>,
        redaction_count: usize,
        trace: Vec<StageExecutionRecord>,
    },
    /// Pipeline was disabled, unconfigured, timed out, saturated, or a required stage failed
    /// after retry; returned the last valid redacted text with a visible `fallback_tag`.
    FallbackApplied {
        text: String,
        failed_stage: Option<String>,
        reason: String,
        tag_appended: bool,
        stages_applied: Vec<String>,
        redaction_count: usize,
        trace: Vec<StageExecutionRecord>,
    },
}

impl PipelineOutcome {
    pub fn text(&self) -> &str {
        match self {
            Self::Exempt { text }
            | Self::Refined { text, .. }
            | Self::FallbackApplied { text, .. } => text,
        }
    }

    pub fn into_text(self) -> String {
        match self {
            Self::Exempt { text }
            | Self::Refined { text, .. }
            | Self::FallbackApplied { text, .. } => text,
        }
    }

    pub const fn is_exempt(&self) -> bool {
        matches!(self, Self::Exempt { .. })
    }

    pub const fn is_refined(&self) -> bool {
        matches!(self, Self::Refined { .. })
    }

    pub const fn is_fallback(&self) -> bool {
        matches!(self, Self::FallbackApplied { .. })
    }
}

/// Central human-facing writing pipeline orchestrator.
#[derive(Clone)]
pub struct WritingPipeline {
    config: WritingPipelineConfig,
    stages: Arc<Vec<LoadedStage>>,
    harness: Arc<dyn WritingHarness>,
    concurrency_limiter: Arc<Semaphore>,
    extra_secrets: Vec<Zeroizing<String>>,
    init_error: Option<String>,
}

impl fmt::Debug for WritingPipeline {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let stage_names: Vec<&str> = self.stages.iter().map(|s| s.name.as_str()).collect();
        f.debug_struct("WritingPipeline")
            .field("enabled", &self.config.enabled)
            .field("stages", &stage_names)
            .field("per_stage_timeout", &self.config.per_stage_timeout)
            .field("total_timeout", &self.config.total_timeout)
            .field("max_retries", &self.config.max_retries)
            .field("max_concurrent_stages", &self.config.max_concurrent_stages)
            .field("fallback_tag", &self.config.fallback_tag)
            .field("init_error", &self.init_error)
            .finish()
    }
}

impl WritingPipeline {
    /// Validates `config`, loads all configured writing stages in exact order, and constructs the
    /// pipeline backed by `harness`.
    pub fn new(
        config: WritingPipelineConfig,
        harness: Arc<dyn WritingHarness>,
    ) -> Result<Self, WritingError> {
        config.validate()?;
        let stages = resolve_stages(
            &config.stages,
            &config.allowed_skill_roots,
            config.max_skill_file_bytes,
        )?;
        let permits = config.max_concurrent_stages.clamp(1, MAX_CONCURRENT_STAGES);
        Ok(Self {
            config,
            stages: Arc::new(stages),
            harness,
            concurrency_limiter: Arc::new(Semaphore::new(permits)),
            extra_secrets: Vec::new(),
            init_error: None,
        })
    }

    /// Constructs a [`WritingPipeline`] that never fails construction: if `config` validation or
    /// skill-file loading fails, sanitizes `fallback_tag` to a valid non-empty value, records the
    /// error, and fails open on every human-facing request while keeping `AgentOnly` strictly
    /// exempt.
    pub fn from_config_fail_open(
        mut config: WritingPipelineConfig,
        harness: Arc<dyn WritingHarness>,
    ) -> Self {
        match Self::new(config.clone(), Arc::clone(&harness)) {
            Ok(pipeline) => pipeline,
            Err(err) => {
                let sanitized = sanitize_with_redactor(&Redactor::new(), &err.to_string());
                tracing::warn!(
                    error = %sanitized,
                    "writing pipeline initialization failed; entering fail-open fallback mode"
                );
                config.fallback_tag = config.sanitized_fallback_tag();
                config.max_concurrent_stages =
                    config.max_concurrent_stages.clamp(1, MAX_CONCURRENT_STAGES);
                let permits = config.max_concurrent_stages;
                Self {
                    config,
                    stages: Arc::new(Vec::new()),
                    harness,
                    concurrency_limiter: Arc::new(Semaphore::new(permits)),
                    extra_secrets: Vec::new(),
                    init_error: Some(sanitized),
                }
            }
        }
    }

    /// Constructs a fail-open pipeline that preserves a sanitized initialization error reason
    /// (rather than masking it as unconfigured or empty stages).
    pub fn from_init_error(
        mut config: WritingPipelineConfig,
        init_error: impl Into<String>,
    ) -> Self {
        let sanitized = sanitize_with_redactor(&Redactor::new(), &init_error.into());
        config.fallback_tag = config.sanitized_fallback_tag();
        config.max_concurrent_stages = config.max_concurrent_stages.clamp(1, MAX_CONCURRENT_STAGES);
        let permits = config.max_concurrent_stages;
        Self {
            config,
            stages: Arc::new(Vec::new()),
            harness: Arc::new(NoopWritingHarness::unconfigured()),
            concurrency_limiter: Arc::new(Semaphore::new(permits)),
            extra_secrets: Vec::new(),
            init_error: Some(sanitized),
        }
    }

    /// Constructs an unconfigured pipeline that always fails open with the configured fallback tag
    /// on human-facing messages and returns `Exempt` on `AgentOnly` messages.
    pub fn unconfigured(config: WritingPipelineConfig) -> Self {
        Self::from_config_fail_open(config, Arc::new(NoopWritingHarness::unconfigured()))
    }

    /// Redacts secrets from auxiliary human-facing fields (such as explicit Decision Inbox card
    /// titles) using both built-in detectors and any pipeline-wide extra secrets.
    pub fn redact_text(&self, input: &str) -> String {
        let redactor = self.build_redactor(&[]);
        let redaction = redactor.redact_str(input);
        redaction
            .redacted_str()
            .map(str::to_string)
            .unwrap_or_else(|_| String::from_utf8_lossy(&redaction.redacted_bytes).into_owned())
    }

    /// Registers pipeline-wide extra secrets that are always scrubbed before calling any harness.
    pub fn with_extra_secrets<I, S>(mut self, secrets: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.extra_secrets = secrets
            .into_iter()
            .map(|s| Zeroizing::new(s.into()))
            .collect();
        self
    }

    pub fn config(&self) -> &WritingPipelineConfig {
        &self.config
    }

    pub fn stage_names(&self) -> Vec<&str> {
        self.stages.iter().map(|s| s.name.as_str()).collect()
    }

    /// Returns the sanitized initialization error if the pipeline entered fail-open fallback mode
    /// during startup, or `None` when healthy.
    pub fn init_error(&self) -> Option<&str> {
        self.init_error.as_deref()
    }

    /// Processes a writing request according to strict audience routing, secret redaction,
    /// ordered stage chaining, structural validation, bounded concurrency & retries, and
    /// fail-open fallback.
    pub async fn process(&self, req: WritingRequest) -> PipelineOutcome {
        // 1. Strict audience boundary: internal/agent-only messages NEVER touch the harness.
        let Some(channel) = req.audience.human_channel() else {
            return PipelineOutcome::Exempt { text: req.text };
        };

        // 2. Mandatory pre-harness secret redaction so secrets NEVER leave the server.
        let redactor = self.build_redactor(&req.extra_secrets);
        let redaction = redactor.redact_str(&req.text);
        let redaction_count = redaction.redaction_count;
        let safe_original = redaction
            .redacted_str()
            .map(str::to_string)
            .unwrap_or_else(|_| String::from_utf8_lossy(&redaction.redacted_bytes).into_owned());

        // 3. Fast fail-open checks (disabled, init failure, empty stage chain, oversized input).
        if !self.config.enabled {
            return self.fail_open(
                &safe_original,
                None,
                "writing pipeline is disabled".to_string(),
                Vec::new(),
                redaction_count,
                Vec::new(),
            );
        }
        if let Some(ref init_err) = self.init_error {
            return self.fail_open(
                &safe_original,
                None,
                format!("writing pipeline unavailable: {init_err}"),
                Vec::new(),
                redaction_count,
                Vec::new(),
            );
        }
        if self.stages.is_empty() {
            return self.fail_open(
                &safe_original,
                None,
                "no writing stages configured".to_string(),
                Vec::new(),
                redaction_count,
                Vec::new(),
            );
        }
        if safe_original.len() > self.config.max_input_bytes {
            return self.fail_open(
                &safe_original,
                None,
                format!(
                    "input size {} bytes exceeds max_input_bytes ({})",
                    safe_original.len(),
                    self.config.max_input_bytes
                ),
                Vec::new(),
                redaction_count,
                Vec::new(),
            );
        }

        // 4. Capture structural invariants (fenced code blocks, URLs, ticket/PR/IDs, mentions).
        let snapshot = StructuralSnapshot::capture(&safe_original);
        let effective_total_timeout = match req.timeout_override {
            Some(limit) if !limit.is_zero() => self.config.total_timeout.min(limit),
            _ => self.config.total_timeout,
        };
        let Some(deadline) = Instant::now().checked_add(effective_total_timeout) else {
            return self.fail_open(
                &safe_original,
                None,
                "writing pipeline deadline overflowed monotonic clock".to_string(),
                Vec::new(),
                redaction_count,
                Vec::new(),
            );
        };
        let total_stages = self.stages.len();

        let mut current_text = safe_original;
        let mut stages_applied = Vec::with_capacity(total_stages);
        let mut trace = Vec::with_capacity(total_stages);
        let mut last_optional_failure: Option<(String, String)> = None;

        // 5. Execute configured stages sequentially (`stage_1 -> stage_2 -> ...`).
        for (stage_index, stage) in self.stages.iter().enumerate() {
            let stage_started = Instant::now();
            let mut attempts = 0usize;
            let mut last_error: Option<String> = None;
            let mut stage_output: Option<String> = None;

            for attempt in 0..=self.config.max_retries {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    last_error = Some(format!(
                        "total writing pipeline timeout ({effective_total_timeout:?}) exhausted before stage `{}`",
                        stage.name
                    ));
                    break;
                }

                attempts += 1;
                let attempt_timeout = self.config.per_stage_timeout.min(remaining);
                // Capture the per-attempt deadline BEFORE waiting on the semaphore so semaphore
                // contention cannot nearly double `per_stage_timeout`.
                let attempt_deadline = Instant::now()
                    .checked_add(attempt_timeout)
                    .unwrap_or(deadline)
                    .min(deadline);

                // Gate harness execution behind a bounded `OwnedSemaphorePermit` whose lifetime is
                // bound to the completion of the harness + teardown task so timed-out requests
                // cannot release capacity early while an ACP subprocess group is still tearing down.
                let permit = match tokio::time::timeout(
                    attempt_timeout,
                    Arc::clone(&self.concurrency_limiter).acquire_owned(),
                )
                .await
                {
                    Ok(Ok(permit)) => permit,
                    Ok(Err(_closed)) => {
                        last_error = Some(format!(
                            "writing pipeline concurrency limiter closed before stage `{}`",
                            stage.name
                        ));
                        break;
                    }
                    Err(_) => {
                        last_error = Some(format!(
                            "writing pipeline concurrency limit ({}) saturated for stage `{}`",
                            self.config.max_concurrent_stages, stage.name
                        ));
                        break;
                    }
                };

                let exec_timeout = attempt_deadline.saturating_duration_since(Instant::now());
                if exec_timeout.is_zero() {
                    drop(permit);
                    last_error = Some(format!(
                        "stage `{}` timed out waiting for concurrency permit",
                        stage.name
                    ));
                    break;
                }
                let cancel_flag = Arc::new(AtomicBool::new(false));

                let stage_req = StageRefineRequest {
                    stage_name: stage.name.clone(),
                    stage_index,
                    total_stages,
                    instructions: stage.instructions.clone(),
                    input_text: current_text.clone(),
                    channel,
                    attribution: req.attribution.clone(),
                    timeout: exec_timeout,
                    cancel_flag: Arc::clone(&cancel_flag),
                };

                let harness = Arc::clone(&self.harness);
                let (result_tx, result_rx) = oneshot::channel();
                tokio::spawn(async move {
                    let _permit = permit;
                    let res = harness.refine_stage(stage_req).await;
                    let _ = result_tx.send(res);
                });

                // Trip `cancel_flag` if the caller drops `WritingPipeline::process(...)` or the
                // timeout fires, while `_permit` remains held until the harness teardown finishes.
                let mut cancel_guard = CancelFlagOnDrop::new(Arc::clone(&cancel_flag));
                let attempt_result = tokio::time::timeout(exec_timeout, result_rx).await;
                if attempt_result.is_ok() {
                    cancel_guard.disarm();
                }
                drop(cancel_guard);

                let (err_msg, retryable) = match attempt_result {
                    Ok(Ok(Ok(response))) => {
                        // Defense-in-depth redaction on stage output before structural validation.
                        let out_redaction = redactor.redact_str(&response.refined_text);
                        let safe_candidate = out_redaction
                            .redacted_str()
                            .map(str::to_string)
                            .unwrap_or_else(|_| {
                                String::from_utf8_lossy(&out_redaction.redacted_bytes).into_owned()
                            });

                        match snapshot.validate_output(
                            &safe_candidate,
                            self.config.max_input_bytes,
                            req.max_output_bytes,
                        ) {
                            Ok(valid) => {
                                stage_output = Some(valid);
                                break;
                            }
                            Err(val_err) => (
                                sanitize_with_redactor(&redactor, &val_err.to_string()),
                                true,
                            ),
                        }
                    }
                    Ok(Ok(Err(harness_err))) => {
                        let retryable = harness_err.is_retryable();
                        let clean = sanitize_with_redactor(&redactor, &harness_err.to_string());
                        (clean, retryable)
                    }
                    Ok(Err(_channel_closed)) => (
                        format!(
                            "stage `{}` supervisor task terminated unexpectedly",
                            stage.name
                        ),
                        true,
                    ),
                    Err(_) => (
                        format!("stage `{}` timed out after {:?}", stage.name, exec_timeout),
                        true,
                    ),
                };

                last_error = Some(err_msg);

                if !retryable || attempt >= self.config.max_retries {
                    break;
                }

                let remaining_after = deadline.saturating_duration_since(Instant::now());
                let min_needed = self
                    .config
                    .retry_backoff
                    .saturating_add(MIN_RETRY_ATTEMPT_BUDGET);
                if remaining_after <= min_needed {
                    break;
                }
                if !self.config.retry_backoff.is_zero() {
                    tokio::time::sleep(self.config.retry_backoff).await;
                }
            }

            let stage_elapsed = stage_started.elapsed();
            if let Some(refined) = stage_output {
                current_text = refined;
                stages_applied.push(stage.name.clone());
                trace.push(StageExecutionRecord {
                    stage_name: stage.name.clone(),
                    attempts,
                    elapsed: stage_elapsed,
                    status: StageExecutionStatus::Succeeded,
                });
            } else {
                let reason = last_error
                    .unwrap_or_else(|| format!("stage `{}` failed without detail", stage.name));
                if stage.required {
                    tracing::warn!(
                        stage = %stage.name,
                        channel = channel.as_str(),
                        attempts,
                        error = %reason,
                        "required writing pipeline stage failed; failing open with fallback tag"
                    );
                    trace.push(StageExecutionRecord {
                        stage_name: stage.name.clone(),
                        attempts,
                        elapsed: stage_elapsed,
                        status: StageExecutionStatus::Failed {
                            reason: reason.clone(),
                        },
                    });
                    return self.fail_open(
                        &current_text,
                        Some(stage.name.clone()),
                        reason,
                        stages_applied,
                        redaction_count,
                        trace,
                    );
                }

                tracing::warn!(
                    stage = %stage.name,
                    channel = channel.as_str(),
                    attempts,
                    error = %reason,
                    "optional writing pipeline stage failed; skipping stage"
                );
                last_optional_failure = Some((stage.name.clone(), reason.clone()));
                trace.push(StageExecutionRecord {
                    stage_name: stage.name.clone(),
                    attempts,
                    elapsed: stage_elapsed,
                    status: StageExecutionStatus::SkippedOptional { reason },
                });
            }
        }

        // If every configured stage was optional and none succeeded, still surface visible fallback.
        if stages_applied.is_empty() {
            let (failed_stage, reason) = last_optional_failure
                .map(|(s, r)| (Some(s), r))
                .unwrap_or_else(|| (None, "no writing stages completed".to_string()));
            return self.fail_open(
                &current_text,
                failed_stage,
                reason,
                stages_applied,
                redaction_count,
                trace,
            );
        }

        PipelineOutcome::Refined {
            text: current_text,
            stages_applied,
            redaction_count,
            trace,
        }
    }

    fn build_redactor(&self, req_extra_secrets: &[Zeroizing<String>]) -> Redactor {
        let mut redactor = Redactor::new();
        for secret in &self.extra_secrets {
            redactor.push_extra_secret(secret.as_str());
        }
        for secret in req_extra_secrets {
            redactor.push_extra_secret(secret.as_str());
        }
        redactor
    }

    fn fail_open(
        &self,
        safe_text: &str,
        failed_stage: Option<String>,
        reason: String,
        stages_applied: Vec<String>,
        redaction_count: usize,
        trace: Vec<StageExecutionRecord>,
    ) -> PipelineOutcome {
        let safe_tag = self.config.sanitized_fallback_tag();
        let (tagged, tag_appended) = append_fallback_tag(safe_text, &safe_tag);
        PipelineOutcome::FallbackApplied {
            text: tagged,
            failed_stage,
            reason,
            tag_appended,
            stages_applied,
            redaction_count,
            trace,
        }
    }
}

fn sanitize_with_redactor(redactor: &Redactor, raw: &str) -> String {
    let result = redactor.redact_str(raw);
    result
        .redacted_str()
        .unwrap_or("[redaction unavailable]")
        .chars()
        .take(384)
        .collect()
}
