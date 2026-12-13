//! Central human-facing writing pipeline for Dispatch.
//!
//! All human-facing prose emitted by Dispatch — Decision Inbox cards, human-involved Linear
//! comments, and owner notifications — can pass through an ordered, operator-configured chain
//! of writing refinement stages before delivery. Internal agent-to-agent consultations, worker
//! progress telemetry, and automated logs (`AudienceScope::AgentOnly`) are strictly exempt and
//! pass through verbatim with zero harness calls.
//!
//! # Generic Stage Chain & Upstream Skill Files
//!
//! Dispatch intentionally does **not** embed third-party copyrighted skill prompts or personal
//! voice profiles in this repository. Instead, operators plug in standard Markdown `SKILL.md`
//! skill files (or inline stage instructions) in exact execution order via configuration or
//! environment variables.
//!
//! For example, an operator can assemble a three-stage chain such as
//! `unslop -> unbot -> owner-voice` by referencing:
//!
//! 1. An upstream prose-cleanup skill file such as `skills/unslop/SKILL.md` from
//!    `backnotprop/pstack`,
//! 2. A structural/rhythm de-robotization skill file (`unbot/SKILL.md`), and
//! 3. An optional operator-supplied style or voice skill file (`owner-voice/SKILL.md`).
//!
//! ## Example Environment Configuration
//!
//! ```text
//! DISPATCH_WRITING_ENABLED=true
//! DISPATCH_WRITING_SKILL_ROOTS=/etc/dispatch/skills
//! DISPATCH_WRITING_STAGES=unslop=/etc/dispatch/skills/unslop/SKILL.md,unbot=/etc/dispatch/skills/unbot/SKILL.md,owner-voice?=/etc/dispatch/skills/owner-voice/SKILL.md
//! DISPATCH_WRITING_PER_STAGE_TIMEOUT_MS=15000
//! DISPATCH_WRITING_TOTAL_TIMEOUT_MS=30000
//! DISPATCH_WRITING_MAX_RETRIES=1
//! DISPATCH_WRITING_FALLBACK_TAG=[unrefined]
//! DISPATCH_WRITING_ACP_BIN=agy
//! DISPATCH_WRITING_ACP_ARGS=acp,--stdio
//! # Optional: set to true when the local ACP CLI stores auth credentials under HOME/XDG_CONFIG_HOME.
//! # Security trade-off: defaults to false (isolated 0700 temp HOME/XDG dirs); enabling exposes
//! # host user-home config to the writing subprocess.
//! # DISPATCH_WRITING_ACP_INHERIT_HOME=true
//! ```
//!
//! Append `?` to a stage name (for example `owner-voice?=...`) to mark that stage as optional
//! (`required = false`). Alternatively, set `DISPATCH_WRITING_SKILL_DIRS=/etc/dispatch/skills`
//! and `DISPATCH_WRITING_STAGES=unslop,unbot,owner-voice?` so each stage resolves
//! `<dir>/<name>/SKILL.md` or `<dir>/<name>.md` automatically.
//!
//! # Safety & Fail-Open Guarantees
//!
//! - **Pre-harness secret redaction:** Every human-facing payload is scrubbed with
//!   [`crate::storage::Redactor`] *before* any prompt leaves the server.
//! - **Attribution & structural preservation:** The pipeline rewrites only prose body text and
//!   never strips, alters, or forges agent identity (`AgentId`, Linear `actor=app` identity),
//!   fenced code blocks, URLs, or ticket/PR/entity references.
//! - **Bounded retries + fail-open:** On transient harness errors or timeouts, the pipeline
//!   performs a brief bounded retry within `total_timeout`. If the harness is unconfigured,
//!   disabled, unreachable, timed out, refuses, or mangles required structure, the pipeline fails
//!   open with the last valid redacted text plus a visible `fallback_tag` (never double-appended)
//!   so urgent Decision Inbox escalations are never blocked.

pub mod config;
pub mod harness;
pub mod pipeline;
pub mod policy;
pub mod stages;

use thiserror::Error;

pub use config::{
    AcpHarnessConfig, DEFAULT_ACP_ARGS, DEFAULT_ACP_BINARY, DEFAULT_ACP_CANCEL_GRACE,
    DEFAULT_ACP_HANDSHAKE_TIMEOUT, DEFAULT_DECISION_CARD_WRITING_TIMEOUT, DEFAULT_FALLBACK_TAG,
    DEFAULT_MAX_CONCURRENT_STAGES, DEFAULT_MAX_INPUT_BYTES, DEFAULT_MAX_RETRIES,
    DEFAULT_MAX_SKILL_FILE_BYTES, DEFAULT_PER_STAGE_TIMEOUT, DEFAULT_RETRY_BACKOFF,
    DEFAULT_STAGE_NAMES, DEFAULT_TOTAL_TIMEOUT, MAX_ACP_CANCEL_GRACE, MAX_ACP_HANDSHAKE_TIMEOUT,
    MAX_CONCURRENT_STAGES, MAX_PER_STAGE_TIMEOUT, MAX_RETRY_BACKOFF, MAX_SKILL_FILE_BYTES,
    MAX_TOTAL_TIMEOUT, WritingPipelineConfig,
};
pub use harness::{
    AcpWritingHarness, MockWritingHarness, NoopWritingHarness, StageRefineRequest,
    StageRefineResponse, WritingHarness, WritingHarnessError,
};
pub use pipeline::{
    PipelineOutcome, StageExecutionRecord, StageExecutionStatus, WritingPipeline, WritingRequest,
};
pub use policy::{
    AttributionContext, AudienceScope, HumanChannel, OutputValidationError, StructuralSnapshot,
    append_fallback_tag,
};
pub use stages::{
    LoadedStage, StageOrigin, StageSource, WritingStage, default_stage_chain_from_skill_dirs,
    load_skill_file, load_stage_instructions, resolve_stages,
};

/// Errors produced when configuring or loading the central writing pipeline.
#[derive(Debug, Error)]
pub enum WritingError {
    #[error("invalid writing pipeline configuration for `{field}`: {reason}")]
    InvalidConfig { field: &'static str, reason: String },

    #[error("failed to load writing stage `{stage}`: {reason}")]
    StageLoad { stage: String, reason: String },

    #[error("skill file `{path}` rejected: {reason}")]
    SkillFileRejected { path: String, reason: String },

    #[error("skill file `{path}` was not found")]
    SkillFileNotFound { path: String },
}
