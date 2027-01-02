//! Configuration and environment loader for the central human-facing writing pipeline.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::WritingError;
use super::stages::{
    DEFAULT_GENERIC_STAGE_NAMES, StageSource, WritingStage, default_stage_chain_from_skill_dirs,
};

/// Default generic stage names when skill search directories are provided without an explicit
/// `DISPATCH_WRITING_STAGES` list.
pub const DEFAULT_STAGE_NAMES: &[&str] = DEFAULT_GENERIC_STAGE_NAMES;
/// Default maximum bytes read from any `SKILL.md` file (128 KiB).
pub const DEFAULT_MAX_SKILL_FILE_BYTES: usize = 128 * 1024;
/// Default per-stage harness timeout (15 seconds).
pub const DEFAULT_PER_STAGE_TIMEOUT: Duration = Duration::from_secs(15);
/// Default total end-to-end budget across all stages and retries (30 seconds).
pub const DEFAULT_TOTAL_TIMEOUT: Duration = Duration::from_secs(30);
/// Default synchronous timeout budget for Decision Inbox escalations (15 seconds: enough headroom
/// for multi-stage ACP refinement while staying well below standard HTTP client timeouts).
pub const DEFAULT_DECISION_CARD_WRITING_TIMEOUT: Duration = Duration::from_secs(15);
/// Default brief retry count per stage on transient harness failure/timeout.
pub const DEFAULT_MAX_RETRIES: usize = 1;
/// Default bounded retry backoff between attempts.
pub const DEFAULT_RETRY_BACKOFF: Duration = Duration::from_millis(150);
/// Default maximum input payload size accepted for writing refinement (32 KiB).
pub const DEFAULT_MAX_INPUT_BYTES: usize = 32 * 1024;
/// Default maximum concurrent writing stage executions across the pipeline.
pub const DEFAULT_MAX_CONCURRENT_STAGES: usize = 4;
/// Default visible marker appended when the pipeline fails open.
pub const DEFAULT_FALLBACK_TAG: &str = "[unrefined]";
/// Default local ACP binary for [`super::AcpWritingHarness`].
pub const DEFAULT_ACP_BINARY: &str = "agy";
/// Default CLI arguments passed to the ACP binary.
pub const DEFAULT_ACP_ARGS: &[&str] = &["acp", "--stdio"];
/// Default timeout for ACP `initialize` + `session/new` handshake (10 seconds for cold CLI startup).
pub const DEFAULT_ACP_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Default grace window after sending ACP `session/cancel` before process-group termination.
pub const DEFAULT_ACP_CANCEL_GRACE: Duration = Duration::from_millis(200);

/// Upper ceiling for `per_stage_timeout` (2 minutes).
pub const MAX_PER_STAGE_TIMEOUT: Duration = Duration::from_secs(120);
/// Upper ceiling for `total_timeout` (5 minutes).
pub const MAX_TOTAL_TIMEOUT: Duration = Duration::from_secs(300);
/// Upper ceiling for `retry_backoff` (10 seconds).
pub const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(10);
/// Upper ceiling for ACP `handshake_timeout` (30 seconds).
pub const MAX_ACP_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);
/// Upper ceiling for ACP `cancel_grace` (5 seconds).
pub const MAX_ACP_CANCEL_GRACE: Duration = Duration::from_secs(5);

/// Hard upper ceiling on configured `max_retries` so misconfiguration cannot stall escalations.
const MAX_ALLOWED_RETRIES: usize = 5;
/// Hard upper ceiling on `max_input_bytes` (256 KiB).
const MAX_ALLOWED_INPUT_BYTES: usize = 256 * 1024;
/// Hard upper ceiling on `max_skill_file_bytes` (1 MiB).
pub const MAX_SKILL_FILE_BYTES: usize = 1024 * 1024;
/// Hard upper ceiling on `max_concurrent_stages`.
pub const MAX_CONCURRENT_STAGES: usize = 64;

/// Configuration for the local ACP stdio writing harness (`agy acp --stdio`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcpHarnessConfig {
    pub binary: String,
    pub args: Vec<String>,
    /// Optional explicit working directory. When `None` (the recommended default), each stage runs
    /// inside a fresh, empty `0700` temporary directory that is deleted on teardown — never the
    /// server's own working directory.
    pub working_directory: Option<PathBuf>,
    /// When `false` (default), `HOME`, `XDG_CONFIG_HOME`, `XDG_CACHE_HOME`, and `TMPDIR` are
    /// pointed at isolated `0700` subdirectories inside the ephemeral sandbox temp dir rather than
    /// inherited from the host user. Set `true` only if the configured ACP binary requires reading
    /// local user auth config under `HOME`/`XDG_*`.
    #[serde(default)]
    pub inherit_user_home: bool,
    /// Optional persistent Dispatch-owned isolated home directory (created with `0700` permissions)
    /// used for `HOME`, `XDG_CONFIG_HOME`, and `XDG_CACHE_HOME` when `inherit_user_home` is
    /// `false`. Allows Dispatch-managed CLI logins (such as `agy login --no-browser`) and ACP
    /// sessions to share persistent auth state without colliding with other host tools.
    #[serde(default)]
    pub isolated_home_dir: Option<PathBuf>,
    /// Additional non-secret environment variable names explicitly permitted past `env_clear()`.
    /// Secret-looking keys (`*TOKEN*`, `*SECRET*`, `*KEY*`, `*PASSWORD*`, etc.) are always blocked.
    pub extra_env_allowlist: Vec<String>,
    pub handshake_timeout: Duration,
    pub cancel_grace: Duration,
}

impl Default for AcpHarnessConfig {
    fn default() -> Self {
        Self {
            binary: DEFAULT_ACP_BINARY.to_string(),
            args: DEFAULT_ACP_ARGS.iter().map(|s| (*s).to_string()).collect(),
            working_directory: None,
            inherit_user_home: false,
            isolated_home_dir: None,
            extra_env_allowlist: Vec::new(),
            handshake_timeout: DEFAULT_ACP_HANDSHAKE_TIMEOUT,
            cancel_grace: DEFAULT_ACP_CANCEL_GRACE,
        }
    }
}

impl AcpHarnessConfig {
    pub fn validate(&self) -> Result<(), WritingError> {
        self.validate_with_max_handshake_timeout(MAX_ACP_HANDSHAKE_TIMEOUT)
    }

    pub fn validate_with_max_handshake_timeout(
        &self,
        max_handshake_timeout: Duration,
    ) -> Result<(), WritingError> {
        if self.binary.trim().is_empty() {
            return Err(WritingError::InvalidConfig {
                field: "acp.binary",
                reason: "ACP binary must not be empty".to_string(),
            });
        }
        if self.handshake_timeout.is_zero() || self.handshake_timeout > max_handshake_timeout {
            return Err(WritingError::InvalidConfig {
                field: "acp.handshake_timeout",
                reason: format!(
                    "ACP handshake_timeout must be between 1ms and {:?}",
                    max_handshake_timeout
                ),
            });
        }
        if self.cancel_grace > MAX_ACP_CANCEL_GRACE {
            return Err(WritingError::InvalidConfig {
                field: "acp.cancel_grace",
                reason: format!(
                    "ACP cancel_grace must not exceed {:?}",
                    MAX_ACP_CANCEL_GRACE
                ),
            });
        }
        if let Some(ref isolated_dir) = self.isolated_home_dir {
            let raw = isolated_dir.to_string_lossy();
            if raw.trim().is_empty()
                || raw.bytes().any(|b| b.is_ascii_control())
                || isolated_dir.parent().is_none()
                || isolated_dir
                    .components()
                    .any(|c| matches!(c, std::path::Component::ParentDir))
            {
                return Err(WritingError::InvalidConfig {
                    field: "acp.isolated_home_dir",
                    reason: "ACP isolated_home_dir must be a non-root path without `..` or control chars"
                        .to_string(),
                });
            }
        }
        Ok(())
    }
}

/// Complete configuration for [`super::WritingPipeline`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WritingPipelineConfig {
    /// Master switch. When `false`, human-facing requests fail open immediately with `fallback_tag`
    /// and zero harness invocations (while `AudienceScope::AgentOnly` remains `Exempt`).
    pub enabled: bool,
    /// Ordered writing stages executed sequentially (`stage_1 -> stage_2 -> ...`).
    pub stages: Vec<WritingStage>,
    /// Allowlist of root directories confining `StageSource::SkillFile` paths. Required whenever
    /// any stage loads a skill file from disk.
    pub allowed_skill_roots: Vec<PathBuf>,
    /// Maximum byte size allowed when reading a `SKILL.md` file from disk.
    pub max_skill_file_bytes: usize,
    /// Maximum duration allowed for a single stage attempt.
    pub per_stage_timeout: Duration,
    /// Hard total wall-clock budget across all stages and retries.
    pub total_timeout: Duration,
    /// Bounded synchronous wall-clock budget for urgent Decision Inbox escalations (clamped to
    /// `<= total_timeout`). Configurable via `DISPATCH_WRITING_DECISION_CARD_TIMEOUT_MS` /
    /// `DISPATCH_WRITING_DECISION_CARD_TIMEOUT_SECS`.
    #[serde(default = "default_decision_card_timeout")]
    pub decision_card_timeout: Duration,
    /// Brief bounded retries per stage on transient harness failures or timeouts.
    pub max_retries: usize,
    /// Bounded backoff delay before retrying a failed stage attempt.
    pub retry_backoff: Duration,
    /// Maximum UTF-8 byte length of human-facing prose accepted by the pipeline.
    pub max_input_bytes: usize,
    /// Maximum concurrent harness stage executions permitted simultaneously.
    #[serde(default = "default_max_concurrent_stages")]
    pub max_concurrent_stages: usize,
    /// Visible marker appended when the pipeline fails open (for example `"[unrefined]"`).
    pub fallback_tag: String,
    /// Subprocess settings for [`super::AcpWritingHarness`].
    pub acp: AcpHarnessConfig,
}

const fn default_max_concurrent_stages() -> usize {
    DEFAULT_MAX_CONCURRENT_STAGES
}

const fn default_decision_card_timeout() -> Duration {
    DEFAULT_DECISION_CARD_WRITING_TIMEOUT
}

impl Default for WritingPipelineConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            stages: Vec::new(),
            allowed_skill_roots: Vec::new(),
            max_skill_file_bytes: DEFAULT_MAX_SKILL_FILE_BYTES,
            per_stage_timeout: DEFAULT_PER_STAGE_TIMEOUT,
            total_timeout: DEFAULT_TOTAL_TIMEOUT,
            decision_card_timeout: DEFAULT_DECISION_CARD_WRITING_TIMEOUT,
            max_retries: DEFAULT_MAX_RETRIES,
            retry_backoff: DEFAULT_RETRY_BACKOFF,
            max_input_bytes: DEFAULT_MAX_INPUT_BYTES,
            max_concurrent_stages: DEFAULT_MAX_CONCURRENT_STAGES,
            fallback_tag: DEFAULT_FALLBACK_TAG.to_string(),
            acp: AcpHarnessConfig::default(),
        }
    }
}

impl WritingPipelineConfig {
    /// Creates an enabled configuration with an explicit ordered stage chain.
    pub fn with_stages(stages: Vec<WritingStage>) -> Self {
        Self {
            enabled: true,
            stages,
            ..Self::default()
        }
    }

    /// Loads configuration from process environment variables.
    pub fn from_env() -> Result<Self, WritingError> {
        let map: HashMap<String, String> = std::env::vars().collect();
        Self::from_map(&map)
    }

    /// Loads configuration deterministically from a key/value environment map.
    ///
    /// Supported environment variables:
    /// - `DISPATCH_WRITING_ENABLED` (`true`/`false`; defaults to `false` when unset so unconfigured
    ///   deployments do not attempt to launch external binaries)
    /// - `DISPATCH_WRITING_STAGES_JSON`: JSON array of [`WritingStage`] entries
    /// - `DISPATCH_WRITING_STAGES`: comma-separated stage specifications in order, supporting either
    ///   `<name>=<path>` / `<name>?=<path>` or `<name>` / `<name>?` resolved against
    ///   `DISPATCH_WRITING_SKILL_DIRS`
    /// - `DISPATCH_WRITING_SKILL_DIRS`: comma-separated search directories for resolving named
    ///   stages (`<dir>/<name>/SKILL.md` or `<dir>/<name>.md`)
    /// - `DISPATCH_WRITING_SKILL_ROOTS`: comma-separated allowed root directories confining skill
    ///   file loading (defaults to `DISPATCH_WRITING_SKILL_DIRS` when unset and skill dirs are set)
    /// - `DISPATCH_WRITING_MAX_SKILL_FILE_BYTES`
    /// - `DISPATCH_WRITING_PER_STAGE_TIMEOUT_MS` (or `DISPATCH_WRITING_PER_STAGE_TIMEOUT_SECS`)
    /// - `DISPATCH_WRITING_TOTAL_TIMEOUT_MS` (or `DISPATCH_WRITING_TOTAL_TIMEOUT_SECS`)
    /// - `DISPATCH_WRITING_DECISION_CARD_TIMEOUT_MS` (or `DISPATCH_WRITING_DECISION_CARD_TIMEOUT_SECS`)
    /// - `DISPATCH_WRITING_MAX_RETRIES`
    /// - `DISPATCH_WRITING_RETRY_BACKOFF_MS`
    /// - `DISPATCH_WRITING_MAX_INPUT_BYTES`
    /// - `DISPATCH_WRITING_MAX_CONCURRENT_STAGES`
    /// - `DISPATCH_WRITING_FALLBACK_TAG`
    /// - `DISPATCH_WRITING_ACP_BIN`
    /// - `DISPATCH_WRITING_ACP_ARGS` (comma-separated)
    /// - `DISPATCH_WRITING_ACP_CWD`
    /// - `DISPATCH_WRITING_ACP_INHERIT_HOME` (`true`/`false`, default `false`)
    /// - `DISPATCH_WRITING_ACP_ISOLATED_HOME_DIR`
    /// - `DISPATCH_WRITING_ACP_HANDSHAKE_TIMEOUT_MS`
    /// - `DISPATCH_WRITING_ACP_CANCEL_GRACE_MS`
    pub fn from_map(env: &HashMap<String, String>) -> Result<Self, WritingError> {
        let mut cfg = Self {
            enabled: false,
            ..Self::default()
        };

        if let Some(raw) = non_empty_env(env, "DISPATCH_WRITING_ENABLED") {
            cfg.enabled = parse_bool("DISPATCH_WRITING_ENABLED", raw)?;
        }

        let skill_dirs = parse_path_list(non_empty_env(env, "DISPATCH_WRITING_SKILL_DIRS"));
        let explicit_roots = parse_path_list(non_empty_env(env, "DISPATCH_WRITING_SKILL_ROOTS"));
        cfg.allowed_skill_roots = if !explicit_roots.is_empty() {
            explicit_roots
        } else {
            skill_dirs.clone()
        };

        if let Some(raw_json) = non_empty_env(env, "DISPATCH_WRITING_STAGES_JSON") {
            cfg.stages =
                serde_json::from_str(raw_json).map_err(|err| WritingError::InvalidConfig {
                    field: "DISPATCH_WRITING_STAGES_JSON",
                    reason: format!("invalid JSON stage list: {err}"),
                })?;
        } else if let Some(raw_stages) = non_empty_env(env, "DISPATCH_WRITING_STAGES") {
            cfg.stages = parse_stages_spec(raw_stages, &skill_dirs)?;
        } else if !skill_dirs.is_empty() {
            cfg.stages = default_stage_chain_from_skill_dirs(DEFAULT_STAGE_NAMES, &skill_dirs)?;
        }

        if let Some(raw) = non_empty_env(env, "DISPATCH_WRITING_MAX_SKILL_FILE_BYTES") {
            cfg.max_skill_file_bytes = parse_usize("DISPATCH_WRITING_MAX_SKILL_FILE_BYTES", raw)?;
        }
        if let Some(dur) = parse_duration_env(
            env,
            "DISPATCH_WRITING_PER_STAGE_TIMEOUT_MS",
            "DISPATCH_WRITING_PER_STAGE_TIMEOUT_SECS",
        )? {
            cfg.per_stage_timeout = dur;
        }
        if let Some(dur) = parse_duration_env(
            env,
            "DISPATCH_WRITING_TOTAL_TIMEOUT_MS",
            "DISPATCH_WRITING_TOTAL_TIMEOUT_SECS",
        )? {
            cfg.total_timeout = dur;
        }
        if let Some(dur) = parse_duration_env(
            env,
            "DISPATCH_WRITING_DECISION_CARD_TIMEOUT_MS",
            "DISPATCH_WRITING_DECISION_CARD_TIMEOUT_SECS",
        )? {
            cfg.decision_card_timeout = dur;
        }
        if let Some(raw) = non_empty_env(env, "DISPATCH_WRITING_MAX_RETRIES") {
            cfg.max_retries = parse_usize("DISPATCH_WRITING_MAX_RETRIES", raw)?;
        }
        if let Some(raw) = non_empty_env(env, "DISPATCH_WRITING_RETRY_BACKOFF_MS") {
            cfg.retry_backoff =
                Duration::from_millis(parse_u64("DISPATCH_WRITING_RETRY_BACKOFF_MS", raw)?);
        }
        if let Some(raw) = non_empty_env(env, "DISPATCH_WRITING_MAX_INPUT_BYTES") {
            cfg.max_input_bytes = parse_usize("DISPATCH_WRITING_MAX_INPUT_BYTES", raw)?;
        }
        if let Some(raw) = non_empty_env(env, "DISPATCH_WRITING_MAX_CONCURRENT_STAGES") {
            cfg.max_concurrent_stages = parse_usize("DISPATCH_WRITING_MAX_CONCURRENT_STAGES", raw)?;
        }
        if let Some(raw) = env.get("DISPATCH_WRITING_FALLBACK_TAG") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                cfg.fallback_tag = trimmed.to_string();
            }
        }
        if let Some(raw) = non_empty_env(env, "DISPATCH_WRITING_ACP_BIN") {
            cfg.acp.binary = raw.to_string();
        }
        if let Some(raw) = env.get("DISPATCH_WRITING_ACP_ARGS") {
            cfg.acp.args = raw
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect();
        }
        if let Some(raw) = non_empty_env(env, "DISPATCH_WRITING_ACP_CWD") {
            cfg.acp.working_directory = Some(PathBuf::from(raw));
        }
        if let Some(raw) = non_empty_env(env, "DISPATCH_WRITING_ACP_INHERIT_HOME") {
            cfg.acp.inherit_user_home = parse_bool("DISPATCH_WRITING_ACP_INHERIT_HOME", raw)?;
        }
        if let Some(raw) = non_empty_env(env, "DISPATCH_WRITING_ACP_ISOLATED_HOME_DIR") {
            cfg.acp.isolated_home_dir = Some(PathBuf::from(raw));
        }
        if let Some(raw) = non_empty_env(env, "DISPATCH_WRITING_ACP_HANDSHAKE_TIMEOUT_MS") {
            cfg.acp.handshake_timeout =
                Duration::from_millis(parse_u64("DISPATCH_WRITING_ACP_HANDSHAKE_TIMEOUT_MS", raw)?);
        }
        if let Some(raw) = non_empty_env(env, "DISPATCH_WRITING_ACP_CANCEL_GRACE_MS") {
            cfg.acp.cancel_grace =
                Duration::from_millis(parse_u64("DISPATCH_WRITING_ACP_CANCEL_GRACE_MS", raw)?);
        }

        cfg.validate()?;
        Ok(cfg)
    }

    /// Validates all numeric bounds, timeouts, fallback tag, ACP config, root confinement, and
    /// stage metadata.
    pub fn validate(&self) -> Result<(), WritingError> {
        if self.max_skill_file_bytes == 0 || self.max_skill_file_bytes > MAX_SKILL_FILE_BYTES {
            return Err(WritingError::InvalidConfig {
                field: "max_skill_file_bytes",
                reason: format!("must be between 1 and {MAX_SKILL_FILE_BYTES} bytes"),
            });
        }
        if self.per_stage_timeout.is_zero() || self.per_stage_timeout > MAX_PER_STAGE_TIMEOUT {
            return Err(WritingError::InvalidConfig {
                field: "per_stage_timeout",
                reason: format!("must be between 1ms and {:?}", MAX_PER_STAGE_TIMEOUT),
            });
        }
        if self.total_timeout.is_zero() || self.total_timeout > MAX_TOTAL_TIMEOUT {
            return Err(WritingError::InvalidConfig {
                field: "total_timeout",
                reason: format!("must be between 1ms and {:?}", MAX_TOTAL_TIMEOUT),
            });
        }
        if self.decision_card_timeout.is_zero() || self.decision_card_timeout > MAX_TOTAL_TIMEOUT {
            return Err(WritingError::InvalidConfig {
                field: "decision_card_timeout",
                reason: format!("must be between 1ms and {:?}", MAX_TOTAL_TIMEOUT),
            });
        }
        if self.retry_backoff > MAX_RETRY_BACKOFF {
            return Err(WritingError::InvalidConfig {
                field: "retry_backoff",
                reason: format!("must not exceed {:?}", MAX_RETRY_BACKOFF),
            });
        }
        if self.max_retries > MAX_ALLOWED_RETRIES {
            return Err(WritingError::InvalidConfig {
                field: "max_retries",
                reason: format!("must not exceed {MAX_ALLOWED_RETRIES}"),
            });
        }
        if self.max_input_bytes == 0 || self.max_input_bytes > MAX_ALLOWED_INPUT_BYTES {
            return Err(WritingError::InvalidConfig {
                field: "max_input_bytes",
                reason: format!("must be between 1 and {MAX_ALLOWED_INPUT_BYTES} bytes"),
            });
        }
        if self.max_concurrent_stages == 0 || self.max_concurrent_stages > MAX_CONCURRENT_STAGES {
            return Err(WritingError::InvalidConfig {
                field: "max_concurrent_stages",
                reason: format!("must be between 1 and {MAX_CONCURRENT_STAGES}"),
            });
        }
        if !is_valid_fallback_tag(&self.fallback_tag) {
            return Err(WritingError::InvalidConfig {
                field: "fallback_tag",
                reason: "fallback_tag must be 1..=128 chars with no control characters".to_string(),
            });
        }
        self.acp.validate()?;
        let has_skill_file = self
            .stages
            .iter()
            .any(|s| matches!(s.source, StageSource::SkillFile { .. }));
        if has_skill_file && self.allowed_skill_roots.is_empty() {
            return Err(WritingError::InvalidConfig {
                field: "allowed_skill_roots",
                reason: "allowed_skill_roots must be non-empty when any stage loads a skill file"
                    .to_string(),
            });
        }
        for stage in &self.stages {
            stage.validate_metadata()?;
        }
        Ok(())
    }

    /// Returns a sanitized copy of `fallback_tag`, falling back to [`DEFAULT_FALLBACK_TAG`] if the
    /// configured value is empty, oversized, or contains control characters.
    pub fn sanitized_fallback_tag(&self) -> String {
        let trimmed = self.fallback_tag.trim();
        if is_valid_fallback_tag(trimmed) {
            trimmed.to_string()
        } else {
            DEFAULT_FALLBACK_TAG.to_string()
        }
    }
}

pub(crate) fn is_valid_fallback_tag(raw: &str) -> bool {
    let trimmed = raw.trim();
    !trimmed.is_empty() && trimmed.len() <= 128 && !trimmed.chars().any(char::is_control)
}

fn non_empty_env<'a>(env: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    env.get(key)
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn parse_bool(field: &'static str, raw: &str) -> Result<bool, WritingError> {
    match raw.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(WritingError::InvalidConfig {
            field,
            reason: format!("expected boolean value, got `{raw}`"),
        }),
    }
}

fn parse_usize(field: &'static str, raw: &str) -> Result<usize, WritingError> {
    raw.parse::<usize>()
        .map_err(|_| WritingError::InvalidConfig {
            field,
            reason: format!("expected non-negative integer, got `{raw}`"),
        })
}

fn parse_u64(field: &'static str, raw: &str) -> Result<u64, WritingError> {
    raw.parse::<u64>().map_err(|_| WritingError::InvalidConfig {
        field,
        reason: format!("expected non-negative integer, got `{raw}`"),
    })
}

fn parse_duration_env(
    env: &HashMap<String, String>,
    ms_key: &'static str,
    secs_key: &'static str,
) -> Result<Option<Duration>, WritingError> {
    if let Some(raw_ms) = non_empty_env(env, ms_key) {
        return Ok(Some(Duration::from_millis(parse_u64(ms_key, raw_ms)?)));
    }
    if let Some(raw_secs) = non_empty_env(env, secs_key) {
        return Ok(Some(Duration::from_secs(parse_u64(secs_key, raw_secs)?)));
    }
    Ok(None)
}

fn parse_path_list(raw: Option<&str>) -> Vec<PathBuf> {
    raw.map(|s| {
        s.split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
            .map(PathBuf::from)
            .collect()
    })
    .unwrap_or_default()
}

fn parse_stages_spec(raw: &str, skill_dirs: &[PathBuf]) -> Result<Vec<WritingStage>, WritingError> {
    let mut stages = Vec::new();
    for entry in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if let Some((raw_name, raw_path)) = entry.split_once('=') {
            let trimmed_name = raw_name.trim();
            let (name, required) = if let Some(stripped) = trimmed_name.strip_suffix('?') {
                (stripped.trim(), false)
            } else {
                (trimmed_name, true)
            };
            let path = raw_path.trim();
            if name.is_empty() || path.is_empty() {
                return Err(WritingError::InvalidConfig {
                    field: "DISPATCH_WRITING_STAGES",
                    reason: format!("invalid stage entry `{entry}`; expected `<name>=<path>`"),
                });
            }
            stages.push(
                WritingStage::from_skill_file(name, PathBuf::from(path)).with_required(required),
            );
        } else {
            let mut resolved = default_stage_chain_from_skill_dirs(&[entry], skill_dirs)?;
            stages.append(&mut resolved);
        }
    }
    Ok(stages)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::writing::stages::StageSource;

    #[test]
    fn loads_ordered_stages_from_env_map_with_optional_voice_skill() {
        let dir = tempfile::tempdir().expect("tempdir");
        for name in ["unslop", "unbot", "owner-voice"] {
            let skill_dir = dir.path().join(name);
            std::fs::create_dir_all(&skill_dir).expect("mkdir");
            std::fs::write(
                skill_dir.join("SKILL.md"),
                format!("# {name}\nInstructions."),
            )
            .expect("write skill");
        }

        let mut env = HashMap::new();
        env.insert("DISPATCH_WRITING_ENABLED".into(), "true".into());
        env.insert(
            "DISPATCH_WRITING_SKILL_DIRS".into(),
            dir.path().display().to_string(),
        );
        env.insert(
            "DISPATCH_WRITING_STAGES".into(),
            "unslop,unbot,owner-voice?".into(),
        );
        env.insert(
            "DISPATCH_WRITING_PER_STAGE_TIMEOUT_MS".into(),
            "5000".into(),
        );
        env.insert("DISPATCH_WRITING_TOTAL_TIMEOUT_MS".into(), "12000".into());
        env.insert("DISPATCH_WRITING_MAX_RETRIES".into(), "2".into());
        env.insert("DISPATCH_WRITING_MAX_CONCURRENT_STAGES".into(), "3".into());
        env.insert(
            "DISPATCH_WRITING_DECISION_CARD_TIMEOUT_MS".into(),
            "9000".into(),
        );
        env.insert("DISPATCH_WRITING_ACP_ARGS".into(), "".into());
        env.insert(
            "DISPATCH_WRITING_FALLBACK_TAG".into(),
            "_[bypassed]_".into(),
        );

        let cfg = WritingPipelineConfig::from_map(&env).expect("parse env config");
        assert!(cfg.enabled);
        assert_eq!(cfg.stages.len(), 3);
        assert_eq!(cfg.stages[0].name, "unslop");
        assert!(cfg.stages[0].required);
        assert_eq!(cfg.stages[1].name, "unbot");
        assert!(cfg.stages[1].required);
        assert_eq!(cfg.stages[2].name, "owner-voice");
        assert!(!cfg.stages[2].required);
        assert_eq!(cfg.per_stage_timeout, Duration::from_secs(5));
        assert_eq!(cfg.total_timeout, Duration::from_secs(12));
        assert_eq!(cfg.decision_card_timeout, Duration::from_secs(9));
        assert!(
            cfg.acp.args.is_empty(),
            "explicit empty DISPATCH_WRITING_ACP_ARGS must clear default args"
        );
        assert_eq!(cfg.max_retries, 2);
        assert_eq!(cfg.max_concurrent_stages, 3);
        assert_eq!(cfg.fallback_tag, "_[bypassed]_");
        assert_eq!(cfg.allowed_skill_roots, vec![dir.path().to_path_buf()]);
        assert!(!cfg.acp.inherit_user_home);
    }

    #[test]
    fn loads_json_stages_including_inline_instructions() {
        let mut env = HashMap::new();
        env.insert("DISPATCH_WRITING_ENABLED".into(), "true".into());
        env.insert(
            "DISPATCH_WRITING_STAGES_JSON".into(),
            r#"[
                {"name":"unslop","source":{"type":"inline_instructions","instructions":"Cut filler."},"required":true},
                {"name":"unbot","source":{"type":"inline_instructions","instructions":"Use natural cadence."},"required":false}
            ]"#
            .into(),
        );

        let cfg = WritingPipelineConfig::from_map(&env).expect("parse json config");
        assert_eq!(cfg.stages.len(), 2);
        assert_eq!(cfg.stages[0].source, StageSource::inline("Cut filler."));
        assert!(cfg.stages[0].required);
        assert!(!cfg.stages[1].required);
    }

    #[test]
    fn rejects_invalid_retries_extreme_timeouts_and_unconfined_skill_files() {
        let cfg = WritingPipelineConfig {
            max_retries: 10,
            ..WritingPipelineConfig::default()
        };
        assert!(cfg.validate().is_err());

        let cfg2 = WritingPipelineConfig {
            total_timeout: Duration::ZERO,
            ..WritingPipelineConfig::default()
        };
        assert!(cfg2.validate().is_err());

        let cfg3 = WritingPipelineConfig {
            total_timeout: Duration::from_secs(u64::MAX / 2),
            ..WritingPipelineConfig::default()
        };
        assert!(cfg3.validate().is_err());

        let cfg4 = WritingPipelineConfig {
            retry_backoff: Duration::from_secs(60),
            ..WritingPipelineConfig::default()
        };
        assert!(cfg4.validate().is_err());

        let cfg5 = WritingPipelineConfig {
            stages: vec![WritingStage::from_skill_file("unslop", "/tmp/unslop.md")],
            allowed_skill_roots: vec![],
            ..WritingPipelineConfig::default()
        };
        assert!(cfg5.validate().is_err());

        let cfg6 = WritingPipelineConfig {
            max_skill_file_bytes: MAX_SKILL_FILE_BYTES + 1,
            ..WritingPipelineConfig::default()
        };
        assert!(cfg6.validate().is_err());

        assert_eq!(DEFAULT_ACP_HANDSHAKE_TIMEOUT, Duration::from_secs(10));
    }
}
