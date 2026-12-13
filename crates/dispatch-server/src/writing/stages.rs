//! Ordered stage definitions and safe Markdown `SKILL.md` file loader.
//!
//! Operators configure an ordered chain of [`WritingStage`] entries (for example
//! `unslop -> unbot -> owner-voice`) pointing at local Markdown `SKILL.md` files or inline
//! instructions. Skill file loading enforces strict filesystem hygiene:
//! - requires explicit non-empty `allowed_roots` confining every `StageSource::SkillFile`,
//! - normalizes paths consistently against matched roots and walks every relative component
//!   failing closed on any symlink or metadata error,
//! - rejects non-regular files (directories, FIFOs, sockets, devices),
//! - enforces a hard byte ceiling (`max_skill_file_bytes`) before reading into memory, and
//! - validates UTF-8 and non-empty instructional content.

use std::collections::HashSet;
use std::fs::File;
use std::io::{ErrorKind, Read as _};
use std::path::{Component, Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::WritingError;

/// Default generic stage names resolved when an operator supplies skill search directories
/// without an explicit stage list.
pub const DEFAULT_GENERIC_STAGE_NAMES: &[&str] = &["unslop", "unbot"];

/// Where a [`WritingStage`] obtains its prompt instructions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StageSource {
    /// Load Markdown instructions from a local `SKILL.md` (or `.md`) file on disk.
    SkillFile { path: PathBuf },
    /// Use inline stage instructions supplied directly in configuration or code.
    InlineInstructions { instructions: String },
}

impl StageSource {
    /// Convenience constructor for a skill file stage source.
    pub fn skill_file(path: impl Into<PathBuf>) -> Self {
        Self::SkillFile { path: path.into() }
    }

    /// Convenience constructor for an inline instruction stage source.
    pub fn inline(instructions: impl Into<String>) -> Self {
        Self::InlineInstructions {
            instructions: instructions.into(),
        }
    }
}

/// Declarative definition of a single ordered stage in the writing pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WritingStage {
    /// Stable stage identifier (e.g. `"unslop"`, `"unbot"`, `"owner-voice"`).
    pub name: String,
    /// Instruction source (`SkillFile` on disk or `InlineInstructions`).
    pub source: StageSource,
    /// Whether failure of this stage triggers fail-open fallback (`true`) or allows the pipeline
    /// to skip the stage and continue with the previous valid output (`false`).
    #[serde(default = "default_required_true")]
    pub required: bool,
}

const fn default_required_true() -> bool {
    true
}

impl WritingStage {
    /// Creates a required stage backed by a Markdown skill file on disk.
    pub fn from_skill_file(name: impl Into<String>, path: impl Into<PathBuf>) -> Self {
        Self {
            name: name.into(),
            source: StageSource::skill_file(path),
            required: true,
        }
    }

    /// Creates a required stage backed by inline instructions.
    pub fn from_inline(name: impl Into<String>, instructions: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            source: StageSource::inline(instructions),
            required: true,
        }
    }

    /// Marks whether this stage is required (`true`) or optional (`false`).
    pub const fn with_required(mut self, required: bool) -> Self {
        self.required = required;
        self
    }

    /// Validates stage metadata without accessing the filesystem.
    pub fn validate_metadata(&self) -> Result<(), WritingError> {
        let name = self.name.trim();
        if name.is_empty() || name.len() > 64 {
            return Err(WritingError::InvalidConfig {
                field: "stages.name",
                reason: "stage name must be between 1 and 64 characters".to_string(),
            });
        }
        if name == "." || name == ".." {
            return Err(WritingError::InvalidConfig {
                field: "stages.name",
                reason: format!("stage name `{name}` must not be a relative path segment"),
            });
        }
        if !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        {
            return Err(WritingError::InvalidConfig {
                field: "stages.name",
                reason: format!(
                    "stage name `{name}` contains unsupported characters (allowed: ASCII alphanumeric, '-', '_', '.')"
                ),
            });
        }

        match &self.source {
            StageSource::SkillFile { path } => {
                if path.as_os_str().is_empty() {
                    return Err(WritingError::InvalidConfig {
                        field: "stages.source.path",
                        reason: format!("stage `{name}` has an empty skill file path"),
                    });
                }
            }
            StageSource::InlineInstructions { instructions } => {
                if instructions.trim().is_empty() {
                    return Err(WritingError::InvalidConfig {
                        field: "stages.source.instructions",
                        reason: format!("stage `{name}` has empty inline instructions"),
                    });
                }
            }
        }

        Ok(())
    }
}

/// Diagnostic origin metadata for a loaded stage (never contains secrets or full prompt text).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StageOrigin {
    SkillFile(PathBuf),
    Inline,
}

/// Validated, loaded writing stage ready for sequential execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedStage {
    pub name: String,
    pub instructions: String,
    pub required: bool,
    pub origin: StageOrigin,
}

/// Resolves an ordered list of stage names against operator-configured skill search directories.
///
/// For each `stage_name` (in order), searches `search_dirs` for:
/// 1. `<dir>/<stage_name>/SKILL.md`
/// 2. `<dir>/<stage_name>.md`
///
/// This helper lets operators wire upstream skill files — for example `unslop` from
/// `backnotprop/pstack` (`skills/unslop/SKILL.md`), `unbot/SKILL.md`, and an optional custom
/// voice skill such as `owner-voice/SKILL.md` — without embedding third-party skill text or
/// personal voice profiles in Dispatch's repository.
pub fn default_stage_chain_from_skill_dirs(
    stage_names: &[&str],
    search_dirs: &[PathBuf],
) -> Result<Vec<WritingStage>, WritingError> {
    let mut stages = Vec::with_capacity(stage_names.len());
    for &raw_name in stage_names {
        let trimmed = raw_name.trim();
        let (name, required) = if let Some(stripped) = trimmed.strip_suffix('?') {
            (stripped.trim(), false)
        } else {
            (trimmed, true)
        };
        if name.is_empty() {
            return Err(WritingError::InvalidConfig {
                field: "stages",
                reason: "empty stage name in stage chain".to_string(),
            });
        }
        if name.contains('/') || name.contains('\\') || name.contains("..") {
            return Err(WritingError::InvalidConfig {
                field: "stages",
                reason: format!("stage name `{name}` must not contain path separators"),
            });
        }

        let mut found: Option<PathBuf> = None;
        for dir in search_dirs {
            let nested = dir.join(name).join("SKILL.md");
            if std::fs::symlink_metadata(&nested).is_ok() {
                found = Some(nested);
                break;
            }
            let flat = dir.join(format!("{name}.md"));
            if std::fs::symlink_metadata(&flat).is_ok() {
                found = Some(flat);
                break;
            }
        }

        match found {
            Some(path) => {
                stages.push(WritingStage::from_skill_file(name, path).with_required(required));
            }
            None if !required => {
                // Optional stage absent on disk: omit cleanly.
            }
            None => {
                return Err(WritingError::StageLoad {
                    stage: name.to_string(),
                    reason: format!(
                        "could not find `{name}/SKILL.md` or `{name}.md` in any configured skill directory"
                    ),
                });
            }
        }
    }
    Ok(stages)
}

/// Resolves and loads every configured [`WritingStage`] in exact order.
///
/// When an optional stage (`stage.required == false`) points to an absent skill file inside an
/// allowed root (`WritingError::SkillFileNotFound`), it is logged and omitted cleanly. Security
/// violations (symlinks, traversal, root escapes, oversized/non-regular files) always fail closed.
pub fn resolve_stages(
    stages: &[WritingStage],
    allowed_roots: &[PathBuf],
    max_skill_file_bytes: usize,
) -> Result<Vec<LoadedStage>, WritingError> {
    let mut seen_names = HashSet::with_capacity(stages.len());
    let mut loaded = Vec::with_capacity(stages.len());

    for stage in stages {
        stage.validate_metadata()?;
        let normalized_name = stage.name.trim().to_string();
        if !seen_names.insert(normalized_name.clone()) {
            return Err(WritingError::InvalidConfig {
                field: "stages",
                reason: format!("duplicate writing stage name `{normalized_name}`"),
            });
        }

        match load_stage_instructions(stage, allowed_roots, max_skill_file_bytes) {
            Ok(loaded_stage) => loaded.push(loaded_stage),
            Err(WritingError::SkillFileNotFound { path }) if !stage.required => {
                tracing::warn!(
                    stage = %normalized_name,
                    path = %path,
                    "optional writing stage skill file not found; skipping stage"
                );
            }
            Err(WritingError::SkillFileNotFound { path }) => {
                return Err(WritingError::StageLoad {
                    stage: normalized_name,
                    reason: format!("skill file `{path}` was not found"),
                });
            }
            Err(err) => return Err(err),
        }
    }

    Ok(loaded)
}

/// Loads and validates a single [`WritingStage`].
pub fn load_stage_instructions(
    stage: &WritingStage,
    allowed_roots: &[PathBuf],
    max_skill_file_bytes: usize,
) -> Result<LoadedStage, WritingError> {
    stage.validate_metadata()?;
    let name = stage.name.trim().to_string();

    match &stage.source {
        StageSource::SkillFile { path } => {
            let instructions = match load_skill_file(path, allowed_roots, max_skill_file_bytes) {
                Ok(text) => text,
                Err(err @ WritingError::SkillFileNotFound { .. }) => return Err(err),
                Err(err) => {
                    return Err(WritingError::StageLoad {
                        stage: name.clone(),
                        reason: err.to_string(),
                    });
                }
            };
            Ok(LoadedStage {
                name,
                instructions,
                required: stage.required,
                origin: StageOrigin::SkillFile(path.clone()),
            })
        }
        StageSource::InlineInstructions { instructions } => {
            let trimmed = instructions.trim();
            if trimmed.len() > max_skill_file_bytes {
                return Err(WritingError::StageLoad {
                    stage: name,
                    reason: format!(
                        "inline instructions size {} bytes exceeds maximum {max_skill_file_bytes} bytes",
                        trimmed.len()
                    ),
                });
            }
            Ok(LoadedStage {
                name,
                instructions: trimmed.to_string(),
                required: stage.required,
                origin: StageOrigin::Inline,
            })
        }
    }
}

/// Safely loads a Markdown `SKILL.md` file from disk.
///
/// Safety checks performed before reading:
/// 1. Requires a non-empty `allowed_roots` allowlist confining all skill files.
/// 2. Rejects any `..` traversal components and normalizes relative/`./` paths consistently.
/// 3. Verifies the path matches an allowed root and walks **every** relative path component under
///    that root using `std::fs::symlink_metadata`, failing closed on any symlink or I/O error
///    (returning [`WritingError::SkillFileNotFound`] only if the target file itself is absent
///    inside a verified, symlink-free root directory).
/// 4. Rejects non-regular files (directories, FIFOs, devices, sockets) and enforces a hard byte
///    ceiling (`max_bytes`) via `Read::take`.
/// 5. Strips optional YAML frontmatter (`---\n...\n---`) while preserving the Markdown body.
pub fn load_skill_file(
    path: &Path,
    allowed_roots: &[PathBuf],
    max_bytes: usize,
) -> Result<String, WritingError> {
    let display_path = path.display().to_string();
    if max_bytes == 0 {
        return Err(WritingError::InvalidConfig {
            field: "max_skill_file_bytes",
            reason: "max_skill_file_bytes must be greater than zero".to_string(),
        });
    }

    if allowed_roots.is_empty() {
        return Err(WritingError::SkillFileRejected {
            path: display_path,
            reason: "allowed_skill_roots must be non-empty when loading skill files".to_string(),
        });
    }

    let normalized_path = normalize_lexical_absolute(path, &display_path)?;

    // Match against a configured allowed root and verify NO path component beneath the root is a
    // symlink (failing closed on lexical mismatch or metadata errors).
    let mut matched_root: Option<(PathBuf, PathBuf)> = None;
    for root in allowed_roots {
        let Ok(normalized_root) = normalize_lexical_absolute(root, &root.display().to_string())
        else {
            continue;
        };
        let Ok(canonical_root) = std::fs::canonicalize(&normalized_root) else {
            continue;
        };

        if let Ok(rel) = normalized_path.strip_prefix(&normalized_root) {
            matched_root = Some((canonical_root, rel.to_path_buf()));
            break;
        }
        if let Ok(rel) = normalized_path.strip_prefix(&canonical_root) {
            matched_root = Some((canonical_root, rel.to_path_buf()));
            break;
        }
    }

    let Some((canonical_root, relative_path)) = matched_root else {
        return Err(WritingError::SkillFileRejected {
            path: display_path,
            reason: "skill file resides outside configured allowed_skill_roots".to_string(),
        });
    };

    if relative_path.as_os_str().is_empty() {
        return Err(WritingError::SkillFileRejected {
            path: display_path,
            reason: "skill file path must refer to a regular file, not a root directory"
                .to_string(),
        });
    }

    // Walk every component beneath `canonical_root`, rejecting any symlink or unreadable parent
    // fail-closed, and distinguishing a missing final leaf (`SkillFileNotFound`) cleanly.
    let components: Vec<_> = relative_path.components().collect();
    let mut cursor = canonical_root.clone();
    let mut leaf_meta = None;

    for (idx, comp) in components.iter().enumerate() {
        let is_last = idx + 1 == components.len();
        cursor.push(comp);
        match std::fs::symlink_metadata(&cursor) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(WritingError::SkillFileRejected {
                        path: display_path,
                        reason: "symlinks are not permitted for skill files or parent directories"
                            .to_string(),
                    });
                }
                if is_last {
                    leaf_meta = Some(meta);
                } else if !meta.file_type().is_dir() {
                    return Err(WritingError::SkillFileRejected {
                        path: display_path,
                        reason: "skill file parent component is not a directory".to_string(),
                    });
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                return Err(WritingError::SkillFileNotFound { path: display_path });
            }
            Err(err) => {
                return Err(WritingError::SkillFileRejected {
                    path: display_path,
                    reason: format!("unable to inspect skill path component metadata: {err}"),
                });
            }
        }
    }

    let meta = leaf_meta.ok_or_else(|| WritingError::SkillFileRejected {
        path: display_path.clone(),
        reason: "skill file path did not resolve to a file".to_string(),
    })?;

    if !meta.file_type().is_file() {
        return Err(WritingError::SkillFileRejected {
            path: display_path,
            reason: "skill file path must refer to a regular file".to_string(),
        });
    }

    let canonical_file =
        std::fs::canonicalize(&cursor).map_err(|err| WritingError::SkillFileRejected {
            path: display_path.clone(),
            reason: format!("unable to canonicalize skill file path: {err}"),
        })?;
    if !canonical_file.starts_with(&canonical_root) || canonical_file != cursor {
        return Err(WritingError::SkillFileRejected {
            path: display_path,
            reason: "skill file canonical path escaped allowed root or traversed a symlink"
                .to_string(),
        });
    }

    if meta.len() > u64::try_from(max_bytes).unwrap_or(u64::MAX) {
        return Err(WritingError::SkillFileRejected {
            path: display_path,
            reason: format!(
                "skill file size {} bytes exceeds maximum allowed {max_bytes} bytes",
                meta.len()
            ),
        });
    }

    let file = File::open(&canonical_file).map_err(|err| WritingError::SkillFileRejected {
        path: display_path.clone(),
        reason: format!("unable to open skill file: {err}"),
    })?;
    let opened_meta = file
        .metadata()
        .map_err(|err| WritingError::SkillFileRejected {
            path: display_path.clone(),
            reason: format!("unable to stat opened skill file: {err}"),
        })?;
    if !opened_meta.file_type().is_file() {
        return Err(WritingError::SkillFileRejected {
            path: display_path,
            reason: "opened skill file is not a regular file".to_string(),
        });
    }

    let mut raw = Vec::new();
    let limit = u64::try_from(max_bytes.saturating_add(1)).unwrap_or(u64::MAX);
    file.take(limit)
        .read_to_end(&mut raw)
        .map_err(|err| WritingError::SkillFileRejected {
            path: display_path.clone(),
            reason: format!("failed reading skill file: {err}"),
        })?;

    if raw.len() > max_bytes {
        return Err(WritingError::SkillFileRejected {
            path: display_path,
            reason: format!("skill file content exceeded maximum allowed {max_bytes} bytes"),
        });
    }

    let text = String::from_utf8(raw).map_err(|_| WritingError::SkillFileRejected {
        path: display_path.clone(),
        reason: "skill file is not valid UTF-8".to_string(),
    })?;

    let instructions = extract_skill_markdown_body(&text);
    if instructions.is_empty() {
        return Err(WritingError::SkillFileRejected {
            path: display_path,
            reason: "skill file contains no instructional body text".to_string(),
        });
    }

    Ok(instructions.to_string())
}

/// Converts `path` into an absolute lexically normalized path (`./` removed) while rejecting any
/// `..` parent traversal component fail-closed.
fn normalize_lexical_absolute(path: &Path, display_path: &str) -> Result<PathBuf, WritingError> {
    if path
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(WritingError::SkillFileRejected {
            path: display_path.to_string(),
            reason: "skill file path must not contain `..` traversal components".to_string(),
        });
    }

    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|err| WritingError::SkillFileRejected {
                path: display_path.to_string(),
                reason: format!("failed resolving relative skill path: {err}"),
            })?
            .join(path)
    };

    let mut clean = PathBuf::new();
    for comp in abs.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                return Err(WritingError::SkillFileRejected {
                    path: display_path.to_string(),
                    reason: "skill file path must not contain `..` traversal components"
                        .to_string(),
                });
            }
            other => clean.push(other),
        }
    }
    Ok(clean)
}

/// Strips optional leading YAML frontmatter (`---\n...\n---`) from a standard `SKILL.md` file
/// and returns the trimmed Markdown instructional body.
fn extract_skill_markdown_body(raw: &str) -> &str {
    let trimmed = raw.trim_start_matches('\u{feff}');
    if let Some(after_open) = trimmed
        .strip_prefix("---\n")
        .or_else(|| trimmed.strip_prefix("---\r\n"))
    {
        let mut offset = 0usize;
        for line in after_open.split_inclusive('\n') {
            let clean = line.trim_end_matches(['\r', '\n']);
            offset += line.len();
            if clean == "---" || clean == "..." {
                return after_open[offset..].trim();
            }
        }
    }
    trimmed.trim()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_markdown_body_and_strips_yaml_frontmatter() {
        let skill_md = "---\nname: unslop\ndescription: Remove filler prose\n---\n\n# Unslop\n\nRewrite concisely.\n";
        assert_eq!(
            extract_skill_markdown_body(skill_md),
            "# Unslop\n\nRewrite concisely."
        );

        let plain_md = "# Plain Skill\n\nKeep code blocks intact.\n";
        assert_eq!(
            extract_skill_markdown_body(plain_md),
            "# Plain Skill\n\nKeep code blocks intact."
        );
    }

    #[test]
    fn stage_metadata_rejects_dot_and_dotdot_names() {
        for bad in [".", ".."] {
            let err = WritingStage::from_inline(bad, "Trim prose.")
                .validate_metadata()
                .expect_err("must reject relative path segment stage name");
            assert!(err.to_string().contains("relative path segment"));
        }
    }

    #[test]
    fn skill_loader_enforces_root_size_and_symlink_restrictions() {
        let root = tempfile::tempdir().expect("tempdir");
        let outside = tempfile::tempdir().expect("outside tempdir");

        let valid_skill = root.path().join("unslop").join("SKILL.md");
        std::fs::create_dir_all(valid_skill.parent().expect("parent")).expect("mkdir");
        std::fs::write(
            &valid_skill,
            "---\nname: unslop\n---\nCut filler words and keep facts.",
        )
        .expect("write skill");

        // Empty allowed_roots MUST fail closed.
        let empty_roots_err =
            load_skill_file(&valid_skill, &[], 1024).expect_err("reject empty allowed_skill_roots");
        assert!(empty_roots_err.to_string().contains("non-empty"));

        // Valid load with `./` normalization inside allowed root.
        let dot_path = root.path().join(".").join("unslop").join("SKILL.md");
        let loaded = load_skill_file(&dot_path, &[root.path().to_path_buf()], 1024)
            .expect("load valid skill");
        assert_eq!(loaded, "Cut filler words and keep facts.");

        // Oversized skill rejected.
        let oversized_err = load_skill_file(&valid_skill, &[root.path().to_path_buf()], 10)
            .expect_err("reject oversized");
        assert!(oversized_err.to_string().contains("exceeds maximum"));

        // File outside allowed root rejected.
        let outside_skill = outside.path().join("other.md");
        std::fs::write(&outside_skill, "Outside instructions").expect("write outside");
        let outside_err = load_skill_file(&outside_skill, &[root.path().to_path_buf()], 1024)
            .expect_err("reject outside root");
        assert!(outside_err.to_string().contains("outside configured"));

        // Directory rejected as non-regular file.
        let dir_err = load_skill_file(root.path(), &[root.path().to_path_buf()], 1024)
            .expect_err("reject directory");
        assert!(dir_err.to_string().contains("regular file"));

        // Missing file inside valid root returns SkillFileNotFound so optional stages can skip it.
        let missing = root.path().join("owner-voice").join("SKILL.md");
        let missing_err = load_skill_file(&missing, &[root.path().to_path_buf()], 1024)
            .expect_err("missing file");
        assert!(matches!(
            missing_err,
            WritingError::SkillFileNotFound { .. }
        ));

        // Symlinked file and symlinked parent directory rejected on Unix even with `./` mismatch.
        #[cfg(unix)]
        {
            let link_path = root.path().join("link.md");
            std::os::unix::fs::symlink(&valid_skill, &link_path).expect("create symlink");
            let link_err = load_skill_file(&link_path, &[root.path().to_path_buf()], 1024)
                .expect_err("reject symlink");
            assert!(link_err.to_string().contains("symlink"));

            let dir_link = root.path().join("alias");
            std::os::unix::fs::symlink(valid_skill.parent().unwrap(), &dir_link)
                .expect("create dir symlink");
            let nested_via_link = root.path().join(".").join("alias").join("SKILL.md");
            let nested_err = load_skill_file(&nested_via_link, &[root.path().to_path_buf()], 1024)
                .expect_err("reject parent symlink");
            assert!(nested_err.to_string().contains("symlink"));
        }
    }

    #[test]
    fn resolve_stages_skips_missing_optional_skill_file_but_rejects_security_violations() {
        let root = tempfile::tempdir().expect("tempdir");
        let outside = tempfile::tempdir().expect("outside");

        let unslop = root.path().join("unslop").join("SKILL.md");
        std::fs::create_dir_all(unslop.parent().unwrap()).expect("mkdir");
        std::fs::write(&unslop, "Cut filler.").expect("write unslop");

        let missing_optional = root.path().join("owner-voice").join("SKILL.md");
        let stages = vec![
            WritingStage::from_skill_file("unslop", &unslop),
            WritingStage::from_skill_file("owner-voice", &missing_optional).with_required(false),
        ];

        let resolved =
            resolve_stages(&stages, &[root.path().to_path_buf()], 1024).expect("skip missing");
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].name, "unslop");

        // Optional stage outside allowed root MUST still fail closed!
        let outside_optional = outside.path().join("bad.md");
        let bad_stages = vec![
            WritingStage::from_skill_file("unslop", &unslop),
            WritingStage::from_skill_file("owner-voice", &outside_optional).with_required(false),
        ];
        let err = resolve_stages(&bad_stages, &[root.path().to_path_buf()], 1024)
            .expect_err("must reject optional stage outside allowed root");
        assert!(err.to_string().contains("outside configured"));
    }
}
