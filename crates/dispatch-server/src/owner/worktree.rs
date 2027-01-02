//! Opt-in per-chat isolated Git worktree manager and hidden per-turn checkpoint snapshots.
//!
//! Planning, workspace, and unbound chats never provision worktrees. Only sessions that
//! explicitly specify a policy-allowed `repository` lazily provision an isolated worktree under
//! the configured bounded root directory and record hidden checkpoint refs at
//! `refs/dispatch/checkpoints/<session_id>/<turn_seq>`.

use std::collections::HashMap;
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};

use async_trait::async_trait;
use dispatch_core::{ChatSessionId, RepoIdentifier, validate_chat_base_ref};
use thiserror::Error;

/// Default maximum UTF-8 byte length of a unified diff returned by the Owner API.
pub const DEFAULT_MAX_CHECKPOINT_DIFF_BYTES: usize = 65_536;

/// Configuration for [`GitChatWorktreeManager`].
#[derive(Debug, Clone, Default)]
pub struct ChatWorktreeConfig {
    /// Bounded root directory under which per-session isolated worktrees are created.
    pub root_dir: Option<PathBuf>,
    /// Canonical lowercase `<owner>/<repo>` -> local source Git repository path mapping.
    pub repo_sources: HashMap<String, PathBuf>,
    /// Maximum UTF-8 byte length of unified diff payloads returned to API callers.
    pub max_diff_bytes: usize,
}

impl ChatWorktreeConfig {
    pub fn new(root_dir: PathBuf) -> Self {
        Self {
            root_dir: Some(root_dir),
            repo_sources: HashMap::new(),
            max_diff_bytes: DEFAULT_MAX_CHECKPOINT_DIFF_BYTES,
        }
    }

    pub fn with_repo_source(mut self, repository: &RepoIdentifier, source_path: PathBuf) -> Self {
        self.repo_sources
            .insert(repository.as_str().to_string(), source_path);
        self
    }

    pub fn from_env_map(env: &HashMap<String, String>) -> Self {
        let root_dir = env
            .get("DISPATCH_CHAT_WORKTREE_ROOT")
            .map(String::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        let mut repo_sources = HashMap::new();
        if let Some(raw_map) = env
            .get("DISPATCH_CHAT_REPO_SOURCES")
            .map(String::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            for entry in raw_map.split(',') {
                if let Some((raw_repo, raw_path)) = entry.split_once('=')
                    && let Ok(repo) = RepoIdentifier::parse(raw_repo.trim())
                {
                    let trimmed_path = raw_path.trim();
                    if !trimmed_path.is_empty() {
                        repo_sources.insert(repo.as_str().to_string(), PathBuf::from(trimmed_path));
                    }
                }
            }
        }
        Self {
            root_dir,
            repo_sources,
            max_diff_bytes: DEFAULT_MAX_CHECKPOINT_DIFF_BYTES,
        }
    }
}

/// Snapshot metadata produced after capturing a per-turn hidden checkpoint ref.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointSnapshot {
    pub checkpoint_ref: String,
    pub commit_sha: String,
    pub summary: Option<String>,
}

/// Bounded unified diff produced for a turn checkpoint against its parent checkpoint or base ref.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointDiff {
    pub checkpoint_ref: String,
    pub base_ref: String,
    pub stat: String,
    pub unified_diff: String,
    pub truncated: bool,
    /// Configured UTF-8 byte ceiling applied by callers after secret redaction.
    pub max_diff_bytes: usize,
}

/// Secret-free errors produced by [`ChatWorktreeManager`].
#[derive(Debug, Error)]
pub enum WorktreeError {
    #[error("chat worktree manager is not configured")]
    Unconfigured,
    #[error("invalid worktree or checkpoint reference: {0}")]
    InvalidRef(&'static str),
    #[error("repository source is not configured on this server")]
    RepositoryUnavailable,
    #[error("git worktree command failed: {0}")]
    GitCommandFailed(String),
}

/// Pluggable opt-in isolated Git worktree and hidden checkpoint manager.
#[async_trait]
pub trait ChatWorktreeManager: Send + Sync {
    fn is_configured(&self) -> bool;

    async fn ensure_worktree(
        &self,
        session_id: &ChatSessionId,
        repository: &RepoIdentifier,
        base_ref: &str,
    ) -> Result<PathBuf, WorktreeError>;

    async fn create_checkpoint(
        &self,
        worktree_path: &Path,
        session_id: &ChatSessionId,
        turn_seq: i64,
        parent_checkpoint_ref: Option<&str>,
    ) -> Result<CheckpointSnapshot, WorktreeError>;

    async fn diff_checkpoint(
        &self,
        worktree_path: &Path,
        checkpoint_ref: &str,
        parent_ref: Option<&str>,
    ) -> Result<CheckpointDiff, WorktreeError>;

    async fn rollback_to_checkpoint(
        &self,
        worktree_path: &Path,
        checkpoint_ref: &str,
    ) -> Result<String, WorktreeError>;
}

/// No-op worktree manager used when `DISPATCH_CHAT_WORKTREE_ROOT` is unset.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopChatWorktreeManager;

#[async_trait]
impl ChatWorktreeManager for NoopChatWorktreeManager {
    fn is_configured(&self) -> bool {
        false
    }

    async fn ensure_worktree(
        &self,
        _session_id: &ChatSessionId,
        _repository: &RepoIdentifier,
        _base_ref: &str,
    ) -> Result<PathBuf, WorktreeError> {
        Err(WorktreeError::Unconfigured)
    }

    async fn create_checkpoint(
        &self,
        _worktree_path: &Path,
        _session_id: &ChatSessionId,
        _turn_seq: i64,
        _parent_checkpoint_ref: Option<&str>,
    ) -> Result<CheckpointSnapshot, WorktreeError> {
        Err(WorktreeError::Unconfigured)
    }

    async fn diff_checkpoint(
        &self,
        _worktree_path: &Path,
        _checkpoint_ref: &str,
        _parent_ref: Option<&str>,
    ) -> Result<CheckpointDiff, WorktreeError> {
        Err(WorktreeError::Unconfigured)
    }

    async fn rollback_to_checkpoint(
        &self,
        _worktree_path: &Path,
        _checkpoint_ref: &str,
    ) -> Result<String, WorktreeError> {
        Err(WorktreeError::Unconfigured)
    }
}

/// Real Git CLI worktree and hidden checkpoint ref manager (`refs/dispatch/checkpoints/<session_id>/<turn_seq>`).
#[derive(Debug, Clone)]
pub struct GitChatWorktreeManager {
    config: ChatWorktreeConfig,
}

impl GitChatWorktreeManager {
    pub fn new(config: ChatWorktreeConfig) -> Self {
        Self { config }
    }

    /// Formats the canonical hidden checkpoint ref name for `(session_id, turn_seq)`.
    pub fn checkpoint_ref_name(session_id: &ChatSessionId, turn_seq: i64) -> String {
        format!(
            "refs/dispatch/checkpoints/{}/{turn_seq}",
            session_id.as_str()
        )
    }

    /// Formats the session's hidden active checkpoint HEAD ref updated on checkpoint & rollback.
    pub fn session_checkpoint_head_ref(session_id: &ChatSessionId) -> String {
        format!("refs/dispatch/checkpoints/{}/HEAD", session_id.as_str())
    }
}

fn checkpoint_head_ref_for_checkpoint(checkpoint_ref: &str) -> Option<String> {
    let rest = checkpoint_ref.strip_prefix("refs/dispatch/checkpoints/")?;
    let (session_seg, _) = rest.split_once('/')?;
    if session_seg.is_empty() {
        return None;
    }
    Some(format!("refs/dispatch/checkpoints/{session_seg}/HEAD"))
}

fn validate_checkpoint_ref(checkpoint_ref: &str) -> Result<(), WorktreeError> {
    if !checkpoint_ref.starts_with("refs/dispatch/checkpoints/")
        || checkpoint_ref.contains("..")
        || checkpoint_ref.contains('\0')
        || !checkpoint_ref
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'_' | b'-' | b'.'))
    {
        return Err(WorktreeError::InvalidRef(
            "checkpoint ref must be under refs/dispatch/checkpoints/",
        ));
    }
    Ok(())
}

fn ensure_contained_in_root(root: &Path, candidate: &Path) -> Result<PathBuf, WorktreeError> {
    std::fs::create_dir_all(root).map_err(|err| {
        WorktreeError::GitCommandFailed(format!("failed to create worktree root: {err}"))
    })?;
    let canonical_root = std::fs::canonicalize(root).map_err(|err| {
        WorktreeError::GitCommandFailed(format!("failed to resolve worktree root: {err}"))
    })?;
    match std::fs::symlink_metadata(candidate) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(WorktreeError::InvalidRef(
                    "worktree path must not be a symlink",
                ));
            }
            let canonical_cand = std::fs::canonicalize(candidate).map_err(|err| {
                WorktreeError::GitCommandFailed(format!("failed to resolve worktree path: {err}"))
            })?;
            if !canonical_cand.starts_with(&canonical_root) || canonical_cand == canonical_root {
                return Err(WorktreeError::InvalidRef(
                    "worktree path escapes configured root directory",
                ));
            }
            Ok(canonical_cand)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let Some(parent) = candidate.parent() else {
                return Err(WorktreeError::InvalidRef(
                    "worktree path must reside inside configured root directory",
                ));
            };
            let canonical_parent = std::fs::canonicalize(parent).map_err(|_| {
                WorktreeError::InvalidRef("worktree parent directory does not exist")
            })?;
            if canonical_parent != canonical_root {
                return Err(WorktreeError::InvalidRef(
                    "worktree path escapes configured root directory",
                ));
            }
            let Some(Component::Normal(file_name)) = candidate.components().next_back() else {
                return Err(WorktreeError::InvalidRef("invalid worktree path"));
            };
            let joined = canonical_root.join(file_name);
            if !joined.starts_with(&canonical_root) || joined == canonical_root {
                return Err(WorktreeError::InvalidRef(
                    "worktree path escapes configured root directory",
                ));
            }
            Ok(joined)
        }
        Err(err) => Err(WorktreeError::GitCommandFailed(format!(
            "failed to inspect worktree path: {err}"
        ))),
    }
}

fn run_git(
    repo_dir: &Path,
    args: &[&str],
    extra_env: &[(&str, &str)],
) -> Result<String, WorktreeError> {
    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(repo_dir).args(args);
    cmd.env("GIT_TERMINAL_PROMPT", "0");
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    let output = cmd
        .output()
        .map_err(|err| WorktreeError::GitCommandFailed(format!("failed to spawn git: {err}")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let snippet: String = stderr.trim().chars().take(256).collect();
        return Err(WorktreeError::GitCommandFailed(format!(
            "git {} exited with {}: {snippet}",
            args.first().copied().unwrap_or(""),
            output.status
        )));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

const MAX_GIT_STDERR_CAPTURE_BYTES: usize = 4096;

fn drain_bounded<R: Read>(mut reader: R, max_capture_bytes: usize) -> std::io::Result<Vec<u8>> {
    let mut captured = Vec::with_capacity(max_capture_bytes.min(4096));
    let mut scratch = [0u8; 4096];
    loop {
        match reader.read(&mut scratch) {
            Ok(0) => break,
            Ok(n) => {
                if captured.len() < max_capture_bytes {
                    let take = n.min(max_capture_bytes - captured.len());
                    captured.extend_from_slice(&scratch[..take]);
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(captured)
}

/// Runs `cmd` while draining stdout (capped at `max_stdout_bytes`) and stderr (bounded capture,
/// drained to EOF) concurrently so full OS pipe buffers can never deadlock `wait()`.
fn run_command_bounded(
    mut cmd: Command,
    cmd_label: &str,
    max_stdout_bytes: usize,
) -> Result<(String, bool), WorktreeError> {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|err| WorktreeError::GitCommandFailed(format!("failed to spawn git: {err}")))?;
    let stdout = match child.stdout.take() {
        Some(pipe) => pipe,
        None => {
            let _ = child.kill();
            let _ = child.wait();
            return Err(WorktreeError::GitCommandFailed(
                "failed to capture git stdout".into(),
            ));
        }
    };
    let stderr = match child.stderr.take() {
        Some(pipe) => pipe,
        None => {
            drop(stdout);
            let _ = child.kill();
            let _ = child.wait();
            return Err(WorktreeError::GitCommandFailed(
                "failed to capture git stderr".into(),
            ));
        }
    };

    let stderr_handle = match std::thread::Builder::new()
        .name("dispatch-git-stderr".to_string())
        .spawn(move || drain_bounded(stderr, MAX_GIT_STDERR_CAPTURE_BYTES))
    {
        Ok(handle) => handle,
        Err(err) => {
            drop(stdout);
            let _ = child.kill();
            let _ = child.wait();
            return Err(WorktreeError::GitCommandFailed(format!(
                "failed to spawn git stderr reader thread: {err}"
            )));
        }
    };

    let cap = max_stdout_bytes.saturating_add(1);
    let mut buf = Vec::with_capacity(cap.min(64 * 1024));
    let mut limited = stdout.take(cap as u64);
    if let Err(err) = limited.read_to_end(&mut buf) {
        drop(limited);
        let _ = child.kill();
        let _ = child.wait();
        // Stderr is discarded on stdout read error; detach the reader thread instead of blocking
        // indefinitely if a descendant process still holds the stderr pipe open.
        drop(stderr_handle);
        return Err(WorktreeError::GitCommandFailed(format!(
            "failed reading git stdout: {err}"
        )));
    }
    drop(limited);

    let exceeded = buf.len() > max_stdout_bytes;
    if exceeded {
        buf.truncate(max_stdout_bytes);
        let _ = child.kill();
        let _ = child.wait();
        // Stderr is discarded on bounded truncation; detach the reader thread so descendant
        // helpers holding stderr open can never hang truncated diff responses.
        drop(stderr_handle);
        let text = String::from_utf8_lossy(&buf).into_owned();
        return Ok((text, true));
    }

    let stderr_buf = match stderr_handle.join() {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(err)) => {
            let _ = child.kill();
            let _ = child.wait();
            return Err(WorktreeError::GitCommandFailed(format!(
                "failed reading git stderr: {err}"
            )));
        }
        Err(_) => {
            let _ = child.kill();
            let _ = child.wait();
            return Err(WorktreeError::GitCommandFailed(
                "git stderr reader thread panicked".into(),
            ));
        }
    };

    let status = child
        .wait()
        .map_err(|err| WorktreeError::GitCommandFailed(format!("failed waiting on git: {err}")))?;
    if !status.success() {
        let err_str = String::from_utf8_lossy(&stderr_buf);
        let snippet: String = err_str.trim().chars().take(256).collect();
        return Err(WorktreeError::GitCommandFailed(format!(
            "git {cmd_label} exited with {status}: {snippet}",
        )));
    }
    Ok((String::from_utf8_lossy(&buf).into_owned(), false))
}

/// Runs `git` while streaming stdout up to `max_stdout_bytes`, terminating the child early if the
/// output exceeds the cap so large diffs never buffer unboundedly in memory.
fn run_git_bounded(
    repo_dir: &Path,
    args: &[&str],
    max_stdout_bytes: usize,
) -> Result<(String, bool), WorktreeError> {
    let mut cmd = Command::new("git");
    cmd.arg("-C")
        .arg(repo_dir)
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0");
    run_command_bounded(cmd, args.first().copied().unwrap_or(""), max_stdout_bytes)
}

/// Truncates `input` cleanly on a UTF-8 character boundary to at most `max_bytes`.
pub fn truncate_utf8_bytes(input: &str, max_bytes: usize) -> (String, bool) {
    if input.len() <= max_bytes {
        return (input.to_string(), false);
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    (input[..end].to_string(), true)
}

fn create_private_temp_dir(prefix: &str) -> Result<PathBuf, WorktreeError> {
    let dir = std::env::temp_dir().join(format!("{prefix}-{:016x}", rand::random::<u64>()));
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&dir).map_err(|err| {
        WorktreeError::GitCommandFailed(format!("failed to create private temp dir: {err}"))
    })?;
    Ok(dir)
}

#[async_trait]
impl ChatWorktreeManager for GitChatWorktreeManager {
    fn is_configured(&self) -> bool {
        self.config.root_dir.is_some()
    }

    async fn ensure_worktree(
        &self,
        session_id: &ChatSessionId,
        repository: &RepoIdentifier,
        base_ref: &str,
    ) -> Result<PathBuf, WorktreeError> {
        let Some(root_dir) = self.config.root_dir.clone() else {
            return Err(WorktreeError::Unconfigured);
        };
        let validated_ref = validate_chat_base_ref(base_ref)
            .map_err(|_| WorktreeError::InvalidRef("invalid base_ref"))?;
        let Some(source_repo) = self.config.repo_sources.get(repository.as_str()).cloned() else {
            return Err(WorktreeError::RepositoryUnavailable);
        };
        let sid = session_id.as_str().to_string();

        tokio::task::spawn_blocking(move || {
            let target_candidate = root_dir.join(&sid);
            let target_path = ensure_contained_in_root(&root_dir, &target_candidate)?;
            if target_path.join(".git").exists() {
                return Ok(target_path);
            }
            let target_str = target_path
                .to_str()
                .ok_or(WorktreeError::InvalidRef("non-UTF8 worktree path"))?;

            // Resolve requested base_ref or fall back to HEAD when default `main` does not exist.
            let effective_ref = if run_git(
                &source_repo,
                &["rev-parse", "--verify", &validated_ref],
                &[],
            )
            .is_ok()
            {
                validated_ref
            } else if validated_ref == "main" {
                "HEAD".to_string()
            } else {
                return Err(WorktreeError::InvalidRef(
                    "base_ref not found in repository",
                ));
            };

            run_git(
                &source_repo,
                &["worktree", "add", "--detach", target_str, &effective_ref],
                &[],
            )?;
            Ok(target_path)
        })
        .await
        .map_err(|_| WorktreeError::GitCommandFailed("worktree task panicked".to_string()))?
    }

    async fn create_checkpoint(
        &self,
        worktree_path: &Path,
        session_id: &ChatSessionId,
        turn_seq: i64,
        parent_checkpoint_ref: Option<&str>,
    ) -> Result<CheckpointSnapshot, WorktreeError> {
        let Some(root_dir) = self.config.root_dir.clone() else {
            return Err(WorktreeError::Unconfigured);
        };
        if turn_seq <= 0 {
            return Err(WorktreeError::InvalidRef("turn_seq must be positive"));
        }
        let cp_ref = Self::checkpoint_ref_name(session_id, turn_seq);
        let head_ref = Self::session_checkpoint_head_ref(session_id);
        validate_checkpoint_ref(&cp_ref)?;
        let parent_ref_owned = parent_checkpoint_ref.map(str::to_string);
        if let Some(ref p) = parent_ref_owned {
            validate_checkpoint_ref(p)?;
        }
        let worktree = worktree_path.to_path_buf();
        let sid = session_id.as_str().to_string();

        tokio::task::spawn_blocking(move || {
            let verified_wt = ensure_contained_in_root(&root_dir, &worktree)?;
            // Prefer the explicitly provided parent ref, else the session's active checkpoint HEAD
            // (which tracks rollbacks!), else the worktree's initial detached HEAD commit.
            let parent_sha = if let Some(ref p) = parent_ref_owned {
                run_git(&verified_wt, &["rev-parse", "--verify", p], &[])?
                    .trim()
                    .to_string()
            } else if let Ok(active_head) =
                run_git(&verified_wt, &["rev-parse", "--verify", &head_ref], &[])
            {
                active_head.trim().to_string()
            } else {
                run_git(&verified_wt, &["rev-parse", "--verify", "HEAD"], &[])?
                    .trim()
                    .to_string()
            };

            struct TempDirGuard(PathBuf);
            impl Drop for TempDirGuard {
                fn drop(&mut self) {
                    let _ = std::fs::remove_dir_all(&self.0);
                }
            }
            let tmp_dir = create_private_temp_dir("dispatch-git-idx")?;
            let _dir_guard = TempDirGuard(tmp_dir.clone());
            let tmp_index = tmp_dir.join("index");
            let tmp_index_str = tmp_index
                .to_str()
                .ok_or(WorktreeError::InvalidRef("non-UTF8 temp index path"))?;
            let idx_env = [("GIT_INDEX_FILE", tmp_index_str)];

            run_git(&verified_wt, &["read-tree", &parent_sha], &idx_env)?;
            run_git(&verified_wt, &["add", "-A"], &idx_env)?;
            let tree_sha = run_git(&verified_wt, &["write-tree"], &idx_env)?
                .trim()
                .to_string();

            let msg = format!("dispatch checkpoint {sid} turn {turn_seq}");
            let commit_env = [
                ("GIT_AUTHOR_NAME", "Dispatch"),
                ("GIT_AUTHOR_EMAIL", "dispatch@localhost"),
                ("GIT_COMMITTER_NAME", "Dispatch"),
                ("GIT_COMMITTER_EMAIL", "dispatch@localhost"),
            ];
            let commit_sha = run_git(
                &verified_wt,
                &["commit-tree", &tree_sha, "-p", &parent_sha, "-m", &msg],
                &commit_env,
            )?
            .trim()
            .to_string();

            run_git(&verified_wt, &["update-ref", &cp_ref, &commit_sha], &[])?;
            run_git(&verified_wt, &["update-ref", &head_ref, &commit_sha], &[])?;
            let stat = run_git(
                &verified_wt,
                &[
                    "diff",
                    "--no-ext-diff",
                    "--no-textconv",
                    "--no-color",
                    "--shortstat",
                    &parent_sha,
                    &cp_ref,
                    "--",
                ],
                &[],
            )
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

            Ok(CheckpointSnapshot {
                checkpoint_ref: cp_ref,
                commit_sha,
                summary: stat,
            })
        })
        .await
        .map_err(|_| WorktreeError::GitCommandFailed("checkpoint task panicked".to_string()))?
    }

    async fn diff_checkpoint(
        &self,
        worktree_path: &Path,
        checkpoint_ref: &str,
        parent_ref: Option<&str>,
    ) -> Result<CheckpointDiff, WorktreeError> {
        let Some(root_dir) = self.config.root_dir.clone() else {
            return Err(WorktreeError::Unconfigured);
        };
        validate_checkpoint_ref(checkpoint_ref)?;
        if let Some(p) = parent_ref {
            validate_checkpoint_ref(p)?;
        }
        let cp_ref = checkpoint_ref.to_string();
        let hinted_parent = parent_ref.map(str::to_string);
        let worktree = worktree_path.to_path_buf();
        let max_bytes = self.config.max_diff_bytes.max(1024);
        // Read a small safety window past `max_bytes` so secrets straddling the truncation
        // boundary are still read intact and redacted BEFORE final truncation to `max_bytes`.
        let read_limit = max_bytes.saturating_add(4096);

        tokio::task::spawn_blocking(move || {
            let verified_wt = ensure_contained_in_root(&root_dir, &worktree)?;
            // Always diff against the checkpoint commit's actual recorded Git parent (`<cp>^`)
            // so diffs remain accurate across rollbacks.
            let actual_parent_spec = format!("{cp_ref}^");
            let actual_parent_sha = run_git(
                &verified_wt,
                &["rev-parse", "--verify", &actual_parent_spec],
                &[],
            )?
            .trim()
            .to_string();
            let display_base_ref = match hinted_parent {
                Some(ref p)
                    if run_git(&verified_wt, &["rev-parse", "--verify", p], &[])
                        .ok()
                        .map(|s| s.trim().to_string())
                        .as_deref()
                        == Some(actual_parent_sha.as_str()) =>
                {
                    p.clone()
                }
                _ => actual_parent_spec,
            };
            let (stat, _) = run_git_bounded(
                &verified_wt,
                &[
                    "diff",
                    "--no-ext-diff",
                    "--no-textconv",
                    "--no-color",
                    "--stat",
                    &actual_parent_sha,
                    &cp_ref,
                    "--",
                ],
                16 * 1024,
            )?;
            let (raw_diff, exceeded_read_cap) = run_git_bounded(
                &verified_wt,
                &[
                    "diff",
                    "--no-ext-diff",
                    "--no-textconv",
                    "--no-color",
                    &actual_parent_sha,
                    &cp_ref,
                    "--",
                ],
                read_limit,
            )?;
            Ok(CheckpointDiff {
                checkpoint_ref: cp_ref,
                base_ref: display_base_ref,
                stat: stat.trim().to_string(),
                unified_diff: raw_diff,
                truncated: exceeded_read_cap,
                max_diff_bytes: max_bytes,
            })
        })
        .await
        .map_err(|_| WorktreeError::GitCommandFailed("diff task panicked".to_string()))?
    }

    async fn rollback_to_checkpoint(
        &self,
        worktree_path: &Path,
        checkpoint_ref: &str,
    ) -> Result<String, WorktreeError> {
        let Some(root_dir) = self.config.root_dir.clone() else {
            return Err(WorktreeError::Unconfigured);
        };
        validate_checkpoint_ref(checkpoint_ref)?;
        let cp_ref = checkpoint_ref.to_string();
        let worktree = worktree_path.to_path_buf();

        tokio::task::spawn_blocking(move || {
            let verified_wt = ensure_contained_in_root(&root_dir, &worktree)?;
            let sha = run_git(&verified_wt, &["rev-parse", "--verify", &cp_ref], &[])?
                .trim()
                .to_string();
            run_git(&verified_wt, &["read-tree", "--reset", "-u", &cp_ref], &[])?;
            run_git(&verified_wt, &["clean", "-fd"], &[])?;
            if let Some(head_ref) = checkpoint_head_ref_for_checkpoint(&cp_ref) {
                run_git(&verified_wt, &["update-ref", &head_ref, &sha], &[])?;
            }
            Ok(sha)
        })
        .await
        .map_err(|_| WorktreeError::GitCommandFailed("rollback task panicked".to_string()))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn init_temp_git_repo() -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path();
        run_git(path, &["init", "-b", "main"], &[]).expect("git init");
        std::fs::write(path.join("README.md"), "# Demo\n").expect("write readme");
        let env = [
            ("GIT_AUTHOR_NAME", "Dispatch"),
            ("GIT_AUTHOR_EMAIL", "dispatch@localhost"),
            ("GIT_COMMITTER_NAME", "Dispatch"),
            ("GIT_COMMITTER_EMAIL", "dispatch@localhost"),
        ];
        run_git(path, &["add", "README.md"], &[]).expect("git add");
        run_git(path, &["commit", "-m", "initial commit"], &env).expect("git commit");
        dir
    }

    #[tokio::test]
    async fn worktree_checkpoint_diff_and_rollback_roundtrip() {
        let source = init_temp_git_repo();
        let root = tempfile::tempdir().expect("root dir");
        let repo_id = RepoIdentifier::parse("acme/demo").unwrap();
        let cfg = ChatWorktreeConfig::new(root.path().to_path_buf())
            .with_repo_source(&repo_id, source.path().to_path_buf());
        let mgr = GitChatWorktreeManager::new(cfg);

        let sid = ChatSessionId::new("chat_wt_1").unwrap();
        let wt = mgr.ensure_worktree(&sid, &repo_id, "main").await.unwrap();
        assert!(wt.join("README.md").exists());

        // Turn 1 edits README.md and creates a new file.
        std::fs::write(wt.join("README.md"), "# Demo\nTurn 1 update\n").unwrap();
        std::fs::write(wt.join("notes.txt"), "turn 1 notes\n").unwrap();
        let cp1 = mgr.create_checkpoint(&wt, &sid, 1, None).await.unwrap();
        assert_eq!(cp1.checkpoint_ref, "refs/dispatch/checkpoints/chat_wt_1/1");
        assert!(!cp1.commit_sha.is_empty());

        let diff1 = mgr
            .diff_checkpoint(&wt, &cp1.checkpoint_ref, None)
            .await
            .unwrap();
        assert!(diff1.unified_diff.contains("Turn 1 update"));
        assert!(diff1.unified_diff.contains("turn 1 notes"));

        // Turn 2 modifies README.md further and adds an extra file.
        std::fs::write(wt.join("README.md"), "# Demo\nTurn 2 update\n").unwrap();
        std::fs::write(wt.join("extra.txt"), "remove on rollback\n").unwrap();
        let cp2 = mgr
            .create_checkpoint(&wt, &sid, 2, Some(&cp1.checkpoint_ref))
            .await
            .unwrap();
        let diff2 = mgr
            .diff_checkpoint(&wt, &cp2.checkpoint_ref, Some(&cp1.checkpoint_ref))
            .await
            .unwrap();
        assert!(diff2.unified_diff.contains("Turn 2 update"));
        assert!(diff2.unified_diff.contains("remove on rollback"));

        // Rollback to turn 1 restores README.md and cleans extra.txt.
        let restored_sha = mgr
            .rollback_to_checkpoint(&wt, &cp1.checkpoint_ref)
            .await
            .unwrap();
        assert_eq!(restored_sha, cp1.commit_sha);
        assert_eq!(
            std::fs::read_to_string(wt.join("README.md")).unwrap(),
            "# Demo\nTurn 1 update\n"
        );
        assert!(wt.join("notes.txt").exists());
        assert!(!wt.join("extra.txt").exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_command_bounded_drains_large_stdout_and_stderr_concurrently_without_deadlock() {
        // 1) Child writes >128 KiB to stderr AND >128 KiB to stdout simultaneously within cap.
        let (out, truncated) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            tokio::task::spawn_blocking(|| {
                let mut cmd = Command::new("/bin/sh");
                cmd.args([
                    "-c",
                    "(dd if=/dev/zero bs=1024 count=192 2>/dev/null | tr '\\0' 'E' >&2) & \
                     dd if=/dev/zero bs=1024 count=192 2>/dev/null | tr '\\0' 'O'; \
                     wait",
                ]);
                run_command_bounded(cmd, "diff", 256 * 1024)
            }),
        )
        .await
        .expect("bounded subprocess with >128 KiB stderr+stdout must not deadlock")
        .expect("blocking task panicked")
        .expect("command should succeed");

        assert!(!truncated);
        assert_eq!(out.len(), 192 * 1024);
        assert!(out.bytes().all(|b| b == b'O'));

        // 2) Same concurrent >128 KiB stderr+stdout flood when stdout exceeds cap: terminates
        //    cleanly with truncated output and no pipe deadlock.
        let (trunc_out, was_truncated) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            tokio::task::spawn_blocking(|| {
                let mut cmd = Command::new("/bin/sh");
                cmd.args([
                    "-c",
                    "(dd if=/dev/zero bs=1024 count=192 2>/dev/null | tr '\\0' 'E' >&2) & \
                     dd if=/dev/zero bs=1024 count=192 2>/dev/null | tr '\\0' 'O'; \
                     wait",
                ]);
                run_command_bounded(cmd, "diff", 4096)
            }),
        )
        .await
        .expect("truncated subprocess with >128 KiB stderr+stdout must not deadlock")
        .expect("blocking task panicked")
        .expect("truncated command should return bounded output");

        assert!(was_truncated);
        assert_eq!(trunc_out.len(), 4096);
        assert!(trunc_out.bytes().all(|b| b == b'O'));

        // 3) Failing subprocess writing >128 KiB to stderr after closing stdout must still drain
        //    stderr to EOF without blocking `wait()` and surface a bounded error snippet.
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            tokio::task::spawn_blocking(|| {
                let mut cmd = Command::new("/bin/sh");
                cmd.args([
                    "-c",
                    "exec >&-; \
                     printf 'boom-prefix: ' >&2; \
                     dd if=/dev/zero bs=1024 count=192 2>/dev/null | tr '\\0' 'X' >&2; \
                     exit 2",
                ]);
                run_command_bounded(cmd, "diff", 64 * 1024)
            }),
        )
        .await
        .expect("failing subprocess with >128 KiB stderr must not deadlock")
        .expect("blocking task panicked")
        .expect_err("non-zero exit must return error");

        let msg = err.to_string();
        assert!(
            msg.contains("boom-prefix:"),
            "error should retain bounded stderr prefix, got: {msg}"
        );

        // 4) Truncated stdout when a surviving descendant still holds stderr open MUST return
        //    promptly without blocking indefinitely in `stderr_handle.join()`.
        let pid_dir = tempfile::tempdir().expect("temp pid dir");
        let pid_file = pid_dir.path().join("descendant.pid");
        let pid_file_for_cmd = pid_file.clone();
        let (helper_out, helper_truncated) = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            tokio::task::spawn_blocking(move || {
                let mut cmd = Command::new("/bin/sh");
                cmd.env("PID_FILE", &pid_file_for_cmd).args([
                    "-c",
                    "(sleep 30 </dev/null >/dev/null & echo $! > \"$PID_FILE\") ; \
                     dd if=/dev/zero bs=1024 count=64 2>/dev/null | tr '\\0' 'Z'",
                ]);
                run_command_bounded(cmd, "diff", 1024)
            }),
        )
        .await
        .expect("bounded truncation must not block on descendant holding stderr open")
        .expect("blocking task panicked")
        .expect("truncated command should succeed");
        let raw_pid = std::fs::read_to_string(&pid_file).expect("descendant pid file written");
        let desc_pid: u32 = raw_pid
            .trim()
            .parse()
            .expect("descendant pid file must contain background sleep PID");
        let kill_output = Command::new("/bin/sh")
            .args(["-c", "kill -KILL \"$1\"", "_", &desc_pid.to_string()])
            .env("LC_ALL", "C")
            .env("LANG", "C")
            .output()
            .expect("invoke kill -KILL for descendant PID");
        let kill_stderr = String::from_utf8_lossy(&kill_output.stderr);
        let kill_already_dead = kill_output.status.code() == Some(1)
            && kill_stderr.to_ascii_lowercase().contains("no such process");
        assert!(
            kill_output.status.success() || kill_already_dead,
            "failed to kill descendant PID {desc_pid}: status={:?}, stderr={kill_stderr}",
            kill_output.status
        );
        let exit_deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let probe = Command::new("/bin/sh")
                .args(["-c", "kill -0 \"$1\"", "_", &desc_pid.to_string()])
                .env("LC_ALL", "C")
                .env("LANG", "C")
                .output()
                .expect("invoke kill -0 for descendant PID");
            let probe_stderr = String::from_utf8_lossy(&probe.stderr);
            if probe.status.code() == Some(1)
                && probe_stderr
                    .to_ascii_lowercase()
                    .contains("no such process")
            {
                break;
            }
            assert!(
                probe.status.success(),
                "unexpected kill -0 failure for descendant PID {desc_pid}: status={:?}, stderr={probe_stderr}",
                probe.status
            );
            assert!(
                std::time::Instant::now() < exit_deadline,
                "timed out waiting for descendant PID {desc_pid} to exit after SIGKILL"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(helper_truncated);
        assert_eq!(helper_out.len(), 1024);
        assert!(helper_out.bytes().all(|b| b == b'Z'));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn diff_checkpoint_ignores_repo_ext_diff_and_textconv_helpers() {
        let source = init_temp_git_repo();
        let root = tempfile::tempdir().expect("root dir");
        let repo_id = RepoIdentifier::parse("acme/extdiff").unwrap();
        let cfg = ChatWorktreeConfig::new(root.path().to_path_buf())
            .with_repo_source(&repo_id, source.path().to_path_buf());
        let mgr = GitChatWorktreeManager::new(cfg);

        let sid = ChatSessionId::new("chat_extdiff_1").unwrap();
        let wt = mgr.ensure_worktree(&sid, &repo_id, "main").await.unwrap();

        // Configure failing external diff and textconv helpers in the repo config; `--no-ext-diff`
        // and `--no-textconv` MUST bypass them cleanly.
        run_git(&wt, &["config", "diff.external", "/bin/false"], &[]).unwrap();
        run_git(&wt, &["config", "diff.custom.textconv", "/bin/false"], &[]).unwrap();
        std::fs::write(wt.join(".gitattributes"), "*.txt diff=custom\n").unwrap();
        std::fs::write(wt.join("sample.txt"), "safe diff content\n").unwrap();

        let cp = mgr.create_checkpoint(&wt, &sid, 1, None).await.unwrap();
        let diff = mgr
            .diff_checkpoint(&wt, &cp.checkpoint_ref, None)
            .await
            .expect("diff_checkpoint must bypass diff.external and textconv");
        assert!(diff.unified_diff.contains("safe diff content"));
    }
}
