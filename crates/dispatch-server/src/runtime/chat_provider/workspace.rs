//! Workspace lexical/canonical path normalization, confinement checks, sensitive-path
//! predicates, protected `.git` control-path guards, and workspace Git configuration safety.

use std::path::{Path, PathBuf};

/// Lexically normalizes an absolute path without requiring filesystem existence, returning `None`
/// if `..` traversal attempts to escape above the root or if the path is not absolute.
pub(super) fn normalize_absolute_lexical_path(path: &Path) -> Option<PathBuf> {
    use std::path::Component;
    let mut normalized = PathBuf::new();
    let mut saw_root = false;
    let mut depth: usize = 0;
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => normalized.push(p.as_os_str()),
            Component::RootDir => {
                normalized.push(comp.as_os_str());
                saw_root = true;
            }
            Component::CurDir => {}
            Component::ParentDir => {
                if depth == 0 {
                    return None;
                }
                normalized.pop();
                depth -= 1;
            }
            Component::Normal(seg) => {
                normalized.push(seg);
                depth += 1;
            }
        }
    }
    saw_root.then_some(normalized)
}

/// Returns `true` when `raw_path` resolves strictly within `workspace_root` (rejecting empty/NUL
/// paths, ANY `..` parent-directory traversal component, absolute paths outside `workspace_root`,
/// and live or dangling symlink escapes when `workspace_root` exists on disk).
pub(super) fn is_path_strictly_within_workspace(raw_path: &str, workspace_root: &Path) -> bool {
    use std::path::Component;
    let trimmed = raw_path.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return false;
    }
    let Some(norm_root) = normalize_absolute_lexical_path(workspace_root) else {
        return false;
    };
    let candidate = Path::new(trimmed);
    // Reject ANY `..` component to prevent lexical-vs-POSIX divergence across symlinks
    // (e.g., `symlink_to_outside/../target`); those always route to human approval.
    if candidate
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return false;
    }
    let joined = if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        norm_root.join(candidate)
    };
    let Some(norm_target) = normalize_absolute_lexical_path(&joined) else {
        return false;
    };
    if !norm_target.starts_with(&norm_root) {
        return false;
    }
    // When `workspace_root` exists on disk, guard against both live AND dangling symlink escapes
    // on the target or its nearest existing ancestor using `symlink_metadata`.
    if let Ok(canon_root) = std::fs::canonicalize(&norm_root) {
        let mut probe = norm_target.as_path();
        loop {
            match std::fs::symlink_metadata(probe) {
                Ok(_) => {
                    let Ok(canon_probe) = std::fs::canonicalize(probe) else {
                        return false;
                    };
                    if !canon_probe.starts_with(&canon_root) {
                        return false;
                    }
                    break;
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    let Some(parent) = probe.parent() else {
                        return false;
                    };
                    probe = parent;
                }
                Err(_) => return false,
            }
        }
    }
    true
}

/// Resolves a validated `cwd` value against `workspace_root`, returning `None` if it is not
/// strictly confined within `workspace_root`.
fn resolve_confined_cwd(raw_cwd: &str, workspace_root: &Path) -> Option<PathBuf> {
    if !is_path_strictly_within_workspace(raw_cwd, workspace_root) {
        return None;
    }
    let norm_root = normalize_absolute_lexical_path(workspace_root)?;
    let p = Path::new(raw_cwd.trim());
    let joined = if p.is_absolute() {
        p.to_path_buf()
    } else {
        norm_root.join(p)
    };
    normalize_absolute_lexical_path(&joined)
}

/// Returns `true` when `path` contains a `.git` path component (case-insensitive) — covering
/// `.git` itself (including worktree gitfiles), `.git/hooks/*`, `.git/config`,
/// `.git/config.worktree`, nested submodule/worktree control files
/// (`.git/modules/<name>/hooks/*`, `.git/worktrees/<name>/config.worktree`), and any other
/// Git internal metadata that must never be auto-approved for writes or used as a command `cwd`.
pub(super) fn is_protected_git_control_path(path: &Path) -> bool {
    path.components().any(|c| match c {
        std::path::Component::Normal(seg) => seg.to_string_lossy().eq_ignore_ascii_case(".git"),
        _ => false,
    })
}

/// Returns `true` when `raw_path` (lexically or via any symlink ancestor within `workspace_root`)
/// resolves to a protected Git control path (any path containing a `.git` component), failing
/// closed on canonicalization errors when `workspace_root` exists on disk.
pub(super) fn is_path_protected_git_control_target(raw_path: &str, workspace_root: &Path) -> bool {
    let trimmed = raw_path.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return true;
    }
    let Some(norm_root) = normalize_absolute_lexical_path(workspace_root) else {
        return true;
    };
    let candidate = Path::new(trimmed);
    let joined = if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        norm_root.join(candidate)
    };
    let Some(norm_target) = normalize_absolute_lexical_path(&joined) else {
        return true;
    };
    if is_protected_git_control_path(&norm_target) {
        return true;
    }
    match std::fs::canonicalize(&norm_root) {
        Ok(_) => {
            let mut probe = norm_target.as_path();
            let mut missing_tail: Vec<std::ffi::OsString> = Vec::new();
            loop {
                match std::fs::symlink_metadata(probe) {
                    Ok(_) => {
                        let Ok(mut canon_probe) = std::fs::canonicalize(probe) else {
                            return true;
                        };
                        if is_protected_git_control_path(&canon_probe) {
                            return true;
                        }
                        for seg in missing_tail.into_iter().rev() {
                            canon_probe.push(seg);
                        }
                        if is_protected_git_control_path(&canon_probe) {
                            return true;
                        }
                        break;
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        let Some(name) = probe.file_name() else {
                            return true;
                        };
                        missing_tail.push(name.to_os_string());
                        let Some(parent) = probe.parent() else {
                            return true;
                        };
                        probe = parent;
                    }
                    Err(_) => return true,
                }
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return true,
    }
    false
}

/// Verifies every path in `paths` stays strictly confined to `workspace_root`, ALSO resolving
/// relative target paths against every validated `cwd` in `resolved_cwds` so subdirectory `cwd`
/// and relative symlink escapes are caught, and rejecting writes targeting `.git/hooks` or
/// `.git/config`.
fn all_paths_confined_under_workspace_and_cwds(
    paths: &[String],
    ws: &Path,
    resolved_cwds: &[PathBuf],
) -> bool {
    if paths.is_empty() {
        return false;
    }
    for raw in paths {
        if !is_path_strictly_within_workspace(raw, ws)
            || is_path_protected_git_control_target(raw, ws)
        {
            return false;
        }
        let trimmed = raw.trim();
        if !Path::new(trimmed).is_absolute() {
            for cwd in resolved_cwds {
                let joined = cwd.join(trimmed);
                let Some(joined_str) = joined.to_str() else {
                    return false;
                };
                if !is_path_strictly_within_workspace(joined_str, ws)
                    || is_path_protected_git_control_target(joined_str, ws)
                {
                    return false;
                }
            }
        }
    }
    true
}

pub(super) fn verify_paths_and_cwds_confined(
    paths: &[String],
    raw_cwds: &[String],
    ws: &Path,
) -> bool {
    let mut resolved_cwds = Vec::with_capacity(raw_cwds.len());
    for raw_cwd in raw_cwds {
        let Some(resolved) = resolve_confined_cwd(raw_cwd, ws) else {
            return false;
        };
        if is_path_protected_git_control_target(raw_cwd, ws)
            || is_protected_git_control_path(&resolved)
            || resolved
                .to_str()
                .is_none_or(|s| is_path_protected_git_control_target(s, ws))
        {
            return false;
        }
        resolved_cwds.push(resolved);
    }
    all_paths_confined_under_workspace_and_cwds(paths, ws, &resolved_cwds)
}

pub(super) fn is_windows_drive_or_unc_path(trimmed: &str) -> bool {
    if trimmed.starts_with("\\\\") || trimmed.starts_with("//") || trimmed.starts_with('\\') {
        return true;
    }
    let bytes = trimmed.as_bytes();
    bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':'
}

fn is_absolute_or_home_path(trimmed: &str) -> bool {
    if trimmed.is_empty() {
        return false;
    }
    trimmed.starts_with('/')
        || trimmed.starts_with('~')
        || is_windows_drive_or_unc_path(trimmed)
        || Path::new(trimmed).is_absolute()
}

pub(super) fn is_sensitive_path_segment(seg_lower: &str) -> bool {
    if seg_lower.is_empty() {
        return false;
    }
    // Reject hidden dotfile/dotdir inspection targets (`.git`, `.env*`, `.ssh`, `.netrc`,
    // `.pgpass`, `.npmrc`, `.secrets`, `.aws`, etc.) while keeping `.` and `..` handled
    // explicitly by traversal/confinement checks.
    if seg_lower.starts_with('.') && seg_lower != "." && seg_lower != ".." {
        return true;
    }
    if seg_lower.ends_with(".env")
        || seg_lower == "id_rsa"
        || seg_lower.starts_with("id_rsa.")
        || seg_lower == "id_ed25519"
        || seg_lower.starts_with("id_ed25519.")
        || seg_lower == "id_ecdsa"
        || seg_lower.starts_with("id_ecdsa.")
        || seg_lower == "auth.json"
        || seg_lower == "host.json"
        || seg_lower.contains("credential")
        || seg_lower.contains("oauth")
        || seg_lower.contains("token")
        || seg_lower.contains("secret")
        || seg_lower.contains("private_key")
        || seg_lower.contains("private-key")
        || seg_lower.ends_with(".pem")
        || seg_lower.ends_with(".key")
        || seg_lower.ends_with(".p12")
        || seg_lower.ends_with(".pfx")
    {
        return true;
    }
    false
}

/// Returns `true` when `candidate` targets a sensitive secret/credential/dotfile path, contains
/// `..` traversal, uses home/Windows-drive expansion, or escapes `workspace_root` (or uses ANY
/// absolute path when `workspace_root` is `None`).
pub(super) fn is_sensitive_path_or_arg(candidate: &str, workspace_root: Option<&str>) -> bool {
    let trimmed = candidate.trim();
    if trimmed.is_empty() {
        return false;
    }
    if trimmed
        .bytes()
        .any(|b| b == 0 || b == b'\n' || b == b'\r' || (b < 0x20 && b != b'\t') || b == 0x7f)
    {
        return true;
    }

    // Reject home-directory expansion (`~`, `~/...`, `~user/...`) and Windows drive/UNC paths.
    if trimmed.starts_with('~') || is_windows_drive_or_unc_path(trimmed) {
        return true;
    }

    let lower = trimmed.to_ascii_lowercase();
    if lower == "/etc/shadow"
        || lower == "/etc/passwd"
        || lower.ends_with("/etc/shadow")
        || lower.ends_with("/etc/passwd")
        || lower == "etc/shadow"
        || lower == "etc/passwd"
    {
        return true;
    }

    // Reject `..` traversal in any segment unconditionally.
    if lower.split(['/', '\\']).any(|seg| seg == "..") {
        return true;
    }

    // Check confinement BEFORE checking dotfile/sensitive segments so an absolute path strictly
    // inside a workspace root whose own parent path contains a hidden directory (e.g.
    // `/tmp/.tmpXXXXXX/...` or `/.../.t3/worktrees/...`) inspects the workspace-relative suffix
    // rather than rejecting the workspace root's own ancestors.
    let inspect_target_owned: Option<String> = if let Some(ws_str) = workspace_root {
        let ws = Path::new(ws_str);
        if is_absolute_or_home_path(trimmed) {
            if !is_path_strictly_within_workspace(trimmed, ws) {
                return true;
            }
            let norm_root = normalize_absolute_lexical_path(ws);
            let norm_target = normalize_absolute_lexical_path(Path::new(trimmed));
            match (norm_root, norm_target) {
                (Some(r), Some(t)) => match t.strip_prefix(&r) {
                    Ok(rel) => Some(rel.to_string_lossy().into_owned()),
                    Err(_) => return true,
                },
                _ => return true,
            }
        } else {
            None
        }
    } else if is_absolute_or_home_path(trimmed) {
        // When no workspace root is bound, reject ALL absolute paths fail-closed.
        return true;
    } else {
        None
    };

    let inspect_lower = inspect_target_owned
        .as_deref()
        .map(str::to_ascii_lowercase)
        .unwrap_or(lower);
    for seg in inspect_lower.split(['/', '\\']) {
        if seg == ".." || is_sensitive_path_segment(seg) {
            return true;
        }
    }

    // Also inspect git revision-qualified file specs such as `HEAD:.env`, `HEAD:.git/config`,
    // `HEAD:/etc/passwd`, or `main:config/auth.json`.
    if let Some((_, rhs)) = trimmed.split_once(':')
        && !rhs.is_empty()
        && !trimmed.starts_with('/')
    {
        if is_absolute_or_home_path(rhs.trim()) {
            return true;
        }
        let rhs_lower = rhs.to_ascii_lowercase();
        for seg in rhs_lower.split(['/', '\\']) {
            if seg == ".." || is_sensitive_path_segment(seg) {
                return true;
            }
        }
    }

    false
}

/// Returns `true` when `s` contains shell glob or brace-expansion metacharacters that must
/// never appear in a read-only path operand (even when quoted or passed via argv).
pub(super) fn contains_path_glob_or_brace_chars(s: &str) -> bool {
    s.bytes()
        .any(|b| matches!(b, b'*' | b'?' | b'[' | b']' | b'{' | b'}'))
}

/// Validates that `workspace_root` is `Some` and points to an existing absolute directory on disk,
/// returning its canonicalized path. Always returns `None` (fail closed) when `workspace_root` is
/// absent, relative, missing, or not a directory.
pub(super) fn canonical_existing_workspace_root(workspace_root: Option<&str>) -> Option<PathBuf> {
    let raw = workspace_root?.trim();
    if raw.is_empty() || raw.contains('\0') {
        return None;
    }
    let ws = Path::new(raw);
    if !ws.is_absolute() {
        return None;
    }
    let meta = std::fs::metadata(ws).ok()?;
    if !meta.is_dir() {
        return None;
    }
    std::fs::canonicalize(ws).ok()
}

fn is_git_config_file_safe(config_path: &Path, expected_parent_dir: &Path) -> bool {
    const FORBIDDEN_GIT_CONFIG_SECTIONS: &[&str] = &[
        "blame",
        "extensions",
        "pager",
        "gpg",
        "diff",
        "merge",
        "include",
        "includeif",
        "credential",
        "filter",
        "alias",
        "url",
        "insteadof",
        "submodule",
        "http",
    ];
    const FORBIDDEN_GIT_CONFIG_KEYS: &[&str] = &[
        "ignorerevsfile",
        "ignore_revs_file",
        "program",
        "showsignature",
        "worktree",
        "fsmonitor",
        "external",
        "textconv",
        "pager",
        "sshcommand",
        "askpass",
        "hookspath",
        "editor",
        "sequenceeditor",
        "filter",
        "command",
        "proxy",
        "include",
        "clean",
        "smudge",
        "process",
        "helper",
        "driver",
        "uploadpack",
        "receivepack",
    ];

    let Ok(cfg_meta) = std::fs::symlink_metadata(config_path) else {
        return false;
    };
    if cfg_meta.file_type().is_symlink() || !cfg_meta.is_file() {
        return false;
    }
    let Ok(canon_cfg) = std::fs::canonicalize(config_path) else {
        return false;
    };
    if !canon_cfg.starts_with(expected_parent_dir) {
        return false;
    }
    let Ok(contents) = std::fs::read_to_string(&canon_cfg) else {
        return false;
    };

    for raw_line in contents.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with(';') {
            continue;
        }
        // Fail closed on NUL bytes, key-line continuations, or ANY line containing more than one
        // `[` character (blocking multi-section header lines like `[core] [include]`).
        if trimmed.contains('\0')
            || (!trimmed.contains('=') && trimmed.ends_with('\\'))
            || trimmed.bytes().filter(|&b| b == b'[').count() > 1
        {
            return false;
        }
        let lower = trimmed.to_ascii_lowercase();
        let remainder = if lower.starts_with('[') {
            let Some(end_bracket) = lower.find(']') else {
                return false;
            };
            let section_inner = lower[1..end_bracket].trim();
            if section_inner.is_empty()
                || FORBIDDEN_GIT_CONFIG_SECTIONS
                    .iter()
                    .any(|bad| section_inner.starts_with(bad))
            {
                return false;
            }
            lower[end_bracket + 1..].trim()
        } else {
            if lower.contains('[') {
                return false;
            }
            lower.as_str()
        };
        if remainder.is_empty() || remainder.starts_with('#') || remainder.starts_with(';') {
            continue;
        }
        let key_part = remainder
            .split_once('=')
            .map(|(lhs, _)| lhs)
            .unwrap_or(remainder)
            .trim();
        if FORBIDDEN_GIT_CONFIG_KEYS
            .iter()
            .any(|bad| key_part.contains(bad))
        {
            return false;
        }
    }

    true
}

/// Fail-closed check ensuring `<git_dir>/config` inside `workspace_root` does not configure
/// helper binaries (`fsmonitor`, `external`, `textconv`, `pager`, `sshcommand`, `askpass`,
/// `hookspath`, `editor`, `sequenceeditor`, `filter`, `include`, etc.) and that `.git` is a
/// real directory strictly within `workspace_root` (never walking above `workspace_root` and
/// rejecting `.git` symlinks or `.git` files pointing outside).
pub(super) fn is_workspace_git_config_safe_for_read_only(
    workspace_root: &Path,
    git_cwd: &Path,
) -> bool {
    let Ok(canon_root) = std::fs::canonicalize(workspace_root) else {
        return false;
    };
    let Ok(root_meta) = std::fs::metadata(&canon_root) else {
        return false;
    };
    if !root_meta.is_dir() {
        return false;
    }
    let Ok(canon_cwd) = std::fs::canonicalize(git_cwd) else {
        return false;
    };
    let Ok(cwd_meta) = std::fs::metadata(&canon_cwd) else {
        return false;
    };
    if !cwd_meta.is_dir() || !canon_cwd.starts_with(&canon_root) {
        return false;
    }

    let mut cur = canon_cwd.as_path();
    let git_dir = loop {
        let candidate = cur.join(".git");
        match std::fs::symlink_metadata(&candidate) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    return false;
                }
                let Ok(canon_git) = std::fs::canonicalize(&candidate) else {
                    return false;
                };
                if !canon_git.starts_with(&canon_root) {
                    return false;
                }
                break canon_git;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if cur == canon_root {
                    return false;
                }
                let Some(parent) = cur.parent() else {
                    return false;
                };
                if !parent.starts_with(&canon_root) {
                    return false;
                }
                cur = parent;
            }
            Err(_) => return false,
        }
    };

    // Fail closed if `<git_dir>/config.worktree` exists, is a symlink, or cannot be inspected.
    let worktree_config_path = git_dir.join("config.worktree");
    match std::fs::symlink_metadata(&worktree_config_path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        _ => return false,
    }

    // Fail closed if `<git_dir>/commondir` exists, is a symlink, or cannot be inspected, since
    // Git resolves shared config/objects/hooks via `commondir` outside `<git_dir>`.
    let commondir_path = git_dir.join("commondir");
    match std::fs::symlink_metadata(&commondir_path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        _ => return false,
    }

    is_git_config_file_safe(&git_dir.join("config"), &git_dir)
}

/// Fail-closed check for bound-workspace `AutoEdit` git commands: supports both normal `.git`
/// directories and Git worktree `.git` pointer files (`gitdir: <path>`, resolving optional
/// `commondir`) while enforcing the same safe `config` check on the resolved repo config.
pub(super) fn is_workspace_git_config_safe_for_auto_edit(
    workspace_root: &Path,
    git_cwd: &Path,
) -> bool {
    let Ok(canon_root) = std::fs::canonicalize(workspace_root) else {
        return false;
    };
    let Ok(root_meta) = std::fs::metadata(&canon_root) else {
        return false;
    };
    if !root_meta.is_dir() {
        return false;
    }
    let Ok(canon_cwd) = std::fs::canonicalize(git_cwd) else {
        return false;
    };
    let Ok(cwd_meta) = std::fs::metadata(&canon_cwd) else {
        return false;
    };
    if !cwd_meta.is_dir() || !canon_cwd.starts_with(&canon_root) {
        return false;
    }

    let mut cur = canon_cwd.as_path();
    let (candidate, meta, git_container_dir) = loop {
        let candidate = cur.join(".git");
        match std::fs::symlink_metadata(&candidate) {
            Ok(meta) => break (candidate, meta, cur),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if cur == canon_root {
                    return false;
                }
                let Some(parent) = cur.parent() else {
                    return false;
                };
                if !parent.starts_with(&canon_root) {
                    return false;
                }
                cur = parent;
            }
            Err(_) => return false,
        }
    };

    if meta.file_type().is_symlink() {
        return false;
    }

    if meta.is_dir() {
        let Ok(canon_git) = std::fs::canonicalize(&candidate) else {
            return false;
        };
        if !canon_git.starts_with(&canon_root) {
            return false;
        }
        if !matches!(
            std::fs::symlink_metadata(canon_git.join("config.worktree")),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound
        ) {
            return false;
        }
        if !matches!(
            std::fs::symlink_metadata(canon_git.join("commondir")),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound
        ) {
            return false;
        }
        return is_git_config_file_safe(&canon_git.join("config"), &canon_git);
    }

    if !meta.is_file() {
        return false;
    }

    let Ok(dot_git_contents) = std::fs::read_to_string(&candidate) else {
        return false;
    };
    let Some(raw_gitdir) = dot_git_contents
        .trim_end_matches(['\r', '\n'])
        .strip_prefix("gitdir:")
    else {
        return false;
    };
    if raw_gitdir.contains('\n') || raw_gitdir.contains('\r') || raw_gitdir.contains('\0') {
        return false;
    }
    let raw_gitdir = raw_gitdir.trim().trim_end_matches(['/', '\\']);
    if raw_gitdir.is_empty() {
        return false;
    }
    let gitdir_path = {
        let p = Path::new(raw_gitdir);
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            git_container_dir.join(p)
        }
    };
    let Ok(gd_meta) = std::fs::symlink_metadata(&gitdir_path) else {
        return false;
    };
    if gd_meta.file_type().is_symlink() || !gd_meta.is_dir() {
        return false;
    }
    let Ok(canon_git_dir) = std::fs::canonicalize(&gitdir_path) else {
        return false;
    };

    if !matches!(
        std::fs::symlink_metadata(canon_git_dir.join("config.worktree")),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound
    ) {
        return false;
    }

    let commondir_path = canon_git_dir.join("commondir");
    let config_dir = match std::fs::symlink_metadata(&commondir_path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => canon_git_dir.clone(),
        Ok(cm_meta) => {
            if cm_meta.file_type().is_symlink() || !cm_meta.is_file() {
                return false;
            }
            let Ok(common_contents) = std::fs::read_to_string(&commondir_path) else {
                return false;
            };
            let raw_common = common_contents.trim_end_matches(['\r', '\n']);
            if raw_common.contains('\n') || raw_common.contains('\r') || raw_common.contains('\0') {
                return false;
            }
            let raw_common = raw_common.trim().trim_end_matches(['/', '\\']);
            if raw_common.is_empty() {
                return false;
            }
            let resolved_common = {
                let p = Path::new(raw_common);
                if p.is_absolute() {
                    p.to_path_buf()
                } else {
                    canon_git_dir.join(p)
                }
            };
            let Ok(common_meta) = std::fs::symlink_metadata(&resolved_common) else {
                return false;
            };
            if common_meta.file_type().is_symlink() || !common_meta.is_dir() {
                return false;
            }
            let Ok(canon_common) = std::fs::canonicalize(&resolved_common) else {
                return false;
            };
            if !matches!(
                std::fs::symlink_metadata(canon_common.join("config.worktree")),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound
            ) {
                return false;
            }
            let local_cfg = canon_git_dir.join("config");
            if !matches!(
                std::fs::symlink_metadata(&local_cfg),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound
            ) && !is_git_config_file_safe(&local_cfg, &canon_git_dir)
            {
                return false;
            }
            canon_common
        }
        Err(_) => return false,
    };

    is_git_config_file_safe(&config_dir.join("config"), &config_dir)
}
