//! Workspace-confined shell command verification for bound-workspace `AutoEdit` across
//! ACP `session/request_permission` and Codex `item/commandExecution/requestApproval`.

use std::path::{Path, PathBuf};

use dispatch_core::RuntimeKind;
use serde_json::Value;

use super::super::workspace::{
    canonical_existing_workspace_root, is_path_protected_git_control_target,
    is_protected_git_control_path, is_windows_drive_or_unc_path,
    is_workspace_git_config_safe_for_auto_edit, normalize_absolute_lexical_path,
};
use super::cursor_correlation::parse_cursor_allowlist_descriptor_content;
use super::dispatch_mcp::acp_permission_looks_like_mcp;
use super::facts::{
    collect_object_values, contains_whitespace_padded_key, normalize_acp_raw_input_objects,
};
use super::read_only::{
    ACP_READ_ONLY_COMMAND_VALUE_KEYS, ACP_READ_ONLY_CWD_KEYS, ALLOWED_ACP_READ_ONLY_COMMAND_KEYS,
    ALLOWED_CODEX_READ_ONLY_COMMAND_KEYS, CODEX_READ_ONLY_COMMAND_VALUE_KEYS,
    CODEX_READ_ONLY_CWD_KEYS, extract_read_only_container_paths, object_non_null_keys_allowed,
    validate_read_only_command_metadata_values,
};
use super::shell::{ALLOWED_NATIVE_EXECUTE_TOOL_NAMES, is_shell_wrapper_binary};

// ---------------------------------------------------------------------------
// Workspace-confined shell command verification for bound-workspace `AutoEdit`
// ---------------------------------------------------------------------------

const MAX_WORKSPACE_COMMAND_BYTES: usize = 16 * 1024;
const MAX_WORKSPACE_COMMAND_SEGMENTS: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkspaceSegmentSeparator {
    And,
    Or,
    Semi,
    Pipe,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum WorkspaceRedirection {
    FdDup,
    File(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WorkspaceShellSegment {
    tokens: Vec<String>,
    redirections: Vec<WorkspaceRedirection>,
    next_sep: Option<WorkspaceSegmentSeparator>,
}

const WORKSPACE_SAFE_FILE_COMMANDS: &[&str] = &[
    "ls", "pwd", "cat", "head", "tail", "rg", "grep", "find", "wc", "sort", "uniq", "cut", "tr",
    "diff", "stat", "file", "tree", "echo", "printf", "date", "uname", "whoami", "mkdir", "touch",
    "cp", "mv", "rm", "rmdir", "true", "false",
];

const WORKSPACE_FORBIDDEN_NODE_SCRIPTS: &[&str] = &[
    "publish",
    "login",
    "logout",
    "unpublish",
    "deploy",
    "token",
    "owner",
    "access",
    "deprecate",
    "config",
    "set",
];

const WORKSPACE_FORBIDDEN_NODE_SCRIPT_SUBSTRINGS: &[&str] = &[
    "publish",
    "unpublish",
    "deploy",
    "release",
    "login",
    "logout",
    "token",
    "push",
];

const WORKSPACE_PATH_FLAGS: &[&str] = &[
    "-C",
    "--cwd",
    "--chdir",
    "--prefix",
    "--manifest-path",
    "--target-dir",
    "--out-dir",
    "--outDir",
    "--outFile",
    "--rootDir",
    "--tsBuildInfoFile",
    "--git-dir",
    "--work-tree",
    "-t",
    "-T",
    "--target-directory",
    "-d",
    "-f",
    "--file",
    "-o",
    "--output",
    "--output-file",
    "-i",
    "--input",
    "--dir",
    "--directory",
    "--path",
    "--root",
    "--rootdir",
    "--basetemp",
    "--confcutdir",
    "--config",
    "--project",
    "--files-from",
    "--exclude-from",
];

fn is_workspace_shell_wrapper_binary(program: &str) -> bool {
    is_shell_wrapper_binary(program)
        || matches!(
            program,
            "zsh" | "/bin/zsh" | "/usr/bin/zsh" | "/usr/local/bin/zsh"
        )
}

fn is_workspace_single_level_shell_wrapper(argv: &[String]) -> bool {
    argv.len() == 3
        && is_workspace_shell_wrapper_binary(argv[0].as_str())
        && matches!(argv[1].as_str(), "-c" | "-lc")
}

/// Fail-closed quote-aware parser for workspace-confined shell commands under `AutoEdit`.
///
/// Supports `&&`, `||`, `;`, `|` chains/pipelines and safe redirections (`2>&1`, `1>&2`, `>`,
/// `>>`, `<`, `1>`, `1>>`, `2>`, `2>>`). Rejects control chars/newlines, unclosed quotes,
/// variable/command substitution (`$`, `` ` `` outside single quotes), subshells `(`, `)`,
/// process substitution `<(`, `>(`, heredocs `<<`, brace expansion `{`, `}`, unquoted `\`, `!`,
/// `#`, standalone `&`, `|&`, and malformed/empty segments.
fn parse_workspace_confined_shell_segments(command: &str) -> Option<Vec<WorkspaceShellSegment>> {
    if command.is_empty()
        || command.len() > MAX_WORKSPACE_COMMAND_BYTES
        || command.trim().is_empty()
        || command
            .bytes()
            .any(|b| b == 0 || b == b'\n' || b == b'\r' || (b < 0x20 && b != b'\t') || b == 0x7f)
    {
        return None;
    }

    let mut segments: Vec<WorkspaceShellSegment> = Vec::new();
    let mut tokens: Vec<String> = Vec::new();
    let mut redirections: Vec<WorkspaceRedirection> = Vec::new();
    let mut current = String::new();
    let mut in_token = false;
    let mut token_had_quote = false;
    let mut pending_redir_file = false;
    let mut quote: Option<char> = None;

    let bytes = command.as_bytes();
    let len = bytes.len();
    let mut idx = 0usize;

    let finish_token = |tokens: &mut Vec<String>,
                        redirections: &mut Vec<WorkspaceRedirection>,
                        current: &mut String,
                        in_token: &mut bool,
                        token_had_quote: &mut bool,
                        pending_redir_file: &mut bool|
     -> bool {
        if !*in_token {
            return true;
        }
        let tok = std::mem::take(current);
        *in_token = false;
        *token_had_quote = false;
        if *pending_redir_file {
            if tok.is_empty() {
                return false;
            }
            redirections.push(WorkspaceRedirection::File(tok));
            *pending_redir_file = false;
        } else {
            tokens.push(tok);
        }
        true
    };

    while idx < len {
        let ch = command[idx..].chars().next()?;
        match quote {
            Some('\'') => {
                if ch == '\'' {
                    quote = None;
                } else {
                    current.push(ch);
                }
                idx += ch.len_utf8();
            }
            Some('"') => {
                if ch == '"' {
                    quote = None;
                    idx += 1;
                } else if ch == '$' || ch == '`' {
                    return None;
                } else if ch == '\\' {
                    if bytes.get(idx + 1) == Some(&b'"') {
                        current.push('"');
                        idx += 2;
                    } else {
                        return None;
                    }
                } else {
                    current.push(ch);
                    idx += ch.len_utf8();
                }
            }
            None => match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                    in_token = true;
                    token_had_quote = true;
                    idx += 1;
                }
                c if c.is_ascii_whitespace() => {
                    if !finish_token(
                        &mut tokens,
                        &mut redirections,
                        &mut current,
                        &mut in_token,
                        &mut token_had_quote,
                        &mut pending_redir_file,
                    ) {
                        return None;
                    }
                    idx += 1;
                }
                '$' | '`' | '(' | ')' | '{' | '}' | '\\' | '!' | '#' | '*' | '?' | '[' | ']' => {
                    return None;
                }
                '|' | '&' | ';' => {
                    if !finish_token(
                        &mut tokens,
                        &mut redirections,
                        &mut current,
                        &mut in_token,
                        &mut token_had_quote,
                        &mut pending_redir_file,
                    ) || pending_redir_file
                        || tokens.is_empty()
                    {
                        return None;
                    }
                    let rest = &command[idx..];
                    let (op_len, sep) = if rest.starts_with("&&") {
                        (2usize, WorkspaceSegmentSeparator::And)
                    } else if rest.starts_with("||") {
                        (2usize, WorkspaceSegmentSeparator::Or)
                    } else if rest.starts_with("|&") {
                        return None;
                    } else if ch == '|' {
                        (1usize, WorkspaceSegmentSeparator::Pipe)
                    } else if ch == ';' {
                        (1usize, WorkspaceSegmentSeparator::Semi)
                    } else {
                        // Reject standalone `&` (backgrounding / `&>`).
                        return None;
                    };
                    let after_op = idx + op_len;
                    if bytes
                        .get(after_op)
                        .is_some_and(|b| matches!(b, b'|' | b'&' | b';'))
                    {
                        return None;
                    }
                    segments.push(WorkspaceShellSegment {
                        tokens: std::mem::take(&mut tokens),
                        redirections: std::mem::take(&mut redirections),
                        next_sep: Some(sep),
                    });
                    if segments.len() >= MAX_WORKSPACE_COMMAND_SEGMENTS {
                        return None;
                    }
                    idx = after_op;
                }
                '>' | '<' => {
                    if pending_redir_file {
                        return None;
                    }
                    // Handle optional explicit fd prefix (`1>`/`2>`/`0<`, plus `2>&1`/`1>&2`).
                    let mut fd_prefix: Option<u8> = None;
                    if in_token
                        && !token_had_quote
                        && !current.is_empty()
                        && current.bytes().all(|b| b.is_ascii_digit())
                    {
                        if ch == '>' && (current == "1" || current == "2") {
                            fd_prefix = Some(current.as_bytes()[0]);
                            current.clear();
                            in_token = false;
                        } else if ch == '<' && current == "0" {
                            fd_prefix = Some(b'0');
                            current.clear();
                            in_token = false;
                        } else {
                            return None;
                        }
                    } else if !finish_token(
                        &mut tokens,
                        &mut redirections,
                        &mut current,
                        &mut in_token,
                        &mut token_had_quote,
                        &mut pending_redir_file,
                    ) {
                        return None;
                    }

                    let rest = &command[idx..];
                    if ch == '>' {
                        if let Some(fd) = fd_prefix
                            && ((fd == b'2' && rest.starts_with(">&1"))
                                || (fd == b'1' && rest.starts_with(">&2")))
                        {
                            let after = idx + 3;
                            if bytes.get(after).is_some_and(|b| {
                                !b.is_ascii_whitespace()
                                    && !matches!(b, b'|' | b'&' | b';' | b'>' | b'<')
                            }) {
                                return None;
                            }
                            redirections.push(WorkspaceRedirection::FdDup);
                            idx = after;
                            continue;
                        }
                        if rest.starts_with(">(")
                            || rest.starts_with(">&")
                            || rest.starts_with(">|")
                        {
                            return None;
                        }
                        if rest.starts_with(">>") {
                            if bytes
                                .get(idx + 2)
                                .is_some_and(|b| matches!(b, b'>' | b'<' | b'&'))
                            {
                                return None;
                            }
                            idx += 2;
                        } else {
                            idx += 1;
                        }
                    } else {
                        if rest.starts_with("<<")
                            || rest.starts_with("<(")
                            || rest.starts_with("<>")
                            || rest.starts_with("<&")
                        {
                            return None;
                        }
                        idx += 1;
                    }
                    pending_redir_file = true;
                }
                c => {
                    current.push(c);
                    in_token = true;
                    idx += ch.len_utf8();
                }
            },
            Some(_) => return None,
        }
    }

    if quote.is_some()
        || !finish_token(
            &mut tokens,
            &mut redirections,
            &mut current,
            &mut in_token,
            &mut token_had_quote,
            &mut pending_redir_file,
        )
        || pending_redir_file
        || tokens.is_empty()
    {
        return None;
    }

    segments.push(WorkspaceShellSegment {
        tokens,
        redirections,
        next_sep: None,
    });
    if segments.is_empty() || segments.len() > MAX_WORKSPACE_COMMAND_SEGMENTS {
        return None;
    }
    Some(segments)
}

/// Verifies `candidate` (resolved relative to `current_dir`) remains strictly confined inside
/// `workspace_root` (`norm_root` / `canon_root`), catching lexical `..` escapes, symlink-before-`..`
/// divergence, live symlinks escaping `canon_root`, and dangling symlinks.
fn is_workspace_confined_path(
    candidate: &str,
    canon_root: &Path,
    norm_root: &Path,
    current_dir: &Path,
    allow_dev_null: bool,
) -> bool {
    use std::path::Component;
    if candidate.is_empty()
        || candidate
            .bytes()
            .any(|b| b == 0 || b == b'\n' || b == b'\r' || (b < 0x20 && b != b'\t') || b == 0x7f)
    {
        return false;
    }
    if allow_dev_null && candidate == "/dev/null" {
        return true;
    }
    if candidate.starts_with('~') || is_windows_drive_or_unc_path(candidate) {
        return false;
    }

    let p = Path::new(candidate);
    let has_parent_dir = p.components().any(|c| matches!(c, Component::ParentDir));
    let norm_target = if has_parent_dir {
        let mut cur = if p.is_absolute() {
            PathBuf::new()
        } else {
            current_dir.to_path_buf()
        };
        let mut saw_root = !p.is_absolute();
        for comp in p.components() {
            match comp {
                Component::Prefix(pr) => cur.push(pr.as_os_str()),
                Component::RootDir => {
                    cur.push(comp.as_os_str());
                    saw_root = true;
                }
                Component::CurDir => {}
                Component::ParentDir => {
                    if !saw_root || !cur.starts_with(norm_root) {
                        return false;
                    }
                    // Reject `symlink/..` divergence before lexically popping.
                    if let Ok(meta) = std::fs::symlink_metadata(&cur)
                        && meta.file_type().is_symlink()
                    {
                        return false;
                    }
                    if !cur.pop() || !cur.starts_with(norm_root) {
                        return false;
                    }
                }
                Component::Normal(seg) => {
                    cur.push(seg);
                }
            }
        }
        if !saw_root {
            return false;
        }
        cur
    } else {
        let joined = if p.is_absolute() {
            p.to_path_buf()
        } else {
            current_dir.join(p)
        };
        let Some(norm) = normalize_absolute_lexical_path(&joined) else {
            return false;
        };
        norm
    };

    if !norm_target.starts_with(norm_root) || is_protected_git_control_path(&norm_target) {
        return false;
    }

    // Canonicalize the target itself (if present) or its deepest existing ancestor to guarantee
    // neither live nor dangling symlinks escape `canon_root` or point into `.git`.
    let mut probe = norm_target.as_path();
    loop {
        match std::fs::symlink_metadata(probe) {
            Ok(_) => {
                let Ok(canon_probe) = std::fs::canonicalize(probe) else {
                    return false;
                };
                if !canon_probe.starts_with(canon_root)
                    || is_protected_git_control_path(&canon_probe)
                {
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
    true
}

/// Resolves `raw_dir` (against `base_cwd`) as an existing, strictly workspace-confined directory
/// under `ws_path` (no `..` escape, no symlink escape). Unlike `resolve_confined_existing_dir`,
/// this permits ordinary workspace subdirectories such as `crates/auth` or `.github` under
/// bound-workspace `AutoEdit`.
fn resolve_workspace_confined_existing_dir(
    raw_dir: &str,
    ws_path: &Path,
    base_cwd: &Path,
) -> Option<PathBuf> {
    if raw_dir.is_empty() || raw_dir != raw_dir.trim() {
        return None;
    }
    let ws_str = ws_path.to_str()?;
    let canon_root = canonical_existing_workspace_root(Some(ws_str))?;
    let norm_root = normalize_absolute_lexical_path(ws_path)?;
    let norm_base = normalize_absolute_lexical_path(base_cwd)?;
    if !norm_base.starts_with(&norm_root) {
        return None;
    }
    if !is_workspace_confined_path(raw_dir, &canon_root, &norm_root, &norm_base, false) {
        return None;
    }
    let p = Path::new(raw_dir);
    let joined = if p.is_absolute() {
        p.to_path_buf()
    } else {
        norm_base.join(p)
    };
    let norm_dir = normalize_absolute_lexical_path(&joined)?;
    if !norm_dir.starts_with(&norm_root) {
        return None;
    }
    let meta = std::fs::metadata(&norm_dir).ok()?;
    if !meta.is_dir() {
        return None;
    }
    let canon_dir = std::fs::canonicalize(&norm_dir).ok()?;
    if !canon_dir.starts_with(&canon_root) {
        return None;
    }
    Some(norm_dir)
}

fn resolve_workspace_declared_cwd(
    containers: &[&Value],
    ws_path: &Path,
    cwd_keys: &[&str],
) -> Option<PathBuf> {
    let mut resolved: Option<(PathBuf, PathBuf)> = None;
    for container in containers {
        let Some(map) = container.as_object() else {
            continue;
        };
        for key in cwd_keys {
            if let Some(val) = map.get(*key)
                && !val.is_null()
            {
                let cwd_str = val.as_str()?;
                let dir = resolve_workspace_confined_existing_dir(cwd_str, ws_path, ws_path)?;
                let canon_dir = std::fs::canonicalize(&dir).ok()?;
                match &resolved {
                    None => resolved = Some((dir, canon_dir)),
                    Some((_, prev_canon)) if *prev_canon == canon_dir => {}
                    Some(_) => return None,
                }
            }
        }
    }
    match resolved {
        Some((dir, _)) => Some(dir),
        None => normalize_absolute_lexical_path(ws_path),
    }
}

fn short_flag_contains_any(tok: &str, chars: &[char]) -> bool {
    let Some(rest) = tok.strip_prefix('-') else {
        return false;
    };
    !rest.is_empty() && !rest.starts_with('-') && rest.chars().any(|c| chars.contains(&c))
}

fn is_forbidden_node_exec_flag(tok: &str) -> bool {
    matches!(tok, "--yes" | "--package" | "--call" | "--shell")
        || tok.starts_with("--yes=")
        || tok.starts_with("--package=")
        || tok.starts_with("--call=")
        || tok.starts_with("--shell=")
        || short_flag_contains_any(tok, &['y', 'p', 'c'])
}

fn is_workspace_confined_pnpm_filter(
    selector: &str,
    canon_root: &Path,
    norm_root: &Path,
    current_dir: &Path,
) -> bool {
    if selector.is_empty() {
        return false;
    }
    let core = selector
        .trim_start_matches('!')
        .trim_start_matches("...")
        .trim_start_matches('^')
        .trim_end_matches("...")
        .trim_end_matches('^');
    let core = core.split_once('[').map(|(lhs, _)| lhs).unwrap_or(core);
    if core.is_empty() {
        return false;
    }
    if core.contains('{') || core.contains('}') {
        let Some(inner) = core.strip_prefix('{').and_then(|s| s.strip_suffix('}')) else {
            return false;
        };
        if inner.is_empty() || inner.contains('{') || inner.contains('}') || inner.contains('\\') {
            return false;
        }
        return is_workspace_confined_path(inner, canon_root, norm_root, current_dir, false);
    }
    if let Some((scope, pkg)) = core.split_once('/')
        && core.starts_with('@')
        && !scope[1..].is_empty()
        && !pkg.is_empty()
        && !pkg.contains('/')
        && !core.contains('\\')
        && !core.contains("..")
        && !core.contains('~')
    {
        return true;
    }
    if core.starts_with('.')
        || core.contains('/')
        || core.contains('\\')
        || core.contains("..")
        || core.contains('~')
    {
        if core.contains('\\') {
            return false;
        }
        return is_workspace_confined_path(core, canon_root, norm_root, current_dir, false);
    }
    true
}

fn verify_workspace_git_command(
    argv: &[String],
    ws_path: &Path,
    shell_cwd: &Path,
) -> Option<(PathBuf, usize)> {
    let mut git_cwd = shell_cwd.to_path_buf();
    let mut saw_info_flag = false;
    let mut idx = 1usize;
    while idx < argv.len() {
        let tok = argv[idx].as_str();
        if tok == "-C" {
            let dir = argv.get(idx + 1)?;
            git_cwd = resolve_workspace_confined_existing_dir(dir, ws_path, &git_cwd)?;
            idx += 2;
        } else if let Some(dir) = tok.strip_prefix("-C") {
            let dir = dir.strip_prefix('=').unwrap_or(dir);
            if dir.is_empty() {
                return None;
            }
            git_cwd = resolve_workspace_confined_existing_dir(dir, ws_path, &git_cwd)?;
            idx += 1;
        } else if matches!(
            tok,
            "--no-pager"
                | "-P"
                | "--no-replace-objects"
                | "--no-lazy-fetch"
                | "--no-optional-locks"
                | "--literal-pathspecs"
                | "--glob-pathspecs"
                | "--noglob-pathspecs"
                | "--icase-pathspecs"
        ) {
            idx += 1;
        } else if matches!(tok, "--version" | "-v" | "--help" | "-h") {
            saw_info_flag = true;
            idx += 1;
        } else if tok.starts_with('-') {
            // Reject `-c`, `-p`/`--paginate`, `--config-env`, `--git-dir`, `--work-tree`,
            // `--exec-path`, `--namespace`, `--super-prefix`, `--bare`, and unknown global flags.
            return None;
        } else {
            break;
        }
    }

    if !is_workspace_git_config_safe_for_auto_edit(ws_path, &git_cwd) {
        return None;
    }

    let Some(subcmd) = argv.get(idx).map(|s| s.to_ascii_lowercase()) else {
        return saw_info_flag.then_some((git_cwd, idx));
    };
    let rest = &argv[idx + 1..];
    match subcmd.as_str() {
        "status" | "diff" | "log" | "show" | "branch" | "rev-parse" | "ls-files" | "grep"
        | "blame" | "describe" | "add" | "commit" | "checkout" | "switch" | "restore" | "stash"
        | "merge" | "rebase" | "cherry-pick" | "reset" | "rm" | "mv" | "tag" | "rev-list"
        | "symbolic-ref" | "for-each-ref" | "check-ignore" => {}
        _ => return None,
    }
    let rest_before_dd = match rest.iter().position(|a| a == "--") {
        Some(pos) => &rest[..pos],
        None => rest,
    };
    if subcmd == "rebase"
        && rest_before_dd
            .iter()
            .any(|a| short_flag_contains_any(a, &['x']) || a.starts_with("--ex"))
    {
        return None;
    }
    if matches!(subcmd.as_str(), "diff" | "log" | "show" | "stash")
        && rest_before_dd
            .iter()
            .any(|a| a.starts_with("--ext-d") || a.starts_with("--textc"))
    {
        return None;
    }
    if subcmd == "grep"
        && rest_before_dd.iter().any(|a| {
            a.starts_with("--open-files-in")
                || (!a.starts_with("-e")
                    && !a.starts_with("-f")
                    && short_flag_contains_any(a, &['O']))
        })
    {
        return None;
    }
    Some((git_cwd, idx))
}

fn verify_workspace_cargo_command(
    argv: &[String],
    ws_path: &Path,
    canon_root: &Path,
    norm_root: &Path,
    shell_cwd: &Path,
) -> Option<(PathBuf, usize)> {
    let mut cmd_cwd = shell_cwd.to_path_buf();
    let mut saw_dir_override = false;
    let mut saw_info_flag = false;
    let mut idx = 1usize;
    while idx < argv.len() {
        let tok = argv[idx].as_str();
        if tok == "-C" {
            if saw_dir_override {
                return None;
            }
            let dir = argv.get(idx + 1)?;
            cmd_cwd = resolve_workspace_confined_existing_dir(dir, ws_path, &cmd_cwd)?;
            saw_dir_override = true;
            idx += 2;
        } else if let Some(dir) = tok.strip_prefix("-C") {
            let dir = dir.strip_prefix('=').unwrap_or(dir);
            if saw_dir_override || dir.is_empty() {
                return None;
            }
            cmd_cwd = resolve_workspace_confined_existing_dir(dir, ws_path, &cmd_cwd)?;
            saw_dir_override = true;
            idx += 1;
        } else if matches!(tok, "--manifest-path" | "--target-dir") {
            let p = argv.get(idx + 1)?;
            if !is_workspace_confined_path(p, canon_root, norm_root, &cmd_cwd, false) {
                return None;
            }
            idx += 2;
        } else if let Some(p) = tok
            .strip_prefix("--manifest-path=")
            .or_else(|| tok.strip_prefix("--target-dir="))
        {
            if !is_workspace_confined_path(p, canon_root, norm_root, &cmd_cwd, false) {
                return None;
            }
            idx += 1;
        } else if tok == "--color" {
            let val = argv.get(idx + 1)?;
            if !matches!(val.as_str(), "auto" | "always" | "never") {
                return None;
            }
            idx += 2;
        } else if let Some(val) = tok.strip_prefix("--color=") {
            if !matches!(val, "auto" | "always" | "never") {
                return None;
            }
            idx += 1;
        } else if matches!(
            tok,
            "--locked" | "--frozen" | "--offline" | "-q" | "--quiet" | "-v" | "-vv" | "--verbose"
        ) {
            idx += 1;
        } else if matches!(tok, "--version" | "-V" | "--help" | "-h") {
            saw_info_flag = true;
            idx += 1;
        } else if tok.starts_with('-') || tok.starts_with('+') {
            return None;
        } else {
            break;
        }
    }

    let Some(subcmd) = argv.get(idx).map(|s| s.to_ascii_lowercase()) else {
        return saw_info_flag.then_some((cmd_cwd, idx));
    };
    if !matches!(
        subcmd.as_str(),
        "test"
            | "check"
            | "clippy"
            | "fmt"
            | "build"
            | "bench"
            | "doc"
            | "metadata"
            | "tree"
            | "clean"
            | "nextest"
            | "verify-project"
    ) {
        return None;
    }

    let rest = &argv[idx + 1..];
    let mut r_idx = 0usize;
    while r_idx < rest.len() {
        let a = rest[r_idx].as_str();
        if a == "--" {
            break;
        }
        if a == "--config" || a.starts_with("--config=") || a == "-Z" || a.starts_with("-Z") {
            return None;
        }
        if matches!(a, "--manifest-path" | "--target-dir") {
            let p = rest.get(r_idx + 1)?;
            if !is_workspace_confined_path(p, canon_root, norm_root, &cmd_cwd, false) {
                return None;
            }
            r_idx += 2;
            continue;
        }
        if let Some(p) = a
            .strip_prefix("--manifest-path=")
            .or_else(|| a.strip_prefix("--target-dir="))
            && !is_workspace_confined_path(p, canon_root, norm_root, &cmd_cwd, false)
        {
            return None;
        }
        r_idx += 1;
    }
    Some((cmd_cwd, idx))
}

fn verify_workspace_node_pm_command(
    argv: &[String],
    ws_path: &Path,
    canon_root: &Path,
    norm_root: &Path,
    shell_cwd: &Path,
    depth: usize,
) -> Option<(PathBuf, usize)> {
    let mut cmd_cwd = shell_cwd.to_path_buf();
    let mut saw_dir_override = false;
    let mut saw_info_flag = false;
    let mut global_filters: Vec<&str> = Vec::new();
    let mut idx = 1usize;
    while idx < argv.len() {
        let tok = argv[idx].as_str();
        if matches!(tok, "--dir" | "-C" | "--prefix") {
            if saw_dir_override {
                return None;
            }
            let dir = argv.get(idx + 1)?;
            cmd_cwd = resolve_workspace_confined_existing_dir(dir, ws_path, &cmd_cwd)?;
            saw_dir_override = true;
            idx += 2;
        } else if let Some(dir) = tok
            .strip_prefix("--dir=")
            .or_else(|| tok.strip_prefix("--prefix="))
            .or_else(|| {
                tok.strip_prefix("-C")
                    .map(|d| d.strip_prefix('=').unwrap_or(d))
            })
        {
            if saw_dir_override || dir.is_empty() {
                return None;
            }
            cmd_cwd = resolve_workspace_confined_existing_dir(dir, ws_path, &cmd_cwd)?;
            saw_dir_override = true;
            idx += 1;
        } else if matches!(tok, "--filter" | "--filter-prod" | "-F") {
            global_filters.push(argv.get(idx + 1)?.as_str());
            idx += 2;
        } else if let Some(sel) = tok
            .strip_prefix("--filter=")
            .or_else(|| tok.strip_prefix("--filter-prod="))
            .or_else(|| tok.strip_prefix("-F="))
        {
            global_filters.push(sel);
            idx += 1;
        } else if matches!(tok, "--loglevel" | "--reporter") {
            let val = argv.get(idx + 1)?;
            if val.is_empty()
                || val.contains('/')
                || val.contains('\\')
                || val.contains("..")
                || val.contains('~')
            {
                return None;
            }
            idx += 2;
        } else if let Some(val) = tok
            .strip_prefix("--loglevel=")
            .or_else(|| tok.strip_prefix("--reporter="))
        {
            if val.is_empty()
                || val.contains('/')
                || val.contains('\\')
                || val.contains("..")
                || val.contains('~')
            {
                return None;
            }
            idx += 1;
        } else if matches!(
            tok,
            "--workspace-root"
                | "-w"
                | "--silent"
                | "-s"
                | "--quiet"
                | "-q"
                | "--if-present"
                | "--recursive"
                | "-r"
                | "--offline"
                | "--frozen-lockfile"
                | "--prefer-offline"
                | "--color"
                | "--no-color"
        ) {
            idx += 1;
        } else if matches!(tok, "--version" | "-v" | "--help" | "-h") {
            saw_info_flag = true;
            idx += 1;
        } else if tok.starts_with('-') {
            return None;
        } else {
            break;
        }
    }

    for sel in global_filters {
        if !is_workspace_confined_pnpm_filter(sel, canon_root, norm_root, &cmd_cwd) {
            return None;
        }
    }

    let Some(subcmd) = argv.get(idx).map(|s| s.to_ascii_lowercase()) else {
        return saw_info_flag.then_some((cmd_cwd, idx));
    };
    if !matches!(
        subcmd.as_str(),
        "test"
            | "typecheck"
            | "build"
            | "lint"
            | "fmt"
            | "format"
            | "check"
            | "vitest"
            | "tsc"
            | "eslint"
            | "prettier"
            | "biome"
            | "run"
            | "exec"
    ) {
        return None;
    }

    let rest = &argv[idx + 1..];
    let mut r_i = 0usize;
    while r_i < rest.len() {
        let a = rest[r_i].as_str();
        if a == "--" {
            break;
        }
        if matches!(
            a,
            "-g" | "--global"
                | "--userconfig"
                | "--globalconfig"
                | "--script-shell"
                | "--registry"
                | "--cache"
                | "--store-dir"
                | "-C"
                | "--dir"
                | "--prefix"
        ) || a.starts_with("--userconfig=")
            || a.starts_with("--globalconfig=")
            || a.starts_with("--script-shell=")
            || a.starts_with("--registry=")
            || a.starts_with("--cache=")
            || a.starts_with("--store-dir=")
            || a.starts_with("--dir=")
            || a.starts_with("--prefix=")
            || a.starts_with("-C")
        {
            return None;
        }
        if matches!(a, "--filter" | "--filter-prod" | "-F") {
            let sel = rest.get(r_i + 1)?;
            if !is_workspace_confined_pnpm_filter(sel, canon_root, norm_root, &cmd_cwd) {
                return None;
            }
            r_i += 2;
            continue;
        }
        if let Some(sel) = a
            .strip_prefix("--filter=")
            .or_else(|| a.strip_prefix("--filter-prod="))
            .or_else(|| a.strip_prefix("-F="))
            .or_else(|| a.strip_prefix("-F").filter(|s| !s.is_empty()))
            && !is_workspace_confined_pnpm_filter(sel, canon_root, norm_root, &cmd_cwd)
        {
            return None;
        }
        r_i += 1;
    }

    if subcmd == "run" {
        let mut r_idx = 0usize;
        while r_idx < rest.len() {
            let tok = rest[r_idx].as_str();
            if matches!(tok, "--filter" | "--filter-prod" | "-F") {
                let _ = rest.get(r_idx + 1)?;
                r_idx += 2;
            } else if tok.starts_with("--filter=")
                || tok.starts_with("--filter-prod=")
                || tok.starts_with("-F=")
                || tok.starts_with("--workspace-concurrency=")
                || matches!(
                    tok,
                    "--if-present"
                        | "-s"
                        | "--silent"
                        | "--parallel"
                        | "--stream"
                        | "-r"
                        | "--recursive"
                )
            {
                r_idx += 1;
            } else if tok.starts_with('-') {
                return None;
            } else {
                break;
            }
        }
        let script = rest.get(r_idx)?.as_str();
        let script_lower = script.to_ascii_lowercase();
        if script.is_empty()
            || script.contains('/')
            || script.contains('\\')
            || script.contains("..")
            || WORKSPACE_FORBIDDEN_NODE_SCRIPTS.contains(&script_lower.as_str())
            || WORKSPACE_FORBIDDEN_NODE_SCRIPT_SUBSTRINGS
                .iter()
                .any(|bad| script_lower.contains(bad))
        {
            return None;
        }
    } else if subcmd == "exec" {
        if depth >= 1 {
            return None;
        }
        if rest
            .iter()
            .take_while(|a| a.as_str() != "--")
            .any(|a| is_forbidden_node_exec_flag(a))
        {
            return None;
        }
        let mut r_idx = 0usize;
        if rest.get(r_idx).map(String::as_str) == Some("--") {
            r_idx += 1;
        }
        let exec_argv = &rest[r_idx..];
        let exec_name = exec_argv.first()?.to_ascii_lowercase();
        if WORKSPACE_FORBIDDEN_NODE_SCRIPTS.contains(&exec_name.as_str()) {
            return None;
        }
        let mut sub_cwd = cmd_cwd.clone();
        if !verify_workspace_confined_segment_argv_inner(
            exec_argv,
            &[],
            None,
            None,
            false,
            false,
            ws_path,
            canon_root,
            norm_root,
            &mut sub_cwd,
            depth + 1,
        ) {
            return None;
        }
        return Some((cmd_cwd, argv.len()));
    }
    Some((cmd_cwd, idx))
}

fn verify_workspace_npx_command(argv: &[String]) -> bool {
    if argv
        .iter()
        .skip(1)
        .take_while(|a| a.as_str() != "--")
        .any(|a| is_forbidden_node_exec_flag(a))
    {
        return false;
    }
    let mut saw_no_install_or_offline = false;
    let mut idx = 1usize;
    while idx < argv.len() {
        let tok = argv[idx].as_str();
        if matches!(tok, "--no-install" | "--offline") {
            saw_no_install_or_offline = true;
            idx += 1;
        } else if matches!(tok, "--no" | "--quiet" | "-q") {
            idx += 1;
        } else if tok == "--" {
            idx += 1;
            break;
        } else if tok.starts_with('-') {
            return false;
        } else {
            break;
        }
    }
    saw_no_install_or_offline
        && argv.get(idx).is_some_and(|tool| {
            matches!(
                tool.as_str(),
                "vitest" | "tsc" | "eslint" | "prettier" | "biome"
            )
        })
}

fn verify_workspace_go_command(argv: &[String]) -> bool {
    let Some(subcmd) = argv.get(1).map(String::as_str) else {
        return false;
    };
    let rest = match subcmd {
        "test" | "build" | "vet" | "fmt" | "doc" | "list" | "version" => &argv[2..],
        "mod" => match argv.get(2).map(String::as_str) {
            Some("tidy" | "verify" | "graph") => &argv[3..],
            _ => return false,
        },
        _ => return false,
    };
    !rest.iter().any(|a| {
        let Some(flag) = a.strip_prefix("--").or_else(|| a.strip_prefix('-')) else {
            return false;
        };
        let name = flag.split_once('=').map(|(lhs, _)| lhs).unwrap_or(flag);
        matches!(name, "exec" | "toolexec" | "vettool")
    })
}

fn is_workspace_token_confined(
    tok: &str,
    prev_flag: Option<&str>,
    canon_root: &Path,
    norm_root: &Path,
    current_dir: &Path,
) -> bool {
    use std::path::Component;
    if tok.starts_with('~') || is_windows_drive_or_unc_path(tok) {
        return false;
    }

    if let Some(flag) = prev_flag {
        let allow_dev_null = matches!(flag, "-o" | "--output" | "-f" | "--file" | "-i" | "--input");
        if !is_workspace_confined_path(tok, canon_root, norm_root, current_dir, allow_dev_null) {
            return false;
        }
        // If a flag like `-f` (boolean in `cp -f`, `rm -f`) was followed by another flag token
        // (e.g., `cp -f -t../ Cargo.toml`), continue into flag validation instead of returning early.
        if !tok.starts_with('-') || tok == "-" {
            return true;
        }
    }

    if let Some(after_dash) = tok.strip_prefix('-') {
        if let Some((flag, rhs)) = tok.split_once('=') {
            if rhs.is_empty() {
                return true;
            }
            if rhs.starts_with('~') || is_windows_drive_or_unc_path(rhs) {
                return false;
            }
            let rhs_has_parent = Path::new(rhs)
                .components()
                .any(|c| matches!(c, Component::ParentDir));
            if rhs.starts_with('/')
                || rhs_has_parent
                || rhs.contains('/')
                || rhs.contains('\\')
                || WORKSPACE_PATH_FLAGS.contains(&flag)
                || std::fs::symlink_metadata(current_dir.join(rhs)).is_ok()
            {
                return is_workspace_confined_path(rhs, canon_root, norm_root, current_dir, true);
            }
            return true;
        }
        if !tok.starts_with("--") && tok.len() > 2 {
            // Reject any short-flag token containing path separators, `..`, or `~` unconditionally
            // BEFORE prefix stripping (blocks bundled escapes like `-ft/tmp`, `-fo/tmp/pwn`,
            // `-if/etc/passwd`).
            if after_dash.contains('/')
                || after_dash.contains('\\')
                || after_dash.contains("..")
                || after_dash.contains('~')
            {
                return false;
            }
            // Validate single-flag attached path values (e.g., `-tsymlink_dir`, `-osymlink`,
            // `-fsymlink`) strictly including symlink checks.
            for prefix in ["-t", "-T", "-C", "-f", "-o", "-i", "-d"] {
                if let Some(rest) = tok.strip_prefix(prefix) {
                    let allow_dev_null = matches!(prefix, "-f" | "-o" | "-i");
                    return is_workspace_confined_path(
                        rest,
                        canon_root,
                        norm_root,
                        current_dir,
                        allow_dev_null,
                    );
                }
            }
        } else if tok.starts_with("--")
            && (tok.contains('/') || tok.contains('\\') || tok.contains("..") || tok.contains('~'))
        {
            return false;
        }
        return true;
    }

    if tok.starts_with('/') {
        return is_workspace_confined_path(tok, canon_root, norm_root, current_dir, true);
    }
    let has_parent_dir = Path::new(tok)
        .components()
        .any(|c| matches!(c, Component::ParentDir));
    if has_parent_dir {
        return is_workspace_confined_path(tok, canon_root, norm_root, current_dir, false);
    }
    // Check revision-qualified specs like `HEAD:/etc/passwd` or `HEAD:../secret`.
    if let Some((_, rhs)) = tok.split_once(':')
        && !rhs.is_empty()
        && (rhs.starts_with('/')
            || rhs.starts_with('~')
            || Path::new(rhs)
                .components()
                .any(|c| matches!(c, Component::ParentDir)))
        && !is_workspace_confined_path(rhs, canon_root, norm_root, current_dir, false)
    {
        return false;
    }
    if is_protected_git_control_path(Path::new(tok))
        || tok.contains('/')
        || std::fs::symlink_metadata(current_dir.join(tok)).is_ok()
    {
        return is_workspace_confined_path(tok, canon_root, norm_root, current_dir, false);
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn verify_workspace_confined_segment_argv_inner(
    argv: &[String],
    redirections: &[WorkspaceRedirection],
    prev_sep: Option<WorkspaceSegmentSeparator>,
    next_sep: Option<WorkspaceSegmentSeparator>,
    saw_or: bool,
    has_later_semi_or_or: bool,
    ws_path: &Path,
    canon_root: &Path,
    norm_root: &Path,
    shell_cwd: &mut PathBuf,
    depth: usize,
) -> bool {
    let Some(raw_exec) = argv.first() else {
        return false;
    };
    // Require a bare allowlisted command name (no path separators, env assignments, flags, or `~`).
    if raw_exec.is_empty()
        || raw_exec.contains('/')
        || raw_exec.contains('\\')
        || raw_exec.contains('=')
        || raw_exec.starts_with('-')
        || raw_exec.starts_with('~')
        || is_windows_drive_or_unc_path(raw_exec)
    {
        return false;
    }

    // Track `cd` / `pushd` strictly when shell `cwd` remains unambiguous across operators.
    // Require `cd`/`pushd` to only chain via `&&` (no `;`/`||`/`|` after, no later `;`/`||` that
    // could execute in the old `cwd` if `cd`/`pushd` fails at runtime, and no bare trailing `; cd`).
    if matches!(raw_exec.as_str(), "cd" | "pushd") {
        if depth > 0
            || !redirections.is_empty()
            || saw_or
            || has_later_semi_or_or
            || matches!(
                prev_sep,
                Some(WorkspaceSegmentSeparator::Or | WorkspaceSegmentSeparator::Pipe)
            )
            || matches!(next_sep, Some(WorkspaceSegmentSeparator::Pipe))
            || (prev_sep == Some(WorkspaceSegmentSeparator::Semi) && next_sep.is_none())
        {
            return false;
        }
        let target = match argv {
            [_, dir] if !dir.starts_with('-') => dir.as_str(),
            [_, sep, dir] if sep == "--" && !dir.is_empty() => dir.as_str(),
            _ => return false,
        };
        let Some(next_dir) = resolve_workspace_confined_existing_dir(target, ws_path, shell_cwd)
        else {
            return false;
        };
        *shell_cwd = next_dir;
        return true;
    }

    // Explicit safe command & subcommand allowlist. Per-command directory overrides (`-C`,
    // `--dir`, `--prefix`) compute `cmd_cwd` WITHOUT mutating `shell_cwd`, and return the
    // post-pass start index so already-validated pre-subcommand overrides are not re-evaluated
    // against the updated `cmd_cwd`.
    let (cmd_cwd, post_pass_start) = match raw_exec.as_str() {
        "cargo" => {
            let Some(res) =
                verify_workspace_cargo_command(argv, ws_path, canon_root, norm_root, shell_cwd)
            else {
                return false;
            };
            res
        }
        "rustc" | "rustfmt" | "clippy-driver" => {
            if argv.iter().skip(1).any(|a| a.starts_with('@')) {
                return false;
            }
            if matches!(raw_exec.as_str(), "rustc" | "clippy-driver")
                && argv.iter().skip(1).any(|a| {
                    a.starts_with("-C")
                        || a == "--codegen"
                        || a.starts_with("--codegen=")
                        || a.starts_with("-Z")
                })
            {
                return false;
            }
            (shell_cwd.clone(), 1)
        }
        "npm" | "pnpm" | "yarn" => {
            let Some(res) = verify_workspace_node_pm_command(
                argv, ws_path, canon_root, norm_root, shell_cwd, depth,
            ) else {
                return false;
            };
            res
        }
        "npx" => {
            if !verify_workspace_npx_command(argv) {
                return false;
            }
            (shell_cwd.clone(), 1)
        }
        "vitest" | "tsc" | "eslint" | "prettier" | "biome" | "pytest" => (shell_cwd.clone(), 1),
        "go" => {
            if !verify_workspace_go_command(argv) {
                return false;
            }
            (shell_cwd.clone(), 1)
        }
        "git" => {
            let Some(res) = verify_workspace_git_command(argv, ws_path, shell_cwd) else {
                return false;
            };
            res
        }
        exec if WORKSPACE_SAFE_FILE_COMMANDS.contains(&exec) => {
            let args_before_dd: &[String] = match argv[1..].iter().position(|a| a == "--") {
                Some(pos) => &argv[1..1 + pos],
                None => &argv[1..],
            };
            let flag_slice = if exec == "find" {
                &argv[1..]
            } else {
                args_before_dd
            };
            let check_lh_cluster = matches!(
                exec,
                "ls" | "rg" | "grep" | "find" | "cp" | "stat" | "file" | "tree" | "diff"
            );
            for a in flag_slice {
                let s = a.as_str();
                if matches!(s, "-L" | "-H" | "--follow")
                    || s.starts_with("--follow=")
                    || s.starts_with("--deref")
                {
                    return false;
                }
                if check_lh_cluster {
                    let is_single_attached_val =
                        (exec == "cp" && s.starts_with("-t") && s.len() > 2)
                            || (matches!(exec, "grep" | "rg")
                                && (s.starts_with("-f") || s.starts_with("-e"))
                                && s.len() > 2);
                    if !is_single_attached_val && short_flag_contains_any(s, &['L', 'H']) {
                        return false;
                    }
                }
                match exec {
                    "find"
                        if matches!(
                            s,
                            "-exec" | "-execdir" | "-ok" | "-okdir" | "-fls" | "-follow"
                        ) || s.starts_with("-fprint") =>
                    {
                        return false;
                    }
                    "cp" if s.starts_with("--sym")
                        || s == "--link"
                        || (!s.starts_with("-t")
                            && (short_flag_contains_any(s, &['s', 'l'])
                                || (s.len() > 2 && short_flag_contains_any(s, &['t'])))) =>
                    {
                        return false;
                    }
                    "mv" if s.len() > 2
                        && !s.starts_with("-t")
                        && short_flag_contains_any(s, &['t']) =>
                    {
                        return false;
                    }
                    "rg" if matches!(s, "--pre" | "--pre-glob")
                        || s.starts_with("--pre=")
                        || s.starts_with("--pre-glob=")
                        || (s.len() > 2
                            && !s.starts_with("-f")
                            && !s.starts_with("-e")
                            && short_flag_contains_any(s, &['f'])) =>
                    {
                        return false;
                    }
                    "grep"
                        if (!s.starts_with("-f")
                            && !s.starts_with("-e")
                            && (short_flag_contains_any(s, &['R'])
                                || (s.len() > 2 && short_flag_contains_any(s, &['f'])))) =>
                    {
                        return false;
                    }
                    "sort"
                        if s.starts_with("--comp")
                            || (s.len() > 2
                                && !s.starts_with("-o")
                                && !s.starts_with("-T")
                                && short_flag_contains_any(s, &['o', 'T'])) =>
                    {
                        return false;
                    }
                    "tree" if short_flag_contains_any(s, &['l']) => {
                        return false;
                    }
                    _ => {}
                }
            }
            if exec == "diff" {
                let has_no_deref = args_before_dd.iter().any(|a| a == "--no-dereference");
                if !has_no_deref
                    && args_before_dd
                        .iter()
                        .any(|a| a == "--recursive" || short_flag_contains_any(a, &['r']))
                {
                    return false;
                }
            }
            (shell_cwd.clone(), 1)
        }
        // Any executable not explicitly allowlisted escalates for owner approval.
        _ => return false,
    };

    let mut pending_path_flag: Option<&str> = None;
    for tok in &argv[post_pass_start..] {
        if !is_workspace_token_confined(tok, pending_path_flag, canon_root, norm_root, &cmd_cwd) {
            return false;
        }
        if WORKSPACE_PATH_FLAGS.contains(&tok.as_str()) {
            pending_path_flag = Some(tok.as_str());
        } else if pending_path_flag.is_some() {
            pending_path_flag = None;
        }
    }

    // Shell redirections are opened by the shell relative to `shell_cwd`, NEVER `cmd_cwd`.
    for redir in redirections {
        if let WorkspaceRedirection::File(path) = redir
            && !is_workspace_confined_path(path, canon_root, norm_root, shell_cwd, true)
        {
            return false;
        }
    }

    true
}

fn verify_and_extract_workspace_command_segments(
    command: &str,
    workspace_root: &Path,
    command_cwd: Option<&Path>,
) -> Option<Vec<WorkspaceShellSegment>> {
    let ws_str = workspace_root.to_str()?;
    let canon_root = canonical_existing_workspace_root(Some(ws_str))?;
    let norm_root = normalize_absolute_lexical_path(workspace_root)?;
    let mut shell_cwd = match command_cwd {
        Some(cwd) => {
            let cwd_str = cwd.to_str()?;
            resolve_workspace_confined_existing_dir(cwd_str, workspace_root, workspace_root)?
        }
        None => norm_root.clone(),
    };

    let outer_segments = parse_workspace_confined_shell_segments(command)?;
    let segments = if outer_segments.len() == 1
        && outer_segments[0].redirections.is_empty()
        && is_workspace_single_level_shell_wrapper(&outer_segments[0].tokens)
    {
        let inner = outer_segments[0].tokens[2].as_str();
        parse_workspace_confined_shell_segments(inner)?
    } else {
        outer_segments
    };

    let mut prev_sep: Option<WorkspaceSegmentSeparator> = None;
    let mut saw_or = false;
    for (idx, seg) in segments.iter().enumerate() {
        let has_later_semi_or_or = segments[idx..].iter().any(|s| {
            matches!(
                s.next_sep,
                Some(WorkspaceSegmentSeparator::Semi | WorkspaceSegmentSeparator::Or)
            )
        });
        if !verify_workspace_confined_segment_argv_inner(
            &seg.tokens,
            &seg.redirections,
            prev_sep,
            seg.next_sep,
            saw_or,
            has_later_semi_or_or,
            workspace_root,
            &canon_root,
            &norm_root,
            &mut shell_cwd,
            0,
        ) {
            return None;
        }
        if seg.next_sep == Some(WorkspaceSegmentSeparator::Or) {
            saw_or = true;
        }
        prev_sep = seg.next_sep;
    }
    Some(segments)
}

/// Fail-closed verifier for workspace-confined shell commands under bound-workspace `AutoEdit`.
pub(in super::super) fn is_workspace_confined_shell_command(
    command: &str,
    workspace_root: &Path,
    command_cwd: Option<&Path>,
) -> bool {
    verify_and_extract_workspace_command_segments(command, workspace_root, command_cwd).is_some()
}

pub(in super::super) fn is_workspace_confined_shell_argv(
    argv: &[String],
    workspace_root: &Path,
    command_cwd: Option<&Path>,
) -> bool {
    if argv.is_empty() {
        return false;
    }
    if is_workspace_single_level_shell_wrapper(argv) {
        return is_workspace_confined_shell_command(argv[2].as_str(), workspace_root, command_cwd);
    }
    let Some(ws_str) = workspace_root.to_str() else {
        return false;
    };
    let Some(canon_root) = canonical_existing_workspace_root(Some(ws_str)) else {
        return false;
    };
    let Some(norm_root) = normalize_absolute_lexical_path(workspace_root) else {
        return false;
    };
    let mut shell_cwd = match command_cwd {
        Some(cwd) => {
            let Some(cwd_str) = cwd.to_str() else {
                return false;
            };
            let Some(dir) =
                resolve_workspace_confined_existing_dir(cwd_str, workspace_root, workspace_root)
            else {
                return false;
            };
            dir
        }
        None => norm_root.clone(),
    };
    verify_workspace_confined_segment_argv_inner(
        argv,
        &[],
        None,
        None,
        false,
        false,
        workspace_root,
        &canon_root,
        &norm_root,
        &mut shell_cwd,
        0,
    )
}

fn verify_and_extract_workspace_command_value_programs(
    val: &Value,
    workspace_root: &Path,
    command_cwd: Option<&Path>,
) -> Option<Vec<String>> {
    match val {
        Value::String(s) => {
            let segs =
                verify_and_extract_workspace_command_segments(s, workspace_root, command_cwd)?;
            Some(
                segs.into_iter()
                    .filter_map(|seg| {
                        seg.tokens.first().map(|p| {
                            Path::new(p)
                                .file_name()
                                .map(|n| n.to_string_lossy().into_owned())
                                .unwrap_or_else(|| p.clone())
                        })
                    })
                    .collect(),
            )
        }
        Value::Array(arr) if !arr.is_empty() => {
            let mut argv = Vec::with_capacity(arr.len());
            for item in arr {
                argv.push(item.as_str()?.to_string());
            }
            if is_workspace_single_level_shell_wrapper(&argv) {
                let segs = verify_and_extract_workspace_command_segments(
                    argv[2].as_str(),
                    workspace_root,
                    command_cwd,
                )?;
                return Some(
                    segs.into_iter()
                        .filter_map(|seg| {
                            seg.tokens.first().map(|p| {
                                Path::new(p)
                                    .file_name()
                                    .map(|n| n.to_string_lossy().into_owned())
                                    .unwrap_or_else(|| p.clone())
                            })
                        })
                        .collect(),
                );
            }
            if !is_workspace_confined_shell_argv(&argv, workspace_root, command_cwd) {
                return None;
            }
            let prog = Path::new(&argv[0])
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| argv[0].clone());
            Some(vec![prog])
        }
        _ => None,
    }
}

/// Fail-closed verifier for ACP shell/command `session/request_permission` requests under
/// bound-workspace `AutoEdit` and OS-sandboxed bound-workspace `AutoApprove`.
pub(in super::super) fn is_workspace_confined_acp_command_permission_request(
    params: &Value,
    tool_kind: &str,
    runtime_kind: RuntimeKind,
    workspace_root: Option<&str>,
) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    let Some(canon_root) = canonical_existing_workspace_root(Some(ws_str)) else {
        return false;
    };
    let ws_path = Path::new(ws_str.trim());
    let Some(norm_root) = normalize_absolute_lexical_path(ws_path) else {
        return false;
    };

    if contains_whitespace_padded_key(params) || acp_permission_looks_like_mcp(params, tool_kind) {
        return false;
    }
    let lower_kind = tool_kind.trim().to_ascii_lowercase();
    if !matches!(
        lower_kind.as_str(),
        "execute" | "terminal" | "command" | "shell" | "run_command"
    ) {
        return false;
    }
    let Some(params_map) = params.as_object() else {
        return false;
    };
    if params_map.get("args").is_some_and(|v| !v.is_null()) {
        return false;
    }
    let tc_val = params.get("toolCall");
    if tc_val.is_some_and(Value::is_array) {
        return false;
    }
    let mut tool_calls = Vec::new();
    collect_object_values(tc_val, &mut tool_calls);
    if tool_calls.is_empty() {
        return false;
    }

    let mut normalized_inputs: Vec<Value> = Vec::new();
    let mut cursor_allowlist_names: Option<Vec<String>> = None;
    for tc in &tool_calls {
        if let Some(su) = tc.get("sessionUpdate")
            && !su.is_null()
            && !matches!(su.as_str(), Some("tool_call" | "tool_call_update"))
        {
            return false;
        }
        if runtime_kind == RuntimeKind::CursorCloud {
            match parse_cursor_allowlist_descriptor_content(tc.get("content")) {
                Ok(Some(names)) => cursor_allowlist_names = Some(names),
                Ok(None) => {}
                Err(()) => return false,
            }
        } else if let Some(content) = tc.get("content")
            && !content.is_null()
            && !content.as_array().is_some_and(Vec::is_empty)
        {
            return false;
        }
        if let Some(args_val) = tc.get("args")
            && !args_val.is_null()
        {
            if !args_val.is_object() || contains_whitespace_padded_key(args_val) {
                return false;
            }
            normalized_inputs.push(args_val.clone());
        }
    }
    for container in std::iter::once(params).chain(tool_calls.iter().copied()) {
        for input_key in ["rawInput", "input"] {
            let Some(raw_val) = container.get(input_key) else {
                continue;
            };
            if raw_val.is_null() {
                continue;
            }
            let (objs, had_err) = normalize_acp_raw_input_objects(Some(raw_val));
            if had_err || objs.is_empty() {
                return false;
            }
            for obj in objs {
                if contains_whitespace_padded_key(&obj) {
                    return false;
                }
                normalized_inputs.push(obj);
            }
        }
    }

    let mut containers: Vec<&Value> =
        Vec::with_capacity(1 + tool_calls.len() + normalized_inputs.len());
    containers.push(params);
    containers.extend(tool_calls.iter().copied());
    containers.extend(normalized_inputs.iter());

    // Validate declared tool names against native execute names.
    for container in &containers {
        let Some(map) = container.as_object() else {
            continue;
        };
        for key in ["toolName", "name", "tool", "ToolName", "tool_name"] {
            if let Some(val) = map.get(key)
                && !val.is_null()
            {
                let Some(name_str) = val.as_str() else {
                    return false;
                };
                let trimmed = name_str.trim();
                if !trimmed.is_empty()
                    && !ALLOWED_NATIVE_EXECUTE_TOOL_NAMES
                        .contains(&trimmed.to_ascii_lowercase().as_str())
                {
                    return false;
                }
            }
        }
    }

    if !object_non_null_keys_allowed(
        params_map,
        ALLOWED_ACP_READ_ONLY_COMMAND_KEYS,
        &["sessionId", "toolCall", "options", "rawInput", "input"],
    ) {
        return false;
    }
    for tc in &tool_calls {
        let Some(tc_map) = tc.as_object() else {
            return false;
        };
        if !object_non_null_keys_allowed(
            tc_map,
            ALLOWED_ACP_READ_ONLY_COMMAND_KEYS,
            &[
                "toolName",
                "tool",
                "rawInput",
                "input",
                "args",
                "sessionUpdate",
                "content",
            ],
        ) {
            return false;
        }
    }
    for raw_in in &normalized_inputs {
        let Some(in_map) = raw_in.as_object() else {
            return false;
        };
        if !object_non_null_keys_allowed(in_map, ALLOWED_ACP_READ_ONLY_COMMAND_KEYS, &[]) {
            return false;
        }
    }
    if !validate_read_only_command_metadata_values(&containers) {
        return false;
    }

    let Some(effective_cwd) =
        resolve_workspace_declared_cwd(&containers, ws_path, ACP_READ_ONLY_CWD_KEYS)
    else {
        return false;
    };
    if is_protected_git_control_path(&effective_cwd) {
        return false;
    }
    let Ok(canon_effective_cwd) = std::fs::canonicalize(&effective_cwd) else {
        return false;
    };
    if is_protected_git_control_path(&canon_effective_cwd)
        || effective_cwd
            .to_str()
            .is_none_or(|s| is_path_protected_git_control_target(s, ws_path))
    {
        return false;
    }

    let cursor_backtick_title = if runtime_kind == RuntimeKind::CursorCloud {
        tool_calls
            .first()
            .and_then(|tc| tc.get("title"))
            .and_then(Value::as_str)
            .and_then(|t| t.strip_prefix('`').and_then(|s| s.strip_suffix('`')))
    } else {
        None
    };

    let mut found_command = false;
    let mut verified_programs_intersection: Option<Vec<String>> = None;
    for container in &containers {
        let Some(map) = container.as_object() else {
            continue;
        };
        for key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
            if let Some(val) = map.get(*key)
                && !val.is_null()
            {
                if let Some(expected_cmd) = cursor_backtick_title
                    && val.as_str() != Some(expected_cmd)
                {
                    return false;
                }
                let Some(programs) = verify_and_extract_workspace_command_value_programs(
                    val,
                    ws_path,
                    Some(&effective_cwd),
                ) else {
                    return false;
                };
                verified_programs_intersection = match verified_programs_intersection {
                    None => Some(programs),
                    Some(prev) => Some(prev.into_iter().filter(|p| programs.contains(p)).collect()),
                };
                found_command = true;
            }
        }
    }
    if !found_command {
        return false;
    }
    if let Some(ref allowlist_names) = cursor_allowlist_names {
        let Some(ref verified_programs) = verified_programs_intersection else {
            return false;
        };
        if !allowlist_names
            .iter()
            .all(|name| verified_programs.contains(name))
        {
            return false;
        }
    }

    let Some(extracted_paths) =
        extract_read_only_container_paths(&containers, ws_path, &effective_cwd)
    else {
        return false;
    };
    for (p, p_cwd) in &extracted_paths {
        if !is_workspace_confined_path(p, &canon_root, &norm_root, p_cwd, false)
            || is_path_protected_git_control_target(p, p_cwd)
        {
            return false;
        }
    }
    true
}

/// Fail-closed verifier for Codex `item/commandExecution/requestApproval` payloads under
/// bound-workspace `AutoEdit`.
pub(in super::super) fn is_workspace_confined_codex_command_approval_for_turn(
    params: &Value,
    workspace_root: Option<&str>,
    expected_thread_id: Option<&str>,
    expected_turn_id: Option<&str>,
) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    let Some(canon_root) = canonical_existing_workspace_root(Some(ws_str)) else {
        return false;
    };
    let ws_path = Path::new(ws_str.trim());
    let Some(norm_root) = normalize_absolute_lexical_path(ws_path) else {
        return false;
    };

    if contains_whitespace_padded_key(params) {
        return false;
    }
    let Some(map) = params.as_object() else {
        return false;
    };
    if !object_non_null_keys_allowed(
        map,
        ALLOWED_CODEX_READ_ONLY_COMMAND_KEYS,
        &[
            "threadId",
            "turnId",
            "itemId",
            "rawInput",
            "input",
            "startedAtMs",
            "environmentId",
            "commandActions",
            "proposedExecpolicyAmendment",
            "availableDecisions",
        ],
    ) {
        return false;
    }

    let mut nested_inputs: Vec<Value> = Vec::new();
    for input_key in ["rawInput", "input"] {
        let Some(raw_val) = map.get(input_key) else {
            continue;
        };
        if raw_val.is_null() {
            continue;
        }
        let Some(obj) = raw_val.as_object() else {
            return false;
        };
        if contains_whitespace_padded_key(raw_val)
            || !object_non_null_keys_allowed(obj, ALLOWED_CODEX_READ_ONLY_COMMAND_KEYS, &[])
        {
            return false;
        }
        nested_inputs.push(raw_val.clone());
    }

    let mut containers: Vec<&Value> = Vec::with_capacity(1 + nested_inputs.len());
    containers.push(params);
    containers.extend(nested_inputs.iter());

    let Some(effective_cwd) =
        resolve_workspace_declared_cwd(&containers, ws_path, CODEX_READ_ONLY_CWD_KEYS)
    else {
        return false;
    };

    // Enforce thread/turn/environment binding when expected.
    if let Some(val) = map.get("threadId").filter(|v| !v.is_null()) {
        let Some(tid) = val.as_str().filter(|s| !s.trim().is_empty()) else {
            return false;
        };
        if expected_thread_id.is_some_and(|exp| tid != exp) {
            return false;
        }
    } else if expected_thread_id.is_some() {
        return false;
    }
    if let Some(val) = map.get("turnId").filter(|v| !v.is_null()) {
        let Some(tid) = val.as_str().filter(|s| !s.trim().is_empty()) else {
            return false;
        };
        if expected_turn_id.is_some_and(|exp| tid != exp) {
            return false;
        }
    } else if expected_turn_id.is_some() {
        return false;
    }
    if let Some(val) = map.get("startedAtMs").filter(|v| !v.is_null())
        && val.as_u64().is_none()
    {
        return false;
    }
    if let Some(val) = map.get("environmentId").filter(|v| !v.is_null())
        && val.as_str() != Some("local")
    {
        return false;
    }

    let mut found_command = false;
    for container in &containers {
        let Some(c_map) = container.as_object() else {
            continue;
        };
        for key in CODEX_READ_ONLY_COMMAND_VALUE_KEYS {
            if let Some(val) = c_map.get(*key)
                && !val.is_null()
            {
                if verify_and_extract_workspace_command_value_programs(
                    val,
                    ws_path,
                    Some(&effective_cwd),
                )
                .is_none()
                {
                    return false;
                }
                found_command = true;
            }
        }
    }
    if !found_command {
        return false;
    }

    if let Some(val) = map
        .get("proposedExecpolicyAmendment")
        .filter(|v| !v.is_null())
        && verify_and_extract_workspace_command_value_programs(val, ws_path, Some(&effective_cwd))
            .is_none()
    {
        return false;
    }
    if let Some(val) = map.get("availableDecisions").filter(|v| !v.is_null()) {
        let Some(arr) = val.as_array() else {
            return false;
        };
        let mut has_accept = false;
        for item in arr {
            match item {
                Value::String(s)
                    if matches!(
                        s.as_str(),
                        "accept" | "acceptForSession" | "decline" | "cancel"
                    ) =>
                {
                    if s == "accept" {
                        has_accept = true;
                    }
                }
                Value::Object(obj) if obj.len() == 1 => {
                    let Some(amend_val) = obj
                        .get("acceptWithExecpolicyAmendment")
                        .and_then(Value::as_object)
                        .filter(|m| m.len() == 1)
                        .and_then(|m| m.get("execpolicy_amendment"))
                    else {
                        return false;
                    };
                    if verify_and_extract_workspace_command_value_programs(
                        amend_val,
                        ws_path,
                        Some(&effective_cwd),
                    )
                    .is_none()
                    {
                        return false;
                    }
                }
                _ => return false,
            }
        }
        if !has_accept {
            return false;
        }
    }
    if let Some(val) = map.get("commandActions").filter(|v| !v.is_null()) {
        let Some(arr) = val.as_array() else {
            return false;
        };
        for item in arr {
            if contains_whitespace_padded_key(item) {
                return false;
            }
            let Some(action_map) = item.as_object() else {
                return false;
            };
            if !action_map
                .keys()
                .all(|k| matches!(k.as_str(), "type" | "command" | "path" | "name" | "query"))
            {
                return false;
            }
            if let Some(cmd_val) = action_map.get("command").filter(|v| !v.is_null())
                && verify_and_extract_workspace_command_value_programs(
                    cmd_val,
                    ws_path,
                    Some(&effective_cwd),
                )
                .is_none()
            {
                return false;
            }
            if let Some(path_val) = action_map.get("path").filter(|v| !v.is_null()) {
                let Some(p) = path_val.as_str() else {
                    return false;
                };
                if !is_workspace_confined_path(p, &canon_root, &norm_root, &effective_cwd, false) {
                    return false;
                }
            }
        }
    }

    let Some(extracted_paths) =
        extract_read_only_container_paths(&containers, ws_path, &effective_cwd)
    else {
        return false;
    };
    for (p, p_cwd) in &extracted_paths {
        if !is_workspace_confined_path(p, &canon_root, &norm_root, p_cwd, false)
            || is_path_protected_git_control_target(p, p_cwd)
        {
            return false;
        }
    }
    true
}
