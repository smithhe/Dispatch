//! Read-only POSIX shell tokenizer, pipeline splitter, read-only `git` argv verifier,
//! and curated read-only shell command/argv verifier.

use std::path::Path;

use serde_json::Value;

use super::super::workspace::{
    canonical_existing_workspace_root, contains_path_glob_or_brace_chars, is_sensitive_path_or_arg,
    is_workspace_git_config_safe_for_read_only,
};
use super::facts::{contains_always_forbidden_raw_shell_chars, contains_forbidden_raw_shell_chars};
use super::paths::{
    is_confined_read_only_path_in_cwd, is_existing_non_root_git_grep_path,
    is_explicit_non_root_search_path, is_safe_rg_glob, resolve_confined_existing_dir,
};

/// Explicitly disallowed shell/interpreter/network/mutation commands (in addition to the strict
/// read-only command allowlist below).
const FORBIDDEN_READ_ONLY_SHELL_COMMANDS: &[&str] = &[
    "eval", "exec", "cd", "sh", "bash", "zsh", "dash", "fish", "python", "python3", "node", "perl",
    "ruby", "jq", "sed", "awk", "xargs", "env", "printenv", "set", "export", "curl", "wget", "ssh",
    "scp", "rsync", "chmod", "chown", "rm", "mv", "cp", "touch", "mkdir", "tee", "dd", "sudo",
    "su",
];

/// Positive allowlist of native ACP read/search tool names when `toolCall.name` / `toolName` is
/// explicitly populated on a `read` or `search` permission request.
pub(super) const ALLOWED_NATIVE_READ_SEARCH_TOOL_NAMES: &[&str] = &[
    "read",
    "read_file",
    "view_file",
    "view_file_outline",
    "view_code_item",
    "get_file",
    "open_file",
    "cat",
    "list_dir",
    "list_directory",
    "ls",
    "glob",
    "find_by_name",
    "find_files",
    "search",
    "grep",
    "grep_search",
    "ripgrep",
    "rg",
    "codebase_search",
    "search_files",
    "file_search",
    "text_search",
    "find",
];

/// Positive allowlist of native ACP command-execution tool names when `toolCall.name` / `toolName`
/// is explicitly populated on an `execute` / `terminal` permission request.
pub(super) const ALLOWED_NATIVE_EXECUTE_TOOL_NAMES: &[&str] = &[
    "execute",
    "run_command",
    "terminal",
    "shell",
    "bash",
    "exec_command",
    "command",
];

const MAX_READ_ONLY_PIPELINE_SEGMENTS: usize = 8;

pub(super) fn parse_posix_tokens_inner(
    command: &str,
    allow_quoted_chain_ops: bool,
) -> Option<Vec<String>> {
    if command.trim().is_empty() {
        return None;
    }
    let has_forbidden = if allow_quoted_chain_ops {
        contains_always_forbidden_raw_shell_chars(command)
    } else {
        contains_forbidden_raw_shell_chars(command)
    };
    if has_forbidden {
        return None;
    }

    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut in_token = false;
    let mut quote: Option<char> = None;

    for ch in command.chars() {
        match quote {
            Some('\'') => {
                if ch == '\'' {
                    quote = None;
                } else {
                    current.push(ch);
                }
            }
            Some('"') => {
                if ch == '"' {
                    quote = None;
                } else if ch == '$' || ch == '`' || ch == '\\' {
                    return None;
                } else {
                    current.push(ch);
                }
            }
            None => match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                    in_token = true;
                }
                c if c.is_ascii_whitespace() => {
                    if in_token {
                        tokens.push(std::mem::take(&mut current));
                        in_token = false;
                    }
                }
                '$' | '(' | ')' | '*' | '?' | '[' | ']' | '{' | '}' | '~' | '!' | '#' => {
                    return None;
                }
                '|' | '&' | ';' => {
                    return None;
                }
                c => {
                    current.push(c);
                    in_token = true;
                }
            },
            Some(_) => return None,
        }
    }

    if quote.is_some() {
        return None;
    }
    if in_token {
        tokens.push(current);
    }
    if tokens.is_empty() {
        None
    } else {
        Some(tokens)
    }
}

/// Simple fail-closed POSIX-like tokenizer for read-only shell command inspection.
///
/// Rejects empty input, control characters, shell metacharacters (`;`, `|`, `&`, `` ` ``,
/// `$(`, `${`, `<`, `>`, `\`), unclosed quotes, unquoted `$`/`(`/`)`/`*`/`?`/`[`/`]`/`{`/`}`/`~`/`!`/`#`,
/// and `$`/`` ` ``/`\` inside double quotes.
#[cfg(test)]
pub(in super::super) fn parse_simple_posix_tokens(command: &str) -> Option<Vec<String>> {
    parse_posix_tokens_inner(command, false)
}

/// Quote-aware fail-closed splitter for read-only shell pipelines and chains.
///
/// Splits ONLY on unquoted `|`, `&&`, `||`, and `;`, returning `(argv, receives_stdin_pipe)` per
/// segment (`receives_stdin_pipe` is `false` for segment 0 and `true` ONLY when the immediately
/// preceding separator was a single `|` pipe).
///
/// Rejects:
/// - Control chars, NUL, `\n`, `\r`, `` ` ``, `$(`, `${`, `<`, `>`, `\` anywhere (even inside quotes)
/// - `$`, `` ` ``, `\` inside double quotes
/// - Unquoted `$`, `(`, `)`, `*`, `?`, `[`, `]`, `{`, `}`, `~`, `!`, `#`
/// - Standalone `&`, `|&`, `;;`, `&&&`, `|||`, leading/trailing/adjacent operators, empty segments,
///   unclosed quotes, and commands exceeding [`MAX_READ_ONLY_PIPELINE_SEGMENTS`] segments.
fn split_read_only_shell_segments(command: &str) -> Option<Vec<(Vec<String>, bool)>> {
    if command.trim().is_empty() || contains_always_forbidden_raw_shell_chars(command) {
        return None;
    }

    let mut raw_segments: Vec<(&str, bool)> = Vec::new();
    let mut quote: Option<char> = None;
    let mut seg_start = 0usize;
    let mut current_receives_stdin_pipe = false;
    let mut idx = 0usize;

    while idx < command.len() {
        let ch = command[idx..].chars().next()?;
        match quote {
            Some('\'') => {
                if ch == '\'' {
                    quote = None;
                }
                idx += ch.len_utf8();
            }
            Some('"') => {
                if ch == '"' {
                    quote = None;
                } else if ch == '$' || ch == '`' || ch == '\\' {
                    return None;
                }
                idx += ch.len_utf8();
            }
            None => match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                    idx += 1;
                }
                '$' | '(' | ')' | '*' | '?' | '[' | ']' | '{' | '}' | '~' | '!' | '#' => {
                    return None;
                }
                '|' | '&' | ';' => {
                    let seg = &command[seg_start..idx];
                    if seg.trim().is_empty() {
                        return None;
                    }
                    let rest = &command[idx..];
                    let (op_len, next_receives_stdin_pipe) =
                        if rest.starts_with("&&") || rest.starts_with("||") {
                            (2usize, false)
                        } else if rest.starts_with("|&") {
                            return None;
                        } else if ch == '|' {
                            (1usize, true)
                        } else if ch == ';' {
                            (1usize, false)
                        } else {
                            // Standalone `&` (backgrounding) is strictly rejected.
                            return None;
                        };
                    let after_op = idx + op_len;
                    if command
                        .as_bytes()
                        .get(after_op)
                        .is_some_and(|b| matches!(b, b'|' | b'&' | b';'))
                    {
                        return None;
                    }
                    raw_segments.push((seg, current_receives_stdin_pipe));
                    if raw_segments.len() >= MAX_READ_ONLY_PIPELINE_SEGMENTS {
                        return None;
                    }
                    current_receives_stdin_pipe = next_receives_stdin_pipe;
                    idx = after_op;
                    seg_start = after_op;
                }
                _ => {
                    idx += ch.len_utf8();
                }
            },
            Some(_) => return None,
        }
    }

    if quote.is_some() {
        return None;
    }
    let tail = &command[seg_start..];
    if tail.trim().is_empty() {
        return None;
    }
    raw_segments.push((tail, current_receives_stdin_pipe));
    if raw_segments.is_empty() || raw_segments.len() > MAX_READ_ONLY_PIPELINE_SEGMENTS {
        return None;
    }

    // Tokenize each already-split segment allowing literal `;`/`|`/`&` ONLY inside single or
    // double quotes (still strictly rejecting unquoted `;`/`|`/`&` and all always-forbidden raw
    // shell characters). Downstream command verification restricts quoted `;`/`|`/`&` solely to
    // top-level shell wrappers and explicit literal pattern/delimiter/character-set operands.
    let mut segments = Vec::with_capacity(raw_segments.len());
    for (raw_seg, receives_stdin_pipe) in raw_segments {
        let tokens = parse_posix_tokens_inner(raw_seg, true)?;
        if tokens.is_empty() {
            return None;
        }
        segments.push((tokens, receives_stdin_pipe));
    }
    Some(segments)
}

fn token_arg_has_sensitive_value(token: &str, workspace_root: Option<&str>) -> bool {
    if is_sensitive_path_or_arg(token, workspace_root) {
        return true;
    }
    if let Some((_, val)) = token.split_once('=')
        && is_sensitive_path_or_arg(val, workspace_root)
    {
        return true;
    }
    // Check attached short-flag path forms such as `-C/etc/shadow` or `-f.env` using UTF-8-safe
    // char iteration (never byte-slicing `&token[2..]`, which panics on multi-byte flags like `-é`).
    let mut chars = token.chars();
    if chars.next() == Some('-')
        && let Some(flag_ch) = chars.next()
        && flag_ch != '-'
    {
        let rest = chars.as_str();
        if !rest.is_empty() && is_sensitive_path_or_arg(rest, workspace_root) {
            return true;
        }
    }
    false
}

/// Checks whether `arg` is a short ASCII flag cluster (`-la`, `-rn`) where every flag char is in
/// `allowed_chars`. UTF-8 safe (never panics on non-ASCII inputs like `-é` or `-🦀`).
fn is_short_flag_cluster(arg: &str, allowed_chars: &[char]) -> bool {
    let Some(rest) = arg.strip_prefix('-') else {
        return false;
    };
    !rest.is_empty() && !rest.starts_with('-') && rest.chars().all(|c| allowed_chars.contains(&c))
}

fn is_ascii_uint(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

fn is_safe_git_ref_or_confined_path_in_cwd(arg: &str, ws_path: &Path, git_cwd: &Path) -> bool {
    if arg.is_empty() || arg != arg.trim() {
        return false;
    }
    let Some(ws_str) = ws_path.to_str() else {
        return false;
    };
    if contains_path_glob_or_brace_chars(arg) || is_sensitive_path_or_arg(arg, Some(ws_str)) {
        return false;
    }
    if let Some((lhs, rhs)) = arg.split_once(':') {
        if lhs.trim().is_empty() && rhs.trim().is_empty() {
            return false;
        }
        if !lhs.trim().is_empty()
            && (contains_path_glob_or_brace_chars(lhs)
                || is_sensitive_path_or_arg(lhs, Some(ws_str)))
        {
            return false;
        }
        return rhs.is_empty() || is_confined_read_only_path_in_cwd(rhs, ws_path, git_cwd);
    }
    is_confined_read_only_path_in_cwd(arg, ws_path, git_cwd)
}

fn is_safe_git_read_only_argv_in_cwd(
    args: &[String],
    ws_path: &Path,
    effective_cwd: &Path,
) -> bool {
    let Some(ws_str) = ws_path.to_str() else {
        return false;
    };
    let mut git_cwd = effective_cwd.to_path_buf();

    // Parse git global flags strictly before the subcommand, resolving each `-C <dir>`
    // sequentially strictly within `ws_path`.
    let mut idx = 0usize;
    while idx < args.len() {
        let tok = args[idx].as_str();
        if !tok.starts_with('-') {
            break;
        }
        match tok {
            "--no-pager" | "--literal-pathspecs" | "--no-optional-locks" | "--bare" => {
                idx += 1;
            }
            "-C" => {
                let Some(dir) = args.get(idx + 1) else {
                    return false;
                };
                let Some(next_cwd) = resolve_confined_existing_dir(dir, ws_path, &git_cwd) else {
                    return false;
                };
                git_cwd = next_cwd;
                idx += 2;
            }
            _ => {
                if let Some(dir) = tok.strip_prefix("-C")
                    && !dir.is_empty()
                {
                    let Some(next_cwd) = resolve_confined_existing_dir(dir, ws_path, &git_cwd)
                    else {
                        return false;
                    };
                    git_cwd = next_cwd;
                    idx += 1;
                    continue;
                }
                // Reject `-c`, `--config-env`, `--git-dir`, `--work-tree`, `--exec-path`,
                // `--upload-pack`, `--receive-pack`, and any other unknown global option.
                return false;
            }
        }
    }

    // Fail closed if `.git` is missing/symlinked/escaping or `<git_dir>/config` configures any
    // helper binary (`fsmonitor`, `external`, `textconv`, `pager`, `sshcommand`, `askpass`,
    // `hookspath`, `editor`, `sequenceeditor`, `filter`, `include`, etc.).
    if !is_workspace_git_config_safe_for_read_only(ws_path, &git_cwd) {
        return false;
    }

    let Some(subcmd) = args.get(idx).map(String::as_str) else {
        return false;
    };
    let sub_args = &args[idx + 1..];

    // Universally reject dangerous git options in any subcommand position.
    for arg in sub_args {
        let a = arg.as_str();
        if a == "-c"
            || a == "--config-env"
            || a.starts_with("--config-env=")
            || a == "--git-dir"
            || a.starts_with("--git-dir=")
            || a == "--work-tree"
            || a.starts_with("--work-tree=")
            || a == "--exec-path"
            || a.starts_with("--exec-path=")
            || a == "--upload-pack"
            || a.starts_with("--upload-pack=")
            || a == "--receive-pack"
            || a.starts_with("--receive-pack=")
            || a == "--output"
            || a.starts_with("--output=")
            || a == "-o"
            || (a.starts_with("-o") && !a.starts_with("--"))
            || a == "--ext-diff"
            || a == "--textconv"
            || a == "--no-index"
            || a == "--open-files-in-pager"
            || a == "-O"
            || a == "--paginate"
        {
            return false;
        }
    }

    match subcmd {
        "status" => {
            let mut after_sep = false;
            for arg in sub_args {
                let a = arg.as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "-s" | "--short"
                            | "-b"
                            | "--branch"
                            | "--show-stash"
                            | "--porcelain"
                            | "--porcelain=v1"
                            | "--porcelain=v2"
                            | "--long"
                            | "-v"
                            | "--verbose"
                            | "-u"
                            | "-uno"
                            | "-unormal"
                            | "-uall"
                            | "--untracked-files"
                            | "--untracked-files=no"
                            | "--untracked-files=normal"
                            | "--untracked-files=all"
                            | "--ignored"
                            | "--ignored=no"
                            | "--ignored=traditional"
                            | "--ignored=matching"
                            | "--ahead-behind"
                            | "--no-ahead-behind"
                            | "--renames"
                            | "--no-renames"
                            | "--find-renames"
                            | "-z"
                            | "--column"
                            | "--no-column"
                    ) || is_short_flag_cluster(a, &['s', 'b', 'v', 'z']);
                    if !ok {
                        return false;
                    }
                } else if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
            }
            true
        }
        "log" => {
            let mut after_sep = false;
            let mut saw_patch_flag = false;
            let mut saw_no_ext_diff = false;
            let mut saw_no_textconv = false;
            let mut i = 0usize;
            while i < sub_args.len() {
                let a = sub_args[i].as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    i += 1;
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if a == "-n" || a == "--max-count" || a == "--skip" {
                    let Some(val) = sub_args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if matches!(
                    a,
                    "--since"
                        | "--after"
                        | "--until"
                        | "--before"
                        | "--author"
                        | "--committer"
                        | "--grep"
                        | "--pretty"
                        | "--format"
                        | "--date"
                        | "-S"
                        | "-G"
                ) {
                    let Some(val) = sub_args.get(i + 1) else {
                        return false;
                    };
                    if val.trim().is_empty() || val.starts_with('-') {
                        return false;
                    }
                    if matches!(a, "-S" | "-G") {
                        saw_patch_flag = true;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    if matches!(a, "-p" | "--patch" | "-u" | "--cc" | "-c" | "-m") {
                        saw_patch_flag = true;
                    }
                    if a == "--no-ext-diff" {
                        saw_no_ext_diff = true;
                    }
                    if a == "--no-textconv" {
                        saw_no_textconv = true;
                    }
                    let ok = matches!(
                        a,
                        "--oneline"
                            | "--stat"
                            | "--numstat"
                            | "--shortstat"
                            | "--name-only"
                            | "--name-status"
                            | "--graph"
                            | "--decorate"
                            | "--decorate=short"
                            | "--decorate=full"
                            | "--decorate=auto"
                            | "--decorate=no"
                            | "--no-decorate"
                            | "--all"
                            | "--branches"
                            | "--tags"
                            | "--remotes"
                            | "--first-parent"
                            | "--merges"
                            | "--no-merges"
                            | "--reverse"
                            | "--abbrev-commit"
                            | "--no-abbrev-commit"
                            | "--follow"
                            | "-p"
                            | "--patch"
                            | "--no-patch"
                            | "-s"
                            | "--no-textconv"
                            | "--no-ext-diff"
                            | "--color"
                            | "--no-color"
                    ) || a.strip_prefix('-').is_some_and(is_ascii_uint)
                        || a.strip_prefix("-n").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--max-count=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--skip=").is_some_and(is_ascii_uint)
                        || a.starts_with("--pretty=")
                        || a.starts_with("--format=")
                        || a.starts_with("--date=")
                        || a.starts_with("--since=")
                        || a.starts_with("--after=")
                        || a.starts_with("--until=")
                        || a.starts_with("--before=")
                        || a.starts_with("--author=")
                        || a.starts_with("--committer=")
                        || a.starts_with("--grep=")
                        || a.starts_with("--color=");
                    if !ok {
                        return false;
                    }
                } else if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
                i += 1;
            }
            !saw_patch_flag || (saw_no_ext_diff && saw_no_textconv)
        }
        "diff" => {
            let mut after_sep = false;
            let mut saw_no_ext_diff = false;
            let mut saw_no_textconv = false;
            let mut i = 0usize;
            while i < sub_args.len() {
                let a = sub_args[i].as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    i += 1;
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if a == "-U" {
                    let Some(val) = sub_args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    if a == "--no-ext-diff" {
                        saw_no_ext_diff = true;
                    }
                    if a == "--no-textconv" {
                        saw_no_textconv = true;
                    }
                    let ok = matches!(
                        a,
                        "--cached"
                            | "--staged"
                            | "--stat"
                            | "--numstat"
                            | "--shortstat"
                            | "--summary"
                            | "--name-only"
                            | "--name-status"
                            | "--check"
                            | "--compact-summary"
                            | "--raw"
                            | "--patch"
                            | "-p"
                            | "-w"
                            | "--ignore-all-space"
                            | "-b"
                            | "--ignore-space-change"
                            | "--ignore-space-at-eol"
                            | "--ignore-blank-lines"
                            | "--word-diff"
                            | "--color"
                            | "--no-color"
                            | "--no-ext-diff"
                            | "--no-textconv"
                            | "--no-prefix"
                            | "--submodule"
                            | "--find-renames"
                            | "-M"
                            | "--find-copies"
                            | "-C"
                            | "--relative"
                    ) || a.strip_prefix("-U").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--unified=").is_some_and(is_ascii_uint)
                        || a.starts_with("--word-diff=")
                        || a.starts_with("--color=")
                        || a.starts_with("--submodule=")
                        || a.starts_with("--find-renames=")
                        || a.starts_with("--diff-filter=")
                        || a.starts_with("--relative=");
                    if !ok {
                        return false;
                    }
                } else if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
                i += 1;
            }
            saw_no_ext_diff && saw_no_textconv
        }
        "show" => {
            let mut after_sep = false;
            let mut saw_no_ext_diff = false;
            let mut saw_no_textconv = false;
            for arg in sub_args {
                let a = arg.as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    if a == "--no-ext-diff" {
                        saw_no_ext_diff = true;
                    }
                    if a == "--no-textconv" {
                        saw_no_textconv = true;
                    }
                    let ok = matches!(
                        a,
                        "--stat"
                            | "--numstat"
                            | "--shortstat"
                            | "--name-only"
                            | "--name-status"
                            | "--oneline"
                            | "--no-patch"
                            | "-s"
                            | "-p"
                            | "--patch"
                            | "--color"
                            | "--no-color"
                            | "--no-ext-diff"
                            | "--no-textconv"
                            | "--abbrev-commit"
                            | "--no-abbrev-commit"
                    ) || a.starts_with("--pretty=")
                        || a.starts_with("--format=")
                        || a.starts_with("--date=")
                        || a.starts_with("--color=");
                    if !ok {
                        return false;
                    }
                } else if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
            }
            saw_no_ext_diff && saw_no_textconv
        }
        "rev-parse" => {
            for arg in sub_args {
                let a = arg.as_str();
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--abbrev-ref"
                            | "--short"
                            | "--verify"
                            | "--show-toplevel"
                            | "--show-prefix"
                            | "--show-cdup"
                            | "--is-inside-work-tree"
                            | "--is-bare-repository"
                            | "--symbolic"
                            | "--symbolic-full-name"
                            | "--quiet"
                            | "-q"
                            | "--"
                    ) || a.strip_prefix("--short=").is_some_and(is_ascii_uint)
                        || a.starts_with("--abbrev-ref=");
                    if !ok {
                        return false;
                    }
                } else if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
            }
            true
        }
        "ls-files" => {
            let mut after_sep = false;
            for arg in sub_args {
                let a = arg.as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--cached"
                            | "-d"
                            | "--deleted"
                            | "-m"
                            | "--modified"
                            | "--others"
                            | "--ignored"
                            | "-s"
                            | "--stage"
                            | "-u"
                            | "--unmerged"
                            | "-k"
                            | "--killed"
                            | "--exclude-standard"
                            | "-z"
                            | "--full-name"
                            | "--error-unmatch"
                    ) || is_short_flag_cluster(a, &['d', 'm', 's', 'u', 'k', 'z']);
                    if !ok {
                        return false;
                    }
                } else if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
            }
            true
        }
        "ls-tree" => {
            let mut after_sep = false;
            let mut positional = 0usize;
            for arg in sub_args {
                let a = arg.as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "-d" | "-r"
                            | "-t"
                            | "-l"
                            | "--long"
                            | "-z"
                            | "--name-only"
                            | "--name-status"
                            | "--full-name"
                            | "--full-tree"
                            | "--abbrev"
                    ) || is_short_flag_cluster(a, &['d', 'r', 't', 'l', 'z'])
                        || a.strip_prefix("--abbrev=").is_some_and(is_ascii_uint)
                        || a.starts_with("--format=");
                    if !ok {
                        return false;
                    }
                } else {
                    if positional == 0 {
                        if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                            return false;
                        }
                    } else if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    positional += 1;
                }
            }
            positional >= 1
        }
        "describe" => {
            for arg in sub_args {
                let a = arg.as_str();
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--tags"
                            | "--all"
                            | "--long"
                            | "--exact-match"
                            | "--always"
                            | "--dirty"
                            | "--broken"
                            | "--first-parent"
                            | "--contains"
                            | "--"
                    ) || a.strip_prefix("--abbrev=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--candidates=").is_some_and(is_ascii_uint)
                        || a.starts_with("--dirty=")
                        || a.starts_with("--match=")
                        || a.starts_with("--exclude=");
                    if !ok {
                        return false;
                    }
                } else if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
            }
            true
        }
        "blame" => {
            let mut after_sep = false;
            let mut saw_no_textconv = false;
            let mut i = 0usize;
            let mut positional = 0usize;
            while i < sub_args.len() {
                let a = sub_args[i].as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    positional += 1;
                    i += 1;
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if a == "-L" {
                    let Some(val) = sub_args.get(i + 1) else {
                        return false;
                    };
                    if val.trim().is_empty() || val.starts_with('-') {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    if a == "--no-textconv" {
                        saw_no_textconv = true;
                    }
                    let ok = matches!(
                        a,
                        "-n" | "--show-number"
                            | "-e"
                            | "--show-email"
                            | "-w"
                            | "-s"
                            | "-l"
                            | "-t"
                            | "-f"
                            | "--show-name"
                            | "--line-porcelain"
                            | "--porcelain"
                            | "--incremental"
                            | "--color-lines"
                            | "--no-textconv"
                    ) || a.strip_prefix("-L").is_some_and(|v| !v.is_empty())
                        || a.starts_with("--date=")
                        || a.strip_prefix("--abbrev=").is_some_and(is_ascii_uint);
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    positional += 1;
                }
                i += 1;
            }
            saw_no_textconv && positional >= 1
        }
        "shortlog" => {
            let mut after_sep = false;
            for arg in sub_args {
                let a = arg.as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--summary"
                            | "--numbered"
                            | "--email"
                            | "--committer"
                            | "--no-merges"
                            | "--all"
                            | "--branches"
                            | "--tags"
                    ) || is_short_flag_cluster(a, &['s', 'n', 'e'])
                        || a.starts_with("--since=")
                        || a.starts_with("--until=");
                    if !ok {
                        return false;
                    }
                } else if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                    return false;
                }
            }
            true
        }
        "grep" => {
            let mut after_sep = false;
            let mut saw_explicit_pattern = false;
            let mut saw_positional_pattern = false;
            let mut path_count = 0usize;
            let mut i = 0usize;
            while i < sub_args.len() {
                let a = sub_args[i].as_str();
                if after_sep {
                    if !is_existing_non_root_git_grep_path(a, ws_path, &git_cwd, false) {
                        return false;
                    }
                    path_count += 1;
                    i += 1;
                    continue;
                }
                if a == "--" {
                    if path_count > 0 {
                        return false;
                    }
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if a == "-e" {
                    if saw_positional_pattern {
                        return false;
                    }
                    let Some(val) = sub_args.get(i + 1) else {
                        return false;
                    };
                    if val.is_empty() {
                        return false;
                    }
                    saw_explicit_pattern = true;
                    i += 2;
                    continue;
                }
                if matches!(a, "-A" | "-B" | "-C" | "--max-depth") {
                    let Some(val) = sub_args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--line-number"
                            | "--ignore-case"
                            | "--word-regexp"
                            | "--fixed-strings"
                            | "--extended-regexp"
                            | "--perl-regexp"
                            | "--invert-match"
                            | "--files-with-matches"
                            | "--files-without-match"
                            | "--count"
                            | "--quiet"
                            | "--heading"
                            | "--break"
                            | "--cached"
                            | "--color"
                            | "--no-color"
                    ) || is_short_flag_cluster(
                        a,
                        &['n', 'i', 'w', 'F', 'E', 'P', 'v', 'l', 'L', 'h', 'H', 'q'],
                    ) || a.strip_prefix("-A").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-B").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-C").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--max-depth=").is_some_and(is_ascii_uint)
                        || a.starts_with("--color=");
                    if !ok {
                        return false;
                    }
                } else if !saw_explicit_pattern && !saw_positional_pattern {
                    saw_positional_pattern = true;
                } else {
                    if !is_existing_non_root_git_grep_path(a, ws_path, &git_cwd, true) {
                        return false;
                    }
                    path_count += 1;
                }
                i += 1;
            }
            (saw_explicit_pattern || saw_positional_pattern) && path_count >= 1
        }
        "cat-file" => {
            let mut positional = 0usize;
            for arg in sub_args {
                let a = arg.as_str();
                if a.starts_with('-') {
                    let ok = matches!(a, "-t" | "-s" | "-e" | "-p");
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    positional += 1;
                }
            }
            positional >= 1
        }
        "merge-base" => {
            let mut positional = 0usize;
            for arg in sub_args {
                let a = arg.as_str();
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--is-ancestor" | "--all" | "--octopus" | "--independent" | "--fork-point"
                    );
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    positional += 1;
                }
            }
            positional >= 2
        }
        "rev-list" => {
            let mut after_sep = false;
            let mut i = 0usize;
            let mut positional = 0usize;
            while i < sub_args.len() {
                let a = sub_args[i].as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    i += 1;
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if a == "-n" || a == "--max-count" {
                    let Some(val) = sub_args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--count"
                            | "--first-parent"
                            | "--merges"
                            | "--no-merges"
                            | "--left-right"
                            | "--left-only"
                            | "--right-only"
                            | "--reverse"
                            | "--all"
                            | "--branches"
                            | "--tags"
                            | "--remotes"
                            | "--abbrev-commit"
                            | "--oneline"
                    ) || a.strip_prefix("-n").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--max-count=").is_some_and(is_ascii_uint)
                        || a.starts_with("--since=")
                        || a.starts_with("--until=");
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd) {
                        return false;
                    }
                    positional += 1;
                }
                i += 1;
            }
            positional >= 1
                || sub_args
                    .iter()
                    .any(|a| matches!(a.as_str(), "--all" | "--branches" | "--tags" | "--remotes"))
        }
        "branch" => {
            let mut expect_ref_val = false;
            let mut saw_list = false;
            for arg in sub_args {
                let a = arg.as_str();
                if expect_ref_val {
                    if a.starts_with('-')
                        || !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd)
                    {
                        return false;
                    }
                    expect_ref_val = false;
                    continue;
                }
                match a {
                    "-a" | "--all" | "-r" | "--remotes" | "-v" | "-vv" | "--verbose"
                    | "--show-current" | "--color" | "--no-color" | "--abbrev" | "--no-abbrev"
                    | "-i" | "--ignore-case" | "--no-merged" | "--merged" => {}
                    "--list" => {
                        saw_list = true;
                    }
                    "--contains" | "--no-contains" | "--points-at" => {
                        expect_ref_val = true;
                    }
                    _ if a.starts_with("--contains=")
                        || a.starts_with("--no-contains=")
                        || a.starts_with("--merged=")
                        || a.starts_with("--no-merged=")
                        || a.starts_with("--points-at=")
                        || a.starts_with("--sort=")
                        || a.starts_with("--format=")
                        || a.starts_with("--color=")
                        || a.starts_with("--abbrev=") => {}
                    _ if a.starts_with('-') => return false,
                    // Bare positional args are only permitted as filter patterns after `--list`.
                    _ => {
                        if !saw_list || is_sensitive_path_or_arg(a, Some(ws_str)) {
                            return false;
                        }
                    }
                }
            }
            !expect_ref_val
        }
        "tag" => {
            let mut saw_list = false;
            let mut expect_val = false;
            for arg in sub_args {
                let a = arg.as_str();
                if expect_val {
                    if a.starts_with('-')
                        || !is_safe_git_ref_or_confined_path_in_cwd(a, ws_path, &git_cwd)
                    {
                        return false;
                    }
                    expect_val = false;
                    continue;
                }
                match a {
                    "-l" | "--list" => saw_list = true,
                    "-i" | "--ignore-case" | "--no-merged" | "--merged" | "--color"
                    | "--no-color" => {}
                    "-n" | "--contains" | "--no-contains" | "--points-at" => {
                        expect_val = true;
                    }
                    _ if a.strip_prefix("-n").is_some_and(is_ascii_uint)
                        || a.starts_with("--sort=")
                        || a.starts_with("--format=")
                        || a.starts_with("--contains=")
                        || a.starts_with("--no-contains=")
                        || a.starts_with("--merged=")
                        || a.starts_with("--no-merged=")
                        || a.starts_with("--points-at=") => {}
                    _ if a.starts_with('-') => return false,
                    _ => {
                        if !saw_list || is_sensitive_path_or_arg(a, Some(ws_str)) {
                            return false;
                        }
                    }
                }
            }
            saw_list && !expect_val
        }
        // Explicitly disallow network-capable `git remote show`: allow ONLY `git remote` with no
        // args or `-v` / `--verbose`.
        "remote" => match sub_args {
            [] => true,
            [only] => matches!(only.as_str(), "-v" | "--verbose"),
            _ => false,
        },
        _ => false,
    }
}

fn is_safe_head_tail_count(val: &str, allow_plus: bool) -> bool {
    if let Some(rest) = val.strip_prefix('+') {
        allow_plus && is_ascii_uint(rest)
    } else {
        is_ascii_uint(val)
    }
}

fn is_safe_find_numeric_arg(val: &str) -> bool {
    let trimmed = val.trim();
    if trimmed.is_empty() {
        return false;
    }
    let body = trimmed
        .strip_prefix('+')
        .or_else(|| trimmed.strip_prefix('-'))
        .unwrap_or(trimmed);
    if body.is_empty() {
        return false;
    }
    let digits = body
        .strip_suffix(|c: char| matches!(c, 'b' | 'c' | 'w' | 'k' | 'M' | 'G'))
        .unwrap_or(body);
    is_ascii_uint(digits)
}

fn is_positive_ascii_uint(s: &str) -> bool {
    is_ascii_uint(s) && s.parse::<u64>().is_ok_and(|n| n >= 1)
}

fn is_safe_sort_key_pos(pos: &str) -> bool {
    if pos.is_empty() {
        return false;
    }
    let bytes = pos.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if !is_positive_ascii_uint(&pos[..i]) {
        return false;
    }
    if bytes.get(i) == Some(&b'.') {
        i += 1;
        let char_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if !is_positive_ascii_uint(&pos[char_start..i]) {
            return false;
        }
    }
    bytes[i..].iter().all(|b| {
        matches!(
            b,
            b'b' | b'd' | b'f' | b'g' | b'h' | b'i' | b'M' | b'n' | b'R' | b'r' | b'V'
        )
    })
}

fn is_safe_sort_keydef(s: &str) -> bool {
    if let Some((pos1, pos2)) = s.split_once(',') {
        !pos2.contains(',') && is_safe_sort_key_pos(pos1) && is_safe_sort_key_pos(pos2)
    } else {
        is_safe_sort_key_pos(s)
    }
}

fn is_safe_cut_list(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    s.split(',').all(|item| {
        if item.is_empty() {
            return false;
        }
        if let Some((start, end)) = item.split_once('-') {
            if end.contains('-') {
                return false;
            }
            match (start.is_empty(), end.is_empty()) {
                (true, true) => false,
                (true, false) => is_positive_ascii_uint(end),
                (false, true) => is_positive_ascii_uint(start),
                (false, false) => {
                    is_positive_ascii_uint(start)
                        && is_positive_ascii_uint(end)
                        && start.parse::<u64>().ok() <= end.parse::<u64>().ok()
                }
            }
        } else {
            is_positive_ascii_uint(item)
        }
    })
}

/// Validates a read-only `date +<format>` operand, capping `strftime` numeric field widths
/// (`<= 32` per directive and `<= 256` cumulative width budget) so padded directives like
/// `+%999999999Y` cannot trigger memory/output exhaustion.
fn is_safe_date_format(fmt: &str) -> bool {
    if !fmt.starts_with('+')
        || fmt.len() > 128
        || contains_forbidden_raw_shell_chars(fmt)
        || !fmt.bytes().all(|b| (0x20..=0x7e).contains(&b))
    {
        return false;
    }
    let bytes = &fmt.as_bytes()[1..];
    let mut i = 0usize;
    let mut total_width_budget = 0usize;
    while i < bytes.len() {
        if bytes[i] != b'%' {
            i += 1;
            continue;
        }
        i += 1;
        if i >= bytes.len() {
            return false;
        }
        if bytes[i] == b'%' {
            i += 1;
            continue;
        }
        while i < bytes.len() && matches!(bytes[i], b'-' | b'_' | b'0' | b'^' | b'#' | b'+') {
            i += 1;
        }
        let mut width = 0usize;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            width = width
                .saturating_mul(10)
                .saturating_add((bytes[i] - b'0') as usize);
            if width > 32 {
                return false;
            }
            i += 1;
        }
        total_width_budget = total_width_budget.saturating_add(width);
        if total_width_budget > 256 {
            return false;
        }
        let mut colons = 0usize;
        while i < bytes.len() && bytes[i] == b':' {
            colons += 1;
            if colons > 3 {
                return false;
            }
            i += 1;
        }
        if i + 1 < bytes.len()
            && matches!(bytes[i], b'E' | b'O')
            && bytes[i + 1].is_ascii_alphabetic()
        {
            i += 1;
        }
        if i >= bytes.len() || !bytes[i].is_ascii_alphabetic() {
            return false;
        }
        i += 1;
    }
    true
}

/// Fail-closed verifier for pre-tokenized shell argv slices (`Vec<String>` / `&[String]`)
/// permitting ONLY curated read-only inspection commands with explicit positive option allowlists
/// and strict path confinement within `ws_path` (resolving relative path operands against
/// `effective_cwd`).
pub(super) fn is_safe_read_only_shell_argv_in_cwd(
    argv: &[String],
    ws_path: &Path,
    effective_cwd: &Path,
    allow_git_read_only: bool,
    receives_stdin_pipe: bool,
) -> bool {
    let Some(ws_str) = ws_path.to_str() else {
        return false;
    };
    if canonical_existing_workspace_root(Some(ws_str)).is_none() {
        return false;
    }
    if argv.is_empty() {
        return false;
    }

    for tok in argv {
        if tok.is_empty() || contains_always_forbidden_raw_shell_chars(tok) {
            return false;
        }
    }

    let program = argv[0].as_str();
    // Reject path-qualified binaries (e.g. `./ls`, `/bin/sh`) and whitespace-padded names.
    if program != program.trim() || program.contains('/') || program.contains('\\') {
        return false;
    }
    let program_lower = program.to_ascii_lowercase();
    if FORBIDDEN_READ_ONLY_SHELL_COMMANDS.contains(&program_lower.as_str()) {
        return false;
    }

    let args = &argv[1..];
    for arg in args {
        if token_arg_has_sensitive_value(arg, Some(ws_str)) {
            return false;
        }
    }

    // Reject `;`, `|`, `&` across all arguments of every command except the explicit
    // pattern/delimiter/character-set commands, which enforce `contains_forbidden_raw_shell_chars`
    // on all paths and non-pattern/non-delimiter tokens below.
    if !matches!(program, "grep" | "egrep" | "fgrep" | "rg" | "cut" | "tr")
        && args.iter().any(|a| contains_forbidden_raw_shell_chars(a))
    {
        return false;
    }

    match program {
        "pwd" => args
            .iter()
            .all(|a| matches!(a.as_str(), "-L" | "-P" | "--logical" | "--physical")),
        "whoami" => args.is_empty(),
        "id" => args.iter().all(|a| {
            matches!(
                a.as_str(),
                "--user" | "--group" | "--groups" | "--name" | "--real"
            ) || is_short_flag_cluster(a.as_str(), &['u', 'g', 'G', 'n', 'r'])
        }),
        "uname" => args.iter().all(|a| {
            matches!(
                a.as_str(),
                "--all"
                    | "--kernel-name"
                    | "--nodename"
                    | "--kernel-release"
                    | "--kernel-version"
                    | "--machine"
                    | "--processor"
                    | "--hardware-platform"
                    | "--operating-system"
            ) || is_short_flag_cluster(a.as_str(), &['a', 's', 'n', 'r', 'v', 'm', 'p', 'i', 'o'])
        }),
        "echo" => {
            // Allow optional leading `-n` / `-E` flags before non-`-`-prefixed literal text
            // arguments; reject escape-enabling flags (`-e`, `-ne`, `-en`), trailing flags,
            // overlong tokens/totals, Unicode control characters (including C1 controls), and any
            // forbidden raw shell characters.
            if args.len() > 64 {
                return false;
            }
            let mut saw_positional = false;
            let mut total_bytes = 0usize;
            for arg in args {
                let a = arg.as_str();
                total_bytes = total_bytes.saturating_add(a.len());
                if a.len() > 1024
                    || total_bytes > 4096
                    || contains_forbidden_raw_shell_chars(a)
                    || a.chars().any(|c| c.is_control() && c != '\t')
                {
                    return false;
                }
                if !saw_positional && matches!(a, "-n" | "-E") {
                    continue;
                }
                if a.starts_with('-') {
                    return false;
                }
                saw_positional = true;
            }
            true
        }
        "date" => {
            // Strict positive allowlist: POSIX/BSD `date` sets the system clock when given a
            // positional operand that does not start with `+`, and `-s`/`-f`/`-r`/`-d` can mutate
            // the clock or read/stat arbitrary files. Allow only curated read-only format flags
            // before at most one bounded printable-ASCII `+<format>` operand (no `--`, trailing
            // tokens, or huge `strftime` width padding directives).
            let mut saw_format = false;
            for arg in args {
                if saw_format {
                    return false;
                }
                let a = arg.as_str();
                if matches!(
                    a,
                    "-u" | "--utc"
                        | "--universal"
                        | "-R"
                        | "--rfc-email"
                        | "--rfc-2822"
                        | "-I"
                        | "--iso-8601"
                        | "--iso-8601=date"
                        | "--iso-8601=hours"
                        | "--iso-8601=minutes"
                        | "--iso-8601=seconds"
                        | "--iso-8601=ns"
                        | "--rfc-3339=date"
                        | "--rfc-3339=seconds"
                        | "--rfc-3339=ns"
                ) {
                    continue;
                }
                if is_safe_date_format(a) {
                    saw_format = true;
                    continue;
                }
                return false;
            }
            true
        }
        "which" => {
            let mut count = 0usize;
            for arg in args {
                let a = arg.as_str();
                if matches!(a, "-a" | "--all") {
                    continue;
                }
                if a.starts_with('-')
                    || a.starts_with('.')
                    || a.contains('/')
                    || a.contains('\\')
                    || !a.bytes().all(|b| {
                        b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'+' | b'-')
                    })
                {
                    return false;
                }
                count += 1;
            }
            count >= 1
        }
        "ls" => {
            let mut after_sep = false;
            let mut paths = 0usize;
            for arg in args {
                let a = arg.as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--all"
                            | "--almost-all"
                            | "--human-readable"
                            | "--recursive"
                            | "--reverse"
                            | "--directory"
                            | "--classify"
                            | "--no-group"
                            | "--numeric-uid-gid"
                            | "--color"
                            | "--color=auto"
                            | "--color=always"
                            | "--color=never"
                            | "--group-directories-first"
                            | "--full-time"
                            | "--sort=none"
                            | "--sort=size"
                            | "--sort=time"
                            | "--sort=version"
                            | "--sort=extension"
                    ) || is_short_flag_cluster(
                        a,
                        &[
                            'l', 'a', 'A', 'h', '1', 'r', 'S', 't', 'F', 'R', 'd', 'C', 'i', 'm',
                            'n', 'p', 'q', 's', 'u', 'U', 'X', 'v',
                        ],
                    );
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
            }
            true
        }
        "cat" => {
            let mut after_sep = false;
            let mut paths = 0usize;
            for arg in args {
                let a = arg.as_str();
                if after_sep {
                    if a == "-" || !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--number"
                            | "--number-nonblank"
                            | "--squeeze-blank"
                            | "--show-ends"
                            | "--show-tabs"
                            | "--show-all"
                            | "--show-nonprinting"
                    ) || is_short_flag_cluster(
                        a,
                        &['n', 'b', 'E', 'T', 's', 'v', 'A', 'e', 't'],
                    );
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
            }
            paths >= 1 || receives_stdin_pipe
        }
        "head" | "tail" => {
            let is_tail = program == "tail";
            let mut after_sep = false;
            let mut paths = 0usize;
            let mut i = 0usize;
            while i < args.len() {
                let a = args[i].as_str();
                if after_sep {
                    if a == "-" || !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    i += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                // Reject obsolete `+`-prefixed legacy options before `--` so `tail +1f` /
                // `tail +f` cannot enable follow mode and standalone `tail +5` cannot read stdin.
                if a.starts_with('+') {
                    return false;
                }
                if matches!(a, "-n" | "--lines" | "-c" | "--bytes") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_safe_head_tail_count(val, is_tail) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(a, "-q" | "--quiet" | "--silent" | "-v" | "--verbose")
                        || a.strip_prefix('-')
                            .is_some_and(|v| is_safe_head_tail_count(v, false))
                        || a.strip_prefix("-n")
                            .is_some_and(|v| is_safe_head_tail_count(v, is_tail))
                        || a.strip_prefix("-c")
                            .is_some_and(|v| is_safe_head_tail_count(v, is_tail))
                        || a.strip_prefix("--lines=")
                            .is_some_and(|v| is_safe_head_tail_count(v, is_tail))
                        || a.strip_prefix("--bytes=")
                            .is_some_and(|v| is_safe_head_tail_count(v, is_tail));
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
                i += 1;
            }
            paths >= 1 || receives_stdin_pipe
        }
        "wc" => {
            let mut after_sep = false;
            let mut paths = 0usize;
            for arg in args {
                let a = arg.as_str();
                if after_sep {
                    if a == "-" || !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--lines" | "--words" | "--bytes" | "--chars" | "--max-line-length"
                    ) || is_short_flag_cluster(a, &['l', 'w', 'c', 'L', 'm']);
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
            }
            paths >= 1 || receives_stdin_pipe
        }
        "stat" => {
            let mut after_sep = false;
            let mut paths = 0usize;
            let mut i = 0usize;
            while i < args.len() {
                let a = args[i].as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    i += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if matches!(a, "-c" | "--format" | "--printf") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if val.trim().is_empty() {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(a, "-t" | "--terse" | "-x")
                        || a.starts_with("--format=")
                        || a.starts_with("--printf=");
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
                i += 1;
            }
            paths >= 1
        }
        "file" => {
            let mut after_sep = false;
            let mut paths = 0usize;
            for arg in args {
                let a = arg.as_str();
                if after_sep {
                    if a == "-" || !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--brief"
                            | "--mime"
                            | "--mime-type"
                            | "--mime-encoding"
                            | "--no-pad"
                            | "--no-dereference"
                    ) || is_short_flag_cluster(a, &['b', 'i', 'I', 'N', 'h']);
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
            }
            paths >= 1
        }
        "tree" => {
            let mut after_sep = false;
            let mut paths = 0usize;
            let mut i = 0usize;
            while i < args.len() {
                let a = args[i].as_str();
                if after_sep {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    i += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if a == "-L" {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if matches!(a, "-I" | "-P") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if val.trim().is_empty() || is_sensitive_path_or_arg(val, Some(ws_str)) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(a, "--dirsfirst" | "--noreport" | "--gitignore" | "--prune")
                        || is_short_flag_cluster(
                            a,
                            &['d', 'f', 'i', 'D', 'F', 'p', 'h', 's', 'u', 'C', 'n', 'r'],
                        );
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
                i += 1;
            }
            true
        }
        "grep" | "egrep" | "fgrep" => {
            // Strictly non-recursive: disallow `-r`, `-R`, `--recursive`, `-S`, `-d`,
            // `--directories`, `--devices`, `-f`, `--file`, and require at least one explicit,
            // confined, non-sensitive, non-root file path operand (or piped stdin).
            let mut after_sep = false;
            let mut saw_explicit_pattern = false;
            let mut saw_positional_pattern = false;
            let mut path_count = 0usize;
            let mut i = 0usize;
            while i < args.len() {
                let a = args[i].as_str();
                if after_sep {
                    if !saw_explicit_pattern && !saw_positional_pattern {
                        saw_positional_pattern = true;
                    } else if !is_explicit_non_root_search_path(a, ws_path, effective_cwd) {
                        return false;
                    } else {
                        path_count += 1;
                    }
                    i += 1;
                    continue;
                }
                // Enforce strict POSIX option-before-operand ordering: once a positional
                // pattern or file path has been parsed without `--`, reject `--` and any
                // `-`-prefixed token so GNU and BSD/POSIX getopt cannot diverge or open
                // dash-prefixed filenames.
                if (saw_positional_pattern || path_count > 0) && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if matches!(a, "-e" | "--regexp") {
                    if saw_positional_pattern {
                        return false;
                    }
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if val.is_empty() {
                        return false;
                    }
                    saw_explicit_pattern = true;
                    i += 2;
                    continue;
                }
                if matches!(
                    a,
                    "-A" | "--after-context"
                        | "-B"
                        | "--before-context"
                        | "-C"
                        | "--context"
                        | "-m"
                        | "--max-count"
                ) {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    if let Some(val) = a.strip_prefix("--regexp=") {
                        if saw_positional_pattern || val.is_empty() {
                            return false;
                        }
                        saw_explicit_pattern = true;
                        i += 1;
                        continue;
                    }
                    let ok = matches!(
                        a,
                        "--line-number"
                            | "--ignore-case"
                            | "--fixed-strings"
                            | "--word-regexp"
                            | "--line-regexp"
                            | "--invert-match"
                            | "--files-with-matches"
                            | "--files-without-match"
                            | "--count"
                            | "--with-filename"
                            | "--no-filename"
                            | "--quiet"
                            | "--silent"
                            | "--extended-regexp"
                            | "--perl-regexp"
                            | "--only-matching"
                            | "--color=never"
                            | "--color=auto"
                            | "--color=always"
                            | "--binary-files=without-match"
                    ) || is_short_flag_cluster(
                        a,
                        &[
                            'n', 'i', 'w', 'x', 'F', 'E', 'P', 'v', 'l', 'L', 'c', 'H', 'h', 'q',
                            's', 'o', 'I',
                        ],
                    ) || a.strip_prefix("-A").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-B").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-C").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-m").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--after-context=")
                            .is_some_and(is_ascii_uint)
                        || a.strip_prefix("--before-context=")
                            .is_some_and(is_ascii_uint)
                        || a.strip_prefix("--context=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--max-count=").is_some_and(is_ascii_uint);
                    if !ok {
                        return false;
                    }
                } else if !saw_explicit_pattern && !saw_positional_pattern {
                    saw_positional_pattern = true;
                } else {
                    if !is_explicit_non_root_search_path(a, ws_path, effective_cwd) {
                        return false;
                    }
                    path_count += 1;
                }
                i += 1;
            }
            (saw_explicit_pattern || saw_positional_pattern)
                && (path_count >= 1 || receives_stdin_pipe)
        }
        "rg" => {
            // Strictly separate ripgrep verifier: disallow `-r`/`--replace`, `-u`/`--unrestricted`,
            // `--no-ignore*`, `--hidden`/`-.`, `-L`/`--follow`, `--pre`, `--pre-glob`, `-f`/`--file`,
            // validate `-g`/`--glob`/`--iglob` against `is_safe_rg_glob`, and require at least one
            // explicit, confined, non-root path operand (never omitted path or `.`).
            let mut after_sep = false;
            let mut saw_explicit_pattern = false;
            let mut saw_positional_pattern = false;
            let mut files_only = false;
            let mut path_count = 0usize;
            let mut i = 0usize;
            let is_safe_rg_type = |v: &str| {
                !v.is_empty()
                    && v.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            };
            while i < args.len() {
                let a = args[i].as_str();
                if after_sep {
                    if !files_only && !saw_explicit_pattern && !saw_positional_pattern {
                        saw_positional_pattern = true;
                    } else if !is_explicit_non_root_search_path(a, ws_path, effective_cwd) {
                        return false;
                    } else {
                        path_count += 1;
                    }
                    i += 1;
                    continue;
                }
                if (saw_positional_pattern || path_count > 0) && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if matches!(a, "-e" | "--regexp") {
                    if saw_positional_pattern {
                        return false;
                    }
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if val.is_empty() {
                        return false;
                    }
                    saw_explicit_pattern = true;
                    i += 2;
                    continue;
                }
                if matches!(
                    a,
                    "-A" | "--after-context"
                        | "-B"
                        | "--before-context"
                        | "-C"
                        | "--context"
                        | "-m"
                        | "--max-count"
                        | "--max-depth"
                        | "--max-columns"
                ) {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if matches!(a, "-t" | "--type" | "-T" | "--type-not") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_safe_rg_type(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if matches!(a, "-g" | "--glob" | "--iglob") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_safe_rg_glob(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    if a == "--files" {
                        if saw_positional_pattern {
                            return false;
                        }
                        files_only = true;
                        i += 1;
                        continue;
                    }
                    if let Some(val) = a.strip_prefix("--regexp=") {
                        if saw_positional_pattern || val.is_empty() {
                            return false;
                        }
                        saw_explicit_pattern = true;
                        i += 1;
                        continue;
                    }
                    let ok = matches!(
                        a,
                        "--line-number"
                            | "--no-line-number"
                            | "--ignore-case"
                            | "--smart-case"
                            | "--case-sensitive"
                            | "--fixed-strings"
                            | "--word-regexp"
                            | "--line-regexp"
                            | "--invert-match"
                            | "--files-with-matches"
                            | "--files-without-match"
                            | "--count"
                            | "--count-matches"
                            | "--with-filename"
                            | "--no-filename"
                            | "--no-heading"
                            | "--heading"
                            | "--quiet"
                            | "--silent"
                            | "--only-matching"
                            | "--color=never"
                            | "--color=auto"
                            | "--color=always"
                            | "--vimgrep"
                            | "--json"
                            | "--stats"
                            | "--multiline"
                            | "--sort=path"
                            | "--sortr=path"
                    ) || is_short_flag_cluster(
                        a,
                        &[
                            'n', 'N', 'i', 'S', 's', 'F', 'w', 'x', 'v', 'l', 'c', 'H', 'I', 'q',
                            'o', 'U',
                        ],
                    ) || a.strip_prefix("-A").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-B").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-C").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-m").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--after-context=")
                            .is_some_and(is_ascii_uint)
                        || a.strip_prefix("--before-context=")
                            .is_some_and(is_ascii_uint)
                        || a.strip_prefix("--context=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--max-count=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--max-depth=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--max-columns=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--type=").is_some_and(is_safe_rg_type)
                        || a.strip_prefix("--type-not=").is_some_and(is_safe_rg_type)
                        || a.strip_prefix("-g").is_some_and(is_safe_rg_glob)
                        || a.strip_prefix("--glob=").is_some_and(is_safe_rg_glob)
                        || a.strip_prefix("--iglob=").is_some_and(is_safe_rg_glob);
                    if !ok {
                        return false;
                    }
                } else if !files_only && !saw_explicit_pattern && !saw_positional_pattern {
                    saw_positional_pattern = true;
                } else {
                    if !is_explicit_non_root_search_path(a, ws_path, effective_cwd) {
                        return false;
                    }
                    path_count += 1;
                }
                i += 1;
            }
            if files_only {
                path_count >= 1
            } else {
                (saw_explicit_pattern || saw_positional_pattern)
                    && (path_count >= 1 || receives_stdin_pipe)
            }
        }
        "sort" => {
            // Strictly omit mutating/exec/resource-bypass flags (`-o`, `--output`,
            // `--compress-program`, `--files0-from`, `-T`, `--temporary-directory`,
            // `--random-source`, `-S`, `--buffer-size`, `--parallel`, `--batch-size`).
            let mut after_sep = false;
            let mut paths = 0usize;
            let mut i = 0usize;
            while i < args.len() {
                let a = args[i].as_str();
                if after_sep {
                    if a == "-" || !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    i += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                // Reject legacy `+POS` key syntax before `--` so it cannot masquerade as a file.
                if a.starts_with('+') {
                    return false;
                }
                if matches!(a, "-k" | "--key") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_safe_sort_keydef(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if matches!(a, "-t" | "--field-separator") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if val.chars().count() != 1 {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--reverse"
                            | "--numeric-sort"
                            | "--unique"
                            | "--ignore-case"
                            | "--human-numeric-sort"
                            | "--version-sort"
                            | "--stable"
                            | "--check"
                            | "--dictionary-order"
                            | "--ignore-leading-blanks"
                            | "--ignore-nonprinting"
                    ) || is_short_flag_cluster(
                        a,
                        &[
                            'r', 'n', 'u', 'f', 'h', 'b', 'd', 'i', 'M', 'V', 's', 'c', 'C', 'g',
                            'R',
                        ],
                    ) || a.strip_prefix("-k").is_some_and(is_safe_sort_keydef)
                        || a.strip_prefix("--key=").is_some_and(is_safe_sort_keydef)
                        || a.strip_prefix("-t").is_some_and(|v| v.chars().count() == 1)
                        || a.strip_prefix("--field-separator=")
                            .is_some_and(|v| v.chars().count() == 1);
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
                i += 1;
            }
            paths >= 1 || receives_stdin_pipe
        }
        "uniq" => {
            // CRITICAL POSIX SAFETY: `uniq INPUT OUTPUT` writes to its 2nd positional operand.
            // Allow ONLY 0 paths when fed by a pipe, and ONLY 1 confined path when standalone.
            // Once the single allowed input path has been seen, reject ANY subsequent argument
            // (flags, `--`, or a 2nd operand) so non-permuting POSIX `getopt` implementations
            // can never open a trailing argument as an output file.
            let mut after_sep = false;
            let mut paths = 0usize;
            let mut i = 0usize;
            while i < args.len() {
                let a = args[i].as_str();
                if paths > 0 {
                    return false;
                }
                if after_sep {
                    if a == "-" || !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    i += 1;
                    continue;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                // Reject legacy `+N` skip syntax before `--` so standalone `uniq +1` cannot
                // read stdin under BSD/legacy-POSIX `uniq`.
                if a.starts_with('+') {
                    return false;
                }
                if matches!(
                    a,
                    "-f" | "--skip-fields" | "-s" | "--skip-chars" | "-w" | "--check-chars"
                ) {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_ascii_uint(val) {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    let ok = matches!(
                        a,
                        "--count" | "--repeated" | "--all-repeated" | "--ignore-case" | "--unique"
                    ) || is_short_flag_cluster(a, &['c', 'd', 'D', 'i', 'u'])
                        || a.strip_prefix("-f").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-s").is_some_and(is_ascii_uint)
                        || a.strip_prefix("-w").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--skip-fields=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--skip-chars=").is_some_and(is_ascii_uint)
                        || a.strip_prefix("--check-chars=").is_some_and(is_ascii_uint);
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
                i += 1;
            }
            if receives_stdin_pipe {
                paths == 0
            } else {
                paths == 1
            }
        }
        "cut" => {
            let mut after_sep = false;
            let mut saw_selector = false;
            let mut paths = 0usize;
            let mut i = 0usize;
            while i < args.len() {
                let a = args[i].as_str();
                if after_sep {
                    if a == "-" || !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                    i += 1;
                    continue;
                }
                if paths > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    i += 1;
                    continue;
                }
                if matches!(
                    a,
                    "-b" | "--bytes" | "-c" | "--characters" | "-f" | "--fields"
                ) {
                    if saw_selector {
                        return false;
                    }
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if !is_safe_cut_list(val) {
                        return false;
                    }
                    saw_selector = true;
                    i += 2;
                    continue;
                }
                if matches!(a, "-d" | "--delimiter") {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if val.chars().count() != 1 {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a == "--output-delimiter" {
                    let Some(val) = args.get(i + 1) else {
                        return false;
                    };
                    if val.is_empty() {
                        return false;
                    }
                    i += 2;
                    continue;
                }
                if a.starts_with('-') {
                    if let Some(val) = a
                        .strip_prefix("-b")
                        .or_else(|| a.strip_prefix("-c"))
                        .or_else(|| a.strip_prefix("-f"))
                        .or_else(|| a.strip_prefix("--bytes="))
                        .or_else(|| a.strip_prefix("--characters="))
                        .or_else(|| a.strip_prefix("--fields="))
                    {
                        if saw_selector || !is_safe_cut_list(val) {
                            return false;
                        }
                        saw_selector = true;
                        i += 1;
                        continue;
                    }
                    let ok = matches!(a, "--only-delimited" | "--complement")
                        || is_short_flag_cluster(a, &['s', 'n'])
                        || a.strip_prefix("-d").is_some_and(|v| v.chars().count() == 1)
                        || a.strip_prefix("--delimiter=")
                            .is_some_and(|v| v.chars().count() == 1)
                        || a.strip_prefix("--output-delimiter=")
                            .is_some_and(|v| !v.is_empty());
                    if !ok {
                        return false;
                    }
                } else {
                    if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                        return false;
                    }
                    paths += 1;
                }
                i += 1;
            }
            saw_selector && (paths >= 1 || receives_stdin_pipe)
        }
        "tr" => {
            if !receives_stdin_pipe {
                return false;
            }
            let mut after_sep = false;
            let mut delete_mode = false;
            let mut squeeze_mode = false;
            let mut operands = 0usize;
            for arg in args {
                let a = arg.as_str();
                if after_sep {
                    if a.is_empty() {
                        return false;
                    }
                    operands += 1;
                    continue;
                }
                if operands > 0 && a.starts_with('-') {
                    return false;
                }
                if a == "--" {
                    after_sep = true;
                    continue;
                }
                if a.starts_with('-') {
                    if a == "--delete" {
                        delete_mode = true;
                    } else if a == "--squeeze-repeats" {
                        squeeze_mode = true;
                    } else if matches!(a, "--complement" | "--truncate-set1") {
                        // Allowed standalone long flags.
                    } else if is_short_flag_cluster(a, &['c', 'C', 'd', 's', 't']) {
                        if a.contains('d') {
                            delete_mode = true;
                        }
                        if a.contains('s') {
                            squeeze_mode = true;
                        }
                    } else {
                        return false;
                    }
                } else {
                    if a.is_empty() {
                        return false;
                    }
                    operands += 1;
                }
            }
            match (delete_mode, squeeze_mode) {
                (false, false) => operands == 2,
                (true, false) => operands == 1,
                (true, true) => operands == 2,
                (false, true) => matches!(operands, 1 | 2),
            }
        }
        "find" => {
            let mut i = 0usize;
            // Optional leading `-P` (never follow symlinks); explicitly reject `-L`/`-H`.
            while i < args.len() && args[i] == "-P" {
                i += 1;
            }
            // Leading search paths before the first predicate/expression.
            while i < args.len() {
                let a = args[i].as_str();
                if a.starts_with('-') || a == "!" {
                    break;
                }
                if !is_confined_read_only_path_in_cwd(a, ws_path, effective_cwd) {
                    return false;
                }
                i += 1;
            }
            // Strict positive predicate allowlist.
            while i < args.len() {
                let a = args[i].as_str();
                match a {
                    "-print" | "-print0" | "-ls" | "-empty" | "-readable" | "-not" | "!"
                    | "-and" | "-a" | "-or" | "-depth" | "-prune" | "-xdev" | "-mount" => {
                        i += 1;
                    }
                    "-name" | "-iname" | "-path" | "-ipath" | "-wholename" | "-iwholename"
                    | "-regex" | "-iregex" => {
                        let Some(val) = args.get(i + 1) else {
                            return false;
                        };
                        if val.trim().is_empty() || is_sensitive_path_or_arg(val, Some(ws_str)) {
                            return false;
                        }
                        i += 2;
                    }
                    "-type" => {
                        let Some(val) = args.get(i + 1) else {
                            return false;
                        };
                        if val.is_empty()
                            || !val
                                .split(',')
                                .all(|part| matches!(part, "f" | "d" | "l" | "p" | "s"))
                        {
                            return false;
                        }
                        i += 2;
                    }
                    "-maxdepth" | "-mindepth" => {
                        let Some(val) = args.get(i + 1) else {
                            return false;
                        };
                        if !is_ascii_uint(val) {
                            return false;
                        }
                        i += 2;
                    }
                    "-size" | "-mtime" | "-mmin" | "-ctime" | "-cmin" | "-atime" | "-amin" => {
                        let Some(val) = args.get(i + 1) else {
                            return false;
                        };
                        if !is_safe_find_numeric_arg(val) {
                            return false;
                        }
                        i += 2;
                    }
                    _ => return false,
                }
            }
            true
        }
        "git" => {
            allow_git_read_only && is_safe_git_read_only_argv_in_cwd(args, ws_path, effective_cwd)
        }
        _ => false,
    }
}

/// Fail-closed verifier for pre-tokenized shell argv slices (`Vec<String>` / `&[String]`)
/// permitting ONLY curated read-only inspection commands with explicit positive option allowlists
/// and strict path confinement within an existing `workspace_root` directory (always returning
/// `false` when `workspace_root` is `None`).
#[cfg(test)]
pub(crate) fn is_safe_read_only_shell_argv(argv: &[String], workspace_root: Option<&str>) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    if canonical_existing_workspace_root(Some(ws_str)).is_none() {
        return false;
    }
    let ws_path = Path::new(ws_str.trim());
    is_safe_read_only_shell_argv_in_cwd(argv, ws_path, ws_path, true, false)
}

pub(super) fn is_shell_wrapper_binary(program: &str) -> bool {
    matches!(
        program,
        "/bin/bash" | "bash" | "/usr/bin/bash" | "/bin/sh" | "sh" | "/usr/bin/sh"
    )
}

fn is_single_level_shell_wrapper(argv: &[String], allow_login_shell_wrapper: bool) -> bool {
    let flag_allowed = argv
        .get(1)
        .is_some_and(|flag| flag == "-c" || (allow_login_shell_wrapper && flag == "-lc"));
    argv.len() == 3 && is_shell_wrapper_binary(argv[0].as_str()) && flag_allowed
}

fn is_safe_read_only_shell_segments_in_cwd(
    segments: &[(Vec<String>, bool)],
    ws_path: &Path,
    effective_cwd: &Path,
    allow_git_read_only: bool,
) -> bool {
    if segments.is_empty() || segments.len() > MAX_READ_ONLY_PIPELINE_SEGMENTS {
        return false;
    }
    segments.iter().all(|(seg_argv, receives_stdin_pipe)| {
        !seg_argv.is_empty()
            && !is_shell_wrapper_binary(seg_argv[0].as_str())
            && is_safe_read_only_shell_argv_in_cwd(
                seg_argv,
                ws_path,
                effective_cwd,
                allow_git_read_only,
                *receives_stdin_pipe,
            )
    })
}

#[cfg(test)]
fn is_safe_read_only_shell_command_in_cwd(
    command: &str,
    ws_path: &Path,
    effective_cwd: &Path,
) -> bool {
    let Some(segments) = split_read_only_shell_segments(command) else {
        return false;
    };
    is_safe_read_only_shell_segments_in_cwd(&segments, ws_path, effective_cwd, true)
}

/// Pure fail-closed verifier for single-string shell commands (including safe curated read-only
/// pipelines and chains via `|`, `&&`, `||`, `;`) permitting ONLY curated read-only inspection
/// commands without redirections, expansions, globs, backgrounding, nested shell wrappers, or
/// sensitive paths, strictly confined within an existing `workspace_root` directory (always
/// returning `false` when `workspace_root` is `None`).
#[cfg(test)]
pub(crate) fn is_safe_read_only_shell_command(command: &str, workspace_root: Option<&str>) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    if canonical_existing_workspace_root(Some(ws_str)).is_none() {
        return false;
    }
    let ws_path = Path::new(ws_str.trim());
    is_safe_read_only_shell_command_in_cwd(command, ws_path, ws_path)
}

/// Verifies a provider execute command JSON value (string or argv array), unwrapping at most ONE
/// top-level POSIX shell wrapper (`-c`, or `-lc` when `allow_login_shell_wrapper` is `true`) and
/// verifying every resulting pipeline/chain segment non-recursively.
///
/// Returns `Some(verified_segments)` containing `(argv, receives_stdin_pipe)` for every segment on
/// success, or `None` fail-closed.
pub(super) fn verify_and_extract_read_only_command_segments_in_cwd(
    val: &Value,
    ws_path: &Path,
    effective_cwd: &Path,
    allow_login_shell_wrapper: bool,
    allow_git_read_only: bool,
) -> Option<Vec<(Vec<String>, bool)>> {
    match val {
        Value::String(s) => {
            let segments = split_read_only_shell_segments(s)?;
            if segments.len() == 1
                && is_single_level_shell_wrapper(&segments[0].0, allow_login_shell_wrapper)
            {
                let inner = segments[0].0[2].as_str();
                if inner.trim().is_empty() {
                    return None;
                }
                let inner_segments = split_read_only_shell_segments(inner)?;
                if !is_safe_read_only_shell_segments_in_cwd(
                    &inner_segments,
                    ws_path,
                    effective_cwd,
                    allow_git_read_only,
                ) {
                    return None;
                }
                return Some(inner_segments);
            }
            if !is_safe_read_only_shell_segments_in_cwd(
                &segments,
                ws_path,
                effective_cwd,
                allow_git_read_only,
            ) {
                return None;
            }
            Some(segments)
        }
        Value::Array(arr) if !arr.is_empty() => {
            let mut argv = Vec::with_capacity(arr.len());
            for item in arr {
                let s = item.as_str()?;
                argv.push(s.to_string());
            }
            if is_single_level_shell_wrapper(&argv, allow_login_shell_wrapper) {
                let inner = argv[2].as_str();
                if inner.trim().is_empty() {
                    return None;
                }
                let inner_segments = split_read_only_shell_segments(inner)?;
                if !is_safe_read_only_shell_segments_in_cwd(
                    &inner_segments,
                    ws_path,
                    effective_cwd,
                    allow_git_read_only,
                ) {
                    return None;
                }
                return Some(inner_segments);
            }
            // Non-wrapper JSON argv arrays are executed directly via execve (never split on
            // `|`/`&&`/`||`/`;`, which would be literal argv entries).
            if is_shell_wrapper_binary(argv[0].as_str())
                || !is_safe_read_only_shell_argv_in_cwd(
                    &argv,
                    ws_path,
                    effective_cwd,
                    allow_git_read_only,
                    false,
                )
            {
                return None;
            }
            Some(vec![(argv, false)])
        }
        _ => None,
    }
}

pub(super) fn is_safe_read_only_command_value_in_cwd(
    val: &Value,
    ws_path: &Path,
    effective_cwd: &Path,
    allow_login_shell_wrapper: bool,
    allow_git_read_only: bool,
) -> bool {
    verify_and_extract_read_only_command_segments_in_cwd(
        val,
        ws_path,
        effective_cwd,
        allow_login_shell_wrapper,
        allow_git_read_only,
    )
    .is_some()
}
