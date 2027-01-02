//! Fail-closed read-only inspection payload verifiers for ACP `session/request_permission`
//! and Codex `item/commandExecution/requestApproval` requests.

use std::path::{Path, PathBuf};

use dispatch_core::RuntimeKind;
use serde_json::Value;

use super::super::workspace::{
    canonical_existing_workspace_root, is_sensitive_path_or_arg, normalize_absolute_lexical_path,
};
use super::dispatch_mcp::acp_permission_looks_like_mcp;
use super::facts::{
    collect_object_values, contains_whitespace_padded_key, normalize_acp_raw_input_objects,
};
use super::paths::{
    is_confined_read_only_path_in_cwd, is_explicit_non_root_search_path, is_safe_rg_glob,
    resolve_confined_existing_dir,
};
use super::shell::{
    ALLOWED_NATIVE_EXECUTE_TOOL_NAMES, ALLOWED_NATIVE_READ_SEARCH_TOOL_NAMES,
    is_safe_read_only_command_value_in_cwd, is_safe_read_only_shell_argv_in_cwd,
    parse_posix_tokens_inner, verify_and_extract_read_only_command_segments_in_cwd,
};

pub(super) const CODEX_READ_ONLY_COMMAND_VALUE_KEYS: &[&str] =
    &["command", "cmd", "parsedCmd", "argv"];

pub(super) const ACP_READ_ONLY_COMMAND_VALUE_KEYS: &[&str] =
    &["command", "cmd", "parsedCmd", "argv", "CommandLine"];

pub(super) const CODEX_READ_ONLY_CWD_KEYS: &[&str] =
    &["cwd", "workingDirectory", "working_directory", "workdir"];

pub(super) const ACP_READ_ONLY_CWD_KEYS: &[&str] = &[
    "cwd",
    "Cwd",
    "workingDirectory",
    "working_directory",
    "workdir",
];

/// Permissible non-null keys in Codex `item/commandExecution/requestApproval` payloads.
/// ACP/Antigravity-only execute keys (`CommandLine`, `Cwd`, `WaitMsBeforeAsync`,
/// `NotificationTimeoutSeconds`, `toolSummary`, `IsDaemon`) are intentionally EXCLUDED here so
/// Codex rejects them fail-closed.
/// `"rawInput"` and `"input"` are intentionally EXCLUDED here and permitted ONLY via
/// `extra_allowed` on top-level `params` so depth-2 nested payloads are always rejected
/// fail-closed.
pub(super) const ALLOWED_CODEX_READ_ONLY_COMMAND_KEYS: &[&str] = &[
    "command",
    "cmd",
    "parsedCmd",
    "argv",
    "cwd",
    "workingDirectory",
    "working_directory",
    "workdir",
    "timeout",
    "timeoutMs",
    "timeout_ms",
    "description",
    "reason",
    "title",
    "kind",
    "name",
    "toolCallId",
    "callId",
    "id",
    "status",
    "locations",
];

/// Permissible non-null keys in ACP command/execute approval payloads.
/// Note: top-level `params.args` is permitted ONLY when absent or `Value::Null`; `toolCall.args`
/// is permitted ONLY on ACP `toolCall` objects when `null` or a JSON object validated identically
/// to `rawInput`. Any non-null `arguments`, `env`, `environment`, `shell`, `script`,
/// `commandLine`, `command_line`, `grantRoot`, `stdin`, `networkApprovalContext`, or unknown key
/// is rejected fail-closed. `"CommandLine"` is validated through the command verifier, `"Cwd"`
/// through strict cwd confinement, `"IsDaemon"` must be `false`/null, `"WaitMsBeforeAsync"` and
/// `"NotificationTimeoutSeconds"` must be non-negative integers/null, and `"toolSummary"` must be
/// a string/null.
/// `"rawInput"` and `"input"` are intentionally EXCLUDED here and permitted ONLY via
/// `extra_allowed` on top-level `params` and `toolCall` objects so depth-2 nested payloads are
/// always rejected fail-closed.
pub(super) const ALLOWED_ACP_READ_ONLY_COMMAND_KEYS: &[&str] = &[
    "command",
    "cmd",
    "parsedCmd",
    "argv",
    "CommandLine",
    "cwd",
    "Cwd",
    "workingDirectory",
    "working_directory",
    "workdir",
    "timeout",
    "timeoutMs",
    "timeout_ms",
    "WaitMsBeforeAsync",
    "NotificationTimeoutSeconds",
    "toolSummary",
    "IsDaemon",
    "description",
    "reason",
    "title",
    "kind",
    "name",
    "toolCallId",
    "callId",
    "id",
    "status",
    "locations",
];

const ALLOWED_ACP_READ_SEARCH_KEYS: &[&str] = &[
    "path",
    "paths",
    "file_path",
    "filePath",
    "filepath",
    "target_file",
    "targetFile",
    "file",
    "files",
    "directory",
    "dir",
    "root",
    "search_path",
    "searchPath",
    "cwd",
    "workingDirectory",
    "working_directory",
    "workdir",
    "query",
    "pattern",
    "regex",
    "glob",
    "startLine",
    "endLine",
    "start_line",
    "end_line",
    "offset",
    "limit",
    "maxResults",
    "max_results",
    "line",
    "lines",
    "caseSensitive",
    "case_sensitive",
    "include",
    "exclude",
    "description",
    "reason",
    "title",
    "kind",
    "name",
    "toolName",
    "tool",
    "toolCallId",
    "callId",
    "id",
    "status",
    "locations",
];

const READ_ONLY_SINGLE_PATH_KEYS: &[&str] = &[
    "path",
    "file",
    "file_path",
    "filePath",
    "filepath",
    "target_file",
    "targetFile",
    "directory",
    "dir",
    "root",
    "search_path",
    "searchPath",
];

const READ_ONLY_LOCATION_EXTRA_KEYS: &[&str] = &[
    "line",
    "lines",
    "startLine",
    "endLine",
    "start_line",
    "end_line",
    "column",
    "col",
    "range",
    "cwd",
    "workingDirectory",
    "working_directory",
    "workdir",
];

fn extract_read_only_location_object_paths(
    loc_map: &serde_json::Map<String, Value>,
    ws_path: &Path,
    default_cwd: &Path,
    out_paths: &mut Vec<(String, PathBuf)>,
) -> bool {
    let mut loc_cwd: Option<PathBuf> = None;
    for key in ["cwd", "workingDirectory", "working_directory", "workdir"] {
        if let Some(val) = loc_map.get(key)
            && !val.is_null()
        {
            let Some(s) = val.as_str() else {
                return false;
            };
            let Some(dir) = resolve_confined_existing_dir(s, ws_path, ws_path) else {
                return false;
            };
            let Ok(canon_dir) = std::fs::canonicalize(&dir) else {
                return false;
            };
            match &loc_cwd {
                None => loc_cwd = Some(dir),
                Some(prev) => {
                    let Ok(prev_canon) = std::fs::canonicalize(prev) else {
                        return false;
                    };
                    if prev_canon != canon_dir {
                        return false;
                    }
                }
            }
        }
    }
    let effective_loc_cwd = loc_cwd.unwrap_or_else(|| default_cwd.to_path_buf());
    let mut found_path = false;
    for (k, v) in loc_map {
        if v.is_null() {
            continue;
        }
        if READ_ONLY_SINGLE_PATH_KEYS.contains(&k.as_str()) {
            let Some(s) = v.as_str() else {
                return false;
            };
            if s.is_empty() || s != s.trim() {
                return false;
            }
            out_paths.push((s.to_string(), effective_loc_cwd.clone()));
            found_path = true;
        } else if !READ_ONLY_LOCATION_EXTRA_KEYS.contains(&k.as_str()) {
            return false;
        }
    }
    found_path
}

/// Uniformly extracts ALL declared path/directory/file/location operands across ALL containers
/// (`params`, `tool_calls`, `params.rawInput`, `params.input`, `toolCall.rawInput`,
/// `toolCall.input`), failing closed on non-string/invalid shapes, empty strings, or
/// leading/trailing whitespace without silently trimming POSIX filenames.
pub(super) fn extract_read_only_container_paths(
    containers: &[&Value],
    ws_path: &Path,
    effective_cwd: &Path,
) -> Option<Vec<(String, PathBuf)>> {
    let mut paths = Vec::new();
    for container in containers {
        let map = container.as_object()?;
        if let Some(kind_val) = map.get("kind")
            && !kind_val.is_null()
            && !kind_val.is_string()
        {
            return None;
        }
        for key in READ_ONLY_SINGLE_PATH_KEYS {
            if let Some(val) = map.get(*key)
                && !val.is_null()
            {
                let s = val.as_str()?;
                if s.is_empty() || s != s.trim() {
                    return None;
                }
                paths.push((s.to_string(), effective_cwd.to_path_buf()));
            }
        }
        for batch_key in ["files", "paths"] {
            if let Some(val) = map.get(batch_key)
                && !val.is_null()
            {
                match val {
                    Value::String(s) => {
                        if s.is_empty() || s != s.trim() {
                            return None;
                        }
                        paths.push((s.clone(), effective_cwd.to_path_buf()));
                    }
                    Value::Array(arr) => {
                        for elem in arr {
                            match elem {
                                Value::String(s) => {
                                    if s.is_empty() || s != s.trim() {
                                        return None;
                                    }
                                    paths.push((s.clone(), effective_cwd.to_path_buf()));
                                }
                                Value::Object(obj) => {
                                    if !extract_read_only_location_object_paths(
                                        obj,
                                        ws_path,
                                        effective_cwd,
                                        &mut paths,
                                    ) {
                                        return None;
                                    }
                                }
                                _ => return None,
                            }
                        }
                    }
                    _ => return None,
                }
            }
        }
        if let Some(locs) = map.get("locations")
            && !locs.is_null()
        {
            match locs {
                Value::String(s) => {
                    if s.is_empty() || s != s.trim() {
                        return None;
                    }
                    paths.push((s.clone(), effective_cwd.to_path_buf()));
                }
                Value::Array(arr) => {
                    for elem in arr {
                        match elem {
                            Value::String(s) => {
                                if s.is_empty() || s != s.trim() {
                                    return None;
                                }
                                paths.push((s.clone(), effective_cwd.to_path_buf()));
                            }
                            Value::Object(obj) => {
                                if !extract_read_only_location_object_paths(
                                    obj,
                                    ws_path,
                                    effective_cwd,
                                    &mut paths,
                                ) {
                                    return None;
                                }
                            }
                            _ => return None,
                        }
                    }
                }
                Value::Object(obj) => {
                    if !extract_read_only_location_object_paths(
                        obj,
                        ws_path,
                        effective_cwd,
                        &mut paths,
                    ) {
                        return None;
                    }
                }
                _ => return None,
            }
        }
    }
    Some(paths)
}

fn validate_read_only_search_globs(containers: &[&Value]) -> bool {
    for container in containers {
        let Some(map) = container.as_object() else {
            return false;
        };
        for key in ["glob", "include"] {
            let Some(val) = map.get(key) else {
                continue;
            };
            if val.is_null() {
                continue;
            }
            match val {
                Value::String(s) => {
                    if s.is_empty() || s != s.trim() || !is_safe_rg_glob(s) {
                        return false;
                    }
                }
                Value::Array(arr) => {
                    for elem in arr {
                        let Some(s) = elem.as_str() else {
                            return false;
                        };
                        if s.is_empty() || s != s.trim() || !is_safe_rg_glob(s) {
                            return false;
                        }
                    }
                }
                _ => return false,
            }
        }
    }
    true
}

pub(super) fn object_non_null_keys_allowed(
    obj: &serde_json::Map<String, Value>,
    allowed: &[&str],
    extra_allowed: &[&str],
) -> bool {
    for (k, v) in obj {
        if v.is_null() {
            continue;
        }
        if !allowed.contains(&k.as_str()) && !extra_allowed.contains(&k.as_str()) {
            return false;
        }
    }
    true
}

/// Resolves any declared cwd key in `cwd_keys` across `containers` strictly inside `ws_path`,
/// rejecting symlinks/escapes, non-existent directories, or conflicting multi-container cwds.
/// Defaults to `ws_path` when no cwd key is declared.
pub(super) fn resolve_declared_payload_cwd(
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
                let dir = resolve_confined_existing_dir(cwd_str, ws_path, ws_path)?;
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

/// Validates ACP harness-specific execute metadata keys (`WaitMsBeforeAsync`,
/// `NotificationTimeoutSeconds`, `toolSummary`, `IsDaemon`) across all containers.
/// Fails closed if `IsDaemon` is `true` or non-boolean, if timeout fields are negative/non-integer,
/// or if `toolSummary` is not a string.
pub(super) fn validate_read_only_command_metadata_values(containers: &[&Value]) -> bool {
    for container in containers {
        let Some(map) = container.as_object() else {
            return false;
        };
        for key in ["WaitMsBeforeAsync", "NotificationTimeoutSeconds"] {
            if let Some(val) = map.get(key)
                && !val.is_null()
                && val.as_u64().is_none()
            {
                return false;
            }
        }
        if let Some(val) = map.get("toolSummary")
            && !val.is_null()
            && !val.is_string()
        {
            return false;
        }
        if let Some(val) = map.get("IsDaemon")
            && !val.is_null()
            && !matches!(val, Value::Bool(false))
        {
            return false;
        }
    }
    true
}

fn validate_codex_execpolicy_amendment(
    val: &Value,
    ws_path: &Path,
    effective_cwd: &Path,
    allow_git_read_only: bool,
) -> bool {
    let Some(arr) = val.as_array() else {
        return false;
    };
    if arr.is_empty() {
        return false;
    }
    let mut argv = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(s) = item.as_str() else {
            return false;
        };
        argv.push(s.to_string());
    }
    is_safe_read_only_shell_argv_in_cwd(&argv, ws_path, effective_cwd, allow_git_read_only, false)
}

fn is_safe_codex_command_action_command(
    cmd_val: &Value,
    ws_path: &Path,
    effective_cwd: &Path,
    allow_login_shell_wrapper: bool,
    allow_git_read_only: bool,
    verified_piped_segment_argvs: &[Vec<String>],
) -> bool {
    if is_safe_read_only_command_value_in_cwd(
        cmd_val,
        ws_path,
        effective_cwd,
        allow_login_shell_wrapper,
        allow_git_read_only,
    ) {
        return true;
    }
    if verified_piped_segment_argvs.is_empty() {
        return false;
    }
    let parsed_single_argv: Option<Vec<String>> = match cmd_val {
        Value::String(s) => parse_posix_tokens_inner(s, true),
        Value::Array(arr) if !arr.is_empty() => arr
            .iter()
            .map(|item| item.as_str().map(str::to_string))
            .collect(),
        _ => None,
    };
    parsed_single_argv.is_some_and(|argv| {
        verified_piped_segment_argvs
            .iter()
            .any(|verified| verified == &argv)
    })
}

#[allow(clippy::too_many_arguments)]
fn validate_codex_top_level_metadata(
    map: &serde_json::Map<String, Value>,
    ws_path: &Path,
    effective_cwd: &Path,
    expected_thread_id: Option<&str>,
    expected_turn_id: Option<&str>,
    allow_login_shell_wrapper: bool,
    allow_git_read_only: bool,
    verified_piped_segment_argvs: &[Vec<String>],
) -> bool {
    let Some(ws_str) = ws_path.to_str() else {
        return false;
    };
    if let Some(val) = map.get("threadId")
        && !val.is_null()
    {
        let Some(tid) = val.as_str() else {
            return false;
        };
        if tid.trim().is_empty() {
            return false;
        }
        if let Some(exp) = expected_thread_id
            && tid != exp
        {
            return false;
        }
    } else if expected_thread_id.is_some() {
        return false;
    }
    if let Some(val) = map.get("turnId")
        && !val.is_null()
    {
        let Some(tid) = val.as_str() else {
            return false;
        };
        if tid.trim().is_empty() {
            return false;
        }
        if let Some(exp) = expected_turn_id
            && tid != exp
        {
            return false;
        }
    } else if expected_turn_id.is_some() {
        return false;
    }
    if let Some(val) = map.get("startedAtMs")
        && !val.is_null()
        && val.as_u64().is_none()
    {
        return false;
    }
    if let Some(val) = map.get("environmentId")
        && !val.is_null()
    {
        let Some(env_id) = val.as_str() else {
            return false;
        };
        if env_id != "local" {
            return false;
        }
    }
    if let Some(val) = map.get("proposedExecpolicyAmendment")
        && !val.is_null()
        && !validate_codex_execpolicy_amendment(val, ws_path, effective_cwd, allow_git_read_only)
    {
        return false;
    }
    if let Some(val) = map.get("availableDecisions")
        && !val.is_null()
    {
        let Some(arr) = val.as_array() else {
            return false;
        };
        if arr.is_empty() {
            return false;
        }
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
                    let Some(amend_obj) = obj
                        .get("acceptWithExecpolicyAmendment")
                        .and_then(Value::as_object)
                    else {
                        return false;
                    };
                    if amend_obj.len() != 1 {
                        return false;
                    }
                    let Some(amend_val) = amend_obj.get("execpolicy_amendment") else {
                        return false;
                    };
                    if !validate_codex_execpolicy_amendment(
                        amend_val,
                        ws_path,
                        effective_cwd,
                        allow_git_read_only,
                    ) {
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
    if let Some(val) = map.get("commandActions")
        && !val.is_null()
    {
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
            let Some(action_type) = action_map.get("type").and_then(Value::as_str) else {
                return false;
            };
            match action_type {
                "listFiles" | "read" | "search" => {
                    if let Some(cmd_val) = action_map.get("command")
                        && !cmd_val.is_null()
                        && !is_safe_codex_command_action_command(
                            cmd_val,
                            ws_path,
                            effective_cwd,
                            allow_login_shell_wrapper,
                            allow_git_read_only,
                            verified_piped_segment_argvs,
                        )
                    {
                        return false;
                    }
                    if let Some(path_val) = action_map.get("path")
                        && !path_val.is_null()
                    {
                        let Some(p) = path_val.as_str() else {
                            return false;
                        };
                        if !is_confined_read_only_path_in_cwd(p, ws_path, effective_cwd) {
                            return false;
                        }
                    }
                    for text_key in ["name", "query"] {
                        if let Some(text_val) = action_map.get(text_key)
                            && !text_val.is_null()
                        {
                            let Some(s) = text_val.as_str() else {
                                return false;
                            };
                            if is_sensitive_path_or_arg(s, Some(ws_str)) {
                                return false;
                            }
                        }
                    }
                }
                "unknown" => {
                    if ["path", "name", "query"]
                        .iter()
                        .any(|k| action_map.get(*k).is_some_and(|v| !v.is_null()))
                    {
                        return false;
                    }
                    let Some(cmd_val) = action_map.get("command").filter(|v| !v.is_null()) else {
                        return false;
                    };
                    if !is_safe_codex_command_action_command(
                        cmd_val,
                        ws_path,
                        effective_cwd,
                        allow_login_shell_wrapper,
                        allow_git_read_only,
                        verified_piped_segment_argvs,
                    ) {
                        return false;
                    }
                }
                _ => return false,
            }
        }
    }
    true
}

fn json_value_contains_sensitive_string(val: &Value, workspace_root: Option<&str>) -> bool {
    match val {
        Value::String(s) => is_sensitive_path_or_arg(s, workspace_root),
        Value::Array(arr) => arr
            .iter()
            .any(|v| json_value_contains_sensitive_string(v, workspace_root)),
        Value::Object(map) => map
            .values()
            .any(|v| json_value_contains_sensitive_string(v, workspace_root)),
        _ => false,
    }
}

/// Fail-closed verifier for ACP `session/request_permission` requests permitting ONLY verified
/// native safe read-only file/search inspection or curated read-only inspection commands strictly
/// confined within an existing `workspace_root` directory (always returns `false` when
/// `workspace_root` is `None`).
///
/// Mutually exclusive with MCP-shaped requests: any request that looks like an MCP tool call is
/// unconditionally rejected here so unverified MCP requests always escalate to `approval_bridge`.
/// Read-only `git` inspection commands are permitted ONLY when `allow_git_read_only` is `true`
/// (i.e. when the ACP harness was launched with isolated Git configuration).
pub(in super::super) fn is_safe_read_only_acp_permission_request_with_git_policy(
    params: &Value,
    tool_kind: &str,
    _runtime_kind: RuntimeKind,
    workspace_root: Option<&str>,
    allow_git_read_only: bool,
) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    if canonical_existing_workspace_root(Some(ws_str)).is_none() {
        return false;
    }
    let ws_path = Path::new(ws_str.trim());

    if contains_whitespace_padded_key(params) || acp_permission_looks_like_mcp(params, tool_kind) {
        return false;
    }
    let Some(params_map) = params.as_object() else {
        return false;
    };
    let tc_val = params.get("toolCall");
    if tc_val.is_some_and(Value::is_array) {
        return false;
    }
    let mut tool_calls = Vec::new();
    collect_object_values(tc_val, &mut tool_calls);
    if tool_calls.is_empty() {
        return false;
    }

    let lower_kind = tool_kind.trim().to_ascii_lowercase();
    // Explicitly reject mutating and non-inspection tool kinds fail-closed.
    if !matches!(
        lower_kind.as_str(),
        "read" | "search" | "execute" | "terminal" | "command" | "shell" | "run_command"
    ) {
        return false;
    }

    // Reject ANY non-null `args` on top-level params. On `toolCall` objects ONLY, permit
    // `sessionUpdate` (`"tool_call"` | `"tool_call_update"`), `content` (null or `[]`), and
    // `args` ONLY when null or a JSON object (never an array or primitive), validating
    // `toolCall.args` identically to `rawInput`/`input`.
    if params_map.get("args").is_some_and(|v| !v.is_null()) {
        return false;
    }

    let mut normalized_inputs: Vec<Value> = Vec::new();
    for tc in &tool_calls {
        if let Some(su) = tc.get("sessionUpdate")
            && !su.is_null()
            && !matches!(su.as_str(), Some("tool_call" | "tool_call_update"))
        {
            return false;
        }
        if let Some(content) = tc.get("content")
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

    // Collect any declared tool names across ALL containers (`params`, `toolCall`,
    // `params.rawInput`, `params.input`, `toolCall.rawInput`, `toolCall.input`) so spoofed or
    // unknown tool names cannot piggyback on `kind: "read"` / `"search"` / `"execute"`.
    let mut declared_tool_names: Vec<String> = Vec::new();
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
                if !trimmed.is_empty() {
                    declared_tool_names.push(trimmed.to_ascii_lowercase());
                }
            }
        }
    }

    // Branch 1: Native Read or Search tool kinds (strict key allowlist, no command keys, and
    // BOTH `read` and `search` MUST declare at least one explicit confined path).
    if matches!(lower_kind.as_str(), "read" | "search") {
        if declared_tool_names
            .iter()
            .any(|n| !ALLOWED_NATIVE_READ_SEARCH_TOOL_NAMES.contains(&n.as_str()))
        {
            return false;
        }
        if !object_non_null_keys_allowed(
            params_map,
            ALLOWED_ACP_READ_SEARCH_KEYS,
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
                ALLOWED_ACP_READ_SEARCH_KEYS,
                &["rawInput", "input", "args", "sessionUpdate", "content"],
            ) {
                return false;
            }
        }
        for raw_in in &normalized_inputs {
            let Some(in_map) = raw_in.as_object() else {
                return false;
            };
            if !object_non_null_keys_allowed(in_map, ALLOWED_ACP_READ_SEARCH_KEYS, &[]) {
                return false;
            }
            if json_value_contains_sensitive_string(raw_in, Some(ws_str)) {
                return false;
            }
        }

        if !validate_read_only_search_globs(&containers) {
            return false;
        }

        let Some(effective_cwd) =
            resolve_declared_payload_cwd(&containers, ws_path, CODEX_READ_ONLY_CWD_KEYS)
        else {
            return false;
        };

        let Some(extracted_paths) =
            extract_read_only_container_paths(&containers, ws_path, &effective_cwd)
        else {
            return false;
        };

        // BOTH native `read` and `search` MUST declare at least one explicit confined path
        // (never auto-approve pathless `search` / `codebase_search`). Enforce `is_search` rules
        // whenever `kind == "search"` OR a search tool name / search input key appears under
        // `kind == "read"`.
        if extracted_paths.is_empty() {
            return false;
        }
        const SEARCH_TOOL_NAMES: &[&str] = &[
            "grep",
            "grep_search",
            "rg",
            "ripgrep",
            "find",
            "find_files",
            "find_by_name",
            "glob",
            "search",
            "search_files",
            "codebase_search",
            "file_search",
            "text_search",
        ];
        const SEARCH_INPUT_KEYS: &[&str] =
            &["query", "pattern", "regex", "glob", "include", "exclude"];
        let has_search_tool_name = declared_tool_names
            .iter()
            .any(|n| SEARCH_TOOL_NAMES.contains(&n.as_str()));
        let has_search_key = containers.iter().any(|container| {
            container.as_object().is_some_and(|map| {
                map.iter().any(|(k, v)| {
                    !v.is_null()
                        && SEARCH_INPUT_KEYS.contains(&k.trim().to_ascii_lowercase().as_str())
                })
            })
        });
        let is_search = lower_kind == "search" || has_search_tool_name || has_search_key;
        for (p, p_cwd) in &extracted_paths {
            if is_search {
                if !is_explicit_non_root_search_path(p, ws_path, p_cwd) {
                    return false;
                }
            } else if !is_confined_read_only_path_in_cwd(p, ws_path, p_cwd) {
                return false;
            }
        }
        return true;
    }

    // Branch 2: Native Execute / terminal / command-bearing request with strict positive payload
    // key allowlist and declared-cwd-aware command verification.
    if declared_tool_names
        .iter()
        .any(|n| !ALLOWED_NATIVE_EXECUTE_TOOL_NAMES.contains(&n.as_str()))
    {
        return false;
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
        resolve_declared_payload_cwd(&containers, ws_path, ACP_READ_ONLY_CWD_KEYS)
    else {
        return false;
    };

    let mut found_command = false;
    for container in &containers {
        let Some(map) = container.as_object() else {
            continue;
        };
        for key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
            if let Some(val) = map.get(*key)
                && !val.is_null()
            {
                if !is_safe_read_only_command_value_in_cwd(
                    val,
                    ws_path,
                    &effective_cwd,
                    false,
                    allow_git_read_only,
                ) {
                    return false;
                }
                found_command = true;
            }
        }
    }
    if !found_command {
        return false;
    }

    // Uniformly verify any declared paths/locations across ALL containers remain non-sensitive and
    // workspace-confined under `effective_cwd`.
    let Some(extracted_paths) =
        extract_read_only_container_paths(&containers, ws_path, &effective_cwd)
    else {
        return false;
    };
    for (p, p_cwd) in &extracted_paths {
        if !is_confined_read_only_path_in_cwd(p, ws_path, p_cwd) {
            return false;
        }
    }
    true
}

#[cfg(test)]
pub(in super::super) fn is_safe_read_only_acp_permission_request(
    params: &Value,
    tool_kind: &str,
    runtime_kind: RuntimeKind,
    workspace_root: Option<&str>,
) -> bool {
    is_safe_read_only_acp_permission_request_with_git_policy(
        params,
        tool_kind,
        runtime_kind,
        workspace_root,
        true,
    )
}

/// Fail-closed verifier for Codex `item/commandExecution/requestApproval` payloads permitting ONLY
/// curated read-only inspection commands strictly confined within an existing `workspace_root`
/// directory (always returns `false` when `workspace_root` is `None`), enforcing a strict
/// positive payload key allowlist, active thread/turn/environment binding, and declared-`cwd`
/// path resolution.
pub(in super::super) fn is_safe_read_only_codex_command_approval_for_turn(
    params: &Value,
    workspace_root: Option<&str>,
    expected_thread_id: Option<&str>,
    expected_turn_id: Option<&str>,
    allow_login_shell_wrapper: bool,
    allow_git_read_only: bool,
) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    if canonical_existing_workspace_root(Some(ws_str)).is_none() {
        return false;
    }
    let ws_path = Path::new(ws_str.trim());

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
        resolve_declared_payload_cwd(&containers, ws_path, CODEX_READ_ONLY_CWD_KEYS)
    else {
        return false;
    };

    let mut found_command = false;
    let mut verified_piped_segment_argvs: Option<Vec<Vec<String>>> = None;
    for container in &containers {
        let Some(c_map) = container.as_object() else {
            continue;
        };
        for key in CODEX_READ_ONLY_COMMAND_VALUE_KEYS {
            if let Some(val) = c_map.get(*key)
                && !val.is_null()
            {
                let Some(segments) = verify_and_extract_read_only_command_segments_in_cwd(
                    val,
                    ws_path,
                    &effective_cwd,
                    allow_login_shell_wrapper,
                    allow_git_read_only,
                ) else {
                    return false;
                };
                let current_piped: Vec<Vec<String>> = segments
                    .into_iter()
                    .filter_map(|(seg_argv, receives_stdin_pipe)| {
                        receives_stdin_pipe.then_some(seg_argv)
                    })
                    .collect();
                match &mut verified_piped_segment_argvs {
                    None => verified_piped_segment_argvs = Some(current_piped),
                    Some(existing) => {
                        existing.retain(|seg| current_piped.contains(seg));
                    }
                }
                found_command = true;
            }
        }
    }
    if !found_command {
        return false;
    }
    let verified_piped_segment_argvs = verified_piped_segment_argvs.unwrap_or_default();

    if !validate_codex_top_level_metadata(
        map,
        ws_path,
        &effective_cwd,
        expected_thread_id,
        expected_turn_id,
        allow_login_shell_wrapper,
        allow_git_read_only,
        &verified_piped_segment_argvs,
    ) {
        return false;
    }

    // Uniformly verify any declared locations/paths across all containers remain strictly confined.
    let Some(extracted_paths) =
        extract_read_only_container_paths(&containers, ws_path, &effective_cwd)
    else {
        return false;
    };
    for (p, p_cwd) in &extracted_paths {
        if !is_confined_read_only_path_in_cwd(p, ws_path, p_cwd) {
            return false;
        }
    }
    true
}

#[cfg(test)]
pub(in super::super) fn is_safe_read_only_codex_command_approval(
    params: &Value,
    workspace_root: Option<&str>,
) -> bool {
    is_safe_read_only_codex_command_approval_for_turn(
        params,
        workspace_root,
        None,
        None,
        true,
        true,
    )
}
