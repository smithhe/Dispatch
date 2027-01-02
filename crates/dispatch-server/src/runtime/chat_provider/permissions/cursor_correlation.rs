//! Cursor ACP `tool_call` / `tool_call_update` tracking and fail-closed permission request
//! correlation so sparse Cursor permission requests are verified against prior tool updates.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use serde_json::Value;

use super::super::workspace::canonical_existing_workspace_root;
use super::facts::{
    collect_object_values, contains_whitespace_padded_key, normalize_acp_raw_input_objects,
    trim_json_keys_merging_collisions,
};
use super::paths::collect_target_paths_from_changes;
use super::read_only::{
    ACP_READ_ONLY_COMMAND_VALUE_KEYS, ACP_READ_ONLY_CWD_KEYS, object_non_null_keys_allowed,
    resolve_declared_payload_cwd,
};
use super::shell::verify_and_extract_read_only_command_segments_in_cwd;

pub(in super::super) const MAX_TRACKED_CURSOR_TOOL_CALLS: usize = 256;
pub(in super::super) const MAX_RETIRED_CURSOR_TOOL_CALLS: usize = 4096;

const CURSOR_STRUCTURED_COMMAND_OR_INPUT_KEYS: &[&str] = &[
    "rawInput",
    "input",
    "args",
    "command",
    "cmd",
    "parsedCmd",
    "argv",
    "CommandLine",
];

#[derive(Debug, Clone)]
pub(in super::super) struct CursorTrackedToolCall {
    kind: String,
    title: Option<String>,
    raw_input: Option<Value>,
    locations: Option<Value>,
}

#[derive(Default)]
pub(in super::super) struct CursorTrackedToolCalls {
    pub(in super::super) entries: HashMap<String, Option<CursorTrackedToolCall>>,
    pub(in super::super) overflowed: bool,
    pub(in super::super) retired_ids: HashSet<String>,
    pub(in super::super) retired_overflowed: bool,
}

fn retire_cursor_tool_call_id(tracked: &mut CursorTrackedToolCalls, tool_call_id: &str) {
    tracked.entries.remove(tool_call_id);
    if !tracked.retired_ids.contains(tool_call_id) {
        if tracked.retired_ids.len() < MAX_RETIRED_CURSOR_TOOL_CALLS {
            tracked.retired_ids.insert(tool_call_id.to_string());
        } else {
            tracked.retired_overflowed = true;
        }
    }
}

fn take_and_retire_cursor_tool_call(
    tracked: &mut CursorTrackedToolCalls,
    tool_call_id: &str,
) -> Option<CursorTrackedToolCall> {
    let slot = tracked.entries.remove(tool_call_id)?;
    retire_cursor_tool_call_id(tracked, tool_call_id);
    slot
}

pub(in super::super) fn retire_all_cursor_tool_calls(tracked: &mut CursorTrackedToolCalls) {
    let remaining_ids: Vec<String> = tracked.entries.keys().cloned().collect();
    for tool_call_id in remaining_ids {
        retire_cursor_tool_call_id(tracked, &tool_call_id);
    }
}

pub(in super::super) fn retire_cursor_permission_request_tool_calls(
    params: &Value,
    expected_session_id: &str,
    tracked: &mut CursorTrackedToolCalls,
) {
    let has_padded_keys = contains_whitespace_padded_key(params);
    let trimmed_owned = has_padded_keys.then(|| trim_json_keys_merging_collisions(params));
    let params_view = trimmed_owned.as_ref().unwrap_or(params);
    let Some(params_map) = params_view.as_object() else {
        return;
    };
    if let Some(sid_val) = params_map.get("sessionId").filter(|v| !v.is_null())
        && sid_val.as_str() != Some(expected_session_id)
    {
        return;
    }
    let mut ids = Vec::new();
    collect_exact_tool_call_ids(params_map.get("toolCallId"), &mut ids);
    if let Some(tc_val) = params_map.get("toolCall") {
        let mut tc_objs = Vec::new();
        collect_object_values(Some(tc_val), &mut tc_objs);
        for obj in tc_objs {
            collect_exact_tool_call_ids(obj.get("toolCallId"), &mut ids);
        }
    }
    for id in ids {
        retire_cursor_tool_call_id(tracked, &id);
    }
}

fn is_cursor_execute_like_kind(kind: &str) -> bool {
    matches!(
        kind.trim().to_ascii_lowercase().as_str(),
        "execute" | "terminal" | "command" | "shell" | "run_command"
    )
}

fn is_cursor_mcp_like_kind(kind_lower: &str) -> bool {
    matches!(kind_lower, "" | "other" | "mcp" | "tool" | "mcp_tool")
}

fn is_cursor_generic_mcp_placeholder_title(title: &str) -> bool {
    title.trim().eq_ignore_ascii_case("mcp: tool")
}

/// Returns `true` ONLY when `val` is a non-empty trimmed string or a non-empty array whose every
/// element is a string with at least one non-empty trimmed element. Fails closed (`false`) on JSON
/// objects, numbers, booleans, empty strings, empty arrays, and arrays containing non-string items.
fn is_strict_non_empty_command_value(val: &Value) -> bool {
    match val {
        Value::String(s) => !s.trim().is_empty(),
        Value::Array(arr) => {
            !arr.is_empty()
                && arr.iter().all(Value::is_string)
                && arr
                    .iter()
                    .filter_map(Value::as_str)
                    .any(|s| !s.trim().is_empty())
        }
        _ => false,
    }
}

/// Returns `true` ONLY when an untracked Cursor Local ACP execute-like `session/request_permission`
/// payload carries at least one strict non-empty string or string-array command value across
/// `ACP_READ_ONLY_COMMAND_VALUE_KEYS` on `params_view`, `tc_val`, or any valid normalized
/// `rawInput` / `input` / `args` object, with zero malformed or empty-string containers and zero
/// invalid non-null command-value siblings across all scanned containers and keys.
pub(in super::super) fn cursor_permission_has_non_empty_command(
    params_view: &Value,
    tc_val: &Value,
) -> bool {
    let mut containers: Vec<Value> = vec![params_view.clone(), tc_val.clone()];
    for root in [params_view, tc_val] {
        for input_key in ["rawInput", "input", "args"] {
            let Some(val) = root.get(input_key) else {
                continue;
            };
            if val.is_null() {
                continue;
            }
            let (objs, had_err) = normalize_acp_raw_input_objects(Some(val));
            if had_err || objs.is_empty() || objs.iter().any(contains_whitespace_padded_key) {
                return false;
            }
            containers.extend(objs);
        }
    }
    let mut found_valid = false;
    for container in &containers {
        let Some(map) = container.as_object() else {
            continue;
        };
        for key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
            if let Some(val) = map.get(*key)
                && !val.is_null()
            {
                if !is_strict_non_empty_command_value(val) {
                    return false;
                }
                found_valid = true;
            }
        }
    }
    found_valid
}

fn is_terminal_or_invalid_cursor_tool_call_status(status: Option<&Value>) -> bool {
    match status {
        None | Some(Value::Null) => false,
        Some(Value::String(s)) => matches!(
            s.trim().to_ascii_lowercase().as_str(),
            "completed" | "succeeded" | "failed" | "error" | "cancelled"
        ),
        Some(_) => true,
    }
}

fn merge_json_values_into_array(existing: &Value, tracked: &Value) -> Value {
    let mut combined = Vec::new();
    match existing {
        Value::Array(arr) => combined.extend(arr.iter().cloned()),
        other => combined.push(other.clone()),
    }
    match tracked {
        Value::Array(arr) => combined.extend(arr.iter().cloned()),
        other => combined.push(other.clone()),
    }
    Value::Array(combined)
}

fn collect_exact_tool_call_ids(val: Option<&Value>, out: &mut Vec<String>) {
    match val {
        Some(Value::String(s)) => {
            if !s.trim().is_empty() && !out.iter().any(|existing| existing == s) {
                out.push(s.clone());
            }
        }
        Some(Value::Array(arr)) => {
            for item in arr {
                collect_exact_tool_call_ids(Some(item), out);
            }
        }
        _ => {}
    }
}

fn merge_tracked_into_cursor_classification_params(
    classification_params: &mut Value,
    tracked: &CursorTrackedToolCall,
) {
    match classification_params.get_mut("toolCall") {
        Some(Value::Object(tc_out)) => {
            if !tracked.kind.is_empty() {
                match tc_out.get("kind") {
                    None | Some(Value::Null) => {
                        tc_out.insert("kind".to_string(), Value::String(tracked.kind.clone()));
                    }
                    Some(Value::String(existing_kind)) => {
                        if existing_kind.trim().is_empty() {
                            tc_out.insert("kind".to_string(), Value::String(tracked.kind.clone()));
                        } else if !existing_kind.trim().eq_ignore_ascii_case(&tracked.kind) {
                            let merged = merge_json_values_into_array(
                                &Value::String(existing_kind.clone()),
                                &Value::String(tracked.kind.clone()),
                            );
                            tc_out.insert("kind".to_string(), merged);
                        }
                    }
                    Some(existing_non_string) => {
                        let merged = merge_json_values_into_array(
                            existing_non_string,
                            &Value::String(tracked.kind.clone()),
                        );
                        tc_out.insert("kind".to_string(), merged);
                    }
                }
            }
            if let Some(ref tracked_raw) = tracked.raw_input {
                match tc_out.get("rawInput") {
                    None | Some(Value::Null) => {
                        tc_out.insert("rawInput".to_string(), tracked_raw.clone());
                    }
                    Some(existing) if existing == tracked_raw => {}
                    Some(existing) => {
                        let merged = merge_json_values_into_array(existing, tracked_raw);
                        tc_out.insert("rawInput".to_string(), merged);
                    }
                }
            }
            if let Some(ref tracked_locs) = tracked.locations {
                match tc_out.get("locations") {
                    None | Some(Value::Null) => {
                        tc_out.insert("locations".to_string(), tracked_locs.clone());
                    }
                    Some(existing) if existing == tracked_locs => {}
                    Some(existing) => {
                        let merged = merge_json_values_into_array(existing, tracked_locs);
                        tc_out.insert("locations".to_string(), merged);
                    }
                }
            }
            if let Some(ref tracked_title) = tracked.title
                && !tracked_title.trim().is_empty()
            {
                match tc_out.get("title") {
                    None | Some(Value::Null) => {
                        tc_out.insert("title".to_string(), Value::String(tracked_title.clone()));
                    }
                    Some(Value::String(existing_title)) => {
                        if existing_title.trim().is_empty() {
                            tc_out
                                .insert("title".to_string(), Value::String(tracked_title.clone()));
                        } else if existing_title != tracked_title {
                            let keep_existing_for_mcp_placeholder =
                                is_cursor_generic_mcp_placeholder_title(tracked_title)
                                    && is_cursor_mcp_like_kind(&tracked.kind);
                            if !keep_existing_for_mcp_placeholder {
                                tc_out.insert(
                                    "title".to_string(),
                                    Value::String(format!("{existing_title} | {tracked_title}")),
                                );
                            }
                        }
                    }
                    Some(existing_non_string) => {
                        let merged = merge_json_values_into_array(
                            existing_non_string,
                            &Value::String(tracked_title.clone()),
                        );
                        tc_out.insert("title".to_string(), merged);
                    }
                }
            }
        }
        Some(Value::Array(arr)) => {
            let mut synthetic = serde_json::Map::new();
            if !tracked.kind.is_empty() {
                synthetic.insert("kind".to_string(), Value::String(tracked.kind.clone()));
            }
            if let Some(ref tracked_raw) = tracked.raw_input {
                synthetic.insert("rawInput".to_string(), tracked_raw.clone());
            }
            if let Some(ref tracked_locs) = tracked.locations {
                synthetic.insert("locations".to_string(), tracked_locs.clone());
            }
            if let Some(ref tracked_title) = tracked.title
                && !tracked_title.trim().is_empty()
            {
                synthetic.insert("title".to_string(), Value::String(tracked_title.clone()));
            }
            arr.push(Value::Object(synthetic));
        }
        _ => {}
    }
}

fn build_cursor_classification_params(params: &Value, tracked: &CursorTrackedToolCall) -> Value {
    let mut classification_params = params.clone();
    merge_tracked_into_cursor_classification_params(&mut classification_params, tracked);
    classification_params
}

fn collect_tracked_classification_params(
    params_view: &Value,
    tool_call_ids: &[String],
    consume: bool,
    tracked: &mut CursorTrackedToolCalls,
) -> Option<Value> {
    let mut merged: Option<Value> = None;
    for id in tool_call_ids {
        let entry = if consume {
            take_and_retire_cursor_tool_call(tracked, id.as_str())
        } else {
            tracked
                .entries
                .get(id.as_str())
                .and_then(Option::as_ref)
                .cloned()
        };
        if let Some(entry) = entry {
            let target = merged.get_or_insert_with(|| params_view.clone());
            merge_tracked_into_cursor_classification_params(target, &entry);
        }
    }
    merged
}

fn structured_input_map_matches_tracked(
    container: &serde_json::Map<String, Value>,
    tracked_raw_input: Option<&Value>,
) -> bool {
    match tracked_raw_input {
        Some(tracked_raw) => {
            let Some(tracked_raw_map) = tracked_raw.as_object() else {
                return false;
            };
            for container_key in ["rawInput", "input", "args"] {
                if let Some(val) = container.get(container_key)
                    && !val.is_null()
                    && val != tracked_raw
                {
                    return false;
                }
            }
            for cmd_key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
                if let Some(val) = container.get(*cmd_key)
                    && !val.is_null()
                    && tracked_raw_map.get(*cmd_key) != Some(val)
                {
                    return false;
                }
            }
            true
        }
        None => {
            for container_key in ["rawInput", "input", "args"] {
                if container.get(container_key).is_some_and(|v| !v.is_null()) {
                    return false;
                }
            }
            for cmd_key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
                if container.get(*cmd_key).is_some_and(|v| !v.is_null()) {
                    return false;
                }
            }
            true
        }
    }
}

fn inline_structured_input_matches_tracked(
    params_map: &serde_json::Map<String, Value>,
    tc_map: &serde_json::Map<String, Value>,
    tracked_raw_input: Option<&Value>,
) -> bool {
    structured_input_map_matches_tracked(params_map, tracked_raw_input)
        && structured_input_map_matches_tracked(tc_map, tracked_raw_input)
}

const ALLOWED_CURSOR_TOOL_CALL_UPDATE_PARAMS_KEYS: &[&str] = &["sessionId", "update", "_meta"];
const ALLOWED_CURSOR_TOOL_CALL_UPDATE_KEYS: &[&str] = &[
    "sessionUpdate",
    "toolCallId",
    "title",
    "kind",
    "status",
    "rawInput",
    "rawOutput",
    "locations",
    "content",
    "_meta",
];

pub(in super::super) enum CursorPermissionCorrelation {
    /// Request did not match Cursor execute-like correlation preconditions (e.g., non-Cursor
    /// runtime, valid non-execute-like kind whose `toolCallId` is untracked, `sessionId` matches,
    /// and cache is not overflowed, or standalone structured command/input request with valid
    /// shape, matching `sessionId`, no padded keys, no tracked `toolCallId`, and non-overflowed
    /// cache).
    NotApplicable,
    /// Request matched Cursor correlation guards (malformed/missing/array `toolCall`, missing or
    /// empty `kind`, whitespace-padded keys, tracked `toolCallId` cross-kind downgrade,
    /// overflowed per-turn cache, or bare/tracked execute correlation failure such as missing,
    /// poisoned/tombstoned, replayed, `sessionId` mismatch, or conflicting kind/structured input).
    /// When a tracked `tool_call` was available before rejection, `classification_params`
    /// preserves the merged tracked `rawInput`, `locations`, `title`, and `kind`.
    MissingOrRejected {
        classification_params: Option<Value>,
    },
    /// Request matched Cursor correlation preconditions and consumed a tracked `tool_call` entry.
    /// - `classification_params` always carries merged `tracked.raw_input`, `tracked.locations`,
    ///   `tracked.title`, and `tracked.kind` so action classification, MCP verification, and
    ///   escalated approval summaries inspect the real payload and metadata even for
    ///   mutating/privileged actions.
    /// - `read_only_params` is `Some(...)` ONLY for:
    ///   1. verified bare execute-like calls where all fail-closed cross-checks (kind,
    ///      title/command consistency, locations non-conflict, and validated `toolCall.content`
    ///      allowlist descriptor against verified read-only segments) pass; or
    ///   2. correlated non-execute `"read"` / `"search"` calls destined for the native
    ///      read/search verifier.
    Correlated {
        classification_params: Value,
        read_only_params: Option<Value>,
    },
}

/// Records or retires a per-turn Cursor Local ACP (`RuntimeKind::CursorCloud`) `session/update`
/// `tool_call` / `tool_call_update` entry uniformly across ALL tool kinds in a bounded active map
/// (`entries`, capped at `MAX_TRACKED_CURSOR_TOOL_CALLS`) paired with a bounded retired/evicted
/// ID set (`retired_ids`, capped at `MAX_RETIRED_CURSOR_TOOL_CALLS`).
///
/// Fail-closed invariants:
/// - Requires `params.sessionId == expected_session_id`.
/// - Preserves exact `toolCallId` strings (including embedded newlines).
/// - On `sessionUpdate == "tool_call"` (ALL kinds uniformly):
///   - If `toolCallId` is already in `retired_ids`, keeps it retired (no re-insertion).
///   - If `toolCallId` is already in `entries` (duplicate ID), immediately retires it into
///     `retired_ids` (freeing the active slot while ensuring correlation fails closed).
///   - Terminal (`"completed"`, `"succeeded"`, `"failed"`, `"error"`, `"cancelled"`) or non-string
///     non-null `status` values retire directly into `retired_ids` without consuming an active
///     `entries` slot.
///   - Refuses to insert new entries once `tracked.overflowed` or `MAX_TRACKED_CURSOR_TOOL_CALLS`
///     is reached and sets `tracked.overflowed = true`.
///   - Poisons the active slot to `None` on whitespace-padded keys, any unexpected non-null keys
///     on `params` (`"sessionId"`, `"update"`, `"_meta"`) or `update` (`"sessionUpdate"`,
///     `"toolCallId"`, `"title"`, `"kind"`, `"status"`, `"rawInput"`, `"rawOutput"`, `"locations"`,
///     `"content"`, `"_meta"`), malformed/missing/empty `kind`, non-string `title`,
///     malformed/padded `locations`, or invalid `rawInput` (execute-like kinds require a JSON
///     object; non-execute kinds permit omitted/`null` or a JSON object).
/// - On `sessionUpdate == "tool_call_update"`:
///   - Terminal/invalid `status` evicts the ID from `entries` and retires it into `retired_ids`
///     so sequential completed calls keep active `entries` bounded while blocking replay.
///   - Already-retired IDs remain retired.
///   - Already-tracked entries poison to `None` on whitespace-padded keys, any unexpected non-null
///     keys on `params` or `update`, or conflicting non-null `rawInput`, `kind`, `title` (including
///     non-string `title` when initial `title` was omitted), or `locations`.
///   - Untracked non-terminal updates retire the ID directly into `retired_ids`.
pub(in super::super) fn record_cursor_acp_tool_call_update(
    params: &Value,
    expected_session_id: &str,
    tracked: &mut CursorTrackedToolCalls,
) {
    let Some(params_map) = params.as_object() else {
        return;
    };
    if params_map.get("sessionId").and_then(Value::as_str) != Some(expected_session_id) {
        return;
    }
    let Some(update) = params_map.get("update").and_then(Value::as_object) else {
        return;
    };
    let Some(session_update) = update.get("sessionUpdate").and_then(Value::as_str) else {
        return;
    };
    let Some(tool_call_id) = update
        .get("toolCallId")
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty())
    else {
        return;
    };
    let has_unexpected_keys =
        !object_non_null_keys_allowed(params_map, ALLOWED_CURSOR_TOOL_CALL_UPDATE_PARAMS_KEYS, &[])
            || !object_non_null_keys_allowed(update, ALLOWED_CURSOR_TOOL_CALL_UPDATE_KEYS, &[]);

    match session_update {
        "tool_call" => {
            if tracked.retired_ids.contains(tool_call_id) {
                return;
            }
            if tracked.entries.contains_key(tool_call_id) {
                retire_cursor_tool_call_id(tracked, tool_call_id);
                return;
            }
            if is_terminal_or_invalid_cursor_tool_call_status(update.get("status")) {
                retire_cursor_tool_call_id(tracked, tool_call_id);
                return;
            }
            if tracked.overflowed || tracked.entries.len() >= MAX_TRACKED_CURSOR_TOOL_CALLS {
                tracked.overflowed = true;
                return;
            }

            let has_padded_keys = contains_whitespace_padded_key(params);
            if has_padded_keys || has_unexpected_keys {
                tracked.entries.insert(tool_call_id.to_string(), None);
                return;
            }
            let Some(kind) = update
                .get("kind")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
            else {
                tracked.entries.insert(tool_call_id.to_string(), None);
                return;
            };
            let title = match update.get("title") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s.clone()),
                Some(_) => {
                    tracked.entries.insert(tool_call_id.to_string(), None);
                    return;
                }
            };
            let raw_input = match update.get("rawInput") {
                None | Some(Value::Null) => {
                    if is_cursor_execute_like_kind(&kind) {
                        tracked.entries.insert(tool_call_id.to_string(), None);
                        return;
                    }
                    None
                }
                Some(v) if v.is_object() => Some(v.clone()),
                Some(_) => {
                    tracked.entries.insert(tool_call_id.to_string(), None);
                    return;
                }
            };
            let locations = match update.get("locations") {
                None | Some(Value::Null) => None,
                Some(locs) => {
                    let include_move = matches!(kind.as_str(), "move" | "rename");
                    if contains_whitespace_padded_key(locs)
                        || collect_target_paths_from_changes(
                            locs,
                            &mut Vec::new(),
                            &mut Vec::new(),
                            false,
                            include_move,
                        )
                        .is_err()
                    {
                        tracked.entries.insert(tool_call_id.to_string(), None);
                        return;
                    }
                    Some(locs.clone())
                }
            };
            tracked.entries.insert(
                tool_call_id.to_string(),
                Some(CursorTrackedToolCall {
                    kind,
                    title,
                    raw_input,
                    locations,
                }),
            );
        }
        "tool_call_update" => {
            let has_padded_keys = contains_whitespace_padded_key(params);
            let terminal_or_invalid_status =
                is_terminal_or_invalid_cursor_tool_call_status(update.get("status"));
            if terminal_or_invalid_status {
                retire_cursor_tool_call_id(tracked, tool_call_id);
                return;
            }
            if tracked.retired_ids.contains(tool_call_id) {
                return;
            }
            if let Some(slot) = tracked.entries.get_mut(tool_call_id) {
                if let Some(existing) = slot.as_ref() {
                    let structured_input_conflict =
                        !structured_input_map_matches_tracked(update, existing.raw_input.as_ref());
                    let kind_conflict =
                        update
                            .get("kind")
                            .filter(|v| !v.is_null())
                            .is_some_and(|v| {
                                v.as_str().map(|s| s.trim().to_ascii_lowercase()).as_deref()
                                    != Some(existing.kind.as_str())
                            });
                    let title_conflict = update
                        .get("title")
                        .filter(|v| !v.is_null())
                        .is_some_and(|v| !v.is_string() || v.as_str() != existing.title.as_deref());
                    let locations_conflict = update
                        .get("locations")
                        .filter(|v| !v.is_null())
                        .is_some_and(|v| existing.locations.as_ref() != Some(v));
                    if has_padded_keys
                        || has_unexpected_keys
                        || structured_input_conflict
                        || kind_conflict
                        || title_conflict
                        || locations_conflict
                    {
                        *slot = None;
                    }
                }
            } else {
                retire_cursor_tool_call_id(tracked, tool_call_id);
            }
        }
        _ => {}
    }
}

/// Parses `toolCall.content` for Cursor Local ACP execute permission requests.
///
/// Permits:
/// - absent, `null`, or `[]` -> `Ok(None)`
/// - exact 1-element allowlist descriptor
///   `[{ "type": "content", "content": { "type": "text", "text": "Not in allowlist: <names>" } }]`
///   with zero extra keys on the outer or inner objects and a non-empty comma-separated list of
///   bare command names -> `Ok(Some(names))`
///
/// Rejects all other shapes with `Err(())`.
pub(in super::super) fn parse_cursor_allowlist_descriptor_content(
    content: Option<&Value>,
) -> Result<Option<Vec<String>>, ()> {
    let Some(content_val) = content else {
        return Ok(None);
    };
    if content_val.is_null() {
        return Ok(None);
    }
    let arr = content_val.as_array().ok_or(())?;
    if arr.is_empty() {
        return Ok(None);
    }
    if arr.len() != 1 {
        return Err(());
    }
    let outer = arr[0].as_object().ok_or(())?;
    if outer.len() != 2 {
        return Err(());
    }
    if outer.get("type").and_then(Value::as_str) != Some("content") {
        return Err(());
    }
    let inner = outer.get("content").and_then(Value::as_object).ok_or(())?;
    if inner.len() != 2 {
        return Err(());
    }
    if inner.get("type").and_then(Value::as_str) != Some("text") {
        return Err(());
    }
    let text = inner.get("text").and_then(Value::as_str).ok_or(())?;
    let rest = text.strip_prefix("Not in allowlist: ").ok_or(())?;
    if rest.is_empty() || rest != rest.trim() || rest.bytes().any(|b| b.is_ascii_control()) {
        return Err(());
    }
    let mut names = Vec::new();
    for (idx, raw_part) in rest.split(',').enumerate() {
        let name = if idx == 0 {
            raw_part
        } else {
            raw_part.strip_prefix(' ').unwrap_or(raw_part)
        };
        if name.is_empty()
            || name != name.trim()
            || name.starts_with('-')
            || name.starts_with('.')
            || name.contains('/')
            || name.contains('\\')
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'+'))
        {
            return Err(());
        }
        names.push(name.to_string());
    }
    if names.is_empty() {
        return Err(());
    }
    Ok(Some(names))
}

fn build_verified_cursor_read_only_params(
    params: &Value,
    tc_val: &Value,
    tc_map: &serde_json::Map<String, Value>,
    req_kind_lower: &str,
    tracked: &CursorTrackedToolCall,
    workspace_root: Option<&str>,
    allow_git_read_only: bool,
) -> Option<Value> {
    if !is_cursor_execute_like_kind(&tracked.kind) || tracked.kind != req_kind_lower {
        return None;
    }
    let raw_input = tracked.raw_input.as_ref()?;
    let raw_map = raw_input.as_object()?;
    if contains_whitespace_padded_key(raw_input) {
        return None;
    }

    let req_title = match tc_map.get("title") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.as_str()),
        Some(_) => return None,
    };
    if let Some(ref tracked_title) = tracked.title
        && req_title != Some(tracked_title.as_str())
    {
        return None;
    }
    if let Some(title) = req_title
        && let Some(unwrapped) = title.strip_prefix('`').and_then(|s| s.strip_suffix('`'))
    {
        let mut matched_any_command_key = false;
        for key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
            if let Some(val) = raw_map.get(*key)
                && !val.is_null()
            {
                let cmd_str = val.as_str()?;
                if unwrapped != cmd_str {
                    return None;
                }
                matched_any_command_key = true;
            }
        }
        if !matched_any_command_key {
            return None;
        }
    }

    let tc_locations = tc_map.get("locations").filter(|v| !v.is_null());
    if let Some(ref tracked_locs) = tracked.locations {
        if contains_whitespace_padded_key(tracked_locs) {
            return None;
        }
        if let Some(req_locs) = tc_locations
            && req_locs != tracked_locs
        {
            return None;
        }
    }

    let allowlist_names = parse_cursor_allowlist_descriptor_content(tc_map.get("content")).ok()?;
    if let Some(ref names) = allowlist_names {
        let ws_str = workspace_root?;
        canonical_existing_workspace_root(Some(ws_str))?;
        let ws_path = Path::new(ws_str.trim());
        let effective_cwd = resolve_declared_payload_cwd(
            &[params, tc_val, raw_input],
            ws_path,
            ACP_READ_ONLY_CWD_KEYS,
        )?;
        let mut verified_programs_intersection: Option<Vec<String>> = None;
        for key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
            if let Some(val) = raw_map.get(*key)
                && !val.is_null()
            {
                let segments = verify_and_extract_read_only_command_segments_in_cwd(
                    val,
                    ws_path,
                    &effective_cwd,
                    false,
                    allow_git_read_only,
                )?;
                let mut seg_programs: Vec<String> = Vec::with_capacity(segments.len());
                for (argv, _) in segments {
                    if let Some(prog) = argv.first() {
                        seg_programs.push(prog.clone());
                    }
                }
                verified_programs_intersection = match verified_programs_intersection {
                    None => Some(seg_programs),
                    Some(prev) => Some(
                        prev.into_iter()
                            .filter(|p| seg_programs.contains(p))
                            .collect(),
                    ),
                };
            }
        }
        let verified_programs = verified_programs_intersection?;
        if !names.iter().all(|name| verified_programs.contains(name)) {
            return None;
        }
    }

    let mut effective_params = params.clone();
    let tc_out = effective_params
        .get_mut("toolCall")
        .and_then(Value::as_object_mut)?;
    tc_out.insert("rawInput".to_string(), raw_input.clone());
    if let Some(ref tracked_locs) = tracked.locations
        && tc_out.get("locations").is_none_or(Value::is_null)
    {
        tc_out.insert("locations".to_string(), tracked_locs.clone());
    }
    if allowlist_names.is_some() {
        tc_out.remove("content");
    }
    Some(effective_params)
}

fn cursor_execute_metadata_consistent(
    params_map: &serde_json::Map<String, Value>,
    tc_map: &serde_json::Map<String, Value>,
    tracked: &CursorTrackedToolCall,
) -> bool {
    let req_tc_title = match tc_map.get("title") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.as_str()),
        Some(_) => return false,
    };
    let req_params_title = match params_map.get("title") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.as_str()),
        Some(_) => return false,
    };
    if req_tc_title
        .zip(req_params_title)
        .is_some_and(|(a, b)| !a.trim().is_empty() && !b.trim().is_empty() && a != b)
    {
        return false;
    }
    if let Some(ref tracked_title) = tracked.title {
        if req_tc_title != Some(tracked_title.as_str()) {
            return false;
        }
        if let Some(pt) = req_params_title
            && !pt.trim().is_empty()
            && pt != tracked_title.as_str()
        {
            return false;
        }
    }
    for title in [req_tc_title, req_params_title].into_iter().flatten() {
        if let Some(unwrapped) = title.strip_prefix('`').and_then(|s| s.strip_suffix('`')) {
            let Some(raw_map) = tracked.raw_input.as_ref().and_then(Value::as_object) else {
                return false;
            };
            let mut matched_any = false;
            for key in ACP_READ_ONLY_COMMAND_VALUE_KEYS {
                if let Some(val) = raw_map.get(*key)
                    && !val.is_null()
                {
                    if val.as_str() != Some(unwrapped) {
                        return false;
                    }
                    matched_any = true;
                }
            }
            if !matched_any {
                return false;
            }
        }
    }
    if tracked
        .locations
        .as_ref()
        .is_some_and(contains_whitespace_padded_key)
    {
        return false;
    }
    let req_tc_locations = tc_map.get("locations").filter(|v| !v.is_null());
    let req_params_locations = params_map.get("locations").filter(|v| !v.is_null());
    if let Some(ref tracked_locs) = tracked.locations
        && ((req_tc_locations.is_some() && req_tc_locations != Some(tracked_locs))
            || (req_params_locations.is_some() && req_params_locations != Some(tracked_locs)))
    {
        return false;
    }
    true
}

/// Fail-closed correlation of a Cursor Local ACP (`RuntimeKind::CursorCloud`)
/// `session/request_permission` payload against its per-turn `session/update` (`tool_call`)
/// cache entry. Evicts and retires the matching cache entry on first permission request to
/// prevent replay while freeing active capacity.
pub(in super::super) fn correlate_cursor_acp_permission_request(
    params: &Value,
    expected_session_id: &str,
    tracked: &mut CursorTrackedToolCalls,
    workspace_root: Option<&str>,
    allow_git_read_only: bool,
) -> CursorPermissionCorrelation {
    let has_padded_keys = contains_whitespace_padded_key(params);
    let trimmed_owned = has_padded_keys.then(|| trim_json_keys_merging_collisions(params));
    let params_view = trimmed_owned.as_ref().unwrap_or(params);

    let Some(params_map) = params_view.as_object() else {
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params: None,
        };
    };

    let session_matches =
        params_map.get("sessionId").and_then(Value::as_str) == Some(expected_session_id);

    let Some(tc_val) = params_map.get("toolCall") else {
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params: None,
        };
    };

    let Some(tc_map) = tc_val.as_object() else {
        let mut tc_objs = Vec::new();
        collect_object_values(Some(tc_val), &mut tc_objs);
        let mut ids = Vec::new();
        for obj in tc_objs {
            collect_exact_tool_call_ids(obj.get("toolCallId"), &mut ids);
        }
        let classification_params =
            collect_tracked_classification_params(params_view, &ids, session_matches, tracked);
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params,
        };
    };

    let mut tc_ids = Vec::new();
    collect_exact_tool_call_ids(tc_map.get("toolCallId"), &mut tc_ids);
    let malformed_tool_call_id = tc_map
        .get("toolCallId")
        .is_some_and(|v| !v.is_null() && !v.is_string());

    let Some(req_kind_lower) = tc_map
        .get("kind")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
    else {
        let classification_params =
            collect_tracked_classification_params(params_view, &tc_ids, session_matches, tracked);
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params,
        };
    };

    let any_tracked = tc_ids
        .iter()
        .any(|id| tracked.entries.contains_key(id.as_str()));
    let any_retired = tc_ids
        .iter()
        .any(|id| tracked.retired_ids.contains(id.as_str()));
    let single_tool_call_id = tc_map
        .get("toolCallId")
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty());

    if !is_cursor_execute_like_kind(&req_kind_lower) {
        if any_tracked {
            if !session_matches {
                let classification_params =
                    collect_tracked_classification_params(params_view, &tc_ids, false, tracked);
                return CursorPermissionCorrelation::MissingOrRejected {
                    classification_params,
                };
            }
            if has_padded_keys
                || malformed_tool_call_id
                || single_tool_call_id.is_none()
                || any_retired
                || tracked.retired_overflowed
            {
                let classification_params =
                    collect_tracked_classification_params(params_view, &tc_ids, true, tracked);
                return CursorPermissionCorrelation::MissingOrRejected {
                    classification_params,
                };
            }
            let tool_call_id = single_tool_call_id.unwrap();
            let Some(tracked_entry) = take_and_retire_cursor_tool_call(tracked, tool_call_id)
            else {
                return CursorPermissionCorrelation::MissingOrRejected {
                    classification_params: None,
                };
            };
            let classification_params =
                build_cursor_classification_params(params_view, &tracked_entry);
            let tracked_has_command_key = tracked_entry.raw_input.as_ref().is_some_and(|raw| {
                raw.as_object().is_none_or(|map| {
                    ACP_READ_ONLY_COMMAND_VALUE_KEYS
                        .iter()
                        .any(|key| map.get(*key).is_some_and(|v| !v.is_null()))
                        || map.iter().any(|(k, v)| {
                            !v.is_null()
                                && matches!(
                                    k.to_ascii_lowercase().as_str(),
                                    "command"
                                        | "cmd"
                                        | "commandline"
                                        | "command_line"
                                        | "parsedcmd"
                                        | "parsed_cmd"
                                        | "shell"
                                        | "script"
                                        | "argv"
                                )
                        })
                })
            });
            if is_cursor_execute_like_kind(&tracked_entry.kind)
                || tracked_entry.kind.is_empty()
                || tracked_entry.kind != req_kind_lower
                || tracked_entry
                    .raw_input
                    .as_ref()
                    .is_some_and(contains_whitespace_padded_key)
                || tracked_has_command_key
                || !inline_structured_input_matches_tracked(
                    params_map,
                    tc_map,
                    tracked_entry.raw_input.as_ref(),
                )
            {
                return CursorPermissionCorrelation::MissingOrRejected {
                    classification_params: Some(classification_params),
                };
            }
            let req_tc_title = match tc_map.get("title") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s.as_str()),
                Some(_) => {
                    return CursorPermissionCorrelation::MissingOrRejected {
                        classification_params: Some(classification_params),
                    };
                }
            };
            let req_params_title = match params_map.get("title") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s.as_str()),
                Some(_) => {
                    return CursorPermissionCorrelation::MissingOrRejected {
                        classification_params: Some(classification_params),
                    };
                }
            };
            let title_matches_tracked = |req_t: &str| -> bool {
                if req_t.trim().is_empty() {
                    return true;
                }
                let Some(ref tt) = tracked_entry.title else {
                    return true;
                };
                if tt.trim().is_empty() || tt == req_t {
                    return true;
                }
                is_cursor_generic_mcp_placeholder_title(tt)
                    && is_cursor_mcp_like_kind(&req_kind_lower)
            };
            if req_tc_title.is_some_and(|rt| !title_matches_tracked(rt))
                || req_params_title.is_some_and(|rt| !title_matches_tracked(rt))
                || req_tc_title
                    .zip(req_params_title)
                    .is_some_and(|(a, b)| !a.trim().is_empty() && !b.trim().is_empty() && a != b)
            {
                return CursorPermissionCorrelation::MissingOrRejected {
                    classification_params: Some(classification_params),
                };
            }
            let req_tc_locations = tc_map.get("locations").filter(|v| !v.is_null());
            let req_params_locations = params_map.get("locations").filter(|v| !v.is_null());
            if tracked_entry
                .locations
                .as_ref()
                .is_some_and(contains_whitespace_padded_key)
                || (req_tc_locations.is_some()
                    && req_tc_locations != tracked_entry.locations.as_ref())
                || (req_params_locations.is_some()
                    && req_params_locations != tracked_entry.locations.as_ref())
            {
                return CursorPermissionCorrelation::MissingOrRejected {
                    classification_params: Some(classification_params),
                };
            }
            let read_only_params = matches!(req_kind_lower.as_str(), "read" | "search")
                .then(|| classification_params.clone());
            return CursorPermissionCorrelation::Correlated {
                classification_params,
                read_only_params,
            };
        }
        if tracked.overflowed
            || tracked.retired_overflowed
            || any_retired
            || has_padded_keys
            || malformed_tool_call_id
            || !session_matches
        {
            return CursorPermissionCorrelation::MissingOrRejected {
                classification_params: None,
            };
        }
        return CursorPermissionCorrelation::NotApplicable;
    }

    let has_structured_input = CURSOR_STRUCTURED_COMMAND_OR_INPUT_KEYS.iter().any(|k| {
        params_map.get(*k).is_some_and(|v| !v.is_null())
            || tc_map.get(*k).is_some_and(|v| !v.is_null())
    });

    if has_structured_input {
        if !any_tracked {
            if tracked.overflowed
                || tracked.retired_overflowed
                || any_retired
                || has_padded_keys
                || malformed_tool_call_id
                || !session_matches
                || !cursor_permission_has_non_empty_command(params_view, tc_val)
            {
                return CursorPermissionCorrelation::MissingOrRejected {
                    classification_params: None,
                };
            }
            return CursorPermissionCorrelation::NotApplicable;
        }
        if !session_matches {
            let classification_params =
                collect_tracked_classification_params(params_view, &tc_ids, false, tracked);
            return CursorPermissionCorrelation::MissingOrRejected {
                classification_params,
            };
        }
        if has_padded_keys
            || malformed_tool_call_id
            || single_tool_call_id.is_none()
            || any_retired
            || tracked.retired_overflowed
        {
            let classification_params =
                collect_tracked_classification_params(params_view, &tc_ids, true, tracked);
            return CursorPermissionCorrelation::MissingOrRejected {
                classification_params,
            };
        }
        let tool_call_id = single_tool_call_id.unwrap();
        let Some(tracked_entry) = take_and_retire_cursor_tool_call(tracked, tool_call_id) else {
            return CursorPermissionCorrelation::MissingOrRejected {
                classification_params: None,
            };
        };
        let metadata_consistent =
            cursor_execute_metadata_consistent(params_map, tc_map, &tracked_entry);
        let classification_params = build_cursor_classification_params(params_view, &tracked_entry);
        if (!tracked_entry.kind.is_empty() && tracked_entry.kind != req_kind_lower)
            || !metadata_consistent
            || !inline_structured_input_matches_tracked(
                params_map,
                tc_map,
                tracked_entry.raw_input.as_ref(),
            )
        {
            return CursorPermissionCorrelation::MissingOrRejected {
                classification_params: Some(classification_params),
            };
        }
        let read_only_params = build_verified_cursor_read_only_params(
            params,
            tc_val,
            tc_map,
            &req_kind_lower,
            &tracked_entry,
            workspace_root,
            allow_git_read_only,
        );
        return CursorPermissionCorrelation::Correlated {
            classification_params,
            read_only_params,
        };
    }

    if !session_matches {
        let classification_params =
            collect_tracked_classification_params(params_view, &tc_ids, false, tracked);
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params,
        };
    }
    if has_padded_keys
        || malformed_tool_call_id
        || single_tool_call_id.is_none()
        || any_retired
        || tracked.retired_overflowed
    {
        let classification_params =
            collect_tracked_classification_params(params_view, &tc_ids, true, tracked);
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params,
        };
    }
    let tool_call_id = single_tool_call_id.unwrap();

    let Some(tracked_entry) = take_and_retire_cursor_tool_call(tracked, tool_call_id) else {
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params: None,
        };
    };

    let metadata_consistent =
        cursor_execute_metadata_consistent(params_map, tc_map, &tracked_entry);
    let classification_params = build_cursor_classification_params(params_view, &tracked_entry);
    if (!tracked_entry.kind.is_empty() && tracked_entry.kind != req_kind_lower)
        || !metadata_consistent
    {
        return CursorPermissionCorrelation::MissingOrRejected {
            classification_params: Some(classification_params),
        };
    }

    let read_only_params = build_verified_cursor_read_only_params(
        params,
        tc_val,
        tc_map,
        &req_kind_lower,
        &tracked_entry,
        workspace_root,
        allow_git_read_only,
    );

    CursorPermissionCorrelation::Correlated {
        classification_params,
        read_only_params,
    }
}
