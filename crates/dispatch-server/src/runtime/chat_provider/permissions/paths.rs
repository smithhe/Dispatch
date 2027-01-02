//! File-change and read-only path harvesting and workspace confinement checks for ACP
//! and Codex approval payloads.

use std::path::{Path, PathBuf};

use serde_json::Value;

use super::super::workspace::{
    canonical_existing_workspace_root, contains_path_glob_or_brace_chars,
    is_path_strictly_within_workspace, is_sensitive_path_or_arg, is_sensitive_path_segment,
    normalize_absolute_lexical_path, verify_paths_and_cwds_confined,
};
use super::facts::{
    DIRECT_CHANGE_PATH_FIELDS, MOVE_OPERATION_PATH_FIELDS, collect_object_values,
    contains_forbidden_raw_shell_chars, contains_whitespace_padded_key,
    map_has_array_type_or_action, map_indicates_move, normalize_acp_raw_input_objects,
    trim_json_keys_merging_collisions,
};

fn push_optional_cwd_field(
    map: &serde_json::Map<String, Value>,
    out: &mut Vec<String>,
    cwds: &mut Vec<String>,
    move_ctx: bool,
) -> Result<(), ()> {
    let Some(cwd_val) = map.get("cwd") else {
        return Ok(());
    };
    if cwd_val.is_null() {
        return Ok(());
    }
    match cwd_val {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Err(());
            }
            cwds.push(trimmed.to_string());
            Ok(())
        }
        Value::Array(arr) => {
            for elem in arr {
                match elem {
                    Value::String(s) => {
                        let trimmed = s.trim();
                        if !trimmed.is_empty() {
                            cwds.push(trimmed.to_string());
                        }
                    }
                    Value::Object(_) | Value::Array(_) => {
                        let _ = collect_target_paths_from_changes(elem, out, cwds, true, move_ctx);
                    }
                    _ => {}
                }
            }
            Err(())
        }
        Value::Object(_) => {
            let _ = collect_target_paths_from_changes(cwd_val, out, cwds, true, move_ctx);
            Err(())
        }
        _ => Err(()),
    }
}

/// Inspects direct (and optional move-operation) path fields on `map`, pushing every valid
/// non-empty string path into `out` and recursively harvesting non-string object/array values
/// while flagging `had_error = true`. Returns `(found_valid, had_error)`.
fn push_string_path_fields(
    map: &serde_json::Map<String, Value>,
    include_move_fields: bool,
    out: &mut Vec<String>,
    cwds: &mut Vec<String>,
) -> (bool, bool) {
    let mut found_valid = false;
    let mut had_error = false;
    let fields = DIRECT_CHANGE_PATH_FIELDS.iter().copied().chain(
        include_move_fields
            .then_some(MOVE_OPERATION_PATH_FIELDS)
            .into_iter()
            .flatten()
            .copied(),
    );
    for field in fields {
        if let Some(v) = map.get(field)
            && !v.is_null()
        {
            match v {
                Value::String(s) => {
                    let trimmed = s.trim();
                    if trimmed.is_empty() {
                        had_error = true;
                    } else {
                        out.push(trimmed.to_string());
                        found_valid = true;
                    }
                }
                Value::Array(arr) => {
                    had_error = true;
                    for elem in arr {
                        let _ = collect_target_paths_from_changes(
                            elem,
                            out,
                            cwds,
                            true,
                            include_move_fields,
                        );
                    }
                }
                Value::Object(_) => {
                    had_error = true;
                    let _ =
                        collect_target_paths_from_changes(v, out, cwds, true, include_move_fields);
                }
                _ => {
                    had_error = true;
                }
            }
        }
    }
    (found_valid, had_error)
}

fn inspect_kind_value(
    kind_val: &Value,
    move_ctx: bool,
    out: &mut Vec<String>,
    cwds: &mut Vec<String>,
) -> (bool, bool) {
    match kind_val {
        Value::Object(kind_map) => {
            let kind_move_ctx = map_indicates_move(kind_map, move_ctx);
            let mut had_error = map_has_array_type_or_action(kind_map);
            if push_optional_cwd_field(kind_map, out, cwds, kind_move_ctx).is_err() {
                had_error = true;
            }
            let (mut found_kind, kind_err) =
                push_string_path_fields(kind_map, kind_move_ctx, out, cwds);
            had_error |= kind_err;
            for batch_field in ["files", "paths"] {
                if let Some(batch_val) = kind_map.get(batch_field)
                    && !batch_val.is_null()
                {
                    let before = out.len();
                    if batch_val.is_object() {
                        had_error = true;
                        let _ = collect_target_paths_from_changes(
                            batch_val,
                            out,
                            cwds,
                            true,
                            kind_move_ctx,
                        );
                    } else if collect_target_paths_from_changes(
                        batch_val,
                        out,
                        cwds,
                        false,
                        kind_move_ctx,
                    )
                    .is_err()
                    {
                        had_error = true;
                    }
                    if out.len() > before {
                        found_kind = true;
                    }
                }
            }
            (found_kind, had_error)
        }
        Value::Array(arr) => {
            let mut found = false;
            let mut had_error = true;
            for item in arr {
                let (f, e) = inspect_kind_value(item, move_ctx, out, cwds);
                found |= f;
                had_error |= e;
            }
            (found, had_error)
        }
        _ => (false, false),
    }
}

fn is_change_schema_key(key: &str, move_ctx: bool) -> bool {
    matches!(key, "kind" | "files" | "paths" | "cwd")
        || DIRECT_CHANGE_PATH_FIELDS.contains(&key)
        || (move_ctx && MOVE_OPERATION_PATH_FIELDS.contains(&key))
}

fn inspect_path_keyed_object_body(
    val_map: &serde_json::Map<String, Value>,
    move_ctx: bool,
    out: &mut Vec<String>,
    cwds: &mut Vec<String>,
) -> bool {
    let mut had_error = map_has_array_type_or_action(val_map);
    let entry_move_ctx = map_indicates_move(val_map, move_ctx);
    if push_optional_cwd_field(val_map, out, cwds, entry_move_ctx).is_err() {
        had_error = true;
    }
    let (_, entry_err) = push_string_path_fields(val_map, entry_move_ctx, out, cwds);
    had_error |= entry_err;
    if let Some(kind_val) = val_map.get("kind") {
        let (_, kind_err) = inspect_kind_value(kind_val, entry_move_ctx, out, cwds);
        had_error |= kind_err;
    }
    for batch_field in ["files", "paths"] {
        if let Some(batch_val) = val_map.get(batch_field)
            && !batch_val.is_null()
        {
            if batch_val.is_object() {
                had_error = true;
                let _ =
                    collect_target_paths_from_changes(batch_val, out, cwds, true, entry_move_ctx);
            } else if collect_target_paths_from_changes(batch_val, out, cwds, false, entry_move_ctx)
                .is_err()
            {
                had_error = true;
            }
        }
    }
    had_error
}

fn harvest_path_keyed_entry(
    key: &str,
    val_map: &serde_json::Map<String, Value>,
    move_ctx: bool,
    out: &mut Vec<String>,
    cwds: &mut Vec<String>,
) -> bool {
    let mut had_error = false;
    let trimmed = key.trim();
    if trimmed.is_empty() {
        had_error = true;
    } else {
        out.push(trimmed.to_string());
    }
    had_error |= inspect_path_keyed_object_body(val_map, move_ctx, out, cwds);
    had_error
}

fn harvest_path_keyed_value(
    key: &str,
    val: &Value,
    move_ctx: bool,
    out: &mut Vec<String>,
    cwds: &mut Vec<String>,
) -> bool {
    match val {
        Value::Object(val_map) => harvest_path_keyed_entry(key, val_map, move_ctx, out, cwds),
        Value::Array(arr) => {
            let trimmed = key.trim();
            if !trimmed.is_empty() {
                out.push(trimmed.to_string());
            }
            for item in arr {
                match item {
                    Value::Object(val_map) => {
                        let _ = inspect_path_keyed_object_body(val_map, move_ctx, out, cwds);
                    }
                    Value::Array(_) => {
                        let _ = harvest_path_keyed_value("", item, move_ctx, out, cwds);
                    }
                    Value::String(s) => {
                        let s = s.trim();
                        if !s.is_empty() {
                            out.push(s.to_string());
                        }
                    }
                    _ => {}
                }
            }
            true
        }
        _ => true,
    }
}

/// Extracts all file paths and per-entry `cwd` values referenced by a Codex/ACP `changes` or
/// `locations` JSON value (`String`, `Array`, single-change `Object`, or top-level path-keyed
/// `Object` map). Returns `Err(())` when a non-empty structure is present whose paths or `cwd`
/// cannot be verified, while still harvesting every valid path/cwd for classification parity.
pub(super) fn collect_target_paths_from_changes(
    val: &Value,
    out: &mut Vec<String>,
    cwds: &mut Vec<String>,
    allow_path_keyed_map: bool,
    include_move_fields: bool,
) -> Result<(), ()> {
    match val {
        Value::Null => Ok(()),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Err(());
            }
            out.push(trimmed.to_string());
            Ok(())
        }
        Value::Array(arr) => {
            if arr.is_empty() {
                return Ok(());
            }
            let mut had_error = false;
            for item in arr {
                let before = out.len();
                if collect_target_paths_from_changes(item, out, cwds, false, include_move_fields)
                    .is_err()
                    || out.len() == before
                {
                    had_error = true;
                }
            }
            if had_error { Err(()) } else { Ok(()) }
        }
        Value::Object(map) => {
            if map.is_empty() {
                return Ok(());
            }
            let move_ctx = map_indicates_move(map, include_move_fields);
            let mut had_error = map_has_array_type_or_action(map);
            if push_optional_cwd_field(map, out, cwds, move_ctx).is_err() {
                had_error = true;
            }
            let saw_schema_key = map.keys().any(|k| is_change_schema_key(k, move_ctx));
            let (found_direct, direct_err) = push_string_path_fields(map, move_ctx, out, cwds);
            let mut found_known = found_direct;
            had_error |= direct_err;
            // Inspect nested `kind` objects (Codex v2 `FileUpdateChange` embeds `move_path` under `kind`).
            if let Some(kind_val) = map.get("kind") {
                let (found_kind, kind_err) = inspect_kind_value(kind_val, move_ctx, out, cwds);
                found_known |= found_kind;
                had_error |= kind_err;
            }
            // Check BOTH `files` AND `paths` without short-circuiting on `found_known` or `.or_else()`.
            for batch_field in ["files", "paths"] {
                if let Some(batch_val) = map.get(batch_field)
                    && !batch_val.is_null()
                {
                    let before = out.len();
                    if batch_val.is_object() {
                        had_error = true;
                        let _ =
                            collect_target_paths_from_changes(batch_val, out, cwds, true, move_ctx);
                    } else if collect_target_paths_from_changes(
                        batch_val, out, cwds, false, move_ctx,
                    )
                    .is_err()
                    {
                        had_error = true;
                    }
                    if out.len() > before {
                        found_known = true;
                    }
                }
            }
            if !allow_path_keyed_map {
                if saw_schema_key {
                    for (k, v) in map {
                        if is_change_schema_key(k, move_ctx) {
                            continue;
                        }
                        if matches!(v, Value::Object(_) | Value::Array(_)) {
                            had_error = true;
                            let _ = harvest_path_keyed_value(k, v, move_ctx, out, cwds);
                        }
                    }
                    return if had_error || !found_known {
                        Err(())
                    } else {
                        Ok(())
                    };
                }
                for (k, v) in map {
                    if matches!(v, Value::Object(_) | Value::Array(_)) {
                        let _ = harvest_path_keyed_value(k, v, move_ctx, out, cwds);
                    }
                }
                return Err(());
            }
            if saw_schema_key {
                // Schema-keyed objects with no valid target paths (e.g. `{ "files": {} }`,
                // `{ "paths": {} }`, `{ "kind": { "type": "update" } }`) always fail closed,
                // independent of key order.
                if !found_known {
                    had_error = true;
                }
                // Mixed-shape objects carrying path-keyed object/array siblings alongside schema
                // keys always fail confinement closed while harvesting every sibling path/cwd.
                for (k, v) in map {
                    if is_change_schema_key(k, move_ctx) {
                        continue;
                    }
                    if matches!(v, Value::Object(_) | Value::Array(_)) {
                        had_error = true;
                        let _ = harvest_path_keyed_value(k, v, move_ctx, out, cwds);
                    }
                }
                return if had_error { Err(()) } else { Ok(()) };
            }
            // Pure top-level path-keyed map shape: `{ "src/lib.rs": { "kind": "update", "move_path": "..." } }`.
            // Require every map value to be an object so an unrecognized single-change object with
            // string fields cannot fall through to treating JSON field names as relative paths.
            for (k, v) in map {
                if harvest_path_keyed_value(k, v, move_ctx, out, cwds) {
                    had_error = true;
                }
            }
            if had_error { Err(()) } else { Ok(()) }
        }
        _ => Err(()),
    }
}

/// Shared structured target-path and `cwd` collector for Codex approval payloads so
/// confinement (`codex_file_change_paths_confined`) and classification
/// (`classify_codex_approval_request`) inspect the exact same paths.
pub(super) fn collect_codex_target_paths_and_cwds(
    params: &Value,
    paths: &mut Vec<String>,
    cwds: &mut Vec<String>,
) -> Result<(), ()> {
    let mut had_error = contains_whitespace_padded_key(params);
    let trimmed_owned = had_error.then(|| trim_json_keys_merging_collisions(params));
    let params = trimmed_owned.as_ref().unwrap_or(params);
    let top_move_ctx = params
        .as_object()
        .is_some_and(|m| map_indicates_move(m, false));
    if let Some(changes) = params.get("changes")
        && collect_target_paths_from_changes(changes, paths, cwds, true, top_move_ctx).is_err()
    {
        had_error = true;
    }
    for batch_field in ["files", "paths"] {
        if let Some(batch_val) = params.get(batch_field)
            && !batch_val.is_null()
        {
            if batch_val.is_object() {
                had_error = true;
                let _ =
                    collect_target_paths_from_changes(batch_val, paths, cwds, true, top_move_ctx);
            } else if collect_target_paths_from_changes(batch_val, paths, cwds, false, top_move_ctx)
                .is_err()
            {
                had_error = true;
            }
        }
    }
    if let Some(map) = params.as_object() {
        if map_has_array_type_or_action(map) {
            had_error = true;
        }
        if push_optional_cwd_field(map, paths, cwds, top_move_ctx).is_err() {
            had_error = true;
        }
        let (_, direct_err) = push_string_path_fields(map, top_move_ctx, paths, cwds);
        had_error |= direct_err;
        if let Some(kind_val) = map.get("kind") {
            let (_, kind_err) = inspect_kind_value(kind_val, top_move_ctx, paths, cwds);
            had_error |= kind_err;
        }
    }
    if had_error { Err(()) } else { Ok(()) }
}

/// Verifies all target paths in a Codex file-change approval request remain strictly confined to
/// `workspace_root` (failing closed if any path escapes or if `changes` cannot be verified).
pub(in super::super) fn codex_file_change_paths_confined(
    params: &Value,
    workspace_root: Option<&str>,
) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    let ws = Path::new(ws_str);
    let mut paths = Vec::new();
    let mut raw_cwds = Vec::new();
    if collect_codex_target_paths_and_cwds(params, &mut paths, &mut raw_cwds).is_err() {
        return false;
    }
    verify_paths_and_cwds_confined(&paths, &raw_cwds, ws)
}

/// Shared structured target-path and `cwd` collector for ACP `session/request_permission`
/// payloads so confinement (`acp_permission_paths_confined`) and classification
/// (`classify_acp_permission_request`) inspect the exact same paths.
pub(super) fn collect_acp_target_paths_and_cwds(
    tool_kind: &str,
    params: &Value,
    paths: &mut Vec<String>,
    cwds: &mut Vec<String>,
) -> Result<(), ()> {
    let mut had_error = contains_whitespace_padded_key(params);
    let trimmed_params_owned = had_error.then(|| trim_json_keys_merging_collisions(params));
    let params = trimmed_params_owned.as_ref().unwrap_or(params);
    let is_move_op = matches!(
        tool_kind.trim().to_ascii_lowercase().as_str(),
        "move" | "rename"
    );
    let tc_val = params.get("toolCall");
    if tc_val.is_some_and(Value::is_array) {
        had_error = true;
    }
    let mut tool_calls = Vec::new();
    collect_object_values(tc_val, &mut tool_calls);
    let mut normalized_raw_inputs: Vec<Value> = Vec::new();
    for tc in &tool_calls {
        for input_key in ["rawInput", "args"] {
            let (raw_input_objs, raw_input_err) =
                normalize_acp_raw_input_objects(tc.get(input_key));
            had_error |= raw_input_err;
            for raw in raw_input_objs {
                if contains_whitespace_padded_key(&raw) {
                    had_error = true;
                    normalized_raw_inputs.push(trim_json_keys_merging_collisions(&raw));
                } else {
                    normalized_raw_inputs.push(raw);
                }
            }
        }
    }
    let mut containers: Vec<&Value> =
        Vec::with_capacity(1 + tool_calls.len() + normalized_raw_inputs.len());
    containers.push(params);
    containers.extend(tool_calls.iter().copied());
    containers.extend(normalized_raw_inputs.iter());
    let inherited_move = is_move_op
        || containers
            .iter()
            .any(|c| c.as_object().is_some_and(|m| map_indicates_move(m, false)));
    for container in containers {
        if let Some(map) = container.as_object()
            && map_has_array_type_or_action(map)
        {
            had_error = true;
        }
        let container_move_ctx = inherited_move;
        if let Some(locs) = container.get("locations")
            && !locs.is_null()
            && collect_target_paths_from_changes(locs, paths, cwds, false, container_move_ctx)
                .is_err()
        {
            had_error = true;
        }
        if let Some(changes) = container.get("changes")
            && !changes.is_null()
            && collect_target_paths_from_changes(changes, paths, cwds, true, container_move_ctx)
                .is_err()
        {
            had_error = true;
        }
        for batch_field in ["files", "paths"] {
            if let Some(batch_val) = container.get(batch_field)
                && !batch_val.is_null()
            {
                if batch_val.is_object() {
                    had_error = true;
                    let _ = collect_target_paths_from_changes(
                        batch_val,
                        paths,
                        cwds,
                        true,
                        container_move_ctx,
                    );
                } else if collect_target_paths_from_changes(
                    batch_val,
                    paths,
                    cwds,
                    false,
                    container_move_ctx,
                )
                .is_err()
                {
                    had_error = true;
                }
            }
        }
        if let Some(map) = container.as_object() {
            if push_optional_cwd_field(map, paths, cwds, container_move_ctx).is_err() {
                had_error = true;
            }
            let (_, direct_err) = push_string_path_fields(map, container_move_ctx, paths, cwds);
            had_error |= direct_err;
            if let Some(kind_val) = map.get("kind") {
                let (_, kind_err) = inspect_kind_value(kind_val, container_move_ctx, paths, cwds);
                had_error |= kind_err;
            }
        }
    }
    if had_error { Err(()) } else { Ok(()) }
}

/// Verifies all file paths declared on an ACP `session/request_permission` payload (`locations`,
/// `changes`, direct path fields, and object or stringified-JSON `rawInput`) remain strictly
/// confined to `workspace_root` (failing closed when no verifiable target paths are present).
///
/// Generic `from`/`to`/`source`/`destination` keys are inspected ONLY when `tool_kind` or a
/// container/change object indicates a move/rename, so text-replace inputs
/// (`{ "from": "old text", "to": "new text" }`) never satisfy path checks.
pub(in super::super) fn acp_permission_paths_confined(
    tool_kind: &str,
    params: &Value,
    workspace_root: Option<&str>,
) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    let ws = Path::new(ws_str);
    let mut paths = Vec::new();
    let mut raw_cwds = Vec::new();
    if collect_acp_target_paths_and_cwds(tool_kind, params, &mut paths, &mut raw_cwds).is_err() {
        return false;
    }
    verify_paths_and_cwds_confined(&paths, &raw_cwds, ws)
}

/// Strictly verifies a path operand resolved relative to `effective_cwd` inside an existing
/// `workspace_root` directory:
/// - Rejects empty/control/glob/brace/sensitive/dotfile/`..`/home/Windows-drive paths.
/// - Requires `workspace_root` to exist as a canonical directory on disk.
/// - Resolves relative paths against `effective_cwd` (not blindly `workspace_root`) and verifies
///   strict lexical + canonical confinement within `workspace_root` (catching both escaping
///   symlinks AND in-workspace symlinks targeting sensitive dotfiles such as `.env` or `.git`).
pub(super) fn is_confined_read_only_path_in_cwd(
    candidate: &str,
    ws_path: &Path,
    effective_cwd: &Path,
) -> bool {
    if candidate.is_empty()
        || candidate != candidate.trim()
        || candidate.starts_with('=')
        || contains_path_glob_or_brace_chars(candidate)
        || contains_forbidden_raw_shell_chars(candidate)
    {
        return false;
    }
    let Some(ws_str) = ws_path.to_str() else {
        return false;
    };
    let Some(canon_root) = canonical_existing_workspace_root(Some(ws_str)) else {
        return false;
    };
    if is_sensitive_path_or_arg(candidate, Some(ws_str)) {
        return false;
    }
    let Some(norm_root) = normalize_absolute_lexical_path(ws_path) else {
        return false;
    };
    let Some(norm_cwd) = normalize_absolute_lexical_path(effective_cwd) else {
        return false;
    };
    if !norm_cwd.starts_with(&norm_root) {
        return false;
    }

    let p = Path::new(candidate);
    let joined = if p.is_absolute() {
        p.to_path_buf()
    } else {
        norm_cwd.join(p)
    };
    let Some(norm_target) = normalize_absolute_lexical_path(&joined) else {
        return false;
    };
    let Ok(rel_lexical) = norm_target.strip_prefix(&norm_root) else {
        return false;
    };
    for comp in rel_lexical.components() {
        match comp {
            std::path::Component::ParentDir => return false,
            std::path::Component::Normal(seg)
                if is_sensitive_path_segment(&seg.to_string_lossy().to_ascii_lowercase()) =>
            {
                return false;
            }
            _ => {}
        }
    }
    let Some(target_str) = norm_target.to_str() else {
        return false;
    };
    if !is_path_strictly_within_workspace(target_str, ws_path) {
        return false;
    }

    // Also verify canonical target (or nearest existing ancestor) stays inside `canon_root` AND
    // does not resolve through a symlink to a sensitive dotfile/secret inside the workspace.
    let mut probe = norm_target.as_path();
    loop {
        match std::fs::symlink_metadata(probe) {
            Ok(_) => {
                let Ok(canon_probe) = std::fs::canonicalize(probe) else {
                    return false;
                };
                let Ok(rel_canon) = canon_probe.strip_prefix(&canon_root) else {
                    return false;
                };
                for comp in rel_canon.components() {
                    if let std::path::Component::Normal(seg) = comp
                        && is_sensitive_path_segment(&seg.to_string_lossy().to_ascii_lowercase())
                    {
                        return false;
                    }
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

/// Resolves `raw_dir` (against `base_cwd`) as an existing, non-escaping, non-sensitive directory
/// strictly within `ws_path`, returning its normalized absolute path inside `ws_path`.
pub(super) fn resolve_confined_existing_dir(
    raw_dir: &str,
    ws_path: &Path,
    base_cwd: &Path,
) -> Option<PathBuf> {
    if raw_dir.is_empty() || raw_dir != raw_dir.trim() {
        return None;
    }
    if !is_confined_read_only_path_in_cwd(raw_dir, ws_path, base_cwd) {
        return None;
    }
    let ws_str = ws_path.to_str()?;
    let canon_root = canonical_existing_workspace_root(Some(ws_str))?;
    let norm_root = normalize_absolute_lexical_path(ws_path)?;
    let norm_base = normalize_absolute_lexical_path(base_cwd)?;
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
    let rel_canon = canon_dir.strip_prefix(&canon_root).ok()?;
    for comp in rel_canon.components() {
        if let std::path::Component::Normal(seg) = comp
            && is_sensitive_path_segment(&seg.to_string_lossy().to_ascii_lowercase())
        {
            return None;
        }
    }
    Some(norm_dir)
}

/// Strictly verifies a path argument for read-only inspection:
/// - Always fails closed when `workspace_root` is `None` or does not exist as a directory.
/// - Rejects empty/control/glob/brace/sensitive/dotfile/`..`/home/Windows-drive paths.
/// - Enforces strict canonical/lexical confinement inside `workspace_root`.
#[cfg(test)]
pub(in super::super) fn is_confined_read_only_path(
    candidate: &str,
    workspace_root: Option<&str>,
) -> bool {
    let Some(ws_str) = workspace_root else {
        return false;
    };
    if canonical_existing_workspace_root(Some(ws_str)).is_none() {
        return false;
    }
    let ws_path = Path::new(ws_str.trim());
    is_confined_read_only_path_in_cwd(candidate, ws_path, ws_path)
}

/// Verifies an explicit non-root path operand for search commands (`rg`, `grep`/`egrep`/`fgrep`,
/// `git grep`): must be confined inside `workspace_root`, not `-`, not a `:`-prefixed git magic
/// pathspec (e.g. `:(top)`, `:!foo`), not `.`/`./`, and not resolve to `workspace_root` itself
/// (preventing root-wide scans over dotfiles/secrets).
pub(super) fn is_explicit_non_root_search_path(
    candidate: &str,
    ws_path: &Path,
    effective_cwd: &Path,
) -> bool {
    if candidate.is_empty()
        || candidate != candidate.trim()
        || candidate == "-"
        || candidate.starts_with(':')
    {
        return false;
    }
    let p = Path::new(candidate);
    if p.components()
        .all(|c| matches!(c, std::path::Component::CurDir))
    {
        return false;
    }
    if !is_confined_read_only_path_in_cwd(candidate, ws_path, effective_cwd) {
        return false;
    }
    let Some(norm_root) = normalize_absolute_lexical_path(ws_path) else {
        return false;
    };
    let Some(norm_cwd) = normalize_absolute_lexical_path(effective_cwd) else {
        return false;
    };
    let joined = if p.is_absolute() {
        p.to_path_buf()
    } else {
        norm_cwd.join(p)
    };
    let Some(norm_target) = normalize_absolute_lexical_path(&joined) else {
        return false;
    };
    if norm_target == norm_root {
        return false;
    }
    match std::fs::symlink_metadata(&norm_target) {
        Ok(_) => {
            let Some(canon_root) = ws_path
                .to_str()
                .and_then(|s| canonical_existing_workspace_root(Some(s)))
            else {
                return false;
            };
            std::fs::canonicalize(&norm_target).is_ok_and(|canon| canon != canon_root)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => true,
        Err(_) => false,
    }
}

/// Verifies a `git grep` path operand strictly:
/// - Rejects `:`-prefixed git magic pathspecs (`:(top)`, `:!foo`, etc.) and any root/escaping path.
/// - Before `--`, rejects git revision syntax (`HEAD`, `..`, `~`, `^`, `@`, `:`, etc.) so `<tree>`
///   revisions can never masquerade as path operands and trigger whole-repo tree scans.
/// - Requires the resolved target to exist on disk under `git_cwd` / `ws_path` so nonexistent
///   branch/tag/commit names (e.g. `main`, `v1.0`) never count as path operands.
pub(super) fn is_existing_non_root_git_grep_path(
    candidate: &str,
    ws_path: &Path,
    git_cwd: &Path,
    before_sep: bool,
) -> bool {
    if candidate.starts_with(':') || !is_explicit_non_root_search_path(candidate, ws_path, git_cwd)
    {
        return false;
    }
    if before_sep
        && (candidate.eq_ignore_ascii_case("HEAD")
            || candidate.eq_ignore_ascii_case("FETCH_HEAD")
            || candidate.eq_ignore_ascii_case("ORIG_HEAD")
            || candidate.eq_ignore_ascii_case("MERGE_HEAD")
            || candidate.eq_ignore_ascii_case("CHERRY_PICK_HEAD")
            || candidate.eq_ignore_ascii_case("REVERT_HEAD")
            || candidate.contains("..")
            || candidate.contains('~')
            || candidate.contains('^')
            || candidate.contains('@')
            || candidate.contains(':'))
    {
        return false;
    }
    let Some(norm_cwd) = normalize_absolute_lexical_path(git_cwd) else {
        return false;
    };
    let p = Path::new(candidate);
    let joined = if p.is_absolute() {
        p.to_path_buf()
    } else {
        norm_cwd.join(p)
    };
    let Some(norm_target) = normalize_absolute_lexical_path(&joined) else {
        return false;
    };
    std::fs::symlink_metadata(&norm_target).is_ok()
}

/// Positive allowlist for ripgrep `--glob` / `--iglob` / `-g` values.
/// Permits ONLY simple safe code/doc extension or subdir globs (e.g. `*.rs`, `*.ts`, `*.tsx`,
/// `*.md`, `src/*.rs`) with zero dotfiles, traversal, sensitive keywords, or catch-all `*`.
pub(super) fn is_safe_rg_glob(raw: &str) -> bool {
    const SAFE_RG_GLOB_EXTENSIONS: &[&str] = &[
        "rs", "ts", "tsx", "js", "jsx", "mjs", "cjs", "md", "toml", "sql", "css", "scss", "html",
        "py", "go", "java", "kt", "swift", "c", "h", "cpp", "hpp", "cc", "rb", "php", "proto",
        "graphql", "vue", "svelte",
    ];
    const FORBIDDEN_GLOB_SUBSTRINGS: &[&str] = &[
        "env",
        "key",
        "pem",
        "p12",
        "pfx",
        "secret",
        "token",
        "cred",
        "oauth",
        "auth",
        "host",
        "git",
        "ssh",
        "netrc",
        "pgpass",
        "npmrc",
        "passwd",
        "shadow",
        "id_rsa",
        "id_ed25519",
        "id_ecdsa",
    ];

    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.starts_with('/')
        || trimmed.starts_with('.')
        || trimmed.starts_with('!')
        || trimmed.contains("..")
        || trimmed.bytes().any(|b| {
            b == 0
                || b < 0x20
                || b == 0x7f
                || matches!(b, b'\\' | b'?' | b'[' | b']' | b'{' | b'}' | b'~' | b'!')
        })
    {
        return false;
    }

    let lower = trimmed.to_ascii_lowercase();
    if FORBIDDEN_GLOB_SUBSTRINGS
        .iter()
        .any(|needle| lower.contains(needle))
    {
        return false;
    }

    let parts: Vec<&str> = trimmed.split('/').collect();
    let Some((last, dirs)) = parts.split_last() else {
        return false;
    };
    for dir in dirs {
        if dir.is_empty()
            || dir.starts_with('.')
            || !dir
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            return false;
        }
    }
    let Some(ext) = last.strip_prefix("*.") else {
        return false;
    };
    let ext_lower = ext.to_ascii_lowercase();
    SAFE_RG_GLOB_EXTENSIONS.contains(&ext_lower.as_str())
}
