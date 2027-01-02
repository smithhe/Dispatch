//! Pure JSON/payload fact-extraction helpers for approval and permission requests:
//! whitespace-trimmed key collision merging, command/change value extraction, move detection,
//! ACP `rawInput` normalization, and forbidden raw shell character predicates.

use serde_json::Value;

/// Extracts a string command representation from either a JSON string, an array of args/values,
/// or a command object.
pub(in super::super) fn extract_command_value(val: &Value) -> Option<String> {
    if let Some(s) = val.as_str() {
        let trimmed = s.trim();
        return (!trimmed.is_empty()).then(|| trimmed.to_string());
    }
    if let Some(arr) = val.as_array() {
        let non_null: Vec<&Value> = arr.iter().filter(|item| !item.is_null()).collect();
        if non_null.is_empty() {
            return None;
        }
        if non_null.iter().all(|item| item.is_string()) {
            let parts: Vec<String> = non_null
                .into_iter()
                .filter_map(|item| {
                    let t = item.as_str()?.trim();
                    (!t.is_empty()).then(|| t.to_string())
                })
                .collect();
            return (!parts.is_empty()).then(|| parts.join(" "));
        }
        let parts: Vec<String> = non_null
            .into_iter()
            .filter_map(extract_command_value)
            .collect();
        return (!parts.is_empty()).then(|| parts.join(" ; "));
    }
    if let Some(obj) = val.as_object() {
        let mut obj_cmds = Vec::new();
        for key in ["command", "cmd", "CommandLine", "parsedCmd", "argv"] {
            if let Some(extracted) = obj.get(key).and_then(extract_command_value)
                && !obj_cmds.contains(&extracted)
            {
                obj_cmds.push(extracted);
            }
        }
        if !obj_cmds.is_empty() {
            return Some(obj_cmds.join(" ; "));
        }
        let serialized = val.to_string();
        if serialized != "{}" {
            return Some(serialized);
        }
    }
    None
}

/// Collects every `Value::Object` from `val`, recursively flattening `Value::Array` elements
/// (such as merged arrays produced by trimmed-key collisions).
pub(super) fn collect_object_values<'a>(val: Option<&'a Value>, out: &mut Vec<&'a Value>) {
    match val {
        Some(v @ Value::Object(_)) => out.push(v),
        Some(Value::Array(arr)) => {
            for item in arr {
                collect_object_values(Some(item), out);
            }
        }
        _ => {}
    }
}

/// Collects deduplicated non-empty trimmed strings from `Value::String` or recursively flattened
/// `Value::Array` values.
pub(super) fn collect_non_empty_strings(val: Option<&Value>, out: &mut Vec<String>) {
    match val {
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if !trimmed.is_empty() && !out.iter().any(|existing| existing == trimmed) {
                out.push(trimmed.to_string());
            }
        }
        Some(Value::Array(arr)) => {
            for item in arr {
                collect_non_empty_strings(Some(item), out);
            }
        }
        _ => {}
    }
}

/// Unambiguous file-path JSON keys checked across file-change / permission payloads.
pub(super) const DIRECT_CHANGE_PATH_FIELDS: &[&str] = &[
    "path",
    "file",
    "filePath",
    "file_path",
    "filename",
    "oldPath",
    "newPath",
    "old_path",
    "new_path",
    "move_path",
    "movePath",
    "targetPath",
    "targetFile",
    "target_file",
];

/// Generic source/destination keys checked ONLY for explicit `move` operations so text-replacement
/// payloads like `{ "from": "old text", "to": "new text" }` are never mistaken for file paths.
pub(super) const MOVE_OPERATION_PATH_FIELDS: &[&str] = &["from", "to", "source", "destination"];

/// Returns `true` if `val` contains any JSON object key at any depth with leading or trailing
/// whitespace (`k != k.trim()`).
pub(super) fn contains_whitespace_padded_key(val: &Value) -> bool {
    match val {
        Value::Object(map) => map
            .iter()
            .any(|(k, v)| k != k.trim() || contains_whitespace_padded_key(v)),
        Value::Array(arr) => arr.iter().any(contains_whitespace_padded_key),
        _ => false,
    }
}

/// Recursively clones `val`, trimming every object key (`k.trim()`). When two keys in the same
/// object collide after trimming (e.g., `"path"` + `" path "`, `"kind"` + `" kind "`, `"cwd"` +
/// `" cwd "`), merges their values into a flattened `Value::Array` so no value is ever lost.
pub(super) fn trim_json_keys_merging_collisions(val: &Value) -> Value {
    match val {
        Value::Array(arr) => {
            Value::Array(arr.iter().map(trim_json_keys_merging_collisions).collect())
        }
        Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                let key = k.trim().to_string();
                let trimmed_v = trim_json_keys_merging_collisions(v);
                match out.remove(&key) {
                    None => {
                        out.insert(key, trimmed_v);
                    }
                    Some(existing) => {
                        let mut merged = match existing {
                            Value::Array(items) => items,
                            other => vec![other],
                        };
                        match trimmed_v {
                            Value::Array(items) => merged.extend(items),
                            other => merged.push(other),
                        }
                        out.insert(key, Value::Array(merged));
                    }
                }
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

fn value_is_move_or_rename_str(val: &Value) -> bool {
    match val {
        Value::String(s) => matches!(s.trim().to_ascii_lowercase().as_str(), "move" | "rename"),
        Value::Array(arr) => arr.iter().any(value_is_move_or_rename_str),
        _ => false,
    }
}

fn map_type_or_action_is_move(map: &serde_json::Map<String, Value>) -> bool {
    ["type", "action"]
        .into_iter()
        .any(|k| map.get(k).is_some_and(value_is_move_or_rename_str))
}

fn is_move_or_rename_kind(val: &Value) -> bool {
    match val {
        Value::String(s) => matches!(s.trim().to_ascii_lowercase().as_str(), "move" | "rename"),
        Value::Object(map) => {
            map_type_or_action_is_move(map)
                || map.get("move_path").is_some_and(|v| !v.is_null())
                || map.get("movePath").is_some_and(|v| !v.is_null())
        }
        Value::Array(arr) => arr.iter().any(is_move_or_rename_kind),
        _ => false,
    }
}

pub(super) fn map_indicates_move(
    map: &serde_json::Map<String, Value>,
    inherited_move: bool,
) -> bool {
    inherited_move
        || map.get("kind").is_some_and(is_move_or_rename_kind)
        || map_type_or_action_is_move(map)
}

pub(super) fn map_has_array_type_or_action(map: &serde_json::Map<String, Value>) -> bool {
    ["type", "action"]
        .into_iter()
        .any(|k| map.get(k).is_some_and(Value::is_array))
}

pub(super) fn extract_direct_change_fields(
    map: &serde_json::Map<String, Value>,
    include_summary: bool,
    include_move_fields: bool,
) -> Vec<String> {
    let move_ctx = map_indicates_move(map, include_move_fields);
    let mut parts = Vec::new();
    let fields: Vec<&str> = DIRECT_CHANGE_PATH_FIELDS
        .iter()
        .copied()
        .chain(
            move_ctx
                .then_some(MOVE_OPERATION_PATH_FIELDS)
                .into_iter()
                .flatten()
                .copied(),
        )
        .collect();
    for field in &fields {
        collect_non_empty_strings(map.get(*field), &mut parts);
    }
    // Codex v2 `FileUpdateChange` nests `move_path` inside `kind` (e.g.
    // `{ "path": "src/lib.rs", "kind": { "type": "update", "move_path": "..." } }`).
    let mut kind_objs = Vec::new();
    collect_object_values(map.get("kind"), &mut kind_objs);
    for kind_obj in kind_objs {
        if let Some(kind_map) = kind_obj.as_object() {
            let kind_move_ctx = map_indicates_move(kind_map, move_ctx);
            for field in DIRECT_CHANGE_PATH_FIELDS.iter().copied().chain(
                kind_move_ctx
                    .then_some(MOVE_OPERATION_PATH_FIELDS)
                    .into_iter()
                    .flatten()
                    .copied(),
            ) {
                collect_non_empty_strings(kind_map.get(field), &mut parts);
            }
        }
    }
    if include_summary {
        collect_non_empty_strings(map.get("summary"), &mut parts);
    }
    parts
}

#[cfg(test)]
pub(in super::super) fn extract_changes_value(val: &Value) -> Option<String> {
    extract_changes_value_with_move(val, false)
}

/// Extracts a compact summary of file-change paths/descriptions from Codex `params.changes`,
/// handling strings, arrays, single-change objects (`{ "path": "...", "diff": "..." }`),
/// sibling `files`/`paths` arrays, and path-keyed maps (`{ "src/a.rs": { "kind": "update", "move_path": "..." } }`).
pub(super) fn extract_changes_value_with_move(
    val: &Value,
    include_move_fields: bool,
) -> Option<String> {
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        }
        Value::Array(arr) => {
            let parts: Vec<String> = arr
                .iter()
                .filter_map(|item| extract_changes_value_with_move(item, include_move_fields))
                .collect();
            (!parts.is_empty()).then(|| parts.join(", "))
        }
        Value::Object(map) => {
            let move_ctx = map_indicates_move(map, include_move_fields);
            let mut direct_parts = extract_direct_change_fields(map, true, move_ctx);
            for batch_field in ["files", "paths"] {
                if let Some(batch_val) = map.get(batch_field)
                    && !batch_val.is_null()
                    && let Some(nested) = extract_changes_value_with_move(batch_val, move_ctx)
                {
                    direct_parts.push(nested);
                }
            }
            if !direct_parts.is_empty() {
                return Some(direct_parts.join(", "));
            }
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by_key(|(a, _)| *a);
            let mut parts: Vec<String> = Vec::new();
            for (k, v) in entries {
                let key_trimmed = k.trim();
                if !key_trimmed.is_empty() {
                    parts.push(key_trimmed.to_string());
                }
                match v {
                    Value::Object(nested_map) => {
                        for nested in extract_direct_change_fields(
                            nested_map,
                            true,
                            map_indicates_move(nested_map, move_ctx),
                        ) {
                            if nested != key_trimmed {
                                parts.push(nested);
                            }
                        }
                    }
                    Value::Array(arr) => {
                        for item in arr {
                            if let Some(nested) = extract_changes_value_with_move(item, move_ctx)
                                && nested != key_trimmed
                            {
                                parts.push(nested);
                            }
                        }
                    }
                    _ => {}
                }
            }
            (!parts.is_empty()).then(|| parts.join(", "))
        }
        _ => None,
    }
}

/// Normalizes ACP `toolCall.rawInput` into zero or more JSON objects (handling inline objects,
/// stringified JSON objects, and merged arrays from whitespace-padded key collisions). Returns
/// `(raw_objs, had_error)` where `had_error` is `true` for non-null, non-empty inputs that are
/// neither a single object nor a single JSON-encoded object.
pub(super) fn normalize_acp_raw_input_objects(raw_input_val: Option<&Value>) -> (Vec<Value>, bool) {
    match raw_input_val {
        Some(Value::Object(map)) => (vec![Value::Object(map.clone())], false),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                (Vec::new(), false)
            } else if let Ok(parsed) = serde_json::from_str::<Value>(trimmed) {
                if parsed.is_object() {
                    (vec![parsed], false)
                } else {
                    (Vec::new(), true)
                }
            } else {
                (Vec::new(), true)
            }
        }
        Some(Value::Array(arr)) => {
            let mut objs = Vec::new();
            for item in arr {
                let (mut item_objs, _) = normalize_acp_raw_input_objects(Some(item));
                objs.append(&mut item_objs);
            }
            (objs, true)
        }
        Some(Value::Null) | None => (Vec::new(), false),
        Some(_) => (Vec::new(), true),
    }
}

/// Characters/sequences rejected unconditionally anywhere in a read-only shell command string,
/// including inside single or double quotes.
pub(super) fn contains_always_forbidden_raw_shell_chars(raw: &str) -> bool {
    if raw
        .bytes()
        .any(|b| b == 0 || b == b'\n' || b == b'\r' || (b < 0x20 && b != b'\t') || b == 0x7f)
    {
        return true;
    }
    if raw.contains("$(") || raw.contains("${") {
        return true;
    }
    raw.bytes().any(|b| matches!(b, b'`' | b'<' | b'>' | b'\\'))
}

pub(super) fn contains_forbidden_raw_shell_chars(raw: &str) -> bool {
    if contains_always_forbidden_raw_shell_chars(raw) {
        return true;
    }
    raw.bytes().any(|b| matches!(b, b';' | b'|' | b'&'))
}
