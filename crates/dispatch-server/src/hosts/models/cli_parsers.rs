//! ANSI stripping and human-readable CLI model output parsers for Cursor and Antigravity.

use serde_json::Value;

use crate::hosts::protocol::AgentModelOption;

use super::json_parsers::parse_models_json_value;
use super::normalize::normalize_and_cap_models;
use super::sanitize::MAX_MODEL_ID_LEN;

/// Strips ANSI CSI and OSC escape sequences from CLI output.
pub fn strip_ansi_codes(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == 0x1b && i + 1 < bytes.len() {
            match bytes[i + 1] {
                b'[' => {
                    i += 2;
                    while i < bytes.len() {
                        let b = bytes[i];
                        i += 1;
                        if (0x40..=0x7e).contains(&b) {
                            break;
                        }
                    }
                    continue;
                }
                b']' => {
                    i += 2;
                    while i < bytes.len() {
                        if bytes[i] == 0x07 {
                            i += 1;
                            break;
                        }
                        if bytes[i] == 0x1b && i + 1 < bytes.len() && bytes[i + 1] == b'\\' {
                            i += 2;
                            break;
                        }
                        i += 1;
                    }
                    continue;
                }
                _ => {
                    if bytes[i + 1].is_ascii() {
                        i += 2;
                    } else {
                        i += 1;
                    }
                    continue;
                }
            }
        }
        if let Some(ch) = input[i..].chars().next() {
            out.push(ch);
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    out
}

/// Parses `cursor-agent --list-models` output (JSON or human-readable `id - Name (default)` lines).
pub fn parse_cursor_models_output(stdout: &str, _stderr: &str) -> Vec<AgentModelOption> {
    let clean = strip_ansi_codes(stdout);
    let trimmed = clean.trim();
    if (trimmed.starts_with('{') || trimmed.starts_with('['))
        && let Ok(val) = serde_json::from_str::<Value>(trimmed)
    {
        return parse_models_json_value(&val);
    }
    parse_cli_model_lines(&clean)
}

/// Parses `agy models` output (JSON, `id - Name (default)`, or tabular human-readable lines).
pub fn parse_agy_models_output(stdout: &str, _stderr: &str) -> Vec<AgentModelOption> {
    let clean = strip_ansi_codes(stdout);
    let trimmed = clean.trim();
    if (trimmed.starts_with('{') || trimmed.starts_with('['))
        && let Ok(val) = serde_json::from_str::<Value>(trimmed)
    {
        return parse_models_json_value(&val);
    }
    parse_cli_model_lines(&clean)
}

fn parse_cli_model_lines(clean: &str) -> Vec<AgentModelOption> {
    let mut out = Vec::new();
    for raw_line in clean.lines() {
        let mut line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        // Skip box/table dividers.
        if line
            .chars()
            .all(|c| matches!(c, '-' | '=' | '_' | '─' | '━' | '═' | '+' | '|' | ' '))
        {
            continue;
        }
        let lower = line.to_ascii_lowercase();
        if is_cli_header_or_status_line(&lower) {
            continue;
        }

        // Strip common leading bullet / selection markers (`* `, `• `, `- `, `▸ `, `> `, `✓ `).
        let mut marked_default = false;
        for prefix in ["* ", "• ", "- ", "▸ ", "> ", "✓ ", "✔ "] {
            if let Some(rest) = line.strip_prefix(prefix) {
                if matches!(prefix, "* " | "✓ " | "✔ ") {
                    marked_default = true;
                }
                line = rest.trim_start();
                break;
            }
        }
        if line.is_empty() {
            continue;
        }

        // Check for `(default)` / `(current)` / `[default]` tags anywhere on the line.
        let (line_without_tags, tag_default) = strip_default_tags(line);
        let is_default = marked_default || tag_default;
        let line_clean = line_without_tags.trim();
        if line_clean.is_empty() {
            continue;
        }

        // Pattern 1: `model-id - Display Name` (also supports ` — ` and ` – `).
        if let Some((left, right)) = split_dash_separator(line_clean) {
            let id = left.trim();
            if is_valid_model_slug(id) {
                let display_name = right.trim();
                out.push(AgentModelOption {
                    id: id.to_string(),
                    display_name: if display_name.is_empty() {
                        id.to_string()
                    } else {
                        display_name.to_string()
                    },
                    description: None,
                    is_default,
                    options: Vec::new(),
                });
                continue;
            }
        }

        // Pattern 2: Tab or multi-space column layout (`model-id   Display Name   Description`).
        let cols = split_columns(line_clean);
        if cols.len() >= 2 && is_valid_model_slug(cols[0]) {
            let id = cols[0];
            let display_name = cols[1];
            let description = if cols.len() >= 3 {
                let joined = cols[2..].join(" — ");
                if joined.is_empty() {
                    None
                } else {
                    Some(joined)
                }
            } else {
                None
            };
            out.push(AgentModelOption {
                id: id.to_string(),
                display_name: display_name.to_string(),
                description,
                is_default,
                options: Vec::new(),
            });
            continue;
        }

        // Pattern 3: Single bare model slug on a line (e.g. `gemini-2.5-pro`).
        if !line_clean.contains(char::is_whitespace) && is_valid_model_slug(line_clean) {
            out.push(AgentModelOption {
                id: line_clean.to_string(),
                display_name: line_clean.to_string(),
                description: None,
                is_default,
                options: Vec::new(),
            });
        }
    }
    normalize_and_cap_models(out)
}

fn is_cli_header_or_status_line(lower: &str) -> bool {
    lower.starts_with("available models")
        || lower.starts_with("fetching ")
        || lower.starts_with("loading ")
        || lower.starts_with("connecting ")
        || lower.starts_with("tip:")
        || lower.starts_with("note:")
        || lower.starts_with("usage:")
        || lower.starts_with("use ")
        || lower.starts_with("run ")
        || lower.starts_with("no models")
        || lower.starts_with("error:")
        || lower.starts_with("warning:")
        || lower.starts_with("model ")
        || lower.starts_with("model\t")
        || lower.starts_with("id ")
        || lower.starts_with("id\t")
        || lower == "models:"
        || lower == "models"
}

fn strip_default_tags(input: &str) -> (String, bool) {
    let mut is_default = false;
    let mut current = input.to_string();
    for tag in [
        "(default)",
        "(Default)",
        "(DEFAULT)",
        "[default]",
        "(current)",
        "(Current)",
        "(active)",
        "(default, current)",
        "(current, default)",
    ] {
        if current.contains(tag) {
            if tag.to_ascii_lowercase().contains("default") {
                is_default = true;
            }
            current = current.replace(tag, "");
        }
    }
    (current, is_default)
}

fn split_dash_separator(line: &str) -> Option<(&str, &str)> {
    for sep in [" - ", " — ", " – "] {
        if let Some((l, r)) = line.split_once(sep) {
            return Some((l, r));
        }
    }
    None
}

fn split_columns(line: &str) -> Vec<&str> {
    if line.contains('\t') {
        return line
            .split('\t')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
    }
    // Split on runs of 2 or more ASCII spaces.
    let mut cols = Vec::new();
    let mut start = 0usize;
    let bytes = line.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b' ' && i + 1 < bytes.len() && bytes[i + 1] == b' ' {
            let seg = line[start..i].trim();
            if !seg.is_empty() {
                cols.push(seg);
            }
            while i < bytes.len() && bytes[i] == b' ' {
                i += 1;
            }
            start = i;
        } else {
            i += 1;
        }
    }
    let tail = line[start..].trim();
    if !tail.is_empty() {
        cols.push(tail);
    }
    cols
}

fn is_valid_model_slug(candidate: &str) -> bool {
    if candidate.is_empty() || candidate.len() > MAX_MODEL_ID_LEN {
        return false;
    }
    let mut chars = candidate.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_alphanumeric() {
        return false;
    }
    // Require either a hyphen/dot/slash/underscore/colon OR be a known short slug like `auto`/`o3`/`o4`.
    let has_separator = candidate
        .chars()
        .any(|c| matches!(c, '-' | '.' | '/' | '_' | ':' | '+'));
    let all_allowed = candidate
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '.' | '/' | '_' | ':' | '+'));
    if !all_allowed {
        return false;
    }
    if has_separator {
        return true;
    }
    // Allow short alphanumeric model IDs such as `auto`, `o1`, `o3`, `o4`, `sonnet`, `opus`, `haiku`
    // while avoiding obvious English header/prose words.
    let lower = candidate.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "auto" | "o1" | "o3" | "o4" | "sonnet" | "opus" | "haiku" | "composer" | "default"
    ) || (candidate.len() <= 24 && candidate.chars().any(|c| c.is_ascii_digit()))
}
