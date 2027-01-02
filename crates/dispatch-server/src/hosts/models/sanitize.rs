//! Shared model discovery limits, text sanitization, auth-error detection, and secret scrubbing.

use std::time::Duration;

use crate::runtime::redact_secrets;
use crate::storage::Redactor;

/// Maximum number of discovered model entries returned for a single agent.
pub const MAX_DISCOVERED_MODELS: usize = 200;
/// Maximum number of `model/list` pagination pages fetched from Codex app-server.
pub const MAX_CODEX_MODEL_PAGES: usize = 5;
/// Hard end-to-end timeout for a single live model discovery request.
pub const MODEL_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum HTTP response size read from Cursor Cloud `/v0/models`.
pub const MAX_MODELS_HTTP_BODY_BYTES: usize = 1024 * 1024;
/// Maximum model ID length accepted from discovery outputs, model policies, and agent config.
pub const MAX_MODEL_ID_LEN: usize = 128;
pub(super) const MAX_MODEL_DISPLAY_NAME_LEN: usize = 200;
pub(super) const MAX_MODEL_DESCRIPTION_LEN: usize = 400;
pub(super) const MAX_MODEL_CAPABILITY_OPTIONS: usize = 16;
pub(super) const MAX_MODEL_OPTION_CHOICES: usize = 32;
pub(super) const MAX_OPTION_ID_LEN: usize = 64;
pub(super) const MAX_OPTION_VALUE_LEN: usize = 64;
pub(super) const MAX_OPTION_LABEL_LEN: usize = 100;
const MAX_ERROR_LEN: usize = 400;

pub(super) fn looks_like_auth_error(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("not logged in")
        || lower.contains("not authenticated")
        || lower.contains("unauthorized")
        || lower.contains("unauthenticated")
        || lower.contains("authentication required")
        || lower.contains("please sign in")
        || lower.contains("please login")
        || lower.contains("invalid api key")
        || lower.contains("401 ")
        || lower.contains("http 401")
}

pub(super) fn is_invisible_format_char(c: char) -> bool {
    matches!(
        c,
        '\u{00AD}'
            | '\u{034F}'
            | '\u{061C}'
            | '\u{180E}'
            | '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{206F}'
            | '\u{FEFF}'
    )
}

pub(super) fn strip_control_and_invisible_chars(input: &str) -> String {
    input
        .chars()
        .filter(|c| !is_invisible_format_char(*c))
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .trim()
        .to_string()
}

pub(super) fn truncate_chars(input: &str, max_chars: usize) -> String {
    if input.chars().count() <= max_chars {
        input.to_string()
    } else {
        let mut s: String = input.chars().take(max_chars.saturating_sub(1)).collect();
        s.push('…');
        s
    }
}

pub(crate) fn sanitize_model_error(raw: &str, secrets: &[&str]) -> String {
    let scrubbed = redact_secrets(raw, secrets);
    let redacted = Redactor::new()
        .redact_str(scrubbed.trim())
        .redacted_str()
        .unwrap_or("model discovery failed")
        .to_string();
    truncate_chars(redacted.trim(), MAX_ERROR_LEN)
}
