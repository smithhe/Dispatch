//! Shared validation bounds and UTF-8 truncation helpers for owner workspace operations.

pub(super) const MAX_SHORT_LABEL_LEN: usize = 128;
pub(super) const MAX_NOTE_LEN: usize = 4096;
pub(super) const MAX_TITLE_LEN: usize = 256;
pub(super) const MAX_AI_CONTEXT_REPOS: usize = 25;
pub(super) const MAX_AI_CONTEXT_BYTES: usize = 8192;
pub(super) const MAX_AI_HISTORY_TURN_LEN: usize = 4096;

pub(super) fn truncate_utf8_bytes(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_string();
    }
    const SUFFIX: &str = "…";
    let budget = max_bytes.saturating_sub(SUFFIX.len());
    let mut end = budget.min(input.len());
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = String::with_capacity(end + SUFFIX.len());
    out.push_str(&input[..end]);
    out.push_str(SUFFIX);
    out
}
