//! Structural closing-delimiter detection for RFC 7230 `obs-fold` continuations.

use super::scanner::obs_fold_continuation_len;

/// Returns `true` if `bytes[..idx]` ends with an odd number of consecutive backslashes (meaning
/// `bytes[idx]` is escaped rather than preceded by an escaped literal backslash).
fn has_odd_preceding_backslashes(bytes: &[u8], idx: usize) -> bool {
    let mut bs = 0usize;
    let mut i = idx;
    while i > 0 && bytes[i - 1] == b'\\' {
        bs += 1;
        i -= 1;
    }
    bs % 2 == 1
}

/// Counts logical leading indentation `(spaces, tabs)` immediately preceding `abs_pos` back to
/// the nearest raw (`\r`/`\n`) or JSON-escaped (`\r\n`/`\n` with odd backslash parity) line
/// boundary (handling both raw `' '`/`'\t'` and JSON-escaped `\t`). Returns `None` if
/// non-whitespace precedes `abs_pos` on its logical line.
fn logical_line_indent_before(bytes: &[u8], abs_pos: usize) -> Option<(usize, usize)> {
    let mut cur = abs_pos.min(bytes.len());
    let mut spaces = 0usize;
    let mut tabs = 0usize;
    while cur > 0 {
        if bytes[cur - 1] == b' ' {
            spaces += 1;
            cur -= 1;
        } else if bytes[cur - 1] == b'\t' {
            tabs += 1;
            cur -= 1;
        } else if cur >= 2
            && bytes[cur - 1] == b't'
            && has_odd_preceding_backslashes(bytes, cur - 1)
        {
            tabs += 1;
            cur -= 2;
        } else {
            break;
        }
    }
    let at_logical_line_start = cur == 0
        || matches!(bytes[cur - 1], b'\r' | b'\n')
        || (cur >= 2
            && matches!(bytes[cur - 1], b'r' | b'n')
            && has_odd_preceding_backslashes(bytes, cur - 1));
    at_logical_line_start.then_some((spaces, tabs))
}

fn is_strictly_dedented(closer: (usize, usize), header: (usize, usize)) -> bool {
    match (closer, header) {
        ((cs, 0), (hs, 0)) => cs < hs,
        ((0, ct), (0, ht)) => ct < ht,
        ((cs, ct), (hs, ht)) => cs.saturating_add(ct.saturating_mul(8)) < hs.saturating_add(ht),
    }
}

fn skip_logical_hws(bytes: &[u8], mut pos: usize) -> usize {
    while pos < bytes.len() {
        if matches!(bytes[pos], b' ' | b'\t') {
            pos += 1;
        } else if bytes[pos..].starts_with(br"\t") {
            pos += 2;
        } else {
            break;
        }
    }
    pos
}

fn is_logical_eol(bytes: &[u8], pos: usize) -> bool {
    pos >= bytes.len()
        || matches!(bytes[pos], b'\r' | b'\n')
        || (bytes[pos] == b'\\' && matches!(bytes.get(pos + 1), Some(b'r' | b'n')))
}

/// Matches a lone closing-delimiter cluster (`}` / `)` / `]` repeated 1+ times, optional `,` or
/// `;`, and horizontal whitespace) up to raw/JSON-escaped EOL or EOF, returning the EOL offset.
fn match_closing_delimiter_line(bytes: &[u8], start: usize) -> Option<usize> {
    if !matches!(bytes.get(start), Some(b'}' | b')' | b']')) {
        return None;
    }
    let mut cur = start + 1;
    while cur < bytes.len() && matches!(bytes[cur], b'}' | b')' | b']') {
        cur += 1;
    }
    if cur < bytes.len() && matches!(bytes[cur], b',' | b';') {
        cur += 1;
    }
    cur = skip_logical_hws(bytes, cur);
    is_logical_eol(bytes, cur).then_some(cur)
}

/// Parses a structured field key (`"..."`, `'...'`, or `[A-Za-z0-9_-]+`) followed by optional
/// horizontal whitespace and `:`, returning the byte offset immediately after `:`.
fn parse_structured_field_colon(bytes: &[u8], start: usize, limit: usize) -> Option<usize> {
    if start >= limit {
        return None;
    }
    let first = bytes[start];
    let mut i = start;
    if matches!(first, b'"' | b'\'') {
        let q = first;
        i += 1;
        let mut closed = false;
        while i < limit {
            let b = bytes[i];
            if matches!(b, b'\r' | b'\n') {
                return None;
            }
            if b == b'\\' {
                if i + 1 >= limit {
                    return None;
                }
                if matches!(bytes[i + 1], b'\r' | b'\n' | b'r' | b'n') {
                    return None;
                }
                i += 2;
                continue;
            }
            if b == q {
                i += 1;
                closed = true;
                break;
            }
            i += 1;
        }
        if !closed {
            return None;
        }
    } else {
        while i < limit && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'-')) {
            i += 1;
        }
        if i == start {
            return None;
        }
    }
    i = skip_logical_hws(bytes, i).min(limit);
    (i < limit && bytes[i] == b':').then_some(i + 1)
}

fn looks_like_structured_field(bytes: &[u8], start: usize) -> bool {
    parse_structured_field_colon(bytes, start, bytes.len()).is_some()
}

enum SiblingOpenerMatch {
    /// Multi-line container opener whose indented body starts with a structured field.
    OpenStructuredField,
    /// Single- or multi-line container that closes at `closer_start` on a logical line ending at
    /// `eol_pos`; callers must keep validating any further folded lines after `eol_pos`.
    ClosedContainer { closer_start: usize, eol_pos: usize },
}

/// Parses an inline value after `:` inside `{key: val}`: a nested structured container, a
/// single-line quoted string, or a single whitespace-free scalar token.
fn parse_inline_field_value(
    bytes: &[u8],
    start: usize,
    limit: usize,
    depth: usize,
) -> Option<usize> {
    let cur = skip_logical_hws(bytes, start).min(limit);
    if cur >= limit {
        return None;
    }
    match bytes[cur] {
        b'{' | b'[' | b'(' => parse_inline_container(bytes, cur, limit, depth + 1),
        b'"' | b'\'' => {
            let q = bytes[cur];
            let mut i = cur + 1;
            while i < limit {
                let b = bytes[i];
                if matches!(b, b'\r' | b'\n') {
                    return None;
                }
                if b == b'\\' {
                    if i + 1 >= limit || matches!(bytes[i + 1], b'\r' | b'\n' | b'r' | b'n') {
                        return None;
                    }
                    i += 2;
                    continue;
                }
                if b == q {
                    return Some(i + 1);
                }
                i += 1;
            }
            None
        }
        _ => {
            let mut i = cur;
            while i < limit
                && !matches!(
                    bytes[i],
                    b' ' | b'\t'
                        | b'\r'
                        | b'\n'
                        | b','
                        | b'{'
                        | b'['
                        | b'('
                        | b'}'
                        | b']'
                        | b')'
                        | b'\\'
                        | b'"'
                        | b'\''
                )
            {
                i += 1;
            }
            (i > cur).then_some(i)
        }
    }
}

/// Recursively validates an inline structured container (`{...}`, `[...]`, `(...)`) on the same
/// logical line, returning the byte offset immediately after its matching closer.
///
/// - Empty containers (`{}`, `[]`, `()`) are accepted.
/// - Non-empty `{...}` must contain comma-separated `field: value` entries.
/// - Non-empty `[...]` / `(...)` must contain comma-separated nested inline containers.
fn parse_inline_container(bytes: &[u8], start: usize, limit: usize, depth: usize) -> Option<usize> {
    const MAX_INLINE_DEPTH: usize = 8;
    if depth >= MAX_INLINE_DEPTH || start >= limit {
        return None;
    }
    let open = bytes[start];
    let expected_close = match open {
        b'{' => b'}',
        b'[' => b']',
        b'(' => b')',
        _ => return None,
    };
    let mut cur = skip_logical_hws(bytes, start + 1).min(limit);
    if cur >= limit {
        return None;
    }
    if bytes[cur] == expected_close {
        return Some(cur + 1);
    }
    loop {
        if open == b'{' {
            let after_colon = parse_structured_field_colon(bytes, cur, limit)?;
            cur = parse_inline_field_value(bytes, after_colon, limit, depth)?;
        } else {
            cur = parse_inline_container(bytes, cur, limit, depth + 1)?;
        }
        cur = skip_logical_hws(bytes, cur).min(limit);
        if cur >= limit {
            return None;
        }
        if bytes[cur] == expected_close {
            return Some(cur + 1);
        }
        if bytes[cur] != b',' {
            return None;
        }
        cur = skip_logical_hws(bytes, cur + 1).min(limit);
        if cur >= limit {
            return None;
        }
        if bytes[cur] == expected_close {
            return Some(cur + 1);
        }
    }
}

/// Validates that an inline container at `start` (`{...}`, `[...]`, `(...)`) is structurally
/// valid and balanced on the same logical line (bounded to 256 bytes / depth 8) and ends with
/// optional closing delimiters / `,` / `;` + horizontal whitespace before logical EOL.
fn match_inline_balanced_container_line(bytes: &[u8], start: usize) -> Option<usize> {
    const MAX_INLINE_SCAN: usize = 256;
    let limit = start.saturating_add(MAX_INLINE_SCAN).min(bytes.len());
    let after_close = parse_inline_container(bytes, start, limit, 0)?;
    match_closing_delimiter_line(bytes, after_close - 1)
}

fn match_sibling_container_opener(
    bytes: &[u8],
    start: usize,
    depth: usize,
) -> Option<SiblingOpenerMatch> {
    if depth >= 4 {
        return None;
    }
    let open = *bytes.get(start)?;
    let expected_close = match open {
        b'{' => b'}',
        b'[' => b']',
        b'(' => b')',
        _ => return None,
    };
    let inner = skip_logical_hws(bytes, start + 1);
    if is_logical_eol(bytes, inner) {
        let mut eol = inner;
        while let Some(fold_len) = obs_fold_continuation_len(bytes, eol) {
            let next_line = eol + fold_len;
            if open == b'{' && looks_like_structured_field(bytes, next_line) {
                return Some(SiblingOpenerMatch::OpenStructuredField);
            }
            if bytes.get(next_line) == Some(&expected_close)
                && let Some(close_eol) = match_closing_delimiter_line(bytes, next_line)
            {
                return Some(SiblingOpenerMatch::ClosedContainer {
                    closer_start: next_line,
                    eol_pos: close_eol,
                });
            }
            if open == b'{' {
                return None;
            }
            match match_sibling_container_opener(bytes, next_line, depth + 1)? {
                SiblingOpenerMatch::OpenStructuredField => {
                    return Some(SiblingOpenerMatch::OpenStructuredField);
                }
                SiblingOpenerMatch::ClosedContainer { eol_pos, .. } => {
                    eol = eol_pos;
                }
            }
        }
        return None;
    }
    match_inline_balanced_container_line(bytes, start).map(|eol_pos| {
        SiblingOpenerMatch::ClosedContainer {
            closer_start: start,
            eol_pos,
        }
    })
}

/// Determines whether a folded continuation line at `after_fold` is a structural closing-delimiter
/// cluster (e.g. pretty-printed Rust `{:#?}` or list-of-containers `},`) rather than an RFC 7230
/// `obs-fold` continuation carrying secret payload bytes.
pub(super) fn is_structural_closing_continuation(
    full_bytes: &[u8],
    rest_bytes: &[u8],
    header_start: usize,
    base_offset: usize,
    after_fold: usize,
) -> bool {
    let Some(mut eol_pos) = match_closing_delimiter_line(rest_bytes, after_fold) else {
        return false;
    };
    let Some(header_indent) = logical_line_indent_before(full_bytes, header_start) else {
        return obs_fold_continuation_len(rest_bytes, eol_pos).is_none();
    };
    let Some(mut cur_closer_indent) =
        logical_line_indent_before(full_bytes, base_offset + after_fold)
    else {
        return false;
    };
    while let Some(next_fold_len) = obs_fold_continuation_len(rest_bytes, eol_pos) {
        if !is_strictly_dedented(cur_closer_indent, header_indent) {
            return false;
        }
        let next_start = eol_pos + next_fold_len;
        if let Some(next_eol) = match_closing_delimiter_line(rest_bytes, next_start) {
            let Some(next_indent) =
                logical_line_indent_before(full_bytes, base_offset + next_start)
            else {
                return false;
            };
            cur_closer_indent = next_indent;
            eol_pos = next_eol;
            continue;
        }
        if looks_like_structured_field(rest_bytes, next_start) {
            return true;
        }
        match match_sibling_container_opener(rest_bytes, next_start, 0) {
            Some(SiblingOpenerMatch::OpenStructuredField) => return true,
            Some(SiblingOpenerMatch::ClosedContainer {
                closer_start,
                eol_pos: next_eol,
            }) => {
                let Some(next_indent) =
                    logical_line_indent_before(full_bytes, base_offset + closer_start)
                else {
                    return false;
                };
                cur_closer_indent = next_indent;
                eol_pos = next_eol;
                continue;
            }
            None => return false,
        }
    }
    true
}
