//! Low-level token boundary, RFC 7230 `obs-fold`, quote-closing, and enclosing-quote scanners.

pub(super) fn is_token_delimiter(byte: u8) -> bool {
    byte.is_ascii_whitespace()
        || matches!(byte, b'"' | b'\'' | b',' | b';' | b'}' | b')' | b'>' | b'<')
}

pub(super) fn is_valid_token_start(bytes: &[u8], start: usize) -> bool {
    if start == 0 {
        return true;
    }
    let prev = bytes[start - 1];
    if !(prev.is_ascii_alphanumeric() || prev == b'_') {
        return true;
    }
    start >= 2 && bytes[start - 2] == b'\\' && matches!(prev, b'n' | b'r' | b't')
}

pub(super) fn scan_token_len(rest: &[u8]) -> usize {
    let mut len = 0;
    while len < rest.len() {
        let b = rest[len];
        if is_token_delimiter(b) {
            break;
        }
        if b == b'\\' && matches!(rest.get(len + 1), Some(b'n' | b'r' | b't' | b'"' | b'\'')) {
            break;
        }
        len += 1;
    }
    len
}

fn followed_by_obs_fold_after_ws(bytes: &[u8], pos: usize) -> bool {
    let mut cur = pos;
    while cur < bytes.len() {
        if matches!(bytes[cur], b' ' | b'\t') {
            cur += 1;
        } else if bytes[cur..].starts_with(br"\t") {
            cur += 2;
        } else {
            break;
        }
    }
    obs_fold_continuation_len(bytes, cur).is_some()
}

/// Returns `true` when `rest` starts with `"` or `'` and closes that quote on the same physical
/// line with a sequence accepted by `*_QUOTED_RE` (rejecting backslash-escaped literal `\r`/`\n`
/// and empty quotes immediately followed by an `obs-fold` continuation).
pub(super) fn quoted_value_closes_on_same_line(rest: &str) -> bool {
    let bytes = rest.as_bytes();
    let Some(&quote) = bytes.first() else {
        return false;
    };
    if !matches!(quote, b'"' | b'\'') {
        return false;
    }
    let mut i = 1;
    while i < bytes.len() {
        let b = bytes[i];
        if matches!(b, b'\r' | b'\n') {
            return false;
        }
        if b == b'\\' {
            let Some(&next) = bytes.get(i + 1) else {
                return false;
            };
            if matches!(next, b'\r' | b'\n') {
                return false;
            }
            i += 2;
            continue;
        }
        if b == quote {
            return !followed_by_obs_fold_after_ws(bytes, i + 1);
        }
        i += 1;
    }
    false
}

/// Returns `true` when `rest` starts with `\"` (JSON-escaped double quote) and closes that
/// escaped quote on the same physical line using ONLY sequences accepted by
/// `ESCAPED_JSON_VALUE_PATTERN`, and is not followed by an `obs-fold`.
pub(super) fn escaped_quoted_value_closes_on_same_line(rest: &str) -> bool {
    let bytes = rest.as_bytes();
    if !bytes.starts_with(br#"\""#) {
        return false;
    }
    let mut i = 2;
    while i < bytes.len() {
        if bytes[i..].starts_with(br"\\\\") {
            i += 4;
            continue;
        }
        if bytes[i..].starts_with(br"\\\")
            && let Some(&next) = bytes.get(i + 3)
            && !matches!(next, b'\\' | b'\r' | b'\n')
        {
            i += 4;
            continue;
        }
        if bytes[i..].starts_with(br"\\")
            && let Some(&next) = bytes.get(i + 2)
            && !matches!(next, b'"' | b'\\' | b'\r' | b'\n')
        {
            i += 3;
            continue;
        }
        if bytes[i..].starts_with(br#"\""#) {
            return !followed_by_obs_fold_after_ws(bytes, i + 2);
        }
        if bytes[i] == b'\\'
            && let Some(&next) = bytes.get(i + 1)
            && !matches!(next, b'"' | b'\\' | b'\r' | b'\n')
        {
            i += 2;
            continue;
        }
        if !matches!(bytes[i], b'"' | b'\\' | b'\r' | b'\n') {
            i += 1;
            continue;
        }
        return false;
    }
    false
}

pub(super) fn contains_obs_fold(s: &str) -> bool {
    let bytes = s.as_bytes();
    (0..bytes.len()).any(|i| obs_fold_continuation_len(bytes, i).is_some())
}

fn python_string_prefix_len(bytes: &[u8], val: usize) -> Option<usize> {
    let b0 = bytes.get(val)?.to_ascii_lowercase();
    if matches!(b0, b'b' | b'r' | b'f' | b'u') && matches!(bytes.get(val + 1), Some(b'"' | b'\'')) {
        return Some(1);
    }
    if let (Some(&c1), Some(&c2)) = (bytes.get(val + 1), bytes.get(val + 2))
        && matches!(c2, b'"' | b'\'')
    {
        let pair = [b0, c1.to_ascii_lowercase()];
        if matches!(
            pair,
            [b'b', b'r'] | [b'r', b'b'] | [b'f', b'r'] | [b'r', b'f']
        ) {
            return Some(2);
        }
    }
    None
}

fn is_valid_quote_open_boundary(bytes: &[u8], pos: usize, line_start: usize) -> bool {
    if pos == line_start {
        return true;
    }
    let is_delim = |b: u8| matches!(b, b' ' | b'\t' | b'{' | b'[' | b':' | b',' | b'=' | b'(');
    if is_delim(bytes[pos - 1]) {
        return true;
    }
    // Accept 1-char Python string prefixes (`b`, `r`, `f`, `u`, case-insensitive) preceded by a
    // valid container/wrapper delimiter.
    if matches!(
        bytes[pos - 1].to_ascii_lowercase(),
        b'b' | b'r' | b'f' | b'u'
    ) && (pos - 1 == line_start || is_delim(bytes[pos - 2]))
    {
        return true;
    }
    // Accept 2-char Python string prefixes (`br`, `rb`, `fr`, `rf`, case-insensitive) preceded by
    // a valid container/wrapper delimiter.
    if pos >= line_start + 2 {
        let pair = [
            bytes[pos - 2].to_ascii_lowercase(),
            bytes[pos - 1].to_ascii_lowercase(),
        ];
        if matches!(
            pair,
            [b'b', b'r'] | [b'r', b'b'] | [b'f', b'r'] | [b'r', b'f']
        ) && (pos - 2 == line_start || is_delim(bytes[pos - 3]))
        {
            return true;
        }
    }
    false
}

/// Monotonic $O(n)$ tracker for whether a byte offset inside `bytes` sits within an active
/// single- or double-quoted container wrapper on the current physical line (for example
/// `{"h": "X-Api-Key: ..."}` or `{'h': 'X-Api-Key: ...'}`).
///
/// Resets on raw `\r`/`\n` (never letting a trailing `\` swallow `\r`/`\n`), skips backslash
/// escapes (`\\`, `\"`, `\'`) symmetrically both inside and outside quotes, and only opens a
/// wrapper quote on a plausible container/wrapper boundary (via `is_valid_quote_open_boundary`,
/// supporting Python string prefixes while ignoring English apostrophes like `Don't` and stray
/// unit quotes like `5"`).
pub(super) struct EnclosingQuoteTracker<'a> {
    pub(super) bytes: &'a [u8],
    cursor: usize,
    cursor_line_start: usize,
    open_quote: Option<u8>,
    index_line_start: usize,
    index_line_end: usize,
    index_cursor: usize,
    line_closes: Vec<(usize, usize)>,
    line_lookup_idx: usize,
    container_stack: Vec<(usize, u8, usize)>,
}

impl<'a> EnclosingQuoteTracker<'a> {
    pub(super) fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            cursor: 0,
            cursor_line_start: 0,
            open_quote: None,
            index_line_start: 0,
            index_line_end: 0,
            index_cursor: 0,
            line_closes: Vec::new(),
            line_lookup_idx: 0,
            container_stack: Vec::new(),
        }
    }

    pub(super) fn quote_at(&mut self, target: usize) -> Option<u8> {
        let end = target.min(self.bytes.len());
        while self.cursor < end {
            let b = self.bytes[self.cursor];
            if matches!(b, b'\r' | b'\n') {
                self.open_quote = None;
                self.cursor += 1;
                self.cursor_line_start = self.cursor;
                continue;
            }
            if b == b'\\' {
                if self.cursor + 1 < end && !matches!(self.bytes[self.cursor + 1], b'\r' | b'\n') {
                    self.cursor += 2;
                } else {
                    self.cursor += 1;
                }
                continue;
            }
            if let Some(q) = self.open_quote {
                if b == q {
                    self.open_quote = None;
                }
            } else if matches!(b, b'"' | b'\'')
                && is_valid_quote_open_boundary(self.bytes, self.cursor, self.cursor_line_start)
            {
                self.open_quote = Some(b);
            }
            self.cursor += 1;
        }
        self.open_quote
    }

    fn ensure_line_bounds(&mut self, abs_pos: usize) {
        if abs_pos >= self.index_line_start && abs_pos < self.index_line_end {
            return;
        }
        let clamped = abs_pos.min(self.bytes.len());
        let mut line_start = clamped;
        while line_start > 0 && !matches!(self.bytes[line_start - 1], b'\r' | b'\n') {
            line_start -= 1;
        }
        let mut line_end = clamped;
        while line_end < self.bytes.len() && !matches!(self.bytes[line_end], b'\r' | b'\n') {
            line_end += 1;
        }
        self.index_line_start = line_start;
        self.index_line_end = line_end.max(line_start + 1);
        self.index_cursor = line_start;
        self.line_lookup_idx = 0;
        // `Vec::clear` is O(1) (no capacity memset); release oversized buffers between lines.
        if self.line_closes.capacity() > 4096 {
            self.line_closes = Vec::new();
        } else {
            self.line_closes.clear();
        }
        self.container_stack.clear();
    }

    /// Lazily resolves the matching closing offset for the quote (`"`/`'`) or container opener
    /// (`{`/`[`/`(`) at `val` on the current physical line.
    ///
    /// Advances `self.index_cursor` monotonically only until `val` closes, caching any nested
    /// openers encountered along the way in strictly increasing `open_pos` order so:
    /// - short immediate successors stay $O(1)$ in time and memory,
    /// - nested sibling containers share a single $O(\text{line\_len})$ scan, and
    /// - switching lines resets in $O(1)$ without hash-table clearing overhead.
    fn resolve_close_on_line(&mut self, val: usize) -> Option<usize> {
        self.ensure_line_bounds(val);
        if val < self.index_cursor {
            if self.line_lookup_idx < self.line_closes.len()
                && self.line_closes[self.line_lookup_idx].0 <= val
            {
                while self.line_lookup_idx < self.line_closes.len()
                    && self.line_closes[self.line_lookup_idx].0 < val
                {
                    self.line_lookup_idx += 1;
                }
                if let Some(&(o, c)) = self.line_closes.get(self.line_lookup_idx)
                    && o == val
                {
                    return (c != usize::MAX).then_some(c);
                }
            }
            return self
                .line_closes
                .binary_search_by_key(&val, |&(o, _)| o)
                .ok()
                .and_then(|idx| {
                    let c = self.line_closes[idx].1;
                    (c != usize::MAX).then_some(c)
                });
        }

        let line_start = self.index_line_start;
        let line_end = self.index_line_end.min(self.bytes.len());
        if val >= line_end {
            return None;
        }
        self.index_cursor = val;
        self.container_stack.clear();

        let first = self.bytes[val];
        if matches!(first, b'"' | b'\'') {
            let slot = self.line_closes.len();
            self.line_closes.push((val, usize::MAX));
            let mut i = val + 1;
            while i < line_end {
                let b = self.bytes[i];
                if b == b'\\' {
                    if i + 1 < line_end {
                        i += 2;
                        continue;
                    }
                    self.index_cursor = line_end;
                    return None;
                }
                if b == first {
                    self.line_closes[slot].1 = i;
                    self.index_cursor = i + 1;
                    return Some(i);
                }
                i += 1;
            }
            self.index_cursor = line_end;
            return None;
        }

        let root_slot = self.line_closes.len();
        let mut in_quote: Option<(usize, u8)> = None;
        let mut i = val;
        while i < line_end {
            let b = self.bytes[i];
            if let Some((q_slot, q)) = in_quote {
                if b == b'\\' {
                    if i + 1 < line_end {
                        i += 2;
                        continue;
                    }
                    self.container_stack.clear();
                    self.index_cursor = line_end;
                    return None;
                }
                if b == q {
                    self.line_closes[q_slot].1 = i;
                    in_quote = None;
                }
                i += 1;
                continue;
            }
            if b == b'\\' {
                // Outside-quote backslash inside a container is malformed; invalidate open
                // containers so malformed `{...}` cannot falsely close.
                self.container_stack.clear();
                self.index_cursor = (i + 1).min(line_end);
                return None;
            }
            match b {
                b'"' | b'\'' => {
                    if is_valid_quote_open_boundary(self.bytes, i, line_start) {
                        let q_slot = self.line_closes.len();
                        self.line_closes.push((i, usize::MAX));
                        in_quote = Some((q_slot, b));
                    } else {
                        self.container_stack.clear();
                        self.index_cursor = i + 1;
                        return None;
                    }
                }
                b'{' | b'[' | b'(' => {
                    let expected_close = match b {
                        b'{' => b'}',
                        b'[' => b']',
                        _ => b')',
                    };
                    let slot = self.line_closes.len();
                    self.line_closes.push((i, usize::MAX));
                    self.container_stack.push((i, expected_close, slot));
                }
                b'}' | b']' | b')' => {
                    if let Some(&(_, expected, slot)) = self.container_stack.last()
                        && expected == b
                    {
                        self.container_stack.pop();
                        self.line_closes[slot].1 = i;
                        if self.container_stack.is_empty() {
                            self.index_cursor = i + 1;
                            let c = self.line_closes[root_slot].1;
                            return (c != usize::MAX).then_some(c);
                        }
                    } else {
                        self.container_stack.clear();
                        self.index_cursor = i + 1;
                        return None;
                    }
                }
                _ => {}
            }
            i += 1;
        }
        self.container_stack.clear();
        self.index_cursor = line_end;
        None
    }

    fn is_container_item_end(&self, mut pos: usize) -> bool {
        while pos < self.bytes.len() && matches!(self.bytes[pos], b' ' | b'\t') {
            pos += 1;
        }
        pos >= self.bytes.len()
            || matches!(
                self.bytes[pos],
                b':' | b',' | b'}' | b']' | b')' | b'\r' | b'\n'
            )
    }

    /// Returns `true` when `self.bytes[abs_quote_pos]` closes an active enclosing single- or
    /// double-quoted container string on the same physical line (i.e.
    /// `enclosing_quote == Some(self.bytes[abs_quote_pos])`, no raw `\r`/`\n` has been crossed
    /// since the header began, and horizontal whitespace leads to EOF, `}`, `]`, `)`, EOL, or `,`
    /// followed by a valid JSON/Python container successor).
    pub(super) fn is_enclosing_quote_close(
        &mut self,
        enclosing_quote: Option<u8>,
        crossed_raw_newline: bool,
        abs_quote_pos: usize,
    ) -> bool {
        let Some(q) = enclosing_quote else {
            return false;
        };
        if crossed_raw_newline || self.bytes.get(abs_quote_pos) != Some(&q) {
            return false;
        }
        let mut next = abs_quote_pos + 1;
        while next < self.bytes.len() && matches!(self.bytes[next], b' ' | b'\t') {
            next += 1;
        }
        if next >= self.bytes.len()
            || matches!(self.bytes[next], b'}' | b']' | b')' | b'\r' | b'\n')
        {
            return true;
        }
        if self.bytes[next] != b',' {
            return false;
        }
        let mut val = next + 1;
        while val < self.bytes.len() && matches!(self.bytes[val], b' ' | b'\t') {
            val += 1;
        }
        if val >= self.bytes.len() || matches!(self.bytes[val], b'\r' | b'\n') {
            return true;
        }
        match self.bytes[val] {
            b'"' | b'\'' | b'{' | b'[' | b'(' => self
                .resolve_close_on_line(val)
                .is_some_and(|close_pos| self.is_container_item_end(close_pos + 1)),
            b'-' | b'0'..=b'9' => {
                let mut i = val + 1;
                while i < self.bytes.len()
                    && matches!(
                        self.bytes[i],
                        b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-'
                    )
                {
                    i += 1;
                }
                self.is_container_item_end(i)
            }
            _ => {
                if let Some(prefix_len) = python_string_prefix_len(self.bytes, val) {
                    return self
                        .resolve_close_on_line(val + prefix_len)
                        .is_some_and(|close_pos| self.is_container_item_end(close_pos + 1));
                }
                ["true", "false", "null", "True", "False", "None"]
                    .iter()
                    .any(|kw| {
                        self.bytes[val..].starts_with(kw.as_bytes())
                            && self.is_container_item_end(val + kw.len())
                    })
            }
        }
    }
}

/// If `bytes[pos..]` starts with an RFC 7230 `obs-fold` continuation (`\r?\n` or JSON-escaped
/// `\r\n`/`\n` followed by at least one horizontal space/tab), returns the total byte length of
/// the newline plus horizontal whitespace to consume; otherwise returns `None`.
pub(super) fn obs_fold_continuation_len(bytes: &[u8], pos: usize) -> Option<usize> {
    let mut cur = pos;
    if bytes.get(cur) == Some(&b'\r') && bytes.get(cur + 1) == Some(&b'\n') {
        cur += 2;
    } else if bytes.get(cur) == Some(&b'\n') {
        cur += 1;
    } else if bytes[cur..].starts_with(br"\r\n") {
        cur += 4;
    } else if bytes[cur..].starts_with(br"\n") {
        cur += 2;
    } else {
        return None;
    }
    let ws_start = cur;
    while cur < bytes.len() {
        if matches!(bytes[cur], b' ' | b'\t') {
            cur += 1;
        } else if bytes[cur..].starts_with(br"\t") {
            cur += 2;
        } else {
            break;
        }
    }
    (cur > ws_start).then_some(cur - pos)
}

pub(super) fn consume_ows_len(bytes: &[u8], start: usize) -> usize {
    let mut pos = start;
    while pos < bytes.len() {
        if let Some(fold_len) = obs_fold_continuation_len(bytes, pos) {
            pos += fold_len;
        } else if matches!(bytes[pos], b' ' | b'\t') {
            pos += 1;
        } else if bytes[pos..].starts_with(br"\t") {
            pos += 2;
        } else {
            break;
        }
    }
    pos - start
}
