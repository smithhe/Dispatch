#!/usr/bin/env python3
"""Fail-closed Rust token allowlist guard for verus_keep_ghost attributes.

Lexes every .rs file under the given source root (handling line comments,
nested block comments, normal/byte/C/raw strings, char/byte-char literals,
lifetimes, raw identifiers, and delimiter nesting). Rejects sources that rustc
could read differently, such as non-ASCII code or a shebang, and enforces:

1. `include`, `macro_rules`, `macro`, `verus_keep_ghost_body` and `verus_only` may
   not appear as identifiers anywhere, raw or not. The last two are other cfgs that
   Verus sets.
2. Raw `r#verus_keep_ghost` may not appear anywhere.
3. Every `verus_keep_ghost` identifier must match one of the exact allowlisted
   token sequences:
   - `#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]`
     at brace/paren/bracket depth 0
   - `#[cfg_attr(verus_keep_ghost, <item>, ...)]` at paren/bracket depth 0,
     where each comma-separated item is strictly one of:
       * `verifier::loop_isolation(true)` or `verifier::loop_isolation(false)`
       * `verus_verify`
       * `verus_spec(...)`, where `check_ghost_block` bans functions, other items,
         macro calls and all attributes except triggers
       * `derive(StructuralEq)`
   - `#[cfg(verus_keep_ghost)] use vstd::<use-tree>;`
     at brace/paren/bracket depth 0
   - `#[cfg(verus_keep_ghost)] verus! { ... }`
     at brace/paren/bracket depth 0, containing only top-level spec and proof
     functions. `check_ghost_block` bans the tokens that every other item needs.
4. `path` attributes may not appear anywhere. Like `include`, they could
   introduce unscanned source files.

Inside `verus!` and `verus_spec(...)`, `<name>!(...)` is always rejected as a macro
call, because a macro can share the name of a Verus keyword. To negate an expression
after one, write `requires (!(...))`. Only reserved Rust keywords, as in `if !(...)`,
are exempt.
"""

from __future__ import annotations

import dataclasses
import os
import sys


class GuardError(Exception):
    """Raised when lexing fails or a disallowed cfg token is found."""


@dataclasses.dataclass(frozen=True)
class Token:
    kind: str
    text: str
    line: int
    col: int
    brace_depth: int
    paren_depth: int
    bracket_depth: int


BANNED_IDENTIFIERS = {
    "include", "macro_rules", "macro", "verus_keep_ghost_body", "verus_only",
}
# Every item in ghost code needs one of these, `fn`, `union <name>`,
# `broadcast group` or a macro call.
ITEM_KEYWORDS = {
    "exec", "mod", "impl", "trait", "struct", "enum", "extern", "use", "macro_rules",
    "macro", "assume_specification", "global", "static", "type", "const",
}
# Keywords that an expression can follow. Rust reserves them, so unlike Verus
# keywords these can never name a macro.
EXPRESSION_PREFIXES = {"if", "while", "match", "return", "else", "in", "break"}


def is_ident_start(ch: str) -> bool:
    return ch == "_" or (ch.isascii() and ch.isalpha())


def is_ident_continue(ch: str) -> bool:
    return ch == "_" or (ch.isascii() and ch.isalnum())


def advance_pos(src: str, start: int, end: int, line: int, col: int) -> tuple[int, int]:
    segment = src[start:end]
    newlines = segment.count("\n")
    if newlines:
        line += newlines
        col = len(segment) - segment.rfind("\n")
    else:
        col += end - start
    return line, col


def match_raw_string_prefix(src: str, pos: int) -> tuple[int, int] | None:
    """If a Rust raw/raw-byte/raw-C string starts at pos, return (content_start, hashes)."""
    n = len(src)
    if src.startswith("br", pos) or src.startswith("cr", pos):
        j = pos + 2
    elif src[pos] == "r":
        j = pos + 1
    else:
        return None
    hashes = 0
    while j < n and src[j] == "#":
        hashes += 1
        j += 1
    if j < n and src[j] == '"':
        return j + 1, hashes
    return None


def scan_quoted_string(src: str, quote_pos: int, path: str, line: int, col: int) -> int:
    """Scan a normal/byte/C string from opening quote; return index after closing quote."""
    n = len(src)
    j = quote_pos + 1
    while j < n:
        ch = src[j]
        if ch == "\\":
            if j + 1 >= n:
                raise GuardError(f"{path}:{line}:{col}: unterminated string literal")
            j += 2
            continue
        if ch == '"':
            return j + 1
        j += 1
    raise GuardError(f"{path}:{line}:{col}: unterminated string literal")


def scan_escaped_char(
    src: str, quote_pos: int, path: str, line: int, col: int, *, allow_unicode: bool
) -> int:
    """Scan an escaped char/byte literal starting at quote_pos (next char is '\\')."""
    n = len(src)
    j = quote_pos + 2
    if j >= n:
        raise GuardError(f"{path}:{line}:{col}: unterminated character literal")
    esc = src[j]
    if esc in ("n", "r", "t", "\\", "0", "'", '"'):
        end = j + 1
    elif esc == "x":
        if (
            j + 2 >= n
            or src[j + 1] not in "0123456789abcdefABCDEF"
            or src[j + 2] not in "0123456789abcdefABCDEF"
        ):
            raise GuardError(f"{path}:{line}:{col}: invalid hex escape in character literal")
        end = j + 3
    elif allow_unicode and esc == "u" and j + 1 < n and src[j + 1] == "{":
        k = j + 2
        hex_digits = 0
        while k < n and src[k] != "}":
            if src[k] in "0123456789abcdefABCDEF":
                hex_digits += 1
            elif src[k] != "_":
                raise GuardError(
                    f"{path}:{line}:{col}: invalid unicode escape in character literal"
                )
            k += 1
        if k >= n or src[k] != "}" or hex_digits == 0 or hex_digits > 6:
            raise GuardError(
                f"{path}:{line}:{col}: invalid unicode escape in character literal"
            )
        end = k + 1
    else:
        raise GuardError(f"{path}:{line}:{col}: invalid escape in character literal")

    if end >= n or src[end] != "'":
        raise GuardError(f"{path}:{line}:{col}: unterminated character literal")
    return end + 1


def lex_rust(src: str, path: str) -> tuple[list[Token], dict[int, int]]:
    tokens: list[Token] = []
    match_close: dict[int, int] = {}
    delim_stack: list[tuple[str, int, int, int]] = []
    closing_for = {"{": "}", "(": ")", "[": "]"}

    brace_depth = 0
    paren_depth = 0
    bracket_depth = 0

    n = len(src)
    i = 1 if src.startswith("\ufeff") else 0
    line = 1
    col = 1

    # rustc drops a shebang or frontmatter, so a `/*` there would hide code only here.
    start = src[i:].lstrip()
    if start.startswith("---") or (start.startswith("#!") and not start.startswith("#![")):
        raise GuardError(f"{path}:1:1: shebangs and frontmatter are not supported")

    def emit(kind: str, text: str, tok_line: int, tok_col: int) -> int:
        idx = len(tokens)
        tokens.append(
            Token(kind, text, tok_line, tok_col, brace_depth, paren_depth, bracket_depth)
        )
        return idx

    while i < n:
        ch = src[i]

        # Whitespace
        if ch in " \t\n\r":
            j = i + 1
            while j < n and src[j] in " \t\n\r":
                j += 1
            line, col = advance_pos(src, i, j, line, col)
            i = j
            continue

        # Line comment
        if ch == "/" and i + 1 < n and src[i + 1] == "/":
            nl = src.find("\n", i + 2)
            end = n if nl == -1 else nl
            line, col = advance_pos(src, i, end, line, col)
            i = end
            continue

        # Nested block comment
        if ch == "/" and i + 1 < n and src[i + 1] == "*":
            start_line, start_col = line, col
            depth = 1
            j = i + 2
            while j < n and depth > 0:
                if src[j] == "/" and j + 1 < n and src[j + 1] == "*":
                    depth += 1
                    j += 2
                elif src[j] == "*" and j + 1 < n and src[j + 1] == "/":
                    depth -= 1
                    j += 2
                else:
                    j += 1
            if depth != 0:
                raise GuardError(
                    f"{path}:{start_line}:{start_col}: unterminated block comment"
                )
            line, col = advance_pos(src, i, j, line, col)
            i = j
            continue

        # A literal suffix, which would change how rustc reads a quote after it
        if (
            is_ident_start(ch)
            and tokens
            and tokens[-1].kind in ("STRING", "CHAR")
            and src[i - 1] in "\"'#"
        ):
            raise GuardError(f"{path}:{line}:{col}: literal suffixes are not supported")

        # Raw / raw-byte / raw-C string literals
        raw_str = match_raw_string_prefix(src, i)
        if raw_str is not None:
            content_start, hashes = raw_str
            closing = '"' + ("#" * hashes)
            end = src.find(closing, content_start)
            if end == -1:
                raise GuardError(f"{path}:{line}:{col}: unterminated raw string literal")
            end += len(closing)
            emit("STRING", src[i:end], line, col)
            line, col = advance_pos(src, i, end, line, col)
            i = end
            continue

        # Raw identifiers (r#ident)
        if src.startswith("r#", i) and i + 2 < n and is_ident_start(src[i + 2]):
            j = i + 3
            while j < n and is_ident_continue(src[j]):
                j += 1
            emit("RAW_IDENT", src[i + 2 : j], line, col)
            line, col = advance_pos(src, i, j, line, col)
            i = j
            continue

        # Byte / C string literals
        if src.startswith('b"', i) or src.startswith('c"', i):
            end = scan_quoted_string(src, i + 1, path, line, col)
            emit("STRING", src[i:end], line, col)
            line, col = advance_pos(src, i, end, line, col)
            i = end
            continue

        # Normal string literal
        if ch == '"':
            end = scan_quoted_string(src, i, path, line, col)
            emit("STRING", src[i:end], line, col)
            line, col = advance_pos(src, i, end, line, col)
            i = end
            continue

        # Byte character literal
        if src.startswith("b'", i):
            if i + 2 < n and src[i + 2] == "\\":
                end = scan_escaped_char(
                    src, i + 1, path, line, col, allow_unicode=False
                )
            elif (
                i + 3 < n
                and src[i + 2] not in ("'", "\\", "\n", "\r")
                and src[i + 3] == "'"
            ):
                end = i + 4
            else:
                raise GuardError(
                    f"{path}:{line}:{col}: invalid or unterminated byte character literal"
                )
            emit("CHAR", src[i:end], line, col)
            line, col = advance_pos(src, i, end, line, col)
            i = end
            continue

        # Character literal or lifetime / loop label
        if ch == "'":
            if i + 1 < n and src[i + 1] == "\\":
                end = scan_escaped_char(src, i, path, line, col, allow_unicode=True)
                emit("CHAR", src[i:end], line, col)
            elif (
                i + 2 < n
                and src[i + 1] not in ("'", "\\", "\n", "\r")
                and src[i + 2] == "'"
            ):
                end = i + 3
                emit("CHAR", src[i:end], line, col)
            elif src.startswith("'r#", i) and i + 3 < n and is_ident_start(src[i + 3]):
                j = i + 4
                while j < n and is_ident_continue(src[j]):
                    j += 1
                end = j
                emit("LIFETIME", src[i:end], line, col)
            elif i + 1 < n and is_ident_start(src[i + 1]):
                j = i + 2
                while j < n and is_ident_continue(src[j]):
                    j += 1
                end = j
                emit("LIFETIME", src[i:end], line, col)
            else:
                raise GuardError(
                    f"{path}:{line}:{col}: invalid or unterminated character literal"
                )
            line, col = advance_pos(src, i, end, line, col)
            i = end
            continue

        # Identifiers
        if is_ident_start(ch):
            j = i + 1
            while j < n and is_ident_continue(src[j]):
                j += 1
            emit("IDENT", src[i:j], line, col)
            line, col = advance_pos(src, i, j, line, col)
            i = j
            continue

        # Numbers
        if ch.isascii() and ch.isdigit():
            j = i + 1
            while j < n and (src[j] == "_" or (src[j].isascii() and src[j].isalnum())):
                j += 1
            emit("NUMBER", src[i:j], line, col)
            line, col = advance_pos(src, i, j, line, col)
            i = j
            continue

        # Path separator ::
        if ch == ":" and i + 1 < n and src[i + 1] == ":":
            emit("PUNCT", "::", line, col)
            col += 2
            i += 2
            continue

        # Opening delimiters
        if ch in closing_for:
            idx = emit("PUNCT", ch, line, col)
            delim_stack.append((ch, idx, line, col))
            if ch == "{":
                brace_depth += 1
            elif ch == "(":
                paren_depth += 1
            else:
                bracket_depth += 1
            col += 1
            i += 1
            continue

        # Closing delimiters
        if ch in ("}", ")", "]"):
            if not delim_stack or closing_for[delim_stack[-1][0]] != ch:
                raise GuardError(f"{path}:{line}:{col}: unmatched closing delimiter '{ch}'")
            open_ch, open_idx, _, _ = delim_stack.pop()
            if open_ch == "{":
                brace_depth -= 1
            elif open_ch == "(":
                paren_depth -= 1
            else:
                bracket_depth -= 1
            close_idx = emit("PUNCT", ch, line, col)
            match_close[open_idx] = close_idx
            col += 1
            i += 1
            continue

        # Other single-character punctuation. Code outside of comments and literals must
        # be printable ASCII. Python and Rust disagree on Unicode whitespace and names, and
        # a control character that rustc skips would separate tokens that it reads together.
        if not "!" <= ch <= "~":
            raise GuardError(f"{path}:{line}:{col}: unsupported character U+{ord(ch):04X}")
        emit("PUNCT", ch, line, col)
        col += 1
        i += 1

    if delim_stack:
        open_ch, _, open_line, open_col = delim_stack[-1]
        raise GuardError(
            f"{path}:{open_line}:{open_col}: unclosed delimiter '{open_ch}'"
        )

    return tokens, match_close


def is_tok(tokens: list[Token], idx: int, kind: str, text: str) -> bool:
    return 0 <= idx < len(tokens) and tokens[idx].kind == kind and tokens[idx].text == text


def parse_use_tree(
    tokens: list[Token], pos: int, match_close: dict[int, int]
) -> int | None:
    """Parse a Rust use-tree starting at pos; return next token index or None."""
    n = len(tokens)
    if pos >= n:
        return None
    tok = tokens[pos]
    if tok.kind == "PUNCT" and tok.text == "*":
        return pos + 1
    if tok.kind == "PUNCT" and tok.text == "{":
        close = match_close[pos]
        p = pos + 1
        while p < close:
            p = parse_use_tree(tokens, p, match_close)
            if p is None:
                return None
            if p < close:
                if not is_tok(tokens, p, "PUNCT", ","):
                    return None
                p += 1
        return close + 1
    if tok.kind == "IDENT":
        p = pos + 1
        if is_tok(tokens, p, "PUNCT", "::"):
            return parse_use_tree(tokens, p + 1, match_close)
        if is_tok(tokens, p, "IDENT", "as"):
            if p + 1 < n and tokens[p + 1].kind == "IDENT":
                return p + 2
            return None
        return p
    return None


def is_loop_isolation(tokens: list[Token], p: int) -> bool:
    return (
        is_tok(tokens, p, "IDENT", "verifier")
        and is_tok(tokens, p + 1, "PUNCT", "::")
        and is_tok(tokens, p + 2, "IDENT", "loop_isolation")
        and is_tok(tokens, p + 3, "PUNCT", "(")
        and (is_tok(tokens, p + 4, "IDENT", "true") or is_tok(tokens, p + 4, "IDENT", "false"))
        and is_tok(tokens, p + 5, "PUNCT", ")")
    )


def is_allowed_cfg_attr_items(
    tokens: list[Token], start: int, end: int, match_close: dict[int, int], path: str
) -> bool:
    """Validate comma-separated Verus attribute items inside cfg_attr(verus_keep_ghost, ...).

    Raises GuardError for a `verus_spec(...)` with disallowed contents.
    """
    p = start
    count = 0
    while p < end:
        tok = tokens[p]
        if tok.kind != "IDENT":
            return False

        if is_loop_isolation(tokens, p):
            p += 6
        elif tok.text == "verus_verify":
            p += 1
        elif tok.text == "verus_spec":
            if p + 1 < end and is_tok(tokens, p + 1, "PUNCT", "("):
                close = match_close[p + 1]
                if close >= end:
                    return False
                check_ghost_block(tokens, p + 1, match_close, path)
                p = close + 1
            else:
                return False
        elif tok.text == "derive":
            if p + 1 < end and is_tok(tokens, p + 1, "PUNCT", "("):
                close = match_close[p + 1]
                if close >= end:
                    return False
                inner_len = close - (p + 2)
                if inner_len == 1 and is_tok(tokens, p + 2, "IDENT", "StructuralEq"):
                    p = close + 1
                elif (
                    inner_len == 2
                    and is_tok(tokens, p + 2, "IDENT", "StructuralEq")
                    and is_tok(tokens, p + 3, "PUNCT", ",")
                ):
                    p = close + 1
                else:
                    return False
            else:
                return False
        else:
            return False

        count += 1
        if p < end:
            if not is_tok(tokens, p, "PUNCT", ","):
                return False
            p += 1

    return count > 0


def is_trigger_attribute(tokens: list[Token], i: int, match_close: dict[int, int]) -> bool:
    """Match `#[trigger]`, `#![trigger <terms>]`, `#![auto]` and `#![all_triggers]`."""
    inner = is_tok(tokens, i + 1, "PUNCT", "!")
    name = i + 3 if inner else i + 2
    if not is_tok(tokens, name - 1, "PUNCT", "[") or tokens[name].kind != "IDENT":
        return False
    if inner and tokens[name].text == "trigger":
        return tokens[name + 1].text not in ("]", "::")
    allowed = ("auto", "all_triggers") if inner else ("trigger",)
    return tokens[name].text in allowed and match_close[name - 1] == name + 1


def check_ghost_block(
    tokens: list[Token], opening: int, match_close: dict[int, int], path: str
) -> None:
    """Raise GuardError unless a `verus!` block holds only spec and proof functions.

    Also checks the arguments of `verus_spec(...)`, which cannot hold any functions.
    Each rule looks at adjacent tokens only, without parsing expressions or clauses.
    """
    for i in range(opening + 1, match_close[opening]):
        prev, tok, after = tokens[i - 1 : i + 2]
        name = tok.text
        error = ""
        if name == "#" and not is_trigger_attribute(tokens, i, match_close):
            error = "only trigger attributes are allowed"
        elif tok.kind in ("IDENT", "RAW_IDENT") and after.text == "!":
            delimiter = tokens[i + 2].text
            if delimiter in ("(", "[", "{") and not (
                tok.kind == "IDENT" and name in EXPRESSION_PREFIXES and delimiter == "("
            ):
                error = (
                    f"'{name}!{delimiter}' could call a macro"
                    f" (to negate an expression, write '{name} (!(...))')"
                )
        if tok.kind == "IDENT":
            if name == "fn":
                # A `verus!` block is always at depth 0. `verus_spec(...)` is always inside
                # `#[cfg_attr(...)]`, so no function in it can be at this depth.
                top_level = (tok.brace_depth, tok.paren_depth, tok.bracket_depth) == (1, 0, 0)
                if not top_level or prev.kind != "IDENT" or prev.text not in ("spec", "proof"):
                    error = "only top-level 'spec fn' and 'proof fn' are allowed"
            elif (
                name in ITEM_KEYWORDS
                or (name == "union" and after.kind in ("IDENT", "RAW_IDENT"))
                or (name == "broadcast" and after.text != "proof")
            ):
                error = f"disallowed item keyword '{name}'"
        if error:
            raise GuardError(f"{path}:{tok.line}:{tok.col}: invalid ghost code: {error}")


def is_allowed_verus_keep_ghost(
    tokens: list[Token], i: int, match_close: dict[int, int], path: str
) -> bool:
    """Return True iff tokens[i] ('verus_keep_ghost') matches an allowlisted form.

    Raises GuardError for a `verus!` block or `verus_spec(...)` with disallowed contents.
    """
    n = len(tokens)

    # 1. #![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))] at depth 0
    if (
        i >= 5
        and i + 7 < n
        and is_tok(tokens, i - 5, "PUNCT", "#")
        and tokens[i - 5].brace_depth == 0
        and tokens[i - 5].paren_depth == 0
        and tokens[i - 5].bracket_depth == 0
        and is_tok(tokens, i - 4, "PUNCT", "!")
        and is_tok(tokens, i - 3, "PUNCT", "[")
        and match_close[i - 3] == i + 7
        and is_tok(tokens, i - 2, "IDENT", "cfg_attr")
        and is_tok(tokens, i - 1, "PUNCT", "(")
        and match_close[i - 1] == i + 6
        and is_tok(tokens, i + 1, "PUNCT", ",")
        and is_tok(tokens, i + 2, "IDENT", "feature")
        and is_tok(tokens, i + 3, "PUNCT", "(")
        and match_close[i + 3] == i + 5
        and is_tok(tokens, i + 4, "IDENT", "proc_macro_hygiene")
    ):
        return True

    # 2. #[cfg_attr(verus_keep_ghost, <verus-attrs>)] at paren/bracket depth 0
    if (
        i >= 4
        and is_tok(tokens, i - 4, "PUNCT", "#")
        and tokens[i - 4].paren_depth == 0
        and tokens[i - 4].bracket_depth == 0
        and is_tok(tokens, i - 3, "PUNCT", "[")
        and is_tok(tokens, i - 2, "IDENT", "cfg_attr")
        and is_tok(tokens, i - 1, "PUNCT", "(")
    ):
        close_paren = match_close[i - 1]
        if (
            match_close[i - 3] == close_paren + 1
            and i + 1 < close_paren
            and is_tok(tokens, i + 1, "PUNCT", ",")
            and is_allowed_cfg_attr_items(tokens, i + 2, close_paren, match_close, path)
        ):
            return True

    # 3 & 4. #[cfg(verus_keep_ghost)] followed by `use vstd::<path>;` or `verus! { ... }`
    # strictly at top level (brace/paren/bracket depth 0)
    if (
        i >= 4
        and i + 2 < n
        and is_tok(tokens, i - 4, "PUNCT", "#")
        and tokens[i - 4].brace_depth == 0
        and tokens[i - 4].paren_depth == 0
        and tokens[i - 4].bracket_depth == 0
        and is_tok(tokens, i - 3, "PUNCT", "[")
        and match_close[i - 3] == i + 2
        and is_tok(tokens, i - 2, "IDENT", "cfg")
        and is_tok(tokens, i - 1, "PUNCT", "(")
        and match_close[i - 1] == i + 1
    ):
        after = i + 3
        # 3. #[cfg(verus_keep_ghost)] use vstd::<use-tree>;
        if (
            is_tok(tokens, after, "IDENT", "use")
            and is_tok(tokens, after + 1, "IDENT", "vstd")
            and is_tok(tokens, after + 2, "PUNCT", "::")
        ):
            end_use = parse_use_tree(tokens, after + 3, match_close)
            if end_use is not None and is_tok(tokens, end_use, "PUNCT", ";"):
                return True

        # 4. #[cfg(verus_keep_ghost)] verus! { ... }
        if (
            is_tok(tokens, after, "IDENT", "verus")
            and is_tok(tokens, after + 1, "PUNCT", "!")
            and is_tok(tokens, after + 2, "PUNCT", "{")
        ):
            check_ghost_block(tokens, after + 2, match_close, path)
            return True

    return False


def has_path_attribute(tokens: list[Token], p: int, match_close: dict[int, int]) -> bool:
    """Inspect an attribute, including each attribute argument of nested cfg_attr."""
    if tokens[p].text == "path":
        return is_tok(tokens, p + 1, "PUNCT", "=")
    if tokens[p].text != "cfg_attr" or p + 1 not in match_close:
        return False
    end = match_close[p + 1]
    p += 2
    while p < end:
        if is_tok(tokens, p, "PUNCT", ",") and has_path_attribute(tokens, p + 1, match_close):
            return True
        p = match_close.get(p, p) + 1
    return False


def check_file(path: str) -> list[str]:
    try:
        # Keep a bare `\r`, which ends a line for Python but not for rustc.
        with open(path, encoding="utf-8", newline="") as fh:
            src = fh.read()
    except (OSError, UnicodeDecodeError) as exc:
        return [f"{path}: failed to read file: {exc}"]

    try:
        tokens, match_close = lex_rust(src, path)
    except GuardError as exc:
        return [str(exc)]

    errors: list[str] = []
    for i, tok in enumerate(tokens):
        if tok.text == "#":
            bracket = i + 2 if is_tok(tokens, i + 1, "PUNCT", "!") else i + 1
            if is_tok(tokens, bracket, "PUNCT", "[") and has_path_attribute(
                tokens, bracket + 1, match_close
            ):
                errors.append(f"{path}:{tok.line}:{tok.col}: disallowed 'path' attribute")
        elif tok.kind in ("IDENT", "RAW_IDENT") and tok.text in BANNED_IDENTIFIERS:
            errors.append(f"{path}:{tok.line}:{tok.col}: disallowed identifier '{tok.text}'")
        elif tok.kind == "RAW_IDENT" and tok.text == "verus_keep_ghost":
            errors.append(
                f"{path}:{tok.line}:{tok.col}: disallowed raw identifier 'r#verus_keep_ghost'"
            )
        elif tok.kind == "IDENT" and tok.text == "verus_keep_ghost":
            try:
                allowed = is_allowed_verus_keep_ghost(tokens, i, match_close, path)
            except GuardError as exc:
                errors.append(str(exc))
                continue
            if not allowed:
                errors.append(
                    f"{path}:{tok.line}:{tok.col}: disallowed 'verus_keep_ghost' usage "
                    "(expected allowlisted attributes, vstd imports, or ghost-only verus! blocks)"
                )
    return errors


def iter_rust_files(root: str) -> list[str]:
    if not os.path.isdir(root):
        raise GuardError(f"source directory does not exist: {root}")

    def on_walk_error(exc: OSError) -> None:
        raise GuardError(f"failed to traverse {root}: {exc}") from exc

    rust_files: list[str] = []
    visited_dirs: set[tuple[int, int]] = set()
    for dirpath, dirnames, filenames in os.walk(
        root, followlinks=True, onerror=on_walk_error
    ):
        st = os.stat(dirpath)
        dir_key = (st.st_dev, st.st_ino)
        if dir_key in visited_dirs:
            dirnames.clear()
            continue
        visited_dirs.add(dir_key)
        dirnames.sort()
        for name in sorted(filenames):
            if name.endswith(".rs"):
                rust_files.append(os.path.join(dirpath, name))

    if not rust_files:
        raise GuardError(f"no .rs files found under {root}")
    return rust_files


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(f"Usage: {argv[0]} <rust-src-dir>", file=sys.stderr)
        return 2

    try:
        files = iter_rust_files(argv[1])
    except (GuardError, OSError) as exc:
        print(f"verus cfg guard error: {exc}", file=sys.stderr)
        return 1

    all_errors: list[str] = []
    for path in files:
        all_errors.extend(check_file(path))

    if all_errors:
        for err in all_errors:
            print(err, file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
