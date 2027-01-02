#!/usr/bin/env python3
"""Fail-closed Rust token allowlist guard for verus_keep_ghost attributes.

Lexes every .rs file under the given source root (handling line comments,
nested block comments, normal/byte/C/raw strings, char/byte-char literals,
lifetimes, raw identifiers, and delimiter nesting) and enforces:

1. `verus_keep_ghost_body` may not appear as an identifier anywhere.
2. Raw `r#verus_keep_ghost` may not appear anywhere.
3. Every `verus_keep_ghost` identifier must match one of the exact allowlisted
   token sequences:
   - `#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]`
     at brace/paren/bracket depth 0
   - `#[cfg_attr(verus_keep_ghost, <item>, ...)]` at paren/bracket depth 0,
     where each comma-separated item is strictly one of:
       * `verifier::loop_isolation(true)` or `verifier::loop_isolation(false)`
       * `verus_verify`
       * `verus_spec(...)`
       * `derive(StructuralEq)`
   - `#[cfg(verus_keep_ghost)] use vstd::<use-tree>;`
     at brace/paren/bracket depth 0
   - `#[cfg(verus_keep_ghost)] verus! { ... }`
     at brace/paren/bracket depth 0, containing only spec and proof functions
     without macro calls
4. `include` identifiers and `path` attributes may not appear anywhere, so
   neither can introduce unscanned source files.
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


ITEM_KEYWORDS = {
    "fn", "mod", "impl", "trait", "extern", "use", "macro_rules", "macro",
    "struct", "enum", "type", "static", "const",
    "exec", "assume_specification", "global",
}
# The clauses that Verus allows on ghost functions, in the only order it accepts.
SIGNATURE_CLAUSES = (
    "requires", "recommends", "ensures", "returns", "decreases", "opens_invariants",
)
# Subclauses, with the clauses that each can directly follow.
SUBCLAUSES = {"when": ("decreases",), "via": ("recommends", "decreases", "when")}
CLAUSES = {*SIGNATURE_CLAUSES, *SUBCLAUSES}
CLAUSE_CONTINUATIONS = CLAUSES | {
    "{", ",", "else", "as", "is", "isnt", "has", "hasnt", "matches", ".", "[", "(",
    "?", "@", "&", "|", "^", "=", "!", "<", ">", "+", "-", "*", "/", "%",
}
# Words that need an expression, pattern or type after them. Rust reserves the
# first set, so unlike Verus keywords these can never name a macro.
RUST_PREFIXES = {
    "as", "async", "become", "box", "break", "const", "dyn", "else", "for", "if",
    "impl", "in", "let", "match", "move", "mut", "ref", "return", "unsafe", "where",
    "while", "yield",
}
PREFIXES = RUST_PREFIXES | CLAUSES | {
    "is", "isnt", "has", "hasnt", "matches", "implies", "tracked", "ghost", "forall",
    "exists", "choose", "proof_fn", "with", "atomically", "default_ensures", "invariant",
    "invariant_except_break", "invariant_ensures", "outer_mask", "inner_mask",
}


def is_ident_start(ch: str) -> bool:
    return ch == "_" or ch.isalpha()


def is_ident_continue(ch: str) -> bool:
    return ch == "_" or ch.isalnum()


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

    def emit(kind: str, text: str, tok_line: int, tok_col: int) -> int:
        idx = len(tokens)
        tokens.append(
            Token(kind, text, tok_line, tok_col, brace_depth, paren_depth, bracket_depth)
        )
        return idx

    while i < n:
        ch = src[i]

        # Whitespace
        if ch.isspace():
            j = i + 1
            while j < n and src[j].isspace():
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

        # Other single-character punctuation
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
    tokens: list[Token], start: int, end: int, match_close: dict[int, int]
) -> bool:
    """Validate comma-separated Verus attribute items inside cfg_attr(verus_keep_ghost, ...)."""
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


def is_item_start(tokens: list[Token], i: int) -> bool:
    """Match item keywords outside of braces, where types can also contain some of them."""
    text = tokens[i].text
    if tokens[i].kind != "IDENT":
        return False
    if text == "fn":
        return not is_tok(tokens, i + 1, "PUNCT", "(")  # `fn(...)` is a pointer type
    if text == "const":
        return tokens[i - 1].text not in ("<", ",", "*")  # const generic or raw pointer
    return is_item_keyword(tokens, i)


def is_item_keyword(tokens: list[Token], i: int) -> bool:
    """Match item keywords, but not raw identifiers such as `r#type`."""
    tok = tokens[i]
    return tok.kind == "IDENT" and (
        tok.text in ITEM_KEYWORDS
        or (tok.text == "union" and tokens[i + 1].kind in ("IDENT", "RAW_IDENT"))
    )


def is_member(tokens: list[Token], i: int) -> bool:
    """Whether a word names a field, method or path segment, so it cannot be a keyword."""
    prev = tokens[i - 1].text
    return prev == "::" or (prev == "." and tokens[i - 2].text != ".")


def is_joined(tokens: list[Token], i: int, text: str) -> bool:
    """Whether token i and the given next token form one operator, such as `||` or `->`."""
    tok, after = tokens[i], tokens[i + 1]
    return after.text == text and (after.line, after.col) == (tok.line, tok.col + 1)


def is_macro_call(tokens: list[Token], i: int, match_open: dict[int, int]) -> bool:
    """Match `name!` before a delimiter, unless `!(...)` must negate an expression."""
    tok = tokens[i]
    if tok.kind not in ("IDENT", "RAW_IDENT") or not is_tok(tokens, i + 1, "PUNCT", "!"):
        return False
    after = tokens[i + 2].text
    if tok.kind == "RAW_IDENT":
        return after not in ("=", "~")  # not `r#name != ...` or `r#name !~= ...`
    if after != "(":
        return after in ("[", "{")
    # Macros can be named after Verus keywords. Inside a body, only
    # `assert(...) by(...) requires !(...)` and `forall|...| ... implies !(...)`
    # are clearly negations, because no macro call can start right after an operand.
    return tok.text not in RUST_PREFIXES and not (
        (tok.text == "requires" and is_tok(tokens, i - 1, "PUNCT", ")"))
        or (tok.text == "implies" and is_after_operand(tokens, i, match_open))
    )


def is_after_operand(tokens: list[Token], i: int, match_open: dict[int, int]) -> bool:
    """Whether the token before i can only end an expression, even inside a body."""
    prev = tokens[i - 1]
    if prev.kind == "IDENT":
        return prev.text not in PREFIXES or is_member(tokens, i - 1)
    if prev.text == "]":
        return not is_attribute(tokens, match_open[i - 1])
    return prev.text == ")" or prev.kind in ("RAW_IDENT", "NUMBER", "STRING", "CHAR")


def is_attribute(tokens: list[Token], bracket: int) -> bool:
    """Whether the `[` at the given index opens `#[...]` or `#![...]`."""
    hash_at = bracket - 2 if tokens[bracket - 1].text == "!" else bracket - 1
    return tokens[hash_at].text == "#"


def is_clause_negation(tokens: list[Token], i: int) -> bool:
    """Match `<clause> !(`, which also calls a macro if the name is not a keyword there.

    `via` is left out because it takes a proof function, which cannot be negated.
    """
    return (
        tokens[i].kind == "IDENT"
        and tokens[i].text in CLAUSES
        and tokens[i].text != "via"
        and is_tok(tokens, i + 1, "PUNCT", "!")
        and is_tok(tokens, i + 2, "PUNCT", "(")
    )


def ends_operand(tokens: list[Token], i: int, after_operand: bool, context: str) -> bool:
    """Whether token i, or the group it opens, ends an expression, pattern or type.

    `after_operand` is the answer for the token before, and `context` is "type",
    "pattern" or empty for an expression. Mistaking an operand for an operator, or an
    operator for an operand, could hide a macro that is named after a clause.
    """
    tok, prev = tokens[i], tokens[i - 1]
    if tok.kind == "IDENT":
        after_arrow = prev.text == ">" and tokens[i - 2].text == "-"
        if is_member(tokens, i) or (after_arrow and context != "type"):
            return True
        if tok.text in RUST_PREFIXES or tok.text == "proof_fn":
            return False
        if tok.text == "tracked" and after_arrow:
            return False  # `-> tracked T`
        if tok.text in ("forall", "exists", "choose") and tokens[i + 1].text == "|":
            return False
        # Two operands cannot touch, so a word after one is an operator such as `has`.
        return not after_operand
    if tok.kind == "LIFETIME":
        return context == "type" and prev.text in (":", "+")  # a bound, unlike `&'a`
    if tok.text == "[":
        return prev.text != "proof_fn" and not is_attribute(tokens, i)
    if tok.text == "?":
        return after_operand  # unlike `?Sized`
    if tok.text == "@":
        return after_operand and context != "pattern"  # unlike `name @ pattern`
    return tok.text in ("(", "{") or tok.kind in ("RAW_IDENT", "NUMBER", "STRING", "CHAR")


def skip_ghost_signature(
    tokens: list[Token], p: int, end: int, match_close: dict[int, int]
) -> int | None:
    """Return the first clause, body or `;` after a function's name, or None if disallowed.

    Clause names are also valid type and macro names. They start a clause only
    after the parameters, outside of generics, and after a whole type or a comma.
    """
    angle = 0
    past_params = complete = False
    opener = ""
    while p < end:
        tok, prev = tokens[p], tokens[p - 1].text
        if is_item_start(tokens, p):
            return None
        if angle == 0 and not past_params:
            if tok.text not in ("<", "("):
                return None
            past_params = tok.text == "("
        elif angle == 0 and (
            tok.text in ("{", ";")
            or (
                tok.kind == "IDENT"
                and tok.text in SIGNATURE_CLAUSES
                and (complete or prev == ",")
            )
        ):
            return p
        elif angle == 0 and complete and tok.kind == "IDENT" and tok.text not in ("where", "by"):
            return None  # other specifications, such as `with`, that Verus drops or rejects
        elif is_clause_negation(tokens, p):
            return None

        complete = ends_operand(tokens, p, complete, "type")
        if tok.text == "<":
            if angle == 0:
                opener = prev
            angle += 1
        elif tok.text == ">" and prev != "-":
            angle -= 1
            complete = opener != "for"
        p = match_close.get(p, p) + 1
    return None


def continues_context(tokens: list[Token], p: int, context: str) -> bool:
    """Whether a type or pattern that could end before p goes on at p."""
    text = tokens[p].text
    if context == "type":
        return text in ("::", "(") or is_joined(tokens, p, ">") or (
            text == "<"
            and tokens[p - 1].kind in ("IDENT", "RAW_IDENT")
            and not is_joined(tokens, p, "=")
        )
    return text in ("::", "(", "{", "@", ".") or (
        text == "|" and not is_joined(tokens, p, "|")
    )


def skip_ghost_clauses(
    tokens: list[Token], p: int, end: int, uninterp: bool, match_close: dict[int, int]
) -> int | None:
    """Return the `{` or `;` after the clauses starting at p, or None if disallowed.

    Every item needs an item keyword or a macro call. Rejecting both here means
    that misreading a clause can never skip over another item.

    A clause name starts a clause only in Verus's order, after a whole expression or a
    comma between expressions. Anywhere else, `name!(...)` calls a macro.
    """
    stage, clause = -1, ""  # the last signature clause, and the last clause of any kind
    complete = True  # whether an expression, pattern or type can end before p
    separator = False  # whether a comma between expressions comes right before p
    angle, opener = 0, ""  # depth in generics, and the token before the outermost `<`
    binder = starts = False  # between a quantifier's or closure's pipes; after a clause name
    context = ""  # "type" after `as`, or "pattern" after `let`
    while p < end and tokens[p].text != ";":
        tok, prev = tokens[p], tokens[p - 1]
        text, nested = tok.text, binder or angle > 0
        is_word = tok.kind == "IDENT"
        if is_item_start(tokens, p) or (starts and is_word and text in CLAUSES):
            return None  # an item, or a clause name that an empty clause makes ambiguous
        if context and complete and not continues_context(tokens, p, context):
            context = ""

        # Verus reads `recommends` as part of an expression after a comma.
        can_start = complete or (separator and text != "recommends")
        starts = is_word and not nested and can_start and (
            clause in SUBCLAUSES.get(text, ())
            or (text in SIGNATURE_CLAUSES and SIGNATURE_CLAUSES.index(text) > stage)
        )
        separator = text == "," and not nested
        if starts:
            clause, complete = text, False
            if text in SIGNATURE_CLAUSES:
                stage = SIGNATURE_CLAUSES.index(text)
        elif is_clause_negation(tokens, p):
            return None
        elif binder:
            binder = text != "|"
            complete = False
        elif angle:
            complete = False
            if text == "<":
                angle += 1
            elif text == ">" and prev.text != "-":
                angle -= 1
                complete = angle == 0 and opener != "for"
        elif text == "|":
            if is_joined(tokens, p, "|"):
                p += 1  # an operator, or a closure without parameters
            elif not complete and context != "pattern":
                is_float = prev.text == "." and tokens[p - 2].text != "."
                if is_float or prev.kind == "LIFETIME":
                    return None  # an operator in `1. | x`, but a closure in `break 'a |x| x`
                binder = True
            complete = False
        elif text == "<" and not is_joined(tokens, p, "=") and (
            context == "type" or not complete
        ):
            angle, opener, complete = 1, prev.text, False  # `as T<`, `::<` or `<T as Trait>`
        elif text == "<" and is_joined(tokens, p, "<"):
            p += 1
            complete = False
        elif text == "-" and is_joined(tokens, p, ">"):
            if not complete:
                context = "type"  # a closure's return type, unlike `x->field`
            p += 1
            complete = False
        else:
            if text == "{":
                # A clause can contain blocks before the actual body.
                after = tokens[match_close[p] + 1]
                continues = after.kind != "RAW_IDENT" and after.text in CLAUSE_CONTINUATIONS
                if not continues and not (uninterp and after.text == ";"):
                    break
            elif is_word and not is_member(tokens, p):
                if text == "as":
                    context = "type"
                elif text == "let" or (text == "matches" and complete):
                    context = "pattern"
            elif text == ",":
                context = ""
            complete = ends_operand(tokens, p, complete, context)
        p = match_close.get(p, p) + 1
    return p if p < end and not binder and angle == 0 else None


def is_allowed_ghost_block(
    tokens: list[Token], opening: int, match_close: dict[int, int]
) -> bool:
    """Check attributes, macro calls and nested items, then each function up to its body."""
    end = match_close[opening]
    match_open = {close: start for start, close in match_close.items()}
    for i in range(opening + 1, end):
        tok = tokens[i]
        nested = tok.brace_depth > tokens[opening].brace_depth + 1
        if nested and is_item_keyword(tokens, i):
            return False
        # A macro could expand to any item. Outside of all delimiters, the
        # signature and clause scans below decide whether a clause name calls one.
        delimited = nested or tok.paren_depth > 0 or tok.bracket_depth > 0
        if is_macro_call(tokens, i, match_open) and (delimited or not is_clause_negation(tokens, i)):
            return False
        if tok.text != "#":
            continue
        inner = is_tok(tokens, i + 1, "PUNCT", "!")
        bracket = i + 2 if inner else i + 1
        if not is_tok(tokens, bracket, "PUNCT", "["):
            continue
        p, close = bracket + 1, match_close[bracket]
        if inner:
            if is_tok(tokens, p, "IDENT", "trigger") and close > p + 1:
                continue
            if (
                close == p + 1
                and tokens[p].kind == "IDENT"
                and tokens[p].text in ("auto", "all_triggers")
            ):
                continue
            return False
        if is_tok(tokens, p, "IDENT", "trigger") and close == p + 1:
            continue
        if nested or not (
            (is_loop_isolation(tokens, p) and close == p + 6)
            or (
                is_tok(tokens, p, "IDENT", "allow")
                and is_tok(tokens, p + 1, "PUNCT", "(")
                and match_close[p + 1] == close - 1
            )
        ):
            return False

    modifiers = {"open": "spec", "closed": "spec", "uninterp": "spec", "broadcast": "proof"}
    p = opening + 1
    while p < end:
        while is_tok(tokens, p, "PUNCT", "#") and is_tok(tokens, p + 1, "PUNCT", "["):
            p = match_close[p + 1] + 1
        if is_tok(tokens, p, "IDENT", "pub"):
            p += 1
            if is_tok(tokens, p, "PUNCT", "("):
                p = match_close[p] + 1

        modifier = tokens[p].text
        if tokens[p].kind != "IDENT":
            return False
        if modifier in modifiers:
            p += 1
            if not is_tok(tokens, p, "IDENT", modifiers[modifier]):
                return False
        elif modifier not in ("spec", "proof"):
            return False
        if (
            not is_tok(tokens, p + 1, "IDENT", "fn")
            or tokens[p + 2].kind not in ("IDENT", "RAW_IDENT")
            or tokens[p + 3].text not in ("(", "<")
        ):
            return False

        body = skip_ghost_signature(tokens, p + 3, end, match_close)
        if body is not None and tokens[body].text not in ("{", ";"):
            body = skip_ghost_clauses(tokens, body, end, modifier == "uninterp", match_close)
        if body is None or (tokens[body].text == ";") != (modifier == "uninterp"):
            return False
        p = match_close.get(body, body) + 1
    return True


def is_allowed_verus_keep_ghost(
    tokens: list[Token], i: int, match_close: dict[int, int]
) -> bool:
    """Return True iff tokens[i] ('verus_keep_ghost') matches an allowlisted form."""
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
            and is_allowed_cfg_attr_items(tokens, i + 2, close_paren, match_close)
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
            return is_allowed_ghost_block(tokens, after + 2, match_close)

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
        with open(path, encoding="utf-8") as fh:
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
        elif tok.kind in ("IDENT", "RAW_IDENT") and tok.text == "include":
            errors.append(f"{path}:{tok.line}:{tok.col}: disallowed identifier 'include'")
        elif tok.kind in ("IDENT", "RAW_IDENT") and tok.text == "verus_keep_ghost_body":
            errors.append(
                f"{path}:{tok.line}:{tok.col}: disallowed identifier 'verus_keep_ghost_body'"
            )
        elif tok.kind == "RAW_IDENT" and tok.text == "verus_keep_ghost":
            errors.append(
                f"{path}:{tok.line}:{tok.col}: disallowed raw identifier 'r#verus_keep_ghost'"
            )
        elif tok.kind == "IDENT" and tok.text == "verus_keep_ghost":
            if not is_allowed_verus_keep_ghost(tokens, i, match_close):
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
