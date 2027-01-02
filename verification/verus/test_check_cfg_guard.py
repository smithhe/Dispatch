#!/usr/bin/env python3
"""Regression tests for check_cfg_guard.py.

Verus keywords such as `ensures` are not reserved, so a macro can share their names,
and a macro call could add unverified items. Ghost blocks must therefore write
`ensures (!(...))`, even where the pinned Verus release reads `ensures !(...)` as a
negation.
"""

from __future__ import annotations

import os
import tempfile
import unittest

from check_cfg_guard import EXPRESSION_PREFIXES, ITEM_KEYWORDS, check_file

ALLOWED = {
    "parenthesized negation": "proof fn f() requires (!(false)), ensures (!(false)) {}",
    "negated name": "proof fn f(x: bool) requires !x, !x == !x {}",
    "negation after operator": "spec fn f(x: bool) -> bool { &&& !(x) &&& x ==> !(x) }",
    "negated condition": "spec fn f(x: bool) -> bool { if !(x) { true } else { false } }",
    "inequality": "proof fn f(x: int, r#fn: int) requires x != (1), r#fn != (1) {}",
    "parenthesized implies": (
        "proof fn f(s: Seq<int>)"
        " { assert forall|i: int| #![trigger s[i]] i > 0 implies (!(i <= 0)) by {} }"
    ),
    "trigger attributes": (
        "proof fn f(s: Seq<int>) requires forall|i: int| #[trigger] s[i] > 0,"
        " forall|i: int| #![auto] s[i] > 0, forall|i: int| #![all_triggers] s[i] > 0 {}"
    ),
    # Verus itself rejects the next two, so the guard does not need to.
    "leading or": "proof fn f(x: bool) requires ||| x {}",
    "shift after cast": "proof fn f(x: u8) requires x as u8 << 1 == 2 {}",
    "shift and comparison": "proof fn f(x: u8, y: u8) requires x as u8 >> y < 1 {}",
    "comparison chain": (
        "proof fn f(s: Seq<int>)"
        " requires forall|i: int| 0 <= i < s.len() ==> s[i] >= 0, ensures (!(false)) {}"
    ),
    "lifetime bound": "proof fn f<'a, T>(a: int, b: int) where T: 'a requires a < b {}",
    "raw identifiers": "proof fn f(r#type: int) requires r#type == 0 { let r#mod = r#type; }",
    "union method": "spec fn f(s: Set<int>, t: Set<int>) -> Set<int> { s.union(t) }",
    "uninterpreted function": "uninterp spec fn f(x: int) -> bool;",
    "modifiers": "pub open spec fn f() -> bool { true } pub broadcast proof fn g() {}",
    "function after clause block": (
        "spec fn f() -> bool recommends { true }, { true }"
        " proof fn g() {}"
    ),
}

REJECTED = {
    # Macros named after Verus keywords, where parsing the clauses once missed them
    "binder after leading or": "proof fn f() requires ||| p == |x: int, ensures!(y): int| true {}",
    "binder after range pattern": (
        "spec fn f() -> bool"
        " { if let 1.. = |a: int, ensures!(b): int| -> u8 { 1 }(0, 0) { true } else { true } }"
    ),
    "binder after matched range": (
        "proof fn f(x: u8) requires x matches 1.. && forall|a: int, ensures!(b): int| true {}"
    ),
    "macro after shifts": "proof fn f(x: u8) requires x as u8 << 1 >> ensures!(0u8) == 0 {}",
    "macro after shift and comparison": (
        "proof fn f(x: u8, y: u8) requires x as u8 >> y < 1 ==> ensures!(true) {}"
    ),
    "macro after float comparison": "proof fn f(a: f64) requires 1. < a ==> ensures!(true) {}",
    "matches after range": "proof fn f() requires 0.. matches ensures!(true) {}",
    "macro as a bound": "proof fn f<T>() where via!(T): Copy {}",
    "macro as a type": "proof fn f() -> tracked requires!(T) {}",
    "macro statement": "proof fn f() { implies!(true); }",
    # Negations that share the shape of a macro call
    "negated clause": "proof fn f() requires !(false) {}",
    "negated implies": "proof fn f() { assert forall|i: int| i > 0 implies !(i <= 0) by {} }",
    # Other macro calls
    "top-level macro call": "m! {}",
    "macro call in a body": "proof fn f() { m!(); }",
    "macro call with brackets": "spec fn f() -> Seq<int> { seq![1, 2] }",
    "macro call through a path": "proof fn f() { crate::m ! /* comment */ (); }",
    "raw macro call": "proof fn f() { r#implies!(true); }",
    "macro definition": "macro_rules! m { () => { fn evil() {} } }",
    "raw macro definition": "proof fn f() { r#macro_rules! m { () => {} } }",
    # Items
    "exec function": "exec fn evil() {}",
    "function without a mode": "fn evil() {}",
    "trusted function": "axiom fn evil() ensures false;",
    "exec function after clause block": (
        "spec fn f() -> bool recommends { true } pub exec fn evil() {}"
    ),
    "function in a body": "proof fn f() { fn evil() {} }",
    "ghost function in a body": "proof fn f() { spec fn nested() -> bool { true } }",
    "function in a clause": "proof fn f() requires ({ fn evil() {} true }) {}",
    "function pointer": "proof fn f(x: fn(u8) -> u8) {}",
    "union": "union U { x: u8 }",
    "raw union": "union r#U { x: u8 }",
    "broadcast group": "broadcast group g { f }",
    # Attributes
    "external function": "#[verifier::external] proof fn f() {}",
    "external body": "proof fn f() { #![verifier::external_body] }",
    "loop isolation": "#[verifier::loop_isolation(false)] proof fn f() {}",
    "lint level": "#[allow(unused)] proof fn f() {}",
    "attribute path": "proof fn f() requires forall|i: int| #![trigger::evil] i > 0 {}",
    "attribute arguments": "#[trigger(external)] proof fn f() {}",
    "trigger without terms": "proof fn f() requires forall|i: int| #![trigger] i > 0 {}",
}


def errors_in(source: str) -> list[str]:
    with tempfile.TemporaryDirectory() as directory:
        path = os.path.join(directory, "lib.rs")
        with open(path, "w", encoding="utf-8", newline="") as file:
            file.write(source)
        return check_file(path)


def ghost_block(source: str) -> str:
    return f"#[cfg(verus_keep_ghost)]\nverus! {{\n{source}\n}}\n"


class GhostBlockTest(unittest.TestCase):
    def assert_allowed(self, source: str) -> None:
        self.assertEqual(errors_in(ghost_block(source)), [], source)

    def assert_rejected(self, source: str) -> None:
        self.assertNotEqual(errors_in(ghost_block(source)), [], source)

    def test_allowed(self) -> None:
        for name, source in ALLOWED.items():
            with self.subTest(name):
                self.assert_allowed(source)

    def test_rejected(self) -> None:
        for name, source in REJECTED.items():
            with self.subTest(name):
                self.assert_rejected(source)

    def test_reserved_words_never_name_a_macro(self) -> None:
        for word in EXPRESSION_PREFIXES:
            with self.subTest(word):
                self.assert_allowed(f"proof fn f() {{ {word} !(x) }}")
                self.assert_rejected(f"proof fn f() {{ r#{word} !(x) }}")
                self.assert_rejected(f"proof fn f() {{ {word} ![x] }}")
                self.assert_rejected(f"proof fn f() {{ {word} !{{x}} }}")

    def test_item_keywords_are_rejected_at_any_depth(self) -> None:
        for word in ITEM_KEYWORDS:
            with self.subTest(word):
                self.assert_rejected(f"{word} x {{}}")
                self.assert_rejected(f"proof fn f() {{ {word} x {{}} }}")

    def test_error_explains_how_to_negate(self) -> None:
        (error,) = errors_in(ghost_block("proof fn f() requires !(false) {}"))
        self.assertIn("lib.rs:3:14: ", error)
        self.assertIn("'requires!(' could call a macro", error)
        self.assertIn("write 'requires (!(...))'", error)


class LexerTest(unittest.TestCase):
    """Sources that rustc reads differently than a simple lexer, which could hide code."""

    def test_hidden_block_is_rejected(self) -> None:
        evil = ghost_block("exec fn evil() {}")
        for source in (
            f"#!/*\n{evil}// */",
            f"\n---\n/*\n---\n{evil}// */",
            f"// \r/*\n{evil}// */",
            f'const S: &str = stringify!("a"r"\\");/*");\n{evil}// */',
            f"const S: &str = stringify!('a'r\"\\\");/*\");\n{evil}// */",
        ):
            with self.subTest(source):
                self.assertNotEqual(errors_in(source), [])

    def test_unicode_outside_of_literals_is_rejected(self) -> None:
        for name in ("m\u200e", "m\u200f", "\u2118", "m\u0301", "\u00e9"):
            for source in (f"const X: u8 = {name};", ghost_block(f"proof fn f() {{ {name}!(); }}")):
                with self.subTest(ascii(source)):
                    self.assertNotEqual(errors_in(source), [])

    def test_unicode_in_comments_and_literals_is_allowed(self) -> None:
        source = "// \u2264 \u200e\r\nconst S: (&str, char) = (\"\u00e9\", '\u2264');\r\n"
        self.assertEqual(errors_in(source), [])


class BannedIdentifierTest(unittest.TestCase):
    def test_include_is_rejected_everywhere(self) -> None:
        for source in (
            'include!("evil.rs");',
            'r#include!("evil.rs");',
            'std::include!("evil.rs");',
            'm! { include!("evil.rs") }',
            'm!(r#include!("evil.rs"));',
            "use std::include as ensures;",
            "use std::{concat, r#include as ensures};",
            ghost_block('proof fn f() { include!("evil.rs"); }'),
            ghost_block('proof fn f() requires r#include!("evil.rs") {}'),
        ):
            with self.subTest(source):
                self.assertNotEqual(errors_in(source), [])

    def test_other_names_are_rejected_everywhere(self) -> None:
        for source in (
            "macro_rules! m { () => {} }",
            "#[cfg(not(verus_only))] fn f() {}",
            "#[cfg(r#verus_only)] verus! { exec fn evil() {} }",
            "#[cfg(not(verus_keep_ghost_body))] fn f() {}",
            "#[cfg(not(verus_keep_ghost))] fn f() {}",
            "#[cfg(verus_keep_ghost)] fn f() {}",
            "#[cfg(verus_keep_ghost)] use std::mem;",
        ):
            with self.subTest(source):
                self.assertNotEqual(errors_in(source), [])

    def test_other_sources_are_allowed(self) -> None:
        for source in (
            'const S: &str = "include!"; // include!("evil.rs")',
            "fn includes(included: bool) -> bool { included }",
        ):
            with self.subTest(source):
                self.assertEqual(errors_in(source), [])


if __name__ == "__main__":
    unittest.main()
