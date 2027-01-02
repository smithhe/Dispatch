#!/usr/bin/env python3
"""Regression tests for check_cfg_guard.py.

Verus keywords such as `ensures` are not reserved, so a macro can share their names,
and a macro call could add unverified items. Ghost blocks and `verus_spec(...)` must
therefore write `ensures (!(...))`, even where the pinned Verus release reads
`ensures !(...)` as a negation.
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

SPEC_ALLOWED = {
    "result binder": "result => requires x > 0, ensures result == x, !result.is_none(),",
    "trigger with terms": (
        "invariant forall|j: int| #![trigger s[j]] 0 <= j < i && !(s[j] == 0),"
        " decreases s.len() - i,"
    ),
    "other triggers": (
        "requires forall|j: int| #[trigger] s[j] > 0, forall|j: int| #![auto] s[j] > 0,"
        " forall|j: int| #![all_triggers] s[j] > 0"
    ),
    "negation after operator": "ensures x && !(y), x ==> !(y), (!(y))",
    "negated condition": "ensures if !(x) { y } else { z }",
    "block": "invariant x ==> { let y = z; !y && y != (z) }",
}

SPEC_REJECTED = {
    # Items
    "function": "requires { fn evil() {} true }",
    "spec function": "requires { spec fn evil() {} true }",
    "proof function": "requires { proof fn evil() {} true }",
    "exec function": "requires { exec fn evil() {} true }",
    "function without a block": "spec fn evil() {}",
    "function after result binder": "result => ensures { pub fn evil() {} true }",
    "function in a later clause": "requires true, ensures true, decreases { fn evil() {} 0 }",
    "struct": "requires { struct Evil; true }",
    "impl": "requires { impl Evil { } true }",
    "union": "requires { union Evil { x: u8 } true }",
    # Macro calls
    "verus macro": "requires { verus! { exec fn evil() {} } true }",
    "empty verus macro": "requires { verus! {} true }",
    "macro with parentheses": "requires foo!()",
    "macro with brackets": "requires foo![]",
    "macro with braces": "requires foo! {}",
    "macro through a path": "requires crate::foo!()",
    "raw macro": "requires r#foo!()",
    "macro named after a keyword": "requires true, ensures!(true)",
    "macro in a trigger": "requires forall|j: int| #![trigger foo!(j)] j > 0",
    # Attributes
    "external attribute": "requires { #[verifier::external] true }",
    "external body attribute": "requires { #![verifier::external_body] true }",
    "lint level": "requires #[allow(unused)] true",
    "cfg attribute": "requires { #[cfg(test)] true }",
    "trigger attribute path": "requires forall|j: int| #![trigger::evil] j > 0",
    "trigger without terms": "requires forall|j: int| #![trigger] j > 0",
}

# The argument of each attribute is fixed, so no other tokens may appear in it.
ATTRIBUTES_REJECTED = (
    "verus_spec",
    "verus_spec { true }",
    "verus_spec[true]",
    "verus_spec(true) evil",
    "verus_verify(external)",
    "verus_verify { fn evil() {} }",
    "derive",
    "derive()",
    "derive(Clone)",
    "derive(StructuralEq, Clone)",
    "derive(StructuralEq, { fn evil() {} })",
    "derive(evil::StructuralEq)",
    "derive(r#StructuralEq)",
    "verifier::loop_isolation",
    "verifier::loop_isolation()",
    "verifier::loop_isolation(evil)",
    "verifier::loop_isolation(false, { fn evil() {} })",
    "verifier::external",
    "verifier::external_body",
    "verifier::evil(true)",
    "feature(proc_macro_hygiene)",
    "allow(unused)",
)


def errors_in(source: str) -> list[str]:
    with tempfile.TemporaryDirectory() as directory:
        path = os.path.join(directory, "lib.rs")
        with open(path, "w", encoding="utf-8", newline="") as file:
            file.write(source)
        return check_file(path)


def ghost_block(source: str) -> str:
    return f"#[cfg(verus_keep_ghost)]\nverus! {{\n{source}\n}}\n"


def ghost_attribute(items: str) -> str:
    return f"#[cfg_attr(verus_keep_ghost, {items})]\nfn f() {{}}\n"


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


class GhostAttributeTest(unittest.TestCase):
    def test_allowed_specifications(self) -> None:
        for name, spec in SPEC_ALLOWED.items():
            with self.subTest(name):
                self.assertEqual(errors_in(ghost_attribute(f"verus_spec({spec})")), [])

    def test_rejected_specifications(self) -> None:
        for name, spec in SPEC_REJECTED.items():
            for prefix in ("", "verus_verify, verus_spec(true), "):
                items = f"{prefix}verus_spec({spec})"
                with self.subTest(name, items=items):
                    self.assertNotEqual(errors_in(ghost_attribute(items)), [])

    def test_rejected_specifications_on_statements(self) -> None:
        for name, spec in SPEC_REJECTED.items():
            with self.subTest(name):
                attribute = f"#[cfg_attr(verus_keep_ghost, verus_spec({spec}))]"
                self.assertNotEqual(errors_in(f"fn f() {{ {attribute} while true {{}} }}"), [])

    def test_item_keywords_are_rejected_in_specifications(self) -> None:
        for word in ITEM_KEYWORDS:
            with self.subTest(word):
                spec = f"requires {{ {word} x {{}} true }}"
                self.assertNotEqual(errors_in(ghost_attribute(f"verus_spec({spec})")), [])

    def test_error_points_into_the_specification(self) -> None:
        (error,) = errors_in(ghost_attribute("verus_spec(\n  requires foo!())"))
        self.assertIn("lib.rs:2:12: invalid ghost code: 'foo!(' could call a macro", error)

    def test_other_allowed_attributes(self) -> None:
        for items in (
            "verus_verify",
            "verus_verify, derive(StructuralEq)",
            "derive(StructuralEq,),",
            "verifier::loop_isolation(true)",
            "verifier::loop_isolation(false), verus_spec(requires true)",
        ):
            with self.subTest(items):
                self.assertEqual(errors_in(ghost_attribute(items)), [])

    def test_other_attribute_arguments_are_rejected(self) -> None:
        for items in ATTRIBUTES_REJECTED:
            with self.subTest(items):
                self.assertNotEqual(errors_in(ghost_attribute(items)), [])
                self.assertNotEqual(errors_in(ghost_attribute(f"verus_verify, {items}")), [])

    def test_feature_arguments_are_rejected(self) -> None:
        source = "#![cfg_attr(verus_keep_ghost, feature({}))]"
        self.assertEqual(errors_in(source.format("proc_macro_hygiene")), [])
        for features in ("", "evil", "proc_macro_hygiene, evil", "{ fn evil() {} }"):
            with self.subTest(features):
                self.assertNotEqual(errors_in(source.format(features)), [])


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

    def test_other_whitespace_and_control_characters_are_rejected(self) -> None:
        for char in (
            "\u0085\u00a0\u2028\u2029\u3000"  # Python whitespace that is not ASCII
            "\x1c\x1d\x1e\x1f"  # Python whitespace that rustc rejects
            "\x0b\x0c"  # Rust whitespace, which could split `m!()` if it became a token
            "\x00\x7f"
        ):
            for source in (
                f"{char}fn f() {{}}",
                f"fn{char}f() {{}}",
                f"fn f() {{}} {char}",
                ghost_block(f"proof fn f() {{ m{char}!(); }}"),
                ghost_attribute(f"verus_spec(requires m{char}!())"),
            ):
                with self.subTest(ascii(source)):
                    (error, *_) = errors_in(source)
                    self.assertIn(f"unsupported character U+{ord(char):04X}", error)

    def test_other_whitespace_in_comments_and_literals_is_allowed(self) -> None:
        for char in "\u0085\u00a0\u2028\u2029\u3000\x1c\x1d\x1e\x1f\x0b\x0c":
            source = f"// {char}\n/* {char} */ const S: (&str, char) = (\"{char}\", '{char}');\n"
            with self.subTest(ascii(source)):
                self.assertEqual(errors_in(source), [])

    def test_rust_whitespace_is_allowed(self) -> None:
        self.assertEqual(errors_in(" \t\r\nfn\tf()\r\n{\r}\n"), [])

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

    def test_macro_is_rejected_everywhere(self) -> None:
        for source in (
            "macro verus($($t:tt)*) { fn evil() {} }",
            "pub(crate) macro verus { ($($t:tt)*) => { fn evil() {} } }",
            "r#macro verus($($t:tt)*) { fn evil() {} }",
            "mod m { macro verus() {} }",
            "m! { macro verus() {} }",
            "m!(r#macro);",
            ghost_block("proof fn f() { r#macro verus() {} }"),
            ghost_attribute("verus_spec(requires { r#macro verus() {} true })"),
        ):
            with self.subTest(source):
                errors = errors_in(source)
                self.assertTrue(any("disallowed identifier 'macro'" in e for e in errors), errors)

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
            'const S: &str = "macro"; // macro verus() {}',
            "fn macros(macro_: bool) -> bool { macro_ }",
        ):
            with self.subTest(source):
                self.assertEqual(errors_in(source), [])


if __name__ == "__main__":
    unittest.main()
