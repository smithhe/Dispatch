#!/usr/bin/env python3
"""Regression tests for the ghost-block checks in check_cfg_guard.py.

Clause names such as `ensures` are not reserved, so a macro can share them. These
cases record where the pinned Verus release reads `name!(...)` as a negated clause
and where it calls a macro, which could add unverified items.
"""

from __future__ import annotations

import os
import tempfile
import unittest

from check_cfg_guard import check_file

# The signature clauses that Verus accepts after each clause. Others are parse errors.
CLAUSES_AFTER = {
    "requires": ("recommends", "ensures", "returns", "decreases", "opens_invariants"),
    "recommends": ("ensures", "returns", "decreases", "opens_invariants"),
    "ensures": ("returns", "decreases", "opens_invariants"),
    "returns": ("decreases", "opens_invariants"),
    "decreases": ("when", "opens_invariants"),
    "when": ("opens_invariants",),
    "opens_invariants": (),
}

# `lemma` stands for a proof function, and each `Same` path for a trait function.
ALLOWED = {
    "negated first clause": "proof fn f() requires !(false) {}",
    "clause after where comma": "proof fn f<T>() where T: Copy, requires !(false) {}",
    "clause after prover": "proof fn f() by(nonlinear_arith) requires !(false) {}",
    "when after comma": "spec fn f(n: nat) -> nat decreases n, when !(n > 9) { 0 }",
    "via after recommends": "spec fn f() -> bool recommends true via lemma { true }",
    "via after decreases": "spec fn f(n: nat) -> nat decreases n when n > 0 via lemma { 0 }",
    # Verus parses this one but allows `requires` only on proof and exec functions.
    "block before semicolon": (
        "uninterp spec fn f(x: int) -> bool requires if x > 0 { true } else { false };"
    ),
    "comparison chain": (
        "proof fn f(s: Seq<int>)"
        " requires forall|i: int| 0 <= i < s.len() ==> s[i] >= 0, ensures !(false) {}"
    ),
    "turbofish": "proof fn f() requires Seq::<int>::empty().len() == 0, ensures !(false) {}",
    "nested generics": (
        "proof fn f() requires Map::<int, Seq<int>>::empty() =~= Map::<int, Seq<int>>::empty(),"
        " ensures !(false) {}"
    ),
    "qualified path": (
        "proof fn f() requires <int as Same<int, int>>::same(1, 1), ensures !(false) {}"
    ),
    "cast": "proof fn f(x: u8) requires x as int + 1 < 9, x as int <= 8, ensures !(x > 8) {}",
    "shift": "proof fn f(x: u8) requires x << 1u8 == 2u8, ensures !(false) {}",
    "view comparison": "proof fn f(x: u8) requires x@ < 9, ensures !(false) {}",
    "two binders": (
        "proof fn f(p: spec_fn(int, int) -> bool)"
        " requires p == (|x: int, y: int| x < y), exists|x: int, y: int| #[trigger] p(x, y),"
        " ensures !(false) {}"
    ),
    "closure without parameters": (
        "proof fn f(p: spec_fn() -> bool) requires p == || true, p() || p(), ensures !(false) {}"
    ),
    "pattern": (
        "proof fn f(x: Option<int>) requires x matches Some(n) ==> n < 3,"
        " if let Some(n) | Some(n) = x { n < 3 } else { true }, ensures !(false) {}"
    ),
    "variant field": "proof fn f(x: Option<int>) requires x is Some, x->0 < 3, ensures !(false) {}",
    "lifetime bound": "proof fn f<'a, T>(a: int, b: int) where T: 'a requires a < b {}",
    "last lifetime bound": "proof fn f<'a, T>() where T: Copy + 'a requires !(false) {}",
    # Verus needs a trigger to accept this one, as in the next.
    "implies after number": "proof fn f() { assert forall|i: int| i > 0 implies !(i <= 0) by {} }",
    "implies after number with trigger": (
        "proof fn f(s: Seq<int>)"
        " { assert forall|i: int| #[trigger] s[i] == i && i > 0 implies !(i <= 0) by {} }"
    ),
    "implies after index": (
        "proof fn f(s: Seq<bool>) { assert forall|i: int| s[i] implies !(!s[i]) by {} }"
    ),
    "implies after call": (
        "proof fn f(s: Seq<bool>)"
        " { assert forall|i: int| s[i] == s.index(i) implies !(false) by {} }"
    ),
    "implies after word": (
        "proof fn f(p: bool, s: Seq<bool>)"
        " { assert forall|i: int| #[trigger] s[i] && p implies !(!p) by {} }"
    ),
    "raw identifiers": (
        "proof fn f(r#type: int, r#fn: int)"
        " requires r#type == 0, r#fn != 0 { let r#mod = r#type; }"
    ),
}

REJECTED = {
    # Names that Verus does not read as a clause in that position
    "via as a bound": "proof fn f<T>() where via!(T): Copy {}",
    "via as a later bound": "proof fn f<T>() where T: Copy, via!(T): Copy {}",
    "requires as a bound": "proof fn f<T>() where requires!(T): Copy {}",
    "requires as a reference": "proof fn f<'a, T>(x: &'a T) -> &'a requires!(T) { x }",
    "requires after tracked": "proof fn f() -> tracked requires!(T) {}",
    "requires in with": "proof fn f() with x: int, recommends!(y): int {}",
    "negated via": "spec fn f(n: nat) -> nat decreases n via !(lemma) { 0 }",
    "recommends after comma": "proof fn f() requires true, recommends!(true) {}",
    "requires after comma": "proof fn f() requires true, requires!(true) {}",
    "via after requires": "proof fn f() requires true, via!(true) {}",
    "when after requires": "proof fn f() requires true, when!(true) {}",
    "repeated ensures": "proof fn f() ensures true, ensures!(true) {}",
    "ensures after decreases": "spec fn f() -> bool decreases 0nat, ensures!(true) { true }",
    "when after an empty clause": "spec fn f() -> bool decreases via when!(true) { true }",
    "ensures after operator": "proof fn f() requires true && ensures!(true) {}",
    "ensures in generics": "proof fn f() requires g::<int, ensures!(T)>() {}",
    "ensures in a cast": "proof fn f() requires x as Map<int, ensures!(T)> == y {}",
    "ensures in a qualified path": "proof fn f() requires <T as Same<int, ensures!(T)>>::g() {}",
    "ensures in a binder": "proof fn f() requires p == |x: int, ensures!(y): int| true {}",
    "binder after operator word": "proof fn f() requires s hasnt |x: int, ensures!(y): int| true {}",
    "binder after bitwise or": "proof fn f() requires a | b == |x: int, ensures!(y): int| true {}",
    "binder after view": "proof fn f() requires a@ | b == |x: int, ensures!(y): int| true {}",
    "binder after field": "proof fn f() requires w.has | b == |x: int, ensures!(y): int| true {}",
    "binder after pattern": (
        "proof fn f() requires if let | A = x { a } else { b } == |x: int, ensures!(y): int| a {}"
    ),
    "clause in nested block": "proof fn f() requires { true && ensures!(true) }, true {}",
    "implies statement": "proof fn f() { implies!(true); }",
    "implies after statement": "proof fn f() { assert(true); implies!(true); }",
    "implies after block": "proof fn f() { if true {} implies!(true); }",
    "implies after comma": "proof fn f() { g(true, implies!(true)); }",
    "implies after keyword": "proof fn f() { return implies!(true); }",
    "implies after operator word": "proof fn f() { let x = s has implies!(true); }",
    "implies after trigger": (
        "proof fn f() { assert forall|i: int| #![trigger p(i)] implies!(i) by {} }"
    ),
    "raw macro name": "proof fn f() { r#implies!(true); }",
    "raw clause name": "proof fn f() requires true r#ensures!(true) {}",
    # Items
    "exec function after clause block": (
        "spec fn f() -> bool recommends { true } pub exec fn evil() {}"
    ),
    "exec function": "exec fn evil() {}",
    "function without a mode": "fn evil() {}",
    "function in a body": "proof fn f() { fn evil() {} }",
    "function in a clause": "proof fn f() requires ({ fn evil() {} true }) {}",
    "implementation in a body": "proof fn f() { impl T { fn evil() {} } }",
    "import in a body": "proof fn f() { use other::evil; }",
    "top-level macro definition": "macro_rules! m { () => { fn evil() {} } }",
    "macro definition in a body": "proof fn f() { macro_rules! m { () => {} } }",
    "raw macro definition": "proof fn f() { r#macro_rules! m { () => {} } }",
    "top-level macro call": "m! {}",
    "macro call in a body": "proof fn f() { m!(); }",
    # Attributes
    "external function": "#[verifier::external] proof fn f() {}",
    "external body": "proof fn f() { #![verifier::external] }",
    "external body attribute": "proof fn f() { #![verifier::external_body] }",
}


def errors_in(source: str) -> list[str]:
    with tempfile.TemporaryDirectory() as directory:
        path = os.path.join(directory, "lib.rs")
        with open(path, "w", encoding="utf-8") as file:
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

    def test_clause_order(self) -> None:
        for first, allowed in CLAUSES_AFTER.items():
            start = "decreases 0nat when" if first == "when" else first
            for second in CLAUSES_AFTER:
                for separator in (" ", ", "):
                    source = f"proof fn f() {start} x{separator}{second} !(y) {{}}"
                    with self.subTest(source):
                        # Verus reads `recommends` after a comma as an expression.
                        if second in allowed and (second, separator) != ("recommends", ", "):
                            self.assert_allowed(source)
                        else:
                            self.assert_rejected(source)


class IncludeTest(unittest.TestCase):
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

    def test_other_sources_are_allowed(self) -> None:
        for source in (
            'const S: &str = "include!"; // include!("evil.rs")',
            "fn includes(included: bool) -> bool { included }",
        ):
            with self.subTest(source):
                self.assertEqual(errors_in(source), [])


if __name__ == "__main__":
    unittest.main()
