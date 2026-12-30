import { describe, expect, it } from "vitest";
import { formatDecisionPacket } from "./decisionPacket";

describe("formatDecisionPacket", () => {
  it("puts inline numbered items on their own lines", () => {
    expect(
      formatDecisionPacket(
        "Please confirm: 1. Scope: all regions. 2. Budget: net? 3) Migration.",
      ),
    ).toBe(
      "Please confirm:\n\n1. Scope: all regions.\n2. Budget: net?\n3) Migration.",
    );
    expect(formatDecisionPacket("1. Scope. 2. Budget.\nThanks")).toBe(
      "1. Scope.\n2. Budget.\n\nThanks",
    );
  });

  it("splits a lead-in from a list that continues on the next line", () => {
    expect(formatDecisionPacket("Please confirm: 1. Scope\n2. Budget")).toBe(
      "Please confirm:\n\n1. Scope\n2. Budget",
    );
  });

  it.each([
    "Finish step 1. Then start step 2. Then stop.",
    "Upgrade from 1.2 to 2.0. It takes 3 minutes.",
    "Only one item: 1. Scope.",
    "Out of order: 2. Budget. 1. Scope.",
    "1. Scope.\n2. Budget.",
    "- Nested: 1. Scope. 2. Budget.",
    "Run `a: 1. b. 2. c` now.",
    "Run ``a: 1. b ` c. 2. d`` now.",
    "Run ``a: 1. b. 2. c`` now.",
    "Run ``1. a. 2. b`` now.",
    "Run ```a: 1. b `` c. 2. d``` now.",
    "Run `a: 1. b. 2. c\nand more` now.",
    "[Checklist: 1. Scope. 2. Budget](https://example.com)",
    "See ![Plan: 1. Scope. 2. Budget](https://example.com/a_(b).png).",
    "See [`]` list: 1. Scope. 2. [Budget]](https://example.com) first.",
    '[Plan](https://example.com "Steps :) 1. Scope. 2. Budget.")',
    '[Plan](https://example.com "A \\"quoted :) 1. Scope. 2. Budget.\\" title")',
    "[Plan](https://example.com 'It\\'s :) 1. Scope. 2. Budget.')",
    "[Checklist: 1. Scope. 2. Budget][plan]",
    "[Checklist: 1. Scope. 2. Budget]\n\n[Checklist: 1. Scope. 2. Budget]: https://example.com",
    "[Checklist: 1. Scope. 2. Budget][]",
    "[1. Scope. 2. Budget]: https://example.com",
    '   [plan]: <https://example.com>\n  "Steps: 1. Scope. 2. Budget."',
    "`1. foo 2. bar\nbaz`",
    "``1. foo 2. bar\nbaz``",
    "Confirm: 1. Scope. 2. Run `foo\n3. bar`",
    "Confirm: 1. Run `foo\n2. bar`",
    "```\nlog: 1. a. 2. b.\n```",
  ])("leaves %j unchanged", (text) => {
    expect(formatDecisionPacket(text)).toBe(text);
  });

  it("still splits around links and code spans", () => {
    expect(
      formatDecisionPacket(
        "See [notes: 1. x. 2. y](https://example.com) 1. Run ``a ` 2. b``. 2. [Budget](https://example.com).",
      ),
    ).toBe(
      "See [notes: 1. x. 2. y](https://example.com)\n\n1. Run ``a ` 2. b``.\n2. [Budget](https://example.com).",
    );
  });

  it.each([
    ["code span", "`foo", "bar`"],
    ["double-backtick code span", "``foo", "bar ` baz``"],
    ["link", "[foo", "bar](https://example.com)"],
  ])("adds no blank line inside a multiline %s", (_, open, close) => {
    expect(
      formatDecisionPacket(`Confirm: 1. Scope. 2. Run ${open}\n${close}`),
    ).toBe(`Confirm:\n\n1. Scope.\n2. Run ${open}\n${close}`);
    expect(
      formatDecisionPacket(`1. Scope. 2. Run ${open}\r\n${close}`),
    ).toBe(`1. Scope.\n2. Run ${open}\n${close}`);
  });

  it.each([
    ["an unclosed backtick", "Use the ` key: 1. Scope. 2. Budget."],
    ["escaped backticks", "Use \\` keys: 1. Scope. 2. Budget \\`."],
    ["an unclosed bracket", "Use [ keys: 1. Scope. 2. Budget."],
    ["plain brackets", "Use [any] keys: 1. Scope. 2. Budget."],
    ["a bracketed lead-in", "[Decision needed]: 1. Scope. 2. Budget."],
    ["a backtick in another paragraph", "A ` b\n\nKeys: 1. Scope. 2. Budget `."],
  ])("is not confused by %s", (_, text) => {
    expect(formatDecisionPacket(text)).toContain(
      ":\n\n1. Scope.\n2. Budget",
    );
  });
});
