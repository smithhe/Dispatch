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
    "```\nlog: 1. a. 2. b.\n```",
  ])("leaves %j unchanged", (text) => {
    expect(formatDecisionPacket(text)).toBe(text);
  });
});
