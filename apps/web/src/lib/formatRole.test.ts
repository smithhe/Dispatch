import { describe, expect, it } from "vitest";
import { formatAgentRoleLabel } from "./formatRole";

describe("formatAgentRoleLabel", () => {
  it("uppercases well-known standalone acronyms", () => {
    expect(formatAgentRoleLabel("ceo")).toBe("CEO");
    expect(formatAgentRoleLabel("CEO")).toBe("CEO");
    expect(formatAgentRoleLabel("cto")).toBe("CTO");
    expect(formatAgentRoleLabel("cpo")).toBe("CPO");
    expect(formatAgentRoleLabel("cfo")).toBe("CFO");
    expect(formatAgentRoleLabel("vp")).toBe("VP");
    expect(formatAgentRoleLabel("qa")).toBe("QA");
    expect(formatAgentRoleLabel("pm")).toBe("PM");
    expect(formatAgentRoleLabel("sre")).toBe("SRE");
    expect(formatAgentRoleLabel("ui")).toBe("UI");
    expect(formatAgentRoleLabel("ux")).toBe("UX");
    expect(formatAgentRoleLabel("ml")).toBe("ML");
    expect(formatAgentRoleLabel("ai")).toBe("AI");
  });

  it("formats multi-word, snake_case, kebab-case, and slash roles cleanly", () => {
    expect(formatAgentRoleLabel("engineer")).toBe("Engineer");
    expect(formatAgentRoleLabel("architect")).toBe("Architect");
    expect(formatAgentRoleLabel("lead_ui_engineer")).toBe("Lead UI Engineer");
    expect(formatAgentRoleLabel("staff-ml-engineer")).toBe("Staff ML Engineer");
    expect(formatAgentRoleLabel("vp_engineering")).toBe("VP Engineering");
    expect(formatAgentRoleLabel("ui/ux_designer")).toBe("UI/UX Designer");
    expect(formatAgentRoleLabel("DevOps")).toBe("DevOps");
    expect(formatAgentRoleLabel("principal ai researcher")).toBe(
      "Principal AI Researcher",
    );
  });

  it("falls back to Agent for empty or whitespace strings", () => {
    expect(formatAgentRoleLabel("")).toBe("Agent");
    expect(formatAgentRoleLabel("   ")).toBe("Agent");
  });
});
