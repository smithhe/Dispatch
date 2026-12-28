import { describe, expect, it } from "vitest";
import {
  extractMentionedAgentIds,
  findActiveMentionQuery,
  mentionProblem,
  mentionText,
  searchMentionParticipants,
} from "./mentions";

const lead = { agent_id: "agent_lead", agent_name: "Lead", agent_role: "pm" };
const leadEng = {
  agent_id: "agent_eng",
  agent_name: "Lead Engineer",
  agent_role: "lead_engineer",
};
const qa = { agent_id: "agent_qa", agent_name: "QA Lead", agent_role: "qa" };
const room = [lead, leadEng, qa];

const twinA = { agent_id: "agent_a", agent_name: "Builder" };
const twinB = { agent_id: "agent_b", agent_name: "builder" };

describe("extractMentionedAgentIds", () => {
  const ids = (draft: string) => extractMentionedAgentIds(draft, room);

  it("prefers the longest name, whatever the participant order", () => {
    expect(ids("@Lead Engineer demo handoff")).toEqual(["agent_eng"]);
    expect(ids("@Lead please review")).toEqual(["agent_lead"]);
    expect(
      extractMentionedAgentIds("@Lead Engineer", [leadEng, lead]),
    ).toEqual(["agent_eng"]);
  });

  it("ignores case and accepts agent IDs", () => {
    expect(ids("@lead ENGINEER and @qa lead")).toEqual([
      "agent_eng",
      "agent_qa",
    ]);
    expect(ids("ping @agent_qa")).toEqual(["agent_qa"]);
  });

  it.each([",", ".", ":", ";", "!", "?", ")", "]", "\n", "'s"])(
    "ends a mention at %j",
    (after) => {
      expect(ids(`@QA Lead${after}`)).toEqual(["agent_qa"]);
    },
  );

  it("needs a clean boundary on both sides", () => {
    expect(ids("(@QA Lead) [@Lead]")).toEqual(["agent_qa", "agent_lead"]);
    expect(ids("@QA Leader @Leads @Lead_2 @Lead-Engineer")).toEqual([]);
    expect(ids("x@Lead mail lead@Lead.com foo@bar.com")).toEqual([]);
    expect(
      extractMentionedAgentIds("foo@bar.com", [
        { agent_id: "agent_bar", agent_name: "bar" },
      ]),
    ).toEqual([]);
  });

  it("deduplicates in order of first appearance and reports every agent", () => {
    expect(ids("@QA Lead @Lead @qa lead @agent_qa")).toEqual([
      "agent_qa",
      "agent_lead",
    ]);
    expect(ids("@QA Lead @Lead @Lead Engineer")).toEqual([
      "agent_qa",
      "agent_lead",
      "agent_eng",
    ]);
  });

  it("handles names with regex characters and empty input", () => {
    const cpp = { agent_id: "agent_cpp", agent_name: "C++ (core)" };
    expect(extractMentionedAgentIds("@c++ (core): hi", [cpp])).toEqual([
      "agent_cpp",
    ]);
    expect(ids("")).toEqual([]);
    expect(extractMentionedAgentIds("@Lead", [])).toEqual([]);
  });

  it("needs an ID to pick between participants who share a name", () => {
    const twins = [twinA, twinB];
    expect(extractMentionedAgentIds("@Builder", twins)).toEqual([]);
    expect(extractMentionedAgentIds("@Builder (agent_b) go", twins)).toEqual([
      "agent_b",
    ]);
    expect(extractMentionedAgentIds("@agent_a go", twins)).toEqual(["agent_a"]);
    for (const twin of twins) {
      expect(
        extractMentionedAgentIds(`@${mentionText(twin, twins)}`, twins),
      ).toEqual([twin.agent_id]);
    }
    expect(mentionText(leadEng, room)).toBe("Lead Engineer");
  });
});

describe("mentionProblem", () => {
  it("allows two distinct agents and rejects a third", () => {
    expect(mentionProblem("@Lead @QA Lead @Lead", room)).toBeNull();
    expect(mentionProblem("@Lead @QA Lead @Lead Engineer", room)).toBe(
      "Mention at most 2 agents per message",
    );
  });

  it("explains how to resolve a shared name", () => {
    expect(mentionProblem("@Builder go", [twinA, twinB])).toBe(
      "More than one agent is named Builder. Use @Builder (agent_a) or @builder (agent_b)",
    );
    expect(mentionProblem("@Builder (agent_a) go", [twinA, twinB])).toBeNull();
  });
});

describe("findActiveMentionQuery", () => {
  it("returns the text between the nearest @ and the caret", () => {
    expect(findActiveMentionQuery("@", 1)).toEqual({ start: 0, query: "" });
    expect(findActiveMentionQuery("hi @Lead Eng", 12)).toEqual({
      start: 3,
      query: "Lead Eng",
    });
    expect(findActiveMentionQuery("hi @Lead Eng", 6)).toEqual({
      start: 3,
      query: "Le",
    });
    expect(findActiveMentionQuery("@Lead @q", 8)).toEqual({
      start: 6,
      query: "q",
    });
  });

  it("ignores emails, a bare @, earlier lines, and a caret before the @", () => {
    expect(findActiveMentionQuery("foo@bar", 7)).toBeNull();
    expect(findActiveMentionQuery("meet @ 5", 8)).toBeNull();
    expect(findActiveMentionQuery("@Lead\nnext", 10)).toBeNull();
    expect(findActiveMentionQuery("@Lead", 0)).toBeNull();
  });
});

describe("searchMentionParticipants", () => {
  const names = (query: string) =>
    searchMentionParticipants(query, room).map((p) => p.agent_name);

  it("ranks name prefixes first and also matches roles and IDs", () => {
    expect(names("")).toEqual(["Lead", "Lead Engineer", "QA Lead"]);
    expect(names("q")).toEqual(["QA Lead"]);
    expect(names("pm")).toEqual(["Lead"]);
    expect(names("agent_eng")).toEqual(["Lead Engineer"]);
  });

  it("only allows spaces while a name still matches", () => {
    expect(names("lead eng")).toEqual(["Lead Engineer"]);
    expect(names("Lead Engineer ")).toEqual([]);
    expect(names("QA Lead please")).toEqual([]);
  });
});
