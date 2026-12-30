import { describe, expect, it } from "vitest";
import {
  completeMention,
  extractMentionedAgentIds,
  findActiveMentionQuery,
  findMentions,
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

describe("qualified mentions", () => {
  const ceo = { agent_id: "agent_ceo", agent_name: "QA Lead" };
  const stale = (draft: string, participants = room, known = [ceo]) => {
    expect(extractMentionedAgentIds(draft, participants, known)).toEqual([]);
    return mentionProblem(draft, participants, known);
  };

  it("never falls back to another participant with the same name", () => {
    const draft = "@QA Lead (agent_ceo) status?";
    expect(extractMentionedAgentIds(draft, [...room, ceo])).toEqual([
      "agent_ceo",
    ]);
    const problem =
      "@QA Lead (agent_ceo) is not one of this room’s active participants. Remove the mention or choose another agent";
    expect(stale(draft)).toBe(problem);
    // Also when nothing is known about the removed agent.
    expect(stale(draft, room, [])).toBe(problem);
    expect(findMentions(draft, room)).toEqual([
      { start: 0, end: 20, agentIds: [], staleQualifier: "agent_ceo" },
    ]);
  });

  it.each([
    "@qa lead (AGENT_CEO)",
    "@QA Lead  (agent_ceo)",
    "@QA Lead(agent_ceo)",
    "@QA Lead ( agent_ceo )",
    "@QA Lead (agent_ceo)x",
  ])("treats %j as qualified", (draft) => {
    expect(stale(draft)).not.toBeNull();
  });

  it("does not fall back to a shorter name", () => {
    expect(
      stale("@Lead Engineer (agent_eng) go", [lead], [leadEng]),
    ).not.toBeNull();
  });

  it("reports an ID whose agent has another name", () => {
    expect(stale("@Lead (agent_qa) go")).toBe(
      "@Lead (agent_qa) does not match that agent’s name. Use @QA Lead (agent_qa)",
    );
    expect(stale("@Old Name (agent_qa) go")).toBe(
      "@Old Name (agent_qa) does not match that agent’s name. Use @QA Lead (agent_qa)",
    );
  });

  describe("when a shorter name is also active", () => {
    const principal = { ...leadEng, agent_name: "Principal Engineer" };
    const removed = { agent_id: "agent_removed", agent_name: "Lead Engineer" };

    it("reports the former name of a renamed agent", () => {
      const draft = "@Lead Engineer (agent_eng) status?";
      expect(stale(draft, [lead, principal], [])).toBe(
        "@Lead Engineer (agent_eng) does not match that agent’s name. Use @Principal Engineer (agent_eng)",
      );
      expect(findMentions(draft, [lead, principal])).toEqual([
        {
          start: 0,
          end: 26,
          agentIds: [],
          staleQualifier: "agent_eng",
          unknownName: true,
        },
      ]);
      // Also when the new name is the end of the old one.
      expect(
        stale(draft, [lead, { ...leadEng, agent_name: "Engineer" }], []),
      ).not.toBeNull();
    });

    it.each([
      ["known", [removed]],
      ["known by a new name", [{ ...removed, agent_name: "Principal" }]],
      ["unknown", []],
    ])("reports a removed agent who is %s", (_, known) => {
      expect(
        stale("@Lead Engineer (agent_removed) status?", [lead], known),
      ).toBe(
        "@Lead Engineer (agent_removed) is not one of this room’s active participants. Remove the mention or choose another agent",
      );
    });

    it("allows two extra words, in any case or spacing", () => {
      for (const draft of [
        "@Lead Platform Engineer (agent_removed) go",
        "@lead  engineer(AGENT_REMOVED) go",
      ]) {
        expect(stale(draft, [lead], [])).not.toBeNull();
      }
    });
  });

  it("does not mistake prose before an ID for a name", () => {
    const bob = { agent_id: "agent_x", agent_name: "Bob" };
    for (const draft of [
      "@everyone please ask Bob (agent_x)",
      "@everyone ask Bob (agent_x)",
    ]) {
      for (const people of [room, [...room, bob]]) {
        expect(findMentions(draft, people)).toEqual([]);
        expect(mentionProblem(draft, people)).toBeNull();
        expect(mentionProblem(draft, people, [bob])).toBeNull();
      }
    }
    for (const draft of [
      "@Lead please ask Bob (agent_x)",
      "@Lead, ask Bob (agent_x)",
      "@agent_lead ask Bob (agent_x)",
    ]) {
      expect(extractMentionedAgentIds(draft, room, [bob])).toEqual([
        "agent_lead",
      ]);
      expect(mentionProblem(draft, room, [bob])).toBeNull();
    }
    // Neither the name nor the ID belongs to anyone.
    expect(mentionProblem("@Old Name (agent_gone) go", room)).toBeNull();
  });

  it("reports a former name that ends in the new one when nobody has a shorter name", () => {
    const engineer = { ...leadEng, agent_name: "Engineer" };
    const draft = "@Lead Engineer (agent_eng) status?";
    expect(stale(draft, [engineer], [])).toBe(
      "@Lead Engineer (agent_eng) does not match that agent’s name. Use @Engineer (agent_eng)",
    );
    // Another word before the agent's own name makes it prose.
    expect(
      mentionProblem("@everyone ask Engineer (agent_eng)", [engineer]),
    ).toBeNull();
  });

  it("reads words that lead up to an agent's own name as prose", () => {
    const bob = { ...lead, agent_id: "agent_bob", agent_name: "Bob" };
    const draft = "@Lead ask Bob (agent_bob)";
    for (const [people, known] of [
      [[lead, bob], []],
      [[lead], [bob]],
    ] as const) {
      expect(extractMentionedAgentIds(draft, people, known)).toEqual([
        "agent_lead",
      ]);
      expect(mentionProblem(draft, people, known)).toBeNull();
    }
  });

  it("counts the words of the current name toward the longest former name", () => {
    const chief = { agent_id: "agent_ceo", agent_name: "Chief" };
    const draft = "@Lead Engineer please check (agent_ceo)";
    for (const [people, id] of [
      [[lead], "agent_lead"],
      [room, "agent_eng"],
    ] as const) {
      expect(extractMentionedAgentIds(draft, people, [chief])).toEqual([id]);
      expect(mentionProblem(draft, people, [chief])).toBeNull();
    }
  });

  it("never takes hyphenated prose for an ID", () => {
    for (const draft of [
      "@Lead (agent-based) design",
      "@Lead review this (agent-based) design",
    ]) {
      expect(extractMentionedAgentIds(draft, room)).toEqual(["agent_lead"]);
      expect(mentionProblem(draft, room)).toBeNull();
    }
    // A known ID counts whatever its format.
    const old = { agent_id: "agent-7", agent_name: "Old" };
    expect(stale("@Lead (agent-7) go", room, [old])).not.toBeNull();
  });

  it("reports a stale mention alongside valid ones", () => {
    const draft = "@Lead and @QA Lead (agent_ceo)";
    expect(extractMentionedAgentIds(draft, room)).toEqual(["agent_lead"]);
    expect(mentionProblem(draft, room)).toMatch(/is not one of this room’s active participants/);
  });

  it("leaves ordinary parentheses alone", () => {
    for (const draft of [
      "@QA Lead (please check)",
      "@QA Lead (urgent)",
      "@QA Lead, ask them (agent_ceo)",
    ]) {
      expect(extractMentionedAgentIds(draft, room, [ceo])).toEqual(["agent_qa"]);
      expect(mentionProblem(draft, room, [ceo])).toBeNull();
    }
  });
});

describe("Unicode names", () => {
  it.each([
    ["İpek", "agent_ipek"],
    ["Ποιός ΟΔΟΣ", "agent_sigma"],
    ["José", "agent_jose"],
    ["𐐀da 🚀", "agent_astral"],
  ])("round-trips %s", (name, id) => {
    const people = [{ agent_id: id, agent_name: name }];
    const written = [
      name,
      name.toLowerCase(),
      name.normalize("NFD"),
      `${name} (${id})`,
    ];
    for (const text of written) {
      const draft = `İİ @${text}, then @${text}`;
      expect(
        findMentions(draft, people).map((m) => draft.slice(m.start, m.end)),
      ).toEqual([`@${text}`, `@${text}`]);
      expect(extractMentionedAgentIds(draft, people)).toEqual([id]);
    }
    expect(searchMentionParticipants(name, people)).toEqual(people);
  });

  it("does not match part of a character", () => {
    const people = [{ agent_id: "agent_i", agent_name: "Rene" }];
    for (const draft of ["@René", "@René".normalize("NFD")]) {
      expect(extractMentionedAgentIds(draft, people)).toEqual([]);
    }
  });
});

describe("completeMention", () => {
  /** `|` marks the caret. */
  function complete(
    marked: string,
    participant: (typeof room)[number],
    people = room,
  ) {
    const caret = marked.indexOf("|");
    const draft = marked.replace("|", "");
    const result = completeMention(
      draft,
      findActiveMentionQuery(draft, caret)!,
      participant,
      people,
    );
    return `${result.draft.slice(0, result.caret)}|${result.draft.slice(result.caret)}`;
  }

  it.each([
    "@|Engineer about this",
    "@Le| Engineer about this",
    "@Lead| Engineer about this",
  ])(
    "qualifies a name that would run into the text after %j",
    (marked) => {
      const result = complete(marked, lead);
      expect(result).toBe("@Lead (agent_lead) |Engineer about this");
      expect(extractMentionedAgentIds(result.replace("|", ""), room)).toEqual([
        "agent_lead",
      ]);
    },
  );

  it("keeps the bare name when the text after it is unrelated", () => {
    expect(complete("Hi @le| about this", lead)).toBe("Hi @Lead |about this");
    expect(complete("@|Engineers about this", lead)).toBe(
      "@Lead |Engineers about this",
    );
    expect(complete("@|Engineer about this", qa)).toBe(
      "@QA Lead |Engineer about this",
    );
  });

  it("qualifies names that are shared or followed by another qualifier", () => {
    const twins = [
      { ...lead, agent_id: "agent_a" },
      { ...lead, agent_id: "agent_b" },
    ];
    expect(complete("@| go", twins[1]!, twins)).toBe("@Lead (agent_b) |go");
    expect(complete("@|(agent_qa) go", lead)).toBe(
      "@Lead (agent_lead) |(agent_qa) go",
    );
  });

  it("replaces a finished or stale mention but never plain text", () => {
    expect(complete("@Lead| Engineer hi", qa)).toBe("@QA Lead |hi");
    expect(complete("@Lead| (agent_lead) hi", lead)).toBe("@Lead |hi");
    // Also when the text before the caret is the chosen agent's whole name.
    expect(complete("@Lead| Engineer (agent_eng) hi", lead)).toBe("@Lead |hi");
    const twins = [
      { ...lead, ...twinA },
      { ...lead, ...twinB },
    ];
    expect(complete("@Builder| (agent_b) hi", twins[0]!, twins)).toBe(
      "@Builder (agent_a) |hi",
    );
    expect(complete("@QA| Lead (agent_ceo) hi", qa)).toBe("@QA Lead |hi");
    expect(complete("@l| please ask Bob (agent_bob)", lead)).toBe(
      "@Lead |please ask Bob (agent_bob)",
    );
  });
});

describe("mentionProblem", () => {
  it("allows three distinct agents and rejects a fourth", () => {
    const four = [...room, twinA];
    expect(
      mentionProblem("@Lead @QA Lead @Lead Engineer @Lead", four),
    ).toBeNull();
    expect(
      mentionProblem("@Lead @QA Lead @Lead Engineer @Builder", four),
    ).toBe("Mention at most 3 agents per message");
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
