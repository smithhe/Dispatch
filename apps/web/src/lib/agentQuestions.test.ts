import { describe, expect, it } from "vitest";
import { makeQuestion } from "../test/agentQuestionFixture";
import {
  isAgentQuestionItem,
  questionElementId,
  upsertAgentQuestion,
} from "./agentQuestions";

/** Freezes a value and everything in it, so a helper that edits its input fails the test. */
function deepFreeze<T>(value: T): T {
  if (typeof value === "object" && value !== null) {
    Object.values(value).forEach(deepFreeze);
    Object.freeze(value);
  }
  return value;
}

describe("upsertAgentQuestion", () => {
  const first = deepFreeze(makeQuestion({ id: "q_1" }));
  const second = deepFreeze(makeQuestion({ id: "q_2" }));
  const answered = deepFreeze(makeQuestion({ id: "q_1", status: "answered" }));

  it("appends a new question and replaces a known one in place", () => {
    expect(upsertAgentQuestion(undefined, first)).toEqual([first]);
    expect(upsertAgentQuestion([first], second)).toEqual([first, second]);
    expect(upsertAgentQuestion([first, second], answered)).toEqual([
      answered,
      second,
    ]);
  });

  it.each(["answered", "dismissed"] as const)(
    "never reopens a question already %s for a late pending copy",
    (status) => {
      const settled = deepFreeze(makeQuestion({ id: "q_1", status }));
      expect(upsertAgentQuestion([settled, second], first)).toEqual([
        settled,
        second,
      ]);
    },
  );

  it("ends the same however often, and in whatever order, copies arrive", () => {
    for (const copies of [
      [first, answered],
      [answered, first],
      [first, first, answered, first, answered],
    ]) {
      expect(
        copies.reduce<ReturnType<typeof upsertAgentQuestion>>(
          upsertAgentQuestion,
          [],
        ),
      ).toEqual([answered]);
    }
  });

  it("leaves the list it was given alone", () => {
    const list = deepFreeze([first]);
    expect(upsertAgentQuestion(list, answered)).not.toBe(list);
    expect(upsertAgentQuestion(list, second)).toHaveLength(2);
    expect(list).toEqual([makeQuestion({ id: "q_1" })]);
  });
});

describe("isAgentQuestionItem", () => {
  it("accepts a question from the server", () => {
    expect(isAgentQuestionItem(makeQuestion())).toBe(true);
    expect(isAgentQuestionItem(JSON.parse(JSON.stringify(makeQuestion())))).toBe(
      true,
    );
  });

  it("rejects anything that cannot be shown as one", () => {
    for (const value of [null, undefined, "q_1", 7, [], {}]) {
      expect(isAgentQuestionItem(value)).toBe(false);
    }
    for (const field of ["id", "status", "title", "created_at", "questions"]) {
      expect(isAgentQuestionItem({ ...makeQuestion(), [field]: null })).toBe(
        false,
      );
    }
  });
});

describe("questionElementId", () => {
  it("gives each question its own anchor", () => {
    expect(questionElementId("q_1")).toBe("question-q_1");
  });
});
