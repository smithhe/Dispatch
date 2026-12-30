import { describe, expect, it } from "vitest";
import { COMMS_SPEAKER_SLOT_COUNT, assignSpeakerSlots } from "./commsSpeakers";

describe("assignSpeakerSlots", () => {
  it("never collides until every slot is used, then wraps", () => {
    const ids = Array.from(
      { length: COMMS_SPEAKER_SLOT_COUNT + 1 },
      (_, i) => `agent_${i}`,
    );
    const slots = [...assignSpeakerSlots(ids).values()];
    expect(new Set(slots.slice(0, -1)).size).toBe(COMMS_SPEAKER_SLOT_COUNT);
    expect(slots.at(-1)).toBe(slots[0]);
  });

  it("ignores repeats and missing ids, and keeps slots when agents join", () => {
    const before = assignSpeakerSlots(["a", null, "b", "a", undefined]);
    const after = assignSpeakerSlots(["a", "b", "c"]);
    expect([...before]).toEqual([["a", 1], ["b", 2]]);
    expect(after.get("a")).toBe(1);
    expect(after.get("b")).toBe(2);
  });
});
