import { describe, expect, it } from "vitest";
import {
  makeCommsEvent,
  makeCommsRoom,
  makeRoomSnapshot,
} from "../test/fakeClient";
import type { CommsRoomSummary } from "../types";
import { roomNeedsAttention } from "./commsRooms";
import {
  approvalAffectsInbox,
  approvalHasDecisionCard,
  messageQueuesTurns,
  snapshotRoom,
} from "./globalCommsStream";
import { createStreamGreeting } from "./streamGreeting";

/** Payloads that carry none of the fields these helpers look for. */
const MALFORMED = [null, undefined, "text", 7, [], {}];

describe("snapshotRoom", () => {
  it("returns the room of a snapshot", () => {
    const room = makeCommsRoom({ id: "room_a", title: "Sync" });
    expect(
      snapshotRoom(
        makeCommsEvent({ event_type: "room_snapshot", payload_json: { room } }),
      ),
    ).toBe(room);
  });

  it("returns nothing for other events or an incomplete room", () => {
    const { payload_json } = makeRoomSnapshot();
    expect(
      snapshotRoom(makeCommsEvent({ event_type: "room_updated", payload_json })),
    ).toBeNull();
    for (const payload of [
      ...MALFORMED,
      { room: null },
      { room: { ...makeCommsRoom(), id: 7 } },
      { room: { ...makeCommsRoom(), title: undefined } },
      { room: { ...makeCommsRoom(), status: undefined } },
      { room: { ...makeCommsRoom(), participants: null } },
    ]) {
      expect(
        snapshotRoom(
          makeCommsEvent({ event_type: "room_snapshot", payload_json: payload }),
        ),
      ).toBeNull();
    }
  });
});

describe("approval events", () => {
  const approval = (
    event_type: "approval_requested" | "approval_resolved",
    payload_json: unknown,
  ) => makeCommsEvent({ event_type, payload_json });

  it("has a card only when the event names one", () => {
    for (const type of ["approval_requested", "approval_resolved"] as const) {
      expect(
        approvalHasDecisionCard(approval(type, { decision_card_id: "card_1" })),
      ).toBe(true);
      for (const payload of [
        ...MALFORMED,
        { decision_card_id: "  " },
        { decision_card_id: 7 },
      ]) {
        expect(approvalHasDecisionCard(approval(type, payload))).toBe(false);
      }
    }
    expect(
      approvalHasDecisionCard(
        makeCommsEvent({
          event_type: "message_posted",
          payload_json: { decision_card_id: "card_1" },
        }),
      ),
    ).toBe(false);
  });

  it("changes the Inbox when a request is filed there or any card is settled", () => {
    const card = { decision_card_id: "card_1" };
    expect(
      approvalAffectsInbox(
        approval("approval_requested", { ...card, backed_by_inbox: true }),
      ),
    ).toBe(true);
    for (const backed_by_inbox of [false, undefined, "true"]) {
      expect(
        approvalAffectsInbox(
          approval("approval_requested", { ...card, backed_by_inbox }),
        ),
      ).toBe(false);
    }
    expect(approvalAffectsInbox(approval("approval_resolved", card))).toBe(true);
    for (const payload of MALFORMED) {
      expect(approvalAffectsInbox(approval("approval_resolved", payload))).toBe(
        false,
      );
      expect(approvalAffectsInbox(approval("approval_requested", payload))).toBe(
        false,
      );
    }
    expect(
      approvalAffectsInbox(
        makeCommsEvent({
          event_type: "turn_completed",
          payload_json: { ...card, backed_by_inbox: true },
        }),
      ),
    ).toBe(false);
  });
});

describe("messageQueuesTurns", () => {
  const posted = (payload_json: unknown) =>
    makeCommsEvent({ event_type: "message_posted", payload_json });

  it("queues turns only for a message that mentions an agent", () => {
    const message = { mentioned_agent_ids: ["agent_ada"] };
    expect(messageQueuesTurns(posted({ message }))).toBe(true);
    expect(
      messageQueuesTurns(
        makeCommsEvent({
          event_type: "turn_started",
          payload_json: { message },
        }),
      ),
    ).toBe(false);
    for (const payload of [
      ...MALFORMED,
      { message: null },
      { message: {} },
      { message: { mentioned_agent_ids: [] } },
      { message: { mentioned_agent_ids: "agent_ada" } },
    ]) {
      expect(messageQueuesTurns(posted(payload))).toBe(false);
    }
  });
});

describe("createStreamGreeting", () => {
  it("takes the first snapshot of each subject as the greeting", () => {
    const greeting = createStreamGreeting();
    expect(["a", "b", "c"].map(greeting.observe)).toEqual([false, false, false]);
  });

  it("takes every snapshot after a repeated one as recovery", () => {
    const greeting = createStreamGreeting();
    expect(["a", "b", "a", "b", "c"].map(greeting.observe)).toEqual([
      false,
      false,
      true,
      true,
      true,
    ]);
  });

  it("takes every snapshot after a live event as recovery, but no live event", () => {
    const greeting = createStreamGreeting();
    expect(["a", null, "b", null, "a"].map(greeting.observe)).toEqual([
      false,
      false,
      true,
      false,
      true,
    ]);
  });

  it("starts over for a new connection", () => {
    const greeting = createStreamGreeting();
    for (const id of ["a", null, "a"]) greeting.observe(id);
    greeting.reset();
    expect(["a", "b"].map(greeting.observe)).toEqual([false, false]);
  });

  it("keeps connections apart", () => {
    createStreamGreeting().observe(null);
    expect(createStreamGreeting().observe("a")).toBe(false);
  });
});

describe("roomNeedsAttention", () => {
  const pending = { pending_question_count: 1, pending_approval_count: 1 };

  it.each<[boolean, Partial<CommsRoomSummary>]>([
    [true, { status: "needs_owner_input" }],
    [true, { status: "paused" }],
    [true, { status: "active", pending_question_count: 1 }],
    [true, { status: "active", pending_approval_count: 1 }],
    [false, { status: "active" }],
    [
      false,
      { status: "active", pending_question_count: 0, pending_approval_count: 0 },
    ],
    [false, { status: "closed", ...pending }],
  ])("is %s for %j", (needed, room) => {
    expect(roomNeedsAttention(makeCommsRoom(room))).toBe(needed);
  });
});
