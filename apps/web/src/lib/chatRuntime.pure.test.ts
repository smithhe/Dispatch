import { describe, expect, it } from "vitest";
import { makeChatEvent, makeChatSession } from "../test/fakeClient";
import type {
  AgentChatEventItem,
  AgentChatMessageItem,
  AgentChatSessionSummary,
  AgentChatTurnItem,
  ChatAutonomyMode,
  ChatTurnStatus,
  OrgChatStreamEvent,
} from "../types";
import {
  allowedAutonomyStepDownOptions,
  autonomyModeRank,
  CHAT_AUTONOMY_MODES,
  classifySessionBucket,
  computeSnoozeUntilIso,
  defaultCustomSnoozeInputValue,
  deriveChatRuntimeState,
  formatAutonomyModeLabel,
  formatCompactElapsed,
  formatCompactTokens,
  formatTurnWorkDuration,
  getSessionUnreadCount,
  getSupportedAutonomyModes,
  isRoomBridgeMessage,
  isSessionSnoozed,
  isTerminalTurnStatus,
  isToolIdentifier,
  mergeOrgStreamEvent,
  mergeSessionSummary,
  parseCustomSnoozeIso,
  reconcileOrgChatEvent,
  stripMcpToolWrapper,
  type DerivedChatRuntimeState,
} from "./chatRuntime";

/** Every order the items can arrive in. */
function permutations<T>(items: readonly T[]): T[][] {
  if (items.length <= 1) return [[...items]];
  return items.flatMap((item, index) =>
    permutations(items.filter((_, other) => other !== index)).map((rest) => [
      item,
      ...rest,
    ]),
  );
}

/** A repeatable shuffle. */
function shuffled<T>(items: readonly T[], seed: number): T[] {
  const result = [...items];
  let state = seed;
  for (let index = result.length - 1; index > 0; index -= 1) {
    state = (Math.imul(state, 1_664_525) + 1_013_904_223) >>> 0;
    const other = state % (index + 1);
    [result[index], result[other]] = [result[other]!, result[index]!];
  }
  return result;
}

/** ISO time this many minutes after noon. */
const at = (minute: number) =>
  new Date(Date.UTC(2026, 11, 20, 12, minute)).toISOString();

/** A frozen session, so a helper that edits its input fails the test. */
const session = (overrides: Partial<AgentChatSessionSummary> = {}) =>
  Object.freeze(
    makeChatSession({
      id: "chat_1",
      latest_event_seq: 5,
      last_read_seq: 5,
      updated_at: at(5),
      ...overrides,
    }),
  );

const streamEvent = (overrides: Partial<OrgChatStreamEvent> = {}) =>
  Object.freeze(
    makeChatEvent({
      kind: "session_updated",
      session_id: "chat_1",
      latest_event_seq: 5,
      last_read_seq: 5,
      timestamp: at(5),
      ...overrides,
    }),
  );

const cursors = (item: {
  latest_event_seq?: number;
  last_read_seq?: number;
}) => [item.latest_event_seq, item.last_read_seq];

/** One chat as the server reports it over time: each event is newer than the one before. */
const HISTORY = [
  streamEvent({
    kind: "turn_started",
    latest_event_seq: 6,
    last_read_seq: 6,
    unread_count: 0,
    timestamp: at(6),
  }),
  streamEvent({
    kind: "approval_requested",
    latest_event_seq: 8,
    last_read_seq: 6,
    unread_count: 2,
    needs_attention: true,
    pending_approval_count: 1,
    timestamp: at(7),
  }),
  streamEvent({
    kind: "session_updated",
    latest_event_seq: 8,
    last_read_seq: 8,
    unread_count: 0,
    needs_attention: true,
    pending_approval_count: 1,
    snoozed_until: at(500),
    timestamp: at(8),
  }),
  streamEvent({
    kind: "turn_completed",
    latest_event_seq: 11,
    last_read_seq: 8,
    unread_count: 3,
    needs_attention: false,
    pending_approval_count: 0,
    timestamp: at(9),
  }),
];

/**
 * Reports of one chat that conflict although no cursor moved, oldest first, so only their times can
 * settle which one holds. Each reverses the attention and the snooze of the one before it.
 */
const CONFLICTING = [
  streamEvent({
    unread_count: 0,
    needs_attention: false,
    pending_approval_count: 0,
    pending_question_count: 1,
    snoozed_until: at(500),
    timestamp: at(6),
  }),
  streamEvent({
    unread_count: 0,
    needs_attention: true,
    pending_approval_count: 2,
    pending_question_count: 0,
    snoozed_until: undefined,
    timestamp: at(7),
  }),
  streamEvent({
    unread_count: 0,
    needs_attention: false,
    pending_approval_count: 1,
    pending_question_count: 3,
    snoozed_until: at(700),
    timestamp: at(8),
  }),
];

/** What an event reports besides the cursors. */
const metadataOf = (event: OrgChatStreamEvent) => ({
  needs_attention: event.needs_attention,
  pending_approval_count: event.pending_approval_count,
  pending_question_count: event.pending_question_count,
  snoozed_until: event.snoozed_until,
});

/** Every two conflicting reports, older first. */
const CONFLICTS = CONFLICTING.flatMap((older, index) =>
  CONFLICTING.slice(index + 1).map((newer) => ({ older, newer })),
);

/** Sessions, or events, that differ in everything the merge rules look at. */
const CURSOR_PAIRS = [3, 5, 9].flatMap((latest) =>
  [3, 5, 9]
    .filter((read) => read <= latest)
    .map((read) => ({ latest_event_seq: latest, last_read_seq: read })),
);
const TIMES = [at(1), at(5), at(9), "not a date"];
const ATTENTION = [
  { needs_attention: false },
  { needs_attention: true, pending_approval_count: 2 },
];
const EVENTS = CURSOR_PAIRS.flatMap((pair) =>
  TIMES.flatMap((timestamp) =>
    ATTENTION.map((attention) =>
      streamEvent({ ...pair, ...attention, timestamp, snoozed_until: at(600) }),
    ),
  ),
);
const SESSIONS = CURSOR_PAIRS.flatMap((pair) =>
  TIMES.flatMap((updated_at) =>
    ATTENTION.map((attention) => session({ ...pair, ...attention, updated_at })),
  ),
);

describe("mergeOrgStreamEvent", () => {
  it("settles on the newest event, whatever the order or repeats", () => {
    const newest = HISTORY.at(-1)!;
    for (const order of permutations(HISTORY)) {
      const merged = [...order, ...order].reduce<OrgChatStreamEvent | undefined>(
        mergeOrgStreamEvent,
        undefined,
      );
      expect(merged).toEqual(newest);
    }
  });

  it("returns the cached event itself when there is nothing new in the next", () => {
    for (const event of EVENTS) {
      expect(mergeOrgStreamEvent(event, { ...event })).toBe(event);
    }
  });

  it("believes the strictly newer of two conflicting events at the same cursors", () => {
    for (const { older, newer } of CONFLICTS) {
      for (const order of permutations([older, newer, older, newer])) {
        expect(order.reduce(mergeOrgStreamEvent)).toEqual(newer);
      }
      // Of two events from the same moment, the one already cached is kept.
      const sameMoment = { ...newer, timestamp: older.timestamp };
      expect(mergeOrgStreamEvent(older, sameMoment)).toBe(older);
      expect(mergeOrgStreamEvent(sameMoment, older)).toBe(sameMoment);
    }
  });

  it("never moves a cursor back", () => {
    for (const prev of EVENTS) {
      for (const next of EVENTS) {
        const merged = mergeOrgStreamEvent(prev, next);
        expect(cursors(merged)).toEqual([
          Math.max(prev.latest_event_seq, next.latest_event_seq),
          Math.max(prev.last_read_seq, next.last_read_seq),
        ]);
        expect(mergeOrgStreamEvent(merged, next)).toEqual(merged);
      }
    }
  });

  it("keeps the cached details when only one cursor moved on", () => {
    const prev = streamEvent({
      latest_event_seq: 9,
      last_read_seq: 3,
      needs_attention: true,
      timestamp: at(5),
    });
    const readElsewhere = streamEvent({
      latest_event_seq: 7,
      last_read_seq: 7,
      needs_attention: false,
      snoozed_until: at(500),
      timestamp: at(6),
    });
    expect(mergeOrgStreamEvent(prev, readElsewhere)).toEqual({
      ...prev,
      last_read_seq: 7,
      unread_count: 2,
    });
  });
});

describe("reconcileOrgChatEvent", () => {
  it("returns the session itself when an event does not concern it", () => {
    const current = session();
    expect(reconcileOrgChatEvent(current, undefined)).toBe(current);
    expect(
      reconcileOrgChatEvent(
        current,
        streamEvent({
          session_id: "chat_2",
          latest_event_seq: 99,
          timestamp: at(99),
        }),
      ),
    ).toBe(current);
  });

  it("returns the session itself for an event it already reflects", () => {
    const current = session({ latest_event_seq: 9, last_read_seq: 9 });
    for (const event of [
      streamEvent({ latest_event_seq: 9, last_read_seq: 9, timestamp: at(5) }),
      streamEvent({ latest_event_seq: 9, last_read_seq: 9, timestamp: at(1) }),
      streamEvent({ latest_event_seq: 8, last_read_seq: 9, timestamp: at(9) }),
      streamEvent({ latest_event_seq: 9, last_read_seq: 8, timestamp: at(9) }),
    ]) {
      expect(
        reconcileOrgChatEvent(current, { ...event, needs_attention: true }),
      ).toBe(current);
    }
  });

  it("changes nothing when the same event is applied again", () => {
    for (const current of SESSIONS) {
      for (const event of EVENTS) {
        const once = reconcileOrgChatEvent(current, event);
        expect(reconcileOrgChatEvent(once, event)).toEqual(once);
      }
    }
  });

  it("never moves a cursor back, and counts unread from the cursors", () => {
    for (const current of SESSIONS) {
      for (const event of EVENTS) {
        const next = reconcileOrgChatEvent(current, event);
        const latest = Math.max(
          current.latest_event_seq!,
          event.latest_event_seq,
        );
        const read = Math.max(current.last_read_seq!, event.last_read_seq);
        expect(cursors(next)).toEqual([latest, read]);
        if (next !== current) expect(next.unread_count).toBe(latest - read);
      }
    }
  });

  it("never lets an event from before the last fetch change anything but cursors", () => {
    for (const current of SESSIONS) {
      for (const event of EVENTS) {
        const isOlder =
          Number.isNaN(Date.parse(event.timestamp)) ||
          Date.parse(event.timestamp) < Date.parse(current.updated_at);
        if (!isOlder) continue;
        const next = reconcileOrgChatEvent(current, event);
        expect(next.needs_attention).toBe(current.needs_attention);
        expect(next.pending_approval_count ?? 0).toBe(
          current.pending_approval_count ?? 0,
        );
        expect(next.snoozed_until).toBe(current.snoozed_until);
      }
    }
  });

  it("ends the same however the events of a chat were delivered", () => {
    const expected = {
      ...session(),
      latest_event_seq: 11,
      last_read_seq: 8,
      unread_count: 3,
      needs_attention: false,
      pending_approval_count: 0,
      pending_question_count: 0,
      snoozed_until: undefined,
    };
    for (const order of permutations(HISTORY)) {
      const deliveries = [...order, ...order];
      expect(deliveries.reduce(reconcileOrgChatEvent, session())).toEqual(
        expected,
      );
      // The shell merges the events first and the page applies the result.
      const merged = deliveries.reduce<OrgChatStreamEvent | undefined>(
        mergeOrgStreamEvent,
        undefined,
      );
      expect(reconcileOrgChatEvent(session(), merged)).toEqual(expected);
    }
  });

  it("believes an event that conflicts at the same cursors only if it is strictly newer", () => {
    for (const { older, newer } of CONFLICTS) {
      const stale = session({
        ...metadataOf(older),
        updated_at: older.timestamp,
      });
      const fresh = session({
        ...metadataOf(newer),
        updated_at: newer.timestamp,
      });
      const sameMoment = { ...older, timestamp: newer.timestamp };
      expect([newer, newer].reduce(reconcileOrgChatEvent, stale)).toMatchObject(
        metadataOf(newer),
      );
      for (const late of [older, sameMoment]) {
        expect([late, late].reduce(reconcileOrgChatEvent, fresh)).toBe(fresh);
      }
      // The shell merges events first, so their order does not matter to the page either.
      for (const order of permutations([older, newer, older, newer])) {
        expect(
          reconcileOrgChatEvent(session(), order.reduce(mergeOrgStreamEvent)),
        ).toMatchObject(metadataOf(newer));
      }
    }
  });

  it("keeps the counts an event leaves out", () => {
    const current = session({
      pending_approval_count: 2,
      pending_question_count: 1,
    });
    expect(
      reconcileOrgChatEvent(
        current,
        streamEvent({
          latest_event_seq: 6,
          needs_attention: true,
          timestamp: at(6),
        }),
      ),
    ).toMatchObject({ pending_approval_count: 2, pending_question_count: 1 });
  });

  it("clears a snooze that ended", () => {
    const snoozed = session({ snoozed_until: at(500) });
    expect(
      reconcileOrgChatEvent(snoozed, streamEvent({ timestamp: at(6) }))
        .snoozed_until,
    ).toBeUndefined();
  });

  it("starts from zero when the server sent no cursors", () => {
    const current = session({
      latest_event_seq: undefined,
      last_read_seq: undefined,
      unread_count: undefined,
    });
    expect(
      reconcileOrgChatEvent(
        current,
        streamEvent({
          latest_event_seq: 4,
          last_read_seq: 1,
          timestamp: at(6),
        }),
      ),
    ).toMatchObject({ latest_event_seq: 4, last_read_seq: 1, unread_count: 3 });
  });
});

describe("mergeSessionSummary", () => {
  it("changes nothing when the same response is merged again", () => {
    for (const prev of SESSIONS) {
      for (const incoming of SESSIONS) {
        const once = mergeSessionSummary(prev, incoming);
        expect(mergeSessionSummary(once, incoming)).toEqual(once);
      }
    }
  });

  it("gives the same result whichever of two responses arrives first", () => {
    for (const one of SESSIONS) {
      for (const other of SESSIONS) {
        // Of two responses from the same moment, the later arrival is believed.
        if (one.updated_at === other.updated_at) continue;
        expect(mergeSessionSummary(one, other)).toEqual(
          mergeSessionSummary(other, one),
        );
      }
    }
  });

  it("never moves a cursor back, and counts unread from the cursors", () => {
    for (const prev of SESSIONS) {
      for (const incoming of SESSIONS) {
        const merged = mergeSessionSummary(prev, incoming);
        const latest = Math.max(
          prev.latest_event_seq!,
          incoming.latest_event_seq!,
        );
        const read = Math.max(prev.last_read_seq!, incoming.last_read_seq!);
        expect(cursors(merged)).toEqual([latest, read]);
        expect(merged.unread_count).toBe(latest - read);
      }
    }
  });

  it("settles on the newest response of a chat, whatever the order", () => {
    const responses = [
      session({ title: "First", updated_at: at(5) }),
      session({
        title: "Renamed",
        latest_event_seq: 7,
        needs_attention: true,
        pending_question_count: 1,
        updated_at: at(6),
      }),
      session({
        title: "Renamed",
        pinned: true,
        latest_event_seq: 9,
        last_read_seq: 9,
        pending_question_count: 0,
        updated_at: at(7),
      }),
    ];
    for (const order of permutations(responses)) {
      expect([...order, ...order].reduce(mergeSessionSummary)).toMatchObject({
        title: "Renamed",
        pinned: true,
        latest_event_seq: 9,
        last_read_seq: 9,
        unread_count: 0,
        needs_attention: false,
        pending_question_count: 0,
      });
    }
  });

  it("does not let a newer rename hide what an older response had already seen", () => {
    const seenMore = session({
      latest_event_seq: 9,
      needs_attention: true,
      pending_approval_count: 1,
      updated_at: at(5),
    });
    const renamed = session({ title: "Renamed", updated_at: at(6) });
    for (const merged of [
      mergeSessionSummary(seenMore, renamed),
      mergeSessionSummary(renamed, seenMore),
    ]) {
      expect(merged).toMatchObject({
        title: "Renamed",
        latest_event_seq: 9,
        unread_count: 4,
        needs_attention: true,
        pending_approval_count: 1,
      });
    }
  });

  it("asks for attention while anything waits for the owner", () => {
    for (const pending of [
      { pending_approval_count: 1 },
      { pending_question_count: 1 },
    ]) {
      expect(
        mergeSessionSummary(
          session(),
          session({ ...pending, needs_attention: false, updated_at: at(6) }),
        ).needs_attention,
      ).toBe(true);
    }
  });
});

// --- Transcript state -------------------------------------------------------

const turn = (
  id: string,
  turnSeq: number,
  status: ChatTurnStatus,
  overrides: Partial<AgentChatTurnItem> = {},
): AgentChatTurnItem =>
  Object.freeze({
    id,
    session_id: "chat_1",
    turn_seq: turnSeq,
    mode: "send" as const,
    status,
    created_at: at(turnSeq),
    ...overrides,
  });

const event = (
  seq: number,
  eventType: string,
  payload: unknown = {},
  turnId?: string,
): AgentChatEventItem =>
  Object.freeze({
    org_id: "org_demo",
    session_id: "chat_1",
    seq,
    turn_id: turnId,
    event_type: eventType,
    payload,
    created_at: at(seq),
  });

/** Two turns that use every kind of event, in the order the server numbered them. */
const TIMELINE = [
  event(1, "turn_started", {}, "turn_1"),
  event(2, "delta_text", { delta: "Looking " }, "turn_1"),
  event(
    3,
    "tool_call_started",
    { call_id: "c1", tool_name: "shell", summary: "ls" },
    "turn_1",
  ),
  event(4, "delta_text", { delta: "around" }, "turn_1"),
  event(
    5,
    "tool_call_completed",
    { call_id: "c1", tool_name: "shell", succeeded: false, summary: "exit 1" },
    "turn_1",
  ),
  event(
    6,
    "approval_requested",
    { decision_card_id: "card_1", action: "run_tests", summary: "Run tests" },
    "turn_1",
  ),
  event(
    7,
    "approval_resolved",
    { decision_card_id: "card_1", approved: true, resolution: "approved" },
    "turn_1",
  ),
  event(8, "sub_agent_updated", { sub_agent_id: "sa_1", role: "Explorer" }),
  event(9, "context_usage_updated", { used_tokens: 50, max_tokens: 200 }),
  event(10, "comms_room_opened", { room_id: "room_1", title: "Sync" }),
  event(11, "comms_room_opened", { room_id: "room_2", title: "Review" }),
  event(12, "question_requested", { question_id: "q_1" }),
  event(
    13,
    "checkpoint_created",
    { checkpoint_ref: "ref_1", commit_sha: "abc" },
    "turn_1",
  ),
  event(14, "question_answered", { question_id: "q_1" }),
  event(15, "comms_room_closed", { room_id: "room_1", title: "Sync" }),
  event(16, "sub_agent_updated", { sub_agent_id: "sa_1", status: "completed" }),
  event(17, "turn_completed", { final_text: "All done" }, "turn_1"),
  event(18, "context_compacted", { used_tokens: 20, max_tokens: 200 }),
  event(19, "turn_started", {}, "turn_2"),
  event(20, "delta_text", { delta: "Next" }, "turn_2"),
  event(
    21,
    "approval_requested",
    { decision_card_id: "card_2", action: "deploy_staging", summary: "Ship" },
    "turn_2",
  ),
];
const TURNS = [turn("turn_1", 1, "queued"), turn("turn_2", 2, "queued")];

/** The state with maps as lists, so that comparing it also compares their order. */
const listed = (state: DerivedChatRuntimeState) =>
  Object.fromEntries(
    Object.entries(state).map(([key, value]) => [
      key,
      value instanceof Map ? [...value] : value,
    ]),
  );

describe("deriveChatRuntimeState", () => {
  it("folds a chat's events into what its transcript shows", () => {
    expect(listed(deriveChatRuntimeState(TURNS, TIMELINE))).toMatchObject({
      turnStatuses: [
        ["turn_1", "completed"],
        ["turn_2", "awaiting_approval"],
      ],
      streamingTextByTurn: [
        ["turn_1", "Looking around"],
        ["turn_2", "Next"],
      ],
      finalTextByTurn: [["turn_1", "All done"]],
      errorByTurn: [],
      toolCalls: [
        {
          callId: "c1",
          kind: "command",
          status: "failed",
          startedSummary: "ls",
          completedSummary: "exit 1",
          createdAt: at(3),
          completedAt: at(5),
        },
      ],
      approvals: [
        { decisionCardId: "card_1", status: "approved", summary: "Run tests" },
        { decisionCardId: "card_2", status: "pending", summary: "Ship" },
      ],
      checkpointsByTurn: [
        ["turn_1", { checkpointRef: "ref_1", commitSha: "abc" }],
      ],
      commsRoomsOpened: [{ roomId: "room_2" }],
      commsRoomsClosed: [{ roomId: "room_1" }],
      questionStatuses: [["q_1", "answered"]],
      activeTurn: { id: "turn_2", turnSeq: 2, status: "awaiting_approval" },
      queuedTurns: [],
      latestEventSeq: 21,
      contextUsage: { used_tokens: 20, max_tokens: 200, percent_used: 10 },
      subAgents: [{ id: "sa_1", status: "completed", completed_at: at(16) }],
    });
  });

  it("does not depend on the order or number of deliveries", () => {
    const expected = listed(deriveChatRuntimeState(TURNS, TIMELINE));
    const deliveries = [
      [...TIMELINE].reverse(),
      [...TIMELINE, ...TIMELINE],
      // A replay that overlaps what was already streamed.
      [...TIMELINE.slice(8), ...TIMELINE.slice(0, 15)],
      ...Array.from({ length: 50 }, (_, seed) =>
        shuffled([...TIMELINE, ...TIMELINE.slice(seed % 21)], seed),
      ),
    ];
    for (const events of deliveries) {
      expect(
        listed(
          deriveChatRuntimeState(
            Object.freeze([...TURNS].reverse()),
            Object.freeze(events),
          ),
        ),
      ).toEqual(expected);
    }
  });

  it("keeps the first of two different events with one sequence number", () => {
    const state = deriveChatRuntimeState(
      [],
      [
        event(1, "delta_text", { delta: "first" }, "turn_1"),
        event(1, "delta_text", { delta: "second" }, "turn_1"),
        event(1, "turn_failed", { error: "boom" }, "turn_1"),
      ],
    );
    expect([...state.streamingTextByTurn]).toEqual([["turn_1", "first"]]);
    expect([...state.errorByTurn]).toEqual([]);
  });

  it("only ever moves forward as events arrive", () => {
    let previous = deriveChatRuntimeState(TURNS, []);
    for (let count = 1; count <= TIMELINE.length; count += 1) {
      const next = deriveChatRuntimeState(TURNS, TIMELINE.slice(0, count));
      expect(next.latestEventSeq).toBe(count);
      for (const [id, text] of previous.streamingTextByTurn) {
        expect(next.streamingTextByTurn.get(id)!.startsWith(text)).toBe(true);
      }
      for (const [id, status] of previous.turnStatuses) {
        if (isTerminalTurnStatus(status)) {
          expect(next.turnStatuses.get(id)).toBe(status);
        } else if (status !== "queued") {
          expect(next.turnStatuses.get(id)).not.toBe("queued");
        }
      }
      expect(next.toolCalls.length).toBeGreaterThanOrEqual(
        previous.toolCalls.length,
      );
      expect(next.approvals.length).toBeGreaterThanOrEqual(
        previous.approvals.length,
      );
      previous = next;
    }
  });

  it.each([
    ["turn_completed", "completed"],
    ["turn_interrupted", "interrupted"],
    ["turn_failed", "failed"],
  ] as const)("does not restart a turn after %s", (eventType, status) => {
    const state = deriveChatRuntimeState(
      [turn("turn_1", 1, "running")],
      [
        event(1, eventType, {}, "turn_1"),
        event(2, "turn_started", {}, "turn_1"),
        event(3, "delta_text", { delta: "late" }, "turn_1"),
        event(
          4,
          "approval_requested",
          { decision_card_id: "card_1" },
          "turn_1",
        ),
      ],
    );
    expect(state.turnStatuses.get("turn_1")).toBe(status);
    expect(state.activeTurn).toBeNull();
    expect(state.approvals).toMatchObject([
      { status: "rejected", resolution: "expired" },
    ]);
  });

  it.each(["completed", "interrupted", "failed", "unavailable"] as const)(
    "keeps a turn fetched as %s while its events are replayed",
    (status) => {
      const state = deriveChatRuntimeState(
        [turn("turn_1", 1, status)],
        TIMELINE.slice(0, 6),
      );
      expect(state.turnStatuses.get("turn_1")).toBe(status);
      expect(state.activeTurn).toBeNull();
    },
  );

  it("fills in a tool call whose end arrived before its start", () => {
    const [started, completed] = [TIMELINE[2]!, TIMELINE[4]!];
    const endOnly = deriveChatRuntimeState([], [completed]);
    expect(endOnly.toolCalls).toMatchObject([
      { callId: "c1", status: "failed", createdAt: at(5) },
    ]);
    const both = deriveChatRuntimeState([], [completed, started]);
    expect(both.toolCalls).toHaveLength(1);
    expect(both.toolCalls[0]).toMatchObject({
      status: "failed",
      startedSummary: "ls",
      createdAt: at(3),
      completedAt: at(5),
    });
  });

  it("keeps the same call ID in two turns apart", () => {
    const state = deriveChatRuntimeState(
      [],
      [
        event(1, "tool_call_started", { call_id: "c1" }, "turn_1"),
        event(2, "tool_call_started", { call_id: "c1" }, "turn_2"),
        event(3, "tool_call_completed", { call_id: "c1" }, "turn_2"),
      ],
    );
    expect(
      state.toolCalls.map(({ turnId, status }) => [turnId, status]),
    ).toEqual([
      ["turn_1", "running"],
      ["turn_2", "succeeded"],
    ]);
  });

  it("never reopens a settled question", () => {
    const state = deriveChatRuntimeState(
      [],
      [
        event(1, "question_answered", { question_id: "q_1" }),
        event(2, "question_requested", { question_id: "q_1" }),
        event(3, "question_answered", {
          question_id: "q_2",
          status: "dismissed",
        }),
        event(4, "question_requested", { question_id: "q_2" }),
      ],
    );
    expect([...state.questionStatuses]).toEqual([
      ["q_1", "answered"],
      ["q_2", "dismissed"],
    ]);
  });

  it("never lists a closed room as open, even if it is announced again", () => {
    const state = deriveChatRuntimeState(
      [],
      [
        event(1, "comms_room_closed", { room_id: "room_1" }),
        event(2, "comms_room_opened", { room_id: "room_1", title: "Sync" }),
      ],
    );
    expect(state.commsRoomsOpened).toEqual([]);
    expect(state.commsRoomsClosed).toHaveLength(1);
  });

  it("adds nothing when events a fetched snapshot includes are replayed", () => {
    const live = deriveChatRuntimeState(TURNS, TIMELINE);
    const snapshot = {
      asOfSeq: live.latestEventSeq,
      contextUsage: live.contextUsage,
      subAgents: live.subAgents,
    };
    for (const events of [
      [],
      TIMELINE,
      // Only old pages, which on their own would take the chat back in time.
      TIMELINE.slice(0, 9),
      TIMELINE.slice(7, 8),
    ]) {
      const state = deriveChatRuntimeState(TURNS, events, snapshot);
      expect(state.contextUsage).toEqual(live.contextUsage);
      expect(state.subAgents).toEqual(live.subAgents);
    }

    // An event after the snapshot still counts.
    const next = deriveChatRuntimeState(
      TURNS,
      [
        ...TIMELINE,
        event(22, "context_usage_updated", { used_tokens: 80, max_tokens: 200 }),
        event(23, "sub_agent_updated", { sub_agent_id: "sa_2", status: "failed" }),
      ],
      snapshot,
    );
    expect(next.contextUsage).toMatchObject({
      percent_used: 40,
      compacted_at: live.contextUsage!.compacted_at,
    });
    expect(next.subAgents.map(({ id, status }) => [id, status])).toEqual([
      ["sa_1", "completed"],
      ["sa_2", "failed"],
    ]);
  });

  it.each([
    {
      snapshot: { asOfSeq: 4, contextUsageAsOfSeq: 6 },
      usageFrom: [7],
      subAgentsFrom: [5, 6, 7],
    },
    {
      snapshot: { asOfSeq: 6, contextUsageAsOfSeq: 4 },
      usageFrom: [5, 6, 7],
      subAgentsFrom: [7],
    },
  ])(
    "tracks context usage and sub-agents from their own snapshot times, $snapshot",
    ({ snapshot, usageFrom, subAgentsFrom }) => {
      /** Which of the events numbered 3 to 7 count, each arriving on its own. */
      const counted = (
        type: string,
        payload: unknown,
        counts: (state: DerivedChatRuntimeState) => boolean,
      ) =>
        [3, 4, 5, 6, 7].filter((seq) =>
          counts(
            deriveChatRuntimeState([], [event(seq, type, payload)], snapshot),
          ),
        );
      for (const type of ["context_usage_updated", "context_compacted"]) {
        expect(
          counted(
            type,
            { used_tokens: 10, max_tokens: 100 },
            (state) => state.contextUsage !== null,
          ),
          type,
        ).toEqual(usageFrom);
      }
      expect(
        counted(
          "sub_agent_updated",
          { sub_agent_id: "sa_1" },
          (state) => state.subAgents.length > 0,
        ),
      ).toEqual(subAgentsFrom);
    },
  );

  it("keeps context usage within its bounds and ignores unusable numbers", () => {
    const usage = (payload: unknown) =>
      deriveChatRuntimeState([], [event(1, "context_usage_updated", payload)])
        .contextUsage;
    expect(usage({ used_tokens: 300, max_tokens: 200 })?.percent_used).toBe(100);
    expect(usage({ used_tokens: -5, max_tokens: 200 })).toMatchObject({
      used_tokens: 0,
      percent_used: 0,
    });
    for (const payload of [
      {},
      { used_tokens: 5 },
      { used_tokens: 5, max_tokens: 0 },
      { used_tokens: "5", max_tokens: 200 },
      { used_tokens: Number.NaN, max_tokens: 200 },
    ]) {
      expect(usage(payload)).toBeNull();
    }
  });

  it("picks the running turn over queued ones, then the first queued", () => {
    const active = (...turns: AgentChatTurnItem[]) => {
      const state = deriveChatRuntimeState(turns, []);
      return [state.activeTurn?.id, state.queuedTurns.map(({ id }) => id)];
    };
    const queued = turn("turn_2", 2, "queued");
    const queuedLater = turn("turn_3", 3, "queued");
    expect(active(queuedLater, turn("turn_1", 1, "running"), queued)).toEqual([
      "turn_1",
      ["turn_2", "turn_3"],
    ]);
    expect(active(queuedLater, turn("turn_1", 1, "completed"), queued)).toEqual(
      ["turn_2", ["turn_2", "turn_3"]],
    );
    expect(active(turn("turn_1", 1, "completed"))).toEqual([undefined, []]);
  });

  it("follows a turn that the turn list does not have yet", () => {
    const state = deriveChatRuntimeState(
      [turn("turn_1", 1, "completed")],
      [event(1, "turn_started", {}, "turn_new")],
    );
    expect(state.activeTurn).toEqual({
      id: "turn_new",
      turnSeq: 2,
      status: "running",
    });
  });

  it("takes errors and checkpoints from the turns until an event updates them", () => {
    const turns = [
      turn("turn_1", 1, "failed", {
        error_summary: "Fetched error",
        checkpoint_ref: "ref_fetched",
      }),
    ];
    const fetched = deriveChatRuntimeState(turns, []);
    expect(fetched.errorByTurn.get("turn_1")).toBe("Fetched error");
    expect(fetched.checkpointsByTurn.get("turn_1")?.checkpointRef).toBe(
      "ref_fetched",
    );
    const live = deriveChatRuntimeState(turns, [
      event(1, "turn_failed", { error: "Live error" }, "turn_1"),
      event(2, "checkpoint_created", { checkpoint_ref: "ref_live" }, "turn_1"),
    ]);
    expect(live.errorByTurn.get("turn_1")).toBe("Live error");
    expect(live.checkpointsByTurn.get("turn_1")?.checkpointRef).toBe("ref_live");
  });

  it.each([
    ["without a turn", undefined],
    ["of a turn", "turn_bad"],
  ])("survives any event %s with a payload of the wrong shape", (_, turnId) => {
    const types = [...new Set(TIMELINE.map((item) => item.event_type))];
    const payloads = [
      null,
      "text",
      7,
      [],
      {
        delta: 1,
        final_text: {},
        partial_text: [],
        error: 1,
        checkpoint_ref: {},
        call_id: {},
        tool_name: 1,
        succeeded: 0,
        decision_card_id: 1,
        action: [],
        approved: "yes",
        room_id: [],
        question_id: null,
        sub_agent_id: 1,
        used_tokens: "5",
        max_tokens: "5",
      },
    ];
    const events = [...types, "turn_interrupted", "turn_failed", "unknown"]
      .flatMap((type) => payloads.map((payload) => [type, payload] as const))
      .map(([type, payload], index) => event(index + 1, type, payload, turnId));
    const sent = (type: string) =>
      events.filter((item) => item.event_type === type);
    const each = (type: string, card: object) =>
      sent(type).map(({ seq }) => ({ seq, turnId, ...card }));

    const state = listed(deriveChatRuntimeState([], events));
    expect(state).toMatchObject({
      // Only the kind of an event moves its turn on. The last one here is a failure.
      turnStatuses: turnId ? [[turnId, "failed"]] : [],
      streamingTextByTurn: [],
      finalTextByTurn: [],
      errorByTurn: [],
      checkpointsByTurn: [],
      commsRoomsOpened: [],
      commsRoomsClosed: [],
      questionStatuses: [],
      subAgents: [],
      activeTurn: null,
      latestEventSeq: events.length,
    });
    // What cannot be matched to a call or a decision card is listed by itself.
    expect(state.toolCalls).toMatchObject([
      ...each("tool_call_started", { toolName: "tool", status: "running" }),
      ...each("tool_call_completed", { toolName: "tool", status: "succeeded" }),
    ]);
    expect(state.approvals).toMatchObject([
      ...each("approval_requested", {
        action: "action",
        summary: "Approval required",
        // The end of a turn expires what it still asked for.
        status: turnId ? "rejected" : "pending",
      }),
      // Only a real `true` counts as an approval.
      ...each("approval_resolved", {
        action: "policy_gate",
        summary: "Action blocked by safety policy.",
        status: "rejected",
      }),
    ]);
    expect(state.contextUsage).toEqual({
      used_tokens: 0,
      max_tokens: 200_000,
      percent_used: 0,
      compacted_at: sent("context_compacted").at(-1)!.created_at,
    });
  });

  it("is empty for a new chat", () => {
    expect(listed(deriveChatRuntimeState([], []))).toEqual({
      turnStatuses: [],
      streamingTextByTurn: [],
      finalTextByTurn: [],
      errorByTurn: [],
      toolCalls: [],
      approvals: [],
      checkpointsByTurn: [],
      commsRoomsOpened: [],
      commsRoomsClosed: [],
      questionStatuses: [],
      activeTurn: null,
      queuedTurns: [],
      latestEventSeq: 0,
      contextUsage: null,
      subAgents: [],
    });
  });
});

// --- Small helpers ----------------------------------------------------------

describe("chat autonomy modes", () => {
  const values = (modes: typeof CHAT_AUTONOMY_MODES) =>
    modes.map((mode) => mode.value);

  it("lists the modes from strictest to freest, labelled consistently", () => {
    expect(CHAT_AUTONOMY_MODES.map((mode) => mode.rank)).toEqual([0, 1, 2, 3, 4]);
    for (const mode of CHAT_AUTONOMY_MODES) {
      expect(autonomyModeRank(mode.value)).toBe(mode.rank);
      expect(formatAutonomyModeLabel(mode.value)).toBe(mode.label);
    }
  });

  it("treats a missing mode as approval-required", () => {
    expect(autonomyModeRank(undefined)).toBe(
      autonomyModeRank("approval_required"),
    );
    expect(formatAutonomyModeLabel(undefined)).toBe("Approval-Required");
  });

  it("offers auto-approve only where the harness supports it", () => {
    expect(values(getSupportedAutonomyModes("codex"))).toContain("auto_approve");
    expect(values(getSupportedAutonomyModes(undefined))).toContain(
      "auto_approve",
    );
    for (const runtime of ["antigravity", "cursor_cloud"] as const) {
      expect(values(getSupportedAutonomyModes(runtime))).toEqual([
        "plan_read_only",
        "approval_required",
        "auto_edit",
        "full_access",
      ]);
    }
  });

  it.each<[ChatAutonomyMode | undefined, ChatAutonomyMode[]]>([
    ["plan_read_only", ["plan_read_only"]],
    [undefined, ["plan_read_only", "approval_required"]],
    ["auto_approve", ["plan_read_only", "approval_required", "auto_edit"]],
  ])("never lets a chat exceed an agent's %s mode", (mode, allowed) => {
    expect(values(allowedAutonomyStepDownOptions(mode, "antigravity"))).toEqual(
      allowed,
    );
  });
});

describe("snoozing a chat", () => {
  const now = new Date(2026, 11, 31, 22, 15);

  it("computes presets from the current local time", () => {
    const until = (preset: Parameters<typeof computeSnoozeUntilIso>[0]) =>
      new Date(computeSnoozeUntilIso(preset, now));
    expect(until("1h")).toEqual(new Date(2026, 11, 31, 23, 15));
    expect(until("4h")).toEqual(new Date(2027, 0, 1, 2, 15));
    expect(until("tomorrow")).toEqual(new Date(2027, 0, 1, 9, 0));
    expect(now).toEqual(new Date(2026, 11, 31, 22, 15));
  });

  it("suggests a custom time two hours ahead that it then accepts", () => {
    const suggested = defaultCustomSnoozeInputValue(now);
    expect(suggested).toBe("2027-01-01T00:15");
    expect(parseCustomSnoozeIso(suggested, now)).toEqual({
      ok: true,
      iso: new Date(2027, 0, 1, 0, 15).toISOString(),
    });
  });

  it("is snoozed only while active and before the time is up", () => {
    const until = Date.parse(at(10));
    const snoozed = session({ snoozed_until: at(10) });
    expect(isSessionSnoozed(snoozed, until - 1)).toBe(true);
    expect(isSessionSnoozed(snoozed, until)).toBe(false);
    expect(
      isSessionSnoozed(
        session({ status: "archived", snoozed_until: at(10) }),
        until - 1,
      ),
    ).toBe(false);
    expect(
      isSessionSnoozed(session({ snoozed_until: "soon" }), until - 1),
    ).toBe(false);
  });
});

describe("classifySessionBucket", () => {
  const now = Date.parse(at(5));
  const later = at(10);

  it.each<[string, Partial<AgentChatSessionSummary>]>([
    ["archived", { status: "archived", pinned: true, unread_count: 3 }],
    ["snoozed", { snoozed_until: later, pinned: true, needs_attention: true }],
    ["attention", { pinned: true, unread_count: 1 }],
    ["attention", { needs_attention: true }],
    ["attention", { pending_question_count: 1 }],
    ["attention", { pending_approval_count: 1 }],
    ["pinned", { pinned: true }],
    ["active", {}],
  ])("puts a chat in %s for %j", (bucket, overrides) => {
    expect(classifySessionBucket(session(overrides), now)).toBe(bucket);
  });

  it("counts unread events from the cursors when the server sent no count", () => {
    const counted = (overrides: Partial<AgentChatSessionSummary>) =>
      getSessionUnreadCount(session({ unread_count: undefined, ...overrides }));
    expect(counted({ latest_event_seq: 9, last_read_seq: 4 })).toBe(5);
    expect(counted({ latest_event_seq: 4, last_read_seq: 9 })).toBe(0);
    expect(counted({ latest_event_seq: 4, last_read_seq: undefined })).toBe(4);
    expect(counted({ unread_count: -1, latest_event_seq: 6 })).toBe(1);
    expect(counted({ unread_count: 0, latest_event_seq: 9 })).toBe(0);
  });
});

describe("compact numbers and times", () => {
  it.each([
    [-5, "0"],
    [Number.NaN, "0"],
    [0.4, "0"],
    [999, "999"],
    [1_000, "1k"],
    [1_500, "2k"],
    [1_000_000, "1M"],
    [1_250_000, "1.3M"],
  ])("formats %d tokens as %s", (tokens, label) => {
    expect(formatCompactTokens(tokens)).toBe(label);
  });

  const MINUTE = 60;
  const HOUR = 60 * MINUTE;
  const DAY = 24 * HOUR;
  it.each([
    [-30, "now"],
    [59, "now"],
    [MINUTE, "1m"],
    [HOUR - 1, "59m"],
    [HOUR, "1h"],
    [DAY - 1, "23h"],
    [DAY, "1d"],
    [14 * DAY - 1, "13d"],
    [14 * DAY, "2w"],
  ])("formats %d seconds ago as %s", (seconds, label) => {
    const now = Date.parse(at(0));
    expect(
      formatCompactElapsed(new Date(now - seconds * 1000).toISOString(), now),
    ).toBe(label);
  });

  it("shows no elapsed time for a missing or invalid one", () => {
    expect(formatCompactElapsed(undefined)).toBe("");
    expect(formatCompactElapsed("yesterday")).toBe("");
  });

  it("shows no turn duration unless the turn ended after it started", () => {
    expect(formatTurnWorkDuration(at(0), at(2))).toBe("2m");
    expect(formatTurnWorkDuration(at(0), at(0))).toBe("<1s");
    expect(formatTurnWorkDuration(at(2), at(0))).toBeNull();
    expect(formatTurnWorkDuration(at(0), null)).toBeNull();
    expect(formatTurnWorkDuration(undefined, at(0))).toBeNull();
    expect(formatTurnWorkDuration("soon", at(0))).toBeNull();
  });
});

describe("tool names", () => {
  it.each([
    ["mcp__dispatch__open_agent_room", "open_agent_room"],
    ["mcp__github__create_issue", "github:create_issue"],
    ["MCP Tool: dispatch/open_agent_room", "open_agent_room"],
    ["MCP: dispatch-open_agent_room", "open_agent_room"],
    ["dispatch:open_agent_room", "open_agent_room"],
    ["dispatch-tools:list", "dispatch-tools:list"],
    ["MCP Tool", "MCP Tool"],
    ["read_file", "read_file"],
    ["", ""],
  ])("unwraps %j to %j, and only once", (wrapped, name) => {
    expect(stripMcpToolWrapper(wrapped)).toBe(name);
    expect(stripMcpToolWrapper(name)).toBe(name);
  });

  it("tells identifiers from words", () => {
    expect(isToolIdentifier("open_agent_room")).toBe(true);
    expect(isToolIdentifier("github:create")).toBe(true);
    expect(isToolIdentifier("Web Search")).toBe(false);
    expect(isToolIdentifier("Reasoning")).toBe(false);
  });
});

describe("isRoomBridgeMessage", () => {
  const message = (
    role: AgentChatMessageItem["role"],
    content: string,
  ): AgentChatMessageItem => ({
    id: "msg_1",
    session_id: "chat_1",
    seq: 1,
    role,
    content,
    status: "completed",
    created_at: at(0),
  });

  it("recognizes only the server's own wake-up message", () => {
    const text = "[System Bridge: room closed] Agreed to ship.";
    expect(isRoomBridgeMessage(message("owner", text))).toBe(true);
    expect(isRoomBridgeMessage(message("agent", text))).toBe(false);
    expect(isRoomBridgeMessage(message("owner", `Why "${text}"?`))).toBe(false);
  });
});
