import { describe, expect, it } from "vitest";
import { makeQuestion } from "../test/agentQuestionFixture";
import type {
  AgentChatEventItem,
  AgentChatMessageItem,
  AgentChatSessionSummary,
  AgentChatTurnItem,
  OrgChatStreamEvent,
} from "../types";
import {
  buildChatTranscript,
  classifyToolCall,
  deriveChatRuntimeState,
  formatCompactTokens,
  formatTurnWorkDuration,
  isSessionAttentionOrUnread,
  mergeOrgStreamEvent,
  mergeSessionSummary,
  parseCustomSnoozeIso,
  reconcileOrgChatEvent,
  subAgentDetails,
} from "./chatRuntime";

const TS = "2026-12-20T12:00:00Z";

function makeEvent(
  seq: number,
  eventType: string,
  payload: unknown,
  turnId?: string,
): AgentChatEventItem {
  return {
    org_id: "org_demo",
    session_id: "chat_1",
    seq,
    turn_id: turnId,
    event_type: eventType,
    payload,
    created_at: TS,
  };
}

describe("chatRuntime state machine & helpers", () => {
  it("deduplicates duplicate seq events before folding delta_text", () => {
    const turns: AgentChatTurnItem[] = [
      {
        id: "turn_1",
        session_id: "chat_1",
        turn_seq: 1,
        mode: "send",
        status: "running",
        created_at: TS,
      },
    ];
    const events = [
      makeEvent(1, "delta_text", { delta: "Hello " }, "turn_1"),
      makeEvent(1, "delta_text", { delta: "Hello " }, "turn_1"),
      makeEvent(2, "delta_text", { delta: "world" }, "turn_1"),
    ];

    const state = deriveChatRuntimeState(turns, events);
    expect(state.streamingTextByTurn.get("turn_1")).toBe("Hello world");
  });

  it("surfaces cardless policy-blocked approval_resolved events", () => {
    const events = [
      makeEvent(
        1,
        "approval_resolved",
        {
          approved: false,
          resolution: "policy_denied",
          reason: "Product policy blocks deploy_production.",
        },
        "turn_1",
      ),
    ];

    const state = deriveChatRuntimeState([], events);
    expect(state.approvals).toHaveLength(1);
    expect(state.approvals[0]).toMatchObject({
      status: "rejected",
      resolution: "policy_denied",
      reason: "Product policy blocks deploy_production.",
    });
  });

  it.each([
    "auto_approved",
    "auto_approved_read_only_inspection",
    "auto_approved_workspace_command",
    "auto_approved_dispatch_mcp",
    "auto_approved_full_access",
  ])("creates no approval card for a cardless %s resolution", (resolution) => {
    const state = deriveChatRuntimeState(
      [],
      [
        makeEvent(
          1,
          "approval_resolved",
          { approved: true, resolution, reason: "Allowed automatically." },
          "turn_1",
        ),
      ],
    );
    expect(state.approvals).toEqual([]);
  });

  it("keeps one card for a command the owner approved, among auto-approvals", () => {
    const events = [
      makeEvent(
        1,
        "approval_resolved",
        { approved: true, resolution: "auto_approved_workspace_command" },
        "turn_1",
      ),
      makeEvent(
        2,
        "approval_requested",
        {
          decision_card_id: "card_1",
          action: "run_command",
          summary: "Run the release script",
        },
        "turn_1",
      ),
      makeEvent(
        3,
        "approval_resolved",
        { decision_card_id: "card_1", approved: true, resolution: "approved" },
        "turn_1",
      ),
    ];

    const pending = deriveChatRuntimeState([], events.slice(0, 2));
    expect(pending.approvals).toHaveLength(1);
    expect(pending.approvals[0]).toMatchObject({
      decisionCardId: "card_1",
      status: "pending",
    });

    const resolved = deriveChatRuntimeState([], events);
    expect(resolved.approvals).toHaveLength(1);
    expect(resolved.approvals[0]).toMatchObject({
      decisionCardId: "card_1",
      summary: "Run the release script",
      status: "approved",
      resolution: "approved",
    });
  });

  it("expires orphaned pending approvals on terminal turns and keeps multi-approval turns awaiting until all resolve", () => {
    // 1. Multi-approval turn stays awaiting_approval when only 1 of 2 cards resolves.
    const multiEvents = [
      makeEvent(
        1,
        "approval_requested",
        {
          decision_card_id: "card_1",
          action: "run_tests",
          summary: "Run tests",
        },
        "turn_live",
      ),
      makeEvent(
        2,
        "approval_requested",
        {
          decision_card_id: "card_2",
          action: "push_code",
          summary: "Push branch",
        },
        "turn_live",
      ),
      makeEvent(
        3,
        "approval_resolved",
        {
          decision_card_id: "card_1",
          approved: true,
          resolution: "approved",
        },
        "turn_live",
      ),
    ];
    const multiTurns: AgentChatTurnItem[] = [
      {
        id: "turn_live",
        session_id: "chat_1",
        turn_seq: 1,
        mode: "send",
        status: "running",
        created_at: TS,
      },
    ];
    const multiState = deriveChatRuntimeState(multiTurns, multiEvents);
    expect(multiState.turnStatuses.get("turn_live")).toBe("awaiting_approval");
    expect(multiState.activeTurn?.status).toBe("awaiting_approval");

    // 2. When the turn terminates, remaining pending approval card is expired/rejected.
    const terminalState = deriveChatRuntimeState(multiTurns, [
      ...multiEvents,
      makeEvent(4, "turn_interrupted", { reason: "stopped" }, "turn_live"),
    ]);
    expect(terminalState.turnStatuses.get("turn_live")).toBe("interrupted");
    expect(terminalState.approvals[1]?.status).toBe("rejected");
    expect(terminalState.approvals[1]?.resolution).toBe("expired");
  });

  it("preserves durable unavailable turn status when turn_failed event is also present", () => {
    const turns: AgentChatTurnItem[] = [
      {
        id: "turn_unavail",
        session_id: "chat_1",
        turn_seq: 1,
        mode: "send",
        status: "unavailable",
        created_at: TS,
      },
    ];
    const events = [
      makeEvent(
        1,
        "turn_failed",
        { error: "Provider not configured", retryable: false },
        "turn_unavail",
      ),
    ];

    const state = deriveChatRuntimeState(turns, events);
    expect(state.turnStatuses.get("turn_unavail")).toBe("unavailable");
    expect(state.errorByTurn.get("turn_unavail")).toBe(
      "Provider not configured",
    );
  });

  it("validates custom snooze timestamps strictly in the future", () => {
    const now = new Date("2026-12-20T12:00:00Z");
    expect(parseCustomSnoozeIso("", now).ok).toBe(false);
    expect(parseCustomSnoozeIso("not-a-date", now).ok).toBe(false);
    expect(parseCustomSnoozeIso("2026-12-20T11:59:00Z", now).ok).toBe(false);
    const future = parseCustomSnoozeIso("2026-12-20T14:30:00Z", now);
    expect(future).toEqual({ ok: true, iso: "2026-12-20T14:30:00.000Z" });
  });

  it("reconciles OrgChatStreamEvent monotonically by sequence and timestamp without wall-clock regressions", () => {
    const baseSession: AgentChatSessionSummary = {
      id: "chat_1",
      org_id: "org_demo",
      agent_id: "agent_1",
      agent_name: "Codex",
      agent_role: "Engineer",
      agent_runtime_kind: "codex",
      agent_status: "active",
      scope_kind: "workspace",
      title: "Session",
      pinned: false,
      status: "active",
      needs_attention: false,
      last_read_seq: 5,
      latest_event_seq: 5,
      unread_count: 0,
      message_count: 2,
      created_at: TS,
      updated_at: "2026-12-20T12:05:00Z",
      last_message_at: TS,
    };

    // Stale SSE event behind fetched session must NOT regress read state or re-add unread count.
    const staleEvent: OrgChatStreamEvent = {
      org_id: "org_demo",
      session_id: "chat_1",
      kind: "turn_completed",
      needs_attention: true,
      last_read_seq: 2,
      latest_event_seq: 4,
      unread_count: 2,
      timestamp: "2026-12-20T12:04:00Z",
    };
    expect(reconcileOrgChatEvent(baseSession, staleEvent)).toEqual(baseSession);

    // Newer sequence advances unread count and attention cleanly.
    const newerEvent: OrgChatStreamEvent = {
      org_id: "org_demo",
      session_id: "chat_1",
      kind: "turn_completed",
      needs_attention: true,
      last_read_seq: 5,
      latest_event_seq: 7,
      unread_count: 2,
      timestamp: "2026-12-20T12:06:00Z",
    };
    const reconciled = reconcileOrgChatEvent(baseSession, newerEvent);
    expect(reconciled.latest_event_seq).toBe(7);
    expect(reconciled.unread_count).toBe(2);
    expect(reconciled.needs_attention).toBe(true);

    // Merging older event onto newer cached stream event keeps the newer one.
    expect(mergeOrgStreamEvent(newerEvent, staleEvent)).toEqual(newerEvent);

    // Same-second equal-sequence event must NOT overwrite fetched session state (requires strict >).
    const sameSecondEvent: OrgChatStreamEvent = {
      org_id: "org_demo",
      session_id: "chat_1",
      kind: "session_updated",
      needs_attention: true,
      last_read_seq: 5,
      latest_event_seq: 5,
      unread_count: 0,
      snoozed_until: "2026-12-25T00:00:00Z",
      timestamp: "2026-12-20T12:05:00Z",
    };
    expect(reconcileOrgChatEvent(baseSession, sameSecondEvent)).toEqual(
      baseSession,
    );

    // Out-of-order event with newer timestamp but older seq must NOT overwrite needs_attention or snoozed_until.
    const olderSeqNewerTs: OrgChatStreamEvent = {
      org_id: "org_demo",
      session_id: "chat_1",
      kind: "session_updated",
      needs_attention: false,
      last_read_seq: 5,
      latest_event_seq: 6,
      unread_count: 1,
      snoozed_until: "2026-12-26T00:00:00Z",
      timestamp: "2026-12-20T12:07:00Z",
    };
    expect(mergeOrgStreamEvent(newerEvent, olderSeqNewerTs)).toEqual(
      newerEvent,
    );
  });

  it("merges session mutation/read responses monotonically via mergeSessionSummary", () => {
    const base: AgentChatSessionSummary = {
      id: "chat_1",
      org_id: "org_demo",
      agent_id: "agent_1",
      agent_name: "Codex",
      agent_role: "Engineer",
      agent_runtime_kind: "codex",
      agent_status: "active",
      scope_kind: "workspace",
      title: "Session",
      pinned: false,
      status: "active",
      needs_attention: false,
      last_read_seq: 10,
      latest_event_seq: 10,
      unread_count: 0,
      message_count: 4,
      created_at: TS,
      updated_at: "2026-12-20T12:10:00.000Z",
      last_message_at: TS,
    };

    // (a) Same-ms partial read (last_read_seq: 5) resolving after caught-up read (last_read_seq: 10)
    //     keeps last_read_seq: 10, unread_count: 0, and needs_attention: false.
    const sameMsPartialRead: AgentChatSessionSummary = {
      ...base,
      last_read_seq: 5,
      latest_event_seq: 10,
      unread_count: 5,
      needs_attention: true,
      updated_at: "2026-12-20T12:10:00.000Z",
    };
    const mergedPartial = mergeSessionSummary(base, sameMsPartialRead);
    expect(mergedPartial.last_read_seq).toBe(10);
    expect(mergedPartial.latest_event_seq).toBe(10);
    expect(mergedPartial.unread_count).toBe(0);
    expect(mergedPartial.needs_attention).toBe(false);

    // (b) Stale read resolving after manual Mark Unread (newer updated_at) preserves needs_attention: true.
    const afterManualUnread: AgentChatSessionSummary = {
      ...base,
      needs_attention: true,
      updated_at: "2026-12-20T12:11:00.000Z",
    };
    const staleReadRes: AgentChatSessionSummary = {
      ...base,
      needs_attention: false,
      updated_at: "2026-12-20T12:10:00.000Z",
    };
    const mergedAfterUnread = mergeSessionSummary(
      afterManualUnread,
      staleReadRes,
    );
    expect(mergedAfterUnread.needs_attention).toBe(true);
    expect(mergedAfterUnread.updated_at).toBe("2026-12-20T12:11:00.000Z");

    // (c) Newer Pin/Snooze PATCH resolving while prev has a newer latest_event_seq with needs_attention: true
    //     keeps the new pin/snooze metadata AND preserves prev's newer latest_event_seq, unread_count, and needs_attention.
    const prevWithNewerEvent: AgentChatSessionSummary = {
      ...base,
      latest_event_seq: 12,
      last_read_seq: 10,
      unread_count: 2,
      needs_attention: true,
      pinned: false,
      updated_at: "2026-12-20T12:10:00.000Z",
    };
    const newerPinSnoozePatch: AgentChatSessionSummary = {
      ...base,
      latest_event_seq: 10,
      last_read_seq: 10,
      unread_count: 0,
      needs_attention: false,
      pinned: true,
      snoozed_until: "2026-12-21T09:00:00.000Z",
      updated_at: "2026-12-20T12:12:00.000Z",
    };
    const mergedPatch = mergeSessionSummary(
      prevWithNewerEvent,
      newerPinSnoozePatch,
    );
    expect(mergedPatch.pinned).toBe(true);
    expect(mergedPatch.snoozed_until).toBe("2026-12-21T09:00:00.000Z");
    expect(mergedPatch.latest_event_seq).toBe(12);
    expect(mergedPatch.last_read_seq).toBe(10);
    expect(mergedPatch.unread_count).toBe(2);
    expect(mergedPatch.needs_attention).toBe(true);

    // (d) Newer manual Mark Unread (`needs_attention: true`) under skewed `prevLatest > incLatest`
    //     when `prev.needs_attention` is false keeps `needs_attention: true`.
    const prevCleanNewerSeq: AgentChatSessionSummary = {
      ...base,
      latest_event_seq: 12,
      last_read_seq: 12,
      unread_count: 0,
      needs_attention: false,
      updated_at: "2026-12-20T12:10:00.000Z",
    };
    const newerMarkUnreadPatch: AgentChatSessionSummary = {
      ...base,
      latest_event_seq: 10,
      last_read_seq: 10,
      unread_count: 0,
      needs_attention: true,
      updated_at: "2026-12-20T12:12:00.000Z",
    };
    const mergedMarkUnread = mergeSessionSummary(
      prevCleanNewerSeq,
      newerMarkUnreadPatch,
    );
    expect(mergedMarkUnread.needs_attention).toBe(true);
    expect(mergedMarkUnread.latest_event_seq).toBe(12);
    expect(mergedMarkUnread.last_read_seq).toBe(12);

    // (e) Explicit mark-read clears `needs_attention` when incoming is timestamp-fresher and caught up.
    const prevUnread: AgentChatSessionSummary = {
      ...base,
      latest_event_seq: 10,
      last_read_seq: 8,
      unread_count: 2,
      needs_attention: true,
      updated_at: "2026-12-20T12:10:00.000Z",
    };
    const explicitMarkReadRes: AgentChatSessionSummary = {
      ...base,
      latest_event_seq: 10,
      last_read_seq: 10,
      unread_count: 0,
      needs_attention: false,
      updated_at: "2026-12-20T12:11:00.000Z",
    };
    const mergedExplicitRead = mergeSessionSummary(
      prevUnread,
      explicitMarkReadRes,
    );
    expect(mergedExplicitRead.needs_attention).toBe(false);
    expect(mergedExplicitRead.unread_count).toBe(0);

    // (f) Reverse skew (`prevIsFresher && incLatest > prevLatest`) preserves `incoming.needs_attention: true`
    //     symmetrically while keeping `prev`'s fresher metadata.
    const prevFresherMetaLowerSeq: AgentChatSessionSummary = {
      ...base,
      latest_event_seq: 10,
      last_read_seq: 10,
      unread_count: 0,
      needs_attention: false,
      pinned: true,
      updated_at: "2026-12-20T12:13:00.000Z",
    };
    const incHigherSeqAttention: AgentChatSessionSummary = {
      ...base,
      latest_event_seq: 12,
      last_read_seq: 10,
      unread_count: 2,
      needs_attention: true,
      pinned: false,
      updated_at: "2026-12-20T12:12:00.000Z",
    };
    const mergedReverseSkew = mergeSessionSummary(
      prevFresherMetaLowerSeq,
      incHigherSeqAttention,
    );
    expect(mergedReverseSkew.pinned).toBe(true);
    expect(mergedReverseSkew.latest_event_seq).toBe(12);
    expect(mergedReverseSkew.unread_count).toBe(2);
    expect(mergedReverseSkew.needs_attention).toBe(true);

    // (g) Strictly stale metadata-only PATCH (both older `updated_at` AND lower `latest_event_seq`)
    //     does NOT resurrect `needs_attention: true` on a caught-up fresher `prev`.
    const prevCaughtUpNewer: AgentChatSessionSummary = {
      ...base,
      latest_event_seq: 12,
      last_read_seq: 12,
      unread_count: 0,
      needs_attention: false,
      updated_at: "2026-12-20T12:15:00.000Z",
    };
    const strictlyStalePatch: AgentChatSessionSummary = {
      ...base,
      latest_event_seq: 8,
      last_read_seq: 5,
      unread_count: 3,
      needs_attention: true,
      updated_at: "2026-12-20T12:10:00.000Z",
    };
    const mergedStale = mergeSessionSummary(
      prevCaughtUpNewer,
      strictlyStalePatch,
    );
    expect(mergedStale.needs_attention).toBe(false);
    expect(mergedStale.latest_event_seq).toBe(12);
    expect(mergedStale.last_read_seq).toBe(12);
    expect(mergedStale.unread_count).toBe(0);

    // (h) pending_approval_count persists Needs input even when unread_count is 0.
    const withPendingApproval: AgentChatSessionSummary = {
      ...base,
      latest_event_seq: 12,
      last_read_seq: 12,
      unread_count: 0,
      needs_attention: false,
      pending_approval_count: 1,
      updated_at: "2026-12-20T12:16:00.000Z",
    };
    expect(isSessionAttentionOrUnread(withPendingApproval)).toBe(true);
    const resolvedOrgEvent: OrgChatStreamEvent = {
      org_id: "org_demo",
      session_id: "chat_1",
      kind: "approval_resolved",
      needs_attention: false,
      pending_approval_count: 0,
      last_read_seq: 13,
      latest_event_seq: 13,
      unread_count: 0,
      timestamp: "2026-12-20T12:17:00.000Z",
    };
    const afterResolve = reconcileOrgChatEvent(
      withPendingApproval,
      resolvedOrgEvent,
    );
    expect(afterResolve.pending_approval_count).toBe(0);
    expect(afterResolve.needs_attention).toBe(false);
    expect(isSessionAttentionOrUnread(afterResolve)).toBe(false);
  });

  it("formats compact token counts and folds context_usage_updated, context_compacted, and sub_agent_updated events", () => {
    expect(formatCompactTokens(850)).toBe("850");
    expect(formatCompactTokens(84_200)).toBe("84k");
    expect(formatCompactTokens(1_250_000)).toBe("1.3M");

    const state = deriveChatRuntimeState(
      [],
      [
        makeEvent(
          1,
          "context_usage_updated",
          { used_tokens: 84_000, max_tokens: 200_000, percent_used: 42 },
          "turn_1",
        ),
        makeEvent(
          2,
          "sub_agent_updated",
          {
            sub_agent_id: "sa_1",
            role: "Codebase Explorer",
            status: "running",
            summary: "Scanning router modules",
          },
          "turn_1",
        ),
        makeEvent(
          3,
          "sub_agent_updated",
          {
            sub_agent_id: "sa_1",
            role: "Codebase Explorer",
            status: "completed",
            summary: "Found 4 route files",
          },
          "turn_1",
        ),
        makeEvent(4, "context_compacted", {
          used_tokens: 22_000,
          max_tokens: 200_000,
          percent_used: 11,
          compacted_at: "2026-12-20T12:05:00Z",
        }),
      ],
    );

    expect(state.contextUsage).toEqual({
      used_tokens: 22_000,
      max_tokens: 200_000,
      percent_used: 11,
      compacted_at: "2026-12-20T12:05:00Z",
    });
    expect(state.subAgents).toHaveLength(1);
    expect(state.subAgents[0]).toMatchObject({
      id: "sa_1",
      role: "Codebase Explorer",
      status: "completed",
      summary: "Found 4 route files",
    });

    // Watermark guard: stale telemetry events (`seq <= asOfSeq`) must NOT overwrite fresher
    // `initialTelemetry`, while newer live events (`seq > asOfSeq`) apply cleanly.
    const watermarked = deriveChatRuntimeState(
      [],
      [
        makeEvent(
          3,
          "context_usage_updated",
          { used_tokens: 180_000, max_tokens: 200_000 },
          "turn_old",
        ),
        makeEvent(
          6,
          "context_usage_updated",
          { used_tokens: 40_000, max_tokens: 200_000 },
          "turn_new",
        ),
      ],
      {
        asOfSeq: 5,
        contextUsage: {
          used_tokens: 20_000,
          max_tokens: 200_000,
          percent_used: 10,
          compacted_at: "2026-12-20T12:05:00Z",
        },
      },
    );
    expect(watermarked.contextUsage?.used_tokens).toBe(40_000);
    expect(watermarked.contextUsage?.compacted_at).toBe("2026-12-20T12:05:00Z");

    const watermarkedNoNewer = deriveChatRuntimeState(
      [],
      [
        makeEvent(
          4,
          "context_usage_updated",
          { used_tokens: 180_000, max_tokens: 200_000 },
          "turn_old",
        ),
      ],
      {
        asOfSeq: 5,
        contextUsage: {
          used_tokens: 20_000,
          max_tokens: 200_000,
          percent_used: 10,
        },
      },
    );
    expect(watermarkedNoNewer.contextUsage?.used_tokens).toBe(20_000);

    // Duration formatter for collapsible turn work summary.
    expect(
      formatTurnWorkDuration(
        "2026-12-20T12:00:00.000Z",
        "2026-12-20T12:00:04.200Z",
      ),
    ).toBe("4s");
    expect(
      formatTurnWorkDuration(
        "2026-12-20T12:00:00.000Z",
        "2026-12-20T12:01:12.000Z",
      ),
    ).toBe("1m 12s");
    expect(
      formatTurnWorkDuration(
        "2026-12-20T12:00:00.000Z",
        "2026-12-20T12:00:00.200Z",
      ),
    ).toBe("<1s");
  });

  it("normalizes untrimmed IDs, blank summaries, and omitted status in subAgentDetails", () => {
    const events = [
      makeEvent(1, "sub_agent_updated", {
        sub_agent_id: "  sa_trim  ",
        role: "  Verifier  ",
        summary: "   ",
      }),
      makeEvent(2, "sub_agent_updated", {
        sub_agent_id: "sa_trim",
        status: "   ",
        runtime_kind: "  codex  ",
        model: "  gpt-5  ",
        summary: "  Checking test suite  ",
      }),
      makeEvent(3, "sub_agent_updated", {
        sub_agent_id: " sa_trim ",
        status: "running",
        runtime_kind: "   ",
        model: "",
        summary: "Still running tests",
      }),
      makeEvent(4, "sub_agent_updated", {
        sub_agent_id: "sa_trim ",
        status: "completed",
        summary: "  All 12 tests passed  ",
      }),
      makeEvent(5, "sub_agent_updated", {
        sub_agent_id: "sa_trim",
        status: "completed",
        output: "   ",
        summary: "",
      }),
    ];

    const state = deriveChatRuntimeState([], events);
    expect(state.subAgents).toHaveLength(1);
    const agent = state.subAgents[0]!;
    expect(agent.id).toBe("sa_trim");

    expect(subAgentDetails(agent, events)).toEqual({
      runtime: "codex",
      model: "gpt-5",
      task: "Checking test suite",
      output: "All 12 tests passed",
    });
  });

  it("filters userMessage/agentMessage tool wrappers and classifies commands, file edits, and reasoning", () => {
    const events = [
      makeEvent(
        1,
        "tool_call_started",
        { call_id: "msg_user", tool_name: "userMessage", summary: "hi" },
        "turn_1",
      ),
      makeEvent(
        2,
        "tool_call_completed",
        {
          call_id: "msg_user",
          tool_name: "user_message",
          succeeded: true,
          summary: "hi",
        },
        "turn_1",
      ),
      makeEvent(
        3,
        "tool_call_started",
        { call_id: "msg_agent", tool_name: "agentMessage" },
        "turn_1",
      ),
      makeEvent(
        4,
        "tool_call_completed",
        { call_id: "msg_agent", succeeded: true },
        "turn_1",
      ),
      makeEvent(
        5,
        "tool_call_completed",
        {
          call_id: "msg_assistant",
          tool_name: "assistant_message",
          succeeded: true,
        },
        "turn_1",
      ),
      makeEvent(
        6,
        "tool_call_started",
        {
          call_id: "call_reason",
          tool_name: "reasoning",
          summary: "Checking database schema before editing",
        },
        "turn_1",
      ),
      makeEvent(
        7,
        "tool_call_completed",
        {
          call_id: "call_reason",
          tool_name: "reasoning",
          succeeded: true,
          summary: "Confirmed indexes are in place",
        },
        "turn_1",
      ),
      makeEvent(
        8,
        "tool_call_completed",
        {
          call_id: "call_cmd",
          tool_name: "commandExecution",
          succeeded: true,
          summary: "pnpm test",
        },
        "turn_1",
      ),
      makeEvent(
        9,
        "tool_call_completed",
        {
          call_id: "call_edit",
          tool_name: "fileChange",
          succeeded: true,
          summary: "Updated src/app.ts",
        },
        "turn_1",
      ),
      makeEvent(
        10,
        "tool_call_completed",
        {
          call_id: "call_mcp",
          tool_name: "mcpToolCall",
          succeeded: true,
          summary: "Fetched PR metadata",
        },
        "turn_1",
      ),
    ];

    const state = deriveChatRuntimeState([], events);
    expect(state.toolCalls.map((c) => c.callId)).toEqual([
      "call_reason",
      "call_cmd",
      "call_edit",
      "call_mcp",
    ]);
    expect(state.toolCalls[0]).toMatchObject({
      kind: "reasoning",
      displayName: "Reasoning",
      status: "succeeded",
    });
    expect(state.toolCalls[1]).toMatchObject({
      kind: "command",
      displayName: "Command",
    });
    expect(state.toolCalls[2]).toMatchObject({
      kind: "file_edit",
      displayName: "File Edit",
    });
    expect(state.toolCalls[3]).toMatchObject({
      kind: "tool",
      displayName: "MCP Tool",
    });
  });

  it("removes a running placeholder card when tool_call_completed reveals a hidden message wrapper", () => {
    const events = [
      makeEvent(1, "tool_call_started", { call_id: "late_wrap" }, "turn_1"),
      makeEvent(
        2,
        "tool_call_completed",
        { call_id: "late_wrap", tool_name: "agentMessage", succeeded: true },
        "turn_1",
      ),
    ];

    const state = deriveChatRuntimeState([], events);
    expect(state.toolCalls).toEqual([]);
  });
});

describe("inline questions and room outcomes", () => {
  const session = {
    id: "chat_1",
    status: "active",
    needs_attention: false,
    latest_event_seq: 4,
    last_read_seq: 4,
    unread_count: 0,
    updated_at: TS,
  } as AgentChatSessionSummary;

  it("counts an unanswered question as needing the owner, live and merged", () => {
    expect(isSessionAttentionOrUnread(session)).toBe(false);
    const asked = reconcileOrgChatEvent(session, {
      org_id: "org_demo",
      session_id: "chat_1",
      kind: "question_requested",
      latest_event_seq: 4,
      last_read_seq: 4,
      unread_count: 0,
      needs_attention: false,
      pending_question_count: 1,
      timestamp: "2026-12-20T12:00:01Z",
    });
    expect(asked.pending_question_count).toBe(1);
    expect(isSessionAttentionOrUnread(asked)).toBe(true);
    // An older copy of the session must not hide the question again.
    const newer = { ...asked, updated_at: "2026-12-20T12:00:02Z" };
    expect(mergeSessionSummary(newer, session).pending_question_count).toBe(1);
    expect(mergeSessionSummary(session, newer).pending_question_count).toBe(1);
  });

  it("folds question statuses and moves a closed room out of the open ones", () => {
    const events = [
      makeEvent(1, "comms_room_opened", { room_id: "room_1", title: "Sync" }),
      makeEvent(2, "comms_room_opened", { room_id: "room_2", title: "Other" }),
      makeEvent(3, "question_requested", { question_id: "q_1" }),
      makeEvent(4, "question_requested", { question_id: "q_2" }),
      makeEvent(5, "question_requested", { question_id: "q_3" }),
      makeEvent(6, "question_answered", { question_id: "q_1", status: "answered" }),
      makeEvent(7, "question_answered", { question_id: "q_2", status: "dismissed" }),
      makeEvent(8, "comms_room_closed", {
        room_id: "room_1",
        title: "Sync",
        summary: "Ship Monday.",
        closed_by_agent_name: "Lead Engineer",
      }),
    ];
    const state = deriveChatRuntimeState([], events);
    expect(Object.fromEntries(state.questionStatuses)).toEqual({
      q_1: "answered",
      q_2: "dismissed",
      q_3: "pending",
    });
    expect(state.commsRoomsOpened.map((room) => room.roomId)).toEqual(["room_2"]);
    expect(state.commsRoomsClosed).toEqual([
      expect.objectContaining({
        roomId: "room_1",
        summary: "Ship Monday.",
        closedByAgentName: "Lead Engineer",
      }),
    ]);
  });

  it("places cards by time and holds settled ones back with unloaded history", () => {
    const at = (minute: number) => `2026-12-20T12:0${minute}:00Z`;
    const message = (id: string, minute: number) =>
      ({ id, created_at: at(minute) }) as AgentChatMessageItem;
    const order = (hasOlderMessages: boolean, linkedQuestionId?: string) =>
      buildChatTranscript({
        messages: [message("m1", 2), message("m2", 4)],
        questions: [
          makeQuestion({ id: "late", created_at: at(5) }),
          makeQuestion({ id: "old", status: "answered", created_at: at(1) }),
          makeQuestion({ id: "old_open", created_at: at(1) }),
        ],
        closedRooms: [
          { roomId: "room_1", title: "Sync", seq: 1, createdAt: at(3) },
        ],
        hasOlderMessages,
        linkedQuestionId,
      }).map((entry) =>
        entry.kind === "message"
          ? entry.message.id
          : entry.kind === "question"
            ? entry.question.id
            : entry.room.roomId,
      );
    expect(order(false)).toEqual(["old", "old_open", "m1", "room_1", "m2", "late"]);
    expect(order(true)).toEqual(["old_open", "m1", "room_1", "m2", "late"]);
    expect(order(true, "old")).toContain("old");
  });
});

describe("classifyToolCall", () => {
  it.each([
    ["open_agent_room", "open_agent_room"],
    ["MCP Tool open_agent_room", "open_agent_room"],
    ["MCP Tool: post_room_message", "post_room_message"],
    ["MCP: ask_question", "ask_question"],
    ["mcp__dispatch__list_reachable_agents", "list_reachable_agents"],
    ["dispatch-invite_to_room", "invite_to_room"],
    ["dispatch:close_agent_room", "close_agent_room"],
    ["dispatch_list_tickets", "dispatch_list_tickets"],
    ["github:list_issues", "github:list_issues"],
    ["MCP Tool github:list_issues", "github:list_issues"],
    ["mcp__github__list_issues", "github:list_issues"],
    ["dispatch-host:run", "dispatch-host:run"],
    ["mcpToolCall", "MCP Tool"],
  ])("shows %s as %s", (toolName, displayName) => {
    expect(classifyToolCall(toolName)).toEqual({ kind: "tool", displayName });
  });

  it("still recognizes commands and file edits", () => {
    expect(classifyToolCall("commandExecution").displayName).toBe("Command");
    expect(classifyToolCall("fileChange").displayName).toBe("File Edit");
  });
});
