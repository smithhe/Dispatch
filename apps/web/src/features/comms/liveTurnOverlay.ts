import type {
  CommsEventItem,
  CommsStreamEvent,
  CommsTurnItem,
} from "../../types";
import { asBool, asRecord, asString, type TurnEventLike } from "./commsPayload";
import { TURN_END_EVENTS, type EndedTurnStatus } from "./turnStatus";

interface LiveCommsToolCall {
  callId: string;
  toolName: string;
  status: "running" | "succeeded" | "failed";
  summary?: string;
}

export interface LiveCommsTurnOverlay {
  turnId: string;
  roomId: string;
  targetAgentId: string;
  targetAgentName: string;
  runtimeKind?: string;
  streamingText: string;
  toolCalls: LiveCommsToolCall[];
  startedAt: string;
  /** Set when the turn is over, but the loaded room does not show it yet. */
  endedAs?: EndedTurnStatus;
}

export function foldTurnOverlay(
  roomId: string,
  turnId: string,
  persistedTurn: CommsTurnItem | undefined,
  persistedEvents: readonly CommsEventItem[],
  liveEvents: readonly CommsStreamEvent[],
): LiveCommsTurnOverlay {
  const seenSeqs = new Set<number>();
  let maxPersistedSeq = 0;

  const sortedPersisted = [...persistedEvents].sort((a, b) => a.seq - b.seq);
  const merged: TurnEventLike[] = [];
  for (const ev of sortedPersisted) {
    if (seenSeqs.has(ev.seq)) continue;
    seenSeqs.add(ev.seq);
    if (ev.seq > maxPersistedSeq) {
      maxPersistedSeq = ev.seq;
    }
    merged.push(ev);
  }

  const sequencedLive: (CommsStreamEvent & { seq: number })[] = [];
  const unsequencedLive: CommsStreamEvent[] = [];
  for (const ev of liveEvents) {
    if (typeof ev.seq === "number") {
      if (ev.seq <= maxPersistedSeq || seenSeqs.has(ev.seq)) {
        continue;
      }
      seenSeqs.add(ev.seq);
      sequencedLive.push(ev as CommsStreamEvent & { seq: number });
    } else {
      unsequencedLive.push(ev);
    }
  }
  sequencedLive.sort((a, b) => a.seq - b.seq);
  merged.push(...sequencedLive, ...unsequencedLive);

  let targetAgentId = persistedTurn?.target_agent_id ?? "";
  let targetAgentName = persistedTurn?.target_agent_name ?? "Agent";
  let runtimeKind: string | undefined;
  let streamingText = "";
  let startedAt =
    persistedTurn?.started_at ??
    persistedTurn?.created_at ??
    merged[0]?.created_at ??
    "";
  let toolCalls: LiveCommsToolCall[] = [];
  let endedAs: EndedTurnStatus | undefined;

  for (const ev of merged) {
    endedAs = TURN_END_EVENTS[ev.event_type] ?? endedAs;
    const payload = asRecord(ev.payload_json);
    const payloadAgentId = asString(payload.target_agent_id);
    if (!targetAgentId && payloadAgentId) {
      targetAgentId = payloadAgentId;
    }
    const payloadAgentName = asString(payload.target_agent_name);
    if (
      payloadAgentName &&
      (!targetAgentName || targetAgentName === "Agent")
    ) {
      targetAgentName = payloadAgentName;
    }
    if (!startedAt && ev.created_at) {
      startedAt = ev.created_at;
    }

    switch (ev.event_type) {
      case "turn_started": {
        runtimeKind = asString(payload.runtime_kind) ?? runtimeKind;
        if (payloadAgentName) {
          targetAgentName = payloadAgentName;
        }
        if (payloadAgentId) {
          targetAgentId = payloadAgentId;
        }
        break;
      }
      case "delta_text": {
        const delta = asString(payload.delta) ?? "";
        if (delta) {
          streamingText += delta;
        }
        break;
      }
      case "tool_call_started": {
        const callId =
          asString(payload.call_id) ??
          `call_${ev.seq ?? toolCalls.length + 1}`;
        const toolName = asString(payload.tool_name) ?? "tool";
        const summary = asString(payload.summary);
        toolCalls = toolCalls.some((c) => c.callId === callId)
          ? toolCalls.map((c) =>
              c.callId === callId
                ? {
                    ...c,
                    toolName,
                    status: c.status === "running" ? "running" : c.status,
                    summary: summary ?? c.summary,
                  }
                : c,
            )
          : [...toolCalls, { callId, toolName, status: "running", summary }];
        break;
      }
      case "tool_call_completed": {
        const callId =
          asString(payload.call_id) ??
          `call_${ev.seq ?? toolCalls.length + 1}`;
        const toolName = asString(payload.tool_name) ?? "tool";
        const succeeded = asBool(payload.succeeded) ?? true;
        const summary = asString(payload.summary);
        const status: "succeeded" | "failed" = succeeded
          ? "succeeded"
          : "failed";
        toolCalls = toolCalls.some((c) => c.callId === callId)
          ? toolCalls.map((c) =>
              c.callId === callId
                ? {
                    ...c,
                    toolName: toolName || c.toolName,
                    status,
                    summary: summary ?? c.summary,
                  }
                : c,
            )
          : [...toolCalls, { callId, toolName, status, summary }];
        break;
      }
      default:
        break;
    }
  }

  return {
    turnId,
    roomId,
    targetAgentId,
    targetAgentName,
    runtimeKind,
    streamingText,
    toolCalls,
    startedAt,
    endedAs,
  };
}
