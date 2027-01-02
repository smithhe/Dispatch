import {
  classifyToolCall,
  isHiddenToolMessageWrapper,
} from "../../lib/chatRuntime";
import type { FailedToolDetail } from "../../lib/errorFormatting";
import type { CommsEventItem, CommsTurnItem } from "../../types";
import { asBool, asRecord, asString, resolveEventTurnId } from "./commsPayload";

export function parsePersistedTools(
  toolSummaryJson: unknown,
): { toolName: string; succeeded: boolean; summary?: string }[] {
  const rec = asRecord(toolSummaryJson);
  const rawTools = Array.isArray(rec.tools) ? rec.tools : [];
  const parsed: { toolName: string; succeeded: boolean; summary?: string }[] =
    [];
  for (const entry of rawTools) {
    const item = asRecord(entry);
    const toolName = asString(item.tool_name);
    if (!toolName) continue;
    parsed.push({
      toolName,
      succeeded: asBool(item.succeeded) ?? true,
      summary: asString(item.summary),
    });
  }
  return parsed;
}

export interface FailedToolCall {
  callId: string;
  toolName: string;
  summary?: string;
  failedAt: string;
}

/** Tool calls that failed in a turn which went on to complete. */
export interface RecoveredToolFailures {
  turn: CommsTurnItem;
  tools: FailedToolCall[];
  failedAt: string;
}

/** Each turn's tool calls whose last reported outcome was a failure, oldest first. */
export function collectFailedToolCalls(
  events: readonly CommsEventItem[],
): Map<string, FailedToolCall[]> {
  const callsByTurn = new Map<string, Map<string, FailedToolCall | null>>();
  for (const event of [...events].sort((a, b) => a.seq - b.seq)) {
    if (event.event_type !== "tool_call_completed") continue;
    const turnId = resolveEventTurnId(event);
    if (!turnId) continue;
    const payload = asRecord(event.payload_json);
    const toolName = asString(payload.tool_name) ?? "tool";
    if (isHiddenToolMessageWrapper(toolName)) continue;
    const callId = asString(payload.call_id) ?? `call_${event.seq}`;
    const calls = callsByTurn.get(turnId) ?? new Map();
    calls.set(
      callId,
      payload.succeeded === false
        ? {
            callId,
            toolName,
            summary: asString(payload.summary),
            failedAt: event.created_at,
          }
        : null,
    );
    callsByTurn.set(turnId, calls);
  }
  return new Map(
    [...callsByTurn].flatMap(([turnId, calls]) => {
      const failed = [...calls.values()].filter((call) => call !== null);
      return failed.length > 0 ? [[turnId, failed] as const] : [];
    }),
  );
}

/** The failed calls that the turn's messages do not already list. */
export function withoutReportedTools(
  failed: readonly FailedToolCall[],
  reported: readonly { toolName: string; summary?: string }[],
): FailedToolCall[] {
  const unmatched = [...reported];
  return failed.filter((call) => {
    const index = unmatched.findIndex(
      (tool) => tool.toolName === call.toolName && tool.summary === call.summary,
    );
    if (index === -1) return true;
    unmatched.splice(index, 1);
    return false;
  });
}

/** The turn that posted each message, which only the posting event records. */
export function mapMessageTurns(events: readonly CommsEventItem[]): Map<string, string> {
  return new Map(
    events.flatMap((event) => {
      if (event.event_type !== "message_posted") return [];
      const turnId = resolveEventTurnId(event);
      const messageId = asString(
        asRecord(asRecord(event.payload_json).message).id,
      );
      return turnId && messageId ? [[messageId, turnId] as const] : [];
    }),
  );
}

export function toFailedToolDetails(
  tools: readonly { toolName: string; summary?: string }[],
): FailedToolDetail[] {
  return tools.map((tool) => ({
    toolName: classifyToolCall(tool.toolName).displayName,
    reason: tool.summary,
  }));
}
