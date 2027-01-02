import type {
  AgentChatEventItem,
  AgentChatTurnItem,
  AgentQuestionStatus,
  ChatContextUsage,
  ChatSubAgentItem,
  ChatSubAgentStatus,
} from "../../types";
import {
  asBool,
  asFiniteNumber,
  asRecord,
  asString,
  asTrimmedString,
} from "./payload";
import { classifyToolCall, isHiddenToolMessageWrapper } from "./toolCalls";
import { isTerminalTurnStatus, type DerivedTurnStatus } from "./turnStatus";
import type {
  ChatApprovalCardState,
  ChatCheckpointInfo,
  ChatToolCallCardState,
  CommsRoomClosedCardState,
  CommsRoomOpenedCardState,
  DerivedChatRuntimeState,
} from "./types";

export function deriveChatRuntimeState(
  turns: readonly AgentChatTurnItem[],
  events: readonly AgentChatEventItem[],
  initialTelemetry?: {
    asOfSeq?: number;
    contextUsageAsOfSeq?: number;
    contextUsage?: ChatContextUsage | null;
    subAgents?: readonly ChatSubAgentItem[];
  },
): DerivedChatRuntimeState {
  const turnStatuses = new Map<string, DerivedTurnStatus>();
  const streamingTextByTurn = new Map<string, string>();
  const finalTextByTurn = new Map<string, string>();
  const errorByTurn = new Map<string, string>();
  const checkpointsByTurn = new Map<string, ChatCheckpointInfo>();

  const sortedTurns = [...turns].sort((a, b) => a.turn_seq - b.turn_seq);
  for (const turn of sortedTurns) {
    turnStatuses.set(turn.id, turn.status);
    if (turn.checkpoint_ref) {
      checkpointsByTurn.set(turn.id, {
        turnId: turn.id,
        checkpointRef: turn.checkpoint_ref,
      });
    }
    if (turn.error_summary) {
      errorByTurn.set(turn.id, turn.error_summary);
    }
  }

  // Deduplicate events by monotonic `seq` before folding state so duplicate deliveries
  // never double-append `delta_text` or duplicate cards.
  const eventsBySeq = new Map<number, AgentChatEventItem>();
  for (const ev of events) {
    if (!eventsBySeq.has(ev.seq)) {
      eventsBySeq.set(ev.seq, ev);
    }
  }
  const sortedEvents = Array.from(eventsBySeq.values()).sort(
    (a, b) => a.seq - b.seq,
  );

  const toolCallsByKey = new Map<string, ChatToolCallCardState>();
  const toolCallOrder: string[] = [];
  const ignoredToolCallKeys = new Set<string>();
  const approvalsByKey = new Map<string, ChatApprovalCardState>();
  const approvalOrder: string[] = [];
  const commsRoomsById = new Map<string, CommsRoomOpenedCardState>();
  const commsRoomOrder: string[] = [];
  const commsRoomsClosedById = new Map<string, CommsRoomClosedCardState>();
  const questionStatuses = new Map<string, AgentQuestionStatus>();

  const telemetryAsOfSeq =
    initialTelemetry?.asOfSeq !== undefined &&
    Number.isFinite(initialTelemetry.asOfSeq)
      ? initialTelemetry.asOfSeq
      : null;
  const contextUsageAsOfSeq =
    initialTelemetry?.contextUsageAsOfSeq !== undefined &&
    Number.isFinite(initialTelemetry.contextUsageAsOfSeq)
      ? initialTelemetry.contextUsageAsOfSeq
      : telemetryAsOfSeq;

  let contextUsage: ChatContextUsage | null =
    initialTelemetry?.contextUsage ?? null;
  const subAgentsById = new Map<string, ChatSubAgentItem>();
  const subAgentOrder: string[] = [];
  for (const sa of initialTelemetry?.subAgents ?? []) {
    subAgentOrder.push(sa.id);
    subAgentsById.set(sa.id, sa);
  }

  let latestEventSeq = 0;

  for (const ev of sortedEvents) {
    if (ev.seq > latestEventSeq) {
      latestEventSeq = ev.seq;
    }
    const payload = asRecord(ev.payload);
    const kind = ev.event_type || asString(payload.event_type) || "";
    const turnId = ev.turn_id;

    switch (kind) {
      case "turn_started": {
        if (turnId) {
          const current = turnStatuses.get(turnId);
          if (!current || current === "queued") {
            turnStatuses.set(turnId, "running");
          }
        }
        break;
      }
      case "delta_text": {
        const delta = asString(payload.delta) ?? "";
        if (turnId && delta) {
          const prev = streamingTextByTurn.get(turnId) ?? "";
          streamingTextByTurn.set(turnId, prev + delta);
          const current = turnStatuses.get(turnId);
          if (!current || current === "queued") {
            turnStatuses.set(turnId, "running");
          }
        }
        break;
      }
      case "tool_call_started": {
        const callId = asString(payload.call_id) ?? `call_${ev.seq}`;
        const toolName = asString(payload.tool_name) ?? "tool";
        const key = `${turnId ?? "session"}:${callId}`;
        if (isHiddenToolMessageWrapper(toolName)) {
          ignoredToolCallKeys.add(key);
          break;
        }
        const summary = asString(payload.summary);
        const { kind: toolKind, displayName } = classifyToolCall(toolName);
        if (!toolCallsByKey.has(key)) {
          toolCallOrder.push(key);
        }
        toolCallsByKey.set(key, {
          key,
          callId,
          turnId,
          seq: ev.seq,
          toolName,
          kind: toolKind,
          displayName,
          status: "running",
          startedSummary: summary,
          createdAt: ev.created_at,
        });
        break;
      }
      case "tool_call_completed": {
        const callId = asString(payload.call_id) ?? `call_${ev.seq}`;
        const rawToolName = asString(payload.tool_name);
        const key = `${turnId ?? "session"}:${callId}`;
        if (
          (rawToolName && isHiddenToolMessageWrapper(rawToolName)) ||
          ignoredToolCallKeys.has(key)
        ) {
          toolCallsByKey.delete(key);
          ignoredToolCallKeys.add(key);
          break;
        }
        const existing = toolCallsByKey.get(key);
        const toolName = rawToolName || existing?.toolName || "tool";
        const { kind: toolKind, displayName } = classifyToolCall(toolName);
        const succeeded = asBool(payload.succeeded) ?? true;
        const summary = asString(payload.summary);
        if (!existing) {
          toolCallOrder.push(key);
          toolCallsByKey.set(key, {
            key,
            callId,
            turnId,
            seq: ev.seq,
            toolName,
            kind: toolKind,
            displayName,
            status: succeeded ? "succeeded" : "failed",
            completedSummary: summary,
            createdAt: ev.created_at,
            completedAt: ev.created_at,
          });
        } else {
          toolCallsByKey.set(key, {
            ...existing,
            toolName,
            kind: toolKind,
            displayName,
            status: succeeded ? "succeeded" : "failed",
            completedSummary: summary ?? existing.completedSummary,
            completedAt: ev.created_at,
          });
        }
        break;
      }
      case "approval_requested": {
        const decisionCardId = asString(payload.decision_card_id);
        const action = asString(payload.action) ?? "action";
        const summary = asString(payload.summary) ?? "Approval required";
        const repository = asString(payload.repository);
        const key = decisionCardId ?? `approval_${ev.seq}`;
        if (!approvalsByKey.has(key)) {
          approvalOrder.push(key);
        }
        approvalsByKey.set(key, {
          key,
          decisionCardId,
          turnId,
          seq: ev.seq,
          action,
          summary,
          repository,
          status: "pending",
          createdAt: ev.created_at,
        });
        break;
      }
      case "approval_resolved": {
        const decisionCardId = asString(payload.decision_card_id);
        const approved = asBool(payload.approved) ?? false;
        const resolution = asString(payload.resolution);
        const reason = asString(payload.reason);
        const key = decisionCardId ?? `approval_resolved_${ev.seq}`;
        const existing = decisionCardId
          ? approvalsByKey.get(decisionCardId)
          : undefined;
        if (existing) {
          approvalsByKey.set(existing.key, {
            ...existing,
            status: approved ? "approved" : "rejected",
            resolution,
            reason,
          });
        } else if (decisionCardId || !approved) {
          // Without a card, only blocked actions are shown; auto-approvals never asked the owner.
          if (!approvalsByKey.has(key)) {
            approvalOrder.push(key);
          }
          approvalsByKey.set(key, {
            key,
            decisionCardId,
            turnId,
            seq: ev.seq,
            action: resolution ?? "policy_gate",
            summary:
              reason ??
              (approved
                ? "Action approved."
                : "Action blocked by safety policy."),
            status: approved ? "approved" : "rejected",
            resolution,
            reason,
            createdAt: ev.created_at,
          });
        }
        break;
      }
      case "checkpoint_created": {
        const checkpointRef = asString(payload.checkpoint_ref);
        if (turnId && checkpointRef) {
          checkpointsByTurn.set(turnId, {
            turnId,
            checkpointRef,
            commitSha: asString(payload.commit_sha),
            summary: asString(payload.summary),
          });
        }
        break;
      }
      case "turn_completed": {
        if (turnId) {
          turnStatuses.set(turnId, "completed");
          const finalText = asString(payload.final_text);
          if (finalText !== undefined) {
            finalTextByTurn.set(turnId, finalText);
          }
        }
        break;
      }
      case "turn_interrupted": {
        if (turnId) {
          turnStatuses.set(turnId, "interrupted");
          const partial = asString(payload.partial_text);
          if (partial) {
            finalTextByTurn.set(turnId, partial);
          }
        }
        break;
      }
      case "turn_failed": {
        if (turnId) {
          // Preserve durable `unavailable` turn status if already recorded by backend.
          if (turnStatuses.get(turnId) !== "unavailable") {
            turnStatuses.set(turnId, "failed");
          }
          const errMsg = asString(payload.error);
          if (errMsg) {
            errorByTurn.set(turnId, errMsg);
          }
        }
        break;
      }
      case "context_usage_updated": {
        if (contextUsageAsOfSeq !== null && ev.seq <= contextUsageAsOfSeq) {
          break;
        }
        const used = asFiniteNumber(payload.used_tokens);
        const max = asFiniteNumber(payload.max_tokens);
        if (used !== undefined && max !== undefined && max > 0) {
          contextUsage = {
            used_tokens: Math.max(0, Math.round(used)),
            max_tokens: Math.round(max),
            percent_used: Math.min(100, Math.max(0, (used / max) * 100)),
            compacted_at: contextUsage?.compacted_at,
          };
        }
        break;
      }
      case "context_compacted": {
        if (contextUsageAsOfSeq !== null && ev.seq <= contextUsageAsOfSeq) {
          break;
        }
        const used = asFiniteNumber(payload.used_tokens) ?? 0;
        const max = asFiniteNumber(payload.max_tokens) ?? 200_000;
        const safeMax = max > 0 ? Math.round(max) : 200_000;
        contextUsage = {
          used_tokens: Math.max(0, Math.round(used)),
          max_tokens: safeMax,
          percent_used: Math.min(100, Math.max(0, (used / safeMax) * 100)),
          compacted_at: asString(payload.compacted_at) ?? ev.created_at,
        };
        break;
      }
      case "sub_agent_updated": {
        if (telemetryAsOfSeq !== null && ev.seq <= telemetryAsOfSeq) {
          break;
        }
        const id = asString(payload.sub_agent_id)?.trim();
        if (!id) break;
        const role = asString(payload.role)?.trim() || "Sub-agent";
        const rawStatus = asString(payload.status) ?? "running";
        const status: ChatSubAgentStatus =
          rawStatus === "completed"
            ? "completed"
            : rawStatus === "failed"
              ? "failed"
              : "running";
        const summary = asString(payload.summary)?.trim() || undefined;
        const existing = subAgentsById.get(id);
        if (existing) {
          subAgentsById.set(id, {
            ...existing,
            role,
            status,
            summary: summary ?? existing.summary,
            completed_at:
              status === "running" ? existing.completed_at : ev.created_at,
          });
        } else {
          subAgentOrder.push(id);
          subAgentsById.set(id, {
            id,
            role,
            status,
            summary,
            started_at: ev.created_at,
            completed_at: status === "running" ? undefined : ev.created_at,
          });
        }
        break;
      }
      case "comms_room_opened": {
        const roomId = asString(payload.room_id)?.trim();
        if (!roomId) break;
        const title = asString(payload.title)?.trim() || "Agent Comms Room";
        const topic = asString(payload.topic)?.trim() || undefined;
        const rawParticipants = Array.isArray(payload.participant_agent_ids)
          ? payload.participant_agent_ids.filter(
              (item): item is string => typeof item === "string" && item.length > 0,
            )
          : [];
        if (!commsRoomsById.has(roomId)) {
          commsRoomOrder.push(roomId);
        }
        commsRoomsById.set(roomId, {
          roomId,
          title,
          topic,
          participantAgentIds: rawParticipants,
          seq: ev.seq,
          turnId,
          createdAt: ev.created_at,
        });
        break;
      }
      case "comms_room_closed": {
        const roomId = asTrimmedString(payload.room_id);
        if (!roomId) break;
        commsRoomsClosedById.set(roomId, {
          roomId,
          title: asTrimmedString(payload.title) ?? "Agent Comms Room",
          summary: asTrimmedString(payload.summary),
          closedByAgentName: asTrimmedString(payload.closed_by_agent_name),
          seq: ev.seq,
          createdAt: ev.created_at,
        });
        break;
      }
      case "question_requested": {
        const questionId = asTrimmedString(payload.question_id);
        if (questionId && !questionStatuses.has(questionId)) {
          questionStatuses.set(questionId, "pending");
        }
        break;
      }
      case "question_answered": {
        const questionId = asTrimmedString(payload.question_id);
        if (!questionId) break;
        questionStatuses.set(
          questionId,
          payload.status === "dismissed" ? "dismissed" : "answered",
        );
        break;
      }
      default:
        break;
    }
  }

  // Expire orphaned pending approvals on terminal turns, and compute `awaiting_approval`
  // solely from remaining pending approvals on non-terminal turns (handling multi-approval turns).
  const pendingApprovalTurnIds = new Set<string>();
  for (const key of approvalOrder) {
    const card = approvalsByKey.get(key);
    if (!card || card.status !== "pending") {
      continue;
    }
    const turnStatus = card.turnId ? turnStatuses.get(card.turnId) : undefined;
    if (card.turnId && isTerminalTurnStatus(turnStatus)) {
      approvalsByKey.set(key, {
        ...card,
        status: "rejected",
        resolution: card.resolution ?? "expired",
        reason:
          card.reason ??
          `Turn ended (${turnStatus}) before approval was resolved.`,
      });
    } else if (card.turnId) {
      pendingApprovalTurnIds.add(card.turnId);
    }
  }

  for (const turnId of pendingApprovalTurnIds) {
    const st = turnStatuses.get(turnId);
    if (!st || st === "running" || st === "queued") {
      turnStatuses.set(turnId, "awaiting_approval");
    }
  }

  let activeTurn: DerivedChatRuntimeState["activeTurn"] = null;
  const queuedTurns: AgentChatTurnItem[] = [];
  const seenTurnIds = new Set<string>();

  for (const turn of sortedTurns) {
    seenTurnIds.add(turn.id);
    const derived = turnStatuses.get(turn.id) ?? turn.status;
    if (derived === "running" || derived === "awaiting_approval") {
      activeTurn = { id: turn.id, turnSeq: turn.turn_seq, status: derived };
    } else if (derived === "queued") {
      queuedTurns.push(turn);
    }
  }

  // Handle turns seen via live SSE before `listChatTurns` refreshes.
  if (!activeTurn) {
    for (const [turnId, status] of turnStatuses.entries()) {
      if (
        !seenTurnIds.has(turnId) &&
        (status === "running" || status === "awaiting_approval")
      ) {
        activeTurn = { id: turnId, turnSeq: sortedTurns.length + 1, status };
      }
    }
  }

  if (!activeTurn && queuedTurns.length > 0) {
    const firstQueued = queuedTurns[0]!;
    activeTurn = {
      id: firstQueued.id,
      turnSeq: firstQueued.turn_seq,
      status: "queued",
    };
  }

  return {
    turnStatuses,
    streamingTextByTurn,
    finalTextByTurn,
    errorByTurn,
    toolCalls: toolCallOrder
      .filter((k) => toolCallsByKey.has(k))
      .map((k) => toolCallsByKey.get(k)!),
    approvals: approvalOrder.map((k) => approvalsByKey.get(k)!),
    checkpointsByTurn,
    commsRoomsOpened: commsRoomOrder
      .filter((id) => !commsRoomsClosedById.has(id))
      .map((id) => commsRoomsById.get(id)!),
    commsRoomsClosed: Array.from(commsRoomsClosedById.values()),
    questionStatuses,
    activeTurn,
    queuedTurns,
    latestEventSeq,
    contextUsage,
    subAgents: subAgentOrder.map((id) => subAgentsById.get(id)!),
  };
}
