import type {
  AgentChatEventItem,
  AgentChatSessionSummary,
  AgentChatTurnItem,
  ChatAutonomyMode,
  ChatTurnStatus,
} from "../types";

export const CHAT_AUTONOMY_MODES: readonly {
  value: ChatAutonomyMode;
  label: string;
  shortLabel: string;
  rank: number;
  description: string;
}[] = [
  {
    value: "plan_read_only",
    label: "Plan / Read-Only",
    shortLabel: "Read-Only",
    rank: 0,
    description: "Inspect code and discuss plans without modifying files or running mutating tools.",
  },
  {
    value: "approval_required",
    label: "Approval-Required",
    shortLabel: "Approval-Required",
    rank: 1,
    description: "Pause for inline operator approval before edits, commands, or repository actions.",
  },
  {
    value: "auto_edit",
    label: "Auto-Edit",
    shortLabel: "Auto-Edit",
    rank: 2,
    description: "Apply worktree edits automatically up to Product safety policy ceilings.",
  },
];

export function formatAutonomyModeLabel(
  mode: ChatAutonomyMode | undefined,
): string {
  switch (mode) {
    case "plan_read_only":
      return "Plan / Read-Only";
    case "approval_required":
      return "Approval-Required";
    case "auto_edit":
      return "Auto-Edit";
    default:
      return "Approval-Required";
  }
}

export function autonomyModeRank(mode: ChatAutonomyMode | undefined): number {
  switch (mode) {
    case "plan_read_only":
      return 0;
    case "auto_edit":
      return 2;
    case "approval_required":
    default:
      return 1;
  }
}

/**
 * Returns the monotonic step-down options allowed for a chat session override given
 * the target agent's hired `chat_autonomy_mode` (a session can narrow or match, never escalate).
 */
export function allowedAutonomyStepDownOptions(
  agentMode: ChatAutonomyMode | undefined,
): typeof CHAT_AUTONOMY_MODES {
  const maxRank = autonomyModeRank(agentMode);
  return CHAT_AUTONOMY_MODES.filter((opt) => opt.rank <= maxRank);
}

export type SnoozePreset = "1h" | "4h" | "tomorrow";

export function computeSnoozeUntilIso(
  preset: SnoozePreset,
  now: Date = new Date(),
): string {
  const target = new Date(now.getTime());
  if (preset === "1h") {
    target.setTime(target.getTime() + 60 * 60 * 1000);
  } else if (preset === "4h") {
    target.setTime(target.getTime() + 4 * 60 * 60 * 1000);
  } else {
    target.setDate(target.getDate() + 1);
    target.setHours(9, 0, 0, 0);
  }
  return target.toISOString();
}

export type ChatHubBucket =
  | "all"
  | "attention"
  | "pinned"
  | "active"
  | "snoozed"
  | "archived";

export function isSessionSnoozed(
  session: AgentChatSessionSummary,
  nowMs: number = Date.now(),
): boolean {
  if (session.status !== "active" || !session.snoozed_until) {
    return false;
  }
  const ts = Date.parse(session.snoozed_until);
  return !Number.isNaN(ts) && ts > nowMs;
}

export function getSessionUnreadCount(
  session: AgentChatSessionSummary,
): number {
  if (typeof session.unread_count === "number" && session.unread_count >= 0) {
    return session.unread_count;
  }
  const latest = session.latest_event_seq ?? 0;
  const read = session.last_read_seq ?? 0;
  return Math.max(0, latest - read);
}

export function isSessionAttentionOrUnread(
  session: AgentChatSessionSummary,
  nowMs: number = Date.now(),
): boolean {
  if (session.status !== "active" || isSessionSnoozed(session, nowMs)) {
    return false;
  }
  return Boolean(session.needs_attention) || getSessionUnreadCount(session) > 0;
}

export function classifySessionBucket(
  session: AgentChatSessionSummary,
  nowMs: number = Date.now(),
): Exclude<ChatHubBucket, "all"> {
  if (session.status === "archived") {
    return "archived";
  }
  if (isSessionSnoozed(session, nowMs)) {
    return "snoozed";
  }
  if (isSessionAttentionOrUnread(session, nowMs)) {
    return "attention";
  }
  if (session.pinned) {
    return "pinned";
  }
  return "active";
}

export type DerivedTurnStatus = ChatTurnStatus | "awaiting_approval";

export interface ChatToolCallCardState {
  key: string;
  callId: string;
  turnId?: string;
  seq: number;
  toolName: string;
  status: "running" | "succeeded" | "failed";
  startedSummary?: string;
  completedSummary?: string;
  createdAt: string;
  completedAt?: string;
}

export interface ChatApprovalCardState {
  key: string;
  decisionCardId?: string;
  turnId?: string;
  seq: number;
  action: string;
  summary: string;
  repository?: string;
  status: "pending" | "approved" | "rejected";
  resolution?: string;
  reason?: string;
  createdAt: string;
}

export interface ChatCheckpointInfo {
  turnId: string;
  checkpointRef: string;
  commitSha?: string;
  summary?: string;
}

export interface DerivedChatRuntimeState {
  turnStatuses: Map<string, DerivedTurnStatus>;
  streamingTextByTurn: Map<string, string>;
  finalTextByTurn: Map<string, string>;
  errorByTurn: Map<string, string>;
  toolCalls: ChatToolCallCardState[];
  approvals: ChatApprovalCardState[];
  checkpointsByTurn: Map<string, ChatCheckpointInfo>;
  activeTurn: {
    id: string;
    turnSeq: number;
    status: DerivedTurnStatus;
  } | null;
  queuedTurns: AgentChatTurnItem[];
  latestEventSeq: number;
}

function asRecord(value: unknown): Record<string, unknown> {
  if (typeof value === "object" && value !== null && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  return {};
}

function asString(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function asBool(value: unknown): boolean | undefined {
  return typeof value === "boolean" ? value : undefined;
}

export function deriveChatRuntimeState(
  turns: readonly AgentChatTurnItem[],
  events: readonly AgentChatEventItem[],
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

  const toolCallsByKey = new Map<string, ChatToolCallCardState>();
  const toolCallOrder: string[] = [];
  const approvalsByKey = new Map<string, ChatApprovalCardState>();
  const approvalOrder: string[] = [];
  const pendingApprovalTurnIds = new Set<string>();

  const sortedEvents = [...events].sort((a, b) => a.seq - b.seq);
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
        const summary = asString(payload.summary);
        const key = `${turnId ?? "session"}:${callId}`;
        if (!toolCallsByKey.has(key)) {
          toolCallOrder.push(key);
        }
        toolCallsByKey.set(key, {
          key,
          callId,
          turnId,
          seq: ev.seq,
          toolName,
          status: "running",
          startedSummary: summary,
          createdAt: ev.created_at,
        });
        break;
      }
      case "tool_call_completed": {
        const callId = asString(payload.call_id) ?? `call_${ev.seq}`;
        const toolName = asString(payload.tool_name) ?? "tool";
        const succeeded = asBool(payload.succeeded) ?? true;
        const summary = asString(payload.summary);
        const key = `${turnId ?? "session"}:${callId}`;
        const existing = toolCallsByKey.get(key);
        if (!existing) {
          toolCallOrder.push(key);
          toolCallsByKey.set(key, {
            key,
            callId,
            turnId,
            seq: ev.seq,
            toolName,
            status: succeeded ? "succeeded" : "failed",
            completedSummary: summary,
            createdAt: ev.created_at,
            completedAt: ev.created_at,
          });
        } else {
          toolCallsByKey.set(key, {
            ...existing,
            toolName: toolName || existing.toolName,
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
        if (turnId) {
          pendingApprovalTurnIds.add(turnId);
        }
        break;
      }
      case "approval_resolved": {
        const decisionCardId = asString(payload.decision_card_id);
        const approved = asBool(payload.approved) ?? false;
        const resolution = asString(payload.resolution);
        const reason = asString(payload.reason);
        const key = decisionCardId ?? `approval_${ev.seq}`;
        const existing = approvalsByKey.get(key);
        if (existing) {
          approvalsByKey.set(key, {
            ...existing,
            status: approved ? "approved" : "rejected",
            resolution,
            reason,
          });
          if (existing.turnId) {
            pendingApprovalTurnIds.delete(existing.turnId);
          }
        }
        if (turnId) {
          pendingApprovalTurnIds.delete(turnId);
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
          pendingApprovalTurnIds.delete(turnId);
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
          pendingApprovalTurnIds.delete(turnId);
          const partial = asString(payload.partial_text);
          if (partial) {
            finalTextByTurn.set(turnId, partial);
          }
        }
        break;
      }
      case "turn_failed": {
        if (turnId) {
          turnStatuses.set(turnId, "failed");
          pendingApprovalTurnIds.delete(turnId);
          const errMsg = asString(payload.error);
          if (errMsg) {
            errorByTurn.set(turnId, errMsg);
          }
        }
        break;
      }
      default:
        break;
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

  // If no running turn but there's a queued turn, treat the head queued turn as active for stop control.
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
    toolCalls: toolCallOrder.map((k) => toolCallsByKey.get(k)!),
    approvals: approvalOrder.map((k) => approvalsByKey.get(k)!),
    checkpointsByTurn,
    activeTurn,
    queuedTurns,
    latestEventSeq,
  };
}
