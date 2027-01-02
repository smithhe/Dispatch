import type { AgentChatSessionSummary } from "../../types";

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

/** The owner has something to answer or approve in this thread. */
export function sessionNeedsInput(session: {
  pending_approval_count?: number;
  pending_question_count?: number;
}): boolean {
  return (
    (session.pending_approval_count ?? 0) > 0 ||
    (session.pending_question_count ?? 0) > 0
  );
}

export function isSessionAttentionOrUnread(
  session: AgentChatSessionSummary,
  nowMs: number = Date.now(),
): boolean {
  if (session.status !== "active" || isSessionSnoozed(session, nowMs)) {
    return false;
  }
  return (
    Boolean(session.needs_attention) ||
    sessionNeedsInput(session) ||
    getSessionUnreadCount(session) > 0
  );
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
