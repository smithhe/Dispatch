import {
  classifySessionBucket,
  isSessionSnoozed,
  sessionNeedsInput,
  type ChatHubBucket,
} from "../../../lib/chatRuntime";
import type { ChatWorkspaceMode } from "../../../lib/chatWorkspace";
import { formatAgentRoleLabel } from "../../../lib/formatRole";
import type { AgentChatSessionSummary, OrgChatStreamEvent } from "../../../types";

export interface ChatHubSearchParams {
  mode?: ChatWorkspaceMode;
  session?: string;
  agentId?: string;
  productId?: string;
  projectId?: string;
  ticketId?: string;
  bucket?: ChatHubBucket;
  /** Inline question to scroll to in the open thread. */
  question?: string;
}

export const BUCKET_OPTIONS: readonly {
  id: ChatHubBucket;
  label: string;
}[] = [
  { id: "all", label: "All" },
  { id: "attention", label: "Needs Attention" },
  { id: "pinned", label: "Pinned" },
  { id: "active", label: "Active" },
  { id: "snoozed", label: "Snoozed" },
];

export const GROUP_SECTIONS: readonly {
  id: Exclude<ChatHubBucket, "all">;
  label: string;
}[] = [
  { id: "attention", label: "Needs Attention" },
  { id: "pinned", label: "Pinned" },
  { id: "active", label: "Active" },
  { id: "snoozed", label: "Snoozed" },
  { id: "archived", label: "Archived" },
];

export type RowStatusTone = "attention" | "unread" | "muted" | "error";

export function getRowStatusIndicator(
  session: AgentChatSessionSummary,
  unreadCount: number,
  snoozed: boolean,
  nowMs: number,
  isRunning: boolean,
  liveEvent?: OrgChatStreamEvent,
): { label: string; tone: RowStatusTone } | null {
  const snoozeTs = session.snoozed_until
    ? Date.parse(session.snoozed_until)
    : Number.NaN;
  const updatedTs = Date.parse(session.updated_at);
  const lastMessageTs = session.last_message_at
    ? Date.parse(session.last_message_at)
    : Number.NaN;
  const snoozeExpiredUnsuperseded =
    !Number.isNaN(snoozeTs) &&
    snoozeTs <= nowMs &&
    !Number.isNaN(updatedTs) &&
    updatedTs <= snoozeTs &&
    (!session.last_message_at ||
      (!Number.isNaN(lastMessageTs) && lastMessageTs <= snoozeTs));

  const needsInput = sessionNeedsInput(session);
  if (
    session.status === "active" &&
    snoozeExpiredUnsuperseded &&
    (needsInput || Boolean(session.needs_attention) || unreadCount > 0)
  ) {
    return { label: "Woke up", tone: "attention" };
  }
  if (
    session.status === "active" &&
    !snoozed &&
    (needsInput || session.needs_attention)
  ) {
    return {
      label: needsInput ? "Needs input" : "Needs attention",
      tone: "attention",
    };
  }
  if (session.status === "active" && !snoozed && unreadCount > 0) {
    return { label: "Unread", tone: "unread" };
  }
  if (snoozed) {
    return { label: "Snoozed", tone: "muted" };
  }
  if (session.status === "archived") {
    return { label: "Archived", tone: "muted" };
  }
  if (isRunning) {
    return null;
  }
  const latestTurnStatus = liveEvent?.turn_status;
  if (
    latestTurnStatus === "failed" ||
    latestTurnStatus === "unavailable" ||
    liveEvent?.kind === "turn_failed"
  ) {
    return { label: "Failed", tone: "error" };
  }
  if (
    latestTurnStatus === "interrupted" ||
    liveEvent?.kind === "turn_interrupted"
  ) {
    return { label: "Stopped", tone: "muted" };
  }
  return null;
}

export interface PortalMenuPosition {
  left: number;
  top?: number;
  bottom?: number;
  maxHeight: number;
}

export function computePortalMenuPosition(
  triggerRect: DOMRect,
): PortalMenuPosition {
  const menuWidth = 228;
  const viewportW = typeof window !== "undefined" ? window.innerWidth : 1280;
  const viewportH = typeof window !== "undefined" ? window.innerHeight : 800;
  const left = Math.max(
    8,
    Math.min(triggerRect.right - menuWidth, viewportW - menuWidth - 8),
  );
  const spaceBelow = viewportH - triggerRect.bottom - 8;
  const spaceAbove = triggerRect.top - 8;
  if (spaceBelow >= 280 || spaceBelow >= spaceAbove) {
    return {
      left,
      top: Math.max(8, triggerRect.bottom + 4),
      maxHeight: Math.max(140, spaceBelow - 4),
    };
  }
  return {
    left,
    bottom: Math.max(8, viewportH - triggerRect.top + 4),
    maxHeight: Math.max(140, spaceAbove - 4),
  };
}

export interface ChatHubEntityFilters {
  agentFilter: string;
  productFilter: string;
  projectFilter: string;
  ticketFilter: string;
  searchQuery: string;
}

export function filterChatHubSessions(
  sessions: readonly AgentChatSessionSummary[],
  {
    agentFilter,
    productFilter,
    projectFilter,
    ticketFilter,
    searchQuery,
  }: ChatHubEntityFilters,
): AgentChatSessionSummary[] {
  const q = searchQuery.trim().toLowerCase();
  return sessions.filter((s) => {
    if (agentFilter && s.agent_id !== agentFilter) return false;
    if (productFilter && s.product_id !== productFilter) return false;
    if (projectFilter && s.project_id !== projectFilter) return false;
    if (ticketFilter && s.ticket_id !== ticketFilter) return false;
    if (q) {
      const haystack = [
        s.title,
        s.agent_name,
        s.agent_role,
        formatAgentRoleLabel(s.agent_role),
        s.product_name ?? "",
        s.repository ?? "",
        s.last_message_preview ?? "",
      ]
        .join(" ")
        .toLowerCase();
      if (!haystack.includes(q)) return false;
    }
    return true;
  });
}

export function countChatHubBuckets(
  entityFilteredSessions: readonly AgentChatSessionSummary[],
  nowMs: number,
): Record<ChatHubBucket, number> {
  const counts: Record<ChatHubBucket, number> = {
    all: 0,
    attention: 0,
    pinned: 0,
    active: 0,
    snoozed: 0,
    archived: 0,
  };
  for (const session of entityFilteredSessions) {
    const b = classifySessionBucket(session, nowMs);
    if (b === "archived") {
      counts.archived += 1;
    } else {
      counts.all += 1;
      if (b === "snoozed") {
        counts.snoozed += 1;
      } else {
        if (b === "attention") {
          counts.attention += 1;
        }
        // Explicit Pinned tab includes all active non-snoozed pinned threads,
        // and Active includes all active non-snoozed unpinned threads (matching
        // the Pinned / Active sections in All view, even when needing attention).
        if (session.pinned) {
          counts.pinned += 1;
        } else {
          counts.active += 1;
        }
      }
    }
  }
  return counts;
}

export function selectVisibleChatHubSessions(
  entityFilteredSessions: readonly AgentChatSessionSummary[],
  bucket: ChatHubBucket,
  nowMs: number,
): AgentChatSessionSummary[] {
  if (bucket === "all") {
    return entityFilteredSessions.filter((s) => s.status !== "archived");
  }
  if (bucket === "pinned") {
    return entityFilteredSessions.filter(
      (s) => s.status === "active" && !isSessionSnoozed(s, nowMs) && s.pinned,
    );
  }
  if (bucket === "active") {
    return entityFilteredSessions.filter(
      (s) => s.status === "active" && !isSessionSnoozed(s, nowMs) && !s.pinned,
    );
  }
  return entityFilteredSessions.filter(
    (s) => classifySessionBucket(s, nowMs) === bucket,
  );
}

export function resolveBucketSectionLabel(bucket: ChatHubBucket): string {
  return GROUP_SECTIONS.find((g) => g.id === bucket)?.label ?? bucket;
}
