import { useMemo } from "react";
import {
  isSessionAttentionOrUnread,
  reconcileOrgChatEvent,
  sessionNeedsInput,
} from "../../lib/chatRuntime";
import type { LiveChatSessions } from "./useLiveChatSessions";
import type { ShellQueries } from "./useShellQueries";

/** How many chats need the owner, going by the loaded ones and what the stream added since. */
export function useChatAttentionCount({
  chatSessionsBadgeQuery,
  liveChatBadgeEvents,
}: Pick<ShellQueries, "chatSessionsBadgeQuery"> &
  Pick<LiveChatSessions, "liveChatBadgeEvents">): number {
  const chatAttentionCount = useMemo(() => {
    const sessions = chatSessionsBadgeQuery.data?.sessions ?? [];
    const seenIds = new Set<string>();
    const nowMs = Date.now();
    let count = 0;

    for (const session of sessions) {
      seenIds.add(session.id);
      const merged = reconcileOrgChatEvent(
        session,
        liveChatBadgeEvents[session.id],
      );
      if (isSessionAttentionOrUnread(merged, nowMs)) {
        count += 1;
      }
    }

    for (const [sessionId, live] of Object.entries(liveChatBadgeEvents)) {
      if (seenIds.has(sessionId)) continue;
      const snoozed =
        Boolean(live.snoozed_until) && Date.parse(live.snoozed_until!) > nowMs;
      const unread =
        live.unread_count ??
        Math.max(0, live.latest_event_seq - live.last_read_seq);
      if (
        !snoozed &&
        (live.needs_attention ||
          sessionNeedsInput(live) ||
          unread > 0)
      ) {
        count += 1;
      }
    }
    return count;
  }, [chatSessionsBadgeQuery.data?.sessions, liveChatBadgeEvents]);

  return chatAttentionCount;
}
