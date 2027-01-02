import { useQuery } from "@tanstack/react-query";
import { useWorkspaceApi } from "../../api/workspace";
import { roomNeedsAttention } from "../../lib/commsRooms";
import { refetchAfterTransientError } from "../../lib/queryRefresher";

/** The reads behind the shell's badges, and the org that its event streams are opened for. */
export function useShellQueries() {
  const api = useWorkspaceApi();

  const dashboardQuery = useQuery({
    queryKey: ["dashboard"],
    queryFn: ({ signal }) => api.getDashboard(undefined, signal),
    staleTime: 15_000,
    refetchInterval: 20_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

  const dashboard = dashboardQuery.data;

  // Stable query key avoids boot double-fetch when dashboardQuery resolves,
  // and `include_archived: true` ensures archived sessions never inflate the badge.
  const chatSessionsBadgeQuery = useQuery({
    queryKey: ["chat-sessions", "shell-badge"],
    queryFn: ({ signal }) =>
      api.listChatSessions({ include_archived: true }, signal),
    staleTime: 15_000,
    refetchInterval: refetchAfterTransientError,
    retry: false,
  });

  const commsRoomsBadgeQuery = useQuery({
    queryKey: ["comms-rooms", "shell-badge"],
    queryFn: async ({ signal }) => {
      const lists = await Promise.all([
        api.listCommsRooms({ status: "needs_owner_input" }, signal),
        api.listCommsRooms({ status: "paused" }, signal),
        // An active room can still have an unanswered question or a pending approval.
        api.listCommsRooms({ status: "active" }, signal),
      ]);
      // Counts rooms, not questions or approvals, so one room is never counted twice.
      const attentionIds = new Set(
        lists
          .flatMap((list) => list.rooms)
          .filter(roomNeedsAttention)
          .map((room) => room.id),
      );
      return {
        org_id: lists.find((list) => list.org_id)?.org_id,
        attentionCount: attentionIds.size,
      };
    },
    staleTime: 15_000,
    refetchInterval: 20_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

  // Whichever answers, so that one failed and one hanging request do not hold up live updates.
  const resolvedOrgId =
    dashboard?.org_id ??
    chatSessionsBadgeQuery.data?.org_id ??
    commsRoomsBadgeQuery.data?.org_id;

  return {
    dashboardQuery,
    chatSessionsBadgeQuery,
    commsRoomsBadgeQuery,
    resolvedOrgId,
  };
}

export type ShellQueries = ReturnType<typeof useShellQueries>;
