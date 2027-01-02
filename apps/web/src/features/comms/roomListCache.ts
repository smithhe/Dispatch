import type { QueryClient } from "@tanstack/react-query";
import { patchQueriesData } from "../../lib/queryRefresher";
import type { CommsRoomListResponse, CommsRoomSummary } from "../../types";

export function upsertRoomInListCache(
  queryClient: QueryClient,
  updatedRoom: CommsRoomSummary,
) {
  patchQueriesData<CommsRoomListResponse>(
    queryClient,
    { queryKey: ["comms-rooms", "all-buckets"] },
    (prev) => {
      if (!prev) return prev;
      const exists = prev.rooms.some((r) => r.id === updatedRoom.id);
      return {
        ...prev,
        rooms: exists
          ? prev.rooms.map((r) => (r.id === updatedRoom.id ? updatedRoom : r))
          : [updatedRoom, ...prev.rooms],
      };
    },
  );
}
