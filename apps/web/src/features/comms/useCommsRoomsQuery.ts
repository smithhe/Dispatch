import { useEffect, type Dispatch, type SetStateAction } from "react";
import { useQuery } from "@tanstack/react-query";
import { useWorkspaceApi } from "../../api/workspace";
import { refetchAfterTransientError } from "../../lib/queryRefresher";
import type { CommsRoomListResponse, CommsRoomSummary } from "../../types";

/** The persisted room list, which takes the place of the older live snapshots it catches up with. */
export function useCommsRoomsQuery(
  setLiveRoomSnapshots: Dispatch<
    SetStateAction<Record<string, CommsRoomSummary>>
  >,
) {
  const api = useWorkspaceApi();

  // Query each status bucket independently so 100 newer closed rooms never hide active/paused/escalated rooms
  const roomsQuery = useQuery<CommsRoomListResponse>({
    queryKey: ["comms-rooms", "all-buckets"],
    queryFn: async ({ signal }) => {
      const [needsInputRes, pausedRes, activeRes, closedRes] =
        await Promise.all([
          api.listCommsRooms({ status: "needs_owner_input" }, signal),
          api.listCommsRooms({ status: "paused" }, signal),
          api.listCommsRooms({ status: "active" }, signal),
          api.listCommsRooms({ status: "closed" }, signal),
        ]);
      const byId = new Map<string, CommsRoomSummary>();
      for (const batch of [
        needsInputRes.rooms,
        pausedRes.rooms,
        activeRes.rooms,
        closedRes.rooms,
      ]) {
        for (const room of batch) {
          const existing = byId.get(room.id);
          if (
            !existing ||
            Date.parse(room.updated_at) > Date.parse(existing.updated_at)
          ) {
            byId.set(room.id, room);
          }
        }
      }
      return {
        org_id:
          needsInputRes.org_id ??
          pausedRes.org_id ??
          activeRes.org_id ??
          closedRes.org_id,
        rooms: Array.from(byId.values()),
      };
    },
    staleTime: 10_000,
    refetchInterval: refetchAfterTransientError,
    retry: false,
  });

  // Retire superseded SSE room snapshots whenever fresh REST room data has >= updated_at
  useEffect(() => {
    const restRooms = roomsQuery.data?.rooms;
    if (!restRooms || restRooms.length === 0) return;
    const restById = new Map(restRooms.map((r) => [r.id, r]));
    setLiveRoomSnapshots((prev) => {
      let changed = false;
      const next: Record<string, CommsRoomSummary> = {};
      for (const [id, snap] of Object.entries(prev)) {
        const rest = restById.get(id);
        if (rest) {
          const restTs = Date.parse(rest.updated_at);
          const snapTs = Date.parse(snap.updated_at);
          if (
            Number.isNaN(snapTs) ||
            (!Number.isNaN(restTs) && restTs >= snapTs)
          ) {
            changed = true;
            continue;
          }
        }
        next[id] = snap;
      }
      return changed ? next : prev;
    });
  }, [roomsQuery.data]);

  return roomsQuery;
}
