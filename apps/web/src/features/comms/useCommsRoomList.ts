import {
  useEffect,
  useMemo,
  useRef,
  type Dispatch,
  type SetStateAction,
} from "react";
import type { UseQueryResult } from "@tanstack/react-query";
import { roomNeedsAttention } from "../../lib/commsRooms";
import { formatAgentRoleLabel } from "../../lib/formatRole";
import type { CommsRoomListResponse, CommsRoomSummary } from "../../types";
import type { CommsRoomBucket } from "./commsSearch";

/** The rooms to list, by search and status, and the one that is open. */
export function useCommsRoomList({
  roomsQuery,
  liveRoomSnapshots,
  searchQuery,
  bucket,
  selectedRoomId,
  setSelectedRoomId,
}: {
  roomsQuery: UseQueryResult<CommsRoomListResponse>;
  liveRoomSnapshots: Record<string, CommsRoomSummary>;
  searchQuery: string;
  bucket: CommsRoomBucket;
  selectedRoomId: string | null;
  setSelectedRoomId: Dispatch<SetStateAction<string | null>>;
}) {
  // Merge REST room list with strictly newer live SSE room snapshots (prefer fresh REST on timestamp ties)
  const rooms = useMemo(() => {
    const list = roomsQuery.data?.rooms ?? [];
    const byId = new Map<string, CommsRoomSummary>();
    for (const r of list) {
      byId.set(r.id, r);
    }
    for (const [id, snap] of Object.entries(liveRoomSnapshots)) {
      const existing = byId.get(id);
      const snapTs = Date.parse(snap.updated_at);
      const existingTs = existing
        ? Date.parse(existing.updated_at)
        : Number.NEGATIVE_INFINITY;
      if (
        !existing ||
        (!Number.isNaN(snapTs) && !Number.isNaN(existingTs) && snapTs > existingTs)
      ) {
        byId.set(id, snap);
      }
    }
    return Array.from(byId.values()).sort(
      (a, b) => Date.parse(b.updated_at) - Date.parse(a.updated_at),
    );
  }, [liveRoomSnapshots, roomsQuery.data?.rooms]);

  // Search filtering
  const hasActiveSearch = searchQuery.trim().length > 0;
  const filteredRooms = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    if (!q) return rooms;
    return rooms.filter((room) => {
      const haystack = [
        room.title,
        room.topic,
        room.latest_message_preview ?? "",
        room.latest_message_sender ?? "",
        ...room.participants.flatMap((p) => [
          p.agent_name,
          p.agent_role,
          formatAgentRoleLabel(p.agent_role),
          p.team_name,
        ]),
      ]
        .join(" ")
        .toLowerCase();
      return haystack.includes(q);
    });
  }, [rooms, searchQuery]);

  const needsInputRooms = useMemo(
    () => filteredRooms.filter(roomNeedsAttention),
    [filteredRooms],
  );
  const activeRooms = useMemo(
    () =>
      filteredRooms.filter(
        (r) => r.status === "active" && !roomNeedsAttention(r),
      ),
    [filteredRooms],
  );
  const closedRooms = useMemo(
    () => filteredRooms.filter((r) => r.status === "closed"),
    [filteredRooms],
  );

  const visibleMainRooms = useMemo(() => {
    switch (bucket) {
      case "needs_input":
        return needsInputRooms;
      case "active":
        return activeRooms;
      case "closed":
        return closedRooms;
      case "all":
        return [...needsInputRooms, ...activeRooms];
    }
  }, [activeRooms, bucket, closedRooms, needsInputRooms]);

  const fallbackRoomId = visibleMainRooms[0]?.id ?? closedRooms[0]?.id ?? null;

  // Pin initial selection once rooms load so SSE reorderings never silently jump selection mid-compose
  useEffect(() => {
    if (selectedRoomId === null && fallbackRoomId !== null) {
      // A link may have selected a room in this same commit; never override it.
      setSelectedRoomId((current) => current ?? fallbackRoomId);
    }
  }, [fallbackRoomId, selectedRoomId]);

  const effectiveRoomId = selectedRoomId ?? fallbackRoomId;
  const selectedRoomIdRef = useRef<string | null>(effectiveRoomId);
  selectedRoomIdRef.current = effectiveRoomId;

  return {
    hasActiveSearch,
    needsInputRooms,
    activeRooms,
    closedRooms,
    visibleMainRooms,
    effectiveRoomId,
    selectedRoomIdRef,
  };
}

export type CommsRoomList = ReturnType<typeof useCommsRoomList>;
