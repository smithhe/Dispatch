import { useEffect, useId, useRef, useState } from "react";
import type { useNavigate } from "@tanstack/react-router";
import { usePaneFocus } from "../../components/ChatWorkspace";
import type { AgentCommsSearchParams, CommsRoomBucket } from "./commsSearch";

/** Which room is open and how the room list is filtered, in step with the URL. */
export function useRoomSelection({
  initialSearch,
  navigate,
}: {
  initialSearch: AgentCommsSearchParams;
  navigate: ReturnType<typeof useNavigate>;
}) {
  const closedFooterListId = useId();
  const [closedFooterOpen, setClosedFooterOpen] = useState(false);
  const [closedSearchDismissed, setClosedSearchDismissed] = useState(false);

  const [selectedRoomId, setSelectedRoomId] = useState<string | null>(
    initialSearch.room ?? null,
  );
  // Whether the room was opened on purpose, not just preselected as the first in the list.
  const [roomOpened, setRoomOpened] = useState(Boolean(initialSearch.room));
  const pane = roomOpened ? "conversation" : "list";
  const shellRef = useRef<HTMLDivElement | null>(null);
  usePaneFocus(shellRef, pane);
  const [bucket, setBucket] = useState<CommsRoomBucket>(
    initialSearch.status ?? "all",
  );
  const [searchQuery, setSearchQuery] = useState("");
  const prevInitialRoomRef = useRef<string | undefined>(initialSearch.room);
  const prevInitialStatusRef = useRef<CommsRoomBucket | undefined>(
    initialSearch.status,
  );

  // Sync external URL search changes independently so changing status filter never unpins selectedRoomId
  useEffect(() => {
    if (prevInitialRoomRef.current !== initialSearch.room) {
      prevInitialRoomRef.current = initialSearch.room;
      setSelectedRoomId(initialSearch.room ?? null);
      setRoomOpened(Boolean(initialSearch.room));
    }
  }, [initialSearch.room]);

  useEffect(() => {
    if (prevInitialStatusRef.current !== initialSearch.status) {
      prevInitialStatusRef.current = initialSearch.status;
      setBucket(initialSearch.status ?? "all");
    }
  }, [initialSearch.status]);

  function syncUrlSearch(overrides: Partial<AgentCommsSearchParams>) {
    const nextRoom =
      "room" in overrides
        ? overrides.room
        : roomOpened
          ? (selectedRoomId ?? undefined)
          : undefined;
    const nextStatus =
      "status" in overrides
        ? overrides.status
        : bucket === "all"
          ? undefined
          : bucket;
    void navigate({
      to: "/comms",
      search: {
        room: nextRoom || undefined,
        status: nextStatus && nextStatus !== "all" ? nextStatus : undefined,
      },
      replace: true,
    });
  }

  function handleSelectRoom(roomId: string) {
    setSelectedRoomId(roomId);
    setRoomOpened(true);
    syncUrlSearch({ room: roomId });
  }

  function handleBackToRooms() {
    setRoomOpened(false);
    syncUrlSearch({ room: undefined });
  }

  function handleBucketChange(next: CommsRoomBucket) {
    setBucket(next);
    syncUrlSearch({ status: next === "all" ? undefined : next });
  }

  return {
    closedFooterListId,
    closedFooterOpen,
    setClosedFooterOpen,
    closedSearchDismissed,
    setClosedSearchDismissed,
    selectedRoomId,
    setSelectedRoomId,
    setRoomOpened,
    pane,
    shellRef,
    bucket,
    setBucket,
    searchQuery,
    setSearchQuery,
    syncUrlSearch,
    handleSelectRoom,
    handleBackToRooms,
    handleBucketChange,
  };
}

export type RoomSelection = ReturnType<typeof useRoomSelection>;
