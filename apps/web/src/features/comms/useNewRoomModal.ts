import { useMemo, useState, type FormEvent, type RefObject } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import {
  MAX_MESSAGE_BYTES,
  messageByteLength,
  trimMessage,
} from "../../components/ErrorBanner";
import {
  extractMentionedAgentIds,
  mentionProblem,
  type MentionParticipant,
} from "../../lib/mentions";
import type {
  CommsRoomDetailResponse,
  CommsRoomListResponse,
  OwnerAgentDetail,
} from "../../types";
import { upsertRoomInListCache } from "./roomListCache";
import type { RoomSelection } from "./useRoomSelection";

/**
 * State and mutation behind the New Room modal. The view owns them, not the modal, so that a
 * request in flight outlives the modal being closed.
 */
export function useNewRoomModal({
  orgId,
  agentsById,
  knownMentionAgents,
  selection,
  pendingFocusRoomRef,
}: {
  orgId: string | undefined;
  agentsById: ReadonlyMap<string, OwnerAgentDetail>;
  knownMentionAgents: readonly MentionParticipant[];
  selection: RoomSelection;
  pendingFocusRoomRef: RefObject<string | null>;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const { bucket, setBucket, setSelectedRoomId, setRoomOpened, syncUrlSearch } =
    selection;

  const [newRoomOpen, setNewRoomOpen] = useState(false);
  const [newTitle, setNewTitle] = useState("");
  const [newTopic, setNewTopic] = useState("");
  const [newParticipantIds, setNewParticipantIds] = useState<string[]>([]);
  const [newInitialMessage, setNewInitialMessage] = useState("");
  const [newRoomError, setNewRoomError] = useState<string | null>(null);

  const newRoomParticipants = useMemo<MentionParticipant[]>(
    () =>
      newParticipantIds.flatMap((id) => {
        const agent = agentsById.get(id);
        return agent
          ? [{ agent_id: agent.id, agent_name: agent.name, agent_role: agent.role }]
          : [];
      }),
    [agentsById, newParticipantIds],
  );
  const newMentionProblem = mentionProblem(
    trimMessage(newInitialMessage),
    newRoomParticipants,
    knownMentionAgents,
  );
  const newInitialMessageBytes = useMemo(
    () => messageByteLength(newInitialMessage),
    [newInitialMessage],
  );
  const isNewInitialMessageTooLong = newInitialMessageBytes > MAX_MESSAGE_BYTES;

  const createRoomMutation = useMutation({
    mutationFn: () =>
      api.createCommsRoom({
        org_id: orgId,
        title: newTitle.trim(),
        topic: newTopic.trim() || undefined,
        participant_agent_ids: newParticipantIds,
        initial_message: trimMessage(newInitialMessage) || undefined,
        mentioned_agent_ids: extractMentionedAgentIds(
          trimMessage(newInitialMessage),
          newRoomParticipants,
          knownMentionAgents,
        ),
      }),
    onSuccess: (created) => {
      setNewRoomOpen(false);
      setNewTitle("");
      setNewTopic("");
      setNewParticipantIds([]);
      setNewInitialMessage("");
      setNewRoomError(null);
      pendingFocusRoomRef.current = created.room.id;
      setSelectedRoomId(created.room.id);
      setRoomOpened(true);
      if (bucket === "closed") {
        setBucket("all");
      }
      // The event of a new room can arrive, and the room be loaded, before this answer does. It
      // says how the room was when it was created, so what is loaded is never older.
      queryClient.setQueryData<CommsRoomDetailResponse>(
        ["comms-room-detail", created.room.id],
        (prev) => (prev ? undefined : created),
      );
      // Starts a list that has not loaded with the new room. One that has is only patched.
      queryClient.setQueryData<CommsRoomListResponse>(
        ["comms-rooms", "all-buckets"],
        (prev) =>
          prev
            ? undefined
            : { org_id: created.room.org_id, rooms: [created.room] },
      );
      const isListed = queryClient
        .getQueryData<CommsRoomListResponse>(["comms-rooms", "all-buckets"])
        ?.rooms.some((room) => room.id === created.room.id);
      if (!isListed) upsertRoomInListCache(queryClient, created.room);
      syncUrlSearch({ room: created.room.id, status: "all" });
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      // An agent may have replied to the opening message before this answer arrived, and its
      // events had no cached room to update.
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", created.room.id],
      });
    },
    onError: (err) => {
      setNewRoomError(
        err instanceof ApiError
          ? err.message
          : "Unable to create communication room.",
      );
    },
  });

  function openNewRoomModal() {
    setNewTitle("");
    setNewTopic("");
    setNewParticipantIds([]);
    setNewInitialMessage("");
    setNewRoomError(null);
    setNewRoomOpen(true);
  }

  function toggleNewParticipant(agentId: string) {
    setNewParticipantIds((prev) =>
      prev.includes(agentId)
        ? prev.filter((id) => id !== agentId)
        : [...prev, agentId],
    );
  }

  function handleCreateRoomSubmit(e: FormEvent) {
    e.preventDefault();
    if (createRoomMutation.isPending) return;
    if (!newTitle.trim()) {
      setNewRoomError("Room title is required.");
      return;
    }
    if (newParticipantIds.length === 0) {
      setNewRoomError("Select at least one active participant.");
      return;
    }
    if (newMentionProblem || isNewInitialMessageTooLong) return;
    setNewRoomError(null);
    createRoomMutation.mutate();
  }

  const newRoomTeamCount = useMemo(() => {
    const teamIds = new Set<string>();
    for (const id of newParticipantIds) {
      const a = agentsById.get(id);
      if (a) teamIds.add(a.team_id);
    }
    return teamIds.size;
  }, [agentsById, newParticipantIds]);

  return {
    newRoomOpen,
    setNewRoomOpen,
    newTitle,
    setNewTitle,
    newTopic,
    setNewTopic,
    newParticipantIds,
    newInitialMessage,
    setNewInitialMessage,
    newRoomError,
    newMentionProblem,
    newInitialMessageBytes,
    isNewInitialMessageTooLong,
    newRoomTeamCount,
    createRoomMutation,
    openNewRoomModal,
    toggleNewParticipant,
    handleCreateRoomSubmit,
  };
}

export type NewRoomModalState = ReturnType<typeof useNewRoomModal>;
