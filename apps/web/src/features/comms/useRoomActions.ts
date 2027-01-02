import { useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useWorkspaceApi } from "../../api/workspace";
import { reportError, type ReportedError } from "../../lib/errorFormatting";
import { patchQueriesData } from "../../lib/queryRefresher";
import type { CommsRoomDetailResponse } from "../../types";
import { omitKeys } from "./roomBuffers";
import { upsertRoomInListCache } from "./roomListCache";

type RoomActionKind = "send" | "pause" | "resume" | "close";

/** Stays until it is dismissed or the same action is tried again. */
interface RoomActionError extends ReportedError {
  kind: RoomActionKind;
  retry?: () => void;
}

export const ROOM_ACTION_ERROR_TITLES: Record<RoomActionKind, string> = {
  send: "Send message failed",
  pause: "Pause room failed",
  resume: "Resume room failed",
  close: "Close room failed",
};

/** What the owner does to a room: post a message, pause, resume, and close it. */
export function useRoomActions({
  orgId,
  clearRoomDraft,
}: {
  orgId: string | undefined;
  clearRoomDraft: (roomId: string) => void;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const [actionErrorByRoom, setActionErrorByRoom] = useState<
    Record<string, RoomActionError>
  >({});

  function clearRoomActionError(roomId: string, kind?: RoomActionKind) {
    setActionErrorByRoom((prev) =>
      prev[roomId] && (!kind || prev[roomId].kind === kind)
        ? omitKeys(prev, new Set([roomId]))
        : prev,
    );
  }

  function reportRoomActionError(
    roomId: string,
    kind: RoomActionKind,
    err: unknown,
    fallback: string,
    retry?: () => void,
  ) {
    setActionErrorByRoom((prev) => ({
      ...prev,
      [roomId]: { ...reportError(err, fallback), kind, retry },
    }));
  }

  function retryRoomAction(
    kind: Exclude<RoomActionKind, "send">,
    roomId: string,
  ): void {
    ({
      pause: pauseMutation,
      resume: continueMutation,
      close: closeMutation,
    })[kind].mutate(roomId);
  }

  const postMessageMutation = useMutation({
    onMutate: (vars: {
      roomId: string;
      content: string;
      mentioned_agent_ids: string[];
    }) => clearRoomActionError(vars.roomId, "send"),
    mutationFn: (payload: {
      roomId: string;
      content: string;
      mentioned_agent_ids: string[];
    }) =>
      api.postCommsRoomMessage(
        payload.roomId,
        {
          content: payload.content,
          mentioned_agent_ids: payload.mentioned_agent_ids,
        },
        { orgId },
      ),
    onSuccess: (res, vars) => {
      clearRoomDraft(vars.roomId);
      upsertRoomInListCache(queryClient, res.room);
      patchQueriesData<CommsRoomDetailResponse>(
        queryClient,
        { queryKey: ["comms-room-detail", vars.roomId] },
        (prev) => {
          if (!prev) return prev;
          const nextMsgs = prev.messages.some((m) => m.id === res.message.id)
            ? prev.messages
            : [...prev.messages, res.message].sort((a, b) => a.seq - b.seq);
          const nextTurns = [...prev.turns];
          for (const t of res.enqueued_turns) {
            if (!nextTurns.some((existing) => existing.id === t.id)) {
              nextTurns.push(t);
            }
          }
          return {
            ...prev,
            room: res.room,
            messages: nextMsgs,
            turns: nextTurns,
          };
        },
      );
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", vars.roomId],
      });
    },
    onError: (err, vars) => {
      // The draft is still in the composer, so Send is the retry.
      reportRoomActionError(vars.roomId, "send", err, "Unable to send message.");
    },
  });

  const pauseMutation = useMutation({
    onMutate: (roomId: string) => clearRoomActionError(roomId, "pause"),
    mutationFn: (roomId: string) => api.pauseCommsRoom(roomId, { orgId }),
    onSuccess: (res) => {
      upsertRoomInListCache(queryClient, res.room);
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", res.room.id],
      });
    },
    onError: (err, roomId) => {
      reportRoomActionError(
        roomId,
        "pause",
        err,
        "Unable to pause room.",
        () => retryRoomAction("pause", roomId),
      );
    },
  });

  const continueMutation = useMutation({
    onMutate: (roomId: string) => clearRoomActionError(roomId, "resume"),
    mutationFn: (roomId: string) => api.continueCommsRoom(roomId, { orgId }),
    onSuccess: (res) => {
      upsertRoomInListCache(queryClient, res.room);
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", res.room.id],
      });
    },
    onError: (err, roomId) => {
      reportRoomActionError(
        roomId,
        "resume",
        err,
        "Unable to resume room.",
        () => retryRoomAction("resume", roomId),
      );
    },
  });

  const closeMutation = useMutation({
    onMutate: (roomId: string) => clearRoomActionError(roomId, "close"),
    mutationFn: (roomId: string) => api.closeCommsRoom(roomId, { orgId }),
    onSuccess: (res) => {
      upsertRoomInListCache(queryClient, res.room);
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", res.room.id],
      });
    },
    onError: (err, roomId) => {
      reportRoomActionError(
        roomId,
        "close",
        err,
        "Unable to close room.",
        () => retryRoomAction("close", roomId),
      );
    },
  });

  const isBusyAction =
    pauseMutation.isPending ||
    continueMutation.isPending ||
    closeMutation.isPending;

  return {
    actionErrorByRoom,
    clearRoomActionError,
    postMessageMutation,
    pauseMutation,
    continueMutation,
    closeMutation,
    isBusyAction,
  };
}

export type RoomActions = ReturnType<typeof useRoomActions>;
