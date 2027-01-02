import { useRef, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import { reportError } from "../../lib/errorFormatting";
import type { CommsApprovalError, CommsApprovalOutcome } from "./roomApprovals";

/** The owner's decisions on approval cards, while they are sent and until the room shows them. */
export function useRoomApprovals(orgId: string | undefined) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  // Keyed by decision card id
  const [localApprovalOutcomes, setLocalApprovalOutcomes] = useState<
    Record<string, CommsApprovalOutcome>
  >({});
  const [approvalErrors, setApprovalErrors] = useState<
    Record<string, CommsApprovalError>
  >({});
  const resolvingApprovalIdsRef = useRef(new Set<string>());
  const [resolvingApprovalIds, setResolvingApprovalIds] = useState<
    ReadonlySet<string>
  >(new Set());

  function beginApprovalRequest(cardId: string): boolean {
    if (resolvingApprovalIdsRef.current.has(cardId)) return false;
    resolvingApprovalIdsRef.current.add(cardId);
    setResolvingApprovalIds(new Set(resolvingApprovalIdsRef.current));
    return true;
  }

  function endApprovalRequest(cardId: string) {
    resolvingApprovalIdsRef.current.delete(cardId);
    setResolvingApprovalIds(new Set(resolvingApprovalIdsRef.current));
  }

  /** Settles once the room has refetched, whether or not that succeeded. */
  function refreshApprovalState(roomId: string): Promise<void> {
    void queryClient.invalidateQueries({ queryKey: ["inbox"] });
    void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
    return queryClient.invalidateQueries({
      queryKey: ["comms-room-detail", roomId],
    });
  }

  async function handleResolveApproval(
    roomId: string,
    cardId: string,
    approve: boolean,
    note?: string,
  ) {
    if (!beginApprovalRequest(cardId)) return;
    setApprovalErrors(({ [cardId]: _cleared, ...rest }) => rest);

    try {
      const res = await api.resolveCommsRoomApproval(
        roomId,
        cardId,
        note ? { approve, note } : { approve },
        orgId,
      );
      setLocalApprovalOutcomes((prev) => ({
        ...prev,
        [cardId]: {
          approved: res.approved,
          resolution: res.resolution,
          reason: note,
        },
      }));
      void refreshApprovalState(roomId);
    } catch (err) {
      const isConflict =
        err instanceof ApiError && (err.status === 409 || err.status === 404);
      setApprovalErrors((prev) => ({
        ...prev,
        [cardId]: {
          ...reportError(err, "Unable to resolve this approval. Try again."),
          isConflict,
        },
      }));
      // Set before refreshing, so the card stays locked unless the room shows the outcome.
      if (isConflict) await refreshApprovalState(roomId);
    } finally {
      endApprovalRequest(cardId);
    }
  }

  async function handleRefreshApproval(roomId: string, cardId: string) {
    if (!beginApprovalRequest(cardId)) return;
    try {
      await refreshApprovalState(roomId);
    } finally {
      endApprovalRequest(cardId);
    }
  }

  return {
    localApprovalOutcomes,
    setLocalApprovalOutcomes,
    approvalErrors,
    setApprovalErrors,
    resolvingApprovalIds,
    handleResolveApproval,
    handleRefreshApproval,
  };
}

export type RoomApprovals = ReturnType<typeof useRoomApprovals>;
