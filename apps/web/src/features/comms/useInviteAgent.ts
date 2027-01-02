import { useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";

export function useInviteAgentState() {
  const [inviteOpen, setInviteOpen] = useState(false);
  const [inviteAgentId, setInviteAgentId] = useState("");
  const [inviteError, setInviteError] = useState<string | null>(null);

  return {
    inviteOpen,
    setInviteOpen,
    inviteAgentId,
    setInviteAgentId,
    inviteError,
    setInviteError,
  };
}

export type InviteAgentState = ReturnType<typeof useInviteAgentState>;

export function useInviteAgentMutation({
  orgId,
  inviteState,
}: {
  orgId: string | undefined;
  inviteState: InviteAgentState;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const { setInviteOpen, setInviteAgentId, setInviteError } = inviteState;

  const inviteMutation = useMutation({
    mutationFn: (payload: { roomId: string; agentId: string }) =>
      api.inviteCommsRoomParticipant(
        payload.roomId,
        { agent_id: payload.agentId },
        { orgId },
      ),
    onSuccess: (_participant, vars) => {
      setInviteOpen(false);
      setInviteAgentId("");
      setInviteError(null);
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", vars.roomId],
      });
    },
    onError: (err) => {
      setInviteError(
        err instanceof ApiError ? err.message : "Unable to invite agent.",
      );
    },
  });

  return inviteMutation;
}
