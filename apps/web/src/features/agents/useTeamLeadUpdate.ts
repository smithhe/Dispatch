import { useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import type { AgentsTeamsResponse } from "../../types";

export function useTeamLeadUpdate(orgId: string | undefined) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const [teamLeadError, setTeamLeadError] = useState<string | null>(null);

  const updateTeamLeadMutation = useMutation({
    mutationFn: (payload: { teamId: string; leadAgentId: string | null }) =>
      api.updateTeam(
        payload.teamId,
        payload.leadAgentId
          ? { lead_agent_id: payload.leadAgentId }
          : { clear_lead_agent_id: true },
        { orgId },
      ),
    onSuccess: (updatedTeam) => {
      setTeamLeadError(null);
      queryClient.setQueryData<AgentsTeamsResponse>(
        ["agents-teams"],
        (prev) => {
          if (!prev) return prev;
          return {
            ...prev,
            teams: prev.teams.map((t) =>
              t.id === updatedTeam.id ? updatedTeam : t,
            ),
          };
        },
      );
      void queryClient.invalidateQueries({ queryKey: ["agents-teams"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
    },
    onError: (err) => {
      setTeamLeadError(
        err instanceof ApiError
          ? err.message
          : "Failed to update team lead.",
      );
    },
  });

  return { teamLeadError, updateTeamLeadMutation };
}
