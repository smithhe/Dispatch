import { useMemo } from "react";
import { useQuery, type UseQueryResult } from "@tanstack/react-query";
import { useWorkspaceApi } from "../../api/workspace";
import { mentionNameKey, type MentionParticipant } from "../../lib/mentions";
import type { CommsRoomListResponse } from "../../types";

/** The organization's agents and skills, as the room list and its dialogs offer them. */
export function useCommsAgents(
  roomsQuery: UseQueryResult<CommsRoomListResponse>,
) {
  const api = useWorkspaceApi();

  const agentsQuery = useQuery({
    queryKey: ["agents-teams"],
    queryFn: ({ signal }) => api.listAgentsAndTeams(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const orgId = roomsQuery.data?.org_id ?? agentsQuery.data?.org_id;

  const skillsQuery = useQuery({
    queryKey: ["comms-chat-skills", orgId ?? null] as const,
    queryFn: ({ signal }) =>
      typeof api.listChatSkills === "function"
        ? api.listChatSkills({ orgId, signal })
        : Promise.resolve({ commands: [], skills: [] }),
    staleTime: 60_000,
    retry: false,
  });
  const allAgents = useMemo(
    () => agentsQuery.data?.agents ?? [],
    [agentsQuery.data?.agents],
  );
  const activeOrgAgents = useMemo(
    () => allAgents.filter((a) => a.status === "active"),
    [allAgents],
  );
  const agentsById = useMemo(
    () => new Map(allAgents.map((a) => [a.id, a])),
    [allAgents],
  );

  /** Lets a stale `@Name (agent_id)` be recognized once its agent cannot be mentioned. */
  const knownMentionAgents = useMemo<MentionParticipant[]>(
    () => allAgents.map((a) => ({ agent_id: a.id, agent_name: a.name })),
    [allAgents],
  );
  const sharedAgentNames = useMemo(() => {
    const seen = new Set<string>();
    const shared = new Set<string>();
    for (const agent of activeOrgAgents) {
      const key = mentionNameKey(agent.name);
      (seen.has(key) ? shared : seen).add(key);
    }
    return shared;
  }, [activeOrgAgents]);

  return {
    orgId,
    skillsQuery,
    activeOrgAgents,
    agentsById,
    knownMentionAgents,
    sharedAgentNames,
  };
}
