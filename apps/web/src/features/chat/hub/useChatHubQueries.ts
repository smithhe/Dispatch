import { useMemo } from "react";
import { useQuery } from "@tanstack/react-query";
import { useWorkspaceApi } from "../../../api/workspace";
import { reconcileOrgChatEvent } from "../../../lib/chatRuntime";
import { refetchAfterTransientError } from "../../../lib/queryRefresher";
import type { OrgChatStreamEvent } from "../../../types";

export const CHAT_HUB_SESSIONS_QUERY_KEY = [
  "chat-sessions",
  { hub: true, includeArchived: true },
] as const;

export function useChatHubQueries({
  eventsBySession,
}: {
  eventsBySession: Record<string, OrgChatStreamEvent>;
}) {
  const api = useWorkspaceApi();

  const sessionsQuery = useQuery({
    queryKey: CHAT_HUB_SESSIONS_QUERY_KEY,
    queryFn: ({ signal }) =>
      api.listChatSessions({ include_archived: true }, signal),
    staleTime: 10_000,
    refetchInterval: refetchAfterTransientError,
    retry: false,
  });

  const agentsQuery = useQuery({
    queryKey: ["agents-teams"],
    queryFn: ({ signal }) => api.listAgentsAndTeams(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const needsLegacyProviderFallback =
    agentsQuery.isSuccess &&
    (agentsQuery.data?.agents ?? []).some(
      (a) => a.harness_auth_status === undefined,
    );

  const providersQuery = useQuery({
    queryKey: ["providers"],
    queryFn: ({ signal }) => api.listProviders(undefined, signal),
    enabled: needsLegacyProviderFallback,
    staleTime: 10_000,
    retry: false,
  });

  const productsQuery = useQuery({
    queryKey: ["products"],
    queryFn: ({ signal }) => api.listProducts(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const projectsQuery = useQuery({
    queryKey: ["projects"],
    queryFn: ({ signal }) => api.listProjects({}, signal),
    staleTime: 15_000,
    retry: false,
  });

  const ticketsQuery = useQuery({
    queryKey: ["tickets", { chatHubPicker: true }],
    queryFn: ({ signal }) => api.listTickets({}, signal),
    staleTime: 15_000,
    retry: false,
  });

  const rawSessions = useMemo(
    () => sessionsQuery.data?.sessions ?? [],
    [sessionsQuery.data?.sessions],
  );

  const sessions = useMemo(
    () =>
      rawSessions.map((session) =>
        reconcileOrgChatEvent(session, eventsBySession[session.id]),
      ),
    [eventsBySession, rawSessions],
  );

  const agents = useMemo(
    () => agentsQuery.data?.agents ?? [],
    [agentsQuery.data?.agents],
  );
  const selectableAgents = useMemo(
    () => agents.filter((a) => a.status !== "disabled"),
    [agents],
  );
  const products = useMemo(
    () => productsQuery.data?.products ?? [],
    [productsQuery.data?.products],
  );
  const projects = useMemo(
    () => projectsQuery.data?.projects ?? [],
    [projectsQuery.data?.projects],
  );
  const tickets = useMemo(
    () => ticketsQuery.data?.tickets ?? [],
    [ticketsQuery.data?.tickets],
  );
  const providersByRuntime = useMemo(
    () =>
      new Map(
        (providersQuery.data?.providers ?? []).map((p) => [p.runtime_kind, p]),
      ),
    [providersQuery.data?.providers],
  );

  return {
    sessionsQueryKey: CHAT_HUB_SESSIONS_QUERY_KEY,
    sessionsQuery,
    agentsQuery,
    sessions,
    agents,
    selectableAgents,
    products,
    projects,
    tickets,
    providersByRuntime,
  };
}
