import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { useWorkspaceApi } from "../../api/workspace";
import type { BoardFilterState } from "../../types";

/** Live data behind the board: filtered tickets, the filter choices, and the saved views. */
export function useBoardQueries(filters: BoardFilterState) {
  const api = useWorkspaceApi();

  const dashboardQuery = useQuery({
    queryKey: ["dashboard"],
    queryFn: ({ signal }) => api.getDashboard(undefined, signal),
    staleTime: 15_000,
    refetchInterval: 20_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

  const ticketsQuery = useQuery({
    queryKey: ["tickets", filters],
    queryFn: ({ signal }) =>
      api.listTickets(
        {
          product_id: filters.productId || undefined,
          project_id: filters.projectId || undefined,
          stage: filters.stage || undefined,
          agent_id: filters.agentId || undefined,
          kind: filters.kind || undefined,
          blocked_only: filters.blockedOnly || undefined,
          include_completed: filters.includeCompleted || undefined,
          q: filters.q.trim() || undefined,
        },
        signal,
      ),
    placeholderData: keepPreviousData,
    staleTime: 10_000,
    refetchInterval: 20_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

  const savedViewsQuery = useQuery({
    queryKey: ["saved-views"],
    queryFn: ({ signal }) => api.listSavedViews(undefined, signal),
    staleTime: 30_000,
    retry: false,
  });

  const tickets = ticketsQuery.data?.tickets ?? [];
  const products = dashboardQuery.data?.products ?? [];
  const projects = dashboardQuery.data?.active_projects ?? [];
  const agents = dashboardQuery.data?.agents ?? [];
  const savedViews = savedViewsQuery.data?.views ?? [];

  return {
    ticketsQuery,
    orgId: dashboardQuery.data?.org_id,
    tickets,
    products,
    projects,
    agents,
    savedViews,
  };
}
