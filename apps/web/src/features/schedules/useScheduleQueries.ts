import { useMemo } from "react";
import { useQuery } from "@tanstack/react-query";
import { useWorkspaceApi } from "../../api/workspace";

/** Live data behind Routines: the routines, and the choices a new one can be scheduled with. */
export function useScheduleQueries() {
  const api = useWorkspaceApi();

  const routinesQuery = useQuery({
    queryKey: ["routines"],
    queryFn: ({ signal }) => api.listRoutines(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const projectsQuery = useQuery({
    queryKey: ["projects"],
    queryFn: ({ signal }) => api.listProjects(undefined, signal),
    staleTime: 30_000,
    retry: false,
  });

  const productsQuery = useQuery({
    queryKey: ["products"],
    queryFn: ({ signal }) => api.listProducts(undefined, signal),
    staleTime: 30_000,
    retry: false,
  });

  const agentsQuery = useQuery({
    queryKey: ["agents-teams"],
    queryFn: ({ signal }) => api.listAgentsAndTeams(undefined, signal),
    staleTime: 30_000,
    retry: false,
  });

  const products = useMemo(
    () => productsQuery.data?.products ?? [],
    [productsQuery.data?.products],
  );
  const projects = projectsQuery.data?.projects ?? [];
  const routines = routinesQuery.data?.routines ?? [];

  return { routinesQuery, agentsQuery, products, projects, routines };
}
