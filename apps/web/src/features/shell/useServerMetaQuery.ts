import { useEffect } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useWorkspaceApi } from "../../api/workspace";

export function useServerMetaQuery() {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const metaQuery = useQuery({
    queryKey: ["server-meta"],
    queryFn: ({ signal }) => api.getMeta(signal),
    staleTime: 60_000,
    retry: false,
  });

  // One failed read must not say "API offline" for good: any other answer from the server
  // shows that it is back, so ask again. This watches the cache itself, since an answer can
  // arrive before the failure is rendered, or while the server is being asked.
  const { refetch: refetchMeta } = metaQuery;
  useEffect(() => {
    let hasAnsweredSince = false;
    return queryClient.getQueryCache().subscribe((event) => {
      if (event.type !== "updated") return;
      const { action, query } = event;
      if (query.queryKey[0] === "server-meta") {
        if (action.type === "fetch") hasAnsweredSince = false;
      } else if (action.type === "success" && !action.manual) {
        hasAnsweredSince = true;
      }
      if (!hasAnsweredSince) return;
      const meta = queryClient.getQueryState(["server-meta"]);
      // Asking resets the flag, so answers that arrive together ask only once.
      if (meta?.status === "error" && meta.fetchStatus === "idle") {
        void refetchMeta();
      }
    });
  }, [queryClient, refetchMeta]);

  return metaQuery;
}
