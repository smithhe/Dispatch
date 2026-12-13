import { useMemo } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider, type RouterHistory } from "@tanstack/react-router";
import type { DispatchApiClient } from "./api/client";
import { WorkspaceApiProvider } from "./api/workspace";
import { createAppRouter } from "./router";

export interface AppProps {
  apiClient?: DispatchApiClient;
  queryClient?: QueryClient;
  history?: RouterHistory;
}

export function App({ apiClient, queryClient, history }: AppProps = {}) {
  const resolvedQueryClient = useMemo(
    () =>
      queryClient ??
      new QueryClient({
        defaultOptions: {
          queries: {
            refetchOnWindowFocus: false,
            retry: false,
          },
        },
      }),
    [queryClient],
  );

  const router = useMemo(() => createAppRouter(history), [history]);

  return (
    <WorkspaceApiProvider client={apiClient}>
      <QueryClientProvider client={resolvedQueryClient}>
        <RouterProvider router={router} />
      </QueryClientProvider>
    </WorkspaceApiProvider>
  );
}
