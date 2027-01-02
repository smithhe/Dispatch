import type { ReactElement } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  RouterContextProvider,
  type RouterHistory,
} from "@tanstack/react-router";
import { configure, render } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { DispatchApiClient } from "../api/client";
import { WorkspaceApiProvider } from "../api/workspace";
import { App } from "../App";

// Debounced refreshes take a few hundred milliseconds, which leaves little of the default
// second on a busy machine.
configure({ asyncUtilTimeout: 5_000 });

/**
 * Renders the whole app at a URL. Going back in a memory history asks no navigation blocker,
 * so a test of that brings a browser history, which is already at its URL.
 */
export function renderApp(
  path: string,
  client: DispatchApiClient,
  history: RouterHistory = createMemoryHistory({ initialEntries: [path] }),
) {
  const user = userEvent.setup();
  const view = render(<App apiClient={client} history={history} />);
  return { ...view, history, user };
}

/** Renders one component with everything it may ask for, on a router without pages. */
export function renderWithClient(ui: ReactElement, client: DispatchApiClient) {
  const history = createMemoryHistory({ initialEntries: ["/"] });
  const rootRoute = createRootRoute();
  const router = createRouter({
    history,
    routeTree: rootRoute.addChildren([
      createRoute({ getParentRoute: () => rootRoute, path: "$" }),
    ]),
  });
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  const wrap = (element: ReactElement) => (
    <WorkspaceApiProvider client={client}>
      <QueryClientProvider client={queryClient}>
        <RouterContextProvider router={router as never}>
          {element}
        </RouterContextProvider>
      </QueryClientProvider>
    </WorkspaceApiProvider>
  );
  const user = userEvent.setup();
  const view = render(wrap(ui));
  return {
    ...view,
    history,
    user,
    rerender: (element: ReactElement) => view.rerender(wrap(element)),
  };
}

/** The current URL, as the address bar would show it. */
export function currentUrl(history: {
  location: { pathname: string; search: string };
}): string {
  return history.location.pathname + history.location.search;
}
