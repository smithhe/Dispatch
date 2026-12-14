import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Link, Outlet, useRouterState } from "@tanstack/react-router";
import { useWorkspaceApi } from "../api/workspace";
import { initialAiDrawerOpen } from "../lib/layout";
import { isServerMeta } from "../lib/meta";
import type { NavSection } from "../types";
import { AiDrawer } from "./AiDrawer";
import { GlobalSearch } from "./GlobalSearch";
import { QuickAddModal } from "./QuickAddModal";

const NAV_ITEMS: readonly {
  id: NavSection;
  label: string;
  to:
    | "/dashboard"
    | "/board"
    | "/inbox"
    | "/agents"
    | "/goals"
    | "/projects"
    | "/settings";
}[] = [
  { id: "dashboard", label: "Dashboard", to: "/dashboard" },
  { id: "board", label: "Board", to: "/board" },
  { id: "inbox", label: "Inbox", to: "/inbox" },
  { id: "agents", label: "Agents & Teams", to: "/agents" },
  { id: "goals", label: "Goals", to: "/goals" },
  { id: "projects", label: "Projects", to: "/projects" },
  { id: "settings", label: "Settings", to: "/settings" },
];

export function ShellLayout() {
  const api = useWorkspaceApi();
  const pathname = useRouterState({
    select: (state) => state.location.pathname,
  });
  const locationSearch = useRouterState({
    select: (state) => state.location.search as Record<string, unknown>,
  });

  const [aiOpen, setAiOpen] = useState(() =>
    initialAiDrawerOpen(
      typeof window === "undefined" ? undefined : window.innerWidth,
    ),
  );
  const [quickAddOpen, setQuickAddOpen] = useState(false);

  const metaQuery = useQuery({
    queryKey: ["server-meta"],
    queryFn: ({ signal }) => api.getMeta(signal),
    staleTime: 60_000,
    retry: false,
  });

  const dashboardQuery = useQuery({
    queryKey: ["dashboard"],
    queryFn: ({ signal }) => api.getDashboard(undefined, signal),
    staleTime: 15_000,
    refetchInterval: 20_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

  const serverMeta =
    metaQuery.data && isServerMeta(metaQuery.data) ? metaQuery.data : null;
  const dashboard = dashboardQuery.data;
  const attentionCount = dashboard?.attention.total_attention_count ?? 0;

  return (
    <div className="app-shell">
      <header className="topbar">
        <Link to="/board" className="brand">
          <span className="brand-dot" aria-hidden="true" />
          <span>Dispatch</span>
          {dashboard?.org_name ? (
            <span className="brand-badge">{dashboard.org_name}</span>
          ) : null}
        </Link>

        <GlobalSearch />

        <div className="topbar-actions">
          <button
            type="button"
            className="btn"
            onClick={() => setQuickAddOpen(true)}
          >
            + Quick Add
          </button>
          <button
            type="button"
            className="btn btn-ai"
            aria-expanded={aiOpen}
            aria-controls="ai-assistant-drawer"
            onClick={() => setAiOpen((open) => !open)}
          >
            {aiOpen ? "AI ▾" : "AI ▸"}
          </button>
        </div>
      </header>

      <div className="workspace-body">
        <aside className="sidebar">
          <nav className="nav-list" aria-label="Primary navigation">
            {NAV_ITEMS.map((item) => {
              const isActive =
                pathname === item.to ||
                (item.to === "/board" && pathname === "/");
              return (
                <Link
                  key={item.id}
                  to={item.to}
                  className={`nav-item${isActive ? " active" : ""}`}
                  aria-current={isActive ? "page" : undefined}
                >
                  <span>{item.label}</span>
                  {item.id === "inbox" && attentionCount > 0 ? (
                    <span className="nav-badge">{attentionCount}</span>
                  ) : null}
                </Link>
              );
            })}
          </nav>

          <div className="sidebar-status">
            <div className="status-row">
              <span
                className={`status-dot${serverMeta ? " online" : ""}`}
                aria-hidden="true"
              />
              <span>
                {serverMeta
                  ? `API v${serverMeta.version}`
                  : "API offline (fallback)"}
              </span>
            </div>
            {serverMeta ? (
              <span>
                Store: {serverMeta.object_store_backend} · OIDC:{" "}
                {serverMeta.oidc_configured ? "configured" : "pending"}
              </span>
            ) : (
              <span>Connect dispatch-server on :8080</span>
            )}
          </div>
        </aside>

        <main className="main-pane">
          <Outlet />
        </main>

        <AiDrawer
          open={aiOpen}
          onClose={() => setAiOpen(false)}
          serverMeta={serverMeta}
          dashboard={dashboard}
          workspaceContext={{
            route: pathname,
            ticket_id:
              typeof locationSearch?.ticket === "string"
                ? locationSearch.ticket
                : undefined,
            goal_id:
              typeof locationSearch?.goalId === "string"
                ? locationSearch.goalId
                : undefined,
            project_id:
              typeof locationSearch?.projectId === "string"
                ? locationSearch.projectId
                : undefined,
          }}
        />
      </div>

      <QuickAddModal
        open={quickAddOpen}
        onClose={() => setQuickAddOpen(false)}
        orgId={dashboard?.org_id}
        projects={dashboard?.projects ?? []}
        goals={dashboard?.active_goals ?? []}
        agents={dashboard?.agents ?? []}
      />
    </div>
  );
}
