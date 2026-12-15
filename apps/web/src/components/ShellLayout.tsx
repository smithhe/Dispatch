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
        <Link to="/dashboard" className="brand">
          <span className="brand-mark" aria-hidden="true">
            <svg width="18" height="18" viewBox="0 0 16 16" fill="none">
              <rect
                x="2"
                y="2"
                width="5"
                height="5"
                rx="1.25"
                fill="currentColor"
              />
              <rect
                x="9"
                y="2"
                width="5"
                height="5"
                rx="1.25"
                stroke="currentColor"
                strokeWidth="1.4"
                opacity="0.7"
              />
              <rect
                x="2"
                y="9"
                width="5"
                height="5"
                rx="1.25"
                stroke="currentColor"
                strokeWidth="1.4"
                opacity="0.7"
              />
              <rect
                x="9"
                y="9"
                width="5"
                height="5"
                rx="1.25"
                fill="currentColor"
                opacity="0.45"
              />
            </svg>
          </span>
          <span className="brand-name">Dispatch</span>
          {dashboard?.org_name ? (
            <>
              <span className="brand-sep" aria-hidden="true" />
              <span className="brand-org" title={dashboard.org_name}>
                {dashboard.org_name}
              </span>
            </>
          ) : null}
        </Link>

        <GlobalSearch />

        <div className="topbar-actions">
          <button
            type="button"
            className="btn topbar-btn"
            onClick={() => setQuickAddOpen(true)}
          >
            + Quick Add
          </button>
          <button
            type="button"
            className={`btn topbar-btn btn-ai${aiOpen ? " is-active" : ""}`}
            aria-expanded={aiOpen}
            aria-controls="ai-assistant-drawer"
            onClick={() => setAiOpen((open) => !open)}
          >
            <svg
              width="13"
              height="13"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M8 2.25 9.35 6.65 13.75 8 9.35 9.35 8 13.75 6.65 9.35 2.25 8 6.65 6.65 8 2.25Z"
                stroke="currentColor"
                strokeWidth="1.35"
                strokeLinejoin="round"
              />
            </svg>
            <span>AI</span>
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
